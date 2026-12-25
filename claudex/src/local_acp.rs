//! Opt-in ACP models served alongside Claude by the local login service.
use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::{
    acp::{AcpAgent, DEFAULT_MODEL},
    auto_review::ReviewerConfig,
    backend::{BackendConfig, BackendProtocol},
    protocol::Provider,
    server::ServerConfig,
    transport,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LocalAcp {
    pub executable: PathBuf,
    pub args: Vec<String>,
    pub provider_id: String,
    pub provider_name: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub include_models: Vec<String>,
    pub initialize_timeout_seconds: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
}

impl LocalAcp {
    pub fn new(agent: AcpAgent, executable: PathBuf, include_models: Vec<String>) -> Result<Self> {
        let config = Self {
            executable,
            args: agent.args,
            provider_id: agent.provider_id,
            provider_name: agent.provider_name,
            model: agent
                .model
                .context("Select the local ACP model with --model")?,
            include_models,
            initialize_timeout_seconds: agent.initialize_timeout_seconds,
            paused: false,
        };
        config.validate(false)?;
        Ok(config)
    }

    pub fn models(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.model.as_str()).chain(self.include_models.iter().map(String::as_str))
    }

    pub fn matches_model(&self, model: &str) -> bool {
        if model.trim().is_empty()
            || model == DEFAULT_MODEL
            || crate::router::native_claude_alias(model)
        {
            return false;
        }
        self.models().any(|pattern| matches_pattern(pattern, model))
    }

    fn validate(&self, dedicated: bool) -> Result<()> {
        if !self.executable.is_absolute() {
            bail!("Local ACP executable must be an absolute path");
        }
        if (!dedicated && matches!(self.provider_id.as_str(), "anthropic" | "openai"))
            || self.provider_id.is_empty()
            || !self
                .provider_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        {
            bail!("Local ACP requires a distinct provider id");
        }
        let mut seen = HashSet::new();
        for model in self.models() {
            if model == DEFAULT_MODEL
                && (dedicated || (self.model == DEFAULT_MODEL && self.include_models.is_empty()))
            {
                continue;
            }
            if dedicated && has_wildcard(model) {
                bail!("Dedicated ACP model must be concrete or {DEFAULT_MODEL}: {model:?}");
            }
            if model.trim().is_empty()
                || model == crate::acp::DEFAULT_MODEL
                || crate::router::native_claude_alias(model)
            {
                bail!("Select a distinct, concrete local ACP model: {model:?}");
            }
            if has_wildcard(model) && unsafe_wildcard_pattern(model) {
                bail!(
                    "Local ACP wildcard pattern {model:?} must start with a concrete non-Claude/non-Codex prefix (for example `gemini-*`); use `--model {DEFAULT_MODEL}` to expose all models qualified by provider"
                );
            }
            if !seen.insert(model) {
                bail!("Duplicate local ACP model: {model}");
            }
        }
        Ok(())
    }

    pub fn config_path(root: &Path) -> PathBuf {
        root.join("local-acp.json")
    }

    pub fn socket(root: &Path) -> PathBuf {
        root.join("sockets/local-acp.sock")
    }

    pub fn state(&self, root: &Path) -> PathBuf {
        root.join("state/local-acp").join(&self.provider_id)
    }

    pub fn read(root: &Path) -> Result<Option<Self>> {
        let path = Self::config_path(root);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).with_context(|| format!("Read {}", path.display())),
        };
        let config: Self =
            serde_json::from_slice(&bytes).with_context(|| format!("Parse {}", path.display()))?;
        config.validate(false)?;
        Ok(Some(config))
    }

    /// The existing generated launcher passes this standard socket layout.
    pub fn root_for_socket(socket: &Path) -> Option<&Path> {
        let directory = socket.parent()?;
        if socket.file_name()? == "app-server-control.sock" && directory.file_name()? == "sockets" {
            return directory.parent();
        }
        None
    }

    pub async fn serve(
        self,
        root: &Path,
        default_cwd: PathBuf,
        reviewer: ReviewerConfig,
        path: Option<String>,
        codex_plugins: Option<crate::codex_plugins::Config>,
        shutdown: CancellationToken,
    ) -> Result<()> {
        HostedAcp::local(self)
            .serve(root, default_cwd, reviewer, path, codex_plugins, shutdown)
            .await
    }
}

/// ACP backend hosted by Comradex. Dedicated installations keep their original
/// stores and socket paths so existing native sessions and SSH connections work.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostedAcp {
    pub agent: LocalAcp,
    pub dedicated_root: Option<PathBuf>,
}

impl HostedAcp {
    pub fn local(agent: LocalAcp) -> Self {
        Self {
            agent,
            dedicated_root: None,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self
            .dedicated_root
            .as_ref()
            .is_some_and(|root| !root.is_absolute())
        {
            bail!("Dedicated ACP state requires an absolute path");
        }
        self.agent.validate(self.dedicated_root.is_some())
    }

    pub fn socket(&self, root: &Path) -> PathBuf {
        match &self.dedicated_root {
            Some(root) => root.join("sockets/app-server-control.sock"),
            None => LocalAcp::socket(root),
        }
    }

    pub fn state(&self, root: &Path) -> PathBuf {
        match &self.dedicated_root {
            Some(root) => root.join("state"),
            None => self.agent.state(root),
        }
    }

    pub fn admits_model(&self, model: &str) -> bool {
        self.uses_qualified_models() || self.agent.matches_model(model)
    }

    pub fn uses_qualified_models(&self) -> bool {
        self.dedicated_root.is_some() || self.agent.model == DEFAULT_MODEL
    }

    pub async fn serve(
        self,
        root: &Path,
        default_cwd: PathBuf,
        reviewer: ReviewerConfig,
        path: Option<String>,
        codex_plugins: Option<crate::codex_plugins::Config>,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let state = self.state(root);
        let endpoint = format!("unix://{}", self.socket(root).display());
        let (config, provider) = self.server(default_cwd, reviewer, path, codex_plugins);
        transport::serve_facade(&endpoint, state, config, provider, shutdown).await
    }

    pub fn server(
        self,
        default_cwd: PathBuf,
        reviewer: ReviewerConfig,
        path: Option<String>,
        codex_plugins: Option<crate::codex_plugins::Config>,
    ) -> (ServerConfig, Provider) {
        let default_model = if self.dedicated_root.is_some() {
            self.agent.model
        } else {
            DEFAULT_MODEL.into()
        };
        let provider = Provider {
            id: self.agent.provider_id,
            name: self.agent.provider_name,
        };
        let config = ServerConfig {
            backend: BackendConfig {
                executable: self.agent.executable,
                extra_args: self.agent.args,
                initialize_timeout: Duration::from_secs(self.agent.initialize_timeout_seconds),
                protocol: BackendProtocol::Acp,
                home: None,
            },
            default_cwd,
            default_model,
            approval_timeout: Duration::from_secs(300),
            idle_session_timeout: Duration::from_secs(3600),
            max_idle_sessions: 8,
            reviewer: Some(reviewer),
            path,
            codex_plugins,
        };
        (config, provider)
    }
}

const RESERVED_WILDCARD_PROBES: &[&str] = &[
    DEFAULT_MODEL,
    "opus",
    "sonnet",
    "haiku",
    "fable",
    "claude-opus",
    "claude-sonnet",
    "claude-haiku",
    "gpt-5",
    "gpt-5.4",
    "gpt-4o",
    "o1",
    "o3",
    "o4-mini",
    "codex-mini",
];

const RESERVED_WILDCARD_PREFIXES: &[&str] =
    &["acp:", "claude-", "gpt-", "codex-", "o1-", "o3-", "o4-"];

pub fn has_wildcard(pattern: &str) -> bool {
    pattern.contains(['*', '?'])
}

/// Glob matching for local ACP model filters (`*` matches any sequence of
/// characters; `?` matches any single character).
pub fn matches_pattern(pattern: &str, candidate: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let s: Vec<char> = candidate.chars().collect();
    let (mut pi, mut si) = (0, 0);
    let (mut star_pi, mut star_si) = (None, 0);
    while si < s.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == s[si]) {
            pi += 1;
            si += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            pi += 1;
            star_si = si;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_si += 1;
            si = star_si;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn unsafe_wildcard_pattern(pattern: &str) -> bool {
    pattern.starts_with(['*', '?'])
        || RESERVED_WILDCARD_PREFIXES
            .iter()
            .any(|prefix| pattern.starts_with(prefix))
        || RESERVED_WILDCARD_PROBES
            .iter()
            .any(|probe| matches_pattern(pattern, probe))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(model: &str, include_models: &[&str]) -> LocalAcp {
        LocalAcp {
            executable: PathBuf::from("/opt/homebrew/bin/agy"),
            args: vec!["acp".into()],
            provider_id: "agy".into(),
            provider_name: "Antigravity".into(),
            model: model.into(),
            include_models: include_models.iter().map(|s| (*s).into()).collect(),
            initialize_timeout_seconds: 60,
            paused: false,
        }
    }

    #[test]
    fn wildcard_matches_expected_models_and_excludes_native_claude() {
        let hosted = HostedAcp::local(sample("gemini-4-neon", &["gemini-*"]));
        hosted.validate().unwrap();
        assert!(hosted.admits_model("gemini-4-neon"));
        assert!(hosted.admits_model("gemini-4-carbon"));
        assert!(hosted.admits_model("gemini-helium"));
        assert!(hosted.admits_model("gemini-pro-orchestrator"));
        assert!(!hosted.admits_model("claude-opus-5-5"));
        assert!(!hosted.admits_model("claude-sonnet-5-5"));
        assert!(!hosted.admits_model("opus"));
        assert!(!hosted.admits_model("gpt-5.4"));
        assert!(!hosted.admits_model(DEFAULT_MODEL));
    }

    #[test]
    fn wildcard_as_primary_model_works_for_local_acp_only() {
        let local = HostedAcp::local(sample("gemini-*", &[]));
        local.validate().unwrap();
        assert!(!local.uses_qualified_models());
        assert!(local.admits_model("gemini-4-carbon"));
        assert!(local.admits_model("gemini-helium"));
        assert!(!local.admits_model("claude-opus-5-5"));

        let dedicated = HostedAcp {
            agent: sample("gemini-*", &[]),
            dedicated_root: Some(PathBuf::from("/tmp/dedicated")),
        };
        assert!(dedicated.validate().is_err());
    }

    #[test]
    fn rejects_broad_or_colliding_wildcards() {
        for bad in [
            "*",
            "*gemini*",
            "?emini-*",
            "g*",
            "c*",
            "o*",
            "d*",
            "claude-*",
            "gpt-*",
            "gpt-5-*",
            "codex-*",
            "o3-*",
            "default*",
            "acp:agy/*",
        ] {
            let config = sample("gemini-4-neon", &[bad]);
            assert!(
                config.validate(false).is_err(),
                "expected wildcard {bad:?} to be rejected"
            );
        }
    }

    #[test]
    fn glob_matcher_handles_stars_and_question_marks() {
        assert!(matches_pattern("gemini-*", "gemini-4-carbon"));
        assert!(matches_pattern("gemini-*", "gemini-"));
        assert!(matches_pattern("gemini-*-neon", "gemini-4-neon"));
        assert!(!matches_pattern("gemini-*-neon", "gemini-4-carbon"));
        assert!(matches_pattern("gemini-?-neon", "gemini-4-neon"));
        assert!(!matches_pattern("gemini-?-neon", "gemini-40-neon"));
        assert!(matches_pattern("a*b*c", "axbybzc"));
        assert!(!matches_pattern("a*b*c", "axbybz"));
    }
}
