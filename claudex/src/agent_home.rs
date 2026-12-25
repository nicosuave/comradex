//! A home of their own for agents that other agents start through the daemon.
//!
//! Codex, Claude and Antigravity each list every conversation in their home,
//! so agents would fill the person's own chat lists. Agents instead get
//! separate homes that link to the person's settings and skills. Their
//! conversations stay here, and credentials are never copied.
use std::{
    ffi::OsString,
    fs,
    path::{Component, Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result};
use base64::Engine as _;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::{
    codex_plugins,
    local_acp::{HostedAcp, LocalAcp},
    native_profile,
    protocol::Provider,
    server::ServerConfig,
    transport,
};

/// What Codex reads from its home, other than conversations and credentials.
const CODEX_LINKS: &[&str] = &[
    "config.toml",
    "AGENTS.md",
    "AGENTS.override.md",
    "agents",
    "hooks.json",
    "plugins",
    "prompts",
    "rules",
    "skills",
    "vendor_imports",
    // Sign-ins to MCP servers, and the locks that guard them.
    ".credentials.json",
    "mcp-oauth-locks",
];
const CLAUDE_LINKS: &[&str] = &[
    "settings.json",
    "hooks",
    "plugins",
    "keybindings.json",
    "skills",
    "commands",
    "agents",
    "rules",
    "output-styles",
    "workflows",
    "CLAUDE.md",
];
const ANTIGRAVITY_LINKS: &[&str] = &["settings.json", "plugin_data"];
/// Codex unloads a chat, and so unlocks it, this long after its last
/// subscriber leaves. At zero, resuming it at once would fail.
const CODEX_UNLOAD: &str = "thread_unload_delay_secs=1";
const LOGIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Codex arguments that let go of an agent's chat once it is released.
pub(crate) fn codex_args(more: impl IntoIterator<Item = String>) -> Vec<String> {
    std::iter::once(CODEX_UNLOAD.to_owned())
        .chain(more)
        .flat_map(|config| ["-c".to_owned(), config])
        .chain(["app-server".to_owned()])
        .collect()
}

pub struct AgentHome {
    pub root: PathBuf,
    /// The app-server root whose self-hosted models agents may also use.
    pub service_root: PathBuf,
    /// The person's own Codex, which stays the owner of the sign-in.
    pub codex: codex_plugins::Config,
    pub claude: ServerConfig,
    pub acp: Vec<(HostedAcp, ServerConfig, Provider)>,
}

impl AgentHome {
    /// `~/.comradex/subagents`.
    pub fn default_root(home: &Path) -> PathBuf {
        home.join(".comradex/subagents")
    }

    pub fn facade(&self) -> PathBuf {
        Self::facade_in(&self.root)
    }

    pub fn facade_in(root: &Path) -> PathBuf {
        root.join("sockets/app-server-control.sock")
    }

    pub fn codex_home(&self) -> PathBuf {
        self.root.join("codex")
    }

    pub fn claude_home(&self) -> PathBuf {
        self.root.join("claude")
    }

    pub fn agents(&self) -> Vec<HostedAcp> {
        self.acp
            .iter()
            .map(|(agent, _, _)| self.relocate(agent))
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn fixture(root: &Path) -> Self {
        let missing = PathBuf::from("/missing");
        Self {
            root: root.join("subagents"),
            service_root: root.to_owned(),
            codex: codex_plugins::Config {
                executable: missing.clone(),
                home: root.to_owned(),
                cwd: root.to_owned(),
                overrides: vec![],
            },
            claude: ServerConfig {
                backend: crate::backend::BackendConfig {
                    executable: missing,
                    extra_args: vec![],
                    initialize_timeout: LOGIN_TIMEOUT,
                    protocol: crate::backend::BackendProtocol::Claude,
                    home: None,
                },
                default_cwd: root.to_owned(),
                default_model: "opus".into(),
                approval_timeout: LOGIN_TIMEOUT,
                idle_session_timeout: Duration::ZERO,
                max_idle_sessions: 0,
                reviewer: None,
                path: None,
                codex_plugins: None,
            },
            acp: vec![],
        }
    }

    fn relocate(&self, agent: &HostedAcp) -> HostedAcp {
        let mut agent = agent.clone();
        // Dedicated providers keep their model names but not their old store.
        if agent.dedicated_root.is_some() {
            agent.dedicated_root = Some(self.root.join("acp").join(&agent.agent.provider_id));
        }
        agent
    }

    /// Create the homes and refresh what they take from the person's own.
    pub fn prepare(&self) -> Result<()> {
        for directory in [
            self.root.clone(),
            self.root.join("sockets"),
            self.codex_home(),
            self.claude_home(),
        ] {
            native_profile::private_directory(&directory)?;
        }
        link_all(&self.codex.home, &self.codex_home(), CODEX_LINKS)?;
        let source = native_profile::Source::current()?;
        link_all(&source.config, &self.claude_home(), CLAUDE_LINKS)?;
        source.share_integrations(&self.claude_home())?;
        for agent in self.agents() {
            if let Some(root) = &agent.dedicated_root {
                native_profile::private_directory(root)?;
                native_profile::private_directory(&root.join("sockets"))?;
            }
            if let Some(gemini) = antigravity_home(&agent.agent) {
                let home = self.root.join("agy");
                native_profile::private_directory(&home)?;
                link_all(&gemini.join("antigravity-cli"), &home, ANTIGRAVITY_LINKS)?;
            }
        }
        for file in ["local-provider.json", "local-provider-models.json"] {
            match fs::copy(self.service_root.join(file), self.root.join(file)) {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    let _ = fs::remove_file(self.root.join(file));
                }
                Err(error) => return Err(error).with_context(|| format!("Copy {file}")),
            }
        }
        Ok(())
    }

    /// Serve Claude and ACP agents from here.
    pub fn serve(&self, shutdown: &CancellationToken) -> JoinSet<Result<()>> {
        let mut services = JoinSet::new();
        let mut claude = self.claude.clone();
        claude.backend.home = Some(self.claude_home());
        let endpoint = format!("unix://{}", self.facade().display());
        let state = self.root.join("state");
        let stop = shutdown.child_token();
        services.spawn(async move {
            transport::serve_facade(&endpoint, state, claude, Provider::default(), stop).await
        });
        for (agent, config, provider) in &self.acp {
            let agent = self.relocate(agent);
            let mut config = config.clone();
            if let Some(gemini) = antigravity_home(&agent.agent) {
                // Antigravity only accepts a path relative to its base folder.
                config.backend.extra_args.push(format!(
                    "--app-data-dir={}",
                    relative(&gemini, &self.root.join("agy")).display()
                ));
            }
            let provider = provider.clone();
            let endpoint = format!("unix://{}", agent.socket(&self.root).display());
            let state = agent.state(&self.root);
            let stop = shutdown.child_token();
            services.spawn(async move {
                transport::serve_facade(&endpoint, state, config, provider, stop).await
            });
        }
        services
    }

    pub fn codex_args(&self) -> Vec<String> {
        // The sign-in is passed in memory, so nothing may be stored here.
        let store = "cli_auth_credentials_store=\"ephemeral\"".to_owned();
        // Codex that an agent runs in its shell is the person's own.
        let shell = format!(
            "shell_environment_policy.set.CODEX_HOME={}",
            json!(self.codex.home)
        );
        let hooks = trusted_hooks(&self.codex.home, &self.codex_home());
        codex_args([store, shell].into_iter().chain(hooks))
    }

    /// The person's current Codex sign-in, as parameters of
    /// `account/login/start`. Their own Codex home renews it when `renew`.
    pub async fn login(&self, renew: bool) -> Result<Value> {
        let (client, _events) = codex_plugins::Client::spawn(self.codex.clone())
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let status = client
            .request_with_timeout(
                "getAuthStatus",
                json!({"includeToken":true,"refreshToken":renew}),
                LOGIN_TIMEOUT,
            )
            .await;
        client.shutdown().await;
        login_params(&status.map_err(|error| anyhow::anyhow!(error.message))?)
    }
}

fn login_params(status: &Value) -> Result<Value> {
    let token = status["authToken"]
        .as_str()
        .context("Codex is not signed in")?;
    if status["authMethod"] == "apikey" {
        return Ok(json!({"type":"apiKey","apiKey":token}));
    }
    let claims = token
        .split('.')
        .nth(1)
        .and_then(|part| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(part)
                .ok()
        })
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .context("Codex uses a sign-in that agents cannot share")?;
    let account = claims["https://api.openai.com/auth"]["chatgpt_account_id"]
        .as_str()
        .context("The Codex sign-in names no account")?;
    Ok(json!({"type":"chatgptAuthTokens","accessToken":token,"chatgptAccountId":account}))
}

/// Codex trusts a hook by the path of the file that defines it. Carry the
/// person's decisions over to the same files as linked from the agents' home.
fn trusted_hooks(from: &Path, to: &Path) -> Option<String> {
    let config: toml::Table = fs::read_to_string(from.join("config.toml"))
        .ok()?
        .parse()
        .ok()?;
    let state = config.get("hooks")?.get("state")?.as_table()?;
    let moved: toml::Table = state
        .iter()
        .filter_map(|(key, value)| {
            let rest = key.strip_prefix(from.to_str()?)?.strip_prefix('/')?;
            Some((format!("{}/{rest}", to.to_str()?), value.clone()))
        })
        .collect();
    (!moved.is_empty()).then(|| format!("hooks.state={}", toml::Value::Table(moved)))
}

/// Link the entries that exist. Anything an app wrote here itself is kept.
fn link_all(from: &Path, to: &Path, names: &[&str]) -> Result<()> {
    for name in names {
        let (target, link) = (from.join(name), to.join(name));
        let linked = fs::symlink_metadata(&link);
        if linked
            .as_ref()
            .is_ok_and(|metadata| !metadata.file_type().is_symlink())
        {
            eprintln!("Agents use {} instead of yours", link.display());
            continue;
        }
        if linked.is_ok() {
            if target.exists() && fs::read_link(&link)? == target {
                continue;
            }
            fs::remove_file(&link)?;
        }
        if target.exists() {
            std::os::unix::fs::symlink(&target, &link)
                .with_context(|| format!("Link {}", link.display()))?;
        }
    }
    Ok(())
}

/// Antigravity's base folder, if `agent` is Antigravity with its default one.
fn antigravity_home(agent: &LocalAcp) -> Option<PathBuf> {
    let name = agent.executable.file_name()?.to_str()?;
    let custom = agent.args.iter().any(|arg| {
        [
            "--app-data-dir",
            "--app_data_dir",
            "--gemini-dir",
            "--gemini_dir",
        ]
        .iter()
        .any(|flag| arg.starts_with(flag))
    });
    (matches!(name, "agy" | "antigravity") && !custom)
        .then(|| Some(PathBuf::from(std::env::var_os("HOME")?).join(".gemini")))?
}

fn relative(from: &Path, to: &Path) -> PathBuf {
    let common = from
        .components()
        .zip(to.components())
        .take_while(|(a, b)| a == b)
        .count();
    from.components()
        .skip(common)
        .map(|_| Component::ParentDir)
        .chain(to.components().skip(common))
        .collect()
}

/// Claude settings that keep conversations in `home` with the usual sign-in.
pub(crate) fn claude_environment(home: &Path) -> Result<Vec<(OsString, OsString)>> {
    let source = native_profile::Source::current()?;
    Ok(vec![
        ("CLAUDE_CONFIG_DIR".into(), home.as_os_str().to_owned()),
        (
            "CLAUDE_SECURESTORAGE_CONFIG_DIR".into(),
            source.secure_storage,
        ),
        (
            "CLAUDE_CODE_PLUGIN_CACHE_DIR".into(),
            source.plugins.into_os_string(),
        ),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn links_follow_the_persons_home_and_keep_local_files() {
        let root = tempfile::tempdir().unwrap();
        let (from, to) = (root.path().join("from"), root.path().join("to"));
        fs::create_dir_all(from.join("skills")).unwrap();
        fs::create_dir_all(&to).unwrap();
        fs::write(from.join("config.toml"), "a = 1").unwrap();
        fs::write(to.join("rules"), "kept").unwrap();
        fs::create_dir_all(from.join("rules")).unwrap();
        let names = ["config.toml", "skills", "rules", "prompts"];
        link_all(&from, &to, &names).unwrap();
        assert_eq!(fs::read_to_string(to.join("config.toml")).unwrap(), "a = 1");
        assert!(to.join("skills").is_dir());
        assert_eq!(fs::read_to_string(to.join("rules")).unwrap(), "kept");
        assert!(fs::symlink_metadata(to.join("prompts")).is_err());

        fs::remove_dir(from.join("skills")).unwrap();
        link_all(&from, &to, &names).unwrap();
        assert!(fs::symlink_metadata(to.join("skills")).is_err());
    }

    #[test]
    fn hook_trust_moves_with_the_linked_files_only() {
        let root = tempfile::tempdir().unwrap();
        let from = root.path().join("codex");
        fs::create_dir(&from).unwrap();
        fs::write(
            from.join("config.toml"),
            format!(
                "[hooks.state.\"{0}/hooks.json:stop:0:0\"]\ntrusted_hash = \"sha256:a\"\nenabled = false\n\
                 [hooks.state.\"{0}-other/hooks.json:stop:0:0\"]\ntrusted_hash = \"sha256:b\"\n",
                from.display()
            ),
        )
        .unwrap();
        let config = trusted_hooks(&from, Path::new("/agents/codex")).unwrap();
        let parsed: toml::Table = config.parse().unwrap();
        let state = parsed["hooks"]["state"].as_table().unwrap();
        assert_eq!(state.len(), 1);
        let hook = &state["/agents/codex/hooks.json:stop:0:0"];
        assert_eq!(hook["trusted_hash"].as_str(), Some("sha256:a"));
        assert_eq!(hook["enabled"].as_bool(), Some(false));
    }

    #[test]
    fn antigravity_reaches_its_folder_from_the_base_folder() {
        let home = Path::new("/Users/me/.gemini");
        assert_eq!(
            relative(home, Path::new("/Users/me/.comradex/subagents/agy")),
            Path::new("../.comradex/subagents/agy")
        );
        assert_eq!(
            relative(home, Path::new("/Volumes/a/agy")),
            Path::new("../../../Volumes/a/agy")
        );
    }

    #[test]
    fn a_sign_in_is_passed_on_in_the_form_codex_accepts() {
        let claims = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            json!({"https://api.openai.com/auth":{"chatgpt_account_id":"acct"}}).to_string(),
        );
        let token = format!("h.{claims}.s");
        assert_eq!(
            login_params(&json!({"authMethod":"chatgpt","authToken":token})).unwrap(),
            json!({"type":"chatgptAuthTokens","accessToken":token,"chatgptAccountId":"acct"})
        );
        assert_eq!(
            login_params(&json!({"authMethod":"apikey","authToken":"k"})).unwrap(),
            json!({"type":"apiKey","apiKey":"k"})
        );
        assert!(login_params(&json!({"authMethod":null,"authToken":null})).is_err());
    }
}
