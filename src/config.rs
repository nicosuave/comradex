use std::{
    collections::BTreeMap,
    fs,
    net::SocketAddr,
    num::NonZeroU32,
    path::{Component, Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

pub const CANONICAL_UPSTREAM: &str = "https://chatgpt.com/backend-api/codex";

fn default_upstream() -> String {
    CANONICAL_UPSTREAM.into()
}
fn default_switch() -> u8 {
    80
}
fn default_inflight() -> usize {
    64
}
fn default_upgrades() -> usize {
    32
}
fn default_bridge_sessions() -> usize {
    256
}
fn default_bridge_idle_seconds() -> u64 {
    15 * 60
}
fn default_bridge_admission_timeout_millis() -> u64 {
    2_000
}
fn default_replay_memory() -> usize {
    256 * 1024
}
fn default_request_limit() -> usize {
    128 * 1024 * 1024
}
fn default_global_spool() -> usize {
    512 * 1024 * 1024
}
fn default_affinity_days() -> u64 {
    180
}
fn default_flush_seconds() -> u64 {
    5
}

fn default_auto_redeem_reset_buffer_hours() -> u64 {
    24
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponsesWebsocketMode {
    Raw,
    HttpBridge,
    #[default]
    Direct,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub proxy: ProxyConfig,
    pub listeners: BTreeMap<String, ListenerConfig>,
    pub pools: BTreeMap<String, PoolConfig>,
    pub accounts: BTreeMap<String, AccountConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyConfig {
    /// Optional native Desktop backend listener. Omitted by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desktop: Option<ListenerConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude_desktop: Option<ClaudeDesktopConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codex_app_server: Option<CodexAppServerConfig>,
    #[serde(default = "default_upstream")]
    pub upstream: String,
    #[serde(default = "default_switch")]
    pub switch_at: u8,
    #[serde(default = "default_inflight")]
    pub max_inflight: usize,
    #[serde(default = "default_upgrades")]
    pub max_upgrades: usize,
    #[serde(default = "default_bridge_sessions")]
    pub max_bridge_sessions: usize,
    #[serde(default = "default_bridge_idle_seconds")]
    pub bridge_idle_seconds: u64,
    #[serde(default = "default_bridge_admission_timeout_millis")]
    pub bridge_admission_timeout_millis: u64,
    #[serde(default)]
    pub responses_websocket_mode: ResponsesWebsocketMode,
    #[serde(default = "default_replay_memory")]
    pub replay_memory_bytes: usize,
    #[serde(default = "default_request_limit")]
    pub max_request_bytes: usize,
    #[serde(default = "default_global_spool")]
    pub max_spool_bytes: usize,
    #[serde(default = "default_affinity_days")]
    pub affinity_idle_days: u64,
    #[serde(default = "default_flush_seconds")]
    pub snapshot_interval_seconds: u64,
    /// Start freshly reset weekly windows with a minimal account-specific request.
    #[serde(default)]
    pub auto_activate_weekly_usage: bool,
    /// Log weekly activation decisions and sanitized quota metadata.
    #[serde(default)]
    pub log_weekly_usage_activation: bool,
    /// Warm elapsed Claude 5-hour/7-day windows through genuine Claude Code.
    #[serde(default)]
    pub auto_activate_claude_usage: bool,
    /// Redeem banked Codex resets when they add quota, and count them in placement.
    #[serde(default)]
    pub auto_redeem_resets: bool,
    /// Keep a banked reset that outlives the current window when that window resets on its
    /// own within this many hours.
    #[serde(default = "default_auto_redeem_reset_buffer_hours")]
    pub auto_redeem_reset_buffer_hours: u64,
    #[serde(default)]
    pub state_dir: Option<PathBuf>,
    #[serde(default)]
    pub installation_secret: String,
    #[serde(default)]
    pub affinity_key: String,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            desktop: None,
            claude_desktop: None,
            codex_app_server: None,
            upstream: default_upstream(),
            switch_at: default_switch(),
            max_inflight: default_inflight(),
            max_upgrades: default_upgrades(),
            max_bridge_sessions: default_bridge_sessions(),
            bridge_idle_seconds: default_bridge_idle_seconds(),
            bridge_admission_timeout_millis: default_bridge_admission_timeout_millis(),
            responses_websocket_mode: ResponsesWebsocketMode::Direct,
            replay_memory_bytes: default_replay_memory(),
            max_request_bytes: default_request_limit(),
            max_spool_bytes: default_global_spool(),
            affinity_idle_days: default_affinity_days(),
            snapshot_interval_seconds: default_flush_seconds(),
            auto_activate_weekly_usage: false,
            log_weekly_usage_activation: false,
            auto_activate_claude_usage: false,
            auto_redeem_resets: false,
            auto_redeem_reset_buffer_hours: default_auto_redeem_reset_buffer_hours(),
            state_dir: None,
            installation_secret: String::new(),
            affinity_key: String::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListenerConfig {
    pub address: SocketAddr,
    pub pool: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaudeDesktopConfig {
    pub address: SocketAddr,
    pub api_key: String,
    pub mlx_serve: Option<SocketAddr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mlx_response_timeout_seconds: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codex: Option<ClaudeDesktopCodexConfig>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub acp: BTreeMap<String, ClaudeDesktopAcpConfig>,
}

impl ClaudeDesktopConfig {
    pub fn mlx_response_timeout(&self) -> Duration {
        Duration::from_secs(
            self.mlx_response_timeout_seconds
                .map_or(300, |value| value.get())
                .into(),
        )
    }
}

pub const CLAUDE_DESKTOP_CODEX_PREFIX: &str = "claude-sonnet-gpt-";
pub const CLAUDE_DESKTOP_ACP_PREFIX: &str = "claude-sonnet-acp-";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaudeDesktopCodexConfig {
    pub pool: String,
    /// Claude-visible aliases mapped to models available to this Codex pool.
    pub models: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaudeDesktopAcpConfig {
    pub executable: PathBuf,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// PATH for this agent and its tools. An unset value inherits the relay's PATH.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodexAppServerConfig {
    pub root: PathBuf,
    pub claude: PathBuf,
    pub codex: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_executable: Option<PathBuf>,
    pub plugin_home: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default)]
    pub isolated_auth: bool,
    #[serde(default)]
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dedicated_acp: Vec<claude_codex_server::local_acp::HostedAcp>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PoolConfig {
    pub members: Vec<String>,
    /// Account preferred for fresh, unbound work. Sticky conversations and hard ownership
    /// always take precedence, and an unhealthy or quota-limited account is skipped.
    #[serde(default)]
    pub preferred: Option<String>,
    /// Account used last for fresh work; existing bindings keep their owner.
    #[serde(default)]
    pub preserved: Option<String>,
    /// Exact model IDs that must use a particular account, without cross-account fallback.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_accounts: BTreeMap<String, String>,
    /// Account that must serve the model listing API.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models_account: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AccountConfig {
    Inbound,
    CodexHome { path: PathBuf },
    ClaudeInbound,
    ClaudeHome { path: PathBuf },
}

impl AccountConfig {
    pub fn is_claude(&self) -> bool {
        matches!(self, Self::ClaudeInbound | Self::ClaudeHome { .. })
    }

    pub fn home(&self) -> Option<&Path> {
        match self {
            Self::CodexHome { path } | Self::ClaudeHome { path } => Some(path),
            _ => None,
        }
    }
}

/// Return the stable identity used for a managed CODEX_HOME. This removes
/// lexical aliases and resolves every existing ancestor, so homes that do not
/// exist yet still inherit symlink resolution from their parent directories.
pub fn normalize_codex_home(path: &Path) -> Result<PathBuf> {
    if !path.is_absolute() {
        bail!("codex_home path must be absolute")
    }
    let mut lexical = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => lexical.push(prefix.as_os_str()),
            Component::RootDir => lexical.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if !lexical.pop() {
                    bail!("codex_home path escapes its filesystem root")
                }
            }
            Component::Normal(part) => lexical.push(part),
        }
    }

    let mut ancestor = lexical.as_path();
    while !ancestor.exists() {
        ancestor = ancestor
            .parent()
            .context("codex_home path has no existing ancestor")?;
    }
    let canonical = fs::canonicalize(ancestor)
        .with_context(|| format!("resolve codex_home ancestor {}", ancestor.display()))?;
    let suffix = lexical
        .strip_prefix(ancestor)
        .expect("ancestor was obtained from the same path");
    Ok(canonical.join(suffix))
}

/// Most macOS installations use a case-insensitive filesystem. A nonexistent
/// suffix cannot be canonicalized yet, so conservatively fold it for collision
/// checks. Linux keeps its native case-sensitive path semantics.
fn managed_home_comparison_identity(path: &Path) -> PathBuf {
    #[cfg(target_os = "macos")]
    {
        PathBuf::from(path.to_string_lossy().to_lowercase())
    }
    #[cfg(not(target_os = "macos"))]
    {
        path.to_owned()
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let config_path =
            fs::canonicalize(path).with_context(|| format!("resolve config {}", path.display()))?;
        let text = fs::read_to_string(&config_path)
            .with_context(|| format!("read {}", config_path.display()))?;
        let mut value: Self = toml::from_str(&text).context("parse config")?;
        let config_dir = config_path.parent().unwrap_or(Path::new("."));
        let state_dir = value
            .proxy
            .state_dir
            .take()
            .unwrap_or_else(|| PathBuf::from("state"));
        value.proxy.state_dir = Some(if state_dir.is_absolute() {
            state_dir
        } else {
            config_dir.join(state_dir)
        });
        for account in value.accounts.values_mut() {
            if let AccountConfig::CodexHome { path } | AccountConfig::ClaudeHome { path } = account
            {
                if path.as_os_str().is_empty() {
                    bail!("codex_home account path must not be empty")
                }
                if !path.is_absolute() {
                    *path = config_dir.join(&*path);
                }
                *path = normalize_codex_home(path)?;
            }
        }
        value.validate()?;
        Ok(value)
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(host) = &self.proxy.codex_app_server {
            if !cfg!(unix) {
                bail!("The hosted Codex app-server requires Unix sockets");
            }
            if [&host.root, &host.claude, &host.codex, &host.plugin_home]
                .into_iter()
                .chain(host.plugin_executable.iter())
                .any(|path| !path.is_absolute())
            {
                bail!("proxy.codex_app_server requires absolute paths");
            }
            if host
                .path
                .as_ref()
                .is_some_and(|path| path.is_empty() || path.contains('\0'))
            {
                bail!("proxy.codex_app_server.path must be a usable search path");
            }
            let mut providers = std::collections::HashSet::new();
            let mut roots = std::collections::HashSet::new();
            for acp in &host.dedicated_acp {
                acp.validate()?;
                let root = acp
                    .dedicated_root
                    .as_ref()
                    .context("Dedicated ACP is missing its state directory")?;
                if root == &host.root
                    || !roots.insert(root)
                    || !providers.insert(&acp.agent.provider_id)
                {
                    bail!(
                        "Duplicate dedicated ACP root or provider: {}",
                        acp.agent.provider_id
                    );
                }
            }
        }
        if self.proxy.upstream != CANONICAL_UPSTREAM {
            bail!(
                "proxy.upstream must be exactly {CANONICAL_UPSTREAM}; custom upstreams cannot safely receive account credentials"
            )
        }
        if self.proxy.installation_secret.len() < 16 {
            bail!("proxy.installation_secret must be at least 16 characters")
        }
        if self.proxy.affinity_key.len() < 32 {
            bail!("proxy.affinity_key must be at least 32 characters")
        }
        if !(1..=100).contains(&self.proxy.switch_at) {
            bail!("proxy.switch_at must be 1..=100")
        }
        if self.proxy.max_bridge_sessions == 0 {
            bail!("proxy.max_bridge_sessions must be greater than zero")
        }
        if self.proxy.bridge_idle_seconds == 0 {
            bail!("proxy.bridge_idle_seconds must be greater than zero")
        }
        if self.proxy.bridge_admission_timeout_millis == 0 {
            bail!("proxy.bridge_admission_timeout_millis must be greater than zero")
        }
        if self.accounts.len() > 512 {
            bail!("at most 512 accounts are supported")
        }
        let mut managed_homes: Vec<(&str, PathBuf, PathBuf)> = Vec::new();
        for (name, account) in &self.accounts {
            if name.len() > 256 {
                bail!("account name exceeds the 256-byte limit")
            }
            if let AccountConfig::CodexHome { path } | AccountConfig::ClaudeHome { path } = account
            {
                if path.as_os_str().is_empty() {
                    bail!("account {name} has an empty codex_home path")
                }
                if !path.is_absolute() {
                    bail!("account {name} codex_home path must be absolute after loading")
                }
                let identity = normalize_codex_home(path)
                    .with_context(|| format!("normalize account {name} codex_home"))?;
                let comparison_identity = managed_home_comparison_identity(&identity);
                for (other_name, other, other_comparison) in &managed_homes {
                    if comparison_identity == *other_comparison {
                        bail!(
                            "accounts {other_name} and {name} use the same codex_home {}",
                            identity.display()
                        )
                    }
                    if comparison_identity.starts_with(other_comparison)
                        || other_comparison.starts_with(&comparison_identity)
                    {
                        bail!(
                            "accounts {other_name} and {name} have overlapping codex_home paths ({} and {})",
                            other.display(),
                            identity.display()
                        )
                    }
                }
                managed_homes.push((name, identity, comparison_identity));
            }
        }
        if self.listeners.is_empty() {
            bail!("at least one listener is required")
        }
        if let Some(desktop) = &self.proxy.desktop {
            if desktop.address.ip() != std::net::Ipv4Addr::LOCALHOST || desktop.address.port() == 0
            {
                bail!("proxy.desktop.address must use 127.0.0.1 and a nonzero port")
            }
            if self
                .listeners
                .values()
                .any(|listener| listener.address == desktop.address)
            {
                bail!("proxy.desktop.address conflicts with a normal listener")
            }
            let pool = self
                .pools
                .get(&desktop.pool)
                .context("proxy.desktop references a missing pool")?;
            if pool.members.is_empty()
                || pool
                    .members
                    .iter()
                    .any(|member| !self.accounts.contains_key(member))
            {
                bail!("proxy.desktop pool must contain configured accounts")
            }
        }
        for (pool_name, pool) in &self.pools {
            let claude = self.is_claude_pool(pool_name);
            if pool.members.iter().any(|member| {
                self.accounts
                    .get(member)
                    .is_none_or(|account| account.is_claude() != claude)
            }) {
                bail!("pool {pool_name} must contain accounts from a single provider")
            }
            if claude
                && self
                    .proxy
                    .desktop
                    .as_ref()
                    .is_some_and(|listener| &listener.pool == pool_name)
            {
                bail!("the Codex Desktop listener cannot use a Claude pool")
            }
            if !pool.model_accounts.is_empty()
                && !claude
                && self.proxy.responses_websocket_mode == ResponsesWebsocketMode::Raw
            {
                bail!(
                    "pool {pool_name} model_accounts requires responses_websocket_mode = http_bridge or direct; raw WebSockets cannot inspect model IDs"
                )
            }
            for (model, account) in &pool.model_accounts {
                if model.trim().is_empty() {
                    bail!("pool {pool_name} has an empty model ID in model_accounts")
                }
                if model.len() > 512 {
                    bail!("pool {pool_name} model ID exceeds the 512-byte limit")
                }
                if !self.accounts.contains_key(account) {
                    bail!("pool {pool_name} pins model {model} to missing account {account}")
                }
                if !pool.members.contains(account) {
                    bail!(
                        "pool {pool_name} pins model {model} to account {account}, which is not one of its members"
                    )
                }
            }
            if let Some(account) = &pool.models_account {
                if !self.accounts.contains_key(account) {
                    bail!(
                        "pool {pool_name} pins the model listing API to missing account {account}"
                    )
                }
                if !pool.members.contains(account) {
                    bail!(
                        "pool {pool_name} pins the model listing API to account {account}, which is not one of its members"
                    )
                }
            }
            if let Some(preserved) = &pool.preserved {
                if !pool.members.contains(preserved) {
                    bail!(
                        "pool {pool_name} preserves account {preserved}, which is not one of its members"
                    )
                }
                if pool.preferred.as_ref() == Some(preserved) {
                    bail!("pool {pool_name} cannot prefer and preserve the same account")
                }
            }
            if let Some(preferred) = &pool.preferred
                && !pool.members.contains(preferred)
            {
                bail!(
                    "pool {pool_name} prefers account {preferred}, which is not one of its members"
                )
            }
        }
        for (name, listener) in &self.listeners {
            if self
                .listeners
                .iter()
                .any(|(other_name, other)| other_name != name && other.address == listener.address)
            {
                bail!("listener {name} shares its address with another listener")
            }
            if self.is_claude_pool(&listener.pool) && !listener.address.ip().is_loopback() {
                bail!("Claude listener {name} must use a loopback address")
            }
            let pool = self.pools.get(&listener.pool).with_context(|| {
                format!("listener {name} references missing pool {}", listener.pool)
            })?;
            if pool.members.is_empty() {
                bail!("pool {} is empty", listener.pool)
            }
            for member in &pool.members {
                if !self.accounts.contains_key(member) {
                    bail!("pool {} references missing account {member}", listener.pool)
                }
            }
        }
        if let Some(desktop) = &self.proxy.claude_desktop {
            if !desktop.address.ip().is_loopback() || desktop.address.port() == 0 {
                bail!("proxy.claude_desktop.address must use loopback and a nonzero port");
            }
            if desktop.api_key.len() < 32
                || !desktop.api_key.bytes().all(|byte| byte.is_ascii_graphic())
            {
                bail!("proxy.claude_desktop.api_key must be at least 32 visible ASCII characters");
            }
            let addresses = self
                .listeners
                .values()
                .map(|listener| listener.address)
                .chain(self.proxy.desktop.iter().map(|listener| listener.address));
            if addresses
                .clone()
                .any(|address| addresses_conflict(address, desktop.address))
            {
                bail!("proxy.claude_desktop.address conflicts with another listener");
            }
            if let Some(upstream) = desktop.mlx_serve {
                if !upstream.ip().is_loopback() || upstream.port() == 0 {
                    bail!("proxy.claude_desktop.mlx_serve must use loopback and a nonzero port");
                }
                if addresses_conflict(desktop.address, upstream)
                    || addresses
                        .clone()
                        .any(|address| addresses_conflict(address, upstream))
                {
                    bail!("proxy.claude_desktop.mlx_serve points to a Comradex listener");
                }
            }
            if let Some(codex) = &desktop.codex {
                let pool = self
                    .pools
                    .get(&codex.pool)
                    .context("proxy.claude_desktop.codex references a missing pool")?;
                if pool.members.is_empty()
                    || pool.members.iter().any(|member| {
                        !matches!(
                            self.accounts.get(member),
                            Some(AccountConfig::CodexHome { .. })
                        )
                    })
                {
                    bail!(
                        "proxy.claude_desktop.codex pool must contain only managed Codex accounts"
                    );
                }
                if codex.models.is_empty()
                    || codex.models.iter().any(|(alias, model)| {
                        !valid_desktop_alias(alias, CLAUDE_DESKTOP_CODEX_PREFIX)
                            || model.trim().is_empty()
                            || model.len() > 512
                    })
                {
                    bail!(
                        "proxy.claude_desktop.codex.models requires {CLAUDE_DESKTOP_CODEX_PREFIX}… aliases and valid model IDs"
                    );
                }
            }
            for (alias, agent) in &desktop.acp {
                if !valid_desktop_alias(alias, CLAUDE_DESKTOP_ACP_PREFIX) {
                    bail!("proxy.claude_desktop.acp requires {CLAUDE_DESKTOP_ACP_PREFIX}… aliases");
                }
                if !agent.executable.is_absolute() || !agent.cwd.is_absolute() {
                    bail!(
                        "Claude Desktop ACP agent {alias} requires absolute executable and cwd paths"
                    );
                }
                if let Some(path) = &agent.path
                    && (path.contains('\0')
                        || std::env::split_paths(path).any(|dir| !dir.is_absolute()))
                {
                    bail!("Claude Desktop ACP agent {alias} requires absolute directories in path");
                }
                if agent.display_name.trim().is_empty()
                    || agent
                        .model
                        .as_ref()
                        .is_some_and(|model| model.trim().is_empty() || model.len() > 512)
                {
                    bail!(
                        "Claude Desktop ACP agent {alias} requires a display name and a valid optional model ID"
                    );
                }
            }
            if desktop.mlx_serve.is_none() && desktop.codex.is_none() && desktop.acp.is_empty() {
                bail!("proxy.claude_desktop requires mlx_serve, codex, or acp");
            }
        }
        Ok(())
    }

    pub fn snapshot_interval(&self) -> Duration {
        Duration::from_secs(self.proxy.snapshot_interval_seconds.max(1))
    }

    pub fn is_claude_pool(&self, name: &str) -> bool {
        self.pools
            .get(name)
            .and_then(|pool| pool.members.first())
            .and_then(|member| self.accounts.get(member))
            .is_some_and(AccountConfig::is_claude)
    }
}

fn valid_desktop_alias(alias: &str, prefix: &str) -> bool {
    alias.len() <= 128
        && alias.strip_prefix(prefix).is_some_and(|suffix| {
            !suffix.is_empty()
                && suffix
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        })
}

fn addresses_conflict(left: SocketAddr, right: SocketAddr) -> bool {
    left.port() == right.port()
        && (left.ip() == right.ip() || left.ip().is_unspecified() || right.ip().is_unspecified())
}

/// Atomically replace a configuration file only after the full loader accepts the candidate.
/// The temporary file lives beside the target so relative paths resolve from the same directory.
pub fn write_validated(path: &Path, text: &str) -> Result<()> {
    use std::io::Write;

    let parent = path.parent().unwrap_or(Path::new("."));
    let mut temp = tempfile::Builder::new()
        .suffix(".toml")
        .tempfile_in(parent)?;
    temp.write_all(text.as_bytes())?;
    temp.as_file().sync_all()?;
    Config::load(temp.path()).context("validate updated configuration")?;
    if let Ok(metadata) = fs::metadata(path) {
        temp.as_file().set_permissions(metadata.permissions())?;
    }
    temp.persist(path).map_err(|error| error.error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claude_pools_are_separate_loopback_only_and_not_codex_desktop() {
        let mut config: Config = toml::from_str(&config_text(None)).unwrap();
        config
            .accounts
            .insert("ada".into(), AccountConfig::ClaudeInbound);
        config
            .pools
            .get_mut("default")
            .unwrap()
            .members
            .push("ada".into());
        assert!(config.validate().is_err());
        config.pools.get_mut("default").unwrap().members = vec!["ada".into()];
        assert!(config.is_claude_pool("default"));
        assert!(config.validate().is_ok());
        config.listeners.get_mut("default").unwrap().address = "0.0.0.0:10101".parse().unwrap();
        assert!(config.validate().is_err());
        config.listeners.get_mut("default").unwrap().address = "127.0.0.1:10101".parse().unwrap();
        config.proxy.desktop = Some(ListenerConfig {
            address: "127.0.0.1:8000".parse().unwrap(),
            pool: "default".into(),
        });
        assert!(config.validate().is_err());
    }

    fn config_text(state_dir: Option<&str>) -> String {
        let state_dir = state_dir
            .map(|path| format!("state_dir = {path:?}\n"))
            .unwrap_or_default();
        format!(
            r#"[proxy]
installation_secret = "0123456789abcdef"
affinity_key = "0123456789abcdef0123456789abcdef"
{state_dir}
[listeners.default]
address = "127.0.0.1:10100"
pool = "default"

[pools.default]
members = ["caller"]

[accounts.caller]
kind = "inbound"
"#
        )
    }

    #[test]
    fn claude_desktop_codex_requires_an_opt_in_pool_of_managed_accounts() {
        let mut config: Config = toml::from_str(&config_text(None)).unwrap();
        assert!(config.proxy.claude_desktop.is_none());
        config.proxy.claude_desktop = Some(
            toml::from_str(
                r#"
            address = "127.0.0.1:10550"
            api_key = "fixture-secret-for-claude-desktop-only"
            [codex]
            pool = "default"
            [codex.models]
            claude-sonnet-gpt-example = "gpt-example"
        "#,
            )
            .unwrap(),
        );
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("managed Codex accounts")
        );
        let directory = tempfile::tempdir().unwrap();
        config.accounts.insert(
            "caller".into(),
            AccountConfig::CodexHome {
                path: directory.path().join("codex"),
            },
        );
        assert!(config.validate().is_ok());
        config.proxy.claude_desktop.as_mut().unwrap().address = "127.0.0.1:10100".parse().unwrap();
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("conflicts")
        );
    }

    #[test]
    fn desktop_listener_is_opt_in_and_loopback_only() {
        let mut config: Config = toml::from_str(&config_text(None)).unwrap();
        assert!(config.proxy.desktop.is_none());
        for (address, valid) in [
            ("127.0.0.1:8000", true),
            ("127.0.0.1:4511", true),
            ("0.0.0.0:8000", false),
            ("127.0.0.1:0", false),
            ("127.0.0.1:10100", false),
        ] {
            config.proxy.desktop = Some(ListenerConfig {
                address: address.parse().unwrap(),
                pool: "default".into(),
            });
            assert_eq!(config.validate().is_ok(), valid, "{address}");
        }
    }

    #[test]
    fn weekly_usage_activation_requires_explicit_opt_in() {
        assert!(!ProxyConfig::default().auto_activate_weekly_usage);
        for (text, enabled) in [
            ("", false),
            ("auto_activate_weekly_usage = false", false),
            ("auto_activate_weekly_usage = true", true),
        ] {
            let config: ProxyConfig = toml::from_str(text).unwrap();
            assert_eq!(config.auto_activate_weekly_usage, enabled);
        }
    }

    #[test]
    fn weekly_usage_activation_logging_requires_separate_opt_in() {
        assert!(!ProxyConfig::default().log_weekly_usage_activation);
        for (text, enabled) in [
            ("", false),
            ("auto_activate_weekly_usage = true", false),
            ("log_weekly_usage_activation = false", false),
            ("log_weekly_usage_activation = true", true),
        ] {
            let config: ProxyConfig = toml::from_str(text).unwrap();
            assert_eq!(config.log_weekly_usage_activation, enabled);
        }
    }

    #[test]
    fn direct_is_the_default_websocket_mode() {
        assert_eq!(
            ProxyConfig::default().responses_websocket_mode,
            ResponsesWebsocketMode::Direct
        );
        assert_eq!(
            toml::from_str::<ProxyConfig>("")
                .unwrap()
                .responses_websocket_mode,
            ResponsesWebsocketMode::Direct
        );
        assert_eq!(
            toml::from_str::<ProxyConfig>("responses_websocket_mode = \"http_bridge\"")
                .unwrap()
                .responses_websocket_mode,
            ResponsesWebsocketMode::HttpBridge
        );
        assert_eq!(ProxyConfig::default().max_bridge_sessions, 256);
        assert_eq!(ProxyConfig::default().bridge_idle_seconds, 900);
        assert_eq!(
            ProxyConfig::default().bridge_admission_timeout_millis,
            2_000
        );
    }

    #[test]
    fn relative_state_dir_is_resolved_from_config_directory() {
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("nested");
        fs::create_dir_all(&config_dir).unwrap();
        let path = config_dir.join("comradex.toml");
        fs::write(&path, config_text(Some("state/custom"))).unwrap();

        let config = Config::load(&path).unwrap();
        assert_eq!(
            config.proxy.state_dir.unwrap(),
            fs::canonicalize(&config_dir).unwrap().join("state/custom")
        );
    }

    #[test]
    fn default_state_dir_is_resolved_from_config_directory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        fs::write(&path, config_text(None)).unwrap();

        let config = Config::load(&path).unwrap();
        assert_eq!(
            config.proxy.state_dir.unwrap(),
            fs::canonicalize(dir.path()).unwrap().join("state")
        );
    }

    #[test]
    fn relative_account_home_is_resolved_from_config_directory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        let text = config_text(None)
            .replace("members = [\"caller\"]", "members = [\"managed\"]")
            .replace(
                "[accounts.caller]\nkind = \"inbound\"",
                "[accounts.managed]\nkind = \"codex_home\"\npath = \"accounts/managed\"",
            );
        fs::write(&path, text).unwrap();

        let config = Config::load(&path).unwrap();
        let AccountConfig::CodexHome { path: account_home } = &config.accounts["managed"] else {
            panic!("managed account kind changed")
        };
        assert_eq!(
            account_home,
            &fs::canonicalize(dir.path())
                .unwrap()
                .join("accounts/managed")
        );
    }

    #[test]
    fn preferred_account_must_be_a_pool_member() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        let text = config_text(None).replace(
            "members = [\"caller\"]",
            "members = [\"caller\"]\npreferred = \"missing\"",
        );
        fs::write(&path, text).unwrap();
        let error = Config::load(&path).unwrap_err();
        assert!(error.to_string().contains("not one of its members"));
    }

    #[test]
    fn account_pins_default_to_unset_and_round_trip() {
        let mut config: Config = toml::from_str(&config_text(None)).unwrap();
        let pool = config.pools.get_mut("default").unwrap();
        assert!(pool.model_accounts.is_empty());
        assert!(pool.models_account.is_none());
        let serialized = toml::to_string(pool).unwrap();
        assert!(!serialized.contains("model_accounts"));
        assert!(!serialized.contains("models_account"));

        pool.model_accounts
            .insert("gpt-example".into(), "caller".into());
        pool.models_account = Some("caller".into());
        config.validate().unwrap();
        let decoded: Config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(
            decoded.pools["default"].model_accounts["gpt-example"],
            "caller"
        );
        assert_eq!(
            decoded.pools["default"].models_account.as_deref(),
            Some("caller")
        );
    }

    #[test]
    fn account_pins_require_existing_pool_members_and_nonempty_models() {
        for listing in [false, true] {
            for configured in [false, true] {
                let mut config: Config = toml::from_str(&config_text(None)).unwrap();
                if configured {
                    config
                        .accounts
                        .insert("outside".into(), AccountConfig::Inbound);
                }
                let pool = config.pools.get_mut("default").unwrap();
                if listing {
                    pool.models_account = Some("outside".into());
                } else {
                    pool.model_accounts
                        .insert("gpt-example".into(), "outside".into());
                }
                let error = config.validate().unwrap_err().to_string();
                assert!(error.contains(if configured {
                    "not one of its members"
                } else {
                    "missing account"
                }));
            }
        }
        for model in ["", " \t"] {
            let mut config: Config = toml::from_str(&config_text(None)).unwrap();
            config
                .pools
                .get_mut("default")
                .unwrap()
                .model_accounts
                .insert(model.into(), "caller".into());
            assert!(
                config
                    .validate()
                    .unwrap_err()
                    .to_string()
                    .contains("empty model ID")
            );
        }
        let mut config: Config = toml::from_str(&config_text(None)).unwrap();
        config
            .pools
            .get_mut("default")
            .unwrap()
            .model_accounts
            .insert("x".repeat(513), "caller".into());
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("512-byte limit")
        );
    }

    #[test]
    fn model_pins_require_a_model_aware_websocket_mode() {
        let mut config: Config = toml::from_str(&config_text(None)).unwrap();
        config.proxy.responses_websocket_mode = ResponsesWebsocketMode::Raw;
        config.pools.get_mut("default").unwrap().models_account = Some("caller".into());
        config.validate().unwrap();
        config
            .pools
            .get_mut("default")
            .unwrap()
            .model_accounts
            .insert("gpt-example".into(), "caller".into());
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("http_bridge or direct")
        );
        for mode in [
            ResponsesWebsocketMode::HttpBridge,
            ResponsesWebsocketMode::Direct,
        ] {
            config.proxy.responses_websocket_mode = mode;
            config.validate().unwrap();
        }
    }

    #[test]
    fn preserved_account_must_be_a_member_and_cannot_be_preferred() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        for settings in [
            "preserved = \"missing\"",
            "preserved = \"caller\"\npreferred = \"caller\"",
        ] {
            let text = config_text(None).replace(
                "members = [\"caller\"]",
                &format!("members = [\"caller\"]\n{settings}"),
            );
            fs::write(&path, text).unwrap();
            assert!(Config::load(&path).is_err());
        }
    }

    #[test]
    fn empty_account_home_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        let text = config_text(None)
            .replace("members = [\"caller\"]", "members = [\"managed\"]")
            .replace(
                "[accounts.caller]\nkind = \"inbound\"",
                "[accounts.managed]\nkind = \"codex_home\"\npath = \"\"",
            );
        fs::write(&path, text).unwrap();

        let error = Config::load(&path).unwrap_err();
        assert!(error.to_string().contains("must not be empty"));
    }

    fn two_managed_accounts_text(first: &Path, second: &Path) -> String {
        config_text(None)
            .replace(
                "members = [\"caller\"]",
                "members = [\"first\", \"second\"]",
            )
            .replace(
                "[accounts.caller]\nkind = \"inbound\"",
                &format!(
                    "[accounts.first]\nkind = \"codex_home\"\npath = {:?}\n\n[accounts.second]\nkind = \"codex_home\"\npath = {:?}",
                    first, second
                ),
            )
    }

    #[test]
    fn lexical_account_home_alias_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        let first = dir.path().join("accounts/one");
        let second = dir.path().join("accounts/other/../one");
        fs::write(&path, two_managed_accounts_text(&first, &second)).unwrap();

        let error = Config::load(&path).unwrap_err();
        assert!(error.to_string().contains("same codex_home"));
        assert!(error.to_string().contains("first"));
        assert!(error.to_string().contains("second"));
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_account_home_alias_is_rejected() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let real_parent = dir.path().join("real");
        fs::create_dir_all(real_parent.join("account")).unwrap();
        let alias_parent = dir.path().join("alias");
        symlink(&real_parent, &alias_parent).unwrap();
        let path = dir.path().join("comradex.toml");
        fs::write(
            &path,
            two_managed_accounts_text(&real_parent.join("account"), &alias_parent.join("account")),
        )
        .unwrap();

        let error = Config::load(&path).unwrap_err();
        assert!(error.to_string().contains("same codex_home"));
    }

    #[test]
    fn nested_account_homes_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        let first = dir.path().join("accounts/one");
        let second = first.join("nested");
        fs::write(&path, two_managed_accounts_text(&first, &second)).unwrap();

        let error = Config::load(&path).unwrap_err();
        assert!(error.to_string().contains("overlapping codex_home"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn nonexistent_case_folded_account_home_alias_is_rejected_on_macos() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        let first = dir.path().join("accounts/Profile");
        let second = dir.path().join("accounts/profile");
        fs::write(&path, two_managed_accounts_text(&first, &second)).unwrap();

        let error = Config::load(&path).unwrap_err();
        assert!(error.to_string().contains("same codex_home"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn nonexistent_case_distinct_account_homes_remain_valid_on_linux() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        let first = dir.path().join("accounts/Profile");
        let second = dir.path().join("accounts/profile");
        fs::write(&path, two_managed_accounts_text(&first, &second)).unwrap();

        Config::load(&path).unwrap();
    }

    #[test]
    fn arbitrary_upstream_host_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        let text = config_text(None).replace(
            "[proxy]\n",
            "[proxy]\nupstream = \"https://example.com/backend-api/codex\"\n",
        );
        fs::write(&path, text).unwrap();

        let error = Config::load(&path).unwrap_err();
        assert!(error.to_string().contains(CANONICAL_UPSTREAM));
        assert!(error.to_string().contains("account credentials"));
    }

    #[test]
    fn cleartext_canonical_upstream_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("comradex.toml");
        let text = config_text(None).replace(
            "[proxy]\n",
            "[proxy]\nupstream = \"http://chatgpt.com/backend-api/codex\"\n",
        );
        fs::write(&path, text).unwrap();

        let error = Config::load(&path).unwrap_err();
        assert!(error.to_string().contains(CANONICAL_UPSTREAM));
        assert!(error.to_string().contains("account credentials"));
    }
}
