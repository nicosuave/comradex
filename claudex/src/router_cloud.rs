//! Opt-in cloud sessions for the local desktop router.
//! A cloud id must never fall through to a local harness, including on cold resume.
#[path = "cloud_claude_log.rs"]
mod claude_log;
#[path = "cloud_cli.rs"]
mod cli;
#[path = "cloud_desktop.rs"]
mod desktop;
#[path = "cloud_ops.rs"]
pub(super) mod ops;
pub use cli::CloudCommand;
pub(super) use cli::uncertain;
pub(super) use desktop::{picker_provider, selected};

use super::{Input, MAX_FRAME, error};
use crate::{
    protocol, server,
    store::{Record, Settings},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::{OnceCell, Semaphore, mpsc},
    time::timeout,
};

use sha2::{Digest, Sha256};
const TTL: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Provider {
    Codex,
    Claude,
}

impl Provider {
    pub(super) fn key(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
        }
    }
    fn model_provider(self) -> &'static str {
        match self {
            Self::Codex => "openai",
            Self::Claude => "anthropic",
        }
    }
    pub(super) fn valid(self, id: &str) -> bool {
        match self {
            Self::Codex => uuid::Uuid::parse_str(id).is_ok(),
            Self::Claude => id
                .strip_prefix("session_")
                .or_else(|| id.strip_prefix("cse_"))
                .is_some_and(|s| {
                    !s.is_empty()
                        && s.len() <= 128
                        && s.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                }),
        }
    }
}

// Desktop validates included/excluded ids as UUIDs. Keep the provider id out
// of local routing and resolve it only against the configured reader's catalog.
impl Provider {
    fn prefix(self) -> [u8; 4] {
        match self {
            Self::Codex => [0xc1, 0x0d, 0x00, 1],
            Self::Claude => [0xc1, 0x0d, 0x00, 2],
        }
    }
    pub(super) fn public_id(self, raw: &str) -> String {
        let digest = Sha256::digest(raw.as_bytes());
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest[..16]);
        bytes[..4].copy_from_slice(&self.prefix());
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        uuid::Uuid::from_bytes(bytes).to_string()
    }
    fn from_params(p: &Value) -> Option<Self> {
        let id = uuid::Uuid::parse_str(p["threadId"].as_str()?).ok()?;
        [Self::Codex, Self::Claude]
            .into_iter()
            .find(|k| id.get_version_num() == 8 && id.as_bytes().starts_with(&k.prefix()))
    }
}
pub(super) fn is_cloud(p: &Value) -> bool {
    Provider::from_params(p).is_some()
}

#[derive(Clone)]
pub(super) struct Entry {
    principal: Option<String>,
    native: String,
    pub(super) row: Value,
}

#[derive(Clone, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    pub(super) cwd: PathBuf,
    pub(super) codex: Option<PathBuf>,
    pub(super) codex_cli: Option<PathBuf>,
    pub(super) claude: Option<PathBuf>,
    pub(super) claude_cli: Option<PathBuf>,
    #[serde(default)]
    pub(super) writable: bool,
    #[serde(default)]
    pub(super) delegation: bool,
    #[serde(default)]
    pub(super) remote_control: bool,
    pub(super) repo: Option<String>,
    pub(super) environment: Option<String>,
    pub(super) claude_repo: Option<PathBuf>,
    claude_auto_import: Option<bool>,
    #[serde(skip)]
    aliases: desktop::Aliases,
    // Only persistent connections cache history. Pin those connections to
    // the helper's opaque workspace/user identity before the first request.
    #[serde(skip)]
    principal: Option<Arc<OnceCell<String>>>,
    #[serde(skip)]
    expected_principal: Option<String>,
}

pub(super) fn config_path() -> Option<PathBuf> {
    std::env::var_os("COMRADEX_CLOUD_HISTORY").map(PathBuf::from)
}

impl Config {
    async fn identity(&self) -> Result<String> {
        let path = self
            .codex
            .as_deref()
            .context("Codex Cloud reader disabled")?;
        let identity = run(path, &["identity"], 10).await.context(
            "Cannot verify the Codex account. Check sign-in and rebuild the Cloud helper",
        )?;
        Ok(identity["principal"]
            .as_str()
            .filter(|tag| tag.len() == 64 && tag.bytes().all(|c| c.is_ascii_hexdigit()))
            .context("Invalid Codex Cloud identity")?
            .to_owned())
    }

    pub(super) fn bind_account(&mut self, tag: Option<&str>) -> Result<()> {
        if let Some(tag) = tag {
            ensure!(
                self.bound_account().is_none_or(|current| current == tag),
                "Codex account changed. Restore the original login to continue this agent"
            );
            self.expected_principal = Some(tag.to_owned());
        }
        Ok(())
    }

    pub(super) fn bound_account(&self) -> Option<&str> {
        self.principal.as_ref()?.get().map(String::as_str)
    }

    pub(super) async fn codex_principal(&self) -> Result<Option<&str>> {
        let Some(cell) = &self.principal else {
            return Ok(None);
        };
        let tag = cell.get_or_try_init(|| self.identity()).await?;
        ensure!(
            self.expected_principal
                .as_ref()
                .is_none_or(|expected| tag == expected),
            "Restore the original Codex login to continue this agent"
        );
        Ok(Some(tag))
    }

    // On cache hits there is no read RPC to check the pinned identity.
    pub(super) async fn verify_cached_account(&self) -> Result<()> {
        if let Some(bound) = self.codex_principal().await? {
            ensure!(
                self.identity().await? == bound,
                "Codex account changed. Reconnect to refresh cloud history"
            );
        }
        Ok(())
    }

    async fn codex_query(&self, args: &[&str], seconds: u64) -> Result<Value> {
        let path = self
            .codex
            .as_deref()
            .context("Codex Cloud reader disabled")?;
        invoke_with(
            path,
            args,
            seconds,
            None,
            None,
            None,
            None,
            self.codex_principal().await?,
        )
        .await
    }

    pub(super) fn auto_import(&self) -> bool {
        self.claude_auto_import.unwrap_or(true)
            && self.claude.is_none()
            && self.claude_cli.is_some()
            && self.claude_repo.is_some()
    }

    pub(super) fn reader(&self, provider: Provider) -> Option<Reader<'_>> {
        match provider {
            Provider::Codex => self.codex.as_ref().map(|_| Reader::Codex(self)),
            Provider::Claude => match self.claude.as_deref() {
                Some(path) => Some(Reader::Raw(path)),
                None => self.claude_cli.as_ref().map(|_| Reader::Claude(self, None)),
            },
        }
    }

    pub(super) async fn read_turns(&self, provider: Provider, id: &str) -> Result<Vec<Value>> {
        ensure!(provider.valid(id), "Expected a native cloud session ID");
        self.reader(provider)
            .context("Cloud reader disabled")?
            .turns(id)
            .await
    }

    pub(super) fn load(path: PathBuf) -> Result<Self> {
        ensure!(
            path.is_absolute(),
            "expected absolute cloud history config path"
        );
        let mut cfg: Self = toml::from_str(&std::fs::read_to_string(&path)?)?;
        ensure!(
            cfg.cwd.is_absolute() && cfg.cwd.is_dir(),
            "expected absolute cloud display directory"
        );
        ensure!(
            cfg.codex.is_some()
                || cfg.codex_cli.is_some()
                || cfg.claude.is_some()
                || cfg.claude_cli.is_some(),
            "no cloud executables"
        );
        for path in [
            cfg.codex.as_ref(),
            cfg.codex_cli.as_ref(),
            cfg.claude.as_ref(),
            cfg.claude_cli.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            ensure!(
                path.is_absolute() && path.is_file(),
                "expected absolute reader path"
            );
        }
        ensure!(
            cfg.repo.is_none() || cfg.environment.is_none(),
            "Specify a Codex repository or an environment, not both"
        );
        if let Some(repo) = &cfg.claude_repo {
            ensure!(
                repo.is_absolute() && repo.is_dir(),
                "Expected an absolute Claude repository directory"
            );
        }
        ensure!(
            cfg.claude_auto_import != Some(true) || cfg.auto_import(),
            "claude_auto_import requires claude_cli and claude_repo without an external reader"
        );
        cfg.aliases = desktop::Aliases::open(path)?;
        Ok(cfg)
    }
}

pub(super) struct History {
    pub(super) config: Config,
    sessions: desktop::Sessions,
    writes: tokio_util::task::TaskTracker,
    shutdown: tokio_util::sync::CancellationToken,
    rows: Vec<Entry>,
    refreshing: bool,
    rechecking: bool,
    updated: Option<Instant>,
    permits: Arc<Semaphore>,
    // Share one immutable snapshot across Desktop's parallel page requests.
    opened: Option<(String, Instant, Arc<OnceCell<Record>>)>,
}

impl History {
    pub(super) fn configured(remote: bool) -> Option<Self> {
        let path = config_path()?;
        match Config::load(path) {
            Ok(config) => Self::for_connection(config, remote),
            Err(_) => {
                eprintln!(
                    "comradex: invalid COMRADEX_CLOUD_HISTORY configuration; cloud history disabled"
                );
                None
            }
        }
    }
    fn for_connection(config: Config, remote: bool) -> Option<Self> {
        (!remote || config.remote_control).then(|| Self::new(config))
    }

    pub(super) fn new(mut config: Config) -> Self {
        config.principal = Some(Arc::new(OnceCell::new()));
        Self {
            config,
            sessions: Default::default(),
            writes: tokio_util::task::TaskTracker::new(),
            shutdown: Default::default(),
            rows: vec![],
            refreshing: false,
            rechecking: false,
            updated: None,
            permits: Arc::new(Semaphore::new(4)),
            opened: None,
        }
    }
    // A delegated launch has an authoritative native ID even before the
    // provider lists it. Preserve its placement and honor this connection's
    // reader and write settings, which may differ from the launching window.
    pub(super) fn delegated(&self, agent: &crate::delegation::Agent) -> Option<Entry> {
        let run = agent.cloud.as_ref()?;
        let provider = Provider::from_params(&json!({"threadId":agent.id}))?;
        self.config.reader(provider)?;
        if run
            .principal
            .as_deref()
            .zip(self.config.bound_account())
            .is_some_and(|(a, b)| a != b)
            || !provider.valid(&run.session)
            || provider.public_id(&run.session) != agent.id
        {
            return None;
        }
        let mut row = agent.thread.clone();
        agent.decorate(&mut row);
        row["canAcceptDirectInput"] = json!(self.config.can_send(provider));
        Some(Entry {
            principal: run.principal.clone(),
            native: run.session.clone(),
            row,
        })
    }

    fn matches(&self, p: &Value) -> bool {
        let cwd = json!(self.config.cwd);
        (p["cwd"].is_null()
            || p["cwd"] == cwd
            || p["cwd"].as_array().is_some_and(|dirs| dirs.contains(&cwd)))
            && p["archived"] != true
            && p["currentAccountOnly"] != true
            && [
                "parentThreadId",
                "ancestorThreadId",
                "attachedToThreadId",
                "projectId",
                "sectionId",
            ]
            .iter()
            .all(|&k| p[k].is_null())
            && passes(&p["sourceKinds"], &json!("appServer"))
    }
    pub(super) fn visible<'a>(&'a self, p: &'a Value) -> impl Iterator<Item = &'a Value> {
        let enabled = self.matches(p);
        let needle = p["searchTerm"].as_str().unwrap_or_default().to_lowercase();
        self.rows.iter().map(|entry| &entry.row).filter(move |row| {
            enabled
                && passes(&p["modelProviders"], &row["modelProvider"])
                && passes(&p["originators"], &row["originator"])
                && (needle.is_empty()
                    || ["name", "preview"].iter().any(|&key| {
                        row[key]
                            .as_str()
                            .is_some_and(|v| v.to_lowercase().contains(&needle))
                    }))
        })
    }
    pub(super) fn refresh(&mut self, p: &Value, tx: Option<&mpsc::Sender<Input>>) -> bool {
        if !self.matches(p) {
            return false;
        }
        let fresh = self.updated.is_some_and(|at| at.elapsed() < TTL);
        if fresh && self.config.bound_account().is_none() {
            return false;
        }
        if self.refreshing {
            return true;
        }
        let Some(tx) = tx.cloned() else { return false };
        self.refreshing = true;
        let config = self.config.clone();
        self.rechecking = fresh;
        if fresh {
            // Reuse catalog rows only after checking that the helper is still
            // signed in to this connection's original account.
            let mut rows = self.rows.clone();
            tokio::spawn(async move {
                if config.verify_cached_account().await.is_err() {
                    rows.retain(|e| {
                        Provider::from_params(&json!({"threadId":e.row["id"]}))
                            != Some(Provider::Codex)
                    });
                }
                let _ = tx.send(Input::CloudCatalog(rows)).await;
            });
            return true;
        }
        tokio::spawn(async move {
            let (mut rows, claude) = tokio::join!(
                catalog(&config, Provider::Codex),
                catalog(&config, Provider::Claude)
            );
            rows.extend(claude);
            let _ = tx.send(Input::CloudCatalog(rows)).await;
        });
        true
    }
    pub(super) fn update(&mut self, rows: Vec<Entry>) {
        self.rows = rows;
        if !self.rechecking {
            self.updated = Some(Instant::now());
        }
        self.rechecking = false;
        self.refreshing = false;
    }
    pub(super) fn request(
        &mut self,
        client: mpsc::Sender<Value>,
        message: Value,
        agent: Option<Entry>,
    ) {
        let p = &message["params"];
        let rpc_id = message["id"].clone();
        let id = &p["threadId"];
        let method = message["method"].as_str().unwrap_or_default();
        if method == "thread/start" {
            self.start(client, message);
            return;
        }
        let Some(provider) = Provider::from_params(p) else {
            let _ = client.try_send(error(
                rpc_id,
                "Start a new chat to change cloud execution target",
            ));
            return;
        };
        if self.config.reader(provider).is_none() {
            let _ = client.try_send(error(rpc_id, "Unknown cloud thread or reader disabled"));
            return;
        };
        if method == "thread/unsubscribe" {
            if self
                .opened
                .as_ref()
                .is_some_and(|(key, _, _)| id == key.as_str())
            {
                self.opened = None;
            }
            let status = if self.sessions.remove(id.as_str().unwrap()) {
                "unsubscribed"
            } else {
                "notSubscribed"
            };
            let _ = client.try_send(protocol::response(rpc_id, json!({"status":status})));
            return;
        }
        if method.starts_with("thread/queue/") && method != "thread/queue/add" {
            let _ = client.try_send(error(
                rpc_id,
                "Hosted queues cannot be listed or edited here. Check the provider's cloud session",
            ));
            return;
        }
        if method == "thread/resume"
            && let Err(failure) = desktop::validate_settings(p, provider)
        {
            let _ = client.try_send(error(rpc_id, failure.to_string()));
            return;
        }
        if self.config.can_send(provider)
            && matches!(
                method,
                "turn/start"
                    | "turn/steer"
                    | "turn/interrupt"
                    | "thread/queue/add"
                    | "thread/settings/update"
            )
        {
            self.write(provider, client, message);
            return;
        }
        if !matches!(
            method,
            "thread/read"
                | "thread/resume"
                | "thread/turns/list"
                | "thread/items/list"
                | "thread/items/read"
                | "thread/images/read"
                | "thread/metadata/list"
        ) || !p["history"].is_null()
            || !p["path"].is_null()
        {
            let _ = client.try_send(error(
                rpc_id,
                "Unsupported cloud operation or writes are disabled",
            ));
            return;
        }
        let key = id.as_str().unwrap();
        if let Some(draft) = self.sessions.draft(key) {
            let _ = client.try_send(snapshot(&draft, &message));
            return;
        }
        let Ok(permit) = self.permits.clone().try_acquire_owned() else {
            let _ = client.try_send(error(rpc_id, "Cloud history reader busy; retry"));
            return;
        };
        let resume = if method == "thread/resume" && self.config.can_send(provider) {
            match self.sessions.reserve(key) {
                Ok(resume) => Some(resume),
                Err(failure) => {
                    let _ = client.try_send(error(rpc_id, failure.to_string()));
                    return;
                }
            }
        } else {
            None
        };
        let metadata_only = method == "thread/read" && p["includeTurns"] != true;
        let cell = if metadata_only {
            Arc::new(OnceCell::new())
        } else {
            if matches!(method, "thread/read" | "thread/resume")
                || self
                    .opened
                    .as_ref()
                    .is_some_and(|(key, at, _)| id != key.as_str() || at.elapsed() >= TTL)
            {
                self.opened = None;
            }
            self.opened
                .get_or_insert_with(|| {
                    (
                        id.as_str().unwrap().into(),
                        Instant::now(),
                        Arc::new(OnceCell::new()),
                    )
                })
                .2
                .clone()
        };
        let entry = agent
            .or_else(|| self.rows.iter().find(|e| e.row["id"] == *id).cloned())
            .or_else(|| {
                self.config
                    .aliases
                    .entry(&self.config, provider, id.as_str().unwrap())
            });
        let mut config = self.config.clone();
        if let Err(failure) =
            config.bind_account(entry.as_ref().and_then(|e| e.principal.as_deref()))
        {
            let _ = client.try_send(error(rpc_id, failure.to_string()));
            return;
        }
        let cwd = self.config.cwd.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if provider == Provider::Codex
                && (metadata_only || cell.initialized())
                && let Err(failure) = config.verify_cached_account().await
            {
                let _ = client.send(error(rpc_id, failure.to_string())).await;
                return;
            }
            let load = async {
                let entry = match entry {
                    Some(entry) => entry,
                    None => catalog(&config, provider)
                        .await
                        .into_iter()
                        .find(|e| e.row["id"] == message["params"]["threadId"])
                        .context("Cloud thread not found in reader catalog")?,
                };
                let raw = entry.native;
                let cwd = entry.row["cwd"].as_str().map(Path::new).unwrap_or(&cwd);
                let mut record = record_for(cwd, provider, &raw, Some(&entry.row));
                record.session_id = raw.clone();
                config.decorate(&mut record, provider);
                if !metadata_only {
                    record.turns = config.read_turns(provider, &raw).await?;
                    if record
                        .turns
                        .last()
                        .is_some_and(|turn| turn["status"] == "inProgress")
                    {
                        record.thread["status"] = json!({"type":"active","activeFlags":[]});
                    }
                }
                Ok::<_, anyhow::Error>(record)
            };
            let reply = tokio::select! {
                _=client.closed()=>return,
                result=cell.get_or_try_init(||load)=>match result {
                    Ok(record)=>snapshot(record,&message),
                    Err(failure)=>error(rpc_id, failure.to_string())
                }
            };
            match (resume, cell.get()) {
                (Some(resume), Some(record)) if reply.get("result").is_some() => {
                    resume.finish(config, provider, record, client, reply).await;
                }
                (reservation, _) => {
                    drop(reservation);
                    let _ = client.send(reply).await;
                }
            }
        });
    }
}

fn passes(filter: &Value, value: &Value) -> bool {
    filter
        .as_array()
        .is_none_or(|v| v.is_empty() || v.contains(value))
}

// Only use a configured executable. Neither a thread id nor a remote cwd can select a command.
pub(super) enum Reader<'a> {
    Codex(&'a Config),
    Raw(&'a Path),
    Claude(&'a Config, Option<Box<claude_log::Client>>),
}

impl Reader<'_> {
    async fn turns(&mut self, id: &str) -> Result<Vec<Value>> {
        match self {
            Self::Codex(cfg) => codex_turns(cfg.codex_query(&["read", id], 90).await?, id),
            Self::Raw(path) => claude_turns(run(path, &["events", id, "--raw"], 90).await?, id),
            Self::Claude(cfg, client) => claude_log::read(cfg, client, id).await,
        }
    }
}

async fn run(path: &Path, args: &[&str], seconds: u64) -> Result<Value> {
    invoke(path, args, seconds, None).await
}

async fn invoke(path: &Path, args: &[&str], seconds: u64, prompt: Option<&str>) -> Result<Value> {
    invoke_with(path, args, seconds, prompt, None, None, None, None).await
}

#[allow(clippy::too_many_arguments)]
async fn invoke_with(
    path: &Path,
    args: &[&str],
    seconds: u64,
    prompt: Option<&str>,
    model: Option<&str>,
    effort: Option<&str>,
    expected_turn: Option<&str>,
    principal: Option<&str>,
) -> Result<Value> {
    let mut command = Command::new(path);
    let claude = args.starts_with(&["-p", "--cloud"]);
    if claude {
        cli::direct::subscription(&mut command);
        command.current_dir("/").args(["--setting-sources", "user"]);
    }
    command.args(args);
    for (key, value) in [
        ("COMRADEX_CLOUD_MODEL", model),
        ("COMRADEX_CLOUD_EFFORT", effort),
        ("COMRADEX_CLOUD_EXPECTED_TURN", expected_turn),
        ("COMRADEX_CLOUD_PRINCIPAL", principal),
    ] {
        if let Some(value) = value {
            command.env(key, value);
        } else {
            command.env_remove(key);
        }
    }
    let mut child = command
        .kill_on_drop(true)
        .env_remove(cli::ROUTINE_TOKEN)
        .stdin(if prompt.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("Cannot start configured cloud executable")?;
    let failed = |reason: &'static str| {
        if prompt.is_some() || args.first() == Some(&"interrupt") {
            cli::unconfirmed(reason)
        } else {
            anyhow::anyhow!(reason)
        }
    };
    timeout(Duration::from_secs(seconds), async {
        let mut bytes = Vec::new();
        let mut diagnostic = Vec::new();
        let mut stdin = child.stdin.take();
        let mut stdout = child
            .stdout
            .take()
            .unwrap()
            .take((MAX_FRAME * 2 + 1) as u64);
        let mut stderr = child.stderr.take().unwrap().take(4097);
        let write = async move {
            if let (Some(input), Some(text)) = (stdin.as_mut(), prompt) {
                input.write_all(text.as_bytes()).await?;
                input.shutdown().await?;
            }
            Ok::<_, std::io::Error>(())
        };
        // A helper can reject the request before reading stdin. Drain both
        // outputs even on a broken pipe so the definite rejection survives.
        let drain = async {
            stderr.read_to_end(&mut diagnostic).await?;
            tokio::io::copy(&mut stderr.into_inner(), &mut tokio::io::sink()).await
        };
        let read = async {
            stdout
                .read_to_end(&mut bytes)
                .await
                .map_err(|_| failed("Could not read cloud command output"))?;
            if bytes.len() > MAX_FRAME * 2 {
                return Err(failed("Cloud history exceeds the 64 MiB reader limit"));
            }
            Ok(())
        };
        let (written, _, _) = tokio::try_join!(async { Ok(write.await) }, read, async {
            drain
                .await
                .map_err(|_| failed("Could not read cloud command diagnostics"))
        })?;
        let status = child
            .wait()
            .await
            .map_err(|_| failed("Cloud command interrupted"))?;
        if !status.success() {
            if !claude
                && bytes.is_empty()
                && diagnostic.len() <= 4096
                && let Some(reason) = cli::rejection(&diagnostic)
            {
                bail!(reason);
            }
            return Err(failed(
                "Cloud command failed. Check the executable and sign-in",
            ));
        }
        written.map_err(|_| failed("Could not send the complete cloud prompt"))?;
        serde_json::from_slice(&bytes).map_err(|_| failed("Invalid cloud command output"))
    })
    .await
    .map_err(|_| failed("Cloud command timed out"))?
}

fn timestamp(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| {
            chrono::DateTime::parse_from_rfc3339(v.as_str()?)
                .ok()
                .map(|d| d.timestamp())
        })
        .filter(|t| *t >= 0)
}

async fn catalog(config: &Config, provider: Provider) -> Vec<Entry> {
    if config.reader(provider).is_none() {
        return vec![];
    }
    load_catalog(config, provider).await.unwrap_or_else(|_| {
        eprintln!("comradex: {} cloud list unavailable", provider.key());
        vec![]
    })
}

async fn load_catalog(config: &Config, provider: Provider) -> Result<Vec<Entry>> {
    let reader = config.reader(provider).context("Cloud reader disabled")?;
    config.aliases.refresh(provider).await?;
    let body = match reader {
        Reader::Codex(cfg) => cfg.codex_query(&["list"], 10).await?,
        Reader::Raw(path) => run(path, &["list", "--json"], 10).await?,
        Reader::Claude(..) => return Ok(config.aliases.claude_catalog(config)),
    };
    let field = if provider == Provider::Codex {
        "data"
    } else {
        "sessions"
    };
    ensure!(
        body["ok"] != false && body[field].is_array(),
        "Invalid cloud catalog"
    );
    Ok(catalog_rows(config, provider, &body))
}

fn catalog_rows(config: &Config, provider: Provider, body: &Value) -> Vec<Entry> {
    let mut seen = HashSet::new();
    let mut rows = vec![];
    let (field, key) = match provider {
        Provider::Codex => ("data", "id"),
        Provider::Claude => ("sessions", "session_id"),
    };
    let sessions = body[field]
        .as_array()
        .into_iter()
        .flatten()
        .map(|t| (t, key));
    // Claude lists routine runs separately from ordinary sessions.
    let runs = body["routines"]
        .as_array()
        .into_iter()
        .filter(|_| provider == Provider::Claude)
        .flatten()
        .flat_map(|r| r["runs"].as_array().into_iter().flatten())
        .map(|t| (t, "id"));
    for (t, key) in sessions.chain(runs) {
        let Some(id) = t[key].as_str().filter(|s| provider.valid(s)) else {
            continue;
        };
        if !seen.insert(id) {
            continue;
        }
        let mut row = record_for(&config.cwd, provider, id, None).view(false, false);
        let name = t["name"]
            .as_str()
            .or_else(|| t["title"].as_str())
            .or_else(|| t["preview"].as_str())
            .unwrap_or(id);
        row["name"] = json!(format!("[{} cloud] {name}", provider.key()));
        row["preview"] = json!(t["preview"].as_str().unwrap_or(name));
        if t["model"].is_string() {
            row["model"] = t["model"].clone();
        }
        let updated = timestamp(&t["updatedAt"])
            .or_else(|| timestamp(&t["last_activity"]))
            .or_else(|| timestamp(&t["last_event_at"]))
            .or_else(|| timestamp(&t["created_at"]))
            .unwrap_or(0);
        row["createdAt"] = json!(
            timestamp(&t["createdAt"])
                .or_else(|| timestamp(&t["created_at"]))
                .unwrap_or(updated)
        );
        row["updatedAt"] = json!(updated);
        row["recencyAt"] = json!(updated);
        row["canAcceptDirectInput"] = json!(config.can_send(provider));
        if let Some(alias) = config.aliases.public(provider, id) {
            row["id"] = json!(alias);
            row["sessionId"] = json!(alias);
        }
        rows.push(Entry {
            principal: None,
            native: id.to_owned(),
            row,
        });
    }
    rows
}

pub(super) fn record_for(cwd: &Path, k: Provider, id: &str, row: Option<&Value>) -> Record {
    let model = row.and_then(|r| r["model"].as_str()).unwrap_or("default");
    let mut record = Record::with_id(
        k.public_id(id),
        Settings::new(cwd.to_owned(), model.to_owned()),
        PathBuf::new(),
        &Value::Null,
        "comradex-cloud",
    );
    if let Some(row) = row {
        record.thread = row.clone();
    }
    record.thread["path"] = Value::Null;
    record.thread["status"] = json!({"type":"idle"});
    record.thread["modelProvider"] = json!(k.model_provider());
    record.thread["canAcceptDirectInput"] = json!(false);
    record
}

fn snapshot(record: &Record, message: &Value) -> Value {
    let id = message["id"].clone();
    let p = &message["params"];
    let result = match message["method"].as_str() {
        Some("thread/read") => {
            Ok(json!({"thread":record.view(p["includeTurns"]==true,true),"readState":null}))
        }
        Some("thread/resume") => {
            let mut result = record.response(p["excludeTurns"] != true, true);
            result["modelProvider"] = if record.thread["canAcceptDirectInput"] == true {
                json!(record.settings.model)
            } else {
                record.thread["modelProvider"].clone()
            };
            server::resume_pages(record, p, &mut result).map(|_| result)
        }
        Some("thread/turns/list") => server::turns_page(record, p),
        Some("thread/items/list") => server::items_page(record, p),
        Some("thread/items/read") => server::read_items(record, p),
        Some("thread/images/read") => server::read_image(record, p),
        Some("thread/metadata/list") => server::metadata_page(record, p),
        _ => return error(id, "Unsupported cloud history request"),
    };
    match result {
        Ok(result) => {
            let response = protocol::response(id.clone(), result);
            if serde_json::to_vec(&response).is_ok_and(|bytes| bytes.len() <= MAX_FRAME) {
                response
            } else {
                error(
                    id,
                    "Cloud reply exceeds 32 MiB; request smaller pages using thread/items/list",
                )
            }
        }
        Err(e) => e.response(id),
    }
}

fn codex_turns(mut body: Value, id: &str) -> Result<Vec<Value>> {
    ensure!(body["id"] == id, "Cloud reader returned a different thread");
    let turns: Vec<Value> =
        serde_json::from_value(body["turns"].take()).context("Missing Cloud turns")?;
    for t in &turns {
        ensure!(
            t["id"].is_string()
                && t["items"].as_array().is_some_and(|items| items
                    .iter()
                    .all(|i| i["id"].is_string() && i["type"].is_string())),
            "Invalid Cloud turn"
        );
    }
    Ok(turns)
}

fn sequence(e: &Value) -> Option<u64> {
    e["sequence_num"]
        .as_u64()
        .or_else(|| e["sequence_num"].as_str()?.parse().ok())
}

// Parse raw events: the CLI's formatted view abbreviates tool inputs and outputs.
// This is transcript data only. Do not invoke the live translator, which can read local files.
fn claude_turns(mut body: Value, id: &str) -> Result<Vec<Value>> {
    ensure!(
        body["ok"] == true && body["session_id"] == id,
        "Claude reader returned a different session or failed"
    );
    let mut raw = body["raw"].take();
    ensure!(
        raw["has_more"] != true
            && raw["truncated"] != true
            && raw["next_cursor"].as_str().is_none_or(str::is_empty),
        "Claude reader reported incomplete history"
    );
    let wrapped = raw.is_object();
    let mut events = if raw.is_array() {
        raw.take()
    } else if raw["data"].is_array() {
        raw["data"].take()
    } else {
        raw["events"].take()
    };
    let events = events.as_array_mut().context("Missing Claude events")?;
    if events.iter().all(|e| sequence(e).is_some()) {
        events.sort_by_key(sequence);
    } else if events.iter().all(|e| e["created_at"].is_string()) {
        events.sort_by(|a, b| a["created_at"].as_str().cmp(&b["created_at"].as_str()));
    } else if wrapped && events.first().is_some_and(|e| e["payload"].is_object()) {
        events.reverse();
    }
    let mut seen = HashSet::new();
    let mut turns: Vec<Value> = vec![];
    let mut tools = HashMap::<String, (usize, usize)>::new();
    for (n, envelope) in events.iter().enumerate() {
        let event = envelope
            .get("payload")
            .filter(|p| p.is_object())
            .unwrap_or(envelope);
        let kind = envelope["event_type"]
            .as_str()
            .or_else(|| event["type"].as_str())
            .unwrap_or_default();
        if !matches!(
            kind,
            "user" | "assistant" | "tool_use" | "tool_result" | "result"
        ) {
            continue;
        }
        let key = envelope["event_id"]
            .as_str()
            .or_else(|| event["uuid"].as_str())
            .or_else(|| envelope["id"].as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("event-{}", sequence(envelope).unwrap_or(n as u64)));
        if !seen.insert(key.clone()) {
            continue;
        }
        let time = timestamp(&envelope["created_at"]).or_else(|| timestamp(&event["timestamp"]));
        let content = event
            .pointer("/message/content")
            .or_else(|| event.get("content"))
            .or_else(|| event.get("text"));
        let blocks = match kind {
            "tool_use" | "tool_result" => vec![event.clone()],
            // Diagnostics belong to the turn error. Treating them as replies
            // shifts every subsequent match against a native transcript.
            "result" if event["is_error"] == true => vec![],
            "result" => vec![json!({"type":"text","text":event["result"]})],
            _ => match content {
                Some(Value::Array(blocks)) => blocks.clone(),
                Some(Value::String(text)) => vec![json!({"type":"text","text":text})],
                _ => continue,
            },
        };
        let prompt = kind == "user" && blocks.iter().any(|b| b["type"] != "tool_result");
        if turns.is_empty() || prompt {
            if let Some(last) = turns.last_mut()
                && last["status"] == "inProgress"
            {
                last["status"] = json!("completed");
            }
            let mut t = protocol::new_turn(&key, None);
            t["startedAt"] = json!(time);
            t["status"] = json!("inProgress");
            turns.push(t);
        }
        let ti = turns.len() - 1;
        if kind == "assistant"
            && matches!(
                event["message"]["stop_reason"].as_str(),
                Some("end_turn" | "stop_sequence" | "max_tokens")
            )
        {
            turns[ti]["status"] = json!("completed");
        }
        if kind == "result" {
            turns[ti]["status"] = json!("completed");
            turns[ti]["completedAt"] = json!(time);
            turns[ti]["durationMs"] = event["duration_ms"].clone();
            if event["interrupted"] == true {
                turns[ti]["status"] = json!("interrupted");
                continue;
            }
            if event["is_error"] == true {
                turns[ti]["status"] = json!("failed");
                let detail = event["result"]
                    .as_str()
                    .or_else(|| event["error"]["message"].as_str())
                    .unwrap_or("Claude cloud task failed")
                    .chars()
                    .take(4096)
                    .collect::<String>();
                turns[ti]["error"] =
                    json!({"message":detail,"additionalDetails":null,"codexErrorInfo":null});
            }
        }
        for (i, block) in blocks.iter().enumerate() {
            let item_id = format!("{key}:{i}");
            let ty = if matches!(kind, "tool_use" | "tool_result") {
                kind
            } else {
                block["type"].as_str().unwrap_or("text")
            };
            let item = match ty {
                "tool_use" => {
                    if let Some(id) = block["id"]
                        .as_str()
                        .or_else(|| block["tool_use_id"].as_str())
                    {
                        tools.insert(
                            id.to_owned(),
                            (ti, turns[ti]["items"].as_array().unwrap().len()),
                        );
                    }
                    json!({"type":"dynamicToolCall","id":item_id,"namespace":"claude","tool":block["name"].as_str().unwrap_or("tool"),
                        "arguments":block["input"],"status":"inProgress","contentItems":null,"success":null,"durationMs":null})
                }
                "tool_result" => {
                    let text = crate::translate::content_text(&block["content"]);
                    let failed = block["is_error"] == true;
                    let result = json!([{"type":"inputText","text":text}]);
                    let status = if failed { "failed" } else { "completed" };
                    if let Some((turn, index)) = block["tool_use_id"]
                        .as_str()
                        .and_then(|id| tools.remove(id))
                    {
                        let entry = &mut turns[turn]["items"][index];
                        entry["contentItems"] = result;
                        entry["status"] = json!(status);
                        entry["success"] = json!(!failed);
                        continue;
                    }
                    json!({"type":"dynamicToolCall","id":item_id,"namespace":"claude","tool":"tool_result",
                       "arguments":{},"status":status,"contentItems":result,"success":!failed,"durationMs":null})
                }
                "thinking" | "redacted_thinking" => continue,
                _ => {
                    let text = match ty {
                        "text" => block["text"].as_str().unwrap_or_default().to_owned(),
                        _ => format!("[Claude {ty} attachment]"),
                    };
                    if text.is_empty() {
                        continue;
                    }
                    if kind == "user" {
                        json!({"type":"userMessage","id":item_id,"clientId":null,"content":[{"type":"text","text":text,"text_elements":[]}]})
                    } else {
                        if kind == "result"
                            && turns[ti]["items"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .rev()
                                .find(|item| item["type"] == "agentMessage")
                                .is_some_and(|item| item["text"] == text)
                        {
                            continue;
                        }
                        json!({"type":"agentMessage","id":item_id,"text":text,"phase":null,"memoryCitation":null,"delivery":null,"questions":null})
                    }
                }
            };
            turns[ti]["items"].as_array_mut().unwrap().push(item);
        }
    }
    if !events.is_empty() && turns.is_empty() {
        bail!("Claude history contains no recognized messages")
    }
    Ok(turns)
}

#[cfg(test)]
mod tests {
    use super::super::{Router, Side};
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    const CODEX: &str = "a7f94e11-0c42-4aa5-9b11-58c50a2904ad";
    fn fixture() -> Value {
        json!({"ok":true,"session_id":"cse_123","raw":{"data":[
          {"event_id":"r","sequence_num":7,"event_type":"result","payload":{"result":"done"}},
          {"event_id":"a2","sequence_num":6,"event_type":"assistant","payload":{"message":{"content":"done"}}},
          {"event_id":"p2","sequence_num":"5","event_type":"user","payload":{"message":{"content":"second"}}},
          {"event_id":"a1","sequence_num":4,"event_type":"assistant","payload":{"message":{"content":"first reply"}}},
          {"event_id":"output","sequence_num":3,"event_type":"user","payload":{"message":{"content":[{"type":"tool_result","tool_use_id":"tool","content":"first line\nsecond line"}]}}},
          {"event_id":"input","sequence_num":2,"event_type":"assistant","payload":{"message":{"content":[{"type":"text","text":"checking"},{"type":"tool_use","id":"tool","name":"Bash","input":{"command":"pwd"}}]}}},
          {"event_id":"p1","sequence_num":1,"event_type":"user","payload":{"message":{"content":"first"}}}
        ]}})
    }

    #[test]
    fn cloud_remote_control_requires_separate_opt_in() {
        let mut cfg = Config {
            writable: true,
            delegation: true,
            ..Default::default()
        };
        assert!(History::for_connection(cfg.clone(), true).is_none());
        assert!(History::for_connection(cfg.clone(), false).is_some());
        cfg.remote_control = true;
        assert!(History::for_connection(cfg, true).is_some());
    }

    #[test]
    fn cloud_claude_does_not_complete_on_partial_tool_output() {
        let mut raw = fixture();
        raw["raw"]["data"]
            .as_array_mut()
            .unwrap()
            .retain(|e| e["sequence_num"].as_u64().is_some_and(|n| n <= 3));
        assert_eq!(
            claude_turns(raw, "cse_123").unwrap()[0]["status"],
            "inProgress"
        );
        assert_eq!(
            claude_turns(fixture(), "cse_123").unwrap()[1]["status"],
            "completed"
        );
    }

    #[test]
    fn claude_joins_full_tool_output_and_keeps_only_one_final_message() {
        let turns = claude_turns(fixture(), "cse_123").unwrap();
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[0]["items"][0]["content"][0]["text"], "first");
        assert_eq!(
            turns[0]["items"][2]["contentItems"][0]["text"],
            "first line\nsecond line"
        );
        assert_eq!(turns[0]["items"][3]["text"], "first reply");
        assert_eq!(turns[1]["items"].as_array().unwrap().len(), 2);
        assert_eq!(turns[1]["items"][1]["text"], "done");
        let mut failed = fixture();
        failed["raw"]["data"][0]["payload"] = json!({"is_error":true,"result":"build failed"});
        let failure = claude_turns(failed, "cse_123").unwrap();
        assert_eq!(failure[1]["status"], "failed");
        assert_eq!(failure[1]["error"]["message"], "build failed");
        assert_eq!(failure[1]["items"], turns[1]["items"]);
        let mut partial = fixture();
        partial["raw"]["has_more"] = json!(true);
        assert!(claude_turns(partial, "cse_123").is_err());
        assert!(claude_turns(fixture(), "cse_124").is_err());
        assert!(codex_turns(json!({"id":CODEX,"turns":[{"id":"a"}]}), CODEX).is_err());
    }

    fn executable(path: &Path, script: &str) {
        fs::write(
            path,
            format!(
                r#"#!/bin/sh
set -eu
if [ "$1" = identity ]; then echo '{{"principal":"{tag}"}}'; exit 0; fi
{script}
"#,
                tag = "a".repeat(64)
            ),
        )
        .unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[tokio::test]
    async fn desktop_lists_and_opens_both_cloud_histories_without_forwarding() {
        let tmp = tempfile::tempdir().unwrap();
        let codex = tmp.path().join("codex-reader");
        let claude = tmp.path().join("claude-reader");
        let turn = json!({"id":"t1","items":[{"type":"agentMessage","id":"item","text":"old reply"}],"status":"completed","itemsView":"full"});
        executable(
            &codex,
            &format!(
                r#"case "$*" in
        list) echo '{}' ;;
        'read {CODEX}') echo '{}' ;;
        *) exit 1 ;;
        esac"#,
                json!({"data":[{"id":CODEX,"createdAt":10,"updatedAt":25,"name":"Cloud work","model":"gpt"}]}),
                json!({"id":CODEX,"turns":[turn]})
            ),
        );
        executable(
            &claude,
            &format!(
                r#"case "$*" in
        'list --json') echo '{}' ;;
        'events cse_123 --raw') printf '%s\n' '{}' ;;
        *) exit 1 ;;
        esac"#,
                json!({"ok":true,"sessions":[{"session_id":"cse_123","title":"Job","last_activity":"1970-01-01T00:00:30Z"}]}),
                fixture()
            ),
        );
        let cfg = Config {
            cwd: tmp.path().into(),
            codex: Some(codex),
            claude: Some(claude),
            claude_cli: None,
            ..Config::default()
        };
        let (client, mut replies) = mpsc::channel(10);
        let (native, mut requests) = mpsc::channel(10);
        let (events, mut rx) = mpsc::channel(10);
        let mut router = Router::new(client, native, HashMap::new(), vec![]);
        router.cloud = Some(History::new(cfg));
        router.events = Some(events);
        let mut params = json!({"limit":2,"sortKey":"updated_at","sortDirection":"desc"});
        router.client_message(json!({"id":1,"method":"thread/list","params":params}));
        let req = requests.try_recv().unwrap();
        let native_page = json!({"data":[{"id":"native","updatedAt":26}],"nextCursor":null});
        router.backend_message(Side::Codex, json!({"id":req["id"],"result":native_page}));
        assert!(replies.try_recv().is_err());
        let Input::CloudCatalog(rows) = timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(rows.len(), 2);
        router.cloud.as_mut().unwrap().update(rows);
        for m in router.merges.values_mut() {
            m.pending_cloud = false;
        }
        router.finish_merges();
        let page = replies.try_recv().unwrap();
        let claude_id = Provider::Claude.public_id("cse_123");
        let codex_id = Provider::Codex.public_id(CODEX);
        assert_eq!(page["result"]["data"][0]["id"], claude_id);
        assert_eq!(page["result"]["data"][1]["id"], "native");
        params["cursor"] = page["result"]["nextCursor"].clone();
        router.client_message(json!({"id":2,"method":"thread/list","params":params}));
        let req = requests.try_recv().unwrap();
        router.backend_message(Side::Codex, json!({"id":req["id"],"result":native_page}));
        // A cached page still checks that the signed-in user hasn't changed.
        let Input::CloudCatalog(rows) = timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("missing account check")
        };
        router.cloud.as_mut().unwrap().update(rows);
        for m in router.merges.values_mut() {
            m.pending_cloud = false;
        }
        router.finish_merges();
        let second = replies.try_recv().unwrap();
        assert_eq!(second["result"]["data"][0]["id"], codex_id);
        assert!(second["result"]["nextCursor"].is_null());
        let history = router.cloud.as_ref().unwrap();
        assert_eq!(
            history
                .visible(&json!({"modelProviders":["anthropic"]}))
                .count(),
            1
        );
        assert_eq!(history.visible(&json!({"cwd":"/elsewhere"})).count(), 0);
        assert_eq!(history.visible(&json!({"archived":true})).count(), 0);
        router.client_message(json!({"id":3,"method":"thread/read","params":{"threadId":codex_id,"includeTurns":true}}));
        let reply = timeout(Duration::from_secs(5), replies.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            reply["result"]["thread"]["turns"][0]["items"][0]["text"],
            "old reply"
        );
        assert_eq!(reply["result"]["thread"]["canAcceptDirectInput"], false);
        router.client_message(json!({"id":4,"method":"thread/resume","params":{"threadId":claude_id,"excludeTurns":true,"initialTurnsPage":{"limit":1}}}));
        let reply = timeout(Duration::from_secs(5), replies.recv())
            .await
            .unwrap()
            .unwrap();
        let page = &reply["result"]["initialTurnsPage"];
        // Further hydration must use that same snapshot, even if the reader goes offline.
        fs::remove_file(tmp.path().join("claude-reader")).unwrap();
        assert_eq!(page["data"][0]["id"], "p2");
        assert_eq!(reply["result"]["thread"]["turns"], json!([]));
        router.client_message(json!({"id":5,"method":"thread/turns/list","params":{"threadId":claude_id,"cursor":page["nextCursor"]}}));
        let next = timeout(Duration::from_secs(5), replies.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next["result"]["data"][0]["id"], "p1");
        router.client_message(json!({"id":6,"method":"thread/items/list","params":{"threadId":claude_id,"turnId":"p1"}}));
        let items = timeout(Duration::from_secs(5), replies.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(items["result"]["data"].as_array().unwrap().len(), 4);
        router.client_message(json!({"id":9,"method":"thread/items/read","params":{"threadId":claude_id,"turnId":"p1","itemIds":["input:1"]}}));
        let item = timeout(Duration::from_secs(5), replies.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            item["result"]["data"][0]["item"]["contentItems"][0]["text"],
            "first line\nsecond line"
        );
        let pins = json!({"includedThreadIds":[claude_id,codex_id]});
        assert_eq!(
            protocol::thread_id_filter(&pins, "includedThreadIds")
                .unwrap()
                .unwrap()
                .len(),
            2
        );
        router.cloud.as_mut().unwrap().rows.clear();
        router.client_message(
            json!({"id":8,"method":"thread/resume","params":{"threadId":codex_id}}),
        );
        let cold = timeout(Duration::from_secs(5), replies.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            cold["result"]["thread"]["turns"][0]["items"][0]["text"],
            "old reply"
        );
        for id in [claude_id, codex_id, Provider::Claude.public_id("unknown")] {
            router.client_message(json!({"id":7,"method":"turn/start","params":{"threadId":id}}));
            assert!(replies.try_recv().unwrap()["error"].is_object());
        }
        assert!(requests.try_recv().is_err());
    }

    async fn next_message(rx: &mut mpsc::Receiver<Value>, key: &str, expected: Value) -> Value {
        timeout(Duration::from_secs(5), async {
            while let Some(msg) = rx.recv().await {
                if msg[key] == expected {
                    return msg;
                }
            }
            panic!("Missing {key}={expected}")
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn cloud_cached_history_and_recovery_require_original_account() {
        let dir = tempfile::tempdir().unwrap();
        let helper = dir.path().join("codex");
        let identity = dir.path().join("identity");
        let one = "a".repeat(64);
        let two = "b".repeat(64);
        fs::write(&identity, &one).unwrap();
        fs::write(
            &helper,
            format!(
                r#"#!/bin/sh
set -eu
tag=$(cat '{}')
case "$1" in
identity) printf '{{"principal":"%s"}}' "$tag" ;;
read) test "$COMRADEX_CLOUD_PRINCIPAL" = "$tag"; printf '{{"id":"%s","turns":[]}}' "$2" ;;
*) exit 1 ;;
esac
"#,
                identity.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&helper, fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = Config {
            cwd: dir.path().into(),
            codex: Some(helper),
            ..Default::default()
        };
        let first = History::new(cfg.clone());
        let read = || first.config.read_turns(Provider::Codex, CODEX);
        read().await.unwrap();
        first.config.verify_cached_account().await.unwrap();
        fs::write(&identity, &two).unwrap();
        assert!(first.config.verify_cached_account().await.is_err());
        assert!(read().await.is_err());
        let mut other = History::new(cfg).config;
        other.bind_account(Some(&one)).unwrap();
        assert!(other.read_turns(Provider::Codex, CODEX).await.is_err());
        fs::write(&identity, &one).unwrap();
        read().await.unwrap();
    }

    #[tokio::test]
    async fn cloud_aliases_follow_other_windows_and_reader_changes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cloud.toml");
        let reader = dir.path().join("reader");
        executable(&reader, "exit 1");
        fs::write(
            &path,
            format!("cwd={:?}\ncodex={reader:?}\nclaude={reader:?}", dir.path()),
        )
        .unwrap();
        let (client, mut replies) = mpsc::channel(4);
        let (native, _requests) = mpsc::channel(4);
        let mut router = Router::new(client, native, HashMap::new(), vec![]);
        router.cloud = Some(History::new(Config::load(path.clone()).unwrap()));
        let listing = Config::load(path.clone()).unwrap();

        // Another Desktop creates two bindings. Neither reader lists them yet.
        let bindings = dir.path().join("cloud.toml.sessions");
        fs::create_dir(&bindings).unwrap();
        let sessions = [(Provider::Codex, CODEX), (Provider::Claude, "cse_123")];
        for (provider, raw) in sessions {
            let id = provider.public_id("draft");
            fs::write(bindings.join(&id), raw).unwrap();
            router.client_message(json!({"id":1,"method":"thread/read","params":{"threadId":id}}));
            let read = next_message(&mut replies, "id", json!(1)).await;
            assert_eq!(read["result"]["thread"]["id"], id, "{read}");
            assert_eq!(read["result"]["thread"]["sessionId"], id);
        }

        executable(
            &reader,
            &format!(
                r#"case "$*" in
            list) echo '{{"data":[{{"id":"{CODEX}"}}]}}' ;;
            'list --json') echo '{{"sessions":[{{"session_id":"cse_123"}}]}}' ;;
            *) exit 1 ;;
        esac"#
            ),
        );
        for (provider, _) in sessions {
            let rows = load_catalog(&listing, provider).await.unwrap();
            assert_eq!(rows[0].row["id"], provider.public_id("draft"));
            assert_eq!(rows[0].row["sessionId"], rows[0].row["id"]);
        }

        // Switching back to the built-in reader retains CLI launches made
        // while the external reader was enabled.
        listing
            .remember_claude(&json!({"sessionId":"cse_cli"}))
            .await;
        fs::write(
            &path,
            format!("cwd={:?}\nclaude_cli={reader:?}", dir.path()),
        )
        .unwrap();
        let builtin = Config::load(path).unwrap();
        let rows = load_catalog(&builtin, Provider::Claude).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter()
                .any(|entry| entry.row["id"] == Provider::Claude.public_id("cse_cli"))
        );
        assert!(
            rows.iter()
                .any(|entry| entry.row["id"] == Provider::Claude.public_id("draft"))
        );
    }

    #[tokio::test]
    async fn cloud_desktop_drafts_recover_from_preflight_and_drain_detached_launches() {
        let tmp = tempfile::tempdir().unwrap();
        let helper = tmp.path().join("reader");
        let cfg_path = tmp.path().join("cloud.toml");
        executable(
            &helper,
            &format!(
                r#"
            [ "$1" = start ] && [ "$(cat)" = "task" ] || exit 1
            printf '{{"sessionId":"{CODEX}","messageId":"%s","status":"started","turnId":"t"}}\n' "$2""#
            ),
        );
        let mut history = History::new(Config {
            cwd: tmp.path().into(),
            codex: Some(helper),
            writable: true,
            repo: Some("bad slug".into()),
            aliases: desktop::Aliases::open(cfg_path.clone()).unwrap(),
            ..Default::default()
        });
        let (tx, mut rx) = mpsc::channel(8);
        history.request(tx.clone(), json!({"id":1,"method":"thread/start","params":{
            "model":"cloud:codex","effort":"none","approvalPolicy":"on-request","approvalsReviewer":"user",
            "sandbox":"danger-full-access","config":{"features.some_feature":true}
        }}), None);
        let draft = next_message(&mut rx, "id", json!(1)).await;
        let id = draft["result"]["thread"]["id"].clone();
        let mut send = json!({"id":2,"method":"turn/start","params":{"threadId":id,
            "clientUserMessageId":"bad id","input":[{"type":"text","text":"task"}]}});
        history.request(tx.clone(), send.clone(), None);
        assert!(next_message(&mut rx, "id", json!(2)).await["error"].is_object());
        send["params"]["clientUserMessageId"] = json!("valid-id");
        history.request(tx.clone(), send.clone(), None);
        assert!(next_message(&mut rx, "id", json!(2)).await["error"].is_object());
        for method in ["thread/read", "thread/resume"] {
            history.request(
                tx.clone(),
                json!({"id":3,"method":method,"params":{"threadId":id,"includeTurns":true}}),
                None,
            );
            let result = next_message(&mut rx, "id", json!(3)).await;
            assert_eq!(result["result"]["thread"]["id"], id);
            assert_eq!(result["result"]["thread"]["turns"], json!([]));
        }
        history.config.repo = None;
        history.request(tx, send, None);
        assert_eq!(history.loaded(), vec![id.clone()]);
        drop(rx);
        history.drain_writes().await;
        let aliases = desktop::Aliases::open(cfg_path).unwrap();
        assert_eq!(
            aliases.public(Provider::Codex, CODEX).as_deref(),
            id.as_str()
        );
    }

    #[tokio::test]
    async fn cloud_desktop_failed_resume_releases_reservation() {
        let tmp = tempfile::tempdir().unwrap();
        let helper = tmp.path().join("reader");
        executable(&helper, r#"echo '{"data":[]}'"#);
        let mut history = History::new(Config {
            cwd: tmp.path().into(),
            codex: Some(helper),
            writable: true,
            ..Default::default()
        });
        let (tx, mut rx) = mpsc::channel(8);
        let id = Provider::Codex.public_id(CODEX);
        history.request(
            tx.clone(),
            json!({"id":1,"method":"thread/resume","params":{"threadId":id}}),
            None,
        );
        assert!(next_message(&mut rx, "id", json!(1)).await["error"].is_object());
        history.request(
            tx,
            json!({"id":2,"method":"thread/unsubscribe","params":{"threadId":id}}),
            None,
        );
        assert_eq!(
            next_message(&mut rx, "id", json!(2)).await["result"]["status"],
            "notSubscribed"
        );
    }

    #[tokio::test]
    async fn cloud_desktop_duplicate_followup_does_not_reopen_a_finished_turn() {
        let tmp = tempfile::tempdir().unwrap();
        let helper = tmp.path().join("reader");
        executable(
            &helper,
            &format!(
                r#"
            case "$1" in
                list) echo '{{"data":[{{"id":"{CODEX}"}}]}}' ;;
                read) echo '{{"id":"{CODEX}","turns":[{{"id":"old","items":[],"status":"completed"}}]}}' ;;
                send)
                    cat >/dev/null
                    if [ "$3" = first ]; then
                        printf '{{"sessionId":"{CODEX}","messageId":"first","status":"duplicate","turnId":"old"}}\n'
                    else
                        printf '{{"sessionId":"{CODEX}","messageId":"second","status":"started","turnId":"new"}}\n'
                    fi ;;
                watch) echo '{{"method":"cloud/attached","params":{{"threadId":"{CODEX}"}}}}' ;;
            esac"#
            ),
        );
        let mut history = History::new(Config {
            cwd: tmp.path().into(),
            codex: Some(helper),
            writable: true,
            ..Default::default()
        });
        let (tx, mut rx) = mpsc::channel(16);
        let id = Provider::Codex.public_id(CODEX);
        history.request(
            tx.clone(),
            json!({"id":1,"method":"thread/resume","params":{"threadId":id}}),
            None,
        );
        assert!(next_message(&mut rx, "id", json!(1)).await["result"].is_object());
        next_message(&mut rx, "method", json!("warning")).await;
        for key in ["first", "second"] {
            history.request(
                tx.clone(),
                json!({"id":key,"method":"turn/start","params":{"threadId":id,
                "clientUserMessageId":key,"input":[{"type":"text","text":"task"}]}}),
                None,
            );
            let reply = next_message(&mut rx, "id", json!(key)).await;
            if key == "first" {
                assert!(reply["error"].is_object());
                // The original observer was cancelled at send. A fresh
                // attach ending before the next submission warns the client.
                let warning = next_message(&mut rx, "method", json!("warning")).await;
                assert_eq!(warning["params"]["threadId"], id);
                assert!(warning["params"].get("turnId").is_none());
            } else {
                assert_eq!(reply["result"]["turn"]["id"], "new");
            }
        }
    }

    #[tokio::test]
    async fn cloud_desktop_launches_on_first_text_only_and_reopens_the_same_id() {
        let tmp = tempfile::tempdir().unwrap();
        let codex = tmp.path().join("reader");
        let calls = tmp.path().join("calls");
        let cfg_path = tmp.path().join("cloud.toml");
        executable(
            &codex,
            &format!(
                r#"
            printf '%s\n' "$1" >> '{}'
            case "$1" in
                start-repo)
                    [ "$3" = org/repo ] && [ "$(cat)" = "Review it" ] || exit 1
                    printf '{{"sessionId":"{CODEX}","messageId":"%s","status":"started","turnId":"t1"}}\n' "$2" ;;
                watch)
                    [ "$2" = "{CODEX}" ] || exit 1
                    echo '{{"method":"cloud/attached","params":{{"threadId":"{CODEX}"}}}}' ;;
                read)
                    [ "$2" = "{CODEX}" ] || exit 1
                    echo '{{"id":"{CODEX}","turns":[{{"id":"t1","items":[{{"id":"a","type":"agentMessage","text":"done"}}],"status":"completed"}}]}}' ;;
                list) echo '{{"data":[{{"id":"{CODEX}"}}]}}' ;;
                *) exit 1 ;;
            esac"#,
                calls.display()
            ),
        );
        fs::write(
            &cfg_path,
            format!(
                "cwd = {:?}\ncodex = {codex:?}\nwritable = true\nrepo = \"org/repo\"\n",
                tmp.path()
            ),
        )
        .unwrap();
        let (client, mut replies) = mpsc::channel(32);
        let (native, mut requests) = mpsc::channel(8);
        let mut router = Router::new(client, native, HashMap::new(), vec![]);
        let start = json!({"id":1,"method":"thread/start","params":{"model":"cloud:codex"}});
        // Clients without a cloud configuration must never dispatch locally.
        router.client_message(start.clone());
        assert!(replies.try_recv().unwrap()["error"].is_object());
        router.cloud = Some(History::new(Config::load(cfg_path.clone()).unwrap()));
        router.client_message(json!({"id":0,"method":"model/list","params":{}}));
        let req = requests.try_recv().unwrap();
        router.backend_message(
            Side::Codex,
            json!({"id":req["id"],"result":{"data":[],"nextCursor":null}}),
        );
        let picker = next_message(&mut replies, "id", json!(0)).await;
        assert_eq!(picker["result"]["data"][0]["id"], "cloud:codex");
        router.client_message(start);
        let draft = next_message(&mut replies, "id", json!(1)).await;
        let id = draft["result"]["thread"]["id"].clone();
        assert!(is_cloud(&json!({"threadId":id})));
        assert_eq!(draft["result"]["thread"]["canAcceptDirectInput"], true);
        for (method, patch) in [
            ("thread/resume", json!({"approvalPolicy":"never"})),
            (
                "thread/resume",
                json!({"config":{"shell_environment_policy.set":{"A":"B"}}}),
            ),
            ("thread/resume", json!({"model":"cloud:claude"})),
            (
                "thread/settings/update",
                json!({"approvalsReviewer":"auto_review"}),
            ),
            (
                "thread/settings/update",
                json!({"environments":[{"environmentId":"other"}]}),
            ),
            ("turn/start", json!({"additionalContext":{"key":"extra"}})),
            ("turn/start", json!({"additionalContext":{}})),
            ("turn/start", json!({"environments":[]})),
            ("turn/start", json!({"effort":"high"})),
            ("turn/start", json!({"serviceTierForTurn":"priority"})),
            (
                "turn/start",
                json!({"collaborationMode":{"mode":"default","settings":{"developer_instructions":"extra"}}}),
            ),
        ] {
            let mut params = patch;
            params["threadId"] = id.clone();
            if method == "turn/start" {
                params["input"] = json!([{"type":"text","text":"Review it"}]);
            }
            router.client_message(json!({"id":10,"method":method,"params":params}));
            assert!(next_message(&mut replies, "id", json!(10)).await["error"].is_object());
        }
        for input in [json!([{"type":"localImage","path":"not-read"}]), json!([])] {
            router.client_message(
                json!({"id":2,"method":"turn/start","params":{"threadId":id,"input":input}}),
            );
            assert!(next_message(&mut replies, "id", json!(2)).await["error"].is_object());
        }
        assert!(!calls.exists());
        let send = json!({"id":3,"method":"turn/start","params":{"threadId":id,"clientUserMessageId":"req1","input":[{"type":"text","text":"Review it"}]}});
        router.client_message(send.clone());
        assert_eq!(
            next_message(&mut replies, "id", json!(3)).await["result"]["turn"]["id"],
            "t1"
        );
        let event = next_message(&mut replies, "method", json!("item/completed")).await;
        assert_eq!(event["params"]["threadId"], id);
        assert_eq!(event["params"]["item"]["text"], "done");
        let done = next_message(&mut replies, "method", json!("turn/completed")).await;
        assert_eq!(done["params"]["turn"]["id"], "t1");
        router.client_message(send);
        assert!(next_message(&mut replies, "id", json!(3)).await["error"].is_object());
        router
            .client_message(json!({"id":4,"method":"thread/unsubscribe","params":{"threadId":id}}));
        assert_eq!(
            next_message(&mut replies, "id", json!(4)).await["result"]["status"],
            "unsubscribed"
        );
        let cfg = Config::load(cfg_path).unwrap();
        let listed = load_catalog(&cfg, Provider::Codex).await.unwrap();
        assert_eq!(listed[0].row["id"], id);
        router.cloud = Some(History::new(cfg));
        router.client_message(json!({"id":5,"method":"thread/resume","params":{"threadId":id}}));
        let resumed = next_message(&mut replies, "id", json!(5)).await;
        assert_eq!(resumed["result"]["thread"]["id"], id);
        assert_eq!(resumed["result"]["thread"]["turns"][0]["id"], "t1");
        assert_eq!(
            fs::read_to_string(calls)
                .unwrap()
                .matches("start-repo")
                .count(),
            1
        );
        assert!(requests.try_recv().is_err());
    }

    #[tokio::test]
    async fn cloud_desktop_uses_active_turn_for_steer_queue_and_interrupt() {
        let tmp = tempfile::tempdir().unwrap();
        let codex = tmp.path().join("reader");
        executable(
            &codex,
            &format!(
                r#"
            case "$1" in
                list) echo '{{"data":[{{"id":"{CODEX}"}}]}}' ;;
                read) echo '{{"id":"{CODEX}","turns":[{{"id":"t","status":"inProgress","items":[]}}]}}' ;;
                watch) echo '{{"method":"cloud/attached","params":{{"threadId":"{CODEX}"}}}}' ;;
                steer)
                    [ "$COMRADEX_CLOUD_EXPECTED_TURN" = t ] && [ "$2" = "{CODEX}" ] && [ "$(cat)" = "st" ] || exit 1
                    printf '{{"sessionId":"{CODEX}","turnId":"t","messageId":"%s","status":"steered"}}\n' "$3" ;;
                queue)
                    if [ "$3" = duplicate ]; then
                        cat >/dev/null
                        echo '{{"sessionId":"{CODEX}","messageId":"duplicate","status":"duplicate"}}'
                        exit 0
                    fi
                    [ "$2" = "{CODEX}" ] && [ "$3" = client-q ] && [ "$(cat)" = "next" ] || exit 1
                    printf '{{"sessionId":"{CODEX}","submissionId":"q","messageId":"%s","status":"queued"}}\n' "$3" ;;
                interrupt)
                    [ "$2" = "{CODEX}" ] && [ "$3" = t ] || exit 1
                    echo '{{"sessionId":"{CODEX}","turnId":"t","status":"interrupted"}}' ;;
                *) exit 1 ;;
            esac"#
            ),
        );
        let mut history = History::new(Config {
            cwd: tmp.path().into(),
            codex: Some(codex),
            writable: true,
            ..Default::default()
        });
        let (tx, mut rx) = mpsc::channel(32);
        let id = Provider::Codex.public_id(CODEX);
        for (n, (method, mut p)) in [
            ("thread/resume", json!({})),
            (
                "turn/steer",
                json!({"expectedTurnId":"old","input":[{"type":"text","text":"st"}]}),
            ),
            (
                "turn/steer",
                json!({"expectedTurnId":"t","input":[{"type":"text","text":"st"}]}),
            ),
            (
                "thread/queue/add",
                json!({"clientUserMessageId":"client-q","input":[{"type":"text","text":"next"}]}),
            ),
            (
                "thread/queue/add",
                json!({"clientUserMessageId":"duplicate","input":[{"type":"text","text":"next"}]}),
            ),
            ("thread/queue/list", json!({})),
            ("turn/interrupt", json!({"turnId":"t"})),
        ]
        .into_iter()
        .enumerate()
        {
            p["threadId"] = json!(id);
            history.request(tx.clone(), json!({"id":n,"method":method,"params":p}), None);
            let reply = next_message(&mut rx, "id", json!(n)).await;
            match n {
                0 => assert_eq!(reply["result"]["thread"]["status"]["type"], "active"),
                1 => assert!(
                    reply["error"]["message"]
                        .as_str()
                        .unwrap()
                        .contains("expectedTurnId")
                ),
                2 => assert_eq!(reply["result"]["turnId"], "t"),
                3 => assert_eq!(reply["result"]["queuedSubmission"]["id"], "q"),
                4 => assert!(
                    reply["error"]["message"]
                        .as_str()
                        .unwrap()
                        .contains("already accepted")
                ),
                5 => assert!(
                    reply["error"]["message"]
                        .as_str()
                        .unwrap()
                        .contains("cannot be listed")
                ),
                _ => assert_eq!(reply["result"], json!({})),
            }
        }
    }
}
