//! Hosted CLI sessions and read-only history for delegated cloud children.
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

use super::{MAX_FRAME, error};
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
    claude_checkout: Option<PathBuf>,
    principal: Option<String>,
    native: String,
    pub(super) row: Value,
}

#[derive(Clone, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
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
    pub(super) fn delegation_enabled(&self) -> bool {
        self.writable && self.delegation
    }

    pub(crate) fn for_external_mcp() -> Option<Self> {
        let cfg = History::configured(false)?.config;
        cfg.delegation_enabled().then_some(cfg)
    }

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
            cfg.claude_auto_import != Some(true)
                || cfg.auto_import()
                || (cfg.writable
                    && cfg.delegation
                    && cfg.claude.is_none()
                    && cfg.claude_cli.is_some()),
            "claude_auto_import requires claude_cli and a checkout or delegation without an external reader"
        );
        cfg.aliases = desktop::Aliases::open(path)?;
        Ok(cfg)
    }
}

pub(super) struct History {
    pub(super) config: Config,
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
            permits: Arc::new(Semaphore::new(4)),
            opened: None,
        }
    }

    // Only registered children can be opened through the router. Catalog
    // discovery and control of standalone sessions belong to the CLI.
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
        row["canAcceptDirectInput"] = json!(false);
        Some(Entry {
            claude_checkout: match &run.project {
                Some(crate::delegation::CloudProject::Claude(root)) => Some(root.clone()),
                _ => None,
            },
            principal: run.principal.clone(),
            native: run.session.clone(),
            row,
        })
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
        let (Some(provider), Some(entry)) = (Provider::from_params(p), agent) else {
            let _ = client.try_send(error(rpc_id, "Unknown cloud agent or reader disabled"));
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
            let _ = client.try_send(protocol::response(
                rpc_id,
                json!({"status":"notSubscribed"}),
            ));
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
                "Cloud agent history is read-only. Use delegation tools to control this agent.",
            ));
            return;
        }
        let key = id.as_str().unwrap();
        let Ok(permit) = self.permits.clone().try_acquire_owned() else {
            let _ = client.try_send(error(rpc_id, "Cloud history reader busy; retry"));
            return;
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
                .get_or_insert_with(|| (key.into(), Instant::now(), Arc::new(OnceCell::new())))
                .2
                .clone()
        };
        let mut config = self.config.clone();
        if let Some(root) = entry.claude_checkout {
            config.claude_repo = Some(root);
        }
        if let Err(failure) = config.bind_account(entry.principal.as_deref()) {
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
                let raw = entry.native;
                let cwd = entry.row["cwd"].as_str().map(Path::new).unwrap_or(&cwd);
                let mut record = record_for(cwd, provider, &raw, Some(&entry.row));
                record.session_id = raw.clone();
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
            let _ = client.send(reply).await;
        });
    }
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
            claude_checkout: None,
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
            result["modelProvider"] = record.thread["modelProvider"].clone();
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
    async fn cloud_delegation_leaves_native_models_and_sidebar_alone() {
        let (client, mut replies) = mpsc::channel(8);
        let (native, mut requests) = mpsc::channel(8);
        let mut router = Router::new(client, native, HashMap::new(), vec![]);
        let tmp = tempfile::tempdir().unwrap();
        let reader = tmp.path().join("reader");
        executable(&reader, "exit 1");
        let cfg = Config {
            cwd: tmp.path().into(),
            codex: Some(reader.clone()),
            claude_cli: Some(reader),
            claude_repo: Some(tmp.path().into()),
            repo: Some("org/repo".into()),
            writable: true,
            delegation: true,
            ..Config::default()
        };
        router.cloud = Some(History::new(cfg));
        for (method, row) in [
            ("model/list", json!({"id":"gpt-native"})),
            (
                "thread/list",
                json!({"id":CODEX, "name":"Native cloud session"}),
            ),
        ] {
            router.client_message(json!({"id":1,"method":method,"params":{}}));
            let req = requests.try_recv().unwrap();
            assert_eq!(req["method"], method);
            let page = json!({"data":[row],"nextCursor":null});
            router.backend_message(Side::Codex, json!({"id":req["id"],"result":page}));
            assert_eq!(replies.try_recv().unwrap()["result"]["data"], page["data"]);
        }
        for provider in [Provider::Claude, Provider::Codex] {
            let id = provider.public_id("unregistered");
            router.client_message(json!({"id":2,"method":"thread/read","params":{"threadId":id}}));
            assert!(replies.try_recv().unwrap().get("error").is_some());
        }
        assert!(requests.try_recv().is_err());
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
        let listing = Config::load(path.clone()).unwrap();

        // CLI bindings created by another process remain discoverable.
        let bindings = dir.path().join("cloud.toml.sessions");
        fs::create_dir(&bindings).unwrap();
        let sessions = [(Provider::Codex, CODEX), (Provider::Claude, "cse_123")];
        for (provider, raw) in sessions {
            let id = provider.public_id("draft");
            fs::write(bindings.join(&id), raw).unwrap();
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
}
