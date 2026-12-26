//! Opt-in read-only cloud snapshots for the local desktop router.
//! A cloud id must never fall through to a local harness, including on cold resume.
#[path = "cloud_cli.rs"]
mod cli;
pub use cli::CloudCommand;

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

#[derive(Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Provider {
    Codex,
    Claude,
}

impl Provider {
    fn key(self) -> &'static str {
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
    fn valid(self, id: &str) -> bool {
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
    fn public_id(self, raw: &str) -> String {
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
    native: String,
    row: Value,
}

#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    cwd: PathBuf,
    codex: Option<PathBuf>,
    claude: Option<PathBuf>,
    claude_cli: Option<PathBuf>,
}

impl Config {
    fn reader(&self, provider: Provider) -> Option<&Path> {
        match provider {
            Provider::Codex => self.codex.as_deref(),
            Provider::Claude => self.claude.as_deref(),
        }
    }
    fn load(path: PathBuf) -> Result<Self> {
        ensure!(
            path.is_absolute(),
            "expected absolute cloud history config path"
        );
        let cfg: Self = toml::from_str(&std::fs::read_to_string(path)?)?;
        ensure!(
            cfg.cwd.is_absolute() && cfg.cwd.is_dir(),
            "expected absolute cloud display directory"
        );
        ensure!(
            cfg.codex.is_some() || cfg.claude.is_some() || cfg.claude_cli.is_some(),
            "no cloud executables"
        );
        for path in [
            cfg.codex.as_ref(),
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
        Ok(cfg)
    }
}

pub(super) struct History {
    config: Config,
    rows: Vec<Entry>,
    refreshing: bool,
    updated: Option<Instant>,
    permits: Arc<Semaphore>,
    // Share one immutable snapshot across Desktop's parallel page requests.
    opened: Option<(String, Instant, Arc<OnceCell<Record>>)>,
}

impl History {
    pub(super) fn configured() -> Option<Self> {
        let path = std::env::var_os("COMRADEX_CLOUD_HISTORY")?;
        match Config::load(path.into()) {
            Ok(config) => Some(Self::new(config)),
            Err(_) => {
                eprintln!(
                    "comradex: invalid COMRADEX_CLOUD_HISTORY configuration; cloud history disabled"
                );
                None
            }
        }
    }
    fn new(config: Config) -> Self {
        Self {
            config,
            rows: vec![],
            refreshing: false,
            updated: None,
            permits: Arc::new(Semaphore::new(4)),
            opened: None,
        }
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
        if !self.matches(p) || self.updated.is_some_and(|at| at.elapsed() < TTL) {
            return false;
        }
        if self.refreshing {
            return true;
        }
        let Some(tx) = tx.cloned() else { return false };
        self.refreshing = true;
        let config = self.config.clone();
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
        self.updated = Some(Instant::now());
        self.refreshing = false;
    }
    pub(super) fn request(&mut self, client: mpsc::Sender<Value>, message: Value) {
        let p = &message["params"];
        let rpc_id = message["id"].clone();
        let id = &p["threadId"];
        let method = message["method"].as_str().unwrap_or_default();
        let Some(provider) = Provider::from_params(p) else {
            return;
        };
        let Some(path) = self.config.reader(provider).map(Path::to_owned) else {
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
                "Cloud history is read-only; continue this conversation in the provider app",
            ));
            return;
        }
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
        let entry = self.rows.iter().find(|e| e.row["id"] == *id).cloned();
        let config = self.config.clone();
        let cwd = self.config.cwd.clone();
        tokio::spawn(async move {
            let _permit = permit;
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
                let mut record = record_for(&cwd, provider, &raw, Some(&entry.row));
                if !metadata_only {
                    record.turns = read_turns(provider, &path, &raw).await?;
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

fn passes(filter: &Value, value: &Value) -> bool {
    filter
        .as_array()
        .is_none_or(|v| v.is_empty() || v.contains(value))
}

// Only use a configured executable. Neither a thread id nor a remote cwd can select a command.
async fn read_turns(provider: Provider, path: &Path, id: &str) -> Result<Vec<Value>> {
    match provider {
        Provider::Codex => codex_turns(run(path, &["read", id], 90).await?, id),
        Provider::Claude => claude_turns(run(path, &["events", id, "--raw"], 90).await?, id),
    }
}

async fn run(path: &Path, args: &[&str], seconds: u64) -> Result<Value> {
    invoke(path, args, seconds, None).await
}

async fn invoke(path: &Path, args: &[&str], seconds: u64, prompt: Option<&str>) -> Result<Value> {
    timeout(Duration::from_secs(seconds), async {
        let mut child = Command::new(path)
            .args(args)
            .kill_on_drop(true)
            .env_remove(cli::ROUTINE_TOKEN)
            .stdin(if prompt.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .context("Cannot start configured cloud executable")?;
        let mut bytes = Vec::new();
        let mut stdin = child.stdin.take();
        let mut stdout = child
            .stdout
            .take()
            .unwrap()
            .take((MAX_FRAME * 2 + 1) as u64);
        let write = async move {
            if let (Some(input), Some(text)) = (stdin.as_mut(), prompt) {
                input.write_all(text.as_bytes()).await?;
                input.shutdown().await?;
            }
            Ok::<_, std::io::Error>(())
        };
        tokio::try_join!(write, stdout.read_to_end(&mut bytes))?;
        ensure!(
            bytes.len() <= MAX_FRAME * 2,
            "Cloud history exceeds the 64 MiB reader limit"
        );
        ensure!(
            child.wait().await?.success(),
            "Cloud command failed. Check the executable and sign-in"
        );
        serde_json::from_slice(&bytes).context("Invalid cloud command output")
    })
    .await
    .context("Cloud command timed out")?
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
    let path = config.reader(provider).context("Cloud reader disabled")?;
    let args: &[&str] = match provider {
        Provider::Codex => &["list"],
        Provider::Claude => &["list", "--json"],
    };
    let body = run(path, args, 10).await?;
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
        row["canAcceptDirectInput"] = json!(false);
        rows.push(Entry {
            native: id.to_owned(),
            row,
        });
    }
    rows
}

fn record_for(cwd: &Path, k: Provider, id: &str, row: Option<&Value>) -> Record {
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
            "result" => vec![json!({"type":"text","text":event["result"]})],
            _ => match content {
                Some(Value::Array(blocks)) => blocks.clone(),
                Some(Value::String(text)) => vec![json!({"type":"text","text":text})],
                _ => continue,
            },
        };
        let prompt = kind == "user" && blocks.iter().any(|b| b["type"] != "tool_result");
        if turns.is_empty() || prompt {
            let mut t = protocol::new_turn(&key, None);
            t["startedAt"] = json!(time);
            t["status"] = json!("completed");
            turns.push(t);
        }
        let ti = turns.len() - 1;
        if kind == "result" {
            turns[ti]["completedAt"] = json!(time);
            turns[ti]["durationMs"] = event["duration_ms"].clone();
            if event["is_error"] == true {
                turns[ti]["status"] = json!("failed");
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
        let mut partial = fixture();
        partial["raw"]["has_more"] = json!(true);
        assert!(claude_turns(partial, "cse_123").is_err());
        assert!(claude_turns(fixture(), "cse_124").is_err());
        assert!(codex_turns(json!({"id":CODEX,"turns":[{"id":"a"}]}), CODEX).is_err());
    }

    fn executable(path: &Path, script: &str) {
        fs::write(path, format!("#!/bin/sh\nset -eu\n{script}\n")).unwrap();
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
}
