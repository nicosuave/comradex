//! MCP Events for the local stdio relay. Subscriptions belong to the client.
//! A cursor identifies a position in the recorded completions of its session,
//! never a session to open. Agent reports remain behind the usual tools.
use super::{Answer, Client, INVALID_PARAMS, UNAVAILABLE, now_rfc3339};
use crate::{delegation, install};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    fs,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError, Weak},
    time::{Duration, SystemTime},
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub(super) const EXTENSION: &str = "io.modelcontextprotocol/events";
const SUBSCRIPTION: &str = "io.modelcontextprotocol/subscriptionId";
const FINISHED: &str = "agent.finished";
const LIMIT: usize = 128;

#[derive(Clone, Serialize, Deserialize)]
struct Event {
    id: String,
    at: SystemTime,
    agent: String,
    status: String,
}

impl Event {
    fn occurrence(&self) -> Value {
        json!({"name":FINISHED,"eventId":self.id,"timestamp":now_rfc3339(self.at),
            "data":{"agent_id":self.agent,"status":self.status}})
    }
}

#[derive(Serialize, Deserialize)]
struct Log {
    // Cursor just before the first retained event.
    base: String,
    entries: VecDeque<Event>,
}

impl Log {
    fn save(&self, file: &Path) -> anyhow::Result<()> {
        install::atomic_write(file, &serde_json::to_vec(self)?, 0o600)
    }

    fn after(&self, cursor: Option<&str>, max_age: Option<Duration>) -> Batch {
        let tail = self.entries.len();
        let mut start = match cursor {
            None => tail,
            Some(id) if id == self.base => 0,
            Some(id) => self
                .entries
                .iter()
                .position(|e| e.id == id)
                .map_or(tail + 1, |i| i + 1),
        };
        let mut truncated = start > tail;
        if truncated {
            start = tail;
        }
        let age = max_age
            .unwrap_or(Duration::MAX)
            .min(delegation::RESULT_RETENTION);
        while start < tail
            && self.entries[start]
                .at
                .elapsed()
                .is_ok_and(|elapsed| elapsed > age)
        {
            truncated = true;
            start += 1;
        }
        Batch {
            cursor: if start == 0 {
                self.base.clone()
            } else {
                self.entries[start - 1].id.clone()
            },
            truncated,
            events: self.entries.iter().skip(start).cloned().collect(),
        }
    }
}

struct Batch {
    cursor: String,
    truncated: bool,
    events: Vec<Event>,
}

type Feed = watch::Sender<Log>;

/// Both hosts (private agents and visible chats) publish to one ordered feed.
/// Only subscribed sessions get a journal. With no live stream, the journal
/// stays on disk so work completed while the client was away can be replayed.
pub(crate) struct Journal {
    directory: PathBuf,
    feeds: Mutex<HashMap<PathBuf, Weak<Feed>>>,
}

impl Journal {
    pub(super) fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            feeds: Mutex::default(),
        }
    }

    fn path(&self, session: &str) -> PathBuf {
        self.directory
            .join(format!("{:x}", Sha256::digest(session.as_bytes())))
    }

    fn feed(&self, session: &str, create: bool) -> anyhow::Result<Option<Arc<Feed>>> {
        let path = self.path(session);
        let mut feeds = self.feeds.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(feed) = feeds.get(&path).and_then(Weak::upgrade) {
            return Ok(Some(feed));
        }
        let log = match fs::read(&path) {
            Ok(data) => serde_json::from_slice(&data)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if !create {
                    return Ok(None);
                }
                fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(&self.directory)?;
                let log = Log {
                    base: uuid::Uuid::new_v4().to_string(),
                    entries: VecDeque::new(),
                };
                log.save(&path)?;
                log
            }
            Err(error) => return Err(error.into()),
        };
        let feed = Arc::new(watch::channel(log).0);
        feeds.retain(|_, feed| feed.strong_count() > 0);
        feeds.insert(path, Arc::downgrade(&feed));
        Ok(Some(feed))
    }

    pub(crate) fn finished(&self, agent: &delegation::Agent, mark: &str) {
        if let Err(error) = self.record(agent, mark) {
            // Never turn an accepted task outcome into a tool error.
            eprintln!("Cannot save agent completion notification: {error}");
        }
    }

    fn record(&self, agent: &delegation::Agent, mark: &str) -> anyhow::Result<()> {
        let Some(feed) = self.feed(&agent.root, false)? else {
            return Ok(());
        };
        let path = self.path(&agent.root);
        let id = format!("{}.{mark}", agent.id);
        let mut saved = Ok(());
        feed.send_if_modified(|log| {
            if log.entries.iter().any(|e| e.id == id) {
                return false;
            }
            log.entries.push_back(Event {
                id,
                at: SystemTime::now(),
                agent: agent.id.clone(),
                status: agent.status.clone(),
            });
            while log.entries.len() > LIMIT
                || log.entries.front().is_some_and(|e| {
                    e.at.elapsed()
                        .is_ok_and(|elapsed| elapsed > delegation::RESULT_RETENTION)
                })
            {
                log.base = log.entries.pop_front().unwrap().id;
            }
            saved = log.save(&path);
            true
        });
        saved
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Request {
    name: String,
    #[serde(default)]
    arguments: serde_json::Map<String, Value>,
    cursor: Option<String>,
    max_age_ms: Option<u64>,
    max_events: Option<std::num::NonZeroUsize>,
    heartbeat_ms: Option<std::num::NonZeroU64>,
}

impl Client {
    pub(super) fn offers_events(&self) -> bool {
        !self.hello.blocking && self.hello.can_ask && !self.hello.remote
    }

    pub(super) async fn event_request(
        &self,
        method: &str,
        params: &Value,
        id: &Value,
        cancelled: &CancellationToken,
    ) -> Answer {
        if method == "events/list" {
            return Ok(json!({"events":[{
                "name":FINISHED,"description":"An agent in this session finished work. Use list_agents to read its report. MCP Tasks already deliver their own reports.",
                "delivery":["push","poll"],
                "inputSchema":{"type":"object","properties":{},"additionalProperties":false},
                "payloadSchema":{"type":"object","required":["agent_id","status"],
                    "properties":{"agent_id":{"type":"string"},"status":{"type":"string"}}}
            }],"ttlMs":0,"cacheScope":"private"}));
        }
        let request: Request = serde_json::from_value(params.clone())
            .map_err(|_| (INVALID_PARAMS, "Invalid event subscription".to_owned()))?;
        if request.name != FINISHED {
            return Err((-32023, "Unknown event".into()));
        }
        if !request.arguments.is_empty() {
            return Err((INVALID_PARAMS, "agent.finished takes no arguments".into()));
        }
        // The stdio relay, not a request parameter, selects the Claude session.
        let session = format!(
            "{}{}",
            delegation::EXTERNAL_PREFIX,
            super::session_key(&self.session, self.hello.remote)
        );
        let feed = self
            .hosts
            .agents
            .events
            .feed(&session, true)
            .map_err(|_| (UNAVAILABLE, "Cannot open session events".to_owned()))?
            .expect("created feed");
        let mut changes = feed.subscribe();
        let mut batch = changes.borrow_and_update().after(
            request.cursor.as_deref(),
            request.max_age_ms.map(Duration::from_millis),
        );
        if method == "events/poll" {
            let mut count = request.max_events.map_or(LIMIT, |n| n.get());
            if batch.truncated {
                // Signal a gap before returning any events after it.
                count = 0;
            }
            let more = batch.events.len() > count;
            batch.events.truncate(count);
            let cursor = batch.events.last().map_or(&batch.cursor, |event| &event.id);
            let occurrences: Vec<_> = batch.events.iter().map(Event::occurrence).collect();
            return Ok(
                json!({"events":occurrences,"cursor":cursor,"truncated":batch.truncated,
                "hasMore":more,"nextPollMs":5000}),
            );
        }
        let heartbeat = request
            .heartbeat_ms
            .map_or(30_000, |v| v.get().clamp(1000, 60_000));
        let meta = json!({SUBSCRIPTION:id});
        let notify = |method: &str, mut params: Value| {
            params["_meta"] = meta.clone();
            self.out
                .send(json!({"jsonrpc":"2.0","method":method,"params":params}))
        };
        let stream = async {
            let mut first = true;
            loop {
                if first || batch.truncated {
                    notify(
                        "notifications/events/active",
                        json!({"cursor":batch.cursor,"truncated":batch.truncated,"heartbeatMs":heartbeat}),
                    ).await?;
                    first = false;
                    batch.truncated = false;
                }
                for event in batch.events.drain(..) {
                    let mut occurrence = event.occurrence();
                    occurrence["cursor"] = json!(event.id);
                    notify("notifications/events/event", occurrence).await?;
                    batch.cursor = event.id;
                }
                tokio::select! {
                    changed = changes.changed() => {
                        if changed.is_err() {break;}
                        batch = changes.borrow_and_update().after(Some(&batch.cursor),None);
                    }
                    _ = tokio::time::sleep(Duration::from_millis(heartbeat)) => {
                        notify("notifications/events/heartbeat",json!({"cursor":batch.cursor})).await?;
                    }
                }
            }
            Ok::<_, tokio::sync::mpsc::error::SendError<Value>>(())
        };
        tokio::select! {
            biased;
            _ = cancelled.cancelled() => {}
            _ = self.out.closed() => {}
            _ = stream => {}
        }
        Ok(json!({"_meta":meta}))
    }
}

/// Resume only from positions forwarded to the stdio client. Without this
/// a daemon restart would replay a stream's original "start from now" request.
pub(super) fn checkpoint(waiting: &mut [(String, Value, String)], notification: &Value) {
    if !matches!(
        notification["method"].as_str(),
        Some(
            "notifications/events/active"
                | "notifications/events/event"
                | "notifications/events/heartbeat"
        )
    ) {
        return;
    }
    let params = &notification["params"];
    let subscription = &params["_meta"][SUBSCRIPTION];
    if let Some((_, _, line)) = waiting.iter_mut().find(|(_, id, _)| id == subscription)
        && let Ok(mut message) = serde_json::from_str::<Value>(line)
        && message["method"] == "events/stream"
        && let Some(request) = message["params"].as_object_mut()
    {
        request.insert("cursor".into(), params["cursor"].clone());
        // maxAgeMs limits initial replay only. A daemon reconnect continues
        // this live stream, including work finished while it was disconnected.
        request.remove("maxAgeMs");
        *line = message.to_string();
    }
}
