//! Lets coding agents outside Codex Desktop, such as Claude Code and
//! Antigravity, run Codex, Claude and ACP agents through the daemon.
//!
//! Each session starts `comradex agents-mcp`, a stdio relay to this host. The
//! host is an MCP server: work runs as MCP tasks where the client supports
//! them. All sessions share one router connection, so agents keep running when
//! a session or its relay ends.
//!
//! Agents work in a home of their own, out of the person's chat lists. An
//! agent the person wants to open in the Codex app is started in the usual
//! home instead, over a second connection.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::{Notify, mpsc, oneshot},
    task::JoinSet,
};
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    sync::CancellationToken,
};

use crate::{
    agent_approvals::{self, Request},
    agent_home::{self, AgentHome},
    delegation,
    local_acp::{HostedAcp, LocalAcp},
    router::{self, Connection, ExternalCall, NativeEnvironment},
};

#[path = "agent_events.rs"]
pub(crate) mod events;

const PROTOCOL: &str = "2026-07-28";
const TASKS: &str = "io.modelcontextprotocol/tasks";
const UNSUPPORTED_PROTOCOL: i64 = -32022;
const MISSING_CAPABILITY: i64 = -32021;
const INVALID_PARAMS: i64 = -32602;
const METHOD_NOT_FOUND: i64 = -32601;
const UNAVAILABLE: i64 = -32000;
const INITIALIZE_ID: &str = "comradex-agent-host-initialize";
const LOGIN_ID: &str = "comradex-agent-host-login";
const RENEW_LOGIN: &str = "account/chatgptAuthTokens/refresh";
/// Asks for an agent the person can open in the Codex app.
const SHOW: &str = "show_in_codex";
const MAX_LINE: usize = 4 * 1024 * 1024;
const MAX_CLIENTS: usize = 256;
/// Clients ignore further questions on the same task.
const MAX_QUESTIONS: usize = 16;
const CANNOT_ASK: &str = "this app cannot show the question";
const POLL_INTERVAL_MS: u64 = 2_000;
/// How long a finished task stays in memory. Its result is kept on disk.
const FINISHED_RETENTION: Duration = Duration::from_secs(6 * 3600);
/// How long a request may wait for its agent's task to be registered.
const REQUEST_GRACE: Duration = Duration::from_secs(5);
/// How long a question waits for a closed session to be resumed.
const ABANDONED_QUESTION: Duration = Duration::from_secs(30 * 60);
const IDLE_SHUTDOWN: Duration = Duration::from_secs(300);
const ROOTS_TIMEOUT: Duration = Duration::from_secs(10);
const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the first call after a daemon start waits for its other services.
const SERVICES_TIMEOUT: Duration = Duration::from_secs(5);
const OVERRULE_TIMEOUT: Duration = Duration::from_secs(30);
const START_TIMEOUT: Duration = Duration::from_secs(60);
const RECONNECT_TIMEOUT: Duration = Duration::from_secs(60);
/// The sessions of chats over the network, whose access the daemon sets.
pub const REMOTE_SESSION: &str = "remote-";
/// How often to try to carry on an agent's work, waiting longer each time.
const CARRY_ON_ATTEMPTS: u32 = 8;
const CARRY_ON_MAX_DELAY: Duration = Duration::from_secs(30);

/// Include provider access in the remote connector's consent screen.
pub fn cloud_enabled() -> bool {
    router::CloudConfig::for_external_mcp().is_some()
}

pub fn socket(root: &Path) -> PathBuf {
    root.join("sockets/agents.sock")
}

/// The most an outside session's agents may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Sandbox {
    ReadOnly,
    WorkspaceWrite,
    DangerFullAccess,
}

/// Who answers when an agent needs approval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Approvals {
    /// Ask in the session where it can show a question; otherwise decline.
    Ask,
    /// The agent's own automatic reviewer decides.
    Auto,
    /// Never ask; work outside the sandbox fails.
    Never,
}

/// The relay's first line. These settings come from the person's plugin
/// configuration; the model cannot change them.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Hello {
    /// Set by the HTTP bridge, never by a client conversation identifier.
    #[serde(default)]
    pub remote: bool,
    pub cwd: PathBuf,
    pub session: Option<String>,
    pub sandbox: Sandbox,
    /// Let ACP agents have full access even if `sandbox` is narrower. They
    /// cannot be sandboxed, but ask as their provider's own rules say.
    #[serde(default)]
    pub acp_full_access: bool,
    pub approvals: Approvals,
    /// Hold each call until the agent finishes, for clients that run calls in
    /// the background themselves.
    pub blocking: bool,
    /// Whether the client can show the person a question from a task.
    pub can_ask: bool,
}

pub(crate) struct Config {
    pub codex: PathBuf,
    pub facade: PathBuf,
    pub cwd: PathBuf,
    pub path: Option<String>,
    pub agents: Arc<[HostedAcp]>,
    pub pool_pressure:
        Option<tokio::sync::watch::Receiver<crate::orchestrator::PoolPressureSnapshot>>,
    pub shared_orchestration: crate::orchestrator::SharedOrchestration,
    /// The sessions of chats over the network, as configured now.
    pub remote_sessions: Arc<[Hello]>,
}

/// The session a call acts for and the most its agents may do.
#[derive(Clone)]
struct Caller {
    session: String,
    snapshot: Value,
}

impl Caller {
    /// Whether an automatic reviewer decides for its agents.
    fn reviewed(&self) -> bool {
        self.snapshot["approvalsReviewer"] == "auto_review"
    }
}

#[derive(Clone)]
struct Link {
    calls: mpsc::Sender<ExternalCall>,
    /// Unbounded so that an answer to an agent is never dropped.
    input: mpsc::UnboundedSender<Value>,
    closed: CancellationToken,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Working,
    Completed,
    Failed,
    Cancelled,
}

/// An agent a request concerns, and the turn it was in.
struct Owner {
    agent: String,
    name: String,
    turn: Value,
}

/// A native request, and the agents it concerns: the one asking, then each
/// one's parent.
struct Pending {
    request: Request,
    session: String,
    owners: Vec<Owner>,
    since: Instant,
}

impl Pending {
    /// Gives the request back if the router did not say whose it is.
    fn new(request: Request) -> Result<Self, Box<Request>> {
        let owner = &request.params["comradexAgent"];
        let Some(session) = owner["session"].as_str().map(str::to_owned) else {
            return Err(Box::new(request));
        };
        let owners = owner["agents"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|owner| {
                Some(Owner {
                    agent: owner["agent_id"].as_str()?.into(),
                    name: owner["name"].as_str()?.into(),
                    turn: owner["turn_id"].clone(),
                })
            })
            .collect();
        Ok(Self {
            request,
            session,
            owners,
            since: Instant::now(),
        })
    }
}

struct Question {
    pending: Pending,
    form: Value,
}

struct Task {
    session: String,
    agent: String,
    status: Status,
    message: String,
    text: String,
    /// The agent ran and failed, which is a result and not a failed request.
    is_error: bool,
    created: SystemTime,
    updated: SystemTime,
    finished: Option<Instant>,
    can_ask: bool,
    questions: BTreeMap<String, Question>,
    asked: usize,
    /// Actions the person allowed after automatic review turned them down. The
    /// task's watcher passes them on.
    overruled: Vec<Pending>,
    /// The client stopped the task, so nothing may start its agent again.
    stopping: bool,
    refusals: Vec<String>,
    changed: Arc<Notify>,
    /// Counts follow-ups that joined this task, so that a result read before
    /// one of them is not taken for the final result.
    joined: u64,
}

#[derive(Default)]
struct State {
    link: Option<Link>,
    /// Replies this host waits for from Codex itself.
    replies: HashMap<String, oneshot::Sender<Value>>,
    tasks: HashMap<String, Task>,
    /// Requests whose agents have no registered task yet.
    unrouted: Vec<Pending>,
    /// Files of each file change in progress; approvals do not name them.
    files: HashMap<String, Vec<String>>,
    running: HashSet<String>,
    /// Each thread's last turn that ended.
    ended: HashMap<String, Value>,
    idle_since: Option<Instant>,
    /// Open connections of each session, and when it last had one.
    sessions: HashMap<String, (usize, Instant)>,
    /// Agents whose work is being carried on.
    carrying_on: HashSet<String>,
}

pub(crate) struct ExternalCalls {
    pub cloud: Option<router::CloudConfig>,
    remote_sessions: Arc<[Hello]>,
    pub incoming: mpsc::Receiver<ExternalCall>,
    pub events: Arc<events::Journal>,
}

impl ExternalCalls {
    pub(crate) fn restrict_cloud_agents(&self, registry: &mut delegation::Registry) {
        restrict_cloud_agents(registry, self.cloud.is_some(), &self.remote_sessions);
    }
}

// A project name may be removed or mapped to another folder while the
// daemon is down. Never reattach its hosted sessions to the new project.
fn restrict_cloud_agents(registry: &mut delegation::Registry, enabled: bool, sessions: &[Hello]) {
    registry.agents.retain(|_, agent| {
        if agent.cloud.is_none() || !agent.serves_external() {
            return true;
        }
        if !enabled {
            return false;
        }
        let Some(access) = &agent.access else {
            return false;
        };
        if access["remoteProject"] == false {
            return true;
        }
        let session = agent.root.strip_prefix(delegation::EXTERNAL_PREFIX);
        sessions.iter().any(|hello| {
            hello.session.as_deref() == session
                && hello.sandbox != Sandbox::ReadOnly
                && hello
                    .cwd
                    .canonicalize()
                    .is_ok_and(|path| access["cloudRoot"] == json!(path))
        })
    });
}

struct Host {
    cloud: Option<router::CloudConfig>,
    config: Config,
    events: Arc<events::Journal>,
    /// Where these agents live, unless in the person's own homes.
    home: Option<AgentHome>,
    services: tokio::sync::Mutex<JoinSet<Result<()>>>,
    state: Mutex<State>,
    starting: tokio::sync::Mutex<()>,
    clients: AtomicUsize,
    shutdown: CancellationToken,
}

fn now_rfc3339(time: SystemTime) -> String {
    let seconds = time
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    let (days, rest) = (seconds / 86_400, seconds % 86_400);
    // Civil date from a day count, with years starting in March.
    let shifted = days + 719_468;
    let era = shifted / 146_097;
    let day_of_era = shifted % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rest / 3_600,
        rest / 60 % 60,
        rest % 60
    )
}

/// The path of a `file://` URI, which percent-encodes unusual characters.
fn file_path(uri: &str) -> Option<PathBuf> {
    let mut encoded = uri.strip_prefix("file://")?.bytes();
    let mut path = Vec::new();
    while let Some(byte) = encoded.next() {
        path.push(if byte == b'%' {
            let digits = [encoded.next()?, encoded.next()?];
            u8::from_str_radix(std::str::from_utf8(&digits).ok()?, 16).ok()?
        } else {
            byte
        });
    }
    let path = PathBuf::from(String::from_utf8(path).ok()?);
    path.is_absolute().then_some(path)
}

fn tool_text(text: impl Into<String>, is_error: bool) -> Value {
    json!({"content":[{"type":"text","text":text.into()}],"isError":is_error})
}

/// Clients show the task ID to the model instead of the call's own answer, so
/// it starts with the agent's name. The rest finds the agent and its turn
/// again after a restart.
fn task_id(agent: &Value) -> String {
    let name: String = agent["name"]
        .as_str()
        .unwrap_or("agent")
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .take(40)
        .collect();
    let id = agent["agent_id"].as_str().unwrap_or("");
    format!("{name}.{id}.{}", turn_mark(agent))
}

fn turn_mark(agent: &Value) -> String {
    let turn = agent["task_turn"].as_str().or(agent["turn_id"].as_str());
    delegation::turn_mark(turn.unwrap_or(""))
}

/// The agent and the turn mark in a task ID.
fn task_turn(task: &str) -> Option<(&str, &str)> {
    let mut parts = task.split('.');
    let (_, agent, turn) = (parts.next()?, parts.next()?, parts.next()?);
    parts.next().is_none().then_some((agent, turn))
}

fn unix_time(seconds: &Value) -> Option<SystemTime> {
    SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(seconds.as_u64()?))
}

/// `folders` starts with the working folder; agents may write in all of them.
fn snapshot(hello: &Hello, folders: &[PathBuf]) -> Value {
    let sandbox = match hello.sandbox {
        Sandbox::ReadOnly => json!({"type":"readOnly","networkAccess":false}),
        Sandbox::WorkspaceWrite => json!({"type":"workspaceWrite","writableRoots":folders,
            "networkAccess":false,"excludeSlashTmp":false,"excludeTmpdirEnvVar":false}),
        Sandbox::DangerFullAccess => json!({"type":"dangerFullAccess"}),
    };
    let (policy, reviewer) = match hello.approvals {
        Approvals::Ask => ("on-request", "user"),
        Approvals::Auto => ("on-request", "auto_review"),
        Approvals::Never => ("never", "user"),
    };
    json!({"cwd":folders[0],"approvalPolicy":policy,"approvalsReviewer":reviewer,
        "remoteProject":hello.remote,
        "sandbox":sandbox,delegation::ACP_FULL_ACCESS:hello.acp_full_access,"disabledPluginIds":[],
        "thread":{"ephemeral":false,"projectId":null,"historyMode":null}})
}

/// Inspect the project before dispatch so directory walks never stall the
/// shared router. A remote chat selects a checkout by name, never by path.
fn prepare_project_spawn(snapshot: &mut Value, args: &mut Value) -> Result<()> {
    use crate::worktree::{RemoteLayout, collection_repo, remote_layout};
    let project =
        Path::new(snapshot["cwd"].as_str().context("Missing remote project")?).canonicalize()?;
    let hosted = args["execution"] == "cloud";
    let repo = match remote_layout(&project)? {
        RemoteLayout::Plain if hosted => bail!("Cloud delegation needs a GitHub checkout"),
        RemoteLayout::Plain => return Ok(()),
        RemoteLayout::Repository => project.clone(),
        RemoteLayout::Collection => {
            let name = args
                .as_object_mut()
                .and_then(|a| a.remove("repository"))
                .context("Specify repository for this project")?;
            collection_repo(
                &project,
                name.as_str()
                    .context("repository must be a checkout name")?,
            )?
        }
    };
    if hosted {
        // The provider owns the checkout. Never create a detached local worktree
        // or accept a free-form path or GitHub slug from a connected client.
        if args.get("repo").is_some() || args.get("repository").is_some() {
            bail!("Select a checkout by repository name only for a multi-repository project");
        }
        snapshot["cloudRoot"] = json!(project);
        snapshot["cwd"] = json!(repo);
        return Ok(());
    }
    if !args.is_object() || args.get("isolation").is_some_and(|mode| mode != "worktree") {
        bail!("Git repositories require worktree isolation when accessed through remote MCP");
    }
    args["isolation"] = json!("worktree");
    snapshot["remoteRoot"] = json!(project);
    snapshot["cwd"] = json!(repo);
    Ok(())
}

/// The shared tools, described for a session outside Codex Desktop.
fn tools(hello: &Hello, cloud: bool) -> Vec<Value> {
    let access = match hello.sandbox {
        Sandbox::ReadOnly if hello.acp_full_access => {
            "Agents here are limited to read-only access, which only the codex harness supports, except that acp agents may have full access and ask before using it."
        }
        Sandbox::WorkspaceWrite if hello.acp_full_access => {
            "Agents here may read files and write in this workspace. Only acp agents may have full access, and they ask before using it."
        }
        Sandbox::ReadOnly => {
            "Agents here are limited to read-only access, which only the codex harness supports."
        }
        Sandbox::WorkspaceWrite => {
            "Agents here may read files and write in this workspace. The acp harness needs full access, which is off for this session."
        }
        Sandbox::DangerFullAccess => "Agents here may have full access to this computer.",
    };
    let mut tools = delegation::task_catalog();
    for tool in &mut tools {
        let schema = &mut tool["inputSchema"];
        if schema["properties"]["agent_id"].is_object() {
            schema["properties"]["agent_id"]["description"] = json!("The agent's name or ID.");
        }
        let description = match tool["name"].as_str().unwrap_or("") {
            "spawn_agent" => {
                let properties = tool["inputSchema"]["properties"]
                    .as_object_mut()
                    .expect("tool schemas have properties");
                if cloud && hello.sandbox != Sandbox::ReadOnly {
                    properties["execution"]["description"] = json!("Defaults to local. For explicitly requested hosted Codex or Claude work use cloud. The provider controls permissions. Omit local options and show_in_codex.");
                    if !hello.remote {
                        properties.insert("repository".into(), json!({"type":"string","minLength":1,
                            "description":"For cloud work in a folder containing multiple checkouts, name a direct child repository."}));
                    }
                } else {
                    properties.remove("execution");
                }
                properties.remove("repo");
                properties.remove("notify_parent");
                properties.remove("idempotency_key");
                properties.insert(SHOW.into(), json!({"type":"boolean","description":
                    "Set only when the person asks for a chat they can open and continue in the Codex app. Agents stay out of the app's chat list otherwise."}));
                properties["name"]["description"] = json!(
                    "Short unique name for the agent. Use it to address the agent in the other tools."
                );
                tool["inputSchema"]["required"] = json!(["name", "harness", "model", "message"]);
                Some(format!(
                    "Start an agent in Codex, Claude or a configured ACP provider and give it its first task. It cannot see this conversation, so write a self-contained briefing. The agent keeps its context after the task ends; use followup_task for more work. Call list_capabilities first for available models. {access}"
                ))
            }
            "followup_task" => Some(
                "Give an agent you started another task in its existing session. If it is still working, this steers its current task instead."
                    .into(),
            ),
            "wait_agent" => Some(
                "Wait up to 60 seconds for an agent and return its state. Only needed when starting its work did not already run in the background or return its report."
                    .into(),
            ),
            "list_agents" => {
                Some("List this session's agents with their status and latest reports.".into())
            }
            "interrupt_agent" => Some(
                "Stop an agent's current work, and that of agents it started. The agent and its edits remain, and followup_task can continue it."
                    .into(),
            ),
            _ => None,
        };
        if let Some(description) = description {
            tool["description"] = json!(description);
        }
    }
    tools
}

impl Task {
    fn open(&self) -> bool {
        self.finished.is_none()
    }

    fn touch(&mut self) {
        self.updated = SystemTime::now();
        self.changed.notify_waiters();
    }

    fn finish(&mut self, status: Status, message: String, text: String) {
        self.status = status;
        self.message = message;
        self.text = text;
        self.finished = Some(Instant::now());
        self.touch();
    }

    fn view(&self, id: &str) -> Value {
        let status = match self.status {
            Status::Working if self.questions.is_empty() => "working",
            Status::Working => "input_required",
            Status::Completed => "completed",
            Status::Failed => "failed",
            Status::Cancelled => "cancelled",
        };
        // The limit counts from creation, so it is known once the work ends.
        let ttl = self.finished.map(|_| {
            let ran = self.updated.duration_since(self.created);
            (ran.unwrap_or_default() + delegation::RESULT_RETENTION).as_millis() as u64
        });
        let mut view = json!({"taskId":id,"status":status,"statusMessage":self.message,
            "createdAt":now_rfc3339(self.created),"lastUpdatedAt":now_rfc3339(self.updated),
            "ttlMs":ttl,"pollIntervalMs":POLL_INTERVAL_MS});
        match self.status {
            Status::Working if !self.questions.is_empty() => {
                let requests: Map<String, Value> = self
                    .questions
                    .iter()
                    .map(|(key, question)| {
                        (
                            key.clone(),
                            json!({"method":"elicitation/create","params":question.form}),
                        )
                    })
                    .collect();
                view["inputRequests"] = json!(requests);
            }
            Status::Completed => view["result"] = tool_text(&self.text, self.is_error),
            Status::Failed => {
                view["error"] = json!({"code":UNAVAILABLE,"message":self.text});
            }
            _ => {}
        }
        view
    }
}

impl State {
    fn send(&self, message: Value) {
        if let Some(link) = &self.link
            && link.input.send(message).is_err()
        {
            eprintln!("Agent host could not answer a native request");
        }
    }

    fn respond(&self, request: &Request, result: Value) {
        self.send(json!({"id":request.id,"result":result}));
    }

    /// Refuse a request that nobody could be asked about. The router keeps the
    /// refusal with the turn that asked and with the one whose task was to ask,
    /// so it is part of their results and of no others.
    fn decline(&mut self, task: Option<&str>, pending: &Pending, why: &str) {
        if pending.request.is_denied() {
            // The agent has its answer already; only its caller may not know.
            if let Some(task) = task.and_then(|id| self.tasks.get_mut(id))
                && task.refusals.len() < delegation::MAX_REFUSALS
            {
                task.refusals.push(format!(
                    "{} (automatic review turned it down; {why})",
                    pending.request.summary()
                ));
            }
            return;
        }
        let refused = format!("{} ({why})", pending.request.summary());
        let mut owners: Vec<&Owner> = pending.owners.first().into_iter().collect();
        if let Some(task) = task.and_then(|id| self.tasks.get_mut(id)) {
            owners.extend(
                pending
                    .owners
                    .iter()
                    .skip(1)
                    .find(|owner| owner.agent == task.agent),
            );
            if task.refusals.len() < delegation::MAX_REFUSALS {
                task.refusals.push(refused.clone());
            }
        }
        let agents: Vec<Value> = owners
            .iter()
            .map(|owner| json!({"agent_id":owner.agent,"turn_id":owner.turn}))
            .collect();
        self.send(
            json!({"id":pending.request.id,"result":pending.request.decline(),
            delegation::REFUSED:{"request":refused,"agents":agents}}),
        );
    }

    /// The open task nearest to the agent asking: its own, or else that of the
    /// closest agent above it. Also returns that agent's name.
    fn nearest_task(&self, pending: &Pending) -> Option<(String, String)> {
        pending.owners.iter().find_map(|owner| {
            let (id, _) = self.tasks.iter().find(|(_, task)| {
                task.open() && task.agent == owner.agent && task.session == pending.session
            })?;
            Some((id.clone(), owner.name.clone()))
        })
    }

    /// Ask through the nearest open task. Without one, the request waits
    /// briefly: an agent may ask before its caller has recorded the task.
    fn route(&mut self, pending: Pending) {
        let Some((id, name)) = self.nearest_task(&pending) else {
            self.unrouted.push(pending);
            return;
        };
        let task = self.tasks.get_mut(&id).expect("the task was just found");
        if pending.request.is_denied()
            && task.questions.values().any(|question| {
                let request = &question.pending.request;
                request.is_denied() && request.params["action"] == pending.request.params["action"]
            })
        {
            // The agent tried the same thing again before the person answered.
            return;
        }
        let why = if !task.can_ask {
            CANNOT_ASK
        } else if task.asked >= MAX_QUESTIONS {
            "too many questions in one task"
        } else if let Some(form) = pending.request.form(&name) {
            task.asked += 1;
            task.message = format!("Waiting for you: wants to {}", pending.request.summary());
            task.questions.insert(
                format!("question-{}", task.asked),
                Question { pending, form },
            );
            task.touch();
            return;
        } else {
            "this question cannot be shown here"
        };
        self.decline(Some(&id), &pending, why);
    }

    /// Whether the person still has to answer about an action that automatic
    /// review turned down, for a task whose agent has finished.
    fn awaits_overruling(&self, id: &str, joined: u64) -> bool {
        self.tasks.get(id).is_some_and(|task| {
            task.joined == joined
                && task.overruled.is_empty()
                && task
                    .questions
                    .values()
                    .any(|question| question.pending.request.is_denied())
        })
    }

    fn drop_questions(&mut self, id: &str, why: &str, matches: impl Fn(&Question) -> bool) {
        let Some(task) = self.tasks.get_mut(id) else {
            return;
        };
        let keys: Vec<String> = task
            .questions
            .iter()
            .filter(|(_, question)| matches(question))
            .map(|(key, _)| key.clone())
            .collect();
        if keys.is_empty() {
            return;
        }
        let dropped: Vec<Question> = keys
            .iter()
            .filter_map(|key| task.questions.remove(key))
            .collect();
        task.message = "Working".into();
        task.touch();
        for question in dropped {
            self.decline(Some(id), &question.pending, why);
        }
    }

    /// The client that last asked about a task is the one that answers its
    /// questions. A session can move to an app that cannot show them. A request
    /// that does not say leaves the task as it is.
    fn adopt(&mut self, id: &str, can_ask: Option<bool>) {
        let Some(can_ask) = can_ask else {
            return;
        };
        let Some(task) = self.tasks.get_mut(id).filter(|task| task.open()) else {
            return;
        };
        task.can_ask = can_ask;
        if !can_ask {
            self.drop_questions(id, CANNOT_ASK, |_| true);
        }
    }

    fn reroute(&mut self) {
        for pending in std::mem::take(&mut self.unrouted) {
            self.route(pending);
        }
    }

    fn forget_request(&mut self, id: &Value) {
        self.unrouted.retain(|pending| pending.request.id != *id);
        for task in self.tasks.values_mut() {
            let before = task.questions.len();
            task.questions
                .retain(|_, question| question.pending.request.id != *id);
            if task.questions.len() != before {
                task.touch();
            }
        }
    }

    fn answer(&mut self, task: &str, key: &str, response: &Value) {
        let Some(open) = self.tasks.get_mut(task) else {
            return;
        };
        let Some(question) = open.questions.remove(key) else {
            return;
        };
        open.message = "Working".into();
        open.touch();
        let request = &question.pending.request;
        let answer = request.answer(response);
        if !request.is_denied() {
            self.respond(request, answer);
        } else if answer["approved"] == true {
            open.overruled.push(question.pending);
        }
    }

    fn record(&mut self, caller: &Caller, id: &str, agent: &Value, can_ask: bool) {
        self.open_task(caller, id, agent, can_ask);
        if !is_running(agent) {
            self.settle(id, agent);
        }
    }

    fn open_task(&mut self, caller: &Caller, id: &str, agent: &Value, can_ask: bool) {
        let created = unix_time(&agent["started_at"]).unwrap_or_else(SystemTime::now);
        self.tasks.insert(
            id.to_owned(),
            Task {
                session: caller.session.clone(),
                agent: agent["agent_id"].as_str().unwrap_or("").to_owned(),
                status: Status::Working,
                message: "Working".into(),
                text: String::new(),
                is_error: false,
                created,
                updated: created,
                finished: None,
                can_ask,
                questions: BTreeMap::new(),
                asked: 0,
                overruled: Vec::new(),
                stopping: false,
                refusals: Vec::new(),
                changed: Arc::new(Notify::new()),
                joined: 0,
            },
        );
    }

    /// Fail a task whose outcome the host cannot learn.
    fn lose(&mut self, id: &str, why: String) {
        self.drop_questions(id, "Comradex lost its agent", |_| true);
        if let Some(task) = self.tasks.get_mut(id) {
            task.finish(Status::Failed, "Failed".into(), why);
        }
    }

    /// Record the outcome of a finished agent on its task.
    fn settle(&mut self, id: &str, agent: &Value) {
        let Some(task) = self.tasks.get_mut(id) else {
            return;
        };
        // Closed first, so that a question moves on to another task. One from
        // an agent this one started may still have a task to be asked in.
        task.finished = Some(Instant::now());
        let asked_by_itself = |pending: &Pending| {
            pending
                .owners
                .first()
                .is_some_and(|owner| agent["agent_id"] == owner.agent)
        };
        for question in std::mem::take(&mut task.questions).into_values() {
            let pending = question.pending;
            if !asked_by_itself(&pending) && self.nearest_task(&pending).is_some() {
                self.route(pending);
            } else {
                self.decline(Some(id), &pending, "its parent agent finished");
            }
        }
        let task = self.tasks.get_mut(id).expect("the task was just found");
        // The router may not have recorded the latest of this task's own yet.
        let mut refusals: Vec<String> = agent["declined_requests"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|request| request.as_str().map(str::to_owned))
            .collect();
        for refused in std::mem::take(&mut task.refusals) {
            if !refusals.contains(&refused) {
                refusals.push(refused);
            }
        }
        let mut note = String::new();
        if !refusals.is_empty() {
            note = format!(
                "\n\nComradex declined these requests from the agent:\n- {}",
                refusals.join("\n- ")
            );
        }
        if let Some(path) = agent["worktree_path"].as_str() {
            note.push_str(&format!("\n\nIts changes are in the worktree {path}"));
        }
        let report = agent["report"].as_str().unwrap_or("").trim();
        match agent["status"].as_str() {
            Some("completed") => {
                let report = if report.is_empty() {
                    "The agent finished without a report."
                } else {
                    report
                };
                task.finish(
                    Status::Completed,
                    "Finished".into(),
                    format!("{report}{note}"),
                );
            }
            Some("interrupted") => {
                let text = format!(
                    "Stopped before finishing. The agent is still available; use followup_task to continue.{note}"
                );
                task.finish(Status::Cancelled, text.clone(), text);
            }
            _ => {
                let report = if report.is_empty() {
                    "The agent failed without an error message."
                } else {
                    report
                };
                task.is_error = true;
                task.finish(
                    Status::Completed,
                    "The agent failed".into(),
                    format!("{report}{note}"),
                );
            }
        }
        if let Some(finished) = unix_time(&agent["finished_at"]) {
            task.updated = finished.max(task.created);
        }
    }
}

fn is_running(agent: &Value) -> bool {
    matches!(
        agent["status"].as_str(),
        Some("running" | "starting" | "interrupting")
    )
}

/// The daemon starts its services together, so one may not listen yet. A router
/// that misses it would refuse its agents until the next reconnect. After the
/// limit the router starts anyway and reports what is unavailable.
async fn wait_for_services(sockets: &[PathBuf], limit: Duration) {
    let _ = tokio::time::timeout(limit, async {
        for socket in sockets {
            while UnixStream::connect(socket).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    })
    .await;
}

impl Host {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The shared router connection, started on first use.
    async fn link(self: &Arc<Self>) -> Result<Link> {
        let _starting = self.starting.lock().await;
        if let Some(link) = self
            .state()
            .link
            .clone()
            .filter(|link| !link.closed.is_cancelled())
        {
            return Ok(link);
        }
        let mut codex_args = agent_home::codex_args([]);
        if let Some(home) = &self.home {
            self.open_home(home).await?;
            codex_args = home.codex_args();
        }
        let codex_home = self.home.as_ref().map(AgentHome::codex_home);
        let mut services = vec![self.config.facade.clone()];
        if let Some(root) = LocalAcp::root_for_socket(&self.config.facade) {
            services.extend(self.config.agents.iter().map(|agent| agent.socket(root)));
        }
        wait_for_services(&services, SERVICES_TIMEOUT).await;
        let (host, router) = UnixStream::pair()?;
        let (router_read, router_write) = router.into_split();
        let (host_read, mut host_write) = host.into_split();
        let (calls, external_calls) = mpsc::channel(64);
        let (input, mut messages) = mpsc::unbounded_channel::<Value>();
        let link = Link {
            calls,
            input,
            closed: CancellationToken::new(),
        };
        let (ready, initialized) = oneshot::channel();
        let (logged_in, login_reply) = oneshot::channel();
        {
            let mut state = self.state();
            state.link = Some(link.clone());
            state.replies.clear();
            state.replies.insert(INITIALIZE_ID.into(), ready);
            state.replies.insert(LOGIN_ID.into(), logged_in);
            state.running.clear();
            state.unrouted.clear();
        }
        let this = self.clone();
        let closed = link.closed.clone();
        tokio::spawn(async move {
            let config = &this.config;
            let result = router::run_connection(
                Connection {
                    codex: &config.codex,
                    args: &codex_args,
                    claude_socket: Some(config.facade.clone()),
                    codex_connection: None,
                    codex_ws_socket: None,
                    launcher: None,
                    launcher_disable_remote_control: false,
                    launcher_codex_socket: None,
                    shutdown: this.shutdown.child_token(),
                    launcher_pid: None,
                    native_environment: Some(NativeEnvironment {
                        cwd: &config.cwd,
                        path: config.path.as_deref(),
                        codex_home: codex_home.as_deref(),
                    }),
                    hosted_agents: Some(&config.agents),
                    pool_pressure: config.pool_pressure.clone(),
                    shared_orchestration: Some(config.shared_orchestration.clone()),
                    shared_remote_projects: None,
                    remote_control: None,
                    is_remote_client: false,
                    external_calls: Some(ExternalCalls {
                        cloud: this.cloud.clone(),
                        remote_sessions: config.remote_sessions.clone(),
                        incoming: external_calls,
                        events: this.events.clone(),
                    }),
                },
                router_read,
                router_write,
            )
            .await;
            if let Err(error) = result {
                eprintln!("Agent host's router stopped: {error:#}");
            }
            closed.cancel();
        });
        tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                if host_write
                    .write_all(format!("{message}\n").as_bytes())
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        let this = self.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(host_read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Ok(message) = serde_json::from_str(&line) {
                    this.router_message(message);
                }
            }
        });
        let start = async {
            link.input
                .send(json!({"id":INITIALIZE_ID,"method":"initialize","params":{
                    "clientInfo":{"name":delegation::EXTERNAL_CLIENT,"title":"Comradex Agents",
                        "version":env!("CARGO_PKG_VERSION")},
                    "capabilities":{"experimentalApi":true}}}))?;
            let login = async {
                match &self.home {
                    Some(home) => Some(home.login(false).await),
                    None => None,
                }
            };
            let (response, login) = tokio::join!(initialized, login);
            if let Some(error) = response?["error"]["message"].as_str() {
                bail!("{error}");
            }
            // Codex may use a provider that needs no sign-in, so go on without.
            match login {
                Some(Ok(login)) => {
                    link.input.send(
                        json!({"id":LOGIN_ID,"method":"account/login/start","params":login}),
                    )?;
                    if let Some(error) = login_reply.await?["error"]["message"].as_str() {
                        eprintln!("Codex agents have no sign-in: {error}");
                    }
                }
                Some(Err(error)) => eprintln!("Codex agents have no sign-in: {error:#}"),
                None => {}
            }
            // Signing in reloads Codex's settings, which fails what the router
            // asks for as soon as the connection is initialized.
            link.input.send(json!({"method":"initialized"}))?;
            Ok(())
        };
        let started = tokio::select! {
            _ = link.closed.cancelled() => Err(anyhow::anyhow!("Codex stopped while starting")),
            result = tokio::time::timeout(START_TIMEOUT, start) => {
                result.unwrap_or_else(|_| Err(anyhow::anyhow!("Codex did not start in time")))
            }
        };
        if let Err(error) = started {
            // Dropping the only sender closes the router's input.
            self.state().link = None;
            return Err(error.context("Start Codex for agents"));
        }
        // The router before this one took down whatever is recorded as running.
        self.carry_on_unfinished(delegation::Agent::running);
        Ok(link)
    }

    /// Start the router if a stop of the daemon left agents with work to do.
    /// Starting it has them carry on.
    async fn recover(self: Arc<Self>) {
        for attempt in 0..CARRY_ON_ATTEMPTS {
            if self.unfinished(delegation::Agent::running).is_empty() {
                return;
            }
            let Err(error) = self.link().await else {
                return;
            };
            eprintln!("Cannot carry on agents' work yet: {error:#}");
            if !self.pause(attempt).await {
                return;
            }
        }
    }

    /// Wait before another attempt. Returns false if the daemon stops.
    async fn pause(&self, attempt: u32) -> bool {
        let delay = Duration::from_secs(1 << attempt.min(16)).min(CARRY_ON_MAX_DELAY);
        tokio::select! {
            _ = self.shutdown.cancelled() => false,
            _ = tokio::time::sleep(delay) => true,
        }
    }

    /// Agents of outside sessions that were stopped under their work, each with
    /// the session it works for or why its work cannot be carried on.
    fn unfinished(
        &self,
        stopped: fn(&delegation::Agent) -> bool,
    ) -> Vec<(delegation::Agent, Result<Caller, String>)> {
        let registry = self.registry();
        let agents = registry.agents.values();
        agents
            .filter(|agent| agent.serves_external() && stopped(agent))
            .map(|agent| (agent.clone(), self.carrier(&registry, agent)))
            .collect()
    }

    fn carrier(
        &self,
        registry: &delegation::Registry,
        agent: &delegation::Agent,
    ) -> Result<Caller, String> {
        if let Some(why) = agent.stale() {
            return Err(why.into());
        }
        let session = agent.root.clone();
        let name = session.trim_start_matches(delegation::EXTERNAL_PREFIX);
        let snapshot = if is_remote_agent(registry, agent) {
            // Restarting is how a change to what these may do takes effect.
            let hello = self
                .config
                .remote_sessions
                .iter()
                .find(|hello| hello.session.as_deref() == Some(name))
                .ok_or("its project is no longer open to chats over the network")?;
            let folder = hello.cwd.canonicalize();
            snapshot(hello, &[folder.unwrap_or_else(|_| hello.cwd.clone())])
        } else {
            registry
                .access(agent)
                .cloned()
                .ok_or("its session's settings are not known")?
        };
        Ok(Caller { session, snapshot })
    }

    /// Have every agent that was stopped under its work carry it on.
    fn carry_on_unfinished(self: &Arc<Self>, stopped: fn(&delegation::Agent) -> bool) {
        for (agent, caller) in self.unfinished(stopped) {
            if self.state().carrying_on.insert(agent.id.clone()) {
                let this = self.clone();
                tokio::spawn(async move {
                    this.carry_on(&agent, caller).await;
                    this.state().carrying_on.remove(&agent.id);
                });
            }
        }
    }

    async fn carry_on(self: &Arc<Self>, agent: &delegation::Agent, caller: Result<Caller, String>) {
        let id = &agent.id;
        let (caller, mut why) = match caller {
            Ok(caller) => (caller, None),
            Err(why) => {
                let session = agent.root.clone();
                let snapshot = Value::Null;
                (Caller { session, snapshot }, Some(why))
            }
        };
        if why.is_none() {
            // Before the agent works again, so that its questions have a task:
            // its own, or that of a working agent that started it.
            let state = agent.state();
            let parent = self.registry().agents.remove(&agent.parent);
            let asks_itself = parent.is_none_or(|parent| !parent.running());
            let tracked = self
                .state()
                .tasks
                .values()
                .any(|task| task.open() && task.agent == *id);
            if asks_itself && !tracked && state["task_turn"].is_string() {
                self.track(&caller, task_id(&state), &state, None, true);
            }
            if agent.cloud.is_some() {
                // The router reattaches to hosted work. A local carry-on turn
                // would duplicate the provider's submission.
                return;
            }
            for attempt in 0..CARRY_ON_ATTEMPTS {
                let arguments = json!({"agent_id":id});
                match self.call(&caller, delegation::CARRY_ON, arguments).await {
                    Ok(_) => return,
                    Err(error) => why = Some(error),
                }
                if !self.pause(attempt).await {
                    return;
                }
            }
        }
        let report = format!(
            "Comradex restarted while this agent was working, and its work was not carried on: {}. Its chat and edits remain, and followup_task continues it.",
            why.unwrap_or_default().trim_end_matches('.')
        );
        for attempt in 0..CARRY_ON_ATTEMPTS {
            let arguments = json!({"agent_id":id,"give_up":report});
            let Err(error) = self.call(&caller, delegation::CARRY_ON, arguments).await else {
                return;
            };
            eprintln!("Could not end the work of agent {id}: {error}");
            if !self.pause(attempt).await {
                return;
            }
        }
    }

    /// Serve Claude and ACP agents from their own home, once it is needed.
    async fn open_home(&self, home: &AgentHome) -> Result<()> {
        let mut services = self.services.lock().await;
        let mut stopped = services.is_empty();
        while let Some(result) = services.try_join_next() {
            stopped = true;
            eprintln!("A service for agents stopped: {result:?}");
        }
        home.prepare().context("Prepare the agents' home")?;
        if stopped {
            services.shutdown().await;
            *services = home.serve(&self.shutdown);
        }
        Ok(())
    }

    /// The person's own Codex renews the sign-in; agents only borrow it.
    async fn renew_login(self: Arc<Self>, id: Value) {
        let login = match &self.home {
            Some(home) => home.login(true).await,
            None => Err(anyhow::anyhow!("these agents use the person's own home")),
        };
        self.state().send(match login {
            Ok(mut login) => {
                login
                    .as_object_mut()
                    .expect("login parameters")
                    .remove("type");
                json!({"id":id,"result":login})
            }
            Err(error) => {
                json!({"id":id,"error":{"code":UNAVAILABLE,"message":format!("{error:#}")}})
            }
        });
    }

    fn router_message(self: &Arc<Self>, message: Value) {
        let mut state = self.state();
        let Some(method) = message["method"].as_str() else {
            let waiting = message["id"]
                .as_str()
                .and_then(|id| state.replies.remove(id));
            if let Some(waiting) = waiting {
                let _ = waiting.send(message);
            }
            return;
        };
        if method == RENEW_LOGIN {
            tokio::spawn(self.clone().renew_login(message["id"].clone()));
            return;
        }
        let params = &message["params"];
        if let Some(id) = message.get("id") {
            if !agent_approvals::supported(method) {
                if let Some(link) = &state.link {
                    let _ = link.input.send(json!({"id":id,"error":{
                        "code":METHOD_NOT_FOUND,"message":"Not supported by this client"}}));
                }
                return;
            }
            let request = Request {
                id: id.clone(),
                thread: params["threadId"].as_str().unwrap_or("").into(),
                method: method.into(),
                params: params.clone(),
                files: params["itemId"]
                    .as_str()
                    .and_then(|item| state.files.get(item))
                    .cloned()
                    .unwrap_or_default(),
            };
            match Pending::new(request) {
                Ok(pending) => state.route(pending),
                Err(request) => state.respond(&request, request.decline()),
            }
            return;
        }
        match method {
            agent_approvals::REVIEWED => {
                if let Some(Ok(pending)) = Request::denied(params).map(Pending::new) {
                    state.route(pending);
                }
            }
            "serverRequest/resolved" => state.forget_request(&params["requestId"]),
            "turn/started" => {
                if let Some(thread) = params["threadId"].as_str() {
                    state.running.insert(thread.into());
                }
            }
            "turn/completed" => {
                if let Some(thread) = params["threadId"].as_str() {
                    state.running.remove(thread);
                    let turn = params["turn"]["id"].clone();
                    state.ended.insert(thread.into(), turn);
                }
            }
            "item/started" if params["item"]["type"] == "fileChange" => {
                if let Some(id) = params["item"]["id"].as_str() {
                    let files = crate::agent_log::changed_files(&params["item"])
                        .into_iter()
                        .map(str::to_owned)
                        .collect();
                    state.files.insert(id.into(), files);
                }
            }
            "item/completed" => {
                if let Some(id) = params["item"]["id"].as_str() {
                    state.files.remove(id);
                }
            }
            _ => {}
        }
    }

    async fn call(
        self: &Arc<Self>,
        caller: &Caller,
        name: &str,
        mut arguments: Value,
    ) -> Result<Value, String> {
        let mut snapshot = caller.snapshot.clone();
        let hosted = name == "spawn_agent" && arguments["execution"] == "cloud";
        if hosted && arguments.get("isolation").is_some() {
            return Err("Omit local isolation for provider-hosted work".into());
        }
        if hosted && (self.cloud.is_none() || snapshot["sandbox"]["type"] == "readOnly") {
            return Err("Cloud delegation is disabled for this MCP session".into());
        }
        if name == "spawn_agent" && (snapshot["remoteProject"] == true || hosted) {
            (snapshot, arguments) = tokio::task::spawn_blocking(move || {
                prepare_project_spawn(&mut snapshot, &mut arguments)?;
                Ok::<_, anyhow::Error>((snapshot, arguments))
            })
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        }
        let link = self.link().await.map_err(|error| format!("{error:#}"))?;
        let (reply, mut replies) = mpsc::channel(1);
        let call = ExternalCall {
            parent: caller.session.clone(),
            snapshot,
            name: name.into(),
            arguments,
            reply,
        };
        let stopped = || "Codex stopped before answering; try again".to_owned();
        link.calls.send(call).await.map_err(|_| stopped())?;
        let answer = tokio::select! {
            answer = replies.recv() => answer.ok_or_else(stopped)?,
            _ = link.closed.cancelled() => return Err(stopped()),
        };
        let result = &answer["result"];
        let text = result["content"][0]["text"].as_str().unwrap_or("");
        if result["isError"] == true {
            return Err(text.into());
        }
        serde_json::from_str(text).map_err(|error| error.to_string())
    }

    /// Track an agent's current work. Returns false if a task already does, or
    /// did until just now: the agent can finish before a message to it is
    /// acknowledged.
    /// `can_ask` is what the request says; a new task takes `fallback` if it
    /// does not say.
    fn track(
        self: &Arc<Self>,
        caller: &Caller,
        id: String,
        agent: &Value,
        can_ask: Option<bool>,
        fallback: bool,
    ) -> bool {
        let agent_id = agent["agent_id"].as_str().unwrap_or("").to_owned();
        {
            let mut state = self.state();
            if state.tasks.get(&id).is_some_and(|task| !task.open()) {
                return false;
            }
            let open = state
                .tasks
                .iter_mut()
                .find(|(_, task)| task.open() && task.agent == agent_id)
                .map(|(open, task)| {
                    task.joined += 1;
                    task.stopping = false;
                    open.clone()
                });
            if let Some(open) = open {
                state.adopt(&open, can_ask);
                return false;
            }
            let can_ask = can_ask.unwrap_or(fallback);
            if !is_running(agent) && !caller.reviewed() {
                state.record(caller, &id, agent, can_ask);
                return true;
            }
            state.open_task(caller, &id, agent, can_ask);
            state.reroute();
        }
        tokio::spawn(self.clone().watch(caller.clone(), id, agent_id));
        true
    }

    async fn watch(self: Arc<Self>, caller: Caller, id: String, agent: String) {
        let mut failures = 0;
        loop {
            self.pass_on_overruled(&caller, &id).await;
            let arguments = json!({"agent_id":agent,"timeout_ms":POLL_INTERVAL_MS});
            let Some(joined) = self.state().tasks.get(&id).map(|task| task.joined) else {
                return;
            };
            let result = tokio::select! {
                _ = self.shutdown.cancelled() => return,
                result = self.call(&caller, "wait_agent", arguments) => result,
            };
            match result {
                Ok(state) if is_running(&state) => {
                    if let Some(error) = state["observation_error"].as_str() {
                        self.state().lose(&id, error.to_owned());
                        return;
                    }
                    failures = 0;
                    if state["set_aside"] == true {
                        self.carry_on_unfinished(delegation::Agent::abandoned);
                        tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
                    }
                    let mut host = self.state();
                    let Some(task) = host.tasks.get_mut(&id) else {
                        return;
                    };
                    let message = state["activity"].as_str().unwrap_or("Working");
                    if task.questions.is_empty() && task.message != message {
                        task.message = message.into();
                        task.touch();
                    }
                }
                Ok(state) => {
                    failures = 0;
                    if caller.reviewed() && state["execution"] != "cloud" {
                        self.hear_turn_end(&agent, &state["turn_id"]).await;
                    }
                    // The agent may have more to do once the person answers.
                    while self.state().awaits_overruling(&id, joined) {
                        tokio::select! {
                            _ = self.shutdown.cancelled() => return,
                            _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                        }
                    }
                    let mut host = self.state();
                    if host
                        .tasks
                        .get(&id)
                        .is_some_and(|task| task.joined != joined || !task.overruled.is_empty())
                    {
                        continue;
                    }
                    host.settle(&id, &state);
                    return;
                }
                Err(error) => {
                    failures += 1;
                    if failures >= 5 {
                        self.state().lose(&id, error);
                        return;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    /// A result can overtake what the agent's turn reported before it ended,
    /// such as an action that was turned down. Let that arrive first.
    async fn hear_turn_end(&self, agent: &str, turn: &Value) {
        for _ in 0..100 {
            if self.state().ended.get(agent) == Some(turn) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Tell agents about actions the person allowed after automatic review had
    /// turned them down. Such an agent was told no, and may have finished since.
    async fn pass_on_overruled(self: &Arc<Self>, caller: &Caller, id: &str) {
        let overruled = self
            .state()
            .tasks
            .get_mut(id)
            .map(|task| std::mem::take(&mut task.overruled))
            .unwrap_or_default();
        for pending in overruled {
            // The reviewer sees this approval when the agent tries again.
            let recorded = self.overrule(&pending.request).await.is_ok();
            let stopped = |state: &State| {
                state
                    .tasks
                    .get(id)
                    .is_none_or(|task| task.stopping || !task.open())
            };
            if stopped(&self.state()) {
                return;
            }
            let Some(agent) = pending.owners.first() else {
                continue;
            };
            let (verb, object) = pending.request.denied_action();
            let message = format!(
                "Automatic review turned down an action of yours. The user has now seen it and approved it. You wanted to {verb}\n{object}\n\nIf the task still needs it, do exactly that now, then finish the task and give your complete report. This approves nothing else."
            );
            let sent = self
                .call(
                    caller,
                    "followup_task",
                    json!({"agent_id":agent.agent,"message":message}),
                )
                .await;
            // The chat of a finished agent may have been closed until now.
            if !recorded
                && sent.is_ok()
                && let Err(error) = self.overrule(&pending.request).await
            {
                eprintln!("Could not record an approval for the reviewer: {error}");
            }
            if let Err(error) = sent
                && let Some(task) = self.state().tasks.get_mut(id)
                && task.refusals.len() < delegation::MAX_REFUSALS
            {
                task.refusals.push(format!(
                    "{} (approved, but the agent could not be told: {error})",
                    pending.request.summary()
                ));
            }
        }
    }

    async fn overrule(self: &Arc<Self>, request: &Request) -> Result<()> {
        let link = self.link().await?;
        let id = format!("comradex-agent-host:{}", request.id);
        let (reply, answer) = oneshot::channel();
        self.state().replies.insert(id.clone(), reply);
        link.input.send(
            json!({"id":id,"method":"thread/approveGuardianDeniedAction",
            "params":{"threadId":request.thread,"event":request.denied_event()}}),
        )?;
        let answer = tokio::time::timeout(OVERRULE_TIMEOUT, answer).await;
        self.state().replies.remove(&id);
        match answer??["error"]["message"].as_str() {
            Some(error) => bail!("{error}"),
            None => Ok(()),
        }
    }

    /// A task that is not in memory, such as one from before the daemon
    /// restarted, is found through its agent's turn.
    async fn find_task(
        self: &Arc<Self>,
        caller: &Caller,
        id: &str,
        can_ask: Option<bool>,
    ) -> Result<bool, String> {
        if let Some(task) = self.state().tasks.get(id) {
            return Ok(task.session == caller.session);
        }
        let Some((agent, turn)) = task_turn(id) else {
            return Ok(false);
        };
        let arguments = json!({"agent_id":agent,"turn":turn});
        let state = self
            .call(caller, delegation::TURN_RESULT, arguments)
            .await?;
        if state.is_null() {
            return Ok(false);
        }
        if is_running(&state) {
            // How the task was started is no longer known. A question that
            // waits is better than one declined unseen.
            self.track(caller, id.into(), &state, can_ask, true);
        } else {
            // The agent may be doing other work by now, which has its own task.
            let mut host = self.state();
            if !host.tasks.contains_key(id) {
                host.record(caller, id, &state, false);
            }
        }
        Ok(self.state().tasks.contains_key(id))
    }

    /// Stop a task's agent. This finishes before the client is answered, so it
    /// cannot stop work the client starts afterwards.
    async fn cancel_task(self: &Arc<Self>, caller: &Caller, id: &str) -> Result<(), String> {
        let agent = {
            let mut state = self.state();
            state.drop_questions(id, "the task was stopped", |_| true);
            let Some(task) = state.tasks.get_mut(id).filter(|task| task.open()) else {
                return Ok(());
            };
            task.message = "Stopping".into();
            task.stopping = true;
            task.overruled.clear();
            task.agent.clone()
        };
        if let Err(error) = self
            .call(caller, "interrupt_agent", json!({"agent_id":agent}))
            .await
        {
            if let Some(task) = self.state().tasks.get_mut(id).filter(|task| task.open()) {
                task.stopping = false;
                task.message = error.clone();
                task.touch();
            }
            return Err(error);
        }
        Ok(())
    }

    fn tick(&self) {
        let mut state = self.state();
        if state
            .link
            .as_ref()
            .is_some_and(|link| link.closed.is_cancelled())
        {
            // Its requests died with it; watchers restart it for open tasks.
            state.link = None;
            state.running.clear();
            state.ended.clear();
            state.unrouted.clear();
            state.files.clear();
            for task in state.tasks.values_mut() {
                task.questions.clear();
            }
        }
        let (expired, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut state.unrouted)
            .into_iter()
            .partition(|pending| pending.since.elapsed() >= REQUEST_GRACE);
        state.unrouted = waiting;
        for pending in expired {
            state.decline(None, &pending, "no session was waiting on it");
        }
        let abandoned: Vec<String> = state
            .tasks
            .iter()
            .filter(|(_, task)| {
                !task.questions.is_empty()
                    && state
                        .sessions
                        .get(&task.session)
                        .is_none_or(|(open, last)| {
                            *open == 0 && last.elapsed() >= ABANDONED_QUESTION
                        })
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in abandoned {
            state.drop_questions(&id, "the session was closed", |question| {
                question.pending.since.elapsed() >= ABANDONED_QUESTION
            });
        }
        state
            .sessions
            .retain(|_, (open, last)| *open > 0 || last.elapsed() < FINISHED_RETENTION);
        state.tasks.retain(|_, task| {
            task.finished
                .is_none_or(|finished| finished.elapsed() < FINISHED_RETENTION)
        });
        let idle = self.clients.load(Ordering::Relaxed) == 0
            && state.running.is_empty()
            && state.tasks.values().all(|task| !task.open());
        if !idle || state.link.is_none() {
            state.idle_since = None;
        } else if state.idle_since.get_or_insert_with(Instant::now).elapsed() >= IDLE_SHUTDOWN {
            // Closing the router's input stops the idle Codex process.
            state.link = None;
            state.idle_since = None;
        }
    }

    /// The agents recorded here, also before anything has used them.
    fn registry(&self) -> delegation::Registry {
        let directory = self.config.facade.with_extension("agents");
        if !directory.is_dir() {
            return delegation::Registry::default();
        }
        let mut registry = delegation::Registry::open(directory).unwrap_or_else(|error| {
            eprintln!("Cannot read agents: {error:#}");
            delegation::Registry::default()
        });
        restrict_cloud_agents(
            &mut registry,
            self.cloud.is_some(),
            &self.config.remote_sessions,
        );
        registry
    }

    fn has_agent(&self, session: &str, target: &str) -> bool {
        let registry = self.registry();
        registry.target(session, target).is_ok() || registry.named(session, target).is_some()
    }
}

/// Both places an outside session's agents can be.
struct Hosts {
    agents: Arc<Host>,
    /// Agents the person sees as chats in the Codex app, and those from before
    /// agents had a home of their own.
    chats: Arc<Host>,
}

impl Hosts {
    fn all(&self) -> [&Arc<Host>; 2] {
        [&self.agents, &self.chats]
    }

    fn with(&self, session: &str, target: &str) -> &Arc<Host> {
        if self.chats.has_agent(session, target) {
            &self.chats
        } else {
            &self.agents
        }
    }

    /// The host for a tool call. Takes out what only this choice needs.
    fn choose(
        &self,
        session: &str,
        name: &str,
        arguments: &mut Value,
    ) -> Result<&Arc<Host>, String> {
        if name != "spawn_agent" {
            return Ok(self.with(session, arguments["agent_id"].as_str().unwrap_or("")));
        }
        let show = match arguments.as_object_mut().and_then(|a| a.remove(SHOW)) {
            None => false,
            Some(Value::Bool(show)) => show,
            Some(_) => return Err(format!("{SHOW} must be true or false")),
        };
        if show && arguments["execution"] == "cloud" {
            return Err("show_in_codex is only available for local agents".into());
        }
        let (host, other) = if show {
            (&self.chats, &self.agents)
        } else {
            (&self.agents, &self.chats)
        };
        // A name means one agent, wherever it is.
        if let Some(agent) = arguments["name"].as_str()
            && other.has_agent(session, agent)
        {
            return Err(format!(
                "This session already has an agent named \"{agent}\". Use followup_task to give it more work, or choose another name."
            ));
        }
        Ok(host)
    }

    async fn client(self: Arc<Self>, stream: UnixStream) -> Result<()> {
        let (read, mut write) = stream.into_split();
        let mut lines = FramedRead::new(read, LinesCodec::new_with_max_length(MAX_LINE));
        let hello = tokio::time::timeout(HELLO_TIMEOUT, lines.next())
            .await
            .context("Agent session sent nothing")?
            .context("Agent session closed")??;
        let mut hello: Hello = serde_json::from_str(&hello).context("Read agent session")?;
        // Agents can still be listed, read and stopped once it is gone. Starting
        // work checks it again.
        if let Ok(cwd) = hello.cwd.canonicalize() {
            hello.cwd = cwd;
        }
        let (out, mut messages) = mpsc::channel::<Value>(256);
        let writer = tokio::spawn(async move {
            while let Some(message) = messages.recv().await {
                if write
                    .write_all(format!("{message}\n").as_bytes())
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        let client = Arc::new(Client {
            session: hello
                .session
                .clone()
                .filter(|session| !session.is_empty())
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            folders: Mutex::default(),
            hello,
            hosts: self,
            out,
            answers: Mutex::default(),
            calls: Mutex::default(),
            next: AtomicU64::new(1),
            elicits: AtomicBool::new(false),
            has_roots: AtomicBool::new(false),
        });
        let session = format!(
            "{}{}",
            delegation::EXTERNAL_PREFIX,
            session_key(&client.session, client.hello.remote)
        );
        for host in client.hosts.all() {
            host.state()
                .sessions
                .entry(session.clone())
                .or_insert((0, Instant::now()))
                .0 += 1;
        }
        loop {
            // A read error ends the session like a close, with its cleanup.
            let line = tokio::select! {
                _ = client.hosts.agents.shutdown.cancelled() => break,
                line = lines.next() => match line {
                    Some(Ok(line)) => line,
                    _ => break,
                },
            };
            let Ok(message) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            client.clone().receive(message);
        }
        // Unanswered questions count as declined; running agents continue.
        writer.abort();
        let _ = writer.await;
        client.answers().clear();
        for host in client.hosts.all() {
            if let Some((open, last)) = host.state().sessions.get_mut(&session) {
                *open -= 1;
                *last = Instant::now();
            }
        }
        Ok(())
    }
}

/// One connected session.
struct Client {
    hosts: Arc<Hosts>,
    hello: Hello,
    session: String,
    /// Workspace folders of each conversation, fixed once known: an agent only
    /// continues for a caller in the folder it was started in.
    folders: Mutex<HashMap<String, Vec<PathBuf>>>,
    out: mpsc::Sender<Value>,
    answers: Mutex<HashMap<String, oneshot::Sender<Value>>>,
    /// Calls and live streams that the client can cancel by request ID.
    calls: Mutex<HashMap<String, CancellationToken>>,
    next: AtomicU64,
    elicits: AtomicBool,
    /// The client names its workspace itself. Antigravity starts plugin
    /// servers in the plugin's own folder.
    has_roots: AtomicBool,
}

/// What one request says about its client.
#[derive(Clone, Copy)]
struct Mode {
    modern: bool,
    tasks: bool,
    /// Whether the client can show the person a question. `None` if this
    /// request does not declare it. A call that starts work then gets no
    /// questions, but a running task keeps its own setting: a cloud chat can
    /// have a separate service check on the task while it shows the question.
    can_ask: Option<bool>,
}

type Answer = Result<Value, (i64, String)>;

impl Client {
    fn answers(&self) -> MutexGuard<'_, HashMap<String, oneshot::Sender<Value>>> {
        self.answers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn calls(&self) -> MutexGuard<'_, HashMap<String, CancellationToken>> {
        self.calls.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn receive(self: Arc<Self>, message: Value) {
        let Some(method) = message["method"].as_str().map(str::to_owned) else {
            let waiting = self.answers().remove(message["id"].as_str().unwrap_or(""));
            if let Some(waiting) = waiting {
                let _ = waiting.send(message);
            }
            return;
        };
        let Some(id) = message.get("id").filter(|id| !id.is_null()).cloned() else {
            if method == "notifications/cancelled"
                && let Some(call) = self
                    .calls()
                    .get(&message["params"]["requestId"].to_string())
            {
                call.cancel();
            }
            return;
        };
        let cancelled = CancellationToken::new();
        self.calls().insert(id.to_string(), cancelled.clone());
        tokio::spawn(async move {
            let params = &message["params"];
            let answer = self.handle(&method, params, &id, &cancelled).await;
            self.calls().remove(&id.to_string());
            if method == "events/stream" && cancelled.is_cancelled() {
                return;
            }
            let reply = match answer {
                Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
                Err((code, text)) => {
                    let mut error = json!({"code":code,"message":text});
                    if code == UNSUPPORTED_PROTOCOL {
                        error["data"] = json!({"supported":[PROTOCOL],
                            "requested":params["_meta"]["io.modelcontextprotocol/protocolVersion"]});
                    }
                    if code == MISSING_CAPABILITY {
                        error["data"] = json!({"requiredCapabilities":{"extensions":{TASKS:{}}}});
                    }
                    json!({"jsonrpc":"2.0","id":id,"error":error})
                }
            };
            let _ = self.out.send(reply).await;
        });
    }

    // Task support is declared per request. Only callers that get an
    // immediate agent ID need a separate wait for the report.
    fn needs_wait_agent(&self, mode: Mode) -> bool {
        !mode.tasks && !self.hello.blocking
    }

    fn mode(&self, params: &Value) -> Mode {
        let meta = &params["_meta"];
        let capabilities = &meta["io.modelcontextprotocol/clientCapabilities"];
        let modern = meta["io.modelcontextprotocol/protocolVersion"].is_string();
        let elicits = if modern {
            capabilities["elicitation"].is_object()
        } else {
            self.elicits.load(Ordering::Relaxed)
        };
        Mode {
            modern,
            tasks: !self.hello.blocking && capabilities["extensions"][TASKS].is_object(),
            can_ask: match (self.hello.can_ask, elicits) {
                (false, _) => Some(false),
                (true, true) => Some(true),
                (true, false) => None,
            },
        }
    }

    /// Send the client a request. `None` if it is gone or refuses.
    async fn ask(&self, method: &str, params: Value) -> Option<Value> {
        let id = format!("ask-{}", self.next.fetch_add(1, Ordering::Relaxed));
        let (reply, response) = oneshot::channel();
        self.answers().insert(id.clone(), reply);
        let sent = self
            .out
            .send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .await;
        if sent.is_err() {
            self.answers().remove(&id);
            return None;
        }
        response
            .await
            .ok()
            .and_then(|message| message.get("result").cloned())
    }

    async fn workspace(&self, session: &str, modern: bool) -> Result<Vec<PathBuf>, String> {
        if modern || !self.has_roots.load(Ordering::Relaxed) {
            return Ok(vec![self.hello.cwd.clone()]);
        }
        let known = || self.folders.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(folders) = known().get(session) {
            return Ok(folders.clone());
        }
        let listed = tokio::time::timeout(ROOTS_TIMEOUT, self.ask("roots/list", json!({})))
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        let folders: Vec<PathBuf> = listed["roots"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|root| file_path(root["uri"].as_str()?)?.canonicalize().ok())
            .filter(|path| path.is_dir())
            .collect();
        if folders.is_empty() {
            return Err("Open a workspace folder first; agents work inside it".into());
        }
        Ok(known().entry(session.to_owned()).or_insert(folders).clone())
    }

    async fn caller(&self, params: &Value, modern: bool) -> Result<Caller, String> {
        // Conversation IDs distinguish local clients only. Remote callers
        // belong to the configured project, including after a restart.
        let session = if self.hello.remote {
            self.session.as_str()
        } else {
            params["_meta"]["antigravity.google/conversation_id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .unwrap_or(&self.session)
        };
        let folders = self.workspace(session, modern).await?;
        let session = session_key(session, self.hello.remote);
        Ok(Caller {
            session: format!("{}{session}", delegation::EXTERNAL_PREFIX),
            snapshot: snapshot(&self.hello, &folders),
        })
    }

    async fn handle(
        self: &Arc<Self>,
        method: &str,
        params: &Value,
        id: &Value,
        cancelled: &CancellationToken,
    ) -> Answer {
        let mode = self.mode(params);
        let info = json!({"name":"comradex-agents","title":"Comradex Agents",
            "version":env!("CARGO_PKG_VERSION")});
        // Clients that hold calls open use the older handshake, which also
        // lets the server ask questions during a call.
        if self.hello.blocking && method == "server/discover" {
            return Err((METHOD_NOT_FOUND, "Method not found".into()));
        }
        if mode.modern && params["_meta"]["io.modelcontextprotocol/protocolVersion"] != PROTOCOL {
            return Err((UNSUPPORTED_PROTOCOL, "Unsupported protocol version".into()));
        }
        let mut result = match method {
            "server/discover" => {
                let mut extensions = json!({TASKS:{}});
                if self.offers_events() {
                    extensions[events::EXTENSION] = json!({});
                }
                json!({"supportedVersions":[PROTOCOL],
                    "capabilities":{"tools":{},"extensions":extensions},"serverInfo":info,
                    "_meta":{"io.modelcontextprotocol/serverInfo":info},
                    "ttlMs":0,"cacheScope":"private"})
            }
            "events/list" | "events/stream" | "events/poll"
                if mode.modern && self.offers_events() =>
            {
                self.event_request(method, params, id, cancelled).await?
            }
            "initialize" => {
                self.has_roots.store(
                    params["capabilities"]["roots"].is_object(),
                    Ordering::Relaxed,
                );
                self.elicits.store(
                    params["capabilities"]["elicitation"].is_object(),
                    Ordering::Relaxed,
                );
                let version = params["protocolVersion"]
                    .as_str()
                    .filter(|version| {
                        ["2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"].contains(version)
                    })
                    .unwrap_or("2025-11-25");
                json!({"protocolVersion":version,"capabilities":{"tools":{}},"serverInfo":info})
            }
            "ping" => json!({}),
            "tools/list" => {
                let mut tools = tools(&self.hello, self.hosts.agents.cloud.is_some());
                if !self.needs_wait_agent(mode) {
                    tools.retain(|tool| tool["name"] != "wait_agent");
                }
                if mode.modern {
                    json!({"tools":tools,"ttlMs":0,"cacheScope":"private"})
                } else {
                    json!({"tools":tools})
                }
            }
            "tools/call" => self.call_tool(params, mode, cancelled).await,
            "tasks/get" | "tasks/update" | "tasks/cancel" => {
                self.task_request(method, params, mode).await?
            }
            _ => return Err((METHOD_NOT_FOUND, "Method not found".into())),
        };
        if mode.modern && result.get("resultType").is_none() {
            result["resultType"] = json!("complete");
        }
        Ok(result)
    }

    async fn task_request(&self, method: &str, params: &Value, mode: Mode) -> Answer {
        if self.hello.blocking {
            return Err((METHOD_NOT_FOUND, "Method not found".into()));
        }
        // Before anything else: what the request leaves out must not change
        // the task, such as by declining its question.
        if !mode.tasks {
            let text = "Declare the tasks extension to use tasks";
            return Err((MISSING_CAPABILITY, text.into()));
        }
        let caller = self
            .caller(params, mode.modern)
            .await
            .map_err(|error| (INVALID_PARAMS, error))?;
        let id = params["taskId"].as_str().unwrap_or("");
        let agent = task_turn(id).map_or("", |(agent, _)| agent);
        let host = self.hosts.with(&caller.session, agent);
        match host.find_task(&caller, id, mode.can_ask).await {
            Ok(true) => {}
            Ok(false) => return Err((INVALID_PARAMS, "Unknown task".into())),
            Err(error) => return Err((UNAVAILABLE, error)),
        }
        if method == "tasks/cancel" {
            host.cancel_task(&caller, id)
                .await
                .map_err(|error| (UNAVAILABLE, error))?;
            return Ok(json!({}));
        }
        // Under one lock with the answer below, so that an app that cannot show
        // a question is never told that its task waits for an answer.
        let mut state = host.state();
        state.adopt(id, mode.can_ask);
        Ok(match method {
            "tasks/update" => {
                for (key, response) in params["inputResponses"].as_object().into_iter().flatten() {
                    state.answer(id, key, response);
                }
                json!({})
            }
            _ => state
                .tasks
                .get(id)
                .map(|task| task.view(id))
                .ok_or((INVALID_PARAMS, "Unknown task".to_owned()))?,
        })
    }

    async fn call_tool(
        self: &Arc<Self>,
        params: &Value,
        mode: Mode,
        cancelled: &CancellationToken,
    ) -> Value {
        let name = params["name"].as_str().unwrap_or("");
        // Reject stale tool declarations before asking for workspace roots.
        if name == "wait_agent" && !self.needs_wait_agent(mode) {
            return tool_text(
                "This client receives the agent's report automatically. Do not poll.",
                true,
            );
        }
        let caller = match self.caller(params, mode.modern).await {
            Ok(caller) => caller,
            Err(error) => return tool_text(error, true),
        };
        let mut arguments = params
            .get("arguments")
            .filter(|arguments| !arguments.is_null())
            .cloned()
            .unwrap_or_else(|| json!({}));
        let host = match self.hosts.choose(&caller.session, name, &mut arguments) {
            Ok(host) => host,
            Err(error) => return tool_text(error, true),
        };
        let mut result = match host.call(&caller, name, arguments).await {
            Ok(result) => result,
            Err(error) => return tool_text(error, true),
        };
        if name == "list_agents"
            && let Some(listed) = result["agents"].as_array_mut()
        {
            let chats = self.hosts.chats.registry();
            let chats = chats.agents.values();
            listed.extend(
                chats
                    .filter(|agent| agent.root == caller.session)
                    .map(delegation::Agent::state),
            );
        }
        if !matches!(name, "spawn_agent" | "followup_task") {
            return tool_text(result.to_string(), false);
        }
        let agent_name = result["name"].as_str().unwrap_or("agent");
        if self.needs_wait_agent(mode) {
            return tool_text(
                format!(
                    "Agent \"{agent_name}\" is working. Use wait_agent for its report, or read_agent to see what it has done so far.\n\n{result}"
                ),
                false,
            );
        }
        let id = task_id(&result);
        if !host.track(&caller, id.clone(), &result, mode.can_ask, false) {
            let finished = |task: &Task| !task.open();
            let text = if host.state().tasks.get(&id).is_some_and(finished) {
                format!(
                    "Agent \"{agent_name}\" finished its task while this message was on its way. Read that task's result before deciding whether to send it again."
                )
            } else {
                format!(
                    "Delivered to agent \"{agent_name}\", which is already working. Its running task will report the result."
                )
            };
            return tool_text(text, false);
        }
        if mode.tasks {
            let mut task = host
                .state()
                .tasks
                .get(&id)
                .map_or_else(|| json!({}), |task| task.view(&id));
            // The outcome belongs to tasks/get, even when it is already known.
            for field in ["result", "error", "inputRequests"] {
                task.as_object_mut().expect("a task view").remove(field);
            }
            task["status"] = json!("working");
            task["resultType"] = json!("task");
            return task;
        }
        self.hold(
            host,
            caller,
            &id,
            &params["_meta"]["progressToken"],
            cancelled,
        )
        .await
    }

    /// Keep a call open until its agent finishes, passing along progress and
    /// questions meanwhile.
    async fn hold(
        self: &Arc<Self>,
        host: &Arc<Host>,
        caller: Caller,
        id: &str,
        progress: &Value,
        cancelled: &CancellationToken,
    ) -> Value {
        let mut asked = HashSet::new();
        let mut reported = String::new();
        let mut step = 0;
        let mut stopping = false;
        let (answer, mut answered) = mpsc::channel::<(String, Value)>(MAX_QUESTIONS);
        loop {
            let (changed, message, questions) = {
                let state = host.state();
                let Some(task) = state.tasks.get(id) else {
                    return tool_text("The agent's task is gone", true);
                };
                if !task.open() {
                    return tool_text(
                        &task.text,
                        task.is_error || task.status != Status::Completed,
                    );
                }
                let mut changed = Box::pin(task.changed.clone().notified_owned());
                // Register before releasing the lock so no change is missed.
                changed.as_mut().enable();
                let questions: Vec<(String, Value)> = task
                    .questions
                    .iter()
                    .filter(|(key, _)| !asked.contains(*key))
                    .map(|(key, question)| (key.clone(), question.form.clone()))
                    .collect();
                (changed, task.message.clone(), questions)
            };
            if !progress.is_null() && message != reported {
                step += 1;
                let _ = self
                    .out
                    .send(
                        json!({"jsonrpc":"2.0","method":"notifications/progress","params":{
                        "progressToken":progress,"progress":step,"message":message}}),
                    )
                    .await;
                reported = message;
            }
            for (key, form) in questions {
                asked.insert(key.clone());
                let answer = answer.clone();
                let client = self.clone();
                tokio::spawn(async move {
                    // No answer declines.
                    let response = client.ask("elicitation/create", form).await;
                    let _ = answer.send((key, response.unwrap_or_default())).await;
                });
            }
            tokio::select! {
                _ = changed => {}
                Some((key, response)) = answered.recv() => {
                    host.state().answer(id, &key, &response);
                }
                _ = cancelled.cancelled(), if !stopping => {
                    stopping = true;
                    if let Err(error) = host.cancel_task(&caller, id).await {
                        return tool_text(error, true);
                    }
                }
            }
        }
    }
}

pub(crate) async fn serve(
    listener: UnixListener,
    config: Config,
    home: AgentHome,
    shutdown: CancellationToken,
) {
    let events = Arc::new(events::Journal::new(home.root.join("events")));
    let host = |config, home: Option<AgentHome>| {
        Arc::new(Host {
            cloud: home
                .as_ref()
                .and_then(|_| router::CloudConfig::for_external_mcp()),
            events: events.clone(),
            config,
            home,
            services: tokio::sync::Mutex::default(),
            state: Mutex::default(),
            starting: tokio::sync::Mutex::new(()),
            clients: AtomicUsize::new(0),
            shutdown: shutdown.clone(),
        })
    };
    let agents = Config {
        codex: config.codex.clone(),
        facade: home.facade(),
        cwd: config.cwd.clone(),
        path: config.path.clone(),
        agents: home.agents().into(),
        pool_pressure: config.pool_pressure.clone(),
        // Keep separate agent registries but use the same host placement policy.
        shared_orchestration: crate::orchestrator::SharedOrchestration::with_worktree_root(
            config.shared_orchestration.worktree_root.clone(),
        ),
        remote_sessions: config.remote_sessions.clone(),
    };
    let hosts = Arc::new(Hosts {
        agents: host(agents, Some(home)),
        chats: host(config, None),
    });
    for host in hosts.all() {
        tokio::spawn(host.clone().recover());
    }
    let count = |clients: usize| {
        for host in hosts.all() {
            host.clients.store(clients, Ordering::Relaxed);
        }
    };
    let mut clients = JoinSet::new();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        let stream = tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = clients.join_next(), if !clients.is_empty() => {
                count(clients.len());
                continue;
            }
            _ = tick.tick() => {
                for host in hosts.all() {
                    host.tick();
                }
                continue;
            }
            client = listener.accept() => match client {
                Ok((stream, _)) => stream,
                Err(error) => {
                    eprintln!("Agent host cannot accept sessions: {error}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            },
        };
        // SAFETY: geteuid has no preconditions.
        let same_user = stream
            .peer_cred()
            .is_ok_and(|peer| peer.uid() == unsafe { libc::geteuid() });
        if !same_user || clients.len() >= MAX_CLIENTS {
            continue;
        }
        let hosts = hosts.clone();
        clients.spawn(async move {
            if let Err(error) = hosts.client(stream).await {
                eprintln!("Agent session closed: {error:#}");
            }
        });
        count(clients.len());
    }
    while clients.join_next().await.is_some() {}
    // Let the router stop its agents before the daemon exits.
    let stop = hosts.all().map(async |host| {
        let closed = host.state().link.as_ref().map(|link| link.closed.clone());
        if let Some(closed) = closed {
            closed.cancelled().await;
        }
        while host.services.lock().await.join_next().await.is_some() {}
    });
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        futures_util::future::join_all(stop),
    )
    .await;
}

fn session_key(session: &str, remote: bool) -> std::borrow::Cow<'_, str> {
    if !remote && (session.starts_with(REMOTE_SESSION) || session.starts_with("local:")) {
        format!("local:{session}").into()
    } else {
        session.into()
    }
}

fn is_remote_agent(registry: &delegation::Registry, agent: &delegation::Agent) -> bool {
    registry
        .access(agent)
        .and_then(|s| s["remoteProject"].as_bool())
        .unwrap_or_else(|| {
            // Records saved before the origin marker only had a session name.
            agent
                .root
                .strip_prefix(delegation::EXTERNAL_PREFIX)
                .is_some_and(|name| name.starts_with(REMOTE_SESSION))
        })
}

/// Leave the work that agents of chats over the network have not finished, for
/// when no daemon runs that could be asked. `facades` are the sockets beside
/// which agents are recorded. Returns how many there were.
pub fn abandon_remote(facades: &[PathBuf]) -> Result<usize> {
    let mut left = 0;
    let mut hosted = 0;
    for facade in facades {
        let directory = facade.with_extension("agents");
        if !directory.is_dir() {
            continue;
        }
        let registry = delegation::Registry::open(directory)?;
        for agent in registry.agents.values() {
            if agent.running() && is_remote_agent(&registry, agent) {
                if agent.cloud.is_some() {
                    hosted += 1;
                    continue;
                }
                let mut agent = agent.clone();
                agent.status = "interrupted".into();
                agent.note_finished();
                registry.save(&agent)?;
                left += 1;
            }
        }
    }
    if hosted > 0 {
        bail!("{hosted} hosted task(s) may still be running. Stop them at the provider");
    }
    Ok(left)
}

/// Connect a client's stdio to the host, reconnecting if the daemon restarts.
pub async fn relay(socket: &Path, mut hello: Hello) -> Result<()> {
    // Chosen here, so that a session without an ID of its own keeps its agents
    // when the daemon restarts.
    hello
        .session
        .get_or_insert_with(|| uuid::Uuid::new_v4().to_string());
    let hello = serde_json::to_string(&hello)?;
    let (lines, mut input) = mpsc::channel::<String>(64);
    tokio::spawn(async move {
        let mut stdin = BufReader::new(tokio::io::stdin()).lines();
        while let Ok(Some(line)) = stdin.next_line().await {
            if lines.send(line).await.is_err() {
                break;
            }
        }
    });
    let mut stdout = tokio::io::stdout();
    // Requests without an answer yet, in the order they were sent.
    let mut waiting: Vec<(String, Value, String)> = Vec::new();
    let mut handshake: Option<String> = None;
    let mut connected_before = false;
    loop {
        let deadline = Instant::now()
            + if connected_before {
                RECONNECT_TIMEOUT
            } else {
                Duration::from_secs(2)
            };
        let stream = loop {
            match UnixStream::connect(socket).await {
                Ok(stream) => break stream,
                Err(error) if Instant::now() >= deadline => {
                    for (_, id, _) in &waiting {
                        let error = json!({"jsonrpc":"2.0","id":id,"error":{"code":UNAVAILABLE,
                            "message":"Comradex is not running"}});
                        stdout.write_all(format!("{error}\n").as_bytes()).await?;
                    }
                    stdout.flush().await?;
                    return Err(error).with_context(|| {
                        format!(
                            "Comradex is not running, or its model picker is not set up ({})",
                            socket.display()
                        )
                    });
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        };
        let (read, mut write) = stream.into_split();
        let mut output = BufReader::new(read).lines();
        let mut replay = vec![hello.clone()];
        let mut handshake_id = None;
        if connected_before {
            if let Some(line) = &handshake {
                let first: Value = serde_json::from_str(line)?;
                handshake_id = first.get("id").map(Value::to_string);
                replay.push(line.clone());
            }
            // Repeating a tool call could start the same work twice.
            for (_, id, line) in std::mem::take(&mut waiting) {
                let message: Value = serde_json::from_str(&line)?;
                if message["method"] == "initialize" {
                    handshake_id = None;
                    waiting.push((id.to_string(), id, line));
                } else if message["method"] == "tools/call" {
                    let error = json!({"jsonrpc":"2.0","id":id,"error":{"code":UNAVAILABLE,
                        "message":"Comradex restarted during this call. Agents carry on with their work. Use list_agents to see what is running before trying again."}});
                    stdout.write_all(format!("{error}\n").as_bytes()).await?;
                } else {
                    replay.push(line.clone());
                    waiting.push((id.to_string(), id, line));
                }
            }
            stdout.flush().await?;
        }
        connected_before = true;
        let mut open = true;
        for line in replay {
            open &= write
                .write_all(format!("{line}\n").as_bytes())
                .await
                .is_ok();
        }
        while open {
            tokio::select! {
                line = input.recv() => {
                    let Some(line) = line else {
                        return Ok(());
                    };
                    if let Ok(message) = serde_json::from_str::<Value>(&line)
                        && message["method"].is_string()
                    {
                        if message["method"] == "notifications/cancelled" {
                            let cancelled = &message["params"]["requestId"];
                            waiting.retain(|(_, id, line)| {
                                id != cancelled || !serde_json::from_str::<Value>(line)
                                    .is_ok_and(|request| request["method"] == "events/stream")
                            });
                        } else if let Some(id) = message.get("id") {
                            if message["method"] == "initialize" {
                                handshake = Some(line.clone());
                            }
                            waiting.push((id.to_string(), id.clone(), line.clone()));
                        }
                    }
                    open = write.write_all(format!("{line}\n").as_bytes()).await.is_ok();
                }
                line = output.next_line() => match line {
                    Ok(Some(line)) => {
                        if let Ok(message) = serde_json::from_str::<Value>(&line) {
                            if message["method"].is_string() {
                                events::checkpoint(&mut waiting, &message);
                            } else if let Some(id) = message.get("id").map(Value::to_string) {
                                waiting.retain(|(waiting, ..)| *waiting != id);
                                if handshake_id.as_ref() == Some(&id) {
                                    // The client already has its answer to this.
                                    handshake_id = None;
                                    continue;
                                }
                            }
                        }
                        stdout.write_all(format!("{line}\n").as_bytes()).await?;
                        stdout.flush().await?;
                    }
                    _ => open = false,
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hello(sandbox: Sandbox, approvals: Approvals) -> Hello {
        Hello {
            remote: false,
            cwd: "/w".into(),
            session: None,
            sandbox,
            acp_full_access: false,
            approvals,
            blocking: false,
            can_ask: true,
        }
    }

    #[test]
    fn timestamps_are_calendar_dates() {
        for (seconds, expected) in [
            (0, "1970-01-01T00:00:00Z"),
            (951_782_400, "2000-02-29T00:00:00Z"),
            (1_798_761_599, "2026-12-31T23:59:59Z"),
        ] {
            let time = SystemTime::UNIX_EPOCH + Duration::from_secs(seconds);
            assert_eq!(now_rfc3339(time), expected);
        }
    }

    #[tokio::test]
    async fn a_service_that_starts_late_is_waited_for() {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let late = root.path().join("late.sock");
        let path = late.clone();
        let service = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            UnixListener::bind(path).unwrap()
        });
        wait_for_services(std::slice::from_ref(&late), Duration::from_secs(10)).await;
        assert!(UnixStream::connect(&late).await.is_ok());
        drop(service.await.unwrap());

        let missing = [root.path().join("missing.sock")];
        let started = Instant::now();
        wait_for_services(&missing, Duration::from_millis(100)).await;
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn a_question_moves_on_when_the_task_above_it_ends() {
        let mut state = State::default();
        let (input, mut answers) = mpsc::unbounded_channel();
        state.link = Some(Link {
            calls: mpsc::channel(1).0,
            input,
            closed: CancellationToken::new(),
        });
        let caller = Caller {
            session: "external:s".into(),
            snapshot: json!({}),
        };
        let ask = |id: u64| Pending {
            request: Request {
                id: json!(id),
                thread: "nested".into(),
                method: "item/commandExecution/requestApproval".into(),
                params: json!({"command":format!("command {id}")}),
                files: vec![],
            },
            session: "external:s".into(),
            owners: ["nested", "lead"]
                .map(|agent| Owner {
                    agent: agent.into(),
                    name: agent.into(),
                    turn: json!(format!("{agent}-turn")),
                })
                .into(),
            since: Instant::now(),
        };
        let done = |agent: &str| json!({"agent_id":agent,"status":"completed","report":"ok"});

        // Only the agent above has a task at first, then the asker has one too.
        let running = |agent: &str| json!({"agent_id":agent,"status":"running"});
        state.record(&caller, "lead-task", &running("lead"), true);
        state.route(ask(1));
        assert_eq!(state.tasks["lead-task"].questions.len(), 1);
        state.record(&caller, "nested-task", &running("nested"), true);
        state.route(ask(2));
        assert_eq!(state.tasks["nested-task"].questions.len(), 1);
        state.settle("lead-task", &done("lead"));
        assert_eq!(state.tasks["lead-task"].text, "ok");
        assert_eq!(state.tasks["nested-task"].questions.len(), 2);
        assert!(answers.try_recv().is_err());

        // With no task left to ask in, the refusal belongs to the asker's turn
        // and to the task that was to ask.
        state.record(&caller, "later-task", &running("lead"), true);
        state.tasks.remove("nested-task");
        state.route(ask(3));
        state.settle("later-task", &done("lead"));
        assert!(state.tasks["later-task"].text.contains("run command 3"));
        let refused = answers.try_recv().unwrap();
        assert_eq!(refused["result"]["decision"], "decline");
        assert_eq!(
            refused[delegation::REFUSED]["agents"],
            json!([{"agent_id":"nested","turn_id":"nested-turn"},
                {"agent_id":"lead","turn_id":"lead-turn"}])
        );
    }

    #[test]
    fn workspace_uris_become_paths() {
        assert_eq!(
            file_path("file:///Users/a%20b/%C3%A9"),
            Some("/Users/a b/é".into())
        );
        for refused in ["https://example.com/", "file://host/share", "file:///a%2"] {
            assert_eq!(file_path(refused), None, "{refused}");
        }
    }

    #[test]
    fn task_ids_name_their_agent() {
        let agent = json!({"name":"fix the über.bug","agent_id":"019a-thread","turn_id":"t1"});
        let id = task_id(&agent);
        assert!(id.starts_with("fix-the--ber-bug."), "{id}");
        assert!(id.is_ascii() && !id.contains(' ') && id.len() <= 128);
        assert_eq!(
            task_turn(&id),
            Some(("019a-thread", turn_mark(&agent).as_str()))
        );
        assert!(id.ends_with(&turn_mark(&agent)));
        assert!(!id.ends_with(&turn_mark(&json!({"turn_id":"t2"}))));
        assert_eq!(task_turn("something-else"), None);
    }

    #[test]
    fn only_the_configured_ceiling_reaches_agents() {
        let folders = ["/w".into(), "/x".into()];
        let default = snapshot(&hello(Sandbox::WorkspaceWrite, Approvals::Ask), &folders);
        assert_eq!(default["cwd"], "/w");
        assert_eq!(default["sandbox"]["writableRoots"], json!(["/w", "/x"]));
        assert_eq!(default["sandbox"]["type"], "workspaceWrite");
        assert_eq!(default["sandbox"]["networkAccess"], false);
        assert_eq!(default["approvalPolicy"], "on-request");
        assert_eq!(default["approvalsReviewer"], "user");
        let auto = snapshot(&hello(Sandbox::ReadOnly, Approvals::Auto), &folders);
        assert_eq!(auto["approvalsReviewer"], "auto_review");
        assert_eq!(auto["sandbox"]["type"], "readOnly");
    }
}
