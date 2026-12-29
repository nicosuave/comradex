//! Router-owned control plane for both native agent adapters.
use super::*;
#[path = "cloud_agent.rs"]
mod hosted;
use crate::{
    agent_log::{self, AgentLog},
    delegation::{self, Agent, Bridge, Harness, McpCall, ParentWake, Registry, SpawnOptions},
    orchestrator::{
        ChildSummary, IdempotencyConflict, IdempotencyGuard, InFlightStartGuard, LaunchGuard,
        LaunchRequest, PacingHarness, ServerRequestInfo, SharedAgentEntry, SharedOrchestration,
        WakeDispatch, WakeMailbox,
    },
    worktree::{AbandonedWorktreeGuard, WorktreeRecord},
};
pub(super) use hosted::CloudEvent;
use std::{collections::BTreeMap, path::PathBuf, time::Duration};
use tokio::time::Instant;

const MAX_IDEMPOTENT_WAITERS: usize = 32;
const CAPABILITIES_DEADLINE: Duration = Duration::from_secs(10);
const MAX_HELD_NOTIFICATIONS: usize = 512;
const MAX_HELD_QUERIES: usize = 64;
/// Output logs kept in memory. Older idle agents are read from their transcript.
const MAX_LOGS: usize = 64;
const AGENT_LIST_CURSOR_PREFIX: &str = "claudex-agents-list:";

#[derive(Clone)]
enum Reply {
    Dynamic {
        side: Side,
        id: Value,
    },
    Mcp {
        id: Value,
        sender: mpsc::Sender<Value>,
    },
}

impl McpCall {
    fn reply_to(&self) -> Reply {
        Reply::Mcp {
            id: self.message["id"].clone(),
            sender: self.reply.clone(),
        }
    }
}

struct SpawnPhase {
    idem_guard: Option<IdempotencyGuard>,
    launch_guard: Option<LaunchGuard>,
    worktree_guard: Option<AbandonedWorktreeGuard>,
    start_guard: Option<InFlightStartGuard>,
    pending_worktree: Option<PendingWorktreeSpawn>,
}

enum CallPhase {
    Simple,
    Capabilities {
        remaining: HashSet<Side>,
        collected: Vec<(Harness, Side, Value)>,
        errors: Vec<Value>,
    },
    Spawn(Box<SpawnPhase>),
    Followup {
        child: String,
        launch_guard: Option<LaunchGuard>,
    },
}

struct Call {
    parent: String,
    parent_turn: String,
    /// The causal root of `parent_turn`, which child turns are attributed to.
    parent_root: String,
    side: Side,
    name: String,
    arguments: Value,
    reply: Reply,
    deadline: Instant,
    child: Option<String>,
    queued_count: usize,
    collab_started_ms: Option<u64>,
    /// An outside caller's own workspace and permissions. Connections of one
    /// session may differ, so no other call may change these meanwhile.
    snapshot: Option<Value>,
    phase: CallPhase,
}

/// A call that arrived before its parent's turn/started notification. The
/// native MCP endpoint and the backend's notification stream are separate
/// channels, so the call can win the race.
struct EarlyCall {
    side: Side,
    parent: String,
    name: String,
    arguments: Value,
    reply: Reply,
    deadline: Instant,
}

/// How long an early call waits for its parent turn to be announced.
const EARLY_CALL_GRACE: Duration = Duration::from_secs(10);

struct IdempotentWaiter {
    reply: Reply,
    deadline: Instant,
}

struct PendingWorktreeSpawn {
    harness: Harness,
    target: Side,
    native_model: String,
    snapshot: Value,
    limit: Option<Value>,
    agent_name: String,
    notify_parent: bool,
    idempotency_key: Option<String>,
}

pub(super) enum Step {
    RemoteParent {
        parent: String,
    },
    Capability {
        call: String,
        harness: Harness,
        queried_side: Side,
    },
    Models {
        call: String,
        harness: Harness,
    },
    Snapshot {
        call: String,
        harness: Harness,
    },
    Started {
        call: String,
        agent: Box<Agent>,
        scope: Option<String>,
        expected: Value,
        parent_expected: Value,
    },
    TurnStarted {
        call: String,
        child: String,
        initial_spawn: bool,
    },
    Read {
        call: String,
        child: String,
    },
    Resumed {
        call: String,
        child: String,
        scope: Option<String>,
    },
    FollowupSnapshot {
        call: String,
        child: String,
        agent_side: Side,
    },
    Recovered {
        child: String,
    },
    Controlled {
        call: String,
        child: String,
    },
    Interrupted {
        child: String,
    },
    WakeResumed {
        parent: String,
        generation: u64,
        attempt_id: u64,
    },
    WakeStarted {
        parent: String,
        attempt_id: u64,
        reports: Vec<(String, Option<String>)>,
    },
    WakeSteered {
        attempt: u64,
        request_id: String,
        expected_turn: String,
    },
    Released,
}

/// Compare lifecycle changes, not transient activity like command output.
#[derive(PartialEq, Eq)]
struct ListedAgent {
    status: String,
    turn: Option<String>,
    observation_error: Option<String>,
    requests: HashSet<String>,
}

#[derive(Default)]
pub(super) struct State {
    // One snapshot per active Desktop caller, discarded at turn end.
    listed: HashMap<String, HashMap<String, ListedAgent>>,
    cloud_tasks: HashMap<String, AbortOnDropHandle<()>>,
    cloud_pages: hosted::Pages,
    next_cloud_recovery: Option<Instant>,
    // Move cancelled calls here after answering them. Their admission guards
    // must survive until the provider replies, even during shutdown.
    cloud_submissions: HashMap<String, Option<Call>>,
    pub registry: Registry,
    pub mailbox: WakeMailbox,
    pub shared: SharedOrchestration,
    pub connection_id: u64,
    pub calls: Option<mpsc::Sender<McpCall>>,
    pub scopes: HashMap<String, String>,
    pub attached: HashSet<String>,
    pub snapshots: HashMap<String, Value>,
    stale_snapshots: HashSet<String>,
    bridges: HashMap<String, Bridge>,
    /// Calls waiting for the first subscription to an independently started turn.
    remote_calls: HashMap<String, Vec<McpCall>>,
    /// Turn confirmed together with its settings. A later thread/read can
    /// refresh the cached transcript without reporting any permissions.
    remote_turns: HashMap<String, String>,
    active: HashMap<String, String>,
    /// A resume may omit turns. An active thread without a turn ID must not
    /// receive a new turn or a steer until its lifecycle is known.
    active_without_turn: HashSet<String>,
    /// Parents opened by this client or actively delegating here. A route
    /// learned from history, a broadcast, or recovery is not a subscription.
    opened_parents: HashSet<String>,
    /// Root turn ids of the `active` turns that reported one.
    roots: HashMap<String, String>,
    pending: HashMap<String, Call>,
    /// Coalesced waiters for concurrent duplicate `spawn_agent` calls sharing
    /// `(parent_thread_id, idempotency_key)`.
    idempotent_waiters: HashMap<(String, String), Vec<IdempotentWaiter>>,
    /// Previous turn of each child being resumed. Its late completion must
    /// not free the follow-up's reservation before the new turn ID arrives.
    in_flight_followups: HashMap<String, Option<String>>,
    early: Vec<EarlyCall>,
    owned: HashSet<String>,
    /// Delegated child IDs for which this router already emitted a decorated
    /// `thread/started` via `emit_agent_spawn`, so the raw backend
    /// `thread/started` notification is suppressed instead of duplicated.
    emitted_spawn_started: HashSet<String>,
    /// Backend notifications temporarily held while a delegated `thread/start`
    /// is in flight on that harness so undecorated top-level `thread/started`
    /// events never reach the client ahead of child registration.
    held_notifications: Vec<(Side, Value)>,
    /// Incoming `thread/list` / `thread/search` / `thread/search/stream`
    /// requests deferred while any delegated `thread/start` is in flight so
    /// listings and streaming search partials never expose an unregistered child.
    pub held_queries: Vec<Value>,
    seen_shared_agents_version: u64,
    seen_revisions: HashMap<String, u64>,
    shutting_down: HashSet<String>,
    /// This router is ending, which stops its agents.
    stopping: bool,
    /// Agents that its ending stopped, not somebody's request.
    cut_off: HashSet<String>,
    dynamic_replies: VecDeque<(Side, Value, Value)>,
    /// Native `collabAgentToolCall` items synthesized for non-spawn delegation
    /// calls (`wait`, `sendMessage`, `followupTask`, `interruptAgent`, `listAgents`),
    /// keyed by parent thread id -> list of `(turn_id, item)`.
    collab_items: HashMap<String, Vec<(String, Value)>>,
    /// Raw backend item IDs observed as router-generated parent wake messages,
    /// so `thread/searchOccurrences` can exclude them without substring heuristics.
    wake_item_ids: HashSet<String>,
    /// What each watched agent has done, for `read_agent`.
    logs: HashMap<String, AgentLog>,
    /// Parents of the harnesses' own subagents, to attribute their approvals.
    native_parents: HashMap<String, String>,
    recovered: bool,
    /// Agents whose chats Codex holds open, and so locked, for this router;
    /// and since when nothing has needed them.
    held_open: HashMap<String, Option<Instant>>,
    /// Follow-ups to agents whose chats are still closing.
    reopen: Vec<(Instant, String, String)>,
}

/// How long a finished agent's chat stays open for what comes right after.
const RELEASE_AFTER: Duration = Duration::from_secs(2);
const CARRY_ON_TIMEOUT: Duration = Duration::from_secs(120);
const REOPEN_RETRY: Duration = Duration::from_millis(250);

const CARRY_ON_PROMPT: &str = "Comradex restarted while you were working, and that ended your turn. Nobody asked you to stop. Carry on with the same task from where you were. A command or tool call that was running may have been cut off or have taken effect only in part, so check before you repeat it.";
const STOPPED_REPORT: &str = "Comradex, or the app this agent ran under, stopped or restarted while it was working. Nobody asked the agent to stop. Its chat and edits remain, and followup_task continues it.";

fn stopped_report(text: &str) -> String {
    [text, STOPPED_REPORT]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// A tool call from a session outside the router, such as Claude Code. The
/// daemon supplies `snapshot` from the user's settings; the caller cannot.
pub(crate) struct ExternalCall {
    pub parent: String,
    pub snapshot: Value,
    pub name: String,
    pub arguments: Value,
    pub reply: mpsc::Sender<Value>,
}

impl State {
    pub fn has_shutdown_work(&self) -> bool {
        !self.shutting_down.is_empty()
    }

    pub fn has_held_work(&self) -> bool {
        !self.held_notifications.is_empty() || !self.held_queries.is_empty()
    }

    /// Seed persisted accepted idempotency keys, worktree consumers, and
    /// delegated agent records from the opened registry into
    /// `SharedOrchestration` so all hosted connections share an authoritative
    /// view.
    pub fn sync_registry_into_shared(&self) {
        self.shared
            .seed_agents(self.registry.agents.values().cloned());
        for agent in self.registry.agents.values() {
            if let Some(key) = agent.idempotency_key.as_deref()
                && (agent.spawn_accepted || agent.turn_id.is_some() || agent.status == "completed")
            {
                self.shared
                    .record_accepted_idempotency(&agent.parent, key, &agent.id);
            }
            if let Some(wt) = &agent.worktree {
                self.shared.register_worktree_consumer(&wt.path, &agent.id);
            }
        }
        // Second pass registers inheriting descendants whose cwd falls inside
        // another agent's worktree root.
        for agent in self.registry.agents.values() {
            if agent.worktree.is_none()
                && let Some(cwd) = agent.thread["cwd"].as_str()
            {
                self.shared.register_cwd_consumer(Path::new(cwd), &agent.id);
            }
        }
    }
}

/// Enqueue the whole batch before agent_tick flushes an idle parent.
fn restore_report(
    shared: &SharedOrchestration,
    connection: u64,
    mailbox: &mut WakeMailbox,
    agent: &Agent,
) {
    if agent.parent_wake == ParentWake::Pending
        && !agent.running()
        && !agent.serves_external()
        && shared.claim_report(agent, connection)
    {
        mailbox.on_child_terminal(
            ChildSummary {
                id: &agent.id,
                parent: &agent.parent,
                name: &agent.name,
                status: &agent.status,
                turn_id: agent.turn_id.as_deref(),
                notify_parent: true,
            },
            true,
            false,
            std::time::Instant::now(),
        );
    }
}

impl Drop for State {
    fn drop(&mut self) {
        if self.connection_id != 0 {
            self.shared.release_connection_launches(self.connection_id);
        }
    }
}

impl Router {
    fn harness_side(&self, harness: Harness, model: &str) -> Option<Side> {
        match harness {
            Harness::Codex => Some(Side::Codex),
            Harness::Claude => Some(Side::Claude),
            Harness::Acp => self.acp_model_side(model),
        }
    }

    fn recorded_agent_side(&self, agent: &Agent) -> Option<Side> {
        if agent.cloud.is_some() {
            return None;
        }
        match agent.harness {
            Harness::Acp => agent.thread["modelProvider"]
                .as_str()
                .map(|provider| self.provider_side(provider))
                .filter(|side| side.is_acp()),
            harness => self.harness_side(harness, ""),
        }
    }

    /// Codex receives a real scoped stdio MCP server; Claude uses the existing
    /// native SDK MCP transport; ACP agents receive the same catalog through
    /// their `codex_desktop` stdio MCP bridge. Neither path replaces native tools.
    pub(super) fn prepare_agent_tools(
        &mut self,
        side: Side,
        message: &mut Value,
    ) -> Result<Option<String>> {
        if self.facades.is_empty()
            || !matches!(
                message["method"].as_str(),
                Some("thread/start" | "thread/resume")
            )
        {
            return Ok(None);
        }
        let resume = message["method"] == "thread/resume";
        let params = &mut message["params"];
        if side != Side::Codex {
            if params["permissions"] == ":read-only"
                || params["sandbox"] == "read-only"
                || params["sandboxPolicy"]["type"] == "readOnly"
            {
                return Ok(None);
            }
            // An absent resume catalog means "preserve", not "replace with only
            // delegation". The facade's attach method merges saved descriptors.
            if resume && !params["dynamicTools"].is_array() {
                return Ok(None);
            }
            let tools = params["dynamicTools"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            if tools
                .iter()
                .any(|tool| tool["name"] == delegation::NAMESPACE)
            {
                anyhow::bail!("The comradex_agents namespace is reserved by the router");
            }
            let mut tools = tools;
            tools.push(if self.serves_external {
                delegation::task_spec()
            } else {
                delegation::dynamic_spec()
            });
            params["dynamicTools"] = json!(tools);
            return Ok(None);
        }
        // Desktop code-mode clients also need model-facing declarations. Publish
        // the catalog on their dynamic-tool boundary using the same dispatcher.
        // The stdio MCP endpoint remains available to ordinary Codex clients.
        if !resume {
            let mut tools = params["dynamicTools"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            if tools
                .iter()
                .any(|tool| tool["name"] == delegation::NAMESPACE)
            {
                anyhow::bail!("The comradex_agents namespace is reserved by the router");
            }
            tools.push(if self.serves_external {
                delegation::task_spec()
            } else {
                delegation::dynamic_spec()
            });
            params["dynamicTools"] = json!(tools);
        }
        if let Some(thread) = params["threadId"].as_str()
            && self.agents.attached.contains(thread)
        {
            return Ok(None);
        }
        let Some(calls) = self.agents.calls.clone() else {
            return Ok(None);
        };
        let config = params.get_mut("config");
        if config
            .as_deref()
            .is_some_and(|config| config.get("mcp_servers.comradex_agents").is_some())
        {
            anyhow::bail!("The comradex_agents MCP server name is reserved by the router");
        }
        let scope = uuid::Uuid::new_v4().to_string();
        let catalog = if self.serves_external {
            delegation::task_catalog()
        } else {
            delegation::catalog()
        };
        let bridge = Bridge::bind(scope.clone(), calls, catalog)?;
        if !params["config"].is_object() {
            params["config"] = json!({});
        }
        params["config"]["mcp_servers.comradex_agents"] = bridge.config()?;
        self.agents.bridges.insert(scope.clone(), bridge);
        Ok(Some(scope))
    }

    pub(super) fn agent_mcp_call(&mut self, call: McpCall) {
        self.refresh_local_provider_routing();
        if call.scope == delegation::SERVER_SCOPE {
            self.remote_agent_call(call);
            return;
        }
        let reply = call.reply_to();
        let Some(parent) = self.agents.scopes.get(&call.scope).cloned() else {
            self.agent_reply(reply, Err("Delegation scope has no native thread".into()));
            return;
        };
        // Native Codex supplies this metadata outside model-controlled arguments.
        // A same-harness child may inherit its parent's MCP configuration; that
        // endpoint must not let it delegate with the parent's permissions.
        let native_parent = self
            .local_provider
            .as_ref()
            .map(|local_provider| local_provider.native_id(&parent))
            .unwrap_or(&parent);
        if call.message["params"]["_meta"]["threadId"] != native_parent {
            self.agent_reply(
                reply,
                Err("Native MCP caller does not match its delegation scope".into()),
            );
            return;
        }
        self.dispatch_mcp(parent, call);
    }

    /// An outside session has no native turn, so it counts as always active and
    /// is never woken here. Its host collects results through the same calls.
    pub(super) fn external_agent_call(&mut self, mut call: ExternalCall) {
        self.refresh_local_provider_routing();
        self.sync_shared_agents();
        let mut arguments = call.arguments;
        let reply = Reply::Mcp {
            id: Value::Null,
            sender: call.reply,
        };
        if !call.parent.starts_with(delegation::EXTERNAL_PREFIX) {
            self.agent_reply(reply, Err("Invalid external delegation identity".into()));
            return;
        }
        if call.name == delegation::TURN_RESULT {
            let registry = &self.agents.registry;
            let id = arguments["agent_id"].as_str().unwrap_or("");
            let mark = arguments["turn"].as_str().unwrap_or("");
            let state = registry
                .target(&call.parent, id)
                .ok()
                .and_then(|_| registry.turn_state(id, mark));
            self.agent_reply(reply, Ok(json!(state)));
            return;
        }
        if call.snapshot["remoteProject"] == true
            && matches!(
                call.name.as_str(),
                "send_message" | "followup_task" | delegation::CARRY_ON
            )
            && !(call.name == delegation::CARRY_ON && arguments.get("give_up").is_some())
            && let Err(error) =
                self.prepare_remote_resume(&call.parent, &arguments, &mut call.snapshot)
        {
            self.agent_reply(reply, Err(error.to_string()));
            return;
        }
        if call.name == delegation::CARRY_ON {
            self.carry_on_agent(call.parent, call.snapshot, &arguments, reply);
            return;
        }
        // Outside sessions address agents by name, so a name means one agent.
        if call.name == "spawn_agent" {
            let Some(name) = arguments["name"].as_str() else {
                self.agent_reply(reply, Err("spawn_agent requires a name".into()));
                return;
            };
            let starting = self.agents.pending.values().any(|pending| {
                pending.parent == call.parent
                    && pending.name == "spawn_agent"
                    && pending.arguments["name"] == name
            });
            if starting
                || self.agents.registry.agents.contains_key(name)
                || self.agents.registry.named(&call.parent, name).is_some()
            {
                let error = format!(
                    "This session already has an agent named \"{name}\". Use followup_task to give it more work, or choose another name."
                );
                self.agent_reply(reply, Err(error));
                return;
            }
            arguments["notify_parent"] = json!(false);
        } else if let Some(target) = arguments["agent_id"].as_str()
            && !self.agents.registry.agents.contains_key(target)
        {
            let Some(agent) = self.agents.registry.named(&call.parent, target) else {
                let error = format!("This session has no agent called \"{target}\"");
                self.agent_reply(reply, Err(error));
                return;
            };
            arguments["agent_id"] = json!(agent.id);
        }
        self.agents
            .active
            .entry(call.parent.clone())
            .or_insert_with(|| "external".into());
        self.agent_call_with(
            Side::Codex,
            call.parent,
            call.name,
            arguments,
            reply,
            Some(call.snapshot),
        );
    }

    /// A nested agent can share its parent's checkout without owning the
    /// right to remove it. Follow native as well as delegated parent links.
    fn assigned_worktree(&self, thread: &str) -> Option<&WorktreeRecord> {
        let mut current = thread;
        for _ in 0..=2 * delegation::MAX_DEPTH {
            if let Some(agent) = self.agents.registry.agents.get(current) {
                if let Some(wt) = &agent.worktree {
                    return Some(wt);
                }
                current = &agent.parent;
            } else {
                current = self.agents.native_parents.get(current)?;
            }
        }
        None
    }

    fn prepare_remote_resume(
        &self,
        parent: &str,
        args: &Value,
        snapshot: &mut Value,
    ) -> anyhow::Result<()> {
        let project = Path::new(snapshot["cwd"].as_str().context("Missing remote project")?)
            .canonicalize()?;
        let target = args["agent_id"].as_str().context("Missing agent ID")?;
        let registry = &self.agents.registry;
        let agent = registry
            .target(parent, target)
            .ok()
            .or_else(|| registry.named(parent, target))
            .context("Unknown agent in this project")?;
        let access = registry
            .access(agent)
            .context("Missing original project settings")?;
        if agent.cloud.is_some() {
            if access["cloudRoot"] != json!(project) {
                anyhow::bail!("This cloud agent belongs to a different project directory");
            }
            return Ok(());
        }
        if access["remoteRoot"].is_null() {
            if access["cwd"] == json!(project)
                && crate::worktree::remote_layout(&project)? == crate::worktree::RemoteLayout::Plain
            {
                return Ok(());
            }
            anyhow::bail!(
                "This agent predates isolation or its project changed. Start a new agent"
            );
        }
        if access["remoteRoot"] != json!(project) {
            anyhow::bail!("This agent belongs to a different project directory");
        }
        let saved = self
            .assigned_worktree(&agent.id)
            .context("Missing assigned worktree")?;
        saved
            .verify()
            .context("The assigned worktree is no longer available")?;
        snapshot["remoteRoot"] = json!(project);
        snapshot["cwd"] = json!(saved.cwd());
        if snapshot["sandbox"]["type"] == "workspaceWrite" {
            snapshot["sandbox"]["writableRoots"] = json!([saved.cwd()]);
        }
        Ok(())
    }

    /// Whether this router serves the agent to an outside session, and so keeps
    /// its work when something other than a request to stop ends its turn.
    fn keeps_work(&self, agent: &Agent) -> bool {
        self.serves_external && agent.serves_external() && agent.status != "interrupting"
    }

    /// Keep an agent's unfinished work until the host has it carried on.
    fn set_agent_aside(&mut self, id: &str) {
        let Some(agent) = self.agents.registry.agents.get_mut(id) else {
            return;
        };
        agent.set_aside();
        agent.owner_pid = self.owner_pid;
        sync_spawn_item_state(agent);
        let snapshot = agent.clone();
        if let Err(error) = self.agents.registry.save(&snapshot) {
            note!("Cannot persist delegation state: {error:#}");
        }
        self.publish_agent_update(snapshot, true);
        self.agents.active.remove(id);
        self.agents.listed.remove(id);
        self.agents.shared.release_launch(id);
        self.agents.mailbox.clear_thread_requests(id);
    }

    /// Start a turn that carries on the work of an agent that was set aside.
    /// This is a follow-up that belongs to the same work.
    fn carry_on_agent(&mut self, parent: String, snapshot: Value, arguments: &Value, reply: Reply) {
        let id = arguments["agent_id"].as_str().unwrap_or("");
        let agent = match self.agents.registry.target(&parent, id) {
            Ok(agent) => agent.clone(),
            Err(error) => {
                self.agent_reply(reply, Err(error.to_string()));
                return;
            }
        };
        if !self.agents.recovered {
            self.agent_reply(reply, Err("Codex is still starting".into()));
            return;
        }
        if agent.stopped_at.is_none() {
            self.agent_reply(reply, Ok(self.agent_state(&agent)));
            return;
        }
        if let Some(why) = arguments["give_up"].as_str() {
            self.mark_agent(&agent.id, "errored", Some(why.into()));
            let state = self
                .agents
                .registry
                .agents
                .get(&agent.id)
                .map(|agent| self.agent_state(agent));
            self.agent_reply(reply, Ok(json!(state)));
            return;
        }
        let Some(side) = self.recorded_agent_side(&agent) else {
            let error = "This agent's ACP provider is not configured";
            self.agent_reply(reply, Err(error.into()));
            return;
        };
        if side != Side::Codex && !self.facade_available(side) {
            self.agent_reply(reply, Err(format!("{} is reconnecting", side.service())));
            return;
        }
        let message = agent.unsent.as_deref().unwrap_or(CARRY_ON_PROMPT);
        let call = uuid::Uuid::new_v4().to_string();
        self.agents.pending.insert(
            call.clone(),
            Call {
                parent,
                parent_turn: "external".into(),
                parent_root: "external".into(),
                side,
                name: delegation::CARRY_ON.into(),
                arguments: json!({"agent_id":agent.id,"message":message}),
                reply,
                deadline: Instant::now() + CARRY_ON_TIMEOUT,
                child: None,
                queued_count: 0,
                collab_started_ms: None,
                snapshot: Some(snapshot),
                phase: CallPhase::Simple,
            },
        );
        if self.reserve_followup(&call, &agent) {
            self.resume_child_for_followup(call, agent.id, side);
        }
    }

    /// Whether an agent that was set aside needs no further turn, going by what
    /// its reopened chat says about the last one.
    fn settled_before_carrying_on(
        &mut self,
        side: Side,
        child: &str,
        snapshot: &Value,
    ) -> Option<Result<Value, String>> {
        let agent = self.agents.registry.agents.get_mut(child)?;
        if agent.stopped_at.is_none() {
            // It was stopped on request meanwhile.
            let agent = agent.clone();
            return Some(Ok(self.agent_state(&agent)));
        }
        let turn = snapshot["thread"]["turns"].as_array()?.last()?;
        let last = agent.earlier_turns.last()?;
        if turn["id"] != *last {
            return None;
        }
        if turn["status"] == "completed" {
            agent.turn_id = agent.earlier_turns.pop();
            self.mark_agent(child, "completed", Some(turn_report(turn)));
            let agent = self.agents.registry.agents.get(child)?;
            return Some(Ok(self.agent_state(agent)));
        }
        if turn["status"] == "inProgress" && snapshot["thread"]["status"]["type"] == "active" {
            let params = json!({"threadId":child,"turnId":last});
            self.internal_request(side, "turn/interrupt", params, Continuation::Ignore);
            return Some(Err("Its last turn is still stopping".into()));
        }
        None
    }

    /// The outside session behind a request from `thread`, and the agents it
    /// concerns: the one asking, then each one's parent up to that session.
    /// `thread` may also be a harness's own subagent.
    pub(super) fn external_owner(&self, thread: &str) -> Option<Value> {
        let mut current = thread;
        let mut agents = Vec::new();
        for _ in 0..=2 * delegation::MAX_DEPTH {
            if let Some(agent) = self.agents.registry.agents.get(current) {
                agents.push(json!({"agent_id":agent.id,"name":agent.name,
                    "turn_id":agent.turn_id}));
                if agent.is_external() {
                    return Some(json!({"session":agent.parent,"agents":agents}));
                }
                current = &agent.parent;
            } else {
                current = self.agents.native_parents.get(current)?;
            }
        }
        None
    }

    /// Keep what an agent was refused with the turn that asked for it.
    pub(super) fn agent_refused(&mut self, refused: &Value) {
        let request = refused["request"].as_str().unwrap_or("a request");
        for owner in refused["agents"].as_array().into_iter().flatten() {
            let agent = owner["agent_id"]
                .as_str()
                .and_then(|id| self.agents.registry.agents.get_mut(id));
            if let Some(agent) = agent
                && agent.refuse(owner["turn_id"].as_str(), request)
            {
                let updated = agent.clone();
                if let Err(error) = self.agents.registry.save(&updated) {
                    note!("Cannot persist delegation state: {error:#}");
                }
                self.publish_agent_update(updated, false);
            }
        }
    }

    /// The caller's confirmed workspace and permissions.
    fn caller_snapshot(&self, call: &str) -> Option<&Value> {
        let call = self.agents.pending.get(call)?;
        call.snapshot.as_ref().or_else(|| {
            self.agents
                .snapshots
                .get(&call.parent)
                .filter(|_| !self.agents.stale_snapshots.contains(&call.parent))
        })
    }

    /// The limit on what `thread` may give the agents it starts. `thread` may
    /// also be a harness's own subagent.
    fn agent_limit(&self, thread: &str) -> Option<&Value> {
        self.delegated_parent(thread)?.limit.as_ref()
    }

    fn delegated_parent(&self, thread: &str) -> Option<&Agent> {
        let mut current = thread;
        for _ in 0..=2 * delegation::MAX_DEPTH {
            if let Some(agent) = self.agents.registry.agents.get(current) {
                return Some(agent);
            }
            current = self.agents.native_parents.get(current)?;
        }
        None
    }

    fn dispatch_mcp(&mut self, parent: String, call: McpCall) {
        let params = &call.message["params"];
        self.agent_call(
            Side::Codex,
            parent,
            params["name"].as_str().unwrap_or("").into(),
            params["arguments"].clone(),
            call.reply_to(),
        );
    }

    // A remote client talks to the native app-server directly. Identify its
    // caller from native MCP metadata, never from a model-supplied argument.
    fn remote_agent_call(&mut self, call: McpCall) {
        let meta = &call.message["params"]["_meta"];
        let origin = &meta["x-codex-turn-metadata"];
        let native = meta["threadId"].as_str().unwrap_or_default();
        let parent = self
            .local_provider
            .as_ref()
            .map_or(native, |p| p.public_id(native))
            .to_owned();
        // The call can arrive before Codex's notice of a new thread. Joining the
        // thread below then confirms that Codex has it and runs this turn.
        if native.is_empty()
            || origin["thread_id"] != native
            || origin["turn_id"].as_str().is_none_or(str::is_empty)
            || self
                .threads
                .get(&parent)
                .is_some_and(|side| *side != Side::Codex)
        {
            self.agent_reply(
                call.reply_to(),
                Err("Missing or inconsistent native delegation identity".into()),
            );
            return;
        }
        // A remote client can change permissions between turns without a
        // settings notification reaching Desktop. Reuse only a snapshot that
        // actually reported this active turn.
        if let Some(active) = self.agents.active.get(&parent)
            && self.agents.remote_turns.get(&parent) == Some(active)
        {
            self.dispatch_remote_call(&parent, call);
            return;
        }
        // A second client gets thread status, but not the turn or permissions
        // until it subscribes. Join once, without overriding any settings.
        let calls = self.agents.remote_calls.entry(parent.clone()).or_default();
        if calls.len() >= 64 {
            self.agent_reply(
                call.reply_to(),
                Err("Too many pending delegation calls".into()),
            );
            return;
        }
        calls.push(call);
        if calls.len() == 1 {
            self.agent_request(
                Side::Codex,
                "thread/resume",
                json!({"threadId":parent,"excludeTurns":true,
                    "initialTurnsPage":{"limit":1,"itemsView":"notLoaded"}}),
                Step::RemoteParent { parent },
            );
        }
    }

    fn dispatch_remote_call(&mut self, parent: &str, call: McpCall) {
        if call.reply.is_closed() {
            return;
        }
        let turn = &call.message["params"]["_meta"]["x-codex-turn-metadata"]["turn_id"];
        let confirmed = self
            .agents
            .active
            .get(parent)
            .is_some_and(|id| turn == id.as_str())
            && self.agents.snapshots.get(parent).is_some_and(|snapshot| {
                let thread = &snapshot["thread"];
                thread["id"] == parent
                    && thread["parentThreadId"].is_null()
                    && thread["source"]["subAgent"].is_null()
            });
        if !confirmed {
            self.agent_reply(
                call.reply_to(),
                Err("Native delegation requires a matching active parent turn".into()),
            );
            return;
        }
        self.dispatch_mcp(parent.to_owned(), call);
    }

    pub(super) fn agent_dynamic_call(&mut self, side: Side, message: &Value) -> bool {
        if message["method"] != "item/tool/call"
            || !matches!(
                message["params"]["namespace"].as_str(),
                Some(delegation::NAMESPACE | delegation::LEGACY_NAMESPACE)
            )
        {
            return false;
        }
        let id = message["id"].clone();
        if let Some((_, _, result)) = self
            .agents
            .dynamic_replies
            .iter()
            .find(|(s, request, _)| *s == side && *request == id)
        {
            self.send_backend(side, json!({"id":id,"result":result.clone()}));
            return true;
        }
        if self.agents.pending.values().any(|call| matches!(&call.reply, Reply::Dynamic{side:s,id:request} if *s == side && *request == id)) { return true; }
        self.agent_call(
            side,
            message["params"]["threadId"]
                .as_str()
                .unwrap_or("")
                .to_owned(),
            message["params"]["tool"].as_str().unwrap_or("").to_owned(),
            message["params"]["arguments"].clone(),
            Reply::Dynamic { side, id },
        );
        true
    }

    fn agent_reply(&mut self, reply: Reply, result: Result<Value, String>) {
        let (success, text) = match result {
            Ok(value) => (true, value.to_string()),
            Err(error) => (false, error),
        };
        match reply {
            Reply::Dynamic { side, id } => {
                let result =
                    json!({"success":success,"contentItems":[{"type":"inputText","text":text}]});
                self.agents
                    .dynamic_replies
                    .push_back((side, id.clone(), result.clone()));
                if self.agents.dynamic_replies.len() > 128 {
                    self.agents.dynamic_replies.pop_front();
                }
                self.send_backend(side, json!({"id":id,"result":result}));
            }
            Reply::Mcp { id, sender } => {
                if sender
                    .try_send(json!({"jsonrpc":"2.0","id":id,"result":{
                    "content":[{"type":"text","text":text}],"isError":!success}}))
                    .is_err()
                {
                    note!("Delegation MCP caller disconnected or stopped reading");
                }
            }
        }
    }

    fn agent_state(&self, agent: &Agent) -> Value {
        let pending = self.agents.mailbox.pending_requests_for(&agent.id);
        let mut state = agent.state_with_pending(&pending);
        if agent.cloud.is_some() && !agent.queued.is_empty() {
            state["queued_remaining"] = json!(agent.queued.len());
        }
        if agent.running()
            && let Some(activity) = self.agents.logs.get(&agent.id).and_then(AgentLog::activity)
        {
            state["activity"] = json!(activity);
        }
        state
    }

    fn agent_output(&self, agent: &Agent, log: &AgentLog, arguments: &Value) -> Value {
        let mut output = log.read(
            arguments["after"].as_u64(),
            arguments["limit"]
                .as_u64()
                .map_or(agent_log::DEFAULT_LIMIT, |limit| limit as usize),
        );
        output["agent_id"] = json!(agent.id);
        output["name"] = json!(agent.name);
        output["status"] = json!(agent.status);
        output
    }

    fn has_parent_waiter(&self, agent_id: &str, parent_id: &str) -> bool {
        self.agents.pending.values().any(|call| {
            call.name == "wait_agent"
                && call.parent == parent_id
                && call.arguments["agent_id"] == agent_id
        })
    }

    fn finish_agent_call(&mut self, id: &str, result: Result<Value, String>) {
        let submitting = self.agents.cloud_submissions.contains_key(id);
        if submitting && self.agents.stopping {
            // Closing Desktop leaves hosted work running for the next connection.
            return;
        }
        // Removing `Call` automatically drops its `CallPhase` RAII guards
        // (`IdempotencyGuard`, uncommitted `LaunchGuard`, uncommitted
        // `AbandonedWorktreeGuard`, `InFlightStartGuard`), guaranteeing
        // leak-free cleanup on every error, timeout, or cancellation path.
        let mut released_start_guard = false;
        if let Some(mut call) = self.agents.pending.remove(id) {
            if let CallPhase::Spawn(ref mut spawn_phase) = call.phase
                && spawn_phase.start_guard.take().is_some()
            {
                released_start_guard = true;
            }
            if let CallPhase::Followup { ref child, .. } = call.phase {
                self.agents.in_flight_followups.remove(child);
            }
            let idem_key = if call.name == "spawn_agent" {
                call.arguments["idempotency_key"]
                    .as_str()
                    .map(|key| (call.parent.clone(), key.to_owned()))
            } else {
                None
            };
            let collab_item = call.collab_started_ms.and_then(|started_ms| {
                let tool = collab_tool_name(&call.name)?;
                let completed_ms = crate::protocol::now_ms();
                let item = self.build_collab_item(
                    id,
                    tool,
                    &call,
                    if result.is_ok() {
                        "completed"
                    } else {
                        "failed"
                    },
                    true,
                );
                self.send_client(json!({
                    "method": "item/completed",
                    "params": {
                        "threadId": call.parent,
                        "turnId": call.parent_turn,
                        "item": item,
                        "completedAtMs": completed_ms,
                    }
                }));
                let mut timed = item;
                timed["startedAtMs"] = json!(started_ms);
                timed["completedAtMs"] = json!(completed_ms);
                Some((call.parent.clone(), call.parent_turn.clone(), timed))
            });
            if let Some((parent_id, turn_id, timed)) = collab_item {
                let entries = self.agents.collab_items.entry(parent_id).or_default();
                if let Some((_, existing)) = entries
                    .iter_mut()
                    .find(|(t, e)| *t == turn_id && e["id"] == timed["id"])
                {
                    *existing = timed;
                } else {
                    entries.push((turn_id, timed));
                    if entries.len() > 256 {
                        let excess = entries.len() - 256;
                        entries.drain(..excess);
                    }
                }
            }
            let reply = if submitting {
                let reply = call.reply.clone();
                self.agents
                    .cloud_submissions
                    .insert(id.to_owned(), Some(call));
                reply
            } else {
                call.reply
            };
            self.agent_reply(reply, result.clone());
            if let Some(key) = idem_key
                && let Some(waiters) = self.agents.idempotent_waiters.remove(&key)
            {
                let dedup_result = result.map(|mut value| {
                    if value.is_object() {
                        value["deduplicated"] = json!(true);
                    }
                    value
                });
                for waiter in waiters {
                    self.agent_reply(waiter.reply, dedup_result.clone());
                }
            }
        }
        if released_start_guard {
            self.flush_held_agent_work();
        }
    }

    fn save_wake_status(&mut self, id: &str, status: ParentWake) {
        let Some(agent) = self.agents.registry.agents.get_mut(id) else {
            return;
        };
        if agent.serves_external() || agent.parent_wake == status {
            return;
        }
        agent.parent_wake = status;
        let snapshot = agent.clone();
        if let Err(error) = self.agents.registry.save(&snapshot) {
            note!("Cannot persist delegation notification: {error:#}");
        }
        self.publish_agent_update(snapshot, false);
    }

    fn report_delivered(&mut self, parent: &str, id: &str, turn: Option<&str>) {
        let Some(agent) = self.agents.registry.agents.get(id) else {
            return;
        };
        if agent.parent != parent || agent.running() || agent.turn_id.as_deref() != turn {
            return;
        }
        self.agents
            .mailbox
            .on_report_delivered(parent, parent, id, turn);
        if agent.parent_wake == ParentWake::Pending {
            self.save_wake_status(id, ParentWake::Delivered);
        }
    }

    fn cancel_child_wakes(&mut self, parent: &str) {
        let children: Vec<_> = self
            .agents
            .registry
            .agents
            .values()
            .filter(|agent| {
                agent.parent == parent
                    && !agent.serves_external()
                    && (agent.running() || agent.parent_wake == ParentWake::Pending)
            })
            .map(|agent| agent.id.clone())
            .collect();
        for child in children {
            self.save_wake_status(&child, ParentWake::Cancelled);
        }
    }

    /// Rebuild notifications only for the parent this client has actually
    /// opened. Listing or reading a thread never starts work. Native request
    /// IDs are connection-scoped, so a dead connection's prompts cannot replay.
    pub(super) fn restore_parent_wakes(&mut self, parent: &str, active: bool) {
        if self.serves_external || self.agents.stopping {
            return;
        }
        self.sync_shared_agents();
        self.agents.opened_parents.insert(parent.into());
        if active && !self.agents.active.contains_key(parent) {
            self.agents.active_without_turn.insert(parent.into());
        } else {
            self.agents.active_without_turn.remove(parent);
        }
        for agent in self.agents.registry.agents.values() {
            if agent.parent == parent {
                restore_report(
                    &self.agents.shared,
                    self.agents.connection_id,
                    &mut self.agents.mailbox,
                    agent,
                );
            }
        }
    }

    fn release_parent_wakes(&mut self, parent: &str) {
        let submitted = self.agents.mailbox.on_parent_unloaded(parent);
        self.agents
            .shared
            .release_parent_reports(self.agents.connection_id, parent, &submitted);
    }

    fn submit_parent_wake(&mut self, side: Side, parent: String, attempt_id: u64, message: &str) {
        let reports = self.agents.mailbox.submitted_reports(&parent, attempt_id);
        self.agent_request(
            side,
            "turn/start",
            json!({"threadId":parent,"input":text_input(message)}),
            Step::WakeStarted {
                parent,
                attempt_id,
                reports,
            },
        );
    }

    fn dispatch_wake(&mut self, dispatch: Option<WakeDispatch>) {
        let Some(dispatch) = dispatch else {
            return;
        };
        let now = std::time::Instant::now();
        // A turn submitted before unsubscribe may time out afterwards.
        // Return its retry to the window that still has the parent open.
        if !self.serves_external && !self.agents.opened_parents.contains(&dispatch.parent) {
            self.agents
                .mailbox
                .on_wake_failed(&dispatch.parent, dispatch.attempt_id, now);
            self.release_parent_wakes(&dispatch.parent);
            return;
        }
        let Some(side) = self.threads.get(&dispatch.parent).copied() else {
            self.agents
                .mailbox
                .on_wake_failed(&dispatch.parent, dispatch.attempt_id, now);
            return;
        };
        if side != Side::Codex && !self.facade_available(side) {
            self.agents
                .mailbox
                .on_wake_failed(&dispatch.parent, dispatch.attempt_id, now);
            return;
        }
        let loaded = if side == Side::Codex {
            !self.serves_external || self.agents.held_open.contains_key(&dispatch.parent)
        } else {
            self.facade_loaded.contains(&dispatch.parent)
        };
        if !loaded {
            self.agents
                .mailbox
                .mark_wake_resuming(&dispatch.parent, dispatch.attempt_id);
            self.agent_request(
                side,
                "thread/resume",
                json!({"threadId": dispatch.parent, "excludeTurns": true}),
                Step::WakeResumed {
                    parent: dispatch.parent,
                    generation: dispatch.generation,
                    attempt_id: dispatch.attempt_id,
                },
            );
        } else {
            self.submit_parent_wake(
                side,
                dispatch.parent,
                dispatch.attempt_id,
                &dispatch.message,
            );
        }
    }

    pub(super) fn agent_server_request(
        &mut self,
        request_id: &str,
        thread_id: &str,
        method: &str,
        params: &Value,
    ) {
        let child = self.agents.registry.agents.get(thread_id).map(|agent| {
            (
                agent.id.clone(),
                agent.parent.clone(),
                agent.name.clone(),
                agent.status.clone(),
                agent.turn_id.clone(),
                agent.wakes_parent()
                    && agent.parent_wake != ParentWake::Cancelled
                    && (agent.serves_external()
                        || self.agents.opened_parents.contains(&agent.parent)),
            )
        });
        let parent_active = child.as_ref().is_some_and(|(_, parent, ..)| {
            self.agents.active.contains_key(parent)
                || self.agents.active_without_turn.contains(parent)
        });
        let has_parent_waiter = child
            .as_ref()
            .is_some_and(|(id, parent, ..)| self.has_parent_waiter(id, parent));
        let summary =
            child.as_ref().map(
                |(id, parent, name, status, turn_id, notify_parent)| ChildSummary {
                    id,
                    parent,
                    name,
                    status,
                    turn_id: turn_id.as_deref(),
                    notify_parent: *notify_parent,
                },
            );
        let dispatch = self.agents.mailbox.on_server_request(
            ServerRequestInfo {
                request_id,
                thread_id,
                method,
                params,
            },
            summary,
            parent_active,
            has_parent_waiter,
            std::time::Instant::now(),
        );
        self.dispatch_wake(dispatch);
        if !self.serves_external
            && let Some((_, parent, ..)) = &child
            && let Some(expected_turn) = self.agents.active.get(parent).cloned()
            && let Some(side) = self.threads.get(parent).copied()
            && let Some((attempt, message)) =
                self.agents
                    .mailbox
                    .begin_steer(parent, request_id, std::time::Instant::now())
        {
            self.agent_request(side, "turn/steer",
                json!({"threadId":parent, "expectedTurnId":expected_turn, "input":text_input(&message)}),
                Step::WakeSteered { attempt, request_id: request_id.into(), expected_turn });
        }
    }

    pub(super) fn agent_server_request_resolved(&mut self, request_id: &str) {
        self.agents.mailbox.on_server_request_resolved(request_id);
    }

    pub(super) fn agent_thread_disconnected(&mut self, thread_id: &str) {
        self.agents.active_without_turn.remove(thread_id);
        self.agents.active.remove(thread_id);
        self.agents.roots.remove(thread_id);
        self.agents.remote_turns.remove(thread_id);
        self.cancel_parent_calls(thread_id);
        self.agents
            .mailbox
            .on_thread_disconnected(thread_id, std::time::Instant::now());
        self.agents.shared.release_launch(thread_id);
    }

    fn agent_request(&mut self, side: Side, method: &str, params: Value, step: Step) {
        self.internal_request(
            side,
            method,
            params,
            Continuation::Delegation { side, step },
        );
    }

    fn agent_call(
        &mut self,
        side: Side,
        parent: String,
        name: String,
        arguments: Value,
        reply: Reply,
    ) {
        self.agent_call_with(side, parent, name, arguments, reply, None);
    }

    fn repeated_agent_list(&mut self, parent: &str) -> bool {
        let root = self.agents.registry.root(parent);
        let agents = self
            .agents
            .registry
            .agents
            .values()
            .filter(|agent| agent.root == root);
        if !agents
            .clone()
            .any(|agent| agent.parent == parent && agent.running())
        {
            self.agents.listed.remove(parent);
            return false;
        }
        let snapshot = agents
            .map(|agent| {
                let requests = self
                    .agents
                    .mailbox
                    .pending_requests_for(&agent.id)
                    .into_iter()
                    .map(|request| request.request_id.clone())
                    .collect();
                (
                    agent.id.clone(),
                    ListedAgent {
                        status: agent.status.clone(),
                        turn: agent.turn_id.clone(),
                        observation_error: agent
                            .cloud
                            .as_ref()
                            .and_then(|run| run.observation_error.clone()),
                        requests,
                    },
                )
            })
            .collect();
        if self.agents.listed.get(parent) == Some(&snapshot) {
            return true;
        }
        self.agents.listed.insert(parent.to_owned(), snapshot);
        false
    }

    fn agent_call_with(
        &mut self,
        side: Side,
        parent: String,
        name: String,
        arguments: Value,
        reply: Reply,
        snapshot: Option<Value>,
    ) {
        let validation = delegation::validate(&name, &arguments).and_then(|_| {
            if self
                .threads
                .get(&parent)
                .is_some_and(|owner| *owner != side)
            {
                anyhow::bail!("Delegation caller belongs to another harness");
            }
            if side != Side::Codex && !self.facade_available(side) {
                anyhow::bail!("{} is reconnecting", side.service());
            }
            Ok(())
        });
        if let Err(error) = validation {
            self.agent_reply(reply, Err(error.to_string()));
            return;
        }
        if !self.agents.active.contains_key(&parent) {
            self.agents.early.push(EarlyCall {
                side,
                parent,
                name,
                arguments,
                reply,
                deadline: Instant::now() + EARLY_CALL_GRACE,
            });
            return;
        }
        // Nested agents and remote-control callers can delegate without a
        // client thread/start or thread/resume on this connection.
        if !self.serves_external
            && matches!(name.as_str(), "spawn_agent" | "followup_task")
            && self.threads.contains_key(&parent)
        {
            self.agents.opened_parents.insert(parent.clone());
        }
        // Older Codex chats retain their original tool declarations. Refuse
        // polling before creating a pending call or a visible collaboration item.
        // The outside MCP host (including its nested tasks) needs blocking waits.
        if !self.serves_external && snapshot.is_none() {
            let waiting = name == "wait_agent"
                && arguments["agent_id"]
                    .as_str()
                    .and_then(|id| self.agents.registry.target(&parent, id).ok())
                    .is_some_and(|agent| agent.running() && !hosted::observation_lost(agent));
            if waiting || (name == "list_agents" && self.repeated_agent_list(&parent)) {
                self.agent_reply(reply, Err("Do not poll running agents. End your turn when only waiting remains. Your children keep working and wake you on completion or a request for input. Collect reports with list_agents after notification.".into()));
                return;
            }
        }
        let id = uuid::Uuid::new_v4().to_string();
        let timeout = if name == "wait_agent" {
            arguments["timeout_ms"].as_u64().unwrap_or(60_000)
        } else if name == "list_capabilities" {
            CAPABILITIES_DEADLINE.as_millis() as u64
        } else {
            120_000
        };
        let parent_turn = self.agents.active[&parent].clone();
        // A turn without a reported root (older backends) is its own root.
        let parent_root = self
            .agents
            .roots
            .get(&parent)
            .cloned()
            .unwrap_or_else(|| parent_turn.clone());
        // Enforce task-tree visibility before emitting synthetic collab items so
        // unauthorized target lookups never leak another tree's agent state.
        let collab_allowed = collab_tool_name(&name).is_some_and(|tool| {
            tool == "listAgents"
                || arguments["agent_id"]
                    .as_str()
                    .is_some_and(|target| self.agents.registry.target(&parent, target).is_ok())
        });
        let collab_started_ms = collab_allowed.then(crate::protocol::now_ms);
        self.agents.pending.insert(
            id.clone(),
            Call {
                parent: parent.clone(),
                parent_turn: parent_turn.clone(),
                parent_root,
                side,
                name: name.clone(),
                arguments: arguments.clone(),
                reply,
                deadline: Instant::now() + Duration::from_millis(timeout),
                child: None,
                queued_count: 0,
                collab_started_ms,
                snapshot,
                phase: CallPhase::Simple,
            },
        );
        if let (Some(tool), Some(started_ms)) = (collab_tool_name(&name), collab_started_ms) {
            let item =
                self.build_collab_item(&id, tool, &self.agents.pending[&id], "inProgress", false);
            self.send_client(json!({
                "method": "item/started",
                "params": {
                    "threadId": parent,
                    "turnId": parent_turn,
                    "item": item,
                    "startedAtMs": started_ms,
                }
            }));
        }
        if name == "list_capabilities" {
            let filter_harness: Option<Harness> = arguments
                .get("harness")
                .and_then(|v| serde_json::from_value(v.clone()).ok());
            let mut targets = Vec::new();
            if filter_harness.is_none_or(|h| h == Harness::Codex) {
                targets.push((Harness::Codex, Side::Codex));
            }
            if filter_harness.is_none_or(|h| h == Harness::Claude)
                && self.facades.contains_key(&Side::Claude)
                && self.facade_available(Side::Claude)
            {
                targets.push((Harness::Claude, Side::Claude));
            }
            if filter_harness.is_none_or(|h| h == Harness::Acp) {
                for index in 0..self.acp.len() {
                    let acp_side = Side::Acp(index);
                    if self.facade_available(acp_side) {
                        targets.push((Harness::Acp, acp_side));
                    }
                }
            }
            if targets.is_empty() {
                self.finish_capabilities(&id, Vec::new(), Vec::new());
            } else {
                let remaining: HashSet<Side> = targets.iter().map(|(_, s)| *s).collect();
                self.agents.pending.get_mut(&id).unwrap().phase = CallPhase::Capabilities {
                    remaining,
                    collected: Vec::new(),
                    errors: Vec::new(),
                };
                for (harness, queried_side) in targets {
                    self.agent_request(
                        queried_side,
                        "model/list",
                        json!({"limit": 1000}),
                        Step::Capability {
                            call: id.clone(),
                            harness,
                            queried_side,
                        },
                    );
                }
            }
            return;
        }
        if name == "spawn_agent" {
            let mut idem_guard = None;
            if let Some(key) = arguments["idempotency_key"].as_str() {
                // Check active in-flight spawns BEFORE the persisted registry so
                // concurrent retries never observe an unaccepted `starting` entry.
                let local_in_flight = self.agents.pending.iter().any(|(other_id, call)| {
                    other_id != &id
                        && call.name == "spawn_agent"
                        && call.parent == parent
                        && call.arguments["idempotency_key"].as_str() == Some(key)
                });
                if local_in_flight {
                    if let Some(dup) = self.agents.pending.remove(&id) {
                        let waiters = self
                            .agents
                            .idempotent_waiters
                            .entry((parent, key.to_owned()))
                            .or_default();
                        if waiters.len() >= MAX_IDEMPOTENT_WAITERS {
                            self.agent_reply(
                                dup.reply,
                                Err("Too many concurrent idempotent retries for this key".into()),
                            );
                        } else {
                            waiters.push(IdempotentWaiter {
                                reply: dup.reply,
                                deadline: dup.deadline,
                            });
                        }
                    }
                    return;
                }
                if let Some(existing) = self
                    .agents
                    .registry
                    .find_by_idempotency(&parent, key)
                    .cloned()
                {
                    let mut state = self.agent_state(&existing);
                    state["deduplicated"] = json!(true);
                    self.finish_agent_call(&id, Ok(state));
                    return;
                }
                // Cross-connection atomic reservation guarded by RAII drop.
                match self.agents.shared.reserve_idempotency(&parent, key, &id) {
                    Ok(guard) => {
                        if let Err(error) =
                            self.agents.registry.check_cloud_reservation(&parent, key)
                        {
                            self.finish_agent_call(&id, Err(error.to_string()));
                            return;
                        }
                        idem_guard = Some(guard);
                    }
                    Err(IdempotencyConflict::Accepted(agent_id)) => {
                        if let Some(existing) = self.agents.registry.reload_agent(&agent_id) {
                            let mut state = self.agent_state(&existing);
                            state["deduplicated"] = json!(true);
                            self.finish_agent_call(&id, Ok(state));
                        } else {
                            self.finish_agent_call(
                                &id,
                                Ok(json!({
                                    "agent_id": agent_id,
                                    "parent_thread_id": parent,
                                    "idempotency_key": key,
                                    "deduplicated": true,
                                })),
                            );
                        }
                        return;
                    }
                    Err(IdempotencyConflict::InFlight(_)) => {
                        self.finish_agent_call(
                            &id,
                            Err("A delegated spawn with this idempotency_key is already in progress in another connection; retry shortly".into()),
                        );
                        return;
                    }
                }
            }
            self.agents.pending.get_mut(&id).unwrap().phase =
                CallPhase::Spawn(Box::new(SpawnPhase {
                    idem_guard,
                    launch_guard: None,
                    worktree_guard: None,
                    start_guard: None,
                    pending_worktree: None,
                }));
            let depth = self
                .agents
                .registry
                .agents
                .get(&parent)
                .map_or(1, |agent| agent.depth + 1);
            if depth > delegation::MAX_DEPTH {
                self.finish_agent_call(
                    &id,
                    Err("Delegation depth or concurrency limit reached".into()),
                );
                return;
            }
            let harness: Harness =
                serde_json::from_value(arguments["harness"].clone()).expect("validated harness");
            if arguments["execution"] == "cloud" {
                if let Err(error) = self.cloud_target(harness) {
                    self.finish_agent_call(&id, Err(error.to_string()));
                    return;
                }
                self.reserve_spawn(id, harness);
                return;
            }
            let Some(target) = self.harness_side(harness, arguments["model"].as_str().unwrap())
            else {
                self.finish_agent_call(
                    &id,
                    Err("Requested model is not configured for local ACP".into()),
                );
                return;
            };
            if target != Side::Codex && !self.facade_available(target) {
                self.finish_agent_call(&id, Err(format!("{} is reconnecting", target.service())));
                return;
            }
            self.agent_request(
                target,
                "model/list",
                json!({"limit":1000}),
                Step::Models { call: id, harness },
            );
            return;
        }
        if name == "list_agents" {
            let root = self.agents.registry.root(&parent).to_owned();
            let matching: Vec<Agent> = self
                .agents
                .registry
                .agents
                .values()
                .filter(|agent| agent.root == root)
                .cloned()
                .collect();
            for agent in &matching {
                if !agent.running() {
                    self.report_delivered(&parent, &agent.id, agent.turn_id.as_deref());
                }
            }
            let agents: Vec<Value> = matching.iter().map(|a| self.agent_state(a)).collect();
            self.finish_agent_call(&id, Ok(json!({"agents":agents})));
            return;
        }
        let target = arguments["agent_id"].as_str().unwrap_or("");
        let agent = match self.agents.registry.target(&parent, target) {
            Ok(agent) => agent.clone(),
            Err(error) => {
                self.finish_agent_call(&id, Err(error.to_string()));
                return;
            }
        };
        if name == "wait_agent" {
            if !agent.running() {
                self.report_delivered(&parent, &agent.id, agent.turn_id.as_deref());
                self.finish_agent_call(&id, Ok(self.agent_state(&agent)));
            } else if timeout == 0 || hosted::observation_lost(&agent) {
                self.finish_agent_call(&id, Ok(self.agent_state(&agent)));
            }
            return;
        }
        if arguments["drain_queue"] == true && (agent.cloud.is_none() || agent.running()) {
            self.finish_agent_call(&id, Err("drain_queue requires an idle cloud agent".into()));
            return;
        }
        if agent.cloud.is_some() && name == "send_message" && !agent.running() {
            if let Err(e) = self.access_cloud_agent(&id, &agent) {
                self.finish_agent_call(&id, Err(e.to_string()));
                return;
            }
            if let Err(error) =
                hosted::check_queue(&agent.queued, arguments["message"].as_str().unwrap())
            {
                self.finish_agent_call(&id, Err(error.to_string()));
                return;
            }
            if self.agents.shared.launch_pending(&agent.id) {
                self.finish_agent_call(
                    &id,
                    Err("Cloud follow-up in progress. Steer after it starts".into()),
                );
                return;
            }
        } else if agent.cloud.is_some() {
            self.cloud_control(id, agent);
            return;
        }
        if name == "read_agent" {
            if let Some(log) = self.agents.logs.get(&agent.id).filter(|log| log.complete) {
                let output = self.agent_output(&agent, log, &arguments);
                self.finish_agent_call(&id, Ok(output));
            } else if let Some(agent_side) = self.recorded_agent_side(&agent) {
                self.agent_request(
                    agent_side,
                    "thread/read",
                    json!({"threadId":agent.id,"includeTurns":true}),
                    Step::Read {
                        call: id,
                        child: agent.id,
                    },
                );
            } else {
                self.finish_agent_call(
                    &id,
                    Err("This agent's ACP provider is not configured".into()),
                );
            }
            return;
        }
        if name == "interrupt_agent" {
            self.interrupt_descendants(&agent.id);
            self.interrupt_agent_native(&agent.id);
            let state = self
                .agents
                .registry
                .agents
                .get(&agent.id)
                .map(|a| self.agent_state(a))
                .unwrap_or_else(|| self.agent_state(&agent));
            self.finish_agent_call(&id, Ok(state));
            return;
        }
        if name == "send_message" && !agent.running() {
            let mut updated = agent.clone();
            updated
                .queued
                .push(arguments["message"].as_str().unwrap().to_owned());
            let result = self
                .agents
                .registry
                .save(&updated)
                .map(|_| {
                    self.agents
                        .registry
                        .agents
                        .insert(agent.id.clone(), updated.clone());
                    self.publish_agent_update(updated, false);
                    json!({"agent_id":agent.id,"queued":true})
                })
                .map_err(|e| e.to_string());
            self.finish_agent_call(&id, result);
            return;
        }
        let Some(agent_side) = self.recorded_agent_side(&agent) else {
            self.finish_agent_call(
                &id,
                Err("This agent's ACP provider is not configured".into()),
            );
            return;
        };
        if agent.running() {
            let Some(turn) = &agent.turn_id else {
                self.finish_agent_call(
                    &id,
                    Err("Agent is still starting; retry after it starts".into()),
                );
                return;
            };
            self.agent_request(
                agent_side,
                "turn/steer",
                json!({"threadId":agent.id,"expectedTurnId":turn,
                "input":text_input(arguments["message"].as_str().unwrap())}),
                Step::Controlled {
                    call: id,
                    child: agent.id,
                },
            );
        } else {
            if !self.reserve_followup(&id, &agent) {
                return;
            }
            if self.caller_snapshot(&id).is_none() {
                if side != Side::Codex {
                    self.agent_request(
                        side,
                        "thread/resume",
                        json!({"threadId":parent,"excludeTurns":true}),
                        Step::FollowupSnapshot {
                            call: id,
                            child: agent.id,
                            agent_side,
                        },
                    );
                } else {
                    self.finish_agent_call(
                        &id,
                        Err("The native server has not confirmed the parent's current permissions; refresh its settings between turns before delegating".into()),
                    );
                }
                return;
            }
            self.resume_child_for_followup(id, agent.id, agent_side);
        }
    }

    fn reserve_spawn(&mut self, call: String, harness: Harness) {
        let pending = &self.agents.pending[&call];
        let parent = pending.parent.clone();
        let source = pending.side;
        let root = self.agents.registry.root(&parent).to_owned();
        let pool = self.current_pool_pressure();
        match self.agents.shared.try_reserve_launch(
            LaunchRequest {
                connection_id: self.agents.connection_id,
                reservation_id: &call,
                root: &root,
                harness: harness.into(),
            },
            &pool,
        ) {
            Ok(guard) => {
                if let Some(pending) = self.agents.pending.get_mut(&call)
                    && let CallPhase::Spawn(spawn_phase) = &mut pending.phase
                {
                    spawn_phase.launch_guard = Some(guard);
                }
            }
            Err(reason) => {
                self.finish_agent_call(&call, Err(reason));
                return;
            }
        }
        let step = Step::Snapshot {
            call: call.clone(),
            harness,
        };
        if let Some(snapshot) = self.caller_snapshot(&call).cloned() {
            self.agent_continue(source, step, Ok(snapshot));
        } else if source != Side::Codex {
            self.agent_request(
                source,
                "thread/resume",
                json!({"threadId":parent,"excludeTurns":true}),
                step,
            );
        } else {
            self.finish_agent_call(&call,Err("The native server has not confirmed the parent's current permissions; refresh its settings between turns before delegating".into()));
        }
    }

    /// Claim the one follow-up an agent can start at a time. Fails the call and
    /// returns false if it cannot start now.
    fn reserve_followup(&mut self, call: &str, agent: &Agent) -> bool {
        if self.agents.in_flight_followups.contains_key(&agent.id) {
            self.finish_agent_call(
                call,
                Err(
                    "A follow-up turn is already starting for this agent; wait or steer it instead"
                        .into(),
                ),
            );
            return false;
        }
        let pool = self.current_pool_pressure();
        let launch_guard = match self.agents.shared.try_reserve_launch(
            LaunchRequest {
                connection_id: self.agents.connection_id,
                reservation_id: &agent.id,
                root: &agent.root,
                harness: agent.harness.into(),
            },
            &pool,
        ) {
            Ok(guard) => guard,
            Err(reason) => {
                self.finish_agent_call(call, Err(reason));
                return false;
            }
        };
        self.agents
            .in_flight_followups
            .insert(agent.id.clone(), agent.turn_id.clone());
        self.agents.pending.get_mut(call).unwrap().phase = CallPhase::Followup {
            child: agent.id.clone(),
            launch_guard: Some(launch_guard),
        };
        true
    }

    fn resume_child_for_followup(&mut self, call: String, child: String, agent_side: Side) {
        let mut message = json!({"method":"thread/resume","params":{"threadId":child}});
        if agent_side == Side::Codex
            && let Some(agent) = self.agents.registry.agents.get(&child)
            && let Some(sandbox) = &agent.sandbox
            && let Err(error) = delegation::set_codex_sandbox(&mut message["params"], sandbox)
        {
            self.finish_agent_call(&call, Err(error.to_string()));
            return;
        }
        let scope = match self.prepare_agent_tools(agent_side, &mut message) {
            Ok(scope) => scope,
            Err(error) => {
                self.finish_agent_call(&call, Err(error.to_string()));
                return;
            }
        };
        self.agent_request(
            agent_side,
            "thread/resume",
            message["params"].clone(),
            Step::Resumed { call, child, scope },
        );
    }

    pub(super) fn agent_continue(&mut self, side: Side, step: Step, result: Result<Value, Value>) {
        let result = result.map_err(|error| {
            error["message"]
                .as_str()
                .unwrap_or("Native agent request failed")
                .to_owned()
        });
        match step {
            Step::RemoteParent { parent } => {
                let calls = self.agents.remote_calls.remove(&parent).unwrap_or_default();
                if let Ok(snapshot) = &result
                    && snapshot["thread"]["id"] == parent
                    && let Some(turn) =
                        Self::active_turn(snapshot).and_then(|turn| turn["id"].as_str())
                    && snapshot["sandbox"].is_object()
                    && !snapshot["approvalPolicy"].is_null()
                    && snapshot["approvalsReviewer"].is_string()
                {
                    self.threads.entry(parent.clone()).or_insert(side);
                    self.agents.remote_turns.insert(parent.clone(), turn.into());
                    self.restore_active_turn(side, snapshot);
                    for call in calls {
                        self.dispatch_remote_call(&parent, call);
                    }
                } else {
                    for call in calls {
                        self.agent_reply(
                            call.reply_to(),
                            Err("Could not confirm native parent settings".into()),
                        );
                    }
                }
            }
            Step::Capability {
                call,
                harness,
                queried_side,
            } => {
                let done = if let Some(pending) = self.agents.pending.get_mut(&call)
                    && let CallPhase::Capabilities {
                        remaining,
                        collected,
                        errors,
                    } = &mut pending.phase
                {
                    remaining.remove(&queried_side);
                    match result {
                        Ok(catalog) => collected.push((harness, queried_side, catalog)),
                        Err(error) => errors.push(json!({
                            "harness": harness,
                            "service": queried_side.service(),
                            "error": error,
                        })),
                    }
                    remaining.is_empty()
                } else {
                    false
                };
                if done
                    && let Some(pending) = self.agents.pending.get_mut(&call)
                    && let CallPhase::Capabilities {
                        collected, errors, ..
                    } = std::mem::replace(&mut pending.phase, CallPhase::Simple)
                {
                    self.finish_capabilities(&call, collected, errors);
                }
            }
            Step::Models { call, harness } => {
                let Some(pending) = self.agents.pending.get(&call) else {
                    return;
                };
                let selected = pending.arguments["model"].as_str().unwrap();
                let native_model = self
                    .acp_backend(side)
                    .and_then(|agent| dedicated_model(&agent.agent.provider_id, selected))
                    .unwrap_or(selected);
                let acp_side = self.acp_model_side(selected);
                let selected_model = result.as_ref().map(|catalog| {
                    catalog["data"]
                        .as_array()?
                        .iter()
                        .find(|model| model["id"] == native_model || model["model"] == native_model)
                });
                match selected_model {
                    Ok(Some(model)) => {
                        if pending.arguments["effort"] == "persistent"
                            && (side != Side::Codex
                                || !model["supportedReasoningEfforts"].as_array().is_some_and(
                                    |efforts| {
                                        efforts
                                            .iter()
                                            .any(|effort| effort["reasoningEffort"] == "persistent")
                                    },
                                ))
                        {
                            self.finish_agent_call(
                                &call,
                                Err("The selected model does not advertise persistent reasoning"
                                    .into()),
                            );
                            return;
                        }
                        self.reserve_spawn(call, harness);
                    }
                    // Existing desktop chats retain the two-harness tool schema.
                    // Prefer a genuine Codex catalog match before consulting ACP.
                    Ok(None) if side == Side::Codex && acp_side.is_some() => {
                        self.agent_request(
                            acp_side.unwrap(),
                            "model/list",
                            json!({"limit":1000}),
                            Step::Models {
                                call,
                                harness: Harness::Acp,
                            },
                        );
                    }
                    Ok(None) => self.finish_agent_call(
                        &call,
                        Err(
                            "Requested model is not in the selected native harness's catalog"
                                .into(),
                        ),
                    ),
                    Err(error) => self.finish_agent_call(&call, Err(error.clone())),
                }
            }
            Step::Snapshot { call, harness } => {
                let Some(pending) = self.agents.pending.get(&call) else {
                    return;
                };
                let snapshot = match result {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        self.finish_agent_call(&call, Err(error));
                        return;
                    }
                };
                let model = pending.arguments["model"].as_str().unwrap();
                let Some(target) = self.harness_side(harness, model) else {
                    self.finish_agent_call(
                        &call,
                        Err("Requested model is not configured for local ACP".into()),
                    );
                    return;
                };
                let acp = self.acp_backend(target);
                let native_model = acp
                    .and_then(|agent| dedicated_model(&agent.agent.provider_id, model))
                    .unwrap_or(model)
                    .to_owned();
                let agent_name = pending.arguments["name"]
                    .as_str()
                    .unwrap_or("Delegated agent")
                    .to_owned();
                // Saved Desktop catalogs can still send notify_parent: false.
                let notify_parent = (!self.serves_external && pending.snapshot.is_none())
                    || pending.arguments["notify_parent"].as_bool().unwrap_or(true);
                let idempotency_key = pending.arguments["idempotency_key"]
                    .as_str()
                    .map(str::to_owned);
                let wants_worktree = pending.arguments["isolation"].as_str() == Some("worktree");
                let (snapshot, limit) =
                    delegation::access_for(&snapshot, self.agent_limit(&pending.parent), harness);
                let spawn = PendingWorktreeSpawn {
                    harness,
                    target,
                    native_model,
                    snapshot,
                    limit,
                    agent_name,
                    notify_parent,
                    idempotency_key,
                };
                if wants_worktree {
                    if spawn.snapshot["thread"]["ephemeral"] == true {
                        self.finish_agent_call(
                            &call,
                            Err("Worktree isolation is not supported for ephemeral threads".into()),
                        );
                        return;
                    }
                    let Some(parent_cwd) = spawn.snapshot["cwd"].as_str().map(PathBuf::from) else {
                        self.finish_agent_call(&call, Err("Parent has no effective cwd".into()));
                        return;
                    };
                    let Some(events) = self.events.clone() else {
                        self.finish_agent_call(
                            &call,
                            Err(
                                "Router event loop is unavailable for async worktree creation"
                                    .into(),
                            ),
                        );
                        return;
                    };
                    let remote = spawn.snapshot["remoteRoot"].as_str().map(PathBuf::from);
                    let base_dir = self
                        .agents
                        .shared
                        .worktree_root
                        .clone()
                        .unwrap_or_else(|| self.agents.registry.worktrees_dir());
                    let slug = spawn.agent_name.clone();
                    let call_id = call.clone();
                    if let Some(pending) = self.agents.pending.get_mut(&call)
                        && let CallPhase::Spawn(spawn_phase) = &mut pending.phase
                    {
                        spawn_phase.pending_worktree = Some(spawn);
                    }
                    tokio::spawn(async move {
                        let result = crate::worktree::create_worktree_async(
                            parent_cwd, base_dir, slug, remote,
                        )
                        .await
                        .map_err(|e| format!("{e:#}"));
                        let _ = events
                            .send(Input::WorktreeCreated {
                                call: call_id,
                                result,
                            })
                            .await;
                    });
                } else {
                    self.launch_child_thread(call, spawn);
                }
            }
            Step::Started {
                call,
                agent,
                scope,
                expected,
                parent_expected,
            } => {
                let mut agent = *agent;
                let snapshot = match result {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        if let Some(scope) = scope {
                            self.agents.bridges.remove(&scope);
                        }
                        self.finish_agent_call(&call, Err(error));
                        return;
                    }
                };
                let Some(thread) = snapshot["thread"]["id"].as_str() else {
                    if let Some(scope) = scope {
                        self.agents.bridges.remove(&scope);
                    }
                    self.finish_agent_call(&call, Err("Native spawn returned no thread id".into()));
                    return;
                };
                // Check whether the parent call is still live BEFORE publishing
                // the child to the registry or emitting client spawn events.
                if !self.agents.pending.contains_key(&call) {
                    if let Some(scope) = scope {
                        self.agents.bridges.remove(&scope);
                    }
                    self.reject_unstarted_child(side, thread);
                    self.flush_held_agent_work();
                    return;
                }
                let actual = delegation::permissions(&snapshot).ok();
                let wt_cwd = agent.worktree.as_ref().map(|w| w.cwd());
                let valid_permissions = actual.as_ref().is_some_and(|actual| {
                    *actual == expected
                        && delegation::permissions_within(actual, &parent_expected, wt_cwd)
                });
                if !valid_permissions {
                    if let Some(scope) = scope {
                        self.agents.bridges.remove(&scope);
                    }
                    self.reject_unstarted_child(side, thread);
                    self.finish_agent_call(
                        &call,
                        Err("Native child settings differ from the expected effective permissions; no task was submitted".into()),
                    );
                    return;
                }
                agent.id = thread.to_owned();
                agent.thread = snapshot["thread"].clone();
                agent.sandbox = actual.map(|actual| actual["sandbox"].clone());
                agent.spawn_item = json!({"type":"collabAgentToolCall","id":call,"tool":"spawnAgent","status":"completed",
                    "senderThreadId":agent.parent,"receiverThreadIds":[agent.id],"prompt":self.agents.pending.get(&call).map(|p|&p.arguments["message"]),
                    "model":snapshot["model"],"reasoningEffort":snapshot["reasoningEffort"],"agentsStates":{agent.id.clone():{"status":"running","message":null}}});
                if let Some(scope) = scope {
                    self.agents.scopes.insert(scope, agent.id.clone());
                    self.agents.attached.insert(agent.id.clone());
                }
                self.threads.insert(agent.id.clone(), side);
                self.hold_open(side, &agent.id);
                if side != Side::Codex {
                    self.facade_loaded.insert(agent.id.clone());
                    self.cua_remember_thread(&agent.id, None, &snapshot);
                }
                let child = agent.id.clone();
                if let Err(error) = self.agents.registry.save(&agent) {
                    self.reject_unstarted_child(side, &child);
                    self.finish_agent_call(&call, Err(error.to_string()));
                    return;
                }
                if let Some(pending) = self.agents.pending.get_mut(&call)
                    && let CallPhase::Spawn(spawn_phase) = &mut pending.phase
                {
                    if let Some(guard) = spawn_phase.launch_guard.as_mut()
                        && !guard.rekey(&child)
                    {
                        self.reject_unstarted_child(side, &child);
                        self.finish_agent_call(
                            &call,
                            Err("Delegated child launch slot conflict".into()),
                        );
                        return;
                    }
                    // Disarm forced-cleanup ownership BEFORE submitting
                    // `turn/start`: once native execution can begin, only
                    // clean-checked removal is permitted so cancellation or
                    // disconnect can never wipe child edits.
                    if let Some(guard) = spawn_phase.worktree_guard.take() {
                        guard.commit();
                    }
                }
                if let Some(wt) = &agent.worktree {
                    self.agents
                        .shared
                        .register_worktree_consumer(&wt.path, &child);
                } else if let Some(cwd) = agent.thread["cwd"].as_str() {
                    self.agents
                        .shared
                        .register_cwd_consumer(Path::new(cwd), &child);
                }
                self.agents
                    .registry
                    .agents
                    .insert(child.clone(), agent.clone());
                self.agents.owned.insert(child.clone());
                self.start_agent_log(&child);
                self.publish_agent_update(agent, true);
                self.emit_agent_spawn(&child);
                if let Some(pending) = self.agents.pending.get_mut(&call)
                    && let CallPhase::Spawn(spawn_phase) = &mut pending.phase
                {
                    drop(spawn_phase.start_guard.take());
                }
                self.flush_held_agent_work();
                self.internal_request(
                    side,
                    "thread/name/set",
                    json!({"threadId":child,"name":self.agents.registry.agents[&child].name}),
                    Continuation::Ignore,
                );
                let pending = self.agents.pending.get_mut(&call).expect("checked live");
                pending.child = Some(child.clone());
                let params =
                    pending.child_turn(&child, pending.arguments["message"].as_str().unwrap());
                self.agent_request(
                    side,
                    "turn/start",
                    params,
                    Step::TurnStarted {
                        call,
                        child,
                        initial_spawn: true,
                    },
                );
            }
            Step::TurnStarted {
                call,
                child,
                initial_spawn,
            } => match result.and_then(|result| {
                // Native starts need an ID from the reply or an earlier turn/started.
                // Hosted providers can acknowledge a session before assigning a turn ID.
                let agent = self.agents.registry.agents.get(&child);
                let turn = result["turn"]["id"]
                    .as_str()
                    .or_else(|| agent?.turn_id.as_deref())
                    .filter(|id| !id.is_empty());
                if turn.is_none() && agent.is_none_or(|a| a.cloud.is_none()) {
                    return Err("Native turn/start did not return a turn ID".to_owned());
                }
                Ok(turn.map(str::to_owned))
            }) {
                Ok(turn) => {
                    if let Some(agent) = self.agents.registry.agents.get(&child) {
                        self.agents.mailbox.on_child_started(&agent.parent, &child);
                    }
                    if let Some(agent) = self.agents.registry.agents.get_mut(&child) {
                        if initial_spawn {
                            agent.spawn_accepted = true;
                        }
                        if let Some(turn) = turn {
                            agent.begin_turn(&turn);
                            if agent.running() {
                                agent.status = "running".into();
                                sync_spawn_item_state(agent);
                                self.agents.active.insert(child.clone(), turn);
                            }
                        }
                    }
                    if let Some(pending) = self.agents.pending.get_mut(&call) {
                        // Native turn accepted: commit RAII guards so dropping
                        // `Call` transfers ownership to the live child and
                        // retains durable cross-connection idempotency.
                        match &mut pending.phase {
                            CallPhase::Spawn(spawn_phase) => {
                                if let Some(guard) = spawn_phase.idem_guard.take() {
                                    guard.commit(child.clone());
                                }
                                if let Some(guard) = spawn_phase.launch_guard.take() {
                                    guard.commit();
                                }
                                if let Some(guard) = spawn_phase.worktree_guard.take() {
                                    guard.commit();
                                }
                            }
                            CallPhase::Followup { launch_guard, .. } => {
                                if let Some(guard) = launch_guard.take() {
                                    guard.commit();
                                }
                            }
                            _ => {}
                        }
                        if let Some(agent) = self.agents.registry.agents.get_mut(&child) {
                            agent.queued.drain(..pending.queued_count);
                        }
                        if let Some(agent) = self.agents.registry.agents.get(&child).cloned() {
                            if agent.cloud.is_some() && initial_spawn {
                                self.persist_cloud_spawn(&agent);
                            } else if let Err(error) = self.agents.registry.save(&agent) {
                                note!("Cannot persist delegation state: {error:#}");
                            }
                            self.publish_agent_update(agent, true);
                        }
                    }
                    if self.agents.pending.contains_key(&call) {
                        let state = self
                            .agents
                            .registry
                            .agents
                            .get(&child)
                            .map(|agent| self.agent_state(agent))
                            .ok_or_else(|| "Delegated agent was removed".to_owned());
                        self.finish_agent_call(&call, state);
                    } else {
                        self.interrupt_agent_native(&child);
                    }
                }
                Err(error) => {
                    if initial_spawn
                        && let Some(agent) = self.agents.registry.agents.get_mut(&child)
                        && !agent.spawn_accepted
                    {
                        // Clear unaccepted idempotency key so retries can launch
                        // fresh. Keep `agent.worktree` intact so any files
                        // written before a transport error remain visible and
                        // are subject only to clean-checked deletion.
                        agent.idempotency_key = None;
                    }
                    self.mark_agent(&child, "errored", Some(error.clone()));
                    self.finish_agent_call(&call, Err(error));
                }
            },
            Step::Read { call, child } => {
                let output = result.and_then(|result| {
                    let pending = self.agents.pending.get(&call);
                    let agent = self.agents.registry.agents.get(&child);
                    let (Some(pending), Some(agent)) = (pending, agent) else {
                        return Err("Delegated agent was removed".to_owned());
                    };
                    let log = AgentLog::from_thread(&result["thread"]);
                    Ok(self.agent_output(agent, &log, &pending.arguments))
                });
                self.finish_agent_call(&call, output);
            }
            Step::FollowupSnapshot {
                call,
                child,
                agent_side,
            } => {
                if !self.agents.pending.contains_key(&call) {
                    return;
                }
                match result {
                    Ok(snapshot) => {
                        self.remember_agent_snapshot(&snapshot);
                        self.resume_child_for_followup(call, child, agent_side);
                    }
                    Err(error) => self.finish_agent_call(&call, Err(error)),
                }
            }
            Step::Resumed { call, child, scope } => {
                if !self.agents.pending.contains_key(&call) {
                    if let Some(scope) = scope {
                        self.agents.bridges.remove(&scope);
                    }
                    return;
                }
                let snapshot = match result {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        if let Some(scope) = scope {
                            self.agents.bridges.remove(&scope);
                        }
                        if side == Side::Codex && error.contains("is closing") {
                            let retry = Instant::now() + REOPEN_RETRY;
                            self.agents.reopen.push((retry, call, child));
                            return;
                        }
                        self.finish_agent_call(&call, Err(error));
                        return;
                    }
                };
                self.hold_open(side, &child);
                let carries_on = self.agents.pending[&call].name == delegation::CARRY_ON;
                if carries_on
                    && let Some(settled) = self.settled_before_carrying_on(side, &child, &snapshot)
                {
                    if let Some(scope) = scope {
                        self.agents.bridges.remove(&scope);
                    }
                    self.finish_agent_call(&call, settled);
                    return;
                }
                let mut refreshed_limit = None;
                let parent_snapshot = self.caller_snapshot(&call).map(|snapshot| {
                    let agents = &self.agents;
                    let harness = agents.registry.agents.get(&child).map(|a| a.harness);
                    let limit = self.agent_limit(&agents.pending[&call].parent);
                    let (parent, ceiling) =
                        delegation::access_for(snapshot, limit, harness.unwrap_or(Harness::Codex));
                    refreshed_limit = ceiling;
                    parent
                });
                let worktree_cwd = self
                    .agents
                    .registry
                    .agents
                    .get(&child)
                    .and_then(|agent| agent.worktree.as_ref())
                    .map(|wt| wt.cwd());
                let matched = matches!(
                    (
                        delegation::permissions(&snapshot),
                        parent_snapshot.as_ref().map(delegation::permissions),
                    ),
                    (Ok(child_perms), Some(Ok(parent_perms)))
                        if delegation::permissions_within(&child_perms, &parent_perms, worktree_cwd)
                );
                let unconfirmed = parent_snapshot.is_none();
                if !matched {
                    if let Some(scope) = scope {
                        self.agents.bridges.remove(&scope);
                    }
                    let message = if unconfirmed {
                        "The native server has not confirmed the parent's current permissions; refresh its settings between turns before delegating"
                    } else {
                        "Native child settings differ from the parent's effective permissions; follow-up was not submitted"
                    };
                    self.finish_agent_call(&call, Err(message.into()));
                    return;
                }
                let Some(pending) = self.agents.pending.get_mut(&call) else {
                    return;
                };
                if let Some(scope) = scope {
                    self.agents.scopes.insert(scope, child.clone());
                    self.agents.attached.insert(child.clone());
                }
                if side != Side::Codex {
                    self.facade_loaded.insert(child.clone());
                }
                let Some(agent) = self.agents.registry.agents.get_mut(&child) else {
                    self.finish_agent_call(&call, Err("Delegated agent was removed".into()));
                    return;
                };
                let mut messages = agent.queued.clone();
                pending.queued_count = messages.len();
                pending.child = Some(child.clone());
                let message = pending.arguments["message"].as_str().unwrap().to_owned();
                messages.push(message.clone());
                agent.status = "starting".into();
                agent.report = None;
                if carries_on {
                    agent.stopped_at = None;
                } else {
                    agent.clear_turn();
                }
                agent.unsent = Some(message);
                if pending.snapshot.is_some() {
                    agent.limit = refreshed_limit;
                    agent.access.clone_from(&pending.snapshot);
                }
                agent.owner_pid = self.owner_pid;
                sync_spawn_item_state(agent);
                let updated = agent.clone();
                let params = pending.child_turn(&child, &messages.join("\n\n"));
                self.agents.owned.insert(child.clone());
                let _ = self.agents.registry.save(&updated);
                self.publish_agent_update(updated, true);
                self.agent_request(
                    side,
                    "turn/start",
                    params,
                    Step::TurnStarted {
                        call,
                        child,
                        initial_spawn: false,
                    },
                );
            }
            Step::Controlled { call, child } => {
                // Propagate native errors before touching the registry so a
                // concurrent thread deletion cannot panic the router.
                let reply = result.and_then(|_| {
                    self.agents
                        .registry
                        .agents
                        .get(&child)
                        .map(|agent| self.agent_state(agent))
                        .ok_or_else(|| "Delegated agent was deleted".to_owned())
                });
                self.finish_agent_call(&call, reply);
            }
            Step::Interrupted { child } => {
                if let Err(error) = result {
                    self.agents.shutting_down.remove(&child);
                    self.mark_agent(
                        &child,
                        "errored",
                        Some(format!("Native interruption failed: {error}")),
                    );
                }
            }
            Step::Recovered { child } => match result {
                Ok(snapshot) => {
                    self.hold_open(side, &child);
                    let turn = snapshot["thread"]["turns"]
                        .as_array()
                        .and_then(|turns| turns.last());
                    if let Some(turn) = turn {
                        if turn["status"] == "inProgress"
                            && snapshot["thread"]["status"]["type"] == "active"
                        {
                            if let Some(agent) = self.agents.registry.agents.get_mut(&child) {
                                match turn["id"].as_str() {
                                    Some(turn) => agent.begin_turn(turn),
                                    None => agent.clear_turn(),
                                }
                            }
                            self.interrupt_agent_native(&child);
                        } else {
                            let status = if turn["status"] == "completed" {
                                "completed"
                            } else {
                                "interrupted"
                            };
                            let mut report = turn_report(turn);
                            let asked = self
                                .agents
                                .registry
                                .agents
                                .get(&child)
                                .is_some_and(|agent| agent.status == "interrupting");
                            if status == "interrupted" && !asked {
                                report = stopped_report(&report);
                            }
                            self.mark_agent(&child, status, Some(report));
                        }
                    } else {
                        self.mark_agent(
                            &child,
                            "interrupted",
                            Some("Router stopped before a native turn was recorded".into()),
                        );
                    }
                }
                Err(error) => self.mark_agent(&child, "errored", Some(error)),
            },
            Step::WakeResumed {
                parent,
                generation,
                attempt_id,
            } => match result {
                Ok(snapshot) => {
                    self.sync_shared_agents();
                    // An older resume may reply after unsubscribe and a new
                    // client resume. Its activity snapshot is no longer valid.
                    if !self.agents.mailbox.is_wake_resuming(&parent, attempt_id) {
                        return;
                    }
                    if side != Side::Codex {
                        self.facade_loaded.insert(parent.clone());
                    }
                    self.hold_open(side, &parent);
                    if snapshot["thread"]["status"]["type"] == "active"
                        && !self.agents.active.contains_key(&parent)
                    {
                        self.agents.active_without_turn.insert(parent.clone());
                    }
                    let parent_active = self.agents.active.contains_key(&parent)
                        || self.agents.active_without_turn.contains(&parent);
                    if let Some(message) = self.agents.mailbox.prepare_resumed_wake(
                        &parent,
                        generation,
                        attempt_id,
                        parent_active,
                    ) {
                        self.submit_parent_wake(side, parent, attempt_id, &message);
                    }
                }
                Err(error) => {
                    note!("Could not resume parent {parent} for delegation wake: {error}");
                    self.agents.mailbox.on_wake_failed(
                        &parent,
                        attempt_id,
                        std::time::Instant::now(),
                    );
                }
            },
            Step::Released => {
                if let Err(error) = result {
                    note!("Could not release an agent's chat: {error}");
                }
            }
            Step::WakeSteered {
                attempt,
                request_id,
                expected_turn,
            } => {
                let accepted = result.is_ok_and(|reply| reply["turnId"] == expected_turn);
                self.agents
                    .mailbox
                    .finish_steer(&request_id, attempt, accepted);
            }
            Step::WakeStarted {
                parent,
                attempt_id,
                reports,
            } => {
                if let Ok(reply) = &result
                    && let Some(turn_id) = reply["turn"]["id"].as_str().filter(|id| !id.is_empty())
                {
                    self.agents
                        .mailbox
                        .on_wake_accepted(&parent, attempt_id, Some(turn_id.into()));
                    self.sync_shared_agents();
                    for (child, turn) in reports {
                        self.report_delivered(&parent, &child, turn.as_deref());
                    }
                } else {
                    if let Err(error) = result {
                        note!("Could not start delegation wake turn on parent {parent}: {error}");
                    }
                    self.agents.mailbox.on_wake_failed(
                        &parent,
                        attempt_id,
                        std::time::Instant::now(),
                    );
                }
                if !self.serves_external && !self.agents.opened_parents.contains(&parent) {
                    self.release_parent_wakes(&parent);
                }
            }
        }
    }

    pub(super) fn agent_worktree_created(
        &mut self,
        call: String,
        result: Result<AbandonedWorktreeGuard, String>,
    ) {
        let Some(pending) = self.agents.pending.get_mut(&call) else {
            return;
        };
        let CallPhase::Spawn(spawn_phase) = &mut pending.phase else {
            return;
        };
        let Some(spawn) = spawn_phase.pending_worktree.take() else {
            return;
        };
        match result {
            Ok(guard) => {
                spawn_phase.worktree_guard = Some(guard);
                self.launch_child_thread(call, spawn);
            }
            Err(error) => self.finish_agent_call(&call, Err(error)),
        }
    }

    fn launch_child_thread(&mut self, call: String, mut spawn: PendingWorktreeSpawn) {
        let Some(pending) = self.agents.pending.get(&call) else {
            return;
        };
        let worktree = match &pending.phase {
            CallPhase::Spawn(spawn_phase) => spawn_phase
                .worktree_guard
                .as_ref()
                .and_then(AbandonedWorktreeGuard::record)
                .cloned(),
            _ => None,
        };
        let spawn_options = SpawnOptions {
            effort: pending.arguments["effort"].as_str(),
            sandbox: pending.arguments["sandbox"].as_str(),
            approval_policy: pending.arguments["approval_policy"].as_str(),
            cwd_override: worktree.as_ref().map(|wt| wt.cwd()),
        };
        let mut params = match delegation::child_params_with_options(
            &spawn.snapshot,
            spawn.harness,
            &spawn.native_model,
            &spawn_options,
        ) {
            Ok(params) => params,
            Err(error) => {
                self.finish_agent_call(&call, Err(error.to_string()));
                return;
            }
        };
        if pending.parent.starts_with(delegation::EXTERNAL_PREFIX) {
            // No chat list can show this agent under a parent, so list it.
            params["threadSource"] = json!("user");
        }
        if let Some(acp) = self.acp_backend(spawn.target) {
            params["modelProvider"] = json!(acp.agent.provider_id);
            let inherited = self
                .delegated_parent(&pending.parent)
                .and_then(|parent| self.agents.registry.access(parent));
            let root = spawn.snapshot["remoteRoot"]
                .as_str()
                .or_else(|| inherited.and_then(|access| access["remoteRoot"].as_str()));
            if let Some(root) = root {
                let Some(wt) = worktree
                    .as_ref()
                    .or_else(|| self.assigned_worktree(&pending.parent))
                else {
                    self.finish_agent_call(&call, Err("Missing inherited remote worktree".into()));
                    return;
                };
                let project = Path::new(root);
                let boundary = if project.starts_with(&wt.repo_root) {
                    &wt.repo_root
                } else {
                    project
                };
                params["remoteCheckout"] =
                    json!({"root":boundary,"path":wt.path,"git":wt.git_common_dir});
                if let Some(limit) = &mut spawn.limit
                    && limit["type"] == "workspaceWrite"
                {
                    limit["writableRoots"] = json!([wt.cwd()]);
                }
            }
        }
        let expected = match delegation::expected_child_permissions(&spawn.snapshot, &spawn_options)
        {
            Ok(expected) => expected,
            Err(error) => {
                self.finish_agent_call(&call, Err(error.to_string()));
                return;
            }
        };
        let parent_expected = match delegation::permissions(&spawn.snapshot) {
            Ok(parent_expected) => parent_expected,
            Err(error) => {
                self.finish_agent_call(&call, Err(error.to_string()));
                return;
            }
        };
        let agent = Agent {
            cloud: None,
            id: String::new(),
            parent: pending.parent.clone(),
            root: self.agents.registry.root(&pending.parent).to_owned(),
            harness: spawn.harness,
            name: spawn.agent_name,
            depth: self
                .agents
                .registry
                .agents
                .get(&pending.parent)
                .map_or(1, |agent| agent.depth + 1),
            thread: json!({}),
            turn_id: None,
            status: "starting".into(),
            report: None,
            queued: vec![],
            spawn_parent_turn: pending.parent_turn.clone(),
            spawn_item: json!({}),
            owner_pid: self.owner_pid,
            archived: false,
            notify_parent: spawn.notify_parent,
            parent_wake: Default::default(),
            idempotency_key: spawn.idempotency_key,
            spawn_accepted: false,
            worktree,
            refusals: vec![],
            started_at: None,
            finished_at: None,
            limit: spawn.limit,
            sandbox: None,
            stopped_at: None,
            start_generation: 0,
            earlier_turns: vec![],
            unsent: pending.arguments["message"].as_str().map(str::to_owned),
            access: pending.snapshot.clone(),
        };
        if pending.arguments["execution"] == "cloud" {
            self.launch_cloud(call, agent, spawn.snapshot);
            return;
        }
        let mut message = json!({"method":"thread/start","params":params});
        let scope = match self.prepare_agent_tools(spawn.target, &mut message) {
            Ok(scope) => scope,
            Err(error) => {
                self.finish_agent_call(&call, Err(error.to_string()));
                return;
            }
        };
        self.prepare_cua_tools(spawn.target, &mut message);
        let start_guard = self
            .agents
            .shared
            .begin_agent_start(spawn.target.pacing_harness());
        if let Some(pending) = self.agents.pending.get_mut(&call)
            && let CallPhase::Spawn(spawn_phase) = &mut pending.phase
        {
            spawn_phase.start_guard = Some(start_guard);
        }
        self.agent_request(
            spawn.target,
            "thread/start",
            message["params"].clone(),
            Step::Started {
                call,
                agent: Box::new(agent),
                scope,
                expected,
                parent_expected,
            },
        );
    }

    fn finish_capabilities(
        &mut self,
        call: &str,
        collected: Vec<(Harness, Side, Value)>,
        errors: Vec<Value>,
    ) {
        let Some(pending) = self.agents.pending.get(call) else {
            return;
        };
        let query = pending.arguments["query"]
            .as_str()
            .map(str::to_ascii_lowercase);
        let pool = self.current_pool_pressure();
        let root = self.agents.registry.root(&pending.parent);
        let mut by_harness: BTreeMap<PacingHarness, Vec<Value>> = BTreeMap::new();
        for (harness, queried_side, catalog) in collected {
            let acp = self.acp_backend(queried_side);
            let models = catalog["data"].as_array().cloned().unwrap_or_default();
            let entry = by_harness.entry(harness.into()).or_default();
            for model in models {
                if queried_side != Side::Codex && !self.selectable_model(queried_side, &model) {
                    continue;
                }
                let raw_id = model["id"]
                    .as_str()
                    .or_else(|| model["model"].as_str())
                    .unwrap_or("")
                    .to_owned();
                if raw_id.is_empty() {
                    continue;
                }
                // Match Desktop's exact qualified ACP model format so callers
                // can pass advertised IDs straight into `spawn_agent`.
                let id = if let Some(acp) = acp
                    && acp.uses_qualified_models()
                {
                    format!("acp:{}/{raw_id}", acp.agent.provider_id)
                } else {
                    raw_id
                };
                let display_name = model["displayName"].as_str().unwrap_or(&id).to_owned();
                let provider = acp
                    .map(|agent| agent.agent.provider_id.clone())
                    .or_else(|| model["provider"].as_str().map(str::to_owned))
                    .unwrap_or_else(|| match harness {
                        Harness::Codex => self.codex_provider.clone(),
                        Harness::Claude => CLAUDE_PROVIDER.into(),
                        Harness::Acp => "acp".into(),
                    });
                if let Some(q) = &query
                    && !id.to_ascii_lowercase().contains(q)
                    && !display_name.to_ascii_lowercase().contains(q)
                    && !provider.to_ascii_lowercase().contains(q)
                {
                    continue;
                }
                // Filter out `"none"` which `spawn_agent` rejects; expose only
                // valid selectable reasoning efforts.
                let efforts: Vec<String> = model["supportedReasoningEfforts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|e| e["reasoningEffort"].as_str())
                    .filter(|e| *e != "none")
                    .map(str::to_owned)
                    .collect();
                let default_effort = model["defaultReasoningEffort"]
                    .as_str()
                    .filter(|e| *e != "none");
                entry.push(json!({
                    "id": id,
                    "display_name": display_name,
                    "provider": provider,
                    "reasoning_efforts": efforts,
                    "default_effort": default_effort,
                }));
            }
        }
        let mut harnesses = Vec::new();
        for (pacing_harness, name, sandboxes, approvals) in [
            (
                PacingHarness::Codex,
                "codex",
                json!(["read-only", "workspace-write", "danger-full-access"]),
                json!(["on-request", "never"]),
            ),
            (
                PacingHarness::Claude,
                "claude",
                json!(["workspace-write", "danger-full-access"]),
                json!(["on-request", "never"]),
            ),
            (
                PacingHarness::Acp,
                "acp",
                json!(["danger-full-access"]),
                json!(["on-request", "never"]),
            ),
        ] {
            let Some(models) = by_harness.remove(&pacing_harness) else {
                continue;
            };
            let (available, pacing) = self
                .agents
                .shared
                .pacing_status(pacing_harness, root, &pool);
            let cloud_target = match pacing_harness {
                PacingHarness::Codex => self.cloud_target(Harness::Codex).ok(),
                PacingHarness::Claude => self.cloud_target(Harness::Claude).ok(),
                PacingHarness::Acp => None,
            }
            .filter(|_| {
                !self.serves_external
                    || pending
                        .snapshot
                        .as_ref()
                        .is_some_and(|s| s["sandbox"]["type"] != "readOnly")
            })
            .map(|(_, _, target)| {
                if self.serves_external {
                    "selected project".into()
                } else {
                    target.unwrap_or_else(|| "current project".into())
                }
            });
            harnesses.push(json!({
                "harness": name,
                "available": available,
                "supported_sandboxes": sandboxes,
                "supported_approval_policies": approvals,
                "cloud_target": cloud_target,
                "supports_worktree": true,
                "supports_notify_parent": true,
                "pacing": pacing,
                "models": models,
            }));
        }
        let limit = self
            .agents
            .pending
            .get(call)
            .and_then(|pending| self.agent_limit(&pending.parent));
        let caller_ceiling = self.caller_snapshot(call).map(|snap| {
            let (snap, _) = delegation::access_for(snap, limit, Harness::Codex);
            let sandbox = match snap["sandbox"]["type"].as_str() {
                Some("readOnly") => json!("read-only"),
                Some("workspaceWrite") => json!("workspace-write"),
                Some("dangerFullAccess") => json!("danger-full-access"),
                other => json!(other),
            };
            let mut ceiling = json!({
                "sandbox": sandbox,
                "approval_policy": snap["approvalPolicy"],
            });
            if snap[delegation::ACP_FULL_ACCESS] == true {
                ceiling["acp_sandbox"] = json!("danger-full-access");
            }
            ceiling
        });
        // Surface any self-hosted local provider (e.g. MLX) models explicitly
        // as non-delegatable picker models so discovery matches the UI cleanly.
        let non_delegatable_local_models: Vec<Value> = self
            .local_provider
            .as_ref()
            .map(|lp| {
                lp.config
                    .models
                    .iter()
                    .filter(|m| self.local_provider_model(&m.id))
                    .map(|m| {
                        json!({
                            "id": m.id,
                            "provider": crate::local_provider::PROVIDER,
                            "delegatable": false,
                            "reason": "Self-hosted local provider models are available in top-level chats only"
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let mut payload = json!({
            "caller_ceiling": caller_ceiling,
            "harnesses": harnesses,
        });
        if !non_delegatable_local_models.is_empty() {
            payload["non_delegatable_local_models"] = json!(non_delegatable_local_models);
        }
        if !errors.is_empty() {
            payload["provider_errors"] = json!(errors);
        }
        self.finish_agent_call(call, Ok(payload));
    }

    fn emit_agent_spawn(&mut self, id: &str) {
        self.agents.emitted_spawn_started.insert(id.to_owned());
        let agent = &self.agents.registry.agents[id];
        let mut thread = agent.thread.clone();
        agent.decorate(&mut thread);
        self.send_client(json!({"method":"thread/started","params":{"thread":thread}}));
        self.send_client(json!({"method":"item/started","params":{"threadId":agent.parent,"turnId":agent.spawn_parent_turn,
            "item":agent.spawn_item,"startedAtMs":crate::protocol::now_ms()}}));
        self.send_client(json!({"method":"item/completed","params":{"threadId":agent.parent,"turnId":agent.spawn_parent_turn,
            "item":agent.spawn_item,"completedAtMs":crate::protocol::now_ms()}}));
    }

    fn publish_agent_update(&mut self, agent: Agent, claim_ownership: bool) {
        let id = agent.id.clone();
        // A recovered task can finish in a different window from its parent.
        // Only assign the report on completion. Metadata updates from a peer
        // must preserve a claim already held by the delivering window.
        let owner = claim_ownership.then(|| {
            if agent.parent_wake == ParentWake::Pending
                && !self.agents.opened_parents.contains(&agent.parent)
            {
                0
            } else {
                self.agents.connection_id
            }
        });
        if let Some(revision) = self.agents.shared.publish_agent(agent, owner) {
            self.agents.seen_revisions.insert(id, revision);
        }
    }

    fn reject_unstarted_child(&mut self, side: Side, thread: &str) {
        self.agents
            .shared
            .record_rejected_agent_thread(thread.to_owned());
        // Clean up the empty native thread so a rejected child cannot reappear
        // in top-level listings, search results, or after a restart.
        self.internal_request(
            side,
            "thread/delete",
            json!({"threadId": thread}),
            Continuation::Ignore,
        );
    }

    fn start_agent_log(&mut self, child: &str) {
        if self.agents.logs.len() >= MAX_LOGS
            && let Some(idle) = self
                .agents
                .logs
                .keys()
                .find(|id| {
                    !self
                        .agents
                        .registry
                        .agents
                        .get(*id)
                        .is_some_and(Agent::running)
                })
                .cloned()
        {
            self.agents.logs.remove(&idle);
        }
        let log = if self
            .agents
            .registry
            .agents
            .get(child)
            .is_some_and(|a| a.cloud.is_some())
        {
            AgentLog::activity_only()
        } else {
            AgentLog::watched()
        };
        self.agents.logs.insert(child.to_owned(), log);
    }

    fn mark_agent(&mut self, id: &str, status: &str, report: Option<String>) {
        let Some(agent) = self.agents.registry.agents.get_mut(id) else {
            return;
        };
        agent.status = status.into();
        agent.report = report;
        agent.check_acp_report();
        agent.note_finished();
        if !agent.running() {
            agent.thread["status"] = json!({"type":"idle"});
            if !agent.serves_external() && agent.parent_wake == ParentWake::None {
                agent.parent_wake = if self.agents.mailbox.is_child_suppressed(&agent.parent, id) {
                    ParentWake::Cancelled
                } else {
                    ParentWake::Pending
                };
            }
        }
        sync_spawn_item_state(agent);
        let snapshot = agent.clone();
        if let Err(error) = self.agents.registry.save(&snapshot) {
            note!("Cannot persist delegation state: {error:#}");
        }
        self.publish_agent_update(
            snapshot.clone(),
            snapshot.parent_wake == ParentWake::Pending,
        );
        if !snapshot.running() {
            self.agents.cloud_tasks.remove(id);
            self.agents.shared.release_launch(&snapshot.id);
            self.agents.in_flight_followups.remove(&snapshot.id);
            // Clear pending requests BEFORE constructing terminal waiter states
            // so terminal `wait_agent` replies never carry stale pending requests.
            self.agents.mailbox.clear_thread_requests(&snapshot.id);
            let now = std::time::Instant::now();
            let waits: Vec<(String, String)> = self
                .agents
                .pending
                .iter()
                .filter(|(_, call)| call.name == "wait_agent" && call.arguments["agent_id"] == id)
                .map(|(call_id, call)| (call_id.clone(), call.parent.clone()))
                .collect();
            let has_parent_waiter = waits.iter().any(|(_, caller)| caller == &snapshot.parent);
            let parent_active = self.agents.active.contains_key(&snapshot.parent)
                || self.agents.active_without_turn.contains(&snapshot.parent);
            let state = self.agent_state(&snapshot);
            for (wait, _) in waits {
                self.finish_agent_call(&wait, Ok(state.clone()));
            }
            let dispatch = self.agents.mailbox.on_child_terminal(
                ChildSummary {
                    id: &snapshot.id,
                    parent: &snapshot.parent,
                    name: &snapshot.name,
                    status: &snapshot.status,
                    turn_id: snapshot.turn_id.as_deref(),
                    notify_parent: snapshot.wakes_parent()
                        && (snapshot.serves_external()
                            || self.agents.opened_parents.contains(&snapshot.parent))
                        && matches!(snapshot.parent_wake, ParentWake::None | ParentWake::Pending),
                },
                parent_active,
                has_parent_waiter,
                now,
            );
            if has_parent_waiter {
                self.report_delivered(&snapshot.parent, id, snapshot.turn_id.as_deref());
            }
            self.dispatch_wake(dispatch);
        }
    }

    pub(super) fn agent_notification(&mut self, _side: Side, message: &Value) {
        let p = &message["params"];
        let thread = p["threadId"].as_str().or(p["thread"]["id"].as_str());
        let Some(thread) = thread else {
            return;
        };
        if message["method"] == "thread/started"
            && !self.agents.registry.agents.contains_key(thread)
        {
            let started = &p["thread"];
            let parent = started["parentThreadId"].as_str().or_else(|| {
                started["source"]["subAgent"]["thread_spawn"]["parent_thread_id"].as_str()
            });
            if let Some(parent) = parent {
                self.agents
                    .native_parents
                    .insert(thread.to_owned(), parent.to_owned());
            }
        }
        if let Some(log) = self.agents.logs.get_mut(thread)
            && let Some(method) = message["method"].as_str()
        {
            log.observe(method, p);
        }
        match message["method"].as_str() {
            Some("thread/settings/updated") => {
                let settings = &p["threadSettings"];
                // Only a complete native report can confirm effective permissions.
                // A missing/malformed report must not revive a stale snapshot.
                if !settings["cwd"].is_string()
                    || settings["approvalPolicy"].is_null()
                    || !settings["approvalsReviewer"].is_string()
                    || !settings["sandboxPolicy"].is_object()
                {
                    return;
                }
                if let Some(snapshot) = self.agents.snapshots.get_mut(thread) {
                    for field in [
                        "cwd",
                        "approvalPolicy",
                        "approvalsReviewer",
                        "disabledPluginIds",
                        "activePermissionProfile",
                    ] {
                        if let Some(value) = settings.get(field) {
                            snapshot[field] = value.clone();
                        }
                    }
                    if let Some(policy) = settings.get("sandboxPolicy") {
                        snapshot["sandbox"] = policy.clone();
                    }
                    self.agents.stale_snapshots.remove(thread);
                }
            }
            Some("turn/started") => {
                if let Some(turn) = p["turn"]["id"].as_str() {
                    self.agents.active_without_turn.remove(thread);
                    self.agents.mailbox.on_thread_turn_started(thread, turn);
                    if self
                        .agents
                        .active
                        .get(thread)
                        .is_none_or(|active| active != turn)
                    {
                        self.agents.listed.remove(thread);
                    }
                    self.agents.active.insert(thread.into(), turn.into());
                    match p["turn"]["rootTurnId"].as_str() {
                        Some(root) => self.agents.roots.insert(thread.into(), root.into()),
                        None => self.agents.roots.remove(thread),
                    };
                    let (ready, waiting) = std::mem::take(&mut self.agents.early)
                        .into_iter()
                        .partition(|call| call.parent == thread);
                    self.agents.early = waiting;
                    for call in ready {
                        self.agent_call(
                            call.side,
                            call.parent,
                            call.name,
                            call.arguments,
                            call.reply,
                        );
                    }
                    if self.agents.owned.contains(thread) {
                        if let Some(agent) = self.agents.registry.agents.get_mut(thread) {
                            agent.begin_turn(turn);
                            agent.status = "running".into();
                            agent.spawn_accepted = true;
                            sync_spawn_item_state(agent);
                        }
                        if let Some(agent) = self.agents.registry.agents.get(thread).cloned() {
                            let _ = self.agents.registry.save(&agent);
                            self.publish_agent_update(agent, false);
                        }
                    }
                }
            }
            Some("turn/completed") => {
                let turn_id = p["turn"]["id"].as_str();
                if let Some(Some(previous)) = self.agents.in_flight_followups.get(thread)
                    && turn_id == Some(previous.as_str())
                {
                    return;
                }
                self.agents.shutting_down.remove(thread);
                let cut_off = self.agents.cut_off.remove(thread);
                let turn_status = p["turn"]["status"].as_str().unwrap_or("errored");
                let active_matches = match (self.agents.active.get(thread), turn_id) {
                    (Some(active_turn), Some(completed_id)) => active_turn == completed_id,
                    (None, _) => true,
                    (Some(_), None) => true,
                };
                if active_matches && self.agents.active.contains_key(thread) {
                    self.agents.active.remove(thread);
                    self.agents.remote_turns.remove(thread);
                    self.agents.roots.remove(thread);
                }
                // Work that was set aside is not over, unless it finished in
                // the same moment.
                let set_aside = self
                    .agents
                    .registry
                    .agents
                    .get_mut(thread)
                    .filter(|agent| agent.stopped_at.is_some())
                    .is_some_and(|agent| {
                        let last = agent.earlier_turns.last().map(String::as_str);
                        if turn_status != "completed" || turn_id.is_none() || last != turn_id {
                            return true;
                        }
                        agent.turn_id = agent.earlier_turns.pop();
                        false
                    });
                if !set_aside
                    && self.agents.owned.contains(thread)
                    && let Some(agent) = self.agents.registry.agents.get_mut(thread)
                {
                    let agent_turn_matches = match (agent.turn_id.as_deref(), turn_id) {
                        (Some(current), Some(completed_id)) => current == completed_id,
                        _ => true,
                    };
                    if agent_turn_matches {
                        let status = match p["turn"]["status"].as_str() {
                            Some("completed") => "completed",
                            Some("interrupted") => "interrupted",
                            _ => "errored",
                        };
                        let report = if status == "errored" {
                            p["turn"]["error"]["message"].as_str().map(str::to_owned)
                        } else {
                            let text = if let Some(run) = &mut agent.cloud {
                                let (text, metadata) = cloud_report(&p["turn"], agent.harness);
                                run.report_metadata = metadata;
                                text
                            } else {
                                turn_report(&p["turn"])
                            };
                            Some(if status == "interrupted" && cut_off {
                                stopped_report(&text)
                            } else {
                                text
                            })
                        };
                        self.mark_agent(thread, status, report);
                    }
                }
                // Gate parent-turn cleanup and wake flushing on matching active
                // turn ID so a stale late completion cannot cancel a newer turn.
                if active_matches {
                    self.agents.active_without_turn.remove(thread);
                    if turn_status == "interrupted" && !self.agents.stopping {
                        self.cancel_child_wakes(thread);
                    }
                    self.cancel_parent_calls(thread);
                    let dispatch = self.agents.mailbox.on_parent_turn_completed(
                        thread,
                        turn_id,
                        turn_status,
                        std::time::Instant::now(),
                    );
                    self.dispatch_wake(dispatch);
                }
            }
            Some("thread/started") => {
                if self.agents.owned.contains(thread)
                    && let Some(agent) = self.agents.registry.agents.get_mut(thread)
                {
                    agent.thread = p["thread"].clone();
                    let snapshot = agent.clone();
                    self.publish_agent_update(snapshot, false);
                }
            }
            Some("thread/status/changed") => {
                // A resume with excludeTurns can be followed by only a status
                // change. Never let it clear a known, potentially newer turn.
                if p["status"]["type"] == "idle" {
                    self.agents.active_without_turn.remove(thread);
                } else if p["status"]["type"] == "active"
                    && self.agents.opened_parents.contains(thread)
                    && !self.agents.active.contains_key(thread)
                {
                    self.agents.active_without_turn.insert(thread.into());
                }
                if self.agents.owned.contains(thread)
                    && let Some(agent) = self.agents.registry.agents.get_mut(thread)
                {
                    agent.thread["status"] = p["status"].clone();
                    let snapshot = agent.clone();
                    self.publish_agent_update(snapshot, false);
                }
            }
            Some(method @ ("thread/archived" | "thread/unarchived")) => {
                if let Some(agent) = self.agents.registry.agents.get_mut(thread) {
                    agent.archived = method == "thread/archived";
                }
                if let Some(agent) = self.agents.registry.agents.get(thread).cloned() {
                    let _ = self.agents.registry.save(&agent);
                    self.publish_agent_update(agent, false);
                }
            }
            _ => {}
        }
    }

    pub(super) fn has_known_agents(&self) -> bool {
        !self.agents.registry.agents.is_empty()
            || self.agents.shared.has_agents()
            || self.agents.shared.has_any_in_flight_agent_start()
    }

    fn apply_shared_agents_snapshot(
        &mut self,
        snapshot_version: u64,
        agents: Vec<SharedAgentEntry>,
        removed: &HashSet<String>,
    ) {
        for id in removed {
            if self.agents.registry.agents.remove(id).is_some() {
                self.agents.mailbox.on_thread_removed(id);
            }
            self.agents.owned.remove(id);
            self.agents.emitted_spawn_started.remove(id);
            self.agents.seen_revisions.remove(id);
        }
        for entry in agents {
            let id = entry.agent.id.clone();
            if entry.owner_connection_id != 0
                && entry.owner_connection_id != self.agents.connection_id
            {
                self.agents.owned.remove(&id);
            }
            let seen = self.agents.seen_revisions.get(&id).copied().unwrap_or(0);
            if entry.revision > seen || !self.agents.registry.agents.contains_key(&id) {
                if let Some(previous) = self.agents.registry.agents.get(&id)
                    && previous.parent_wake == ParentWake::Pending
                    && (entry.agent.parent_wake != ParentWake::Pending
                        || entry.agent.turn_id != previous.turn_id)
                {
                    self.agents.mailbox.on_report_delivered(
                        &previous.parent,
                        &previous.parent,
                        &id,
                        previous.turn_id.as_deref(),
                    );
                }
                if entry.owner_connection_id == 0
                    && self.agents.opened_parents.contains(&entry.agent.parent)
                {
                    restore_report(
                        &self.agents.shared,
                        self.agents.connection_id,
                        &mut self.agents.mailbox,
                        &entry.agent,
                    );
                }
                if let Some(side) = self.recorded_agent_side(&entry.agent) {
                    self.threads.entry(id.clone()).or_insert(side);
                }
                self.agents
                    .seen_revisions
                    .insert(id.clone(), entry.revision);
                self.agents.registry.agents.insert(id, entry.agent);
            }
        }
        self.agents.seen_shared_agents_version = snapshot_version;
    }

    /// Sync delegated agent additions, updates, and deletions published by
    /// other hosted router connections (e.g. iOS Remote Control or another
    /// Desktop window) into this router's in-memory registry.
    pub(super) fn sync_shared_agents(&mut self) {
        let version = self.agents.shared.agents_version();
        if version == self.agents.seen_shared_agents_version {
            return;
        }
        let (snapshot_version, agents, removed) = self.agents.shared.snapshot_agents();
        self.apply_shared_agents_snapshot(snapshot_version, agents, &removed);
    }

    /// Hold raw `thread/started` (and any follow-up events for a held thread)
    /// while a delegated `thread/start` is in flight on `side`'s harness, and
    /// drop rejected or already-emitted spawn `thread/started` notifications.
    pub(super) fn hold_or_suppress_agent_notification(
        &mut self,
        side: Side,
        method: &str,
        message: &Value,
    ) -> bool {
        self.sync_shared_agents();
        let ids = thread_ids(message);
        let (rejected, in_flight) = self
            .agents
            .shared
            .check_notification_gate(side.pacing_harness(), &ids);
        if rejected {
            return true;
        }
        if method == "thread/started"
            && let Some(id) = message["params"]["thread"]["id"].as_str()
        {
            if self.agents.emitted_spawn_started.contains(id) {
                if self.agents.owned.contains(id)
                    && let Some(agent) = self.agents.registry.agents.get_mut(id)
                {
                    agent.thread = message["params"]["thread"].clone();
                    let snapshot = agent.clone();
                    self.publish_agent_update(snapshot, false);
                }
                return true;
            }
            // Exempt threads already confirmed as normal client threads (e.g.
            // when a user's `thread/start` response arrived before `thread/started`).
            let confirmed_user_thread =
                self.threads.contains_key(id) && !self.agents.registry.agents.contains_key(id);
            if !confirmed_user_thread
                && !self.agents.registry.agents.contains_key(id)
                && in_flight
                && self.agents.held_notifications.len() < MAX_HELD_NOTIFICATIONS
            {
                self.agents.held_notifications.push((side, message.clone()));
                return true;
            }
        } else if !self.agents.held_notifications.is_empty()
            && self.agents.held_notifications.len() < MAX_HELD_NOTIFICATIONS
            && ids.iter().any(|id| {
                self.agents
                    .held_notifications
                    .iter()
                    .any(|(held_side, held_msg)| {
                        *held_side == side && thread_ids(held_msg).contains(id)
                    })
            })
        {
            self.agents.held_notifications.push((side, message.clone()));
            return true;
        }
        false
    }

    /// Defer `thread/list`, `thread/search`, and `thread/search/stream`
    /// requests while any delegated `thread/start` is in flight so listings
    /// and streaming search partials never expose an unregistered child.
    pub(super) fn hold_agent_query(&mut self, message: &Value) -> bool {
        if self.agents.shared.has_any_in_flight_agent_start()
            && self.agents.held_queries.len() < MAX_HELD_QUERIES
        {
            self.agents.held_queries.push(message.clone());
            return true;
        }
        false
    }

    pub(super) fn flush_held_agent_work(&mut self) {
        self.flush_held_agent_notifications();
        self.flush_held_agent_queries();
    }

    fn flush_held_agent_queries(&mut self) {
        if self.agents.held_queries.is_empty() || self.agents.shared.has_any_in_flight_agent_start()
        {
            return;
        }
        self.sync_shared_agents();
        let queries = std::mem::take(&mut self.agents.held_queries);
        for query in queries {
            self.dispatch(query);
        }
    }

    /// Release held notifications whose harness no longer has an in-flight
    /// delegated `thread/start` (or whose thread ID is now resolved), using a
    /// single consistent shared snapshot and strict per-thread FIFO ordering.
    pub(super) fn flush_held_agent_notifications(&mut self) {
        if self.agents.held_notifications.is_empty() {
            return;
        }
        let snapshot = self.agents.shared.notification_snapshot();
        if snapshot.version != self.agents.seen_shared_agents_version {
            self.apply_shared_agents_snapshot(
                snapshot.version,
                snapshot.agents,
                &snapshot.removed_agents,
            );
        }
        let pending = std::mem::take(&mut self.agents.held_notifications);
        let mut ready = Vec::new();
        let mut keep = Vec::new();
        let mut kept_threads: HashSet<(Side, String)> = HashSet::new();
        for (side, message) in pending {
            let ids = thread_ids(&message);
            let already_kept = ids
                .iter()
                .any(|id| kept_threads.contains(&(side, id.clone())));
            let resolved = ids.iter().any(|id| {
                self.agents.registry.agents.contains_key(id)
                    || snapshot.rejected_threads.contains(id)
            });
            let must_keep = already_kept
                || (!resolved
                    && snapshot
                        .active_start_harnesses
                        .contains(&side.pacing_harness()));
            if must_keep {
                for id in ids {
                    kept_threads.insert((side, id));
                }
                keep.push((side, message));
            } else {
                ready.push((side, message));
            }
        }
        self.agents.held_notifications = keep;
        for (side, message) in ready {
            self.deliver_released_agent_notification(side, message, &snapshot.rejected_threads);
        }
    }

    /// Immediately release held notifications belonging to a client's own
    /// `thread/start` once its RPC response confirms the thread ID.
    pub(super) fn flush_held_agent_notifications_for_thread(
        &mut self,
        side: Side,
        thread_id: &str,
    ) {
        if self.agents.held_notifications.is_empty() {
            return;
        }
        let snapshot = self.agents.shared.notification_snapshot();
        let pending = std::mem::take(&mut self.agents.held_notifications);
        let mut ready = Vec::new();
        let mut keep = Vec::new();
        for (held_side, message) in pending {
            if held_side == side && thread_ids(&message).iter().any(|id| id == thread_id) {
                ready.push((held_side, message));
            } else {
                keep.push((held_side, message));
            }
        }
        self.agents.held_notifications = keep;
        for (held_side, message) in ready {
            self.deliver_released_agent_notification(
                held_side,
                message,
                &snapshot.rejected_threads,
            );
        }
    }

    fn deliver_released_agent_notification(
        &mut self,
        side: Side,
        message: Value,
        rejected_threads: &HashSet<String>,
    ) {
        let Some(method) = message["method"].as_str().map(str::to_owned) else {
            return;
        };
        let ids = thread_ids(&message);
        if ids.iter().any(|id| rejected_threads.contains(id)) {
            return;
        }
        if method == "thread/started"
            && let Some(id) = message["params"]["thread"]["id"].as_str()
            && self.agents.emitted_spawn_started.contains(id)
        {
            if self.agents.owned.contains(id)
                && let Some(agent) = self.agents.registry.agents.get_mut(id)
            {
                agent.thread = message["params"]["thread"].clone();
                let snapshot = agent.clone();
                self.publish_agent_update(snapshot, false);
            }
            return;
        }
        self.deliver_backend_notification(side, method, message);
    }

    pub(super) fn decorate_agent_message(&mut self, message: &mut Value) {
        self.sync_shared_agents();
        if let Some(turn) = message.pointer_mut("/params/turn") {
            self.decorate_agent_turn(turn);
        }
        if let Some(thread) = message.pointer_mut("/params/thread") {
            self.agents.registry.decorate(thread);
        }
        if let Some(thread) = message.pointer_mut("/result/thread") {
            self.agents.registry.decorate(thread);
            if let Some(turns) = thread["turns"].as_array_mut() {
                for turn in turns {
                    self.decorate_agent_turn(turn);
                }
            }
        }
    }

    fn enrich_subagent_activity(&self, activity: &mut Value) {
        if let Some(child_id) = activity["agentThreadId"].as_str()
            && let Some(agent) = self.agents.registry.agents.get(child_id)
        {
            if activity["model"].is_null() {
                let model = agent
                    .thread
                    .get("model")
                    .filter(|v| v.is_string())
                    .or_else(|| agent.spawn_item.get("model").filter(|v| v.is_string()));
                if let Some(model) = model {
                    activity["model"] = model.clone();
                }
            }
            if activity["reasoningEffort"].is_null() {
                let effort = agent
                    .thread
                    .get("reasoningEffort")
                    .filter(|v| v.is_string())
                    .or_else(|| {
                        agent
                            .spawn_item
                            .get("reasoningEffort")
                            .filter(|v| v.is_string())
                    });
                if let Some(effort) = effort {
                    activity["reasoningEffort"] = effort.clone();
                }
            }
        }
    }

    fn build_collab_item(
        &self,
        call_id: &str,
        tool: &str,
        call: &Call,
        status: &str,
        include_states: bool,
    ) -> Value {
        let mut receiver_ids: Vec<String> = Vec::new();
        let mut states = serde_json::Map::new();
        let mut model = Value::Null;
        let mut effort = Value::Null;
        if tool == "listAgents" {
            let root = self.agents.registry.root(&call.parent).to_owned();
            for agent in self
                .agents
                .registry
                .agents
                .values()
                .filter(|agent| agent.root == root)
            {
                receiver_ids.push(agent.id.clone());
                if include_states {
                    states.insert(
                        agent.id.clone(),
                        json!({
                            "status": collab_agent_status(&agent.status),
                            "message": agent.report,
                        }),
                    );
                }
            }
        } else if let Some(target_id) = call.arguments["agent_id"]
            .as_str()
            .filter(|id| !id.is_empty())
        {
            if let Ok(agent) = self.agents.registry.target(&call.parent, target_id) {
                receiver_ids.push(target_id.to_owned());
                model = agent
                    .thread
                    .get("model")
                    .filter(|v| v.is_string())
                    .cloned()
                    .or_else(|| agent.spawn_item.get("model").cloned())
                    .unwrap_or(Value::Null);
                effort = agent
                    .thread
                    .get("reasoningEffort")
                    .filter(|v| v.is_string())
                    .cloned()
                    .or_else(|| agent.spawn_item.get("reasoningEffort").cloned())
                    .unwrap_or(Value::Null);
                if include_states {
                    states.insert(
                        target_id.to_owned(),
                        json!({
                            "status": collab_agent_status(&agent.status),
                            "message": agent.report,
                        }),
                    );
                }
            } else if include_states {
                states.insert(
                    target_id.to_owned(),
                    json!({"status": "notFound", "message": null}),
                );
            }
        }
        let prompt = call.arguments["message"]
            .as_str()
            .map(|s| json!(s))
            .unwrap_or(Value::Null);
        json!({
            "type": "collabAgentToolCall",
            "id": format!("collab-{call_id}"),
            "tool": tool,
            "status": status,
            "senderThreadId": call.parent,
            "receiverThreadIds": receiver_ids,
            "prompt": prompt,
            "model": model,
            "reasoningEffort": effort,
            "agentsStates": Value::Object(states),
        })
    }

    pub(super) fn prepare_agent_items_read(&self, message: &mut Value) {
        let Some(ids) = message
            .pointer_mut("/params/itemIds")
            .and_then(Value::as_array_mut)
        else {
            return;
        };
        let mut mapped = Vec::with_capacity(ids.len());
        let mut seen = HashSet::new();
        for id in ids.iter() {
            let raw = id
                .as_str()
                .map(strip_synthetic_subagent_suffix)
                .unwrap_or("");
            if !raw.is_empty() && seen.insert(raw.to_owned()) {
                mapped.push(json!(raw));
            } else if raw.is_empty() {
                mapped.push(id.clone());
            }
        }
        *ids = mapped;
    }

    pub(super) fn expand_wake_item_notification(
        &mut self,
        method: &str,
        message: Value,
    ) -> Vec<Value> {
        if !matches!(method, "item/started" | "item/completed") {
            return vec![message];
        }
        let Some(activities) =
            crate::orchestrator::wake_user_message_activities(&message["params"]["item"])
        else {
            return vec![message];
        };
        if let Some(raw_id) = message["params"]["item"]["id"].as_str() {
            self.agents.wake_item_ids.insert(raw_id.to_owned());
        }
        activities
            .into_iter()
            .map(|mut activity| {
                self.enrich_subagent_activity(&mut activity);
                let mut cloned = message.clone();
                cloned["params"]["item"] = activity;
                cloned
            })
            .collect()
    }

    fn decorate_agent_turn(&mut self, turn: &mut Value) {
        if turn["itemsView"] == "notLoaded" {
            return;
        }
        let Some(id) = turn["id"].as_str().map(str::to_owned) else {
            return;
        };
        if let Some(items) = turn["items"].as_array_mut() {
            let mut rewritten = Vec::with_capacity(items.len());
            for item in items.drain(..) {
                if let Some(activities) = crate::orchestrator::wake_user_message_activities(&item) {
                    if let Some(raw_id) = item["id"].as_str() {
                        self.agents.wake_item_ids.insert(raw_id.to_owned());
                    }
                    for mut activity in activities {
                        self.enrich_subagent_activity(&mut activity);
                        rewritten.push(activity);
                    }
                } else {
                    rewritten.push(item);
                }
            }
            *items = rewritten;
            for agent in self
                .agents
                .registry
                .agents
                .values()
                .filter(|agent| agent.spawn_parent_turn == id)
            {
                if !items
                    .iter()
                    .any(|item| item["id"] == agent.spawn_item["id"])
                {
                    items.push(agent.spawn_item.clone());
                }
            }
            for entries in self.agents.collab_items.values() {
                for (turn_id, item) in entries {
                    if *turn_id == id && !items.iter().any(|existing| existing["id"] == item["id"])
                    {
                        items.push(item.clone());
                    }
                }
            }
        }
    }

    fn mix_delegation_revision(&self, thread_id: &str, revision: &mut Value) {
        let Some(base) = revision.as_str() else {
            return;
        };
        let spawns: Vec<&Value> = self
            .agents
            .registry
            .agents
            .values()
            .filter(|agent| agent.parent == thread_id)
            .map(|agent| &agent.spawn_item)
            .collect();
        let collab = self.agents.collab_items.get(thread_id);
        if spawns.is_empty() && collab.is_none_or(Vec::is_empty) {
            return;
        }
        let payload = serde_json::to_vec(&(&spawns, collab)).unwrap_or_default();
        let mut h: u64 = 0xcbf29ce484222325;
        for &b in &payload {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x100000001b3);
        }
        *revision = json!(format!("{base}:d{h:016x}"));
    }

    pub(super) fn decorate_agent_pages(
        &mut self,
        method: &str,
        params: &Value,
        message: &mut Value,
    ) {
        self.sync_shared_agents();
        let thread_id = params["threadId"]
            .as_str()
            .or_else(|| message.pointer("/result/thread/id").and_then(Value::as_str))
            .map(str::to_owned);
        if method == "thread/turns/list"
            && let Some(turns) = message["result"]["data"].as_array_mut()
        {
            for turn in turns {
                self.decorate_agent_turn(turn);
            }
        }
        if matches!(method, "thread/items/list" | "thread/items/read")
            && let Some(entries) = message["result"]["data"].as_array_mut()
        {
            let requested_ids: Option<HashSet<&str>> = if method == "thread/items/read" {
                params["itemIds"]
                    .as_array()
                    .map(|arr| arr.iter().filter_map(Value::as_str).collect())
            } else {
                None
            };
            let mut rewritten = Vec::with_capacity(entries.len());
            for entry in entries.drain(..) {
                if let Some(activities) =
                    crate::orchestrator::wake_user_message_activities(&entry["item"])
                {
                    if let Some(raw_id) = entry["item"]["id"].as_str() {
                        self.agents.wake_item_ids.insert(raw_id.to_owned());
                    }
                    for mut activity in activities {
                        if let Some(requested) = &requested_ids
                            && !activity["id"]
                                .as_str()
                                .is_some_and(|aid| requested.contains(aid))
                        {
                            continue;
                        }
                        self.enrich_subagent_activity(&mut activity);
                        let mut cloned = entry.clone();
                        if activity.get("startedAtMs").is_none()
                            && let Some(started) = entry.get("startedAtMs")
                        {
                            activity["startedAtMs"] = started.clone();
                        }
                        if activity.get("completedAtMs").is_none()
                            && let Some(completed) = entry.get("completedAtMs")
                        {
                            activity["completedAtMs"] = completed.clone();
                        }
                        cloned["item"] = activity;
                        rewritten.push(cloned);
                    }
                } else if requested_ids.as_ref().is_none_or(|requested| {
                    entry["item"]["id"]
                        .as_str()
                        .is_some_and(|id| requested.contains(id))
                }) {
                    rewritten.push(entry);
                }
            }
            *entries = rewritten;
        }
        if method == "thread/timeline/list"
            && let Some(entries) = message["result"]["data"].as_array_mut()
        {
            const POSITION_STRIDE: u64 = 1024;
            let mut rewritten = Vec::with_capacity(entries.len());
            for mut entry in entries.drain(..) {
                let raw_pos = entry["position"].as_u64();
                if entry["type"] == "item"
                    && let Some(activities) =
                        crate::orchestrator::wake_user_message_activities(&entry["item"])
                {
                    if let Some(raw_id) = entry["item"]["id"].as_str() {
                        self.agents.wake_item_ids.insert(raw_id.to_owned());
                    }
                    for (sub_idx, mut activity) in activities.into_iter().enumerate() {
                        self.enrich_subagent_activity(&mut activity);
                        let mut cloned = entry.clone();
                        if let Some(pos) = raw_pos {
                            cloned["position"] = json!(
                                pos.saturating_mul(POSITION_STRIDE)
                                    .saturating_add(sub_idx as u64)
                            );
                        }
                        cloned["item"] = activity;
                        rewritten.push(cloned);
                    }
                } else {
                    if entry["type"] == "item" && entry["item"]["type"] == "subAgentActivity" {
                        self.enrich_subagent_activity(&mut entry["item"]);
                    }
                    if let Some(pos) = raw_pos {
                        entry["position"] = json!(pos.saturating_mul(POSITION_STRIDE));
                    }
                    rewritten.push(entry);
                }
            }
            *entries = rewritten;
        }
        if method == "thread/searchOccurrences"
            && let Some(entries) = message["result"]["data"].as_array_mut()
        {
            entries.retain(|entry| {
                let known_wake_id = entry["itemId"]
                    .as_str()
                    .is_some_and(|id| self.agents.wake_item_ids.contains(id));
                let exact_wake_snippet = entry["snippet"].as_str().is_some_and(|snippet| {
                    crate::orchestrator::parse_wake_message(snippet).is_some()
                });
                !known_wake_id && !exact_wake_snippet
            });
        }
        if let Some(turns) = message
            .pointer_mut("/result/initialTurnsPage/data")
            .and_then(Value::as_array_mut)
        {
            for turn in turns {
                self.decorate_agent_turn(turn);
            }
        }
        if let Some(tid) = thread_id.as_deref() {
            if let Some(rev) = message.pointer_mut("/result/itemsRevision") {
                self.mix_delegation_revision(tid, rev);
            }
            if let Some(rev) = message.pointer_mut("/result/initialTurnsPage/itemsRevision") {
                self.mix_delegation_revision(tid, rev);
            }
        }
    }

    pub(super) fn decorate_agent_listing(&mut self, params: &Value, result: &mut Value) {
        self.sync_shared_agents();
        let parent = params["parentThreadId"].as_str();
        let ancestor = params["ancestorThreadId"].as_str();
        let kinds = params["sourceKinds"]
            .as_array()
            .filter(|kinds| !kinds.is_empty());
        let include_children = kinds.map_or(parent.is_some() || ancestor.is_some(), |kinds| {
            kinds
                .iter()
                .any(|kind| kind == "subAgent" || kind == "subAgentThreadSpawn")
        });
        let Some(data) = result["data"].as_array_mut() else {
            return;
        };
        for item in data.iter_mut() {
            let thread = if item["thread"].is_object() {
                &mut item["thread"]
            } else {
                item
            };
            self.agents.registry.decorate(thread);
        }
        data.retain(|item| {
            let thread = list_thread(item);
            let id = thread["id"].as_str().unwrap_or("");
            if self.agents.shared.is_rejected_agent_thread(id) {
                return false;
            }
            // Insert hosted children only through their registered parent below.
            self.agents.registry.agents.get(id).is_none_or(|agent| {
                agent.is_external() || (include_children && agent.cloud.is_none())
            })
        });
        if !include_children {
            return;
        }
        // Backend relation indexes cannot traverse another harness. The shared
        // registry supplies those edges while native indexes retain native ones.
        let included = crate::protocol::thread_id_filter(params, "includedThreadIds")
            .ok()
            .flatten();
        let excluded = crate::protocol::thread_id_filter(params, "excludedThreadIds")
            .ok()
            .flatten()
            .unwrap_or_default();
        for agent in self.agents.registry.agents.values() {
            // Delegated children are ordinary threads, never attached ones.
            // Native indexes already list agents that no routed chat owns.
            if agent.is_external()
                || !params["attachedToThreadId"].is_null()
                || included
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&agent.id))
                || excluded.contains(&agent.id)
                || parent.is_some_and(|parent| agent.parent != parent)
                || ancestor
                    .is_some_and(|ancestor| !self.agents.registry.related(agent, ancestor, true))
                || agent.archived != params["archived"].as_bool().unwrap_or(false)
                || agent.thread["ephemeral"] == true
                || params["projectId"]
                    .as_str()
                    .is_some_and(|project| agent.thread["projectId"] != project)
                || params
                    .as_object()
                    .is_some_and(|p| p.contains_key("projectId"))
                    && params["projectId"].is_null()
                    && !agent.thread["projectId"].is_null()
                || (agent.cloud.is_some()
                    && (params["currentAccountOnly"] == true
                        || (parent.is_none() && ancestor.is_none())))
                || params["modelProviders"]
                    .as_array()
                    .is_some_and(|providers| {
                        !providers.is_empty() && !providers.contains(&agent.thread["modelProvider"])
                    })
                || params["originators"].as_array().is_some_and(|originators| {
                    !originators.is_empty() && !originators.contains(&agent.thread["originator"])
                })
                || params
                    .get("sectionId")
                    .is_some_and(|section| *section != agent.thread["section"]["id"])
                || data.iter().any(|item| list_thread(item)["id"] == agent.id)
            {
                continue;
            }
            if params["searchTerm"].as_str().is_some_and(|term| {
                !agent.name.to_lowercase().contains(&term.to_lowercase())
                    && !agent.thread["preview"]
                        .as_str()
                        .unwrap_or("")
                        .to_lowercase()
                        .contains(&term.to_lowercase())
            }) {
                continue;
            }
            let display = if agent.cloud.is_some() && self.is_ios_remote_client() {
                self.remote_projects.parent_display_cwd(
                    &agent.parent,
                    &agent.thread["cwd"],
                    &params["cwd"],
                )
            } else {
                None
            };
            let cwd = display.as_ref().unwrap_or(&agent.thread["cwd"]);
            if params["cwd"].as_str().is_some_and(|dir| cwd != dir)
                || params["cwd"]
                    .as_array()
                    .is_some_and(|roots| !roots.contains(cwd))
            {
                continue;
            }
            let mut thread = if agent.cloud.is_some() {
                let Some(entry) = self.cloud.as_ref().and_then(|cloud| cloud.delegated(agent))
                else {
                    continue;
                };
                entry.row
            } else {
                let mut thread = agent.thread.clone();
                agent.decorate(&mut thread);
                thread
            };
            if let Some(display) = display {
                thread["cwd"] = display;
            }
            thread["turns"] = json!([]);
            data.push(thread);
        }
        // A section keeps its server order.
        if params["sortKey"] == "section_position" {
            return;
        }
        let field = sort_field(params);
        data.sort_by_key(|item| {
            if descending(params) {
                -sort_value(item, field)
            } else {
                sort_value(item, field)
            }
        });
    }

    fn interrupt_agent_native(&mut self, id: &str) {
        let Some(agent) = self.agents.registry.agents.get(id).cloned() else {
            return;
        };
        if !agent.running() {
            return;
        }
        if agent.cloud.is_some() {
            self.cloud_interrupt(&agent, None);
            return;
        }
        if agent.stopped_at.is_some() {
            // No turn is running, so there is only work not to carry on.
            if !self.agents.stopping {
                self.mark_agent(id, "interrupted", None);
            }
            return;
        }
        let Some(ref turn) = agent.turn_id else {
            return;
        };
        let Some(side) = self.recorded_agent_side(&agent) else {
            return;
        };
        self.mark_agent(id, "interrupting", None);
        self.agent_request(
            side,
            "turn/interrupt",
            json!({"threadId":id,"turnId":turn}),
            Step::Interrupted { child: id.into() },
        );
    }

    pub(super) fn interrupt_descendants(&mut self, parent: &str) {
        self.agents.mailbox.on_parent_interrupted(parent);
        self.cancel_child_wakes(parent);
        // Suppress and advance the generation for EVERY descendant in the
        // subtree (including idle intermediate parents like B in A -> B -> C),
        // so late interrupted completions from grandchildren can never restart
        // an idle intermediate agent after the root was stopped.
        let descendants: Vec<(String, bool)> = self
            .agents
            .registry
            .agents
            .values()
            .filter(|agent| self.agents.registry.related(agent, parent, true))
            .map(|agent| (agent.id.clone(), agent.running()))
            .collect();
        for (descendant, running) in descendants {
            self.agents.mailbox.on_parent_interrupted(&descendant);
            self.cancel_child_wakes(&descendant);
            self.cancel_parent_calls(&descendant);
            if running {
                self.interrupt_agent_native(&descendant);
            }
        }
        self.cancel_parent_calls(parent);
    }

    fn cancel_parent_calls(&mut self, parent: &str) {
        self.agents.listed.remove(parent);
        let calls: Vec<String> = self
            .agents
            .pending
            .iter()
            .filter(|(_, call)| call.parent == parent)
            .map(|(id, _)| id.clone())
            .collect();
        for call in calls {
            if let Some(child) = self.agents.pending[&call].child.clone() {
                self.interrupt_agent_native(&child);
            }
            self.finish_agent_call(&call, Err("Parent turn stopped during delegation".into()));
        }
    }

    pub(super) fn agent_tick(&mut self) {
        self.flush_held_agent_work();
        let now = Instant::now();
        let (expired, waiting) = std::mem::take(&mut self.agents.early)
            .into_iter()
            .partition(|call| call.deadline <= now);
        self.agents.early = waiting;
        for call in expired {
            self.agent_reply(
                call.reply,
                Err("Delegation calls require an active parent turn".into()),
            );
        }
        // Expire/prune coalesced idempotent waiters independently of the leader.
        let mut expired_waiters = Vec::new();
        for waiters in self.agents.idempotent_waiters.values_mut() {
            let mut idx = 0;
            while idx < waiters.len() {
                let closed =
                    matches!(&waiters[idx].reply, Reply::Mcp { sender, .. } if sender.is_closed());
                if waiters[idx].deadline <= now || closed {
                    let removed = waiters.remove(idx);
                    if !closed {
                        expired_waiters.push(removed.reply);
                    }
                } else {
                    idx += 1;
                }
            }
        }
        self.agents.idempotent_waiters.retain(|_, v| !v.is_empty());
        for reply in expired_waiters {
            self.agent_reply(
                reply,
                Err("Delegation idempotent wait timed out; retry with the same key".into()),
            );
        }
        let expired: Vec<String> = self
            .agents
            .pending
            .iter()
            .filter(|(_, call)| {
                let closed = matches!(&call.reply, Reply::Mcp { sender, .. } if sender.is_closed());
                // Do not abort an in-flight idempotent spawn on leader disconnect
                // if coalesced waiters are still actively waiting for it.
                let has_live_waiters = call.name == "spawn_agent"
                    && call.arguments["idempotency_key"]
                        .as_str()
                        .is_some_and(|key| {
                            self.agents
                                .idempotent_waiters
                                .contains_key(&(call.parent.clone(), key.to_owned()))
                        });
                call.deadline <= now || (closed && !has_live_waiters)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            let call = &self.agents.pending[&id];
            if call.name == "wait_agent" {
                let result = self
                    .agents
                    .registry
                    .agents
                    .get(call.arguments["agent_id"].as_str().unwrap_or(""))
                    .map(|agent| self.agent_state(agent))
                    .ok_or_else(|| "Unknown delegated agent".into());
                self.finish_agent_call(&id, result);
            } else if call.name == "list_capabilities" {
                let partial = self.agents.pending.get_mut(&id).and_then(|pending| {
                    match std::mem::replace(&mut pending.phase, CallPhase::Simple) {
                        CallPhase::Capabilities {
                            remaining,
                            collected,
                            mut errors,
                        } => {
                            for timed_out in remaining {
                                errors.push(json!({
                                    "service": timed_out.service(),
                                    "error": "Timed out fetching model catalog",
                                }));
                            }
                            Some((collected, errors))
                        }
                        _ => None,
                    }
                });
                if let Some((collected, errors)) = partial {
                    self.finish_capabilities(&id, collected, errors);
                } else {
                    self.finish_agent_call(&id, Err("Capability discovery timed out".into()));
                }
            } else {
                if let Some(child) = call.child.clone() {
                    self.interrupt_agent_native(&child);
                }
                self.finish_agent_call(
                    &id,
                    Err("Delegation request timed out; native mutations are not replayed".into()),
                );
            }
        }
        // A peer can collect a report or close after this client opens a parent.
        if !self.agents.opened_parents.is_empty() || self.agents.mailbox.has_wakes() {
            self.sync_shared_agents();
        }
        if self.agents.recovered
            && !self.agents.stopping
            && self.cloud.as_ref().is_some_and(|c| c.config.delegation)
            && self.agents.next_cloud_recovery.is_none_or(|due| now >= due)
        {
            self.agents.next_cloud_recovery = Some(now + Duration::from_secs(5));
            self.sync_shared_agents();
            let candidates: Vec<_> = self
                .agents
                .registry
                .agents
                .values()
                .filter(|a| {
                    a.cloud.is_some() && a.running() && !self.agents.cloud_tasks.contains_key(&a.id)
                })
                .cloned()
                .collect();
            for agent in candidates {
                self.recover_cloud_agent(&agent, false);
            }
        }
        // Do not spend the bounded retries while the facade is disconnected.
        let facades = &self.facades;
        let threads = &self.threads;
        let active = &self.agents.active;
        let unknown_turn = &self.agents.active_without_turn;
        let dispatches = self
            .agents
            .mailbox
            .tick(std::time::Instant::now(), |parent| {
                active.contains_key(parent)
                    || unknown_turn.contains(parent)
                    || threads.get(parent).is_some_and(|side| {
                        *side != Side::Codex
                            && facades
                                .get(side)
                                .is_none_or(|f| f.sender.is_none() || !f.initialized)
                    })
            });
        for dispatch in dispatches {
            self.dispatch_wake(Some(dispatch));
        }
        self.release_finished_agents(now);
        let (due, waiting) = std::mem::take(&mut self.agents.reopen)
            .into_iter()
            .partition(|(at, _, _)| *at <= now);
        self.agents.reopen = waiting;
        for (_, call, child) in due {
            if self.agents.pending.contains_key(&call) {
                self.resume_child_for_followup(call, child, Side::Codex);
            }
        }
    }

    /// Codex locks a chat against every other app while it has it open.
    fn hold_open(&mut self, side: Side, thread: &str) {
        if self.serves_external && side == Side::Codex {
            self.agents.held_open.insert(thread.to_owned(), None);
        }
    }

    /// Let go of the chats of agents that are done, so that they can be opened
    /// elsewhere. A follow-up opens them again. The Codex app shows its own
    /// agents over this same connection, so only outside sessions do this.
    fn release_finished_agents(&mut self, now: Instant) {
        let mut busy: HashSet<&str> = self.agents.active.keys().map(String::as_str).collect();
        busy.extend(self.agents.in_flight_followups.keys().map(String::as_str));
        for call in self.agents.pending.values() {
            busy.extend(call.child.as_deref());
            busy.extend(call.arguments["agent_id"].as_str());
        }
        // An agent is woken when one it started finishes.
        for agent in self.agents.registry.agents.values() {
            if agent.running() {
                let mut current = Some(agent);
                for _ in 0..=delegation::MAX_DEPTH {
                    let Some(agent) = current else { break };
                    busy.insert(&agent.id);
                    current = self.agents.registry.agents.get(&agent.parent);
                }
            }
        }
        let mut done = Vec::new();
        for (thread, idle) in &mut self.agents.held_open {
            if busy.contains(thread.as_str()) {
                *idle = None;
            } else if now.duration_since(*idle.get_or_insert(now)) >= RELEASE_AFTER {
                done.push(thread.clone());
            }
        }
        for thread in done {
            self.agents.held_open.remove(&thread);
            self.agent_thread_unloaded(&thread);
            self.agent_request(
                Side::Codex,
                "thread/unsubscribe",
                json!({"threadId":thread}),
                Step::Released,
            );
        }
    }

    pub(super) fn agent_backend_failed(&mut self, side: Side) {
        self.agents
            .held_notifications
            .retain(|(held_side, _)| *held_side != side);
        let affected: Vec<String> = self
            .agents
            .registry
            .agents
            .values()
            .filter(|agent| {
                self.agents.owned.contains(&agent.id)
                    && self.recorded_agent_side(agent) == Some(side)
                    && agent.running()
            })
            .map(|agent| agent.id.clone())
            .collect();
        for id in affected {
            self.agents.shutting_down.remove(&id);
            let agent = &self.agents.registry.agents[&id];
            if self.keeps_work(agent) {
                if agent.stopped_at.is_none() {
                    self.set_agent_aside(&id);
                }
                continue;
            }
            self.mark_agent(
                &id,
                "errored",
                Some("Native harness disconnected; work was not replayed".into()),
            );
        }
        let calls: Vec<String> = self
            .agents
            .pending
            .iter()
            .filter(|(_, call)| call.side == side)
            .map(|(id, _)| id.clone())
            .collect();
        for call in calls {
            self.finish_agent_call(&call, Err("Parent harness disconnected".into()));
        }
    }

    pub(super) fn stop_agents(&mut self) {
        self.agents.mailbox.enter_shutdown();
        self.agents.stopping = true;
        let running: Vec<String> = self
            .agents
            .owned
            .iter()
            .filter(|id| {
                self.agents
                    .registry
                    .agents
                    .get(*id)
                    .is_some_and(Agent::running)
            })
            .cloned()
            .collect();
        for id in running {
            let agent = self.agents.registry.agents[&id].clone();
            if agent.cloud.is_some() {
                self.agents.cloud_tasks.remove(&id);
                self.agents.shared.release_launch(&id);
                continue;
            }
            if !self.keeps_work(&agent) {
                self.agents.shutting_down.insert(id.clone());
                if agent.status != "interrupting" {
                    self.agents.cut_off.insert(id.clone());
                }
                self.interrupt_agent_native(&id);
            } else if agent.stopped_at.is_none() {
                self.set_agent_aside(&id);
                if let Some(turn) = &agent.turn_id
                    && let Some(side) = self.recorded_agent_side(&agent)
                {
                    self.agents.shutting_down.insert(id.clone());
                    let params = json!({"threadId":id,"turnId":turn});
                    self.internal_request(side, "turn/interrupt", params, Continuation::Ignore);
                }
            }
        }
        // An agent that will carry on should not act on a failed call before its
        // turn has ended.
        let agents = &self.agents.registry.agents;
        let carries_on = |parent: &str| {
            agents
                .get(parent)
                .is_some_and(|agent| agent.stopped_at.is_some())
        };
        let pending: Vec<String> = self
            .agents
            .pending
            .iter()
            .filter(|(_, call)| !carries_on(&call.parent))
            .map(|(id, _)| id.clone())
            .collect();
        for id in pending {
            self.finish_agent_call(&id, Err("Desktop router stopped".into()));
        }
    }

    pub(super) fn agent_thread_deleted(&mut self, thread: &str) {
        self.sync_shared_agents();
        self.cancel_child_wakes(thread);
        self.agent_thread_unloaded(thread);
        self.agents.mailbox.on_thread_removed(thread);
        self.agents.shared.release_launch(thread);
        self.agents.shared.forget_idempotency_for_agent(thread);
        self.agents.in_flight_followups.remove(thread);
        self.agents.emitted_spawn_started.remove(thread);
        self.agents.owned.remove(thread);
        self.agents.seen_revisions.remove(thread);
        self.agents.remote_turns.remove(thread);
        self.agents.snapshots.remove(thread);
        self.agents.stale_snapshots.remove(thread);
        self.agents.collab_items.remove(thread);
        self.agents.logs.remove(thread);
        self.agents.native_parents.remove(thread);
        self.agents.held_open.remove(thread);
        // Shared listings would otherwise keep showing a deleted delegate.
        if let Some(agent) = self.agents.registry.agents.get(thread).cloned()
            && !agent.running()
        {
            if let Some(worktree) = agent.worktree.clone() {
                if self
                    .agents
                    .registry
                    .has_worktree_consumer(thread, &worktree.path)
                {
                    self.agents.shared.unregister_worktree_consumer(thread);
                    note!(
                        "Preserving worktree {} for deleted agent {thread}: still referenced by descendant agents",
                        worktree.path.display()
                    );
                } else if let Some(cleanup_guard) = self
                    .agents
                    .shared
                    .try_claim_worktree_cleanup(&worktree.path, thread)
                {
                    let thread_id = thread.to_owned();
                    tokio::spawn(async move {
                        let _cleanup_guard = cleanup_guard;
                        match crate::worktree::remove_worktree_if_clean_async(worktree.clone())
                            .await
                        {
                            Ok(true) => {}
                            Ok(false) => note!(
                                "Preserving worktree {} for deleted agent {thread_id}: uncommitted changes or new commits detected",
                                worktree.path.display()
                            ),
                            Err(error) => note!(
                                "Cannot remove deleted agent worktree {thread_id} ({}): {error:#}",
                                worktree.path.display()
                            ),
                        }
                    });
                } else {
                    note!(
                        "Preserving worktree {} for deleted agent {thread}: referenced in another connection or cleanup already in progress",
                        worktree.path.display()
                    );
                }
            } else {
                self.agents.shared.unregister_worktree_consumer(thread);
            }
            if let Err(error) = self.agents.registry.remove(thread) {
                note!("Cannot forget deleted agent {thread}: {error:#}");
            }
            self.agents.shared.remove_agent(thread);
        } else {
            self.agents.shared.unregister_worktree_consumer(thread);
        }
    }

    pub(super) fn agent_thread_unloaded(&mut self, thread: &str) {
        if self.agents.opened_parents.remove(thread) {
            self.release_parent_wakes(thread);
            // The turn may finish while unsubscribed. On reopen the snapshot
            // is authoritative, including when it no longer has a turn.
            self.agents.active.remove(thread);
            self.agents.roots.remove(thread);
            self.agents.remote_turns.remove(thread);
        }
        self.agents.active_without_turn.remove(thread);
        if self.agents.active.contains_key(thread) {
            return;
        }
        let scopes: Vec<String> = self
            .agents
            .scopes
            .iter()
            .filter(|(_, owner)| *owner == thread)
            .map(|(scope, _)| scope.clone())
            .collect();
        for scope in scopes {
            self.agents.scopes.remove(&scope);
            self.agents.bridges.remove(&scope);
        }
        self.agents.attached.remove(thread);
    }

    fn active_turn(result: &Value) -> Option<&Value> {
        result["thread"]["turns"]
            .as_array()
            .into_iter()
            .flatten()
            .chain(
                result
                    .pointer("/initialTurnsPage/data")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten(),
            )
            .find(|turn| turn["status"] == "inProgress")
    }

    pub(super) fn restore_active_turn(&mut self, side: Side, result: &Value) {
        if let Some(thread) = result["thread"]["id"].as_str()
            && let Some(turn) = Self::active_turn(result)
        {
            self.agent_notification(
                side,
                &json!({"method":"turn/started","params":{"threadId":thread,"turn":turn}}),
            );
        }
    }

    pub(super) fn remember_agent_snapshot(&mut self, result: &Value) {
        let Some(id) = result["thread"]["id"].as_str() else {
            return;
        };
        if result["sandbox"].is_object()
            && result.get("approvalPolicy").is_some()
            && result.get("approvalsReviewer").is_some()
        {
            self.agents.snapshots.insert(id.to_owned(), result.clone());
            self.agents.stale_snapshots.remove(id);
        } else if let Some(snapshot) = self.agents.snapshots.get_mut(id) {
            snapshot["thread"] = result["thread"].clone();
        }
    }

    /// Rejoining a routed Codex parent can invalidate pending dynamic tool
    /// callbacks. Use the native snapshot only while its permission settings
    /// remain unchanged. Never infer effective permissions from requested ones.
    ///
    /// Codex reports settings only when they change, so a request that restates
    /// the effective permissions in another form must not invalidate them: the
    /// desktop resends every turn's settings, including cwd as a writable root.
    pub(super) fn invalidate_agent_snapshot(&mut self, message: &Value) {
        let p = &message["params"];
        let Some(thread) = p["threadId"].as_str() else {
            return;
        };
        if !matches!(
            message["method"].as_str(),
            Some("turn/start" | "thread/settings/update")
        ) {
            return;
        }
        let Some(snapshot) = self.agents.snapshots.get(thread) else {
            return;
        };
        let mut requested = snapshot.clone();
        for (field, saved) in [
            ("cwd", "cwd"),
            ("approvalPolicy", "approvalPolicy"),
            ("approvalsReviewer", "approvalsReviewer"),
            ("sandboxPolicy", "sandbox"),
            ("disabledPluginIds", "disabledPluginIds"),
        ] {
            if let Some(value) = p.get(field).filter(|v| !v.is_null()) {
                requested[saved] = value.clone();
            }
        }
        // A profile selection resolves natively; only its id can be compared.
        let profile_changed = p
            .get("permissions")
            .filter(|v| !v.is_null())
            .is_some_and(|profile| *profile != snapshot["activePermissionProfile"]["id"]);
        if profile_changed
            || delegation::permissions(&requested).ok() != delegation::permissions(snapshot).ok()
        {
            self.agents.stale_snapshots.insert(thread.into());
        }
    }

    pub(super) fn recover_agents(&mut self) {
        if self.agents.recovered {
            return;
        }
        self.agents.recovered = true;
        let agents: Vec<Agent> = self.agents.registry.agents.values().cloned().collect();
        for agent in agents {
            if agent.cloud.is_some() {
                self.recover_cloud_agent(&agent, true);
                continue;
            }
            // One router at a time serves outside sessions, so nothing else can
            // be running their agents.
            let abandoned = agent.abandoned() || (self.keeps_work(&agent) && agent.running());
            if abandoned && agent.serves_external() && !self.serves_external {
                // The agent host has these carried on.
                continue;
            }
            let Some(side) = self.recorded_agent_side(&agent) else {
                if abandoned {
                    let report =
                        "Comradex restarted, and this agent's ACP provider is no longer configured";
                    self.mark_agent(&agent.id, "errored", Some(report.into()));
                }
                continue;
            };
            self.threads.insert(agent.id.clone(), side);
            if abandoned {
                self.agents.owned.insert(agent.id.clone());
                if self.keeps_work(&agent) {
                    self.set_agent_aside(&agent.id);
                    continue;
                }
                self.agent_request(
                    side,
                    "thread/resume",
                    json!({"threadId":agent.id}),
                    Step::Recovered { child: agent.id },
                );
            }
        }
    }
}

fn text_input(text: &str) -> Value {
    json!([{"type":"text","text":text,"text_elements":[]}])
}

impl Call {
    /// A child task is work started on behalf of the calling turn in another
    /// thread, which the native turn lineage records.
    fn child_turn(&self, child: &str, text: &str) -> Value {
        if self.parent.starts_with(delegation::EXTERNAL_PREFIX) {
            return json!({"threadId":child,"input":text_input(text)});
        }
        json!({"threadId":child,"input":text_input(text),
            "parentTurnId":self.parent_turn,"rootTurnId":self.parent_root})
    }
}

pub(super) fn is_agent_list_cursor(cursor: &str) -> bool {
    cursor.starts_with(AGENT_LIST_CURSOR_PREFIX)
}

pub(super) fn shared_listing(params: &Value) -> bool {
    params["includedThreadIds"].is_array()
        || !params["parentThreadId"].is_null()
        || !params["ancestorThreadId"].is_null()
        || params["sourceKinds"].as_array().is_some_and(|kinds| {
            kinds
                .iter()
                .any(|kind| kind == "subAgent" || kind == "subAgentThreadSpawn")
        })
}

/// Page bounded ID queries and cross-harness relations after combining them,
/// using timestamp + identity so equal timestamps work.
pub(super) fn paginate_listing(params: &Value, result: &mut Value) -> Result<()> {
    let mut query = params.clone();
    query.as_object_mut().unwrap().remove("cursor");
    query.as_object_mut().unwrap().remove("limit");
    let field = sort_field(params);
    let descending = descending(params);
    // A section keeps its server order; its cursor resumes after a thread.
    let section_order = params["sortKey"] == "section_position";
    let data = result["data"].as_array_mut().unwrap();
    if !section_order {
        data.sort_by_key(|item| {
            (
                sort_value(item, field),
                list_thread(item)["id"].as_str().unwrap_or("").to_owned(),
            )
        });
        if descending {
            data.reverse();
        }
    }
    if let Some(cursor) = params["cursor"].as_str() {
        let encoded = cursor
            .strip_prefix(AGENT_LIST_CURSOR_PREFIX)
            .context("Invalid shared child-list cursor")?;
        let cursor: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded)?)?;
        if cursor["query"] != query {
            anyhow::bail!("Child-list cursor belongs to another query");
        }
        if section_order {
            let last = data
                .iter()
                .position(|item| list_thread(item)["id"] == cursor["id"])
                .context("Child-list cursor thread is no longer listed")?;
            data.drain(..=last);
        } else {
            let key = (
                cursor["time"]
                    .as_i64()
                    .context("Invalid child-list timestamp")?,
                cursor["id"]
                    .as_str()
                    .context("Invalid child-list identity")?
                    .to_owned(),
            );
            data.retain(|item| {
                let candidate = (
                    sort_value(item, field),
                    list_thread(item)["id"].as_str().unwrap_or("").to_owned(),
                );
                if descending {
                    candidate < key
                } else {
                    candidate > key
                }
            });
        }
    }
    let limit = if params["includedThreadIds"].is_array() {
        params["limit"].as_u64().unwrap_or(25).clamp(1, 100)
    } else {
        params["limit"].as_u64().unwrap_or(50).clamp(1, 1000)
    } as usize;
    let next = if data.len() > limit {
        data.truncate(limit);
        let last = data.last().unwrap();
        Some(format!(
            "{AGENT_LIST_CURSOR_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(
                json!({"query":query,"time":sort_value(last,field),"id":list_thread(last)["id"]})
                    .to_string()
            )
        ))
    } else {
        None
    };
    result["nextCursor"] = json!(next);
    Ok(())
}

fn cloud_report(turn: &Value, harness: Harness) -> (String, Vec<Value>) {
    let messages = turn["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| {
            item["type"] == "agentMessage"
                && item["text"]
                    .as_str()
                    .is_some_and(|text| !text.trim().is_empty())
        });
    // Older Codex history helpers supplied no phase. Only fall back to
    // unphased messages, never to explicit commentary or partial answers.
    let phase = messages
        .clone()
        .any(|item| item["phase"] == "final_answer")
        .then_some("final_answer");
    let mut texts = Vec::new();
    let mut metadata = Vec::new();
    for item in messages {
        if harness == Harness::Codex && item["phase"].as_str() != phase {
            continue;
        }
        texts.push(item["text"].as_str().unwrap());
        let mut fields = json!({});
        agent_log::add_metadata(&mut fields, turn["id"].as_str().unwrap_or(""), item);
        metadata.push(fields);
    }
    if texts.is_empty() && turn["status"] == "completed" {
        return (
            "Cloud task completed without a final response in its history.".into(),
            metadata,
        );
    }
    (texts.join("\n\n"), metadata)
}

fn turn_report(turn: &Value) -> String {
    turn["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item["type"] == "agentMessage")
        .filter_map(|item| item["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn collab_tool_name(name: &str) -> Option<&'static str> {
    match name {
        "wait_agent" => Some("wait"),
        "send_message" => Some("sendMessage"),
        "followup_task" => Some("followupTask"),
        "interrupt_agent" => Some("interruptAgent"),
        "list_agents" => Some("listAgents"),
        _ => None,
    }
}

fn collab_agent_status(status: &str) -> &'static str {
    match status {
        "starting" | "pending" | "pendingInit" => "pendingInit",
        "running" | "interrupting" => "running",
        "completed" => "completed",
        "interrupted" => "interrupted",
        "shutdown" => "shutdown",
        "notFound" => "notFound",
        _ => "errored",
    }
}

fn sync_spawn_item_state(agent: &mut Agent) {
    if agent.spawn_item.is_object() {
        let collab_status = collab_agent_status(&agent.status);
        agent.spawn_item["agentsStates"][&agent.id] = json!({
            "status": collab_status,
            "message": agent.report,
        });
    }
}

fn strip_synthetic_subagent_suffix(id: &str) -> &str {
    if let Some((base, rest)) = id.rsplit_once(":subagent:")
        && !base.is_empty()
        && rest.bytes().all(|b| b.is_ascii_digit())
    {
        base
    } else {
        id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incomplete_settings_notification_does_not_confirm_stale_permissions() {
        let (client, _client_rx) = mpsc::channel(32);
        let (codex, _codex_rx) = mpsc::channel(32);
        let mut router = Router::new(
            client,
            codex,
            HashMap::from([(Side::Claude, Facade::default())]),
            Vec::new(),
        );
        router.remember_agent_snapshot(&json!({"thread":{"id":"parent"},"cwd":"/tmp",
            "approvalPolicy":"on-request","approvalsReviewer":"user",
            "sandbox":{"type":"workspaceWrite"}}));
        router.invalidate_agent_snapshot(&json!({"method":"turn/start","params":{
            "threadId":"parent","approvalsReviewer":"auto_review"}}));
        for settings in [Value::Null, json!({"approvalsReviewer":"auto_review"})] {
            router.agent_notification(
                Side::Codex,
                &json!({"method":"thread/settings/updated",
                "params":{"threadId":"parent","threadSettings":settings}}),
            );
            assert!(router.agents.stale_snapshots.contains("parent"));
            assert_eq!(
                router.agents.snapshots["parent"]["approvalsReviewer"],
                "user"
            );
        }
    }

    #[test]
    fn restated_desktop_permissions_keep_the_native_snapshot_confirmed() {
        let (client, _client_rx) = mpsc::channel(32);
        let (codex, _codex_rx) = mpsc::channel(32);
        let mut router = Router::new(
            client,
            codex,
            HashMap::from([(Side::Claude, Facade::default())]),
            Vec::new(),
        );
        let cwd = tempfile::tempdir().unwrap();
        let extra = tempfile::tempdir().unwrap();
        let (cwd, extra) = (cwd.path().to_str().unwrap(), extra.path().to_str().unwrap());
        // Codex reports writable roots without the implicit cwd.
        router.remember_agent_snapshot(&json!({"thread":{"id":"parent"},"cwd":cwd,
            "approvalPolicy":"on-request","approvalsReviewer":"auto_review",
            "activePermissionProfile":null,"sandbox":{"type":"workspaceWrite",
            "writableRoots":[extra],"networkAccess":true,
            "excludeTmpdirEnvVar":false,"excludeSlashTmp":false}}));
        // The desktop resends each turn's settings with cwd as a writable root.
        let mut desktop = json!({"method":"turn/start","params":{"threadId":"parent",
            "cwd":cwd,"approvalPolicy":"on-request","approvalsReviewer":"guardian_subagent",
            "permissions":null,"sandboxPolicy":{"type":"workspaceWrite",
            "writableRoots":[cwd,extra],"networkAccess":true,
            "excludeTmpdirEnvVar":false,"excludeSlashTmp":false}}});
        router.invalidate_agent_snapshot(&desktop);
        assert!(!router.agents.stale_snapshots.contains("parent"));
        // Native settings are reported only on change, so a real change must
        // still wait for that report.
        desktop["params"]["sandboxPolicy"]["writableRoots"] = json!([cwd]);
        router.invalidate_agent_snapshot(&desktop);
        assert!(router.agents.stale_snapshots.contains("parent"));
        router.agents.stale_snapshots.clear();
        desktop["params"]["sandboxPolicy"]["writableRoots"] = json!([cwd, extra]);
        desktop["params"]["permissions"] = json!(":workspace");
        router.invalidate_agent_snapshot(&desktop);
        assert!(router.agents.stale_snapshots.contains("parent"));
    }

    fn wake_child(parent: &str, name: &str) -> Agent {
        serde_json::from_value(json!({
            "id":uuid::Uuid::new_v4().to_string(), "parent":parent, "root":parent,
            "harness":"codex", "name":name, "depth":1, "thread":{}, "turn_id":"work",
            "status":"running", "queued":[], "spawn_parent_turn":"initial",
            "spawn_item":{}, "owner_pid":std::process::id(), "archived":false
        }))
        .unwrap()
    }

    fn wake_connection(
        state: &Path,
        shared: SharedOrchestration,
    ) -> (Router, mpsc::Receiver<Value>, mpsc::Receiver<Value>) {
        let (client, client_rx) = mpsc::channel(64);
        let (codex, codex_rx) = mpsc::channel(64);
        let mut router = Router::new(client, codex, HashMap::new(), Vec::new());
        router.agents.shared = shared;
        router.agents.connection_id = router.agents.shared.next_connection_id();
        router.agents.registry = Registry::open(state.to_owned()).unwrap();
        router.agents.sync_registry_into_shared();
        router.sync_shared_agents();
        (router, codex_rx, client_rx)
    }

    fn parent_request(
        router: &mut Router,
        rx: &mut mpsc::Receiver<Value>,
        method: &str,
        active: bool,
    ) {
        let params = if method == "thread/start" {
            json!({})
        } else {
            json!({"threadId":"p"})
        };
        router.forward(
            Side::Codex,
            json!({"method":method,"id":42,"params":params}),
        );
        assert_eq!(rx.try_recv().unwrap()["method"], method);
        let mut snapshot = full_access_snapshot("p", "/tmp");
        if method == "thread/unsubscribe" {
            snapshot = json!({"status":"unsubscribed"});
        } else if active {
            snapshot["thread"]["status"]["type"] = json!("active");
        }
        router.backend_message(Side::Codex, json!({"id":42,"result":snapshot}));
        router.agent_tick();
    }

    #[test]
    fn desktop_wake_peer_report_reaches_the_window_that_started_the_parent() {
        let state = tempfile::tempdir().unwrap();
        let shared = SharedOrchestration::new();
        let (mut parent, mut rx, _client) = wake_connection(state.path(), shared.clone());
        let (mut observer, mut other_rx, _other_client) = wake_connection(state.path(), shared);
        parent_request(&mut parent, &mut rx, "thread/start", false);

        // A lookup and an internal recovery resume give the observer a route
        // to the parent but must not turn it into a delivery window.
        parent_request(&mut observer, &mut other_rx, "thread/read", false);
        observer.internal_request(
            Side::Codex,
            "thread/resume",
            json!({"threadId":"p"}),
            Continuation::Ignore,
        );
        let resume = other_rx.try_recv().unwrap();
        observer.backend_message(
            Side::Codex,
            json!({"id":resume["id"], "result":full_access_snapshot("p", "/tmp")}),
        );
        let agent = wake_child("p", "Recovered");
        let id = agent.id.clone();
        observer.agents.registry.agents.insert(id.clone(), agent);
        observer.mark_agent(&id, "completed", Some("ready".into()));
        observer.agent_tick();
        assert!(other_rx.try_recv().is_err());
        parent.agent_tick();
        let wake = rx.try_recv().unwrap();
        assert_eq!(wake["method"], "turn/start");
        assert!(
            wake["params"]["input"][0]["text"]
                .as_str()
                .unwrap()
                .contains("Recovered")
        );
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn desktop_wake_unsubscribe_hands_off_queued_reports_but_waits_for_submitted_turns() {
        for accepted in [false, true] {
            let state = tempfile::tempdir().unwrap();
            let shared = SharedOrchestration::new();
            let (mut first, mut rx, _client) = wake_connection(state.path(), shared.clone());
            let (mut peer, mut peer_rx, _peer_client) = wake_connection(state.path(), shared);
            parent_request(&mut first, &mut rx, "thread/resume", true);
            let agent = wake_child("p", "Worker");
            let id = agent.id.clone();
            first.agents.registry.agents.insert(id.clone(), agent);
            first.mark_agent(&id, "completed", Some("ready".into()));
            parent_request(&mut peer, &mut peer_rx, "thread/resume", true);
            parent_request(&mut first, &mut rx, "thread/unsubscribe", false);
            peer.agent_tick();
            assert!(rx.try_recv().is_err() && peer_rx.try_recv().is_err());

            // The active snapshot omitted turns and only an idle status follows.
            peer.backend_message(
                Side::Codex,
                json!({"method":"thread/status/changed",
                "params":{"threadId":"p","status":{"type":"idle"}}}),
            );
            peer.agent_tick();
            let wake = peer_rx.try_recv().unwrap();
            assert_eq!(wake["method"], "turn/start");
            parent_request(&mut peer, &mut peer_rx, "thread/unsubscribe", false);
            parent_request(&mut first, &mut rx, "thread/resume", false);
            assert!(
                rx.try_recv().is_err(),
                "submitted report replayed before acknowledgment"
            );
            // A late internal resume cannot mark the newly reopened parent
            // active and prevent it from taking back a rejected submission.
            first.agent_continue(
                Side::Codex,
                Step::WakeResumed {
                    parent: "p".into(),
                    generation: 0,
                    attempt_id: 1,
                },
                Ok(json!({"thread":{"id":"p","status":{"type":"active"}}})),
            );
            let response = if accepted {
                json!({"id":wake["id"],"result":{"turn":{"id":"accepted"}}})
            } else {
                json!({"id":wake["id"],"error":{"message":"busy"}})
            };
            peer.backend_message(Side::Codex, response);
            first.agent_tick();
            if !accepted {
                assert_eq!(rx.try_recv().unwrap()["method"], "turn/start");
            }
            assert!(rx.try_recv().is_err() && peer_rx.try_recv().is_err());
        }
    }

    #[test]
    fn desktop_wake_replays_only_uncollected_reports_on_parent_resume() {
        let state = tempfile::tempdir().unwrap();
        let connect = |shared: SharedOrchestration| wake_connection(state.path(), shared);
        let resume =
            |router: &mut Router, rx: &mut mpsc::Receiver<Value>, thread: &str, active: bool| {
                router.forward(
                    Side::Codex,
                    json!({"method":"thread/resume","id":41,"params":{"threadId":thread}}),
                );
                assert_eq!(rx.try_recv().unwrap()["method"], "thread/resume");
                let mut snapshot = full_access_snapshot(thread, "/tmp");
                if active {
                    snapshot["thread"]["status"]["type"] = json!("active");
                }
                router.backend_message(Side::Codex, json!({"id":41, "result":snapshot}));
                router.agent_tick();
            };

        {
            let (mut router, mut rx, _client) = connect(SharedOrchestration::new());
            for (parent, name) in [
                ("parent", "One"),
                ("parent", "Two"),
                ("read", "Collected"),
                ("stop", "Cancelled"),
                ("other", "Unrelated"),
            ] {
                router.threads.insert(parent.into(), Side::Codex);
                router.restore_parent_wakes(parent, false);
                router.agents.active.insert(parent.into(), "busy".into());
                let agent = wake_child(parent, name);
                let id = agent.id.clone();
                router.agents.registry.agents.insert(id.clone(), agent);
                router.mark_agent(&id, "completed", Some("done".into()));
            }
            router.agent_call(
                Side::Codex,
                "read".into(),
                "list_agents".into(),
                json!({}),
                Reply::Dynamic {
                    side: Side::Codex,
                    id: json!("read"),
                },
            );
            assert_eq!(rx.try_recv().unwrap()["id"], "read");
            router.interrupt_descendants("stop");
            router.stop_agents();
            assert!(rx.try_recv().is_err());
        }
        // No implicit replay on startup, unrelated resume, interruption, or
        // collection by the parent. The same report may not wake two windows.
        let shared = SharedOrchestration::new();
        let (mut router, mut rx, _client) = connect(shared.clone());
        router.recover_agents();
        router.agent_tick();
        assert!(rx.try_recv().is_err());
        for parent in ["read", "stop", "parent"] {
            resume(&mut router, &mut rx, parent, parent == "parent");
            assert!(rx.try_recv().is_err());
        }
        let (mut peer, mut peer_rx, _peer_client) = connect(shared);
        resume(&mut peer, &mut peer_rx, "parent", false);
        assert!(peer_rx.try_recv().is_err());
        router.backend_message(
            Side::Codex,
            json!({"method":"turn/completed","params":{
            "threadId":"parent","turn":{"id":"busy","status":"completed","items":[]}}}),
        );
        let wake = rx.try_recv().unwrap();
        assert_eq!(wake["method"], "turn/start");
        let text = wake["params"]["input"][0]["text"].as_str().unwrap();
        assert!(text.contains("One") && text.contains("Two") && !text.contains("Unrelated"));
        router.backend_message(
            Side::Codex,
            json!({"id":wake["id"],"result":{"turn":{"id":"accepted"}}}),
        );
        drop(router);
        // The acknowledgment has reached disk and the live peer.
        resume(&mut peer, &mut peer_rx, "parent", false);
        assert!(peer_rx.try_recv().is_err());
        let (mut after, mut after_rx, _after_client) = connect(SharedOrchestration::new());
        resume(&mut after, &mut after_rx, "parent", false);
        assert!(after_rx.try_recv().is_err());
        resume(&mut after, &mut after_rx, "other", false);
        assert_eq!(after_rx.try_recv().unwrap()["method"], "turn/start");

        // A new window can resume before its predecessor has dropped. If
        // the old connection never got the acknowledgment, the new one
        // delivers it without requiring another resume.
        let (mut next, mut next_rx, _next_client) = connect(after.agents.shared.clone());
        resume(&mut next, &mut next_rx, "other", false);
        assert!(next_rx.try_recv().is_err());
        drop(after);
        next.agent_tick();
        assert_eq!(next_rx.try_recv().unwrap()["method"], "turn/start");
    }

    #[test]
    fn desktop_wake_steers_only_blocking_requests_and_falls_back_on_rejection() {
        for accepted in [true, false] {
            let (client, _client_rx) = mpsc::channel(32);
            let (codex, mut rx) = mpsc::channel(32);
            let mut router = Router::new(client, codex, HashMap::new(), Vec::new());
            let agent = wake_child("parent", "Asker");
            let id = agent.id.clone();
            router.agents.registry.agents.insert(id.clone(), agent);
            router.threads.insert("parent".into(), Side::Codex);
            router.restore_parent_wakes("parent", false);
            router.agents.active.insert("parent".into(), "busy".into());
            router.agent_server_request(
                "nonblocking",
                &id,
                "item/tool/requestUserInput",
                &json!({"isBlocking":false}),
            );
            assert!(rx.try_recv().is_err());
            router.agent_server_request("question", &id, "item/tool/requestUserInput", &json!({}));
            let steer = rx.try_recv().unwrap();
            assert_eq!(steer["method"], "turn/steer");
            assert_eq!(steer["params"]["expectedTurnId"], "busy");
            assert_eq!(steer["params"]["threadId"], "parent");
            assert!(
                steer["params"]["input"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("Asker")
            );
            // Completion may arrive before the steer response.
            router.backend_message(
                Side::Codex,
                json!({"method":"turn/completed","params":{
                "threadId":"parent","turn":{"id":"busy","status":"completed","items":[]}}}),
            );
            assert!(rx.try_recv().is_err());
            let reply = if accepted {
                json!({"id":steer["id"],"result":{"turnId":"busy"}})
            } else {
                json!({"id":steer["id"],"error":{"message":"turn ended"}})
            };
            router.backend_message(Side::Codex, reply);
            router.agent_tick();
            if !accepted {
                assert_eq!(rx.try_recv().unwrap()["method"], "turn/start");
            }
            assert!(rx.try_recv().is_err());
            assert!(router.agents.mailbox.pending_request_for(&id).is_some());
            router.agent_server_request_resolved("question");
            assert!(router.agents.mailbox.pending_request_for(&id).is_none());
        }
    }

    #[test]
    fn backend_disconnect_preserves_another_routers_running_agent() {
        let (client, _client_rx) = mpsc::channel(32);
        let (codex, _codex_rx) = mpsc::channel(32);
        let mut router = Router::new(
            client,
            codex,
            HashMap::from([(Side::Claude, Facade::default())]),
            Vec::new(),
        );
        let state = tempfile::tempdir().unwrap();
        router.agents.registry = Registry::open(state.path().join("agents")).unwrap();
        let owned = uuid::Uuid::new_v4().to_string();
        let foreign = uuid::Uuid::new_v4().to_string();
        for id in [&owned, &foreign] {
            let agent = Agent {
                cloud: None,
                id: id.clone(),
                parent: "parent".into(),
                root: "parent".into(),
                harness: Harness::Claude,
                name: "worker".into(),
                depth: 1,
                thread: json!({"id":id}),
                turn_id: Some("turn".into()),
                status: "running".into(),
                report: None,
                queued: vec![],
                spawn_parent_turn: "parent-turn".into(),
                spawn_item: json!({}),
                owner_pid: std::process::id(),
                archived: false,
                notify_parent: true,
                parent_wake: Default::default(),
                idempotency_key: None,
                spawn_accepted: true,
                worktree: None,
                refusals: vec![],
                started_at: None,
                finished_at: None,
                limit: None,
                sandbox: None,
                stopped_at: None,
                start_generation: 0,
                earlier_turns: vec![],
                unsent: None,
                access: None,
            };
            router.agents.registry.save(&agent).unwrap();
            router.agents.registry.agents.insert(id.clone(), agent);
        }
        router.agents.owned.insert(owned.clone());
        router.agent_backend_failed(Side::Claude);
        let persisted = Registry::open(state.path().join("agents")).unwrap();
        assert_eq!(persisted.agents[&owned].status, "errored");
        assert_eq!(persisted.agents[&foreign].status, "running");
        assert_eq!(persisted.agents[&foreign].turn_id.as_deref(), Some("turn"));
    }

    fn drain_messages(rx: &mut mpsc::Receiver<Value>) -> Vec<Value> {
        let mut out = Vec::new();
        while let Ok(msg) = rx.try_recv() {
            out.push(msg);
        }
        out
    }

    fn full_access_snapshot(thread_id: &str, cwd: &str) -> Value {
        json!({
            "thread": {
                "id": thread_id,
                "cwd": cwd,
                "source": "vscode",
                "parentThreadId": null,
                "modelProvider": "openai",
                "ephemeral": false,
                "createdAt": 1700000000,
                "updatedAt": 1700000000,
                "status": {"type": "idle"}
            },
            "cwd": cwd,
            "model": "gpt-test",
            "reasoningEffort": "medium",
            "approvalPolicy": "on-request",
            "approvalsReviewer": "user",
            "activePermissionProfile": null,
            "sandbox": {"type": "dangerFullAccess"}
        })
    }

    #[test]
    fn in_flight_codex_spawn_holds_raw_thread_started_and_emits_only_decorated_subagent() {
        let (client, mut client_rx) = mpsc::channel(64);
        let (codex, mut codex_rx) = mpsc::channel(64);
        let mut router = Router::new(client, codex, HashMap::new(), Vec::new());

        let cwd = "/tmp";
        let parent = "parent-1";
        let parent_turn = "turn-1";
        let parent_snap = full_access_snapshot(parent, cwd);
        router.remember_agent_snapshot(&parent_snap);
        router.agent_notification(
            Side::Codex,
            &json!({"method": "turn/started", "params": {"threadId": parent, "turn": {"id": parent_turn}}}),
        );

        // Trigger a delegated Codex spawn via dynamic tool call.
        router.agent_call(
            Side::Codex,
            parent.into(),
            "spawn_agent".into(),
            json!({"harness": "codex", "model": "gpt-test", "name": "worker", "message": "do work"}),
            Reply::Dynamic {
                side: Side::Codex,
                id: json!("call-1"),
            },
        );
        let models_req = codex_rx
            .try_recv()
            .expect("router should query model/list before thread/start");
        assert_eq!(models_req["method"], "model/list");
        router.backend_message(
            Side::Codex,
            json!({"id": models_req["id"], "result": {"data": [{"id": "gpt-test"}]}}),
        );
        let start_req = codex_rx
            .try_recv()
            .expect("router should send thread/start to codex");
        assert_eq!(start_req["method"], "thread/start");
        let start_id = start_req["id"].clone();

        // Codex emits raw top-level `thread/started` BEFORE replying to `thread/start`.
        let child = "child-codex-1";
        let child_snap = full_access_snapshot(child, cwd);
        router.backend_message(
            Side::Codex,
            json!({"method": "thread/started", "params": {"thread": child_snap["thread"]}}),
        );

        // Nothing undecorated should have been forwarded to the client yet.
        assert!(
            drain_messages(&mut client_rx).is_empty(),
            "raw top-level thread/started leaked before Step::Started completed"
        );

        // Now deliver the `thread/start` response.
        router.backend_message(Side::Codex, json!({"id": start_id, "result": child_snap}));

        let emitted = drain_messages(&mut client_rx);
        let started_events: Vec<&Value> = emitted
            .iter()
            .filter(|m| m["method"] == "thread/started")
            .collect();
        assert_eq!(
            started_events.len(),
            1,
            "expected exactly one decorated thread/started, got {started_events:?}"
        );
        assert_eq!(started_events[0]["params"]["thread"]["id"], child);
        assert_eq!(
            started_events[0]["params"]["thread"]["parentThreadId"],
            parent
        );
        assert_eq!(
            started_events[0]["params"]["thread"]["source"]["subAgent"]["thread_spawn"]["parent_thread_id"],
            parent
        );
    }

    #[test]
    fn inference_pacing_releases_mcp_launch_after_terminal_events_and_failed_starts() {
        for status in [
            "completed",
            "interrupted",
            "failed",
            "start_error",
            "missing_turn",
            "disconnect",
        ] {
            let (client, _client_rx) = mpsc::channel(64);
            let (codex, mut codex_rx) = mpsc::channel(64);
            let mut router = Router::new(client, codex, HashMap::new(), Vec::new());
            let (reply, _replies) = mpsc::channel(8);
            let cwd = tempfile::tempdir().unwrap();
            let cwd = cwd.path().to_str().unwrap();
            let shared = router.agents.shared.clone();
            let occupied = || {
                shared
                    .pacing_status(
                        PacingHarness::Codex,
                        "external:session",
                        &Default::default(),
                    )
                    .1["occupied"]
                    .as_u64()
                    .unwrap()
            };
            router.external_agent_call(ExternalCall {
                parent: "external:session".into(),
                snapshot: full_access_snapshot("unused", cwd),
                name: "spawn_agent".into(),
                arguments: json!({"harness":"codex","model":"gpt-test","name":"worker","message":"work"}),
                reply: reply.clone(),
            });
            let models = codex_rx.try_recv().unwrap();
            router.backend_message(
                Side::Codex,
                json!({"id":models["id"],"result":{"data":[{"id":"gpt-test"}]}}),
            );
            let start = codex_rx.try_recv().unwrap();
            assert_eq!(start["method"], "thread/start");
            assert_eq!(occupied(), 1);
            router.backend_message(
                Side::Codex,
                json!({"id":start["id"],"result":full_access_snapshot("child", cwd)}),
            );
            let turn = drain_messages(&mut codex_rx)
                .into_iter()
                .find(|msg| msg["method"] == "turn/start")
                .unwrap();
            if status == "missing_turn" {
                router.backend_message(Side::Codex, json!({"id":turn["id"],"result":{}}));
            } else if status == "start_error" {
                router.backend_message(
                    Side::Codex,
                    json!({"id":turn["id"],"error":{"code":-1,"message":"failed"}}),
                );
            } else {
                router.backend_message(
                    Side::Codex,
                    json!({"id":turn["id"],"result":{"turn":{"id":"work"}}}),
                );
                assert_eq!(occupied(), 1);
                if status == "disconnect" {
                    router.agent_backend_failed(Side::Codex);
                } else {
                    router.backend_message(Side::Codex, json!({"method":"turn/completed","params":{"threadId":"child","turn":{"id":"work","status":status,"items":[]}}}));
                }
            }
            assert_eq!(occupied(), 0, "{status}");
            if status == "completed" {
                router.external_agent_call(ExternalCall {
                    parent: "external:session".into(),
                    snapshot: full_access_snapshot("unused", cwd),
                    name: "followup_task".into(),
                    arguments: json!({"agent_id":"child","message":"continue"}),
                    reply,
                });
                let resume = drain_messages(&mut codex_rx)
                    .into_iter()
                    .find(|msg| msg["method"] == "thread/resume")
                    .unwrap();
                assert_eq!(occupied(), 1);
                router.backend_message(
                    Side::Codex,
                    json!({"id":resume["id"],"result":full_access_snapshot("child", cwd)}),
                );
                let turn = drain_messages(&mut codex_rx)
                    .into_iter()
                    .find(|msg| msg["method"] == "turn/start")
                    .unwrap();
                router.backend_message(Side::Codex, json!({
                    "method":"turn/completed",
                    "params":{"threadId":"child","turn":{"id":"work","status":"completed","items":[]}}
                }));
                assert_eq!(occupied(), 1, "late completion during follow-up start");
                router.backend_message(
                    Side::Codex,
                    json!({"id":turn["id"],"result":{"turn":{"id":"next"}}}),
                );
                for (id, remaining) in [("work", 1), ("next", 0)] {
                    router.backend_message(Side::Codex, json!({
                        "method":"turn/completed",
                        "params":{"threadId":"child","turn":{"id":id,"status":"completed","items":[]}}
                    }));
                    assert_eq!(occupied(), remaining);
                }
            }
        }
    }

    #[test]
    fn an_outside_call_keeps_its_own_workspace_and_permissions() {
        let (client, _client_rx) = mpsc::channel(64);
        let (codex, mut codex_rx) = mpsc::channel(64);
        let mut router = Router::new(client, codex, HashMap::new(), Vec::new());
        let (reply, _replies) = mpsc::channel(8);
        let folders = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let [new, old] = folders
            .each_ref()
            .map(|folder| folder.path().to_str().unwrap());
        let call = |router: &mut Router, name: &str, cwd: &str, sandbox: &str, arguments| {
            let mut snapshot = full_access_snapshot("unused", cwd);
            snapshot["sandbox"] = json!({"type":sandbox,"networkAccess":false});
            router.external_agent_call(ExternalCall {
                parent: "external:session".into(),
                snapshot,
                name: name.into(),
                arguments,
                reply: reply.clone(),
            });
        };
        call(
            &mut router,
            "spawn_agent",
            new,
            "readOnly",
            json!({"harness":"codex","model":"gpt-test","name":"worker","message":"work"}),
        );
        let models = codex_rx.try_recv().unwrap();
        assert_eq!(models["method"], "model/list");
        // Another connection of the same session calls before the models arrive.
        call(
            &mut router,
            "list_agents",
            old,
            "dangerFullAccess",
            json!({}),
        );
        router.backend_message(
            Side::Codex,
            json!({"id":models["id"],"result":{"data":[{"id":"gpt-test"}]}}),
        );
        let start = codex_rx.try_recv().unwrap();
        assert_eq!(start["method"], "thread/start");
        assert_eq!(start["params"]["cwd"], new);
        assert_eq!(start["params"]["sandbox"], "read-only");
    }

    #[test]
    fn only_acp_agents_get_past_the_limit_and_do_not_pass_it_on() {
        let (client, _client_rx) = mpsc::channel(256);
        let (codex, mut codex_rx) = mpsc::channel(64);
        let (acp_tx, mut acp_rx) = mpsc::channel(64);
        let acp = crate::local_acp::LocalAcp {
            executable: PathBuf::from("/opt/homebrew/bin/agy"),
            args: vec!["acp".into()],
            provider_id: "agy".into(),
            provider_name: "Antigravity".into(),
            model: "gemini-4-neon*".into(),
            include_models: Vec::new(),
            initialize_timeout_seconds: 60,
            paused: false,
        };
        let facade = Facade {
            sender: Some(acp_tx),
            initialized: true,
            models: Some(vec![json!({"id":"gemini-4-neon"})]),
            ..Facade::default()
        };
        let mut router = Router::new(
            client,
            codex,
            HashMap::from([(Side::Acp(0), facade)]),
            vec![crate::local_acp::HostedAcp::local(acp)],
        );
        let folder = tempfile::tempdir().unwrap();
        let cwd = folder.path().to_str().unwrap();
        let (reply, mut replies) = mpsc::channel(8);
        let spawn = |harness: &str, model: &str, name: &str| json!({"harness":harness,"model":model,"name":name,"message":"work"});
        let outside = |router: &mut Router, acp_full_access: bool, name: &str, arguments: Value| {
            let mut snapshot = full_access_snapshot("unused", cwd);
            snapshot["sandbox"] = json!({"type":"workspaceWrite","writableRoots":[cwd],
                "networkAccess":false,"excludeSlashTmp":false,"excludeTmpdirEnvVar":false});
            snapshot[delegation::ACP_FULL_ACCESS] = json!(acp_full_access);
            router.external_agent_call(ExternalCall {
                parent: "external:session".into(),
                snapshot,
                name: name.into(),
                arguments,
                reply: reply.clone(),
            });
        };
        let start = |router: &mut Router, side, rx: &mut mpsc::Receiver<Value>, model: &str| {
            let models = rx.try_recv().unwrap();
            assert_eq!(models["method"], "model/list");
            router.backend_message(
                side,
                json!({"id":models["id"],"result":{"data":[{"id":model}]}}),
            );
            rx.try_recv().ok()
        };

        // Without the setting, ACP is refused as before.
        let neon = spawn("acp", "gemini-4-neon", "neon");
        outside(&mut router, false, "spawn_agent", neon.clone());
        assert!(start(&mut router, Side::Acp(0), &mut acp_rx, "gemini-4-neon").is_none());
        assert!(replies.try_recv().is_ok());

        // Codex keeps to the workspace, and cannot ask for more.
        outside(
            &mut router,
            true,
            "spawn_agent",
            spawn("codex", "gpt-test", "astra"),
        );
        let astra = start(&mut router, Side::Codex, &mut codex_rx, "gpt-test").unwrap();
        assert_eq!(astra["params"]["sandbox"], "workspace-write");
        let mut wide = spawn("codex", "gpt-test", "wide");
        wide["sandbox"] = json!("danger-full-access");
        outside(&mut router, true, "spawn_agent", wide);
        assert!(start(&mut router, Side::Codex, &mut codex_rx, "gpt-test").is_none());

        // The ACP agent gets full access.
        outside(&mut router, true, "spawn_agent", neon);
        let started = start(&mut router, Side::Acp(0), &mut acp_rx, "gemini-4-neon").unwrap();
        assert_eq!(
            started["params"]["sandboxPolicy"]["type"],
            "dangerFullAccess"
        );
        let mut native = full_access_snapshot("neon-thread", cwd);
        native["thread"]["modelProvider"] = json!("agy");
        router.backend_message(
            Side::Acp(0),
            json!({"id":started["id"],"result":native.clone()}),
        );
        // Its thread is named first.
        let sent: Vec<Value> = std::iter::from_fn(|| acp_rx.try_recv().ok()).collect();
        assert!(sent.iter().any(|message| message["method"] == "turn/start"));

        // What it starts does not, including after a restart from disk.
        let agent = &router.agents.registry.agents["neon-thread"];
        let saved: Agent = serde_json::from_value(json!(agent)).unwrap();
        router
            .agents
            .registry
            .agents
            .insert("neon-thread".into(), saved);
        router.remember_agent_snapshot(&native);
        router.agent_notification(
            Side::Acp(0),
            &json!({"method":"turn/started","params":{"threadId":"neon-thread","turn":{"id":"turn-1"}}}),
        );
        router.agent_call(
            Side::Acp(0),
            "neon-thread".into(),
            "spawn_agent".into(),
            spawn("codex", "gpt-test", "nested"),
            Reply::Dynamic {
                side: Side::Acp(0),
                id: json!("nested"),
            },
        );
        let nested = start(&mut router, Side::Codex, &mut codex_rx, "gpt-test").unwrap();
        assert_eq!(nested["method"], "thread/start");
        assert_eq!(nested["params"]["sandbox"], "workspace-write");
    }

    #[test]
    fn in_flight_acp_and_claude_spawn_suppresses_raw_and_duplicate_thread_started() {
        let (client, mut client_rx) = mpsc::channel(64);
        let (codex, _codex_rx) = mpsc::channel(64);
        let (claude_tx, mut claude_rx) = mpsc::channel(64);
        let (acp_tx, mut acp_rx) = mpsc::channel(64);
        let acp_config = crate::local_acp::LocalAcp {
            executable: PathBuf::from("/opt/homebrew/bin/agy"),
            args: vec!["acp".into()],
            provider_id: "agy".into(),
            provider_name: "Antigravity".into(),
            model: "gemini-4-neon*".into(),
            include_models: Vec::new(),
            initialize_timeout_seconds: 60,
            paused: false,
        };
        let mut facades = HashMap::new();
        facades.insert(
            Side::Claude,
            Facade {
                sender: Some(claude_tx),
                initialized: true,
                models: Some(vec![json!({"id": "claude-opus-4-6"})]),
                ..Facade::default()
            },
        );
        facades.insert(
            Side::Acp(0),
            Facade {
                sender: Some(acp_tx),
                initialized: true,
                models: Some(vec![json!({"id": "gemini-4-neon-high"})]),
                ..Facade::default()
            },
        );
        let mut router = Router::new(
            client,
            codex,
            facades,
            vec![crate::local_acp::HostedAcp::local(acp_config)],
        );

        let cwd = "/tmp";
        let parent = "parent-acp";
        let parent_turn = "turn-acp";
        router.remember_agent_snapshot(&full_access_snapshot(parent, cwd));
        router.agent_notification(
            Side::Codex,
            &json!({"method": "turn/started", "params": {"threadId": parent, "turn": {"id": parent_turn}}}),
        );

        for (harness, model, target_side, rx, child_id, provider) in [
            (
                "claude",
                "claude-opus-4-6",
                Side::Claude,
                &mut claude_rx,
                "child-claude-1",
                "anthropic",
            ),
            (
                "acp",
                "gemini-4-neon-high",
                Side::Acp(0),
                &mut acp_rx,
                "child-agy-1",
                "agy",
            ),
        ] {
            router.agent_call(
                Side::Codex,
                parent.into(),
                "spawn_agent".into(),
                json!({"harness": harness, "model": model, "name": format!("worker-{harness}"), "message": "check"}),
                Reply::Dynamic {
                    side: Side::Codex,
                    id: json!(format!("call-{harness}")),
                },
            );
            let models_req = rx
                .try_recv()
                .expect("router should query model/list on target facade");
            assert_eq!(models_req["method"], "model/list");
            router.backend_message(
                target_side,
                json!({"id": models_req["id"], "result": {"data": [{"id": model}]}}),
            );
            let start_req = rx
                .try_recv()
                .expect("router should send thread/start to target facade");
            assert_eq!(start_req["method"], "thread/start");
            let start_id = start_req["id"].clone();

            let mut snap = full_access_snapshot(child_id, cwd);
            snap["thread"]["source"] = json!("appServer");
            snap["thread"]["modelProvider"] = json!(provider);
            snap["model"] = json!(model);

            // Simulate server.rs returning `thread/start` response first and
            // then emitting a raw `thread/started` notification immediately after.
            router.backend_message(target_side, json!({"id": start_id, "result": snap}));
            router.backend_message(
                target_side,
                json!({"method": "thread/started", "params": {"thread": snap["thread"]}}),
            );

            let emitted = drain_messages(&mut client_rx);
            let started_events: Vec<&Value> = emitted
                .iter()
                .filter(|m| {
                    m["method"] == "thread/started" && m["params"]["thread"]["id"] == child_id
                })
                .collect();
            assert_eq!(
                started_events.len(),
                1,
                "{harness} should emit exactly one decorated thread/started, got {started_events:?}"
            );
            assert_eq!(
                started_events[0]["params"]["thread"]["parentThreadId"],
                parent
            );
            assert_eq!(
                started_events[0]["params"]["thread"]["source"]["subAgent"]["thread_spawn"]["parent_thread_id"],
                parent
            );
        }
    }

    #[test]
    fn concurrent_user_thread_start_flushes_immediately_while_agent_spawn_in_flight() {
        let (client, mut client_rx) = mpsc::channel(64);
        let (codex, mut codex_rx) = mpsc::channel(64);
        let mut router = Router::new(client, codex, HashMap::new(), Vec::new());

        // Hold an in-flight delegated Codex start (simulating another spawn in progress).
        let _guard = router.agents.shared.begin_agent_start(PacingHarness::Codex);

        // User starts a regular Codex thread while the delegated spawn is still in flight.
        router.client_message(json!({
            "id": 42,
            "method": "thread/start",
            "params": {"model": "gpt-test", "cwd": "/tmp"}
        }));
        let forwarded = codex_rx
            .try_recv()
            .expect("user thread/start should forward to codex");
        assert_eq!(forwarded["method"], "thread/start");

        // Codex sends raw `thread/started` for both the user thread and an unrelated child.
        let user_snap = full_access_snapshot("user-thread-1", "/tmp");
        let child_snap = full_access_snapshot("child-still-starting", "/tmp");
        router.backend_message(
            Side::Codex,
            json!({"method": "thread/started", "params": {"thread": user_snap["thread"]}}),
        );
        router.backend_message(
            Side::Codex,
            json!({"method": "thread/started", "params": {"thread": child_snap["thread"]}}),
        );
        assert!(drain_messages(&mut client_rx).is_empty());

        // Once the user's `thread/start` response returns, the user's `thread/started`
        // flushes right before the response, while the child's stays held.
        router.backend_message(Side::Codex, json!({"id": 42, "result": user_snap}));
        let emitted = drain_messages(&mut client_rx);
        assert_eq!(emitted.len(), 2);
        assert_eq!(emitted[0]["method"], "thread/started");
        assert_eq!(emitted[0]["params"]["thread"]["id"], "user-thread-1");
        assert_eq!(emitted[1]["id"], 42);
        assert_eq!(emitted[1]["result"]["thread"]["id"], "user-thread-1");
        assert!(router.agents.has_held_work());
    }

    #[test]
    fn peer_router_syncs_shared_agents_for_notifications_listings_and_search() {
        let shared = SharedOrchestration::new();

        // Desktop router has NO facades connected (tests Bug #2 and Bug #3 together).
        let (desktop_client, mut desktop_client_rx) = mpsc::channel(64);
        let (desktop_codex, mut desktop_codex_rx) = mpsc::channel(64);
        let mut desktop = Router::new(desktop_client, desktop_codex, HashMap::new(), Vec::new());
        desktop.agents.shared = shared.clone();

        // Peer (iOS) starts a Codex subagent on the shared backend.
        let guard = shared.begin_agent_start(PacingHarness::Codex);
        let child_id = "peer-child-1";
        let child_snap = full_access_snapshot(child_id, "/tmp");

        // Shared codex app-server broadcasts raw `thread/started` to Desktop first.
        desktop.backend_message(
            Side::Codex,
            json!({"method": "thread/started", "params": {"thread": child_snap["thread"]}}),
        );
        assert!(
            drain_messages(&mut desktop_client_rx).is_empty(),
            "desktop must hold broadcast thread/started while peer spawn is in flight"
        );

        // Peer publishes the agent and finishes its start guard.
        let peer_agent = Agent {
            cloud: None,
            id: child_id.into(),
            parent: "parent-ios".into(),
            root: "parent-ios".into(),
            harness: Harness::Codex,
            name: "ios-worker".into(),
            depth: 1,
            thread: child_snap["thread"].clone(),
            turn_id: None,
            status: "running".into(),
            report: None,
            queued: vec![],
            spawn_parent_turn: "parent-turn-1".into(),
            spawn_item: json!({}),
            owner_pid: std::process::id(),
            archived: false,
            notify_parent: true,
            parent_wake: Default::default(),
            idempotency_key: None,
            spawn_accepted: true,
            worktree: None,
            refusals: vec![],
            started_at: None,
            finished_at: None,
            limit: None,
            sandbox: None,
            stopped_at: None,
            start_generation: 0,
            earlier_turns: vec![],
            unsent: None,
            access: None,
        };
        shared.publish_agent(peer_agent, Some(99));
        drop(guard);

        // Desktop wakes up and flushes held work -> receives decorated subAgent event.
        desktop.flush_held_agent_work();
        let emitted = drain_messages(&mut desktop_client_rx);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0]["method"], "thread/started");
        assert_eq!(emitted[0]["params"]["thread"]["id"], child_id);
        assert_eq!(
            emitted[0]["params"]["thread"]["parentThreadId"],
            "parent-ios"
        );
        assert_eq!(
            emitted[0]["params"]["thread"]["source"]["subAgent"]["thread_spawn"]["parent_thread_id"],
            "parent-ios"
        );

        // Top-level `thread/list` on Desktop (even with zero facades!) must route through
        // merge/filtering and hide the peer-spawned Codex subagent.
        desktop.client_message(json!({
            "id": 7,
            "method": "thread/list",
            "params": {"limit": 25}
        }));
        let list_req = desktop_codex_rx
            .try_recv()
            .expect("thread/list should query codex via merge");
        assert_eq!(list_req["method"], "thread/list");
        let list_id = list_req["id"].clone();
        desktop.backend_message(
            Side::Codex,
            json!({
                "id": list_id,
                "result": {
                    "data": [
                        full_access_snapshot("regular-chat", "/tmp")["thread"],
                        child_snap["thread"]
                    ],
                    "nextCursor": null
                }
            }),
        );
        let list_replies = drain_messages(&mut desktop_client_rx);
        let list_reply = list_replies
            .iter()
            .find(|m| m["id"] == 7)
            .expect("desktop should receive filtered thread/list reply");
        let ids: Vec<&str> = list_reply["result"]["data"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["id"].as_str())
            .collect();
        assert_eq!(ids, vec!["regular-chat"]);

        // Top-level `thread/search` on Desktop must also hide the peer-spawned subagent.
        desktop.client_message(json!({
            "id": 8,
            "method": "thread/search",
            "params": {"searchTerm": "worker", "limit": 25}
        }));
        let search_req = desktop_codex_rx
            .try_recv()
            .expect("thread/search should query codex via search merge");
        assert_eq!(search_req["method"], "thread/search");
        let search_id = search_req["id"].clone();
        desktop.backend_message(
            Side::Codex,
            json!({
                "id": search_id,
                "result": {
                    "data": [
                        full_access_snapshot("regular-chat", "/tmp")["thread"],
                        child_snap["thread"]
                    ],
                    "nextCursor": null
                }
            }),
        );
        let search_replies = drain_messages(&mut desktop_client_rx);
        let search_reply = search_replies
            .iter()
            .find(|m| m["id"] == 8)
            .expect("desktop should receive filtered thread/search reply");
        let search_ids: Vec<&str> = search_reply["result"]["data"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| list_thread(t)["id"].as_str())
            .collect();
        assert_eq!(search_ids, vec!["regular-chat"]);
    }

    #[test]
    fn rejected_agent_spawn_drops_held_thread_started() {
        let (client, mut client_rx) = mpsc::channel(64);
        let (codex, mut codex_rx) = mpsc::channel(64);
        let mut router = Router::new(client, codex, HashMap::new(), Vec::new());

        let cwd = "/tmp";
        let parent = "parent-reject";
        router.remember_agent_snapshot(&full_access_snapshot(parent, cwd));
        router.agent_notification(
            Side::Codex,
            &json!({"method": "turn/started", "params": {"threadId": parent, "turn": {"id": "turn-r"}}}),
        );

        router.agent_call(
            Side::Codex,
            parent.into(),
            "spawn_agent".into(),
            json!({"harness": "codex", "model": "gpt-test", "name": "worker", "message": "do work"}),
            Reply::Dynamic {
                side: Side::Codex,
                id: json!("call-reject"),
            },
        );
        let models_req = codex_rx.try_recv().unwrap();
        assert_eq!(models_req["method"], "model/list");
        router.backend_message(
            Side::Codex,
            json!({"id": models_req["id"], "result": {"data": [{"id": "gpt-test"}]}}),
        );
        let start_req = codex_rx.try_recv().unwrap();
        assert_eq!(start_req["method"], "thread/start");
        let start_id = start_req["id"].clone();

        // Backend emits raw `thread/started`, then returns mismatched permissions so Step::Started rejects it.
        let mut mismatched = full_access_snapshot("child-rejected", cwd);
        mismatched["approvalPolicy"] = json!("never");
        router.backend_message(
            Side::Codex,
            json!({"method": "thread/started", "params": {"thread": mismatched["thread"]}}),
        );
        router.backend_message(Side::Codex, json!({"id": start_id, "result": mismatched}));

        let emitted = drain_messages(&mut client_rx);
        assert!(
            !emitted.iter().any(|m| m["method"] == "thread/started"),
            "rejected child thread/started must be dropped, got {emitted:?}"
        );
        // The router must also delete the empty unstarted native thread so it
        // cannot remain discoverable on disk or after restart.
        let codex_msgs = drain_messages(&mut codex_rx);
        assert!(
            codex_msgs
                .iter()
                .any(|m| m["method"] == "thread/delete"
                    && m["params"]["threadId"] == "child-rejected"),
            "expected thread/delete for rejected child, got {codex_msgs:?}"
        );
    }

    #[test]
    fn in_flight_start_defers_list_and_search_until_resolved_and_timeout_releases_guard() {
        let shared = SharedOrchestration::new();
        let (client, mut client_rx) = mpsc::channel(64);
        let (codex, mut codex_rx) = mpsc::channel(64);
        let mut router = Router::new(client, codex, HashMap::new(), Vec::new());
        router.agents.shared = shared.clone();

        let cwd = "/tmp";
        let parent = "parent-defer";
        router.remember_agent_snapshot(&full_access_snapshot(parent, cwd));
        router.agent_notification(
            Side::Codex,
            &json!({"method": "turn/started", "params": {"threadId": parent, "turn": {"id": "turn-d"}}}),
        );
        router.agent_call(
            Side::Codex,
            parent.into(),
            "spawn_agent".into(),
            json!({"harness": "codex", "model": "gpt-test", "name": "worker", "message": "do work"}),
            Reply::Dynamic {
                side: Side::Codex,
                id: json!("call-defer"),
            },
        );
        let models_req = codex_rx.try_recv().unwrap();
        router.backend_message(
            Side::Codex,
            json!({"id": models_req["id"], "result": {"data": [{"id": "gpt-test"}]}}),
        );
        let start_req = codex_rx.try_recv().unwrap();
        assert_eq!(start_req["method"], "thread/start");
        assert!(shared.has_in_flight_agent_start(PacingHarness::Codex));

        // While the delegated start is in flight, thread/list and thread/search/stream
        // must be deferred instead of querying Codex before child registration.
        router.client_message(json!({"id": 100, "method": "thread/list", "params": {"limit": 25}}));
        router.client_message(json!({
            "id": 101,
            "method": "thread/search/stream",
            "params": {"searchTerm": "worker", "limit": 25}
        }));
        assert!(
            codex_rx.try_recv().is_err(),
            "list/search must stay deferred while delegated thread/start is in flight"
        );

        // User thread whose `thread/start` response arrives BEFORE its `thread/started`
        // notification must NOT have its `thread/started` held.
        router.client_message(json!({
            "id": 102,
            "method": "thread/start",
            "params": {"model": "gpt-test", "cwd": cwd}
        }));
        let user_start = codex_rx.try_recv().unwrap();
        assert_eq!(user_start["method"], "thread/start");
        let user_snap = full_access_snapshot("user-fast-reply", cwd);
        router.backend_message(Side::Codex, json!({"id": 102, "result": user_snap}));
        router.backend_message(
            Side::Codex,
            json!({"method": "thread/started", "params": {"thread": user_snap["thread"]}}),
        );
        let user_events = drain_messages(&mut client_rx);
        assert!(
            user_events.iter().any(|m| m["method"] == "thread/started"
                && m["params"]["thread"]["id"] == "user-fast-reply"),
            "confirmed user thread/started must not be held, got {user_events:?}"
        );

        // Simulate the delegated spawn call timing out without a backend reply:
        // dropping the Call must immediately release `start_guard` and flush held queries.
        for call in router.agents.pending.values_mut() {
            call.deadline = Instant::now() - Duration::from_secs(1);
        }
        router.agent_tick();
        assert!(
            !shared.has_in_flight_agent_start(PacingHarness::Codex),
            "timed-out spawn must immediately release in_flight_starts guard"
        );
        let flushed_reqs = drain_messages(&mut codex_rx);
        assert!(flushed_reqs.iter().any(|m| m["method"] == "thread/list"));
        assert!(
            flushed_reqs
                .iter()
                .any(|m| m["method"] == "thread/search/stream")
        );
    }

    #[test]
    fn peer_observer_skips_duplicate_completion_and_honors_deletions_without_resurrection() {
        let shared = SharedOrchestration::new();

        let (owner_client, _owner_client_rx) = mpsc::channel(64);
        let (owner_codex, _owner_codex_rx) = mpsc::channel(64);
        let mut owner = Router::new(owner_client, owner_codex, HashMap::new(), Vec::new());
        owner.agents.shared = shared.clone();
        owner.agents.connection_id = shared.next_connection_id();

        let (peer_client, _peer_client_rx) = mpsc::channel(64);
        let (peer_codex, mut peer_codex_rx) = mpsc::channel(64);
        let mut peer = Router::new(peer_client, peer_codex, HashMap::new(), Vec::new());
        peer.agents.shared = shared.clone();
        peer.agents.connection_id = shared.next_connection_id();

        let child_id = "child-owned-1";
        let agent = Agent {
            cloud: None,
            id: child_id.into(),
            parent: "parent-shared".into(),
            root: "parent-shared".into(),
            harness: Harness::Codex,
            name: "worker".into(),
            depth: 1,
            thread: full_access_snapshot(child_id, "/tmp")["thread"].clone(),
            turn_id: Some("turn-c1".into()),
            status: "running".into(),
            report: None,
            queued: vec![],
            spawn_parent_turn: "turn-p1".into(),
            spawn_item: json!({}),
            owner_pid: std::process::id(),
            archived: false,
            notify_parent: true,
            parent_wake: Default::default(),
            idempotency_key: None,
            spawn_accepted: true,
            worktree: None,
            refusals: vec![],
            started_at: None,
            finished_at: None,
            limit: None,
            sandbox: None,
            stopped_at: None,
            start_generation: 0,
            earlier_turns: vec![],
            unsent: None,
            access: None,
        };
        owner
            .agents
            .registry
            .agents
            .insert(child_id.into(), agent.clone());
        owner.agents.owned.insert(child_id.into());
        owner.publish_agent_update(agent.clone(), true);

        // Peer syncs the running child and has parent tracked as idle.
        peer.sync_shared_agents();
        peer.threads.insert("parent-shared".into(), Side::Codex);
        assert!(peer.agents.registry.agents.contains_key(child_id));
        assert!(!peer.agents.owned.contains(child_id));

        // Peer observes `turn/completed` on the shared backend: it must NOT mark
        // the agent completed or dispatch a duplicate parent wake.
        peer.agent_notification(
            Side::Codex,
            &json!({
                "method": "turn/completed",
                "params": {
                    "threadId": child_id,
                    "turn": {"id": "turn-c1", "status": "completed", "items": []}
                }
            }),
        );
        assert_eq!(peer.agents.registry.agents[child_id].status, "running");
        assert!(
            peer_codex_rx.try_recv().is_err(),
            "peer observer must not dispatch duplicate wake turns"
        );

        // Owner marks it completed; then peer deletes it -> owner must honor deletion,
        // and a stale publish cannot resurrect the deleted agent.
        owner.mark_agent(child_id, "completed", Some("done".into()));
        peer.agent_thread_deleted(child_id);
        owner.sync_shared_agents();
        assert!(!owner.agents.registry.agents.contains_key(child_id));
        assert!(!owner.agents.owned.contains(child_id));
        assert!(
            shared
                .publish_agent(agent, Some(owner.agents.connection_id))
                .is_none()
        );
    }

    #[test]
    fn delegated_facade_resume_and_native_search_cursor_work_after_shared_sync() {
        let shared = SharedOrchestration::new();
        let (client, mut client_rx) = mpsc::channel(64);
        let (codex, mut codex_rx) = mpsc::channel(64);
        let (acp_tx, mut acp_rx) = mpsc::channel(64);
        let acp_config = crate::local_acp::LocalAcp {
            executable: PathBuf::from("/opt/homebrew/bin/agy"),
            args: vec!["acp".into()],
            provider_id: "agy".into(),
            provider_name: "Antigravity".into(),
            model: "gemini-4-neon*".into(),
            include_models: Vec::new(),
            initialize_timeout_seconds: 60,
            paused: false,
        };
        let mut facades = HashMap::new();
        facades.insert(
            Side::Acp(0),
            Facade {
                sender: Some(acp_tx),
                initialized: true,
                models: Some(vec![json!({"id": "gemini-4-neon-high"})]),
                ..Facade::default()
            },
        );
        let mut desktop = Router::new(
            client,
            codex,
            facades,
            vec![crate::local_acp::HostedAcp::local(acp_config)],
        );
        desktop.agents.shared = shared.clone();
        desktop.agents.connection_id = shared.next_connection_id();
        desktop.request_cua_catalog();
        let cua_status = codex_rx.try_recv().unwrap();
        assert_eq!(cua_status["method"], "mcpServerStatus/list");
        desktop.backend_message(
            Side::Codex,
            json!({"id": cua_status["id"], "result": {"data": [], "nextCursor": null}}),
        );

        // Peer spawns an ACP (`agy`) child; Desktop hasn't seen it yet.
        let child_id = "child-agy-peer";
        let mut child_thread = full_access_snapshot(child_id, "/tmp")["thread"].clone();
        child_thread["modelProvider"] = json!("agy");
        let acp_agent = Agent {
            cloud: None,
            id: child_id.into(),
            parent: "parent-1".into(),
            root: "parent-1".into(),
            harness: Harness::Acp,
            name: "neon-worker".into(),
            depth: 1,
            thread: child_thread,
            turn_id: None,
            status: "completed".into(),
            report: Some("ok".into()),
            queued: vec![],
            spawn_parent_turn: "turn-1".into(),
            spawn_item: json!({}),
            owner_pid: std::process::id(),
            archived: false,
            notify_parent: true,
            parent_wake: Default::default(),
            idempotency_key: None,
            spawn_accepted: true,
            worktree: None,
            refusals: vec![],
            started_at: None,
            finished_at: None,
            limit: None,
            sandbox: None,
            stopped_at: None,
            start_generation: 0,
            earlier_turns: vec![],
            unsent: None,
            access: None,
        };
        shared.publish_agent(acp_agent, Some(999));

        // Desktop opens the ACP child via `thread/resume` carrying Desktop's
        // default Codex model: router must sync shared agents first, skip
        // cross-provider model rejection, strip Desktop's model, and route to ACP.
        desktop.client_message(json!({
            "id": 55,
            "method": "thread/resume",
            "params": {"threadId": child_id, "model": "gpt-6.3-astra", "cwd": "/tmp"}
        }));
        let forwarded = acp_rx
            .try_recv()
            .expect("delegated ACP thread/resume must route to ACP without model mismatch");
        assert_eq!(forwarded["method"], "thread/resume");
        assert_eq!(forwarded["params"]["threadId"], child_id);
        assert!(forwarded["params"].get("model").is_none());
        assert!(drain_messages(&mut client_rx).is_empty());

        // Zero-facade router with a known agent must accept a pre-existing raw
        // native Codex search cursor rather than failing with invalid merged cursor.
        let (c2, _c2_rx) = mpsc::channel(64);
        let (codex2, mut codex2_rx) = mpsc::channel(64);
        let mut codex_only = Router::new(c2, codex2, HashMap::new(), Vec::new());
        codex_only.agents.shared = shared;
        codex_only.client_message(json!({
            "id": 56,
            "method": "thread/search",
            "params": {"searchTerm": "hello", "cursor": "raw-native-cursor-1", "limit": 25}
        }));
        let search_req = codex2_rx
            .try_recv()
            .expect("raw native search cursor should pass through to Codex");
        assert_eq!(search_req["method"], "thread/search");
        assert_eq!(search_req["params"]["cursor"], "raw-native-cursor-1");
        assert!(is_agent_list_cursor("claudex-agents-list:abc"));
        let _ = codex_rx.try_recv();
    }

    #[test]
    fn wake_user_messages_swap_to_subagent_activity_on_live_and_history() {
        let (client, mut client_rx) = mpsc::channel(64);
        let (codex, _codex_rx) = mpsc::channel(64);
        let mut router = Router::new(client, codex, HashMap::new(), Vec::new());

        let single_wake = "Delegated agent \"Async Reviewer\" (child-rev-1) finished (completed). Read its report with comradex_agents wait_agent {\"agent_id\":\"child-rev-1\",\"timeout_ms\":0} or list_agents.";
        let multi_wake = "Delegated agent updates:\n- \"Worker One\" (child-1): finished (completed)\n- \"Worker Two\" (child-2): blocked on approval request (exec, id req-9)\nRead updated statuses and reports with comradex_agents list_agents or wait_agent.";

        // Live item/started + item/completed for a single wake -> 1 subAgentActivity.
        for method in ["item/started", "item/completed"] {
            router.backend_message(
                Side::Codex,
                json!({
                    "method": method,
                    "params": {
                        "threadId": "parent-1",
                        "turnId": "turn-wake-1",
                        "item": {
                            "id": "wake-item-1",
                            "type": "userMessage",
                            "content": [{"type": "text", "text": single_wake, "text_elements": []}]
                        }
                    }
                }),
            );
        }
        // Live item/started for a coalesced 2-entry wake -> 2 subAgentActivity notifications.
        router.backend_message(
            Side::Codex,
            json!({
                "method": "item/started",
                "params": {
                    "threadId": "parent-1",
                    "turnId": "turn-wake-2",
                    "item": {
                        "id": "wake-item-2",
                        "type": "userMessage",
                        "content": [{"type": "text", "text": multi_wake, "text_elements": []}]
                    }
                }
            }),
        );
        let live = drain_messages(&mut client_rx);
        assert_eq!(live.len(), 4);
        assert_eq!(live[0]["method"], "item/started");
        assert_eq!(live[0]["params"]["item"]["type"], "subAgentActivity");
        assert_eq!(live[0]["params"]["item"]["agentThreadId"], "child-rev-1");
        assert_eq!(
            live[0]["params"]["item"]["agentPath"],
            "/root/Async Reviewer"
        );
        assert_eq!(live[0]["params"]["item"]["kind"], "completed");
        assert_eq!(live[1]["method"], "item/completed");
        assert_eq!(live[1]["params"]["item"]["type"], "subAgentActivity");
        assert_eq!(live[2]["params"]["item"]["id"], "wake-item-2:subagent:0");
        assert_eq!(live[2]["params"]["item"]["agentThreadId"], "child-1");
        assert_eq!(live[3]["params"]["item"]["id"], "wake-item-2:subagent:1");
        assert_eq!(live[3]["params"]["item"]["kind"], "interacted");

        // History decoration (`thread/read` / `thread/turns/list`) rewrites wake
        // userMessage items identically while leaving ordinary user messages intact.
        let mut history = json!({
            "id": 9,
            "result": {
                "thread": {
                    "id": "parent-1",
                    "turns": [
                        {
                            "id": "turn-user",
                            "items": [
                                {"id": "u1", "type": "userMessage", "content": [{"type": "text", "text": "real user prompt"}]}
                            ]
                        },
                        {
                            "id": "turn-wake-2",
                            "items": [
                                {"id": "wake-item-2", "type": "userMessage", "content": [{"type": "text", "text": multi_wake, "text_elements": []}]},
                                {"id": "a1", "type": "agentMessage", "text": "Here is the summary."}
                            ]
                        }
                    ]
                }
            }
        });
        router.decorate_agent_message(&mut history);
        let turns = history["result"]["thread"]["turns"].as_array().unwrap();
        assert_eq!(turns[0]["items"][0]["type"], "userMessage");
        assert_eq!(turns[1]["items"].as_array().unwrap().len(), 3);
        assert_eq!(turns[1]["items"][0]["type"], "subAgentActivity");
        assert_eq!(turns[1]["items"][0]["id"], "wake-item-2:subagent:0");
        assert_eq!(turns[1]["items"][1]["type"], "subAgentActivity");
        assert_eq!(turns[1]["items"][1]["id"], "wake-item-2:subagent:1");
        assert_eq!(turns[1]["items"][2]["type"], "agentMessage");
    }

    #[test]
    fn delegation_list_allows_new_and_resolved_questions_and_finished_reports() {
        let (client, _client_rx) = mpsc::channel(64);
        let (codex, _codex_rx) = mpsc::channel(64);
        let mut router = Router::new(client, codex, HashMap::new(), Vec::new());
        let child: Agent = serde_json::from_value(json!({
            "id":"child", "parent":"parent", "root":"parent", "harness":"codex",
            "name":"worker", "depth":1, "thread":{}, "turn_id":"work", "status":"running",
            "queued":[], "spawn_parent_turn":"initial", "spawn_item":{}, "owner_pid":1,
            "archived":false, "notify_parent":false
        }))
        .unwrap();
        assert!(child.wakes_parent());
        router.agents.registry.agents.insert("child".into(), child);
        router
            .agents
            .active
            .insert("parent".into(), "current".into());
        assert!(!router.repeated_agent_list("parent"));
        assert!(router.repeated_agent_list("parent"));
        router.agent_server_request(
            "question",
            "child",
            "item/commandExecution/requestApproval",
            &json!({}),
        );
        assert!(!router.repeated_agent_list("parent"));
        assert!(router.repeated_agent_list("parent"));
        router.agent_server_request_resolved("question");
        assert!(!router.repeated_agent_list("parent"));
        router.mark_agent("child", "completed", Some("done".into()));
        assert!(!router.repeated_agent_list("parent"));
        assert!(!router.repeated_agent_list("parent"));
    }

    #[test]
    fn delegation_pages_timestamps_model_agent_path_spawn_status_and_collab_items() {
        let (client, mut client_rx) = mpsc::channel(64);
        let (codex, _codex_rx) = mpsc::channel(64);
        let mut router = Router::new(client, codex, HashMap::new(), Vec::new());

        let child_id = "child-enrich-1";
        let agent = Agent {
            cloud: None,
            id: child_id.into(),
            parent: "parent-1".into(),
            root: "parent-1".into(),
            depth: 1,
            name: "Async Reviewer".into(),
            harness: Harness::Claude,
            status: "running".into(),
            turn_id: Some("ct-1".into()),
            report: None,
            queued: vec![],
            spawn_parent_turn: "turn-spawn".into(),
            owner_pid: std::process::id(),
            archived: false,
            spawn_item: json!({
                "type": "collabAgentToolCall",
                "id": "call-spawn-1",
                "tool": "spawnAgent",
                "status": "completed",
                "senderThreadId": "parent-1",
                "receiverThreadIds": [child_id],
                "prompt": "Review diff",
                "model": "claude-opus-4-7",
                "reasoningEffort": "high",
                "agentsStates": {child_id: {"status": "running", "message": null}},
            }),
            thread: json!({
                "id": child_id,
                "model": "claude-opus-4-7",
                "reasoningEffort": "high",
                "status": {"type": "active", "activeFlags": []},
            }),
            worktree: None,
            refusals: vec![],
            started_at: None,
            finished_at: None,
            limit: None,
            sandbox: None,
            stopped_at: None,
            start_generation: 0,
            earlier_turns: vec![],
            unsent: None,
            access: None,
            notify_parent: true,
            parent_wake: Default::default(),
            idempotency_key: None,
            spawn_accepted: true,
        };
        // Decorated child thread carries aligned agent_path.
        let mut decorated_thread = agent.thread.clone();
        agent.decorate(&mut decorated_thread);
        assert_eq!(
            decorated_thread["source"]["subAgent"]["thread_spawn"]["agent_path"],
            "/root/Async Reviewer"
        );
        router.agents.registry.agents.insert(child_id.into(), agent);

        // mark_agent updates spawn_item's agentsStates to terminal status + report.
        router.mark_agent(child_id, "completed", Some("LGTM".into()));
        let updated = &router.agents.registry.agents[child_id];
        assert_eq!(
            updated.spawn_item["agentsStates"][child_id],
            json!({"status": "completed", "message": "LGTM"})
        );

        let single_wake = format!(
            "Delegated agent \"Async Reviewer\" ({child_id}) finished (completed). Read its report with comradex_agents wait_agent {{\"agent_id\":\"{child_id}\",\"timeout_ms\":0}} or list_agents."
        );

        // thread/items/list rewrites wake userMessage -> subAgentActivity, preserves
        // timestamps, and enriches model + reasoningEffort from the registry.
        let mut items_list = json!({
            "id": 10,
            "result": {
                "data": [{
                    "turnId": "turn-wake",
                    "startedAtMs": 1000,
                    "completedAtMs": 1005,
                    "item": {
                        "id": "wake-1",
                        "type": "userMessage",
                        "startedAtMs": 1000,
                        "completedAtMs": 1005,
                        "content": [{"type": "text", "text": single_wake, "text_elements": []}]
                    }
                }]
            }
        });
        router.decorate_agent_pages("thread/items/list", &json!({}), &mut items_list);
        let entry = &items_list["result"]["data"][0];
        assert_eq!(entry["item"]["type"], "subAgentActivity");
        assert_eq!(entry["item"]["startedAtMs"], 1000);
        assert_eq!(entry["item"]["completedAtMs"], 1005);
        assert_eq!(entry["item"]["model"], "claude-opus-4-7");
        assert_eq!(entry["item"]["reasoningEffort"], "high");

        // thread/timeline/list rewrites wake userMessage -> subAgentActivity.
        let mut timeline = json!({
            "id": 11,
            "result": {
                "data": [{
                    "type": "item",
                    "position": 1,
                    "turnId": "turn-wake",
                    "item": {
                        "id": "wake-1",
                        "type": "userMessage",
                        "content": [{"type": "text", "text": single_wake, "text_elements": []}]
                    }
                }]
            }
        });
        router.decorate_agent_pages("thread/timeline/list", &json!({}), &mut timeline);
        assert_eq!(
            timeline["result"]["data"][0]["item"]["type"],
            "subAgentActivity"
        );
        assert_eq!(
            timeline["result"]["data"][0]["item"]["model"],
            "claude-opus-4-7"
        );

        // thread/searchOccurrences drops synthetic wake snippets while keeping user matches.
        let mut occ = json!({
            "id": 12,
            "result": {
                "data": [
                    {"turnId": "t1", "itemId": "wake-1", "snippet": single_wake},
                    {"turnId": "t2", "itemId": "u1", "snippet": "Please check the Async Reviewer results."}
                ]
            }
        });
        router.decorate_agent_pages("thread/searchOccurrences", &json!({}), &mut occ);
        assert_eq!(occ["result"]["data"].as_array().unwrap().len(), 1);
        assert_eq!(occ["result"]["data"][0]["itemId"], "u1");

        // Non-spawn delegation call (wait_agent) emits native collabAgentToolCall
        // item/started + item/completed and populates decorate_agent_turn.
        router
            .agents
            .active
            .insert("parent-1".into(), "turn-wait".into());
        let (reply_tx, mut reply_rx) = mpsc::channel(4);
        router.agent_call(
            Side::Codex,
            "parent-1".into(),
            "wait_agent".into(),
            json!({"agent_id": child_id, "timeout_ms": 0}),
            Reply::Mcp {
                id: json!(99),
                sender: reply_tx,
            },
        );
        let _ = reply_rx.try_recv().expect("wait_agent reply");
        let events = drain_messages(&mut client_rx);
        let started = events
            .iter()
            .find(|e| e["method"] == "item/started" && e["params"]["item"]["tool"] == "wait")
            .expect("wait collab item/started");
        assert_eq!(started["params"]["item"]["status"], "inProgress");
        let completed = events
            .iter()
            .find(|e| e["method"] == "item/completed" && e["params"]["item"]["tool"] == "wait")
            .expect("wait collab item/completed");
        assert_eq!(completed["params"]["item"]["status"], "completed");
        assert_eq!(
            completed["params"]["item"]["agentsStates"][child_id]["status"],
            "completed"
        );
        assert_eq!(
            completed["params"]["item"]["agentsStates"][child_id]["message"],
            "LGTM"
        );

        let mut turn_reload = json!({"id": "turn-wait", "items": []});
        router.decorate_agent_turn(&mut turn_reload);
        assert!(
            turn_reload["items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["type"] == "collabAgentToolCall" && item["tool"] == "wait")
        );

        // `notLoaded` turns must keep `items` empty.
        let mut not_loaded = json!({"id": "turn-wait", "itemsView": "notLoaded", "items": []});
        router.decorate_agent_turn(&mut not_loaded);
        assert!(not_loaded["items"].as_array().unwrap().is_empty());

        // Cross-tree target lookup must not emit collab items or leak state.
        router
            .agents
            .active
            .insert("other-parent".into(), "turn-other".into());
        let (bad_tx, mut bad_rx) = mpsc::channel(4);
        router.agent_call(
            Side::Codex,
            "other-parent".into(),
            "wait_agent".into(),
            json!({"agent_id": child_id, "timeout_ms": 0}),
            Reply::Mcp {
                id: json!(100),
                sender: bad_tx,
            },
        );
        let _ = bad_rx.try_recv().expect("unauthorized wait_agent reply");
        assert!(drain_messages(&mut client_rx).is_empty());

        // Synthetic subagent IDs round-trip through prepare_agent_items_read + decorate_agent_pages.
        let multi_wake = "Delegated agent updates:\n- \"Worker One\" (child-1): finished (completed)\n- \"Worker Two\" (child-2): blocked on approval request (exec, id req-9)\nRead updated statuses and reports with comradex_agents list_agents or wait_agent.";
        let mut req = json!({
            "id": 13,
            "method": "thread/items/read",
            "params": {"threadId": "parent-1", "turnId": "t-w", "itemIds": ["wake-multi:subagent:1"]}
        });
        let orig_params = req["params"].clone();
        router.prepare_agent_items_read(&mut req);
        assert_eq!(req["params"]["itemIds"], json!(["wake-multi"]));
        let mut read_resp = json!({
            "id": 13,
            "result": {
                "data": [{
                    "turnId": "t-w",
                    "item": {
                        "id": "wake-multi",
                        "type": "userMessage",
                        "content": [{"type": "text", "text": multi_wake, "text_elements": []}]
                    }
                }]
            }
        });
        router.decorate_agent_pages("thread/items/read", &orig_params, &mut read_resp);
        let read_data = read_resp["result"]["data"].as_array().unwrap();
        assert_eq!(read_data.len(), 1);
        assert_eq!(read_data[0]["item"]["id"], "wake-multi:subagent:1");
        assert_eq!(read_data[0]["item"]["agentThreadId"], "child-2");

        // Multi-wake timeline expansion renumbers positions monotonically without duplicates.
        let mut multi_tl = json!({
            "id": 14,
            "result": {
                "data": [
                    {"type": "item", "position": 5, "turnId": "t-w", "item": {
                        "id": "wake-multi", "type": "userMessage",
                        "content": [{"type": "text", "text": multi_wake, "text_elements": []}]
                    }},
                    {"type": "turnCompleted", "position": 6, "turnId": "t-w", "status": "completed"}
                ]
            }
        });
        router.decorate_agent_pages("thread/timeline/list", &json!({}), &mut multi_tl);
        let tl_positions: Vec<u64> = multi_tl["result"]["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["position"].as_u64().unwrap())
            .collect();
        assert_eq!(tl_positions, vec![5 * 1024, 5 * 1024 + 1, 6 * 1024]);
        // Adjacent page starting at raw position 7 stays strictly greater with no collision.
        let mut next_tl = json!({
            "id": 140,
            "result": {
                "data": [{"type": "turnStarted", "position": 7, "turn_id": "t-next"}]
            }
        });
        router.decorate_agent_pages("thread/timeline/list", &json!({}), &mut next_tl);
        assert!(
            next_tl["result"]["data"][0]["position"].as_u64().unwrap()
                > *tl_positions.last().unwrap()
        );

        // Non-wake ordinary item whose ID is requested via a fake `:subagent:0`
        // suffix must NOT leak the unrelated base item back.
        let mut spoof_req = json!({
            "id": 141,
            "method": "thread/items/read",
            "params": {"threadId": "parent-1", "turnId": "t-w", "itemIds": ["ordinary-1:subagent:0"]}
        });
        let spoof_orig = spoof_req["params"].clone();
        router.prepare_agent_items_read(&mut spoof_req);
        let mut spoof_resp = json!({
            "id": 141,
            "result": {
                "data": [{
                    "turnId": "t-w",
                    "item": {"id": "ordinary-1", "type": "agentMessage", "text": "hello"}
                }]
            }
        });
        router.decorate_agent_pages("thread/items/read", &spoof_orig, &mut spoof_resp);
        assert!(spoof_resp["result"]["data"].as_array().unwrap().is_empty());

        // itemsRevision reflects delegation state mutations, and transient statuses map cleanly.
        assert_eq!(collab_agent_status("starting"), "pendingInit");
        assert_eq!(collab_agent_status("interrupting"), "running");
        let mut rev_a = json!({"id": 15, "result": {"data": [], "itemsRevision": "1:abcd"}});
        router.decorate_agent_pages(
            "thread/turns/list",
            &json!({"threadId": "parent-1"}),
            &mut rev_a,
        );
        let rev_before = rev_a["result"]["itemsRevision"]
            .as_str()
            .unwrap()
            .to_owned();
        router.mark_agent(child_id, "errored", Some("boom".into()));
        let mut rev_b = json!({"id": 16, "result": {"data": [], "itemsRevision": "1:abcd"}});
        router.decorate_agent_pages(
            "thread/turns/list",
            &json!({"threadId": "parent-1"}),
            &mut rev_b,
        );
        assert_ne!(
            rev_before,
            rev_b["result"]["itemsRevision"].as_str().unwrap()
        );

        // Router forwards facade thread/sample/textDelta when a matching sample is in flight.
        router.forwarded.insert(
            (Side::Claude, id_key(&json!("sample-42"))),
            Forwarded {
                method: "thread/sample".into(),
                params: json!({"threadId": "parent-1"}),
                delegation_scope: None,
                cua_config: None,
            },
        );
        router.backend_message(
            Side::Claude,
            json!({"method": "thread/sample/textDelta", "params": {"requestId": "sample-42", "delta": "hi"}}),
        );
        let sample_events = drain_messages(&mut client_rx);
        assert_eq!(sample_events.len(), 1);
        assert_eq!(sample_events[0]["method"], "thread/sample/textDelta");
        assert_eq!(sample_events[0]["params"]["delta"], "hi");
    }
}
