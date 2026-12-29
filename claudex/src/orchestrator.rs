//! Orchestration state: event-driven parent wakeups, blocked-request tracking,
//! control-lane classification, shared cross-connection launch reservations,
//! and pool-aware fan-out pacing.
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::delegation::{Agent, ParentWake};

pub const MAX_RUNNING_DEFAULT: usize = 10;
const DEFAULT_PRESSURE_COOLDOWN: Duration = Duration::from_secs(15);
const WAKE_RETRY_DELAY: Duration = Duration::from_secs(2);
const WAKE_ACCEPT_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_WAKE_ATTEMPTS: u8 = 3;

/// Execution priority lane for router requests.
/// Control operations (`turn/interrupt`) bypass global catalog blocks and
/// unrelated queued turns so a slow turn or discovery fetch never starves Stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    Control,
    Turn,
}

/// Classify a client JSON-RPC method into its execution lane.
pub fn request_lane(method: &str) -> Lane {
    match method {
        "turn/interrupt" => Lane::Control,
        _ => Lane::Turn,
    }
}

/// Harness identifier used by pacing and shared admission state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PacingHarness {
    Codex,
    Claude,
    Acp,
}

/// Live health summary for one Comradex account pool.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessPoolHealth {
    pub total_accounts: usize,
    /// Accounts able to serve existing sessions (including those softly backed
    /// off for fresh admissions).
    pub available_accounts: usize,
    /// Accounts immediately eligible for fresh admissions (available and NOT in
    /// capacity backoff).
    pub fresh_available_accounts: usize,
    pub backoff_accounts: usize,
    pub quota_limited_accounts: usize,
    pub inflight_requests: u64,
}

/// Lightweight, process-local snapshot pushed from Comradex's account-pooling
/// relay into hosted desktop routers. Only populated for harnesses whose relay
/// listener is actually configured; `total_accounts == 0` means unpooled.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolPressureSnapshot {
    pub codex: HarnessPoolHealth,
    pub claude: HarnessPoolHealth,
}

impl PoolPressureSnapshot {
    pub fn for_harness(&self, harness: PacingHarness) -> Option<&HarnessPoolHealth> {
        let health = match harness {
            PacingHarness::Codex => &self.codex,
            PacingHarness::Claude => &self.claude,
            PacingHarness::Acp => return None,
        };
        (health.total_accounts > 0).then_some(health)
    }
}

/// Kind of pending native server request blocking a child thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PendingRequestKind {
    Approval,
    UserInput,
    Elicitation,
}

impl PendingRequestKind {
    /// Classify a backend server request. Respects the protocol's `isBlocking`
    /// flag so non-blocking prompts never trigger blocked-child escalation.
    pub fn classify(method: &str, params: &Value) -> Option<Self> {
        if params.get("isBlocking").and_then(Value::as_bool) == Some(false) {
            return None;
        }
        let lower = method.to_ascii_lowercase();
        if lower.contains("approval") {
            Some(Self::Approval)
        } else if lower.contains("requestuserinput") || lower.contains("user_input") {
            Some(Self::UserInput)
        } else if lower.contains("elicitation") {
            Some(Self::Elicitation)
        } else {
            None
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Approval => "approval",
            Self::UserInput => "user input",
            Self::Elicitation => "elicitation",
        }
    }
}

/// A live server request emitted by a backend and awaiting client resolution.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRequest {
    pub request_id: String,
    pub thread_id: String,
    pub method: String,
    pub kind: PendingRequestKind,
}

impl PendingRequest {
    pub fn to_json(&self) -> Value {
        json!({
            "request_id": self.request_id,
            "method": self.method,
            "kind": self.kind,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WakeKind {
    Completion {
        status: String,
        turn_id: Option<String>,
    },
    BlockedRequest {
        request_id: String,
        kind: PendingRequestKind,
        method: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WakeEntry {
    pub key: String,
    pub agent_id: String,
    pub agent_name: String,
    pub kind: WakeKind,
}

/// Concrete parent wake turn ready to be dispatched to the parent's backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WakeDispatch {
    pub parent: String,
    pub message: String,
    pub generation: u64,
    pub attempt_id: u64,
}

/// Incoming native server request metadata for blocked-child escalation.
#[derive(Clone, Copy, Debug)]
pub struct ServerRequestInfo<'a> {
    pub request_id: &'a str,
    pub thread_id: &'a str,
    pub method: &'a str,
    pub params: &'a Value,
}

/// Minimal agent view needed by wake transitions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildSummary<'a> {
    pub id: &'a str,
    pub parent: &'a str,
    pub name: &'a str,
    pub status: &'a str,
    pub turn_id: Option<&'a str>,
    pub notify_parent: bool,
}

/// Whether a new delegated launch is admitted under current pool + error pressure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LaunchAdmission {
    Allow,
    Deny(String),
}

#[derive(Clone, Debug)]
struct HarnessPressure {
    limit: usize,
    cooldown_until: Instant,
    consecutive_successes: usize,
}

/// Adaptive AIMD launch pacer combining live Comradex pool health and local
/// rate-limit/overload turn errors.
#[derive(Clone, Debug)]
pub struct LaunchPacer {
    max_running: usize,
    cooldown: Duration,
    pressure: BTreeMap<PacingHarness, HarnessPressure>,
}

impl Default for LaunchPacer {
    fn default() -> Self {
        Self::new(MAX_RUNNING_DEFAULT, DEFAULT_PRESSURE_COOLDOWN)
    }
}

impl LaunchPacer {
    pub fn new(max_running: usize, cooldown: Duration) -> Self {
        Self {
            max_running: max_running.max(1),
            cooldown,
            pressure: BTreeMap::new(),
        }
    }

    /// Detect rate-limit, overload, or quota exhaustion errors using explicit
    /// provider/HTTP error signatures rather than loose prose substrings.
    pub fn is_pressure_error(message: &str) -> bool {
        let lower = message.to_ascii_lowercase();
        lower.contains("http 429")
            || lower.contains("status 429")
            || lower.contains("status: 429")
            || lower.contains("429 too many requests")
            || lower.contains("too many requests")
            || lower.contains("http 529")
            || lower.contains("status 529")
            || lower.contains("api_error_529")
            || lower.contains("rate_limit")
            || lower.contains("rate limit exceeded")
            || lower.contains("serveroverloaded")
            || lower.contains("server_is_overloaded")
            || lower.contains("server is overloaded")
            || lower.contains("overloaded_error")
            || lower.contains("usage_limit")
            || lower.contains("usage limit reached")
            || lower.contains("quota exceeded")
            || lower.contains("insufficient capacity")
            || lower.contains("at capacity")
    }

    pub fn record_error(&mut self, harness: PacingHarness, message: &str, now: Instant) -> bool {
        if !Self::is_pressure_error(message) {
            return false;
        }
        let next_limit = match self.pressure.get(&harness) {
            Some(current) => (current.limit / 2).max(1),
            None => (self.max_running / 2).max(1),
        };
        self.pressure.insert(
            harness,
            HarnessPressure {
                limit: next_limit,
                cooldown_until: now + self.cooldown,
                consecutive_successes: 0,
            },
        );
        true
    }

    pub fn record_success(&mut self, harness: PacingHarness, now: Instant) {
        let Some(state) = self.pressure.get_mut(&harness) else {
            return;
        };
        if now < state.cooldown_until {
            return;
        }
        state.consecutive_successes += 1;
        if state.consecutive_successes >= 2 {
            state.consecutive_successes = 0;
            state.limit = (state.limit + 1).min(self.max_running);
            if state.limit >= self.max_running {
                self.pressure.remove(&harness);
            }
        }
    }

    pub fn effective_limit(
        &self,
        harness: PacingHarness,
        pool: &PoolPressureSnapshot,
        now: Instant,
    ) -> usize {
        let mut limit = self.max_running;
        if let Some(health) = pool.for_harness(harness) {
            if health.available_accounts == 0 {
                // Softly throttle to a single serialized probe slot rather than
                // hard-denying, so direct-subscription auth or model-pinned
                // accounts are never falsely blocked by relay pool state.
                limit = limit.min(1);
            } else if health.backoff_accounts > 0 || health.quota_limited_accounts > 0 {
                let effective_fresh = health.fresh_available_accounts;
                let scaled = (self.max_running * effective_fresh) / health.total_accounts;
                // Keep at least 1 probe slot when accounts are still available
                // (even if softly backed off).
                limit = limit.min(scaled.max(1));
            }
            let high_water = (health.available_accounts as u64).saturating_mul(6);
            if high_water > 0 && health.inflight_requests >= high_water {
                limit = limit.min(health.available_accounts.max(1));
            }
        }
        if let Some(state) = self.pressure.get(&harness) {
            limit = limit.min(state.limit);
            if now < state.cooldown_until {
                limit = limit.min(1);
            }
        }
        limit
    }

    pub fn admit(
        &self,
        harness: PacingHarness,
        occupied_for_harness: usize,
        pool: &PoolPressureSnapshot,
        now: Instant,
    ) -> LaunchAdmission {
        let limit = self.effective_limit(harness, pool, now);
        if limit == 0 {
            return LaunchAdmission::Deny(format!(
                "No available accounts in the {harness:?} pool (all accounts are quota-limited or unavailable)"
            ));
        }
        if occupied_for_harness >= limit {
            if let Some(state) = self.pressure.get(&harness)
                && now < state.cooldown_until
            {
                let remaining = state
                    .cooldown_until
                    .saturating_duration_since(now)
                    .as_secs()
                    .max(1);
                return LaunchAdmission::Deny(format!(
                    "Delegation for {harness:?} is temporarily paced due to recent rate-limit/overload pressure (limit {limit}, retry in ~{remaining}s)"
                ));
            }
            return LaunchAdmission::Deny(format!(
                "Delegation concurrency limit ({limit}) reached for {harness:?} under current pool headroom"
            ));
        }
        LaunchAdmission::Allow
    }

    pub fn status_json(
        &self,
        harness: PacingHarness,
        occupied: usize,
        pool: &PoolPressureSnapshot,
        now: Instant,
    ) -> Value {
        let limit = self.effective_limit(harness, pool, now);
        let remaining = limit.saturating_sub(occupied);
        let phase = if pool
            .for_harness(harness)
            .is_some_and(|h| h.available_accounts == 0)
        {
            "pool_exhausted"
        } else if let Some(state) = self.pressure.get(&harness) {
            if now < state.cooldown_until {
                "cooling_down"
            } else {
                "recovering"
            }
        } else if pool
            .for_harness(harness)
            .is_some_and(|h| h.backoff_accounts > 0 || h.quota_limited_accounts > 0)
        {
            "pool_pressured"
        } else {
            "healthy"
        };
        let mut status = json!({
            "phase": phase,
            "occupied": occupied,
            "remaining": remaining,
            "effective_limit": limit,
            "max_limit": self.max_running,
        });
        if let Some(health) = pool.for_harness(harness) {
            status["pool"] = json!({
                "total_accounts": health.total_accounts,
                "available_accounts": health.available_accounts,
                "fresh_available_accounts": health.fresh_available_accounts,
                "backoff_accounts": health.backoff_accounts,
                "quota_limited_accounts": health.quota_limited_accounts,
                "inflight_requests": health.inflight_requests,
            });
        }
        status
    }
}

/// Outcome when another operation already claimed `(parent, idempotency_key)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IdempotencyConflict {
    /// Another connection is currently launching this key.
    InFlight(String),
    /// A previous launch already committed this key to the given child agent ID.
    Accepted(String),
}

/// RAII guard for a cross-connection `(parent, idempotency_key)` reservation.
/// Automatically releases the in-flight reservation when dropped unless
/// `commit(agent_id)` transitions it to a durable accepted outcome.
#[derive(Debug)]
pub struct IdempotencyGuard {
    shared: SharedOrchestration,
    parent: String,
    key: String,
    owner_id: String,
    committed: bool,
}

impl IdempotencyGuard {
    /// Atomically transition the shared key from in-flight to accepted so other
    /// connections with older registry snapshots deduplicate against `agent_id`.
    pub fn commit(mut self, agent_id: String) {
        self.shared
            .commit_idempotency(&self.parent, &self.key, &self.owner_id, agent_id);
        self.committed = true;
    }
}

impl Drop for IdempotencyGuard {
    fn drop(&mut self) {
        if !self.committed {
            self.shared
                .release_idempotency(&self.parent, &self.key, &self.owner_id);
        }
    }
}

/// RAII guard for a single launch admission slot in `SharedOrchestration`.
/// Automatically releases the slot on failure/cancellation/timeout unless
/// explicitly `commit()`ed once the native turn is accepted.
#[derive(Debug)]
pub struct LaunchGuard {
    shared: SharedOrchestration,
    id: String,
    owner_token: u64,
    committed: bool,
}

impl LaunchGuard {
    pub fn rekey(&mut self, child_id: &str) -> bool {
        if self.id == child_id {
            return true;
        }
        if self
            .shared
            .rekey_launch(&self.id, child_id, self.owner_token)
        {
            self.id = child_id.to_owned();
            true
        } else {
            false
        }
    }

    /// Hand ownership of the launch slot over to the running child agent (which
    /// will release it on terminal completion, disconnect, deletion, or
    /// connection teardown).
    pub fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for LaunchGuard {
    fn drop(&mut self) {
        if !self.committed {
            self.shared.release_launch_owned(&self.id, self.owner_token);
        }
    }
}

/// RAII guard ensuring only one hosted connection performs async cleanup of a
/// given worktree path at a time.
#[derive(Debug)]
pub struct WorktreeCleanupGuard {
    shared: SharedOrchestration,
    path: PathBuf,
}

impl Drop for WorktreeCleanupGuard {
    fn drop(&mut self) {
        self.shared.finish_worktree_cleanup(&self.path);
    }
}

/// RAII guard tracking an in-flight delegated `thread/start` RPC on a harness.
/// While held, routers sharing the same backend hold raw `thread/started`
/// notifications for that harness so undecorated top-level events never leak to
/// Desktop/iOS before the child is registered (or rejected).
#[derive(Debug)]
pub struct InFlightStartGuard {
    shared: SharedOrchestration,
    harness: PacingHarness,
}

impl Drop for InFlightStartGuard {
    fn drop(&mut self) {
        self.shared.finish_agent_start(self.harness);
    }
}

/// Process-wide live coordination shared across all hosted Desktop router
/// connections in the daemon (and local to a standalone router). Prevents
/// cross-window duplicate idempotency launches, stale admission counts,
/// cross-connection stale delegation registries, and concurrent worktree
/// deletion races.
#[derive(Clone, Debug, Default)]
pub struct SharedOrchestration {
    pub(crate) worktree_root: Option<PathBuf>,
    inner: Arc<Mutex<SharedState>>,
    agents_version: Arc<AtomicU64>,
    start_completed: Arc<Notify>,
}

#[derive(Clone, Debug)]
enum IdempotencyEntry {
    InFlight { owner_id: String },
    Accepted { agent_id: String },
}

#[derive(Clone, Debug)]
pub(crate) struct SharedAgentEntry {
    pub agent: Agent,
    pub revision: u64,
    pub owner_connection_id: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct SharedNotificationSnapshot {
    pub version: u64,
    pub agents: Vec<SharedAgentEntry>,
    pub removed_agents: HashSet<String>,
    pub rejected_threads: HashSet<String>,
    pub active_start_harnesses: HashSet<PacingHarness>,
}

const MAX_REJECTED_AGENT_THREADS: usize = 256;

#[derive(Debug, Default)]
struct SharedState {
    next_id: u64,
    /// Active launch reservations keyed by unique reservation ID (call ID or
    /// child agent ID once created). Each live launch counts exactly once and
    /// carries an exclusive `owner_token` and owning `connection_id`.
    launches: HashMap<String, LaunchReservation>,
    /// Atomic `(parent_thread_id, idempotency_key)` state across all hosted
    /// router connections.
    idempotency: HashMap<(String, String), IdempotencyEntry>,
    /// Live worktree root path -> set of agent IDs whose worktree or cwd uses it.
    worktree_consumers: HashMap<PathBuf, HashSet<String>>,
    /// Worktree paths currently undergoing async deletion by one connection.
    deleting_worktrees: HashSet<PathBuf>,
    /// Live delegated agent records shared across all hosted router connections.
    agents: BTreeMap<String, SharedAgentEntry>,
    /// Agent IDs explicitly deleted across hosted connections so peer routers
    /// drop stale in-memory copies without wiping test-local entries or
    /// resurrecting deleted agents.
    removed_agents: HashSet<String>,
    /// Count of in-flight delegated `thread/start` calls per harness across all
    /// connections sharing this daemon.
    in_flight_starts: HashMap<PacingHarness, usize>,
    /// Bounded queue of child thread IDs whose delegated `thread/start` was
    /// rejected (e.g. cancelled parent or permission mismatch) so held
    /// `thread/started` notifications and queries drop them while async delete runs.
    rejected_agent_threads: VecDeque<String>,
    pacer: LaunchPacer,
}

#[derive(Clone, Debug)]
struct LaunchReservation {
    root: String,
    harness: PacingHarness,
    owner_token: u64,
    connection_id: u64,
    observer_paused: bool,
}

/// Parameters for reserving an exclusive launch slot in `SharedOrchestration`.
#[derive(Clone, Copy, Debug)]
pub struct LaunchRequest<'a> {
    pub connection_id: u64,
    pub reservation_id: &'a str,
    pub root: &'a str,
    pub harness: PacingHarness,
    pub max_tree: usize,
}

impl SharedOrchestration {
    pub(crate) fn with_worktree_root(worktree_root: Option<PathBuf>) -> Self {
        Self {
            worktree_root,
            ..Self::default()
        }
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn next_connection_id(&self) -> u64 {
        let mut state = self.inner.lock().unwrap();
        state.next_id = state.next_id.saturating_add(1);
        state.next_id
    }

    /// Atomically reserve `(parent, idempotency_key)` across connections.
    /// Returns an RAII `IdempotencyGuard` that releases the in-flight entry on
    /// drop unless `commit(agent_id)` is called.
    pub fn reserve_idempotency(
        &self,
        parent: &str,
        key: &str,
        reservation_id: &str,
    ) -> Result<IdempotencyGuard, IdempotencyConflict> {
        let mut state = self.inner.lock().unwrap();
        let map_key = (parent.to_owned(), key.to_owned());
        if let Some(existing) = state.idempotency.get(&map_key) {
            return Err(match existing {
                IdempotencyEntry::InFlight { owner_id } => {
                    IdempotencyConflict::InFlight(owner_id.clone())
                }
                IdempotencyEntry::Accepted { agent_id } => {
                    IdempotencyConflict::Accepted(agent_id.clone())
                }
            });
        }
        state.idempotency.insert(
            map_key,
            IdempotencyEntry::InFlight {
                owner_id: reservation_id.to_owned(),
            },
        );
        Ok(IdempotencyGuard {
            shared: self.clone(),
            parent: parent.to_owned(),
            key: key.to_owned(),
            owner_id: reservation_id.to_owned(),
            committed: false,
        })
    }

    /// Seed an already-accepted persisted idempotency key (e.g. from disk).
    pub fn record_accepted_idempotency(&self, parent: &str, key: &str, agent_id: &str) {
        let mut state = self.inner.lock().unwrap();
        state.idempotency.insert(
            (parent.to_owned(), key.to_owned()),
            IdempotencyEntry::Accepted {
                agent_id: agent_id.to_owned(),
            },
        );
    }

    fn commit_idempotency(&self, parent: &str, key: &str, reservation_id: &str, agent_id: String) {
        let mut state = self.inner.lock().unwrap();
        let map_key = (parent.to_owned(), key.to_owned());
        if matches!(
            state.idempotency.get(&map_key),
            Some(IdempotencyEntry::InFlight { owner_id }) if owner_id == reservation_id
        ) {
            state
                .idempotency
                .insert(map_key, IdempotencyEntry::Accepted { agent_id });
        }
    }

    pub fn release_idempotency(&self, parent: &str, key: &str, reservation_id: &str) {
        let mut state = self.inner.lock().unwrap();
        let map_key = (parent.to_owned(), key.to_owned());
        if matches!(
            state.idempotency.get(&map_key),
            Some(IdempotencyEntry::InFlight { owner_id }) if owner_id == reservation_id
        ) {
            state.idempotency.remove(&map_key);
        }
    }

    pub fn forget_idempotency_for_agent(&self, agent_id: &str) {
        let mut state = self.inner.lock().unwrap();
        state.idempotency.retain(|_, entry| {
            !matches!(entry, IdempotencyEntry::Accepted { agent_id: id } if id == agent_id)
        });
    }

    /// Atomically check both per-tree (`max_tree`) and per-harness paced
    /// capacity, returning an exclusive RAII `LaunchGuard` for the slot.
    /// Rejects duplicate reservations for the same `reservation_id` so two
    /// connections can never concurrently own the same child launch.
    pub fn try_reserve_launch(
        &self,
        req: LaunchRequest<'_>,
        pool: &PoolPressureSnapshot,
        now: Instant,
    ) -> Result<LaunchGuard, String> {
        let mut state = self.inner.lock().unwrap();
        if state.launches.contains_key(req.reservation_id) {
            return Err(
                "A launch or follow-up turn is already in progress for this agent; wait or steer it instead".into(),
            );
        }
        let tree_count = state
            .launches
            .values()
            .filter(|res| res.root == req.root)
            .count();
        if tree_count >= req.max_tree {
            return Err("Delegation depth or concurrency limit reached".into());
        }
        let harness_count = state
            .launches
            .values()
            .filter(|res| res.harness == req.harness)
            .count();
        if let LaunchAdmission::Deny(reason) =
            state.pacer.admit(req.harness, harness_count, pool, now)
        {
            return Err(reason);
        }
        state.next_id = state.next_id.saturating_add(1);
        let owner_token = state.next_id;
        state.launches.insert(
            req.reservation_id.to_owned(),
            LaunchReservation {
                root: req.root.to_owned(),
                harness: req.harness,
                owner_token,
                connection_id: req.connection_id,
                observer_paused: false,
            },
        );
        Ok(LaunchGuard {
            shared: self.clone(),
            id: req.reservation_id.to_owned(),
            owner_token,
            committed: false,
        })
    }

    /// Re-key a reservation from its temporary call ID to the native child ID
    /// without double-counting the launch slot, verifying exclusive ownership.
    fn rekey_launch(&self, from_id: &str, to_child_id: &str, owner_token: u64) -> bool {
        let mut state = self.inner.lock().unwrap();
        if state.launches.contains_key(to_child_id) {
            return false;
        }
        if state
            .launches
            .get(from_id)
            .is_some_and(|res| res.owner_token == owner_token)
            && let Some(res) = state.launches.remove(from_id)
        {
            state.launches.insert(to_child_id.to_owned(), res);
            return true;
        }
        false
    }

    fn release_launch_owned(&self, id: &str, owner_token: u64) {
        let mut state = self.inner.lock().unwrap();
        if state
            .launches
            .get(id)
            .is_some_and(|res| res.owner_token == owner_token)
        {
            state.launches.remove(id);
        }
    }

    pub(crate) fn launch_pending(&self, id: &str) -> bool {
        self.inner.lock().unwrap().launches.contains_key(id)
    }

    // An unobserved cloud task still counts against admission. A parent can
    // request observation from a different window while the old one is open.
    pub(crate) fn pause_cloud_observer(&self, id: &str, connection_id: u64) {
        let mut state = self.inner.lock().unwrap();
        if let Some(slot) = state.launches.get_mut(id)
            && slot.connection_id == connection_id
        {
            slot.observer_paused = true;
        }
    }

    // The provider already admitted this work. Reattach one observer without
    // asking the launch pacer to approve another task, even during cooldown.
    pub(crate) fn claim_cloud_observer(
        &self,
        agent: &Agent,
        connection_id: u64,
        retry: bool,
    ) -> bool {
        let mut state = self.inner.lock().unwrap();
        if state
            .launches
            .get(&agent.id)
            .is_some_and(|slot| !retry || !slot.observer_paused)
            || state.removed_agents.contains(&agent.id)
            || state.agents.get(&agent.id).is_some_and(|entry| {
                !entry.agent.running()
                    || entry.agent.turn_id != agent.turn_id
                    || entry.agent.cloud.as_ref().map(|c| &c.generation)
                        != agent.cloud.as_ref().map(|c| &c.generation)
            })
        {
            return false;
        }
        state.next_id = state.next_id.saturating_add(1);
        let owner_token = state.next_id;
        state.launches.insert(
            agent.id.clone(),
            LaunchReservation {
                root: agent.root.clone(),
                harness: agent.harness.into(),
                owner_token,
                connection_id,
                observer_paused: false,
            },
        );
        true
    }

    pub fn release_launch(&self, id: &str) {
        let mut state = self.inner.lock().unwrap();
        state.launches.remove(id);
    }

    /// Release all launch slots still owned by a disconnecting router
    /// connection so committed slots can never leak on abrupt disconnect or
    /// shutdown timeout.
    pub fn release_connection_launches(&self, connection_id: u64) {
        let mut state = self.inner.lock().unwrap();
        state
            .launches
            .retain(|_, res| res.connection_id != connection_id);
        self.release_reports(&mut state, connection_id, |_| true);
    }

    /// Unsubscribing closes only this parent. A submitted turn can still be
    /// acknowledged, so leave its claims with the submitting connection.
    pub(crate) fn release_parent_reports(
        &self,
        connection_id: u64,
        parent: &str,
        submitted: &[(String, Option<String>)],
    ) {
        self.release_reports(&mut self.inner.lock().unwrap(), connection_id, |agent| {
            agent.parent == parent
                && !submitted
                    .iter()
                    .any(|(id, turn)| *id == agent.id && *turn == agent.turn_id)
        });
    }

    fn release_reports(
        &self,
        state: &mut SharedState,
        connection_id: u64,
        release: impl Fn(&Agent) -> bool,
    ) {
        let mut released = false;
        for entry in state.agents.values_mut() {
            if entry.owner_connection_id == connection_id
                && entry.agent.parent_wake == ParentWake::Pending
                && release(&entry.agent)
            {
                entry.owner_connection_id = 0;
                entry.revision = entry.revision.saturating_add(1);
                released = true;
            }
        }
        if released {
            self.agents_version.fetch_add(1, Ordering::Release);
        }
    }

    /// Claim an undelivered report on resume. Only one live Desktop connection
    /// may replay it, even when several windows open the same parent together.
    pub(crate) fn claim_report(&self, agent: &Agent, connection_id: u64) -> bool {
        let mut state = self.inner.lock().unwrap();
        let Some(entry) = state.agents.get_mut(&agent.id) else {
            return false;
        };
        if (entry.owner_connection_id != 0 && entry.owner_connection_id != connection_id)
            || entry.agent.parent_wake != ParentWake::Pending
            || entry.agent.parent != agent.parent
            || entry.agent.turn_id != agent.turn_id
        {
            return false;
        }
        entry.owner_connection_id = connection_id;
        true
    }

    /// Register `agent_id` as a live consumer of `worktree_root`.
    pub fn register_worktree_consumer(&self, worktree_root: &Path, agent_id: &str) {
        let mut state = self.inner.lock().unwrap();
        state
            .worktree_consumers
            .entry(worktree_root.to_path_buf())
            .or_default()
            .insert(agent_id.to_owned());
    }

    /// Register `agent_id` as a consumer of any tracked worktree whose root
    /// prefixes `cwd` (catches inheriting descendants created across
    /// connections).
    pub fn register_cwd_consumer(&self, cwd: &Path, agent_id: &str) {
        let mut state = self.inner.lock().unwrap();
        let canonical = std::fs::canonicalize(cwd).ok();
        for (root, consumers) in &mut state.worktree_consumers {
            if cwd.starts_with(root)
                || canonical
                    .as_ref()
                    .is_some_and(|canon| canon.starts_with(root))
            {
                consumers.insert(agent_id.to_owned());
            }
        }
    }

    /// Remove `agent_id` from all tracked worktree consumer sets.
    pub fn unregister_worktree_consumer(&self, agent_id: &str) {
        let mut state = self.inner.lock().unwrap();
        for consumers in state.worktree_consumers.values_mut() {
            consumers.remove(agent_id);
        }
        state
            .worktree_consumers
            .retain(|_, consumers| !consumers.is_empty());
    }

    /// Atomically verify no other agent across any hosted connection still
    /// references `worktree_root` and claim exclusive ownership of its async
    /// cleanup.
    pub fn try_claim_worktree_cleanup(
        &self,
        worktree_root: &Path,
        deleted_agent_id: &str,
    ) -> Option<WorktreeCleanupGuard> {
        let mut state = self.inner.lock().unwrap();
        if let Some(consumers) = state.worktree_consumers.get_mut(worktree_root) {
            consumers.remove(deleted_agent_id);
            if !consumers.is_empty() {
                return None;
            }
            state.worktree_consumers.remove(worktree_root);
        }
        if !state.deleting_worktrees.insert(worktree_root.to_path_buf()) {
            return None;
        }
        Some(WorktreeCleanupGuard {
            shared: self.clone(),
            path: worktree_root.to_path_buf(),
        })
    }

    fn finish_worktree_cleanup(&self, worktree_root: &Path) {
        let mut state = self.inner.lock().unwrap();
        state.deleting_worktrees.remove(worktree_root);
    }

    pub fn record_success(&self, harness: PacingHarness, now: Instant) {
        self.inner
            .lock()
            .unwrap()
            .pacer
            .record_success(harness, now);
    }

    pub fn record_error(&self, harness: PacingHarness, message: &str, now: Instant) -> bool {
        self.inner
            .lock()
            .unwrap()
            .pacer
            .record_error(harness, message, now)
    }

    pub fn pacing_status(
        &self,
        harness: PacingHarness,
        pool: &PoolPressureSnapshot,
        now: Instant,
    ) -> (bool, Value) {
        let state = self.inner.lock().unwrap();
        let occupied = state
            .launches
            .values()
            .filter(|res| res.harness == harness)
            .count();
        let limit = state.pacer.effective_limit(harness, pool, now);
        let status = state.pacer.status_json(harness, occupied, pool, now);
        (limit > 0, status)
    }

    /// Begin tracking an in-flight delegated `thread/start` on `harness`.
    pub fn begin_agent_start(&self, harness: PacingHarness) -> InFlightStartGuard {
        let mut state = self.inner.lock().unwrap();
        *state.in_flight_starts.entry(harness).or_insert(0) += 1;
        InFlightStartGuard {
            shared: self.clone(),
            harness,
        }
    }

    fn finish_agent_start(&self, harness: PacingHarness) {
        {
            let mut state = self.inner.lock().unwrap();
            if let Some(count) = state.in_flight_starts.get_mut(&harness) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    state.in_flight_starts.remove(&harness);
                }
            }
        }
        self.start_completed.notify_waiters();
    }

    pub fn has_in_flight_agent_start(&self, harness: PacingHarness) -> bool {
        self.inner
            .lock()
            .unwrap()
            .in_flight_starts
            .get(&harness)
            .copied()
            .unwrap_or(0)
            > 0
    }

    pub fn has_any_in_flight_agent_start(&self) -> bool {
        !self.inner.lock().unwrap().in_flight_starts.is_empty()
    }

    /// Atomically inspect rejection and in-flight start state under one lock.
    pub fn check_notification_gate(&self, harness: PacingHarness, ids: &[String]) -> (bool, bool) {
        let state = self.inner.lock().unwrap();
        let rejected = ids
            .iter()
            .any(|id| state.rejected_agent_threads.iter().any(|r| r == id));
        let in_flight = state.in_flight_starts.get(&harness).copied().unwrap_or(0) > 0;
        (rejected, in_flight)
    }

    pub fn start_completed_notifier(&self) -> Arc<Notify> {
        self.start_completed.clone()
    }

    pub fn record_rejected_agent_thread(&self, thread_id: String) {
        let mut state = self.inner.lock().unwrap();
        if !state
            .rejected_agent_threads
            .iter()
            .any(|id| id == &thread_id)
        {
            if state.rejected_agent_threads.len() >= MAX_REJECTED_AGENT_THREADS {
                state.rejected_agent_threads.pop_front();
            }
            state.rejected_agent_threads.push_back(thread_id);
        }
    }

    pub fn is_rejected_agent_thread(&self, thread_id: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .rejected_agent_threads
            .iter()
            .any(|id| id == thread_id)
    }

    /// Publish or update a delegated agent record so every hosted router
    /// connection immediately recognizes it on listings, search, and events.
    /// Refuses to resurrect an explicitly deleted agent ID. When
    /// `owner_connection_id` is `Some(conn)`, transfers authoritative turn
    /// ownership to `conn`; otherwise preserves any existing owner.
    pub(crate) fn publish_agent(
        &self,
        agent: Agent,
        owner_connection_id: Option<u64>,
    ) -> Option<u64> {
        let mut state = self.inner.lock().unwrap();
        if state.removed_agents.contains(&agent.id) {
            return None;
        }
        let (prev_rev, prev_owner) = state
            .agents
            .get(&agent.id)
            .map_or((0, 0), |entry| (entry.revision, entry.owner_connection_id));
        let revision = prev_rev.saturating_add(1);
        let owner = owner_connection_id.unwrap_or(prev_owner);
        state.agents.insert(
            agent.id.clone(),
            SharedAgentEntry {
                agent,
                revision,
                owner_connection_id: owner,
            },
        );
        self.agents_version.fetch_add(1, Ordering::Release);
        Some(revision)
    }

    /// Seed persisted agents from disk without overwriting fresher in-memory
    /// updates or resurrecting agents already deleted on another connection.
    pub(crate) fn seed_agents(&self, agents: impl IntoIterator<Item = Agent>) {
        let mut changed = false;
        let mut state = self.inner.lock().unwrap();
        for agent in agents {
            if !state.removed_agents.contains(&agent.id) && !state.agents.contains_key(&agent.id) {
                state.agents.insert(
                    agent.id.clone(),
                    SharedAgentEntry {
                        agent,
                        revision: 1,
                        owner_connection_id: 0,
                    },
                );
                changed = true;
            }
        }
        if changed {
            self.agents_version.fetch_add(1, Ordering::Release);
        }
    }

    pub(crate) fn remove_agent(&self, id: &str) {
        let mut state = self.inner.lock().unwrap();
        let existed = state.agents.remove(id).is_some();
        let marked = state.removed_agents.insert(id.to_owned());
        if existed || marked {
            self.agents_version.fetch_add(1, Ordering::Release);
        }
    }

    pub(crate) fn agents_version(&self) -> u64 {
        self.agents_version.load(Ordering::Acquire)
    }

    pub(crate) fn has_agents(&self) -> bool {
        !self.inner.lock().unwrap().agents.is_empty()
    }

    pub(crate) fn snapshot_agents(&self) -> (u64, Vec<SharedAgentEntry>, HashSet<String>) {
        let state = self.inner.lock().unwrap();
        let version = self.agents_version.load(Ordering::Acquire);
        (
            version,
            state.agents.values().cloned().collect(),
            state.removed_agents.clone(),
        )
    }

    pub(crate) fn notification_snapshot(&self) -> SharedNotificationSnapshot {
        let state = self.inner.lock().unwrap();
        SharedNotificationSnapshot {
            version: self.agents_version.load(Ordering::Acquire),
            agents: state.agents.values().cloned().collect(),
            removed_agents: state.removed_agents.clone(),
            rejected_threads: state.rejected_agent_threads.iter().cloned().collect(),
            active_start_harnesses: state
                .in_flight_starts
                .iter()
                .filter(|(_, count)| **count > 0)
                .map(|(harness, _)| *harness)
                .collect(),
        }
    }
}

struct QueuedParentWakes {
    entries: Vec<WakeEntry>,
    retry_after: Option<Instant>,
    attempts: u8,
}

struct InFlightWake {
    entries: Vec<WakeEntry>,
    generation: u64,
    attempt_id: u64,
    attempts: u8,
    started_at: Instant,
    resuming: bool,
    accepted_turn_id: Option<String>,
}

/// Per-router wake mailbox & blocked-request tracker.
#[derive(Default)]
pub struct WakeMailbox {
    next_attempt_id: u64,
    pending_requests: BTreeMap<String, PendingRequest>,
    /// Blocking requests sent into an active turn. Keep their idle fallback
    /// queued until the backend acknowledges the steer or the deadline passes.
    steering: HashMap<String, (String, Instant, u64)>,
    queued_wakes: HashMap<String, QueuedParentWakes>,
    in_flight_wakes: HashMap<String, InFlightWake>,
    /// Terminal reports already delivered to the child's immediate parent,
    /// keyed by `(agent_id, turn_id)` so subsequent turns (including nested
    /// wakes) still notify properly.
    delivered_turns: HashSet<(String, String)>,
    /// Monotonic execution generation per parent thread; bumped once per
    /// distinct non-wake turn and on parent interruption/shutdown.
    parent_generation: HashMap<String, u64>,
    /// Last non-wake turn ID observed on a thread so duplicate `turn/started`
    /// (e.g., synthesized from `turn/start` response plus native notification)
    /// does not double-bump `parent_generation`.
    last_started_turn: HashMap<String, String>,
    /// Cancellation watermark per parent thread. Any child run associated with
    /// a parent generation strictly less than `cancelled_below[parent]` stays
    /// permanently suppressed even after the parent starts a new user turn.
    cancelled_below: HashMap<String, u64>,
    /// Parent generation that spawned/started each child's current run.
    child_parent_generation: HashMap<String, u64>,
    /// Parents whose current generation was explicitly interrupted; wakes stay
    /// suppressed until a genuinely new non-wake turn starts on that parent.
    suppressed_parents: HashSet<String>,
    shutting_down: bool,
}

impl WakeMailbox {
    pub fn enter_shutdown(&mut self) {
        self.shutting_down = true;
        self.steering.clear();
        self.queued_wakes.clear();
        self.in_flight_wakes.clear();
    }

    pub fn current_parent_generation(&self, parent: &str) -> u64 {
        self.parent_generation.get(parent).copied().unwrap_or(0)
    }

    /// Record a new turn starting on a thread. Idempotent per `(thread_id, turn_id)`.
    /// If this is a genuine non-wake turn on a previously interrupted parent,
    /// re-enable wakes for the new generation while keeping older cancelled
    /// child generations suppressed via `cancelled_below`.
    pub fn on_thread_turn_started(&mut self, thread_id: &str, turn_id: &str) {
        let is_wake_turn = self
            .in_flight_wakes
            .get(thread_id)
            .is_some_and(|w| !w.resuming && w.accepted_turn_id.as_deref() == Some(turn_id));
        if !is_wake_turn
            && self.last_started_turn.get(thread_id).map(String::as_str) != Some(turn_id)
        {
            self.last_started_turn
                .insert(thread_id.to_owned(), turn_id.to_owned());
            self.suppressed_parents.remove(thread_id);
            let entry = self
                .parent_generation
                .entry(thread_id.to_owned())
                .or_insert(0);
            *entry = entry.saturating_add(1);
        }
        // Any child starting a new turn clears stale completion wakes for it.
        for queued in self.queued_wakes.values_mut() {
            queued.entries.retain(|e| {
                !(e.agent_id == thread_id && matches!(e.kind, WakeKind::Completion { .. }))
            });
        }
        self.queued_wakes.retain(|_, q| !q.entries.is_empty());
    }

    /// Associate a child's newly launched run with its parent's current
    /// generation.
    pub fn on_child_started(&mut self, parent: &str, agent_id: &str) {
        let generation = self.current_parent_generation(parent);
        self.child_parent_generation
            .insert(agent_id.to_owned(), generation);
        for queued in self.queued_wakes.values_mut() {
            queued.entries.retain(|entry| entry.agent_id != agent_id);
        }
        self.queued_wakes.retain(|_, q| !q.entries.is_empty());
    }

    /// Mark a child's terminal turn report as delivered to its immediate parent.
    /// Sibling/ancestor waiters do NOT suppress the immediate parent's wake.
    pub fn on_report_delivered(
        &mut self,
        caller: &str,
        agent_parent: &str,
        agent_id: &str,
        turn_id: Option<&str>,
    ) {
        if caller != agent_parent {
            return;
        }
        if let Some(turn_id) = turn_id {
            self.delivered_turns
                .insert((agent_id.to_owned(), turn_id.to_owned()));
        }
        let keep = |entry: &WakeEntry| {
            !(entry.agent_id == agent_id
                && matches!(&entry.kind, WakeKind::Completion { turn_id: id, .. } if id.as_deref() == turn_id))
        };
        // Submitted reports are captured separately by the router. Prune
        // retry state too, including failures that never acquired a turn ID.
        if let Some(inflight) = self.in_flight_wakes.get_mut(agent_parent) {
            inflight.entries.retain(keep);
        }
        if let Some(queued) = self.queued_wakes.get_mut(agent_parent) {
            queued.entries.retain(keep);
            if queued.entries.is_empty() {
                self.queued_wakes.remove(agent_parent);
            }
        }
    }

    pub fn pending_requests_for(&self, thread_id: &str) -> Vec<&PendingRequest> {
        self.pending_requests
            .values()
            .filter(|request| request.thread_id == thread_id)
            .collect()
    }

    pub fn pending_request_for(&self, thread_id: &str) -> Option<&PendingRequest> {
        self.pending_requests
            .values()
            .find(|request| request.thread_id == thread_id)
    }

    pub fn clear_thread_requests(&mut self, thread_id: &str) {
        let ids: Vec<String> = self
            .pending_requests
            .iter()
            .filter(|(_, req)| req.thread_id == thread_id)
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.on_server_request_resolved(&id);
        }
    }

    /// Track a backend server request. Respects `isBlocking: false`.
    pub fn on_server_request(
        &mut self,
        request: ServerRequestInfo<'_>,
        child: Option<ChildSummary<'_>>,
        parent_active: bool,
        has_parent_waiter: bool,
        now: Instant,
    ) -> Option<WakeDispatch> {
        let kind = PendingRequestKind::classify(request.method, request.params)?;
        if self.pending_requests.contains_key(request.request_id) {
            return None;
        }
        self.pending_requests.insert(
            request.request_id.to_owned(),
            PendingRequest {
                request_id: request.request_id.to_owned(),
                thread_id: request.thread_id.to_owned(),
                method: request.method.to_owned(),
                kind,
            },
        );
        let child = child?;
        if self.shutting_down
            || !child.notify_parent
            || has_parent_waiter
            || self.is_child_suppressed(child.parent, child.id)
        {
            return None;
        }
        let key = format!("blocked:{}:{}", child.parent, request.request_id);
        let entry = WakeEntry {
            key: key.clone(),
            agent_id: child.id.to_owned(),
            agent_name: child.name.to_owned(),
            kind: WakeKind::BlockedRequest {
                request_id: request.request_id.to_owned(),
                kind,
                method: request.method.to_owned(),
            },
        };
        let queue = self
            .queued_wakes
            .entry(child.parent.to_owned())
            .or_insert_with(|| QueuedParentWakes {
                entries: Vec::new(),
                retry_after: None,
                attempts: 0,
            });
        if !queue.entries.iter().any(|existing| existing.key == key) {
            queue.entries.push(entry);
        }
        if !parent_active {
            self.try_flush_parent(child.parent, now)
        } else {
            None
        }
    }

    /// Steer only the urgent request, keeping completion reports coalesced.
    pub fn begin_steer(&mut self, parent: &str, id: &str, now: Instant) -> Option<(u64, String)> {
        if self.steering.contains_key(id) {
            return None;
        }
        let entry = self.queued_wakes.get(parent)?.entries.iter().find(|entry| {
            matches!(&entry.kind, WakeKind::BlockedRequest { request_id, .. } if request_id == id)
        })?;
        self.next_attempt_id = self.next_attempt_id.saturating_add(1);
        let attempt = self.next_attempt_id;
        self.steering
            .insert(id.into(), (parent.into(), now, attempt));
        Some((attempt, format_wake_message(std::slice::from_ref(entry))))
    }

    pub fn finish_steer(&mut self, id: &str, attempt: u64, accepted: bool) {
        // A reconnected backend may reuse an earlier request ID.
        if self
            .steering
            .get(id)
            .is_none_or(|(_, _, current)| *current != attempt)
        {
            return;
        }
        let Some((parent, ..)) = self.steering.remove(id) else {
            return;
        };
        if accepted && let Some(queue) = self.queued_wakes.get_mut(&parent) {
            queue.entries.retain(|entry| {
                !matches!(&entry.kind, WakeKind::BlockedRequest { request_id, .. } if request_id == id)
            });
            if queue.entries.is_empty() {
                self.queued_wakes.remove(&parent);
            }
        }
        // The original approval or question is still pending until the
        // client actually responds. A steer must never resolve it.
    }

    /// Resolve a server request and cancel any pending or resuming blocked wake
    /// for that request ID.
    pub fn on_server_request_resolved(&mut self, request_id: &str) -> bool {
        self.pending_requests.remove(request_id);
        self.steering.remove(request_id);
        let mut cancelled = false;
        let matches_req = |entry: &WakeEntry| {
            matches!(
                &entry.kind,
                WakeKind::BlockedRequest { request_id: id, .. } if id == request_id
            )
        };
        for queued in self.queued_wakes.values_mut() {
            let before = queued.entries.len();
            queued.entries.retain(|e| !matches_req(e));
            if queued.entries.len() != before {
                cancelled = true;
            }
        }
        self.queued_wakes.retain(|_, q| !q.entries.is_empty());
        // Also cancel inside a wake that is still resuming (not yet submitted
        // as `turn/start`) so stale blocked notifications never fire.
        for inflight in self.in_flight_wakes.values_mut() {
            if inflight.resuming {
                let before = inflight.entries.len();
                inflight.entries.retain(|e| !matches_req(e));
                if inflight.entries.len() != before {
                    cancelled = true;
                }
            }
        }
        cancelled
    }

    /// Handle a delegated child reaching a terminal status (`completed`,
    /// `errored`, or `interrupted`). Callers should clear thread requests
    /// *before* building terminal `wait_agent` replies.
    pub fn on_child_terminal(
        &mut self,
        child: ChildSummary<'_>,
        parent_active: bool,
        has_parent_waiter: bool,
        now: Instant,
    ) -> Option<WakeDispatch> {
        self.clear_thread_requests(child.id);
        if has_parent_waiter {
            self.on_report_delivered(child.parent, child.parent, child.id, child.turn_id);
            return None;
        }
        if self.shutting_down
            || !child.notify_parent
            || self.is_child_suppressed(child.parent, child.id)
        {
            return None;
        }
        if let Some(turn_id) = child.turn_id
            && self
                .delivered_turns
                .contains(&(child.id.to_owned(), turn_id.to_owned()))
        {
            return None;
        }
        if self.in_flight_wakes.get(child.parent).is_some_and(|wake| {
            wake.entries.iter().any(|entry| {
                entry.agent_id == child.id
                    && matches!(&entry.kind, WakeKind::Completion { turn_id, .. }
                    if turn_id.as_deref() == child.turn_id)
            })
        }) {
            return None;
        }
        let key = format!("done:{}:{}", child.parent, child.id);
        let queue = self
            .queued_wakes
            .entry(child.parent.to_owned())
            .or_insert_with(|| QueuedParentWakes {
                entries: Vec::new(),
                retry_after: None,
                attempts: 0,
            });
        queue
            .entries
            .retain(|existing| existing.agent_id != child.id);
        queue.entries.push(WakeEntry {
            key,
            agent_id: child.id.to_owned(),
            agent_name: child.name.to_owned(),
            kind: WakeKind::Completion {
                status: child.status.to_owned(),
                turn_id: child.turn_id.map(str::to_owned),
            },
        });
        if !parent_active {
            self.try_flush_parent(child.parent, now)
        } else {
            None
        }
    }

    /// Handle a parent turn completing. If interrupted, invalidate the parent's
    /// generation so subsequent `interrupted` child reports do not restart it.
    pub fn on_parent_turn_completed(
        &mut self,
        parent: &str,
        turn_id: Option<&str>,
        status: &str,
        now: Instant,
    ) -> Option<WakeDispatch> {
        let matches_inflight = self.in_flight_wakes.get(parent).is_some_and(|w| {
            !w.resuming
                && (w.accepted_turn_id.is_none() || w.accepted_turn_id.as_deref() == turn_id)
        });
        if matches_inflight {
            self.in_flight_wakes.remove(parent);
        }
        if status == "interrupted" {
            self.on_parent_interrupted(parent);
            return None;
        }
        if self.shutting_down || self.suppressed_parents.contains(parent) {
            return None;
        }
        self.try_flush_parent(parent, now)
    }

    /// Invalidate the parent's current generation and drop queued/resuming wakes
    /// so descending `interrupted` children cannot restart a stopped parent —
    /// even after the parent later starts a new user turn.
    pub fn on_parent_interrupted(&mut self, parent: &str) {
        let generation = self.parent_generation.entry(parent.to_owned()).or_insert(0);
        *generation = generation.saturating_add(1);
        let watermark = *generation;
        self.cancelled_below
            .entry(parent.to_owned())
            .and_modify(|prev| *prev = (*prev).max(watermark))
            .or_insert(watermark);
        self.steering.retain(|_, (owner, ..)| owner != parent);
        self.suppressed_parents.insert(parent.to_owned());
        self.queued_wakes.remove(parent);
        self.in_flight_wakes.remove(parent);
    }

    /// Mark an in-flight wake attempt as currently resuming the parent thread
    /// before `turn/start`.
    pub fn mark_wake_resuming(&mut self, parent: &str, attempt_id: u64) {
        if let Some(inflight) = self.in_flight_wakes.get_mut(parent)
            && inflight.attempt_id == attempt_id
        {
            inflight.resuming = true;
        }
    }

    pub(crate) fn is_wake_resuming(&self, parent: &str, attempt_id: u64) -> bool {
        self.in_flight_wakes
            .get(parent)
            .is_some_and(|wake| wake.attempt_id == attempt_id && wake.resuming)
    }

    /// Revalidate a wake attempt after `thread/resume` finishes. Ignores late
    /// responses from obsolete attempts without mutating any newer attempt.
    pub fn prepare_resumed_wake(
        &mut self,
        parent: &str,
        generation: u64,
        attempt_id: u64,
        parent_active: bool,
    ) -> Option<String> {
        if !self.is_wake_resuming(parent, attempt_id) {
            return None;
        }
        let inflight = self.in_flight_wakes.get_mut(parent)?;
        if self.shutting_down
            || self.suppressed_parents.contains(parent)
            || inflight.generation != generation
            || inflight.entries.is_empty()
        {
            self.in_flight_wakes.remove(parent);
            return None;
        }
        if parent_active {
            // Re-queue cleanly so it flushes once the competing parent turn finishes.
            let inflight = self.in_flight_wakes.remove(parent).unwrap();
            self.requeue_entries(parent, inflight.entries, inflight.attempts, None);
            return None;
        }
        inflight.resuming = false;
        Some(format_wake_message(&inflight.entries))
    }

    /// Capture precisely the reports in this submission. A turn may finish
    /// before its start RPC replies, or newer child work may begin meanwhile.
    pub fn submitted_reports(
        &self,
        parent: &str,
        attempt_id: u64,
    ) -> Vec<(String, Option<String>)> {
        self.in_flight_wakes
            .get(parent)
            .filter(|wake| wake.attempt_id == attempt_id)
            .into_iter()
            .flat_map(|wake| &wake.entries)
            .filter_map(|entry| match &entry.kind {
                WakeKind::Completion { turn_id, .. } => {
                    Some((entry.agent_id.clone(), turn_id.clone()))
                }
                WakeKind::BlockedRequest { .. } => None,
            })
            .collect()
    }

    /// Confirm that the backend accepted a specific wake attempt's `turn/start`.
    pub fn on_wake_accepted(&mut self, parent: &str, attempt_id: u64, turn_id: Option<String>) {
        if let Some(inflight) = self.in_flight_wakes.get_mut(parent)
            && inflight.attempt_id == attempt_id
        {
            inflight.resuming = false;
            inflight.accepted_turn_id = turn_id;
        }
    }

    /// Handle a failed wake attempt (`thread/resume` or `turn/start` rejected).
    /// Ignores late errors from obsolete attempts, revalidates entries against
    /// resolved requests/delivered reports, and re-queues for bounded retry.
    pub fn on_wake_failed(&mut self, parent: &str, attempt_id: u64, now: Instant) {
        if self
            .in_flight_wakes
            .get(parent)
            .is_none_or(|w| w.attempt_id != attempt_id)
        {
            return;
        }
        let Some(inflight) = self.in_flight_wakes.remove(parent) else {
            return;
        };
        if self.shutting_down
            || self.suppressed_parents.contains(parent)
            || inflight.entries.is_empty()
        {
            return;
        }
        let next_attempts = inflight.attempts.saturating_add(1);
        if next_attempts < MAX_WAKE_ATTEMPTS {
            self.requeue_entries(
                parent,
                inflight.entries,
                next_attempts,
                Some(now + WAKE_RETRY_DELAY),
            );
        }
    }

    /// Discard unsent notifications without cancelling the parent generation.
    /// A submitted turn may still succeed or time out after unsubscribe.
    pub(crate) fn on_parent_unloaded(&mut self, parent: &str) -> Vec<(String, Option<String>)> {
        self.steering.retain(|_, (owner, ..)| owner != parent);
        self.queued_wakes.remove(parent);
        if let Some(wake) = self.in_flight_wakes.get(parent)
            && !wake.resuming
            && wake.accepted_turn_id.is_none()
        {
            return self.submitted_reports(parent, wake.attempt_id);
        }
        self.in_flight_wakes.remove(parent);
        Vec::new()
    }

    /// Clean up orchestration state when a thread is deleted.
    pub fn on_thread_removed(&mut self, thread_id: &str) {
        self.clear_thread_requests(thread_id);
        self.steering.retain(|_, (owner, ..)| owner != thread_id);
        self.queued_wakes.remove(thread_id);
        self.in_flight_wakes.remove(thread_id);
        self.suppressed_parents.remove(thread_id);
        self.parent_generation.remove(thread_id);
        self.last_started_turn.remove(thread_id);
        self.cancelled_below.remove(thread_id);
        self.child_parent_generation.remove(thread_id);
        self.delivered_turns.retain(|(agent, _)| agent != thread_id);
        for queued in self.queued_wakes.values_mut() {
            queued.entries.retain(|entry| entry.agent_id != thread_id);
        }
        self.queued_wakes.retain(|_, q| !q.entries.is_empty());
        for inflight in self.in_flight_wakes.values_mut() {
            if inflight.resuming {
                inflight.entries.retain(|entry| entry.agent_id != thread_id);
            }
        }
    }

    /// Clean up in-flight wake state when a facade disconnects; re-queues any
    /// unaccepted wake entries for retry once reconnected.
    pub fn on_thread_disconnected(&mut self, thread_id: &str, now: Instant) {
        self.clear_thread_requests(thread_id);
        if let Some(inflight) = self.in_flight_wakes.remove(thread_id)
            && inflight.accepted_turn_id.is_none()
            && !self.shutting_down
            && !self.suppressed_parents.contains(thread_id)
            && inflight.attempts.saturating_add(1) < MAX_WAKE_ATTEMPTS
        {
            self.requeue_entries(
                thread_id,
                inflight.entries,
                inflight.attempts.saturating_add(1),
                Some(now + WAKE_RETRY_DELAY),
            );
        }
    }

    /// Periodic maintenance: expire unaccepted wakes past deadline and flush any
    /// retryable queued wakes whose parent is currently idle.
    pub fn tick(
        &mut self,
        now: Instant,
        mut is_parent_active: impl FnMut(&str) -> bool,
    ) -> Vec<WakeDispatch> {
        if self.shutting_down {
            return Vec::new();
        }
        self.steering.retain(|_, (_, started, _)| {
            now.saturating_duration_since(*started) < WAKE_ACCEPT_TIMEOUT
        });
        let expired: Vec<(String, u64)> = self
            .in_flight_wakes
            .iter()
            .filter(|(_, w)| {
                w.accepted_turn_id.is_none()
                    && now.saturating_duration_since(w.started_at) >= WAKE_ACCEPT_TIMEOUT
            })
            .map(|(parent, w)| (parent.clone(), w.attempt_id))
            .collect();
        for (parent, attempt_id) in expired {
            self.on_wake_failed(&parent, attempt_id, now);
        }
        let ready: Vec<String> = self
            .queued_wakes
            .iter()
            .filter(|(parent, q)| {
                !self.in_flight_wakes.contains_key(*parent)
                    && !self.suppressed_parents.contains(*parent)
                    && q.retry_after.is_none_or(|at| now >= at)
                    && !is_parent_active(parent)
            })
            .map(|(parent, _)| parent.clone())
            .collect();
        let mut dispatches = Vec::new();
        for parent in ready {
            if let Some(dispatch) = self.try_flush_parent(&parent, now) {
                dispatches.push(dispatch);
            }
        }
        dispatches
    }

    pub fn has_wakes(&self) -> bool {
        !self.queued_wakes.is_empty() || !self.in_flight_wakes.is_empty()
    }

    pub fn queued_wake_count(&self, parent: &str) -> usize {
        self.queued_wakes.get(parent).map_or(0, |q| q.entries.len())
    }

    pub fn is_child_suppressed(&self, parent: &str, child_id: &str) -> bool {
        if self.suppressed_parents.contains(parent) {
            return true;
        }
        if let Some(&child_gen) = self.child_parent_generation.get(child_id)
            && let Some(&min_gen) = self.cancelled_below.get(parent)
            && child_gen < min_gen
        {
            return true;
        }
        false
    }

    fn entry_still_valid(&self, entry: &WakeEntry) -> bool {
        match &entry.kind {
            WakeKind::BlockedRequest { request_id, .. } => {
                self.pending_requests.contains_key(request_id)
            }
            WakeKind::Completion {
                turn_id: Some(turn_id),
                ..
            } => !self
                .delivered_turns
                .contains(&(entry.agent_id.clone(), turn_id.clone())),
            WakeKind::Completion { turn_id: None, .. } => true,
        }
    }

    fn requeue_entries(
        &mut self,
        parent: &str,
        mut entries: Vec<WakeEntry>,
        attempts: u8,
        retry_after: Option<Instant>,
    ) {
        entries.retain(|e| self.entry_still_valid(e));
        if entries.is_empty() {
            return;
        }
        let queue = self
            .queued_wakes
            .entry(parent.to_owned())
            .or_insert_with(|| QueuedParentWakes {
                entries: Vec::new(),
                retry_after: None,
                attempts: 0,
            });
        for existing in queue.entries.drain(..) {
            if !entries.iter().any(|e| e.key == existing.key) {
                entries.push(existing);
            }
        }
        queue.entries = entries;
        queue.attempts = attempts;
        queue.retry_after = retry_after;
    }

    fn try_flush_parent(&mut self, parent: &str, now: Instant) -> Option<WakeDispatch> {
        if self.shutting_down
            || self.in_flight_wakes.contains_key(parent)
            || self.steering.values().any(|(owner, ..)| owner == parent)
            || self.suppressed_parents.contains(parent)
        {
            return None;
        }
        if self
            .queued_wakes
            .get(parent)
            .and_then(|q| q.retry_after)
            .is_some_and(|at| now < at)
        {
            return None;
        }
        let queued = self.queued_wakes.remove(parent)?;
        if queued.entries.is_empty() {
            return None;
        }
        let generation = self.current_parent_generation(parent);
        self.next_attempt_id = self.next_attempt_id.saturating_add(1);
        let attempt_id = self.next_attempt_id;
        let message = format_wake_message(&queued.entries);
        self.in_flight_wakes.insert(
            parent.to_owned(),
            InFlightWake {
                entries: queued.entries,
                generation,
                attempt_id,
                attempts: queued.attempts,
                started_at: now,
                resuming: false,
                accepted_turn_id: None,
            },
        );
        Some(WakeDispatch {
            parent: parent.to_owned(),
            message,
            generation,
            attempt_id,
        })
    }
}

fn format_wake_message(entries: &[WakeEntry]) -> String {
    if entries.len() == 1 {
        let entry = &entries[0];
        return match &entry.kind {
            WakeKind::Completion { status, .. } => format!(
                "Delegated agent \"{}\" ({}) finished ({}). Read its report with comradex_agents list_agents.",
                entry.agent_name, entry.agent_id, status
            ),
            WakeKind::BlockedRequest {
                request_id,
                kind,
                method,
            } => format!(
                "Delegated agent \"{}\" ({}) is blocked on a {} request ({}, id {}). It cannot continue until that request is resolved; check its state with comradex_agents list_agents.",
                entry.agent_name,
                entry.agent_id,
                kind.label(),
                method,
                request_id
            ),
        };
    }
    let mut lines = vec!["Delegated agent updates:".to_owned()];
    for entry in entries {
        match &entry.kind {
            WakeKind::Completion { status, .. } => lines.push(format!(
                "- \"{}\" ({}): finished ({status})",
                entry.agent_name, entry.agent_id
            )),
            WakeKind::BlockedRequest {
                request_id,
                kind,
                method,
            } => lines.push(format!(
                "- \"{}\" ({}): blocked on {} request ({}, id {})",
                entry.agent_name,
                entry.agent_id,
                kind.label(),
                method,
                request_id
            )),
        }
    }
    lines.push("Read updated statuses and reports with comradex_agents list_agents.".to_owned());
    lines.join("\n")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WakeActivity {
    pub agent_id: String,
    pub agent_name: String,
    pub kind: &'static str,
}

fn wake_status_kind(status: &str) -> &'static str {
    if status == "interrupted" {
        "interrupted"
    } else {
        "completed"
    }
}

fn split_quoted_name_and_id(prefix: &str) -> Option<(String, String)> {
    let (name, id) = prefix.rsplit_once("\" (")?;
    if name.is_empty() || id.is_empty() {
        return None;
    }
    Some((name.to_owned(), id.to_owned()))
}

/// Strictly parse router-generated parent wake messages back into structured
/// subagent activities so the router can swap synthetic wake `userMessage`
/// items into native Codex `subAgentActivity` items on both live streams and
/// history reads.
pub(crate) fn parse_wake_message(text: &str) -> Option<Vec<WakeActivity>> {
    if let Some(rest) = text.strip_prefix("Delegated agent \"") {
        // Also recognize the previous wait_agent instructions in saved history.
        let completion = rest
            .strip_suffix("). Read its report with comradex_agents list_agents.")
            .map(|head| (head, None))
            .or_else(|| {
                let (head, id) = rest
                    .strip_suffix("\",\"timeout_ms\":0} or list_agents.")?
                    .rsplit_once(
                        "). Read its report with comradex_agents wait_agent {\"agent_id\":\"",
                    )?;
                Some((head, Some(id)))
            });
        if let Some((head, trailer_id)) = completion
            && let Some((name_and_id, status)) = head.rsplit_once(") finished (")
            && let Some((agent_name, agent_id)) = split_quoted_name_and_id(name_and_id)
            && !status.is_empty()
            && trailer_id.is_none_or(|id| agent_id == id)
        {
            return Some(vec![WakeActivity {
                agent_id,
                agent_name,
                kind: wake_status_kind(status),
            }]);
        }
        if let Some(body) = rest.strip_suffix(
            "). It cannot continue until that request is resolved; check its state with comradex_agents list_agents.",
        ) && let Some((name_and_id, details)) = body.rsplit_once(") is blocked on a ")
            && details.contains(" request (")
            && details.contains(", id ")
            && let Some((agent_name, agent_id)) = split_quoted_name_and_id(name_and_id)
        {
            return Some(vec![WakeActivity {
                agent_id,
                agent_name,
                kind: "interacted",
            }]);
        }
        return None;
    }

    let mut lines = text.lines();
    if lines.next()? != "Delegated agent updates:" {
        return None;
    }
    let collected: Vec<&str> = lines.collect();
    let (footer, entries) = collected.split_last()?;
    if !matches!(
        *footer,
        "Read updated statuses and reports with comradex_agents list_agents."
            | "Read updated statuses and reports with comradex_agents list_agents or wait_agent."
    ) || entries.is_empty()
    {
        return None;
    }
    let mut activities = Vec::with_capacity(entries.len());
    for line in entries {
        let rest = line.strip_prefix("- \"")?;
        if let Some(body) = rest.strip_suffix(')')
            && let Some((name_and_id, status)) = body.rsplit_once("): finished (")
            && !status.is_empty()
            && let Some((agent_name, agent_id)) = split_quoted_name_and_id(name_and_id)
        {
            activities.push(WakeActivity {
                agent_id,
                agent_name,
                kind: wake_status_kind(status),
            });
            continue;
        }
        if let Some(body) = rest.strip_suffix(')')
            && let Some((name_and_id, details)) = body.rsplit_once("): blocked on ")
            && details.contains(" request (")
            && details.contains(", id ")
            && let Some((agent_name, agent_id)) = split_quoted_name_and_id(name_and_id)
        {
            activities.push(WakeActivity {
                agent_id,
                agent_name,
                kind: "interacted",
            });
            continue;
        }
        return None;
    }
    Some(activities)
}

pub(crate) fn subagent_activity_path(name: &str) -> String {
    let cleaned = name.replace('/', " ");
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        "/root/agent".to_owned()
    } else {
        format!("/root/{trimmed}")
    }
}

/// If `item` is a synthetic parent-wake `userMessage`, return the equivalent
/// native Codex `subAgentActivity` item(s) using deterministic IDs so live
/// notifications and reloaded history stay identical.
pub(crate) fn wake_user_message_activities(item: &Value) -> Option<Vec<Value>> {
    if item["type"] != "userMessage" {
        return None;
    }
    let content = item["content"].as_array()?;
    if content.len() != 1 || content[0]["type"] != "text" {
        return None;
    }
    if content[0]
        .get("text_elements")
        .and_then(Value::as_array)
        .is_some_and(|elements| !elements.is_empty())
    {
        return None;
    }
    let text = content[0]["text"].as_str()?;
    let activities = parse_wake_message(text)?;
    let base_id = item["id"].as_str().unwrap_or("wake");
    let started_at_ms = item.get("startedAtMs").cloned();
    let completed_at_ms = item.get("completedAtMs").cloned();
    let single = activities.len() == 1;
    Some(
        activities
            .into_iter()
            .enumerate()
            .map(|(index, activity)| {
                let id = if single {
                    base_id.to_owned()
                } else {
                    format!("{base_id}:subagent:{index}")
                };
                let mut value = json!({
                    "type": "subAgentActivity",
                    "id": id,
                    "agentThreadId": activity.agent_id,
                    "agentPath": subagent_activity_path(&activity.agent_name),
                    "kind": activity.kind,
                    "model": Value::Null,
                    "reasoningEffort": Value::Null,
                });
                if let Some(started) = &started_at_ms {
                    value["startedAtMs"] = started.clone();
                }
                if let Some(completed) = &completed_at_ms {
                    value["completedAtMs"] = completed.clone();
                }
                value
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn child<'a>(
        id: &'a str,
        parent: &'a str,
        name: &'a str,
        status: &'a str,
        turn_id: Option<&'a str>,
    ) -> ChildSummary<'a> {
        ChildSummary {
            id,
            parent,
            name,
            status,
            turn_id,
            notify_parent: true,
        }
    }

    #[test]
    fn interrupted_parent_suppresses_old_generation_even_after_new_user_turn() {
        let now = Instant::now();
        let mut mailbox = WakeMailbox::default();
        mailbox.on_thread_turn_started("p1", "pt-1");
        // Duplicate turn/started (synthesized + native) must not double-bump generation.
        let gen_after_first = mailbox.current_parent_generation("p1");
        mailbox.on_thread_turn_started("p1", "pt-1");
        assert_eq!(mailbox.current_parent_generation("p1"), gen_after_first);

        mailbox.on_child_started("p1", "c1");

        // Parent is interrupted first.
        mailbox.on_parent_interrupted("p1");
        assert!(
            mailbox
                .on_parent_turn_completed("p1", Some("pt-1"), "interrupted", now)
                .is_none()
        );
        // Parent starts a genuinely new user turn BEFORE old child c1 reports completion.
        mailbox.on_thread_turn_started("p1", "pt-2");
        assert!(
            mailbox
                .on_child_terminal(
                    child("c1", "p1", "Worker", "interrupted", Some("ct-1")),
                    false,
                    false,
                    now
                )
                .is_none(),
            "old-generation child completion must remain suppressed even after a new parent turn"
        );

        // New child spawned during pt-2 IS allowed to wake p1.
        mailbox.on_child_started("p1", "c2");
        assert!(
            mailbox
                .on_child_terminal(
                    child("c2", "p1", "Worker2", "completed", Some("ct-2")),
                    false,
                    false,
                    now
                )
                .is_some()
        );
    }

    #[test]
    fn failed_wake_retains_entries_and_late_attempt_cannot_corrupt_retry() {
        let now = Instant::now();
        let mut mailbox = WakeMailbox::default();
        let first = mailbox
            .on_child_terminal(
                child("c1", "p1", "Worker", "completed", Some("t1")),
                false,
                false,
                now,
            )
            .expect("initial wake dispatch");
        assert!(first.message.contains("Worker"));

        // Attempt 1 times out in tick(), moving entries back to queued.
        let expired_at = now + WAKE_ACCEPT_TIMEOUT + Duration::from_millis(10);
        assert!(mailbox.tick(expired_at, |_| false).is_empty());
        assert_eq!(mailbox.queued_wake_count("p1"), 1);

        // Retry (Attempt 2) dispatches after backoff.
        let retry_at = expired_at + WAKE_RETRY_DELAY + Duration::from_millis(10);
        let retried = mailbox.tick(retry_at, |_| false);
        assert_eq!(retried.len(), 1);
        let second = &retried[0];
        assert_ne!(first.attempt_id, second.attempt_id);
        mailbox.mark_wake_resuming("p1", second.attempt_id);

        // Late failure or resume from obsolete Attempt 1 must NOT disturb Attempt 2.
        mailbox.on_wake_failed("p1", first.attempt_id, retry_at);
        assert!(
            mailbox
                .prepare_resumed_wake("p1", first.generation, first.attempt_id, false)
                .is_none()
        );
        // Attempt 2 still resumes cleanly.
        let msg = mailbox
            .prepare_resumed_wake("p1", second.generation, second.attempt_id, false)
            .expect("attempt 2 should remain intact");
        assert!(msg.contains("Worker"));
        // Re-calling prepare_resumed_wake on Attempt 2 after resuming=false returns None (no double dispatch).
        assert!(
            mailbox
                .prepare_resumed_wake("p1", second.generation, second.attempt_id, false)
                .is_none()
        );
    }

    #[test]
    fn failed_wake_does_not_retry_a_collected_report_without_a_turn_id() {
        let now = Instant::now();
        let mut mailbox = WakeMailbox::default();
        let report = || child("c", "p", "Worker", "errored", None);
        let wake = mailbox
            .on_child_terminal(report(), false, false, now)
            .unwrap();
        mailbox.on_report_delivered("p", "p", "c", None);
        mailbox.on_wake_failed("p", wake.attempt_id, now);
        assert!(mailbox.tick(now + WAKE_RETRY_DELAY, |_| false).is_empty());

        // A later launch of the same child can fail before it gets a turn, too.
        mailbox.on_child_started("p", "c");
        assert!(
            mailbox
                .on_child_terminal(report(), false, false, now)
                .is_some()
        );
    }

    #[test]
    fn blocked_wake_cancelled_during_resume_and_pruned_on_retry() {
        let now = Instant::now();
        let mut mailbox = WakeMailbox::default();
        let dispatch = mailbox
            .on_server_request(
                ServerRequestInfo {
                    request_id: "req-1",
                    thread_id: "c1",
                    method: "item/commandExecution/requestApproval",
                    params: &json!({}),
                },
                Some(child("c1", "p1", "Builder", "running", Some("t1"))),
                false,
                false,
                now,
            )
            .unwrap();
        mailbox.mark_wake_resuming("p1", dispatch.attempt_id);
        assert!(mailbox.on_server_request_resolved("req-1"));
        assert!(
            mailbox
                .prepare_resumed_wake("p1", dispatch.generation, dispatch.attempt_id, false)
                .is_none(),
            "resolved request during resume must cancel stale blocked wake"
        );

        // If resolved after turn/start submission and the wake fails, requeue must drop it.
        let d2 = mailbox
            .on_server_request(
                ServerRequestInfo {
                    request_id: "req-2",
                    thread_id: "c1",
                    method: "item/commandExecution/requestApproval",
                    params: &json!({}),
                },
                Some(child("c1", "p1", "Builder", "running", Some("t1"))),
                false,
                false,
                now,
            )
            .unwrap();
        mailbox.on_server_request_resolved("req-2");
        mailbox.on_wake_failed("p1", d2.attempt_id, now);
        assert_eq!(mailbox.queued_wake_count("p1"), 0);
    }

    #[test]
    fn urgent_wake_preserves_completions_and_ignores_old_steer_acknowledgments() {
        let now = Instant::now();
        let mut mailbox = WakeMailbox::default();
        mailbox.on_child_terminal(
            child("c1", "parent", "Done", "completed", Some("t1")),
            true,
            false,
            now,
        );
        let ask = |mailbox: &mut WakeMailbox| {
            mailbox.on_server_request(
                ServerRequestInfo {
                    request_id: "request",
                    thread_id: "c2",
                    method: "item/commandExecution/requestApproval",
                    params: &json!({}),
                },
                Some(child("c2", "parent", "Waiting", "running", Some("t2"))),
                true,
                false,
                now,
            );
            mailbox.begin_steer("parent", "request", now).unwrap()
        };
        let (old, text) = ask(&mut mailbox);
        assert!(text.contains("Waiting") && !text.contains("Done"));
        assert!(mailbox.on_server_request_resolved("request"));
        let (new, _) = ask(&mut mailbox);
        mailbox.finish_steer("request", old, true);
        assert!(mailbox.tick(now, |_| false).is_empty());
        let wake = mailbox.tick(now + WAKE_ACCEPT_TIMEOUT, |_| false);
        assert_eq!(wake.len(), 1);
        assert!(wake[0].message.contains("Done") && wake[0].message.contains("Waiting"));
        mailbox.finish_steer("request", new, true);
        assert!(mailbox.pending_request_for("c2").is_some());
    }

    #[test]
    fn nonblocking_request_does_not_escalate_and_nested_turn_still_wakes_parent() {
        let now = Instant::now();
        let mut mailbox = WakeMailbox::default();
        assert!(
            mailbox
                .on_server_request(
                    ServerRequestInfo {
                        request_id: "req-nb",
                        thread_id: "c1",
                        method: "item/tool/requestUserInput",
                        params: &json!({"isBlocking": false}),
                    },
                    Some(child("c1", "p1", "Worker", "running", Some("t1"))),
                    false,
                    false,
                    now,
                )
                .is_none()
        );
        assert!(mailbox.pending_request_for("c1").is_none());

        // Turn 1 delivered directly to parent; turn 2 (from a nested wake) MUST still wake parent.
        mailbox.on_report_delivered("p1", "p1", "c1", Some("t1"));
        assert!(
            mailbox
                .on_child_terminal(
                    child("c1", "p1", "Worker", "completed", Some("t1")),
                    false,
                    false,
                    now
                )
                .is_none()
        );
        assert!(
            mailbox
                .on_child_terminal(
                    child("c1", "p1", "Worker", "completed", Some("t2")),
                    false,
                    false,
                    now
                )
                .is_some()
        );
    }

    #[test]
    fn sibling_waiter_does_not_suppress_immediate_parents_wake() {
        let now = Instant::now();
        let mut mailbox = WakeMailbox::default();
        mailbox.on_report_delivered("sibling", "p1", "c1", Some("t1"));
        assert!(
            mailbox
                .on_child_terminal(
                    child("c1", "p1", "Worker", "completed", Some("t1")),
                    false,
                    false,
                    now
                )
                .is_some()
        );
    }

    #[test]
    fn pacer_scales_with_fresh_availability_and_softly_throttles_exhausted_pool() {
        let now = Instant::now();
        let mut pacer = LaunchPacer::new(10, Duration::from_secs(10));
        // Generic text containing "capacity" must NOT trip pressure cooldown.
        assert!(!pacer.record_error(
            PacingHarness::Codex,
            "Vector capacity exceeded while parsing fixture",
            now
        ));
        assert!(pacer.record_error(PacingHarness::Codex, "HTTP 429 Too Many Requests", now));
        assert!(LaunchPacer::is_pressure_error("server is overloaded"));
        assert!(LaunchPacer::is_pressure_error("server_is_overloaded"));

        // 4 accounts: all 4 available for existing sessions, but 2 in capacity backoff => 2 fresh.
        let pool = PoolPressureSnapshot {
            codex: HarnessPoolHealth {
                total_accounts: 4,
                available_accounts: 4,
                fresh_available_accounts: 2,
                backoff_accounts: 2,
                quota_limited_accounts: 0,
                inflight_requests: 0,
            },
            claude: HarnessPoolHealth::default(),
        };
        let fresh_pacer = LaunchPacer::new(10, Duration::from_secs(10));
        assert_eq!(
            fresh_pacer.effective_limit(PacingHarness::Codex, &pool, now),
            5
        );

        // Exhausted relay pool throttles smoothly to 1 probe slot instead of hard-denying.
        let exhausted = PoolPressureSnapshot {
            codex: HarnessPoolHealth {
                total_accounts: 2,
                available_accounts: 0,
                fresh_available_accounts: 0,
                backoff_accounts: 0,
                quota_limited_accounts: 2,
                inflight_requests: 0,
            },
            claude: HarnessPoolHealth::default(),
        };
        assert_eq!(
            fresh_pacer.effective_limit(PacingHarness::Codex, &exhausted, now),
            1
        );
        let status = fresh_pacer.status_json(PacingHarness::Codex, 0, &exhausted, now);
        assert_eq!(status["phase"], "pool_exhausted");
    }

    #[test]
    fn shared_orchestration_enforces_exclusive_ownership_committed_idempotency_and_worktree_consumers()
     {
        let now = Instant::now();
        let shared = SharedOrchestration::new();
        let empty = PoolPressureSnapshot::default();
        let conn_a = shared.next_connection_id();
        let conn_b = shared.next_connection_id();

        // Cross-connection idempotency commits durably and survives guard drop.
        let idem1 = shared.reserve_idempotency("p1", "k1", "call-1").unwrap();
        assert_eq!(
            shared
                .reserve_idempotency("p1", "k1", "call-2")
                .unwrap_err(),
            IdempotencyConflict::InFlight("call-1".into())
        );
        idem1.commit("child-1".into());
        assert_eq!(
            shared
                .reserve_idempotency("p1", "k1", "call-2")
                .unwrap_err(),
            IdempotencyConflict::Accepted("child-1".into())
        );
        shared.forget_idempotency_for_agent("child-1");
        let _idem_reused = shared.reserve_idempotency("p1", "k1", "call-3").unwrap();

        // Exclusive launch guards prevent two connections owning the same child,
        // and connection teardown reclaims committed slots without leaking.
        let mut launch1 = shared
            .try_reserve_launch(
                LaunchRequest {
                    connection_id: conn_a,
                    reservation_id: "call-1",
                    root: "p1",
                    harness: PacingHarness::Codex,
                    max_tree: 2,
                },
                &empty,
                now,
            )
            .unwrap();
        assert!(launch1.rekey("child-1"));
        assert!(
            shared
                .try_reserve_launch(
                    LaunchRequest {
                        connection_id: conn_b,
                        reservation_id: "child-1",
                        root: "p1",
                        harness: PacingHarness::Codex,
                        max_tree: 2,
                    },
                    &empty,
                    now,
                )
                .is_err(),
            "second connection must not acquire a duplicate guard for child-1"
        );
        launch1.commit();

        let launch_b = shared
            .try_reserve_launch(
                LaunchRequest {
                    connection_id: conn_b,
                    reservation_id: "child-2",
                    root: "p1",
                    harness: PacingHarness::Codex,
                    max_tree: 2,
                },
                &empty,
                now,
            )
            .unwrap();
        launch_b.commit();

        // Connection A disconnects: only conn_a's slot is reclaimed; conn_b's remains.
        shared.release_connection_launches(conn_a);
        let (_, status) = shared.pacing_status(PacingHarness::Codex, &empty, now);
        assert_eq!(status["occupied"], 1);
        shared.release_connection_launches(conn_b);
        let (_, status) = shared.pacing_status(PacingHarness::Codex, &empty, now);
        assert_eq!(status["occupied"], 0);

        // Cross-connection worktree consumer tracking + exclusive cleanup claim.
        let wt = PathBuf::from("/tmp/example-wt");
        shared.register_worktree_consumer(&wt, "child-1");
        shared.register_worktree_consumer(&wt, "grandchild-1");
        assert!(
            shared.try_claim_worktree_cleanup(&wt, "child-1").is_none(),
            "grandchild consumer must block worktree deletion"
        );
        let claim = shared
            .try_claim_worktree_cleanup(&wt, "grandchild-1")
            .expect("last consumer deleted should grant exclusive claim");
        assert!(
            shared
                .try_claim_worktree_cleanup(&wt, "other-conn")
                .is_none(),
            "second connection must not concurrently delete the same worktree"
        );
        drop(claim);
    }

    #[test]
    fn control_lane_prioritizes_interrupts() {
        assert_eq!(request_lane("turn/interrupt"), Lane::Control);
        assert_eq!(request_lane("turn/start"), Lane::Turn);
    }

    #[test]
    fn wake_messages_round_trip_to_native_subagent_activity_items() {
        let single_done = format_wake_message(&[WakeEntry {
            key: "k1".into(),
            agent_id: "01a2951b-6aa7-72b0-925b-b75c034b5b5a".into(),
            agent_name: "Review \"parser\" (v2/beta)".into(),
            kind: WakeKind::Completion {
                status: "completed".into(),
                turn_id: None,
            },
        }]);
        assert!(!single_done.contains("wait_agent"));
        let done_items = wake_user_message_activities(&json!({
            "id": "item-1",
            "type": "userMessage",
            "content": [{"type": "text", "text": single_done, "text_elements": []}]
        }))
        .expect("single completion wake should parse");
        assert_eq!(done_items.len(), 1);
        assert_eq!(done_items[0]["type"], "subAgentActivity");
        assert_eq!(done_items[0]["id"], "item-1");
        assert_eq!(
            done_items[0]["agentThreadId"],
            "01a2951b-6aa7-72b0-925b-b75c034b5b5a"
        );
        assert_eq!(
            done_items[0]["agentPath"],
            "/root/Review \"parser\" (v2 beta)"
        );
        assert_eq!(done_items[0]["kind"], "completed");

        let single_interrupted = format_wake_message(&[WakeEntry {
            key: "k2".into(),
            agent_id: "child-2".into(),
            agent_name: "Worker".into(),
            kind: WakeKind::Completion {
                status: "interrupted".into(),
                turn_id: None,
            },
        }]);
        let interrupted_items = wake_user_message_activities(&json!({
            "id": "item-2",
            "type": "userMessage",
            "content": [{"type": "text", "text": single_interrupted}]
        }))
        .unwrap();
        assert_eq!(interrupted_items[0]["kind"], "interrupted");

        let single_blocked = format_wake_message(&[WakeEntry {
            key: "k3".into(),
            agent_id: "child-3".into(),
            agent_name: "Approval Worker".into(),
            kind: WakeKind::BlockedRequest {
                request_id: "req-1".into(),
                kind: PendingRequestKind::Approval,
                method: "item/commandExecution/requestApproval".into(),
            },
        }]);
        let blocked_items = wake_user_message_activities(&json!({
            "id": "item-3",
            "type": "userMessage",
            "content": [{"type": "text", "text": single_blocked}]
        }))
        .unwrap();
        assert_eq!(blocked_items[0]["kind"], "interacted");
        assert_eq!(blocked_items[0]["agentThreadId"], "child-3");

        let multi = format_wake_message(&[
            WakeEntry {
                key: "m1".into(),
                agent_id: "child-a".into(),
                agent_name: "Worker A".into(),
                kind: WakeKind::Completion {
                    status: "completed".into(),
                    turn_id: None,
                },
            },
            WakeEntry {
                key: "m2".into(),
                agent_id: "child-b".into(),
                agent_name: "Worker B".into(),
                kind: WakeKind::BlockedRequest {
                    request_id: "req-2".into(),
                    kind: PendingRequestKind::UserInput,
                    method: "item/tool/requestUserInput".into(),
                },
            },
        ]);
        let multi_items = wake_user_message_activities(&json!({
            "id": "item-4",
            "type": "userMessage",
            "content": [{"type": "text", "text": multi}]
        }))
        .unwrap();
        assert_eq!(multi_items.len(), 2);
        assert_eq!(multi_items[0]["id"], "item-4:subagent:0");
        assert_eq!(multi_items[0]["kind"], "completed");
        assert_eq!(multi_items[1]["id"], "item-4:subagent:1");
        assert_eq!(multi_items[1]["kind"], "interacted");

        // Regular user prompts and annotated inputs must never be rewritten.
        assert!(
            wake_user_message_activities(&json!({
                "id": "u1",
                "type": "userMessage",
                "content": [{"type": "text", "text": "Delegated agent status check please"}]
            }))
            .is_none()
        );
        assert!(
            wake_user_message_activities(&json!({
                "id": "u2",
                "type": "userMessage",
                "content": [
                    {"type": "text", "text": single_done, "text_elements": [{"placeholder": "@x"}]}
                ]
            }))
            .is_none()
        );
    }
}
