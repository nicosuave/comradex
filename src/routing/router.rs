use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tracing::{error, info, warn};

use crate::{
    auth::{ManagedAuthHealth, ManagedAuthStatus, QuotaOwner, managed_quota_owner},
    config::{AccountConfig, Config, PoolConfig, normalize_codex_home},
    routing::{AffinityStore, ThreadKey},
    usage::{CreditBalance, UsageSnapshot},
};

#[derive(Debug, Clone)]
pub struct Selection {
    pub account_id: String,
    pub bound: bool,
    pub thread: Option<ThreadKey>,
    /// Affinity epoch captured at selection time. Dispatch must re-check this after every
    /// await (credential resolve, refresh, connect) and refuse to wire a stale generation.
    pub account_generation: u64,
    /// Monotonic selection id for `selected vs wired` post-hoc log correlation.
    pub seq: u64,
    /// A retry's excluded account must not supersede its alternate during validation.
    excluded_account: Option<String>,
}

/// How long credential resolution may take before a fresh (unbound) selection is treated as
/// too old to wire without a re-select. Bound threads stay fail-closed instead of switching.
pub const SLOW_CREDENTIAL_RESOLVE_THRESHOLD: Duration = Duration::from_millis(500);

/// Why a stamped [`Selection`] must not be wired after an await boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectionStaleReason {
    UnknownAccount,
    NotPoolMember,
    NeedsLogin,
    LoginInProgress,
    SubscriptionBlocked,
    Quota,
    Avoid,
    EpochChanged,
    BindingChanged,
    PreferredSuperseded,
    PreservedSuperseded,
}

impl std::fmt::Display for SelectionStaleReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let reason = match self {
            Self::UnknownAccount => "unknown_account",
            Self::NotPoolMember => "not_pool_member",
            Self::NeedsLogin => "needs_login",
            Self::LoginInProgress => "login_in_progress",
            Self::SubscriptionBlocked => "subscription_blocked",
            Self::Quota => "quota",
            Self::Avoid => "temporary_failure",
            Self::EpochChanged => "epoch_changed",
            Self::BindingChanged => "binding_changed",
            Self::PreferredSuperseded => "preferred_superseded",
            Self::PreservedSuperseded => "preserved_superseded",
        };
        write!(f, "{reason}")
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingSnapshot {
    #[serde(default)]
    pub preferred_accounts: BTreeMap<String, String>,
    #[serde(default)]
    pub preserved_accounts: BTreeMap<String, String>,
    // NOTE (fix1 display honesty): `active_accounts` is the last *fresh pick* per pool. It is
    // only updated on fresh (unbound) selections and never on bound/select_exact traffic, so it
    // must not be read as "the account carrying traffic". Use `wired_accounts` for last-wired.
    #[serde(default)]
    pub active_accounts: BTreeMap<String, String>,
    /// Last account actually wired to upstream per pool (recorded after revalidation, before
    /// send). Updated for bound and fresh traffic alike, unlike `active_accounts`.
    #[serde(default)]
    pub wired_accounts: BTreeMap<String, String>,
    #[serde(default)]
    pub account_states: BTreeMap<String, AccountRoutingStatus>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountRoutingStatus {
    #[serde(default)]
    pub reauth_required: bool,
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at_unix: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_percent: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_updated_at_unix: Option<i64>,
    pub inflight: u64,
    /// Dispatched inference turns, independent of open transport leases.
    #[serde(default)]
    pub active_inference_turns: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub quota_windows: BTreeMap<String, QuotaWindowStatus>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub usage_windows: BTreeMap<String, QuotaWindowStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_credits: Option<crate::reset_credits::ResetCreditsSnapshot>,
    /// Credit balance last reported by the provider, whether or not the account may use it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credit_balance: Option<CreditBalance>,
    /// The account is allowed to use its credit balance once its included quota is gone.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub use_credits: bool,
    /// The account's included quota is spent and its credit balance is funding its requests.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub using_credits: bool,
    /// Soft preference for fresh admissions only; the account remains available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_backoff_until_unix: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaWindowStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used_percent: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at_unix: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_window_seconds: Option<u64>,
}

#[derive(Debug, Default)]
struct AccountRuntime {
    quota_failure_generation: u64,
    quota_owner: Option<QuotaOwner>,
    reauth_required: bool,
    bearer_unusable: bool,
    /// Legacy aggregate header without a named quota window or reset deadline.
    legacy_usage: Option<u8>,
    usage_updated_at_unix: Option<i64>,
    usage_windows: BTreeMap<String, QuotaWindowStatus>,
    reset_credits: Option<crate::reset_credits::ResetCreditsSnapshot>,
    credit_balance: Option<CreditBalance>,
    /// Named in `proxy.use_credits`: reported credits keep it in service past 100%.
    use_credits: bool,
    inflight: u64,
    active_inference_turns: Arc<AtomicU64>,
    last_assigned: u64,
    needs_login: bool,
    needs_login_retry_at: Option<Instant>,
    login_in_progress: bool,
    /// Set while the provider refuses the account itself, such as for an unpaid plan: when
    /// requests may ask again. It outlives that deadline, so an account nothing has proven
    /// usable is not reported as available.
    subscription_retry_at: Option<Instant>,
    quota_until: Option<Instant>,
    quota_reset_at: Option<DateTime<Utc>>,
    quota_evidence: Option<QuotaEvidence>,
    /// When the current Claude limit was recorded, so an older usage poll cannot clear it.
    claude_quota_at: Option<i64>,
    avoid_until: Option<Instant>,
    capacity: CapacityBackoff,
}

/// Owned by one direct turn or streaming HTTP body. Dropping a cancelled
/// request must release pressure even if the relay task cannot run async cleanup.
pub(crate) struct InferenceTurn(Arc<AtomicU64>);

impl Drop for InferenceTurn {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// How long after refusing an account the provider is asked again. Paying an invoice restores
/// the account within minutes and nothing announces it; asking costs one refused request.
const SUBSCRIPTION_RETRY: Duration = Duration::from_secs(5 * 60);
/// How long a session counts toward its account's load after its last request.
const ACTIVE_SESSION: Duration = Duration::from_secs(30 * 60);
/// New sessions stay on their account for hours, so quota expiring sooner than this cannot
/// absorb more of them than quota expiring this far out.
const PLACEMENT_HORIZON_SECONDS: i64 = 24 * 3600;
/// Windows this long hold quota that is lost if unused. Shorter windows refill within a
/// session's lifetime, so they only cap headroom.
pub(crate) const LONG_WINDOW_SECONDS: u64 = 24 * 3600;
const DEFAULT_WINDOW_SECONDS: i64 = 7 * 24 * 3600;

const CAPACITY_REJECTION_WINDOW: Duration = Duration::from_secs(120);
const CAPACITY_BACKOFF_DECAY: Duration = Duration::from_secs(30 * 60);
const CAPACITY_REJECTION_THRESHOLD: usize = 3;

/// Bounded, process-local admission evidence. Successful warm sessions do not erase
/// repeated fresh-admission failures, and capacity never changes quota or auth health.
#[derive(Debug, Default)]
struct CapacityBackoff {
    rejections: VecDeque<Instant>,
    until: Option<Instant>,
    last_trip: Option<Instant>,
    level: u32,
}

impl CapacityBackoff {
    fn active(&self, now: Instant) -> bool {
        self.until.is_some_and(|until| until > now)
    }

    fn record(&mut self, now: Instant) -> Option<Duration> {
        while self
            .rejections
            .front()
            .is_some_and(|at| now.saturating_duration_since(*at) >= CAPACITY_REJECTION_WINDOW)
        {
            self.rejections.pop_front();
        }
        self.rejections.push_back(now);
        if self.rejections.len() < CAPACITY_REJECTION_THRESHOLD {
            return None;
        }
        self.rejections.clear();
        if self
            .last_trip
            .is_some_and(|at| now.saturating_duration_since(at) >= CAPACITY_BACKOFF_DECAY)
        {
            self.level = 0;
        }
        let delay = Duration::from_secs((60_u64 << self.level).min(600));
        self.until = Some(
            self.until
                .map_or(now + delay, |until| until.max(now + delay)),
        );
        self.last_trip = Some(now);
        self.level = (self.level + 1).min(4);
        Some(delay)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum QuotaWindow {
    Primary,
    Secondary,
    Tertiary,
}

#[derive(Debug, Clone, Copy)]
struct WindowEvidence {
    used_percent: Option<f32>,
    reset_at: Option<DateTime<Utc>>,
}

type QuotaEvidence = HashMap<QuotaWindow, WindowEvidence>;

pub struct Router {
    pub auth_health: ManagedAuthHealth,
    managed_homes: HashMap<String, std::path::PathBuf>,
    claude_homes: HashMap<String, std::path::PathBuf>,
    pub affinity: Arc<AffinityStore>,
    accounts: Mutex<HashMap<String, AccountRuntime>>,
    preferred: Mutex<HashMap<String, String>>,
    preserved: Mutex<HashMap<String, String>>,
    active: Mutex<HashMap<String, String>>,
    wired: Mutex<HashMap<String, String>>,
    /// Last request of each session on each account, keyed by the session's soft routing key.
    sessions: Mutex<HashMap<(ThreadKey, String), Instant>>,
    sequence: AtomicU64,
    switch_at: u8,
    /// Banked resets count toward placement only when Comradex redeems them itself.
    auto_redeem_resets: bool,
}

impl AccountRuntime {
    fn auth_unavailable(&self) -> bool {
        self.needs_login || self.bearer_unusable
    }

    fn subscription_blocked(&self, now: Instant) -> bool {
        self.subscription_retry_at.is_some_and(|at| at > now)
    }

    /// Conditions that disqualify an account from *any* work, bound or fresh. This is the
    /// single source of truth for every selector and for `validate_selection`: when a
    /// selector and its validator disagree, the selector hands back a selection its own
    /// validator rejects, and fail-closed callers turn that into a 503.
    fn hard_block(&self, now: Instant, wall_now: DateTime<Utc>) -> Option<SelectionStaleReason> {
        if self.auth_unavailable() {
            return Some(SelectionStaleReason::NeedsLogin);
        }
        if self.login_in_progress {
            return Some(SelectionStaleReason::LoginInProgress);
        }
        if self.subscription_blocked(now) {
            return Some(SelectionStaleReason::SubscriptionBlocked);
        }
        if self.quota_blocked(now, wall_now) {
            return Some(SelectionStaleReason::Quota);
        }
        None
    }

    /// The short transient cooldown `soft_failure` sets. It keeps *fresh* placements off the
    /// account, but bound work stays put: rebinding a warm cohort over a few seconds of
    /// transient trouble throws away more than it saves.
    fn avoided(&self, now: Instant) -> bool {
        self.avoid_until.is_some_and(|until| until > now)
    }

    /// Whether this account may take work of the given kind right now.
    fn dispatch_block(
        &self,
        bound: bool,
        now: Instant,
        wall_now: DateTime<Utc>,
    ) -> Option<SelectionStaleReason> {
        self.hard_block(now, wall_now)
            .or_else(|| (!bound && self.avoided(now)).then_some(SelectionStaleReason::Avoid))
    }

    fn usage_at(&self, now: DateTime<Utc>) -> Option<u8> {
        self.usage_windows
            .values()
            .filter(|window| {
                window
                    .reset_at_unix
                    .is_none_or(|reset| reset > now.timestamp())
            })
            .filter_map(|window| window.used_percent)
            .chain(self.legacy_usage)
            .max()
    }

    /// Percent of a window per hour this account must use so none of its included quota,
    /// or its banked resets when `count_credits`, expires unused. A reserved account offers
    /// only its surplus over an even pace and keeps its banked resets.
    fn placement_rate(&self, now: DateTime<Utc>, reserved: bool, count_credits: bool) -> f64 {
        let now_unix = now.timestamp();
        let headroom = if reserved {
            self.reserve_surplus(now_unix)
        } else {
            f64::from(100u8.saturating_sub(self.usage_at(now).unwrap_or(0)))
        };
        // An unstarted window begins with the next request.
        let window_deadline = self
            .usage_windows
            .values()
            .filter(|window| window.used_percent.is_some())
            .filter_map(|window| {
                let length = window
                    .limit_window_seconds
                    .filter(|length| *length >= LONG_WINDOW_SECONDS)?;
                match window.reset_at_unix {
                    Some(reset) if reset <= now_unix => None,
                    Some(reset) => Some(reset - now_unix),
                    None => Some(i64::try_from(length).unwrap_or(i64::MAX)),
                }
            })
            .min()
            .unwrap_or(DEFAULT_WINDOW_SECONDS);
        let credits = if count_credits && !reserved {
            self.redeemable_credit_expiries(now)
        } else {
            Vec::new()
        };
        // A banked reset can be used only after the current headroom is spent.
        let deadline = credits.iter().copied().fold(window_deadline, i64::min);
        let hours = |seconds: i64| seconds.max(PLACEMENT_HORIZON_SECONDS) as f64 / 3600.0;
        headroom / hours(deadline)
            + credits
                .iter()
                .map(|expiry| 100.0 / hours(*expiry))
                .sum::<f64>()
    }

    /// Quota above an even pace through each long window. The owner of a reserved account
    /// keeps the rest; anything above that line would expire unused. Short windows refill
    /// within a session, so they only cap headroom. Unknown timing reserves the whole window.
    fn reserve_surplus(&self, now: i64) -> f64 {
        let windows = || {
            self.usage_windows
                .values()
                .filter(move |window| window.reset_at_unix.is_none_or(|reset| reset > now))
                .filter(|window| window.used_percent.is_some())
        };
        let short = |window: &QuotaWindowStatus| {
            window
                .limit_window_seconds
                .is_some_and(|length| length < LONG_WINDOW_SECONDS)
        };
        if windows().all(short) {
            return 0.0;
        }
        windows()
            .filter_map(|window| {
                let headroom = f64::from(100u8.saturating_sub(window.used_percent?));
                if short(window) {
                    return Some(headroom);
                }
                let left = match (window.reset_at_unix, window.limit_window_seconds) {
                    (Some(reset), Some(length)) if length > 0 => {
                        ((reset - now) as f64 / length as f64).clamp(0.0, 1.0)
                    }
                    _ => 1.0,
                };
                Some(headroom - 100.0 * left)
            })
            .chain(self.legacy_usage.map(|used| -f64::from(used)))
            .reduce(f64::min)
            .unwrap_or(0.0)
            .max(0.0)
    }

    /// Seconds until each redeemable banked reset expires. A reset without an expiry is never
    /// wasted, so it adds no urgency.
    fn redeemable_credit_expiries(&self, now: DateTime<Utc>) -> Vec<i64> {
        self.reset_credits
            .as_ref()
            .and_then(|snapshot| snapshot.credits.as_ref())
            .into_iter()
            .flatten()
            .filter(|credit| credit.can_redeem_at(now))
            .filter_map(|credit| DateTime::parse_from_rfc3339(credit.expires_at.as_ref()?).ok())
            .map(|expiry| expiry.timestamp() - now.timestamp())
            .collect()
    }

    /// Credits can keep upstream requests succeeding after included quota is spent.
    /// Enforce reported exhaustion before dispatch, without waiting for a rejection,
    /// unless the account may use those credits. An upstream rejection always blocks.
    fn quota_blocked(&self, now: Instant, wall_now: DateTime<Utc>) -> bool {
        self.quota_until.is_some_and(|until| until > now)
            || (self.included_quota_spent(wall_now) && !self.may_use_credits())
    }

    fn included_quota_spent(&self, wall_now: DateTime<Utc>) -> bool {
        self.usage_at(wall_now).is_some_and(|usage| usage >= 100)
    }

    fn may_use_credits(&self) -> bool {
        self.use_credits
            && self
                .credit_balance
                .as_ref()
                .is_some_and(CreditBalance::available)
    }

    /// Past its included quota and kept in service by its credit balance. Such an account takes
    /// work only when no pool member can serve it from included quota.
    fn using_credits(&self, now: Instant, wall_now: DateTime<Utc>) -> bool {
        self.included_quota_spent(wall_now) && !self.quota_blocked(now, wall_now)
    }
}

impl Router {
    async fn account_runtimes(
        &self,
    ) -> tokio::sync::MutexGuard<'_, HashMap<String, AccountRuntime>> {
        let mut accounts = self.accounts.lock().await;
        let now = Utc::now().timestamp().max(0) as u64;
        for (name, runtime) in accounts.iter_mut() {
            expire_claude_usage(runtime, now as i64);
            if runtime
                .quota_owner
                .as_ref()
                .is_some_and(QuotaOwner::is_known)
                && (runtime.quota_until.is_some()
                    || runtime.quota_evidence.is_some()
                    || runtime.legacy_usage.is_some()
                    || !runtime.usage_windows.is_empty()
                    || runtime.reset_credits.is_some()
                    || runtime.subscription_retry_at.is_some())
            {
                self.reconcile_quota_owner(name, runtime);
            }
            let status = match self.managed_homes.get(name) {
                Some(path) => self.auth_health.status_normalized(path, now),
                _ => ManagedAuthStatus::default(),
            };
            runtime.reauth_required = status.reauth_required;
            runtime.bearer_unusable = status.bearer_unusable;
        }
        accounts
    }

    fn reconcile_quota_owner(&self, account: &str, runtime: &mut AccountRuntime) {
        if let Some(home) = self.claude_homes.get(account) {
            if let Ok(current) = crate::claude::auth::read(home) {
                Self::reconcile_quota_owner_snapshot(runtime, &current.owner());
            }
            return;
        }
        let Some(home) = self.managed_homes.get(account) else {
            return;
        };
        let Ok(current) = managed_quota_owner(home) else {
            return;
        };
        Self::reconcile_quota_owner_snapshot(runtime, &current);
    }

    fn reconcile_quota_owner_snapshot(runtime: &mut AccountRuntime, current: &QuotaOwner) {
        if runtime
            .quota_owner
            .as_ref()
            .is_some_and(|old| old.is_known() && current.is_known() && old != current)
        {
            runtime.quota_until = None;
            runtime.quota_reset_at = None;
            runtime.quota_evidence = None;
            runtime.legacy_usage = None;
            runtime.usage_updated_at_unix = None;
            runtime.usage_windows.clear();
            runtime.reset_credits = None;
            runtime.credit_balance = None;
            runtime.subscription_retry_at = None;
            runtime.quota_failure_generation = runtime.quota_failure_generation.wrapping_add(1);
            runtime.quota_owner = None;
        }
    }

    /// Check the actual managed file, never register a response's old credentials as current.
    /// The caller holds the runtime lock through both this check and the ensuing mutation.
    fn accepts_quota_owner(
        &self,
        account: &str,
        runtime: &mut AccountRuntime,
        owner: &QuotaOwner,
    ) -> bool {
        if let Some(home) = self.claude_homes.get(account) {
            let Ok(current) = crate::claude::auth::read(home) else {
                return false;
            };
            if current.owner() != *owner {
                return false;
            }
            Self::reconcile_quota_owner_snapshot(runtime, owner);
        }
        if let Some(home) = self.managed_homes.get(account) {
            let Ok(current) = managed_quota_owner(home) else {
                return false;
            };
            if &current != owner {
                return false;
            }
            Self::reconcile_quota_owner_snapshot(runtime, &current);
        }
        // Inbound aliases have no authoritative current credential file. Preserve their
        // existing alias-scoped semantics rather than letting competing callers reset quota.
        runtime.quota_owner = Some(owner.clone());
        true
    }

    pub fn new(config: &Config, affinity: Arc<AffinityStore>) -> Self {
        Self {
            auth_health: ManagedAuthHealth::default(),
            claude_homes: config
                .accounts
                .iter()
                .filter_map(|(name, account)| match account {
                    AccountConfig::ClaudeHome { path } => Some((name.clone(), path.clone())),
                    _ => None,
                })
                .collect(),
            managed_homes: config
                .accounts
                .iter()
                .filter_map(|(name, account)| {
                    let AccountConfig::CodexHome { path } = account else {
                        return None;
                    };
                    normalize_codex_home(path)
                        .ok()
                        .map(|home| (name.clone(), home))
                })
                .collect(),
            affinity,
            accounts: Mutex::new(
                config
                    .accounts
                    .keys()
                    .map(|k| {
                        let runtime = AccountRuntime {
                            use_credits: config.proxy.use_credits.contains(k),
                            ..AccountRuntime::default()
                        };
                        (k.clone(), runtime)
                    })
                    .collect(),
            ),
            preferred: Mutex::new(
                config
                    .pools
                    .iter()
                    .filter_map(|(pool, config)| {
                        config
                            .preferred
                            .as_ref()
                            .map(|account| (pool.clone(), account.clone()))
                    })
                    .collect(),
            ),
            preserved: Mutex::new(
                config
                    .pools
                    .iter()
                    .filter_map(|(pool, config)| {
                        config
                            .preserved
                            .as_ref()
                            .map(|account| (pool.clone(), account.clone()))
                    })
                    .collect(),
            ),
            active: Mutex::new(HashMap::new()),
            wired: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            sequence: AtomicU64::new(1),
            switch_at: config.proxy.switch_at,
            auto_redeem_resets: config.proxy.auto_redeem_resets,
        }
    }

    pub async fn select(
        &self,
        pool_name: &str,
        pool: &PoolConfig,
        thread: Option<ThreadKey>,
        exclude: Option<&str>,
    ) -> Option<Selection> {
        self.select_with_preference(pool_name, pool, thread, exclude, None)
            .await
    }

    /// Selects an account for fresh work while preferring an existing transport account only
    /// while it remains below the normal rotation threshold.
    pub async fn select_preferred(
        &self,
        pool_name: &str,
        pool: &PoolConfig,
        preferred: &str,
    ) -> Option<Selection> {
        self.select_with_preference(pool_name, pool, None, None, Some(preferred))
            .await
    }

    /// Counts a session toward its account's load until it has been idle for 30 minutes.
    /// Sessions stay on their account for hours, so load measured by in-flight requests
    /// alone would let one account fill while another idles.
    pub async fn note_session(&self, key: &ThreadKey, account: &str) {
        let now = Instant::now();
        let mut sessions = self.sessions.lock().await;
        sessions.retain(|_, at| now.duration_since(*at) < ACTIVE_SESSION);
        sessions.insert((key.clone(), account.to_owned()), now);
    }

    /// Stops counting a session that left `account` before being served there.
    pub async fn forget_session(&self, key: &ThreadKey, account: &str) {
        self.sessions
            .lock()
            .await
            .remove(&(key.clone(), account.to_owned()));
    }

    async fn session_counts(&self) -> HashMap<String, usize> {
        let now = Instant::now();
        let mut counts = HashMap::new();
        for ((_, account), at) in self.sessions.lock().await.iter() {
            if now.duration_since(*at) < ACTIVE_SESSION {
                *counts.entry(account.clone()).or_default() += 1;
            }
        }
        counts
    }

    async fn select_with_preference(
        &self,
        pool_name: &str,
        pool: &PoolConfig,
        thread: Option<ThreadKey>,
        exclude: Option<&str>,
        preferred: Option<&str>,
    ) -> Option<Selection> {
        let now = Instant::now();
        let wall_now = Utc::now();
        let sessions = self.session_counts().await;
        let binding = match &thread {
            Some(key) => self.affinity.get(key).await,
            None => None,
        };
        let binding_epoch = match &binding {
            Some(binding) => Some(self.affinity.account_epoch(&binding.account_id).await),
            None => None,
        };
        let mut accounts = self.account_runtimes().await;
        for runtime in accounts.values_mut() {
            if runtime.needs_login
                && runtime
                    .needs_login_retry_at
                    .is_some_and(|until| until <= now)
            {
                runtime.needs_login = false;
                runtime.needs_login_retry_at = None;
            }
            reconcile_expired_quota(runtime, now, wall_now);
        }
        let (configured_preferred, preserved) = self.account_order(pool_name).await;
        if let Some(binding) = binding {
            // The preserved account is a last resort. A thread that fell back to it returns to
            // the preferred account once that can take work, rather than draining the reserve.
            let preferred_reclaims = preserved.as_deref() == Some(binding.account_id.as_str())
                && configured_preferred.as_deref().is_some_and(|id| {
                    id != binding.account_id
                        && exclude != Some(id)
                        && pool.members.iter().any(|member| member == id)
                        && accounts.get(id).is_some_and(|a| {
                            a.dispatch_block(false, now, wall_now).is_none()
                                && !a.capacity.active(now)
                                && a.usage_at(wall_now)
                                    .is_none_or(|usage| usage < self.switch_at)
                        })
                });
            // Included quota anywhere in the pool comes before credits, exactly as it
            // would if this account were blocked at 100%.
            let included_quota_elsewhere = pool.members.iter().any(|id| {
                *id != binding.account_id
                    && exclude != Some(id.as_str())
                    && accounts.get(id).is_some_and(|a| {
                        a.dispatch_block(false, now, wall_now).is_none()
                            && !a.using_credits(now, wall_now)
                    })
            });
            let eligible = !preferred_reclaims
                && exclude != Some(binding.account_id.as_str())
                && pool.members.contains(&binding.account_id)
                && accounts.get(&binding.account_id).is_some_and(|a| {
                    // Keep warm cohorts past the soft switch threshold and through a
                    // transient cooldown, but leave accounts whose included quota is
                    // exhausted or whose credential is unusable.
                    binding_epoch == Some(binding.account_generation)
                        && a.dispatch_block(true, now, wall_now).is_none()
                        && !(included_quota_elsewhere && a.using_credits(now, wall_now))
                });
            if eligible {
                let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
                return Some(Selection {
                    account_id: binding.account_id,
                    bound: true,
                    thread,
                    account_generation: binding_epoch.unwrap_or(binding.account_generation),
                    seq,
                    excluded_account: exclude.map(str::to_owned),
                });
            }
        }
        let is_preserved = |id: &str| preserved.as_deref() == Some(id);
        let eligible = |id: &str| {
            exclude != Some(id)
                && accounts
                    .get(id)
                    .is_some_and(|a| a.dispatch_block(false, now, wall_now).is_none())
        };
        // A preserved account with no surplus over an even pace waits until nothing else is
        // eligible; its surplus would otherwise expire unused.
        let held = |id: &str| {
            is_preserved(id)
                && accounts
                    .get(id)
                    .is_none_or(|a| a.reserve_surplus(wall_now.timestamp()) <= 0.0)
        };
        // Credits are the last resort: an account using them neither holds back the
        // preserved account nor stands in for one in capacity backoff.
        let on_credits = |id: &str| {
            accounts
                .get(id)
                .is_some_and(|a| a.using_credits(now, wall_now))
        };
        let has_unheld = pool
            .members
            .iter()
            .any(|id| !held(id) && eligible(id) && !on_credits(id));
        let eligible = |id: &str| eligible(id) && (!has_unheld || !held(id));
        // Apply the soft capacity preference only after normal eligibility. An
        // unavailable sibling must never turn this preference into an empty pool.
        let has_capacity_alternative = pool
            .members
            .iter()
            .any(|id| eligible(id) && !on_credits(id) && !accounts[id].capacity.active(now));
        let preferred_for_capacity =
            |id: &str| !has_capacity_alternative || !accounts[id].capacity.active(now);
        let eligible = |id: &str| eligible(id) && preferred_for_capacity(id);
        // Running out is harmless when Comradex can refill the account with a banked reset.
        // Past the redemption threshold, other accounts carry new work until the next usage
        // sweep redeems it.
        let below_switch_at = |id: &str| {
            accounts.get(id).is_some_and(|account| {
                let usage = account.usage_at(wall_now);
                usage.is_none_or(|usage| usage < self.switch_at)
                    || (self.auto_redeem_resets
                        && !is_preserved(id)
                        && usage.is_none_or(|usage| {
                            usage < crate::reset_credits::AUTO_REDEEM_AT_PERCENT
                        })
                        && !account.redeemable_credit_expiries(wall_now).is_empty())
            })
        };
        let selected = configured_preferred
            .filter(|id| pool.members.contains(id) && eligible(id) && below_switch_at(id))
            .or_else(|| {
                preferred
                    .filter(|id| {
                        pool.members.iter().any(|member| member == *id)
                            && eligible(id)
                            && below_switch_at(id)
                    })
                    .map(str::to_owned)
            })
            .or_else(|| {
                // Quota that expires sooner goes first, shared among the sessions already
                // using it. Unknown usage counts as full headroom; the first response reports
                // it.
                let key = |id: &str| {
                    let account = &accounts[id];
                    let load = sessions.get(id).copied().unwrap_or(0);
                    let rate =
                        account.placement_rate(wall_now, is_preserved(id), self.auto_redeem_resets);
                    (
                        (on_credits(id), !below_switch_at(id)),
                        rate / (load + 1) as f64,
                        account.inflight,
                        account.last_assigned,
                    )
                };
                pool.members
                    .iter()
                    .filter(|id| eligible(id))
                    .min_by(|a, b| {
                        let (a, b) = (key(a), key(b));
                        a.0.cmp(&b.0)
                            .then(b.1.total_cmp(&a.1))
                            .then(a.2.cmp(&b.2))
                            .then(a.3.cmp(&b.3))
                    })
                    .cloned()
            })?;
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        {
            let a = accounts.get_mut(&selected)?;
            a.last_assigned = seq;
        }
        drop(accounts);
        self.active
            .lock()
            .await
            .insert(pool_name.to_owned(), selected.clone());
        if let Some(key) = thread.clone() {
            let generation = self.affinity.account_epoch(&selected).await;
            if !self.affinity.put(key, selected.clone(), generation).await {
                return None;
            }
            return Some(Selection {
                account_id: selected,
                bound: false,
                thread,
                account_generation: generation,
                seq,
                excluded_account: exclude.map(str::to_owned),
            });
        }
        let account_generation = self.affinity.account_epoch(&selected).await;
        Some(Selection {
            account_id: selected,
            bound: false,
            thread,
            account_generation,
            seq,
            excluded_account: exclude.map(str::to_owned),
        })
    }

    /// Change the preferred account used for new work without disturbing bindings or in-flight
    /// requests. The caller validates pool membership before invoking this method.
    pub async fn set_preferred(&self, pool: &str, account: Option<String>) {
        let mut preferred = self.preferred.lock().await;
        match account {
            Some(account) => {
                preferred.insert(pool.to_owned(), account);
            }
            None => {
                preferred.remove(pool);
            }
        }
    }

    /// Allow or forbid an account to use its credit balance. Forbidding it blocks the account at
    /// its next selection or pre-wire check; requests already in flight finish.
    pub async fn set_use_credits(&self, account: &str, enabled: bool) {
        if let Some(runtime) = self.accounts.lock().await.get_mut(account) {
            runtime.use_credits = enabled;
        }
    }

    pub async fn preferred_account(&self, pool: &str) -> Option<String> {
        self.preferred.lock().await.get(pool).cloned()
    }

    /// Change the preserved account used for new work without disturbing bindings or in-flight
    /// requests. The caller validates pool membership before invoking this method.
    pub async fn set_preserved(&self, pool: &str, account: Option<String>) {
        let mut preserved = self.preserved.lock().await;
        match account {
            Some(account) => {
                preserved.insert(pool.to_owned(), account);
            }
            None => {
                preserved.remove(pool);
            }
        }
    }

    /// Publish both validated roles together; readers observe one consistent pair.
    pub async fn set_account_order(&self, pool: &str, first: Option<String>, last: Option<String>) {
        let mut preferred = self.preferred.lock().await;
        let mut preserved = self.preserved.lock().await;
        preferred.remove(pool);
        preserved.remove(pool);
        if let Some(account) = first {
            preferred.insert(pool.to_owned(), account);
        }
        if let Some(account) = last {
            preserved.insert(pool.to_owned(), account);
        }
    }

    async fn account_order(&self, pool: &str) -> (Option<String>, Option<String>) {
        let preferred = self.preferred.lock().await;
        let preserved = self.preserved.lock().await;
        (preferred.get(pool).cloned(), preserved.get(pool).cloned())
    }

    /// In-memory-only account routing status snapshot with zero filesystem I/O,
    /// reconciling elapsed retry/quota deadlines in memory.
    pub async fn lightweight_account_states(&self) -> BTreeMap<String, AccountRoutingStatus> {
        let now = Instant::now();
        let wall_now = Utc::now();
        let mut accounts = self.accounts.lock().await;
        for runtime in accounts.values_mut() {
            reconcile_runtime(runtime, now, wall_now);
        }
        accounts
            .iter()
            .map(|(name, runtime)| (name.clone(), account_routing_status(runtime, now, wall_now)))
            .collect()
    }

    pub async fn routing_snapshot(&self) -> RoutingSnapshot {
        let now = Instant::now();
        let wall_now = Utc::now();
        let mut accounts = self.account_runtimes().await;
        for runtime in accounts.values_mut() {
            reconcile_runtime(runtime, now, wall_now);
        }
        let account_states = accounts
            .iter()
            .map(|(name, runtime)| (name.clone(), account_routing_status(runtime, now, wall_now)))
            .collect();
        drop(accounts);
        let preferred = self.preferred.lock().await;
        let preserved = self.preserved.lock().await;
        let preferred_accounts = preferred
            .iter()
            .map(|(pool, account)| (pool.clone(), account.clone()))
            .collect();
        let preserved_accounts = preserved
            .iter()
            .map(|(pool, account)| (pool.clone(), account.clone()))
            .collect();
        drop(preserved);
        drop(preferred);
        RoutingSnapshot {
            preferred_accounts,
            preserved_accounts,
            active_accounts: self
                .active
                .lock()
                .await
                .iter()
                .map(|(pool, account)| (pool.clone(), account.clone()))
                .collect(),
            wired_accounts: self
                .wired
                .lock()
                .await
                .iter()
                .map(|(pool, account)| (pool.clone(), account.clone()))
                .collect(),
            account_states,
        }
    }

    /// Record the account actually wired to upstream for a pool. Call only after a selection
    /// passed post-await revalidation, immediately before send. Never updates `active`, so
    /// `active` (last fresh pick) and `wired` (last actually sent) cannot be conflated.
    pub async fn note_wired(&self, pool_name: &str, account: &str) {
        self.wired
            .lock()
            .await
            .insert(pool_name.to_owned(), account.to_owned());
    }

    /// Last account actually wired per pool (as opposed to `active`, the last fresh pick).
    pub async fn wired_account(&self, pool_name: &str) -> Option<String> {
        self.wired.lock().await.get(pool_name).cloned()
    }

    /// Current affinity epoch for an account (no router mutex held across the lookup).
    pub async fn current_generation(&self, account: &str) -> u64 {
        self.affinity.account_epoch(account).await
    }

    /// Revalidate a stamped [`Selection`] after an await boundary (credential resolve, forced
    /// refresh, connect/upgrade) and before touching the wire. Check-then-act only: no router
    /// mutex is held across network I/O. Returns the stale reason on any mismatch; the caller
    /// must abort this wire and either re-select (fresh work) or fail closed (bound work).
    pub async fn validate_selection(
        &self,
        selection: &Selection,
        pool_name: &str,
        pool: &PoolConfig,
    ) -> Result<(), SelectionStaleReason> {
        let now = Instant::now();
        let wall_now = Utc::now();
        // Snapshot runtime state without holding the mutex across affinity I/O below.
        // Evaluated through the same predicate the selectors use, against the same
        // `selection.bound` kind, so this can never reject what a selector just returned.
        let probe = {
            let mut accounts = self.account_runtimes().await;
            for runtime in accounts.values_mut() {
                reconcile_runtime(runtime, now, wall_now);
            }
            accounts
                .get(&selection.account_id)
                .map(|runtime| runtime.dispatch_block(selection.bound, now, wall_now))
        };
        let Some(block) = probe else {
            return Err(SelectionStaleReason::UnknownAccount);
        };
        if !pool
            .members
            .iter()
            .any(|member| member == &selection.account_id)
        {
            return Err(SelectionStaleReason::NotPoolMember);
        }
        if let Some(reason) = block {
            return Err(reason);
        }
        // Epoch check catches `invalidate_account` (auth failure / reauth) mid-resolve.
        let current_epoch = self.affinity.account_epoch(&selection.account_id).await;
        if current_epoch != selection.account_generation {
            error!(
                selected = selection.account_id,
                seq = selection.seq,
                selected_epoch = selection.account_generation,
                current_epoch,
                "selected vs wired mismatch: account epoch changed mid-resolve"
            );
            return Err(SelectionStaleReason::EpochChanged);
        }
        // Bound selections must still own their thread binding at the stamped generation.
        if selection.bound
            && let Some(key) = &selection.thread
        {
            match self.affinity.get(key).await {
                Some(binding)
                    if binding.account_id == selection.account_id
                        && binding.account_generation == selection.account_generation => {}
                _ => {
                    error!(
                        selected = selection.account_id,
                        seq = selection.seq,
                        selected_epoch = selection.account_generation,
                        "selected vs wired mismatch: affinity binding changed mid-resolve"
                    );
                    return Err(SelectionStaleReason::BindingChanged);
                }
            }
        }
        // Fresh work: a configured-preferred flip to another eligible account mid-resolve
        // supersedes this selection. Bound work ignores preference by design.
        if !selection.bound {
            let (configured, preserved) = self.account_order(pool_name).await;
            if preserved.as_deref() == Some(selection.account_id.as_str()) {
                let accounts = self.account_runtimes().await;
                let held = accounts
                    .get(&selection.account_id)
                    .is_none_or(|runtime| runtime.reserve_surplus(wall_now.timestamp()) <= 0.0);
                let has_alternative = held
                    && pool.members.iter().any(|id| {
                        id != &selection.account_id
                            && selection.excluded_account.as_ref() != Some(id)
                            && accounts.get(id).is_some_and(|runtime| {
                                runtime.dispatch_block(false, now, wall_now).is_none()
                                    && !runtime.using_credits(now, wall_now)
                            })
                    });
                if has_alternative {
                    return Err(SelectionStaleReason::PreservedSuperseded);
                }
            }
            if let Some(preferred_id) = configured
                && preferred_id != selection.account_id
                && selection.excluded_account.as_deref() != Some(preferred_id.as_str())
                && pool.members.contains(&preferred_id)
            {
                let preferred_eligible = {
                    let accounts = self.account_runtimes().await;
                    accounts.get(&preferred_id).is_some_and(|runtime| {
                        runtime.dispatch_block(false, now, wall_now).is_none()
                            && (!runtime.capacity.active(now)
                                || accounts
                                    .get(&selection.account_id)
                                    .is_some_and(|selected| selected.capacity.active(now)))
                    })
                };
                if preferred_eligible {
                    let usage_ok = {
                        let accounts = self.account_runtimes().await;
                        accounts
                            .get(&preferred_id)
                            .and_then(|runtime| runtime.usage_at(wall_now))
                            .is_none_or(|usage| usage < self.switch_at)
                    };
                    if usage_ok {
                        error!(
                            selected = selection.account_id,
                            seq = selection.seq,
                            selected_epoch = selection.account_generation,
                            preferred = preferred_id,
                            "selected vs wired mismatch: preferred account flipped mid-resolve"
                        );
                        return Err(SelectionStaleReason::PreferredSuperseded);
                    }
                }
            }
        }
        Ok(())
    }

    /// Lightweight pre-wire check for dispatch paths that only carry an account id plus the
    /// stamped generation (direct upstream connects). Same fail-closed semantics as
    /// [`Self::validate_selection`] without pool/thread context.
    pub async fn validate_account_wirable(
        &self,
        account: &str,
        expected_generation: Option<u64>,
    ) -> Result<(), SelectionStaleReason> {
        let now = Instant::now();
        let probe = {
            let mut accounts = self.account_runtimes().await;
            let wall_now = Utc::now();
            for runtime in accounts.values_mut() {
                reconcile_runtime(runtime, now, wall_now);
            }
            // This path carries no bound/fresh context, so it keeps the stricter fresh-work
            // rule it has always applied and refuses an account in a transient cooldown.
            accounts
                .get(account)
                .map(|runtime| runtime.dispatch_block(false, now, wall_now))
        };
        let Some(block) = probe else {
            return Err(SelectionStaleReason::UnknownAccount);
        };
        if let Some(reason) = block {
            return Err(reason);
        }
        if let Some(expected) = expected_generation {
            let current = self.affinity.account_epoch(account).await;
            if current != expected {
                error!(
                    selected = account,
                    selected_epoch = expected,
                    current_epoch = current,
                    "selected vs wired mismatch: account epoch changed before wire"
                );
                return Err(SelectionStaleReason::EpochChanged);
            }
        }
        Ok(())
    }

    /// How long until the first temporarily blocked pool account should take work again.
    pub async fn soonest_retry(&self, pool: &PoolConfig) -> Option<Duration> {
        let now = Instant::now();
        let wall_now = Utc::now();
        let accounts = self.account_runtimes().await;
        pool.members
            .iter()
            .filter_map(|id| accounts.get(id))
            .filter_map(|runtime| {
                let status = account_routing_status(runtime, now, wall_now);
                if !matches!(
                    status.unavailable_reason.as_deref(),
                    Some("quota" | "temporary_failure")
                ) {
                    return None;
                }
                let seconds = status
                    .retry_at_unix?
                    .saturating_sub(wall_now.timestamp())
                    .max(1);
                let mut wait = Duration::from_secs(seconds as u64);
                // Status timestamps are rounded for display. Wait out every active cooldown
                // and round up so the client does not retry before the account is eligible.
                for deadline in [runtime.quota_until, runtime.avoid_until]
                    .into_iter()
                    .flatten()
                {
                    wait = wait.max(deadline.saturating_duration_since(now));
                }
                Some(Duration::from_secs(
                    wait.as_secs() + u64::from(wait.subsec_nanos() > 0),
                ))
            })
            .min()
    }

    /// Accounts the router currently excludes because their credentials need repair.
    pub async fn accounts_needing_login(&self) -> BTreeSet<String> {
        self.account_runtimes()
            .await
            .iter()
            .filter(|(_, runtime)| runtime.auth_unavailable())
            .map(|(account, _)| account.clone())
            .collect()
    }

    /// Native context tools use account-local storage independently of inference quota.
    pub async fn context_account_available(&self, pool: &PoolConfig, account: &str) -> bool {
        pool.members.iter().any(|member| member == account)
            && self
                .account_runtimes()
                .await
                .get(account)
                .is_some_and(|runtime| !runtime.auth_unavailable() && !runtime.login_in_progress)
    }

    pub(crate) async fn start_inference(&self, account: &str) -> Option<InferenceTurn> {
        let accounts = self.accounts.lock().await;
        let counter = &accounts.get(account)?.active_inference_turns;
        counter.fetch_add(1, Ordering::Relaxed);
        Some(InferenceTurn(counter.clone()))
    }

    pub async fn begin(&self, account: &str) {
        if let Some(a) = self.accounts.lock().await.get_mut(account) {
            a.inflight += 1;
        }
    }

    pub async fn bind(&self, key: ThreadKey, account: &str) -> bool {
        if !self.accounts.lock().await.contains_key(account) {
            return false;
        }
        let generation = self.affinity.account_epoch(account).await;
        self.affinity.put(key, account.to_owned(), generation).await
    }

    /// Whether waiting a moment will not bring the account back: its included 5-hour or 7-day
    /// quota is spent, the provider refuses its subscription, or its sign-in has ended, even
    /// while a new one is in progress. Transient failures, short authentication retries, and
    /// renewing a working sign-in do not count.
    pub async fn out_of_service(&self, account: &str) -> bool {
        let now = Instant::now();
        let wall_now = Utc::now();
        let mut accounts = self.account_runtimes().await;
        accounts.get_mut(account).is_some_and(|runtime| {
            reconcile_runtime(runtime, now, wall_now);
            (runtime.needs_login && runtime.needs_login_retry_at.is_none())
                || runtime.subscription_blocked(now)
                || runtime.quota_blocked(now, wall_now)
        })
    }

    pub async fn select_exact(&self, pool: &PoolConfig, account: &str) -> Option<Selection> {
        let now = Instant::now();
        let wall_now = Utc::now();
        let mut accounts = self.account_runtimes().await;
        if let Some(runtime) = accounts.get_mut(account) {
            // Full reconciliation, as the other selectors do: an elapsed request-time auth
            // retry window must not keep a hard owner ineligible here while
            // `select_with_preference` and `validate_selection` already consider it usable.
            reconcile_runtime(runtime, now, wall_now);
        }
        // A hard owner is bound work: it tolerates a transient cooldown rather than failing
        // closed on it.
        let eligible = pool.members.iter().any(|v| v == account)
            && accounts
                .get(account)
                .is_some_and(|a| a.dispatch_block(true, now, wall_now).is_none());
        if !eligible {
            return None;
        }
        drop(accounts);
        let account_generation = self.affinity.account_epoch(account).await;
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        Some(Selection {
            account_id: account.to_owned(),
            bound: true,
            thread: None,
            account_generation,
            seq,
            excluded_account: None,
        })
    }
    pub async fn end(&self, account: &str) {
        if let Some(a) = self.accounts.lock().await.get_mut(account) {
            a.inflight = a.inflight.saturating_sub(1);
        }
    }

    pub async fn clear_inflight(&self) {
        for account in self.accounts.lock().await.values_mut() {
            account.inflight = 0;
        }
    }
    pub async fn quota_failure_for_owner(
        &self,
        account: &str,
        headers: &hyper::HeaderMap,
        owner: &QuotaOwner,
    ) {
        let now = Utc::now();
        let evidence = blocking_quota_evidence(headers, now);
        let delay = quota_delay_at(headers, now, &evidence);
        if let Some(a) = self.accounts.lock().await.get_mut(account) {
            if !self.accepts_quota_owner(account, a, owner) {
                return;
            }
            a.quota_until = Some(Instant::now() + delay);
            a.quota_reset_at = now.checked_add_signed(
                chrono::Duration::from_std(delay).unwrap_or(chrono::Duration::MAX),
            );
            a.quota_evidence = (!evidence.is_empty()).then_some(evidence);
            a.quota_failure_generation = a.quota_failure_generation.wrapping_add(1);
            warn!(
                account,
                blocked_seconds = delay.as_secs(),
                usage_percent = a.usage_at(now),
                "account blocked by upstream quota or rate limit"
            );
        }
    }
    pub async fn soft_failure(&self, account: &str) {
        if let Some(a) = self.accounts.lock().await.get_mut(account) {
            a.avoid_until = Some(Instant::now() + Duration::from_secs(5));
        }
    }

    /// Take an account out of routing because the provider refused to serve a request on its
    /// subscription. Each refusal restarts the wait before it is asked again.
    pub(crate) async fn subscription_refused(&self, account: &str, code: &str, owner: &QuotaOwner) {
        if let Some(runtime) = self.accounts.lock().await.get_mut(account)
            && self.accepts_quota_owner(account, runtime, owner)
            && runtime
                .subscription_retry_at
                .replace(Instant::now() + SUBSCRIPTION_RETRY)
                .is_none()
        {
            warn!(
                account,
                code, "provider refuses this account's subscription; routing around it"
            );
        }
    }

    /// The provider refused to report an account's usage because of its subscription. Polls
    /// repeat, so this never extends a wait: only a request can prove the account works.
    pub(crate) async fn subscription_usage_refused(
        &self,
        account: &str,
        code: &str,
        owner: &QuotaOwner,
    ) {
        let known = self
            .accounts
            .lock()
            .await
            .get(account)
            .is_some_and(|runtime| runtime.subscription_retry_at.is_some());
        if !known {
            self.subscription_refused(account, code, owner).await;
        }
    }

    /// Readable usage suggests that a refused account works again, but only a request proves
    /// it. Let the next one ask without waiting.
    pub(crate) async fn subscription_usage_readable(&self, account: &str, owner: &QuotaOwner) {
        if let Some(runtime) = self.accounts.lock().await.get_mut(account)
            && runtime.subscription_retry_at.is_some()
            && self.accepts_quota_owner(account, runtime, owner)
        {
            runtime.subscription_retry_at = Some(Instant::now());
        }
    }

    /// Skip the rest of the wait before a refused account is asked again.
    #[cfg(test)]
    pub(crate) async fn end_subscription_wait(&self, account: &str) {
        let mut accounts = self.accounts.lock().await;
        if let Some(at) = &mut accounts.get_mut(account).unwrap().subscription_retry_at {
            *at = Instant::now();
        }
    }

    /// Return a refused account to routing once the provider serves it again.
    pub(crate) async fn subscription_accepted(&self, account: &str, owner: &QuotaOwner) {
        if let Some(runtime) = self.accounts.lock().await.get_mut(account)
            && runtime.subscription_retry_at.is_some()
            && self.accepts_quota_owner(account, runtime, owner)
        {
            runtime.subscription_retry_at = None;
            info!(
                account,
                "provider accepts this account's subscription again"
            );
        }
    }

    pub(crate) async fn claude_quota_until(&self, account: &str, reset: u64, owner: &QuotaOwner) {
        if let Some(runtime) = self.accounts.lock().await.get_mut(account) {
            if !self.accepts_quota_owner(account, runtime, owner) {
                return;
            }
            let now = crate::claude::auth::now();
            let Some(at) = chrono::DateTime::from_timestamp(reset.min(i64::MAX as u64) as i64, 0)
            else {
                return;
            };
            let Some(deadline) =
                Instant::now().checked_add(Duration::from_secs(reset.saturating_sub(now)))
            else {
                return;
            };
            runtime.quota_until = Some(deadline);
            runtime.quota_reset_at = Some(at);
            runtime.claude_quota_at = Some(now as i64);
        }
    }

    pub(crate) async fn observe_claude_usage_for_owner(
        &self,
        account: &str,
        snapshot: UsageSnapshot,
        owner: &QuotaOwner,
    ) {
        let now = crate::claude::auth::now();
        let reset = snapshot
            .windows
            .values()
            .filter(|w| w.used_percent == Some(100))
            .filter_map(|w| w.reset_at_unix)
            .filter(|at| *at > now as i64)
            .max();
        let observed_at = snapshot.observed_at_unix;
        self.observe_usage_snapshot_for_owner(account, snapshot, owner)
            .await;
        if let Some(reset) = reset {
            self.claude_quota_until(account, reset as u64, owner).await;
        } else if let Some(runtime) = self.accounts.lock().await.get_mut(account)
            && self.accepts_quota_owner(account, runtime, owner)
            && runtime.claude_quota_at.is_none_or(|at| observed_at > at)
        {
            runtime.quota_until = None;
            runtime.quota_reset_at = None;
            runtime.quota_evidence = None;
            runtime.claude_quota_at = None;
        }
    }
    pub async fn capacity_failure(&self, account: &str) {
        if let Some(runtime) = self.accounts.lock().await.get_mut(account)
            && let Some(delay) = runtime.capacity.record(Instant::now())
        {
            info!(
                account,
                backoff_seconds = delay.as_secs(),
                "upstream capacity backoff for fresh work"
            );
        }
    }
    pub async fn auth_failure(&self, account: &str) {
        if let Some(a) = self.accounts.lock().await.get_mut(account) {
            // Durable reauth state owned by the refresh scheduler must not be downgraded to a
            // short retry window, but the invalidation below still has to run: repairing a
            // rejected credential can put a different upstream identity behind this alias.
            if !(a.needs_login && a.needs_login_retry_at.is_none()) {
                a.needs_login = true;
                let retry_at = Instant::now() + Duration::from_secs(60);
                a.needs_login_retry_at = Some(retry_at);
                a.avoid_until = Some(retry_at);
            }
        }
        if !self.affinity.invalidate_account(account).await {
            error!(account, "failed to invalidate durable affinity bindings");
        }
    }

    /// Keep an account out of routing until its managed credential file is repaired. Unlike a
    /// request-time 401, a refresh-token rejection is not expected to heal after a short delay.
    pub async fn reauth_required(&self, account: &str) {
        if let Some(a) = self.accounts.lock().await.get_mut(account) {
            a.needs_login = true;
            a.needs_login_retry_at = None;
        }
    }

    /// Clear only the durable reauthentication state owned by the proactive refresh scheduler.
    /// Temporary request-time auth backoff remains owned by `auth_failure`.
    pub async fn proactive_auth_ready(&self, account: &str) {
        if let Some(a) = self.accounts.lock().await.get_mut(account)
            && a.needs_login
            && a.needs_login_retry_at.is_none()
        {
            a.needs_login = false;
        }
    }

    /// Reserve an account for exclusive credential maintenance. While set, both fresh and
    /// affinity-bound selections skip the account without changing its quota or auth state.
    pub async fn begin_login(&self, account: &str) -> bool {
        let mut accounts = self.accounts.lock().await;
        let Some(runtime) = accounts.get_mut(account) else {
            return false;
        };
        if runtime.login_in_progress {
            return false;
        }
        runtime.login_in_progress = true;
        true
    }

    /// End credential maintenance. A successful official login clears authentication failure
    /// state and its retry delay, but deliberately preserves quota cooldown evidence.
    pub async fn finish_login(&self, account: &str, succeeded: bool) {
        if let Some(runtime) = self.accounts.lock().await.get_mut(account) {
            runtime.login_in_progress = false;
            if succeeded {
                runtime.needs_login = false;
                runtime.needs_login_retry_at = None;
                runtime.avoid_until = None;
                // The new sign-in may be to a subscription that works.
                runtime.subscription_retry_at = None;
            }
        }
    }
    pub async fn observe_headers_for_owner(
        &self,
        account: &str,
        headers: &hyper::HeaderMap,
        owner: &QuotaOwner,
    ) {
        let now = Utc::now();
        let observed_evidence = quota_evidence(headers, now);
        let usage = headers
            .get("x-codex-usage-percent")
            .and_then(|value| value.to_str().ok()?.parse::<f32>().ok())
            .filter(|percent| percent.is_finite())
            .map(|percent| percent.clamp(0.0, 100.0).round() as u8);
        let credit_balance = header_credit_balance(headers);
        if let Some(a) = self.accounts.lock().await.get_mut(account) {
            if usage.is_none() && observed_evidence.is_empty() && credit_balance.is_none() {
                return;
            }
            if !self.accepts_quota_owner(account, a, owner) {
                return;
            }
            // Each response reports the balance, so an emptied one blocks the next request
            // without waiting for the usage poll.
            if credit_balance.is_some() {
                a.credit_balance = credit_balance;
            }
            if usage.is_none() && observed_evidence.is_empty() {
                return;
            }
            if let Some(usage) = usage {
                a.legacy_usage = Some(usage);
            }
            a.usage_updated_at_unix = Some(now.timestamp());
            for (window, evidence) in &observed_evidence {
                let usage_window = a.usage_windows.entry(window.name().to_owned()).or_default();
                // A partial header update must not erase another exhausted window
                // or its known deadline. New usage cannot reuse an elapsed deadline.
                if let Some(percent) = evidence.used_percent {
                    usage_window.used_percent = Some(percent.clamp(0.0, 100.0).round() as u8);
                    if usage_window
                        .reset_at_unix
                        .is_some_and(|reset| reset <= now.timestamp())
                    {
                        usage_window.reset_at_unix = None;
                    }
                }
                if let Some(reset) = evidence.reset_at {
                    usage_window.reset_at_unix = Some(reset.timestamp());
                }
                if let Some(seconds) =
                    window_minutes(headers, *window).and_then(|minutes| minutes.checked_mul(60))
                {
                    usage_window.limit_window_seconds = Some(seconds);
                }
            }
            if a.quota_evidence
                .as_ref()
                .is_some_and(|blocked| quota_reset_confirmed(blocked, &observed_evidence))
            {
                a.quota_until = None;
                a.quota_reset_at = None;
                a.quota_evidence = None;
            }
        }
    }

    /// Update the usage view from a management poll or native response headers.
    /// Exhausted windows block dispatch independently of rejection-derived cooldowns.
    pub async fn observe_usage_snapshot_for_owner(
        &self,
        account: &str,
        mut snapshot: UsageSnapshot,
        owner: &QuotaOwner,
    ) {
        let observed_evidence = usage_snapshot_evidence(&snapshot);
        if let Some(runtime) = self.accounts.lock().await.get_mut(account) {
            if !self.accepts_quota_owner(account, runtime, owner) {
                return;
            }
            // Claude inference can report only one shared window. Its management poll
            // reports both; a partial inference update must not erase the other one.
            if snapshot.windows.contains_key("5h") || snapshot.windows.contains_key("7d") {
                for name in ["5h", "7d"] {
                    if let Some(window) = runtime.usage_windows.get(name) {
                        snapshot
                            .windows
                            .entry(name.into())
                            .or_insert_with(|| window.clone());
                    }
                }
            }
            runtime.legacy_usage = None;
            runtime.usage_updated_at_unix = Some(snapshot.observed_at_unix);
            runtime.usage_windows = snapshot.windows;
            // Only the Codex usage poll reports credits; an omitted balance is unknown.
            runtime.credit_balance = snapshot.credit_balance;
            if runtime
                .quota_evidence
                .as_ref()
                .is_some_and(|blocked| quota_reset_confirmed(blocked, &observed_evidence))
            {
                runtime.quota_until = None;
                runtime.quota_reset_at = None;
                runtime.quota_evidence = None;
            }
        }
    }
    pub async fn observe_reset_credits_for_owner(
        &self,
        account: &str,
        snapshot: Option<crate::reset_credits::ResetCreditsSnapshot>,
        owner: &QuotaOwner,
    ) {
        if let Some(runtime) = self.accounts.lock().await.get_mut(account)
            && self.accepts_quota_owner(account, runtime, owner)
        {
            runtime.reset_credits = snapshot;
        }
    }

    pub async fn reset_generation_for_owner(
        &self,
        account: &str,
        owner: &QuotaOwner,
    ) -> Option<u64> {
        let mut accounts = self.accounts.lock().await;
        let runtime = accounts.get_mut(account)?;
        self.accepts_quota_owner(account, runtime, owner)
            .then_some(runtime.quota_failure_generation)
    }

    /// A confirmed manual reset invalidates pre-request evidence even when its
    /// deadline is unchanged. A delayed confirmation must not clear a newer 429.
    pub async fn confirm_reset_for_owner(
        &self,
        account: &str,
        owner: &QuotaOwner,
        generation: u64,
    ) {
        if let Some(runtime) = self.accounts.lock().await.get_mut(account)
            && self.accepts_quota_owner(account, runtime, owner)
            && runtime.quota_failure_generation == generation
        {
            runtime.quota_until = None;
            runtime.quota_reset_at = None;
            runtime.quota_evidence = None;
            runtime.legacy_usage = None;
            runtime.usage_updated_at_unix = None;
            runtime.usage_windows.clear();
        }
    }

    pub async fn record_count(&self) -> usize {
        self.accounts.lock().await.len()
    }

    #[cfg(test)]
    pub async fn quota_failure(&self, account: &str, headers: &hyper::HeaderMap) {
        let owner = self
            .managed_homes
            .get(account)
            .and_then(|home| managed_quota_owner(home).ok())
            .unwrap_or_default();
        self.quota_failure_for_owner(account, headers, &owner).await;
    }

    #[cfg(test)]
    pub async fn observe_headers(&self, account: &str, headers: &hyper::HeaderMap) {
        let owner = self
            .managed_homes
            .get(account)
            .and_then(|home| managed_quota_owner(home).ok())
            .unwrap_or_default();
        self.observe_headers_for_owner(account, headers, &owner)
            .await;
    }
}

fn reconcile_expired_quota(runtime: &mut AccountRuntime, now: Instant, wall_now: DateTime<Utc>) {
    if runtime
        .quota_until
        .is_some_and(|quota_until| quota_until > now)
        && runtime
            .quota_reset_at
            .is_some_and(|reset_at| reset_at <= wall_now)
    {
        runtime.quota_until = None;
        runtime.quota_reset_at = None;
        runtime.quota_evidence = None;
    }
}

fn reconcile_runtime(runtime: &mut AccountRuntime, now: Instant, wall_now: DateTime<Utc>) {
    if runtime.needs_login
        && runtime
            .needs_login_retry_at
            .is_some_and(|retry_at| retry_at <= now)
    {
        runtime.needs_login = false;
        runtime.needs_login_retry_at = None;
    }
    reconcile_expired_quota(runtime, now, wall_now);
}

fn expire_claude_usage(runtime: &mut AccountRuntime, now: i64) {
    // A reset makes the old observation unknown, not proof of zero usage.
    for key in ["5h", "7d"] {
        if let Some(window) = runtime.usage_windows.get_mut(key)
            && window.reset_at_unix.is_some_and(|reset| reset <= now)
        {
            window.used_percent = None;
        }
    }
}

fn account_routing_status(
    runtime: &AccountRuntime,
    now: Instant,
    wall_now: DateTime<Utc>,
) -> AccountRoutingStatus {
    let (unavailable_reason, retry_at) = if runtime.login_in_progress {
        (Some("login_in_progress".to_owned()), None)
    } else if runtime.needs_login || (runtime.bearer_unusable && runtime.reauth_required) {
        (Some("needs_login".to_owned()), runtime.needs_login_retry_at)
    } else if runtime.bearer_unusable {
        (Some("access_token_rejected".to_owned()), None)
    } else if let Some(retry_at) = runtime.subscription_retry_at {
        (
            Some("subscription_blocked".to_owned()),
            Some(retry_at).filter(|at| *at > now),
        )
    } else if runtime.quota_blocked(now, wall_now) {
        (Some("quota".to_owned()), runtime.quota_until)
    } else if runtime.avoid_until.is_some_and(|until| until > now) {
        (Some("temporary_failure".to_owned()), runtime.avoid_until)
    } else {
        (None, None)
    };
    let mut retry_at_unix = retry_at.map(|deadline| {
        wall_now.timestamp()
            + i64::try_from(deadline.saturating_duration_since(now).as_secs()).unwrap_or(i64::MAX)
    });
    if unavailable_reason.as_deref() == Some("quota")
        && runtime.usage_at(wall_now).is_some_and(|usage| usage >= 100)
    {
        // Every exhausted window must reset. An unknown deadline cannot promise a retry time.
        let usage_reset = runtime
            .usage_windows
            .values()
            .filter(|window| {
                window.used_percent.is_some_and(|used| used >= 100)
                    && window
                        .reset_at_unix
                        .is_none_or(|reset| reset > wall_now.timestamp())
            })
            .try_fold(0, |latest, window| Some(latest.max(window.reset_at_unix?)));
        retry_at_unix = if runtime.legacy_usage.is_some_and(|usage| usage >= 100) {
            None
        } else {
            usage_reset.map(|reset| reset.max(retry_at_unix.unwrap_or(0)))
        };
    }
    let using_credits = unavailable_reason.is_none() && runtime.using_credits(now, wall_now);
    let quota_windows = runtime
        .quota_evidence
        .as_ref()
        .into_iter()
        .flat_map(|evidence| evidence.iter())
        .map(|(window, evidence)| {
            (
                window.name().to_owned(),
                QuotaWindowStatus {
                    used_percent: evidence
                        .used_percent
                        .map(|percent| percent.clamp(0.0, 100.0).round() as u8),
                    reset_at_unix: evidence.reset_at.map(|reset_at| reset_at.timestamp()),
                    limit_window_seconds: None,
                },
            )
        })
        .collect();
    AccountRoutingStatus {
        reauth_required: runtime.reauth_required,
        available: unavailable_reason.is_none(),
        unavailable_reason,
        retry_at_unix,
        // Preserve the last reported view for display, including elapsed windows.
        usage_percent: runtime
            .usage_windows
            .values()
            .filter_map(|window| window.used_percent)
            .chain(runtime.legacy_usage)
            .max(),
        usage_updated_at_unix: runtime.usage_updated_at_unix,
        inflight: runtime.inflight,
        active_inference_turns: runtime.active_inference_turns.load(Ordering::Relaxed),
        quota_windows,
        usage_windows: runtime.usage_windows.clone(),
        reset_credits: runtime.reset_credits.clone(),
        credit_balance: runtime.credit_balance.clone(),
        use_credits: runtime.use_credits,
        using_credits,
        capacity_backoff_until_unix: runtime.capacity.until.filter(|until| *until > now).map(
            |until| {
                wall_now.timestamp()
                    + i64::try_from(until.saturating_duration_since(now).as_secs())
                        .unwrap_or(i64::MAX)
            },
        ),
    }
}

fn usage_snapshot_evidence(snapshot: &UsageSnapshot) -> QuotaEvidence {
    snapshot
        .windows
        .iter()
        .filter_map(|(name, window)| {
            let quota_window = match name.as_str() {
                "primary" => QuotaWindow::Primary,
                "secondary" => QuotaWindow::Secondary,
                "tertiary" => QuotaWindow::Tertiary,
                _ => return None,
            };
            Some((
                quota_window,
                WindowEvidence {
                    used_percent: window.used_percent.map(f32::from),
                    reset_at: window
                        .reset_at_unix
                        .and_then(|timestamp| DateTime::<Utc>::from_timestamp(timestamp, 0)),
                },
            ))
        })
        .collect()
}

/// Credits reported on a Codex response. An unrecognized flag leaves the last report alone.
fn header_credit_balance(headers: &hyper::HeaderMap) -> Option<CreditBalance> {
    let text = |name: &str| headers.get(name)?.to_str().ok().map(str::trim);
    let flag = |name: &str| match text(name)?.to_ascii_lowercase().as_str() {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    };
    Some(CreditBalance {
        has_credits: flag("x-codex-credits-has-credits")?,
        unlimited: flag("x-codex-credits-unlimited").unwrap_or(false),
        balance: text("x-codex-credits-balance")
            .filter(|balance| !balance.is_empty())
            .map(str::to_owned),
    })
}

fn window_minutes(headers: &hyper::HeaderMap, window: QuotaWindow) -> Option<u64> {
    let name = window.name();
    [
        format!("x-codex-{name}-window-minutes"),
        format!("x-ratelimit-{name}-window-minutes"),
    ]
    .into_iter()
    .filter_map(|header| {
        headers
            .get(&header)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<u64>().ok())
    })
    .max()
}

fn quota_evidence(headers: &hyper::HeaderMap, now: DateTime<Utc>) -> QuotaEvidence {
    [
        (QuotaWindow::Primary, "primary"),
        (QuotaWindow::Secondary, "secondary"),
        (QuotaWindow::Tertiary, "tertiary"),
    ]
    .into_iter()
    .filter_map(|(window, name)| {
        let used_percent = [
            format!("x-codex-{name}-used-percent"),
            format!("x-ratelimit-{name}-used-percent"),
        ]
        .into_iter()
        .filter_map(|header| {
            headers
                .get(&header)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.trim().parse::<f32>().ok())
                .filter(|percent| percent.is_finite())
        })
        .max_by(|left, right| left.total_cmp(right));
        let reset_at = ["x-codex", "x-ratelimit"]
            .into_iter()
            .filter_map(|prefix| {
                let absolute = format!("{prefix}-{name}-reset-at");
                let relative = format!("{prefix}-{name}-reset-after-seconds");
                headers
                    .get(&absolute)
                    .and_then(|value| value.to_str().ok())
                    .and_then(parse_reset_at)
                    .or_else(|| {
                        headers
                            .get(&relative)
                            .and_then(|value| value.to_str().ok())
                            .and_then(|value| value.trim().parse::<i64>().ok())
                            .and_then(|seconds| {
                                now.checked_add_signed(chrono::Duration::seconds(seconds))
                            })
                    })
            })
            .max();
        (used_percent.is_some() || reset_at.is_some()).then_some((
            window,
            WindowEvidence {
                used_percent,
                reset_at,
            },
        ))
    })
    .collect()
}

fn blocking_quota_evidence(headers: &hyper::HeaderMap, now: DateTime<Utc>) -> QuotaEvidence {
    let evidence = quota_evidence(headers, now);
    let exhausted = evidence
        .iter()
        .filter(|(_, window)| window.used_percent.is_some_and(|used| used >= 100.0))
        .map(|(window, evidence)| (*window, *evidence))
        .collect::<QuotaEvidence>();
    if exhausted.is_empty() {
        evidence
    } else {
        exhausted
    }
}

fn quota_reset_confirmed(blocked: &QuotaEvidence, observed: &QuotaEvidence) -> bool {
    !blocked.is_empty()
        && blocked.iter().all(|(window, before)| {
            let Some(after) = observed.get(window) else {
                return false;
            };
            let usage_recovered = match (before.used_percent, after.used_percent) {
                (Some(before), Some(after)) => after < before,
                (None, Some(after)) => after < 100.0,
                _ => false,
            };
            let reset_advanced = match (before.reset_at, after.reset_at) {
                (Some(before), Some(after)) => {
                    after.signed_duration_since(before) > chrono::Duration::seconds(60)
                }
                _ => false,
            };
            usage_recovered && reset_advanced
        })
}

fn quota_delay_at(
    headers: &hyper::HeaderMap,
    now: DateTime<Utc>,
    evidence: &QuotaEvidence,
) -> Duration {
    let retry_after = headers.get("retry-after").and_then(|value| {
        let value = value.to_str().ok()?.trim();
        value
            .parse::<u64>()
            .ok()
            .or_else(|| parse_http_date(value).map(|reset_at| seconds_until(reset_at, now)))
    });
    let generic_reset = [
        "x-codex-reset-after-seconds",
        "x-ratelimit-reset-after-seconds",
    ]
    .into_iter()
    .filter_map(|name| headers.get(name)?.to_str().ok()?.trim().parse::<u64>().ok())
    .max();
    let seconds = retry_after
        .into_iter()
        .chain(generic_reset)
        .chain(
            evidence
                .values()
                .filter_map(|window| window.reset_at.map(|reset_at| seconds_until(reset_at, now))),
        )
        .max()
        .unwrap_or(60)
        .clamp(1, 24 * 60 * 60);
    Duration::from_secs(seconds)
}

impl QuotaWindow {
    fn name(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Secondary => "secondary",
            Self::Tertiary => "tertiary",
        }
    }
}

fn parse_reset_at(value: &str) -> Option<DateTime<Utc>> {
    value
        .parse::<i64>()
        .ok()
        .and_then(|timestamp| DateTime::from_timestamp(timestamp, 0))
        .or_else(|| {
            DateTime::parse_from_rfc3339(value)
                .ok()
                .map(|timestamp| timestamp.with_timezone(&Utc))
        })
}

fn parse_http_date(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc2822(value)
        .ok()
        .map(|timestamp| timestamp.with_timezone(&Utc))
        .or_else(|| {
            NaiveDateTime::parse_from_str(value, "%a, %d %b %Y %H:%M:%S GMT")
                .ok()
                .map(|timestamp| timestamp.and_utc())
        })
}

fn seconds_until(reset_at: DateTime<Utc>, now: DateTime<Utc>) -> u64 {
    reset_at
        .signed_duration_since(now)
        .num_milliseconds()
        .max(0)
        .saturating_add(999)
        .div_euclid(1_000) as u64
}

#[cfg(test)]
mod tests {
    #[test]
    fn claude_reset_expires_only_the_finished_window_without_claiming_zero_usage() {
        let mut runtime = super::AccountRuntime::default();
        for (name, percent, reset) in [("5h", 100, 100), ("7d", 60, 200)] {
            runtime.usage_windows.insert(
                name.into(),
                super::QuotaWindowStatus {
                    used_percent: Some(percent),
                    reset_at_unix: Some(reset),
                    limit_window_seconds: None,
                },
            );
        }
        super::expire_claude_usage(&mut runtime, 100);
        assert_eq!(
            runtime.usage_at(DateTime::from_timestamp(100, 0).unwrap()),
            Some(60)
        );
        assert_eq!(runtime.usage_windows["5h"].used_percent, None);
        super::expire_claude_usage(&mut runtime, 200);
        assert_eq!(
            runtime.usage_at(DateTime::from_timestamp(200, 0).unwrap()),
            None
        );
    }

    use super::*;
    use crate::config::{AccountConfig, ListenerConfig, ProxyConfig};
    use hyper::{HeaderMap, header::HeaderValue};
    use std::{collections::BTreeMap, net::SocketAddr, path::PathBuf};

    fn config(dir: &std::path::Path) -> Config {
        Config {
            proxy: ProxyConfig {
                installation_secret: "0123456789abcdef".into(),
                affinity_key: "0123456789abcdef0123456789abcdef".into(),
                state_dir: Some(dir.to_owned()),
                ..ProxyConfig::default()
            },
            listeners: BTreeMap::from([(
                "default".into(),
                ListenerConfig {
                    address: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
                    pool: "default".into(),
                },
            )]),
            pools: BTreeMap::from([(
                "default".into(),
                PoolConfig {
                    members: vec!["a".into(), "b".into()],
                    preferred: None,
                    preserved: None,
                    ..Default::default()
                },
            )]),
            accounts: BTreeMap::from([
                ("a".into(), AccountConfig::Inbound),
                ("b".into(), AccountConfig::Inbound),
            ]),
        }
    }

    #[tokio::test]
    async fn preserve_applies_to_fresh_work_and_pre_wire_changes_only() {
        let dir = tempfile::tempdir().unwrap();
        let (_, affinity, router, pool) = stale_test_router(dir.path());
        let key = affinity.key("existing");
        router
            .select("default", &pool, Some(key.clone()), None)
            .await
            .unwrap();
        let selected = router
            .select_preferred("default", &pool, "a")
            .await
            .unwrap();
        assert!(!selected.bound);
        router.set_preserved("default", Some("a".into())).await;
        assert_eq!(
            router.validate_selection(&selected, "default", &pool).await,
            Err(SelectionStaleReason::PreservedSuperseded)
        );
        let bound = router
            .select("default", &pool, Some(key), None)
            .await
            .unwrap();
        assert_eq!(bound.account_id, "a");
        assert!(bound.bound);
        assert!(
            router
                .validate_selection(&bound, "default", &pool)
                .await
                .is_ok()
        );
        assert_eq!(
            router
                .select_preferred("default", &pool, "a")
                .await
                .unwrap()
                .account_id,
            "b"
        );
        router.set_preserved("default", None).await;
        assert_eq!(
            router
                .select_preferred("default", &pool, "a")
                .await
                .unwrap()
                .account_id,
            "a"
        );
        assert!(
            router
                .routing_snapshot()
                .await
                .preserved_accounts
                .is_empty()
        );
    }

    #[tokio::test]
    async fn preserved_binding_returns_to_preferred_once_it_can_take_work() {
        let dir = tempfile::tempdir().unwrap();
        let (mut cfg, affinity, _, _) = stale_test_router(dir.path());
        let pool = cfg.pools.get_mut("default").unwrap();
        pool.preferred = Some("b".into());
        pool.preserved = Some("a".into());
        let router = Router::new(&cfg, affinity.clone());
        let pool = &cfg.pools["default"];
        let key = affinity.key("fell-back");

        // A rate-limited preferred account leaves only the reserve for a new thread.
        router.quota_failure("b", &HeaderMap::new()).await;
        let fallback = router
            .select("default", pool, Some(key.clone()), None)
            .await
            .unwrap();
        assert_eq!(fallback.account_id, "a");
        let held = router
            .select("default", pool, Some(key.clone()), None)
            .await
            .unwrap();
        assert_eq!(held.account_id, "a");
        assert!(held.bound);

        router
            .accounts
            .lock()
            .await
            .get_mut("b")
            .unwrap()
            .quota_until = None;
        let reclaimed = router
            .select("default", pool, Some(key.clone()), None)
            .await
            .unwrap();
        assert_eq!(reclaimed.account_id, "b");
        assert!(!reclaimed.bound);
        let settled = router
            .select("default", pool, Some(key), None)
            .await
            .unwrap();
        assert_eq!(settled.account_id, "b");
        assert!(settled.bound);
    }

    #[tokio::test]
    async fn preserved_binding_stays_while_preferred_is_at_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let (mut cfg, affinity, _, _) = stale_test_router(dir.path());
        let pool = cfg.pools.get_mut("default").unwrap();
        pool.preferred = Some("b".into());
        pool.preserved = Some("a".into());
        let router = Router::new(&cfg, affinity.clone());
        let pool = &cfg.pools["default"];
        let key = affinity.key("warm");
        router.bind(key.clone(), "a").await;
        for _ in 0..CAPACITY_REJECTION_THRESHOLD {
            router.capacity_failure("b").await;
        }
        let selected = router
            .select("default", pool, Some(key), None)
            .await
            .unwrap();
        assert_eq!(selected.account_id, "a");
        assert!(selected.bound);
    }

    #[tokio::test]
    async fn preserved_account_is_last_even_when_other_accounts_have_higher_usage() {
        let dir = tempfile::tempdir().unwrap();
        let (mut cfg, affinity, _, _) = stale_test_router(dir.path());
        cfg.pools.get_mut("default").unwrap().preserved = Some("a".into());
        cfg.pools
            .get_mut("default")
            .unwrap()
            .members
            .push("c".into());
        cfg.accounts.insert("c".into(), AccountConfig::Inbound);
        let router = Router::new(&cfg, affinity);
        let pool = &cfg.pools["default"];
        router
            .accounts
            .lock()
            .await
            .get_mut("b")
            .unwrap()
            .legacy_usage = Some(99);
        router
            .accounts
            .lock()
            .await
            .get_mut("c")
            .unwrap()
            .legacy_usage = Some(98);
        assert_eq!(
            router
                .select("default", pool, None, None)
                .await
                .unwrap()
                .account_id,
            "c"
        );
        router.reauth_required("c").await;
        assert_eq!(
            router
                .select("default", pool, None, None)
                .await
                .unwrap()
                .account_id,
            "b"
        );
        router.quota_failure("b", &HeaderMap::new()).await;
        let last = router.select("default", pool, None, None).await.unwrap();
        assert_eq!(last.account_id, "a");
        assert!(
            router
                .validate_selection(&last, "default", pool)
                .await
                .is_ok()
        );
        router.reauth_required("a").await;
        assert!(router.select("default", pool, None, None).await.is_none());
    }

    #[tokio::test]
    async fn fully_used_accounts_do_not_hold_back_the_preserved_account() {
        let dir = tempfile::tempdir().unwrap();
        let (mut cfg, affinity, _, _) = stale_test_router(dir.path());
        cfg.pools.get_mut("default").unwrap().preserved = Some("a".into());
        cfg.pools
            .get_mut("default")
            .unwrap()
            .members
            .push("c".into());
        cfg.accounts.insert("c".into(), AccountConfig::Inbound);
        let router = Router::new(&cfg, affinity);
        let pool = &cfg.pools["default"];
        // A usage poll reports b's weekly window fully used before any upstream rejection.
        let snapshot = crate::usage::UsageSnapshot {
            reset_credits_available: None,
            credit_balance: None,
            observed_at_unix: Utc::now().timestamp(),
            windows: BTreeMap::from([(
                "secondary".into(),
                QuotaWindowStatus {
                    used_percent: Some(100),
                    reset_at_unix: Some(Utc::now().timestamp() + 18 * 3600),
                    limit_window_seconds: Some(7 * 24 * 3600),
                },
            )]),
        };
        router
            .observe_usage_snapshot_for_owner("b", snapshot, &QuotaOwner::default())
            .await;
        router.reauth_required("c").await;
        let selected = router.select("default", pool, None, None).await.unwrap();
        assert_eq!(selected.account_id, "a");
        assert!(
            router
                .validate_selection(&selected, "default", pool)
                .await
                .is_ok()
        );
        // With the preserved account unavailable too, stop instead of spending credits.
        router.reauth_required("a").await;
        assert!(router.select("default", pool, None, None).await.is_none());
    }

    #[tokio::test]
    async fn preserve_respects_retry_exclusions_single_account_pools_and_pool_scope() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, router, mut pool) = stale_test_router(dir.path());
        router.set_preserved("default", Some("a".into())).await;
        let retry = router
            .select("default", &pool, None, Some("b"))
            .await
            .unwrap();
        assert_eq!(retry.account_id, "a");
        assert!(
            router
                .validate_selection(&retry, "default", &pool)
                .await
                .is_ok()
        );
        assert_eq!(
            router
                .select_preferred("other", &pool, "a")
                .await
                .unwrap()
                .account_id,
            "a"
        );
        pool.members = vec!["a".into()];
        assert_eq!(
            router
                .select("default", &pool, None, None)
                .await
                .unwrap()
                .account_id,
            "a"
        );
    }

    #[tokio::test]
    async fn crossing_threshold_only_moves_new_threads() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let affinity = Arc::new(
            AffinityStore::load(
                PathBuf::from(dir.path()).join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity.clone());
        let pool = &cfg.pools["default"];
        let first_key = affinity.key("thread-one");
        let first = router
            .select("default", pool, Some(first_key.clone()), None)
            .await
            .unwrap();
        assert_eq!(first.account_id, "a");
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("81"),
        );
        router.observe_headers("a", &headers).await;
        let bound = router
            .select("default", pool, Some(first_key), None)
            .await
            .unwrap();
        assert_eq!(bound.account_id, "a");
        assert!(bound.bound);
        let fresh = router
            .select("default", pool, Some(affinity.key("thread-two")), None)
            .await
            .unwrap();
        assert_eq!(fresh.account_id, "b");
    }

    #[tokio::test]
    async fn live_preference_changes_fresh_work_without_rebinding_existing_threads() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity.clone());
        let pool = &cfg.pools["default"];
        let existing_key = affinity.key("existing");
        let existing = router
            .select("default", pool, Some(existing_key.clone()), None)
            .await
            .unwrap();
        assert_eq!(existing.account_id, "a");

        router.set_preferred("default", Some("b".to_owned())).await;

        let bound = router
            .select("default", pool, Some(existing_key), None)
            .await
            .unwrap();
        assert_eq!(bound.account_id, "a");
        assert!(bound.bound);
        let fresh = router
            .select("default", pool, Some(affinity.key("fresh")), None)
            .await
            .unwrap();
        assert_eq!(fresh.account_id, "b");
        assert!(!fresh.bound);
        assert_eq!(
            router.routing_snapshot().await,
            RoutingSnapshot {
                preferred_accounts: BTreeMap::from([("default".into(), "b".into())]),
                preserved_accounts: BTreeMap::new(),
                active_accounts: BTreeMap::from([("default".into(), "b".into())]),
                // `wired` tracks last actually-sent traffic, not fresh picks; no wire happened here.
                wired_accounts: BTreeMap::new(),
                account_states: BTreeMap::from([
                    (
                        "a".into(),
                        AccountRoutingStatus {
                            available: true,
                            ..Default::default()
                        }
                    ),
                    (
                        "b".into(),
                        AccountRoutingStatus {
                            available: true,
                            ..Default::default()
                        }
                    ),
                ]),
            }
        );
    }

    #[tokio::test]
    async fn configured_preference_wins_over_reused_transport_preference() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity);
        let pool = &cfg.pools["default"];
        router.set_preferred("default", Some("b".to_owned())).await;

        let selected = router.select_preferred("default", pool, "a").await.unwrap();
        assert_eq!(selected.account_id, "b");
    }

    #[tokio::test]
    async fn soft_cohort_stays_warm_past_switch_threshold_but_moves_at_full_usage() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.proxy.switch_at = 80;
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity.clone());
        let pool = &cfg.pools["default"];
        let cohort = affinity.key("prompt-cache:tree");
        assert!(router.bind(cohort.clone(), "a").await);
        let mut usage = HeaderMap::new();
        usage.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("95"),
        );
        router.observe_headers("a", &usage).await;
        assert_eq!(
            router
                .select("default", pool, Some(cohort.clone()), None)
                .await
                .unwrap()
                .account_id,
            "a"
        );
        usage.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("100"),
        );
        router.observe_headers("a", &usage).await;
        assert_eq!(
            router
                .select("default", pool, Some(cohort.clone()), None)
                .await
                .unwrap()
                .account_id,
            "b"
        );
        assert_eq!(affinity.get(&cohort).await.unwrap().account_id, "b");
        // Mandatory continuity must stop instead of spending credits on its issuer.
        assert!(router.select_exact(pool, "a").await.is_none());
    }

    #[tokio::test]
    async fn exhausted_transport_preference_does_not_pin_fresh_work() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity);
        let pool = &cfg.pools["default"];
        let first = router.select("default", pool, None, None).await.unwrap();
        assert_eq!(first.account_id, "a");

        let mut headers = HeaderMap::new();
        headers.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("100"),
        );
        router.observe_headers("a", &headers).await;

        let fresh = router.select_preferred("default", pool, "a").await.unwrap();
        assert_eq!(fresh.account_id, "b");
    }

    #[tokio::test]
    async fn reported_exhaustion_blocks_selection_and_pre_wire_validation_without_a_rejection() {
        for header in [
            "x-codex-primary-used-percent",
            "x-ratelimit-secondary-used-percent",
            "x-codex-tertiary-used-percent",
            "x-codex-usage-percent",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (_, _, router, pool) = stale_test_router(dir.path());
            let fresh = router.select("default", &pool, None, None).await.unwrap();
            let bound = router.select_exact(&pool, "a").await.unwrap();
            assert_eq!(fresh.account_id, "a");
            let headers =
                HeaderMap::from_iter([(header.parse().unwrap(), HeaderValue::from_static("100"))]);
            router.observe_headers("a", &headers).await;

            assert!(router.select_exact(&pool, "a").await.is_none(), "{header}");
            assert_eq!(
                router
                    .select_preferred("default", &pool, "a")
                    .await
                    .unwrap()
                    .account_id,
                "b",
                "{header}"
            );
            for selection in [&fresh, &bound] {
                assert_eq!(
                    router.validate_selection(selection, "default", &pool).await,
                    Err(SelectionStaleReason::Quota),
                    "{header}"
                );
            }
            assert_eq!(
                router
                    .validate_account_wirable("a", Some(bound.account_generation))
                    .await,
                Err(SelectionStaleReason::Quota),
                "{header}"
            );
            let snapshot = router.routing_snapshot().await;
            let status = &snapshot.account_states["a"];
            assert!(!status.available, "{header}");
            assert_eq!(status.usage_percent, Some(100));
            assert_eq!(status.unavailable_reason.as_deref(), Some("quota"));
            assert!(status.retry_at_unix.is_none());
            assert!(
                status.quota_windows.is_empty(),
                "no upstream rejection occurred"
            );
            assert!(router.context_account_available(&pool, "a").await);

            router.observe_headers("b", &headers).await;
            assert!(
                router.select("default", &pool, None, None).await.is_none(),
                "{header}"
            );
        }
    }

    /// A usage poll reporting the weekly window fully used, with or without a credit balance.
    fn spent_quota(has_credits: bool) -> UsageSnapshot {
        let now = Utc::now().timestamp();
        UsageSnapshot {
            observed_at_unix: now,
            reset_credits_available: None,
            credit_balance: Some(CreditBalance {
                has_credits,
                unlimited: false,
                balance: None,
            }),
            windows: BTreeMap::from([(
                "primary".into(),
                QuotaWindowStatus {
                    used_percent: Some(100),
                    reset_at_unix: Some(now + 3600),
                    limit_window_seconds: Some(7 * 24 * 3600),
                },
            )]),
        }
    }

    /// Accounts `a` and `b`, of which only `a` may use its credit balance.
    fn credit_router(dir: &std::path::Path) -> (Arc<AffinityStore>, Router, PoolConfig) {
        let mut cfg = config(dir);
        cfg.proxy.use_credits = vec!["a".into()];
        let affinity = Arc::new(
            AffinityStore::load(
                dir.join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity.clone());
        (affinity, router, cfg.pools["default"].clone())
    }

    #[tokio::test]
    async fn a_credit_balance_keeps_only_a_named_account_in_service_past_included_quota() {
        let dir = tempfile::tempdir().unwrap();
        let (_, router, pool) = credit_router(dir.path());
        let owner = QuotaOwner::default();
        for account in ["a", "b"] {
            router
                .observe_usage_snapshot_for_owner(account, spent_quota(true), &owner)
                .await;
        }

        // `b` reports credits too, but nothing allows it to use them.
        assert!(router.select_exact(&pool, "b").await.is_none());
        let fresh = router.select("default", &pool, None, None).await.unwrap();
        let bound = router.select_exact(&pool, "a").await.unwrap();
        assert_eq!(fresh.account_id, "a");
        for selection in [&fresh, &bound] {
            assert_eq!(
                router.validate_selection(selection, "default", &pool).await,
                Ok(())
            );
        }
        assert_eq!(
            router
                .validate_account_wirable("a", Some(bound.account_generation))
                .await,
            Ok(())
        );
        let snapshot = router.routing_snapshot().await;
        let (a, b) = (&snapshot.account_states["a"], &snapshot.account_states["b"]);
        assert!(a.available && a.using_credits);
        assert_eq!(a.usage_percent, Some(100));
        assert_eq!(b.unavailable_reason.as_deref(), Some("quota"));
        assert!(!b.using_credits);
        assert!(b.credit_balance.as_ref().unwrap().available());

        // The balance running out blocks the account again, from a poll or a response.
        router
            .observe_usage_snapshot_for_owner("a", spent_quota(false), &owner)
            .await;
        assert!(router.select("default", &pool, None, None).await.is_none());
        let credits = |value: &'static str| {
            HeaderMap::from_iter([(
                "x-codex-credits-has-credits".parse().unwrap(),
                HeaderValue::from_static(value),
            )])
        };
        router.observe_headers("a", &credits("true")).await;
        assert!(router.select_exact(&pool, "a").await.is_some());
        router.observe_headers("a", &credits("unknown")).await;
        assert!(router.select_exact(&pool, "a").await.is_some());
        router.observe_headers("a", &credits("false")).await;
        assert!(router.select_exact(&pool, "a").await.is_none());
        // A poll that omits the balance leaves it unknown, which never counts as credits.
        router.observe_headers("a", &credits("true")).await;
        let mut unknown = spent_quota(true);
        unknown.credit_balance = None;
        router
            .observe_usage_snapshot_for_owner("a", unknown, &owner)
            .await;
        assert!(router.select_exact(&pool, "a").await.is_none());
    }

    #[tokio::test]
    async fn an_upstream_quota_rejection_blocks_an_account_using_credits() {
        let dir = tempfile::tempdir().unwrap();
        let (_, router, pool) = credit_router(dir.path());
        router
            .observe_usage_snapshot_for_owner("a", spent_quota(true), &QuotaOwner::default())
            .await;
        router.reauth_required("b").await;
        assert!(router.select("default", &pool, None, None).await.is_some());

        router.quota_failure("a", &HeaderMap::new()).await;
        assert!(router.select("default", &pool, None, None).await.is_none());
        assert!(router.select_exact(&pool, "a").await.is_none());
        let snapshot = router.routing_snapshot().await;
        let status = &snapshot.account_states["a"];
        assert_eq!(status.unavailable_reason.as_deref(), Some("quota"));
        assert!(!status.using_credits);
    }

    #[tokio::test]
    async fn included_quota_anywhere_in_the_pool_comes_before_credits() {
        let dir = tempfile::tempdir().unwrap();
        let (affinity, router, pool) = credit_router(dir.path());
        let thread = affinity.key("prompt-cache:tree");
        assert!(router.bind(thread.clone(), "a").await);
        router.set_preferred("default", Some("a".into())).await;
        router
            .observe_usage_snapshot_for_owner("a", spent_quota(true), &QuotaOwner::default())
            .await;
        // `b` is past the soft switch threshold and in capacity backoff, and still goes first.
        router
            .observe_headers(
                "b",
                &HeaderMap::from_iter([(
                    "x-codex-primary-used-percent".parse().unwrap(),
                    HeaderValue::from_static("90"),
                )]),
            )
            .await;
        for _ in 0..CAPACITY_REJECTION_THRESHOLD {
            router.capacity_failure("b").await;
        }

        for fresh in [
            router.select("default", &pool, None, None).await,
            router.select_preferred("default", &pool, "a").await,
        ] {
            assert_eq!(fresh.unwrap().account_id, "b");
        }
        // A portable thread leaves the account, as it would at a blocking 100%.
        let moved = router
            .select("default", &pool, Some(thread.clone()), None)
            .await
            .unwrap();
        assert_eq!(moved.account_id, "b");
        assert_eq!(affinity.get(&thread).await.unwrap().account_id, "b");
        // Work that cannot move continues on its owner's credits instead of stopping.
        assert!(router.select_exact(&pool, "a").await.is_some());

        // With no included quota left anywhere, credits carry fresh and bound work.
        router.reauth_required("b").await;
        assert!(router.bind(thread.clone(), "a").await);
        let kept = router
            .select("default", &pool, Some(thread), None)
            .await
            .unwrap();
        assert!(kept.bound);
        assert_eq!(kept.account_id, "a");
        assert_eq!(
            router
                .select("default", &pool, None, None)
                .await
                .unwrap()
                .account_id,
            "a"
        );
    }

    #[tokio::test]
    async fn the_preserved_account_is_used_before_credits() {
        let dir = tempfile::tempdir().unwrap();
        let (_, router, pool) = credit_router(dir.path());
        router.set_preserved("default", Some("b".into())).await;
        router
            .observe_usage_snapshot_for_owner("a", spent_quota(true), &QuotaOwner::default())
            .await;

        let selected = router.select("default", &pool, None, None).await.unwrap();
        assert_eq!(selected.account_id, "b");
        assert_eq!(
            router.validate_selection(&selected, "default", &pool).await,
            Ok(())
        );
    }

    #[tokio::test]
    async fn partial_usage_headers_preserve_exhausted_windows_until_authoritative_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, router, pool) = stale_test_router(dir.path());
        let now = Utc::now().timestamp();
        let mut snapshot = UsageSnapshot {
            observed_at_unix: now,
            reset_credits_available: None,
            credit_balance: None,
            windows: BTreeMap::from([
                (
                    "primary".into(),
                    QuotaWindowStatus {
                        used_percent: Some(10),
                        reset_at_unix: Some(now + 600),
                        limit_window_seconds: Some(18000),
                    },
                ),
                (
                    "secondary".into(),
                    QuotaWindowStatus {
                        used_percent: Some(100),
                        reset_at_unix: Some(now + 3600),
                        limit_window_seconds: Some(604800),
                    },
                ),
            ]),
        };
        router
            .observe_usage_snapshot_for_owner("a", snapshot.clone(), &QuotaOwner::default())
            .await;
        let headers = HeaderMap::from_iter([
            (
                "x-codex-primary-used-percent".parse().unwrap(),
                HeaderValue::from_static("20"),
            ),
            (
                "x-codex-secondary-reset-at".parse().unwrap(),
                (now + 3600).to_string().parse().unwrap(),
            ),
        ]);
        router.observe_headers("a", &headers).await;
        assert!(router.select_exact(&pool, "a").await.is_none());
        let status = router.routing_snapshot().await.account_states["a"].clone();
        assert_eq!(status.usage_percent, Some(100));
        assert_eq!(status.retry_at_unix, Some(now + 3600));
        assert_eq!(status.usage_windows["secondary"].used_percent, Some(100));
        assert_eq!(
            status.usage_windows["secondary"].limit_window_seconds,
            Some(604800)
        );

        snapshot.windows.get_mut("secondary").unwrap().used_percent = Some(0);
        router
            .observe_usage_snapshot_for_owner("a", snapshot, &QuotaOwner::default())
            .await;
        assert!(router.select_exact(&pool, "a").await.is_some());
        assert!(router.routing_snapshot().await.account_states["a"].available);
    }

    #[tokio::test]
    async fn reported_exhaustion_recovers_only_after_every_blocking_window_resets() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, router, pool) = stale_test_router(dir.path());
        let now = Utc::now().timestamp();
        let mut headers = HeaderMap::from_iter([
            (
                "x-codex-primary-used-percent".parse().unwrap(),
                HeaderValue::from_static("100"),
            ),
            (
                "x-codex-primary-reset-at".parse().unwrap(),
                (now - 1).to_string().parse().unwrap(),
            ),
            (
                "x-codex-secondary-used-percent".parse().unwrap(),
                HeaderValue::from_static("100"),
            ),
            (
                "x-codex-secondary-reset-at".parse().unwrap(),
                (now + 600).to_string().parse().unwrap(),
            ),
        ]);
        router.observe_headers("a", &headers).await;
        assert!(router.select_exact(&pool, "a").await.is_none());
        assert_eq!(
            router.routing_snapshot().await.account_states["a"].retry_at_unix,
            Some(now + 600)
        );

        headers.insert(
            "x-codex-secondary-reset-at",
            (now - 1).to_string().parse().unwrap(),
        );
        router.observe_headers("a", &headers).await;
        let selection = router.select_exact(&pool, "a").await.unwrap();
        assert!(
            router
                .validate_selection(&selection, "default", &pool)
                .await
                .is_ok()
        );
        assert!(
            router
                .validate_account_wirable("a", Some(selection.account_generation))
                .await
                .is_ok()
        );
        assert!(router.routing_snapshot().await.account_states["a"].available);

        // A new exhausted report without a deadline cannot inherit the elapsed reset.
        router
            .observe_headers(
                "a",
                &HeaderMap::from_iter([(
                    "x-codex-primary-used-percent".parse().unwrap(),
                    HeaderValue::from_static("100"),
                )]),
            )
            .await;
        assert!(router.select_exact(&pool, "a").await.is_none());
        assert!(
            router.routing_snapshot().await.account_states["a"]
                .retry_at_unix
                .is_none()
        );
    }

    #[tokio::test]
    async fn quota_failure_rebinds_to_one_alternate() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity.clone());
        let pool = &cfg.pools["default"];
        let key = affinity.key("thread");
        let first = router
            .select("default", pool, Some(key.clone()), None)
            .await
            .unwrap();
        router
            .quota_failure(&first.account_id, &HeaderMap::new())
            .await;
        let second = router
            .select("default", pool, Some(key.clone()), Some(&first.account_id))
            .await
            .unwrap();
        assert_ne!(first.account_id, second.account_id);
        assert_eq!(
            router
                .select("default", pool, Some(key), None)
                .await
                .unwrap()
                .account_id,
            second.account_id
        );
    }

    #[tokio::test]
    async fn login_maintenance_excludes_bound_and_exact_selection_then_clears_auth_state() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity.clone());
        let pool = &cfg.pools["default"];
        let key = affinity.key("bound-login");
        assert!(router.bind(key.clone(), "a").await);
        router.reauth_required("a").await;
        assert!(router.begin_login("a").await);
        assert!(!router.begin_login("a").await);
        assert!(router.select_exact(pool, "a").await.is_none());
        let selection = router
            .select("default", pool, Some(key), None)
            .await
            .unwrap();
        assert_eq!(selection.account_id, "b");

        router.finish_login("a", true).await;
        assert!(router.select_exact(pool, "a").await.is_some());
    }

    #[tokio::test]
    async fn successful_login_maintenance_preserves_quota_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity);
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("3600"));
        router.quota_failure("a", &headers).await;
        assert!(router.begin_login("a").await);
        router.finish_login("a", true).await;

        assert!(
            router
                .select_exact(&cfg.pools["default"], "a")
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn authoritative_new_quota_window_clears_stale_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.pools.get_mut("default").unwrap().members = vec!["a".into()];
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity);
        let pool = &cfg.pools["default"];
        let mut blocked = HeaderMap::new();
        blocked.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("100"),
        );
        blocked.insert(
            "x-codex-primary-reset-at",
            HeaderValue::from_static("2099-01-01T00:00:00Z"),
        );
        router.quota_failure("a", &blocked).await;
        assert!(router.select("default", pool, None, None).await.is_none());

        let mut reset = HeaderMap::new();
        reset.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("3"),
        );
        reset.insert(
            "x-codex-primary-reset-at",
            HeaderValue::from_static("2099-02-01T00:00:00Z"),
        );
        router.observe_headers("a", &reset).await;

        assert!(router.select("default", pool, None, None).await.is_some());
    }

    #[tokio::test]
    async fn elapsed_absolute_reset_clears_stale_quota_cooldown_before_selection() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.pools.get_mut("default").unwrap().members = vec!["a".into()];
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity);
        let pool = &cfg.pools["default"];
        let mut reset = HeaderMap::new();
        reset.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("100"),
        );
        reset.insert(
            "x-codex-primary-reset-at",
            HeaderValue::from_static("2020-01-01T00:00:00Z"),
        );
        let evidence = quota_evidence(&reset, Utc::now());
        {
            let mut accounts = router.accounts.lock().await;
            let account = accounts.get_mut("a").unwrap();
            account.quota_until = Some(Instant::now() + Duration::from_secs(3600));
            account.quota_reset_at = Some(DateTime::from_timestamp(1_577_836_800, 0).unwrap());
            account.quota_evidence = Some(evidence);
        }

        assert_eq!(
            router
                .select("default", pool, None, None)
                .await
                .unwrap()
                .account_id,
            "a"
        );
    }

    #[tokio::test]
    async fn retry_after_deadline_prevents_early_window_reset_reconciliation() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.pools.get_mut("default").unwrap().members = vec!["a".into()];
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity);
        let pool = &cfg.pools["default"];
        let wall_now = Utc::now();
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("120"));
        headers.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("100"),
        );
        headers.insert(
            "x-codex-primary-reset-after-seconds",
            HeaderValue::from_static("45"),
        );
        router.quota_failure("a", &headers).await;

        {
            let mut accounts = router.accounts.lock().await;
            let account = accounts.get_mut("a").unwrap();
            account.quota_until = Some(Instant::now() + Duration::from_secs(3600));
            account.quota_reset_at = Some(wall_now + chrono::Duration::seconds(120));
            reconcile_expired_quota(
                account,
                Instant::now(),
                wall_now + chrono::Duration::seconds(46),
            );
            assert!(account.quota_until.is_some());
            reconcile_expired_quota(
                account,
                Instant::now(),
                wall_now + chrono::Duration::seconds(121),
            );
            assert!(account.quota_until.is_none());
        }
        assert!(router.select("default", pool, None, None).await.is_some());
    }

    #[tokio::test]
    async fn usage_alone_does_not_clear_quota_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.pools.get_mut("default").unwrap().members = vec!["a".into()];
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity);
        let pool = &cfg.pools["default"];
        let mut blocked = HeaderMap::new();
        blocked.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("100"),
        );
        blocked.insert(
            "x-codex-primary-reset-at",
            HeaderValue::from_static("2099-01-01T00:00:00Z"),
        );
        router.quota_failure("a", &blocked).await;

        let mut ambiguous = HeaderMap::new();
        ambiguous.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("3"),
        );
        ambiguous.insert(
            "x-codex-primary-reset-at",
            HeaderValue::from_static("2099-01-01T00:00:00Z"),
        );
        router.observe_headers("a", &ambiguous).await;

        assert!(router.select("default", pool, None, None).await.is_none());
    }

    #[tokio::test]
    async fn proactive_reauth_is_durable_without_invalidating_affinity() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity.clone());
        let pool = &cfg.pools["default"];
        let key = affinity.key("owned-thread");
        assert!(router.bind(key.clone(), "a").await);

        router.reauth_required("a").await;
        assert!(router.select_exact(pool, "a").await.is_none());
        assert_eq!(
            router
                .select("default", pool, None, None)
                .await
                .unwrap()
                .account_id,
            "b"
        );

        router.proactive_auth_ready("a").await;
        assert!(router.select_exact(pool, "a").await.is_some());
        assert_eq!(affinity.get(&key).await.unwrap().account_id, "a");
    }

    fn fixed_now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-08-11T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    fn quota_delay(headers: &HeaderMap, now: DateTime<Utc>) -> Duration {
        let evidence = blocking_quota_evidence(headers, now);
        quota_delay_at(headers, now, &evidence)
    }

    #[test]
    fn quota_delay_accepts_tertiary_only_evidence() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-codex-tertiary-reset-after-seconds",
            HeaderValue::from_static("321"),
        );

        assert_eq!(quota_delay(&headers, fixed_now()), Duration::from_secs(321));
    }

    #[test]
    fn quota_delay_accepts_epoch_and_iso_absolute_resets() {
        let now = fixed_now();
        let mut epoch_headers = HeaderMap::new();
        epoch_headers.insert(
            "x-codex-primary-reset-at",
            HeaderValue::from_str(&(now.timestamp() + 450).to_string()).unwrap(),
        );
        assert_eq!(quota_delay(&epoch_headers, now), Duration::from_secs(450));

        let mut iso_headers = HeaderMap::new();
        iso_headers.insert(
            "x-ratelimit-secondary-reset-at",
            HeaderValue::from_static("2026-08-11T12:07:31Z"),
        );
        assert_eq!(quota_delay(&iso_headers, now), Duration::from_secs(451));
    }

    #[test]
    fn quota_delay_accepts_http_date_retry_after() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "retry-after",
            HeaderValue::from_static("Tue, 11 Aug 2026 12:02:03 GMT"),
        );

        assert_eq!(quota_delay(&headers, fixed_now()), Duration::from_secs(123));
    }

    #[test]
    fn quota_delay_uses_longest_valid_window_and_ignores_malformed_values() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("20"));
        headers.insert(
            "x-codex-primary-reset-after-seconds",
            HeaderValue::from_static("malformed"),
        );
        headers.insert(
            "x-codex-secondary-reset-at",
            HeaderValue::from_static("2026-08-11T12:00:45Z"),
        );
        headers.insert(
            "x-ratelimit-tertiary-reset-after-seconds",
            HeaderValue::from_static("90"),
        );

        assert_eq!(quota_delay(&headers, fixed_now()), Duration::from_secs(90));
    }

    #[test]
    fn quota_delay_ignores_non_exhausted_longer_windows() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("100"),
        );
        headers.insert(
            "x-codex-primary-reset-after-seconds",
            HeaderValue::from_static("45"),
        );
        headers.insert(
            "x-codex-secondary-used-percent",
            HeaderValue::from_static("12"),
        );
        headers.insert(
            "x-codex-secondary-reset-after-seconds",
            HeaderValue::from_static("86400"),
        );

        let evidence = blocking_quota_evidence(&headers, fixed_now());
        assert_eq!(evidence.len(), 1);
        assert!(evidence.contains_key(&QuotaWindow::Primary));
        assert_eq!(
            quota_delay_at(&headers, fixed_now(), &evidence),
            Duration::from_secs(45)
        );
    }

    #[test]
    fn quota_reset_confirmation_requires_every_blocking_window_to_recover() {
        let now = fixed_now();
        let mut blocked_headers = HeaderMap::new();
        for (usage, reset) in [
            ("x-codex-primary-used-percent", "x-codex-primary-reset-at"),
            (
                "x-codex-secondary-used-percent",
                "x-codex-secondary-reset-at",
            ),
        ] {
            blocked_headers.insert(usage, HeaderValue::from_static("100"));
            blocked_headers.insert(reset, HeaderValue::from_static("2026-08-11T13:00:00Z"));
        }
        let blocked = blocking_quota_evidence(&blocked_headers, now);
        let mut observed = HeaderMap::new();
        observed.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("1"),
        );
        observed.insert(
            "x-codex-primary-reset-at",
            HeaderValue::from_static("2026-08-12T13:00:00Z"),
        );
        observed.insert(
            "x-codex-secondary-used-percent",
            HeaderValue::from_static("100"),
        );
        observed.insert(
            "x-codex-secondary-reset-at",
            HeaderValue::from_static("2026-08-11T13:00:00Z"),
        );
        assert!(!quota_reset_confirmed(
            &blocked,
            &quota_evidence(&observed, now)
        ));
    }

    #[tokio::test]
    async fn routing_snapshot_exposes_quota_deadline_and_blocking_window() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(dir.path());
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity);
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("120"));
        headers.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("100"),
        );
        headers.insert(
            "x-codex-primary-reset-after-seconds",
            HeaderValue::from_static("120"),
        );
        router.quota_failure("a", &headers).await;

        let snapshot = router.routing_snapshot().await;
        let account = &snapshot.account_states["a"];
        assert!(!account.available);
        assert_eq!(account.unavailable_reason.as_deref(), Some("quota"));
        assert!(account.retry_at_unix.is_some());
        assert_eq!(account.quota_windows["primary"].used_percent, Some(100));
    }

    fn stale_test_router(
        dir: &std::path::Path,
    ) -> (
        Config,
        Arc<AffinityStore>,
        Router,
        crate::config::PoolConfig,
    ) {
        let cfg = config(dir);
        let affinity = Arc::new(
            AffinityStore::load(
                dir.join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let pool = cfg.pools["default"].clone();
        let router = Router::new(&cfg, affinity.clone());
        (cfg, affinity, router, pool)
    }

    #[test]
    fn capacity_window_is_bounded_and_backoff_caps_and_decays() {
        let now = Instant::now();
        let mut capacity = CapacityBackoff::default();
        assert_eq!(capacity.record(now), None);
        assert_eq!(capacity.record(now + Duration::from_secs(1)), None);
        assert!(!capacity.active(now));
        // Old observations do not combine with a new burst.
        let later = now + CAPACITY_REJECTION_WINDOW + Duration::from_secs(1);
        assert_eq!(capacity.record(later), None);
        assert_eq!(capacity.record(later), None);
        assert_eq!(capacity.record(later), Some(Duration::from_secs(60)));
        assert!(capacity.active(later + Duration::from_secs(59)));
        assert!(!capacity.active(later + Duration::from_secs(60)));

        for seconds in [120, 240, 480, 600, 600, 600] {
            let previous = capacity.until;
            assert_eq!(capacity.record(later), None);
            assert_eq!(capacity.record(later), None);
            assert_eq!(capacity.record(later), Some(Duration::from_secs(seconds)));
            assert!(capacity.until >= previous);
            assert!(capacity.rejections.is_empty());
        }
        let quiet = later + CAPACITY_BACKOFF_DECAY;
        assert_eq!(capacity.record(quiet), None);
        assert_eq!(capacity.record(quiet), None);
        assert_eq!(capacity.record(quiet), Some(Duration::from_secs(60)));
    }

    #[tokio::test]
    async fn capacity_backoff_changes_fresh_admissions_but_preserves_owners() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, affinity, router, pool) = stale_test_router(dir.path());
        router.set_preferred("default", Some("a".into())).await;
        let owner_key = affinity.key("warm-owner");
        assert!(router.bind(owner_key.clone(), "a").await);
        for _ in 0..CAPACITY_REJECTION_THRESHOLD {
            router.capacity_failure("a").await;
        }
        // A successful warm session does not erase fresh admission pressure.
        let mut usage = HeaderMap::new();
        usage.insert(
            "x-codex-primary-used-percent",
            HeaderValue::from_static("1"),
        );
        router.observe_headers("a", &usage).await;
        let snapshot = router.routing_snapshot().await;
        let status = &snapshot.account_states["a"];
        assert!(status.available);
        assert!(status.unavailable_reason.is_none());
        assert!(status.retry_at_unix.is_none());
        assert!(status.capacity_backoff_until_unix.is_some());
        assert!(status.quota_windows.is_empty());
        assert!(router.accounts_needing_login().await.is_empty());

        let owner = router
            .select("default", &pool, Some(owner_key), None)
            .await
            .unwrap();
        assert!(owner.bound);
        assert_eq!(owner.account_id, "a");
        assert!(
            router
                .validate_selection(&owner, "default", &pool)
                .await
                .is_ok()
        );
        let exact = router.select_exact(&pool, "a").await.unwrap();
        assert!(
            router
                .validate_selection(&exact, "default", &pool)
                .await
                .is_ok()
        );
        assert!(
            router
                .validate_account_wirable("a", Some(exact.account_generation))
                .await
                .is_ok()
        );

        let fresh = router
            .select("default", &pool, Some(affinity.key("new-thread")), None)
            .await
            .unwrap();
        assert_eq!(fresh.account_id, "b");
        assert!(
            router
                .validate_selection(&fresh, "default", &pool)
                .await
                .is_ok()
        );
        assert_eq!(
            router
                .select_preferred("default", &pool, "a")
                .await
                .unwrap()
                .account_id,
            "b"
        );

        // Once the soft deadline elapses, the configured preference applies again.
        router
            .accounts
            .lock()
            .await
            .get_mut("a")
            .unwrap()
            .capacity
            .until = Some(Instant::now());
        assert_eq!(
            router
                .select("default", &pool, None, None)
                .await
                .unwrap()
                .account_id,
            "a"
        );
    }

    #[tokio::test]
    async fn capacity_preference_never_excludes_the_only_eligible_account() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, _affinity, router, pool) = stale_test_router(dir.path());
        router.set_preferred("default", Some("a".into())).await;
        for account in ["a", "b"] {
            for _ in 0..CAPACITY_REJECTION_THRESHOLD {
                router.capacity_failure(account).await;
            }
        }
        let fallback = router.select("default", &pool, None, None).await.unwrap();
        assert_eq!(fallback.account_id, "a");
        assert!(
            router
                .validate_selection(&fallback, "default", &pool)
                .await
                .is_ok()
        );

        // Even a capacity-free sibling cannot suppress A when that sibling is
        // actually unavailable through quota, auth or a transport failure.
        router.accounts.lock().await.get_mut("b").unwrap().capacity = CapacityBackoff::default();
        for failure in ["quota", "auth", "transport"] {
            router
                .accounts
                .lock()
                .await
                .insert("b".into(), AccountRuntime::default());
            match failure {
                "quota" => router.quota_failure("b", &HeaderMap::new()).await,
                "auth" => router.reauth_required("b").await,
                _ => router.soft_failure("b").await,
            }
            let fallback = router.select("default", &pool, None, None).await.unwrap();
            assert_eq!(fallback.account_id, "a", "{failure}");
            assert!(
                router
                    .validate_selection(&fallback, "default", &pool)
                    .await
                    .is_ok()
            );
        }
    }

    #[tokio::test]
    async fn excluded_preferred_account_cannot_cancel_capacity_failover() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, _affinity, router, pool) = stale_test_router(dir.path());
        router.set_preferred("default", Some("a".into())).await;
        // Before the soft-backoff threshold, an explicit one-turn retry may
        // already select B. Validation must honor that selection's exclusion.
        router.capacity_failure("a").await;
        let alternate = router
            .select("default", &pool, None, Some("a"))
            .await
            .unwrap();
        assert_eq!(alternate.account_id, "b");
        assert!(
            router
                .validate_selection(&alternate, "default", &pool)
                .await
                .is_ok()
        );
        assert!(router.select_exact(&pool, "a").await.is_some());
    }

    #[tokio::test]
    async fn selection_carries_generation_and_monotonic_seq() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, _affinity, router, pool) = stale_test_router(dir.path());
        let first = router.select("default", &pool, None, None).await.unwrap();
        let second = router.select("default", &pool, None, None).await.unwrap();
        assert_eq!(
            first.account_generation,
            router.current_generation(&first.account_id).await
        );
        assert!(second.seq > first.seq);
        let exact = router.select_exact(&pool, &first.account_id).await.unwrap();
        assert_eq!(
            exact.account_generation,
            router.current_generation(&first.account_id).await
        );
    }

    #[tokio::test]
    async fn preferred_flip_mid_resolve_marks_fresh_selection_stale() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, _affinity, router, pool) = stale_test_router(dir.path());
        // First fresh pick lands on "a" (lowest last_assigned).
        let selected = router.select("default", &pool, None, None).await.unwrap();
        assert_eq!(selected.account_id, "a");
        assert!(
            router
                .validate_selection(&selected, "default", &pool)
                .await
                .is_ok()
        );

        // Operator flips the configured preference mid-resolve (during auth.resolve).
        router.set_preferred("default", Some("b".to_owned())).await;

        assert_eq!(
            router.validate_selection(&selected, "default", &pool).await,
            Err(SelectionStaleReason::PreferredSuperseded)
        );
        // Bound work is unaffected by preference flips.
        let key = router.affinity.key("sticky-thread");
        assert!(router.bind(key.clone(), "a").await);
        let bound = router
            .select("default", &pool, Some(key), None)
            .await
            .unwrap();
        assert!(bound.bound);
        assert!(
            router
                .validate_selection(&bound, "default", &pool)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn cooldown_preferred_does_not_supersede_failover() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, _affinity, router, pool) = stale_test_router(dir.path());
        // Preferred A is on quota cooldown while healthy B is available.
        router.set_preferred("default", Some("a".to_owned())).await;
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("3600"));
        router.quota_failure("a", &headers).await;

        // Failover must pick healthy B ...
        let selected = router.select("default", &pool, None, None).await.unwrap();
        assert_eq!(selected.account_id, "b");
        // ... and revalidation must not reject B as superseded by blocked A.
        assert!(
            router
                .validate_selection(&selected, "default", &pool)
                .await
                .is_ok()
        );

        // Once A's cooldown lapses it is eligible again, so the same B selection
        // must now be reported as superseded by the healthy preferred account.
        {
            let mut accounts = router.accounts.lock().await;
            let account = accounts.get_mut("a").unwrap();
            account.quota_until = Some(Instant::now() - Duration::from_secs(1));
            account.quota_reset_at = None;
            account.quota_evidence = None;
        }
        assert_eq!(
            router.validate_selection(&selected, "default", &pool).await,
            Err(SelectionStaleReason::PreferredSuperseded)
        );
    }

    #[tokio::test]
    async fn avoid_preferred_does_not_supersede_failover() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, _affinity, router, pool) = stale_test_router(dir.path());
        // Preferred A is on temporary avoid cooldown while healthy B is available.
        router.set_preferred("default", Some("a".to_owned())).await;
        router.soft_failure("a").await;

        let selected = router.select("default", &pool, None, None).await.unwrap();
        assert_eq!(selected.account_id, "b");
        assert!(
            router
                .validate_selection(&selected, "default", &pool)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn quota_failure_mid_resolve_marks_selection_stale() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, _affinity, router, pool) = stale_test_router(dir.path());
        let selected = router.select("default", &pool, None, None).await.unwrap();
        assert!(
            router
                .validate_selection(&selected, "default", &pool)
                .await
                .is_ok()
        );

        router
            .quota_failure(&selected.account_id, &HeaderMap::new())
            .await;
        assert_eq!(
            router.validate_selection(&selected, "default", &pool).await,
            Err(SelectionStaleReason::Quota)
        );
    }

    #[tokio::test]
    async fn affinity_invalidate_mid_resolve_marks_selection_stale() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, affinity, router, pool) = stale_test_router(dir.path());
        let key = affinity.key("bound-thread");
        let selected = router
            .select("default", &pool, Some(key.clone()), None)
            .await
            .unwrap();
        assert!(
            router
                .validate_selection(&selected, "default", &pool)
                .await
                .is_ok()
        );

        // An auth failure elsewhere invalidates the account epoch + bindings mid-resolve.
        assert!(affinity.invalidate_account(&selected.account_id).await);

        let outcome = router.validate_selection(&selected, "default", &pool).await;
        assert!(
            matches!(
                outcome,
                Err(SelectionStaleReason::EpochChanged) | Err(SelectionStaleReason::BindingChanged)
            ),
            "unexpected outcome: {outcome:?}"
        );
    }

    #[tokio::test]
    async fn a_bound_selection_survives_a_transient_cooldown_on_its_account() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, affinity, router, pool) = stale_test_router(dir.path());
        let key = affinity.key("warm-cohort");
        // The first selection on a new cohort is fresh and creates the binding; the next
        // one on that key is the bound case under test.
        let first = router
            .select("default", &pool, Some(key.clone()), None)
            .await
            .unwrap();
        let bound = router
            .select("default", &pool, Some(key.clone()), None)
            .await
            .unwrap();
        assert!(bound.bound);
        assert_eq!(bound.account_id, first.account_id);

        // A 5s transient cooldown must not evict a warm cohort: the selector keeps it and
        // the validator has to agree, or fail-closed callers return 503 for a blip.
        router.soft_failure(&bound.account_id).await;
        assert!(
            router
                .validate_selection(&bound, "default", &pool)
                .await
                .is_ok()
        );
        let reselected = router
            .select("default", &pool, Some(key.clone()), None)
            .await
            .unwrap();
        assert_eq!(reselected.account_id, bound.account_id);
        assert!(reselected.bound);
        // A hard owner is bound work too.
        assert!(
            router
                .select_exact(&pool, &bound.account_id)
                .await
                .is_some()
        );

        // Fresh work still avoids it while the cooldown holds.
        let fresh = router.select("default", &pool, None, None).await.unwrap();
        assert_ne!(fresh.account_id, bound.account_id);

        // A hard block still disqualifies bound work.
        router.reauth_required(&bound.account_id).await;
        assert_eq!(
            router.validate_selection(&bound, "default", &pool).await,
            Err(SelectionStaleReason::NeedsLogin)
        );
        assert!(
            router
                .select_exact(&pool, &bound.account_id)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn auth_failure_invalidates_affinity_even_in_durable_reauth_state() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, affinity, router, pool) = stale_test_router(dir.path());
        let key = affinity.key("bound-thread");
        let selected = router
            .select("default", &pool, Some(key.clone()), None)
            .await
            .unwrap();
        assert!(affinity.get(&key).await.is_some());

        // A refresh-token rejection parks the account in durable reauth state. A later
        // request-time 401 must still drop the bindings and bump the epoch: repairing that
        // credential can put a different upstream identity behind the same alias, and this
        // is the only path that invalidates inference affinity.
        router.reauth_required(&selected.account_id).await;
        let epoch = affinity.account_epoch(&selected.account_id).await;
        router.auth_failure(&selected.account_id).await;

        assert_ne!(affinity.account_epoch(&selected.account_id).await, epoch);
        assert!(affinity.get(&key).await.is_none());
        // The durable reauth state still outranks the short request-time retry window.
        assert_eq!(
            router.validate_selection(&selected, "default", &pool).await,
            Err(SelectionStaleReason::NeedsLogin)
        );
    }

    #[tokio::test]
    async fn reauth_required_blocks_401_continue_reuse() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, _affinity, router, pool) = stale_test_router(dir.path());
        // 401-continue paths must revalidate before reusing the stale account: a concurrent
        // reauth_required (refresh-token rejection) has to fail the re-check.
        let selected = router.select_exact(&pool, "a").await.unwrap();
        assert!(
            router
                .validate_selection(&selected, "default", &pool)
                .await
                .is_ok()
        );

        router.reauth_required("a").await;
        assert_eq!(
            router.validate_selection(&selected, "default", &pool).await,
            Err(SelectionStaleReason::NeedsLogin)
        );
        assert!(
            router
                .validate_account_wirable("a", Some(selected.account_generation))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn wired_tracking_is_independent_of_fresh_picks() {
        let dir = tempfile::tempdir().unwrap();
        let (_cfg, affinity, router, pool) = stale_test_router(dir.path());
        let snapshot = router.routing_snapshot().await;
        assert!(snapshot.active_accounts.is_empty());
        assert!(snapshot.wired_accounts.is_empty());

        // A fresh pick moves `active` but wires nothing yet.
        let fresh = router.select("default", &pool, None, None).await.unwrap();
        assert!(!fresh.bound);
        let snapshot = router.routing_snapshot().await;
        assert_eq!(snapshot.active_accounts["default"], fresh.account_id);
        assert!(snapshot.wired_accounts.is_empty());

        // Bound traffic never moves `active`, but wiring it must show up as wired.
        let other = if fresh.account_id == "a" { "b" } else { "a" };
        let key = affinity.key("thread");
        assert!(router.bind(key.clone(), other).await);
        let bound = router
            .select("default", &pool, Some(key), None)
            .await
            .unwrap();
        assert!(bound.bound);
        assert_eq!(bound.account_id, other);
        assert_eq!(
            router.routing_snapshot().await.active_accounts["default"],
            fresh.account_id
        );
        router.note_wired("default", &bound.account_id).await;
        let snapshot = router.routing_snapshot().await;
        assert_eq!(snapshot.active_accounts["default"], fresh.account_id);
        assert_eq!(snapshot.wired_accounts["default"], bound.account_id);
        assert_ne!(
            snapshot.active_accounts["default"],
            snapshot.wired_accounts["default"]
        );
    }

    #[tokio::test]
    async fn balanced_selection_divides_headroom_among_active_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.pools.get_mut("default").unwrap().members = vec!["a".into(), "b".into(), "c".into()];
        cfg.accounts.insert("c".into(), AccountConfig::Inbound);
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("a.json"),
                &cfg.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Router::new(&cfg, affinity);
        let pool = &cfg.pools["default"];
        for (account, used) in [("a", "20"), ("b", "60"), ("c", "85")] {
            let mut headers = HeaderMap::new();
            headers.insert(
                "x-codex-primary-used-percent",
                HeaderValue::from_static(used),
            );
            headers.insert(
                "x-codex-primary-reset-at",
                HeaderValue::from_static("2099-01-01T00:00:00Z"),
            );
            router.observe_headers(account, &headers).await;
        }
        let pick = async |sessions: &[(&str, usize)]| {
            router.sessions.lock().await.clear();
            for (account, count) in sessions {
                for session in 0..*count {
                    let key = router.affinity.key(&format!("{account}-{session}"));
                    router.note_session(&key, account).await;
                }
            }
            router
                .select("default", pool, None, None)
                .await
                .unwrap()
                .account_id
        };
        assert_eq!(pick(&[]).await, "a");
        // 80% headroom across three sessions leaves less per session than b's 40% alone.
        assert_eq!(pick(&[("a", 2)]).await, "b");
        // Accounts past switch_at take new sessions only when nothing below it remains.
        assert_eq!(pick(&[("a", 9), ("b", 9)]).await, "a");
        // The last fresh pick is no longer sticky.
        assert_eq!(pick(&[("a", 2)]).await, "b");
        assert_eq!(pick(&[("b", 1)]).await, "a");
        router.set_preferred("default", Some("b".into())).await;
        assert_eq!(pick(&[("b", 9)]).await, "b");
        router.set_preferred("default", None).await;
        router.set_preserved("default", Some("a".into())).await;
        assert_eq!(pick(&[]).await, "b");
    }

    const HOUR: i64 = 3600;
    const DAY: i64 = 24 * HOUR;

    fn weekly(used: u8, reset_in: i64) -> QuotaWindowStatus {
        QuotaWindowStatus {
            used_percent: Some(used),
            reset_at_unix: Some(Utc::now().timestamp() + reset_in),
            limit_window_seconds: Some(7 * DAY as u64),
        }
    }

    fn usage(windows: &[(&str, QuotaWindowStatus)]) -> AccountRuntime {
        AccountRuntime {
            usage_windows: windows
                .iter()
                .map(|(name, window)| (name.to_string(), window.clone()))
                .collect(),
            ..AccountRuntime::default()
        }
    }

    fn banked_reset(expires_in: i64) -> crate::reset_credits::ResetCreditsSnapshot {
        crate::reset_credits::ResetCreditsSnapshot {
            available_count: 1,
            observed_at_unix: Utc::now().timestamp(),
            credits: Some(vec![crate::reset_credits::ResetCredit {
                id: "credit".into(),
                reset_type: "codex_rate_limits".into(),
                status: "available".into(),
                granted_at: "2026-10-01T00:00:00Z".into(),
                expires_at: Some((Utc::now() + chrono::Duration::seconds(expires_in)).to_rfc3339()),
                title: None,
                description: None,
            }]),
            error: None,
        }
    }

    fn close(actual: f64, expected: f64) -> bool {
        (actual - expected).abs() <= 1e-3 * expected.abs()
    }

    #[test]
    fn placement_rate_favors_quota_and_banked_resets_that_expire_first() {
        let now = Utc::now();
        // 10% left with a reset expiring tomorrow beats 90% left that resets in four days,
        // but only when Comradex redeems resets itself.
        let mut expiring = usage(&[("primary", weekly(90, 5 * DAY))]);
        expiring.reset_credits = Some(banked_reset(DAY));
        let roomy = usage(&[("primary", weekly(10, 4 * DAY))]);
        assert!(
            expiring.placement_rate(now, false, true)
                > 4.0 * roomy.placement_rate(now, false, true)
        );
        assert!(
            expiring.placement_rate(now, false, false) < roomy.placement_rate(now, false, false)
        );
        // With equal deadlines, the rate follows headroom as before.
        let half = usage(&[("primary", weekly(50, 4 * DAY))]);
        assert!(close(
            roomy.placement_rate(now, false, false) / half.placement_rate(now, false, false),
            1.8
        ));
        // Urgency stops growing inside the final day.
        assert!(close(
            usage(&[("primary", weekly(50, HOUR))]).placement_rate(now, false, false),
            usage(&[("primary", weekly(50, DAY))]).placement_rate(now, false, false)
        ));
        // Short windows cap headroom without adding urgency, and an unstarted week starts now.
        let unstarted = usage(&[
            (
                "5h",
                QuotaWindowStatus {
                    used_percent: Some(40),
                    reset_at_unix: Some(now.timestamp() + HOUR),
                    limit_window_seconds: Some(5 * HOUR as u64),
                },
            ),
            (
                "7d",
                QuotaWindowStatus {
                    used_percent: Some(0),
                    reset_at_unix: None,
                    limit_window_seconds: Some(7 * DAY as u64),
                },
            ),
        ]);
        assert!(close(
            unstarted.placement_rate(now, false, false),
            60.0 / 168.0
        ));
        // Unknown usage counts as a full window due in a week.
        assert!(close(
            AccountRuntime::default().placement_rate(now, false, false),
            100.0 / 168.0
        ));
    }

    #[test]
    fn reserved_accounts_offer_only_quota_above_an_even_pace() {
        let now = Utc::now().timestamp();
        // A week just begun leaves a seventh; with a day left, six sevenths.
        assert!(close(
            usage(&[("primary", weekly(0, 6 * DAY))]).reserve_surplus(now),
            100.0 / 7.0
        ));
        assert!(close(
            usage(&[("primary", weekly(0, DAY))]).reserve_surplus(now),
            600.0 / 7.0
        ));
        // Usage ahead of pace, an unstarted window, and unknown usage hold everything back.
        assert_eq!(
            usage(&[("primary", weekly(50, 6 * DAY))]).reserve_surplus(now),
            0.0
        );
        let mut unstarted = weekly(0, 0);
        unstarted.reset_at_unix = None;
        assert_eq!(usage(&[("primary", unstarted)]).reserve_surplus(now), 0.0);
        assert_eq!(AccountRuntime::default().reserve_surplus(now), 0.0);
        let legacy = AccountRuntime {
            legacy_usage: Some(10),
            ..usage(&[("primary", weekly(0, DAY))])
        };
        assert_eq!(legacy.reserve_surplus(now), 0.0);
        // A short window only caps headroom, whether idle, just started, or partly used.
        let mut idle = weekly(0, 0);
        idle.reset_at_unix = None;
        idle.limit_window_seconds = Some(5 * 3600);
        let mut started = weekly(0, 5 * 3600);
        started.limit_window_seconds = Some(5 * 3600);
        let mut partial = weekly(90, 3600);
        partial.limit_window_seconds = Some(5 * 3600);
        for (short, surplus) in [(idle, 600.0 / 7.0), (started, 600.0 / 7.0), (partial, 10.0)] {
            assert!(close(
                usage(&[("5h", short), ("7d", weekly(0, DAY))]).reserve_surplus(now),
                surplus
            ));
        }
        // Without a long window, its pace is unknown.
        let mut short_only = weekly(0, 3600);
        short_only.limit_window_seconds = Some(5 * 3600);
        assert_eq!(usage(&[("5h", short_only)]).reserve_surplus(now), 0.0);
        // Banked resets stay with the reserved account.
        let mut reserved = usage(&[("primary", weekly(0, DAY))]);
        reserved.reset_credits = Some(banked_reset(DAY));
        assert!(close(
            reserved.placement_rate(Utc::now(), true, true),
            600.0 / 7.0 / 24.0
        ));
    }

    #[tokio::test]
    async fn fresh_work_goes_to_the_quota_that_expires_first() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, router, pool) = stale_test_router(dir.path());
        {
            let mut accounts = router.accounts.lock().await;
            accounts.get_mut("a").unwrap().usage_windows =
                BTreeMap::from([("primary".into(), weekly(40, 6 * DAY))]);
            accounts.get_mut("b").unwrap().usage_windows =
                BTreeMap::from([("primary".into(), weekly(40, 2 * DAY))]);
        }
        let pick = async || {
            router
                .select("default", &pool, None, None)
                .await
                .unwrap()
                .account_id
        };
        assert_eq!(pick().await, "b");
        // In-flight requests are not sessions.
        for _ in 0..3 {
            router.begin("b").await;
        }
        assert_eq!(pick().await, "b");
        // Three active sessions share b's quota, leaving a's slower deadline ahead.
        for session in ["one", "two", "three"] {
            router
                .note_session(&router.affinity.key(session), "b")
                .await;
        }
        assert_eq!(pick().await, "a");
        // A session that moved away stops counting there.
        router
            .forget_session(&router.affinity.key("one"), "b")
            .await;
        router
            .forget_session(&router.affinity.key("two"), "b")
            .await;
        assert_eq!(pick().await, "b");
    }

    #[tokio::test]
    async fn preserved_account_takes_fresh_work_from_its_surplus() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, router, pool) = stale_test_router(dir.path());
        router.set_preserved("default", Some("a".into())).await;
        {
            let mut accounts = router.accounts.lock().await;
            accounts.get_mut("a").unwrap().usage_windows =
                BTreeMap::from([("primary".into(), weekly(0, DAY))]);
            accounts.get_mut("b").unwrap().usage_windows =
                BTreeMap::from([("primary".into(), weekly(50, 6 * DAY))]);
        }
        let selected = router.select("default", &pool, None, None).await.unwrap();
        assert_eq!(selected.account_id, "a");
        assert!(
            router
                .validate_selection(&selected, "default", &pool)
                .await
                .is_ok()
        );
        // Once its owner is ahead of pace, the preserved account waits behind the others.
        router
            .accounts
            .lock()
            .await
            .get_mut("a")
            .unwrap()
            .usage_windows = BTreeMap::from([("primary".into(), weekly(30, 6 * DAY))]);
        assert_eq!(
            router.validate_selection(&selected, "default", &pool).await,
            Err(SelectionStaleReason::PreservedSuperseded)
        );
        assert_eq!(
            router
                .select("default", &pool, None, None)
                .await
                .unwrap()
                .account_id,
            "b"
        );
    }

    #[tokio::test]
    async fn banked_resets_count_only_when_comradex_redeems_them() {
        // Past the redemption threshold, the account waits for the sweep to refill it.
        for (auto_redeem, used, expected) in [(false, 90, "b"), (true, 90, "a"), (true, 96, "b")] {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config(dir.path());
            cfg.proxy.auto_redeem_resets = auto_redeem;
            let affinity = Arc::new(
                AffinityStore::load(
                    dir.path().join("a.json"),
                    &cfg.proxy.affinity_key,
                    Duration::from_secs(60),
                )
                .unwrap(),
            );
            let router = Router::new(&cfg, affinity);
            {
                let mut accounts = router.accounts.lock().await;
                let a = accounts.get_mut("a").unwrap();
                // Past switch_at, but its reset expiring tomorrow needs this window spent first.
                a.usage_windows = BTreeMap::from([("primary".into(), weekly(used, 5 * DAY))]);
                a.reset_credits = Some(banked_reset(DAY));
                accounts.get_mut("b").unwrap().usage_windows =
                    BTreeMap::from([("primary".into(), weekly(10, 4 * DAY))]);
            }
            assert_eq!(
                router
                    .select("default", &cfg.pools["default"], None, None)
                    .await
                    .unwrap()
                    .account_id,
                expected
            );
        }
    }
}
