//! Normalize `thread/list` working directories for Codex iOS Remote Control.
//!
//! Codex iOS (`codex_chatgpt_ios_remote`) builds its "Choose environment"
//! folder picker from distinct existing `cwd` values returned by `thread/list`,
//! ignoring `project/list` and desktop config overrides like
//! `[desktop].git-worktree-root` and legacy `projectlessWorkspaceRoot`.
//!
//! For `codex_chatgpt_ios_remote` only, this module:
//! - fetches registered Desktop project roots via a single-flight, bounded,
//!   end-to-end deadline-enforced `project/list` refresh (without blocking
//!   unrelated RPCs),
//! - collapses linked git worktrees (preserving relative subdirectories) to
//!   their main repository root and canonicalizes symlinks,
//! - maps threads outside registered/session roots into deterministic synthetic
//!   default projectless paths (`~/Documents/Codex/YYYY-MM-DD/cx-<slug>`) so
//!   iOS treats them as projectless instead of polluting "Choose environment",
//! - shares a bounded LRU alias/session cache across Remote Control stream
//!   reconnects, and recovers authoritative `cwd` on cache misses (after
//!   eviction or full daemon restart) via a single-thread `thread/read`,
//! - translates echoed display/synthetic paths on `thread/resume`, `turn/start`,
//!   and `thread/settings/update` while preserving schema-required fields (like
//!   `environments[].cwd`) and explicit user directory overrides.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    ffi::OsStr,
    fs,
    io::{self, Read},
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};

use serde_json::{Value, json};

pub(super) const IOS_REMOTE_CLIENT_NAME: &str = "codex_chatgpt_ios_remote";
pub(super) const MAX_PROJECT_PAGES: usize = 20;
const PROJECT_CACHE_TTL: Duration = Duration::from_secs(30);
const PROJECT_MAX_STALE_TTL: Duration = Duration::from_secs(300);
const PROJECT_ERROR_BACKOFF: Duration = Duration::from_secs(5);
const PROJECT_REFRESH_TIMEOUT: Duration = Duration::from_secs(5);
const RESOLVED_CACHE_TTL: Duration = Duration::from_secs(30);
const MAX_WAITERS: usize = 64;
const MAX_REWRITTEN_THREADS: usize = 4096;
const MAX_DISPLAY_ALIASES_PER_THREAD: usize = 4;
const MAX_SESSION_ROOTS: usize = 64;
const MAX_RESOLVED_CACHE: usize = 2048;
const MAX_GIT_FILE_BYTES: u64 = 8192;
const SYNTHETIC_SLUG_PREFIX: &str = "cx-";

#[derive(Clone, Debug, PartialEq, Eq)]
struct RegisteredRoot {
    canonical: PathBuf,
    display: String,
}

#[derive(Clone, Debug)]
struct RewriteEntry {
    real_cwd: String,
    rollout_path: Option<String>,
    /// Recent display aliases emitted for this thread across catalog versions.
    display_cwds: Vec<String>,
    last_used: u64,
}

/// State shared across Remote Control stream replacements so a reconnecting
/// phone never loses active rewrite aliases or mobile-added folders.
#[derive(Default)]
pub(crate) struct SharedCache {
    session_roots: Vec<RegisteredRoot>,
    rewritten_cwds: HashMap<String, RewriteEntry>,
    lru_clock: u64,
}

impl SharedCache {
    pub(crate) fn clear_session_roots(&mut self) {
        self.session_roots.clear();
    }

    fn next_tick(&mut self) -> u64 {
        self.lru_clock = self.lru_clock.wrapping_add(1);
        self.lru_clock
    }

    fn remember_rewrite(
        &mut self,
        thread_id: String,
        real_cwd: String,
        rollout_path: Option<String>,
        display_cwd: String,
    ) {
        let tick = self.next_tick();
        if let Some(existing) = self.rewritten_cwds.get_mut(&thread_id) {
            if existing.real_cwd != real_cwd {
                existing.real_cwd = real_cwd;
                existing.display_cwds.clear();
            }
            if rollout_path.is_some() {
                existing.rollout_path = rollout_path;
            }
            if !existing.display_cwds.contains(&display_cwd) {
                if existing.display_cwds.len() >= MAX_DISPLAY_ALIASES_PER_THREAD {
                    existing.display_cwds.remove(0);
                }
                existing.display_cwds.push(display_cwd);
            }
            existing.last_used = tick;
            return;
        }
        if self.rewritten_cwds.len() >= MAX_REWRITTEN_THREADS
            && let Some(oldest_key) = self
                .rewritten_cwds
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| k.clone())
        {
            self.rewritten_cwds.remove(&oldest_key);
        }
        self.rewritten_cwds.insert(
            thread_id,
            RewriteEntry {
                real_cwd,
                rollout_path,
                display_cwds: vec![display_cwd],
                last_used: tick,
            },
        );
    }

    fn touch_and_get_for_id(&mut self, thread_id: &str) -> Option<RewriteEntry> {
        let tick = self.next_tick();
        let entry = self.rewritten_cwds.get_mut(thread_id)?;
        entry.last_used = tick;
        Some(entry.clone())
    }

    fn touch_and_get_for_path(&mut self, rollout_path: &str) -> Option<RewriteEntry> {
        let tick = self.next_tick();
        let key = self
            .rewritten_cwds
            .iter()
            .find(|(_, entry)| entry.rollout_path.as_deref() == Some(rollout_path))
            .map(|(k, _)| k.clone())?;
        let entry = self.rewritten_cwds.get_mut(&key)?;
        entry.last_used = tick;
        Some(entry.clone())
    }

    fn remove_rewrite(&mut self, thread_id: &str) {
        self.rewritten_cwds.remove(thread_id);
    }

    fn reconcile_authoritative(&mut self, thread_id: &str, authoritative_cwd: &str) {
        if let Some(entry) = self.rewritten_cwds.get(thread_id)
            && entry.real_cwd != authoritative_cwd
        {
            self.rewritten_cwds.remove(thread_id);
        }
    }

    fn add_session_root(&mut self, root: RegisteredRoot) {
        if let Some(pos) = self
            .session_roots
            .iter()
            .position(|existing| existing.canonical == root.canonical)
        {
            // Move to back for LRU order.
            let existing = self.session_roots.remove(pos);
            self.session_roots.push(existing);
            return;
        }
        if self.session_roots.len() >= MAX_SESSION_ROOTS {
            self.session_roots.remove(0);
        }
        self.session_roots.push(root);
    }
}

struct CatalogSnapshot {
    roots: Vec<RegisteredRoot>,
    fetched_at: Instant,
    dirty: bool,
}

struct QueuedWaiter {
    request: Value,
    queued_at: Instant,
}

struct InFlightRefresh {
    generation: u64,
    started_at: Instant,
    internal_request_id: Option<String>,
    accumulated: Vec<String>,
    seen_cursors: HashSet<String>,
    pages: usize,
    waiters: VecDeque<QueuedWaiter>,
}

pub(super) enum RefreshAction {
    /// No refresh needed; caller should proceed with `thread/list` immediately.
    Proceed(Value),
    /// Request was queued on an already in-flight refresh.
    Queued,
    /// Caller should issue `project/list` for this `generation`.
    Start { generation: u64 },
}

pub(super) enum PageOutcome {
    /// Response belonged to an obsolete/timed-out generation; ignore.
    Stale,
    /// Fetch the next `project/list` page with `cursor`.
    NextPage { generation: u64, cursor: String },
    /// Refresh finished (success or fallback); release queued waiters.
    Done(Vec<Value>),
}

pub(super) struct RetiredRefresh {
    pub(super) internal_request_id: Option<String>,
    pub(super) waiters: Vec<Value>,
}

pub(super) enum EchoResolution {
    /// Request is ready to forward (already cleaned or no rewrite applied).
    Ready,
    /// Cache miss on an existing-path candidate override; caller should issue a
    /// single-thread `thread/read` (`includeTurns: false`) to check authoritative `cwd`.
    NeedsAuthoritativeRead,
}

pub(super) struct State {
    unsupported: bool,
    snapshot: Option<CatalogSnapshot>,
    last_error_at: Option<Instant>,
    generation: u64,
    in_flight: Option<InFlightRefresh>,
    shared: Arc<StdMutex<SharedCache>>,
    resolved_cache: HashMap<String, (PathBuf, Instant)>,
    home_override: Option<PathBuf>,
}

impl Default for State {
    fn default() -> Self {
        Self::with_shared(Arc::new(StdMutex::new(SharedCache::default())))
    }
}

impl State {
    pub(super) fn with_shared(shared: Arc<StdMutex<SharedCache>>) -> Self {
        Self {
            unsupported: false,
            snapshot: None,
            last_error_at: None,
            generation: 0,
            in_flight: None,
            shared,
            resolved_cache: HashMap::new(),
            home_override: None,
        }
    }

    pub(super) fn set_shared(&mut self, shared: Arc<StdMutex<SharedCache>>) {
        self.shared = shared;
    }

    fn active_registered_roots(&self) -> &[RegisteredRoot] {
        match &self.snapshot {
            Some(snap) if snap.fetched_at.elapsed() < PROJECT_MAX_STALE_TTL => &snap.roots,
            _ => &[],
        }
    }

    fn needs_refresh(&self) -> bool {
        if self.unsupported {
            return false;
        }
        if let Some(at) = self.last_error_at
            && at.elapsed() < PROJECT_ERROR_BACKOFF
        {
            return false;
        }
        match &self.snapshot {
            None => true,
            Some(snap) => snap.dirty || snap.fetched_at.elapsed() >= PROJECT_CACHE_TTL,
        }
    }

    /// Mark cached projects dirty and retire any in-flight refresh generation
    /// without discarding the last complete snapshot. Waiters whose end-to-end
    /// deadline has already elapsed are returned to dispatch immediately; other
    /// waiters are also returned for re-scheduling with their original deadline.
    pub(super) fn invalidate(&mut self) -> RetiredRefresh {
        self.generation = self.generation.wrapping_add(1);
        self.last_error_at = None;
        self.resolved_cache.clear();
        if let Some(snap) = self.snapshot.as_mut() {
            snap.dirty = true;
        }
        match self.in_flight.take() {
            Some(flight) => RetiredRefresh {
                internal_request_id: flight.internal_request_id,
                waiters: flight.waiters.into_iter().map(|w| w.request).collect(),
            },
            None => RetiredRefresh {
                internal_request_id: None,
                waiters: Vec::new(),
            },
        }
    }

    pub(super) fn set_in_flight_request_id(&mut self, generation: u64, request_id: String) {
        if let Some(flight) = self.in_flight.as_mut()
            && flight.generation == generation
        {
            flight.internal_request_id = Some(request_id);
        }
    }

    /// Coalesce a remote `thread/list` onto a single-flight `project/list`
    /// refresh when needed, without setting any global router block.
    pub(super) fn prepare_thread_list(&mut self, request: Value) -> RefreshAction {
        let now = Instant::now();
        if let Some(flight) = self.in_flight.as_mut() {
            if flight.waiters.len() >= MAX_WAITERS {
                return RefreshAction::Proceed(request);
            }
            flight.waiters.push_back(QueuedWaiter {
                request,
                queued_at: now,
            });
            return RefreshAction::Queued;
        }
        if !self.needs_refresh() {
            return RefreshAction::Proceed(request);
        }
        self.generation = self.generation.wrapping_add(1);
        let generation = self.generation;
        let mut waiters = VecDeque::new();
        waiters.push_back(QueuedWaiter {
            request,
            queued_at: now,
        });
        self.in_flight = Some(InFlightRefresh {
            generation,
            started_at: now,
            internal_request_id: None,
            accumulated: Vec::new(),
            seen_cursors: HashSet::new(),
            pages: 1,
            waiters,
        });
        RefreshAction::Start { generation }
    }

    pub(super) fn handle_project_page(
        &mut self,
        generation: u64,
        result: Result<Value, Value>,
    ) -> PageOutcome {
        let Some(flight) = self.in_flight.as_mut() else {
            return PageOutcome::Stale;
        };
        if flight.generation != generation {
            return PageOutcome::Stale;
        }
        flight.internal_request_id = None;
        match result {
            Ok(page) => {
                let Some((roots, next_cursor)) = parse_project_page(&page) else {
                    // Malformed response: keep prior snapshot and back off.
                    self.last_error_at = Some(Instant::now());
                    let waiters = self
                        .in_flight
                        .take()
                        .unwrap()
                        .waiters
                        .into_iter()
                        .map(|w| w.request)
                        .collect();
                    return PageOutcome::Done(waiters);
                };
                flight.accumulated.extend(roots);
                if let Some(cursor) = next_cursor {
                    if flight.pages >= MAX_PROJECT_PAGES
                        || !flight.seen_cursors.insert(cursor.clone())
                    {
                        self.last_error_at = Some(Instant::now());
                        let waiters = self
                            .in_flight
                            .take()
                            .unwrap()
                            .waiters
                            .into_iter()
                            .map(|w| w.request)
                            .collect();
                        return PageOutcome::Done(waiters);
                    }
                    flight.pages += 1;
                    return PageOutcome::NextPage { generation, cursor };
                }
                let flight = self.in_flight.take().unwrap();
                let roots = build_roots(flight.accumulated);
                self.resolved_cache.clear();
                self.last_error_at = None;
                self.snapshot = Some(CatalogSnapshot {
                    roots,
                    fetched_at: Instant::now(),
                    dirty: false,
                });
                PageOutcome::Done(flight.waiters.into_iter().map(|w| w.request).collect())
            }
            Err(error) => {
                let flight = self.in_flight.take().unwrap();
                if error["code"].as_i64() == Some(-32601) {
                    self.unsupported = true;
                    self.last_error_at = None;
                } else {
                    self.last_error_at = Some(Instant::now());
                }
                PageOutcome::Done(flight.waiters.into_iter().map(|w| w.request).collect())
            }
        }
    }

    /// Release queued `thread/list` waiters if an in-flight `project/list`
    /// exceeds its deadline, bumping generation and retiring its internal id so
    /// late replies are dropped without leaking.
    pub(super) fn take_timed_out_refresh(&mut self) -> RetiredRefresh {
        let timed_out = self.in_flight.as_ref().is_some_and(|flight| {
            flight.started_at.elapsed() >= PROJECT_REFRESH_TIMEOUT
                || flight
                    .waiters
                    .front()
                    .is_some_and(|w| w.queued_at.elapsed() >= PROJECT_REFRESH_TIMEOUT)
        });
        if !timed_out {
            return RetiredRefresh {
                internal_request_id: None,
                waiters: Vec::new(),
            };
        }
        self.generation = self.generation.wrapping_add(1);
        self.last_error_at = Some(Instant::now());
        match self.in_flight.take() {
            Some(flight) => RetiredRefresh {
                internal_request_id: flight.internal_request_id,
                waiters: flight.waiters.into_iter().map(|w| w.request).collect(),
            },
            None => RetiredRefresh {
                internal_request_id: None,
                waiters: Vec::new(),
            },
        }
    }

    /// Remember a folder explicitly picked by a remote user on `thread/start`
    /// (e.g. mobile "Add new folder"), ignoring implicit defaults, ephemeral
    /// helper threads, and projectless paths (default or custom `Codex/YYYY-MM-DD/<slug>`).
    pub(super) fn remember_session_start(
        &mut self,
        request_params: &Value,
        response_thread: &Value,
    ) {
        if request_params["ephemeral"] == true || response_thread["ephemeral"] == true {
            return;
        }
        let Some(explicit_cwd) = request_params["cwd"].as_str().filter(|s| !s.is_empty()) else {
            return;
        };
        let effective_cwd = response_thread["cwd"].as_str().unwrap_or(explicit_cwd);
        if is_any_projectless_path(explicit_cwd) || is_any_projectless_path(effective_cwd) {
            return;
        }
        let path = Path::new(effective_cwd);
        if !path.is_absolute() {
            return;
        }
        let resolved = resolve_cwd_path(path);
        let Some(display) = resolved.to_str().map(str::to_owned) else {
            return;
        };
        if is_any_projectless_path(&display) {
            return;
        }
        if self
            .active_registered_roots()
            .iter()
            .any(|root| root.canonical == resolved)
        {
            return;
        }
        self.shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .add_session_root(RegisteredRoot {
                canonical: resolved,
                display,
            });
    }

    pub(super) fn normalize_thread_list(&mut self, request_params: &Value, result: &mut Value) {
        // Preserve native exact-match semantics when the caller explicitly filtered by `cwd`.
        if !request_params["cwd"].is_null() {
            return;
        }
        let Some(data) = result.get_mut("data").and_then(Value::as_array_mut) else {
            return;
        };
        // Snapshot session roots once per listing instead of locking per row.
        let session_roots = self
            .shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .session_roots
            .clone();

        let mut rewrites = Vec::new();
        let mut unrewritten = Vec::new();
        for item in data {
            let thread = if item["thread"].is_object() {
                &mut item["thread"]
            } else {
                item
            };
            // A cloud cwd is already a display directory. A generated path
            // here would never match the cloud reader's exact cwd filter.
            if thread["originator"] == "comradex-cloud" {
                continue;
            }
            let Some(raw_cwd) = thread["cwd"].as_str().map(str::to_owned) else {
                continue;
            };
            let thread_id = thread["id"].as_str().map(str::to_owned);
            let rollout_path = thread["path"].as_str().map(str::to_owned);
            let created_at = thread["createdAt"].as_i64();
            let display_cwd =
                self.display_cwd(&raw_cwd, thread_id.as_deref(), created_at, &session_roots);
            if display_cwd != raw_cwd {
                thread["cwd"] = json!(display_cwd);
                if let Some(id) = thread_id {
                    rewrites.push((id, raw_cwd, rollout_path, display_cwd));
                }
            } else if let Some(id) = thread_id {
                unrewritten.push(id);
            }
        }
        if !rewrites.is_empty() || !unrewritten.is_empty() {
            let mut shared = self.shared.lock().unwrap_or_else(|e| e.into_inner());
            for (id, real_cwd, rollout_path, display_cwd) in rewrites {
                shared.remember_rewrite(id, real_cwd, rollout_path, display_cwd);
            }
            for id in unrewritten {
                shared.remove_rewrite(&id);
            }
        }
    }

    /// iOS asks for a parent's children under the directory shown by its
    /// last listing, which may be a project root or a synthetic path.
    pub(super) fn parent_display_cwd(
        &self,
        parent: &str,
        cwd: &Value,
        filter: &Value,
    ) -> Option<Value> {
        let shared = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        let entry = shared.rewritten_cwds.get(parent)?;
        if cwd != entry.real_cwd.as_str() {
            return None;
        }
        entry
            .display_cwds
            .iter()
            .rev()
            .find(|alias| {
                filter.is_null()
                    || filter == alias.as_str()
                    || filter
                        .as_array()
                        .is_some_and(|dirs| dirs.iter().any(|d| d == alias.as_str()))
            })
            .map(|alias| json!(alias))
    }

    pub(super) fn forget_thread(&self, thread_id: &str) {
        self.shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_rewrite(thread_id);
    }

    pub(super) fn reconcile_authoritative_cwd(&self, thread_id: &str, authoritative_cwd: &str) {
        self.shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reconcile_authoritative(thread_id, authoritative_cwd);
    }

    /// Inspect an incoming iOS `thread/resume`, `turn/start`, or
    /// `thread/settings/update` request and clean echoed display/synthetic
    /// paths while preserving schema-required fields (`environments[].cwd`).
    ///
    /// Returns `EchoResolution::NeedsAuthoritativeRead` on a cache miss when
    /// `thread/resume` or `turn/start` carries an existing-directory candidate
    /// path (e.g. after daemon restart or LRU eviction) so the router can
    /// verify the thread's real `cwd` via a single-thread `thread/read`.
    pub(super) fn resolve_incoming_paths(
        &self,
        method: &str,
        params: &mut Value,
    ) -> EchoResolution {
        if !matches!(
            method,
            "thread/resume" | "turn/start" | "thread/settings/update"
        ) {
            return EchoResolution::Ready;
        }
        let home = self.home_dir();
        let thread_id = params["threadId"].as_str().map(str::to_owned);

        // Protocol: `history` (even `[]`) takes precedence over `threadId` on `thread/resume`.
        let resume_has_history = method == "thread/resume" && !params["history"].is_null();
        let resume_path = if method == "thread/resume" {
            params["path"]
                .as_str()
                .filter(|p| !p.trim().is_empty())
                .map(str::to_owned)
        } else {
            None
        };

        // On `thread/settings/update`, never swallow an explicit move to an existing
        // directory; only strip confirmed-nonexistent synthetic paths.
        if method == "thread/settings/update" || resume_has_history {
            apply_path_cleanup(params, None, home.as_deref(), thread_id.as_deref());
            return EchoResolution::Ready;
        }

        let alias = {
            let mut shared = self.shared.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ref supplied_path) = resume_path {
                // Match either the threadId entry if its rollout path agrees, or an entry by rollout path.
                thread_id
                    .as_deref()
                    .and_then(|id| shared.touch_and_get_for_id(id))
                    .filter(|entry| entry.rollout_path.as_deref() == Some(supplied_path.as_str()))
                    .or_else(|| shared.touch_and_get_for_path(supplied_path))
            } else {
                thread_id
                    .as_deref()
                    .and_then(|id| shared.touch_and_get_for_id(id))
            }
        };

        if let Some(entry) = alias {
            apply_path_cleanup(params, Some(&entry), home.as_deref(), thread_id.as_deref());
            return EchoResolution::Ready;
        }

        // Cache miss: first clean any confirmed-nonexistent synthetic paths statelessly.
        apply_path_cleanup(params, None, home.as_deref(), thread_id.as_deref());

        // If the request still carries a candidate execution path and identifies a
        // thread by `threadId` (without an external `path` override), ask the router
        // to read the authoritative `cwd` so a daemon restart or LRU eviction
        // cannot move a worktree thread into its main checkout.
        if thread_id.is_some() && resume_path.is_none() && has_candidate_execution_path(params) {
            return EchoResolution::NeedsAuthoritativeRead;
        }
        EchoResolution::Ready
    }

    /// After an authoritative `thread/read` on a cache miss, recover any alias
    /// (including worktree main-repo collapse even before `project/list` runs)
    /// and clean the pending request before forwarding.
    pub(super) fn apply_authoritative_recovery(
        &mut self,
        thread_id: &str,
        real_cwd: &str,
        rollout_path: Option<&str>,
        created_at: Option<i64>,
        params: &mut Value,
    ) {
        let session_roots = self
            .shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .session_roots
            .clone();
        let mut candidate_aliases = Vec::new();
        let display = self.display_cwd(real_cwd, Some(thread_id), created_at, &session_roots);
        if display != real_cwd {
            candidate_aliases.push(display);
        }
        let resolved = resolve_cwd_path(Path::new(real_cwd));
        if let Some(resolved_str) = resolved.to_str()
            && resolved_str != real_cwd
            && !candidate_aliases.iter().any(|a| a == resolved_str)
        {
            candidate_aliases.push(resolved_str.to_owned());
        }

        if candidate_aliases.is_empty() {
            self.reconcile_authoritative_cwd(thread_id, real_cwd);
            return;
        }

        let entry = RewriteEntry {
            real_cwd: real_cwd.to_owned(),
            rollout_path: rollout_path.map(str::to_owned),
            display_cwds: candidate_aliases.clone(),
            last_used: 0,
        };
        let home = self.home_dir();
        apply_path_cleanup(params, Some(&entry), home.as_deref(), Some(thread_id));

        let mut shared = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        for alias in candidate_aliases {
            shared.remember_rewrite(
                thread_id.to_owned(),
                real_cwd.to_owned(),
                rollout_path.map(str::to_owned),
                alias,
            );
        }
    }

    fn display_cwd(
        &mut self,
        raw_cwd: &str,
        thread_id: Option<&str>,
        created_at: Option<i64>,
        session_roots: &[RegisteredRoot],
    ) -> String {
        let path = Path::new(raw_cwd);
        if !path.is_absolute() {
            return raw_cwd.to_owned();
        }
        let resolved = self.cached_resolve_cwd(raw_cwd, path);
        let registered_roots = self.active_registered_roots();

        if let Some(display) = best_matching_root(registered_roots, session_roots, &resolved) {
            return display;
        }

        // Only remap unregistered paths into synthetic projectless dirs when at
        // least one Desktop project is registered, so mobile-only users with an
        // empty Desktop catalog don't lose all of their folders.
        if !registered_roots.is_empty() {
            if is_default_projectless_path(raw_cwd) {
                return raw_cwd.to_owned();
            }
            if let Some(home) = self.home_dir() {
                return synthetic_projectless_cwd(&home, created_at, thread_id, raw_cwd);
            }
        }

        if let Some(resolved_str) = resolved.to_str()
            && resolved_str != raw_cwd
        {
            return resolved_str.to_owned();
        }
        raw_cwd.to_owned()
    }

    fn cached_resolve_cwd(&mut self, raw_cwd: &str, path: &Path) -> PathBuf {
        if let Some((cached, at)) = self.resolved_cache.get(raw_cwd)
            && at.elapsed() < RESOLVED_CACHE_TTL
        {
            return cached.clone();
        }
        let resolved = resolve_cwd_path(path);
        if self.resolved_cache.len() >= MAX_RESOLVED_CACHE {
            self.resolved_cache
                .retain(|_, (_, at)| at.elapsed() < RESOLVED_CACHE_TTL);
            if self.resolved_cache.len() >= MAX_RESOLVED_CACHE {
                self.resolved_cache.clear();
            }
        }
        self.resolved_cache
            .insert(raw_cwd.to_owned(), (resolved.clone(), Instant::now()));
        resolved
    }

    fn home_dir(&self) -> Option<PathBuf> {
        let home = if let Some(home) = &self.home_override {
            home.clone()
        } else {
            PathBuf::from(std::env::var_os("HOME").filter(|v| !v.is_empty())?)
        };
        home.is_absolute().then_some(home)
    }

    #[cfg(test)]
    pub(super) fn set_home_for_test(&mut self, home: PathBuf) {
        self.home_override = Some(home);
    }

    #[cfg(test)]
    pub(super) fn expire_in_flight_for_test(&mut self) {
        if let Some(flight) = self.in_flight.as_mut() {
            flight.started_at = Instant::now() - PROJECT_REFRESH_TIMEOUT - Duration::from_secs(1);
        }
    }
}

fn has_candidate_execution_path(params: &Value) -> bool {
    if params["cwd"].as_str().is_some_and(|s| !s.is_empty()) {
        return true;
    }
    if params["runtimeWorkspaceRoots"]
        .as_array()
        .is_some_and(|roots| !roots.is_empty())
    {
        return true;
    }
    params["environments"]
        .as_array()
        .is_some_and(|envs| envs.iter().any(|env| env["environmentId"] == "local"))
}

fn apply_path_cleanup(
    params: &mut Value,
    alias: Option<&RewriteEntry>,
    home: Option<&Path>,
    thread_id: Option<&str>,
) {
    let Some(obj) = params.as_object_mut() else {
        return;
    };
    let matches_alias = |candidate: &str| -> bool {
        alias.is_some_and(|entry| entry.display_cwds.iter().any(|d| d == candidate))
    };
    let is_synthetic = |candidate: &str| -> bool {
        is_confirmed_nonexistent_synthetic(home, candidate, thread_id)
    };

    // 1. Optional top-level `cwd`: remove when echoed or synthetic so backend keeps stored cwd.
    if obj
        .get("cwd")
        .and_then(Value::as_str)
        .is_some_and(|s| matches_alias(s) || is_synthetic(s))
    {
        obj.remove("cwd");
    }

    // 2. Top-level `runtimeWorkspaceRoots`: substitute `real_cwd` on alias match FIRST
    // (even for synthetic aliases!), or drop nonexistent synthetic entries; remove the
    // key instead of leaving an artificial empty replacement array.
    if let Some(roots) = obj
        .get_mut("runtimeWorkspaceRoots")
        .and_then(Value::as_array_mut)
    {
        let had_items = !roots.is_empty();
        rewrite_workspace_roots(roots, alias, home, thread_id);
        if had_items && roots.is_empty() {
            obj.remove("runtimeWorkspaceRoots");
        }
    }

    // 3. `environments[]` (`TurnEnvironmentParams` requires BOTH `environmentId` and `cwd`):
    // only touch `environmentId == "local"` entries, substituting `real_cwd` on alias match
    // and dropping an entire local env entry rather than leaving it without its required `cwd`.
    if let Some(envs) = obj.get_mut("environments").and_then(Value::as_array_mut) {
        let had_items = !envs.is_empty();
        envs.retain_mut(|env| {
            let Some(env_obj) = env.as_object_mut() else {
                return true;
            };
            if env_obj.get("environmentId").and_then(Value::as_str) != Some("local") {
                return true;
            }
            if let Some(env_cwd) = env_obj.get("cwd").and_then(Value::as_str) {
                if matches_alias(env_cwd)
                    && let Some(entry) = alias
                {
                    env_obj.insert("cwd".into(), json!(entry.real_cwd));
                } else if is_synthetic(env_cwd) {
                    // Drop the invalid synthetic local env rather than emitting a schema-invalid object.
                    return false;
                }
            }
            if let Some(roots) = env_obj
                .get_mut("runtimeWorkspaceRoots")
                .and_then(Value::as_array_mut)
            {
                let env_had_roots = !roots.is_empty();
                rewrite_workspace_roots(roots, alias, home, thread_id);
                if env_had_roots && roots.is_empty() {
                    env_obj.remove("runtimeWorkspaceRoots");
                }
            }
            true
        });
        if had_items && envs.is_empty() {
            obj.remove("environments");
        }
    }
}

fn rewrite_workspace_roots(
    roots: &mut Vec<Value>,
    alias: Option<&RewriteEntry>,
    home: Option<&Path>,
    thread_id: Option<&str>,
) {
    roots.retain_mut(|entry| {
        let Some(s) = entry.as_str() else {
            return true;
        };
        if let Some(rewrite) = alias
            && rewrite.display_cwds.iter().any(|d| d == s)
        {
            *entry = json!(rewrite.real_cwd);
            return true;
        }
        if is_confirmed_nonexistent_synthetic(home, s, thread_id) {
            return false;
        }
        true
    });
}

fn parse_project_page(page: &Value) -> Option<(Vec<String>, Option<String>)> {
    let projects = page.get("data")?.as_array()?;
    let next_cursor = match page.get("nextCursor") {
        None | Some(Value::Null) => None,
        Some(Value::String(cursor)) => Some(cursor.clone()),
        Some(_) => return None,
    };
    let mut out = Vec::new();
    for project in projects {
        let obj = project.as_object()?;
        let roots = obj.get("roots")?.as_array()?;
        for root in roots {
            let path = root.as_object()?.get("path")?.as_str()?;
            out.push(path.to_owned());
        }
    }
    Some((out, next_cursor))
}

fn build_roots(raw_roots: Vec<String>) -> Vec<RegisteredRoot> {
    let mut seen = HashSet::new();
    let mut roots = Vec::new();
    for raw in raw_roots {
        let path = Path::new(&raw);
        if raw.is_empty() || !path.is_absolute() {
            continue;
        }
        let canonical = resolve_cwd_path(path);
        let Some(display) = canonical.to_str().map(str::to_owned) else {
            continue;
        };
        if seen.insert(canonical.clone()) {
            roots.push(RegisteredRoot { canonical, display });
        }
    }
    roots
}

/// Find the most specific (longest canonical path) matching root across both
/// Desktop `project/list` roots and session-added folders.
fn best_matching_root(
    registered: &[RegisteredRoot],
    session: &[RegisteredRoot],
    path: &Path,
) -> Option<String> {
    registered
        .iter()
        .chain(session.iter())
        .filter(|root| path == root.canonical || path.starts_with(&root.canonical))
        .max_by(|a, b| {
            a.canonical
                .components()
                .count()
                .cmp(&b.canonical.components().count())
                .then_with(|| {
                    a.canonical
                        .as_os_str()
                        .len()
                        .cmp(&b.canonical.as_os_str().len())
                })
        })
        .map(|root| root.display.clone())
}

fn resolve_cwd_path(path: &Path) -> PathBuf {
    let canonical = canonical_or_lexical(path);
    if let Some(resolved_wt) = resolve_worktree_path(&canonical) {
        return resolved_wt;
    }
    canonical
}

fn canonical_or_lexical(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| normalize_lexical(path))
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(part) => out.push(part),
        }
    }
    out
}

/// Resolve a linked git worktree (or a subdirectory inside one) to the
/// corresponding path inside its main repository checkout, preserving any
/// relative subdirectory suffix. Normal repositories (`.git` directory) and
/// submodules (`.git/modules/...` without `commondir`) return `None`.
fn resolve_worktree_path(path: &Path) -> Option<PathBuf> {
    for dir in path.ancestors() {
        let dot_git = dir.join(".git");
        let Ok(meta) = fs::symlink_metadata(&dot_git) else {
            continue;
        };
        if meta.is_dir() || !meta.is_file() {
            return None;
        }
        let content = read_regular_text(&dot_git)?;
        let raw_gitdir = content
            .lines()
            .find_map(|line| line.strip_prefix("gitdir:"))?
            .trim();
        if raw_gitdir.is_empty() {
            return None;
        }
        let gitdir_path = Path::new(raw_gitdir);
        let gitdir = if gitdir_path.is_absolute() {
            canonical_or_lexical(gitdir_path)
        } else {
            canonical_or_lexical(&dir.join(gitdir_path))
        };

        let main_repo = resolve_main_repo_from_gitdir(&gitdir)?;
        let suffix = path.strip_prefix(dir).ok();
        return Some(match suffix {
            Some(rel) if !rel.as_os_str().is_empty() => main_repo.join(rel),
            _ => main_repo,
        });
    }
    None
}

fn resolve_main_repo_from_gitdir(gitdir: &Path) -> Option<PathBuf> {
    let commondir_file = gitdir.join("commondir");
    if let Some(common_raw) = read_regular_text(&commondir_file) {
        let trimmed = common_raw.trim();
        if !trimmed.is_empty() {
            let common_path = Path::new(trimmed);
            let common_git = if common_path.is_absolute() {
                canonical_or_lexical(common_path)
            } else {
                canonical_or_lexical(&gitdir.join(common_path))
            };
            if common_git.file_name() == Some(OsStr::new(".git"))
                && let Some(main_repo) = common_git.parent()
            {
                return Some(canonical_or_lexical(main_repo));
            }
        }
    }

    if let Some(worktrees_dir) = gitdir.parent()
        && worktrees_dir.file_name() == Some(OsStr::new("worktrees"))
        && let Some(main_dot_git) = worktrees_dir.parent()
        && main_dot_git.file_name() == Some(OsStr::new(".git"))
        && let Some(main_repo) = main_dot_git.parent()
    {
        return Some(canonical_or_lexical(main_repo));
    }

    None
}

fn read_regular_text(path: &Path) -> Option<String> {
    let meta = fs::metadata(path).ok()?;
    if !meta.is_file() || meta.len() > MAX_GIT_FILE_BYTES {
        return None;
    }
    let mut file = fs::File::open(path).ok()?;
    let mut bytes = Vec::new();
    file.by_ref()
        .take(MAX_GIT_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > MAX_GIT_FILE_BYTES {
        return None;
    }
    String::from_utf8(bytes).ok()
}

/// Matches Codex Desktop/iOS's default projectless workspace pattern:
/// `.../Documents/Codex/YYYY-MM-DD/<slug>` or `.../Documents/Codex/YYYY-MM-DD-<slug>`.
pub(super) fn is_default_projectless_path(raw: &str) -> bool {
    default_projectless_slug(raw).is_some()
}

/// Matches both default `.../Documents/Codex/YYYY-MM-DD/<slug>` and custom
/// desktop projectless roots like `/Volumes/Dev/Scratch/Codex/YYYY-MM-DD/<slug>`.
fn is_any_projectless_path(raw: &str) -> bool {
    if is_default_projectless_path(raw) {
        return true;
    }
    let trimmed = raw.trim_end_matches('/');
    let parts: Vec<&str> = trimmed.split('/').filter(|part| !part.is_empty()).collect();
    let Some(pos) = parts.iter().rposition(|&part| part == "Codex") else {
        return false;
    };
    let tail = &parts[pos + 1..];
    match tail {
        [date, slug] => is_valid_iso_date(date.as_bytes()) && is_projectless_slug(slug),
        _ => false,
    }
}

/// Tight stateless matcher for our own generated synthetic projectless paths:
/// `<home>/Documents/Codex/YYYY-MM-DD/cx-<slug>` confirmed absent on disk (`NotFound`).
fn is_confirmed_nonexistent_synthetic(
    home: Option<&Path>,
    raw: &str,
    thread_id: Option<&str>,
) -> bool {
    let Some(home) = home else {
        return false;
    };
    let Some(home_str) = home.to_str() else {
        return false;
    };
    let prefix = format!("{}/Documents/Codex/", home_str.trim_end_matches('/'));
    let Some(rest) = raw.strip_prefix(&prefix) else {
        return false;
    };
    let rest = rest.trim_end_matches('/');
    let Some((date, slug)) = rest.split_once('/') else {
        return false;
    };
    if slug.contains('/')
        || !is_valid_iso_date(date.as_bytes())
        || !slug.starts_with(SYNTHETIC_SLUG_PREFIX)
        || !is_projectless_slug(slug)
    {
        return false;
    }
    // If a threadId is available and sanitizes to a thread-based slug, require a match.
    if let Some(id) = thread_id
        && let Some(expected_slug) = slug_from_thread_id(id)
        && slug != expected_slug
    {
        return false;
    }
    matches!(
        fs::symlink_metadata(raw),
        Err(err) if err.kind() == io::ErrorKind::NotFound
    )
}

fn default_projectless_slug(raw: &str) -> Option<&str> {
    let trimmed = raw.trim_end_matches('/');
    let parts: Vec<&str> = trimmed.split('/').filter(|part| !part.is_empty()).collect();
    let pos = parts
        .windows(2)
        .rposition(|window| window[0] == "Documents" && window[1] == "Codex")?;
    let tail = &parts[pos + 2..];
    match tail {
        [date, slug] => {
            (is_valid_iso_date(date.as_bytes()) && is_projectless_slug(slug)).then_some(*slug)
        }
        [combined] => {
            let bytes = combined.as_bytes();
            if bytes.len() <= 11 || bytes[10] != b'-' || !is_valid_iso_date(&bytes[..10]) {
                return None;
            }
            let slug = combined.get(11..)?;
            is_projectless_slug(slug).then_some(slug)
        }
        _ => None,
    }
}

fn is_valid_iso_date(b: &[u8]) -> bool {
    if b.len() != 10
        || !b[0..4].iter().all(u8::is_ascii_digit)
        || b[4] != b'-'
        || !b[5..7].iter().all(u8::is_ascii_digit)
        || b[7] != b'-'
        || !b[8..10].iter().all(u8::is_ascii_digit)
    {
        return false;
    }
    let year = parse_ascii_u32(&b[0..4]);
    let month = parse_ascii_u32(&b[5..7]);
    let day = parse_ascii_u32(&b[8..10]);
    if !(1..=12).contains(&month) {
        return false;
    }
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap =
                (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400);
            if leap { 29 } else { 28 }
        }
        _ => return false,
    };
    (1..=max_day).contains(&day)
}

fn parse_ascii_u32(bytes: &[u8]) -> u32 {
    bytes
        .iter()
        .fold(0u32, |acc, &b| acc * 10 + u32::from(b - b'0'))
}

fn is_projectless_slug(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_lowercase() || first.is_ascii_digit())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn synthetic_projectless_cwd(
    home: &Path,
    created_at: Option<i64>,
    thread_id: Option<&str>,
    raw_cwd: &str,
) -> String {
    let (year, month, day) = created_at
        .filter(|&ts| ts > 0)
        .map(utc_ymd_from_unix_secs)
        .unwrap_or((1970, 1, 1));
    let slug = sanitize_slug(thread_id, raw_cwd);
    let home_str = home.to_string_lossy();
    let home_trimmed = home_str.trim_end_matches('/');
    format!("{home_trimmed}/Documents/Codex/{year:04}-{month:02}-{day:02}/{slug}")
}

fn slug_from_thread_id(id: &str) -> Option<String> {
    let mut slug = String::new();
    for ch in id.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_lowercase() || lower.is_ascii_digit() || lower == '-' {
            slug.push(lower);
        }
    }
    let trimmed = slug.trim_matches('-');
    (!trimmed.is_empty() && is_projectless_slug(trimmed))
        .then(|| format!("{SYNTHETIC_SLUG_PREFIX}{trimmed}"))
}

fn sanitize_slug(thread_id: Option<&str>, raw_cwd: &str) -> String {
    if let Some(id) = thread_id
        && let Some(slug) = slug_from_thread_id(id)
    {
        return slug;
    }
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in raw_cwd.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{SYNTHETIC_SLUG_PREFIX}{hash:016x}")
}

/// Convert Unix epoch seconds to UTC `(year, month, day)` using Howard Hinnant's
/// civil-from-days algorithm.
fn utc_ymd_from_unix_secs(secs: i64) -> (i64, u32, u32) {
    let z = secs.div_euclid(86_400) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_projectless_path_validates_dates_and_handles_unicode_safely() {
        assert!(is_default_projectless_path(
            "/Users/nico/Documents/Codex/2026-12-20/hey-x20"
        ));
        assert!(is_default_projectless_path(
            "/Users/nico/Documents/Codex/2026-12-20-hey-x20/"
        ));
        assert!(!is_default_projectless_path(
            "/Users/nico/Documents/Codex/123456789éx"
        ));
        assert!(!is_default_projectless_path(
            "/Users/nico/Documents/Codex/2026-12-20-héllo"
        ));
        assert!(!is_default_projectless_path(
            "/Users/nico/Documents/Codex/2026-99-99/slug"
        ));
        assert!(!is_default_projectless_path(
            "/Users/nico/Documents/Codex/2026-02-29/slug"
        ));
        assert!(is_default_projectless_path(
            "/Users/nico/Documents/Codex/2024-02-29/slug"
        ));
        assert!(!is_default_projectless_path(
            "/Users/nico/Documents/Codex/2026-12-20/hey-x20/outputs"
        ));
        assert!(!is_default_projectless_path(
            "/Volumes/Dev/Scratch/Codex/2026-12-20/hey-x20"
        ));
        assert!(is_any_projectless_path(
            "/Volumes/Dev/Scratch/Codex/2026-12-20/hey-x20"
        ));
        assert!(!is_default_projectless_path("/Volumes/Dev/Code/comradex"));
    }

    #[test]
    fn resolves_linked_worktree_preserving_subpath_and_ignores_submodule() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();

        let main_repo = root.join("main-repo");
        let wt_gitdir = main_repo.join(".git/worktrees/wt1");
        fs::create_dir_all(&wt_gitdir).unwrap();
        fs::write(wt_gitdir.join("commondir"), "../..\n").unwrap();

        let worktree = root.join(".worktrees/wt1/main-repo");
        let worktree_sub = worktree.join("packages/foo");
        fs::create_dir_all(&worktree_sub).unwrap();
        fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", wt_gitdir.display()),
        )
        .unwrap();

        assert_eq!(resolve_worktree_path(&worktree), Some(main_repo.clone()));
        assert_eq!(
            resolve_worktree_path(&worktree_sub),
            Some(main_repo.join("packages/foo"))
        );
        assert_eq!(resolve_worktree_path(&main_repo), None);

        let submod_gitdir = main_repo.join(".git/modules/sub");
        fs::create_dir_all(&submod_gitdir).unwrap();
        let submod = main_repo.join("sub");
        fs::create_dir_all(&submod).unwrap();
        fs::write(
            submod.join(".git"),
            format!("gitdir: {}\n", submod_gitdir.display()),
        )
        .unwrap();
        assert_eq!(resolve_worktree_path(&submod), None);
    }

    #[test]
    fn preserves_schema_valid_environments_path_resume_and_reconnect_aliases() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();

        let repo = root.join("Code/comradex");
        let subpkg = repo.join("packages/ui");
        fs::create_dir_all(&subpkg).unwrap();
        let wt_gitdir = repo.join(".git/worktrees/c66d");
        fs::create_dir_all(&wt_gitdir).unwrap();
        fs::write(wt_gitdir.join("commondir"), "../..\n").unwrap();

        let worktree = root.join("Code/.worktrees/codex/c66d/comradex");
        let worktree_subpkg = worktree.join("packages/ui");
        fs::create_dir_all(&worktree_subpkg).unwrap();
        fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", wt_gitdir.display()),
        )
        .unwrap();

        let scratch = root.join("Scratch/Codex/2026-12-18/how-can-i-fix-this-on");
        fs::create_dir_all(&scratch).unwrap();

        let shared = Arc::new(StdMutex::new(SharedCache::default()));
        let mut state = State::with_shared(Arc::clone(&shared));
        state.set_home_for_test(root.clone());
        let RefreshAction::Start { generation } =
            state.prepare_thread_list(json!({"id": 1, "method": "thread/list", "params": {}}))
        else {
            panic!("expected Start");
        };
        let PageOutcome::Done(_) = state.handle_project_page(
            generation,
            Ok(json!({
                "data": [
                    {"id": "p1", "roots": [{"path": &repo}]},
                    {"id": "p2", "roots": [{"path": &subpkg}]}
                ],
                "nextCursor": null
            })),
        ) else {
            panic!("expected Done");
        };

        // Custom projectless scratch path is NOT registered as a session root.
        state.remember_session_start(&json!({"cwd": &scratch}), &json!({"cwd": &scratch}));

        let rollout_wt = root.join("sessions/t-wt.json");
        let mut list_result = json!({
            "data": [
                {"id": "t-wt", "path": &rollout_wt, "cwd": &worktree, "createdAt": 1797724800},
                {"id": "t-wt-sub", "cwd": &worktree_subpkg, "createdAt": 1797724800},
                {"id": "t-scratch", "cwd": &scratch, "createdAt": 1797638400},
                {"id": "t-cloud", "cwd": &scratch, "originator": "comradex-cloud"},
            ]
        });
        state.normalize_thread_list(&json!({}), &mut list_result);
        let data = list_result["data"].as_array().unwrap();
        assert_eq!(data[0]["cwd"], json!(repo.to_string_lossy()));
        assert_eq!(data[1]["cwd"], json!(subpkg.to_string_lossy()));
        let scratch_display = data[2]["cwd"].as_str().unwrap().to_owned();
        assert!(is_confirmed_nonexistent_synthetic(
            Some(&root),
            &scratch_display,
            Some("t-scratch")
        ));

        assert_eq!(data[3]["cwd"], json!(scratch));
        assert_eq!(
            state.parent_display_cwd("t-scratch", &json!(scratch), &json!([scratch_display])),
            Some(json!(scratch_display))
        );
        assert_eq!(
            state.parent_display_cwd("t-scratch", &json!(scratch), &json!(repo)),
            None
        );

        // Simulate stream reconnect sharing SharedCache.
        let mut reconnected = State::with_shared(shared);
        reconnected.set_home_for_test(root.clone());

        // Schema-valid turn/start substitutes real_cwd inside local environments[] (preserving required cwd)
        // and leaves non-local environments untouched.
        let mut turn_params = json!({
            "threadId": "t-wt",
            "cwd": repo.to_string_lossy(),
            "runtimeWorkspaceRoots": [repo.to_string_lossy()],
            "environments": [
                {"environmentId": "local", "cwd": repo.to_string_lossy(), "runtimeWorkspaceRoots": [repo.to_string_lossy()]},
                {"environmentId": "remote-1", "cwd": repo.to_string_lossy()}
            ]
        });
        assert!(matches!(
            reconnected.resolve_incoming_paths("turn/start", &mut turn_params),
            EchoResolution::Ready
        ));
        assert!(turn_params.get("cwd").is_none());
        assert_eq!(
            turn_params["runtimeWorkspaceRoots"],
            json!([worktree.to_string_lossy()])
        );
        assert_eq!(
            turn_params["environments"][0]["cwd"],
            json!(worktree.to_string_lossy())
        );
        assert_eq!(
            turn_params["environments"][0]["runtimeWorkspaceRoots"],
            json!([worktree.to_string_lossy()])
        );
        // Non-local environment untouched.
        assert_eq!(
            turn_params["environments"][1]["cwd"],
            json!(repo.to_string_lossy())
        );

        // Synthetic alias in runtimeWorkspaceRoots substitutes real_cwd FIRST (not emptied to []).
        let mut scratch_turn = json!({
            "threadId": "t-scratch",
            "cwd": &scratch_display,
            "runtimeWorkspaceRoots": [&scratch_display]
        });
        assert!(matches!(
            reconnected.resolve_incoming_paths("turn/start", &mut scratch_turn),
            EchoResolution::Ready
        ));
        assert!(scratch_turn.get("cwd").is_none());
        assert_eq!(
            scratch_turn["runtimeWorkspaceRoots"],
            json!([scratch.to_string_lossy()])
        );

        // Path-based thread/resume with matching rollout path STILL strips echoed display cwd.
        let mut path_resume = json!({
            "threadId": "t-wt",
            "path": &rollout_wt,
            "cwd": repo.to_string_lossy()
        });
        assert!(matches!(
            reconnected.resolve_incoming_paths("thread/resume", &mut path_resume),
            EchoResolution::Ready
        ));
        assert!(path_resume.get("cwd").is_none());

        // Path-based thread/resume for a DIFFERENT rollout path does NOT apply t-wt's alias.
        let mut other_path_resume = json!({
            "threadId": "t-wt",
            "path": root.join("sessions/other.json"),
            "cwd": repo.to_string_lossy()
        });
        assert!(matches!(
            reconnected.resolve_incoming_paths("thread/resume", &mut other_path_resume),
            EchoResolution::Ready
        ));
        assert_eq!(other_path_resume["cwd"], json!(repo.to_string_lossy()));

        // Fresh daemon (empty SharedCache): synthetic path is stripped statelessly and empty
        // runtimeWorkspaceRoots key is removed rather than sent as [].
        let mut fresh_daemon = State::default();
        fresh_daemon.set_home_for_test(root.clone());
        let mut synth_turn = json!({
            "threadId": "t-scratch",
            "cwd": &scratch_display,
            "runtimeWorkspaceRoots": [&scratch_display],
            "environments": [{"environmentId": "local", "cwd": &scratch_display}]
        });
        assert!(matches!(
            fresh_daemon.resolve_incoming_paths("turn/start", &mut synth_turn),
            EchoResolution::Ready
        ));
        assert!(synth_turn.get("cwd").is_none());
        assert!(synth_turn.get("runtimeWorkspaceRoots").is_none());
        assert!(synth_turn.get("environments").is_none());

        // Fresh daemon cache miss on an existing-directory cwd requests authoritative read.
        let mut cold_resume = json!({"threadId": "t-wt", "cwd": repo.to_string_lossy()});
        assert!(matches!(
            fresh_daemon.resolve_incoming_paths("thread/resume", &mut cold_resume),
            EchoResolution::NeedsAuthoritativeRead
        ));
        // Authoritative recovery resolves worktree -> main repo even before project/list runs!
        fresh_daemon.apply_authoritative_recovery(
            "t-wt",
            &worktree.to_string_lossy(),
            Some(&rollout_wt.to_string_lossy()),
            Some(1797724800),
            &mut cold_resume,
        );
        assert!(cold_resume.get("cwd").is_none());
    }

    #[test]
    fn utc_ymd_handles_known_dates() {
        assert_eq!(utc_ymd_from_unix_secs(0), (1970, 1, 1));
        assert_eq!(utc_ymd_from_unix_secs(1_766_188_800), (2025, 12, 20));
        assert_eq!(utc_ymd_from_unix_secs(1_797_724_800), (2026, 12, 20));
    }
}
