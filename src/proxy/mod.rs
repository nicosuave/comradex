mod accepted_retry;
#[cfg(test)]
mod accepted_retry_tests;
#[cfg(test)]
mod account_pin_tests;
mod claude;
#[cfg(test)]
mod compression_tests;
mod context;
mod context_codec;
mod context_store;
#[cfg(test)]
mod context_tests;
#[cfg(test)]
mod context_ws_tests;
mod desktop;
#[cfg(test)]
mod desktop_tests;
mod direct_sessions;
mod headers;
#[cfg(test)]
mod http_continuity_tests;
mod native_control;
#[cfg(test)]
mod native_control_tests;
mod replay_body;
mod reset_credits;
#[allow(dead_code)]
mod sse;
mod usage_activation;
mod usage_management;
#[cfg(test)]
mod usage_management_tests;
#[cfg(test)]
mod websocket_extensions_tests;
#[allow(dead_code)]
mod websocket_protocol;

use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context as TaskContext, Poll},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use futures_util::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use hyper::{
    Method, Request, Response, StatusCode, Uri,
    body::{Body, Frame, Incoming, SizeHint},
    header::{
        ACCEPT, AUTHORIZATION, CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, HOST, LOCATION,
        SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_EXTENSIONS, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION,
        UPGRADE,
    },
    service::service_fn,
};
use hyper_rustls::HttpsConnector as RustlsHttpsConnector;
use hyper_tls::HttpsConnector as NativeHttpsConnector;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
};
use tokio::{
    net::TcpListener,
    sync::{Mutex as AsyncMutex, Notify, Semaphore, mpsc, oneshot, watch},
    task::{AbortHandle, JoinSet},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, protocol::Role},
};
use tracing::{error, info, warn};

use crate::{
    auth::{self, Credentials},
    config::{Config, ListenerConfig, PoolConfig, ResponsesWebsocketMode},
    routing::{
        AffinityStore, Router, SLOW_CREDENTIAL_RESOLVE_THRESHOLD, Selection, SelectionStaleReason,
        live::{self, LiveCallStore},
        metadata,
    },
    state::Stats,
    transport::{codex_http_connector, codex_websocket_connector},
    usage,
};
use accepted_retry::{BufferedEvent, LifecycleBuffer};
use replay_body::{ProxyBody, ReplayBody, bytes_body, empty_body, incoming_body, json_body};
use sse::{ProtocolEvent, SseDecoder, responses_json_events};
use websocket_protocol::{
    DownstreamEndAction, FailureClassification, FailureKind, ProtocolLimits, ProtocolState,
    ReplayContext, ReplayMode, ReplayTarget, Settlement, TerminalKind, TurnEndDisposition, TurnId,
    UpstreamEnd, analyze_response_create, classify_http_json_body, classify_terminal_event,
    fresh_replay_without_previous_response, terminal_permits_affinity,
};

const FILE_CREATE_RESPONSE_LIMIT: usize = 1024 * 1024;
const RESPONSES_JSON_RESPONSE_LIMIT: usize = 16 * 1024 * 1024;
const BRIDGE_WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(120);
const BRIDGE_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_UPSTREAM_UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const HTTP_UPSTREAM_HEADERS_TIMEOUT: Duration = Duration::from_secs(30);
const DOWNSTREAM_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(15);
const HTTP_RESPONSE_BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
const UNKNOWN_CONTENT_SNIFF_BYTES: usize = 4 * 1024;
const SSE_DECODE_SLICE_BYTES: usize = 64 * 1024;
const MAX_QUEUED_DIRECT_CREATES: usize = 64;
pub(super) const RESPONSES_MISSING_CREATED_TIMEOUT: Duration = Duration::from_secs(240);
pub(super) const RESPONSES_UPSTREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
const RESPONSES_DIRECT_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Longest wait a client is told to sleep through. Past this, a visible failure beats a turn
/// that silently sits for hours.
const NO_ELIGIBLE_RETRY_LIMIT: Duration = Duration::from_secs(600);
const HTTP_BRIDGE_MAX_MATERIALIZED_ITEMS: usize = 4_096;
// Do not make clients wait for their own created watchdog while the upstream
// spends a long time before its first output. A delayed rejection simply loses
// eligibility for transparent retry once this metadata has been released.
const LIFECYCLE_FLUSH_DELAY: Duration = Duration::from_secs(1);
const USAGE_FETCH_TIMEOUT: Duration = Duration::from_secs(8);
const USAGE_FETCH_ACCOUNT_TIMEOUT: Duration = Duration::from_secs(40);
const MAX_USAGE_RESPONSE_BYTES: usize = 1024 * 1024;
const USAGE_FETCH_CONCURRENCY: usize = 4;

fn is_direct_hard_continuity(kind: metadata::AffinityKind) -> bool {
    matches!(
        kind,
        metadata::AffinityKind::TurnState
            | metadata::AffinityKind::PreviousResponse
            | metadata::AffinityKind::File
    )
}

async fn soft_affinity_key(
    store: &AffinityStore,
    keys: &[(metadata::AffinityKind, crate::routing::ThreadKey)],
) -> Option<crate::routing::ThreadKey> {
    let mut candidates: Vec<_> = keys
        .iter()
        .filter_map(|(kind, key)| {
            kind.soft_routing_priority().map(|priority| {
                let key = if *kind == metadata::AffinityKind::ParentThread {
                    // Router selection itself prebinds fresh keys, before the
                    // response success gate. Parent placement must not do so.
                    key.clone().lookup_only()
                } else {
                    key.clone()
                };
                (priority, key)
            })
        })
        .collect();
    candidates.sort_by_key(|(priority, _)| *priority);
    for (_, key) in &candidates {
        if store.get(key).await.is_some() {
            return Some((*key).clone());
        }
    }
    candidates.first().map(|(_, key)| (*key).clone())
}

impl App {
    async fn codex_session_route(
        &self,
        listener: &ListenerConfig,
        values: &[metadata::AffinityValue],
        context_session: Option<&str>,
        soft_key: Option<&crate::routing::ThreadKey>,
    ) -> Result<crate::routing::sessions::SessionRoute> {
        let mut ids: Vec<_> = values
            .iter()
            .filter_map(|value| {
                use metadata::AffinityKind::*;
                let priority = match value.kind {
                    ThreadHeader | BodyThread | TurnMetadata => 0,
                    Session => 1,
                    PromptCache => 2,
                    _ => return None,
                };
                Some((priority, value.value.clone()))
            })
            .collect();
        if let Some(id) = context_session {
            ids.push((1, id.to_owned()));
        }
        ids.sort_by_key(|(priority, _)| *priority);
        let ids: Vec<_> = ids.into_iter().map(|(_, id)| id).collect();
        let mut route = self
            .router
            .affinity
            .session_route("codex", &listener.pool, &ids)
            .await?;
        if route.overridden()
            && route.previous.is_none()
            && let Some(key) = soft_key
            && let Some(binding) = self.router.affinity.get(key).await
        {
            route
                .remember_previous(&self.router.affinity, binding.account_id)
                .await?;
        }
        Ok(route)
    }
}

fn affinity_bind_key(
    kind: metadata::AffinityKind,
    key: &crate::routing::ThreadKey,
    hard_owner: bool,
) -> Option<crate::routing::ThreadKey> {
    kind.is_bind_target().then(|| {
        if hard_owner && kind.is_shared_cohort() {
            key.clone().preserve_existing()
        } else {
            key.clone()
        }
    })
}

/// Emit the `selected vs wired + epoch` line used for post-hoc stale-dispatch detection.
/// Called on every revalidation failure. Slow resolves are observability-only (see
/// `log_slow_resolve`) and never force a re-select.
fn log_stale_selection(
    context: &'static str,
    selection: &Selection,
    reason: SelectionStaleReason,
    resolve_elapsed: Duration,
    wired: Option<&str>,
) {
    warn!(
        context,
        selected = selection.account_id,
        selected_epoch = selection.account_generation,
        selection_seq = selection.seq,
        bound = selection.bound,
        reason = reason.to_string(),
        resolve_elapsed_ms = resolve_elapsed.as_millis() as u64,
        wired = wired.unwrap_or("none"),
        "selected vs wired mismatch: aborting stale wire"
    );
}

fn log_slow_resolve(context: &'static str, selection: &Selection, resolve_elapsed: Duration) {
    warn!(
        context,
        selected = selection.account_id,
        selected_epoch = selection.account_generation,
        selection_seq = selection.seq,
        bound = selection.bound,
        resolve_elapsed_ms = resolve_elapsed.as_millis() as u64,
        slow_threshold_ms = SLOW_CREDENTIAL_RESOLVE_THRESHOLD.as_millis() as u64,
        "selected vs wired: credential resolve exceeded dispatch gap budget"
    );
}

type HttpClient = Client<NativeHttpsConnector<HttpConnector>, ProxyBody>;
type UpgradeHttpClient = Client<RustlsHttpsConnector<HttpConnector>, ProxyBody>;
type UpgradedWebSocket = WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>;

struct WebSocketFrameRoute {
    account_id: String,
    /// Epoch + seq stamped at selection time; re-checked after every await before wire.
    account_generation: u64,
    selection_seq: u64,
    selection_bound: bool,
    hard_owner: bool,
    non_previous_hard_owner: bool,
    soft_keys: Vec<crate::routing::ThreadKey>,
    session_route: crate::routing::sessions::SessionRoute,
}

struct DirectTurn {
    inference: Option<crate::routing::router::InferenceTurn>,
    route: WebSocketFrameRoute,
    request: Message,
    value: serde_json::Value,
    routing_value: serde_json::Value,
    lifecycle: LifecycleBuffer,
    lifecycle_deadline: Option<tokio::time::Instant>,
}

struct DirectUpstream {
    socket: UpgradedWebSocket,
    credentials: Credentials,
}

#[derive(Clone, Copy)]
enum ServingLane {
    Http,
    Bridge,
}

struct HttpReplayContext {
    previous_response_id: Option<String>,
    lane: ServingLane,
    bridge_dispatch: Option<Arc<StdMutex<BridgeDispatchState>>>,
}

#[derive(Default)]
struct BridgeDispatchState {
    attempts: usize,
    cross_account_safe: bool,
    excluded_account: Option<String>,
}

#[derive(Clone, Copy, Default)]
struct UploadProgress {
    sequence: u64,
    complete: bool,
}

struct ProgressBody {
    inner: ProxyBody,
    progress: watch::Sender<UploadProgress>,
}

impl Body for ProgressBody {
    type Data = bytes::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let frame = Pin::new(&mut self.inner).poll_frame(cx);
        match &frame {
            Poll::Ready(Some(Ok(_))) => {
                let complete = self.inner.is_end_stream();
                self.progress.send_modify(|progress| {
                    progress.sequence = progress.sequence.saturating_add(1);
                    progress.complete = complete;
                });
            }
            Poll::Ready(None) => self.progress.send_modify(|progress| {
                progress.complete = true;
            }),
            Poll::Pending | Poll::Ready(Some(Err(_))) => {}
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

fn progress_body(body: ProxyBody) -> (ProxyBody, watch::Receiver<UploadProgress>) {
    let initial = UploadProgress {
        complete: body.is_end_stream(),
        ..UploadProgress::default()
    };
    let (progress, receiver) = watch::channel(initial);
    (
        BodyExt::boxed(ProgressBody {
            inner: body,
            progress,
        }),
        receiver,
    )
}

async fn await_upstream_headers<T, F>(
    request: F,
    mut progress: watch::Receiver<UploadProgress>,
    upload_idle: Duration,
    headers_timeout: Duration,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    tokio::pin!(request);
    let initial_progress = *progress.borrow();
    let mut upload_complete = initial_progress.complete;
    let mut upload_started = initial_progress.sequence != 0;
    let mut progress_open = true;
    let initial_timeout = if upload_complete {
        headers_timeout
    } else {
        upload_idle
    };
    let idle = tokio::time::sleep(initial_timeout);
    tokio::pin!(idle);
    loop {
        tokio::select! {
            result = &mut request => return result,
            changed = progress.changed(), if progress_open && !upload_complete => {
                if changed.is_err() {
                    progress_open = false;
                    continue;
                }
                let current = *progress.borrow_and_update();
                upload_complete = current.complete;
                upload_started = current.sequence != 0;
                let timeout = if upload_complete { headers_timeout } else { upload_idle };
                idle.as_mut().reset(tokio::time::Instant::now() + timeout);
            }
            _ = &mut idle => {
                if upload_complete {
                    anyhow::bail!("upstream response headers timed out after request upload")
                }
                if upload_started {
                    anyhow::bail!("upstream request upload idle timeout")
                }
                anyhow::bail!("upstream connection or request upload timed out before body progress")
            }
        }
    }
}

async fn next_body_frame_with_idle<B>(
    body: &mut B,
    idle: Duration,
    context: &'static str,
) -> Result<Option<Result<Frame<B::Data>, B::Error>>>
where
    B: Body + Unpin,
{
    tokio::time::timeout(idle, body.frame())
        .await
        .with_context(|| context)
}

/// NOTE (fix1): [`HttpBridgeContinuation`] intentionally carries no account identity. Each
/// bridge turn re-enters `handle_http_replay_with_routing_anchor`, which performs a fresh
/// stamped selection plus post-await revalidation; the wired account for observation comes from
/// the [`SelectedAccount`] response extension instead. Storing an account here would recreate
/// the select-then-send-stale race this fix removes.
#[derive(Debug, Clone)]
struct HttpBridgeContinuation {
    response_id: String,
    input: HttpBridgeInput,
    output: Vec<serde_json::Value>,
    _output_memory: Vec<Arc<crate::memory::Reservation>>,
}

#[derive(Debug, Clone)]
struct HttpBridgeInput(Arc<HttpBridgeInputData>);

#[derive(Debug)]
struct HttpBridgeInputData {
    values: Vec<serde_json::Value>,
    memory: Option<crate::memory::Reservation>,
}

struct HttpBridgeRetryFrame {
    value: serde_json::Value,
    _memory: crate::memory::Reservation,
}

impl HttpBridgeInput {
    fn measured(values: Vec<serde_json::Value>, memory: crate::memory::Reservation) -> Self {
        Self(Arc::new(HttpBridgeInputData {
            values,
            memory: memory.is_tracked().then_some(memory),
        }))
    }

    fn retain(&self) {
        if let Some(memory) = &self.0.memory {
            memory.retain_as_continuation();
        }
    }

    fn into_values(self) -> Vec<serde_json::Value> {
        match Arc::try_unwrap(self.0) {
            Ok(data) => data.values,
            Err(data) => data.values.clone(),
        }
    }
}

#[cfg(test)]
impl From<Vec<serde_json::Value>> for HttpBridgeInput {
    fn from(values: Vec<serde_json::Value>) -> Self {
        Self(Arc::new(HttpBridgeInputData {
            values,
            memory: None,
        }))
    }
}

fn has_suffix_prefix_overlap<T: PartialEq>(prefix: &[T], incoming: &[T]) -> bool {
    if prefix.is_empty() || incoming.is_empty() {
        return false;
    }

    // KMP keeps the overlap check linear even when histories contain long runs of
    // identical, deeply nested values.
    let mut failure = vec![0; incoming.len()];
    for index in 1..incoming.len() {
        let mut matched = failure[index - 1];
        while matched > 0 && incoming[index] != incoming[matched] {
            matched = failure[matched - 1];
        }
        if incoming[index] == incoming[matched] {
            matched += 1;
        }
        failure[index] = matched;
    }

    let mut matched = 0;
    for item in prefix {
        if matched == incoming.len() {
            matched = failure[matched - 1];
        }
        while matched > 0 && item != &incoming[matched] {
            matched = failure[matched - 1];
        }
        if item == &incoming[matched] {
            matched += 1;
        }
    }
    matched > 0
}

fn materialize_http_bridge_continuation(
    cached: HttpBridgeContinuation,
    incoming: Vec<serde_json::Value>,
) -> std::result::Result<Vec<serde_json::Value>, &'static str> {
    let mut prefix = cached.input.into_values();
    prefix.extend(cached.output);
    if prefix.len() > HTTP_BRIDGE_MAX_MATERIALIZED_ITEMS
        || incoming.len() > HTTP_BRIDGE_MAX_MATERIALIZED_ITEMS
    {
        return Err("materialized response.create input exceeds the bridge safety limit");
    }

    let materialized = if incoming.starts_with(&prefix) {
        // Some clients resend their complete local history while retaining the anchor.
        // In that case the cached prefix is already present and must not be duplicated.
        incoming
    } else {
        let shared_prefix = prefix
            .iter()
            .zip(&incoming)
            .take_while(|(left, right)| left == right)
            .count();
        let boundary_overlap = has_suffix_prefix_overlap(&prefix, &incoming);
        if shared_prefix != 0 || boundary_overlap {
            // A partial match can equally represent a truncated resend or a genuinely new,
            // identical item. Guessing either way risks duplicating or dropping conversation
            // history, so require the caller to send an unambiguous full resend or delta.
            return Err("incremental response.create input partially overlaps cached history");
        }
        let item_count = prefix
            .len()
            .checked_add(incoming.len())
            .ok_or("materialized response.create input exceeds the bridge safety limit")?;
        if item_count > HTTP_BRIDGE_MAX_MATERIALIZED_ITEMS {
            return Err("materialized response.create input exceeds the bridge safety limit");
        }
        prefix.extend(incoming);
        prefix
    };

    if materialized.len() > HTTP_BRIDGE_MAX_MATERIALIZED_ITEMS {
        return Err("materialized response.create input exceeds the bridge safety limit");
    }
    Ok(materialized)
}

#[derive(Clone, Default)]
struct CapacityObservation(Arc<AtomicBool>);

struct HttpBridgeCapture {
    quota_owner: auth::QuotaOwner,
    capacity_observation: CapacityObservation,
    input: HttpBridgeInput,
    response_id: Option<String>,
    output: Vec<serde_json::Value>,
    output_memory: Vec<Arc<crate::memory::Reservation>>,
    delivered_event: bool,
    response_created: bool,
    progress_events: u64,
    delivery_failed: bool,
    lifecycle: LifecycleBuffer,
    retry: Option<HttpBridgeRetry>,
    lifecycle_deadline: Option<tokio::time::Instant>,
}

#[derive(Debug)]
struct HttpBridgeRetry {
    account: String,
    events: Vec<BufferedEvent>,
    accepted_work: bool,
}

#[derive(Clone, Copy, Default)]
struct HttpBridgeRetryPolicy {
    allowed: bool,
    accepted_work: bool,
}

#[derive(Debug)]
struct HttpBridgePumpFailure {
    error: anyhow::Error,
    delivered_event: bool,
    liveness: Option<HttpBridgeLivenessFailure>,
    delivery_failed: bool,
    accepted_work: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HttpBridgeLivenessFailure {
    MissingResponseCreated,
    UpstreamIdle,
}

impl HttpBridgeLivenessFailure {
    fn code(self) -> &'static str {
        match self {
            Self::MissingResponseCreated => "missing_response_created_timeout",
            Self::UpstreamIdle => "upstream_idle_timeout",
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::MissingResponseCreated => "upstream did not create the response before timeout",
            Self::UpstreamIdle => "upstream response stream became idle before completion",
        }
    }
}

impl HttpBridgeCapture {
    fn observe(&mut self, event: &serde_json::Value) {
        let event_type = event.get("type").and_then(serde_json::Value::as_str);
        if event_type == Some("response.created") {
            self.response_created = true;
        }
        if self.response_created && event_type.is_some() {
            self.progress_events = self.progress_events.saturating_add(1);
        }
        if let Some(response_id) = event
            .get("response")
            .and_then(|response| response.get("id"))
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
        {
            self.response_id = Some(response_id.to_owned());
        }
        if event.get("type").and_then(serde_json::Value::as_str)
            == Some("response.output_item.done")
            && let Some(item) = event.get("item")
        {
            let (item, memory) = crate::memory::measure(false, || item.clone());
            self.output.push(item);
            if memory.is_tracked() {
                self.output_memory.push(Arc::new(memory));
            }
        }
    }
}

struct DirectAccountLease {
    router: Arc<Router>,
    account: Option<String>,
    account_generation: Option<u64>,
    selection_seq: Option<u64>,
}

struct TrackedTask {
    abort: AbortHandle,
    done: oneshot::Receiver<()>,
}

impl TrackedTask {
    async fn cancel(mut self) {
        self.abort.abort();
        let _ = (&mut self.done).await;
    }

    async fn wait_timeout(mut self, timeout: Duration) {
        if tokio::time::timeout(timeout, &mut self.done).await.is_err() {
            self.abort.abort();
            let _ = (&mut self.done).await;
        }
    }
}

async fn wait_for_optional_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending::<()>().await,
    }
}

fn earliest_turn_deadline(
    deadlines: &HashMap<TurnId, tokio::time::Instant>,
) -> Option<(TurnId, tokio::time::Instant)> {
    deadlines
        .iter()
        .min_by_key(|(_, deadline)| **deadline)
        .map(|(turn_id, deadline)| (*turn_id, *deadline))
}

fn refresh_turn_deadlines<'a>(
    deadlines: &mut HashMap<TurnId, tokio::time::Instant>,
    turn_ids: impl IntoIterator<Item = &'a TurnId>,
    timeout: Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    for turn_id in turn_ids {
        if let Some(current) = deadlines.get_mut(turn_id) {
            *current = deadline;
        }
    }
}

impl Drop for TrackedTask {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

#[derive(Clone)]
struct SelectedAccount {
    account: String,
    generation: u64,
    seq: u64,
}

struct OpenUpgradeGuard(Arc<Stats>);

impl Drop for OpenUpgradeGuard {
    fn drop(&mut self) {
        self.0.open_upgrades.fetch_sub(1, Ordering::Relaxed);
    }
}

struct InflightGuard<'a>(&'a AtomicUsize);

impl<'a> InflightGuard<'a> {
    fn new(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct BridgeSessionActivity {
    active_turns: AtomicUsize,
    last_activity: StdMutex<Instant>,
}

impl BridgeSessionActivity {
    fn new() -> Self {
        Self {
            active_turns: AtomicUsize::new(0),
            last_activity: StdMutex::new(Instant::now()),
        }
    }

    fn touch(&self) {
        *self.last_activity.lock().expect("bridge activity") = Instant::now();
    }

    fn last_activity(&self) -> Instant {
        *self.last_activity.lock().expect("bridge activity")
    }

    fn is_idle(&self) -> bool {
        self.active_turns.load(Ordering::Acquire) == 0
    }
}

struct BridgeSessionEntry {
    activity: Arc<BridgeSessionActivity>,
    evict: Option<oneshot::Sender<()>>,
    closing: bool,
}

struct BridgeSessionAdmission {
    id: u64,
    activity: Arc<BridgeSessionActivity>,
    evicted: oneshot::Receiver<()>,
}

struct BridgeTurnGuard {
    activity: Arc<BridgeSessionActivity>,
    changed: Arc<Notify>,
}

impl BridgeTurnGuard {
    fn new(activity: Arc<BridgeSessionActivity>, changed: Arc<Notify>) -> Self {
        activity.active_turns.fetch_add(1, Ordering::AcqRel);
        activity.touch();
        Self { activity, changed }
    }
}

impl Drop for BridgeTurnGuard {
    fn drop(&mut self) {
        self.activity.active_turns.fetch_sub(1, Ordering::AcqRel);
        self.activity.touch();
        self.changed.notify_waiters();
    }
}

#[derive(Clone)]
struct BridgeSender {
    sender: mpsc::Sender<(u64, Message)>,
    generation: u64,
}

impl BridgeSender {
    async fn send(&self, message: Message) -> bool {
        self.sender.send((self.generation, message)).await.is_ok()
    }
}

impl DirectAccountLease {
    fn new(router: Arc<Router>, account: String) -> Self {
        Self {
            router,
            account: Some(account),
            account_generation: None,
            selection_seq: None,
        }
    }

    /// Lease stamped with the validated [`Selection`] that is about to be wired, so
    /// `selected vs wired` log correlation carries epoch + seq end to end.
    fn new_for_selection(router: Arc<Router>, selection: &Selection) -> Self {
        Self {
            router,
            account: Some(selection.account_id.clone()),
            account_generation: Some(selection.account_generation),
            selection_seq: Some(selection.seq),
        }
    }

    async fn replace(&mut self, account: String) {
        if let Some(previous) = self.account.replace(account) {
            self.router.end(&previous).await;
        }
        self.account_generation = None;
        self.selection_seq = None;
    }

    /// Same-account-set semantics as [`Self::replace`], but keeps the stamped route
    /// generation + seq so `selected vs wired` correlation survives account switches on a
    /// long-lived direct socket.
    async fn replace_with_route(&mut self, route: &WebSocketFrameRoute) {
        if let Some(previous) = self.account.replace(route.account_id.clone()) {
            self.router.end(&previous).await;
        }
        self.account_generation = Some(route.account_generation);
        self.selection_seq = Some(route.selection_seq);
    }

    fn disarm(&mut self) {
        self.account = None;
        self.account_generation = None;
        self.selection_seq = None;
    }
}

impl Drop for DirectAccountLease {
    fn drop(&mut self) {
        let Some(account) = self.account.take() else {
            return;
        };
        // Read the dispatch stamp for `selected vs wired` drop correlation.
        tracing::debug!(
            wired = account,
            wired_epoch = self.account_generation.unwrap_or(u64::MAX),
            selection_seq = self.selection_seq.unwrap_or(0),
            "releasing account lease for stamped selection"
        );
        let router = self.router.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move { router.end(&account).await });
        }
    }
}

pub struct App {
    claude: claude::Claude,
    config: Arc<Config>,
    router: Arc<Router>,
    client: HttpClient,
    upgrade_client: UpgradeHttpClient,
    stats: Arc<Stats>,
    http_slots: Arc<Semaphore>,
    bridge_turn_slots: Arc<Semaphore>,
    upgrade_slots: Arc<Semaphore>,
    direct_sessions: Arc<direct_sessions::DirectSessions>,
    bridge_sessions: AsyncMutex<HashMap<u64, BridgeSessionEntry>>,
    bridge_sessions_changed: Arc<Notify>,
    next_bridge_session_id: AtomicU64,
    live_calls: LiveCallStore,
    auth: auth::Resolver,
    usage_url: Uri,
    reset_credits: reset_credits::ResetCredits,
    usage_locks: HashMap<String, AsyncMutex<Option<reset_credits::ResetAttempt>>>,
    usage_activation: AsyncMutex<Result<crate::usage_activation::UsageActivationLedger>>,
    file_owners: Arc<AffinityStore>,
    context_store: context_store::ContextStore,
    context_codec: context_codec::ContextCodec,
    tasks: AsyncMutex<JoinSet<()>>,
    shutting_down: AtomicBool,
    service_nonce: Option<String>,
}

impl App {
    pub fn new(config: Arc<Config>, router: Arc<Router>, stats: Arc<Stats>) -> Result<Arc<Self>> {
        config.validate()?;
        Self::build(config, router, stats)
    }

    /// Tests use loopback HTTP upstreams to exercise proxy behavior. Keep that capability outside
    /// the production constructor so manually assembled runtime configs cannot bypass validation.
    #[cfg(test)]
    fn new_unvalidated(
        config: Arc<Config>,
        router: Arc<Router>,
        stats: Arc<Stats>,
    ) -> Result<Arc<Self>> {
        Self::build(config, router, stats)
    }

    fn build(config: Arc<Config>, router: Arc<Router>, stats: Arc<Stats>) -> Result<Arc<Self>> {
        let https = codex_http_connector()?;
        let upgrade_https = codex_websocket_connector()?;
        let client = Client::builder(TokioExecutor::new()).build(https);
        let upgrade_client = Client::builder(TokioExecutor::new()).build(upgrade_https);
        let state_dir = config.proxy.state_dir.clone().unwrap_or_else(|| ".".into());
        let file_owners = Arc::new(AffinityStore::load(
            state_dir.join("file-owners.json"),
            &config.proxy.affinity_key,
            Duration::from_secs(config.proxy.affinity_idle_days * 86_400),
        )?);
        let mut auth = auth::Resolver::new(&config);
        auth.health = router.auth_health.clone();
        Ok(Arc::new(Self {
            claude: claude::Claude::new(&config)?,
            reset_credits: reset_credits::ResetCredits::default(),
            http_slots: Arc::new(Semaphore::new(config.proxy.max_inflight)),
            bridge_turn_slots: Arc::new(Semaphore::new(config.proxy.max_inflight)),
            upgrade_slots: Arc::new(Semaphore::new(config.proxy.max_upgrades)),
            direct_sessions: Arc::new(direct_sessions::DirectSessions::default()),
            bridge_sessions: AsyncMutex::new(HashMap::new()),
            bridge_sessions_changed: Arc::new(Notify::new()),
            next_bridge_session_id: AtomicU64::new(1),
            live_calls: LiveCallStore::load(
                &format!(
                    "{}:{}",
                    config.proxy.installation_secret, config.proxy.affinity_key
                ),
                10_000,
                Duration::from_secs(2 * 60 * 60),
                config
                    .proxy
                    .state_dir
                    .clone()
                    .unwrap_or_else(|| ".".into())
                    .join("live-calls.json"),
            ),
            auth,
            usage_url: usage::USAGE_URL.parse().expect("static usage URL is valid"),
            usage_locks: config
                .accounts
                .keys()
                .map(|name| (name.clone(), AsyncMutex::new(None)))
                .collect(),
            usage_activation: AsyncMutex::new(
                crate::usage_activation::UsageActivationLedger::open(
                    state_dir.join("usage-activation.json"),
                ),
            ),
            file_owners,
            context_store: context_store::ContextStore::open(
                &state_dir.join("context.sqlite3"),
                &config.proxy.affinity_key,
            )?,
            context_codec: context_codec::ContextCodec::new(&config.proxy.affinity_key),
            config,
            router,
            client,
            upgrade_client,
            stats,
            tasks: AsyncMutex::new(JoinSet::new()),
            shutting_down: AtomicBool::new(false),
            service_nonce: std::env::var("COMRADEX_SERVICE_NONCE").ok(),
        }))
    }

    /// Sweep every configured managed account by stable ID. Accounts are intentionally handled
    /// one at a time so the configured 512-account bound also bounds refresh concurrency, and an
    /// unreadable or rejected credential cannot abort the rest of the pass.
    pub async fn refresh_managed_accounts_at(&self, now: u64) {
        self.stats
            .refresh_scheduler_ticks
            .fetch_add(1, Ordering::Relaxed);
        self.stats
            .refresh_last_sweep_unix
            .store(now, Ordering::Relaxed);
        let _inflight = InflightGuard::new(&self.stats.refresh_inflight);
        let results = self
            .auth
            .proactive_refresh_managed_at(&self.config.accounts, now)
            .await;
        self.stats
            .refresh_accounts_checked
            .fetch_add(results.len() as u64, Ordering::Relaxed);
        for (account_id, result) in results {
            match result {
                Ok(auth::ProactiveRefresh::Fresh) => {}
                Ok(auth::ProactiveRefresh::Refreshed) => {
                    self.stats.refresh_successes.fetch_add(1, Ordering::Relaxed);
                    self.stats
                        .refresh_last_success_unix
                        .store(now, Ordering::Relaxed);

                    info!(account = account_id, "managed credential refreshed");
                }
                Err(error) => {
                    self.stats.refresh_failures.fetch_add(1, Ordering::Relaxed);
                    if auth::is_reauth_required(&error) {
                        self.stats
                            .refresh_reauth_required
                            .fetch_add(1, Ordering::Relaxed);

                        warn!(
                            account = account_id,
                            "managed credential requires device login"
                        );
                    } else {
                        warn!(account = account_id, %error, "proactive credential refresh failed");
                    }
                }
            }
        }
        self.refresh_claude_credentials_at(now).await;
    }

    pub async fn run_usage_refresh(&self, requested: Arc<Notify>) {
        let mut retry_delay = Duration::from_secs(5);
        let mut forced = false;
        loop {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let succeeded = self.refresh_managed_usage_at(now).await
                & self.refresh_claude_usage_at(now, forced).await;
            // A daemon can start before DNS/network service is ready. Failed checks
            // must recover independently of inference traffic or the normal poll.
            let delay = if succeeded {
                retry_delay = Duration::from_secs(5);
                Duration::from_secs(usage::REFRESH_INTERVAL_SECONDS)
            } else {
                let delay = retry_delay;
                retry_delay = (retry_delay * 2).min(Duration::from_secs(60));
                delay
            };
            forced = tokio::select! {
                _ = tokio::time::sleep(delay) => false,
                _ = requested.notified() => true,
            };
        }
    }

    /// Fetch authoritative quota windows independently of inference traffic. A bounded amount of
    /// parallelism prevents one slow identity from delaying every other account while avoiding an
    /// unbounded burst for large configurations.
    /// Returns false if any usage fetch failed, so the scheduler can retry sooner.
    pub async fn refresh_managed_usage_at(&self, now: u64) -> bool {
        let accounts = self
            .config
            .accounts
            .iter()
            .filter(|(_, account)| {
                matches!(account, crate::config::AccountConfig::CodexHome { .. })
            })
            .map(|(account_id, account)| (account_id.clone(), account.clone()))
            .collect::<Vec<_>>();
        self.stats
            .usage_fetch_accounts_checked
            .fetch_add(accounts.len() as u64, Ordering::Relaxed);

        let mut results = futures_util::stream::iter(accounts)
            .map(|(account_id, account)| async move {
                let result = tokio::time::timeout(
                    USAGE_FETCH_ACCOUNT_TIMEOUT,
                    self.fetch_managed_usage_account(&account_id, &account, now),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(anyhow::anyhow!(
                        "usage fetch timed out after {} ms",
                        USAGE_FETCH_ACCOUNT_TIMEOUT.as_millis()
                    ))
                });
                (account_id, result)
            })
            .buffer_unordered(USAGE_FETCH_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;

        // Usage fetches remain concurrent; activation requests are sent one at a time.
        results.sort_by(|left, right| left.0.cmp(&right.0));
        let mut succeeded = true;
        for (account_id, result) in results {
            match result {
                Ok((snapshot, credentials)) => {
                    self.stats
                        .usage_fetch_successes
                        .fetch_add(1, Ordering::Relaxed);
                    self.stats
                        .usage_fetch_last_success_unix
                        .store(now, Ordering::Relaxed);
                    if self.config.proxy.auto_activate_weekly_usage
                        && let Err(error) = self
                            .activate_weekly_usage(&account_id, &snapshot, &credentials)
                            .await
                    {
                        warn!(account = account_id, %error, "weekly usage activation failed");
                    }
                    if !self.config.proxy.auto_activate_weekly_usage {
                        self.log_weekly_activation(
                            &account_id,
                            Some(&snapshot),
                            "skipped",
                            "activation_disabled",
                            None,
                        );
                    }
                    if self.config.proxy.auto_redeem_resets {
                        self.auto_redeem_reset(&account_id, &snapshot).await;
                    }
                }
                Err(error) => {
                    succeeded = false;
                    self.log_weekly_activation(&account_id, None, "failed", "usage_fetch", None);
                    self.stats
                        .usage_fetch_failures
                        .fetch_add(1, Ordering::Relaxed);
                    warn!(account = account_id, error = %format!("{error:#}"), "managed account usage fetch failed");
                }
            }
        }
        succeeded
    }

    async fn fetch_managed_usage_account(
        &self,
        account_id: &str,
        account: &crate::config::AccountConfig,
        now: u64,
    ) -> Result<(usage::UsageSnapshot, Credentials)> {
        // Serialize reads and redemption for this account, so an older poll cannot
        // overwrite the authoritative snapshot obtained after a reset.
        let _guard = self
            .usage_locks
            .get(account_id)
            .context("unknown account")?
            .lock()
            .await;
        self.fetch_managed_usage_account_locked(account_id, account, now)
            .await
    }

    async fn fetch_managed_usage_account_locked(
        &self,
        account_id: &str,
        account: &crate::config::AccountConfig,
        now: u64,
    ) -> Result<(usage::UsageSnapshot, Credentials)> {
        let inbound = hyper::HeaderMap::new();
        let mut credentials = self.auth.resolve(account, &inbound).await?;
        let (mut status, mut bytes) = self.fetch_usage_once(&credentials).await?;
        if status == StatusCode::UNAUTHORIZED {
            credentials = self
                .auth
                .force_refresh(account, &credentials)
                .await?
                .context("managed account did not provide refreshable credentials")?;
            (status, bytes) = self.fetch_usage_once(&credentials).await?;
        }
        if !status.is_success() {
            bail!("Codex usage endpoint returned HTTP {status}")
        }
        let observed_at_unix = i64::try_from(now).unwrap_or(i64::MAX);
        let snapshot = usage::parse_usage_response(&bytes, observed_at_unix)?;
        self.router
            .observe_usage_snapshot_for_owner(
                account_id,
                snapshot.clone(),
                &credentials.quota_owner(),
            )
            .await;
        self.refresh_reset_credits(account_id, &credentials, snapshot.reset_credits_available)
            .await;
        Ok((snapshot, credentials))
    }

    async fn fetch_usage_once(&self, credentials: &Credentials) -> Result<(StatusCode, Vec<u8>)> {
        self.fetch_account_endpoint(
            credentials,
            Method::GET,
            self.usage_url.clone(),
            empty_body(),
        )
        .await
    }

    async fn fetch_account_endpoint(
        &self,
        credentials: &Credentials,
        method: Method,
        url: Uri,
        body: ProxyBody,
    ) -> Result<(StatusCode, Vec<u8>)> {
        let mut request = Request::builder()
            .method(method)
            .uri(url)
            .header(AUTHORIZATION, credentials.authorization.as_str())
            .header(ACCEPT, "application/json")
            .header(CONTENT_TYPE, "application/json");
        if let Some(account_id) = credentials.account_id.as_deref() {
            request = request.header("chatgpt-account-id", account_id);
        }
        let response = tokio::time::timeout(
            USAGE_FETCH_TIMEOUT,
            self.client.request(request.body(body)?),
        )
        .await
        .context("Codex usage request timed out")??;
        let status = response.status();
        let mut body = response.into_body();
        let mut bytes = Vec::new();
        while let Some(frame) = tokio::time::timeout(USAGE_FETCH_TIMEOUT, body.frame())
            .await
            .context("Codex usage response body timed out")?
        {
            let frame = frame?;
            let Ok(data) = frame.into_data() else {
                continue;
            };
            if bytes.len().saturating_add(data.len()) > MAX_USAGE_RESPONSE_BYTES {
                bail!("Codex usage response exceeds configured safety limit")
            }
            bytes.extend_from_slice(&data);
        }
        Ok((status, bytes))
    }

    async fn reject_account_bearer(&self, account: &str, credentials: &Credentials) {
        match &self.config.accounts[account] {
            crate::config::AccountConfig::Inbound => self.router.auth_failure(account).await,
            managed => {
                if let Err(error) = self.auth.reject_bearer(managed, credentials).await {
                    warn!(account, %error, "could not record rejected managed bearer");
                }
            }
        }
    }

    async fn spawn_tracked<F>(&self, task: F) -> bool
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if self.shutting_down.load(Ordering::Acquire) {
            return false;
        }
        let mut tasks = self.tasks.lock().await;
        while tasks.try_join_next().is_some() {}
        if self.shutting_down.load(Ordering::Acquire) {
            return false;
        }
        tasks.spawn(task);
        true
    }

    async fn spawn_tracked_task<F>(&self, task: F) -> Option<TrackedTask>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if self.shutting_down.load(Ordering::Acquire) {
            return None;
        }
        let mut tasks = self.tasks.lock().await;
        while tasks.try_join_next().is_some() {}
        if self.shutting_down.load(Ordering::Acquire) {
            return None;
        }
        let (done_tx, done) = oneshot::channel();
        let abort = tasks.spawn(async move {
            task.await;
            let _ = done_tx.send(());
        });
        Some(TrackedTask { abort, done })
    }

    pub async fn shutdown_connections(&self) {
        self.shutting_down.store(true, Ordering::Release);
        let mut tasks = self.tasks.lock().await;
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }

    pub async fn run_listener(
        self: Arc<Self>,
        name: String,
        listener: ListenerConfig,
    ) -> Result<()> {
        let tcp = TcpListener::bind(listener.address)
            .await
            .with_context(|| format!("bind {}", listener.address))?;
        self.serve_tcp(name, listener, tcp).await
    }

    async fn serve_tcp(
        self: Arc<Self>,
        name: String,
        listener: ListenerConfig,
        tcp: TcpListener,
    ) -> Result<()> {
        info!(listener = %name, address = %listener.address, pool = %listener.pool, "listening");
        let connections = Arc::new(Semaphore::new(
            self.config
                .proxy
                .max_inflight
                .saturating_add(self.config.proxy.max_upgrades)
                .saturating_add(self.config.proxy.max_bridge_sessions),
        ));
        loop {
            let (stream, _) = tcp.accept().await?;
            let Ok(connection) = connections.clone().try_acquire_owned() else {
                continue;
            };
            let app = self.clone();
            let listener = listener.clone();
            self.spawn_tracked(async move {
                let _connection = connection;
                let first_request = Arc::new(Notify::new());
                let request_seen = first_request.clone();
                let service = service_fn(move |req| {
                    request_seen.notify_one();
                    app.clone().handle(req, listener.clone())
                });
                let mut builder = Builder::new(TokioExecutor::new());
                builder
                    .http1()
                    .timer(hyper_util::rt::TokioTimer::new())
                    .header_read_timeout(DOWNSTREAM_HEADER_READ_TIMEOUT);
                let serving = builder.serve_connection_with_upgrades(TokioIo::new(stream), service);
                tokio::pin!(serving);
                // Hyper sniffs the HTTP version before applying its HTTP/1 header timeout.
                // Bound that phase, including silent sockets and partial HTTP/2 prefaces.
                let result = tokio::select! {
                    result = &mut serving => Some(result),
                    _ = first_request.notified() => Some(serving.await),
                    _ = tokio::time::sleep(DOWNSTREAM_HEADER_READ_TIMEOUT) => None,
                };
                if let Some(Err(e)) = result {
                    warn!(error = %e, "client connection ended");
                }
            })
            .await;
        }
    }

    async fn handle(
        self: Arc<Self>,
        req: Request<Incoming>,
        listener: ListenerConfig,
    ) -> Result<Response<ProxyBody>, Infallible> {
        let response = if self.service_health_path(req.uri()) {
            self.health_response()
        } else if Self::usage_management_path(req.uri()) {
            self.handle_usage_management(req, &listener).await
        } else if self.config.is_claude_pool(&listener.pool) {
            self.handle_claude(req, &listener)
                .await
                .unwrap_or_else(|_| {
                    error_response(
                        StatusCode::BAD_GATEWAY,
                        "claude_proxy_error",
                        "Claude request could not be completed; check account status",
                    )
                })
        } else {
            match self.authorized_path(req.uri()) {
                None => error_response(StatusCode::NOT_FOUND, "not_found", "unknown proxy path"),
                Some(path)
                    if is_upgrade(&req)
                        && is_native_responses(&path)
                        && self.config.proxy.responses_websocket_mode
                            == ResponsesWebsocketMode::HttpBridge =>
                {
                    self.handle_responses_http_bridge(req, &listener, path)
                        .await
                        .unwrap_or_else(internal_error)
                }
                Some(path) if is_upgrade(&req) => match live::sideband_call_id(&path) {
                    Err(_) => error_response(
                        StatusCode::BAD_REQUEST,
                        "invalid_realtime_call_id",
                        "malformed or ambiguous realtime call id",
                    ),
                    Ok(call_id) => self
                        .handle_upgrade(req, &listener, path, call_id)
                        .await
                        .unwrap_or_else(internal_error),
                },
                Some(path) => self
                    .handle_http(req, &listener, path)
                    .await
                    .unwrap_or_else(internal_error),
            }
        };
        Ok(response)
    }

    fn service_health_path(&self, uri: &Uri) -> bool {
        uri.query().is_none()
            && self
                .service_nonce
                .as_deref()
                .is_some_and(|nonce| uri.path() == format!("/__comradex_health/{nonce}"))
    }

    fn health_response(&self) -> Response<ProxyBody> {
        let http_saturated = self.http_slots.available_permits() == 0;
        let bridge_saturated = self.bridge_turn_slots.available_permits() == 0;
        Response::builder()
            .status(if http_saturated || bridge_saturated {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::OK
            })
            .header(CONTENT_TYPE, "application/json")
            .body(json_body(serde_json::json!({
                "status": if http_saturated || bridge_saturated { "saturated" } else { "ok" },
                "inflight_http": self.stats.inflight_http.load(Ordering::Relaxed),
                "inflight_bridge_turns": self.stats.inflight_bridge_turns.load(Ordering::Relaxed),
                "http_saturated": http_saturated,
                "bridge_saturated": bridge_saturated,
            })))
            .expect("static health response is valid")
    }

    fn authorized_path(&self, uri: &Uri) -> Option<String> {
        let root = format!("/{}/", self.config.proxy.installation_secret);
        let authenticated = uri.path().strip_prefix(&root)?;
        let suffix = authenticated
            .strip_prefix("backend-api/codex")
            .or_else(|| authenticated.strip_prefix("v1"))?;
        if !suffix.is_empty() && !suffix.starts_with('/') {
            return None;
        }
        // A backend-shaped base URL combined with a backend-shaped request path would
        // otherwise forward to `<upstream>/backend-api/codex/backend-api/codex/...`,
        // missing both upstream and the path-keyed affinity matchers. No legitimate
        // upstream route nests the base path, so collapse the redundant prefix and
        // route the request exactly as if the client had sent it once.
        let mut suffix = suffix;
        while let Some(redundant) = suffix
            .strip_prefix("/backend-api/codex")
            .filter(|rest| rest.is_empty() || rest.starts_with('/'))
        {
            suffix = redundant;
        }
        let mut path = if suffix.is_empty() {
            "/".to_owned()
        } else {
            suffix.to_owned()
        };
        if let Some(query) = uri.query() {
            path.push('?');
            path.push_str(query);
        }
        Some(path)
    }

    /// Whether the raw downstream path arrived under the backend alias
    /// (`/<secret>/backend-api/codex/...`) rather than the legacy `/<secret>/v1/...`
    /// prefix. The installation secret is base64url and cannot contain `/`, so the
    /// alias segment is unambiguous in the raw path.
    fn is_backend_shaped_downstream_path(raw_path: &str) -> bool {
        raw_path.contains("/backend-api/codex/")
    }

    async fn handle_http(
        &self,
        req: Request<Incoming>,
        listener: &ListenerConfig,
        path: String,
    ) -> Result<Response<ProxyBody>> {
        let (parts, body) = req.into_parts();
        let mut inbound_headers = parts.headers;
        let method = parts.method;
        // Content-Encoding describes the bytes, not the JSON inside them. Reject
        // unsupported/stacked codings rather than inspecting opaque bytes or
        // bypassing ownership checks. Codex HTTP requests use zstd.
        let encodings = inbound_headers
            .get_all("content-encoding")
            .iter()
            .collect::<Vec<_>>();
        let zstd = match encodings.as_slice() {
            [] => false,
            [value] if value.as_bytes().eq_ignore_ascii_case(b"identity") => false,
            [value] if value.as_bytes().eq_ignore_ascii_case(b"zstd") => true,
            _ => {
                return Ok(error_response(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    "unsupported_content_encoding",
                    "supported request content encodings are identity and zstd",
                ));
            }
        };
        let replay = match ReplayBody::read_encoded(
            body,
            zstd,
            self.config.proxy.replay_memory_bytes,
            self.config.proxy.max_request_bytes,
            self.config.proxy.max_spool_bytes,
            self.stats.clone(),
        )
        .await
        {
            Ok(replay) => replay,
            Err(error) => {
                let request_limit = matches!(
                    error.downcast_ref::<replay_body::ReplayLimit>(),
                    Some(replay_body::ReplayLimit::Request)
                ) || error.chain().any(|cause| {
                    cause
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::FileTooLarge)
                });
                let (status, code, message) = if request_limit {
                    (
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "request_body_too_large",
                        "request body exceeds configured limit",
                    )
                } else if matches!(
                    error.downcast_ref::<replay_body::ReplayLimit>(),
                    Some(replay_body::ReplayLimit::Global)
                ) {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        "replay_capacity",
                        "global replay spool limit exceeded",
                    )
                } else if error.downcast_ref::<replay_body::DecodeError>().is_some() {
                    (
                        StatusCode::BAD_REQUEST,
                        "invalid_compressed_body",
                        "could not decode zstd request body",
                    )
                } else {
                    return Err(error);
                };
                return Ok(error_response(status, code, message));
            }
        };
        if zstd {
            inbound_headers.remove("content-encoding");
            inbound_headers.remove(CONTENT_LENGTH);
        }
        self.handle_http_replay(
            inbound_headers,
            method,
            listener,
            path,
            replay,
            ServingLane::Http,
        )
        .await
    }

    async fn handle_http_replay(
        &self,
        inbound_headers: hyper::HeaderMap,
        method: Method,
        listener: &ListenerConfig,
        path: String,
        replay: ReplayBody,
        lane: ServingLane,
    ) -> Result<Response<ProxyBody>> {
        self.handle_http_replay_with_routing_anchor(
            inbound_headers,
            method,
            listener,
            path,
            replay,
            HttpReplayContext {
                previous_response_id: None,
                lane,
                bridge_dispatch: None,
            },
        )
        .await
    }

    async fn handle_http_replay_with_routing_anchor(
        &self,
        mut inbound_headers: hyper::HeaderMap,
        method: Method,
        listener: &ListenerConfig,
        mut path: String,
        mut replay: ReplayBody,
        context: HttpReplayContext,
    ) -> Result<Response<ProxyBody>> {
        let HttpReplayContext {
            previous_response_id: routing_previous_response_id,
            lane,
            bridge_dispatch,
        } = context;
        if path.starts_with("/alpha/history/") || path.starts_with("/alpha/notes/") {
            return self
                .handle_context(method, &path, &inbound_headers, listener, replay)
                .await;
        }
        let pool = self.pool(listener)?;
        let inspect_model = is_native_responses(&path)
            || inbound_headers
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.split(';').next())
                .is_some_and(|value| {
                    let media_type = value.trim().to_ascii_lowercase();
                    media_type == "application/json"
                        || (media_type.starts_with("application/") && media_type.ends_with("+json"))
                });
        if inspect_model && !pool.model_accounts.is_empty() && !replay.model_scan_complete() {
            return Ok(error_response(
                StatusCode::BAD_REQUEST,
                "model_routing_unavailable",
                "request model could not be inspected within routing limits",
            ));
        }
        let context_body = if is_native_responses(&path)
            && (replay.context_session_id().is_some()
                || replay.has_nonportable_state()
                || replay.has_context_envelope())
        {
            let bytes = replay.into_bytes().await?;
            let mut value: serde_json::Value = serde_json::from_slice(&bytes)?;
            let routing_value = match self
                .context_routing_view(&value, listener, &inbound_headers)
                .await
            {
                Ok(value) => value,
                Err(_) => {
                    return Ok(error_response(
                        StatusCode::BAD_REQUEST,
                        "context_result_invalid",
                        "invalid context result",
                    ));
                }
            };
            let changed = match self.expand_context(&mut value, &listener.pool) {
                Ok(changed) => changed,
                Err(_) => {
                    return Ok(error_response(
                        StatusCode::BAD_REQUEST,
                        "context_result_invalid",
                        "invalid context result",
                    ));
                }
            };
            replay = ReplayBody::from_bytes(
                if changed {
                    serde_json::to_vec(&value)?.into()
                } else {
                    bytes
                },
                self.config.proxy.max_request_bytes,
                self.config.proxy.max_spool_bytes,
                self.stats.clone(),
            )?;
            if changed {
                let routing_replay = ReplayBody::from_bytes(
                    serde_json::to_vec(&routing_value)?.into(),
                    self.config.proxy.max_request_bytes,
                    self.config.proxy.max_spool_bytes,
                    self.stats.clone(),
                )?;
                replay.use_context_routing_metadata(&routing_replay);
            }
            Some(value)
        } else {
            None
        };
        let legacy_compact = method == Method::POST && is_legacy_compact_path(&path);
        if legacy_compact {
            let bytes = replay.into_bytes().await?;
            let bytes = rewrite_legacy_compact_request(&bytes)?;
            replay = ReplayBody::from_bytes(
                bytes,
                self.config.proxy.max_request_bytes,
                self.config.proxy.max_spool_bytes,
                self.stats.clone(),
            )?;
            path = responses_path_for_legacy_compact(&path);
            mark_compaction_request(&mut inbound_headers)?;
        }
        if replay.file_ids_overflow() {
            return Ok(error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "too_many_file_references",
                "request contains more than 32 distinct file references",
            ));
        }
        let mut file_ids = replay.file_ids().to_vec();
        if let Some(file_id) = finalized_file_id(&method, &path)
            && !file_ids.contains(&file_id)
        {
            file_ids.push(file_id);
        }
        let affinity_values = metadata::affinity_values(
            &inbound_headers,
            replay.thread_id(),
            routing_previous_response_id
                .as_deref()
                .or_else(|| replay.previous_response_id()),
            replay.prompt_cache_key(),
            &file_ids,
        );
        let affinity_keys: Vec<_> = affinity_values
            .iter()
            .map(|value| (value.kind, self.router.affinity.key(&value.namespaced())))
            .collect();
        let mut bound_account: Option<String> = None;
        let mut hard_owner = false;
        let mut non_previous_hard_owner = false;
        let mut known_file_owners = 0usize;
        let mut missing_hard_owner = false;
        let mut soft_routing_key = soft_affinity_key(&self.router.affinity, &affinity_keys).await;
        let session_route = self
            .codex_session_route(
                listener,
                &affinity_values,
                replay.context_session_id(),
                soft_routing_key.as_ref(),
            )
            .await?;
        if let Some(key) = &session_route.placement {
            soft_routing_key = Some(key.clone());
        }
        let session_key = soft_routing_key.clone();
        for (kind, key) in &affinity_keys {
            let binding = if *kind == metadata::AffinityKind::File {
                self.file_owners.get(key).await
            } else {
                self.router.affinity.get(key).await
            };
            let Some(binding) = binding else {
                if matches!(
                    kind,
                    metadata::AffinityKind::PreviousResponse | metadata::AffinityKind::TurnState
                ) {
                    missing_hard_owner = true;
                }
                continue;
            };
            // Session, cache, and thread aliases are routing preferences, not
            // proof that request state belongs to an account. In particular,
            // WebSocket handshake headers can outlive the response.create
            // conversation carried in the frame body.
            if !kind.is_hard_continuity() {
                continue;
            }
            if bound_account
                .as_ref()
                .is_some_and(|account| account != &binding.account_id)
            {
                return Ok(error_response(
                    StatusCode::CONFLICT,
                    "continuity_owner_conflict",
                    "request continuity keys resolve to different accounts",
                ));
            }
            hard_owner = true;
            non_previous_hard_owner |= *kind != metadata::AffinityKind::PreviousResponse;
            if *kind == metadata::AffinityKind::File {
                known_file_owners += 1;
            }
            bound_account = Some(binding.account_id);
        }
        if known_file_owners > 0 && known_file_owners < file_ids.len() {
            return Ok(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "file_owner_unavailable",
                "some referenced files have no known account owner",
            ));
        }
        if missing_hard_owner {
            return Ok(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "continuity_owner_unavailable",
                "request carries hard continuity state with no known account owner",
            ));
        }
        let excluded_account = bridge_dispatch.as_ref().and_then(|dispatch| {
            dispatch
                .lock()
                .expect("bridge dispatch")
                .excluded_account
                .clone()
        });
        let mut pinned_account =
            request_account_pin(pool, &method, &path, inspect_model.then_some(&replay));
        // Listing models spends no quota, so an exhausted pin must not fail every refresh. A
        // credential failure stays visible: the pin exists to list that account's models.
        if is_models_listing(&method, &path)
            && let Some(account) = pinned_account
            && self.router.validate_account_wirable(account, None).await
                == Err(SelectionStaleReason::Quota)
        {
            pinned_account = None;
        }
        if let Some(account) = pinned_account {
            if bound_account
                .as_deref()
                .is_some_and(|owner| owner != account)
            {
                return Ok(error_response(
                    StatusCode::CONFLICT,
                    "account_pin_conflict",
                    "configured account pin conflicts with request continuity owner",
                ));
            }
            bound_account = Some(account.to_owned());
            // Pins remain mandatory through pre-acceptance and accepted-work retries.
            hard_owner = true;
            non_previous_hard_owner = true;
        }
        // The bridge has already replaced this response ID with its cached input
        // and completed output. Keep the previous account while it is healthy,
        // but do not make that now-redundant anchor block a portable continuation.
        // Raw HTTP anchors and independent owners still require their account.
        let mut materialized_previous_owner = routing_previous_response_id.is_some()
            && !non_previous_hard_owner
            && file_ids.is_empty()
            && !replay.has_nonportable_state()
            && bridge_dispatch.as_ref().is_some_and(|dispatch| {
                dispatch.lock().expect("bridge dispatch").cross_account_safe
            });
        if materialized_previous_owner {
            hard_owner = false;
            if session_route.overridden() {
                bound_account = None;
            }
        }
        // A manual placement chooses the initial dispatch. Prior soft placement
        // cannot prove ownership of encrypted input; automatic replay remains
        // separately gated by the payload's portability after dispatch.
        if let Err(error) =
            session_route.check_owner(bound_account.as_deref().filter(|_| hard_owner))
        {
            warn!(
                pool = listener.pool,
                assigned = session_route.assigned.as_deref().unwrap_or("automatic"),
                required = bound_account.as_deref().unwrap_or("none"),
                configured_pin = pinned_account.is_some(),
                turn_state = affinity_keys
                    .iter()
                    .any(|(kind, _)| *kind == metadata::AffinityKind::TurnState),
                previous_response = affinity_keys
                    .iter()
                    .any(|(kind, _)| *kind == metadata::AffinityKind::PreviousResponse),
                files = file_ids.len(),
                "manual session placement conflicts with explicit request ownership"
            );
            return Ok(error_response(
                StatusCode::CONFLICT,
                "session_owner_conflict",
                &error.to_string(),
            ));
        }
        if let Some(account) = &session_route.assigned {
            bound_account = Some(account.clone());
            materialized_previous_owner = false;
            hard_owner = true;
            non_previous_hard_owner = true;
        }
        if bound_account
            .as_ref()
            .is_some_and(|account| Some(account) == excluded_account.as_ref())
        {
            anyhow::bail!("accepted retry cannot leave its continuity owner")
        }
        let first = if let Some(account) = &bound_account {
            let mut selection = self.router.select_exact(pool, account).await;
            if selection.is_none() && materialized_previous_owner {
                selection = self
                    .router
                    .select(&listener.pool, pool, None, Some(account))
                    .await;
            }
            match selection {
                Some(selection) => selection,
                None => {
                    return Ok(error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        if pinned_account.is_some() {
                            "pinned_account_unavailable"
                        } else {
                            "continuity_owner_unavailable"
                        },
                        "required account is unavailable",
                    ));
                }
            }
        } else {
            let selection = self
                .router
                .select(
                    &listener.pool,
                    pool,
                    soft_routing_key,
                    excluded_account.as_deref(),
                )
                .await;
            match selection {
                Some(selection) => selection,
                None if excluded_account.is_none() => {
                    return Ok(self.no_eligible_response(pool).await);
                }
                None => anyhow::bail!("no eligible account"),
            }
        };
        if excluded_account.as_deref() == Some(first.account_id.as_str()) {
            anyhow::bail!("no alternate account for accepted capacity retry")
        }
        let mut selected = first;
        let nonportable_payload = replay.has_nonportable_state();
        let mut payload_dispatch_owner: Option<String> = None;
        let first_attempt = if let Some(dispatch) = &bridge_dispatch {
            let mut dispatch = dispatch.lock().expect("bridge dispatch");
            dispatch.cross_account_safe &=
                !non_previous_hard_owner && !nonportable_payload && file_ids.is_empty();
            dispatch.attempts
        } else {
            0
        };
        if first_attempt >= 2 {
            anyhow::bail!("Responses bridge replay budget exhausted")
        }
        for attempt in first_attempt..2 {
            if let Some(dispatch) = &bridge_dispatch {
                dispatch.lock().expect("bridge dispatch").attempts = attempt + 1;
            }
            let account = selected.account_id.clone();
            // Dispatch-boundary fence (fix1): `select` above ran before this await. Credential
            // resolution holds a file lock + HomeAuthLock + OAuth I/O for up to 15s, during
            // which quota/auth/preferred/epoch state may flip. Nothing below may wire the
            // pre-await pick without revalidation; `send_http` rebuilds its Request per
            // attempt only after the checks below pass.
            let resolve_started = Instant::now();
            let credentials = self
                .auth
                .resolve(&self.config.accounts[&account], &inbound_headers)
                .await?;
            let resolve_elapsed = resolve_started.elapsed();
            if let Err(reason) = self
                .router
                .validate_selection(&selected, &listener.pool, pool)
                .await
            {
                let wired = self.router.wired_account(&listener.pool).await;
                log_stale_selection("http", &selected, reason, resolve_elapsed, wired.as_deref());
                if hard_owner || (selected.bound && !materialized_previous_owner) {
                    // Hard continuity stays fail-closed: never replay bound threads/files/
                    // previous_response across accounts.
                    return Ok(error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "continuity_owner_unavailable",
                        "selected continuity account changed during credential resolution",
                    ));
                }
                // One bounded re-select: the retry loop makes at most two upstream sends,
                // so only the first attempt may consume an iteration without sending.
                // A stale pick on the final attempt fails closed instead of hitting the
                // loop's `unreachable!()`.
                if attempt == 0
                    && let Some(alternate) = self
                        .router
                        .select(&listener.pool, pool, None, Some(&account))
                        .await
                {
                    selected = alternate;
                    continue;
                }
                return Ok(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "continuity_owner_unavailable",
                    "selected account changed during credential resolution",
                ));
            }
            if resolve_elapsed > SLOW_CREDENTIAL_RESOLVE_THRESHOLD && !hard_owner && !selected.bound
            {
                // Slow-resolve observability only: the fenced revalidation above already
                // checked epoch/quota/auth/preferred after the resolve await, so a
                // still-healthy preferred account must not be forcibly excluded.
                // Excluding it re-selects a non-preferred account that the next
                // iteration rejects as PreferredSuperseded, burning the 2-attempt
                // budget into a 503. Genuine staleness still rotates via the fence.
                log_slow_resolve("http", &selected, resolve_elapsed);
            }
            // Rebuild-or-bail (fix1): the Request is built inside `send_http` below, strictly
            // after this revalidation. No token is ever substituted into an already-built
            // Request, and the 401-continue path re-enters this fence before rebuilding.
            self.router.note_wired(&listener.pool, &account).await;
            session_route
                .observe(&self.router.affinity, &account)
                .await?;
            if let Some(key) = &session_key {
                self.router.note_session(key, &account).await;
            }
            let (slots, counter, capacity_message) = match lane {
                ServingLane::Http => (
                    self.http_slots.clone(),
                    &self.stats.inflight_http,
                    "HTTP request limit reached",
                ),
                ServingLane::Bridge => (
                    self.bridge_turn_slots.clone(),
                    &self.stats.inflight_bridge_turns,
                    "HTTP bridge turn limit reached",
                ),
            };
            let _permit = match slots.try_acquire_owned() {
                Ok(permit) => permit,
                Err(_) => {
                    return Ok(error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "at_capacity",
                        capacity_message,
                    ));
                }
            };
            let _inflight = InflightGuard::new(counter);
            if let Some(body) = &context_body
                && self
                    .record_context_dispatch(body, &listener.pool, &account, &credentials)
                    .await
                    .is_err()
            {
                return Ok(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "context_backend_unavailable",
                    "context ownership could not be recorded",
                ));
            }
            self.router.begin(&account).await;
            let mut request_lease =
                DirectAccountLease::new_for_selection(self.router.clone(), &selected);
            let (body, upload_progress) = progress_body(replay.body(attempt)?);
            let inference = if method == Method::POST && is_native_responses(&path) {
                self.router.start_inference(&account).await
            } else {
                None
            };
            let result = await_upstream_headers(
                self.send_http(
                    &account,
                    &method,
                    &path,
                    &inbound_headers,
                    credentials.clone(),
                    body,
                ),
                upload_progress,
                HTTP_UPSTREAM_UPLOAD_IDLE_TIMEOUT,
                HTTP_UPSTREAM_HEADERS_TIMEOUT,
            )
            .await;
            // Keep lane admission through response classification and the bounded file/compact
            // collectors below. Streaming responses release it when this function returns.
            match result {
                Ok(response) => {
                    let (mut response, inspection) = inspect_rejection_body(response).await?;
                    let capacity = inspection.failure == Some(FailureKind::Capacity);
                    if capacity {
                        self.router.capacity_failure(&account).await;
                        response
                            .extensions_mut()
                            .insert(CapacityObservation(Arc::new(AtomicBool::new(true))));
                    }
                    if nonportable_payload {
                        payload_dispatch_owner.get_or_insert_with(|| account.clone());
                    }
                    self.router
                        .observe_headers_for_owner(
                            &account,
                            response.headers(),
                            &credentials.quota_owner(),
                        )
                        .await;
                    let status = response.status();
                    // Defer soft success affinity for native Responses until
                    // the body terminal confirms a non-quota outcome. Returned
                    // turn-state is different: once exposed to the client, it
                    // belongs to the issuing account even if the body is aborted
                    // or later reports quota/capacity failure.
                    let defer_affinity = status.is_success() && is_native_responses(&path);
                    let mut deferred_affinity: Vec<crate::routing::ThreadKey> = Vec::new();
                    if status.is_success()
                        && let Some(turn_state) = response
                            .headers()
                            .get("x-codex-turn-state")
                            .and_then(|value| value.to_str().ok())
                            .filter(|value| !value.is_empty())
                    {
                        let alias = self
                            .router
                            .affinity
                            .key(&format!("turn-state:{turn_state}"));
                        // Codex retains this header before consuming the body and
                        // may close the HTTP stream after its terminal SSE event.
                        // Persist its owner before exposing the token, not at EOF.
                        if !self.router.bind(alias, &account).await {
                            return Ok(error_response(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "continuity_owner_unavailable",
                                "could not persist returned turn-state owner",
                            ));
                        }
                    }
                    if status == StatusCode::UNAUTHORIZED && !capacity {
                        if attempt == 0 {
                            match self
                                .auth
                                .force_refresh(&self.config.accounts[&account], &credentials)
                                .await
                            {
                                Ok(Some(_)) => {
                                    // 401-continue fence (fix1): the refresh await is another
                                    // dispatch gap. Re-check needs_login/quota/epoch before
                                    // reusing the stale account; never blindly `continue`.
                                    if let Err(reason) = self
                                        .router
                                        .validate_selection(&selected, &listener.pool, pool)
                                        .await
                                    {
                                        let wired = self.router.wired_account(&listener.pool).await;
                                        log_stale_selection(
                                            "http-401-continue",
                                            &selected,
                                            reason,
                                            Duration::ZERO,
                                            wired.as_deref(),
                                        );
                                        if !hard_owner
                                            && !nonportable_payload
                                            && !selected.bound
                                            && let Some(alternate) = self
                                                .router
                                                .select(&listener.pool, pool, None, Some(&account))
                                                .await
                                        {
                                            selected = alternate;
                                            continue;
                                        }
                                    } else {
                                        continue;
                                    }
                                }
                                Ok(None) => {}
                                Err(error) => warn!(account, %error, "credential refresh failed"),
                            }
                        }
                        if matches!(
                            self.config.accounts[&account],
                            crate::config::AccountConfig::CodexHome { .. }
                        ) {
                            self.reject_account_bearer(&account, &credentials).await;
                        }
                        request_lease.disarm();
                        return Ok(map_http_response_leased(
                            response,
                            self.router.clone(),
                            &selected,
                            None,
                            false,
                            Vec::new(),
                        ));
                    }
                    if status == StatusCode::FORBIDDEN {
                        request_lease.disarm();
                        return Ok(map_http_response_leased(
                            response,
                            self.router.clone(),
                            &selected,
                            None,
                            false,
                            Vec::new(),
                        ));
                    }
                    if status.is_success() {
                        if !hard_owner && let Some(key) = &session_route.placement {
                            if defer_affinity {
                                deferred_affinity.push(key.clone());
                            } else {
                                self.router.bind(key.clone(), &account).await;
                            }
                        }
                        for (kind, key) in &affinity_keys {
                            if let Some(key) = affinity_bind_key(*kind, key, hard_owner)
                                && !(materialized_previous_owner
                                    && *kind == metadata::AffinityKind::PreviousResponse)
                            {
                                if defer_affinity {
                                    deferred_affinity.push(key);
                                } else {
                                    self.router.bind(key, &account).await;
                                }
                            }
                        }
                    }
                    if status.is_success() && live::is_call_creation(&path) {
                        let bound = response
                            .headers()
                            .get(LOCATION)
                            .and_then(|value| value.to_str().ok())
                            .and_then(live::call_id_from_location);
                        let binding_ok = match bound {
                            Some(call_id) => self.live_calls.bind(&call_id, account.clone()).await,
                            None => false,
                        };
                        if !binding_ok {
                            return Ok(error_response(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "realtime_call_binding_failed",
                                "successful realtime call could not be bound safely",
                            ));
                        }
                    }
                    if status.is_success() && is_file_create(&method, &path) {
                        let mapped = self.map_file_create_response(response, &account).await;
                        return mapped;
                    }
                    if status.is_success()
                        && let Some(file_id) = finalized_file_id(&method, &path)
                    {
                        return self
                            .map_file_finalize_response(response, &account, &file_id)
                            .await;
                    }
                    // Account health is recorded for every rejection; `retry` only decides
                    // whether *this* request may move to an alternate below. Gating the
                    // recording on retryability used to hide a `POST /files` 429 entirely,
                    // leaving an exhausted account in the rotation.
                    self.record_rejection_health(
                        &account,
                        status,
                        response.headers(),
                        &inspection,
                        &credentials,
                    )
                    .await;
                    let retry = inspection.permits_account_failure()
                        && retryable_http_status(status, &method, &path);
                    if retry && attempt == 0 && !hard_owner && payload_dispatch_owner.is_none() {
                        let alternate = self
                            .router
                            .select(&listener.pool, pool, None, Some(&account))
                            .await;
                        if let Some(alternate) = alternate {
                            selected = alternate;
                            continue;
                        }
                    }
                    if status.is_success() && legacy_compact {
                        return map_legacy_compact_response(response).await;
                    }
                    request_lease.disarm();
                    let observe = status.is_success() && is_native_responses(&path);
                    return Ok(map_http_response_leased(
                        response,
                        self.router.clone(),
                        &selected,
                        if observe { inference } else { None },
                        observe,
                        if observe {
                            deferred_affinity
                        } else {
                            Vec::new()
                        },
                    ));
                }
                Err(e) => {
                    if is_account_neutral_connect_failure(&e) {
                        warn!(account, error = %e, "shared upstream network failure");
                        return Err(e);
                    }
                    if attempt == 0
                        && is_connect_failure(&e)
                        && !hard_owner
                        && !live::is_call_creation(&path)
                        && (is_native_responses(&path)
                            || matches!(method, Method::GET | Method::HEAD | Method::OPTIONS))
                    {
                        warn!(account, error = %e, "upstream connect failed; trying one alternate");
                        self.router.soft_failure(&account).await;
                        selected = self
                            .router
                            .select(&listener.pool, pool, None, Some(&account))
                            .await
                            .context("no alternate account")?;
                    } else {
                        return Err(e);
                    }
                }
            }
        }
        unreachable!()
    }

    async fn send_http(
        &self,
        account: &str,
        method: &Method,
        path: &str,
        inbound: &hyper::HeaderMap,
        credentials: auth::Credentials,
        body: ProxyBody,
    ) -> Result<Response<Incoming>> {
        // Rebuild-or-bail (fix1): this Request is constructed fresh on every attempt, strictly
        // after the caller's post-resolve revalidation. Callers must never clone inbound
        // headers or substitute a token into an already-built Request before that fence.
        let uri = self.upstream_uri(path, false)?;
        let mut builder = Request::builder().method(method).uri(uri);
        *builder.headers_mut().expect("builder") = inbound.clone();
        let headers = builder.headers_mut().expect("builder");
        headers::strip_hop_by_hop(headers);
        headers.remove(CONTENT_LENGTH);
        let _ = inbound;
        self.auth
            .ensure_bearer_usable(&self.config.accounts[account], &credentials)?;
        let quota_owner = credentials.quota_owner();
        apply_credentials(headers, credentials)?;
        let mut response = self.client.request(builder.body(body)?).await?;
        response.extensions_mut().insert(quota_owner);
        Ok(response)
    }

    async fn map_file_create_response(
        &self,
        response: Response<ProxyBody>,
        account: &str,
    ) -> Result<Response<ProxyBody>> {
        let (mut parts, mut body) = response.into_parts();
        let mut bytes = bytes::BytesMut::new();
        while let Some(frame) = next_body_frame_with_idle(
            &mut body,
            HTTP_RESPONSE_BODY_IDLE_TIMEOUT,
            "file-create response body idle timeout",
        )
        .await?
        {
            let frame = frame.context("read file-create response")?;
            let Ok(data) = frame.into_data() else {
                continue;
            };
            if bytes.len().saturating_add(data.len()) > FILE_CREATE_RESPONSE_LIMIT {
                anyhow::bail!("file-create response exceeds safety limit")
            }
            bytes.extend_from_slice(&data);
        }
        let file_id = serde_json::from_slice::<serde_json::Value>(&bytes)
            .context("parse file-create response")?
            .get("file_id")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .context("successful file-create response has no file_id")?;
        let key = self.router.affinity.key(&format!("file:{file_id}"));
        anyhow::ensure!(
            self.file_owners.put(key, account.to_owned(), 0).await,
            "persist file owner after creation"
        );
        headers::strip_hop_by_hop(&mut parts.headers);
        let bytes = bytes.freeze();
        parts.headers.insert(CONTENT_LENGTH, bytes.len().into());
        Ok(Response::from_parts(parts, bytes_body(bytes)))
    }

    async fn map_file_finalize_response(
        &self,
        response: Response<ProxyBody>,
        account: &str,
        file_id: &str,
    ) -> Result<Response<ProxyBody>> {
        let (mut parts, mut body) = response.into_parts();
        let mut bytes = bytes::BytesMut::new();
        while let Some(frame) = next_body_frame_with_idle(
            &mut body,
            HTTP_RESPONSE_BODY_IDLE_TIMEOUT,
            "file-finalization response body idle timeout",
        )
        .await?
        {
            let frame = frame.context("read file-finalization response")?;
            let Ok(data) = frame.into_data() else {
                continue;
            };
            if bytes.len().saturating_add(data.len()) > FILE_CREATE_RESPONSE_LIMIT {
                anyhow::bail!("file-finalization response exceeds safety limit")
            }
            bytes.extend_from_slice(&data);
        }
        let authoritative_success = is_authoritative_file_finalize_success(&bytes);
        if authoritative_success {
            let key = self.router.affinity.key(&format!("file:{file_id}"));
            anyhow::ensure!(
                self.file_owners.put(key, account.to_owned(), 0).await,
                "persist file owner after finalization"
            );
        }
        headers::strip_hop_by_hop(&mut parts.headers);
        let bytes = bytes.freeze();
        parts.headers.insert(CONTENT_LENGTH, bytes.len().into());
        Ok(Response::from_parts(parts, bytes_body(bytes)))
    }

    async fn admit_bridge_session(&self) -> Option<BridgeSessionAdmission> {
        let deadline = tokio::time::Instant::now()
            + Duration::from_millis(self.config.proxy.bridge_admission_timeout_millis);
        loop {
            let changed = self.bridge_sessions_changed.notified();
            let mut sessions = self.bridge_sessions.lock().await;
            if sessions.len() < self.config.proxy.max_bridge_sessions {
                let id = self.next_bridge_session_id.fetch_add(1, Ordering::Relaxed);
                let activity = Arc::new(BridgeSessionActivity::new());
                let (evict, evicted) = oneshot::channel();
                sessions.insert(
                    id,
                    BridgeSessionEntry {
                        activity: activity.clone(),
                        evict: Some(evict),
                        closing: false,
                    },
                );
                return Some(BridgeSessionAdmission {
                    id,
                    activity,
                    evicted,
                });
            }

            let lru_idle = sessions
                .iter()
                .filter(|(_, entry)| !entry.closing && entry.activity.is_idle())
                .min_by_key(|(_, entry)| entry.activity.last_activity())
                .map(|(id, _)| *id);
            if let Some(id) = lru_idle {
                let entry = sessions.get_mut(&id).expect("selected bridge session");
                entry.closing = true;
                if entry
                    .evict
                    .take()
                    .is_some_and(|evict| evict.send(()).is_err())
                {
                    sessions.remove(&id);
                    drop(sessions);
                    self.bridge_sessions_changed.notify_waiters();
                    continue;
                }
            }
            drop(sessions);

            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return None;
            }
        }
    }

    async fn finish_bridge_session(&self, id: u64) {
        if self.bridge_sessions.lock().await.remove(&id).is_some() {
            self.bridge_sessions_changed.notify_waiters();
        }
    }

    async fn handle_responses_http_bridge(
        self: &Arc<Self>,
        mut req: Request<Incoming>,
        listener: &ListenerConfig,
        path: String,
    ) -> Result<Response<ProxyBody>> {
        let key = req
            .headers()
            .get(SEC_WEBSOCKET_KEY)
            .context("missing Sec-WebSocket-Key")?
            .as_bytes();
        if req
            .headers()
            .get(SEC_WEBSOCKET_VERSION)
            .and_then(|value| value.to_str().ok())
            != Some("13")
        {
            return Ok(error_response(
                StatusCode::BAD_REQUEST,
                "unsupported_websocket_version",
                "Sec-WebSocket-Version must be 13",
            ));
        }
        let Some(admission) = self.admit_bridge_session().await else {
            return Ok(bridge_capacity_response());
        };
        let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(key);
        let headers = req.headers().clone();
        let client_upgrade = hyper::upgrade::on(&mut req);
        let app = self.clone();
        let cleanup_app = self.clone();
        let listener = listener.clone();
        let session_id = admission.id;
        let activity = admission.activity;
        let evicted = admission.evicted;
        self.stats.open_upgrades.fetch_add(1, Ordering::Relaxed);
        let upgrade_guard = OpenUpgradeGuard(self.stats.clone());
        let spawned = self
            .spawn_tracked(async move {
                let _upgrade_guard = upgrade_guard;
                match client_upgrade.await {
                    Ok(client) => {
                        let websocket = WebSocketStream::from_raw_socket(
                            TokioIo::new(client),
                            Role::Server,
                            None,
                        )
                        .await;
                        if let Err(error) = app
                            .run_responses_http_bridge(
                                websocket, listener, path, headers, activity, evicted,
                            )
                            .await
                        {
                            warn!(%error, "Responses HTTP bridge ended");
                        }
                    }
                    Err(error) => warn!(%error, "Responses HTTP bridge upgrade failed"),
                }
                cleanup_app.finish_bridge_session(session_id).await;
            })
            .await;
        if !spawned {
            self.finish_bridge_session(session_id).await;
            anyhow::bail!("proxy is shutting down")
        }
        Ok(Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(CONNECTION, "Upgrade")
            .header(UPGRADE, "websocket")
            .header(SEC_WEBSOCKET_ACCEPT, accept)
            .body(empty_body())?)
    }

    async fn run_responses_http_bridge(
        self: &Arc<Self>,
        websocket: UpgradedWebSocket,
        listener: ListenerConfig,
        path: String,
        mut headers: hyper::HeaderMap,
        activity: Arc<BridgeSessionActivity>,
        mut evicted: oneshot::Receiver<()>,
    ) -> Result<()> {
        headers::strip_hop_by_hop(&mut headers);
        headers.remove(SEC_WEBSOCKET_KEY);
        headers.remove(SEC_WEBSOCKET_VERSION);
        headers.remove(SEC_WEBSOCKET_ACCEPT);
        headers.remove(CONTENT_LENGTH);
        headers.insert(CONTENT_TYPE, "application/json".parse()?);
        let (mut sink, mut source) = websocket.split();
        let active_generation = Arc::new(AtomicU64::new(0));
        let delivery_gate = Arc::new(AsyncMutex::new(()));
        let (outbound, mut outgoing) = mpsc::channel::<(u64, Message)>(8);
        let (fatal_tx, mut fatal_rx) = mpsc::unbounded_channel::<String>();
        let control = BridgeSender {
            sender: outbound.clone(),
            generation: 0,
        };
        let continuation = Arc::new(StdMutex::new(None::<HttpBridgeContinuation>));
        let writer_generation = active_generation.clone();
        let writer_gate = delivery_gate.clone();
        let writer_fatal = fatal_tx.clone();
        let mut writer = Some(
            self.spawn_tracked_task(async move {
                while let Some((generation, message)) = outgoing.recv().await {
                    let _delivery = writer_gate.lock().await;
                    if generation != 0 && generation != writer_generation.load(Ordering::Acquire) {
                        continue;
                    }
                    match tokio::time::timeout(BRIDGE_WRITE_STALL_TIMEOUT, sink.send(message)).await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            let _ = writer_fatal
                                .send(format!("downstream WebSocket write failed: {error}"));
                            break;
                        }
                        Err(_) => {
                            let _ = writer_fatal.send(format!(
                                "downstream WebSocket write stalled for {} seconds",
                                BRIDGE_WRITE_STALL_TIMEOUT.as_secs()
                            ));
                            break;
                        }
                    }
                }
                let _ = tokio::time::timeout(BRIDGE_CLOSE_TIMEOUT, sink.close()).await;
            })
            .await
            .context("proxy is shutting down")?,
        );
        let mut active_turn: Option<TrackedTask> = None;
        let mut read_error: Option<String> = None;
        loop {
            let idle_timeout = wait_for_bridge_idle_timeout(
                activity.clone(),
                self.bridge_sessions_changed.clone(),
                Duration::from_secs(self.config.proxy.bridge_idle_seconds),
            );
            let message = tokio::select! {
                _ = &mut evicted => break,
                _ = idle_timeout => break,
                fatal = fatal_rx.recv() => {
                    read_error = Some(fatal.unwrap_or_else(|| "downstream WebSocket writer stopped".into()));
                    break;
                }
                message = source.next() => {
                    let Some(message) = message else { break };
                    message
                }
            };
            activity.touch();
            let message = match message {
                Ok(message) => message,
                Err(error) => {
                    read_error = Some(error.to_string());
                    break;
                }
            };
            match message {
                Message::Ping(payload) => {
                    if !control.send(Message::Pong(payload)).await {
                        break;
                    }
                }
                Message::Close(frame) => {
                    active_generation.fetch_add(1, Ordering::AcqRel);
                    if let Some(turn) = active_turn.take() {
                        turn.cancel().await;
                    }
                    let _ = control.send(Message::Close(frame)).await;
                    break;
                }
                Message::Text(text) => {
                    let (frame, frame_memory) = crate::memory::measure(false, || {
                        serde_json::from_str::<serde_json::Value>(text.as_str())
                    });
                    let Ok(mut frame) = frame else {
                        send_ws_error(&control, "invalid_request_error", "invalid JSON frame")
                            .await;
                        continue;
                    };
                    let frame_type = frame.get("type").and_then(serde_json::Value::as_str);
                    if frame_type == Some("response.processed") {
                        continue;
                    }
                    if frame_type != Some("response.create") {
                        let needs_socket = native_control::is_control(frame_type)
                            || frame_type == Some("response.interrupt");
                        send_ws_error(
                            &control,
                            if needs_socket { "native_control_unsupported" } else { "invalid_request_error" },
                            if needs_socket {
                                "native Responses controls require responses_websocket_mode = direct or raw; HTTP bridge cannot preserve the upstream socket"
                            } else { "expected response.create" },
                        )
                        .await;
                        continue;
                    }
                    // Protect the session from idle/LRU eviction for the entire create path,
                    // including cancellation and request validation before the turn task starts.
                    let mut turn_guard = Some(BridgeTurnGuard::new(
                        activity.clone(),
                        self.bridge_sessions_changed.clone(),
                    ));
                    // Cancel upstream work immediately. The gate is acquired only afterward,
                    // so a blocked downstream send cannot keep consuming account usage.
                    let generation = active_generation.fetch_add(1, Ordering::AcqRel) + 1;
                    if let Some(turn) = active_turn.take() {
                        turn.cancel().await;
                    }
                    // Do not begin replacement delivery until any already-started old send
                    // has either completed or hit its bounded writer timeout.
                    let delivery = delivery_gate.lock().await;
                    drop(delivery);
                    let turn_outbound = BridgeSender {
                        sender: outbound.clone(),
                        generation,
                    };
                    if frame.get("generate").and_then(serde_json::Value::as_bool) == Some(false) {
                        for warmup in warmup_frames(&frame) {
                            if !turn_outbound.send(Message::Text(warmup.into())).await {
                                break;
                            }
                        }
                        continue;
                    }
                    let Some(object) = frame.as_object_mut() else {
                        continue;
                    };
                    let routing_previous_response_id = object
                        .get("previous_response_id")
                        .and_then(serde_json::Value::as_str)
                        .filter(|value| !value.is_empty())
                        .map(str::to_owned);
                    if let Some(anchor) = routing_previous_response_id.as_deref() {
                        let (cached, _cached_memory) = crate::memory::measure(false, || {
                            continuation.lock().expect("bridge continuation").clone()
                        });
                        let Some(cached) = cached.filter(|cached| cached.response_id == anchor)
                        else {
                            let error = previous_response_not_found_error();
                            send_ws_http_error(
                                &turn_outbound,
                                StatusCode::BAD_REQUEST,
                                error["error"].clone(),
                                &hyper::HeaderMap::new(),
                            )
                            .await;
                            continue;
                        };
                        let Some(delta) = object
                            .get("input")
                            .and_then(serde_json::Value::as_array)
                            .cloned()
                        else {
                            send_ws_error(
                                &turn_outbound,
                                "invalid_request_error",
                                "incremental response.create input must be an array",
                            )
                            .await;
                            continue;
                        };
                        let input = match materialize_http_bridge_continuation(cached, delta) {
                            Ok(input) => input,
                            Err(message) => {
                                send_ws_error(&turn_outbound, "invalid_request_error", message)
                                    .await;
                                continue;
                            }
                        };
                        object.insert("input".into(), serde_json::Value::Array(input));
                        object.remove("previous_response_id");
                    }
                    object.remove("type");
                    object.insert("stream".into(), serde_json::Value::Bool(true));
                    let (request_input, request_memory) = crate::memory::measure(false, || {
                        object
                            .get("input")
                            .and_then(serde_json::Value::as_array)
                            .cloned()
                            .unwrap_or_default()
                    });
                    let body = match serde_json::to_vec(&frame) {
                        Ok(body) => bytes::Bytes::from(body),
                        Err(error) => {
                            send_ws_error(
                                &turn_outbound,
                                "invalid_request_error",
                                &error.to_string(),
                            )
                            .await;
                            continue;
                        }
                    };
                    // The serialized HTTP body owns its bytes. Reuse the parsed
                    // frame for retry analysis rather than retaining another tree.
                    let mut retry_frame = frame;
                    retry_frame["type"] = serde_json::Value::String("response.create".into());
                    if let Some(anchor) = &routing_previous_response_id {
                        retry_frame["previous_response_id"] =
                            serde_json::Value::String(anchor.clone());
                    }
                    let request_input = HttpBridgeInput::measured(request_input, request_memory);
                    let app = self.clone();
                    let listener = listener.clone();
                    let path = path.clone();
                    let headers = headers.clone();
                    let outbound = turn_outbound;
                    let fatal = fatal_tx.clone();
                    let continuation = continuation.clone();
                    let body_memory = crate::memory::Reservation::turn_bytes(body.len());
                    let turn_guard = turn_guard.take().expect("response.create turn guard");
                    active_turn = self
                        .spawn_tracked_task(async move {
                            let _memory = body_memory;
                            let _turn_guard = turn_guard;
                            app.run_http_bridge_turn(
                                headers,
                                &listener,
                                path,
                                body,
                                routing_previous_response_id,
                                request_input,
                                HttpBridgeRetryFrame {
                                    value: retry_frame,
                                    _memory: frame_memory,
                                },
                                &outbound,
                                &continuation,
                                &fatal,
                            )
                            .await;
                        })
                        .await;
                    if active_turn.is_none() {
                        break;
                    }
                }
                Message::Binary(_) => {
                    send_ws_error(
                        &control,
                        "invalid_request_error",
                        "Responses WebSocket accepts JSON text frames only",
                    )
                    .await;
                }
                Message::Pong(_) | Message::Frame(_) => {}
            }
        }
        if let Some(turn) = active_turn {
            turn.cancel().await;
        }
        drop(control);
        drop(outbound);
        if let Some(writer_task) = writer.take() {
            writer_task.wait_timeout(Duration::from_secs(6)).await;
        }
        match read_error {
            Some(error) => anyhow::bail!("Responses WebSocket bridge failed: {error}"),
            None => Ok(()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_http_bridge_turn(
        self: &Arc<Self>,
        mut headers: hyper::HeaderMap,
        listener: &ListenerConfig,
        path: String,
        body: bytes::Bytes,
        mut routing_previous_response_id: Option<String>,
        request_input: HttpBridgeInput,
        retry_frame: HttpBridgeRetryFrame,
        outbound: &BridgeSender,
        continuation: &Arc<StdMutex<Option<HttpBridgeContinuation>>>,
        fatal: &mpsc::UnboundedSender<String>,
    ) {
        // Context validation can read storage or refresh credentials. Keep it
        // inside the cancellable turn and its original dispatch deadline.
        let mut dispatch_deadline = tokio::time::Instant::now() + RESPONSES_MISSING_CREATED_TIMEOUT;
        let retry_view = match tokio::time::timeout_at(
            dispatch_deadline,
            self.context_routing_view(&retry_frame.value, listener, &headers),
        )
        .await
        {
            Ok(Ok(view)) => view,
            Ok(Err(_)) => {
                send_ws_error(outbound, "context_result_invalid", "invalid context result").await;
                return;
            }
            Err(_) => {
                send_ws_nonretryable_liveness_error(
                    outbound,
                    HttpBridgeLivenessFailure::MissingResponseCreated,
                )
                .await;
                return;
            }
        };
        let bridge_replayable = analyze_response_create(&retry_view, ProtocolLimits::default())
            .is_ok_and(|analysis| {
                !analysis.has_file_references
                    && !analysis.has_nonportable_state
                    && (analysis.previous_response_id.is_none()
                        || analysis.full_resend == websocket_protocol::FullResendSafety::Eligible)
            });
        drop(retry_view);
        drop(retry_frame);
        let dispatch = Arc::new(StdMutex::new(BridgeDispatchState {
            cross_account_safe: bridge_replayable,
            ..BridgeDispatchState::default()
        }));
        let mut fallback: Option<HttpBridgeRetry> = None;
        let mut retry_used = false;
        let mut accepted_work = false;
        loop {
            let replay = match ReplayBody::from_bytes(
                body.clone(),
                self.config.proxy.max_request_bytes,
                self.config.proxy.max_spool_bytes,
                self.stats.clone(),
            ) {
                Ok(replay) => replay,
                Err(error) => {
                    if let Some(fallback) = fallback {
                        send_bridge_retry_fallback(outbound, fallback).await;
                    } else {
                        send_ws_error(outbound, "invalid_request_error", &error.to_string()).await;
                    }
                    return;
                }
            };
            let response = match tokio::time::timeout_at(
                dispatch_deadline,
                self.handle_http_replay_with_routing_anchor(
                    headers.clone(),
                    Method::POST,
                    listener,
                    path.clone(),
                    replay,
                    HttpReplayContext {
                        previous_response_id: routing_previous_response_id.clone(),
                        lane: ServingLane::Bridge,
                        bridge_dispatch: Some(dispatch.clone()),
                    },
                ),
            )
            .await
            {
                Ok(Ok(response)) => response,
                failure => {
                    if let Some(fallback) = fallback {
                        send_bridge_retry_fallback(outbound, fallback).await;
                    } else if let Ok(Err(error)) = failure {
                        send_ws_error(outbound, "proxy_error", &error.to_string()).await;
                    } else {
                        send_ws_nonretryable_liveness_error(
                            outbound,
                            HttpBridgeLivenessFailure::MissingResponseCreated,
                        )
                        .await;
                    }
                    return;
                }
            };
            if let Some(original) = fallback.take()
                && (!response.status().is_success()
                    || response
                        .extensions()
                        .get::<SelectedAccount>()
                        .is_none_or(|selected| selected.account == original.account))
            {
                // No replacement stream was established. Preserve the original
                // rejection, including its original ID and sequence when present.
                send_bridge_retry_fallback(outbound, original).await;
                return;
            }
            let close_for_inbound_auth = response.status() == StatusCode::UNAUTHORIZED
                && response
                    .extensions()
                    .get::<SelectedAccount>()
                    .is_some_and(|selected| {
                        matches!(
                            self.config.accounts.get(&selected.account),
                            Some(crate::config::AccountConfig::Inbound)
                        )
                    });
            let retry_policy = {
                let dispatch = dispatch.lock().expect("bridge dispatch");
                HttpBridgeRetryPolicy {
                    allowed: !retry_used && dispatch.attempts < 2 && dispatch.cross_account_safe,
                    accepted_work,
                }
            };
            let pump_result = pump_http_response_to_websocket(
                response,
                outbound,
                self,
                request_input.clone(),
                continuation,
                dispatch_deadline,
                RESPONSES_UPSTREAM_IDLE_TIMEOUT,
                retry_policy,
            )
            .await;
            if close_for_inbound_auth {
                let _ = outbound.send(Message::Close(Some(
                    tokio_tungstenite::tungstenite::protocol::CloseFrame {
                        code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Policy,
                        reason: "inbound credentials rejected; reconnect required".into(),
                    },
                ))).await;
                let _ = fatal
                    .send("inbound credentials rejected; downstream reconnect required".into());
                return;
            }
            match pump_result {
                Ok(Some(retry)) => {
                    dispatch.lock().expect("bridge dispatch").excluded_account =
                        Some(retry.account.clone());
                    accepted_work |= retry.accepted_work;
                    fallback = Some(retry);
                    retry_used = true;
                    // The bridge already materialized this response anchor, and
                    // the gate proved that no independent hard owner remains.
                    routing_previous_response_id = None;
                    strip_direct_session_headers(&mut headers);
                    dispatch_deadline =
                        tokio::time::Instant::now() + RESPONSES_MISSING_CREATED_TIMEOUT;
                }
                Ok(None) => return,
                Err(failure) => {
                    if let Some(liveness) = failure.liveness {
                        send_ws_nonretryable_liveness_error(outbound, liveness).await;
                    } else if failure.delivery_failed {
                        let _ = fatal.send(failure.error.to_string());
                    } else if failure.delivered_event || failure.accepted_work {
                        let _ = outbound.send(Message::Close(Some(
                            tokio_tungstenite::tungstenite::protocol::CloseFrame {
                                code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Error,
                                reason: "upstream stream incomplete".into(),
                            },
                        ))).await;
                        let _ = fatal.send(format!(
                            "upstream stream ended after acceptance: {}",
                            failure.error
                        ));
                    } else {
                        send_ws_error(
                            outbound,
                            "websocket_protocol_error",
                            &failure.error.to_string(),
                        )
                        .await;
                    }
                    return;
                }
            }
        }
    }

    async fn route_websocket_frame(
        &self,
        listener: &ListenerConfig,
        headers: &hyper::HeaderMap,
        replay: &ReplayBody,
        preferred_account: Option<&str>,
    ) -> Result<WebSocketFrameRoute> {
        if replay.file_ids_overflow() {
            anyhow::bail!("request contains more than 32 distinct file references")
        }
        let pool = self.pool(listener)?;
        let affinity_values = metadata::affinity_values(
            headers,
            replay.thread_id(),
            replay.previous_response_id(),
            replay.prompt_cache_key(),
            replay.file_ids(),
        );
        if !pool.model_accounts.is_empty() && !replay.model_scan_complete() {
            anyhow::bail!("request model could not be inspected within routing limits")
        }
        let affinity_keys: Vec<_> = affinity_values
            .iter()
            .map(|value| (value.kind, self.router.affinity.key(&value.namespaced())))
            .collect();
        let mut hard_bound_account: Option<String> = None;
        let mut soft_key = soft_affinity_key(&self.router.affinity, &affinity_keys).await;
        let session_route = self
            .codex_session_route(
                listener,
                &affinity_values,
                replay.context_session_id(),
                soft_key.as_ref(),
            )
            .await?;
        if let Some(key) = &session_route.placement {
            soft_key = Some(key.clone());
        }
        let session_key = soft_key.clone();
        let mut hard_owner = false;
        let mut non_previous_hard_owner = false;
        let mut known_file_owners = 0usize;
        let mut missing_hard_owner = false;
        for (kind, key) in &affinity_keys {
            let binding = if *kind == metadata::AffinityKind::File {
                self.file_owners.get(key).await
            } else {
                self.router.affinity.get(key).await
            };
            let Some(binding) = binding else {
                if matches!(
                    kind,
                    metadata::AffinityKind::PreviousResponse | metadata::AffinityKind::TurnState
                ) {
                    missing_hard_owner = true;
                }
                continue;
            };
            if is_direct_hard_continuity(*kind) {
                if hard_bound_account
                    .as_ref()
                    .is_some_and(|account| account != &binding.account_id)
                {
                    anyhow::bail!("request continuity keys resolve to different accounts")
                }
                hard_owner = true;
                non_previous_hard_owner |= *kind != metadata::AffinityKind::PreviousResponse;
                hard_bound_account = Some(binding.account_id.clone());
            }
            if *kind == metadata::AffinityKind::File {
                known_file_owners += 1;
            }
        }
        if known_file_owners > 0 && known_file_owners < replay.file_ids().len() {
            anyhow::bail!("some referenced files have no known account owner")
        }
        if missing_hard_owner {
            anyhow::bail!("request carries hard continuity state with no known account owner")
        }
        if let Some(account) = model_account_pin(pool, replay) {
            if hard_bound_account
                .as_ref()
                .is_some_and(|owner| owner != account)
            {
                anyhow::bail!("configured account pin conflicts with request continuity owner")
            }
            hard_bound_account = Some(account.to_owned());
            hard_owner = true;
            non_previous_hard_owner = true;
        }
        session_route.check_owner(hard_bound_account.as_deref())?;
        if let Some(account) = &session_route.assigned {
            hard_bound_account = Some(account.clone());
            hard_owner = true;
            non_previous_hard_owner = true;
        }
        let selection = if let Some(account) = &hard_bound_account {
            self.router
                .select_exact(pool, account)
                .await
                .context("required continuity account is unavailable")?
        } else if soft_key.is_some() {
            self.router
                .select(&listener.pool, pool, soft_key, None)
                .await
                .context("no eligible account for fresh direct WebSocket frame")?
        } else if let Some(account) = preferred_account {
            self.router
                .select_preferred(&listener.pool, pool, account)
                .await
                .context("no eligible account for fresh direct WebSocket frame")?
        } else {
            self.router
                .select(&listener.pool, pool, None, None)
                .await
                .context("no eligible account")?
        };
        if let Some(key) = &session_key {
            self.router.note_session(key, &selection.account_id).await;
        }
        let mut soft_keys = Vec::new();
        if !hard_owner && let Some(key) = &session_route.placement {
            soft_keys.push(key.clone());
        }
        for (kind, key) in &affinity_keys {
            if let Some(key) = affinity_bind_key(*kind, key, hard_owner) {
                soft_keys.push(key);
            }
        }
        Ok(WebSocketFrameRoute {
            account_id: selection.account_id.clone(),
            account_generation: selection.account_generation,
            selection_seq: selection.seq,
            selection_bound: selection.bound,
            hard_owner,
            non_previous_hard_owner,
            soft_keys,
            session_route,
        })
    }

    /// Direct-connect variant carrying the stamped selection generation. Use this whenever a
    /// [`WebSocketFrameRoute`] or [`Selection`] is available so epoch drift aborts the wire
    /// instead of sending stale. The `expected_generation = None` form of
    /// [`Self::connect_direct_upstream_with_timeout`] is reserved for tests and same-account
    /// reconnects that stamp the pre-resolve epoch explicitly at the call site.
    async fn connect_direct_upstream_with_selection(
        &self,
        route: &WebSocketFrameRoute,
        path: &str,
        inbound_headers: &hyper::HeaderMap,
        clear_session_state: bool,
    ) -> Result<DirectUpstream> {
        tracing::debug!(
            selected = route.account_id,
            selected_epoch = route.account_generation,
            selection_seq = route.selection_seq,
            selection_bound = route.selection_bound,
            "direct connect using stamped selection"
        );
        self.connect_direct_upstream_with_timeout(
            &route.account_id,
            Some(route.account_generation),
            path,
            inbound_headers,
            clear_session_state,
            RESPONSES_DIRECT_CONNECT_TIMEOUT,
        )
        .await
    }

    async fn connect_direct_upstream_with_timeout(
        &self,
        account: &str,
        expected_generation: Option<u64>,
        path: &str,
        inbound_headers: &hyper::HeaderMap,
        clear_session_state: bool,
        connect_timeout: Duration,
    ) -> Result<DirectUpstream> {
        for attempt in 0..2 {
            // Rebuild-or-bail (fix1): resolve + revalidate FIRST; the upstream Request is
            // built fresh below only after the fence passes. The old shape cloned
            // inbound headers into the Request before `resolve`, letting a stale pick's
            // headers reach the wire after a mid-resolve flip.
            let resolve_started = Instant::now();
            let credentials = self
                .auth
                .resolve(&self.config.accounts[account], inbound_headers)
                .await?;
            let resolve_elapsed = resolve_started.elapsed();
            if let Err(reason) = self
                .router
                .validate_account_wirable(account, expected_generation)
                .await
            {
                let wired_generation = self.router.current_generation(account).await;
                warn!(
                    selected = account,
                    selected_epoch = expected_generation.unwrap_or(u64::MAX),
                    current_epoch = wired_generation,
                    reason = reason.to_string(),
                    resolve_elapsed_ms = resolve_elapsed.as_millis() as u64,
                    "selected vs wired mismatch: aborting stale direct connect"
                );
                anyhow::bail!("selected direct account changed during credential resolution");
            }
            if resolve_elapsed > SLOW_CREDENTIAL_RESOLVE_THRESHOLD {
                let wired_generation = self.router.current_generation(account).await;
                warn!(
                    selected = account,
                    selected_epoch = expected_generation.unwrap_or(u64::MAX),
                    current_epoch = wired_generation,
                    resolve_elapsed_ms = resolve_elapsed.as_millis() as u64,
                    slow_threshold_ms = SLOW_CREDENTIAL_RESOLVE_THRESHOLD.as_millis() as u64,
                    "selected vs wired: slow direct credential resolve before wire"
                );
            }
            let uri = self.upstream_uri(path, false)?;
            let mut upstream_req = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .body(empty_body())?;
            *upstream_req.headers_mut() = inbound_headers.clone();
            upstream_req.headers_mut().remove(HOST);
            if clear_session_state {
                strip_direct_session_headers(upstream_req.headers_mut());
            }
            // These sockets parse frames without extension support, including on reconnect.
            upstream_req.headers_mut().remove(SEC_WEBSOCKET_EXTENSIONS);
            normalize_websocket_beta(upstream_req.headers_mut(), path);
            apply_credentials(upstream_req.headers_mut(), credentials.clone())?;
            self.router.begin(account).await;
            if let Err(error) = self
                .auth
                .ensure_bearer_usable(&self.config.accounts[account], &credentials)
            {
                self.router.end(account).await;
                return Err(error);
            }
            let connect_deadline = tokio::time::Instant::now() + connect_timeout;
            let mut response = match tokio::time::timeout_at(
                connect_deadline,
                self.upgrade_client.request(upstream_req),
            )
            .await
            {
                Ok(Ok(response)) => response,
                Ok(Err(error)) => {
                    self.router.end(account).await;
                    return Err(error.into());
                }
                Err(_) => {
                    self.router.end(account).await;
                    anyhow::bail!("upstream WebSocket handshake response timed out")
                }
            };
            if response.status() == StatusCode::SWITCHING_PROTOCOLS {
                if !selected_subprotocol_is_offered(inbound_headers, response.headers()) {
                    self.router.end(account).await;
                    anyhow::bail!("upstream selected an unoffered WebSocket subprotocol")
                }
                let upgrade =
                    tokio::time::timeout_at(connect_deadline, hyper::upgrade::on(&mut response))
                        .await;
                match upgrade {
                    Ok(Ok(upgraded)) => {
                        return Ok(DirectUpstream {
                            socket: WebSocketStream::from_raw_socket(
                                TokioIo::new(upgraded),
                                Role::Client,
                                None,
                            )
                            .await,
                            credentials,
                        });
                    }
                    Ok(Err(error)) => {
                        self.router.end(account).await;
                        return Err(error.into());
                    }
                    Err(_) => {
                        self.router.end(account).await;
                        anyhow::bail!("upstream WebSocket protocol upgrade timed out")
                    }
                }
            }
            let (response, inspection) = inspect_rejection_body(response).await?;
            let capacity = inspection.failure == Some(FailureKind::Capacity);
            let status = response.status();
            self.router.end(account).await;
            if capacity {
                self.router.capacity_failure(account).await;
            }
            if !capacity && status == StatusCode::UNAUTHORIZED && attempt == 0 {
                match self
                    .auth
                    .force_refresh(&self.config.accounts[account], &credentials)
                    .await
                {
                    Ok(Some(_)) => {
                        // 401-continue fence (fix1): the refresh await is a dispatch gap.
                        // Re-check before rebuilding; never reuse a stale direct account.
                        if let Err(reason) = self
                            .router
                            .validate_account_wirable(account, expected_generation)
                            .await
                        {
                            warn!(
                                selected = account,
                                reason = reason.to_string(),
                                "selected vs wired mismatch: aborting stale direct 401 retry"
                            );
                            anyhow::bail!(
                                "selected direct account changed during credential refresh"
                            );
                        }
                        continue;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        warn!(account, %error, "direct WebSocket credential refresh failed")
                    }
                }
            }
            self.record_rejection_health(
                account,
                status,
                response.headers(),
                &inspection,
                &credentials,
            )
            .await;
            if rejection_account_health(status, &inspection).is_none()
                && !capacity
                && status == StatusCode::UNAUTHORIZED
                && matches!(
                    self.config.accounts[account],
                    crate::config::AccountConfig::CodexHome { .. }
                )
            {
                self.reject_account_bearer(account, &credentials).await;
            }
            anyhow::bail!("upstream WebSocket handshake failed with {status}")
        }
        unreachable!()
    }

    /// Apply [`rejection_account_health`] to the router. Every dispatch lane records account
    /// health through this, so a lane cannot quietly grow its own rule.
    async fn record_rejection_health(
        &self,
        account: &str,
        status: StatusCode,
        headers: &hyper::HeaderMap,
        inspection: &RejectionInspection,
        credentials: &Credentials,
    ) {
        match rejection_account_health(status, inspection) {
            Some(FailureKind::Quota) => {
                self.router
                    .quota_failure_for_owner(account, headers, &credentials.quota_owner())
                    .await;
            }
            Some(FailureKind::Transient) => self.router.soft_failure(account).await,
            _ => {}
        }
    }

    async fn run_responses_direct(
        self: &Arc<Self>,
        mut client: UpgradedWebSocket,
        upstream: DirectUpstream,
        listener: ListenerConfig,
        path: String,
        headers: hyper::HeaderMap,
        mut account: String,
    ) -> Result<()> {
        let DirectUpstream {
            socket: mut upstream,
            credentials: mut upstream_credentials,
        } = upstream;
        let mut lease = DirectAccountLease::new(self.router.clone(), account.clone());
        let mut protocol = ProtocolState::new(ProtocolLimits::default())
            .map_err(|error| anyhow::anyhow!("invalid direct protocol limits: {error:?}"))?;
        let mut turns = HashMap::<TurnId, DirectTurn>::new();
        let mut awaiting_response_created: Option<TurnId> = None;
        let mut missing_created_deadline: Option<tokio::time::Instant> = None;
        let mut upstream_idle_deadlines = HashMap::<TurnId, tokio::time::Instant>::new();
        let mut queued_creates = VecDeque::<Message>::new();
        let mut native_candidate: Option<native_control::Candidate> = None;
        let mut session = self.direct_sessions.register();
        loop {
            let idle = protocol.pending_len() == 0
                && turns.is_empty()
                && queued_creates.is_empty()
                && !protocol.requires_original_socket()
                && !native_candidate
                    .as_ref()
                    .is_some_and(|candidate| candidate.multi_agent_enabled());
            session.set_idle(idle);
            let earliest_idle_deadline = earliest_turn_deadline(&upstream_idle_deadlines);
            let lifecycle_deadline = turns
                .values()
                .filter_map(|turn| turn.lifecycle_deadline)
                .min();
            let queued_message = if awaiting_response_created.is_none() {
                queued_creates.front().cloned()
            } else {
                None
            };
            let from_queue = queued_message.is_some();
            tokio::select! {
                biased;
                // Recheck local state before consuming an eviction requested concurrently
                // with a new create. Never cancel a turn or an owned native control chain.
                _ = session.evicted(), if idle => {
                    info!("reclaiming idle direct Responses WebSocket at capacity");
                    let _ = tokio::time::timeout(
                        Duration::from_millis(250),
                        client.close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
                            code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Away,
                            reason: "idle WebSocket reclaimed for capacity".into(),
                        })),
                    ).await;
                    break;
                }
                _ = wait_for_optional_deadline(lifecycle_deadline) => {
                    let now = tokio::time::Instant::now();
                    let ready: Vec<_> = turns.iter().filter_map(|(id, turn)| {
                        turn.lifecycle_deadline.filter(|deadline| *deadline <= now).map(|_| *id)
                    }).collect();
                    for id in ready {
                        self.flush_direct_lifecycle(
                            &mut protocol, &mut turns, &mut client, &account, Some(id), true,
                        ).await?;
                    }
                }
                _ = wait_for_optional_deadline(missing_created_deadline) => {
                    native_candidate = None;
                    let close_downstream = self
                        .recover_or_settle_direct_end(
                            &mut protocol,
                            &mut turns,
                            &mut client,
                            &mut upstream,
                            &mut upstream_credentials,
                            &listener,
                            &path,
                            &headers,
                            &mut account,
                            &mut lease,
                            UpstreamEnd::MissingResponseCreatedTimeout,
                        )
                        .await?;
                    awaiting_response_created = None;
                    missing_created_deadline = None;
                    upstream_idle_deadlines.clear();
                    if close_downstream { break; }
                }
                _ = wait_for_optional_deadline(earliest_idle_deadline.map(|(_, deadline)| deadline)) => {
                    native_candidate = None;
                    let close_downstream = self
                        .recover_or_settle_direct_end(
                            &mut protocol,
                            &mut turns,
                            &mut client,
                            &mut upstream,
                            &mut upstream_credentials,
                            &listener,
                            &path,
                            &headers,
                            &mut account,
                            &mut lease,
                            UpstreamEnd::UpstreamIdleTimeout,
                        )
                        .await?;
                    awaiting_response_created = None;
                    missing_created_deadline = None;
                    upstream_idle_deadlines.clear();
                    if close_downstream { break; }
                }
                client_message = async {
                    match queued_message {
                        Some(message) => Some(Ok(message)),
                        None => client.next().await,
                    }
                } => {
                    let Some(client_message) = client_message else { break };
                    if from_queue {
                        queued_creates.pop_front();
                    }
                    let client_message = client_message.context("read downstream Responses frame")?;
                    if client_message.is_text() || client_message.is_binary() {
                        session.set_idle(false);
                    }
                    if let Message::Text(text) = &client_message {
                        let parsed = serde_json::from_str::<serde_json::Value>(text.as_str()).ok();
                        if parsed.as_ref().is_some_and(|value| value["type"] == "response.interrupt") {
                            if text.len() > self.config.proxy.max_request_bytes {
                                send_direct_error(
                                    &mut client,
                                    "native_control_limit",
                                    "native frame exceeds configured request limit",
                                ).await?;
                                continue;
                            }
                            let response_id = match native_control::interrupt_response_id(parsed.as_ref().unwrap()) {
                                Ok(id) => id,
                                Err(reason) => {
                                    send_direct_error(&mut client, "native_control_invalid", reason).await?;
                                    continue;
                                }
                            };
                            let owns_response = protocol.pending()
                                .any(|turn| turn.response_id() == Some(response_id))
                                || native_candidate.as_ref()
                                    .is_some_and(|candidate| candidate.response_id() == response_id);
                            if !owns_response {
                                send_direct_error(
                                    &mut client,
                                    "native_control_invalid",
                                    "interrupted response does not belong to this socket",
                                ).await?;
                                continue;
                            }
                            self.flush_direct_lifecycle(
                                &mut protocol, &mut turns, &mut client, &account, None, true,
                            ).await?;
                            // Pin before dispatch: an ACK can follow the terminal, and
                            // Drain intentionally permits failed or missing ACKs.
                            protocol.pin_socket();
                            upstream.send(client_message).await?;
                            continue;
                        }
                        if native_control::is_control(parsed.as_ref().and_then(|value| value.get("type")).and_then(serde_json::Value::as_str))
                            || parsed.as_ref().is_some_and(|value| native_candidate.as_ref().is_some_and(|candidate| candidate.is_result_continuation(value))) {
                            if protocol.pending_len() > 1 || awaiting_response_created.is_some() || !queued_creates.is_empty() {
                                send_direct_error(&mut client, "native_control_ambiguous", "native controls require one accepted response and no queued creates").await?;
                                continue;
                            }
                            let Some(candidate) = native_candidate.as_ref() else {
                                send_direct_error(&mut client, "native_control_no_owner", "native control requires a response accepted on this socket").await?;
                                continue;
                            };
                            if protocol.pending().any(|turn| turn.response_id() != Some(candidate.response_id())) {
                                send_direct_error(&mut client, "native_control_ambiguous", "another response remains active on this socket").await?;
                                continue;
                            }
                            if let Err(reason) = candidate.validate_control(parsed.as_ref().unwrap()) {
                                send_direct_error(&mut client, "native_control_invalid", reason).await?;
                                continue;
                            }
                            self.flush_direct_lifecycle(&mut protocol, &mut turns, &mut client, &account, None, true).await?;
                            // This transition is deliberately irreversible. The owned relay has no
                            // account selection, socket replacement, or HTTP replay path.
                            return self.run_native_control_socket(
                                &mut client, &mut upstream, &upstream_credentials, &account,
                                native_candidate.take().unwrap(), client_message,
                            ).await;
                        }
                        if parsed.as_ref().and_then(|value| value.get("type")).and_then(serde_json::Value::as_str)
                            == Some("response.create")
                        {
                            // Check the limit before admission: the queue is bounded in frame
                            // count, so an unchecked frame would let `MAX_QUEUED_DIRECT_CREATES`
                            // oversized creates accumulate uncharged to any byte budget.
                            if text.len() > self.config.proxy.max_request_bytes {
                                send_direct_error(&mut client, "invalid_request_error", "response.create exceeds configured request limit").await?;
                                continue;
                            }
                            if awaiting_response_created.is_some() {
                                if queued_creates.len() >= MAX_QUEUED_DIRECT_CREATES {
                                    send_direct_error(
                                        &mut client,
                                        "server_busy",
                                        "too many response.create frames are waiting for upstream acceptance",
                                    )
                                    .await?;
                                } else {
                                    queued_creates.push_back(client_message);
                                }
                                continue;
                            }
                            let mut value = parsed.expect("response.create was checked");
                            let routing_value = match self.context_routing_view(&value, &listener, &headers).await {
                                Ok(value) => value,
                                Err(_) => {
                                    send_direct_error(&mut client, "context_result_invalid", "invalid context result").await?;
                                    continue;
                                }
                            };
                            if self.expand_context(&mut value, &listener.pool).is_err() {
                                send_direct_error(&mut client, "context_result_invalid", "invalid context result").await?;
                                continue;
                            }
                            let client_message = Message::Text(serde_json::to_string(&value)?.into());
                            let replay = ReplayBody::from_bytes(
                                serde_json::to_vec(&routing_value)?.into(),
                                self.config.proxy.max_request_bytes,
                                self.config.proxy.max_spool_bytes,
                                self.stats.clone(),
                            )?;
                            let mut route = match self
                                .route_websocket_frame(&listener, &headers, &replay, Some(&account))
                                .await
                            {
                                Ok(route) => route,
                                Err(error) => {
                                    send_direct_error(&mut client, "continuity_error", &error.to_string()).await?;
                                    continue;
                                }
                            };
                            let rejected_socket = self.auth.ensure_bearer_usable(
                                &self.config.accounts[&account], &upstream_credentials).is_err();
                            if (protocol.pending_len() > 0 || protocol.requires_original_socket())
                                && (route.account_id != account || rejected_socket) {
                                send_direct_error(
                                    &mut client,
                                    "continuity_owner_conflict",
                                    "cannot replace the upstream socket while Responses turns or native controls own it; open a new connection",
                                )
                                .await?;
                                continue;
                            }
                            if protocol.pending_len() == 0 && (route.account_id != account || rejected_socket) {
                                let clear_session = route.account_id != account;
                                let replacement = match self
                                    .connect_direct_upstream_with_selection(
                                        &route,
                                        &path,
                                        &headers,
                                        clear_session,
                                    )
                                    .await
                                {
                                    Ok(replacement) => replacement,
                                    Err(error) => {
                                        send_direct_error(&mut client, "upstream_error", &error.to_string()).await?;
                                        continue;
                                    }
                                };
                                let _ = tokio::time::timeout(
                                    Duration::from_secs(2),
                                    upstream.close(None),
                                )
                                .await;
                                account = route.account_id.clone();
                                self.router.note_wired(&listener.pool, &account).await;
                                lease.replace_with_route(&route).await;
                                upstream = replacement.socket;
                                upstream_credentials = replacement.credentials;
                                native_candidate = None;
                            }
                            let analysis = match analyze_response_create(
                                &routing_value,
                                ProtocolLimits::default(),
                            ) {
                                Ok(analysis) => analysis,
                                Err(error) => {
                                    send_direct_error(
                                        &mut client,
                                        "invalid_request_error",
                                        &format!("response.create rejected: {error:?}"),
                                    )
                                    .await?;
                                    continue;
                                }
                            };
                            // Once turns overlap they cannot move accounts together. Release
                            // earlier metadata before admitting the next turn, preserving wire order.
                            self.flush_direct_lifecycle(
                                &mut protocol, &mut turns, &mut client, &account, None, true,
                            ).await?;
                            let turn_id = match protocol.admit_response_create(&routing_value) {
                                Ok(turn_id) => turn_id,
                                Err(error) => {
                                    send_direct_error(
                                        &mut client,
                                        "invalid_request_error",
                                        &format!("response.create rejected: {error:?}"),
                                    )
                                    .await?;
                                    continue;
                                }
                            };
                            self.record_context_dispatch(&value, &listener.pool, &account, &upstream_credentials).await?;
                            self.auth.ensure_bearer_usable(&self.config.accounts[&account], &upstream_credentials)?;
                            route.session_route.observe(&self.router.affinity, &account).await?;
                            upstream.send(client_message.clone()).await?;
                            if analysis.has_nonportable_state {
                                route.hard_owner = true;
                                route.non_previous_hard_owner = true;
                            }
                            awaiting_response_created = Some(turn_id);
                            missing_created_deadline = Some(
                                tokio::time::Instant::now() + RESPONSES_MISSING_CREATED_TIMEOUT,
                            );
                            let buffer_lifecycle = !analysis.has_file_references
                                && !analysis.has_nonportable_state
                                && !route.non_previous_hard_owner
                                && (analysis.previous_response_id.is_none()
                                    || analysis.full_resend == websocket_protocol::FullResendSafety::Eligible);
                            turns.insert(turn_id, DirectTurn {
                                inference: if value["generate"] == false {
                                    None
                                } else {
                                    self.router.start_inference(&account).await
                                },
                                route,
                                request: client_message,
                                value,
                                routing_value,
                                lifecycle: LifecycleBuffer::new(buffer_lifecycle),
                                lifecycle_deadline: None,
                            });
                            continue;
                        }
                    }
                    let closes = matches!(client_message, Message::Close(_));
                    upstream.send(client_message).await?;
                    if closes { break; }
                }
                upstream_message = upstream.next() => {
                    match upstream_message {
                        Some(Ok(message)) => {
                            if let Message::Close(frame) = &message {
                                native_candidate = None;
                                let end = UpstreamEnd::Close {
                                    code: frame.as_ref().map_or(1005, |frame| u16::from(frame.code)),
                                };
                                let close_downstream = self
                                    .recover_or_settle_direct_end(
                                        &mut protocol,
                                        &mut turns,
                                        &mut client,
                                        &mut upstream,
                                        &mut upstream_credentials,
                                        &listener,
                                        &path,
                                        &headers,
                                        &mut account,
                                        &mut lease,
                                        end,
                                    )
                                    .await?;
                                if awaiting_response_created
                                    .is_some_and(|turn_id| protocol.turn(turn_id).is_none())
                                {
                                    awaiting_response_created = None;
                                    missing_created_deadline = None;
                                } else if awaiting_response_created.is_some() {
                                    // A recoverable pre-acceptance close may replace the upstream
                                    // and replay the one safe turn. Its acknowledgement gets a new
                                    // full deadline on the replacement generation.
                                    missing_created_deadline = Some(
                                        tokio::time::Instant::now()
                                            + RESPONSES_MISSING_CREATED_TIMEOUT,
                                    );
                                }
                                upstream_idle_deadlines.clear();
                                if close_downstream {
                                    break;
                                }
                                continue;
                            }
                            let parsed = match &message {
                                Message::Text(text) => serde_json::from_str::<serde_json::Value>(text.as_str()).ok(),
                                _ => None,
                            };
                            let Some(event) = parsed else {
                                if matches!(message, Message::Text(_) | Message::Binary(_)) {
                                    self.flush_direct_lifecycle(
                                        &mut protocol, &mut turns, &mut client, &account, None, true,
                                    ).await?;
                                }
                                client.send(message).await?;
                                continue;
                            };
                            let failure = classify_terminal_event(&event);
                            if failure.kind != FailureKind::None
                                && matches!(
                                    event.get("type").and_then(serde_json::Value::as_str),
                                    Some("response.failed" | "response.incomplete" | "response.cancelled" | "error")
                                )
                                && let Some(response_id) = failure.response_id.as_deref()
                            {
                                protocol
                                    .associate_precreated_terminal_response_id(response_id)
                                    .map_err(|error| anyhow::anyhow!("associate pre-created terminal: {error:?}"))?;
                            }
                            let anchor_hint = direct_failure_anchor_hint(&protocol, &failure);
                            let failure_turns = direct_failure_turns(
                                &protocol,
                                &failure,
                                anchor_hint.as_deref(),
                            );
                            if failure.kind != FailureKind::None && failure_turns.len() == 1 {
                                let turn_id = failure_turns[0];
                                let mut replay_context = ReplayContext::from_failure(&failure);
                                replay_context.accepted_capacity_rejection = turns
                                    .get(&turn_id)
                                    .is_some_and(|turn| turn.lifecycle.permits_capacity_retry(&event));
                                if let Some((replacement, replacement_account)) = self
                                    .try_replay_direct_turn(
                                        &mut protocol,
                                        &mut turns,
                                        turn_id,
                                        failure.kind,
                                        replay_context,
                                        &listener,
                                        &path,
                                        &headers,
                                        &account,
                                        &upstream_credentials,
                                    )
                                    .await?
                                {
                                    let _ = tokio::time::timeout(
                                        Duration::from_secs(2),
                                        upstream.close(None),
                                    )
                                    .await;
                                    account = replacement_account;
                                    lease.replace(account.clone()).await;
                                    upstream = replacement.socket;
                                    upstream_credentials = replacement.credentials;
                                    native_candidate = None;
                                    awaiting_response_created = Some(turn_id);
                                    missing_created_deadline = Some(
                                        tokio::time::Instant::now()
                                            + RESPONSES_MISSING_CREATED_TIMEOUT,
                                    );
                                    upstream_idle_deadlines.clear();
                                    continue;
                                }
                            } else if failure.kind != FailureKind::None {
                                match failure.kind {
                                    FailureKind::Quota => {
                                        self.router
                                            .quota_failure_for_owner(&account, &hyper::HeaderMap::new(), &upstream_credentials.quota_owner())
                                            .await;
                                    }
                                    FailureKind::Capacity => {
                                        self.router.capacity_failure(&account).await;
                                    }
                                    FailureKind::Authentication { .. } => {
                                        self.reject_account_bearer(&account, &upstream_credentials).await;
                                    }
                                    FailureKind::Transient => {
                                        self.router.soft_failure(&account).await;
                                    }
                                    _ => {}
                                }
                            }
                            let association = protocol
                                .observe_upstream_event(&event, anchor_hint.as_deref())
                                .map_err(|error| anyhow::anyhow!("associate upstream event: {error:?}"))?;
                            // A completed turn no longer uses inference capacity, even
                            // if downstream delivery or affinity persistence is blocked.
                            if association.terminal.is_some() {
                                for id in &association.turn_ids {
                                    if let Some(turn) = turns.get_mut(id) {
                                        turn.inference.take();
                                    }
                                }
                            }
                            if association.event_type.as_deref() == Some("response.created") {
                                native_candidate = match association.turn_ids.as_slice() {
                                    [id] => turns.get(id).and_then(|turn| native_control::Candidate::new(&event, &turn.value, turn.route.soft_keys.clone())),
                                    _ => None,
                                };
                            }
                            if let Some(candidate) = native_candidate.as_mut() {
                                candidate.observe(&event);
                            }
                            if association.event_type.as_deref() == Some("response.created") {
                                for turn_id in &association.turn_ids {
                                    if awaiting_response_created == Some(*turn_id) {
                                        awaiting_response_created = None;
                                        missing_created_deadline = None;
                                        upstream_idle_deadlines.insert(
                                            *turn_id,
                                            tokio::time::Instant::now() + RESPONSES_UPSTREAM_IDLE_TIMEOUT,
                                        );
                                    }
                                }
                            }
                            refresh_turn_deadlines(
                                &mut upstream_idle_deadlines,
                                &association.turn_ids,
                                RESPONSES_UPSTREAM_IDLE_TIMEOUT,
                            );
                            if association.turn_ids.len() == 1
                                && let Message::Text(payload) = &message
                                && turns.get_mut(&association.turn_ids[0]).is_some_and(|turn| {
                                    if turn.lifecycle.retain(&event, payload.as_str()) {
                                        turn.lifecycle_deadline.get_or_insert(
                                            tokio::time::Instant::now() + LIFECYCLE_FLUSH_DELAY,
                                        );
                                        true
                                    } else { false }
                                })
                            {
                                continue;
                            }
                            self.flush_direct_lifecycle(
                                &mut protocol, &mut turns, &mut client, &account,
                                match association.turn_ids.as_slice() {
                                    [id] => Some(*id),
                                    _ => None,
                                },
                                terminal_permits_affinity(&failure),
                            ).await?;
                            if association.failure.kind == FailureKind::PreviousResponseNotFound
                                && !association.turn_ids.is_empty()
                            {
                                for turn_id in association.turn_ids {
                                    if awaiting_response_created == Some(turn_id) {
                                        awaiting_response_created = None;
                                        missing_created_deadline = None;
                                    }
                                    let response_id = protocol
                                        .turn(turn_id)
                                        .and_then(|turn| turn.response_id())
                                        .unwrap_or("");
                                    client
                                        .send(Message::Text(
                                            previous_response_not_found_event(response_id)
                                                .to_string()
                                                .into(),
                                        ))
                                        .await?;
                                    let _ = protocol.settle(turn_id, Settlement::Failed);
                                    turns.remove(&turn_id);
                                    upstream_idle_deadlines.remove(&turn_id);
                                }
                                continue;
                            }
                            if association.failure.kind == FailureKind::PreviousResponseNotFound {
                                // Never expose account-scoped continuity identifiers from an
                                // unassociated upstream miss. It may belong to another in-flight
                                // request, so keep our pending turns alive.
                                client
                                    .send(Message::Text(
                                        previous_response_not_found_error().to_string().into(),
                                    ))
                                    .await?;
                                continue;
                            }
                            if association.event_type.as_deref() == Some("response.created") {
                                for turn_id in &association.turn_ids {
                                    if let Some(turn) = turns.get(turn_id) {
                                        for key in &turn.route.soft_keys {
                                            self.router.bind(key.clone(), &account).await;
                                        }
                                    }
                                }
                            }
                            if let Some(response_id) = association.response_id.as_deref()
                                && terminal_permits_affinity(&association.failure)
                                && !association.turn_ids.is_empty()
                            {
                                let key = self.router.affinity.key(&format!("previous-response:{response_id}"));
                                self.router.bind(key, &account).await;
                                for turn_id in &association.turn_ids {
                                    if let Some(turn) = turns.get(turn_id) {
                                        for key in &turn.route.soft_keys {
                                            self.router.bind(key.clone(), &account).await;
                                        }
                                    }
                                }
                            }
                            client.send(message).await?;
                            for turn_id in &association.turn_ids {
                                protocol
                                    .mark_downstream_delivered(*turn_id, &event)
                                    .map_err(|error| anyhow::anyhow!("mark downstream event: {error:?}"))?;
                            }
                            if let Some(terminal) = association.terminal {
                                let settlement = settlement_for_terminal(terminal);
                                for turn_id in association.turn_ids {
                                    if awaiting_response_created == Some(turn_id) {
                                        awaiting_response_created = None;
                                        missing_created_deadline = None;
                                    }
                                    protocol
                                        .settle(turn_id, settlement)
                                        .map_err(|error| anyhow::anyhow!("settle direct turn: {error:?}"))?;
                                    turns.remove(&turn_id);
                                    upstream_idle_deadlines.remove(&turn_id);
                                }
                            }
                        }
                        Some(Err(error)) => {
                            native_candidate = None;
                            let close_downstream = self
                                .recover_or_settle_direct_end(
                                    &mut protocol,
                                    &mut turns,
                                    &mut client,
                                    &mut upstream,
                                    &mut upstream_credentials,
                                    &listener,
                                    &path,
                                    &headers,
                                    &mut account,
                                    &mut lease,
                                    UpstreamEnd::TransportError { process_wide: false },
                                )
                                .await?;
                            if awaiting_response_created
                                .is_some_and(|turn_id| protocol.turn(turn_id).is_none())
                            {
                                awaiting_response_created = None;
                                missing_created_deadline = None;
                            } else if awaiting_response_created.is_some() {
                                missing_created_deadline = Some(
                                    tokio::time::Instant::now()
                                        + RESPONSES_MISSING_CREATED_TIMEOUT,
                                );
                            }
                            upstream_idle_deadlines.clear();
                            if close_downstream {
                                return Err(error.into());
                            }
                        }
                        None => {
                            native_candidate = None;
                            let close_downstream = self
                                .recover_or_settle_direct_end(
                                    &mut protocol,
                                    &mut turns,
                                    &mut client,
                                    &mut upstream,
                                    &mut upstream_credentials,
                                    &listener,
                                    &path,
                                    &headers,
                                    &mut account,
                                    &mut lease,
                                    UpstreamEnd::Eof,
                                )
                                .await?;
                            if awaiting_response_created
                                .is_some_and(|turn_id| protocol.turn(turn_id).is_none())
                            {
                                awaiting_response_created = None;
                                missing_created_deadline = None;
                            } else if awaiting_response_created.is_some() {
                                missing_created_deadline = Some(
                                    tokio::time::Instant::now()
                                        + RESPONSES_MISSING_CREATED_TIMEOUT,
                                );
                            }
                            upstream_idle_deadlines.clear();
                            if close_downstream {
                                break;
                            }
                        },
                    }
                }
            }
        }
        Ok(())
    }

    /// Release only after the attempt can no longer be hidden. Capacity terminals
    /// and interrupted streams release metadata without granting success affinity.
    async fn flush_direct_lifecycle(
        &self,
        protocol: &mut ProtocolState,
        turns: &mut HashMap<TurnId, DirectTurn>,
        client: &mut UpgradedWebSocket,
        account: &str,
        only: Option<TurnId>,
        bind_affinity: bool,
    ) -> Result<()> {
        let ids: Vec<_> = protocol.pending().map(|turn| turn.id()).collect();
        for id in ids {
            if only.is_some_and(|only| only != id) {
                continue;
            }
            let Some(turn) = turns.get_mut(&id) else {
                continue;
            };
            let events = turn.lifecycle.release();
            turn.lifecycle_deadline = None;
            let keys = turn.route.soft_keys.clone();
            for event in events {
                client.send(Message::Text(event.payload.into())).await?;
                protocol
                    .mark_downstream_delivered(id, &event.value)
                    .map_err(|error| anyhow::anyhow!("mark buffered direct event: {error:?}"))?;
                if bind_affinity {
                    if let Some(response_id) = websocket_protocol::response_id(&event.value) {
                        let key = self
                            .router
                            .affinity
                            .key(&format!("previous-response:{response_id}"));
                        self.router.bind(key, account).await;
                    }
                    for key in &keys {
                        self.router.bind(key.clone(), account).await;
                    }
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_replay_direct_turn(
        &self,
        protocol: &mut ProtocolState,
        turns: &mut HashMap<TurnId, DirectTurn>,
        turn_id: TurnId,
        failure: FailureKind,
        context: ReplayContext,
        listener: &ListenerConfig,
        path: &str,
        headers: &hyper::HeaderMap,
        account: &str,
        failed_credentials: &Credentials,
    ) -> Result<Option<(DirectUpstream, String)>> {
        match failure {
            FailureKind::Quota => {
                self.router
                    .quota_failure_for_owner(
                        account,
                        &hyper::HeaderMap::new(),
                        &failed_credentials.quota_owner(),
                    )
                    .await;
            }
            FailureKind::Capacity => self.router.capacity_failure(account).await,
            FailureKind::Authentication { .. } => {
                // Rejection evidence applies even when ownership or replay gates forbid recovery.
                self.auth
                    .reject_bearer(&self.config.accounts[account], failed_credentials)
                    .await?;
            }
            FailureKind::Transient => self.router.soft_failure(account).await,
            _ => {}
        }
        let Some(turn) = turns.get(&turn_id) else {
            return Ok(None);
        };
        // Stamp the pre-await generation: any `invalidate_account` during the refresh/resolve
        // awaits below must abort the wire instead of replaying onto a stale account.
        let turn_generation = turn.route.account_generation;
        let turn_hard_owner = turn.route.hard_owner;
        let turn_non_previous_hard_owner = turn.route.non_previous_hard_owner;
        let mut plan = match protocol.replay_plan(turn_id, failure, context) {
            Ok(plan) => plan,
            Err(_) => {
                if matches!(failure, FailureKind::Authentication { .. }) {
                    self.reject_account_bearer(account, failed_credentials)
                        .await;
                }
                return Ok(None);
            }
        };
        let mut replacement_account =
            match plan.target {
                ReplayTarget::SameAccountAfterRefresh => {
                    match self
                        .auth
                        .force_refresh(&self.config.accounts[account], failed_credentials)
                        .await
                    {
                        Ok(Some(_)) => account.to_owned(),
                        Ok(None) | Err(_) => {
                            // Consume the unavailable refresh stage before moving to the explicit
                            // failover stage; otherwise the state machine would propose refresh again.
                            protocol.skip_auth_refresh_stage(turn_id).map_err(|error| {
                                anyhow::anyhow!("consume direct auth refresh stage: {error:?}")
                            })?;
                            plan = protocol.replay_plan(turn_id, failure, context).map_err(
                                |error| anyhow::anyhow!("plan direct auth failover: {error:?}"),
                            )?;
                            String::new()
                        }
                    }
                }
                ReplayTarget::AlternateAccount => String::new(),
                ReplayTarget::Unspecified if failure == FailureKind::PreviousResponseNotFound => {
                    // A safe full resend intentionally drops the stale response anchor. It can and
                    // should recover on the same account, including a one-account deployment.
                    account.to_owned()
                }
                ReplayTarget::Unspecified => String::new(),
            };
        // `None` = same-account path (fenced by the turn's stamped generation);
        // `Some` = fresh alternate selection carrying its own stamp.
        let mut replacement_selection: Option<Selection> = None;
        let mut replacement_generation: Option<u64> = (plan.target
            == ReplayTarget::SameAccountAfterRefresh
            || (plan.target == ReplayTarget::Unspecified
                && failure == FailureKind::PreviousResponseNotFound))
            .then_some(turn_generation);
        if turn_non_previous_hard_owner {
            if plan.target == ReplayTarget::AlternateAccount {
                return Ok(None);
            }
            replacement_account = account.to_owned();
            replacement_generation = Some(turn_generation);
        }
        if plan.target == ReplayTarget::AlternateAccount || replacement_account.is_empty() {
            if matches!(failure, FailureKind::Authentication { .. }) {
                self.reject_account_bearer(account, failed_credentials)
                    .await;
            }
            if turn_hard_owner && plan.mode == ReplayMode::OriginalRequest {
                return Ok(None);
            }
            let Some(selection) = self
                .router
                .select(&listener.pool, self.pool(listener)?, None, Some(account))
                .await
            else {
                return Ok(None);
            };
            replacement_generation = Some(selection.account_generation);
            replacement_account = selection.account_id.clone();
            // Keep the stamp so the replay lease carries epoch + seq end to end.
            replacement_selection = Some(selection);
        }
        let mode = plan.mode;
        let mut replacement = match self
            .connect_direct_upstream_with_timeout(
                &replacement_account,
                replacement_generation,
                path,
                headers,
                replacement_account != account
                    || mode == ReplayMode::FreshRequestWithoutPreviousResponse,
                RESPONSES_DIRECT_CONNECT_TIMEOUT,
            )
            .await
        {
            Ok(replacement) => replacement,
            Err(error) => {
                warn!(%error, account = replacement_account, "safe direct replay reconnect failed");
                if plan.target == ReplayTarget::SameAccountAfterRefresh {
                    protocol.skip_auth_refresh_stage(turn_id).map_err(|error| {
                        anyhow::anyhow!("consume failed direct auth reconnect: {error:?}")
                    })?;
                    return Box::pin(self.try_replay_direct_turn(
                        protocol,
                        turns,
                        turn_id,
                        failure,
                        context,
                        listener,
                        path,
                        headers,
                        account,
                        failed_credentials,
                    ))
                    .await;
                }
                return Ok(None);
            }
        };
        let mut replacement_lease = match &replacement_selection {
            Some(selection) => {
                DirectAccountLease::new_for_selection(self.router.clone(), selection)
            }
            None => DirectAccountLease::new(self.router.clone(), replacement_account.clone()),
        };
        let replay_value = match mode {
            ReplayMode::OriginalRequest => turn.value.clone(),
            ReplayMode::FreshRequestWithoutPreviousResponse => {
                fresh_replay_without_previous_response(
                    &turn.routing_value,
                    ProtocolLimits::default(),
                )
                .map_err(|error| anyhow::anyhow!("prepare fresh direct replay: {error:?}"))?;
                let mut value = turn.value.clone();
                value
                    .as_object_mut()
                    .context("invalid direct replay")?
                    .remove("previous_response_id");
                value
            }
        };
        let replay_message = match mode {
            ReplayMode::OriginalRequest => turn.request.clone(),
            ReplayMode::FreshRequestWithoutPreviousResponse => {
                Message::Text(serde_json::to_string(&replay_value)?.into())
            }
        };
        // Accepted retry keeps the old attempt intact until the new request is
        // sent. A reconnect/send failure must still expose its original terminal.
        if !context.accepted_capacity_rejection {
            let committed = protocol
                .prepare_replay_plan(turn_id, failure, context)
                .map_err(|error| anyhow::anyhow!("commit direct replay plan: {error:?}"))?;
            if committed != plan {
                anyhow::bail!("direct replay plan changed before commit")
            }
        }
        if let Err(error) = self
            .record_context_dispatch(
                &replay_value,
                &listener.pool,
                &replacement_account,
                &replacement.credentials,
            )
            .await
        {
            if context.accepted_capacity_rejection {
                warn!(%error, account = replacement_account, "accepted replay context dispatch refused");
                return Ok(None);
            }
            return Err(error);
        }
        if let Err(error) = self.auth.ensure_bearer_usable(
            &self.config.accounts[&replacement_account],
            &replacement.credentials,
        ) {
            if context.accepted_capacity_rejection {
                warn!(%error, account = replacement_account, "accepted replay bearer rejected before dispatch");
                return Ok(None);
            }
            return Err(error);
        }
        turn.route
            .session_route
            .observe(&self.router.affinity, &replacement_account)
            .await?;
        if let Err(error) = replacement.socket.send(replay_message.clone()).await {
            warn!(%error, account = replacement_account, "safe direct replay send failed");
            return Ok(None);
        }
        if context.accepted_capacity_rejection {
            let committed = protocol
                .prepare_replay_plan(turn_id, failure, context)
                .map_err(|error| anyhow::anyhow!("commit accepted direct replay: {error:?}"))?;
            if committed != plan {
                anyhow::bail!("direct replay plan changed before commit")
            }
        }
        if let Some(turn) = turns.get_mut(&turn_id) {
            // Every replay consumes the allowance for hiding lifecycle metadata,
            // even when the first failure happened before upstream acceptance.
            turn.lifecycle = LifecycleBuffer::new(false);
            turn.lifecycle_deadline = None;
            turn.request = replay_message;
            turn.value = replay_value;
            if turn.inference.is_some() && turn.route.account_id != replacement_account {
                turn.inference = self.router.start_inference(&replacement_account).await;
            }
            turn.route.account_id = replacement_account.clone();
            if let Some(generation) = replacement_generation {
                turn.route.account_generation = generation;
            }
            if mode == ReplayMode::FreshRequestWithoutPreviousResponse {
                if let Some(previous) = turn
                    .routing_value
                    .get("previous_response_id")
                    .and_then(serde_json::Value::as_str)
                {
                    let old_key = self
                        .router
                        .affinity
                        .key(&format!("previous-response:{previous}"));
                    turn.route.soft_keys.retain(|key| key != &old_key);
                }
                turn.routing_value
                    .as_object_mut()
                    .expect("validated response.create")
                    .remove("previous_response_id");
                turn.route.hard_owner = turn.route.non_previous_hard_owner;
            }
        }
        if replacement_account != account {
            protocol
                .reset_auth_sequence_after_account_switch(turn_id)
                .map_err(|error| anyhow::anyhow!("reset direct auth sequence: {error:?}"))?;
        }
        replacement_lease.disarm();
        Ok(Some((replacement, replacement_account)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn recover_or_settle_direct_end(
        &self,
        protocol: &mut ProtocolState,
        turns: &mut HashMap<TurnId, DirectTurn>,
        client: &mut UpgradedWebSocket,
        upstream: &mut UpgradedWebSocket,
        upstream_credentials: &mut Credentials,
        listener: &ListenerConfig,
        path: &str,
        headers: &hyper::HeaderMap,
        account: &mut String,
        lease: &mut DirectAccountLease,
        end: UpstreamEnd,
    ) -> Result<bool> {
        self.flush_direct_lifecycle(protocol, turns, client, account, None, false)
            .await?;
        let watchdog = matches!(
            end,
            UpstreamEnd::MissingResponseCreatedTimeout | UpstreamEnd::UpstreamIdleTimeout
        );
        if protocol.pending_len() == 1
            && !watchdog
            && !matches!(end, UpstreamEnd::Close { code: 1000 })
        {
            let turn_id = protocol.pending().next().expect("one pending").id();
            if let Some((replacement, replacement_account)) = self
                .try_replay_direct_turn(
                    protocol,
                    turns,
                    turn_id,
                    FailureKind::Transient,
                    ReplayContext::default(),
                    listener,
                    path,
                    headers,
                    account,
                    upstream_credentials,
                )
                .await?
            {
                let _ = tokio::time::timeout(Duration::from_secs(2), upstream.close(None)).await;
                *account = replacement_account;
                lease.replace(account.clone()).await;
                *upstream = replacement.socket;
                *upstream_credentials = replacement.credentials;
                return Ok(false);
            }
        }
        let plan = protocol.classify_upstream_end(end);
        if plan.penalize_account {
            self.router.soft_failure(account).await;
        }
        for action in plan.turns {
            let response_id = protocol
                .turn(action.turn_id)
                .and_then(|turn| turn.response_id())
                .unwrap_or("")
                .to_owned();
            match action.disposition {
                TurnEndDisposition::RejectedInput => {
                    send_direct_error(
                        client,
                        "upstream_rejected_input",
                        "upstream closed cleanly before accepting response.create",
                    )
                    .await?;
                    let _ = protocol.settle(action.turn_id, Settlement::RejectedInput);
                }
                TurnEndDisposition::StreamIncomplete => {
                    let (code, message) = match end {
                        UpstreamEnd::MissingResponseCreatedTimeout => (
                            "missing_response_created_timeout",
                            "upstream did not acknowledge response.create before the safety deadline",
                        ),
                        UpstreamEnd::UpstreamIdleTimeout => (
                            "upstream_idle_timeout",
                            "upstream response made no progress before the safety deadline",
                        ),
                        _ => (
                            "stream_incomplete",
                            "upstream stream ended before a terminal event",
                        ),
                    };
                    let payload = serde_json::json!({
                        "type":"response.failed",
                        "response":{
                            "id":response_id,
                            "status":"failed",
                            "error":{"type":"server_error","code":code,"message":message,"retryable":false}
                        }
                    });
                    client
                        .send(Message::Text(payload.to_string().into()))
                        .await?;
                    let _ = protocol.settle(action.turn_id, Settlement::Incomplete);
                }
                TurnEndDisposition::StreamIncompleteNoSynthetic => {
                    let _ = protocol.settle(action.turn_id, Settlement::Incomplete);
                }
            }
            turns.remove(&action.turn_id);
        }
        if plan.downstream == DownstreamEndAction::Close1011 || protocol.requires_original_socket()
        {
            let _ = client
                .close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
                    code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Error,
                    reason: "upstream stream incomplete".into(),
                }))
                .await;
            return Ok(true);
        }
        // Same-account reconnect fence (fix1): stamp the pre-resolve epoch so a mid-resolve
        // invalidation aborts instead of rewiring a stale account.
        let expected_generation = self.router.current_generation(account).await;
        match self
            .connect_direct_upstream_with_timeout(
                account,
                Some(expected_generation),
                path,
                headers,
                true,
                RESPONSES_DIRECT_CONNECT_TIMEOUT,
            )
            .await
        {
            Ok(replacement) => {
                let _ = tokio::time::timeout(Duration::from_secs(2), upstream.close(None)).await;
                lease.replace(account.clone()).await;
                *upstream = replacement.socket;
                *upstream_credentials = replacement.credentials;
                Ok(false)
            }
            Err(error) => {
                warn!(%error, "failed to reopen direct Responses upstream");
                let _ = client
                    .close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
                        code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Error,
                        reason: "upstream reconnect failed".into(),
                    }))
                    .await;
                Ok(true)
            }
        }
    }

    /// Tell the client when to return if an account is due back soon. A bare failure makes Codex
    /// spend its whole retry budget within seconds and abandon the turn.
    async fn no_eligible_response(&self, pool: &PoolConfig) -> Response<ProxyBody> {
        let wait = self
            .router
            .soonest_retry(pool)
            .await
            .filter(|wait| *wait <= NO_ELIGIBLE_RETRY_LIMIT);
        let Some(wait) = wait else {
            return internal_error(anyhow::anyhow!("no eligible account"));
        };
        warn!(
            retry_after_seconds = wait.as_secs(),
            "every account is temporarily blocked"
        );
        Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(CONTENT_TYPE, "application/json")
            .header("retry-after", wait.as_secs().to_string())
            .body(json_body(serde_json::json!({
                "error": {
                    "type": "no_eligible_account",
                    "message": "every account is temporarily blocked; retry later"
                }
            })))
            .expect("static no eligible account response")
    }

    async fn acquire_upgrade_slot(
        &self,
        reclaim_idle: bool,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        if let Ok(permit) = self.upgrade_slots.clone().try_acquire_owned() {
            return Some(permit);
        }
        if !reclaim_idle || !self.direct_sessions.evict_oldest_idle() {
            return None;
        }
        tokio::time::timeout(
            Duration::from_secs(2),
            self.upgrade_slots.clone().acquire_owned(),
        )
        .await
        .ok()?
        .ok()
    }

    async fn handle_upgrade(
        self: &Arc<Self>,
        mut req: Request<Incoming>,
        listener: &ListenerConfig,
        path: String,
        live_call_id: Option<String>,
    ) -> Result<Response<ProxyBody>> {
        let direct = live_call_id.is_none()
            && is_native_responses(&path)
            && (self.config.proxy.responses_websocket_mode == ResponsesWebsocketMode::Direct
                || Self::is_backend_shaped_downstream_path(req.uri().path()));
        let Some(permit) = self.acquire_upgrade_slot(direct).await else {
            return Ok(upgrade_capacity_response());
        };
        let inbound_headers = req.headers().clone();
        let pool = self.pool(listener)?;
        let forced_live = live_call_id.is_some();
        let frame_aware_direct = !forced_live
            && is_native_responses(&path)
            && self.config.proxy.responses_websocket_mode == ResponsesWebsocketMode::Direct;
        let affinity_values = metadata::affinity_values(&inbound_headers, None, None, None, &[]);
        let affinity_keys: Vec<_> = affinity_values
            .iter()
            .map(|value| (value.kind, self.router.affinity.key(&value.namespaced())))
            .collect();
        let mut bound_account: Option<String> = None;
        let mut hard_owner = false;
        if !forced_live {
            for (kind, key) in &affinity_keys {
                if !kind.is_hard_continuity() {
                    continue;
                }
                let Some(binding) = self.router.affinity.get(key).await else {
                    continue;
                };
                if bound_account
                    .as_ref()
                    .is_some_and(|account| account != &binding.account_id)
                {
                    return Ok(error_response(
                        StatusCode::CONFLICT,
                        "continuity_owner_conflict",
                        "websocket continuity keys resolve to different accounts",
                    ));
                }
                hard_owner |= if frame_aware_direct {
                    is_direct_hard_continuity(*kind)
                } else {
                    kind.is_hard_continuity()
                };
                bound_account = Some(binding.account_id);
            }
            if bound_account.is_none()
                && affinity_values
                    .iter()
                    .any(|value| value.kind == metadata::AffinityKind::TurnState)
            {
                return Ok(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "continuity_owner_unavailable",
                    "websocket carries unknown hard continuity state",
                ));
            }
        }
        let mut key = soft_affinity_key(&self.router.affinity, &affinity_keys).await;
        let session_route = if forced_live {
            crate::routing::sessions::SessionRoute::default()
        } else {
            self.codex_session_route(listener, &affinity_values, None, key.as_ref())
                .await?
        };
        if let Some(placement) = &session_route.placement {
            key = Some(placement.clone());
        }
        if !direct
            && !forced_live
            && is_native_responses(&path)
            && session_route.overridden()
            && !hard_owner
            && let Some(previous) = &session_route.previous
            && session_route.assigned.as_ref() != Some(previous)
        {
            return Ok(error_response(
                StatusCode::CONFLICT,
                "session_transport_unsupported",
                "moving an existing session requires direct or http_bridge mode so Comradex can inspect account-owned state; raw WebSockets cannot inspect continuations",
            ));
        }
        if let Err(error) =
            session_route.check_owner(bound_account.as_deref().filter(|_| hard_owner))
        {
            return Ok(error_response(
                StatusCode::CONFLICT,
                "session_owner_conflict",
                &error.to_string(),
            ));
        }
        if let Some(account) = &session_route.assigned {
            bound_account = Some(account.clone());
            hard_owner = true;
        }
        let mut selection = if let Some(call_id) = &live_call_id {
            let Some(account) = self.live_calls.account(call_id).await else {
                return Ok(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "realtime_call_binding_failed",
                    "realtime call has no valid account binding",
                ));
            };
            let Some(selection) = self.router.select_exact(pool, &account).await else {
                return Ok(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "realtime_call_binding_failed",
                    "bound realtime account is unavailable",
                ));
            };
            selection
        } else if let Some(account) = &bound_account
            && (!frame_aware_direct || hard_owner)
        {
            let Some(selection) = self.router.select_exact(pool, account).await else {
                return Ok(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "continuity_owner_unavailable",
                    "required websocket continuity account is unavailable",
                ));
            };
            selection
        } else if let Some(account) = &bound_account {
            let Some(selection) = self
                .router
                .select_preferred(&listener.pool, pool, account)
                .await
            else {
                return Ok(self.no_eligible_response(pool).await);
            };
            selection
        } else {
            let Some(selection) = self
                .router
                .select(&listener.pool, pool, key.clone(), None)
                .await
            else {
                return Ok(self.no_eligible_response(pool).await);
            };
            selection
        };
        let attempts = 2;
        for attempt in 0..attempts {
            // Dispatch-boundary fence (fix1): `select` above ran before the credential await
            // (file lock + HomeAuthLock + OAuth, up to 15s). Resolve first, revalidate the
            // stamped selection, and only then build the upstream Request. The old shape
            // cloned inbound headers into the Request *before* `resolve`, letting a stale
            // pick's headers reach the wire after a mid-resolve flip.
            let resolve_started = Instant::now();
            let credentials = self
                .auth
                .resolve(
                    &self.config.accounts[&selection.account_id],
                    &inbound_headers,
                )
                .await?;
            let resolve_elapsed = resolve_started.elapsed();
            // Fail-closed set: bound threads, hard-continuity owners, and pinned realtime
            // calls must never silently cross-account replay.
            let fail_closed = forced_live || hard_owner || selection.bound;
            if let Err(reason) = self
                .router
                .validate_selection(&selection, &listener.pool, pool)
                .await
            {
                let wired = self.router.wired_account(&listener.pool).await;
                log_stale_selection(
                    "ws-handshake",
                    &selection,
                    reason,
                    resolve_elapsed,
                    wired.as_deref(),
                );
                if fail_closed {
                    if forced_live {
                        return Ok(error_response(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "realtime_call_binding_failed",
                            "bound realtime account changed during credential resolution",
                        ));
                    }
                    return Ok(error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "continuity_owner_unavailable",
                        "selected websocket account changed during credential resolution",
                    ));
                }
                // One bounded re-select (see the HTTP dispatch fence): only the first of the
                // two attempts may consume an iteration without wiring.
                if attempt == 0 {
                    let stale = selection.account_id.clone();
                    selection = self
                        .router
                        .select(&listener.pool, pool, key.clone(), Some(&stale))
                        .await
                        .context("no alternate account")?;
                    continue;
                }
                return Ok(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "continuity_owner_unavailable",
                    "selected websocket account changed during credential resolution",
                ));
            }
            if resolve_elapsed > SLOW_CREDENTIAL_RESOLVE_THRESHOLD && !fail_closed {
                // Slow-resolve observability only (see the HTTP fence): the stamped
                // selection already passed post-resolve revalidation, so a
                // still-healthy preferred account must not be forcibly excluded. The
                // excluded re-select would come back as PreferredSuperseded on the
                // final attempt and surface as a 503 with no budget left.
                log_slow_resolve("ws-handshake", &selection, resolve_elapsed);
            }
            // Rebuild-or-bail (fix1): fresh Request per attempt, strictly after revalidation.
            self.router
                .note_wired(&listener.pool, &selection.account_id)
                .await;
            if direct {
                session_route
                    .observe_connection(&self.router.affinity, &selection.account_id)
                    .await?;
            } else {
                session_route
                    .observe(&self.router.affinity, &selection.account_id)
                    .await?;
            }
            if let Some(key) = &key {
                self.router.note_session(key, &selection.account_id).await;
            }
            let uri = self.upstream_uri(&path, live::uses_v1_origin(&path))?;
            let mut upstream_req = Request::builder()
                .method(req.method())
                .uri(uri)
                .body(empty_body())?;
            *upstream_req.headers_mut() = inbound_headers.clone();
            upstream_req.headers_mut().remove(HOST);
            if direct {
                // Do not negotiate compression that our frame parser cannot decode.
                // Raw tunnels keep the client's extension negotiation intact.
                upstream_req.headers_mut().remove(SEC_WEBSOCKET_EXTENSIONS);
            }
            normalize_websocket_beta(upstream_req.headers_mut(), &path);
            apply_credentials(upstream_req.headers_mut(), credentials.clone())?;
            self.router.begin(&selection.account_id).await;
            if let Err(error) = self
                .auth
                .ensure_bearer_usable(&self.config.accounts[&selection.account_id], &credentials)
            {
                self.router.end(&selection.account_id).await;
                return Err(error);
            }
            let mut response = match self.upgrade_client.request(upstream_req).await {
                Ok(response) => response,
                Err(error) => {
                    self.router.end(&selection.account_id).await;
                    return Err(error.into());
                }
            };
            if response.status() == StatusCode::SWITCHING_PROTOCOLS {
                if !selected_subprotocol_is_offered(&inbound_headers, response.headers()) {
                    self.router.end(&selection.account_id).await;
                    return Ok(error_response(
                        StatusCode::BAD_GATEWAY,
                        "upstream_websocket_subprotocol_mismatch",
                        "upstream selected a websocket subprotocol not offered by the client",
                    ));
                }
                for (kind, alias) in &affinity_keys {
                    if let Some(alias) = affinity_bind_key(*kind, alias, hard_owner) {
                        self.router.bind(alias, &selection.account_id).await;
                    }
                }
                if let Some(turn_state) = response
                    .headers()
                    .get("x-codex-turn-state")
                    .and_then(|value| value.to_str().ok())
                    .filter(|value| !value.is_empty())
                {
                    let alias = self
                        .router
                        .affinity
                        .key(&format!("turn-state:{turn_state}"));
                    self.router.bind(alias, &selection.account_id).await;
                }
                let client_upgrade = hyper::upgrade::on(&mut req);
                let upstream_upgrade = hyper::upgrade::on(&mut response);
                let stats = self.stats.clone();
                let router = self.router.clone();
                let account = selection.account_id.clone();
                let app = self.clone();
                let listener = listener.clone();
                let path = path.clone();
                let headers = inbound_headers.clone();
                stats.open_upgrades.fetch_add(1, Ordering::Relaxed);
                let upgrade_guard = OpenUpgradeGuard(stats.clone());
                let spawned = self
                    .spawn_tracked(async move {
                        let _upgrade_guard = upgrade_guard;
                        let _permit = permit;
                        match tokio::try_join!(client_upgrade, upstream_upgrade) {
                            Ok((client, upstream)) => {
                                if direct {
                                    let client = WebSocketStream::from_raw_socket(
                                        TokioIo::new(client),
                                        Role::Server,
                                        None,
                                    )
                                    .await;
                                    let upstream = WebSocketStream::from_raw_socket(
                                        TokioIo::new(upstream),
                                        Role::Client,
                                        None,
                                    )
                                    .await;
                                    if let Err(error) = app
                                        .run_responses_direct(
                                            client,
                                            DirectUpstream {
                                                socket: upstream,
                                                credentials: credentials.clone(),
                                            },
                                            listener,
                                            path,
                                            headers,
                                            account.clone(),
                                        )
                                        .await
                                    {
                                        warn!(error = %format!("{error:#}"), "direct Responses WebSocket ended");
                                    }
                                } else {
                                    let _ = tokio::io::copy_bidirectional(
                                        &mut TokioIo::new(client),
                                        &mut TokioIo::new(upstream),
                                    )
                                    .await;
                                    router.end(&account).await;
                                }
                            }
                            Err(e) => {
                                warn!(error = %e, "upgrade failed");
                                router.end(&account).await;
                            }
                        }
                    })
                    .await;
                if !spawned {
                    self.router.end(&selection.account_id).await;
                    anyhow::bail!("proxy is shutting down")
                }
                return Ok(map_upgrade_response(response));
            }
            self.router.end(&selection.account_id).await;
            let (response, inspection) = inspect_rejection_body(response).await?;
            let capacity = inspection.failure == Some(FailureKind::Capacity);
            if capacity {
                self.router.capacity_failure(&selection.account_id).await;
            }
            if !capacity && response.status() == StatusCode::UNAUTHORIZED && attempt == 0 {
                match self
                    .auth
                    .force_refresh(&self.config.accounts[&selection.account_id], &credentials)
                    .await
                {
                    Ok(Some(_)) => {
                        // 401-continue fence (fix1): the refresh await is another dispatch
                        // gap. Re-check before rebuilding; never blindly reuse the stale
                        // account. Bound/live work falls through to the fail-closed 401
                        // mapping below instead of retrying.
                        if self
                            .router
                            .validate_selection(&selection, &listener.pool, pool)
                            .await
                            .is_err()
                        {
                            let wired = self.router.wired_account(&listener.pool).await;
                            warn!(
                                selected = selection.account_id,
                                selected_epoch = selection.account_generation,
                                selection_seq = selection.seq,
                                wired = wired.as_deref().unwrap_or("none"),
                                "selected vs wired mismatch: aborting stale websocket 401 retry"
                            );
                        } else {
                            continue;
                        }
                    }
                    Ok(None) => {
                        self.reject_account_bearer(&selection.account_id, &credentials)
                            .await;
                    }
                    Err(error) => {
                        warn!(account = selection.account_id, %error, "websocket credential refresh failed");
                        self.reject_account_bearer(&selection.account_id, &credentials)
                            .await;
                    }
                }
            } else if !capacity && response.status() == StatusCode::UNAUTHORIZED {
                self.reject_account_bearer(&selection.account_id, &credentials)
                    .await;
            }
            let retry = inspection.permits_account_failure()
                && (is_quota_status(response.status())
                    || is_selected_gateway_failure(response.status()));
            self.record_rejection_health(
                &selection.account_id,
                response.status(),
                response.headers(),
                &inspection,
                &credentials,
            )
            .await;
            if retry && !forced_live && !hard_owner && attempt == 0 {
                let alternate = self
                    .router
                    .select(
                        &listener.pool,
                        pool,
                        key.clone(),
                        Some(&selection.account_id),
                    )
                    .await;
                if capacity && alternate.is_none() {
                    return Ok(response);
                }
                selection = alternate.context("no alternate account")?;
                for (kind, alias) in &affinity_keys {
                    if let Some(alias) = affinity_bind_key(*kind, alias, hard_owner) {
                        self.router.bind(alias, &selection.account_id).await;
                    }
                }
                continue;
            }
            if !capacity
                && response.status() == StatusCode::UNAUTHORIZED
                && matches!(
                    self.config.accounts[&selection.account_id],
                    crate::config::AccountConfig::CodexHome { .. }
                )
            {
                self.reject_account_bearer(&selection.account_id, &credentials)
                    .await;
            }
            return Ok(response);
        }
        unreachable!()
    }

    fn upstream_uri(&self, path: &str, v1_origin: bool) -> Result<Uri> {
        if !v1_origin {
            return Ok(format!(
                "{}{}",
                self.config.proxy.upstream.trim_end_matches('/'),
                path
            )
            .parse()?);
        }
        let base: Uri = self.config.proxy.upstream.parse()?;
        let scheme = base.scheme_str().context("upstream has no scheme")?;
        let authority = base.authority().context("upstream has no authority")?;
        Ok(format!("{scheme}://{authority}/v1{path}").parse()?)
    }

    fn pool(&self, listener: &ListenerConfig) -> Result<&PoolConfig> {
        self.config
            .pools
            .get(&listener.pool)
            .context("listener pool disappeared")
    }
}

fn is_authoritative_file_finalize_success(bytes: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(bytes)
        .ok()
        .and_then(|value| {
            value
                .get("status")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
        .is_some_and(|status| status.eq_ignore_ascii_case("success"))
}

fn apply_credentials(headers: &mut hyper::HeaderMap, credentials: auth::Credentials) -> Result<()> {
    headers.insert(AUTHORIZATION, credentials.authorization.parse()?);
    match credentials.account_id {
        Some(id) => {
            headers.insert("chatgpt-account-id", id.parse()?);
        }
        None => {
            headers.remove("chatgpt-account-id");
        }
    }
    Ok(())
}

fn is_upgrade(req: &Request<Incoming>) -> bool {
    req.headers()
        .get("upgrade")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}

fn normalize_websocket_beta(headers: &mut hyper::HeaderMap, path: &str) {
    let mut tokens: Vec<String> = headers
        .get("openai-beta")
        .and_then(|value| value.to_str().ok())
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|token| !token.is_empty())
                .filter(|token| !token.eq_ignore_ascii_case("responses=experimental"))
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let is_responses = path.split('?').next() == Some("/responses");
    if is_responses {
        if !tokens
            .iter()
            .any(|token| token.eq_ignore_ascii_case("responses_websockets=2026-02-06"))
        {
            tokens.push("responses_websockets=2026-02-06".to_owned());
        }
    } else {
        tokens.retain(|token| {
            !token
                .split_once('=')
                .is_some_and(|(name, _)| name.trim().eq_ignore_ascii_case("responses_websockets"))
        });
    }
    if tokens.is_empty() {
        headers.remove("openai-beta");
    } else if let Ok(value) = tokens.join(", ").parse() {
        headers.insert("openai-beta", value);
    }
}

fn strip_direct_session_headers(headers: &mut hyper::HeaderMap) {
    for name in [
        "x-codex-turn-state",
        "session_id",
        "session-id",
        "x-codex-session-id",
        "x-codex-conversation-id",
        "thread-id",
        "x-codex-parent-thread-id",
        "x-codex-turn-metadata",
    ] {
        headers.remove(name);
    }
}

fn selected_subprotocol_is_offered(
    request: &hyper::HeaderMap,
    response: &hyper::HeaderMap,
) -> bool {
    let Some(selected) = response
        .get("sec-websocket-protocol")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return true;
    };
    request
        .get("sec-websocket-protocol")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|offered| offered.split(',').any(|value| value.trim() == selected))
}

/// Whether an upstream rejection means this account should stop taking new work, and why.
///
/// One rule for all three dispatch lanes. The body classification outranks the status line:
/// a scoped refusal or a truncated inspection says nothing about the account, and capacity
/// is its own backoff recorded by the caller, which may also need to tag the response.
///
/// Deliberately independent of whether *this* request can be retried. An account whose
/// included quota is exhausted has to leave the rotation even when the request that
/// discovered it is not replayable -- a `POST /files` 429 is just as much proof as a
/// `/responses` one.
fn rejection_account_health(
    status: StatusCode,
    inspection: &RejectionInspection,
) -> Option<FailureKind> {
    if inspection.failure == Some(FailureKind::Capacity) || !inspection.permits_account_failure() {
        return None;
    }
    if is_quota_status(status) {
        return Some(FailureKind::Quota);
    }
    is_selected_gateway_failure(status).then_some(FailureKind::Transient)
}

fn is_quota_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::PAYMENT_REQUIRED
    )
}

fn is_selected_gateway_failure(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT
    )
}

fn retryable_http_status(status: StatusCode, method: &Method, path: &str) -> bool {
    if live::is_call_creation(path) {
        return false;
    }
    if is_quota_status(status) {
        return is_native_responses(path)
            || matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS);
    }
    if !is_selected_gateway_failure(status) {
        return false;
    }
    matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS) || is_native_responses(path)
}

fn is_native_responses(path: &str) -> bool {
    matches!(
        path.split('?').next().unwrap_or(path),
        "/responses" | "/responses/compact"
    )
}

fn is_models_listing(method: &Method, path: &str) -> bool {
    matches!(*method, Method::GET | Method::HEAD) && path.split('?').next() == Some("/models")
}

fn request_account_pin<'a>(
    pool: &'a PoolConfig,
    method: &Method,
    path: &str,
    replay: Option<&ReplayBody>,
) -> Option<&'a str> {
    if is_models_listing(method, path) {
        pool.models_account.as_deref()
    } else {
        replay.and_then(|replay| model_account_pin(pool, replay))
    }
}

fn model_account_pin<'a>(pool: &'a PoolConfig, replay: &ReplayBody) -> Option<&'a str> {
    replay
        .routing_model()
        .and_then(|model| pool.model_accounts.get(model))
        .or_else(|| {
            replay
                .model()
                .and_then(|model| pool.model_accounts.get(model))
        })
        .map(String::as_str)
}

fn is_legacy_compact_path(path: &str) -> bool {
    path.split('?').next() == Some("/responses/compact")
}

fn responses_path_for_legacy_compact(path: &str) -> String {
    path.strip_prefix("/responses/compact")
        .map(|suffix| format!("/responses{suffix}"))
        .unwrap_or_else(|| path.to_owned())
}

fn rewrite_legacy_compact_request(bytes: &[u8]) -> Result<bytes::Bytes> {
    let mut value: serde_json::Value =
        serde_json::from_slice(bytes).context("parse legacy compact request")?;
    let object = value
        .as_object_mut()
        .context("legacy compact request must be a JSON object")?;
    object.insert("stream".into(), serde_json::Value::Bool(true));
    object.insert("store".into(), serde_json::Value::Bool(false));
    object.remove("text");
    object.remove("tools");
    object.remove("tool_choice");
    let input = object
        .get_mut("input")
        .and_then(serde_json::Value::as_array_mut)
        .context("legacy compact request input must be an array")?;
    if !input.last().is_some_and(|item| {
        item.get("type").and_then(serde_json::Value::as_str) == Some("compaction_trigger")
    }) {
        input.push(serde_json::json!({"type":"compaction_trigger"}));
    }
    Ok(bytes::Bytes::from(serde_json::to_vec(&value)?))
}

fn mark_compaction_request(headers: &mut hyper::HeaderMap) -> Result<()> {
    let mut metadata = headers
        .get("x-codex-turn-metadata")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(value).ok()
        })
        .unwrap_or_default();
    metadata.insert(
        "request_kind".into(),
        serde_json::Value::String("compaction".into()),
    );
    headers.insert(
        "x-codex-turn-metadata",
        serde_json::to_string(&metadata)?.parse()?,
    );
    headers.remove(CONTENT_LENGTH);
    Ok(())
}

async fn map_legacy_compact_response(response: Response<ProxyBody>) -> Result<Response<ProxyBody>> {
    let (mut parts, mut body) = response.into_parts();
    let mut decoder = SseDecoder::default();
    let mut created_id = None;
    let mut completed = None;
    let mut output = Vec::<(usize, serde_json::Value)>::new();
    let mut received = 0usize;
    while let Some(frame) = next_body_frame_with_idle(
        &mut body,
        HTTP_RESPONSE_BODY_IDLE_TIMEOUT,
        "compact response body idle timeout",
    )
    .await?
    {
        let frame = frame.context("read compact response")?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        received = received
            .checked_add(data.len())
            .context("compact response length overflow")?;
        if received > RESPONSES_JSON_RESPONSE_LIMIT {
            anyhow::bail!("compact response exceeds safety limit")
        }
        for event in decoder.push(&data)? {
            capture_legacy_compact_event(event.value, &mut created_id, &mut completed, &mut output);
        }
    }
    for event in decoder.finish()? {
        capture_legacy_compact_event(event.value, &mut created_id, &mut completed, &mut output);
    }
    let completed = completed.context("compact stream ended without a terminal response")?;
    output.sort_by_key(|(index, _)| *index);
    let mut payload = serde_json::Map::new();
    payload.insert(
        "object".into(),
        serde_json::Value::String("response.compact".into()),
    );
    payload.insert(
        "id".into(),
        completed
            .get("id")
            .cloned()
            .or_else(|| created_id.map(serde_json::Value::String))
            .unwrap_or(serde_json::Value::Null),
    );
    payload.insert(
        "status".into(),
        completed
            .get("status")
            .cloned()
            .unwrap_or_else(|| serde_json::Value::String("completed".into())),
    );
    if !output.is_empty() {
        payload.insert(
            "output".into(),
            serde_json::Value::Array(output.into_iter().map(|(_, item)| item).collect()),
        );
    } else if let Some(items) = completed
        .get("output")
        .filter(|value| value.as_array().is_some_and(|items| !items.is_empty()))
    {
        payload.insert("output".into(), items.clone());
    }
    for key in ["usage", "error"] {
        if let Some(value) = completed.get(key).filter(|value| !value.is_null()) {
            payload.insert(key.into(), value.clone());
        }
    }
    let bytes = bytes::Bytes::from(serde_json::to_vec(&payload)?);
    headers::strip_hop_by_hop(&mut parts.headers);
    parts.headers.remove("content-encoding");
    parts
        .headers
        .insert(CONTENT_TYPE, "application/json".parse()?);
    parts.headers.insert(CONTENT_LENGTH, bytes.len().into());
    Ok(Response::from_parts(parts, bytes_body(bytes)))
}

fn capture_legacy_compact_event(
    event: serde_json::Value,
    created_id: &mut Option<String>,
    completed: &mut Option<serde_json::Value>,
    output: &mut Vec<(usize, serde_json::Value)>,
) {
    match event.get("type").and_then(serde_json::Value::as_str) {
        Some("response.created") => {
            if let Some(id) = event
                .get("response")
                .and_then(|response| response.get("id"))
                .and_then(serde_json::Value::as_str)
                .filter(|id| !id.is_empty())
            {
                *created_id = Some(id.to_owned());
            }
        }
        Some("response.output_item.done") => {
            if let Some(item) = event.get("item").filter(|item| item.is_object()) {
                let index = event
                    .get("output_index")
                    .and_then(serde_json::Value::as_u64)
                    .and_then(|index| usize::try_from(index).ok())
                    .unwrap_or(output.len());
                output.push((index, item.clone()));
            }
        }
        Some("response.completed" | "response.failed" | "response.incomplete") => {
            *completed = event
                .get("response")
                .filter(|value| value.is_object())
                .cloned();
        }
        _ => {}
    }
}

fn is_file_create(method: &Method, path: &str) -> bool {
    *method == Method::POST && path.split('?').next() == Some("/files")
}

fn finalized_file_id(method: &Method, path: &str) -> Option<String> {
    if *method != Method::POST {
        return None;
    }
    let path = path.split('?').next()?;
    let middle = path.strip_prefix("/files/")?.strip_suffix("/uploaded")?;
    (!middle.is_empty() && !middle.contains('/')).then(|| middle.to_owned())
}

fn is_connect_failure(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<hyper_util::client::legacy::Error>()
        .is_some_and(hyper_util::client::legacy::Error::is_connect)
}

fn is_account_neutral_connect_failure(error: &anyhow::Error) -> bool {
    is_connect_failure(error)
        // HttpConnector wraps resolver failures in its private ConnectError with this
        // fixed label; the nested io::Error has no portable kind or raw OS code.
        && (error.chain().any(|source| source.to_string() == "dns error")
            || error
                .chain()
                .filter_map(|source| source.downcast_ref::<std::io::Error>())
                .any(is_shared_network_io_error))
}

fn is_shared_network_io_error(error: &std::io::Error) -> bool {
    if matches!(
        error.kind(),
        std::io::ErrorKind::NetworkUnreachable
            | std::io::ErrorKind::HostUnreachable
            | std::io::ErrorKind::AddrNotAvailable
    ) {
        return true;
    }
    error.raw_os_error().is_some_and(|code| {
        code == libc::ENETDOWN || code == libc::ENETUNREACH || code == libc::EHOSTUNREACH
    })
}

struct RejectionInspection {
    failure: Option<FailureKind>,
    complete: bool,
}

impl RejectionInspection {
    fn permits_account_failure(&self) -> bool {
        // A truncated inspection cannot rule out a scoped refusal later in
        // the body. Forward it without guessing at account health or replay.
        self.complete && self.failure != Some(FailureKind::ScopedQuota)
    }
}

/// Inspect a bounded rejection prefix before interpreting its HTTP status. Replay every
/// frame unchanged, including trailers and any read error, to the downstream body.
async fn inspect_rejection_body(
    response: Response<Incoming>,
) -> Result<(Response<ProxyBody>, RejectionInspection)> {
    if response.status().is_success()
        || matches!(
            response.status(),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        )
    {
        return Ok((
            map_http_response(response),
            RejectionInspection {
                failure: None,
                complete: true,
            },
        ));
    }
    if response
        .headers()
        .get("content-encoding")
        .is_some_and(|encoding| encoding != "identity")
    {
        // Decoding arbitrary upstream encodings is outside the inspection
        // budget. Preserve the wire body, but do not guess at its quota scope.
        return Ok((
            map_http_response(response),
            RejectionInspection {
                failure: None,
                complete: false,
            },
        ));
    }
    let (response, bytes) = buffer_rejection(response).await;
    let failure = bytes.as_ref().and_then(|bytes| {
        let mut observer = HttpResponseObserver::new(response_observer_for_content_type(None));
        observer.observe(bytes);
        observer.finish().failure.map(|failure| failure.kind)
    });
    Ok((
        response,
        RejectionInspection {
            failure,
            complete: bytes.is_some(),
        },
    ))
}

/// Read a rejection's body within the inspection budget, returning its wire bytes when they
/// arrived complete. The response still carries every frame, whatever was read.
async fn buffer_rejection(response: Response<Incoming>) -> (Response<ProxyBody>, Option<Vec<u8>>) {
    let (mut parts, mut body) = response.into_parts();
    let mut frames = std::collections::VecDeque::new();
    let mut bytes = Vec::new();
    let mut complete = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while bytes.len() <= FILE_CREATE_RESPONSE_LIMIT && frames.len() < 128 {
        let next = tokio::time::timeout_at(deadline, body.frame()).await;
        match next {
            Ok(Some(Ok(frame))) => {
                let oversized = frame.data_ref().is_some_and(|data| {
                    bytes.len().saturating_add(data.len()) > FILE_CREATE_RESPONSE_LIMIT
                });
                if !oversized && let Some(data) = frame.data_ref() {
                    bytes.extend_from_slice(data);
                }
                let terminal = frame.is_trailers() || body.is_end_stream();
                frames.push_back(Ok(frame));
                if oversized {
                    break;
                }
                if terminal {
                    complete = true;
                    break;
                }
            }
            Ok(None) => {
                complete = true;
                break;
            }
            Ok(Some(Err(error))) => {
                frames.push_back(Err(std::io::Error::other(error)));
                break;
            }
            // Exhausting the inspection budget is not a transport failure. Resume
            // forwarding the untouched remaining stream under its normal body timeout.
            Err(_) => break,
        }
    }
    headers::strip_hop_by_hop(&mut parts.headers);
    let response = Response::from_parts(
        parts,
        ReplayedIncoming {
            frames,
            inner: incoming_body(body),
        }
        .boxed(),
    );
    (response, complete.then_some(bytes))
}

struct ReplayedIncoming {
    frames: std::collections::VecDeque<std::io::Result<Frame<bytes::Bytes>>>,
    inner: ProxyBody,
}

impl Body for ReplayedIncoming {
    type Data = bytes::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<std::io::Result<Frame<bytes::Bytes>>>> {
        if let Some(frame) = self.frames.pop_front() {
            return Poll::Ready(Some(frame));
        }
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.frames.is_empty() && self.inner.is_end_stream()
    }
}

fn map_http_response(response: Response<Incoming>) -> Response<ProxyBody> {
    let (mut parts, body) = response.into_parts();
    headers::strip_hop_by_hop(&mut parts.headers);
    Response::from_parts(parts, incoming_body(body))
}

fn map_http_response_leased<B>(
    response: Response<B>,
    router: Arc<Router>,
    selection: &Selection,
    inference: Option<crate::routing::router::InferenceTurn>,
    observe_response_ids: bool,
    deferred_affinity: Vec<crate::routing::ThreadKey>,
) -> Response<ProxyBody>
where
    B: Body<Data = bytes::Bytes> + Send + Sync + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    let (mut parts, body) = response.into_parts();
    headers::strip_hop_by_hop(&mut parts.headers);
    parts.extensions.insert(SelectedAccount {
        account: selection.account_id.clone(),
        generation: selection.account_generation,
        seq: selection.seq,
    });
    let capacity_observation = parts
        .extensions
        .get::<CapacityObservation>()
        .cloned()
        .unwrap_or_default();
    parts.extensions.insert(capacity_observation.clone());
    let account = selection.account_id.clone();
    let quota_owner = parts
        .extensions
        .get::<auth::QuotaOwner>()
        .cloned()
        .unwrap_or_default();
    let response_headers = parts.headers.clone();
    let observer = observe_response_ids.then(|| {
        HttpResponseObserver::new(response_observer_for_content_type(
            parts.headers.get(CONTENT_TYPE),
        ))
    });
    Response::from_parts(
        parts,
        BodyExt::boxed(LeasedIncoming {
            inference,
            quota_owner,
            inner: body.map_err(std::io::Error::other).boxed(),
            capacity_observation,
            router,
            account: Some(account),
            observer,
            response_headers,
            deferred_affinity,
            pending_frame: None,
            pending_binding: None,
            pending_end: false,
            idle: Box::pin(tokio::time::sleep(HTTP_RESPONSE_BODY_IDLE_TIMEOUT)),
        }),
    )
}

struct LeasedIncoming {
    inference: Option<crate::routing::router::InferenceTurn>,
    quota_owner: auth::QuotaOwner,
    inner: ProxyBody,
    capacity_observation: CapacityObservation,
    router: Arc<Router>,
    account: Option<String>,
    observer: Option<HttpResponseObserver>,
    response_headers: hyper::HeaderMap,
    deferred_affinity: Vec<crate::routing::ThreadKey>,
    pending_frame: Option<Frame<bytes::Bytes>>,
    pending_binding: Option<Pin<Box<dyn Future<Output = ()> + Send + Sync>>>,
    pending_end: bool,
    idle: Pin<Box<tokio::time::Sleep>>,
}

enum HttpResponseObserverKind {
    Sse(SseDecoder),
    Json(Option<Vec<u8>>),
    /// Wire bytes, not Content-Type, select the observer. At most the small
    /// sniff prefix is retained before committing to streaming SSE or bounded
    /// JSON observation, so a mislabeled SSE never incurs full-body buffering.
    Undecided(Vec<u8>),
}

/// Canonical body observer for the HTTP lane. It defers all success-affinity
/// binds (previous-response IDs plus soft affinity keys) until the
/// body terminal confirms a non-quota outcome, and records a quota-terminal
/// classification for `quota_failure(headers)` with retry-after preserved.
struct HttpResponseObserver {
    kind: HttpResponseObserverKind,
    deferred_ids: Vec<String>,
    failure: Option<FailureClassification>,
    terminal: Option<sse::TerminalStatus>,
}

impl HttpResponseObserver {
    fn new(kind: HttpResponseObserverKind) -> Self {
        Self {
            kind,
            deferred_ids: Vec::new(),
            failure: None,
            terminal: None,
        }
    }

    fn observe(&mut self, data: &[u8]) {
        if matches!(self.kind, HttpResponseObserverKind::Sse(_)) {
            let batched = {
                let HttpResponseObserverKind::Sse(decoder) = &mut self.kind else {
                    unreachable!("checked Sse kind")
                };
                let mut batched = Vec::new();
                for slice in data.chunks(SSE_DECODE_SLICE_BYTES) {
                    match decoder.push(slice) {
                        Ok(events) => batched.extend(events),
                        Err(_) => continue,
                    };
                }
                batched
            };
            if !batched.is_empty() {
                self.observe_events(batched);
            }
            return;
        }
        if matches!(self.kind, HttpResponseObserverKind::Json(_)) {
            if let HttpResponseObserverKind::Json(json) = &mut self.kind
                && let Some(bytes) = json
            {
                if bytes.len().saturating_add(data.len()) <= RESPONSES_JSON_RESPONSE_LIMIT {
                    bytes.extend_from_slice(data);
                } else {
                    *json = None;
                }
            }
            return;
        }
        // Undecided: decide from a bounded wire prefix without holding the
        // borrow across the recursive `observe` calls below.
        let (decided, previous) = {
            let HttpResponseObserverKind::Undecided(buffered) = &mut self.kind else {
                unreachable!("checked Undecided kind")
            };
            let mut probe = buffered.clone();
            let remaining = UNKNOWN_CONTENT_SNIFF_BYTES.saturating_sub(probe.len());
            probe.extend_from_slice(&data[..data.len().min(remaining)]);
            let kind = sniffed_body_kind(&probe).or_else(|| {
                (probe.len() >= UNKNOWN_CONTENT_SNIFF_BYTES).then_some(SniffedBodyKind::Json)
            });
            let Some(kind) = kind else {
                *buffered = probe;
                return;
            };
            let previous = std::mem::take(buffered);
            (kind, previous)
        };
        self.kind = match decided {
            SniffedBodyKind::Json => HttpResponseObserverKind::Json(Some(Vec::new())),
            SniffedBodyKind::Sse => HttpResponseObserverKind::Sse(SseDecoder::default()),
        };
        self.observe(&previous);
        self.observe(data);
    }

    fn observe_events(&mut self, events: Vec<ProtocolEvent>) {
        for event in events {
            // Canonical terminal classification: unwrap `event.error OR
            // `event.response.error`, narrow `incomplete_details`, numeric
            // `status`/`status_code` fallback.
            let classification = classify_terminal_event(&event.value);
            if matches!(
                classification.kind,
                FailureKind::Quota | FailureKind::ScopedQuota | FailureKind::Capacity
            ) {
                self.failure = Some(classification);
                self.terminal = event.terminal.or(self.terminal);
                // Quota terminals never bind previous-response IDs; drop any
                // IDs buffered from earlier non-terminal events in the same
                // quota-failed body so a late quota reclassification does not
                // leave success affinity behind.
                self.deferred_ids.clear();
                continue;
            }
            if let Some(id) = response_id_from_protocol_event(event.clone())
                && !self.deferred_ids.contains(&id)
            {
                self.deferred_ids.push(id);
            }
            if event.terminal.is_some() {
                self.terminal = event.terminal;
            }
        }
    }

    fn finish(mut self) -> HttpObservedBody {
        // Collect trailing SSE events without holding the decoder borrow
        // across `observe_events(&mut self)`.
        let trailing = if matches!(self.kind, HttpResponseObserverKind::Sse(_)) {
            let HttpResponseObserverKind::Sse(decoder) = &mut self.kind else {
                unreachable!("checked Sse kind")
            };
            decoder.finish().unwrap_or_default()
        } else {
            Vec::new()
        };
        if !trailing.is_empty() {
            self.observe_events(trailing);
        }
        match &mut self.kind {
            HttpResponseObserverKind::Sse(_) => {}
            HttpResponseObserverKind::Json(json) => {
                if let Some(bytes) = json.take() {
                    let classification = serde_json::from_slice::<serde_json::Value>(&bytes)
                        .map(|value| classify_http_json_body(&value))
                        .unwrap_or_else(|_| FailureClassification {
                            kind: FailureKind::None,
                            code: None,
                            message: None,
                            response_id: None,
                        });
                    if matches!(
                        classification.kind,
                        FailureKind::Quota | FailureKind::ScopedQuota | FailureKind::Capacity
                    ) {
                        self.failure = Some(classification);
                        self.deferred_ids.clear();
                    } else {
                        self.deferred_ids = response_ids_from_json(&bytes);
                        // Record a non-quota terminal for affinity gating when
                        // the JSON body implies one.
                        if self.terminal.is_none() {
                            self.terminal = serde_json::from_slice::<serde_json::Value>(&bytes)
                                .ok()
                                .and_then(|value| {
                                    let response = value.get("response").unwrap_or(&value);
                                    match response.get("status").and_then(serde_json::Value::as_str)
                                    {
                                        Some("completed") => Some(sse::TerminalStatus::Completed),
                                        Some("failed") => Some(sse::TerminalStatus::Failed),
                                        Some("incomplete") => Some(sse::TerminalStatus::Incomplete),
                                        _ => None,
                                    }
                                });
                        }
                    }
                }
            }
            HttpResponseObserverKind::Undecided(bytes) => {
                let bytes = std::mem::take(bytes);
                let classification = serde_json::from_slice::<serde_json::Value>(&bytes)
                    .map(|value| classify_http_json_body(&value))
                    .unwrap_or_else(|_| FailureClassification {
                        kind: FailureKind::None,
                        code: None,
                        message: None,
                        response_id: None,
                    });
                if matches!(
                    classification.kind,
                    FailureKind::Quota | FailureKind::ScopedQuota | FailureKind::Capacity
                ) {
                    self.failure = Some(classification);
                } else {
                    self.deferred_ids = response_ids_from_json(&bytes);
                }
            }
        }
        HttpObservedBody {
            ids: std::mem::take(&mut self.deferred_ids),
            failure: self.failure,
            terminal: self.terminal,
        }
    }
}

struct HttpObservedBody {
    ids: Vec<String>,
    failure: Option<FailureClassification>,
    terminal: Option<sse::TerminalStatus>,
}

fn response_observer_for_content_type(
    _content_type: Option<&hyper::header::HeaderValue>,
) -> HttpResponseObserverKind {
    HttpResponseObserverKind::Undecided(Vec::new())
}

impl Body for LeasedIncoming {
    type Data = bytes::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        loop {
            if self.idle.as_mut().poll(cx).is_ready() {
                self.inference.take();
                return Poll::Ready(Some(Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "upstream response body idle timeout",
                ))));
            }
            if let Some(binding) = self.pending_binding.as_mut() {
                if binding.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                self.pending_binding = None;
                if let Some(frame) = self.pending_frame.take() {
                    return Poll::Ready(Some(Ok(frame)));
                }
                if self.pending_end {
                    self.pending_end = false;
                    return Poll::Ready(None);
                }
            }

            match Pin::new(&mut self.inner).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Err(error))) => {
                    self.inference.take();
                    return Poll::Ready(Some(Err(std::io::Error::other(error))));
                }
                Poll::Ready(Some(Ok(frame))) => {
                    self.idle
                        .as_mut()
                        .reset(tokio::time::Instant::now() + HTTP_RESPONSE_BODY_IDLE_TIMEOUT);
                    // Streaming chunks are only observed; all affinity binds
                    // are deferred until the body terminal confirms a
                    // non-quota outcome, so frames pass through without delay.
                    if let Some(data) = frame.data_ref()
                        && let Some(observer) = self.observer.as_mut()
                    {
                        observer.observe(data);
                        // The bridge may forward a terminal SSE event before
                        // the HTTP body reaches EOF.
                        if observer.terminal.is_some() {
                            self.inference.take();
                        }
                    }
                    // A Content-Length terminal arrives as the final DATA frame
                    // with `inner.is_end_stream() == true`; hyper's h1 dispatch
                    // then calls `write_body_and_end` without polling again, and
                    // trailers are terminal unconditionally. Finalizing only on
                    // the subsequent `None` would therefore skip quota/affinity.
                    // Finalize exactly once here, holding the terminal frame
                    // until the binding completes.
                    let terminal = frame.is_trailers() || self.inner.is_end_stream();
                    if !terminal {
                        return Poll::Ready(Some(Ok(frame)));
                    }
                    self.inference.take();
                    let Some(observer) = self.observer.take() else {
                        return Poll::Ready(Some(Ok(frame)));
                    };
                    let observed = observer.finish();
                    if let Some(binding) = self.finish_binding(observed) {
                        self.pending_frame = Some(frame);
                        self.pending_binding = Some(binding);
                        continue;
                    }
                    return Poll::Ready(Some(Ok(frame)));
                }
                Poll::Ready(None) => {
                    self.inference.take();
                    let Some(observer) = self.observer.take() else {
                        return Poll::Ready(None);
                    };
                    let observed = observer.finish();
                    let binding = self.finish_binding(observed);
                    if let Some(binding) = binding {
                        self.pending_end = true;
                        self.pending_binding = Some(binding);
                        continue;
                    }
                    return Poll::Ready(None);
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        // Do not report end-of-stream while finalization is outstanding.
        // Hyper's h1 dispatch ends the body without another poll once
        // `is_end_stream()` is true after DATA (and always after trailers),
        // so an unfinalized Content-Length terminal or a pending binding must
        // keep this false to force the extra poll that drives finalization.
        if self.pending_binding.is_some() || self.pending_frame.is_some() || self.pending_end {
            return false;
        }
        if self.observer.is_some() && self.inner.is_end_stream() {
            return false;
        }
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl LeasedIncoming {
    fn finish_binding(
        &self,
        observed: HttpObservedBody,
    ) -> Option<Pin<Box<dyn Future<Output = ()> + Send + Sync>>> {
        let account = self.account.clone()?;
        let quota_owner = self.quota_owner.clone();
        // Without an observer there is no deferred work; immediate
        // header-time binds (non-native paths) already ran.
        let router = self.router.clone();
        let headers = self.response_headers.clone();
        let deferred_affinity = self.deferred_affinity.clone();
        let capacity_observation = self.capacity_observation.clone();
        Some(Box::pin(async move {
            if let Some(quota) = observed.failure {
                // Late body reclassification as quota: feed
                // `quota_failure(headers)` preserving retry-after and bind
                // no success-affinity (previous-response IDs or deferred soft
                // keys). Any already-exposed turn-state retains its issuing owner.
                if quota.kind == FailureKind::Capacity {
                    if !capacity_observation.0.swap(true, Ordering::AcqRel) {
                        router.capacity_failure(&account).await;
                    }
                } else if quota.kind == FailureKind::Quota {
                    router
                        .quota_failure_for_owner(&account, &headers, &quota_owner)
                        .await;
                }
                return;
            }
            // Bind deferred success affinity only behind a non-quota
            // terminal. Normal `incomplete` (max_tokens/length/
            // content_filter) keeps `terminal == Incomplete` with affinity
            // intact; bodies without any terminal bind nothing.
            if observed.terminal.is_none() {
                return;
            }
            for response_id in observed.ids {
                let key = router
                    .affinity
                    .key(&format!("previous-response:{response_id}"));
                router.bind(key, &account).await;
            }
            for key in deferred_affinity {
                router.bind(key, &account).await;
            }
        }))
    }
}

fn response_id_from_protocol_event(event: ProtocolEvent) -> Option<String> {
    event
        .value
        .get("response")
        .and_then(|response| response.get("id"))
        .and_then(serde_json::Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

fn response_ids_from_json(bytes: &[u8]) -> Vec<String> {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(bytes) else {
        return Vec::new();
    };
    value
        .get("response")
        .unwrap_or(&value)
        .get("id")
        .and_then(serde_json::Value::as_str)
        .filter(|id| !id.is_empty())
        .map(|id| vec![id.to_owned()])
        .unwrap_or_default()
}

impl Drop for LeasedIncoming {
    fn drop(&mut self) {
        let Some(account) = self.account.take() else {
            return;
        };
        let router = self.router.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                router.end(&account).await;
            });
        }
    }
}

fn map_upgrade_response(response: Response<Incoming>) -> Response<ProxyBody> {
    let (parts, body) = response.into_parts();
    Response::from_parts(parts, incoming_body(body))
}

fn error_response(status: StatusCode, code: &str, message: &str) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(json_body(
            serde_json::json!({"error":{"type":code,"message":message}}),
        ))
        .expect("static response")
}

fn bridge_capacity_response() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header(CONTENT_TYPE, "application/json")
        .header("retry-after", "1")
        .body(json_body(serde_json::json!({
            "error": {
                "type": "at_capacity",
                "message": "Responses WebSocket bridge is at capacity; retry shortly"
            }
        })))
        .expect("static bridge capacity response")
}

fn upgrade_capacity_response() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header(CONTENT_TYPE, "application/json")
        .header("retry-after", "5")
        .body(json_body(serde_json::json!({
            "error": {
                "type": "at_capacity",
                "message": "WebSocket capacity reached; retry later"
            }
        })))
        .expect("static upgrade capacity response")
}

async fn wait_for_bridge_idle_timeout(
    activity: Arc<BridgeSessionActivity>,
    changed: Arc<Notify>,
    idle_for: Duration,
) {
    loop {
        let elapsed = activity.last_activity().elapsed();
        if activity.is_idle() && elapsed >= idle_for {
            return;
        }
        let wait = if activity.is_idle() {
            idle_for.saturating_sub(elapsed)
        } else {
            Duration::from_secs(1)
        };
        tokio::select! {
            _ = tokio::time::sleep(wait.max(Duration::from_millis(1))) => {}
            _ = changed.notified() => {}
        }
    }
}

fn internal_error(error: anyhow::Error) -> Response<ProxyBody> {
    error!(error = %error, "request failed");
    error_response(StatusCode::BAD_GATEWAY, "proxy_error", &error.to_string())
}

fn warmup_frames(frame: &serde_json::Value) -> [String; 2] {
    let created_at = chrono::Utc::now().timestamp();
    let model = frame
        .get("model")
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    let base = serde_json::json!({
        "id": "",
        "object": "response",
        "created_at": created_at,
        "model": model,
        "output": [],
    });
    [
        serde_json::json!({
            "type": "response.created",
            "sequence_number": 0,
            "response": {"id":"","object":"response","created_at":created_at,"model":model,"output":[],"status":"in_progress"}
        })
        .to_string(),
        serde_json::json!({
            "type": "response.completed",
            "sequence_number": 1,
            "response": {"id":"","object":"response","created_at":created_at,"model":base["model"],"output":[],"status":"completed"}
        })
        .to_string(),
    ]
}

async fn send_ws_error(outbound: &BridgeSender, kind: &str, message: &str) {
    let (status, retryable) = match kind {
        "server_busy" => (StatusCode::SERVICE_UNAVAILABLE, true),
        "proxy_error" | "websocket_protocol_error" => (StatusCode::BAD_GATEWAY, true),
        _ => (StatusCode::BAD_REQUEST, false),
    };
    let mut safe_headers = serde_json::Map::new();
    if kind == "server_busy" {
        safe_headers.insert("retry-after".into(), serde_json::Value::String("1".into()));
    }
    let error_type = if kind == "websocket_protocol_error" {
        "protocol_error"
    } else {
        kind
    };
    let payload = serde_json::json!({
        "type": "error",
        "status": status.as_u16(),
        "error": {"type": error_type, "code": kind, "message": message, "retryable": retryable},
        "headers": safe_headers,
    })
    .to_string();
    let _ = outbound.send(Message::Text(payload.into())).await;
}

async fn send_bridge_retry_fallback(outbound: &BridgeSender, fallback: HttpBridgeRetry) {
    for event in fallback.events {
        if !outbound.send(Message::Text(event.payload.into())).await {
            return;
        }
    }
}

async fn send_ws_nonretryable_liveness_error(
    outbound: &BridgeSender,
    failure: HttpBridgeLivenessFailure,
) {
    let payload = serde_json::json!({
        "type": "error",
        "status": StatusCode::GATEWAY_TIMEOUT.as_u16(),
        "error": {
            "type": "upstream_timeout",
            "code": failure.code(),
            "message": failure.message(),
            "retryable": false
        },
        "headers": {},
    });
    let _ = outbound
        .send(Message::Text(payload.to_string().into()))
        .await;
}

/// Status for errors that end a `response.create`. Codex only fails a stream on an `error` frame
/// that carries `status`; without one it waits out its 300s stream idle timeout. Native control
/// errors answer a side request while a turn may still be running, so they stay status-less.
fn direct_error_status(kind: &str) -> Option<StatusCode> {
    match kind {
        "server_busy" | "continuity_error" | "continuity_owner_conflict" | "upstream_error" => {
            Some(StatusCode::SERVICE_UNAVAILABLE)
        }
        "invalid_request_error" | "context_result_invalid" | "upstream_rejected_input" => {
            Some(StatusCode::BAD_REQUEST)
        }
        _ => None,
    }
}

fn direct_error_payload(kind: &str, message: &str) -> serde_json::Value {
    let mut payload = serde_json::json!({
        "type": "error",
        "error": {"type": kind, "message": message}
    });
    if let Some(status) = direct_error_status(kind) {
        payload["status"] = status.as_u16().into();
    }
    payload
}

async fn send_direct_error(
    websocket: &mut UpgradedWebSocket,
    kind: &str,
    message: &str,
) -> Result<()> {
    warn!(kind, message, "direct Responses request failed in Comradex");
    websocket
        .send(Message::Text(
            direct_error_payload(kind, message).to_string().into(),
        ))
        .await?;
    Ok(())
}

fn previous_response_not_found_event(response_id: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "response.failed",
        "response": {
            "id": response_id,
            "status": "failed",
            "error": {
                "type": "invalid_request_error",
                "code": "previous_response_not_found",
                "message": "Previous response was not found. Retrying the full request.",
                "retryable": true
            }
        }
    })
}

fn previous_response_not_found_error() -> serde_json::Value {
    serde_json::json!({
        "type": "error",
        "error": {
            "type": "invalid_request_error",
            "code": "previous_response_not_found",
            "message": "Previous response was not found. Retrying the full request."
        }
    })
}

fn direct_failure_turns(
    protocol: &ProtocolState,
    failure: &FailureClassification,
    anchor_hint: Option<&str>,
) -> Vec<TurnId> {
    if let Some(response_id) = failure.response_id.as_deref() {
        return protocol
            .pending()
            .filter(|turn| turn.response_id() == Some(response_id))
            .map(|turn| turn.id())
            .collect();
    }
    // One attribution rule, owned by the state machine. This loop used to keep its own
    // copy, which carried the same defect and could also name a different turn than the
    // one `observe_upstream_event` settles for the very same frame.
    if failure.kind == FailureKind::PreviousResponseNotFound {
        return protocol.previous_response_miss_turns(anchor_hint);
    }
    if protocol.pending_len() == 1 {
        return protocol.pending().map(|turn| turn.id()).collect();
    }
    Vec::new()
}

fn direct_failure_anchor_hint(
    protocol: &ProtocolState,
    failure: &FailureClassification,
) -> Option<String> {
    if failure.kind != FailureKind::PreviousResponseNotFound || failure.response_id.is_some() {
        return None;
    }
    let message = failure.message.as_deref().unwrap_or_default();
    let mut anchors: Vec<&str> = protocol
        .pending()
        .filter_map(|turn| turn.previous_response_id())
        .filter(|anchor| message.contains(anchor))
        .collect();
    anchors.sort_unstable();
    anchors.dedup();
    if anchors.len() == 1 {
        return Some(anchors[0].to_owned());
    }
    let mut all_anchors: Vec<&str> = protocol
        .pending()
        .filter_map(|turn| turn.previous_response_id())
        .collect();
    all_anchors.sort_unstable();
    all_anchors.dedup();
    (all_anchors.len() == 1).then(|| all_anchors[0].to_owned())
}

fn settlement_for_terminal(terminal: TerminalKind) -> Settlement {
    match terminal {
        TerminalKind::Completed => Settlement::Completed,
        TerminalKind::Failed => Settlement::Failed,
        TerminalKind::Cancelled => Settlement::Cancelled,
        TerminalKind::Incomplete => Settlement::Incomplete,
    }
}

async fn bind_response_id_from_event(app: &Arc<App>, event: &str, account: &str) {
    let Some(response_id) = serde_json::from_str::<serde_json::Value>(event)
        .ok()
        .and_then(|value| {
            value
                .get("response")
                .and_then(|response| response.get("id"))
                .and_then(serde_json::Value::as_str)
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
        })
    else {
        return;
    };
    let key = app
        .router
        .affinity
        .key(&format!("previous-response:{response_id}"));
    app.router.bind(key, account).await;
}

fn bridge_safe_headers(headers: &hyper::HeaderMap) -> serde_json::Map<String, serde_json::Value> {
    let mut safe_headers = serde_json::Map::new();
    for name in [
        "retry-after",
        "x-request-id",
        "openai-request-id",
        "openai-model",
        "x-models-etag",
        "x-reasoning-included",
        "x-codex-turn-state",
        "x-codex-primary-used-percent",
        "x-codex-secondary-used-percent",
        "x-codex-primary-window-minutes",
        "x-codex-secondary-window-minutes",
    ] {
        if let Some(value) = headers.get(name).and_then(|value| value.to_str().ok()) {
            safe_headers.insert(name.to_owned(), serde_json::Value::String(value.to_owned()));
        }
    }
    for (name, value) in headers {
        let name = name.as_str();
        if (name.starts_with("x-ratelimit-") || is_safe_codex_quota_header(name))
            && let Ok(value) = value.to_str()
        {
            safe_headers.insert(name.to_owned(), serde_json::Value::String(value.to_owned()));
        }
    }
    safe_headers
}

/// Enriches a quota-terminal payload forwarded on HTTP 200 with the upstream
/// retry-after/quota headers so downstream observes the same cooldown signal
/// that feeds `quota_failure(headers)`.
fn enrich_bridge_quota_payload(
    payload: &str,
    value: &serde_json::Value,
    headers: &hyper::HeaderMap,
) -> String {
    let Ok(mut rewritten) = serde_json::from_str::<serde_json::Value>(payload) else {
        return payload.to_owned();
    };
    let Some(object) = rewritten.as_object_mut() else {
        return payload.to_owned();
    };
    // Preserve any existing headers object, filling only missing safe entries.
    let mut merged = object
        .get("headers")
        .and_then(|headers| headers.as_object())
        .cloned()
        .unwrap_or_default();
    for (name, header) in bridge_safe_headers(headers) {
        merged.entry(name).or_insert(header);
    }
    object.insert("headers".to_owned(), serde_json::Value::Object(merged));
    // Ensure a numeric status is present for quota terminals synthesized from
    // SSE `type:error` or `response.failed/incomplete` without one.
    if object.get("status").is_none_or(serde_json::Value::is_null) {
        let numeric = value
            .get("status")
            .and_then(|status| status.as_u64())
            .or_else(|| value.get("status_code").and_then(|status| status.as_u64()));
        object.insert(
            "status".to_owned(),
            numeric
                .map(serde_json::Value::from)
                .unwrap_or_else(|| serde_json::Value::from(429)),
        );
    }
    serde_json::to_string(&rewritten).unwrap_or_else(|_| payload.to_owned())
}

#[allow(clippy::too_many_arguments)]
async fn pump_http_response_to_websocket(
    response: Response<ProxyBody>,
    outbound: &BridgeSender,
    app: &Arc<App>,
    request_input: HttpBridgeInput,
    continuation: &Arc<StdMutex<Option<HttpBridgeContinuation>>>,
    response_created_deadline: tokio::time::Instant,
    upstream_idle_timeout: Duration,
    retry_policy: HttpBridgeRetryPolicy,
) -> std::result::Result<Option<HttpBridgeRetry>, HttpBridgePumpFailure> {
    let mut capture = HttpBridgeCapture {
        quota_owner: response
            .extensions()
            .get::<auth::QuotaOwner>()
            .cloned()
            .unwrap_or_default(),
        capacity_observation: response
            .extensions()
            .get::<CapacityObservation>()
            .cloned()
            .unwrap_or_default(),
        input: request_input,
        response_id: None,
        output: Vec::new(),
        output_memory: Vec::new(),
        delivered_event: false,
        response_created: false,
        progress_events: 0,
        delivery_failed: false,
        lifecycle: LifecycleBuffer::new(retry_policy.allowed),
        retry: None,
        lifecycle_deadline: None,
    };
    let mut liveness = None;
    let mut result: Result<()> = async {
    let status = response.status();
    let response_headers = response.headers().clone();
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let (parts, mut body) = response.into_parts();
    let wired_selection = parts.extensions.get::<SelectedAccount>().cloned();
    if let Some(wired) = &wired_selection {
        // `selected vs wired` correlation for post-hoc detection: the bridge observes the
        // account that actually carried the wire, with its dispatch stamp.
        tracing::debug!(
            wired = wired.account,
            wired_epoch = wired.generation,
            selection_seq = wired.seq,
            "bridge pumping response wired by stamped selection"
        );
    }
    let selected_account = wired_selection.map(|selected| selected.account);
    if !status.is_success() {
        let bytes = match tokio::time::timeout_at(
            response_created_deadline,
            collect_proxy_body(&mut body, FILE_CREATE_RESPONSE_LIMIT),
        )
        .await
        {
            Ok(result) => result?,
            Err(_) => {
                liveness = Some(HttpBridgeLivenessFailure::MissingResponseCreated);
                anyhow::bail!("missing response.created watchdog expired")
            }
        };
        let parsed = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
        // Canonical body classification on the non-success Bridge path:
        // a quota-shaped error body (numeric 429, quota code/message)
        // feeds `quota_failure(headers)` even when the transport status is
        // not itself 429/402.
        if !matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
            && let Some(account) = selected_account.as_deref()
            && let Some(body_value) = parsed.as_ref()
        {
            let body_classification = if body_value.get("type").is_some() {
                classify_terminal_event(body_value)
            } else {
                classify_http_json_body(body_value)
            };
            if matches!(body_classification.kind, FailureKind::Quota | FailureKind::Capacity) {
                if body_classification.kind == FailureKind::Capacity {
                    if !capture.capacity_observation.0.swap(true, Ordering::AcqRel) {
                        app.router.capacity_failure(account).await;
                    }
                } else {
                    app.router.quota_failure_for_owner(account, &response_headers, &capture.quota_owner).await;
                }
            }
        }
        let error = parsed
            .as_ref()
            .and_then(|value| value.get("error"))
            .filter(|error| error.is_object())
            .cloned()
            .unwrap_or_else(|| {
                let text = String::from_utf8_lossy(&bytes);
                let text = text.trim();
                let bounded: String = text.chars().take(4096).collect();
                let message = if bounded.is_empty() {
                    format!("HTTP {status}")
                } else {
                    format!("HTTP {status}: {bounded}")
                };
                serde_json::json!({"type":"upstream_error","code":"upstream_error","message":message})
            });
        send_ws_http_error(outbound, status, error, &response_headers).await;
        return Ok(());
    }
    let header_kind = content_type
        .contains("text/event-stream")
        .then_some(SniffedBodyKind::Sse)
        .or_else(|| {
            content_type
                .contains("application/json")
                .then_some(SniffedBodyKind::Json)
        })
        .unwrap_or(SniffedBodyKind::Json);
    // Select the protocol from a bounded wire prefix even when Content-Type is
    // explicit. Intermediaries have been observed to preserve stale response
    // headers; trusting those headers can turn a valid terminal response into
    // a retryable protocol failure. The header is only the fallback when the
    // prefix remains undecidable.
    let (body_kind, initial_chunks) = match tokio::time::timeout_at(
        response_created_deadline,
        sniff_unknown_responses_body(&mut body, header_kind),
    )
    .await
    {
        Ok(result) => result?,
        Err(_) => {
            liveness = Some(HttpBridgeLivenessFailure::MissingResponseCreated);
            anyhow::bail!("missing response.created watchdog expired")
        }
    };
    if body_kind == SniffedBodyKind::Sse {
        let mut decoder = SseDecoder::default();
        for data in initial_chunks {
            if send_sse_data(
                &mut decoder,
                &data,
                outbound,
                app,
                selected_account.as_deref(),
                &mut capture,
                continuation,
                &response_headers,
            )
            .await?
            {
                return Ok(());
            }
        }
        let mut upstream_idle_deadline = capture
            .response_created
            .then(|| tokio::time::Instant::now() + upstream_idle_timeout);
        loop {
            let next_frame = tokio::select! {
                _ = wait_for_optional_deadline(capture.lifecycle_deadline) => {
                    flush_bridge_lifecycle(outbound, app, selected_account.as_deref(),
                        &mut capture, continuation, &response_headers, true).await?;
                    continue;
                }
                frame = async {
                    if capture.response_created {
                        tokio::time::timeout_at(
                            upstream_idle_deadline.expect("created response has idle deadline"),
                            body.frame(),
                        ).await
                    } else {
                        tokio::time::timeout_at(response_created_deadline, body.frame()).await
                    }
                } => frame,
            };
            let frame = match next_frame {
                Ok(Some(frame)) => frame,
                Ok(None) => break,
                Err(_) => {
                    liveness = Some(if capture.response_created {
                        HttpBridgeLivenessFailure::UpstreamIdle
                    } else {
                        HttpBridgeLivenessFailure::MissingResponseCreated
                    });
                    anyhow::bail!("Responses upstream liveness watchdog expired")
                }
            };
            let frame = frame?;
            let Ok(data) = frame.into_data() else {
                continue;
            };
            let progress_events = capture.progress_events;
            if send_sse_data(
                &mut decoder,
                &data,
                outbound,
                app,
                selected_account.as_deref(),
                &mut capture,
                continuation,
                &response_headers,
            )
            .await?
            {
                return Ok(());
            }
            if capture.progress_events != progress_events {
                upstream_idle_deadline =
                    Some(tokio::time::Instant::now() + upstream_idle_timeout);
            }
        }
        if send_protocol_events(
            decoder.finish()?,
            outbound,
            app,
            selected_account.as_deref(),
            &mut capture,
            continuation,
            &response_headers,
        )
        .await?
        {
            return Ok(());
        }
        anyhow::bail!("upstream SSE ended without a terminal event")
    }
    let bytes = match tokio::time::timeout_at(
        response_created_deadline,
        collect_proxy_body_with_initial(
            &mut body,
            initial_chunks,
            RESPONSES_JSON_RESPONSE_LIMIT,
        ),
    )
    .await
    {
        Ok(result) => result?,
        Err(_) => {
            liveness = Some(HttpBridgeLivenessFailure::MissingResponseCreated);
            anyhow::bail!("missing response.created watchdog expired")
        }
    };
    let value: serde_json::Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(json_error) if header_kind == SniffedBodyKind::Json => {
            return Err(json_error.into());
        }
        Err(_) => anyhow::bail!("successful Responses body was not valid JSON"),
    };
    let events = if value.get("type").is_some() {
        vec![ProtocolEvent::from_value(value)?]
    } else {
        let response = value.get("response").cloned().unwrap_or(value);
        responses_json_events(response)?
    };
    // Canonical classification also runs on the synthesized non-streaming
    // lifecycle: a quota-shaped `failed`/`incomplete` response feeds
    // `quota_failure(headers)` with retry-after preserved, and suppresses
    // continuation/affinity inside `send_protocol_events`.
    if !send_protocol_events(
        events,
        outbound,
        app,
        selected_account.as_deref(),
        &mut capture,
        continuation,
        &response_headers,
    )
    .await?
    {
        anyhow::bail!("successful Responses JSON produced no terminal event")
    }
    Ok(())
    }
    .await;
    if result.is_err() {
        // Buffered acceptance is still accepted work. Release it before the
        // caller chooses the nonretryable interrupted-stream settlement.
        for buffered in capture.lifecycle.release() {
            if !outbound.send(Message::Text(buffered.payload.into())).await {
                capture.delivery_failed = true;
                result = Err(anyhow::anyhow!("downstream WebSocket writer stopped"));
                break;
            }
            capture.delivered_event = true;
        }
    }
    result
        .map(|()| capture.retry.take())
        .map_err(|error| HttpBridgePumpFailure {
            error,
            delivered_event: capture.delivered_event,
            liveness,
            delivery_failed: capture.delivery_failed,
            accepted_work: retry_policy.accepted_work || capture.response_created,
        })
}

async fn send_protocol_events(
    events: Vec<ProtocolEvent>,
    outbound: &BridgeSender,
    app: &Arc<App>,
    account: Option<&str>,
    capture: &mut HttpBridgeCapture,
    continuation: &Arc<StdMutex<Option<HttpBridgeContinuation>>>,
    response_headers: &hyper::HeaderMap,
) -> Result<bool> {
    for event in events {
        // Canonical terminal classification on the Bridge path: unwrap
        // `event.error OR event.response.error` (plus narrow
        // `incomplete_details` and numeric `status`/`status_code` fallbacks
        // inside `classify_terminal_event`).
        let classification = classify_terminal_event(&event.value);
        let is_quota = classification.kind == FailureKind::Quota;
        if is_quota || classification.kind == FailureKind::Capacity {
            if let Some(account) = account {
                if is_quota {
                    app.router
                        .quota_failure_for_owner(account, response_headers, &capture.quota_owner)
                        .await;
                } else if !capture.capacity_observation.0.swap(true, Ordering::AcqRel) {
                    app.router.capacity_failure(account).await;
                }
            }
            if let Some(account) = account
                && (capture.lifecycle.permits_capacity_retry(&event.value)
                    || capture
                        .lifecycle
                        .permits_unaccepted_quota_retry(&event.value))
            {
                let mut events = capture.lifecycle.release();
                events.push(BufferedEvent {
                    payload: if is_quota {
                        enrich_bridge_quota_payload(&event.payload, &event.value, response_headers)
                    } else {
                        event.payload
                    },
                    value: event.value,
                });
                capture.retry = Some(HttpBridgeRetry {
                    account: account.to_owned(),
                    events,
                    accepted_work: capture.response_created,
                });
                return Ok(true);
            }
        }
        // Watchdogs and output capture observe upstream progress immediately;
        // downstream acceptance can be delayed until this attempt commits.
        capture.observe(&event.value);
        if capture.lifecycle.retain(&event.value, &event.payload) {
            capture
                .lifecycle_deadline
                .get_or_insert(tokio::time::Instant::now() + LIFECYCLE_FLUSH_DELAY);
            continue;
        }
        let permits_affinity = terminal_permits_affinity(&classification);
        flush_bridge_lifecycle(
            outbound,
            app,
            account,
            capture,
            continuation,
            response_headers,
            permits_affinity,
        )
        .await?;
        let terminal = event.terminal.is_some();
        deliver_bridge_event(
            event,
            outbound,
            app,
            account,
            capture,
            continuation,
            response_headers,
            permits_affinity,
        )
        .await?;
        if terminal {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn flush_bridge_lifecycle(
    outbound: &BridgeSender,
    app: &Arc<App>,
    account: Option<&str>,
    capture: &mut HttpBridgeCapture,
    continuation: &Arc<StdMutex<Option<HttpBridgeContinuation>>>,
    response_headers: &hyper::HeaderMap,
    permits_affinity: bool,
) -> Result<()> {
    capture.lifecycle_deadline = None;
    for buffered in capture.lifecycle.release() {
        let mut event = ProtocolEvent::from_value(buffered.value)?;
        event.payload = buffered.payload;
        deliver_bridge_event(
            event,
            outbound,
            app,
            account,
            capture,
            continuation,
            response_headers,
            permits_affinity,
        )
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn deliver_bridge_event(
    event: ProtocolEvent,
    outbound: &BridgeSender,
    app: &Arc<App>,
    account: Option<&str>,
    capture: &mut HttpBridgeCapture,
    continuation: &Arc<StdMutex<Option<HttpBridgeContinuation>>>,
    response_headers: &hyper::HeaderMap,
    permits_affinity: bool,
) -> Result<()> {
    let classification = classify_terminal_event(&event.value);
    let payload = if classification.kind == FailureKind::Quota {
        enrich_bridge_quota_payload(&event.payload, &event.value, response_headers)
    } else {
        event.payload.clone()
    };
    // Publish continuation before queueing its terminal: the downstream can
    // immediately send a dependent create and cancel this turn task.
    if event.terminal == Some(sse::TerminalStatus::Completed)
        && permits_affinity
        && let Some(response_id) = capture.response_id.clone()
    {
        capture.input.retain();
        let output_memory = std::mem::take(&mut capture.output_memory);
        for memory in &output_memory {
            memory.retain_as_continuation();
        }
        *continuation.lock().expect("bridge continuation") = Some(HttpBridgeContinuation {
            response_id,
            input: capture.input.clone(),
            output: std::mem::take(&mut capture.output),
            _output_memory: output_memory,
        });
    }
    if !outbound.send(Message::Text(payload.into())).await {
        capture.delivery_failed = true;
        anyhow::bail!("downstream WebSocket writer stopped before event delivery")
    }
    capture.delivered_event = true;
    if let Some(account) = account
        && permits_affinity
    {
        bind_response_id_from_event(app, &event.payload, account).await;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn send_sse_data(
    decoder: &mut SseDecoder,
    data: &[u8],
    outbound: &BridgeSender,
    app: &Arc<App>,
    account: Option<&str>,
    capture: &mut HttpBridgeCapture,
    continuation: &Arc<StdMutex<Option<HttpBridgeContinuation>>>,
    response_headers: &hyper::HeaderMap,
) -> Result<bool> {
    for slice in data.chunks(SSE_DECODE_SLICE_BYTES) {
        if send_protocol_events(
            decoder.push(slice)?,
            outbound,
            app,
            account,
            capture,
            continuation,
            response_headers,
        )
        .await?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn send_ws_http_error(
    outbound: &BridgeSender,
    status: StatusCode,
    error: serde_json::Value,
    headers: &hyper::HeaderMap,
) {
    let mut safe_headers = serde_json::Map::new();
    for name in [
        "retry-after",
        "x-request-id",
        "openai-request-id",
        "openai-model",
        "x-models-etag",
        "x-reasoning-included",
        "x-codex-turn-state",
        "x-codex-primary-used-percent",
        "x-codex-secondary-used-percent",
        "x-codex-primary-window-minutes",
        "x-codex-secondary-window-minutes",
    ] {
        if let Some(value) = headers.get(name).and_then(|value| value.to_str().ok()) {
            safe_headers.insert(name.to_owned(), serde_json::Value::String(value.to_owned()));
        }
    }
    for (name, value) in headers {
        let name = name.as_str();
        if (name.starts_with("x-ratelimit-") || is_safe_codex_quota_header(name))
            && let Ok(value) = value.to_str()
        {
            safe_headers.insert(name.to_owned(), serde_json::Value::String(value.to_owned()));
        }
    }
    let payload = serde_json::json!({
        "type": "error",
        "status": status.as_u16(),
        "error": error,
        "headers": safe_headers,
    });
    let _ = outbound
        .send(Message::Text(payload.to_string().into()))
        .await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SniffedBodyKind {
    Json,
    Sse,
}

fn sniffed_body_kind(prefix: &[u8]) -> Option<SniffedBodyKind> {
    let trimmed = prefix
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .map(|offset| &prefix[offset..])?;
    if matches!(trimmed.first(), Some(b'{') | Some(b'[')) {
        return Some(SniffedBodyKind::Json);
    }
    [b"data:".as_slice(), b"event:", b"id:", b"retry:", b":"]
        .iter()
        .any(|marker| trimmed.starts_with(marker))
        .then_some(SniffedBodyKind::Sse)
}

async fn sniff_unknown_responses_body(
    body: &mut ProxyBody,
    fallback: SniffedBodyKind,
) -> Result<(SniffedBodyKind, Vec<bytes::Bytes>)> {
    let mut prefix = bytes::BytesMut::new();
    let mut chunks = Vec::new();
    while prefix.len() < UNKNOWN_CONTENT_SNIFF_BYTES {
        let Some(frame) = body.frame().await else {
            break;
        };
        let frame = frame?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        let remaining = UNKNOWN_CONTENT_SNIFF_BYTES - prefix.len();
        prefix.extend_from_slice(&data[..data.len().min(remaining)]);
        chunks.push(data);
        if let Some(kind) = sniffed_body_kind(&prefix) {
            return Ok((kind, chunks));
        }
    }
    Ok((fallback, chunks))
}

fn is_safe_codex_quota_header(name: &str) -> bool {
    name.starts_with("x-codex-")
        && (name.ends_with("-limit-name")
            || (["-primary-", "-secondary-", "-tertiary-"]
                .iter()
                .any(|part| name.contains(part))
                && [
                    "-used-percent",
                    "-window-minutes",
                    "-reset-at",
                    "-reset-after-seconds",
                ]
                .iter()
                .any(|suffix| name.ends_with(suffix))))
}

async fn collect_proxy_body(body: &mut ProxyBody, limit: usize) -> Result<bytes::Bytes> {
    collect_proxy_body_with_initial(body, Vec::new(), limit).await
}

async fn collect_proxy_body_with_initial(
    body: &mut ProxyBody,
    initial: Vec<bytes::Bytes>,
    limit: usize,
) -> Result<bytes::Bytes> {
    let mut bytes = bytes::BytesMut::new();
    for data in initial {
        if bytes.len().saturating_add(data.len()) > limit {
            anyhow::bail!("upstream response exceeds bridge safety limit")
        }
        bytes.extend_from_slice(&data);
    }
    while let Some(frame) = body.frame().await {
        let frame = frame?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if bytes.len().saturating_add(data.len()) > limit {
            anyhow::bail!("upstream response exceeds bridge safety limit")
        }
        bytes.extend_from_slice(&data);
    }
    Ok(bytes.freeze())
}

#[cfg(test)]
mod tests {
    #[test]
    fn account_health_is_recorded_independently_of_request_retryability() {
        use super::*;
        let complete = |failure| RejectionInspection {
            failure,
            complete: true,
        };
        // A quota rejection is proof about the account wherever it lands. This used to be
        // gated on `retryable_http_status`, so a non-idempotent path recorded nothing and
        // an exhausted account kept taking new sessions.
        for path in ["/responses", "/files", "/files/file_1/uploaded"] {
            assert_eq!(
                rejection_account_health(StatusCode::TOO_MANY_REQUESTS, &complete(None)),
                Some(FailureKind::Quota),
                "quota on {path}"
            );
            assert!(
                !retryable_http_status(StatusCode::TOO_MANY_REQUESTS, &Method::POST, path)
                    || path == "/responses"
            );
        }
        assert_eq!(
            rejection_account_health(StatusCode::PAYMENT_REQUIRED, &complete(None)),
            Some(FailureKind::Quota)
        );
        // The body classification still outranks the status line.
        assert_eq!(
            rejection_account_health(
                StatusCode::TOO_MANY_REQUESTS,
                &complete(Some(FailureKind::ScopedQuota))
            ),
            None
        );
        assert_eq!(
            rejection_account_health(
                StatusCode::TOO_MANY_REQUESTS,
                &complete(Some(FailureKind::Capacity))
            ),
            None
        );
        // A truncated inspection cannot rule out a scoped refusal further into the body.
        assert_eq!(
            rejection_account_health(
                StatusCode::TOO_MANY_REQUESTS,
                &RejectionInspection {
                    failure: None,
                    complete: false,
                }
            ),
            None
        );
        // Plain client errors say nothing about account health.
        assert_eq!(
            rejection_account_health(StatusCode::BAD_REQUEST, &complete(None)),
            None
        );
        assert_eq!(
            rejection_account_health(StatusCode::UNAUTHORIZED, &complete(None)),
            None
        );
    }

    include!("capacity_tests.rs");
    include!("direct_session_tests.rs");
    include!("session_direct_tests.rs");
    include!("quota_identity_tests.rs");
    include!("scoped_quota_tests.rs");
    include!("usage_activation_tests.rs");
    include!("reset_credit_tests.rs");
    use super::*;
    use crate::{
        config::{AccountConfig, ProxyConfig, ResponsesWebsocketMode},
        routing::AffinityStore,
    };
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper_util::client::legacy::{Client as TestClient, connect::HttpConnector};
    use std::{collections::BTreeMap, fs, path::PathBuf, sync::Mutex, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    #[derive(Clone, Debug)]
    struct Seen {
        path: String,
        authorization: String,
        body: Bytes,
    }

    #[tokio::test]
    async fn inflight_guard_clears_counter_when_task_is_aborted() {
        let counter = Arc::new(AtomicUsize::new(0));
        let task_counter = Arc::clone(&counter);
        let task = tokio::spawn(async move {
            let _inflight = InflightGuard::new(&task_counter);
            std::future::pending::<()>().await;
        });
        while counter.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
        task.abort();
        let _ = task.await;
        assert_eq!(counter.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn progress_body_marks_the_final_data_frame_complete() {
        let (mut body, progress) = progress_body(bytes_body(Bytes::from_static(b"request")));

        let frame = body.frame().await.unwrap().unwrap();
        assert_eq!(frame.into_data().unwrap(), Bytes::from_static(b"request"));
        assert!(body.is_end_stream());

        let progress = *progress.borrow();
        assert_eq!(progress.sequence, 1);
        assert!(progress.complete);
    }

    #[tokio::test]
    async fn final_request_frame_transitions_to_the_headers_deadline() {
        let (mut body, progress) = progress_body(bytes_body(Bytes::from_static(b"request")));
        body.frame().await.unwrap().unwrap();

        let error = await_upstream_headers(
            std::future::pending::<Result<()>>(),
            progress,
            Duration::from_millis(25),
            Duration::from_millis(25),
        )
        .await
        .unwrap_err();
        assert!(format!("{error:#}").contains("headers timed out after request upload"));
    }

    #[tokio::test]
    async fn pre_body_timeout_is_not_mislabeled_as_upload_idle() {
        let (_body, progress) = progress_body(bytes_body(Bytes::from_static(b"request")));

        let error = await_upstream_headers(
            std::future::pending::<Result<()>>(),
            progress,
            Duration::from_millis(25),
            Duration::from_millis(25),
        )
        .await
        .unwrap_err();
        assert!(
            format!("{error:#}")
                .contains("connection or request upload timed out before body progress")
        );
    }

    #[tokio::test]
    async fn bridge_sender_backpressures_until_bounded_queue_has_room() {
        let (sender, mut receiver) = mpsc::channel(1);
        sender
            .send((7, Message::Text("first".into())))
            .await
            .unwrap();
        let outbound = BridgeSender {
            sender,
            generation: 7,
        };

        let blocked =
            tokio::spawn(async move { outbound.send(Message::Text("second".into())).await });
        tokio::time::sleep(Duration::from_millis(5_250)).await;
        assert!(!blocked.is_finished());

        assert_eq!(receiver.recv().await.unwrap().0, 7);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), blocked)
                .await
                .unwrap()
                .unwrap()
        );
        let (_, message) = receiver.recv().await.unwrap();
        assert_eq!(message.into_text().unwrap(), "second");
    }

    #[tokio::test]
    async fn bridge_sender_stops_promptly_when_writer_is_gone() {
        let (sender, receiver) = mpsc::channel(1);
        drop(receiver);
        let outbound = BridgeSender {
            sender,
            generation: 9,
        };

        assert!(!outbound.send(Message::Text("event".into())).await);
    }

    #[tokio::test]
    async fn stalled_bridge_turns_cannot_exhaust_http_admission() {
        let dir = tempfile::tempdir().unwrap();
        let (app, _, _, stats) = direct_test_app(dir.path());
        let bridge_permits = (0..app.config.proxy.max_inflight)
            .map(|_| app.bridge_turn_slots.clone().try_acquire_owned().unwrap())
            .collect::<Vec<_>>();
        let _bridge_inflight = (0..bridge_permits.len())
            .map(|_| InflightGuard::new(&stats.inflight_bridge_turns))
            .collect::<Vec<_>>();

        assert_eq!(app.bridge_turn_slots.available_permits(), 0);
        assert!(app.http_slots.clone().try_acquire_owned().is_ok());
        assert_eq!(stats.inflight_http.load(Ordering::Relaxed), 0);
        assert_eq!(
            stats.inflight_bridge_turns.load(Ordering::Relaxed),
            app.config.proxy.max_inflight
        );
    }

    #[tokio::test]
    async fn health_reports_the_saturated_serving_lane() {
        let dir = tempfile::tempdir().unwrap();
        let (app, _, _, stats) = direct_test_app(dir.path());
        let permits = (0..app.config.proxy.max_inflight)
            .map(|_| app.bridge_turn_slots.clone().try_acquire_owned().unwrap())
            .collect::<Vec<_>>();
        let _inflight = (0..permits.len())
            .map(|_| InflightGuard::new(&stats.inflight_bridge_turns))
            .collect::<Vec<_>>();

        let response = app.health_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body: serde_json::Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(body["status"], "saturated");
        assert_eq!(body["http_saturated"], false);
        assert_eq!(body["bridge_saturated"], true);
    }

    #[tokio::test]
    async fn stalled_request_body_does_not_consume_http_admission() {
        let dir = tempfile::tempdir().unwrap();
        let (app, mut listener, _, stats) = direct_test_app(dir.path());
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.address = tcp.local_addr().unwrap();
        let proxy = tokio::spawn(
            app.clone()
                .serve_tcp("default".into(), listener.clone(), tcp),
        );
        let mut stream = TcpStream::connect(listener.address).await.unwrap();
        stream
            .write_all(
                b"POST /0123456789abcdef/v1/responses HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\nAuthorization: Bearer caller\r\n\r\n{",
            )
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(stats.inflight_http.load(Ordering::Relaxed), 0);
        assert_eq!(
            app.http_slots.available_permits(),
            app.config.proxy.max_inflight
        );

        app.shutdown_connections().await;
        assert_eq!(stats.inflight_http.load(Ordering::Relaxed), 0);

        drop(stream);
        proxy.abort();
    }

    fn limited_connection_test_app(dir: &std::path::Path) -> (Arc<App>, ListenerConfig) {
        let (app, listener, router, stats) = direct_test_app(dir);
        let mut config = (*app.config).clone();
        config.proxy.max_inflight = 1;
        config.proxy.max_upgrades = 1;
        config.proxy.max_bridge_sessions = 1;
        (
            App::new_unvalidated(Arc::new(config), router, stats).unwrap(),
            listener,
        )
    }

    #[tokio::test]
    async fn incomplete_headers_are_bounded_and_released_on_disconnect() {
        let dir = tempfile::tempdir().unwrap();
        let (app, mut listener) = limited_connection_test_app(dir.path());
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.address = tcp.local_addr().unwrap();
        let proxy = tokio::spawn(
            app.clone()
                .serve_tcp("default".into(), listener.clone(), tcp),
        );

        let mut stalled = Vec::new();
        for request_prefix in [
            b"".as_slice(),
            b"PRI * HTTP/2.0\r\n".as_slice(),
            b"GET /".as_slice(),
        ] {
            let mut stream = TcpStream::connect(listener.address).await.unwrap();
            stream.write_all(request_prefix).await.unwrap();
            stalled.push(stream);
        }
        let mut rejected = TcpStream::connect(listener.address).await.unwrap();
        rejected
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut response = [0; 128];
        let read = tokio::time::timeout(Duration::from_secs(1), rejected.read(&mut response))
            .await
            .expect("excess connection was not closed");
        assert!(matches!(read, Ok(0) | Err(_)));

        drop(stalled.pop());
        let response = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let mut stream = TcpStream::connect(listener.address).await.unwrap();
                stream
                    .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .await
                    .unwrap();
                let mut response = [0; 128];
                if let Ok(Ok(size)) =
                    tokio::time::timeout(Duration::from_millis(100), stream.read(&mut response))
                        .await
                    && size > 0
                {
                    break response[..size].to_vec();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("released connection slot was not reused");
        assert!(response.starts_with(b"HTTP/1.1 404"));

        drop(stalled);
        app.shutdown_connections().await;
        proxy.abort();
    }

    #[tokio::test]
    async fn pre_request_connections_expire() {
        let dir = tempfile::tempdir().unwrap();
        let (app, mut listener) = limited_connection_test_app(dir.path());
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.address = tcp.local_addr().unwrap();
        let proxy = tokio::spawn(
            app.clone()
                .serve_tcp("default".into(), listener.clone(), tcp),
        );
        let mut stalled = Vec::new();
        for request_prefix in [
            b"".as_slice(),
            b"PRI * HTTP/2.0\r\n".as_slice(),
            b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".as_slice(),
        ] {
            let mut stream = TcpStream::connect(listener.address).await.unwrap();
            stream.write_all(request_prefix).await.unwrap();
            stalled.push(stream);
        }
        for mut stream in stalled {
            let mut response = [0; 128];
            tokio::time::timeout(
                DOWNSTREAM_HEADER_READ_TIMEOUT + Duration::from_secs(2),
                async {
                    while let Ok(size) = stream.read(&mut response).await {
                        if size == 0 {
                            break;
                        }
                    }
                },
            )
            .await
            .expect("connection without a request did not time out");
        }

        app.shutdown_connections().await;
        proxy.abort();
    }

    #[tokio::test]
    async fn continuous_upload_progress_is_not_a_total_request_deadline() {
        let (progress, receiver) = watch::channel(UploadProgress::default());
        let request = async move {
            for sequence in 1..=5 {
                tokio::time::sleep(Duration::from_millis(40)).await;
                progress.send_modify(|state| state.sequence = sequence);
            }
            progress.send_modify(|state| state.complete = true);
            tokio::time::sleep(Duration::from_millis(40)).await;
            Ok::<_, anyhow::Error>("headers")
        };

        // 5 * 40ms = 200ms upload exceeds the 150ms per-chunk idle deadline,
        // while leaving >100ms of timer-jitter margin per step on busy CI VMs.
        let result = await_upstream_headers(
            request,
            receiver,
            Duration::from_millis(150),
            Duration::from_millis(150),
        )
        .await
        .unwrap();
        assert_eq!(result, "headers");
    }

    #[tokio::test]
    async fn header_wait_gets_a_fresh_deadline_after_upload_completion() {
        let (progress, receiver) = watch::channel(UploadProgress::default());
        let request = async move {
            progress.send_modify(|state| state.complete = true);
            std::future::pending::<Result<()>>().await
        };

        let error = await_upstream_headers(
            request,
            receiver,
            Duration::from_millis(25),
            Duration::from_millis(25),
        )
        .await
        .unwrap_err();
        assert!(format!("{error:#}").contains("headers timed out after request upload"));
    }

    #[tokio::test]
    async fn buffered_response_reads_have_an_idle_deadline() {
        let stream = futures_util::stream::pending::<std::io::Result<Frame<Bytes>>>();
        let mut body = BodyExt::boxed(http_body_util::StreamBody::new(stream));
        let error = next_body_frame_with_idle(
            &mut body,
            Duration::from_millis(25),
            "buffered body idle timeout",
        )
        .await
        .unwrap_err();
        assert!(format!("{error:#}").contains("buffered body idle timeout"));
    }

    #[test]
    fn response_observer_binds_json_without_content_type() {
        let mut observer = HttpResponseObserver::new(response_observer_for_content_type(None));
        assert!(matches!(
            observer.kind,
            HttpResponseObserverKind::Undecided(_)
        ));
        observer.observe(br#"{"id":"resp_missing_type","object":"response","status":"completed"}"#);
        let observed = observer.finish();
        assert_eq!(observed.ids, ["resp_missing_type"]);
        assert!(observed.failure.is_none());
        assert_eq!(observed.terminal, Some(sse::TerminalStatus::Completed));
    }

    #[test]
    fn response_observer_binds_json_with_generic_content_type() {
        let content_type = hyper::header::HeaderValue::from_static("application/octet-stream");
        let mut observer =
            HttpResponseObserver::new(response_observer_for_content_type(Some(&content_type)));
        assert!(matches!(
            observer.kind,
            HttpResponseObserverKind::Undecided(_)
        ));
        observer.observe(br#"{"response":{"id":"resp_generic_type","status":"completed"}}"#);
        let observed = observer.finish();
        assert_eq!(observed.ids, ["resp_generic_type"]);
        assert!(observed.failure.is_none());
    }

    #[test]
    fn response_observer_keeps_explicit_sse_streaming() {
        let content_type = hyper::header::HeaderValue::from_static("text/event-stream");
        let mut observer =
            HttpResponseObserver::new(response_observer_for_content_type(Some(&content_type)));
        assert!(matches!(
            observer.kind,
            HttpResponseObserverKind::Undecided(_)
        ));
        let event = br#"data: {"type":"response.created","response":{"id":"resp_stream"}}

"#;
        // Streaming chunks are only buffered; binds happen at the body
        // terminal, so no IDs are reported synchronously.
        observer.observe(event);
        assert!(matches!(observer.kind, HttpResponseObserverKind::Sse(_)));
        // Feed the terminal to complete the lifecycle.
        observer.observe(
            br#"data: {"type":"response.completed","response":{"id":"resp_stream","status":"completed"}}

"#,
        );
        let observed = observer.finish();
        assert_eq!(observed.ids, ["resp_stream"]);
        assert_eq!(observed.terminal, Some(sse::TerminalStatus::Completed));
        assert!(observed.failure.is_none());

        // A mislabeled stream takes the dual path, but still discovers the ID
        // from the current frame instead of waiting for EOF/JSON parsing.
        let generic = hyper::header::HeaderValue::from_static("application/octet-stream");
        let mut observer =
            HttpResponseObserver::new(response_observer_for_content_type(Some(&generic)));
        observer.observe(event);
        observer.observe(
            br#"data: {"type":"response.completed","response":{"id":"resp_stream","status":"completed"}}

"#,
        );
        let observed = observer.finish();
        assert_eq!(observed.ids, ["resp_stream"]);

        // Content-Type cannot override a JSON wire body.
        let mislabeled = hyper::header::HeaderValue::from_static("text/event-stream");
        let mut observer =
            HttpResponseObserver::new(response_observer_for_content_type(Some(&mislabeled)));
        observer.observe(
            b"  {\"id\":\"resp_mislabeled_json\",\"object\":\"response\",\"status\":\"completed\"}",
        );
        let observed = observer.finish();
        assert_eq!(observed.ids, ["resp_mislabeled_json"]);
    }

    #[test]
    fn response_observer_ignores_malformed_and_non_response_bodies() {
        let mut malformed = HttpResponseObserver::new(response_observer_for_content_type(None));
        malformed.observe(br#"{"id":"resp_broken""#);
        let observed = malformed.finish();
        assert!(observed.ids.is_empty());
        assert!(observed.failure.is_none());

        let generic = hyper::header::HeaderValue::from_static("text/plain");
        let mut unrelated =
            HttpResponseObserver::new(response_observer_for_content_type(Some(&generic)));
        unrelated.observe(br#"{"ok":true,"items":[]}"#);
        let observed = unrelated.finish();
        assert!(observed.ids.is_empty());
        assert!(observed.failure.is_none());
    }

    #[test]
    fn http_observer_suppresses_affinity_for_quota_shaped_incomplete() {
        // Task #2 (b): 200 + `response.incomplete` with quota phrasing in
        // both `response.error.message` and `incomplete_details.reason`
        // classifies Quota with no affinity bind.
        for signal in [
            serde_json::json!({
                "type": "response.incomplete",
                "response": {
                    "id": "resp_quota",
                    "status": "incomplete",
                    "incomplete_details": {"reason": "The usage limit has been reached"},
                    "error": {"message": "The usage limit has been reached"}
                }
            }),
            serde_json::json!({
                "type": "response.incomplete",
                "response": {
                    "id": "resp_quota",
                    "status": "incomplete",
                    "incomplete_details": {"reason": "usage_limit_reached"},
                    "error": {"code": "usage_limit_reached"}
                }
            }),
        ] {
            let classification = classify_terminal_event(&signal);
            assert_eq!(classification.kind, FailureKind::Quota);
            assert!(!terminal_permits_affinity(&classification));
        }

        // Same envelope through the HTTP observer: IDs are dropped and quota
        // is recorded for `quota_failure(headers)`.
        let mut observer = HttpResponseObserver::new(response_observer_for_content_type(None));
        let body = serde_json::json!({
            "id": "resp_quota",
            "status": "incomplete",
            "incomplete_details": {"reason": "The usage limit has been reached"},
            "error": {"message": "The usage limit has been reached"}
        });
        observer.observe(&serde_json::to_vec(&body).unwrap());
        let observed = observer.finish();
        assert!(observed.ids.is_empty());
        assert_eq!(
            observed.failure.as_ref().map(|quota| &quota.kind),
            Some(&FailureKind::Quota)
        );

        // SSE `type:error` on HTTP 200 with quota strings is a terminal
        // quota failure (Task #2 (d)).
        let mut decoder = SseDecoder::default();
        let events = decoder
            .push(
                b"data: {\"type\":\"error\",\"status_code\":429,\"error\":{\"code\":\"\",\"type\":\"\",\"message\":\"\"}}\n\n",
            )
            .unwrap();
        assert_eq!(events[0].terminal, Some(sse::TerminalStatus::Failed));
        let classification = classify_terminal_event(&events[0].value);
        assert_eq!(classification.kind, FailureKind::Quota);

        let mut decoder = SseDecoder::default();
        let events = decoder
            .push(
                b"data: {\"type\":\"error\",\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"Rate limit exceeded\"}}\n\n",
            )
            .unwrap();
        assert_eq!(events[0].terminal, Some(sse::TerminalStatus::Failed));
        assert_eq!(
            classify_terminal_event(&events[0].value).kind,
            FailureKind::Quota
        );
    }

    #[tokio::test]
    async fn leased_content_length_quota_terminal_cools_down_without_second_poll() {
        let dir = tempfile::tempdir().unwrap();
        let (_app, _listener, router, _stats) = direct_test_app(dir.path());
        let pool = PoolConfig {
            members: vec!["a".into(), "b".into()],
            preferred: None,
            preserved: None,
            ..Default::default()
        };
        let selection = router
            .select_exact(&pool, "a")
            .await
            .expect("select account a");
        let payload = Bytes::from_static(br#"{"id":"resp_quota","status":"incomplete","incomplete_details":{"reason":"The usage limit has been reached"},"error":{"message":"The usage limit has been reached"}}"#);

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = upstream.local_addr().unwrap();
        let payload_clone = payload.clone();
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let body = payload_clone.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        let b = body.clone();
                        async move {
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "application/json")
                                    .header("retry-after", "2")
                                    .body(Full::new(b))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let client: TestClient<HttpConnector, Full<Bytes>> =
            TestClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let upstream_resp = client
            .request(
                Request::builder()
                    .uri(format!("http://{addr}/v1/responses"))
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let deferred = vec![router.affinity.key("thread:p1-quota")];
        let leased = map_http_response_leased(
            upstream_resp,
            router.clone(),
            &selection,
            None,
            true,
            deferred.clone(),
        );
        let mut body = leased.into_body();
        // Mimic hyper h1 dispatch.rs: after a DATA frame, hyper checks
        // `body.is_end_stream()` and, when true, calls `write_body_and_end`
        // without polling again. A Content-Length terminal must therefore be
        // finalized before that point.
        let mut bytes = Vec::new();
        loop {
            let frame_opt = body.frame().await;
            let Some(frame) = frame_opt else {
                break;
            };
            let frame = frame.unwrap();
            if let Ok(data) = frame.into_data() {
                bytes.extend_from_slice(&data);
            }
            if body.is_end_stream() {
                break;
            }
        }
        assert_eq!(bytes, payload.to_vec());
        assert!(
            router.select_exact(&pool, "a").await.is_none(),
            "quota-terminal Content-Length body must cool down account a"
        );
        for key in &deferred {
            assert!(
                router.affinity.get(key).await.is_none(),
                "quota terminal must not bind deferred affinity"
            );
        }
        server.abort();
    }

    #[tokio::test]
    async fn leased_content_length_completed_binds_deferred_affinity() {
        let dir = tempfile::tempdir().unwrap();
        let (_app, _listener, router, _stats) = direct_test_app(dir.path());
        let pool = PoolConfig {
            members: vec!["a".into(), "b".into()],
            preferred: None,
            preserved: None,
            ..Default::default()
        };
        let selection = router
            .select_exact(&pool, "a")
            .await
            .expect("select account a");
        let payload =
            Bytes::from_static(br#"{"id":"resp_ok","object":"response","status":"completed"}"#);

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = upstream.local_addr().unwrap();
        let payload_clone = payload.clone();
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let body = payload_clone.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        let b = body.clone();
                        async move {
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "application/json")
                                    .body(Full::new(b))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let client: TestClient<HttpConnector, Full<Bytes>> =
            TestClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let upstream_resp = client
            .request(
                Request::builder()
                    .uri(format!("http://{addr}/v1/responses"))
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let deferred_key = router.affinity.key("thread:p1-success");
        let leased = map_http_response_leased(
            upstream_resp,
            router.clone(),
            &selection,
            None,
            true,
            vec![deferred_key.clone()],
        );
        let mut body = leased.into_body();
        let mut bytes = Vec::new();
        loop {
            let frame_opt = body.frame().await;
            let Some(frame) = frame_opt else {
                break;
            };
            let frame = frame.unwrap();
            if let Ok(data) = frame.into_data() {
                bytes.extend_from_slice(&data);
            }
            if body.is_end_stream() {
                break;
            }
        }
        assert_eq!(bytes, payload.to_vec());
        // Full drain (hyper may still poll for None after is_end_stream when
        // finalization held the terminal frame); must end cleanly.
        while body.frame().await.is_some() {}
        assert!(body.is_end_stream());
        assert!(
            router.select_exact(&pool, "a").await.is_some(),
            "completed body must not cool down the account"
        );
        assert_eq!(
            router
                .affinity
                .get(&deferred_key)
                .await
                .map(|binding| binding.account_id),
            Some("a".to_owned()),
            "completed body must bind deferred affinity"
        );
        let previous_key = router.affinity.key("previous-response:resp_ok");
        assert_eq!(
            router
                .affinity
                .get(&previous_key)
                .await
                .map(|binding| binding.account_id),
            Some("a".to_owned()),
            "completed body must bind previous-response id"
        );
        server.abort();
    }

    #[tokio::test]
    async fn leased_chunked_sse_multi_frame_still_finalizes_on_none() {
        let dir = tempfile::tempdir().unwrap();
        let (_app, _listener, router, _stats) = direct_test_app(dir.path());
        let pool = PoolConfig {
            members: vec!["a".into(), "b".into()],
            preferred: None,
            preserved: None,
            ..Default::default()
        };
        let selection = router
            .select_exact(&pool, "a")
            .await
            .expect("select account a");
        let chunk1 = Bytes::from_static(
            b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_chunked\"}}\n\n",
        );
        let chunk2 = Bytes::from_static(
            b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_chunked\",\"status\":\"completed\"}}\n\n",
        );

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = upstream.local_addr().unwrap();
        let (c1, c2) = (chunk1.clone(), chunk2.clone());
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let (c1, c2) = (c1.clone(), c2.clone());
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        let (c1, c2) = (c1.clone(), c2.clone());
                        async move {
                            let stream = futures_util::stream::iter(vec![
                                Ok::<_, std::io::Error>(Frame::data(c1)),
                                Ok::<_, std::io::Error>(Frame::data(c2)),
                            ]);
                            let body = BodyExt::boxed(http_body_util::StreamBody::new(stream));
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/event-stream")
                                    .body(body)
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let client: TestClient<HttpConnector, Full<Bytes>> =
            TestClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let upstream_resp = client
            .request(
                Request::builder()
                    .uri(format!("http://{addr}/v1/responses"))
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let deferred_key = router.affinity.key("thread:p1-chunked");
        let leased = map_http_response_leased(
            upstream_resp,
            router.clone(),
            &selection,
            None,
            true,
            vec![deferred_key.clone()],
        );
        let mut body = leased.into_body();
        // Chunked terminals arrive as `None` (inner never reports end after
        // DATA), so hyper polls until `None`; collect everything.
        let mut collected = Vec::new();
        while let Some(frame) = body.frame().await {
            let frame = frame.expect("chunked frame");
            if let Ok(data) = frame.into_data() {
                collected.extend_from_slice(&data);
            }
        }
        assert!(collected.starts_with(&chunk1[..]));
        assert!(collected.ends_with(&chunk2[..]));
        // Chunked `Incoming` never reports `is_end_stream() == true`
        // (`DecodedLength::CHUNKED != ZERO` even after `None`); end is the
        // `None` itself, which must have driven affinity finalization.
        assert!(body.frame().await.is_none());
        assert!(
            router.select_exact(&pool, "a").await.is_some(),
            "chunked success must not cool down the account"
        );
        assert_eq!(
            router
                .affinity
                .get(&deferred_key)
                .await
                .map(|binding| binding.account_id),
            Some("a".to_owned()),
            "chunked SSE terminal must bind deferred affinity via None path"
        );
        server.abort();
    }

    #[tokio::test]
    async fn leased_terminal_finalizes_exactly_once() {
        let dir = tempfile::tempdir().unwrap();
        let (_app, _listener, router, _stats) = direct_test_app(dir.path());
        let pool = PoolConfig {
            members: vec!["a".into(), "b".into()],
            preferred: None,
            preserved: None,
            ..Default::default()
        };
        let selection = router
            .select_exact(&pool, "a")
            .await
            .expect("select account a");
        let payload = Bytes::from_static(br#"{"id":"resp_quota","status":"incomplete","incomplete_details":{"reason":"usage_limit_reached"},"error":{"code":"usage_limit_reached","message":"usage limit reached"}}"#);

        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = upstream.local_addr().unwrap();
        let payload_clone = payload.clone();
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let body = payload_clone.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |_req: Request<Incoming>| {
                        let b = body.clone();
                        async move {
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "application/json")
                                    .header("retry-after", "2")
                                    .body(Full::new(b))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let client: TestClient<HttpConnector, Full<Bytes>> =
            TestClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let upstream_resp = client
            .request(
                Request::builder()
                    .uri(format!("http://{addr}/v1/responses"))
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let deferred_key = router.affinity.key("thread:p1-once");
        let leased = map_http_response_leased(
            upstream_resp,
            router.clone(),
            &selection,
            None,
            true,
            vec![deferred_key.clone()],
        );
        let mut body = leased.into_body();
        // Drive through data-end, trailers (none expected), and repeated
        // `None` polls: finalization across all three paths must run once.
        let mut frames = 0usize;
        while let Some(frame) = body.frame().await {
            frames += 1;
            let _ = frame.unwrap();
            if frames > 4 {
                panic!("terminal body must end promptly");
            }
        }
        assert_eq!(
            frames, 1,
            "single-frame body must yield exactly one data frame"
        );
        assert!(body.is_end_stream());
        // Repeated end polls stay ended without side effects.
        assert!(body.frame().await.is_none());
        assert!(body.frame().await.is_none());
        assert!(body.is_end_stream());
        assert!(
            router.select_exact(&pool, "a").await.is_none(),
            "quota cooldown must persist after repeated end polls (exactly-once finalize)"
        );
        assert!(
            router.affinity.get(&deferred_key).await.is_none(),
            "quota terminal must never bind affinity, even across repeated ends"
        );
        server.abort();
    }

    #[test]
    fn normal_incomplete_and_soft_failures_never_report_quota() {
        // Task #2 (c): normal `incomplete` (max_tokens) stays
        // success/Incomplete with affinity intact.
        let normal = serde_json::json!({
            "type": "response.incomplete",
            "response": {
                "id": "resp_normal",
                "status": "incomplete",
                "incomplete_details": {"reason": "max_output_tokens"}
            }
        });
        let classification = classify_terminal_event(&normal);
        assert_ne!(classification.kind, FailureKind::Quota);
        assert!(terminal_permits_affinity(&classification));

        // Task #2 (e): 502/server_error stays soft, never quota.
        let server_error = serde_json::json!({
            "type": "response.failed",
            "status": 502,
            "response": {
                "id": "resp_soft",
                "status": "failed",
                "error": {"code": "server_error", "message": "upstream unavailable"}
            }
        });
        let classification = classify_terminal_event(&server_error);
        assert_ne!(classification.kind, FailureKind::Quota);
        assert!(terminal_permits_affinity(&classification));

        // Bare `limit|usage|quota|overloaded` substrings never match.
        for message in [
            "limit reached",
            "usage stats",
            "quota info",
            "overloaded",
            "content_filter",
            "length",
        ] {
            let event = serde_json::json!({
                "type": "response.incomplete",
                "response": {
                    "id": "resp_bare",
                    "status": "incomplete",
                    "incomplete_details": {"reason": message}
                }
            });
            assert_ne!(
                classify_terminal_event(&event).kind,
                FailureKind::Quota,
                "bare substring must not match: {message}"
            );
        }

        // Body numeric 200 never acts as a failure signal.
        let completed = serde_json::json!({
            "type": "response.completed",
            "status": 200,
            "status_code": 200,
            "response": {"id": "resp_ok", "status": "completed"}
        });
        assert_ne!(classify_terminal_event(&completed).kind, FailureKind::Quota);
    }

    #[test]
    fn public_constructor_rejects_noncanonical_credential_destinations() {
        for upstream in [
            "https://example.invalid/backend-api/codex",
            "http://127.0.0.1:12345/backend-api/codex",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let managed_home = dir.path().join("managed");
            std::fs::create_dir_all(&managed_home).unwrap();
            let listener = ListenerConfig {
                address: "127.0.0.1:0".parse().unwrap(),
                pool: "default".into(),
            };
            let config = Arc::new(Config {
                proxy: ProxyConfig {
                    upstream: upstream.into(),
                    installation_secret: "0123456789abcdef".into(),
                    affinity_key: "0123456789abcdef0123456789abcdef".into(),
                    state_dir: Some(dir.path().join("state")),
                    ..ProxyConfig::default()
                },
                listeners: BTreeMap::from([("default".into(), listener)]),
                pools: BTreeMap::from([(
                    "default".into(),
                    PoolConfig {
                        members: vec!["managed".into()],
                        preferred: None,
                        preserved: None,
                        ..Default::default()
                    },
                )]),
                accounts: BTreeMap::from([(
                    "managed".into(),
                    AccountConfig::CodexHome { path: managed_home },
                )]),
            });
            let affinity = Arc::new(
                AffinityStore::load(
                    dir.path().join("affinity.json"),
                    &config.proxy.affinity_key,
                    Duration::from_secs(60),
                )
                .unwrap(),
            );
            let router = Arc::new(Router::new(&config, affinity));

            let error = match App::new(config, router, Arc::new(Stats::default())) {
                Ok(_) => panic!("public constructor accepted credential destination {upstream}"),
                Err(error) => error,
            };
            assert!(format!("{error:#}").contains("proxy.upstream must be exactly"));
        }
    }

    #[test]
    fn direct_create_errors_carry_the_status_codex_requires() {
        for kind in [
            "server_busy",
            "continuity_error",
            "continuity_owner_conflict",
            "upstream_error",
        ] {
            assert_eq!(direct_error_payload(kind, "failed")["status"], 503);
        }
        for kind in [
            "invalid_request_error",
            "context_result_invalid",
            "upstream_rejected_input",
        ] {
            assert_eq!(direct_error_payload(kind, "failed")["status"], 400);
        }
        // A rejected side request must not fail the turn still running on this socket.
        assert!(
            direct_error_payload("native_control_invalid", "failed")
                .get("status")
                .is_none()
        );
    }

    #[tokio::test]
    async fn websocket_capacity_is_typed_service_unavailable() {
        let response = upgrade_capacity_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()["retry-after"], "5");
        let body = response.into_body().collect().await.unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&body.to_bytes()).unwrap();
        assert_eq!(payload["error"]["type"], "at_capacity");
    }

    fn direct_test_app(
        dir: &std::path::Path,
    ) -> (Arc<App>, ListenerConfig, Arc<Router>, Arc<Stats>) {
        direct_test_app_with_upstream(dir, ProxyConfig::default().upstream)
    }

    pub(super) fn direct_test_app_with_upstream(
        dir: &std::path::Path,
        upstream: String,
    ) -> (Arc<App>, ListenerConfig, Arc<Router>, Arc<Stats>) {
        direct_test_app_with_upgrade_limit(dir, upstream, ProxyConfig::default().max_upgrades)
    }

    fn direct_test_app_with_upgrade_limit(
        dir: &std::path::Path,
        upstream: String,
        max_upgrades: usize,
    ) -> (Arc<App>, ListenerConfig, Arc<Router>, Arc<Stats>) {
        let listener = ListenerConfig {
            address: "127.0.0.1:0".parse().unwrap(),
            pool: "default".into(),
        };
        let config = Arc::new(Config {
            proxy: ProxyConfig {
                upstream,
                max_upgrades,
                responses_websocket_mode: ResponsesWebsocketMode::Direct,
                installation_secret: "0123456789abcdef".into(),
                affinity_key: "0123456789abcdef0123456789abcdef".into(),
                state_dir: Some(dir.join("state")),
                ..ProxyConfig::default()
            },
            listeners: BTreeMap::from([("default".into(), listener.clone())]),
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
        });
        let affinity = Arc::new(
            AffinityStore::load(
                dir.join("affinity.json"),
                &config.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Arc::new(Router::new(&config, affinity));
        let stats = Arc::new(Stats::default());
        let app = App::new_unvalidated(config, router.clone(), stats.clone()).unwrap();
        (app, listener, router, stats)
    }

    fn bridge_admission_test_app(
        dir: &std::path::Path,
        max_bridge_sessions: usize,
        bridge_admission_timeout_millis: u64,
    ) -> Arc<App> {
        let listener = ListenerConfig {
            address: "127.0.0.1:0".parse().unwrap(),
            pool: "default".into(),
        };
        let config = Arc::new(Config {
            proxy: ProxyConfig {
                max_bridge_sessions,
                bridge_admission_timeout_millis,
                upstream: "http://127.0.0.1:4999/backend-api/codex".into(),
                responses_websocket_mode: ResponsesWebsocketMode::HttpBridge,
                installation_secret: "0123456789abcdef".into(),
                affinity_key: "0123456789abcdef0123456789abcdef".into(),
                state_dir: Some(dir.join("state")),
                ..ProxyConfig::default()
            },
            listeners: BTreeMap::from([("default".into(), listener)]),
            pools: BTreeMap::from([(
                "default".into(),
                PoolConfig {
                    members: vec!["caller".into()],
                    preferred: None,
                    preserved: None,
                    ..Default::default()
                },
            )]),
            accounts: BTreeMap::from([("caller".into(), AccountConfig::Inbound)]),
        });
        let affinity = Arc::new(
            AffinityStore::load(
                dir.join("affinity.json"),
                &config.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Arc::new(Router::new(&config, affinity));
        App::new_unvalidated(config, router, Arc::new(Stats::default())).unwrap()
    }

    fn pending_sse_response(
        initial: &'static [u8],
    ) -> (
        Response<ProxyBody>,
        mpsc::Sender<std::io::Result<Frame<Bytes>>>,
    ) {
        let (sender, receiver) = mpsc::channel(2);
        sender
            .try_send(Ok(Frame::data(Bytes::from_static(initial))))
            .unwrap();
        let stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|item| (item, receiver))
        });
        let body = BodyExt::boxed(http_body_util::StreamBody::new(stream));
        (
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "text/event-stream")
                .body(body)
                .unwrap(),
            sender,
        )
    }

    async fn pump_with_test_watchdogs(
        app: &Arc<App>,
        response: Response<ProxyBody>,
        created_after: Duration,
        idle_for: Duration,
    ) -> (HttpBridgePumpFailure, mpsc::Receiver<(u64, Message)>) {
        let (sender, receiver) = mpsc::channel(8);
        let outbound = BridgeSender {
            sender,
            generation: 1,
        };
        let continuation = Arc::new(StdMutex::new(None));
        let failure = pump_http_response_to_websocket(
            response,
            &outbound,
            app,
            Vec::new().into(),
            &continuation,
            tokio::time::Instant::now() + created_after,
            idle_for,
            HttpBridgeRetryPolicy::default(),
        )
        .await
        .unwrap_err();
        (failure, receiver)
    }

    #[tokio::test]
    async fn bridge_capacity_evicts_lru_idle_session_without_using_upgrade_slots() {
        let dir = tempfile::tempdir().unwrap();
        let app = bridge_admission_test_app(dir.path(), 1, 500);
        let upstream_upgrade_slots = app.upgrade_slots.available_permits();
        let first = app.admit_bridge_session().await.unwrap();
        assert_eq!(
            app.upgrade_slots.available_permits(),
            upstream_upgrade_slots
        );

        let replacement_app = app.clone();
        let replacement =
            tokio::spawn(async move { replacement_app.admit_bridge_session().await.unwrap() });
        first.evicted.await.unwrap();
        app.finish_bridge_session(first.id).await;
        let second = replacement.await.unwrap();

        assert_ne!(first.id, second.id);
        assert_eq!(app.bridge_sessions.lock().await.len(), 1);
        app.finish_bridge_session(second.id).await;
    }

    #[tokio::test]
    async fn http_bridge_comments_do_not_disarm_missing_created_watchdog() {
        let dir = tempfile::tempdir().unwrap();
        let app = bridge_admission_test_app(dir.path(), 1, 500);
        let (response, _body_sender) = pending_sse_response(b": keepalive\n\n");

        let (failure, receiver) = pump_with_test_watchdogs(
            &app,
            response,
            Duration::from_millis(30),
            Duration::from_secs(1),
        )
        .await;

        assert_eq!(
            failure.liveness,
            Some(HttpBridgeLivenessFailure::MissingResponseCreated)
        );
        assert!(!failure.delivered_event);
        assert!(receiver.is_empty());
    }

    #[tokio::test]
    async fn http_bridge_prelude_does_not_disarm_missing_created_watchdog() {
        let dir = tempfile::tempdir().unwrap();
        let app = bridge_admission_test_app(dir.path(), 1, 500);
        let (response, _body_sender) =
            pending_sse_response(b"data: {\"type\":\"response.queued\",\"sequence_number\":0}\n\n");

        let (failure, mut receiver) = pump_with_test_watchdogs(
            &app,
            response,
            Duration::from_millis(30),
            Duration::from_secs(1),
        )
        .await;

        assert_eq!(
            failure.liveness,
            Some(HttpBridgeLivenessFailure::MissingResponseCreated)
        );
        assert!(failure.delivered_event);
        let (_, message) = receiver.recv().await.unwrap();
        assert!(message.into_text().unwrap().contains("response.queued"));
    }

    #[tokio::test]
    async fn http_bridge_response_metadata_is_visible_but_does_not_disarm_created_watchdog() {
        let dir = tempfile::tempdir().unwrap();
        let app = bridge_admission_test_app(dir.path(), 1, 500);
        let (response, _body_sender) = pending_sse_response(
            b"data: {\"type\":\"response.metadata\",\"sequence_number\":7,\"response\":{\"metadata\":{\"trace\":\"opaque\"}}}\n\n",
        );

        let (failure, mut receiver) = pump_with_test_watchdogs(
            &app,
            response,
            Duration::from_millis(30),
            Duration::from_secs(1),
        )
        .await;

        assert_eq!(
            failure.liveness,
            Some(HttpBridgeLivenessFailure::MissingResponseCreated)
        );
        assert!(failure.delivered_event);
        let (_, message) = receiver.recv().await.unwrap();
        let payload: serde_json::Value =
            serde_json::from_str(message.into_text().unwrap().as_ref()).unwrap();
        assert_eq!(payload["type"], "response.metadata");
        assert_eq!(payload["sequence_number"], 7);
        assert_eq!(payload["response"]["metadata"]["trace"], "opaque");
    }

    #[tokio::test]
    async fn http_bridge_created_starts_semantic_progress_watchdog() {
        let dir = tempfile::tempdir().unwrap();
        let app = bridge_admission_test_app(dir.path(), 1, 500);
        let (response, _body_sender) = pending_sse_response(
            b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_watchdog\"}}\n\n",
        );

        let (failure, mut receiver) = pump_with_test_watchdogs(
            &app,
            response,
            Duration::from_secs(1),
            Duration::from_millis(30),
        )
        .await;

        assert_eq!(
            failure.liveness,
            Some(HttpBridgeLivenessFailure::UpstreamIdle)
        );
        assert!(failure.delivered_event);
        let (_, message) = receiver.recv().await.unwrap();
        assert!(message.into_text().unwrap().contains("response.created"));
    }

    #[tokio::test]
    async fn http_bridge_heartbeats_do_not_refresh_idle_watchdog() {
        let dir = tempfile::tempdir().unwrap();
        let app = bridge_admission_test_app(dir.path(), 1, 500);
        let (response, body_sender) = pending_sse_response(
            b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_watchdog\"}}\n\n",
        );
        let heartbeat_task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(5)).await;
                if body_sender
                    .send(Ok(Frame::data(Bytes::from_static(b": keepalive\n\n"))))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        let (failure, _) = tokio::time::timeout(
            Duration::from_millis(150),
            pump_with_test_watchdogs(
                &app,
                response,
                Duration::from_secs(1),
                Duration::from_millis(30),
            ),
        )
        .await
        .expect("SSE heartbeats must not keep a stalled response alive");
        heartbeat_task.abort();

        assert_eq!(
            failure.liveness,
            Some(HttpBridgeLivenessFailure::UpstreamIdle)
        );
    }

    #[test]
    fn direct_progress_refreshes_only_associated_turn_deadlines() {
        let mut protocol = ProtocolState::new(ProtocolLimits::default()).unwrap();
        let first = protocol
            .admit_response_create(&serde_json::json!({"type":"response.create","input":[]}))
            .unwrap();
        let second = protocol
            .admit_response_create(&serde_json::json!({"type":"response.create","input":[]}))
            .unwrap();
        let original = tokio::time::Instant::now() + Duration::from_secs(1);
        let mut deadlines = HashMap::from([(first, original), (second, original)]);

        refresh_turn_deadlines(&mut deadlines, [&second], Duration::from_secs(30));

        assert_eq!(deadlines[&first], original);
        assert!(deadlines[&second] > original);
        assert_eq!(earliest_turn_deadline(&deadlines).unwrap().0, first);
    }

    #[tokio::test]
    async fn direct_reconnect_handshake_response_is_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let stalled_server = tokio::spawn(async move {
            let (_stream, _) = upstream.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let (app, _, _, _) = direct_test_app_with_upstream(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
        );
        let mut headers = hyper::HeaderMap::new();
        headers.insert(AUTHORIZATION, "Bearer caller-token".parse().unwrap());

        let error = match app
            .connect_direct_upstream_with_timeout(
                "a",
                None,
                "/v1/responses",
                &headers,
                true,
                Duration::from_millis(30),
            )
            .await
        {
            Ok(_) => panic!("stalled upstream handshake unexpectedly connected"),
            Err(error) => error,
        };
        stalled_server.abort();

        assert!(format!("{error:#}").contains("handshake response timed out"));
    }

    #[tokio::test]
    async fn http_bridge_partial_json_cannot_bypass_missing_created_watchdog() {
        let dir = tempfile::tempdir().unwrap();
        let app = bridge_admission_test_app(dir.path(), 1, 500);
        let (mut response, _body_sender) = pending_sse_response(b"{\"response\":");
        response
            .headers_mut()
            .insert(CONTENT_TYPE, "application/json".parse().unwrap());

        let (failure, receiver) = pump_with_test_watchdogs(
            &app,
            response,
            Duration::from_millis(30),
            Duration::from_secs(1),
        )
        .await;

        assert_eq!(
            failure.liveness,
            Some(HttpBridgeLivenessFailure::MissingResponseCreated)
        );
        assert!(!failure.delivered_event);
        assert!(receiver.is_empty());
    }

    #[tokio::test]
    async fn http_bridge_error_body_cannot_bypass_missing_created_watchdog() {
        let dir = tempfile::tempdir().unwrap();
        let app = bridge_admission_test_app(dir.path(), 1, 500);
        let (mut response, _body_sender) = pending_sse_response(b"{\"error\":");
        *response.status_mut() = StatusCode::BAD_GATEWAY;
        response
            .headers_mut()
            .insert(CONTENT_TYPE, "application/json".parse().unwrap());

        let (failure, receiver) = pump_with_test_watchdogs(
            &app,
            response,
            Duration::from_millis(30),
            Duration::from_secs(1),
        )
        .await;

        assert_eq!(
            failure.liveness,
            Some(HttpBridgeLivenessFailure::MissingResponseCreated)
        );
        assert!(!failure.delivered_event);
        assert!(receiver.is_empty());
    }

    #[tokio::test]
    async fn http_bridge_liveness_error_is_typed_and_nonretryable() {
        let (sender, mut receiver) = mpsc::channel(1);
        let outbound = BridgeSender {
            sender,
            generation: 7,
        };
        send_ws_nonretryable_liveness_error(&outbound, HttpBridgeLivenessFailure::UpstreamIdle)
            .await;
        let (generation, message) = receiver.recv().await.unwrap();
        assert_eq!(generation, 7);
        let payload: serde_json::Value =
            serde_json::from_str(message.into_text().unwrap().as_ref()).unwrap();
        assert_eq!(payload["status"], 504);
        assert_eq!(payload["error"]["code"], "upstream_idle_timeout");
        assert_eq!(payload["error"]["retryable"], false);
    }

    #[tokio::test]
    async fn bridge_capacity_never_evicts_active_turn_and_returns_retryable_response() {
        let dir = tempfile::tempdir().unwrap();
        let app = bridge_admission_test_app(dir.path(), 1, 20);
        let first = app.admit_bridge_session().await.unwrap();
        let turn =
            BridgeTurnGuard::new(first.activity.clone(), app.bridge_sessions_changed.clone());

        assert!(app.admit_bridge_session().await.is_none());
        let response = bridge_capacity_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()["retry-after"], "1");

        drop(turn);
        app.finish_bridge_session(first.id).await;
    }

    #[tokio::test]
    async fn bridge_lru_eviction_closes_idle_socket_before_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let app = bridge_admission_test_app(dir.path(), 1, 1_000);
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = tcp.local_addr().unwrap();
        let listener = ListenerConfig {
            address,
            pool: "default".into(),
        };
        let proxy = tokio::spawn(app.clone().serve_tcp("default".into(), listener, tcp));

        let mut first = connect_test_websocket(address).await;
        let second = tokio::time::timeout(Duration::from_secs(2), connect_test_websocket(address))
            .await
            .expect("replacement bridge admission timed out");
        let first_end = tokio::time::timeout(Duration::from_secs(1), first.next())
            .await
            .expect("evicted bridge did not close");
        assert!(matches!(first_end, None | Some(Ok(Message::Close(_)))));
        assert_eq!(app.bridge_sessions.lock().await.len(), 1);

        drop(second);
        proxy.abort();
    }

    #[tokio::test]
    async fn bridge_idle_timeout_waits_for_active_turn_to_finish() {
        let activity = Arc::new(BridgeSessionActivity::new());
        let changed = Arc::new(Notify::new());
        let turn = BridgeTurnGuard::new(activity.clone(), changed.clone());
        assert!(
            tokio::time::timeout(
                Duration::from_millis(25),
                wait_for_bridge_idle_timeout(
                    activity.clone(),
                    changed.clone(),
                    Duration::from_millis(5),
                ),
            )
            .await
            .is_err()
        );

        drop(turn);
        tokio::time::timeout(
            Duration::from_millis(25),
            wait_for_bridge_idle_timeout(
                activity,
                Arc::new(Notify::new()),
                Duration::from_millis(5),
            ),
        )
        .await
        .expect("idle timeout did not resume after the active turn ended");
    }

    #[test]
    fn retries_only_intended_pre_output_statuses() {
        assert!(!retryable_http_status(
            StatusCode::TOO_MANY_REQUESTS,
            &Method::POST,
            "/realtime/calls",
        ));
        assert!(!retryable_http_status(
            StatusCode::INTERNAL_SERVER_ERROR,
            &Method::POST,
            "/responses",
        ));
        assert!(retryable_http_status(
            StatusCode::BAD_GATEWAY,
            &Method::POST,
            "/responses",
        ));
        assert!(!retryable_http_status(
            StatusCode::BAD_GATEWAY,
            &Method::POST,
            "/realtime/calls",
        ));
        assert!(!retryable_http_status(
            StatusCode::SERVICE_UNAVAILABLE,
            &Method::POST,
            "/anything-new",
        ));
    }

    #[test]
    fn downstream_prefixes_normalize_to_one_stripped_path_space() {
        let dir = tempfile::tempdir().unwrap();
        let (app, _, _, _) = direct_test_app(dir.path());
        let authorized = |raw: &str| app.authorized_path(&raw.parse::<Uri>().unwrap());
        // `/responses`, upgrade sideband paths, call creation, and the context surface
        // resolve identically under both prefixes, so routing, affinity, quota, and
        // retry handling cannot diverge across the cutover.
        for stripped in [
            "/responses",
            "/responses?stream=true",
            "/live/rtc_abcdefghijkl",
            "/realtime?call_id=rtc_abcdefghijkl",
            "/realtime/calls",
            "/alpha/history/v2/list_items?cursor=opaque",
            "/alpha/notes/v2/read_file",
        ] {
            assert_eq!(
                authorized(&format!("/0123456789abcdef/v1{stripped}")).as_deref(),
                Some(stripped),
                "v1 prefix for {stripped}"
            );
            assert_eq!(
                authorized(&format!("/0123456789abcdef/backend-api/codex{stripped}")).as_deref(),
                Some(stripped),
                "backend prefix for {stripped}"
            );
        }
        // A doubled backend prefix collapses instead of forwarding a doubled upstream
        // path that would miss both upstream and the path-keyed affinity matchers.
        assert_eq!(
            authorized("/0123456789abcdef/backend-api/codex/backend-api/codex/responses")
                .as_deref(),
            Some("/responses")
        );
        assert_eq!(
            authorized("/0123456789abcdef/v1/backend-api/codex/responses").as_deref(),
            Some("/responses")
        );
        // Secret-less, wrong-secret, and wrong-prefix requests stay rejected.
        for rejected in [
            "/responses",
            "/v1/responses",
            "/backend-api/codex/responses",
            "/wrong-secret/v1/responses",
            "/wrong-secret/backend-api/codex/responses",
            "/0123456789abcdef/backend-api/responses",
            "/0123456789abcdef/backend-api/codexevil/responses",
            "/0123456789abcdef/v1evil/responses",
            "/0123456789abcdef/v2/responses",
        ] {
            assert_eq!(authorized(rejected), None, "must reject {rejected}");
        }
        assert!(App::is_backend_shaped_downstream_path(
            "/0123456789abcdef/backend-api/codex/responses"
        ));
        assert!(!App::is_backend_shaped_downstream_path(
            "/0123456789abcdef/v1/responses"
        ));
    }

    #[test]
    fn websocket_beta_tokens_follow_the_stripped_responses_path() {
        let mut headers = hyper::HeaderMap::new();
        headers.insert("openai-beta", "responses=experimental".parse().unwrap());
        normalize_websocket_beta(&mut headers, "/responses");
        assert_eq!(headers["openai-beta"], "responses_websockets=2026-02-06");

        let mut headers = hyper::HeaderMap::new();
        headers.insert(
            "openai-beta",
            "foo, responses_websockets=2026-02-06".parse().unwrap(),
        );
        normalize_websocket_beta(&mut headers, "/realtime?call_id=rtc_abcdefghijkl");
        assert_eq!(headers["openai-beta"], "foo");

        let mut headers = hyper::HeaderMap::new();
        headers.insert(
            "openai-beta",
            "responses_websockets=2026-02-06".parse().unwrap(),
        );
        normalize_websocket_beta(&mut headers, "/live/rtc_abcdefghijkl");
        assert!(!headers.contains_key("openai-beta"));
    }

    #[test]
    fn only_shared_reachability_errors_are_account_neutral() {
        for kind in [
            std::io::ErrorKind::NetworkUnreachable,
            std::io::ErrorKind::HostUnreachable,
            std::io::ErrorKind::AddrNotAvailable,
        ] {
            assert!(is_shared_network_io_error(&std::io::Error::from(kind)));
        }
        for kind in [
            std::io::ErrorKind::ConnectionRefused,
            std::io::ErrorKind::ConnectionReset,
            std::io::ErrorKind::TimedOut,
        ] {
            assert!(!is_shared_network_io_error(&std::io::Error::from(kind)));
        }
        assert!(is_shared_network_io_error(
            &std::io::Error::from_raw_os_error(libc::ENETUNREACH,)
        ));
    }

    #[test]
    fn stale_anchor_errors_keep_the_codex_retry_classifier() {
        let associated = previous_response_not_found_event("resp_current");
        assert_eq!(
            associated
                .pointer("/response/error/code")
                .and_then(serde_json::Value::as_str),
            Some("previous_response_not_found")
        );
        let unassociated = previous_response_not_found_error();
        assert_eq!(
            unassociated
                .pointer("/error/code")
                .and_then(serde_json::Value::as_str),
            Some("previous_response_not_found")
        );
        assert!(!associated.to_string().contains("previous_response_id"));
        assert!(!unassociated.to_string().contains("previous_response_id"));
    }

    #[test]
    fn file_finalization_requires_explicit_success_status() {
        assert!(is_authoritative_file_finalize_success(
            br#"{"status":"success"}"#
        ));
        assert!(is_authoritative_file_finalize_success(
            br#"{"status":"SUCCESS"}"#
        ));
        assert!(!is_authoritative_file_finalize_success(
            br#"{"status":"retry"}"#
        ));
        assert!(!is_authoritative_file_finalize_success(br#"{"ok":true}"#));
    }

    #[test]
    fn codex_quota_header_allowlist_excludes_identity_headers() {
        assert!(is_safe_codex_quota_header("x-codex-tertiary-reset-at"));
        assert!(is_safe_codex_quota_header(
            "x-codex-team-primary-window-minutes"
        ));
        assert!(is_safe_codex_quota_header("x-codex-plan-limit-name"));
        assert!(!is_safe_codex_quota_header("x-codex-account-id"));
        assert!(!is_safe_codex_quota_header("x-codex-turn-metadata"));
    }

    #[test]
    fn rewrites_legacy_compact_request_for_current_responses_protocol() {
        let bytes = rewrite_legacy_compact_request(
            br#"{"input":[{"type":"message","content":"hello"}],"store":true,"stream":false,"tools":[]}"#,
        )
        .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["stream"], true);
        assert_eq!(value["store"], false);
        assert!(value.get("tools").is_none());
        assert_eq!(
            value["input"].as_array().unwrap().last().unwrap()["type"],
            "compaction_trigger"
        );
        assert_eq!(
            responses_path_for_legacy_compact("/responses/compact?test=1"),
            "/responses?test=1"
        );

        let mut headers = hyper::HeaderMap::new();
        headers.insert(
            "x-codex-turn-metadata",
            r#"{"thread_id":"task"}"#.parse().unwrap(),
        );
        mark_compaction_request(&mut headers).unwrap();
        let metadata: serde_json::Value =
            serde_json::from_str(headers["x-codex-turn-metadata"].to_str().unwrap()).unwrap();
        assert_eq!(metadata["thread_id"], "task");
        assert_eq!(metadata["request_kind"], "compaction");
    }

    #[tokio::test]
    async fn direct_cache_cohort_places_siblings_before_thread_aliases() {
        let dir = tempfile::tempdir().unwrap();
        let (app, listener, router, stats) = direct_test_app(dir.path());
        assert!(
            router
                .bind(router.affinity.key("prompt-cache:tree"), "a")
                .await
        );
        assert!(router.bind(router.affinity.key("session:tree"), "b").await);
        for child in ["child-one", "child-two"] {
            assert!(
                router
                    .bind(router.affinity.key(&format!("thread:{child}")), "b")
                    .await
            );
            let mut headers = hyper::HeaderMap::new();
            headers.insert("session-id", "tree".parse().unwrap());
            headers.insert("thread-id", child.parse().unwrap());
            let replay = ReplayBody::from_bytes(
                Bytes::from_static(br#"{"input":[],"prompt_cache_key":"tree"}"#),
                app.config.proxy.max_request_bytes,
                app.config.proxy.max_spool_bytes,
                stats.clone(),
            )
            .unwrap();
            let route = app
                .route_websocket_frame(&listener, &headers, &replay, Some("b"))
                .await
                .unwrap();
            assert_eq!(route.account_id, "a");
        }
    }

    #[tokio::test]
    async fn direct_fresh_sessions_spread_across_accounts_by_active_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let (app, listener, _, stats) = direct_test_app(dir.path());
        let route = async |session: Option<&str>| {
            let mut headers = hyper::HeaderMap::new();
            if let Some(session) = session {
                headers.insert("session-id", session.parse().unwrap());
            }
            let replay = ReplayBody::from_bytes(
                Bytes::from_static(br#"{"input":[]}"#),
                app.config.proxy.max_request_bytes,
                app.config.proxy.max_spool_bytes,
                stats.clone(),
            )
            .unwrap();
            app.route_websocket_frame(&listener, &headers, &replay, None)
                .await
                .unwrap()
                .account_id
        };
        let first = route(Some("ada")).await;
        // Work without a session key leaves no session behind, so the next new session
        // follows active sessions rather than alternating with the last pick.
        let other = route(None).await;
        assert_ne!(other, first);
        assert_eq!(route(Some("grace")).await, other);
        // A returning session keeps its account.
        assert_eq!(route(Some("ada")).await, first);
    }

    #[tokio::test]
    async fn direct_session_cohort_and_parent_place_fresh_children_without_rebinding_parent() {
        let dir = tempfile::tempdir().unwrap();
        let (app, listener, router, stats) = direct_test_app(dir.path());
        let parent = router.affinity.key("thread:parent");
        assert!(router.bind(parent.clone(), "a").await);
        let replay = ReplayBody::from_bytes(
            Bytes::from_static(br#"{"input":[]}"#),
            app.config.proxy.max_request_bytes,
            app.config.proxy.max_spool_bytes,
            stats,
        )
        .unwrap();
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-codex-parent-thread-id", "parent".parse().unwrap());
        headers.insert("thread-id", "first-child".parse().unwrap());
        headers.insert("session-id", "tree".parse().unwrap());
        let first = app
            .route_websocket_frame(&listener, &headers, &replay, Some("b"))
            .await
            .unwrap();
        assert_eq!(first.account_id, "a");
        for key in first.soft_keys {
            assert_ne!(key, parent);
            assert!(router.bind(key, "a").await);
        }
        assert!(router.bind(parent.clone(), "b").await);
        headers.insert("thread-id", "second-child".parse().unwrap());
        let second = app
            .route_websocket_frame(&listener, &headers, &replay, Some("b"))
            .await
            .unwrap();
        assert_eq!(
            second.account_id, "a",
            "session cohort wins over moved parent"
        );
        for key in second.soft_keys {
            assert!(router.bind(key, "a").await);
        }
        assert_eq!(router.affinity.get(&parent).await.unwrap().account_id, "b");
        headers.remove("session-id");
        let existing = app
            .route_websocket_frame(&listener, &headers, &replay, Some("b"))
            .await
            .unwrap();
        assert_eq!(
            existing.account_id, "a",
            "without a cohort an existing child keeps its own affinity"
        );
    }

    #[tokio::test]
    async fn direct_hard_owner_does_not_move_shared_cohort_or_parent() {
        for owner_kind in ["previous-response", "turn-state", "file"] {
            let dir = tempfile::tempdir().unwrap();
            let (app, listener, router, stats) = direct_test_app(dir.path());
            let cache = router.affinity.key("prompt-cache:tree");
            let session = router.affinity.key("session:tree");
            let parent = router.affinity.key("thread:parent");
            for key in [&cache, &session, &parent] {
                assert!(router.bind(key.clone(), "a").await);
            }
            let owner = router.affinity.key(&format!("{owner_kind}:owned"));
            if owner_kind == "file" {
                assert!(app.file_owners.put(owner, "b".into(), 0).await);
            } else {
                assert!(router.bind(owner, "b").await);
            }
            let mut headers = hyper::HeaderMap::new();
            headers.insert("session-id", "tree".parse().unwrap());
            headers.insert("thread-id", "child".parse().unwrap());
            headers.insert("x-codex-parent-thread-id", "parent".parse().unwrap());
            let mut body = serde_json::json!({"input":[], "prompt_cache_key":"tree"});
            match owner_kind {
                "previous-response" => body["previous_response_id"] = "owned".into(),
                "turn-state" => {
                    headers.insert("x-codex-turn-state", "owned".parse().unwrap());
                }
                "file" => {
                    body["input"] = serde_json::json!([{"role":"user","content":[{"type":"input_file","file_id":"owned"}]}])
                }
                _ => unreachable!(),
            }
            let replay = ReplayBody::from_bytes(
                Bytes::from(serde_json::to_vec(&body).unwrap()),
                app.config.proxy.max_request_bytes,
                app.config.proxy.max_spool_bytes,
                stats,
            )
            .unwrap();
            let route = app
                .route_websocket_frame(&listener, &headers, &replay, None)
                .await
                .unwrap();
            assert_eq!(route.account_id, "b", "{owner_kind}");
            assert!(route.hard_owner);
            for key in route.soft_keys {
                assert!(router.bind(key, "b").await);
            }
            for key in [&cache, &session, &parent] {
                assert_eq!(
                    router.affinity.get(key).await.unwrap().account_id,
                    "a",
                    "{owner_kind}"
                );
            }
            assert_eq!(
                router
                    .affinity
                    .get(&router.affinity.key("thread:child"))
                    .await
                    .unwrap()
                    .account_id,
                "b"
            );
        }
    }

    #[tokio::test]
    async fn direct_exhausted_parent_placement_never_rebinds_parent() {
        let dir = tempfile::tempdir().unwrap();
        let (app, listener, router, stats) = direct_test_app(dir.path());
        let parent = router.affinity.key("thread:parent");
        assert!(router.bind(parent.clone(), "a").await);
        let mut usage = hyper::HeaderMap::new();
        usage.insert("x-codex-primary-used-percent", "100".parse().unwrap());
        router.observe_headers("a", &usage).await;
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-codex-parent-thread-id", "parent".parse().unwrap());
        headers.insert("thread-id", "fresh-child".parse().unwrap());
        let replay = ReplayBody::from_bytes(
            Bytes::from_static(br#"{"input":[]}"#),
            app.config.proxy.max_request_bytes,
            app.config.proxy.max_spool_bytes,
            stats,
        )
        .unwrap();
        let route = app
            .route_websocket_frame(&listener, &headers, &replay, None)
            .await
            .unwrap();
        assert_eq!(route.account_id, "b");
        assert_eq!(
            router.affinity.get(&parent).await.unwrap().account_id,
            "a",
            "selection must not prebind parent"
        );
        for key in route.soft_keys {
            assert!(router.bind(key, "b").await);
        }
        assert_eq!(
            router.affinity.get(&parent).await.unwrap().account_id,
            "a",
            "success must not rebind parent"
        );
        assert_eq!(
            router
                .affinity
                .get(&router.affinity.key("thread:fresh-child"))
                .await
                .unwrap()
                .account_id,
            "b"
        );
    }

    #[tokio::test]
    async fn direct_fresh_frame_rotates_off_exhausted_socket_account() {
        let dir = tempfile::tempdir().unwrap();
        let (app, listener, router, stats) = direct_test_app(dir.path());
        let pool = &app.config.pools["default"];
        assert_eq!(
            router
                .select("default", pool, None, None)
                .await
                .unwrap()
                .account_id,
            "a"
        );
        let mut usage = hyper::HeaderMap::new();
        usage.insert("x-codex-primary-used-percent", "100".parse().unwrap());
        router.observe_headers("a", &usage).await;
        let session = router.affinity.key("session:transport");
        assert!(router.bind(session, "a").await);
        let mut headers = hyper::HeaderMap::new();
        headers.insert("session-id", "transport".parse().unwrap());

        let replay = ReplayBody::from_bytes(
            Bytes::from_static(
                br#"{"type":"response.create","client_metadata":{"thread_id":"fresh"},"input":[]}"#,
            ),
            app.config.proxy.max_request_bytes,
            app.config.proxy.max_spool_bytes,
            stats,
        )
        .unwrap();
        let route = app
            .route_websocket_frame(&listener, &headers, &replay, Some("a"))
            .await
            .unwrap();

        assert_eq!(route.account_id, "b");
        assert!(!route.hard_owner);
        for key in route.soft_keys {
            assert!(router.bind(key, "b").await);
        }
        assert_eq!(
            router
                .affinity
                .get(&router.affinity.key("session:transport"))
                .await
                .unwrap()
                .account_id,
            "b"
        );
    }

    fn managed_direct_test_app(
        dir: &std::path::Path,
        home: &std::path::Path,
    ) -> (Arc<App>, ListenerConfig, Arc<Router>) {
        let (template, listener, _, _) = direct_test_app(dir);
        let mut config = (*template.config).clone();
        config.accounts.insert(
            "a".into(),
            AccountConfig::CodexHome {
                path: home.to_owned(),
            },
        );
        let config = Arc::new(config);
        let router = Arc::new(Router::new(&config, template.router.affinity.clone()));
        let app = App::new_unvalidated(config, router.clone(), Arc::new(Stats::default())).unwrap();
        (app, listener, router)
    }

    #[tokio::test]
    async fn managed_usage_scheduler_recovers_without_traffic_and_honors_manual_refresh() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("managed");
        let now = chrono::Utc::now().timestamp() as u64;
        fs::create_dir_all(&home).unwrap();
        fs::write(
            home.join("auth.json"),
            serde_json::to_vec(&serde_json::json!({"tokens": {
                "access_token": crate::auth::tests::jwt(now + 3600, "usage"),
                "refresh_token": "test-refresh-token",
                "account_id": "workspace-a"
            }}))
            .unwrap(),
        )
        .unwrap();
        let (mut app, _, router) = managed_direct_test_app(dir.path(), &home);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        Arc::get_mut(&mut app).unwrap().usage_url =
            format!("http://{address}/backend-api/wham/usage")
                .parse()
                .unwrap();
        // Start with an unreachable upstream, as when the service starts before networking.
        drop(listener);
        let requested = Arc::new(Notify::new());
        let worker_app = app.clone();
        let worker_requested = requested.clone();
        let worker = tokio::spawn(async move {
            worker_app.run_usage_refresh(worker_requested).await;
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while app.stats.usage_fetch_failures.load(Ordering::Relaxed) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("startup fetch must be attempted without inference");
        assert_eq!(
            router.routing_snapshot().await.account_states["a"].usage_percent,
            None
        );

        let listener = TcpListener::bind(address).await.unwrap();
        let (_, server) = serve_usage_responses_on(listener, 2).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            while app.stats.usage_fetch_successes.load(Ordering::Relaxed) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("failed startup fetch must recover without inference or manual refresh");
        assert_eq!(
            router.routing_snapshot().await.account_states["a"].usage_percent,
            Some(81)
        );

        // After success the next normal poll is five minutes away. A manual request wakes it.
        requested.notify_one();
        let requests = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("manual refresh must bypass the normal poll delay")
            .unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            requests
                .iter()
                .all(|request| request.starts_with("GET /backend-api/wham/usage "))
        );
        worker.abort();
        let _ = worker.await;
    }

    #[tokio::test]
    async fn managed_usage_fetches_each_account_and_isolates_failures() {
        use crate::auth::tests::jwt;

        let dir = tempfile::tempdir().unwrap();
        let now = chrono::Utc::now().timestamp() as u64;
        let home_a = dir.path().join("managed-a");
        let home_b = dir.path().join("managed-b");
        for (home, token, account_id) in [
            (&home_a, jwt(now + 3_600, "usage-a"), "workspace-a"),
            (&home_b, jwt(now + 3_600, "usage-b"), "workspace-b"),
        ] {
            fs::create_dir_all(home).unwrap();
            fs::write(
                home.join("auth.json"),
                serde_json::to_vec(&serde_json::json!({"tokens": {
                    "access_token": token,
                    "refresh_token": "test-refresh-token",
                    "account_id": account_id
                }}))
                .unwrap(),
            )
            .unwrap();
        }

        let (template, _, _, _) = direct_test_app(dir.path());
        let mut config = (*template.config).clone();
        config.accounts = BTreeMap::from([
            ("a".into(), AccountConfig::CodexHome { path: home_a }),
            ("b".into(), AccountConfig::CodexHome { path: home_b }),
        ]);
        let config = Arc::new(config);
        let router = Arc::new(Router::new(&config, template.router.affinity.clone()));
        let stats = Arc::new(Stats::default());
        let (usage_url, server) = serve_usage_responses(2).await;
        let mut app = App::new_unvalidated(config, router.clone(), stats.clone()).unwrap();
        Arc::get_mut(&mut app).unwrap().usage_url = usage_url;

        let mut prior = hyper::HeaderMap::new();
        prior.insert("x-codex-primary-used-percent", "42".parse().unwrap());
        router.observe_headers("b", &prior).await;

        app.refresh_managed_usage_at(now).await;

        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            requests
                .iter()
                .all(|request| { request.starts_with("GET /backend-api/wham/usage HTTP/1.1\r\n") })
        );
        assert!(requests.iter().any(|request| {
            request
                .to_ascii_lowercase()
                .contains("chatgpt-account-id: workspace-a")
        }));
        assert!(requests.iter().any(|request| {
            request
                .to_ascii_lowercase()
                .contains("chatgpt-account-id: workspace-b")
        }));
        assert!(requests.iter().all(|request| {
            request
                .to_ascii_lowercase()
                .contains("authorization: bearer e30.")
        }));

        let snapshot = router.routing_snapshot().await;
        let account_a = &snapshot.account_states["a"];
        assert_eq!(account_a.usage_percent, Some(81));
        assert_eq!(account_a.usage_updated_at_unix, Some(now as i64));
        assert_eq!(account_a.usage_windows["primary"].used_percent, Some(19));
        assert_eq!(
            account_a.usage_windows["primary"].reset_at_unix,
            Some(1_789_000_000)
        );
        assert_eq!(
            account_a.usage_windows["primary"].limit_window_seconds,
            Some(18_000)
        );
        assert_eq!(account_a.usage_windows["secondary"].used_percent, Some(81));
        assert!(account_a.quota_windows.is_empty());
        assert_eq!(snapshot.account_states["b"].usage_percent, Some(42));
        assert_eq!(
            stats.usage_fetch_accounts_checked.load(Ordering::Relaxed),
            2
        );
        assert_eq!(stats.usage_fetch_successes.load(Ordering::Relaxed), 1);
        assert_eq!(stats.usage_fetch_failures.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn managed_usage_retries_unauthorized_with_refreshed_credentials() {
        use crate::auth::tests::{jwt, serve_refresh_response, test_resolver};

        let dir = tempfile::tempdir().unwrap();
        let now = chrono::Utc::now().timestamp() as u64;
        let home = dir.path().join("managed");
        let old_token = jwt(now + 3_600, "old-usage-token");
        let new_token = jwt(now + 7_200, "new-usage-token");
        fs::create_dir_all(&home).unwrap();
        fs::write(
            home.join("auth.json"),
            serde_json::to_vec(&serde_json::json!({"tokens": {
                "access_token": old_token,
                "refresh_token": "test-refresh-token",
                "account_id": "workspace"
            }}))
            .unwrap(),
        )
        .unwrap();

        let refresh_url = serve_refresh_response(
            "200 OK",
            serde_json::json!({
                "access_token": new_token,
                "refresh_token": "replacement-refresh-token",
                "expires_in": 7_200
            }),
        )
        .await;
        let (usage_url, server) = serve_usage_sequence().await;
        let (template, _, _, _) = direct_test_app(dir.path());
        let mut config = (*template.config).clone();
        config.accounts = BTreeMap::from([(
            "managed".into(),
            AccountConfig::CodexHome { path: home.clone() },
        )]);
        let config = Arc::new(config);
        let router = Arc::new(Router::new(&config, template.router.affinity.clone()));
        let stats = Arc::new(Stats::default());
        let mut app = App::new_unvalidated(config, router.clone(), stats.clone()).unwrap();
        let app_mut = Arc::get_mut(&mut app).unwrap();
        app_mut.auth = test_resolver(&[&home], refresh_url);
        app_mut.usage_url = usage_url;

        app.refresh_managed_usage_at(now).await;

        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            requests[0]
                .to_ascii_lowercase()
                .contains(&format!("authorization: bearer {old_token}").to_ascii_lowercase())
        );
        assert!(
            requests[1]
                .to_ascii_lowercase()
                .contains(&format!("authorization: bearer {new_token}").to_ascii_lowercase())
        );
        assert_eq!(
            router.routing_snapshot().await.account_states["managed"].usage_percent,
            Some(27)
        );
        assert_eq!(stats.usage_fetch_successes.load(Ordering::Relaxed), 1);
        assert_eq!(stats.usage_fetch_failures.load(Ordering::Relaxed), 0);
    }

    async fn serve_usage_sequence() -> (Uri, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let mut chunk = [0u8; 1024];
                while bytes.len() < 16 * 1024 {
                    let read = stream.read(&mut chunk).await.unwrap();
                    if read == 0 {
                        break;
                    }
                    bytes.extend_from_slice(&chunk[..read]);
                    if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                requests.push(String::from_utf8(bytes).unwrap());
                let (status, body) = if attempt == 0 {
                    ("401 Unauthorized", "{}".to_owned())
                } else {
                    (
                        "200 OK",
                        serde_json::json!({"rate_limit": {
                            "primary_window": {
                                "used_percent": 27,
                                "reset_at": 1_789_000_000,
                                "limit_window_seconds": 18_000
                            }
                        }})
                        .to_string(),
                    )
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
            requests
        });
        (
            format!("http://{address}/backend-api/wham/usage")
                .parse()
                .unwrap(),
            server,
        )
    }

    async fn serve_usage_responses(
        expected_requests: usize,
    ) -> (Uri, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        serve_usage_responses_on(listener, expected_requests).await
    }

    async fn serve_usage_responses_on(
        listener: TcpListener,
        expected_requests: usize,
    ) -> (Uri, tokio::task::JoinHandle<Vec<String>>) {
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for _ in 0..expected_requests {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let mut chunk = [0u8; 1024];
                while bytes.len() < 16 * 1024 {
                    let read = stream.read(&mut chunk).await.unwrap();
                    if read == 0 {
                        break;
                    }
                    bytes.extend_from_slice(&chunk[..read]);
                    if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                let request = String::from_utf8(bytes).unwrap();
                let successful = request
                    .to_ascii_lowercase()
                    .contains("chatgpt-account-id: workspace-a");
                let (status, body) = if successful {
                    (
                        "200 OK",
                        serde_json::json!({"rate_limit": {
                            "primary_window": {
                                "used_percent": 19,
                                "reset_at": 1_789_000_000,
                                "limit_window_seconds": 18_000
                            },
                            "secondary_window": {
                                "used_percent": 81,
                                "reset_at": 1_789_500_000,
                                "limit_window_seconds": 604_800
                            },
                            "tertiary_window": null
                        }})
                        .to_string(),
                    )
                } else {
                    ("503 Service Unavailable", "{}".to_owned())
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                requests.push(request);
            }
            requests
        });
        (
            format!("http://{address}/backend-api/wham/usage")
                .parse()
                .unwrap(),
            server,
        )
    }

    #[tokio::test]
    async fn direct_hard_owner_authentication_error_quarantines_without_owner_migration() {
        use crate::auth::tests::{jwt, write_managed_auth};
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("managed");
        let now = chrono::Utc::now().timestamp() as u64;
        write_managed_auth(&home, &jwt(now + 3600, "rejected"));
        let (app, listener, router) = managed_direct_test_app(dir.path(), &home);
        let owner = router.affinity.key("turn-state:owned");
        assert!(router.bind(owner.clone(), "a").await);
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-codex-turn-state", "owned".parse().unwrap());
        let value = serde_json::json!({"type":"response.create","input":[]});
        let replay = ReplayBody::from_bytes(
            Bytes::from(value.to_string()),
            app.config.proxy.max_request_bytes,
            app.config.proxy.max_spool_bytes,
            app.stats.clone(),
        )
        .unwrap();
        let route = app
            .route_websocket_frame(&listener, &headers, &replay, Some("a"))
            .await
            .unwrap();
        assert!(route.hard_owner && route.non_previous_hard_owner);
        let credentials = app
            .auth
            .resolve(&app.config.accounts["a"], &headers)
            .await
            .unwrap();
        let mut protocol = ProtocolState::new(ProtocolLimits::default()).unwrap();
        let turn_id = protocol.admit_response_create(&value).unwrap();
        let mut turns = HashMap::from([(
            turn_id,
            DirectTurn {
                inference: app.router.start_inference(&route.account_id).await,
                route,
                request: Message::Text(value.to_string().into()),
                routing_value: value.clone(),
                value,
                lifecycle: LifecycleBuffer::new(true),
                lifecycle_deadline: None,
            },
        )]);
        let failure =
            websocket_protocol::classify_failure(&serde_json::json!({"type":"error", "error": {
                "type":"authentication_error", "message":"Please sign in again"
            }}));
        assert!(matches!(
            failure.kind,
            FailureKind::Authentication {
                requires_reauthentication: true
            }
        ));
        let replayed = app
            .try_replay_direct_turn(
                &mut protocol,
                &mut turns,
                turn_id,
                failure.kind,
                ReplayContext::default(),
                &listener,
                "/v1/responses",
                &headers,
                "a",
                &credentials,
            )
            .await
            .unwrap();
        assert!(replayed.is_none());
        assert_eq!(turns[&turn_id].route.account_id, "a");
        assert_eq!(router.affinity.get(&owner).await.unwrap().account_id, "a");
        assert!(
            router
                .select_exact(&app.config.pools["default"], "a")
                .await
                .is_none()
        );
        assert!(
            app.auth
                .ensure_bearer_usable(&app.config.accounts["a"], &credentials)
                .is_err()
        );
        assert_eq!(
            router
                .select("default", &app.config.pools["default"], None, None)
                .await
                .unwrap()
                .account_id,
            "b"
        );
    }

    #[tokio::test]
    async fn managed_transient_forced_refresh_failure_recovers_on_later_sweep() {
        use crate::auth::tests::{jwt, serve_refresh_response, test_resolver, write_managed_auth};
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("managed");
        let now = chrono::Utc::now().timestamp() as u64;
        write_managed_auth(&home, &jwt(now + 3600, "rejected"));
        let (mut app, _, router) = managed_direct_test_app(dir.path(), &home);
        let mut resolver = test_resolver(
            &[&home],
            serve_refresh_response(
                "503 Service Unavailable",
                serde_json::json!({"error":"temporarily_unavailable"}),
            )
            .await,
        );
        resolver.health = router.auth_health.clone();
        Arc::get_mut(&mut app).unwrap().auth = resolver;
        let failed = app
            .auth
            .resolve(&app.config.accounts["a"], &hyper::HeaderMap::new())
            .await
            .unwrap();
        assert!(
            app.auth
                .force_refresh(&app.config.accounts["a"], &failed)
                .await
                .is_err()
        );
        let state = router.routing_snapshot().await.account_states["a"].clone();
        assert!(!state.available);
        assert!(!state.reauth_required);
        assert_eq!(
            state.unavailable_reason.as_deref(),
            Some("access_token_rejected")
        );
        let replacement = jwt(now + 7200, "refreshed");
        let mut resolver = test_resolver(
            &[&home],
            serve_refresh_response(
                "200 OK",
                serde_json::json!({"access_token": replacement, "refresh_token": "new-grant"}),
            )
            .await,
        );
        resolver.health = router.auth_health.clone();
        Arc::get_mut(&mut app).unwrap().auth = resolver;
        app.refresh_managed_accounts_at(now).await;
        assert_eq!(app.stats.refresh_successes.load(Ordering::Relaxed), 1);
        let state = router.routing_snapshot().await.account_states["a"].clone();
        assert!(state.available);
        assert!(!state.reauth_required);
        assert!(
            router
                .select_exact(&app.config.pools["default"], "a")
                .await
                .is_some()
        );
        assert_eq!(
            app.auth
                .resolve(&app.config.accounts["a"], &hyper::HeaderMap::new())
                .await
                .unwrap()
                .authorization,
            format!("Bearer {replacement}")
        );
        assert!(
            app.auth
                .ensure_bearer_usable(&app.config.accounts["a"], &failed)
                .is_err()
        );
    }

    #[tokio::test]
    async fn direct_hard_owner_quota_marks_account_without_cross_account_replay() {
        let dir = tempfile::tempdir().unwrap();
        let (app, listener, router, stats) = direct_test_app(dir.path());
        let pool = &app.config.pools["default"];
        assert_eq!(
            router
                .select("default", pool, None, None)
                .await
                .unwrap()
                .account_id,
            "a"
        );
        let turn_state = router.affinity.key("turn-state:opaque");
        assert!(router.bind(turn_state, "a").await);
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-codex-turn-state", "opaque".parse().unwrap());
        let value = serde_json::json!({"type":"response.create","input":[]});
        let replay = ReplayBody::from_bytes(
            Bytes::copy_from_slice(value.to_string().as_bytes()),
            app.config.proxy.max_request_bytes,
            app.config.proxy.max_spool_bytes,
            stats,
        )
        .unwrap();
        let route = app
            .route_websocket_frame(&listener, &headers, &replay, Some("a"))
            .await
            .unwrap();
        assert!(route.hard_owner);

        let mut protocol = ProtocolState::new(ProtocolLimits::default()).unwrap();
        let turn_id = protocol.admit_response_create(&value).unwrap();
        let mut turns = HashMap::from([(
            turn_id,
            DirectTurn {
                inference: app.router.start_inference(&route.account_id).await,
                route,
                request: Message::Text(value.to_string().into()),
                routing_value: value.clone(),
                value,
                lifecycle: LifecycleBuffer::new(true),
                lifecycle_deadline: None,
            },
        )]);
        let replayed = app
            .try_replay_direct_turn(
                &mut protocol,
                &mut turns,
                turn_id,
                FailureKind::Quota,
                ReplayContext::default(),
                &listener,
                "/v1/responses",
                &headers,
                "a",
                &Credentials {
                    authorization: "Bearer token-a".into(),
                    account_id: None,
                },
            )
            .await
            .unwrap();

        assert!(replayed.is_none());
        assert_eq!(
            router
                .select("default", pool, None, None)
                .await
                .unwrap()
                .account_id,
            "b"
        );
    }

    #[tokio::test]
    async fn stamped_direct_route_aborts_after_affinity_invalidate_mid_resolve() {
        let dir = tempfile::tempdir().unwrap();
        let (app, listener, router, stats) = direct_test_app(dir.path());
        let turn_state = router.affinity.key("turn-state:opaque");
        assert!(router.bind(turn_state, "a").await);
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-codex-turn-state", "opaque".parse().unwrap());
        headers.insert(AUTHORIZATION, "Bearer caller-token".parse().unwrap());
        let value = serde_json::json!({"type":"response.create","input":[]});
        let replay = ReplayBody::from_bytes(
            Bytes::copy_from_slice(value.to_string().as_bytes()),
            app.config.proxy.max_request_bytes,
            app.config.proxy.max_spool_bytes,
            stats,
        )
        .unwrap();
        let route = app
            .route_websocket_frame(&listener, &headers, &replay, None)
            .await
            .unwrap();
        assert_eq!(route.account_id, "a");
        assert!(route.hard_owner);
        let stamped_generation = route.account_generation;

        // Mid-resolve race: an auth failure invalidates the account epoch and marks the
        // account needing login while credential resolution is in flight.
        router.auth_failure("a").await;

        // The stamped connect must abort before touching the wire, not send stale.
        let error = match app
            .connect_direct_upstream_with_selection(&route, "/v1/responses", &headers, false)
            .await
        {
            Ok(_) => panic!("stale stamped route unexpectedly connected"),
            Err(error) => error,
        };
        assert!(
            format!("{error:#}").contains("changed during credential resolution"),
            "unexpected error: {error:#}"
        );
        assert_ne!(router.current_generation("a").await, stamped_generation);
    }

    #[tokio::test]
    async fn slow_resolve_must_not_exclude_healthy_preferred_account() {
        // P2 regression: preferred A resolves slowly but stays healthy. The old slow
        // path excluded A and re-selected B; the next fence then rejected B as
        // PreferredSuperseded (A still healthy+preferred), burning the 2-attempt
        // budget into a 503 on both the HTTP and WS handshake loops.
        let dir = tempfile::tempdir().unwrap();
        let (app, _, router, _) = direct_test_app(dir.path());
        let pool = &app.config.pools["default"];
        router.set_preferred("default", Some("a".to_owned())).await;

        // Attempt 0: fresh pick lands on healthy preferred A and validates clean.
        let selected = router.select("default", pool, None, None).await.unwrap();
        assert_eq!(selected.account_id, "a");
        assert!(
            router
                .validate_selection(&selected, "default", pool)
                .await
                .is_ok()
        );

        // A normal fresh selection still retains the healthy preferred account;
        // credential latency alone must never introduce an exclusion.
        let fresh = router.select("default", pool, None, None).await.unwrap();
        assert_eq!(fresh.account_id, "a");
        assert!(
            router
                .validate_selection(&fresh, "default", pool)
                .await
                .is_ok()
        );

        // An explicit retry exclusion is different: its stamped choice must remain
        // valid even while A is preferred. The former fence contradicted this
        // deliberate failover decision by immediately selecting A again.
        let reselected = router
            .select("default", pool, None, Some(&selected.account_id))
            .await
            .unwrap();
        assert_eq!(reselected.account_id, "b");
        assert!(
            router
                .validate_selection(&reselected, "default", pool)
                .await
                .is_ok()
        );
        assert!(
            router
                .validate_selection(&selected, "default", pool)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn slow_resolve_with_changed_eligibility_still_rotates() {
        // Anti-stale companion: a slow resolve that ALSO changed eligibility must
        // still rotate via the fence (no fail-closed regression from the P2 fix).
        let dir = tempfile::tempdir().unwrap();
        let (app, _, router, _) = direct_test_app(dir.path());
        let pool = &app.config.pools["default"];
        router.set_preferred("default", Some("a".to_owned())).await;

        let selected = router.select("default", pool, None, None).await.unwrap();
        assert_eq!(selected.account_id, "a");

        // Mid-resolve auth change: A now needs login and is genuinely ineligible.
        // (Uses reauth state rather than quota/avoid cooldowns to stay clear of the
        // separately-tracked cooldown-polarity finding.)
        router.reauth_required(&selected.account_id).await;
        assert_eq!(
            router.validate_selection(&selected, "default", pool).await,
            Err(SelectionStaleReason::NeedsLogin)
        );

        // The fence's re-select excluding A lands on B, which validates clean
        // because the login-blocked preferred account no longer supersedes it.
        let reselected = router
            .select("default", pool, None, Some(&selected.account_id))
            .await
            .unwrap();
        assert_eq!(reselected.account_id, "b");
        assert!(
            router
                .validate_selection(&reselected, "default", pool)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn translates_legacy_compact_and_commits_alternate_affinity() {
        let dir = tempfile::tempdir().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<Seen>::new()));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let seen_task = seen.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let seen = seen_task.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            let path = req.uri().path_and_query().unwrap().to_string();
                            let authorization = req
                                .headers()
                                .get(AUTHORIZATION)
                                .unwrap()
                                .to_str()
                                .unwrap()
                                .to_owned();
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            seen.lock().unwrap().push(Seen {
                                path,
                                authorization: authorization.clone(),
                                body,
                            });
                            let response = if authorization == "Bearer token-a" {
                                Response::builder()
                                    .status(StatusCode::TOO_MANY_REQUESTS)
                                    .body(Full::new(Bytes::from_static(b"quota")))
                                    .unwrap()
                            } else {
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/event-stream")
                                    .header("x-codex-turn-state", "opaque-state")
                                    .body(Full::new(Bytes::from_static(
                                        br#"data: {"type":"response.created","response":{"id":"resp_compact","status":"in_progress"}}

data: {"type":"response.output_item.done","output_index":0,"item":{"id":"cmp_1","type":"compaction","encrypted_content":"ciphertext"}}

data: {"type":"response.completed","response":{"id":"resp_compact","status":"completed","output":[],"usage":{"input_tokens":12}}}

"#,
                                    )))
                                    .unwrap()
                            };
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });

        let account_a = dir.path().join("a");
        let account_b = dir.path().join("b");
        fs::create_dir_all(&account_a).unwrap();
        fs::create_dir_all(&account_b).unwrap();
        fs::write(
            account_a.join("auth.json"),
            r#"{"tokens":{"access_token":"token-a"}}"#,
        )
        .unwrap();
        fs::write(
            account_b.join("auth.json"),
            r#"{"tokens":{"access_token":"token-b"}}"#,
        )
        .unwrap();

        let proxy_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_tcp.local_addr().unwrap();
        let listener = ListenerConfig {
            address: proxy_addr,
            pool: "default".into(),
        };
        let config = Arc::new(Config {
            proxy: ProxyConfig {
                upstream: format!("http://{upstream_addr}/backend-api/codex"),
                replay_memory_bytes: 4,
                installation_secret: "0123456789abcdef".into(),
                affinity_key: "0123456789abcdef0123456789abcdef".into(),
                state_dir: Some(dir.path().join("state")),
                ..ProxyConfig::default()
            },
            listeners: BTreeMap::from([("default".into(), listener.clone())]),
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
                ("a".into(), AccountConfig::CodexHome { path: account_a }),
                ("b".into(), AccountConfig::CodexHome { path: account_b }),
            ]),
        });
        let affinity = Arc::new(
            AffinityStore::load(
                PathBuf::from(dir.path()).join("affinity.json"),
                &config.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Arc::new(Router::new(&config, affinity));
        let app = App::new_unvalidated(config, router, Arc::new(Stats::default())).unwrap();
        let proxy_task = tokio::spawn(app.serve_tcp("default".into(), listener, proxy_tcp));

        let client: TestClient<HttpConnector, Full<Bytes>> =
            TestClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let payload = Bytes::from_static(
            br#"{"client_metadata":{"thread_id":"same-thread"},"input":[{"type":"message","content":"byte-identical"}]}"#,
        );
        for _ in 0..2 {
            let request = Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "http://{proxy_addr}/0123456789abcdef/v1/responses/compact?test=1"
                ))
                .header(AUTHORIZATION, "Bearer inbound-ignored")
                .body(Full::new(payload.clone()))
                .unwrap();
            let response = client.request(request).await.unwrap();
            let status = response.status();
            let turn_state = response.headers().get("x-codex-turn-state").cloned();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(
                status,
                StatusCode::OK,
                "unexpected compact response: {}",
                String::from_utf8_lossy(&body)
            );
            assert_eq!(turn_state.unwrap(), "opaque-state");
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["object"], "response.compact");
            assert_eq!(body["id"], "resp_compact");
            assert_eq!(body["output"][0]["type"], "compaction");
            assert_eq!(body["output"][0]["encrypted_content"], "ciphertext");
        }

        let calls = seen.lock().unwrap().clone();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0].authorization, "Bearer token-a");
        assert_eq!(calls[1].authorization, "Bearer token-b");
        assert_eq!(calls[2].authorization, "Bearer token-b");
        assert!(
            calls
                .iter()
                .all(|v| v.path == "/backend-api/codex/responses?test=1")
        );
        for call in calls {
            let body: serde_json::Value = serde_json::from_slice(&call.body).unwrap();
            assert_eq!(body["stream"], true);
            assert_eq!(body["store"], false);
            assert_eq!(
                body["input"].as_array().unwrap().last().unwrap()["type"],
                "compaction_trigger"
            );
        }

        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn preserves_quota_response_when_no_alternate_exists() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let calls = Arc::new(AtomicU64::new(0));
        let calls_task = calls.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let calls = calls_task.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |_req: Request<Incoming>| {
                        calls.fetch_add(1, Ordering::Relaxed);
                        async move {
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::TOO_MANY_REQUESTS)
                                    .header("retry-after", "17")
                                    .header("x-codex-primary-reset-after-seconds", "23")
                                    .body(Full::new(Bytes::from_static(b"quota")))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::Raw,
        )
        .await;
        let client: TestClient<HttpConnector, Full<Bytes>> =
            TestClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!(
                "http://{proxy_addr}/0123456789abcdef/v1/responses/compact"
            ))
            .header(AUTHORIZATION, "Bearer caller-token")
            .body(Full::new(Bytes::from_static(
                br#"{"input":[{"type":"message","content":"compact"}]}"#,
            )))
            .unwrap();
        let response = client.request(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()["retry-after"], "17");
        assert_eq!(
            response.headers()["x-codex-primary-reset-after-seconds"],
            "23"
        );
        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes(),
            "quota"
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn quota_retry_reaches_preserved_account_past_fully_used_members() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let server_seen = seen.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let seen = server_seen.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let token = req.headers()[AUTHORIZATION].to_str().unwrap().to_owned();
                        seen.lock().unwrap().push(token.clone());
                        async move {
                            let (status, body) = if token == "Bearer token-p" {
                                (StatusCode::OK, &b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_p\",\"status\":\"completed\"}}\n\n"[..])
                            } else {
                                (
                                    StatusCode::TOO_MANY_REQUESTS,
                                    &br#"{"error":{"code":"usage_limit_reached"}}"#[..],
                                )
                            };
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(status)
                                    .body(Full::new(Bytes::from_static(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let mut accounts = BTreeMap::new();
        for name in ["a", "c", "p"] {
            let home = dir.path().join(name);
            fs::create_dir_all(&home).unwrap();
            fs::write(
                home.join("auth.json"),
                format!(r#"{{"tokens":{{"access_token":"token-{name}"}}}}"#),
            )
            .unwrap();
            accounts.insert(name.to_owned(), AccountConfig::CodexHome { path: home });
        }
        let proxy_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_tcp.local_addr().unwrap();
        let listener = ListenerConfig {
            address: proxy_addr,
            pool: "default".into(),
        };
        let config = Arc::new(Config {
            proxy: ProxyConfig {
                upstream: format!("http://{upstream_addr}/backend-api/codex"),
                responses_websocket_mode: ResponsesWebsocketMode::HttpBridge,
                installation_secret: "0123456789abcdef".into(),
                affinity_key: "0123456789abcdef0123456789abcdef".into(),
                state_dir: Some(dir.path().join("state")),
                ..ProxyConfig::default()
            },
            listeners: BTreeMap::from([("default".into(), listener.clone())]),
            pools: BTreeMap::from([(
                "default".into(),
                PoolConfig {
                    members: vec!["a".into(), "c".into(), "p".into()],
                    preserved: Some("p".into()),
                    ..Default::default()
                },
            )]),
            accounts,
        });
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("affinity.json"),
                &config.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Arc::new(Router::new(&config, affinity));
        // c is known to be fully used; a's usage is unknown until upstream rejects it.
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-codex-secondary-used-percent", "100".parse().unwrap());
        router.observe_headers("c", &headers).await;
        let app = App::new_unvalidated(config, router.clone(), Arc::new(Stats::default())).unwrap();
        let proxy_task = tokio::spawn(app.serve_tcp("default".into(), listener, proxy_tcp));
        let client = TestClient::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
        let response = client
            .request(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("http://{proxy_addr}/0123456789abcdef/v1/responses"))
                    .body(Full::new(Bytes::from_static(br#"{"input":[]}"#)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response.into_body().collect().await.unwrap();
        assert_eq!(*seen.lock().unwrap(), ["Bearer token-a", "Bearer token-p"]);

        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn dns_failure_does_not_make_the_account_ineligible() {
        let dir = tempfile::tempdir().unwrap();
        let (proxy_addr, proxy_task, router) = start_caller_proxy_with_router(
            dir.path(),
            "http://comradex-account-neutral.invalid/backend-api/codex".into(),
            ResponsesWebsocketMode::Raw,
        )
        .await;
        let client: TestClient<HttpConnector, Full<Bytes>> =
            TestClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!(
                "http://{proxy_addr}/0123456789abcdef/v1/responses/compact"
            ))
            .header(AUTHORIZATION, "Bearer caller-token")
            .body(Full::new(Bytes::from_static(
                br#"{"input":[{"type":"message","content":"compact"}]}"#,
            )))
            .unwrap();
        let response = client.request(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        assert!(
            router
                .select(
                    "default",
                    &PoolConfig {
                        members: vec!["caller".into()],
                        preferred: None,
                        preserved: None,
                        ..Default::default()
                    },
                    None,
                    None,
                )
                .await
                .is_some()
        );

        proxy_task.abort();
    }

    #[tokio::test]
    async fn uploaded_file_routes_finalize_and_responses_to_creator() {
        let dir = tempfile::tempdir().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<Seen>::new()));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let seen_task = seen.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let seen = seen_task.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            let path = req.uri().path_and_query().unwrap().to_string();
                            let authorization = req
                                .headers()
                                .get(AUTHORIZATION)
                                .unwrap()
                                .to_str()
                                .unwrap()
                                .to_owned();
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            seen.lock().unwrap().push(Seen {
                                path: path.clone(),
                                authorization,
                                body,
                            });
                            let mut builder = Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "application/json");
                            let body = if path == "/backend-api/codex/files" {
                                // Cross the soft switch threshold while leaving the file owner eligible.
                                builder = builder.header("x-codex-primary-used-percent", "99");
                                Bytes::from_static(br#"{"file_id":"file_owned","upload_url":"https://blob.invalid/upload"}"#)
                            } else if path.ends_with("/files/file_owned/uploaded") {
                                Bytes::from_static(br#"{"status":"success"}"#)
                            } else {
                                Bytes::from_static(br#"{"ok":true}"#)
                            };
                            Ok::<_, Infallible>(builder.body(Full::new(body)).unwrap())
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });

        let account_a = dir.path().join("a");
        let account_b = dir.path().join("b");
        fs::create_dir_all(&account_a).unwrap();
        fs::create_dir_all(&account_b).unwrap();
        fs::write(
            account_a.join("auth.json"),
            r#"{"tokens":{"access_token":"token-a"}}"#,
        )
        .unwrap();
        fs::write(
            account_b.join("auth.json"),
            r#"{"tokens":{"access_token":"token-b"}}"#,
        )
        .unwrap();

        let proxy_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_tcp.local_addr().unwrap();
        let listener = ListenerConfig {
            address: proxy_addr,
            pool: "default".into(),
        };
        let config = Arc::new(Config {
            proxy: ProxyConfig {
                upstream: format!("http://{upstream_addr}/backend-api/codex"),
                installation_secret: "0123456789abcdef".into(),
                affinity_key: "0123456789abcdef0123456789abcdef".into(),
                state_dir: Some(dir.path().join("state")),
                ..ProxyConfig::default()
            },
            listeners: BTreeMap::from([("default".into(), listener.clone())]),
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
                ("a".into(), AccountConfig::CodexHome { path: account_a }),
                ("b".into(), AccountConfig::CodexHome { path: account_b }),
            ]),
        });
        let affinity = Arc::new(
            AffinityStore::load(
                dir.path().join("affinity.json"),
                &config.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Arc::new(Router::new(&config, affinity));
        let app = App::new_unvalidated(config, router, Arc::new(Stats::default())).unwrap();
        let proxy_task = tokio::spawn(app.serve_tcp("default".into(), listener, proxy_tcp));
        let client: TestClient<HttpConnector, Full<Bytes>> =
            TestClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let base = format!("http://{proxy_addr}/0123456789abcdef/v1");

        for (path, payload) in [
            (
                "/files",
                br#"{"file_name":"a.txt","file_size":1,"use_case":"codex"}"#.as_slice(),
            ),
            ("/responses", br#"{"input":"fresh"}"#.as_slice()),
            ("/files/file_owned/uploaded", br#"{}"#.as_slice()),
            (
                "/responses",
                br#"{"input":[{"type":"input_file","file_id":"file_owned"}]}"#.as_slice(),
            ),
        ] {
            let request = Request::builder()
                .method(Method::POST)
                .uri(format!("{base}{path}"))
                .body(Full::new(Bytes::copy_from_slice(payload)))
                .unwrap();
            let response = client.request(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            response.into_body().collect().await.unwrap();
        }

        let calls = seen.lock().unwrap().clone();
        assert_eq!(calls.len(), 4);
        assert_eq!(calls[0].authorization, "Bearer token-a");
        assert_eq!(calls[1].authorization, "Bearer token-b");
        assert_eq!(calls[2].authorization, "Bearer token-a");
        assert_eq!(calls[3].authorization, "Bearer token-a");

        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn backend_alias_serves_responses_exactly_like_v1() {
        let dir = tempfile::tempdir().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let seen_task = seen.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let seen = seen_task.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            seen.lock()
                                .unwrap()
                                .push(req.uri().path_and_query().unwrap().to_string());
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            drop(body);
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from_static(
                                        br#"{"id":"resp_1","object":"response","status":"completed","output":[]}"#,
                                    )))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::HttpBridge,
        )
        .await;
        let client: TestClient<HttpConnector, Full<Bytes>> =
            TestClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let payload = Bytes::from_static(br#"{"input":"fresh"}"#);
        for downstream in [
            "/0123456789abcdef/v1/responses?test=1",
            "/0123456789abcdef/backend-api/codex/responses?test=1",
            // A doubled backend prefix collapses instead of doubling upstream.
            "/0123456789abcdef/backend-api/codex/backend-api/codex/responses?test=1",
        ] {
            let request = Request::builder()
                .method(Method::POST)
                .uri(format!("http://{proxy_addr}{downstream}"))
                .header(AUTHORIZATION, "Bearer caller-token")
                .body(Full::new(payload.clone()))
                .unwrap();
            let response = client.request(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK, "for {downstream}");
            response.into_body().collect().await.unwrap();
        }
        // Secret-less and wrong-prefix requests never reach upstream.
        for rejected in [
            "/0123456789abcdef/backend-api/responses",
            "/wrong-secret/v1/responses",
        ] {
            let request = Request::builder()
                .method(Method::POST)
                .uri(format!("http://{proxy_addr}{rejected}"))
                .header(AUTHORIZATION, "Bearer caller-token")
                .body(Full::new(payload.clone()))
                .unwrap();
            let response = client.request(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "for {rejected}");
        }
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["/backend-api/codex/responses?test=1".to_owned(); 3]
        );

        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn realtime_call_binding_accepts_every_location_shape() {
        let dir = tempfile::tempdir().unwrap();
        let location: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let location_task = location.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let location = location_task.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let location = location.clone();
                        async move {
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            drop(body);
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::CREATED)
                                    .header(LOCATION, location.lock().unwrap().clone())
                                    .header(CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from_static(b"{}")))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (app, listener, _, _) = direct_test_app_with_upstream(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
        );
        let mut headers = hyper::HeaderMap::new();
        headers.insert(AUTHORIZATION, "Bearer caller-token".parse().unwrap());
        // Call creation arrives on the stripped path under both downstream prefixes,
        // so every Location shape the backend may return must bind the same call.
        for (call_id, location_value) in [
            (
                "rtc_aaaaaaaaaaaaaaaa",
                "/v1/realtime/calls/rtc_aaaaaaaaaaaaaaaa",
            ),
            (
                "rtc_bbbbbbbbbbbbbbbb",
                "/backend-api/codex/realtime/calls/rtc_bbbbbbbbbbbbbbbb",
            ),
            (
                "rtc_cccccccccccccccc",
                "/realtime/calls/rtc_cccccccccccccccc",
            ),
            (
                "rtc_dddddddddddddddd",
                "https://chatgpt.com/backend-api/codex/realtime/calls/rtc_dddddddddddddddd?token=private",
            ),
        ] {
            *location.lock().unwrap() = location_value.to_owned();
            let replay = ReplayBody::from_bytes(
                Bytes::from_static(b"{}"),
                app.config.proxy.max_request_bytes,
                app.config.proxy.max_spool_bytes,
                app.stats.clone(),
            )
            .unwrap();
            let response = app
                .handle_http_replay(
                    headers.clone(),
                    Method::POST,
                    &listener,
                    "/realtime/calls".to_owned(),
                    replay,
                    ServingLane::Http,
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::CREATED,
                "for {location_value}"
            );
            assert!(matches!(
                app.live_calls.account(call_id).await.as_deref(),
                Some("a" | "b")
            ));
        }
        // An unparseable Location still fails closed instead of leaving an unbound call.
        *location.lock().unwrap() = "/elsewhere/rtc_eeeeeeeeeeeeeeee".to_owned();
        let replay = ReplayBody::from_bytes(
            Bytes::from_static(b"{}"),
            app.config.proxy.max_request_bytes,
            app.config.proxy.max_spool_bytes,
            app.stats.clone(),
        )
        .unwrap();
        let response = app
            .handle_http_replay(
                headers,
                Method::POST,
                &listener,
                "/realtime/calls".to_owned(),
                replay,
                ServingLane::Http,
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(app.live_calls.account("rtc_eeeeeeeeeeeeeeee").await, None);

        upstream_task.abort();
    }

    pub(super) async fn start_caller_proxy(
        dir: &std::path::Path,
        upstream: String,
        mode: ResponsesWebsocketMode,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<Result<()>>) {
        let (address, task, _) = start_caller_proxy_with_router(dir, upstream, mode).await;
        (address, task)
    }

    async fn start_caller_proxy_with_router(
        dir: &std::path::Path,
        upstream: String,
        mode: ResponsesWebsocketMode,
    ) -> (
        std::net::SocketAddr,
        tokio::task::JoinHandle<Result<()>>,
        Arc<Router>,
    ) {
        let proxy_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_tcp.local_addr().unwrap();
        let listener = ListenerConfig {
            address: proxy_addr,
            pool: "default".into(),
        };
        let config = Arc::new(Config {
            proxy: ProxyConfig {
                upstream,
                responses_websocket_mode: mode,
                installation_secret: "0123456789abcdef".into(),
                affinity_key: "0123456789abcdef0123456789abcdef".into(),
                state_dir: Some(dir.join("state")),
                ..ProxyConfig::default()
            },
            listeners: BTreeMap::from([("default".into(), listener.clone())]),
            pools: BTreeMap::from([(
                "default".into(),
                PoolConfig {
                    members: vec!["caller".into()],
                    preferred: None,
                    preserved: None,
                    ..Default::default()
                },
            )]),
            accounts: BTreeMap::from([("caller".into(), AccountConfig::Inbound)]),
        });
        let affinity = Arc::new(
            AffinityStore::load(
                dir.join("affinity.json"),
                &config.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Arc::new(Router::new(&config, affinity));
        let app = App::new_unvalidated(config, router.clone(), Arc::new(Stats::default())).unwrap();
        let task = tokio::spawn(app.serve_tcp("default".into(), listener, proxy_tcp));
        (proxy_addr, task, router)
    }

    pub(super) async fn start_two_account_proxy(
        dir: &std::path::Path,
        upstream: String,
    ) -> (
        std::net::SocketAddr,
        tokio::task::JoinHandle<Result<()>>,
        Arc<Router>,
    ) {
        start_two_account_proxy_with_mode(dir, upstream, ResponsesWebsocketMode::HttpBridge).await
    }

    async fn start_two_account_proxy_with_mode(
        dir: &std::path::Path,
        upstream: String,
        mode: ResponsesWebsocketMode,
    ) -> (
        std::net::SocketAddr,
        tokio::task::JoinHandle<Result<()>>,
        Arc<Router>,
    ) {
        let account_a = dir.join("a");
        let account_b = dir.join("b");
        fs::create_dir_all(&account_a).unwrap();
        fs::create_dir_all(&account_b).unwrap();
        fs::write(
            account_a.join("auth.json"),
            r#"{"tokens":{"access_token":"token-a"}}"#,
        )
        .unwrap();
        fs::write(
            account_b.join("auth.json"),
            r#"{"tokens":{"access_token":"token-b"}}"#,
        )
        .unwrap();

        let proxy_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_tcp.local_addr().unwrap();
        let listener = ListenerConfig {
            address: proxy_addr,
            pool: "default".into(),
        };
        let config = Arc::new(Config {
            proxy: ProxyConfig {
                upstream,
                responses_websocket_mode: mode,
                installation_secret: "0123456789abcdef".into(),
                affinity_key: "0123456789abcdef0123456789abcdef".into(),
                state_dir: Some(dir.join("state")),
                ..ProxyConfig::default()
            },
            listeners: BTreeMap::from([("default".into(), listener.clone())]),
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
                ("a".into(), AccountConfig::CodexHome { path: account_a }),
                ("b".into(), AccountConfig::CodexHome { path: account_b }),
            ]),
        });
        let affinity = Arc::new(
            AffinityStore::load(
                dir.join("affinity.json"),
                &config.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Arc::new(Router::new(&config, affinity));
        let app = App::new_unvalidated(config, router.clone(), Arc::new(Stats::default())).unwrap();
        let task = tokio::spawn(app.serve_tcp("default".into(), listener, proxy_tcp));
        (proxy_addr, task, router)
    }

    async fn start_managed_caller_proxy(
        dir: &std::path::Path,
        upstream: String,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<Result<()>>) {
        let account = dir.join("managed");
        fs::create_dir_all(&account).unwrap();
        fs::write(
            account.join("auth.json"),
            r#"{"tokens":{"access_token":"managed-token"}}"#,
        )
        .unwrap();

        let proxy_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_tcp.local_addr().unwrap();
        let listener = ListenerConfig {
            address: proxy_addr,
            pool: "default".into(),
        };
        let config = Arc::new(Config {
            proxy: ProxyConfig {
                upstream,
                responses_websocket_mode: ResponsesWebsocketMode::HttpBridge,
                installation_secret: "0123456789abcdef".into(),
                affinity_key: "0123456789abcdef0123456789abcdef".into(),
                state_dir: Some(dir.join("state")),
                ..ProxyConfig::default()
            },
            listeners: BTreeMap::from([("default".into(), listener.clone())]),
            pools: BTreeMap::from([(
                "default".into(),
                PoolConfig {
                    members: vec!["managed".into()],
                    preferred: None,
                    preserved: None,
                    ..Default::default()
                },
            )]),
            accounts: BTreeMap::from([(
                "managed".into(),
                AccountConfig::CodexHome { path: account },
            )]),
        });
        let affinity = Arc::new(
            AffinityStore::load(
                dir.join("affinity.json"),
                &config.proxy.affinity_key,
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let router = Arc::new(Router::new(&config, affinity));
        let app = App::new_unvalidated(config, router, Arc::new(Stats::default())).unwrap();
        let task = tokio::spawn(app.serve_tcp("default".into(), listener, proxy_tcp));
        (proxy_addr, task)
    }

    async fn connect_test_websocket_with_headers(
        address: std::net::SocketAddr,
        extra_headers: &[(&str, &str)],
    ) -> WebSocketStream<TcpStream> {
        let stream = TcpStream::connect(address).await.unwrap();
        let mut request = format!("ws://{address}/0123456789abcdef/v1/responses")
            .into_client_request()
            .unwrap();
        for (name, value) in extra_headers {
            request.headers_mut().insert(
                hyper::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                hyper::header::HeaderValue::from_str(value).unwrap(),
            );
        }
        let (websocket, _) = tokio_tungstenite::client_async(request, stream)
            .await
            .unwrap();
        websocket
    }

    pub(super) async fn connect_test_websocket(
        address: std::net::SocketAddr,
    ) -> WebSocketStream<TcpStream> {
        connect_test_websocket_with_token(address, "caller-token").await
    }

    async fn connect_test_websocket_with_token(
        address: std::net::SocketAddr,
        token: &str,
    ) -> WebSocketStream<TcpStream> {
        let stream = TcpStream::connect(address).await.unwrap();
        let mut request = format!("ws://{address}/0123456789abcdef/v1/responses")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert(AUTHORIZATION, format!("Bearer {token}").parse().unwrap());
        let (websocket, _) = tokio_tungstenite::client_async(request, stream)
            .await
            .unwrap();
        websocket
    }

    async fn spawn_websocket_upstream(
        multiplex: bool,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let service = service_fn(move |mut req: Request<Incoming>| async move {
                        let key = req.headers()[SEC_WEBSOCKET_KEY].as_bytes();
                        let accept =
                            tokio_tungstenite::tungstenite::handshake::derive_accept_key(key);
                        let upgrade = hyper::upgrade::on(&mut req);
                        tokio::spawn(async move {
                            let upgraded = upgrade.await.unwrap();
                            let mut websocket = WebSocketStream::from_raw_socket(
                                TokioIo::new(upgraded),
                                Role::Server,
                                None,
                            )
                            .await;
                            if multiplex {
                                let first = websocket.next().await.unwrap().unwrap();
                                assert!(matches!(first, Message::Text(_)));
                                websocket
                                    .send(Message::Text(
                                        serde_json::json!({"type":"response.created","sequence_number":0,"response":{"id":"resp_a","status":"in_progress"}})
                                            .to_string()
                                            .into(),
                                    ))
                                    .await
                                    .unwrap();
                                let second = websocket.next().await.unwrap().unwrap();
                                assert!(matches!(second, Message::Text(_)));
                                for payload in [
                                    serde_json::json!({"type":"response.created","sequence_number":0,"response":{"id":"resp_b","status":"in_progress"}}),
                                    serde_json::json!({"type":"response.completed","sequence_number":1,"response":{"id":"resp_b","status":"completed"}}),
                                    serde_json::json!({"type":"response.completed","sequence_number":1,"response":{"id":"resp_a","status":"completed"}}),
                                ] {
                                    websocket
                                        .send(Message::Text(payload.to_string().into()))
                                        .await
                                        .unwrap();
                                }
                            } else if let Some(Ok(message)) = websocket.next().await {
                                websocket.send(message).await.unwrap();
                            }
                        });
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::SWITCHING_PROTOCOLS)
                                .header(CONNECTION, "Upgrade")
                                .header(UPGRADE, "websocket")
                                .header(SEC_WEBSOCKET_ACCEPT, accept)
                                .body(Full::new(Bytes::new()))
                                .unwrap(),
                        )
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .with_upgrades()
                        .await;
                });
            }
        });
        (address, task)
    }

    async fn spawn_metadata_websocket_upstream()
    -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let service = service_fn(move |mut req: Request<Incoming>| async move {
                let key = req.headers()[SEC_WEBSOCKET_KEY].as_bytes();
                let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(key);
                let upgrade = hyper::upgrade::on(&mut req);
                tokio::spawn(async move {
                    let upgraded = upgrade.await.unwrap();
                    let mut websocket = WebSocketStream::from_raw_socket(
                        TokioIo::new(upgraded),
                        Role::Server,
                        None,
                    )
                    .await;
                    assert!(matches!(websocket.next().await, Some(Ok(Message::Text(_)))));
                    for payload in [
                        serde_json::json!({
                            "type":"response.metadata",
                            "sequence_number":7,
                            "response":{"metadata":{"trace":"opaque"}}
                        }),
                        serde_json::json!({
                            "type":"response.created",
                            "sequence_number":8,
                            "response":{"id":"resp_metadata","status":"in_progress"}
                        }),
                        serde_json::json!({
                            "type":"response.completed",
                            "sequence_number":9,
                            "response":{"id":"resp_metadata","status":"completed"}
                        }),
                    ] {
                        websocket
                            .send(Message::Text(payload.to_string().into()))
                            .await
                            .unwrap();
                    }
                });
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(StatusCode::SWITCHING_PROTOCOLS)
                        .header(CONNECTION, "Upgrade")
                        .header(UPGRADE, "websocket")
                        .header(SEC_WEBSOCKET_ACCEPT, accept)
                        .body(Full::new(Bytes::new()))
                        .unwrap(),
                )
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .with_upgrades()
                .await;
        });
        (address, task)
    }

    #[tokio::test]
    async fn direct_mode_passes_response_metadata_before_created() {
        let dir = tempfile::tempdir().unwrap();
        let (upstream_addr, upstream_task) = spawn_metadata_websocket_upstream().await;
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::Direct,
        )
        .await;
        let mut websocket = connect_test_websocket(proxy_addr).await;
        websocket
            .send(Message::Text(
                serde_json::json!({"type":"response.create","input":[]})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

        for (expected_type, expected_sequence) in [
            ("response.metadata", 7),
            ("response.created", 8),
            ("response.completed", 9),
        ] {
            let payload: serde_json::Value = serde_json::from_str(
                websocket
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .into_text()
                    .unwrap()
                    .as_ref(),
            )
            .unwrap();
            assert_eq!(payload["type"], expected_type);
            assert_eq!(payload["sequence_number"], expected_sequence);
        }
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn raw_websocket_mode_preserves_binary_frames() {
        let dir = tempfile::tempdir().unwrap();
        let (upstream_addr, upstream_task) = spawn_websocket_upstream(false).await;
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::Raw,
        )
        .await;
        let mut websocket = connect_test_websocket(proxy_addr).await;
        let payload = Bytes::from_static(b"opaque-binary-frame");
        websocket
            .send(Message::Binary(payload.clone()))
            .await
            .unwrap();
        assert_eq!(
            websocket.next().await.unwrap().unwrap(),
            Message::Binary(payload)
        );
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn http_bridge_websocket_mode_converts_terminal_sse_events() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| async move {
                        assert_eq!(req.headers()[CONTENT_TYPE], "application/json");
                        assert!(req.headers().get(SEC_WEBSOCKET_KEY).is_none());
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "text/event-stream")
                                .body(Full::new(Bytes::from_static(
                                    b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_bridge\",\"status\":\"in_progress\"}}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_bridge\",\"status\":\"completed\"}}\n\n",
                                )))
                                .unwrap(),
                        )
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::HttpBridge,
        )
        .await;
        let mut websocket = connect_test_websocket(proxy_addr).await;
        websocket
            .send(Message::Text(
                serde_json::json!({"type":"response.create","input":[]})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let created = websocket
            .next()
            .await
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let completed = websocket
            .next()
            .await
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&created).unwrap()["type"],
            "response.created"
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&completed).unwrap()["type"],
            "response.completed"
        );
        proxy_task.abort();
        upstream_task.abort();
    }

    async fn assert_http_bridge_uses_wire_body_over_content_type(
        content_type: &'static str,
        body: Bytes,
        expected_types: &[&str],
    ) {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            let (stream, _) = upstream.accept().await.unwrap();
            let service = service_fn(move |_req: Request<Incoming>| {
                let body = body.clone();
                async move {
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, content_type)
                            .body(Full::new(body))
                            .unwrap(),
                    )
                }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::HttpBridge,
        )
        .await;
        let mut websocket = connect_test_websocket(proxy_addr).await;
        websocket
            .send(Message::Text(
                serde_json::json!({"type":"response.create","input":[]})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

        let mut actual = Vec::new();
        for _ in expected_types {
            let message = websocket
                .next()
                .await
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            let event: serde_json::Value = serde_json::from_str(&message).unwrap();
            actual.push(event["type"].as_str().unwrap().to_owned());
        }
        assert_eq!(actual, expected_types);
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn http_bridge_accepts_json_mislabeled_as_sse() {
        assert_http_bridge_uses_wire_body_over_content_type(
            "text/event-stream",
            Bytes::from_static(br#"{"id":"resp_json","status":"completed","output":[]}"#),
            &["response.created", "response.completed"],
        )
        .await;
    }

    #[tokio::test]
    async fn http_bridge_accepts_sse_mislabeled_as_json() {
        assert_http_bridge_uses_wire_body_over_content_type(
            "application/json",
            Bytes::from_static(
                b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_sse\",\"status\":\"in_progress\"}}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_sse\",\"status\":\"completed\"}}\n\n",
            ),
            &["response.created", "response.completed"],
        )
        .await;
    }

    #[tokio::test]
    async fn http_bridge_inbound_401_closes_and_reconnect_uses_new_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_seen = seen.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let seen = upstream_seen.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            let authorization =
                                req.headers()[AUTHORIZATION].to_str().unwrap().to_owned();
                            seen.lock().unwrap().push(authorization.clone());
                            let response = if authorization == "Bearer fresh-token" {
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/event-stream")
                                    .body(Full::new(Bytes::from_static(
                                        b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_fresh\",\"status\":\"completed\"}}\n\n",
                                    )))
                                    .unwrap()
                            } else {
                                Response::builder()
                                    .status(StatusCode::UNAUTHORIZED)
                                    .header(CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from_static(
                                        br#"{"error":{"type":"authentication_error","code":"invalid_token","message":"expired credential"}}"#,
                                    )))
                                    .unwrap()
                            };
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::HttpBridge,
        )
        .await;

        let mut stale = connect_test_websocket_with_token(proxy_addr, "stale-token").await;
        stale
            .send(Message::Text(
                serde_json::json!({"type":"response.create","input":[]})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let error: serde_json::Value = serde_json::from_str(
            stale
                .next()
                .await
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap()
                .as_ref(),
        )
        .unwrap();
        assert_eq!(error["type"], "error");
        assert_eq!(error["status"], 401);
        assert_eq!(error["error"]["code"], "invalid_token");
        let close = stale.next().await.unwrap().unwrap();
        let Message::Close(Some(close)) = close else {
            panic!("expected WebSocket close after inbound 401, got {close:?}");
        };
        assert_eq!(
            close.code,
            tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Policy
        );
        assert_eq!(
            close.reason,
            "inbound credentials rejected; reconnect required"
        );

        let mut fresh = connect_test_websocket_with_token(proxy_addr, "fresh-token").await;
        fresh
            .send(Message::Text(
                serde_json::json!({"type":"response.create","input":[]})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let completed: serde_json::Value = serde_json::from_str(
            fresh
                .next()
                .await
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap()
                .as_ref(),
        )
        .unwrap();
        assert_eq!(completed["type"], "response.completed");
        assert_eq!(
            *seen.lock().unwrap(),
            ["Bearer stale-token", "Bearer fresh-token"]
        );
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn managed_preflight_failure_routes_valid_bearer_then_quarantines_real_401() {
        use crate::auth::tests::{jwt, serve_refresh_response, test_resolver, write_managed_auth};
        let dir = tempfile::tempdir().unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let home = dir.path().join("managed");
        write_managed_auth(&home, &jwt(now + 120, "valid"));
        let reject = Arc::new(AtomicBool::new(false));
        let seen = Arc::new(AtomicU64::new(0));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_task = {
            let reject = reject.clone();
            let seen = seen.clone();
            tokio::spawn(async move {
                loop {
                    let (stream, _) = upstream.accept().await.unwrap();
                    let reject = reject.clone();
                    let seen = seen.clone();
                    tokio::spawn(async move {
                        let service = service_fn(move |_request: Request<Incoming>| {
                            seen.fetch_add(1, Ordering::Relaxed);
                            let status = if reject.load(Ordering::Relaxed) {
                                StatusCode::UNAUTHORIZED
                            } else {
                                StatusCode::OK
                            };
                            async move {
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(status)
                                        .body(Full::new(Bytes::from_static(b"{}")))
                                        .unwrap(),
                                )
                            }
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    });
                }
            })
        };
        let (template, mut listener, _, _) = direct_test_app_with_upstream(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
        );
        let mut config = (*template.config).clone();
        config.accounts =
            BTreeMap::from([("a".into(), AccountConfig::CodexHome { path: home.clone() })]);
        config.pools.get_mut("default").unwrap().members = vec!["a".into()];
        let config = Arc::new(config);
        let router = Arc::new(Router::new(&config, template.router.affinity.clone()));
        let mut app =
            App::new_unvalidated(config.clone(), router.clone(), Arc::new(Stats::default()))
                .unwrap();
        let mut resolver = test_resolver(
            &[&home],
            serve_refresh_response(
                "401 Unauthorized",
                serde_json::json!({"error": "refresh_token_expired"}),
            )
            .await,
        );
        resolver.health = router.auth_health.clone();
        Arc::get_mut(&mut app).unwrap().auth = resolver;
        let key = router.affinity.key("owned-thread");
        assert!(router.bind(key.clone(), "a").await);
        let proxy_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = proxy_tcp.local_addr().unwrap();
        listener.address = address;
        let proxy_task = tokio::spawn(app.clone().serve_tcp("default".into(), listener, proxy_tcp));
        let client = reqwest::Client::new();
        let url = format!("http://{address}/0123456789abcdef/v1/models");

        // The OAuth preflight really fails, while the bearer succeeds at the product endpoint.
        assert_eq!(
            client.get(&url).send().await.unwrap().status(),
            StatusCode::OK
        );
        app.refresh_managed_accounts_at(now).await;
        let snapshot = router.routing_snapshot().await;
        assert!(snapshot.account_states["a"].available);
        assert!(snapshot.account_states["a"].reauth_required);
        assert!(!router.accounts_needing_login().await.contains("a"));
        let selected = router
            .select_exact(&config.pools["default"], "a")
            .await
            .unwrap();
        assert!(
            router
                .validate_selection(&selected, "default", &config.pools["default"])
                .await
                .is_ok()
        );
        assert!(
            router
                .context_account_available(&config.pools["default"], "a")
                .await
        );

        reject.store(true, Ordering::Relaxed);
        assert_eq!(
            client.get(&url).send().await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        assert!(!router.routing_snapshot().await.account_states["a"].available);
        assert!(
            router
                .select_exact(&config.pools["default"], "a")
                .await
                .is_none()
        );
        assert!(
            router
                .validate_selection(&selected, "default", &config.pools["default"])
                .await
                .is_err()
        );
        assert!(
            !router
                .context_account_available(&config.pools["default"], "a")
                .await
        );
        assert_eq!(
            client.get(&url).send().await.unwrap().status(),
            StatusCode::BAD_GATEWAY
        );
        assert_eq!(seen.load(Ordering::Relaxed), 2);
        assert_eq!(router.affinity.get(&key).await.unwrap().account_id, "a");

        // A replacement login recovers immediately; a stale terminal rejection cannot disable it.
        let old = crate::auth::Credentials {
            authorization: format!("Bearer {}", jwt(now + 120, "valid")),
            account_id: None,
        };
        fs::write(
            home.join("auth.json"),
            serde_json::to_vec(&serde_json::json!({"tokens": {
                "access_token": jwt(now + 3600, "replacement"), "refresh_token": "new-grant"
            }}))
            .unwrap(),
        )
        .unwrap();
        app.reject_account_bearer("a", &old).await;
        let snapshot = router.routing_snapshot().await;
        assert!(snapshot.account_states["a"].available);
        assert!(!snapshot.account_states["a"].reauth_required);
        assert!(
            app.send_http(
                "a",
                &Method::GET,
                "/v1/models",
                &hyper::HeaderMap::new(),
                old,
                empty_body()
            )
            .await
            .is_err(),
            "an already-resolved rejected bearer must not reach upstream after login"
        );
        assert_eq!(seen.load(Ordering::Relaxed), 2);
        reject.store(false, Ordering::Relaxed);
        assert_eq!(
            client.get(&url).send().await.unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(seen.load(Ordering::Relaxed), 3);
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn http_bridge_managed_401_keeps_downstream_open() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                tokio::spawn(async move {
                    let service = service_fn(move |_req: Request<Incoming>| async move {
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::UNAUTHORIZED)
                                .header(CONTENT_TYPE, "application/json")
                                .body(Full::new(Bytes::from_static(
                                    br#"{"error":{"type":"authentication_error","code":"invalid_token","message":"managed credential rejected"}}"#,
                                )))
                                .unwrap(),
                        )
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task) = start_managed_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
        )
        .await;
        let mut websocket = connect_test_websocket(proxy_addr).await;
        websocket
            .send(Message::Text(
                serde_json::json!({"type":"response.create","input":[]})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let error: serde_json::Value = serde_json::from_str(
            websocket
                .next()
                .await
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap()
                .as_ref(),
        )
        .unwrap();
        assert_eq!(error["status"], 401);

        let ping = Bytes::from_static(b"still-open");
        websocket.send(Message::Ping(ping.clone())).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), websocket.next())
                .await
                .expect("managed bridge should remain open")
                .unwrap()
                .unwrap(),
            Message::Pong(ping)
        );
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn http_bridge_marks_partial_sse_eof_non_retryable() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                tokio::spawn(async move {
                    let service = service_fn(move |_req: Request<Incoming>| async move {
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "text/event-stream")
                                .body(Full::new(Bytes::from_static(
                                    b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_partial\",\"status\":\"in_progress\"}}\n\n",
                                )))
                                .unwrap(),
                        )
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::HttpBridge,
        )
        .await;
        let mut websocket = connect_test_websocket(proxy_addr).await;
        websocket
            .send(Message::Text(
                serde_json::json!({"type":"response.create","input":[]})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

        let created: serde_json::Value = serde_json::from_str(
            websocket
                .next()
                .await
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap()
                .as_ref(),
        )
        .unwrap();
        let close = websocket.next().await.unwrap().unwrap();
        assert_eq!(created["type"], "response.created");
        let Message::Close(Some(frame)) = close else {
            panic!("expected 1011 close after visible partial stream, got {close:?}")
        };
        assert_eq!(
            frame.code,
            tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Error
        );
        assert_eq!(frame.reason, "upstream stream incomplete");
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn http_bridge_keeps_pre_output_sse_failure_retryable() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                tokio::spawn(async move {
                    let service = service_fn(move |_req: Request<Incoming>| async move {
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "text/event-stream")
                                .body(Full::new(Bytes::new()))
                                .unwrap(),
                        )
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::HttpBridge,
        )
        .await;
        let mut websocket = connect_test_websocket(proxy_addr).await;
        websocket
            .send(Message::Text(
                serde_json::json!({"type":"response.create","input":[]})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

        let error: serde_json::Value = serde_json::from_str(
            websocket
                .next()
                .await
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap()
                .as_ref(),
        )
        .unwrap();
        assert_eq!(error["type"], "error");
        assert_eq!(error["error"]["code"], "websocket_protocol_error");
        assert_eq!(error["error"]["retryable"], true);
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn http_bridge_materializes_incremental_previous_response_turns() {
        let dir = tempfile::tempdir().unwrap();
        let bodies = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_bodies = bodies.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let bodies = upstream_bodies.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let bodies = bodies.clone();
                        async move {
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
                            let turn = {
                                let mut bodies = bodies.lock().unwrap();
                                bodies.push(body);
                                bodies.len()
                            };
                            let response_id = format!("resp_bridge_{turn}");
                            let output = serde_json::json!({
                                "type":"message",
                                "role":"assistant",
                                "content":[{"type":"output_text","text":format!("answer {turn}")}]
                            });
                            let events = format!(
                                "data: {}\n\ndata: {}\n\ndata: {}\n\n",
                                serde_json::json!({"type":"response.created","response":{"id":response_id,"status":"in_progress"}}),
                                serde_json::json!({"type":"response.output_item.done","item":output}),
                                serde_json::json!({"type":"response.completed","response":{"id":response_id,"status":"completed"}}),
                            );
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/event-stream")
                                    .body(Full::new(Bytes::from(events)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::HttpBridge,
        )
        .await;
        let mut websocket = connect_test_websocket(proxy_addr).await;
        let first_input = serde_json::json!({"role":"user","content":"first"});
        websocket
            .send(Message::Text(
                serde_json::json!({"type":"response.create","input":[first_input]})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        for _ in 0..3 {
            websocket.next().await.unwrap().unwrap();
        }

        let second_input = serde_json::json!({"role":"user","content":"second"});
        websocket
            .send(Message::Text(
                serde_json::json!({
                    "type":"response.create",
                    "previous_response_id":"resp_bridge_1",
                    "input":[second_input]
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        for _ in 0..3 {
            websocket.next().await.unwrap().unwrap();
        }

        let third_input = serde_json::json!({"role":"user","content":"third"});
        websocket
            .send(Message::Text(
                serde_json::json!({
                    "type":"response.create",
                    "previous_response_id":"resp_bridge_2",
                    "input":[
                        {"role":"user","content":"first"},
                        {
                            "type":"message",
                            "role":"assistant",
                            "content":[{"type":"output_text","text":"answer 1"}]
                        },
                        {"role":"user","content":"second"},
                        {
                            "type":"message",
                            "role":"assistant",
                            "content":[{"type":"output_text","text":"answer 2"}]
                        },
                        third_input
                    ]
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        for _ in 0..3 {
            websocket.next().await.unwrap().unwrap();
        }

        let bodies = bodies.lock().unwrap();
        assert_eq!(bodies.len(), 3);
        assert!(bodies[1].get("previous_response_id").is_none());
        assert_eq!(
            bodies[1]["input"],
            serde_json::json!([
                {"role":"user","content":"first"},
                {
                    "type":"message",
                    "role":"assistant",
                    "content":[{"type":"output_text","text":"answer 1"}]
                },
                {"role":"user","content":"second"}
            ])
        );
        assert!(bodies[2].get("previous_response_id").is_none());
        assert_eq!(bodies[2]["input"].as_array().unwrap().len(), 5);
        assert_eq!(
            bodies[2]["input"][4],
            serde_json::json!({"role":"user","content":"third"})
        );
        proxy_task.abort();
        upstream_task.abort();
    }

    #[test]
    fn http_bridge_continuation_rejects_partial_history_overlap() {
        let cached = HttpBridgeContinuation {
            _output_memory: Vec::new(),
            response_id: "resp_anchor".into(),
            input: vec![serde_json::json!({"role":"user","content":"first"})].into(),
            output: vec![serde_json::json!({"role":"assistant","content":"answer"})],
        };
        let error = materialize_http_bridge_continuation(
            cached,
            vec![
                serde_json::json!({"role":"user","content":"first"}),
                serde_json::json!({"role":"user","content":"second"}),
            ],
        )
        .unwrap_err();
        assert!(error.contains("partially overlaps"));
    }

    #[cfg(feature = "memory-diagnostics")]
    #[test]
    fn http_bridge_shared_input_does_not_copy_json_or_mutate_cached_history() {
        let first = serde_json::json!({"role":"user","content":"x".repeat(64 * 1024)});
        let input: HttpBridgeInput = vec![first.clone()].into();
        let (shared, allocation) = crate::memory::measure(false, || input.clone());
        // Measured by the allocator, not by the shape of the implementation.
        assert_eq!(allocation.bytes_for_test(), 0);
        let cached = HttpBridgeContinuation {
            response_id: "resp_anchor".into(),
            input: shared,
            output: vec![serde_json::json!({"role":"assistant","content":"answer"})],
            _output_memory: Vec::new(),
        };
        let incoming = serde_json::json!({"role":"user","content":"next"});
        let materialized =
            materialize_http_bridge_continuation(cached, vec![incoming.clone()]).unwrap();
        assert_eq!(materialized.len(), 3);
        assert_eq!(materialized[0], first);
        assert_eq!(materialized[2], incoming);
        assert_eq!(input.0.values, vec![first]);
    }

    #[test]
    fn http_bridge_continuation_materializes_pure_delta() {
        let first = serde_json::json!({"role":"user","content":"first"});
        let answer = serde_json::json!({"role":"assistant","content":"answer"});
        let second = serde_json::json!({"role":"user","content":"second"});
        let cached = HttpBridgeContinuation {
            _output_memory: Vec::new(),
            response_id: "resp_anchor".into(),
            input: vec![first.clone()].into(),
            output: vec![answer.clone()],
        };
        assert_eq!(
            materialize_http_bridge_continuation(cached, vec![second.clone()]).unwrap(),
            vec![first, answer, second]
        );
    }

    #[test]
    fn http_bridge_continuation_accepts_exact_cached_prefix() {
        let first = serde_json::json!({"role":"user","content":"first"});
        let answer = serde_json::json!({"role":"assistant","content":"answer"});
        let cached = HttpBridgeContinuation {
            _output_memory: Vec::new(),
            response_id: "resp_anchor".into(),
            input: vec![first.clone()].into(),
            output: vec![answer.clone()],
        };
        assert_eq!(
            materialize_http_bridge_continuation(cached, vec![first.clone(), answer.clone()])
                .unwrap(),
            vec![first, answer]
        );
    }

    #[test]
    fn http_bridge_continuation_rejects_boundary_overlap() {
        let first = serde_json::json!({"role":"user","content":"first"});
        let answer = serde_json::json!({"role":"assistant","content":"answer"});
        let cached = HttpBridgeContinuation {
            _output_memory: Vec::new(),
            response_id: "resp_anchor".into(),
            input: vec![first].into(),
            output: vec![answer.clone()],
        };
        let error = materialize_http_bridge_continuation(
            cached,
            vec![
                answer,
                serde_json::json!({"role":"user","content":"second"}),
            ],
        )
        .unwrap_err();
        assert!(error.contains("partially overlaps"));
    }

    #[test]
    fn boundary_overlap_matching_is_linear_for_repeated_histories() {
        #[derive(Clone)]
        struct CountedValue {
            value: u8,
            comparisons: Arc<AtomicUsize>,
        }

        impl PartialEq for CountedValue {
            fn eq(&self, other: &Self) -> bool {
                self.comparisons.fetch_add(1, Ordering::Relaxed);
                self.value == other.value
            }
        }

        let comparisons = Arc::new(AtomicUsize::new(0));
        let counted = |value| CountedValue {
            value,
            comparisons: Arc::clone(&comparisons),
        };
        let mut prefix = vec![counted(1); HTTP_BRIDGE_MAX_MATERIALIZED_ITEMS - 1];
        prefix.push(counted(2));
        let incoming = vec![counted(1); HTTP_BRIDGE_MAX_MATERIALIZED_ITEMS];

        assert!(!has_suffix_prefix_overlap(&prefix, &incoming));
        assert!(
            comparisons.load(Ordering::Relaxed) < HTTP_BRIDGE_MAX_MATERIALIZED_ITEMS * 6,
            "overlap matching performed too many comparisons"
        );
    }

    #[test]
    fn http_bridge_continuation_empty_cache_preserves_input() {
        let incoming = vec![serde_json::json!({"role":"user","content":"first"})];
        let cached = HttpBridgeContinuation {
            _output_memory: Vec::new(),
            response_id: "resp_anchor".into(),
            input: Vec::new().into(),
            output: Vec::new(),
        };
        assert_eq!(
            materialize_http_bridge_continuation(cached, incoming.clone()).unwrap(),
            incoming
        );
    }

    #[test]
    fn http_bridge_continuation_defers_byte_limit_to_configured_request_limit() {
        let large = "x".repeat(RESPONSES_JSON_RESPONSE_LIMIT + 1);
        let cached = HttpBridgeContinuation {
            _output_memory: Vec::new(),
            response_id: "resp_anchor".into(),
            input: Vec::new().into(),
            output: Vec::new(),
        };
        let input = materialize_http_bridge_continuation(
            cached,
            vec![serde_json::json!({"role":"user","content":large})],
        )
        .expect("materialization must not impose an unrelated response-size limit");
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({"input":input})).expect("request JSON"),
        );
        let configured_limit = body.len();
        ReplayBody::from_bytes(
            body,
            configured_limit,
            configured_limit,
            Arc::new(Stats::default()),
        )
        .expect("the configured request limit accepts the materialized body");
    }

    #[test]
    fn http_bridge_continuation_bounds_full_history_resends() {
        let cached = HttpBridgeContinuation {
            _output_memory: Vec::new(),
            response_id: "resp_anchor".into(),
            input: vec![serde_json::json!({"role":"user","content":"first"})].into(),
            output: Vec::new(),
        };
        let mut incoming = vec![serde_json::json!({"role":"user","content":"first"})];
        incoming.resize(
            HTTP_BRIDGE_MAX_MATERIALIZED_ITEMS + 1,
            serde_json::Value::Null,
        );
        let error = materialize_http_bridge_continuation(cached, incoming).unwrap_err();
        assert!(error.contains("safety limit"));
    }

    #[tokio::test]
    async fn http_bridge_routes_fresh_frame_conversations_after_usage_exhaustion() {
        let dir = tempfile::tempdir().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_seen = seen.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let seen = upstream_seen.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            let authorization =
                                req.headers()[AUTHORIZATION].to_str().unwrap().to_owned();
                            seen.lock().unwrap().push(authorization);
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/event-stream")
                                    .header("x-codex-primary-used-percent", "100")
                                    .body(Full::new(Bytes::from_static(
                                        b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp\",\"status\":\"in_progress\"}}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp\",\"status\":\"completed\"}}\n\n",
                                    )))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task, _) = start_two_account_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
        )
        .await;
        let mut websocket = connect_test_websocket_with_headers(
            proxy_addr,
            &[("session-id", "reused-client-session")],
        )
        .await;

        for thread in ["fresh-thread-a", "fresh-thread-b"] {
            websocket
                .send(Message::Text(
                    serde_json::json!({
                        "type":"response.create",
                        "client_metadata":{"thread_id":thread},
                        "prompt_cache_key":"reused-client-cache",
                        "input":[]
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            for expected in ["response.created", "response.completed"] {
                let message = websocket
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .into_text()
                    .unwrap();
                let event: serde_json::Value = serde_json::from_str(&message).unwrap();
                assert_eq!(event["type"], expected);
            }
        }

        assert_eq!(
            *seen.lock().unwrap(),
            ["Bearer token-a".to_owned(), "Bearer token-b".to_owned()]
        );
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn http_nonportable_payload_stays_on_its_first_dispatch_account() {
        let dir = tempfile::tempdir().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_seen = seen.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let seen = upstream_seen.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        seen.lock()
                            .unwrap()
                            .push(req.headers()[AUTHORIZATION].to_str().unwrap().to_owned());
                        async move {
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::TOO_MANY_REQUESTS)
                                    .body(Full::new(Bytes::from_static(b"quota")))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task, _) = start_two_account_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
        )
        .await;
        let client: TestClient<HttpConnector, Full<Bytes>> =
            TestClient::builder(TokioExecutor::new()).build(HttpConnector::new());
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!(
                "http://{proxy_addr}/0123456789abcdef/v1/responses"
            ))
            .header(AUTHORIZATION, "Bearer inbound-ignored")
            .body(Full::new(Bytes::from_static(
                br#"{"model":"gpt-test","input":[{"type":"compaction","id":"cmp_owner","encrypted_content":"ciphertext"}],"stream":true}"#,
            )))
            .unwrap();

        let response = client.request(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(*seen.lock().unwrap(), ["Bearer token-a"]);

        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn http_bridge_stops_at_exhausted_hard_turn_state_owner_for_fresh_frame_thread() {
        let dir = tempfile::tempdir().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_seen = seen.clone();
        let upstream_task = tokio::spawn(async move {
            loop {
                let (stream, _) = upstream.accept().await.unwrap();
                let seen = upstream_seen.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            seen.lock()
                                .unwrap()
                                .push(req.headers()[AUTHORIZATION].to_str().unwrap().to_owned());
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "text/event-stream")
                                    .body(Full::new(Bytes::from_static(
                                        b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp\",\"status\":\"completed\"}}\n\n",
                                    )))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let (proxy_addr, proxy_task, router) = start_two_account_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
        )
        .await;
        let turn_key = router.affinity.key("turn-state:owned-turn");
        assert!(router.bind(turn_key, "a").await);
        let mut exhausted = hyper::HeaderMap::new();
        exhausted.insert(
            "x-codex-primary-used-percent",
            hyper::header::HeaderValue::from_static("100"),
        );
        router.observe_headers("a", &exhausted).await;

        let mut websocket = connect_test_websocket_with_headers(
            proxy_addr,
            &[("x-codex-turn-state", "owned-turn")],
        )
        .await;
        websocket
            .send(Message::Text(
                serde_json::json!({
                    "type":"response.create",
                    "client_metadata":{"thread_id":"brand-new-thread"},
                    "input":[]
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        let event = websocket
            .next()
            .await
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&event).unwrap()["type"],
            "error"
        );
        assert!(seen.lock().unwrap().is_empty());
        proxy_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn direct_websocket_mode_tracks_multiplexed_out_of_order_terminals() {
        let dir = tempfile::tempdir().unwrap();
        let (upstream_addr, upstream_task) = spawn_websocket_upstream(true).await;
        let (proxy_addr, proxy_task) = start_caller_proxy(
            dir.path(),
            format!("http://{upstream_addr}/backend-api/codex"),
            ResponsesWebsocketMode::Direct,
        )
        .await;
        let mut websocket = connect_test_websocket(proxy_addr).await;
        for thread in ["thread-a", "thread-b"] {
            websocket
                .send(Message::Text(
                    serde_json::json!({
                        "type":"response.create",
                        "client_metadata":{"thread_id":thread},
                        "input":[]
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
        }
        let mut event_types = Vec::new();
        let mut terminal_ids = Vec::new();
        for _ in 0..4 {
            let message = websocket
                .next()
                .await
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            let event: serde_json::Value = serde_json::from_str(&message).unwrap();
            event_types.push(event["type"].as_str().unwrap().to_owned());
            if event["type"] == "response.completed" {
                terminal_ids.push(event["response"]["id"].as_str().unwrap().to_owned());
            }
        }
        assert_eq!(
            event_types,
            [
                "response.created",
                "response.created",
                "response.completed",
                "response.completed"
            ]
        );
        assert_eq!(terminal_ids, ["resp_b", "resp_a"]);
        proxy_task.abort();
        upstream_task.abort();
    }
}
