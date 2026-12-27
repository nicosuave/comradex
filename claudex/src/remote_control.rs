//! Host OpenAI Remote Control inside the Comradex daemon so mobile clients
//! (such as Codex iOS) receive Comradex's merged model picker and Claude/ACP
//! routing while sharing live GPT, Claude, and ACP sessions with Desktop.
//!
//! Architecture:
//! - Desktop's direct-child `codex app-server` launches with
//!   `CODEX_INTERNAL_APP_SERVER_REMOTE_CONTROL_DISABLED=1` and
//!   `--listen unix://<root>/sockets/desktop-codex-<gen>.sock` (keeping genuine
//!   `https://chatgpt.com/backend-api` and signed ChatGPT.app ancestry).
//! - Desktop's Router, iOS (`cli_*`), and OpenAI's push/sync backend
//!   (`backend_srv_*`) all connect to that same `desktop-codex-*.sock` when
//!   Desktop is running, falling back to a daemon-managed `rc-codex-<gen>.sock`
//!   when Desktop is closed.
//! - A lightweight sidecar `codex app-server` points `chatgpt_base_url` at an
//!   authenticated per-run localhost bridge (`127.0.0.1:0/<secret>/backend-api`)
//!   solely to own native Keychain auth, enrollment, token refresh, pairing
//!   codes, and `remoteControl/*` management RPCs.

use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    pin::Pin,
    process::Stdio,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context as TaskContext, Poll},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use base64::Engine;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response, StatusCode,
    body::Incoming,
    header::{
        CONNECTION, CONTENT_TYPE, HeaderName, HeaderValue, RETRY_AFTER, SEC_WEBSOCKET_ACCEPT,
        SEC_WEBSOCKET_KEY, UPGRADE,
    },
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, ReadBuf},
    net::{TcpListener, TcpStream, UnixStream},
    process::{Child, Command},
    sync::{Mutex, broadcast, mpsc, oneshot},
    task::JoinHandle,
};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Error as WsError, Message,
        client::IntoClientRequest,
        handshake::derive_accept_key,
        protocol::{Role, WebSocketConfig},
    },
};
use tokio_util::sync::CancellationToken;

use crate::{
    local_acp::HostedAcp,
    orchestrator::{PoolPressureSnapshot, SharedOrchestration},
    router::{self, Connection, NativeEnvironment},
};

/// Environment variable read by `codex app-server` at startup to suppress its
/// built-in Remote Control client.
pub const CODEX_REMOTE_CONTROL_DISABLED_ENV: &str =
    "CODEX_INTERNAL_APP_SERVER_REMOTE_CONTROL_DISABLED";

const DEFAULT_UPSTREAM_BASE_URL: &str = "https://chatgpt.com";
const REMOTE_CONTROL_WS_PATH: &str = "/backend-api/wham/remote/control/server";
const REMOTE_CONTROL_ENROLL_PATH: &str = "/backend-api/wham/remote/control/server/enroll";
const REMOTE_CONTROL_REFRESH_PATH: &str = "/backend-api/wham/remote/control/server/refresh";
const SUBSCRIBE_CURSOR_HEADER: &str = "x-codex-subscribe-cursor";
const MAX_SINGLE_ENVELOPE_BYTES: usize = 140 * 1024;
const CHUNK_TARGET_BYTES: usize = 90 * 1024;
const MAX_WIRE_CHUNK_BYTES: usize = 200 * 1024;
const MAX_REASSEMBLED_BYTES: usize = 32 * 1024 * 1024;
const MAX_TOTAL_CHUNK_BYTES: usize = 32 * 1024 * 1024;
const MAX_CONCURRENT_ASSEMBLIES: usize = 64;
const MAX_CHUNK_SEGMENTS: usize = 1024;
const MAX_REMOTE_STREAMS: usize = 32;
const STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const MAX_WS_FRAME: usize = 16 * 1024 * 1024;
const WS_PING_INTERVAL: Duration = Duration::from_secs(15);
const WS_PONG_TIMEOUT: Duration = Duration::from_secs(35);
const WS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const SIDECAR_RPC_TIMEOUT: Duration = Duration::from_secs(30);
const RC_CODEX_READY_TIMEOUT: Duration = Duration::from_secs(12);
const STREAM_GRACEFUL_SHUTDOWN: Duration = Duration::from_secs(3);
const REPLAY_BUFFER_MAX_FRAMES: usize = 2048;
const REPLAY_BUFFER_MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_HANDSHAKE_ERROR_BODY: usize = 4096;

/// Initial Remote Control state seeded from `<CODEX_HOME>/state_5.sqlite` on
/// first run before Comradex writes `<root>/remote-control.json`.
#[derive(Clone, Debug, Default)]
pub struct RemoteControlSeed {
    pub enabled: bool,
    pub account_id: Option<String>,
    pub server_id: Option<String>,
    pub environment_id: Option<String>,
    pub server_name: Option<String>,
}

pub struct RemoteControlConfig {
    pub root: PathBuf,
    pub codex: PathBuf,
    pub codex_home: PathBuf,
    pub facade: PathBuf,
    pub cwd: PathBuf,
    pub path: Option<String>,
    pub agents: Arc<[HostedAcp]>,
    pub pool_pressure: Option<tokio::sync::watch::Receiver<PoolPressureSnapshot>>,
    pub shared_orchestration: SharedOrchestration,
    pub seed: RemoteControlSeed,
    /// Optional upstream base URL override for tests (defaults to `https://chatgpt.com`).
    pub upstream_base_url: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
struct PersistedState {
    enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    installation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    server_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    environment_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    server_name: Option<String>,
}

impl PersistedState {
    fn path(root: &Path) -> PathBuf {
        root.join("remote-control.json")
    }

    /// Loads `<root>/remote-control.json`. Fails closed if the file exists but
    /// is unreadable or malformed, rather than silently falling back to the
    /// native SQLite seed.
    fn load_or_seed(root: &Path, seed: &RemoteControlSeed) -> Result<Self> {
        let path = Self::path(root);
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice::<Self>(&bytes)
                .with_context(|| format!("parse {}", path.display())),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Self {
                enabled: seed.enabled,
                account_id: seed.account_id.clone(),
                installation_id: None,
                server_id: seed.server_id.clone(),
                environment_id: seed.environment_id.clone(),
                server_name: seed.server_name.clone(),
            }),
            Err(err) => Err(err).with_context(|| format!("read {}", path.display())),
        }
    }

    fn save(&self, root: &Path) -> Result<()> {
        let path = Self::path(root);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let temp = path.with_extension(format!(
            "json.tmp.{}.{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let bytes = serde_json::to_vec_pretty(self)?;
        let write_result = (|| -> Result<()> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&temp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            Ok(())
        })();
        if let Err(err) = write_result {
            let _ = fs::remove_file(&temp);
            return Err(err).with_context(|| format!("write {}", temp.display()));
        }
        if let Err(err) = fs::rename(&temp, &path) {
            let _ = fs::remove_file(&temp);
            return Err(err).with_context(|| format!("rename {}", path.display()));
        }
        Ok(())
    }
}

struct SidecarRequest {
    method: String,
    params: Value,
    deadline: Instant,
    reply: oneshot::Sender<Result<Value, Value>>,
}

/// Guard returned when a Desktop `codex app-server --listen unix://...` socket
/// is registered as the shared native backend. Unregisters on drop.
pub struct DesktopCodexGuard {
    shared: Arc<StdMutex<Option<(u64, PathBuf)>>>,
    id: u64,
}

impl Drop for DesktopCodexGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.shared.lock()
            && guard.as_ref().is_some_and(|(id, _)| *id == self.id)
        {
            *guard = None;
        }
    }
}

/// Handle cloned into Desktop `Router` instances to forward `remoteControl/*`
/// RPCs to Comradex's hosted Remote Control sidecar, receive live status
/// notifications, and register Desktop's shared `codex` Unix socket.
#[derive(Clone)]
pub struct RemoteControlHandle {
    rpc_tx: mpsc::Sender<SidecarRequest>,
    status_tx: broadcast::Sender<Value>,
    latest_status: Arc<StdMutex<Option<Value>>>,
    desktop_codex: Arc<StdMutex<Option<(u64, PathBuf)>>>,
    next_desktop_id: Arc<AtomicU64>,
}

impl RemoteControlHandle {
    pub fn is_remote_control_method(method: &str) -> bool {
        matches!(
            method,
            "remoteControl/enable"
                | "remoteControl/disable"
                | "remoteControl/status/read"
                | "remoteControl/pairing/start"
                | "remoteControl/pairing/status"
                | "remoteControl/client/list"
                | "remoteControl/client/revoke"
        )
    }

    pub fn register_desktop_codex(&self, socket_path: PathBuf) -> DesktopCodexGuard {
        let id = self.next_desktop_id.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut guard) = self.desktop_codex.lock() {
            *guard = Some((id, socket_path));
        }
        DesktopCodexGuard {
            shared: self.desktop_codex.clone(),
            id,
        }
    }

    pub async fn request(&self, method: &str, params: Value) -> Result<Value, Value> {
        let deadline = Instant::now() + SIDECAR_RPC_TIMEOUT;
        let (tx, rx) = oneshot::channel();
        let req = SidecarRequest {
            method: method.to_owned(),
            params,
            deadline,
            reply: tx,
        };
        let send_timeout = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(send_timeout, self.rpc_tx.send(req)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                return Err(json!({
                    "code": -32603,
                    "message": "Comradex Remote Control service is unavailable"
                }));
            }
            Err(_) => {
                return Err(json!({
                    "code": -32603,
                    "message": "Comradex Remote Control request timed out"
                }));
            }
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, rx).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_)) => Err(json!({
                "code": -32603,
                "message": "Comradex Remote Control request dropped"
            })),
            Err(_) => Err(json!({
                "code": -32603,
                "message": "Comradex Remote Control request timed out"
            })),
        }
    }

    pub fn subscribe_status(&self) -> broadcast::Receiver<Value> {
        self.status_tx.subscribe()
    }

    pub fn latest_status(&self) -> Option<Value> {
        self.latest_status.lock().ok().and_then(|g| g.clone())
    }
}

/// Initializes TLS, persisted state, and the authenticated localhost bridge
/// before returning `Ok((handle, task))`, so callers only suppress native
/// Desktop Remote Control once the replacement host is bound and ready.
pub async fn start(
    config: RemoteControlConfig,
    shutdown: CancellationToken,
) -> Result<(RemoteControlHandle, JoinHandle<()>)> {
    let persisted = PersistedState::load_or_seed(&config.root, &config.seed)?;
    let upstream_http = config
        .upstream_base_url
        .clone()
        .unwrap_or_else(|| DEFAULT_UPSTREAM_BASE_URL.to_owned())
        .trim_end_matches('/')
        .to_owned();
    let upstream_ws = http_to_ws_base(&upstream_http)?;

    let tls_config = build_public_tls_config()?;
    let http_client = reqwest::Client::builder()
        .use_preconfigured_tls(tls_config.clone())
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .build()
        .context("build Remote Control HTTP client")?;
    let tls_connector = TlsConnector::from(Arc::new(tls_config));

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .context("bind Remote Control localhost bridge")?;
    let bridge_addr = listener.local_addr()?;
    let bridge_secret = uuid::Uuid::new_v4().simple().to_string();

    let runtime_enabled = Arc::new(AtomicBool::new(persisted.enabled));
    let transport_generation = Arc::new(AtomicU64::new(1));
    let state = Arc::new(StdMutex::new(persisted));
    let (rpc_tx, rpc_rx) = mpsc::channel(64);
    let (status_tx, _) = broadcast::channel(32);
    let latest_status = Arc::new(StdMutex::new(None));
    let desktop_codex = Arc::new(StdMutex::new(None));

    let handle = RemoteControlHandle {
        rpc_tx,
        status_tx: status_tx.clone(),
        latest_status: latest_status.clone(),
        desktop_codex: desktop_codex.clone(),
        next_desktop_id: Arc::new(AtomicU64::new(1)),
    };

    let sessions = Arc::new(RemoteSessionManager::new(
        config.root.clone(),
        config.codex.clone(),
        config.codex_home.clone(),
        config.facade.clone(),
        config.cwd.clone(),
        config.path.clone(),
        config.agents.clone(),
        config.pool_pressure.clone(),
        config.shared_orchestration.clone(),
        desktop_codex,
        runtime_enabled.clone(),
        transport_generation.clone(),
        shutdown.child_token(),
    ));

    let bridge_ctx = Arc::new(BridgeContext {
        root: config.root.clone(),
        secret_prefix: format!("/{bridge_secret}"),
        upstream_http,
        upstream_ws,
        http_client,
        tls_connector,
        state: state.clone(),
        runtime_enabled: runtime_enabled.clone(),
        transport_generation: transport_generation.clone(),
        active_ws_cancel: Mutex::new(None),
        sessions: sessions.clone(),
        shutdown: shutdown.child_token(),
    });

    let sidecar_url = format!(
        "http://127.0.0.1:{}/{bridge_secret}/backend-api",
        bridge_addr.port()
    );

    let task = tokio::spawn(async move {
        run_host(
            config,
            listener,
            bridge_ctx,
            sidecar_url,
            state,
            runtime_enabled,
            transport_generation,
            sessions,
            rpc_rx,
            status_tx,
            latest_status,
            shutdown,
        )
        .await;
    });

    Ok((handle, task))
}

struct BridgeContext {
    root: PathBuf,
    secret_prefix: String,
    upstream_http: String,
    upstream_ws: String,
    http_client: reqwest::Client,
    tls_connector: TlsConnector,
    state: Arc<StdMutex<PersistedState>>,
    runtime_enabled: Arc<AtomicBool>,
    transport_generation: Arc<AtomicU64>,
    active_ws_cancel: Mutex<Option<CancellationToken>>,
    sessions: Arc<RemoteSessionManager>,
    shutdown: CancellationToken,
}

impl BridgeContext {
    async fn cancel_active_ws(&self) {
        if let Some(token) = self.active_ws_cancel.lock().await.take() {
            token.cancel();
        }
    }

    async fn replace_active_ws(&self, token: CancellationToken) {
        if let Some(prev) = self.active_ws_cancel.lock().await.replace(token) {
            prev.cancel();
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_host(
    config: RemoteControlConfig,
    listener: TcpListener,
    bridge_ctx: Arc<BridgeContext>,
    sidecar_url: String,
    state: Arc<StdMutex<PersistedState>>,
    runtime_enabled: Arc<AtomicBool>,
    transport_generation: Arc<AtomicU64>,
    sessions: Arc<RemoteSessionManager>,
    mut rpc_rx: mpsc::Receiver<SidecarRequest>,
    status_tx: broadcast::Sender<Value>,
    latest_status: Arc<StdMutex<Option<Value>>>,
    shutdown: CancellationToken,
) {
    let bridge_task = tokio::spawn(serve_bridge(listener, bridge_ctx.clone()));
    let mut sidecar: Option<SidecarProcess> = None;
    let mut sidecar_reconciled = false;
    let mut reconcile_backoff = Duration::from_secs(3);
    let mut next_reconcile_at = Instant::now();

    if runtime_enabled.load(Ordering::SeqCst)
        && ensure_sidecar_reconciled(
            &mut sidecar,
            &mut sidecar_reconciled,
            &config,
            &sidecar_url,
            &runtime_enabled,
            &status_tx,
            &latest_status,
        )
        .await
        .is_err()
    {
        next_reconcile_at = Instant::now() + reconcile_backoff;
        reconcile_backoff = (reconcile_backoff * 2).min(Duration::from_secs(30));
    }

    let mut reconcile_tick = tokio::time::interval(Duration::from_secs(3));
    reconcile_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = reconcile_tick.tick() => {
                let alive = sidecar.as_ref().is_some_and(SidecarProcess::is_alive);
                if !alive && sidecar.is_some() {
                    sidecar = None;
                    sidecar_reconciled = false;
                }
                if runtime_enabled.load(Ordering::SeqCst)
                    && (!alive || !sidecar_reconciled)
                    && Instant::now() >= next_reconcile_at
                {
                    match ensure_sidecar_reconciled(
                        &mut sidecar,
                        &mut sidecar_reconciled,
                        &config,
                        &sidecar_url,
                        &runtime_enabled,
                        &status_tx,
                        &latest_status,
                    ).await {
                        Ok(()) => {
                            reconcile_backoff = Duration::from_secs(3);
                        }
                        Err(_) => {
                            next_reconcile_at = Instant::now() + reconcile_backoff;
                            reconcile_backoff = (reconcile_backoff * 2).min(Duration::from_secs(30));
                        }
                    }
                }
            }
            req = rpc_rx.recv() => {
                let Some(req) = req else { break };
                if Instant::now() >= req.deadline {
                    let _ = req.reply.send(Err(json!({
                        "code": -32603,
                        "message": "Comradex Remote Control request timed out before dispatch"
                    })));
                    continue;
                }
                let reply = handle_sidecar_rpc(
                    &mut sidecar,
                    &mut sidecar_reconciled,
                    &config,
                    &sidecar_url,
                    &state,
                    &runtime_enabled,
                    &transport_generation,
                    &bridge_ctx,
                    &status_tx,
                    &latest_status,
                    &sessions,
                    &req.method,
                    req.params,
                    req.deadline,
                ).await;
                let _ = req.reply.send(reply);
            }
        }
    }

    bridge_ctx.cancel_active_ws().await;
    drop(sidecar);
    sessions.shutdown().await;
    bridge_task.abort();
}

async fn ensure_sidecar_reconciled(
    sidecar: &mut Option<SidecarProcess>,
    sidecar_reconciled: &mut bool,
    config: &RemoteControlConfig,
    sidecar_url: &str,
    runtime_enabled: &Arc<AtomicBool>,
    status_tx: &broadcast::Sender<Value>,
    latest_status: &Arc<StdMutex<Option<Value>>>,
) -> Result<()> {
    if !sidecar.as_ref().is_some_and(SidecarProcess::is_alive) {
        *sidecar = None;
        *sidecar_reconciled = false;
        let proc = SidecarProcess::spawn(
            &config.codex,
            &config.codex_home,
            sidecar_url,
            &config.cwd,
            config.path.as_deref(),
            status_tx.clone(),
            latest_status.clone(),
        )
        .await?;
        *sidecar = Some(proc);
    }
    if runtime_enabled.load(Ordering::SeqCst) && !*sidecar_reconciled {
        let deadline = Instant::now() + SIDECAR_RPC_TIMEOUT;
        sidecar
            .as_mut()
            .expect("sidecar spawned")
            .request("remoteControl/enable", json!({"ephemeral": true}), deadline)
            .await
            .map_err(|err| anyhow::anyhow!("sidecar remoteControl/enable failed: {err}"))?;
        *sidecar_reconciled = true;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn handle_sidecar_rpc(
    sidecar: &mut Option<SidecarProcess>,
    sidecar_reconciled: &mut bool,
    config: &RemoteControlConfig,
    sidecar_url: &str,
    state: &Arc<StdMutex<PersistedState>>,
    runtime_enabled: &Arc<AtomicBool>,
    transport_generation: &Arc<AtomicU64>,
    bridge_ctx: &Arc<BridgeContext>,
    status_tx: &broadcast::Sender<Value>,
    latest_status: &Arc<StdMutex<Option<Value>>>,
    sessions: &Arc<RemoteSessionManager>,
    method: &str,
    mut params: Value,
    deadline: Instant,
) -> Result<Value, Value> {
    let caller_ephemeral = params
        .get("ephemeral")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    if method == "remoteControl/enable" {
        if !caller_ephemeral {
            let save_res = state
                .lock()
                .map_err(|_| anyhow::anyhow!("state lock poisoned"))
                .and_then(|mut guard| {
                    guard.enabled = true;
                    guard.save(&config.root)
                });
            if let Err(err) = save_res {
                return Err(json!({
                    "code": -32603,
                    "message": format!("Failed to persist Remote Control preference: {err:#}")
                }));
            }
        }
        runtime_enabled.store(true, Ordering::SeqCst);
        transport_generation.fetch_add(1, Ordering::SeqCst);
        if let Some(map) = params.as_object_mut() {
            map.insert("ephemeral".into(), json!(true));
        } else {
            params = json!({"ephemeral": true});
        }
    } else if method == "remoteControl/disable" {
        if !caller_ephemeral {
            let save_res = state
                .lock()
                .map_err(|_| anyhow::anyhow!("state lock poisoned"))
                .and_then(|mut guard| {
                    guard.enabled = false;
                    guard.save(&config.root)
                });
            if let Err(err) = save_res {
                return Err(json!({
                    "code": -32603,
                    "message": format!("Failed to persist Remote Control preference: {err:#}")
                }));
            }
        }
        // Fence transport immediately BEFORE draining streams so no in-flight
        // upgrade or stream creation can slip past disable.
        runtime_enabled.store(false, Ordering::SeqCst);
        transport_generation.fetch_add(1, Ordering::SeqCst);
        *sidecar_reconciled = false;
        bridge_ctx.cancel_active_ws().await;
        sessions.close_all_streams().await;
    }

    if !sidecar.as_ref().is_some_and(SidecarProcess::is_alive) {
        *sidecar = None;
        *sidecar_reconciled = false;
        match SidecarProcess::spawn(
            &config.codex,
            &config.codex_home,
            sidecar_url,
            &config.cwd,
            config.path.as_deref(),
            status_tx.clone(),
            latest_status.clone(),
        )
        .await
        {
            Ok(proc) => *sidecar = Some(proc),
            Err(error) => {
                return Err(json!({
                    "code": -32603,
                    "message": format!("Failed to start Remote Control sidecar: {error:#}")
                }));
            }
        }
        // Reconcile enabled state before answering non-toggle queries after crash.
        if runtime_enabled.load(Ordering::SeqCst)
            && !matches!(method, "remoteControl/enable" | "remoteControl/disable")
        {
            let _ = sidecar
                .as_mut()
                .expect("sidecar spawned")
                .request("remoteControl/enable", json!({"ephemeral": true}), deadline)
                .await
                .map(|_| *sidecar_reconciled = true);
        }
    }

    let result = sidecar
        .as_mut()
        .expect("sidecar spawned")
        .request(method, params, deadline)
        .await;

    if result.is_ok() && method == "remoteControl/enable" {
        *sidecar_reconciled = true;
    }

    result
}

type PendingReplies = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, Value>>>>>;

struct SidecarProcess {
    _child: Child,
    tx: mpsc::Sender<String>,
    pending: PendingReplies,
    next_id: u64,
    alive: Arc<AtomicBool>,
}

impl SidecarProcess {
    async fn spawn(
        codex: &Path,
        codex_home: &Path,
        base_url: &str,
        cwd: &Path,
        path: Option<&str>,
        status_tx: broadcast::Sender<Value>,
        latest_status: Arc<StdMutex<Option<Value>>>,
    ) -> Result<Self> {
        let mut command = Command::new(codex);
        command
            .arg("-c")
            .arg(format!(
                "chatgpt_base_url={}",
                serde_json::to_string(base_url)?
            ))
            .args(["app-server", "--listen", "stdio://"])
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .env("CODEX_HOME", codex_home)
            .env_remove(CODEX_REMOTE_CONTROL_DISABLED_ENV)
            .env_remove("COMRADEX_SERVICE_NONCE")
            .env_remove("COMRADEX_APP_SERVER")
            .kill_on_drop(true);
        if let Some(path) = path {
            command.env("PATH", path);
        }
        let mut child = command
            .spawn()
            .with_context(|| format!("spawn Remote Control sidecar {}", codex.display()))?;

        let mut stdin = child.stdin.take().context("sidecar stdin missing")?;
        let stdout = child.stdout.take().context("sidecar stdout missing")?;

        let (tx, mut rx) = mpsc::channel::<String>(128);
        let alive = Arc::new(AtomicBool::new(true));
        let writer_alive = alive.clone();
        tokio::spawn(async move {
            while let Some(line) = rx.recv().await {
                if stdin.write_all(line.as_bytes()).await.is_err()
                    || stdin.write_all(b"\n").await.is_err()
                    || stdin.flush().await.is_err()
                {
                    break;
                }
            }
            writer_alive.store(false, Ordering::SeqCst);
        });

        let pending: PendingReplies = Arc::new(Mutex::new(HashMap::new()));
        let reader_pending = pending.clone();
        let reader_alive = alive.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let Ok(msg) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                if let Some(id) = msg.get("id").and_then(Value::as_u64) {
                    if let Some(waiter) = reader_pending.lock().await.remove(&id) {
                        if let Some(error) = msg.get("error") {
                            let _ = waiter.send(Err(error.clone()));
                        } else {
                            let _ =
                                waiter.send(Ok(msg.get("result").cloned().unwrap_or(Value::Null)));
                        }
                    }
                } else if msg.get("method").and_then(Value::as_str)
                    == Some("remoteControl/status/changed")
                {
                    if let Ok(mut guard) = latest_status.lock() {
                        *guard = Some(msg.clone());
                    }
                    let _ = status_tx.send(msg);
                }
            }
            reader_alive.store(false, Ordering::SeqCst);
            if let Ok(mut guard) = latest_status.lock()
                && let Some(mut last) = guard.take()
                && let Some(params) = last.get_mut("params").and_then(Value::as_object_mut)
            {
                params.insert("status".into(), json!("disconnected"));
                let _ = status_tx.send(last);
            }
            let mut map = reader_pending.lock().await;
            for (_, waiter) in map.drain() {
                let _ = waiter.send(Err(json!({
                    "code": -32603,
                    "message": "Remote Control sidecar exited"
                })));
            }
        });

        let mut proc = Self {
            _child: child,
            tx,
            pending,
            next_id: 1,
            alive,
        };
        let deadline = Instant::now() + SIDECAR_RPC_TIMEOUT;
        proc.request(
            "initialize",
            json!({
                "clientInfo": {
                    "name": "Codex Desktop",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "capabilities": {
                    "experimentalApi": true,
                }
            }),
            deadline,
        )
        .await
        .map_err(|err| anyhow::anyhow!("sidecar initialize failed: {err}"))?;
        proc.notify("initialized", json!({})).await?;
        Ok(proc)
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    async fn notify(&self, method: &str, params: Value) -> Result<()> {
        let payload = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))?;
        self.tx
            .send(payload)
            .await
            .map_err(|_| anyhow::anyhow!("sidecar closed"))
    }

    async fn request(
        &mut self,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<Value, Value> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(json!({"code": -32603, "message": "Remote Control sidecar timed out"}));
        }
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        })
        .to_string();
        if self.tx.send(payload).await.is_err() {
            self.pending.lock().await.remove(&id);
            return Err(json!({"code": -32603, "message": "Remote Control sidecar closed"}));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, rx).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_)) => Err(json!({"code": -32603, "message": "Remote Control sidecar exited"})),
            Err(_) => {
                self.pending.lock().await.remove(&id);
                Err(json!({"code": -32603, "message": "Remote Control sidecar timed out"}))
            }
        }
    }
}

async fn serve_bridge(listener: TcpListener, ctx: Arc<BridgeContext>) {
    loop {
        let accepted = tokio::select! {
            _ = ctx.shutdown.cancelled() => break,
            res = listener.accept() => res,
        };
        let Ok((stream, _)) = accepted else {
            continue;
        };
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let io = TokioIo::new(stream);
            let service = service_fn(move |req| {
                let ctx = ctx.clone();
                async move { Ok::<_, Infallible>(handle_bridge_request(req, ctx).await) }
            });
            let _ = http1::Builder::new()
                .serve_connection(io, service)
                .with_upgrades()
                .await;
        });
    }
}

fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "host"
            | "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "accept-encoding"
            | "content-length"
    )
}

fn is_allowed_http_path(path: &str) -> bool {
    path == REMOTE_CONTROL_ENROLL_PATH
        || path == REMOTE_CONTROL_REFRESH_PATH
        || path == "/backend-api/wham/remote/control/server/pair"
        || path == "/backend-api/wham/remote/control/server/pair/status"
        || path == "/backend-api/wham/remote/control/clients"
        || path.starts_with("/backend-api/wham/remote/control/clients/")
        || path == "/backend-api/wham/accounts/check"
        || path == "/backend-api/wham/settings/user"
        || path == "/backend-api/ps/plugins/installed"
        || path == "/backend-api/codex/analytics-events/events"
}

fn strip_secret_path<'a>(raw_path: &'a str, secret_prefix: &str) -> Option<&'a str> {
    let rest = raw_path.strip_prefix(secret_prefix)?;
    if rest.starts_with("/backend-api/") {
        Some(rest)
    } else {
        None
    }
}

async fn handle_bridge_request(
    mut req: Request<Incoming>,
    ctx: Arc<BridgeContext>,
) -> Response<Full<Bytes>> {
    let Some(stripped_path) =
        strip_secret_path(req.uri().path(), &ctx.secret_prefix).map(str::to_owned)
    else {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::new()))
            .unwrap();
    };

    let query = req
        .uri()
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let path_and_query = format!("{stripped_path}{query}");

    let is_upgrade = req
        .headers()
        .get(UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));

    if is_upgrade {
        if stripped_path != REMOTE_CONTROL_WS_PATH {
            return Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::new(Bytes::new()))
                .unwrap();
        }
        return handle_ws_intercept(req, path_and_query, ctx).await;
    }

    if !is_allowed_http_path(&stripped_path) {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::new()))
            .unwrap();
    }

    let method = req.method().clone();
    let account_header = req
        .headers()
        .get("chatgpt-account-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    let mut fwd_headers = reqwest::header::HeaderMap::new();
    for (name, value) in req.headers() {
        let lower = name.as_str().to_ascii_lowercase();
        if is_hop_by_hop(&lower) {
            continue;
        }
        if let Ok(rname) = reqwest::header::HeaderName::from_bytes(name.as_str().as_bytes())
            && let Ok(rval) = reqwest::header::HeaderValue::from_bytes(value.as_bytes())
        {
            fwd_headers.append(rname, rval);
        }
    }

    let body = match req.body_mut().collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(err) => {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Full::new(Bytes::from(format!("read body failed: {err}"))))
                .unwrap();
        }
    };

    // On /enroll, if we have a saved server_id for the same account and
    // installation, try /refresh first. Only fall through to /enroll on a
    // definitive 404 (stale enrollment); transient/auth errors are returned to
    // the sidecar so a valid paired enrollment is never replaced by a blip.
    if method == hyper::Method::POST && stripped_path == REMOTE_CONTROL_ENROLL_PATH {
        match try_refresh_on_enroll(&ctx, &fwd_headers, account_header.as_deref(), &body).await {
            RefreshAttempt::Respond(resp) => return resp,
            RefreshAttempt::ProceedToEnroll => {}
        }
    }

    let upstream_url = format!("{}{}", ctx.upstream_http, path_and_query);
    let rmethod =
        reqwest::Method::from_bytes(method.as_str().as_bytes()).unwrap_or(reqwest::Method::GET);
    let resp = match ctx
        .http_client
        .request(rmethod, &upstream_url)
        .headers(fwd_headers)
        .body(body.clone())
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(err) => {
            return Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Full::new(Bytes::from(format!("upstream error: {err}"))))
                .unwrap();
        }
    };

    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let resp_headers = resp.headers().clone();
    let resp_bytes = resp.bytes().await.unwrap_or_default();

    if status.is_success()
        && (stripped_path == REMOTE_CONTROL_ENROLL_PATH
            || stripped_path == REMOTE_CONTROL_REFRESH_PATH)
    {
        record_enrollment_response(&ctx, account_header.as_deref(), &body, &resp_bytes);
    }

    build_hyper_response(status, &resp_headers, resp_bytes)
}

enum RefreshAttempt {
    Respond(Response<Full<Bytes>>),
    ProceedToEnroll,
}

async fn try_refresh_on_enroll(
    ctx: &BridgeContext,
    fwd_headers: &reqwest::header::HeaderMap,
    account_header: Option<&str>,
    enroll_body: &[u8],
) -> RefreshAttempt {
    let saved = match ctx.state.lock() {
        Ok(guard) => guard.clone(),
        Err(_) => return RefreshAttempt::ProceedToEnroll,
    };
    let Some(saved_server_id) = saved.server_id.clone() else {
        return RefreshAttempt::ProceedToEnroll;
    };
    let Ok(parsed_req) = serde_json::from_slice::<Value>(enroll_body) else {
        return RefreshAttempt::ProceedToEnroll;
    };
    let Some(installation_id) = parsed_req.get("installation_id").and_then(Value::as_str) else {
        return RefreshAttempt::ProceedToEnroll;
    };
    if let (Some(saved_acc), Some(req_acc)) = (saved.account_id.as_deref(), account_header)
        && saved_acc != req_acc
    {
        return RefreshAttempt::ProceedToEnroll;
    }
    if let Some(saved_inst) = saved.installation_id.as_deref()
        && saved_inst != installation_id
    {
        return RefreshAttempt::ProceedToEnroll;
    }

    let Ok(refresh_body) = serde_json::to_vec(&json!({
        "server_id": saved_server_id,
        "installation_id": installation_id,
    })) else {
        return RefreshAttempt::ProceedToEnroll;
    };
    let refresh_url = format!("{}{}", ctx.upstream_http, REMOTE_CONTROL_REFRESH_PATH);
    let resp = match ctx
        .http_client
        .post(&refresh_url)
        .headers(fwd_headers.clone())
        .body(refresh_body)
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(err) => {
            return RefreshAttempt::Respond(
                Response::builder()
                    .status(StatusCode::BAD_GATEWAY)
                    .body(Full::new(Bytes::from(format!("refresh failed: {err}"))))
                    .unwrap(),
            );
        }
    };

    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let headers = resp.headers().clone();
    let bytes = resp.bytes().await.unwrap_or_default();

    if status == StatusCode::NOT_FOUND {
        // Definitive stale enrollment: allow fallback to /enroll.
        return RefreshAttempt::ProceedToEnroll;
    }
    if status.is_success() {
        // Validate refreshed identity matches saved server_id before committing.
        if let Ok(parsed) = serde_json::from_slice::<Value>(&bytes) {
            let returned_id = parsed.get("server_id").and_then(Value::as_str);
            if returned_id == Some(saved_server_id.as_str()) {
                record_enrollment_response(ctx, account_header, enroll_body, &bytes);
            }
        }
    }
    // For both 200 OK and transient/auth errors (401/403/429/5xx), return the
    // upstream response directly to the sidecar.
    RefreshAttempt::Respond(build_hyper_response(status, &headers, bytes))
}

fn record_enrollment_response(
    ctx: &BridgeContext,
    account_header: Option<&str>,
    req_body: &[u8],
    resp_body: &[u8],
) {
    let Ok(parsed_resp) = serde_json::from_slice::<Value>(resp_body) else {
        return;
    };
    let server_id = parsed_resp
        .get("server_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let environment_id = parsed_resp
        .get("environment_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let parsed_req = serde_json::from_slice::<Value>(req_body).ok();
    let req_name = parsed_req
        .as_ref()
        .and_then(|v| v.get("name").and_then(Value::as_str).map(str::to_owned));
    let req_inst = parsed_req.as_ref().and_then(|v| {
        v.get("installation_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
    });

    if let Ok(mut guard) = ctx.state.lock() {
        if let Some(id) = server_id {
            guard.server_id = Some(id);
        }
        if let Some(env) = environment_id {
            guard.environment_id = Some(env);
        }
        if let Some(acc) = account_header {
            guard.account_id = Some(acc.to_owned());
        }
        if let Some(inst) = req_inst {
            guard.installation_id = Some(inst);
        }
        if guard.server_name.is_none() {
            guard.server_name = req_name;
        }
        let _ = guard.save(&ctx.root);
    }
}

fn build_hyper_response(
    status: StatusCode,
    headers: &reqwest::header::HeaderMap,
    body: Bytes,
) -> Response<Full<Bytes>> {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "content-encoding" | "content-length" | "transfer-encoding" | "connection"
        ) {
            continue;
        }
        if let Ok(hname) = HeaderName::from_bytes(name.as_str().as_bytes())
            && let Ok(hval) = HeaderValue::from_bytes(value.as_bytes())
        {
            builder = builder.header(hname, hval);
        }
    }
    builder.body(Full::new(body)).unwrap()
}

async fn handle_ws_intercept(
    mut req: Request<Incoming>,
    path_and_query: String,
    ctx: Arc<BridgeContext>,
) -> Response<Full<Bytes>> {
    if !ctx.runtime_enabled.load(Ordering::SeqCst) {
        return Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Full::new(Bytes::from_static(b"remote control disabled")))
            .unwrap();
    }
    let generation = ctx.transport_generation.load(Ordering::SeqCst);

    let Some(ws_key) = req.headers().get(SEC_WEBSOCKET_KEY).cloned() else {
        return Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(Full::new(Bytes::from_static(b"missing Sec-WebSocket-Key")))
            .unwrap();
    };
    let accept = derive_accept_key(ws_key.as_bytes());

    let saved_name = ctx.state.lock().ok().and_then(|g| g.server_name.clone());
    let subscribe_cursor = ctx.sessions.current_cursor();
    let mut upstream_headers: Vec<(String, String)> = Vec::new();
    let mut saw_cursor_header = false;
    for (name, value) in req.headers() {
        let lower = name.as_str().to_ascii_lowercase();
        if is_hop_by_hop(&lower) || lower.starts_with("sec-websocket-") {
            continue;
        }
        if let Ok(val_str) = value.to_str() {
            if lower == "x-codex-name"
                && let Some(ref name_override) = saved_name
            {
                upstream_headers.push((
                    name.as_str().to_owned(),
                    base64::engine::general_purpose::STANDARD.encode(name_override.as_bytes()),
                ));
            } else if lower == SUBSCRIBE_CURSOR_HEADER {
                saw_cursor_header = true;
                let cursor_val = subscribe_cursor.as_deref().unwrap_or(val_str);
                upstream_headers.push((name.as_str().to_owned(), cursor_val.to_owned()));
            } else {
                upstream_headers.push((name.as_str().to_owned(), val_str.to_owned()));
            }
        }
    }
    if !saw_cursor_header && let Some(cursor) = subscribe_cursor {
        upstream_headers.push((SUBSCRIBE_CURSOR_HEADER.to_owned(), cursor));
    }

    let upstream_url = format!("{}{}", ctx.upstream_ws, path_and_query);

    // Complete the upstream handshake BEFORE replying 101 to the sidecar so
    // native Codex observes exact 401/403/404/429/503 statuses and Retry-After.
    let upstream_ws = match tokio::time::timeout(
        WS_HANDSHAKE_TIMEOUT,
        connect_upstream_ws(&upstream_url, &upstream_headers, &ctx.tls_connector),
    )
    .await
    {
        Ok(Ok(ws)) => ws,
        Ok(Err(WsConnectFailure::Http {
            status,
            headers,
            body,
        })) => {
            let mut builder = Response::builder().status(status);
            for (k, v) in headers {
                builder = builder.header(k, v);
            }
            return builder.body(Full::new(body)).unwrap();
        }
        Ok(Err(WsConnectFailure::Transport(err))) => {
            return Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Full::new(Bytes::from(format!(
                    "upstream websocket failed: {err:#}"
                ))))
                .unwrap();
        }
        Err(_) => {
            return Response::builder()
                .status(StatusCode::GATEWAY_TIMEOUT)
                .body(Full::new(Bytes::from_static(
                    b"upstream websocket handshake timed out",
                )))
                .unwrap();
        }
    };

    if !ctx.runtime_enabled.load(Ordering::SeqCst)
        || ctx.transport_generation.load(Ordering::SeqCst) != generation
    {
        let mut ws = upstream_ws;
        let _ = ws.close(None).await;
        return Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Full::new(Bytes::from_static(b"remote control disabled")))
            .unwrap();
    }

    let ws_cancel = ctx.shutdown.child_token();
    ctx.replace_active_ws(ws_cancel.clone()).await;

    let upgrade = hyper::upgrade::on(&mut req);
    tokio::spawn(async move {
        let Ok(upgraded) = upgrade.await else {
            let mut ws = upstream_ws;
            let _ = ws.close(None).await;
            return;
        };
        let helper_ws =
            WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None).await;
        run_remote_control_ws(helper_ws, upstream_ws, ws_cancel, ctx).await;
    });

    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(CONNECTION, "upgrade")
        .header(UPGRADE, "websocket")
        .header(SEC_WEBSOCKET_ACCEPT, accept)
        .body(Full::new(Bytes::new()))
        .unwrap()
}

enum UpstreamStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for UpstreamStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for UpstreamStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

enum WsConnectFailure {
    Http {
        status: StatusCode,
        headers: Vec<(HeaderName, HeaderValue)>,
        body: Bytes,
    },
    Transport(anyhow::Error),
}

async fn connect_upstream_ws(
    url: &str,
    headers: &[(String, String)],
    tls_connector: &TlsConnector,
) -> std::result::Result<WebSocketStream<UpstreamStream>, WsConnectFailure> {
    let mut request = url.into_client_request().map_err(|err| {
        WsConnectFailure::Transport(anyhow::anyhow!("invalid WS URL {url}: {err}"))
    })?;
    for (name, value) in headers {
        if let Ok(hname) = HeaderName::from_bytes(name.as_bytes())
            && let Ok(hval) = HeaderValue::from_str(value)
        {
            request.headers_mut().insert(hname, hval);
        }
    }

    let parsed = reqwest::Url::parse(url)
        .map_err(|err| WsConnectFailure::Transport(anyhow::anyhow!("parse WS URL: {err}")))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| WsConnectFailure::Transport(anyhow::anyhow!("WS URL missing host")))?
        .to_owned();
    let is_tls = match parsed.scheme() {
        "wss" => true,
        "ws" => false,
        other => {
            return Err(WsConnectFailure::Transport(anyhow::anyhow!(
                "unsupported WebSocket scheme: {other}"
            )));
        }
    };
    let port = parsed.port().unwrap_or(if is_tls { 443 } else { 80 });
    let tcp = TcpStream::connect((host.as_str(), port))
        .await
        .map_err(|err| {
            WsConnectFailure::Transport(anyhow::anyhow!("connect {host}:{port}: {err}"))
        })?;

    let stream = if is_tls {
        let server_name = rustls::pki_types::ServerName::try_from(host.clone()).map_err(|_| {
            WsConnectFailure::Transport(anyhow::anyhow!("invalid TLS server name: {host}"))
        })?;
        let tls = tls_connector
            .connect(server_name, tcp)
            .await
            .map_err(|err| WsConnectFailure::Transport(anyhow::anyhow!("TLS handshake: {err}")))?;
        UpstreamStream::Tls(Box::new(tls))
    } else {
        UpstreamStream::Plain(tcp)
    };

    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_WS_FRAME))
        .max_frame_size(Some(MAX_WS_FRAME));
    match tokio_tungstenite::client_async_with_config(request, stream, Some(config)).await {
        Ok((ws, _)) => Ok(ws),
        Err(WsError::Http(resp)) => {
            let status =
                StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut keep_headers = Vec::new();
            for name in [
                RETRY_AFTER,
                CONTENT_TYPE,
                HeaderName::from_static("x-request-id"),
                HeaderName::from_static("x-oai-request-id"),
            ] {
                if let Some(val) = resp.headers().get(&name) {
                    keep_headers.push((name, val.clone()));
                }
            }
            let body = resp
                .body()
                .as_ref()
                .map(|b| Bytes::copy_from_slice(&b[..b.len().min(MAX_HANDSHAKE_ERROR_BODY)]))
                .unwrap_or_default();
            Err(WsConnectFailure::Http {
                status,
                headers: keep_headers,
                body,
            })
        }
        Err(err) => Err(WsConnectFailure::Transport(anyhow::anyhow!(
            "upstream WS handshake failed: {err}"
        ))),
    }
}

async fn run_remote_control_ws(
    helper_ws: WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>,
    upstream_ws: WebSocketStream<UpstreamStream>,
    ws_cancel: CancellationToken,
    ctx: Arc<BridgeContext>,
) {
    let (up_sink, mut up_source) = upstream_ws.split();
    let (mut helper_sink, mut helper_source) = helper_ws.split();

    // Register the new upstream sink with the dedicated outbound writer task
    // (which replays unacked frames in order before emitting new traffic).
    let (sink_closed_tx, mut sink_closed_rx) = oneshot::channel::<()>();
    ctx.sessions
        .attach_upstream_sink(up_sink, ws_cancel.clone(), sink_closed_tx)
        .await;

    let mut ping_interval = tokio::time::interval(WS_PING_INTERVAL);
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut idle_sweep = tokio::time::interval(Duration::from_secs(30));
    idle_sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_upstream_rx = Instant::now();

    loop {
        tokio::select! {
            _ = ws_cancel.cancelled() => break,
            _ = &mut sink_closed_rx => break,
            _ = ping_interval.tick() => {
                if last_upstream_rx.elapsed() > WS_PONG_TIMEOUT {
                    eprintln!("Comradex Remote Control upstream heartbeat timed out");
                    break;
                }
                ctx.sessions.send_ws_ping();
            }
            _ = idle_sweep.tick() => {
                ctx.sessions.evict_idle().await;
            }
            msg = up_source.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        last_upstream_rx = Instant::now();
                        ctx.sessions.handle_client_envelope(&text).await;
                    }
                    Some(Ok(Message::Ping(data))) => {
                        last_upstream_rx = Instant::now();
                        ctx.sessions.send_ws_pong(data);
                    }
                    Some(Ok(Message::Pong(_))) => {
                        last_upstream_rx = Instant::now();
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {
                        last_upstream_rx = Instant::now();
                    }
                    Some(Err(err)) => {
                        eprintln!("Comradex Remote Control upstream read error: {err}");
                        break;
                    }
                }
            }
            helper_msg = helper_source.next() => {
                match helper_msg {
                    Some(Ok(Message::Ping(data))) => {
                        if helper_sink.send(Message::Pong(data)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
        }
    }

    ws_cancel.cancel();
    let _ = helper_sink.close().await;
}

// ---------------------------------------------------------------------------
// Remote Control v3 envelope types, chunking, and replay buffer
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct ClientEnvelope {
    #[serde(rename = "type")]
    kind: String,
    client_id: String,
    #[serde(default)]
    stream_id: Option<String>,
    #[serde(default)]
    seq_id: Option<u64>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    message: Option<Value>,
    #[serde(default)]
    segment_id: Option<usize>,
    #[serde(default)]
    segment_count: Option<usize>,
    #[serde(default)]
    message_size_bytes: Option<usize>,
    #[serde(default)]
    message_chunk_base64: Option<String>,
}

struct ChunkAssembly {
    chunks: Vec<Option<Vec<u8>>>,
    received: usize,
    total_bytes: usize,
    declared_size: usize,
    created_at: Instant,
}

#[derive(Clone, Debug)]
struct EncodedSegment {
    segment_id: Option<usize>,
    payload: String,
}

/// Splits a `server_message` payload into one unchunked envelope or multiple
/// `server_message_chunk` envelopes matching upstream Codex `segment.rs`.
#[cfg(test)]
pub(crate) fn encode_server_message_envelopes(
    client_id: &str,
    stream_id: &str,
    seq_id: u64,
    message: &Value,
) -> Result<Vec<String>> {
    Ok(
        encode_server_message_segments(client_id, stream_id, seq_id, message)?
            .into_iter()
            .map(|s| s.payload)
            .collect(),
    )
}

fn encode_server_message_segments(
    client_id: &str,
    stream_id: &str,
    seq_id: u64,
    message: &Value,
) -> Result<Vec<EncodedSegment>> {
    let single = serde_json::to_string(&json!({
        "type": "server_message",
        "message": message,
        "client_id": client_id,
        "stream_id": stream_id,
        "seq_id": seq_id,
    }))?;
    if single.len() <= MAX_SINGLE_ENVELOPE_BYTES {
        return Ok(vec![EncodedSegment {
            segment_id: None,
            payload: single,
        }]);
    }

    let raw = serde_json::to_vec(message)?;
    if raw.len() > MAX_REASSEMBLED_BYTES {
        bail!("server message exceeds reassembled size limit");
    }
    let mut segment_count = usize::max(2, raw.len().div_ceil(CHUNK_TARGET_BYTES));
    if segment_count > MAX_CHUNK_SEGMENTS {
        bail!("server message requires too many segments");
    }
    let chunk_size = usize::max(1, raw.len().div_ceil(segment_count));
    segment_count = raw.len().div_ceil(chunk_size);

    let mut out = Vec::with_capacity(segment_count);
    for (segment_id, slice) in raw.chunks(chunk_size).enumerate() {
        let encoded = base64::engine::general_purpose::STANDARD.encode(slice);
        let payload = serde_json::to_string(&json!({
            "type": "server_message_chunk",
            "segment_id": segment_id,
            "segment_count": segment_count,
            "message_size_bytes": raw.len(),
            "message_chunk_base64": encoded,
            "client_id": client_id,
            "stream_id": stream_id,
            "seq_id": seq_id,
        }))?;
        out.push(EncodedSegment {
            segment_id: Some(segment_id),
            payload,
        });
    }
    Ok(out)
}

#[derive(Clone, Debug)]
struct BufferedFrame {
    client_id: String,
    stream_id: String,
    seq_id: u64,
    segment_id: Option<usize>,
    payload: String,
}

#[derive(Default)]
struct OutboundReplayBuffer {
    frames: VecDeque<BufferedFrame>,
    total_bytes: usize,
}

impl OutboundReplayBuffer {
    fn push(&mut self, frame: BufferedFrame) {
        self.total_bytes = self.total_bytes.saturating_add(frame.payload.len());
        self.frames.push_back(frame);
        while self.frames.len() > REPLAY_BUFFER_MAX_FRAMES
            || self.total_bytes > REPLAY_BUFFER_MAX_BYTES
        {
            if let Some(evicted) = self.frames.pop_front() {
                self.total_bytes = self.total_bytes.saturating_sub(evicted.payload.len());
            } else {
                break;
            }
        }
    }

    fn ack(&mut self, client_id: &str, stream_id: &str, seq_id: u64, segment_id: Option<usize>) {
        let ack_cursor = (seq_id, segment_id.unwrap_or(usize::MAX));
        self.frames.retain(|frame| {
            if frame.client_id == client_id && frame.stream_id == stream_id {
                let frame_cursor = (frame.seq_id, frame.segment_id.unwrap_or(usize::MAX));
                if frame_cursor <= ack_cursor {
                    self.total_bytes = self.total_bytes.saturating_sub(frame.payload.len());
                    return false;
                }
            }
            true
        });
    }

    fn clear_stream(&mut self, client_id: &str, stream_id: &str) {
        self.frames.retain(|frame| {
            if frame.client_id == client_id && frame.stream_id == stream_id {
                self.total_bytes = self.total_bytes.saturating_sub(frame.payload.len());
                return false;
            }
            true
        });
    }

    fn clear_all(&mut self) {
        self.frames.clear();
        self.total_bytes = 0;
    }
}

type UpstreamSink = futures_util::stream::SplitSink<WebSocketStream<UpstreamStream>, Message>;

enum OutboundCmd {
    AttachSink {
        sink: UpstreamSink,
        ws_cancel: CancellationToken,
        closed_tx: oneshot::Sender<()>,
    },
    ServerMessage {
        client_id: String,
        stream_id: String,
        message: Value,
    },
    Pong {
        client_id: String,
        stream_id: String,
        status: &'static str,
    },
    Ack {
        client_id: String,
        stream_id: String,
        seq_id: u64,
        segment_id: Option<usize>,
    },
    StreamClosed {
        client_id: String,
        stream_id: String,
    },
    ClearAll,
    WsPing,
    WsPong(Bytes),
}

async fn run_outbound_writer(mut rx: mpsc::Receiver<OutboundCmd>, shutdown: CancellationToken) {
    let mut active: Option<(UpstreamSink, CancellationToken, oneshot::Sender<()>)> = None;
    let mut next_seq: HashMap<(String, String), u64> = HashMap::new();
    let mut replay = OutboundReplayBuffer::default();

    loop {
        let cmd = tokio::select! {
            _ = shutdown.cancelled() => break,
            cmd = rx.recv() => match cmd {
                Some(cmd) => cmd,
                None => break,
            }
        };

        match cmd {
            OutboundCmd::AttachSink {
                mut sink,
                ws_cancel,
                closed_tx,
            } => {
                if let Some((mut old_sink, old_cancel, _)) = active.take() {
                    old_cancel.cancel();
                    let _ = old_sink.close().await;
                }
                // Replay all unacked frames in order BEFORE sending any new events.
                let mut replay_ok = true;
                for frame in &replay.frames {
                    if sink
                        .send(Message::Text(frame.payload.clone().into()))
                        .await
                        .is_err()
                    {
                        replay_ok = false;
                        break;
                    }
                }
                if replay_ok {
                    active = Some((sink, ws_cancel, closed_tx));
                } else {
                    ws_cancel.cancel();
                    let _ = closed_tx.send(());
                }
            }
            OutboundCmd::ServerMessage {
                client_id,
                stream_id,
                message,
            } => {
                let seq_entry = next_seq
                    .entry((client_id.clone(), stream_id.clone()))
                    .or_insert(1);
                let seq_id = *seq_entry;
                *seq_entry = seq_id.saturating_add(1);

                let Ok(segments) =
                    encode_server_message_segments(&client_id, &stream_id, seq_id, &message)
                else {
                    continue;
                };
                for seg in segments {
                    let payload = seg.payload.clone();
                    replay.push(BufferedFrame {
                        client_id: client_id.clone(),
                        stream_id: stream_id.clone(),
                        seq_id,
                        segment_id: seg.segment_id,
                        payload: seg.payload,
                    });
                    if let Some((sink, _, _)) = active.as_mut()
                        && sink.send(Message::Text(payload.into())).await.is_err()
                        && let Some((_, cancel, closed_tx)) = active.take()
                    {
                        cancel.cancel();
                        let _ = closed_tx.send(());
                    }
                }
            }
            OutboundCmd::Pong {
                client_id,
                stream_id,
                status,
            } => {
                let seq_id = if status == "active" {
                    let entry = next_seq
                        .entry((client_id.clone(), stream_id.clone()))
                        .or_insert(1);
                    let id = *entry;
                    *entry = id.saturating_add(1);
                    id
                } else {
                    1
                };
                if let Ok(payload) = serde_json::to_string(&json!({
                    "type": "pong",
                    "status": status,
                    "client_id": client_id,
                    "stream_id": stream_id,
                    "seq_id": seq_id,
                })) && let Some((sink, _, _)) = active.as_mut()
                    && sink.send(Message::Text(payload.into())).await.is_err()
                    && let Some((_, cancel, closed_tx)) = active.take()
                {
                    cancel.cancel();
                    let _ = closed_tx.send(());
                }
            }
            OutboundCmd::Ack {
                client_id,
                stream_id,
                seq_id,
                segment_id,
            } => {
                replay.ack(&client_id, &stream_id, seq_id, segment_id);
            }
            OutboundCmd::StreamClosed {
                client_id,
                stream_id,
            } => {
                replay.clear_stream(&client_id, &stream_id);
                next_seq.remove(&(client_id, stream_id));
            }
            OutboundCmd::ClearAll => {
                replay.clear_all();
                next_seq.clear();
                if let Some((mut sink, cancel, closed_tx)) = active.take() {
                    cancel.cancel();
                    let _ = sink.close().await;
                    let _ = closed_tx.send(());
                }
            }
            OutboundCmd::WsPing => {
                if let Some((sink, _, _)) = active.as_mut()
                    && sink.send(Message::Ping(Bytes::new())).await.is_err()
                    && let Some((_, cancel, closed_tx)) = active.take()
                {
                    cancel.cancel();
                    let _ = closed_tx.send(());
                }
            }
            OutboundCmd::WsPong(data) => {
                if let Some((sink, _, _)) = active.as_mut()
                    && sink.send(Message::Pong(data)).await.is_err()
                    && let Some((_, cancel, closed_tx)) = active.take()
                {
                    cancel.cancel();
                    let _ = closed_tx.send(());
                }
            }
        }
    }

    if let Some((mut sink, cancel, closed_tx)) = active.take() {
        cancel.cancel();
        let _ = sink.close().await;
        let _ = closed_tx.send(());
    }
}

// ---------------------------------------------------------------------------
// Shared Codex backend (prefers Desktop's live socket; falls back to daemon)
// ---------------------------------------------------------------------------

struct ActiveStream {
    input_tx: mpsc::Sender<String>,
    last_delivered_seq_id: Option<u64>,
    last_activity: Instant,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

struct RcCodexBackend {
    sockets_dir: PathBuf,
    socket_path: Option<PathBuf>,
    child: Option<Child>,
    #[cfg(test)]
    external_socket: Option<PathBuf>,
}

impl RcCodexBackend {
    fn new(root: &Path) -> Self {
        Self {
            sockets_dir: root.join("sockets"),
            socket_path: None,
            child: None,
            #[cfg(test)]
            external_socket: None,
        }
    }

    async fn ensure_running(
        &mut self,
        codex: &Path,
        codex_home: &Path,
        cwd: &Path,
        path: Option<&str>,
    ) -> Result<PathBuf> {
        #[cfg(test)]
        if let Some(ext) = &self.external_socket {
            return Ok(ext.clone());
        }
        // Only treat our child as dead if it has actually exited; never kill a
        // healthy child on a single transient connect hiccup.
        if let Some(child) = self.child.as_mut()
            && let Some(ref sock) = self.socket_path
        {
            if matches!(child.try_wait(), Ok(None)) {
                return Ok(sock.clone());
            }
            self.child = None;
            let _ = fs::remove_file(sock);
            self.socket_path = None;
        }

        fs::create_dir_all(&self.sockets_dir)?;
        // Generation-specific short path avoids both colliding with an orphaned
        // backend and exceeding macOS's 104-byte sockaddr_un.sun_path limit.
        let short_id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let sock = self
            .sockets_dir
            .join(format!("rc-{:x}-{short_id}.sock", std::process::id()));
        let listen = format!("unix://{}", sock.display());
        let mut command = Command::new(codex);
        command
            .args(["app-server", "--listen", &listen])
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .env("CODEX_HOME", codex_home)
            .env(CODEX_REMOTE_CONTROL_DISABLED_ENV, "1")
            .env_remove("COMRADEX_SERVICE_NONCE")
            .env_remove("COMRADEX_APP_SERVER")
            .kill_on_drop(true);
        if let Some(path) = path {
            command.env("PATH", path);
        }
        let mut child = command
            .spawn()
            .with_context(|| format!("spawn fallback Remote Control codex {}", codex.display()))?;

        let deadline = Instant::now() + RC_CODEX_READY_TIMEOUT;
        loop {
            if UnixStream::connect(&sock).await.is_ok() {
                self.child = Some(child);
                self.socket_path = Some(sock.clone());
                return Ok(sock);
            }
            if let Ok(Some(status)) = child.try_wait() {
                let _ = fs::remove_file(&sock);
                bail!("Remote Control codex app-server exited early: {status}");
            }
            if Instant::now() >= deadline {
                let _ = child.kill().await;
                let _ = fs::remove_file(&sock);
                bail!("Timed out waiting for Remote Control codex app-server socket");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill().await;
        }
        if let Some(sock) = self.socket_path.take() {
            let _ = fs::remove_file(&sock);
        }
    }
}

struct ChunkStore {
    assemblies: HashMap<(String, String, u64), ChunkAssembly>,
    total_bytes: usize,
}

impl ChunkStore {
    fn new() -> Self {
        Self {
            assemblies: HashMap::new(),
            total_bytes: 0,
        }
    }

    fn remove_key(&mut self, key: &(String, String, u64)) -> Option<ChunkAssembly> {
        let removed = self.assemblies.remove(key)?;
        self.total_bytes = self.total_bytes.saturating_sub(removed.total_bytes);
        Some(removed)
    }

    fn clear_stream(&mut self, client_id: &str, stream_id: &str) {
        let keys: Vec<_> = self
            .assemblies
            .keys()
            .filter(|(c, s, _)| c == client_id && s == stream_id)
            .cloned()
            .collect();
        for key in keys {
            self.remove_key(&key);
        }
    }

    fn clear_all(&mut self) {
        self.assemblies.clear();
        self.total_bytes = 0;
    }

    fn evict_stale(&mut self, now: Instant) {
        let keys: Vec<_> = self
            .assemblies
            .iter()
            .filter(|(_, asm)| now.duration_since(asm.created_at) >= Duration::from_secs(60))
            .map(|(k, _)| k.clone())
            .collect();
        for key in keys {
            self.remove_key(&key);
        }
    }
}

struct RemoteSessionManager {
    codex: PathBuf,
    codex_home: PathBuf,
    facade: PathBuf,
    cwd: PathBuf,
    path: Option<String>,
    agents: Arc<[HostedAcp]>,
    pool_pressure: Option<tokio::sync::watch::Receiver<PoolPressureSnapshot>>,
    shared_orchestration: SharedOrchestration,
    shared_remote_projects: Arc<StdMutex<router::RemoteProjectsShared>>,
    desktop_codex: Arc<StdMutex<Option<(u64, PathBuf)>>>,
    runtime_enabled: Arc<AtomicBool>,
    transport_generation: Arc<AtomicU64>,
    shutdown: CancellationToken,
    rc_codex: Mutex<RcCodexBackend>,
    outbound_tx: mpsc::Sender<OutboundCmd>,
    #[cfg(test)]
    test_outbound: Mutex<Option<mpsc::Sender<String>>>,
    cursor: StdMutex<Option<String>>,
    legacy_streams: Mutex<HashMap<String, String>>,
    streams: Mutex<HashMap<(String, String), ActiveStream>>,
    chunks: Mutex<ChunkStore>,
}

impl RemoteSessionManager {
    #[allow(clippy::too_many_arguments)]
    fn new(
        root: PathBuf,
        codex: PathBuf,
        codex_home: PathBuf,
        facade: PathBuf,
        cwd: PathBuf,
        path: Option<String>,
        agents: Arc<[HostedAcp]>,
        pool_pressure: Option<tokio::sync::watch::Receiver<PoolPressureSnapshot>>,
        shared_orchestration: SharedOrchestration,
        desktop_codex: Arc<StdMutex<Option<(u64, PathBuf)>>>,
        runtime_enabled: Arc<AtomicBool>,
        transport_generation: Arc<AtomicU64>,
        shutdown: CancellationToken,
    ) -> Self {
        let (outbound_tx, outbound_rx) = mpsc::channel(2048);
        tokio::spawn(run_outbound_writer(outbound_rx, shutdown.child_token()));
        Self {
            codex,
            codex_home,
            facade,
            cwd,
            path,
            agents,
            pool_pressure,
            shared_orchestration,
            shared_remote_projects: Arc::new(
                StdMutex::new(router::RemoteProjectsShared::default()),
            ),
            desktop_codex,
            runtime_enabled,
            transport_generation,
            shutdown,
            rc_codex: Mutex::new(RcCodexBackend::new(&root)),
            outbound_tx,
            #[cfg(test)]
            test_outbound: Mutex::new(None),
            cursor: StdMutex::new(None),
            legacy_streams: Mutex::new(HashMap::new()),
            streams: Mutex::new(HashMap::new()),
            chunks: Mutex::new(ChunkStore::new()),
        }
    }

    async fn attach_upstream_sink(
        &self,
        sink: UpstreamSink,
        ws_cancel: CancellationToken,
        closed_tx: oneshot::Sender<()>,
    ) {
        let _ = self
            .outbound_tx
            .send(OutboundCmd::AttachSink {
                sink,
                ws_cancel,
                closed_tx,
            })
            .await;
    }

    fn send_ws_ping(&self) {
        let _ = self.outbound_tx.try_send(OutboundCmd::WsPing);
    }

    fn send_ws_pong(&self, data: Bytes) {
        let _ = self.outbound_tx.try_send(OutboundCmd::WsPong(data));
    }

    fn current_cursor(&self) -> Option<String> {
        self.cursor.lock().ok().and_then(|g| g.clone())
    }

    fn record_cursor(&self, cursor: Option<&str>) {
        if let Some(c) = cursor
            && !c.is_empty()
            && let Ok(mut guard) = self.cursor.lock()
        {
            *guard = Some(c.to_owned());
        }
    }

    async fn emit_server_message(&self, client_id: String, stream_id: String, message: Value) {
        #[cfg(test)]
        if let Some(tx) = self.test_outbound.lock().await.clone() {
            if let Ok(frames) = encode_server_message_envelopes(&client_id, &stream_id, 1, &message)
            {
                for f in frames {
                    let _ = tx.send(f).await;
                }
            }
            return;
        }
        let _ = self
            .outbound_tx
            .send(OutboundCmd::ServerMessage {
                client_id,
                stream_id,
                message,
            })
            .await;
    }

    async fn emit_pong(&self, client_id: String, stream_id: String, status: &'static str) {
        #[cfg(test)]
        if let Some(tx) = self.test_outbound.lock().await.clone() {
            let _ = tx
                .send(
                    json!({
                        "type": "pong",
                        "status": status,
                        "client_id": client_id,
                        "stream_id": stream_id,
                        "seq_id": 1,
                    })
                    .to_string(),
                )
                .await;
            return;
        }
        // Non-blocking try_send so the WS reader can never deadlock on its own
        // outbound queue.
        let _ = self.outbound_tx.try_send(OutboundCmd::Pong {
            client_id,
            stream_id,
            status,
        });
    }

    async fn resolve_stream_id(
        &self,
        client_id: &str,
        stream_id: Option<String>,
        kind: &str,
    ) -> Option<String> {
        if let Some(sid) = stream_id.filter(|s| !s.is_empty()) {
            return Some(sid);
        }
        let mut legacy = self.legacy_streams.lock().await;
        if let Some(existing) = legacy.get(client_id) {
            return Some(existing.clone());
        }
        if kind == "ping" {
            return Some(uuid::Uuid::now_v7().to_string());
        }
        let generated = uuid::Uuid::now_v7().to_string();
        legacy.insert(client_id.to_owned(), generated.clone());
        Some(generated)
    }

    async fn handle_client_envelope(self: &Arc<Self>, raw: &str) {
        let Ok(env) = serde_json::from_str::<ClientEnvelope>(raw) else {
            return;
        };
        self.record_cursor(env.cursor.as_deref());

        match env.kind.as_str() {
            "ack" => {
                if let (Some(stream_id), Some(seq_id)) = (env.stream_id, env.seq_id) {
                    let _ = self.outbound_tx.try_send(OutboundCmd::Ack {
                        client_id: env.client_id,
                        stream_id,
                        seq_id,
                        segment_id: env.segment_id,
                    });
                }
            }
            "ping" => {
                let Some(stream_id) = self
                    .resolve_stream_id(&env.client_id, env.stream_id, "ping")
                    .await
                else {
                    return;
                };
                let status = {
                    let mut streams = self.streams.lock().await;
                    if let Some(stream) =
                        streams.get_mut(&(env.client_id.clone(), stream_id.clone()))
                    {
                        if !stream.task.is_finished() {
                            stream.last_activity = Instant::now();
                            "active"
                        } else {
                            "unknown"
                        }
                    } else {
                        "unknown"
                    }
                };
                self.emit_pong(env.client_id, stream_id, status).await;
            }
            "client_closed" => {
                if let Some(stream_id) = self
                    .resolve_stream_id(&env.client_id, env.stream_id, "client_closed")
                    .await
                {
                    self.legacy_streams.lock().await.remove(&env.client_id);
                    self.close_stream(&env.client_id, &stream_id).await;
                }
            }
            "client_message" => {
                let Some(message) = env.message else {
                    return;
                };
                let Some(stream_id) = self
                    .resolve_stream_id(&env.client_id, env.stream_id, "client_message")
                    .await
                else {
                    return;
                };
                self.deliver_message(&env.client_id, &stream_id, env.seq_id, message)
                    .await;
            }
            "client_message_chunk" => {
                if raw.len() > MAX_WIRE_CHUNK_BYTES {
                    return;
                }
                let (
                    Some(seq_id),
                    Some(segment_id),
                    Some(segment_count),
                    Some(declared_size),
                    Some(chunk_b64),
                ) = (
                    env.seq_id,
                    env.segment_id,
                    env.segment_count,
                    env.message_size_bytes,
                    env.message_chunk_base64,
                )
                else {
                    return;
                };
                let Some(stream_id) = self
                    .resolve_stream_id(&env.client_id, env.stream_id, "client_message_chunk")
                    .await
                else {
                    return;
                };
                if segment_count == 0
                    || segment_count > MAX_CHUNK_SEGMENTS
                    || segment_id >= segment_count
                    || declared_size == 0
                    || declared_size > MAX_REASSEMBLED_BYTES
                {
                    return;
                }
                let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(chunk_b64)
                else {
                    return;
                };
                let assembled = {
                    let mut store = self.chunks.lock().await;
                    let key = (env.client_id.clone(), stream_id.clone(), seq_id);
                    if !store.assemblies.contains_key(&key) {
                        if store.assemblies.len() >= MAX_CONCURRENT_ASSEMBLIES {
                            return;
                        }
                        store.assemblies.insert(
                            key.clone(),
                            ChunkAssembly {
                                chunks: vec![None; segment_count],
                                received: 0,
                                total_bytes: 0,
                                declared_size,
                                created_at: Instant::now(),
                            },
                        );
                    }
                    let mismatch = {
                        let entry = store.assemblies.get(&key).unwrap();
                        entry.chunks.len() != segment_count || entry.declared_size != declared_size
                    };
                    if mismatch {
                        store.remove_key(&key);
                        return;
                    }
                    let already_present = store.assemblies[&key].chunks[segment_id].is_some();
                    if !already_present {
                        if store.total_bytes.saturating_add(decoded.len()) > MAX_TOTAL_CHUNK_BYTES
                            || store.assemblies[&key]
                                .total_bytes
                                .saturating_add(decoded.len())
                                > declared_size
                        {
                            store.remove_key(&key);
                            return;
                        }
                        let len = decoded.len();
                        store.total_bytes = store.total_bytes.saturating_add(len);
                        let entry = store.assemblies.get_mut(&key).unwrap();
                        entry.total_bytes = entry.total_bytes.saturating_add(len);
                        entry.chunks[segment_id] = Some(decoded);
                        entry.received += 1;
                    }
                    if store.assemblies[&key].received == segment_count {
                        let asm = store.remove_key(&key).unwrap();
                        if asm.total_bytes != asm.declared_size {
                            return;
                        }
                        let mut full = Vec::with_capacity(asm.total_bytes);
                        for part in asm.chunks.into_iter().flatten() {
                            full.extend_from_slice(&part);
                        }
                        Some(full)
                    } else {
                        None
                    }
                };
                if let Some(full) = assembled
                    && let Ok(message) = serde_json::from_slice::<Value>(&full)
                {
                    self.deliver_message(&env.client_id, &stream_id, Some(seq_id), message)
                        .await;
                }
            }
            _ => {}
        }
    }

    async fn deliver_message(
        self: &Arc<Self>,
        client_id: &str,
        stream_id: &str,
        seq_id: Option<u64>,
        message: Value,
    ) {
        let Ok(line) = serde_json::to_string(&message) else {
            return;
        };
        let is_initialize = message.get("method").and_then(Value::as_str) == Some("initialize");
        let key = (client_id.to_owned(), stream_id.to_owned());

        // Fast path: check existing stream for dedup or re-initialize replacement.
        let existing_action = {
            let mut streams = self.streams.lock().await;
            if let Some(stream) = streams.get_mut(&key) {
                if stream.task.is_finished() {
                    streams.remove(&key);
                    None
                } else if let Some(s) = seq_id
                    && stream.last_delivered_seq_id.is_some_and(|last| s <= last)
                {
                    // Duplicate replayed envelope after reconnect: drop cleanly.
                    return;
                } else if is_initialize {
                    // Fresh initialize on an existing stream replaces it.
                    let old = streams.remove(&key).unwrap();
                    Some(Err(old))
                } else {
                    stream.last_activity = Instant::now();
                    Some(Ok(stream.input_tx.clone()))
                }
            } else {
                None
            }
        };

        let input_tx = match existing_action {
            Some(Ok(tx)) => tx,
            Some(Err(old_stream)) => {
                self.graceful_stop_stream(client_id, stream_id, old_stream)
                    .await;
                match self.spawn_stream(client_id, stream_id).await {
                    Ok(tx) => tx,
                    Err(error) => {
                        eprintln!("Comradex Remote Control stream replace failed: {error:#}");
                        return;
                    }
                }
            }
            None => {
                // Mirror native v3: only create a new router stream on `initialize`.
                if !is_initialize {
                    return;
                }
                match self.spawn_stream(client_id, stream_id).await {
                    Ok(tx) => tx,
                    Err(error) => {
                        eprintln!("Comradex Remote Control stream start failed: {error:#}");
                        return;
                    }
                }
            }
        };

        // Non-blocking enqueue so a stalled stream never blocks the WS reader.
        match input_tx.try_send(line) {
            Ok(()) => {
                if let Some(s) = seq_id {
                    let mut streams = self.streams.lock().await;
                    if let Some(stream) = streams.get_mut(&key) {
                        stream.last_delivered_seq_id =
                            Some(stream.last_delivered_seq_id.map_or(s, |prev| prev.max(s)));
                    }
                }
            }
            Err(_) => {
                // Stream overloaded or closed; evict so client re-initializes cleanly.
                self.close_stream(client_id, stream_id).await;
            }
        }
    }

    async fn resolve_codex_socket(&self) -> Result<PathBuf> {
        // Prefer Desktop's live shared `codex app-server --listen unix://...`
        // so Desktop and iOS share one ThreadManager and live GPT turns.
        let desktop_sock = self
            .desktop_codex
            .lock()
            .ok()
            .and_then(|g| g.as_ref().map(|(_, p)| p.clone()));
        if let Some(sock) = desktop_sock
            && UnixStream::connect(&sock).await.is_ok()
        {
            return Ok(sock);
        }
        self.rc_codex
            .lock()
            .await
            .ensure_running(
                &self.codex,
                &self.codex_home,
                &self.cwd,
                self.path.as_deref(),
            )
            .await
    }

    async fn spawn_stream(
        self: &Arc<Self>,
        client_id: &str,
        stream_id: &str,
    ) -> Result<mpsc::Sender<String>> {
        if !self.runtime_enabled.load(Ordering::SeqCst) {
            bail!("Remote Control is disabled");
        }
        let generation = self.transport_generation.load(Ordering::SeqCst);
        let rc_socket = self.resolve_codex_socket().await?;

        // Re-check generation after async backend resolution so disable is a
        // hard fence.
        if !self.runtime_enabled.load(Ordering::SeqCst)
            || self.transport_generation.load(Ordering::SeqCst) != generation
        {
            bail!("Remote Control generation changed during stream startup");
        }

        let key = (client_id.to_owned(), stream_id.to_owned());
        let evicted = {
            let mut streams = self.streams.lock().await;
            if streams.len() >= MAX_REMOTE_STREAMS
                && let Some(oldest_key) = streams
                    .iter()
                    .min_by_key(|(_, s)| s.last_activity)
                    .map(|(k, _)| k.clone())
            {
                streams
                    .remove(&oldest_key)
                    .map(|s| (oldest_key.0, oldest_key.1, s))
            } else {
                None
            }
        };
        if let Some((ec, es, stream)) = evicted {
            self.graceful_stop_stream(&ec, &es, stream).await;
        }

        let (input_tx, mut input_rx) = mpsc::channel::<String>(256);
        let (bridge_to_router, router_input) = tokio::io::duplex(256 * 1024);
        let (router_output, bridge_from_router) = tokio::io::duplex(256 * 1024);

        let stream_shutdown = self.shutdown.child_token();

        let writer_shutdown = stream_shutdown.child_token();
        tokio::spawn(async move {
            let mut sink = bridge_to_router;
            while let Some(line) = tokio::select! {
                _ = writer_shutdown.cancelled() => None,
                line = input_rx.recv() => line,
            } {
                if sink.write_all(line.as_bytes()).await.is_err()
                    || sink.write_all(b"\n").await.is_err()
                    || sink.flush().await.is_err()
                {
                    break;
                }
            }
        });

        let manager = Arc::clone(self);
        let out_client_id = client_id.to_owned();
        let out_stream_id = stream_id.to_owned();
        let reader_shutdown = stream_shutdown.child_token();
        tokio::spawn(async move {
            let mut lines = BufReader::new(bridge_from_router).lines();
            loop {
                let line = tokio::select! {
                    _ = reader_shutdown.cancelled() => break,
                    res = lines.next_line() => match res {
                        Ok(Some(line)) => line,
                        _ => break,
                    }
                };
                let Ok(message) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                manager
                    .emit_server_message(out_client_id.clone(), out_stream_id.clone(), message)
                    .await;
            }
        });

        let codex = self.codex.clone();
        let facade = self.facade.clone();
        let cwd = self.cwd.clone();
        let path = self.path.clone();
        let agents = self.agents.clone();
        let pool_pressure = self.pool_pressure.clone();
        let shared_orchestration = self.shared_orchestration.clone();
        let shared_remote_projects = Arc::clone(&self.shared_remote_projects);
        let router_shutdown = stream_shutdown.child_token();
        let cleanup_manager = Arc::clone(self);
        let cleanup_key = key.clone();

        let task = tokio::spawn(async move {
            let result = router::run_connection(
                Connection {
                    codex: &codex,
                    args: &[],
                    claude_socket: Some(facade),
                    codex_connection: None,
                    codex_ws_socket: Some(rc_socket),
                    launcher: None,
                    launcher_disable_remote_control: false,
                    launcher_codex_socket: None,
                    shutdown: router_shutdown,
                    launcher_pid: None,
                    native_environment: Some(NativeEnvironment {
                        cwd: &cwd,
                        path: path.as_deref(),
                        codex_home: None,
                    }),
                    hosted_agents: Some(&agents),
                    pool_pressure,
                    shared_orchestration: Some(shared_orchestration),
                    shared_remote_projects: Some(shared_remote_projects),
                    remote_control: None,
                    is_remote_client: true,
                    external_calls: None,
                },
                router_input,
                router_output,
            )
            .await;
            if let Err(error) = result {
                eprintln!("Comradex Remote Control router session closed: {error:#}");
            }
            cleanup_manager.streams.lock().await.remove(&cleanup_key);
        });

        let mut streams = self.streams.lock().await;
        if !self.runtime_enabled.load(Ordering::SeqCst)
            || self.transport_generation.load(Ordering::SeqCst) != generation
        {
            stream_shutdown.cancel();
            task.abort();
            bail!("Remote Control disabled before stream admission");
        }
        streams.insert(
            key,
            ActiveStream {
                input_tx: input_tx.clone(),
                last_delivered_seq_id: None,
                last_activity: Instant::now(),
                shutdown: stream_shutdown,
                task,
            },
        );
        Ok(input_tx)
    }

    async fn graceful_stop_stream(
        &self,
        client_id: &str,
        stream_id: &str,
        mut stream: ActiveStream,
    ) {
        self.chunks.lock().await.clear_stream(client_id, stream_id);
        let _ = self.outbound_tx.try_send(OutboundCmd::StreamClosed {
            client_id: client_id.to_owned(),
            stream_id: stream_id.to_owned(),
        });
        stream.shutdown.cancel();
        if tokio::time::timeout(STREAM_GRACEFUL_SHUTDOWN, &mut stream.task)
            .await
            .is_err()
        {
            stream.task.abort();
        }
    }

    async fn close_stream(&self, client_id: &str, stream_id: &str) {
        let key = (client_id.to_owned(), stream_id.to_owned());
        if let Some(stream) = self.streams.lock().await.remove(&key) {
            self.graceful_stop_stream(client_id, stream_id, stream)
                .await;
        } else {
            self.chunks.lock().await.clear_stream(client_id, stream_id);
        }
    }

    async fn evict_idle(&self) {
        let now = Instant::now();
        let expired: Vec<_> = {
            let mut streams = self.streams.lock().await;
            let keys: Vec<_> = streams
                .iter()
                .filter(|(_, s)| {
                    s.task.is_finished()
                        || now.duration_since(s.last_activity) > STREAM_IDLE_TIMEOUT
                })
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter()
                .filter_map(|k| streams.remove(&k).map(|s| (k.0, k.1, s)))
                .collect()
        };
        for (cid, sid, stream) in expired {
            self.graceful_stop_stream(&cid, &sid, stream).await;
        }
        self.chunks.lock().await.evict_stale(now);
    }

    async fn close_all_streams(&self) {
        let drained: Vec<_> = {
            let mut streams = self.streams.lock().await;
            streams.drain().collect()
        };
        self.chunks.lock().await.clear_all();
        self.legacy_streams.lock().await.clear();
        self.shared_remote_projects
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear_session_roots();
        let _ = self.outbound_tx.send(OutboundCmd::ClearAll).await;
        for ((cid, sid), stream) in drained {
            self.graceful_stop_stream(&cid, &sid, stream).await;
        }
        self.rc_codex.lock().await.stop().await;
    }

    async fn shutdown(&self) {
        self.close_all_streams().await;
    }
}

fn http_to_ws_base(http_url: &str) -> Result<String> {
    if let Some(rest) = http_url.strip_prefix("https://") {
        Ok(format!("wss://{rest}"))
    } else if let Some(rest) = http_url.strip_prefix("http://") {
        Ok(format!("ws://{rest}"))
    } else {
        bail!("unsupported Remote Control upstream base URL: {http_url}")
    }
}

pub(crate) fn build_public_tls_config() -> Result<rustls::ClientConfig> {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .context("select TLS protocol versions")?;
    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    Ok(builder.with_root_certificates(roots).with_no_client_auth())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_http_client() -> reqwest::Client {
        reqwest::Client::builder()
            .use_preconfigured_tls(build_public_tls_config().unwrap())
            .build()
            .unwrap()
    }

    fn test_sessions(dir: &Path, shutdown: &CancellationToken) -> Arc<RemoteSessionManager> {
        Arc::new(RemoteSessionManager::new(
            dir.to_owned(),
            PathBuf::from("/missing/codex"),
            dir.to_owned(),
            dir.join("sockets/app-server-control.sock"),
            dir.to_owned(),
            None,
            Arc::from(Vec::new()),
            None,
            SharedOrchestration::new(),
            Arc::new(StdMutex::new(None)),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicU64::new(1)),
            shutdown.child_token(),
        ))
    }

    #[test]
    fn small_server_message_is_unchunked() {
        let frames = encode_server_message_envelopes(
            "cli_1",
            "stream_1",
            7,
            &json!({"id": 1, "result": {"ok": true}}),
        )
        .unwrap();
        assert_eq!(frames.len(), 1);
        let parsed: Value = serde_json::from_str(&frames[0]).unwrap();
        assert_eq!(parsed["type"], "server_message");
        assert_eq!(parsed["client_id"], "cli_1");
        assert_eq!(parsed["stream_id"], "stream_1");
        assert_eq!(parsed["seq_id"], 7);
        assert_eq!(parsed["message"]["result"]["ok"], true);
    }

    #[test]
    fn large_server_message_chunks_and_reassembles_identically() {
        let big = "x".repeat(220 * 1024);
        let message = json!({"id": 9, "result": {"blob": big}});
        let frames = encode_server_message_envelopes("cli_2", "stream_2", 3, &message).unwrap();
        assert!(frames.len() >= 3);

        let mut raw = Vec::new();
        for (index, frame) in frames.iter().enumerate() {
            let parsed: Value = serde_json::from_str(frame).unwrap();
            assert_eq!(parsed["type"], "server_message_chunk");
            assert_eq!(parsed["segment_id"], index);
            assert_eq!(parsed["segment_count"], frames.len());
            assert_eq!(parsed["seq_id"], 3);
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(parsed["message_chunk_base64"].as_str().unwrap())
                .unwrap();
            raw.extend_from_slice(&bytes);
        }
        let roundtrip: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(roundtrip, message);
    }

    #[test]
    fn replay_buffer_supports_cumulative_partial_chunk_acks() {
        let mut buf = OutboundReplayBuffer::default();
        buf.push(BufferedFrame {
            client_id: "c1".into(),
            stream_id: "s1".into(),
            seq_id: 1,
            segment_id: None,
            payload: "a".into(),
        });
        buf.push(BufferedFrame {
            client_id: "c1".into(),
            stream_id: "s1".into(),
            seq_id: 2,
            segment_id: Some(0),
            payload: "b0".into(),
        });
        buf.push(BufferedFrame {
            client_id: "c1".into(),
            stream_id: "s1".into(),
            seq_id: 2,
            segment_id: Some(1),
            payload: "b1".into(),
        });
        buf.ack("c1", "s1", 2, Some(0));
        let remaining: Vec<_> = buf.frames.iter().map(|f| f.payload.as_str()).collect();
        assert_eq!(remaining, vec!["b1"]);
        buf.ack("c1", "s1", 2, None);
        assert!(buf.frames.is_empty());
        assert_eq!(buf.total_bytes, 0);
    }

    #[test]
    fn persisted_state_uses_seed_until_saved_and_fails_closed_on_corrupt_file() {
        let dir = tempfile::tempdir().unwrap();
        let seed = RemoteControlSeed {
            enabled: true,
            account_id: Some("acc_1".into()),
            server_id: Some("srv_seed".into()),
            environment_id: Some("env_seed".into()),
            server_name: Some("Mac-Studio.lan".into()),
        };
        let loaded = PersistedState::load_or_seed(dir.path(), &seed).unwrap();
        assert!(loaded.enabled);
        assert_eq!(loaded.server_id.as_deref(), Some("srv_seed"));

        let mut updated = loaded.clone();
        updated.enabled = false;
        updated.save(dir.path()).unwrap();

        let reloaded = PersistedState::load_or_seed(dir.path(), &seed).unwrap();
        assert!(!reloaded.enabled);
        assert_eq!(reloaded.server_id.as_deref(), Some("srv_seed"));

        fs::write(PersistedState::path(dir.path()), b"{not json").unwrap();
        assert!(PersistedState::load_or_seed(dir.path(), &seed).is_err());
    }

    #[tokio::test]
    async fn bridge_requires_secret_prefix_and_preserves_transient_refresh_errors() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let seen_paths = Arc::new(StdMutex::new(Vec::<String>::new()));
        let seen_clone = seen_paths.clone();

        let upstream_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = upstream.accept().await else {
                    break;
                };
                let seen = seen_clone.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |mut req: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            let path = req.uri().path().to_owned();
                            let _ = req.body_mut().collect().await;
                            seen.lock().unwrap().push(path.clone());
                            if path == REMOTE_CONTROL_REFRESH_PATH {
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::TOO_MANY_REQUESTS)
                                        .header(RETRY_AFTER, "17")
                                        .body(Full::new(Bytes::from_static(b"slow down")))
                                        .unwrap(),
                                );
                            }
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from_static(b"{}")))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(io, service).await;
                });
            }
        });

        let bridge = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bridge_addr = bridge.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let tls = build_public_tls_config().unwrap();
        let state = Arc::new(StdMutex::new(PersistedState {
            enabled: true,
            account_id: Some("acc_1".into()),
            installation_id: Some("inst_1".into()),
            server_id: Some("srv_existing".into()),
            environment_id: None,
            server_name: Some("Mac-Studio.lan".into()),
        }));
        let ctx = Arc::new(BridgeContext {
            root: dir.path().to_owned(),
            secret_prefix: "/topsecret".into(),
            upstream_http: format!("http://{upstream_addr}"),
            upstream_ws: format!("ws://{upstream_addr}"),
            http_client: test_http_client(),
            tls_connector: TlsConnector::from(Arc::new(tls)),
            state: state.clone(),
            runtime_enabled: Arc::new(AtomicBool::new(true)),
            transport_generation: Arc::new(AtomicU64::new(1)),
            active_ws_cancel: Mutex::new(None),
            sessions: test_sessions(dir.path(), &shutdown),
            shutdown: shutdown.child_token(),
        });
        let bridge_task = tokio::spawn(serve_bridge(bridge, ctx));

        let client = test_http_client();
        // Without secret prefix -> 404
        let unauth = client
            .post(format!("http://{bridge_addr}{REMOTE_CONTROL_ENROLL_PATH}"))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::NOT_FOUND);

        // With secret prefix + transient 429 on /refresh -> MUST NOT fall back to /enroll
        let resp = client
            .post(format!(
                "http://{bridge_addr}/topsecret{REMOTE_CONTROL_ENROLL_PATH}"
            ))
            .header("chatgpt-account-id", "acc_1")
            .json(&json!({
                "name": "Fatboy.local",
                "os": "macos",
                "arch": "aarch64",
                "app_server_version": "0.179.0",
                "installation_id": "inst_1"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(resp.headers().get(RETRY_AFTER).unwrap(), "17");
        assert_eq!(
            *seen_paths.lock().unwrap(),
            vec![REMOTE_CONTROL_REFRESH_PATH.to_owned()]
        );

        shutdown.cancel();
        bridge_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn enroll_falls_back_only_on_404_refresh() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let seen_paths = Arc::new(StdMutex::new(Vec::<String>::new()));
        let seen_clone = seen_paths.clone();

        let upstream_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = upstream.accept().await else {
                    break;
                };
                let seen = seen_clone.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |mut req: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            let path = req.uri().path().to_owned();
                            let _ = req.body_mut().collect().await;
                            seen.lock().unwrap().push(path.clone());
                            if path == REMOTE_CONTROL_REFRESH_PATH {
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::NOT_FOUND)
                                        .body(Full::new(Bytes::from_static(b"gone")))
                                        .unwrap(),
                                );
                            }
                            if path == REMOTE_CONTROL_ENROLL_PATH {
                                let resp = json!({
                                    "server_id": "srv_brand_new",
                                    "environment_id": "env_brand_new",
                                    "remote_control_token": "tok_new",
                                    "expires_at": "2027-01-01T00:00:00Z"
                                });
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(resp.to_string())))
                                        .unwrap(),
                                );
                            }
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(io, service).await;
                });
            }
        });

        let bridge = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bridge_addr = bridge.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let tls = build_public_tls_config().unwrap();
        let state = Arc::new(StdMutex::new(PersistedState {
            enabled: true,
            account_id: Some("acc_1".into()),
            installation_id: None,
            server_id: Some("srv_stale".into()),
            environment_id: None,
            server_name: None,
        }));
        let ctx = Arc::new(BridgeContext {
            root: dir.path().to_owned(),
            secret_prefix: "/sec1".into(),
            upstream_http: format!("http://{upstream_addr}"),
            upstream_ws: format!("ws://{upstream_addr}"),
            http_client: test_http_client(),
            tls_connector: TlsConnector::from(Arc::new(tls)),
            state: state.clone(),
            runtime_enabled: Arc::new(AtomicBool::new(true)),
            transport_generation: Arc::new(AtomicU64::new(1)),
            active_ws_cancel: Mutex::new(None),
            sessions: test_sessions(dir.path(), &shutdown),
            shutdown: shutdown.child_token(),
        });
        let bridge_task = tokio::spawn(serve_bridge(bridge, ctx));

        let client = test_http_client();
        let reply: Value = client
            .post(format!(
                "http://{bridge_addr}/sec1{REMOTE_CONTROL_ENROLL_PATH}"
            ))
            .header("chatgpt-account-id", "acc_1")
            .json(&json!({
                "name": "Fatboy.local",
                "os": "macos",
                "arch": "aarch64",
                "app_server_version": "0.179.0",
                "installation_id": "inst_2"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();

        assert_eq!(reply["server_id"], "srv_brand_new");
        assert_eq!(
            *seen_paths.lock().unwrap(),
            vec![
                REMOTE_CONTROL_REFRESH_PATH.to_owned(),
                REMOTE_CONTROL_ENROLL_PATH.to_owned(),
            ]
        );
        assert_eq!(
            state.lock().unwrap().server_id.as_deref(),
            Some("srv_brand_new")
        );
        assert_eq!(
            state.lock().unwrap().installation_id.as_deref(),
            Some("inst_2")
        );

        shutdown.cancel();
        bridge_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn ws_upgrade_forwards_upstream_401_before_returning_101() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            let (stream, _) = upstream.accept().await.unwrap();
            let io = TokioIo::new(stream);
            let service = service_fn(|_req: Request<Incoming>| async move {
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(StatusCode::UNAUTHORIZED)
                        .header(CONTENT_TYPE, "text/plain")
                        .body(Full::new(Bytes::from_static(b"expired token")))
                        .unwrap(),
                )
            });
            let _ = http1::Builder::new().serve_connection(io, service).await;
        });

        let bridge = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bridge_addr = bridge.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let tls = build_public_tls_config().unwrap();
        let ctx = Arc::new(BridgeContext {
            root: dir.path().to_owned(),
            secret_prefix: "/secws".into(),
            upstream_http: format!("http://{upstream_addr}"),
            upstream_ws: format!("ws://{upstream_addr}"),
            http_client: test_http_client(),
            tls_connector: TlsConnector::from(Arc::new(tls)),
            state: Arc::new(StdMutex::new(PersistedState::default())),
            runtime_enabled: Arc::new(AtomicBool::new(true)),
            transport_generation: Arc::new(AtomicU64::new(1)),
            active_ws_cancel: Mutex::new(None),
            sessions: test_sessions(dir.path(), &shutdown),
            shutdown: shutdown.child_token(),
        });
        let bridge_task = tokio::spawn(serve_bridge(bridge, ctx));

        let url = format!("ws://{bridge_addr}/secws{REMOTE_CONTROL_WS_PATH}");
        let err = tokio_tungstenite::connect_async(&url).await.unwrap_err();
        match err {
            WsError::Http(resp) => {
                assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
                assert_eq!(resp.body().as_deref(), Some(b"expired token".as_slice()));
            }
            other => panic!("expected HTTP 401 from bridge, got {other:?}"),
        }

        shutdown.cancel();
        bridge_task.abort();
        upstream_task.abort();
    }

    #[tokio::test]
    async fn remote_session_merges_models_deduplicates_seq_and_tracks_ping_lifecycle() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let sockets = dir.path().join("sockets");
        fs::create_dir_all(&sockets).unwrap();
        let rc_codex_sock = sockets.join("desktop-codex.sock");
        let facade_sock = sockets.join("app-server-control.sock");

        let model_list_hits = Arc::new(AtomicU64::new(0));
        let hits_clone = model_list_hits.clone();

        let codex_listener = tokio::net::UnixListener::bind(&rc_codex_sock).unwrap();
        let codex_task = tokio::spawn(async move {
            let (stream, _) = codex_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(text))) = ws.next().await {
                let req: Value = serde_json::from_str(&text).unwrap();
                let method = req["method"].as_str().unwrap_or("");
                if let Some(id) = req.get("id") {
                    let result = match method {
                        "initialize" => json!({"userAgent": "fake-codex/0.179"}),
                        "model/list" => {
                            hits_clone.fetch_add(1, Ordering::SeqCst);
                            json!({
                                "data": [{"id": "gpt-fake", "model": "gpt-fake", "displayName": "GPT Fake", "isDefault": true}],
                                "nextCursor": null
                            })
                        }
                        "mcpServerStatus/list" => json!({"data": [], "nextCursor": null}),
                        _ => json!({}),
                    };
                    let _ = ws
                        .send(Message::Text(
                            json!({"id": id, "result": result}).to_string().into(),
                        ))
                        .await;
                }
            }
        });

        let facade_listener = tokio::net::UnixListener::bind(&facade_sock).unwrap();
        let facade_task = tokio::spawn(async move {
            let (stream, _) = facade_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(text))) = ws.next().await {
                let req: Value = serde_json::from_str(&text).unwrap();
                let method = req["method"].as_str().unwrap_or("");
                if let Some(id) = req.get("id") {
                    let result = match method {
                        "initialize" => json!({"userAgent": "fake-claude/1.0"}),
                        "model/list" => json!({
                            "data": [{"id": "claude-fake", "model": "claude-fake", "displayName": "Claude Fake", "isDefault": false}],
                            "nextCursor": null
                        }),
                        _ => json!({}),
                    };
                    let _ = ws
                        .send(Message::Text(
                            json!({"id": id, "result": result}).to_string().into(),
                        ))
                        .await;
                }
            }
        });

        let shutdown = CancellationToken::new();
        let sessions = test_sessions(dir.path(), &shutdown);
        sessions.rc_codex.lock().await.external_socket = Some(rc_codex_sock);

        let (tx, mut rx) = mpsc::channel(32);
        *sessions.test_outbound.lock().await = Some(tx);

        // Non-initialize message before stream exists is ignored.
        sessions
            .handle_client_envelope(
                &json!({
                    "type": "client_message",
                    "client_id": "cli_ios",
                    "stream_id": "s1",
                    "seq_id": 1,
                    "message": {"id": "stale", "method": "model/list", "params": {}}
                })
                .to_string(),
            )
            .await;
        assert!(rx.try_recv().is_err());

        sessions
            .handle_client_envelope(
                &json!({
                    "type": "client_message",
                    "client_id": "cli_ios",
                    "stream_id": "s1",
                    "seq_id": 1,
                    "cursor": "cur_1",
                    "message": {
                        "id": "init-1",
                        "method": "initialize",
                        "params": {"clientInfo": {"name": "codex_chatgpt_ios_remote", "version": "1"}}
                    }
                })
                .to_string(),
            )
            .await;
        assert_eq!(sessions.current_cursor().as_deref(), Some("cur_1"));

        let init_env: Value = serde_json::from_str(
            &tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(init_env["message"]["id"], "init-1");

        sessions
            .handle_client_envelope(
                &json!({
                    "type": "client_message",
                    "client_id": "cli_ios",
                    "stream_id": "s1",
                    "seq_id": 2,
                    "message": {"method": "initialized", "params": {}}
                })
                .to_string(),
            )
            .await;

        // Send chunked model/list with seq_id=3
        let model_req = serde_json::to_vec(&json!({
            "id": "models-1",
            "method": "model/list",
            "params": {}
        }))
        .unwrap();
        let mid = model_req.len() / 2;
        for (segment_id, slice) in [&model_req[..mid], &model_req[mid..]].iter().enumerate() {
            sessions
                .handle_client_envelope(
                    &json!({
                        "type": "client_message_chunk",
                        "client_id": "cli_ios",
                        "stream_id": "s1",
                        "seq_id": 3,
                        "segment_id": segment_id,
                        "segment_count": 2,
                        "message_size_bytes": model_req.len(),
                        "message_chunk_base64": base64::engine::general_purpose::STANDARD.encode(slice)
                    })
                    .to_string(),
                )
                .await;
        }

        let model_env: Value = loop {
            let env: Value = serde_json::from_str(
                &tokio::time::timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            if env["message"]["id"] == "models-1" {
                break env;
            }
        };
        let ids: Vec<&str> = model_env["message"]["result"]["data"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|m| m["id"].as_str())
            .collect();
        assert!(ids.contains(&"gpt-fake"));
        assert!(ids.contains(&"claude-fake"));
        assert_eq!(model_list_hits.load(Ordering::SeqCst), 1);

        // Replay seq_id=3 -> deduplicated!
        sessions
            .handle_client_envelope(
                &json!({
                    "type": "client_message",
                    "client_id": "cli_ios",
                    "stream_id": "s1",
                    "seq_id": 3,
                    "message": {"id": "models-dup", "method": "model/list", "params": {}}
                })
                .to_string(),
            )
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(model_list_hits.load(Ordering::SeqCst), 1);

        // Ping while active -> active; client_closed -> unknown.
        sessions
            .handle_client_envelope(
                &json!({"type": "ping", "client_id": "cli_ios", "stream_id": "s1"}).to_string(),
            )
            .await;
        let pong_active: Value = loop {
            let env: Value = serde_json::from_str(
                &tokio::time::timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            if env["type"] == "pong" {
                break env;
            }
        };
        assert_eq!(pong_active["status"], "active");

        sessions
            .handle_client_envelope(
                &json!({"type": "client_closed", "client_id": "cli_ios", "stream_id": "s1"})
                    .to_string(),
            )
            .await;
        sessions
            .handle_client_envelope(
                &json!({"type": "ping", "client_id": "cli_ios", "stream_id": "s1"}).to_string(),
            )
            .await;
        let pong_closed: Value = loop {
            let env: Value = serde_json::from_str(
                &tokio::time::timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            if env["type"] == "pong" {
                break env;
            }
        };
        assert_eq!(pong_closed["status"], "unknown");

        shutdown.cancel();
        sessions.shutdown().await;
        codex_task.abort();
        facade_task.abort();
    }
}
