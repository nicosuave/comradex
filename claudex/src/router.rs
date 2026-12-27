//! Local desktop router: one Codex app-server connection backed by both the
//! genuine Codex app-server, the Claude facade, and an optional local ACP facade.
//!
//! The desktop spawns this process in place of `codex app-server` (through
//! `CODEX_CLI_PATH`). Every request goes to genuine Codex unless it concerns a
//! Claude model or a Claude-owned thread; thread lists and the model picker
//! merge both backends. The hosted router and facade run inside the Comradex
//! daemon. On macOS the launcher execs genuine Codex in the desktop's direct
//! child, preserving native browser trust ancestry.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    process::Stdio,
};

use anyhow::{Context, Result};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::mpsc,
};
use tokio_tungstenite::tungstenite::{Message, protocol::WebSocketConfig};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use crate::{
    local_acp::{HostedAcp, LocalAcp},
    protocol::{ADOPT_THREAD_METHOD, SECTION_CHANGED_METHOD},
};

const MAX_FRAME: usize = 32 * 1024 * 1024;
/// Prefix for request ids the router itself sends to a backend.
const INTERNAL_ID: &str = "claudex-router-";
/// Prefix for facade server-request ids as presented to the desktop.
const CLAUDE_REQUEST_ID: &str = "claudex:";
const ACP_REQUEST_ID: &str = "claudex-acp:";
const CURSOR_PREFIX: &str = "claudex-router:";
/// Claude's catalog alias for "whatever Claude Code defaults to"; it would only
/// duplicate a concrete model in the shared picker.
const CLAUDE_DEFAULT_ALIAS: &str = "default";
const CLAUDE_PROVIDER: &str = "anthropic";
/// Fields the facade's thread/list accepts; the desktop sends newer ones too.
const CLAUDE_LIST_FILTERS: &[&str] = &[
    "archived",
    "cwd",
    "projectId",
    "searchTerm",
    "sourceKinds",
    "sortKey",
    "sortDirection",
    "parentThreadId",
    "ancestorThreadId",
    "attachedToThreadId",
    "includeAttachedThreads",
    "includedThreadIds",
    "excludedThreadIds",
    "originators",
];

/// Codex app (connector) methods. A chat's `threadId` only selects Codex's
/// per-thread app configuration; apps do not depend on the chat's model.
const APP_METHODS: &[&str] = &["app/list", "app/installed", "app/read"];

/// Facade methods whose `input` carries the user's message content.
const INPUT_METHODS: &[&str] = &[
    "turn/start",
    "turn/steer",
    "thread/queue/add",
    "thread/queue/update",
];
/// Encoded image bytes one forwarded request may carry, leaving room for the
/// rest of the message within the facade's frame limit.
const MAX_INLINED_IMAGES: usize = MAX_FRAME - 1024 * 1024;

static LOG: std::sync::OnceLock<std::sync::Mutex<std::fs::File>> = std::sync::OnceLock::new();

/// Diagnostics go to stderr (the desktop's app-server log) and, when
/// configured, to the router's own log file.
macro_rules! note {
    ($($arg:tt)*) => {{
        let line = format!("claudex router: {}", format_args!($($arg)*));
        eprintln!("{line}");
        if let Some(file) = LOG.get()
            && let Ok(mut file) = file.lock()
        {
            use std::io::Write;
            let _ = writeln!(file, "{} {line}", crate::protocol::now_ms());
        }
    }};
}

#[path = "router_delegation.rs"]
mod agents;
pub(crate) use agents::ExternalCall;
#[path = "router_cloud.rs"]
mod cloud;
pub use cloud::CloudCommand;
#[path = "router_cua.rs"]
mod cua;
#[path = "router_local_provider.rs"]
mod local_provider;
#[path = "router_remote_projects.rs"]
mod remote_projects;
pub(crate) use remote_projects::SharedCache as RemoteProjectsShared;
#[path = "router_search.rs"]
mod search;

/// Whether `args` (everything after the codex executable) is the desktop's
/// stdio app-server launch. Anything else runs genuine Codex unchanged.
pub fn is_app_server_launch(args: &[String]) -> bool {
    if is_desktop_proxy(args) {
        return true;
    }
    let Some(position) = args.iter().position(|arg| arg == "app-server") else {
        return false;
    };
    config_flags_only(&args[..position], false) && config_flags_only(&args[position + 1..], true)
}

/// Desktop SSH carries a WebSocket over the proxy's stdin/stdout, rather than
/// the JSON lines used by a local desktop launch.
pub(crate) fn is_desktop_proxy(args: &[String]) -> bool {
    args == ["app-server", "proxy"]
}

/// Keep the desktop's direct child as genuine Codex, with the router alongside
/// it on private stdio. The browser-access service checks signed process
/// ancestry; inserting our router above Codex breaks that check.
///
/// Returns only in the router child (or for an SSH launch). The original process
/// replaces itself with Codex, retaining its PID, parent, signals and exit status.
/// Neither executable nor the desktop's authorization policy is modified.
///
/// # Safety
/// Call before starting any threads, including the Tokio runtime. The forked
/// child continues running Rust rather than immediately calling exec.
#[cfg(target_os = "macos")]
pub unsafe fn prepare_local_launch(
    codex: &Path,
    args: &[String],
) -> Result<Option<std::os::unix::net::UnixStream>> {
    use std::os::{
        fd::OwnedFd,
        unix::{net::UnixStream, process::CommandExt},
    };

    if is_desktop_proxy(args) || !is_app_server_launch(args) {
        return Ok(None);
    }
    let (router, backend) = UnixStream::pair().context("Cannot create router transport")?;
    let backend_input = backend.try_clone()?;
    // SAFETY: the caller guarantees there are no other threads or locked state.
    let child = unsafe { libc::fork() };
    if child < 0 {
        return Err(std::io::Error::last_os_error()).context("Cannot start router process");
    }
    if child == 0 {
        drop(backend_input);
        drop(backend);
        return Ok(Some(router));
    }
    drop(router);
    let launch = crate::router_host::launch_config(&backend)?;
    let mut command = std::process::Command::new(codex);
    command.args(launch.overrides).args(args);
    if launch.disable_remote_control {
        command.env(
            crate::remote_control::CODEX_REMOTE_CONTROL_DISABLED_ENV,
            "1",
        );
    }
    let error = command
        .stdin(Stdio::from(OwnedFd::from(backend_input)))
        .stdout(Stdio::from(OwnedFd::from(backend)))
        .exec();
    // An exec failure must not leave a router holding the desktop's pipes open.
    // SAFETY: child is the exact live process just forked above, not a reused PID.
    unsafe {
        libc::kill(child, libc::SIGKILL);
        while libc::waitpid(child, std::ptr::null_mut(), 0) < 0
            && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
        {}
    }
    Err(error).with_context(|| format!("Cannot run {}", codex.display()))
}

fn config_flags_only(args: &[String], app_server: bool) -> bool {
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-c" | "--config" | "--enable" | "--disable" => {
                if args.next().is_none() {
                    return false;
                }
            }
            "--analytics-default-enabled" if app_server => {}
            "--plugin-mcp-launch-cwd" | "--mcp-launch-cwd" if app_server => {
                // Desktop supplies the plugin or server, its entry point, and the launch cwd.
                for _ in 0..3 {
                    if args.next().is_none_or(|value| value.starts_with('-')) {
                        return false;
                    }
                }
            }
            flag if flag.starts_with("--config=")
                || flag.starts_with("--enable=")
                || flag.starts_with("--disable=") => {}
            _ => return false,
        }
    }
    true
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
enum Side {
    Codex,
    Claude,
    Acp(usize),
}

impl Side {
    fn is_acp(self) -> bool {
        matches!(self, Self::Acp(_))
    }

    fn name(self) -> &'static str {
        match self {
            Self::Codex => "Codex",
            Self::Claude => "Claude",
            Self::Acp(_) => "local ACP",
        }
    }

    fn service(self) -> &'static str {
        match self {
            Self::Codex => "The Codex service",
            Self::Claude => "The Claude service",
            Self::Acp(_) => "The local ACP service",
        }
    }

    fn request_prefix(self) -> Option<String> {
        match self {
            Self::Codex => None,
            Self::Claude => Some(CLAUDE_REQUEST_ID.into()),
            Self::Acp(0) => Some(ACP_REQUEST_ID.into()),
            Self::Acp(index) => Some(format!("{ACP_REQUEST_ID}{index}:")),
        }
    }

    fn pacing_harness(self) -> crate::orchestrator::PacingHarness {
        match self {
            Self::Codex => crate::orchestrator::PacingHarness::Codex,
            Self::Claude => crate::orchestrator::PacingHarness::Claude,
            Self::Acp(_) => crate::orchestrator::PacingHarness::Acp,
        }
    }
}

enum Input {
    Client(Value),
    ClientClosed,
    CloudCatalog(Vec<cloud::Entry>),
    CloudAgent(Box<agents::CloudEvent>),
    Backend(Side, Value),
    BackendClosed(Side),
    FacadeConnected(Side, mpsc::Sender<Value>),
    LocalProviderModels(Result<crate::local_provider::Config, String>),
    WorktreeCreated {
        call: String,
        result: Result<crate::worktree::WorktreeRecord, String>,
    },
    RemoteControlResponse(Value),
    RemoteControlStatus(Value),
}

enum Continuation {
    Ignore,
    LocalProviderDefaults,
    LocalProviderList {
        request: Value,
    },
    LocalProviderProbe {
        thread_id: String,
        request: Value,
    },
    LocalProviderStart {
        replacement: Box<local_provider::Replacement>,
    },
    LocalProviderSettings {
        replacement: Box<local_provider::Replacement>,
    },
    LocalProviderMetadata {
        replacement: Box<local_provider::Replacement>,
    },
    Probe {
        thread_id: String,
        request: Value,
        remaining: VecDeque<Side>,
    },
    FacadeModels,
    Adopt {
        thread_id: String,
        turn: Value,
    },
    Resume {
        thread_id: String,
        request: Value,
    },
    AttachDelegation {
        thread_id: String,
        request: Option<Value>,
    },
    ReadImage {
        target: Side,
        request: Value,
        index: usize,
        failure: String,
    },
    Section {
        side: Side,
        thread_id: String,
        request: Value,
    },
    StartDefault {
        request: Value,
    },
    AcpStartConfig {
        side: Side,
        request: Value,
    },
    AcpStartRequirements {
        side: Side,
        request: Value,
        approval_policy: Option<String>,
        approvals_reviewer: Option<String>,
    },
    Merge {
        merge: u64,
        side: Side,
    },
    RemoteProjects {
        generation: u64,
    },
    RemoteCwdCheck {
        thread_id: String,
        request: Value,
    },
    Search(u64),
    Delegation {
        side: Side,
        step: agents::Step,
    },
    Cua(cua::Step),
}

enum MergeKind {
    Models,
    Threads,
    Loaded,
    Owners,
}

struct Merge {
    client_id: Value,
    kind: MergeKind,
    params: Value,
    list_cursor: ListCursor,
    codex: Option<Result<Value, Value>>,
    codex_pages: Vec<Value>,
    codex_read_states: serde_json::Map<String, Value>,
    facade_items: Vec<(Side, Value)>,
    /// Read receipts reported with facade pages, by thread id.
    facade_read_states: serde_json::Map<String, Value>,
    pending_facades: HashSet<Side>,
    pending_cloud: bool,
}

struct Forwarded {
    method: String,
    params: Value,
    delegation_scope: Option<String>,
    cua_config: Option<cua::ThreadConfig>,
}

#[derive(Clone)]
struct FreshThread {
    params: Value,
    metadata: Value,
    permissions: Value,
    settings: Value,
    effective_full_access: bool,
    effective_approval_policy: Option<Value>,
    effective_approvals_reviewer: Option<Value>,
}

fn remember_permissions(settings: &mut Value, update: &Value) {
    if ["permissions", "sandboxPolicy"]
        .iter()
        .any(|&key| !update[key].is_null())
    {
        let settings = settings.as_object_mut().unwrap();
        settings.remove("permissions");
        settings.remove("sandboxPolicy");
    }
    for key in [
        "permissions",
        "sandboxPolicy",
        "approvalPolicy",
        "approvalsReviewer",
    ] {
        if let Some(value) = update.get(key).filter(|value| !value.is_null()) {
            settings[key] = value.clone();
        }
    }
}

fn explicit_full_access(params: &Value) -> bool {
    params["permissions"] == ":danger-full-access"
        || params["sandbox"] == "danger-full-access"
        || params["sandboxPolicy"]["type"] == "dangerFullAccess"
}

fn explicit_sandbox_specified(params: &Value) -> bool {
    !params["permissions"].is_null()
        || !params["sandbox"].is_null()
        || !params["sandboxPolicy"].is_null()
}

#[derive(Default)]
struct Facade {
    sender: Option<mpsc::Sender<Value>>,
    initialized: bool,
    models: Option<Vec<Value>>,
    models_in_flight: bool,
}

pub struct Router {
    cloud: Option<cloud::History>,
    owner_pid: u32,
    native_attachment_reads: bool,
    client: mpsc::Sender<Value>,
    codex: mpsc::Sender<Value>,
    facades: HashMap<Side, Facade>,
    acp: Vec<HostedAcp>,
    local_provider: Option<crate::local_provider::Integration>,
    events: Option<mpsc::Sender<Input>>,
    local_provider_refreshing: bool,
    local_provider_conflicts: HashSet<String>,
    local_provider_checked: HashSet<String>,
    local_provider_replacing: usize,
    local_provider_notifications: Vec<Value>,
    local_provider_discarded: HashSet<String>,
    codex_provider: String,
    threads: HashMap<String, Side>,
    /// Codex threads started on this connection that have not run a turn;
    /// the desktop prewarms these before the user picks a model.
    fresh: HashMap<String, FreshThread>,
    initialize_params: Option<Value>,
    facade_loaded: HashSet<String>,
    /// Legacy facade threads resumed while active that still need delegation attached once idle.
    deferred_attach: HashSet<String>,
    /// Actual providers behind the desktop prediction compatibility alias.
    prediction_providers: HashMap<String, String>,
    /// Facade turns the desktop saw start and not yet finish, by thread. The
    /// desktop's connection outlives a facade restart, so if the facade goes
    /// away first, only the router can end them.
    facade_turns: HashMap<String, Value>,
    /// Facade server requests awaiting an answer, with backend and thread.
    facade_requests: HashMap<String, (Side, String)>,
    forwarded: HashMap<(Side, String), Forwarded>,
    internal: HashMap<String, (Side, Continuation)>,
    next_internal: u64,
    known_claude_models: HashSet<String>,
    merges: HashMap<u64, Merge>,
    searches: HashMap<u64, search::Search>,
    next_merge: u64,
    /// Client requests waiting for a routing fact, in arrival order.
    queue: VecDeque<Value>,
    /// Every request waits while the Claude catalog or the saved default model
    /// decides where a new thread goes.
    blocked: Option<Block>,
    /// Requests for these threads wait while their ownership, subscription or
    /// adoption is settled. Other chats, including genuine Codex ones, proceed.
    blocked_threads: HashMap<String, Block>,
    draining: bool,
    redrain: bool,
    pool_pressure: Option<tokio::sync::watch::Receiver<crate::orchestrator::PoolPressureSnapshot>>,
    remote_control: Option<crate::remote_control::RemoteControlHandle>,
    rc_rpc_tx: Option<mpsc::Sender<(Value, String, Value)>>,
    client_initialized: bool,
    is_remote_client: bool,
    /// The client is the daemon's agent host, which needs request ownership.
    serves_external: bool,
    remote_projects: remote_projects::State,
    agents: agents::State,
    cua: cua::State,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Block {
    Probe,
    Models,
    Adopt,
    Resume,
    Image,
    Section,
    DefaultModel,
    AcpPermissions,
    LocalProvider,
    CuaCatalog,
    RemoteCwdCheck,
}

/// Run the router on stdio until the desktop or genuine Codex disconnects.
pub async fn run(
    codex: &Path,
    args: &[String],
    claude_socket: Option<PathBuf>,
    log: Option<PathBuf>,
    codex_connection: Option<std::os::unix::net::UnixStream>,
) -> Result<()> {
    if let Some(path) = log {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .with_context(|| format!("Cannot open {}", path.display()))?;
        let _ = LOG.set(std::sync::Mutex::new(file));
    }
    // For a forked local router, the private socket carries the launch reply
    // before exec, then becomes Codex's ordinary stdio transport.
    let launcher = codex_connection
        .as_ref()
        .map(|connection| {
            connection.set_nonblocking(true)?;
            tokio::net::UnixStream::from_std(connection.try_clone()?)
        })
        .transpose()?;
    run_connection(
        Connection {
            codex,
            args,
            claude_socket,
            codex_connection,
            codex_ws_socket: None,
            launcher,
            launcher_disable_remote_control: false,
            launcher_codex_socket: None,
            shutdown: CancellationToken::new(),
            launcher_pid: None,
            native_environment: None,
            hosted_agents: None,
            pool_pressure: None,
            shared_orchestration: None,
            shared_remote_projects: None,
            remote_control: None,
            is_remote_client: false,
            external_calls: None,
        },
        tokio::io::stdin(),
        tokio::io::stdout(),
    )
    .await
}

pub(crate) struct Connection<'a> {
    pub codex: &'a Path,
    pub args: &'a [String],
    pub claude_socket: Option<PathBuf>,
    pub codex_connection: Option<std::os::unix::net::UnixStream>,
    pub codex_ws_socket: Option<PathBuf>,
    pub launcher: Option<tokio::net::UnixStream>,
    pub launcher_disable_remote_control: bool,
    pub launcher_codex_socket: Option<PathBuf>,
    pub shutdown: CancellationToken,
    pub launcher_pid: Option<u32>,
    pub native_environment: Option<NativeEnvironment<'a>>,
    pub hosted_agents: Option<&'a [HostedAcp]>,
    pub pool_pressure:
        Option<tokio::sync::watch::Receiver<crate::orchestrator::PoolPressureSnapshot>>,
    pub shared_orchestration: Option<crate::orchestrator::SharedOrchestration>,
    pub shared_remote_projects: Option<std::sync::Arc<std::sync::Mutex<RemoteProjectsShared>>>,
    pub remote_control: Option<crate::remote_control::RemoteControlHandle>,
    pub is_remote_client: bool,
    /// Tool calls from sessions outside the router, relayed by the daemon.
    pub external_calls: Option<crate::agent_host::ExternalCalls>,
}

pub(crate) struct NativeEnvironment<'a> {
    pub cwd: &'a Path,
    pub path: Option<&'a str>,
    /// A Codex home other than the person's own.
    pub codex_home: Option<&'a Path>,
}

async fn connect_codex_unix_ws(
    ws_path: &Path,
    wait_for_bind: bool,
    shutdown: &CancellationToken,
) -> Result<tokio_tungstenite::WebSocketStream<tokio::net::UnixStream>> {
    let stream = if wait_for_bind {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(12);
        loop {
            match tokio::net::UnixStream::connect(ws_path).await {
                Ok(stream) => break stream,
                Err(error) => {
                    if shutdown.is_cancelled() {
                        anyhow::bail!("Cancelled while waiting for {}", ws_path.display());
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Err(error)
                            .with_context(|| format!("Cannot connect to {}", ws_path.display()));
                    }
                    tokio::select! {
                        _ = shutdown.cancelled() => {
                            anyhow::bail!("Cancelled while waiting for {}", ws_path.display());
                        }
                        _ = tokio::time::sleep(std::time::Duration::from_millis(25)) => {}
                    }
                }
            }
        }
    } else {
        tokio::net::UnixStream::connect(ws_path)
            .await
            .with_context(|| format!("Cannot connect to {}", ws_path.display()))?
    };
    let ws_config = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME))
        .max_frame_size(Some(MAX_FRAME));
    let (socket, _) =
        tokio_tungstenite::client_async_with_config("ws://localhost/", stream, Some(ws_config))
            .await
            .context("Codex Unix WebSocket handshake failed")?;
    Ok(socket)
}

pub(crate) async fn run_connection<R, W>(
    connection: Connection<'_>,
    desktop_input: R,
    desktop_output: W,
) -> Result<()>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let Connection {
        codex,
        args,
        claude_socket,
        codex_connection,
        codex_ws_socket,
        launcher,
        launcher_disable_remote_control,
        launcher_codex_socket,
        shutdown,
        launcher_pid,
        native_environment,
        hosted_agents,
        pool_pressure,
        shared_orchestration,
        shared_remote_projects,
        remote_control,
        is_remote_client,
        mut external_calls,
    } = connection;
    let websocket = is_desktop_proxy(args);
    let proxy_args = [
        "-c".to_owned(),
        "features.code_mode_host=true".to_owned(),
        "app-server".to_owned(),
    ];
    let args = if websocket { &proxy_args[..] } else { args };
    note!("started for {}", codex.display());
    let (events, mut receiver) = mpsc::channel::<Input>(512);

    // Remote-control clients create threads directly inside this app-server.
    // They never send thread/start through the router's stdio connection.
    let (calls, mut agent_calls) = mpsc::channel(64);
    let server_bridge = claude_socket.as_ref().and_then(|_| {
        crate::delegation::Bridge::bind(
            crate::delegation::SERVER_SCOPE.into(),
            calls.clone(),
            crate::delegation::catalog(),
        )
        .and_then(|bridge| Ok((bridge.launch_config()?, bridge)))
        .inspect_err(|error| note!("Remote delegation is unavailable: {error:#}"))
        .ok()
    });
    let launch_config = server_bridge.as_ref().map(|(config, _)| config.as_str());
    // Complete the launcher handshake before spawning the desktop input reader
    // so pipelined desktop frames are never consumed if the handshake fails.
    let waiting_for_launcher_ws = launcher_codex_socket.is_some();
    if let Some(launcher) = launcher {
        crate::router_host::acknowledge(
            launcher,
            launch_config.unwrap_or(""),
            launcher_disable_remote_control,
            launcher_codex_socket.as_deref(),
        )
        .await?;
    }
    let (codex_sender, codex_output) = mpsc::channel::<Value>(512);
    let mut _desktop_codex_guard = None;
    let (mut child, _codex_reader, _codex_writer) = if let Some(connection) = codex_connection {
        connection.set_nonblocking(true)?;
        let connection = tokio::net::UnixStream::from_std(connection)?;
        let (reader, writer) = connection.into_split();
        let writer = spawn_line_writer(writer, codex_output);
        let reader = spawn_lines(
            reader,
            events.clone(),
            |message| Input::Backend(Side::Codex, message),
            Input::BackendClosed(Side::Codex),
        );
        (None, reader, writer)
    } else if let Some(ws_path) = codex_ws_socket {
        let socket = connect_codex_unix_ws(&ws_path, waiting_for_launcher_ws, &shutdown).await?;
        if waiting_for_launcher_ws && let Some(rc) = &remote_control {
            _desktop_codex_guard = Some(rc.register_desktop_codex(ws_path.clone()));
        }
        let (mut sink, mut source) = socket.split();
        let mut codex_output = codex_output;
        let writer = AbortOnDropHandle::new(tokio::spawn(async move {
            while let Some(message) = codex_output.recv().await {
                if sink
                    .send(Message::Text(message.to_string().into()))
                    .await
                    .is_err()
                {
                    break;
                }
            }
            let _ = sink.close().await;
        }));
        let ws_events = events.clone();
        let reader = AbortOnDropHandle::new(tokio::spawn(async move {
            while let Some(frame) = source.next().await {
                match frame {
                    Ok(Message::Text(text)) => {
                        let Ok(message) = serde_json::from_str::<Value>(&text) else {
                            continue;
                        };
                        if ws_events
                            .send(Input::Backend(Side::Codex, message))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    Ok(Message::Close(_)) | Err(_) => break,
                    Ok(_) => {}
                }
            }
            let _ = ws_events.send(Input::BackendClosed(Side::Codex)).await;
        }));
        (None, reader, writer)
    } else {
        let mut command = Command::new(codex);
        if let Some(config) = launch_config {
            command.arg("-c").arg(config);
        }
        if let Some(environment) = native_environment {
            command.current_dir(environment.cwd);
            if let Some(path) = environment.path {
                command.env("PATH", path);
            }
            if let Some(home) = environment.codex_home {
                command.env("CODEX_HOME", home);
            }
            command
                .env_remove("COMRADEX_SERVICE_NONCE")
                .env_remove("COMRADEX_APP_SERVER");
        }
        if external_calls.is_some() {
            // Codex would otherwise start a second Remote Control client that
            // competes with the daemon's for the same enrollment.
            command.env(
                crate::remote_control::CODEX_REMOTE_CONTROL_DISABLED_ENV,
                "1",
            );
        }
        let mut child = command
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("Cannot start {}", codex.display()))?;
        let writer = spawn_line_writer(child.stdin.take().unwrap(), codex_output);
        let reader = spawn_lines(
            child.stdout.take().unwrap(),
            events.clone(),
            |message| Input::Backend(Side::Codex, message),
            Input::BackendClosed(Side::Codex),
        );
        (Some(child), reader, writer)
    };

    let (client, mut client_output) = mpsc::channel::<Value>(512);
    let (_client_reader, _client_writer) = if websocket {
        let events = events.clone();
        let client = AbortOnDropHandle::new(tokio::spawn(async move {
            let config = WebSocketConfig::default()
                .max_message_size(Some(MAX_FRAME))
                .max_frame_size(Some(MAX_FRAME));
            let stream = tokio::io::join(desktop_input, desktop_output);
            match tokio_tungstenite::accept_async_with_config(stream, Some(config)).await {
                Ok(mut socket) => loop {
                    tokio::select! {
                        message = client_output.recv() => {
                            let Some(message) = message else {
                                break;
                            };
                            if socket.send(Message::Text(message.to_string().into())).await.is_err() {
                                break;
                            }
                        }
                        message = socket.next() => match message {
                            Some(Ok(Message::Text(text))) => match serde_json::from_str(&text) {
                                Ok(message) => {
                                    if events.send(Input::Client(message)).await.is_err() {
                                        break;
                                    }
                                },
                                Err(error) => {
                                    note!("invalid SSH WebSocket RPC: {error}");
                                    break;
                                }
                            },
                            Some(Ok(Message::Ping(bytes))) => {
                                if socket.send(Message::Pong(bytes)).await.is_err() {
                                    break;
                                }
                            }
                            Some(Ok(Message::Pong(_))) => {},
                            _ => break,
                        }
                    }
                },
                Err(error) => note!("SSH WebSocket handshake failed: {error}"),
            }
            let _ = events.send(Input::ClientClosed).await;
        }));
        (None, client)
    } else {
        let reader = spawn_lines(
            desktop_input,
            events.clone(),
            Input::Client,
            Input::ClientClosed,
        );
        (
            Some(reader),
            spawn_line_writer(desktop_output, client_output),
        )
    };

    let mut paths = HashMap::new();
    let mut acp = hosted_agents.unwrap_or_default().to_vec();
    if let Some(path) = &claude_socket {
        paths.insert(Side::Claude, path.clone());
        if let Some(root) = LocalAcp::root_for_socket(path) {
            if hosted_agents.is_none() && !websocket {
                match LocalAcp::read(root) {
                    Ok(Some(config)) => acp.push(HostedAcp::local(config)),
                    Ok(None) => {}
                    Err(error) => note!("Local ACP configuration is unavailable: {error:#}"),
                }
            }
            for (index, agent) in acp.iter().enumerate() {
                paths.insert(Side::Acp(index), agent.socket(root));
            }
        }
    }
    let mut facades = HashMap::new();
    let mut reconnecting = HashSet::new();
    let mut sides: Vec<_> = paths.keys().copied().collect();
    sides.sort_unstable();
    for side in sides {
        let Some(path) = paths.get(&side) else {
            continue;
        };
        let sender = match connect_facade(side, path, events.clone(), false).await {
            Ok(sender) => Some(sender),
            Err(error) => {
                note!("{} is unavailable ({error:#})", side.name());
                reconnect_facade(side, path.clone(), events.clone());
                reconnecting.insert(side);
                None
            }
        };
        facades.insert(
            side,
            Facade {
                sender,
                ..Facade::default()
            },
        );
    }
    let mut router = Router::new(client, codex_sender, facades, acp);
    let proxy_pid = if websocket || external_calls.is_some() {
        child.as_ref().and_then(|child| child.id())
    } else {
        None
    };
    if let Some(pid) = launcher_pid.or(proxy_pid) {
        // A hosted router's lifetime follows its own Codex process, not the
        // daemon shared by other Desktop connections.
        router.owner_pid = pid;
    }
    router.native_attachment_reads = launcher_pid.is_some();
    router.events = Some(events.clone());
    if let Some(root) = claude_socket.as_deref().and_then(LocalAcp::root_for_socket) {
        match crate::local_provider::Integration::read(root) {
            Ok(local_provider) => router.local_provider = local_provider,
            Err(e) => note!("self-hosted provider configuration is unavailable: {e:#}"),
        }
    }
    router.agents.calls = Some(calls);
    router.pool_pressure = pool_pressure;
    let _rc_status_task = remote_control.as_ref().map(|rc| {
        let mut rx = rc.subscribe_status();
        let rc_events = events.clone();
        AbortOnDropHandle::new(tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(notification) => {
                        if rc_events
                            .send(Input::RemoteControlStatus(notification))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }))
    });
    // Single FIFO worker keeps enable/disable/pairing RPCs strictly ordered.
    let (rc_rpc_tx, _rc_rpc_task) = match remote_control.clone() {
        Some(rc) => {
            let (tx, mut rx) = mpsc::channel::<(Value, String, Value)>(64);
            let rpc_events = events.clone();
            let task = AbortOnDropHandle::new(tokio::spawn(async move {
                while let Some((id, method, params)) = rx.recv().await {
                    let response = match rc.request(&method, params).await {
                        Ok(result) => json!({"id": id, "result": result}),
                        Err(error) => json!({"id": id, "error": error}),
                    };
                    if rpc_events
                        .send(Input::RemoteControlResponse(response))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }));
            (Some(tx), Some(task))
        }
        None => (None, None),
    };
    router.remote_control = remote_control;
    router.rc_rpc_tx = rc_rpc_tx;
    router.is_remote_client = is_remote_client;
    if external_calls.is_none() {
        router.cloud = cloud::History::configured(is_remote_client);
    }
    router.serves_external = external_calls.is_some();
    if let Some(shared) = shared_remote_projects {
        router.remote_projects.set_shared(shared);
    }
    if let Some(shared) = shared_orchestration {
        router.agents.shared = shared;
    }
    router.agents.connection_id = router.agents.shared.next_connection_id();
    if let Some(socket) = &claude_socket {
        router.agents.registry =
            crate::delegation::Registry::open(socket.with_extension("agents"))?;
        if let Some(host) = &external_calls {
            router.agents.registry.events = Some(host.events.clone());
        }
        router.agents.sync_registry_into_shared();
    } else if router.cloud.as_ref().is_some_and(|c| c.config.delegation)
        && let Some(mut path) = cloud::config_path()
    {
        path.as_mut_os_string().push(".sessions");
        crate::native_profile::private_directory(&path)?;
        router.agents.registry = crate::delegation::Registry::open(path.join("agents"))?;
        router.agents.sync_registry_into_shared();
    }
    router.sync_shared_agents();
    let agent_start_completed = router.agents.shared.start_completed_notifier();
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(100));
    loop {
        let input = tokio::select! {
            _ = shutdown.cancelled() => break,
            input = receiver.recv() => match input { Some(input) => input, None => break },
            Some(call) = agent_calls.recv() => { router.agent_mcp_call(call); continue; },
            Some(call) = async { external_calls.as_mut()?.incoming.recv().await } => {
                router.external_agent_call(call);
                continue;
            }
            _ = agent_start_completed.notified(), if router.agents.has_held_work() => {
                router.flush_held_agent_work();
                continue;
            }
            _ = tick.tick() => {
                router.agent_tick();
                router.remote_projects_tick();
                continue;
            },
        };
        match input {
            Input::LocalProviderModels(result) => router.local_provider_models_received(result),
            Input::WorktreeCreated { call, result } => router.agent_worktree_created(call, result),
            Input::RemoteControlResponse(message) => router.send_client(message),
            Input::RemoteControlStatus(notification) => {
                if router.client_initialized {
                    router.send_client(notification);
                }
            }
            Input::CloudAgent(event) => router.cloud_agent_event(*event),
            Input::CloudCatalog(rows) => {
                if let Some(cloud) = &mut router.cloud {
                    cloud.update(rows);
                }
                for merge in router.merges.values_mut() {
                    merge.pending_cloud = false;
                }
                router.finish_merges();
            }
            Input::Client(message) => router.client_message(message),
            Input::Backend(side, message) => router.backend_message(side, message),
            Input::ClientClosed | Input::BackendClosed(Side::Codex) => break,
            Input::BackendClosed(side) => {
                router.facade_failed(side);
                if let Some(path) = paths.get(&side)
                    && reconnecting.insert(side)
                {
                    reconnect_facade(side, path.clone(), events.clone());
                }
            }
            Input::FacadeConnected(side, sender) => {
                reconnecting.remove(&side);
                router.facade_connected(side, sender);
            }
        }
    }
    router.stop_agents();
    router.cua_shutdown();
    // Native Claude sessions live in the facade. Wait for interruption
    // acknowledgements before closing its transport; never leave delegated work
    // running merely because the desktop disconnected.
    let shutdown = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while router.agents.has_shutdown_work() && tokio::time::Instant::now() < shutdown {
        match tokio::time::timeout_at(shutdown, receiver.recv()).await {
            Ok(Some(Input::CloudAgent(event))) => router.cloud_agent_event(*event),
            Ok(Some(Input::Backend(side, message))) => router.backend_message(side, message),
            Ok(Some(Input::BackendClosed(side))) => router.agent_backend_failed(side),
            _ => break,
        }
    }
    // A cloud mutation can outlive the window. Drain its receipt and persist
    // the binding before dropping the reservation. Never resubmit on loss.
    router.drain_cloud_submissions(&mut receiver).await;
    if let Some(history) = &router.cloud {
        history.drain_writes().await;
    }
    // Closing Codex's stdin lets it finish its own shutdown.
    drop(router);
    if let Some(child) = &mut child {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), child.wait()).await;
    }
    Ok(())
}

fn spawn_lines<R>(
    reader: R,
    events: mpsc::Sender<Input>,
    wrap: impl Fn(Value) -> Input + Send + 'static,
    closed: Input,
) -> AbortOnDropHandle<()>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    AbortOnDropHandle::new(tokio::spawn(async move {
        let mut lines = BufReader::new(reader).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let message =
                serde_json::from_str(&line).unwrap_or_else(|_| json!({"__routerParseError": true}));
            if events.send(wrap(message)).await.is_err() {
                return;
            }
        }
        let _ = events.send(closed).await;
    }))
}

fn spawn_line_writer<W>(mut writer: W, mut messages: mpsc::Receiver<Value>) -> AbortOnDropHandle<()>
where
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    AbortOnDropHandle::new(tokio::spawn(async move {
        while let Some(message) = messages.recv().await {
            let mut line = message.to_string();
            line.push('\n');
            if writer.write_all(line.as_bytes()).await.is_err() || writer.flush().await.is_err() {
                break;
            }
        }
    }))
}

async fn connect_facade(
    side: Side,
    path: &Path,
    events: mpsc::Sender<Input>,
    announce: bool,
) -> Result<mpsc::Sender<Value>> {
    let stream = tokio::net::UnixStream::connect(path)
        .await
        .with_context(|| format!("Cannot connect to {}", path.display()))?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME))
        .max_frame_size(Some(MAX_FRAME));
    let (socket, _) =
        tokio_tungstenite::client_async_with_config("ws://localhost/rpc", stream, Some(config))
            .await
            .context("Facade WebSocket handshake failed")?;
    let (mut sink, mut source) = socket.split();
    let (sender, mut messages) = mpsc::channel::<Value>(512);
    // Announce before starting the reader so even an immediate close is
    // ordered after the connection event, never mistaken for the old socket.
    if announce {
        events
            .send(Input::FacadeConnected(side, sender.clone()))
            .await
            .map_err(|_| anyhow::anyhow!("Desktop connection closed"))?;
    }
    tokio::spawn(async move {
        while let Some(message) = messages.recv().await {
            if sink
                .send(Message::Text(message.to_string().into()))
                .await
                .is_err()
            {
                break;
            }
        }
        let _ = sink.close().await;
    });
    tokio::spawn(async move {
        while let Some(frame) = tokio::select! {
            _ = events.closed() => return,
            frame = source.next() => frame,
        } {
            match frame {
                Ok(Message::Text(text)) => {
                    let Ok(message) = serde_json::from_str(&text) else {
                        continue;
                    };
                    if events.send(Input::Backend(side, message)).await.is_err() {
                        return;
                    }
                }
                Ok(Message::Close(_)) | Err(_) => break,
                Ok(_) => {}
            }
        }
        let _ = events.send(Input::BackendClosed(side)).await;
    });
    Ok(sender)
}

/// Keep the desktop's Codex connection alive while the login service restarts.
/// No user requests are replayed: only the handshake and catalog are refreshed.
fn reconnect_facade(side: Side, path: PathBuf, events: mpsc::Sender<Input>) {
    tokio::spawn(async move {
        while !events.is_closed() {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            if let Ok(Ok(sender)) = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                connect_facade(side, &path, events.clone(), true),
            )
            .await
            {
                drop(sender);
                return;
            }
        }
    });
}

pub(crate) fn native_claude_alias(model: &str) -> bool {
    model.starts_with("claude-") || ["opus", "sonnet", "haiku", "fable"].contains(&model)
}

/// Collaboration mode settings override the top-level model in both runtimes.
fn selected_model(params: &Value) -> Option<&str> {
    params["collaborationMode"]["settings"]["model"]
        .as_str()
        .or_else(|| params["model"].as_str())
}

fn dedicated_model<'a>(provider: &str, model: &'a str) -> Option<&'a str> {
    let (identity, model) = model.strip_prefix("acp:")?.split_once('/')?;
    (identity == provider && !model.is_empty()).then_some(model)
}

fn id_key(id: &Value) -> String {
    id.to_string()
}

fn error(id: Value, message: impl Into<String>) -> Value {
    json!({"id": id, "error": {"code": -32600, "message": message.into()}})
}

/// Thread ids a message refers to, so ownership is learned from traffic.
fn thread_ids(message: &Value) -> Vec<String> {
    let mut ids = Vec::new();
    for value in [
        &message["params"]["threadId"],
        &message["params"]["thread"]["id"],
        &message["result"]["thread"]["id"],
    ] {
        if let Some(id) = value.as_str() {
            ids.push(id.to_owned());
        }
    }
    ids
}

fn sort_field(params: &Value) -> &'static str {
    match params["sortKey"].as_str() {
        Some("updated_at") => "updatedAt",
        Some("recency_at") => "recencyAt",
        _ => "createdAt",
    }
}

fn descending(params: &Value) -> bool {
    params["sortDirection"].as_str() != Some("asc")
}

fn list_thread(item: &Value) -> &Value {
    if item["thread"].is_object() {
        &item["thread"]
    } else {
        item
    }
}

fn sort_value(item: &Value, field: &str) -> i64 {
    list_thread(item)[field].as_i64().unwrap_or(0)
}

/// Codex bounds each window of merged threads. If the facades push that window
/// over the client limit, replay only this Codex page and resume after an ID.
/// Multiple native or facade rows can have the same timestamp.
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct ListCursor {
    codex: Value,
    boundary: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resume: Option<ListResume>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ListResume {
    after: String,
    native_limit: Option<u64>,
    query: Value,
}

impl ListCursor {
    fn encode(&self) -> String {
        format!(
            "{CURSOR_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(self).unwrap())
        )
    }

    fn decode(cursor: &Value) -> Result<Self> {
        let Some(encoded) = cursor.as_str().and_then(|c| c.strip_prefix(CURSOR_PREFIX)) else {
            return Ok(Self {
                codex: cursor.clone(),
                ..Self::default()
            });
        };
        Ok(serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded)?)?)
    }

    fn paginate(mut self, params: &Value, result: &mut Value, end: Option<i64>) -> Result<()> {
        let data = result["data"].as_array_mut().unwrap();
        let limit = params["limit"].as_u64().unwrap_or(25).clamp(1, 100) as usize;
        let mut native_limit = params["limit"].as_u64();
        let query = || {
            let mut filters = params.as_object().cloned().unwrap_or_default();
            filters.remove("cursor");
            filters.remove("limit");
            Value::Object(filters)
        };
        if let Some(resume) = self.resume.take() {
            if resume.query != query() {
                anyhow::bail!("Thread-list cursor belongs to another query");
            }
            let anchor = data
                .iter()
                .position(|row| list_thread(row)["id"] == resume.after)
                .context("Cursor anchor is no longer in this thread list")?;
            data.drain(..=anchor);
            native_limit = resume.native_limit;
        }
        if data.len() > limit {
            data.truncate(limit);
            self.resume = Some(ListResume {
                after: list_thread(data.last().unwrap())["id"]
                    .as_str()
                    .context("Missing thread ID")?
                    .to_owned(),
                native_limit,
                query: query(),
            });
        } else if result["nextCursor"].is_string() {
            self.codex = result["nextCursor"].take();
            self.boundary = end.or(self.boundary);
        } else {
            return Ok(());
        }
        result["nextCursor"] = json!(self.encode());
        Ok(())
    }
}

/// Every Claude owner, independent of the desktop's Codex-driven page.
fn claude_owner_query(params: &Value, cursor: Option<Value>) -> Value {
    json!({"attachmentType":params["attachmentType"],"identityKey":params["identityKey"],
        "archived":params["archived"],"limit":1000,"cursor":cursor})
}

struct ImageReadError {
    index: Option<usize>,
    message: String,
}

fn inline_image(item: &mut Value, url: String) {
    let item = item.as_object_mut().expect("typed input items are objects");
    item.remove("path");
    item.insert("type".into(), json!("image"));
    item.insert("url".into(), json!(url));
}

fn image_url(mime: &str, bytes: &[u8]) -> String {
    format!("data:{mime};base64,{}", STANDARD.encode(bytes))
}

/// Embed desktop attachments before forwarding a turn to a facade.
fn inline_local_images(params: &mut Value) -> Result<(), ImageReadError> {
    let Some(input) = params.get_mut("input").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    let mut inlined: usize = input
        .iter()
        .filter_map(|item| item["url"].as_str().filter(|url| url.starts_with("data:")))
        .map(str::len)
        .sum();
    let too_large = || ImageReadError {
        index: None,
        message: "Attached images are too large to send together".into(),
    };
    if inlined > MAX_INLINED_IMAGES {
        return Err(too_large());
    }
    for (index, item) in input.iter_mut().enumerate() {
        let Some(path) = item["path"]
            .as_str()
            .filter(|_| item["type"] == "localImage")
        else {
            continue;
        };
        let (mime, bytes) =
            crate::translate::read_local_image_file(Path::new(path)).map_err(|error| {
                ImageReadError {
                    index: error.unavailable.then_some(index),
                    message: error.rpc.message,
                }
            })?;
        let url = image_url(mime, &bytes);
        inlined += url.len();
        if inlined > MAX_INLINED_IMAGES {
            return Err(too_large());
        }
        inline_image(item, url);
    }
    Ok(())
}

fn claude_list_query(params: &Value, cursor: Option<Value>) -> Value {
    let mut query = json!({"limit": 1000});
    for field in CLAUDE_LIST_FILTERS {
        if let Some(value) = params.get(*field).filter(|v| !v.is_null()) {
            query[*field] = value.clone();
        }
    }
    // Present and null is a filter of its own: threads in no section.
    if let Some(section) = params.get("sectionId") {
        query["sectionId"] = section.clone();
    }
    if let Some(cursor) = cursor {
        query["cursor"] = cursor;
    }
    query
}

fn filter_thread_ids(params: &Value, rows: &mut Vec<Value>) {
    let included = crate::protocol::thread_id_filter(params, "includedThreadIds")
        .expect("validated thread list");
    let excluded = crate::protocol::thread_id_filter(params, "excludedThreadIds")
        .expect("validated thread list");
    if included.is_some() || excluded.is_some() {
        rows.retain(|row| {
            list_thread(row)["id"].as_str().is_some_and(|id| {
                included.as_ref().is_none_or(|ids| ids.contains(id))
                    && excluded.as_ref().is_none_or(|ids| !ids.contains(id))
            })
        });
    }
}

impl Router {
    fn new(
        client: mpsc::Sender<Value>,
        codex: mpsc::Sender<Value>,
        facades: HashMap<Side, Facade>,
        acp: Vec<HostedAcp>,
    ) -> Self {
        Self {
            cloud: None,
            owner_pid: std::process::id(),
            native_attachment_reads: false,
            client,
            codex,
            facades,
            acp,
            local_provider: None,
            events: None,
            local_provider_refreshing: false,
            local_provider_conflicts: HashSet::new(),
            local_provider_checked: HashSet::new(),
            local_provider_replacing: 0,
            local_provider_notifications: vec![],
            local_provider_discarded: HashSet::new(),
            codex_provider: "openai".into(),
            threads: HashMap::new(),
            fresh: HashMap::new(),
            initialize_params: None,
            facade_loaded: HashSet::new(),
            deferred_attach: HashSet::new(),
            prediction_providers: HashMap::new(),
            facade_turns: HashMap::new(),
            facade_requests: HashMap::new(),
            forwarded: HashMap::new(),
            internal: HashMap::new(),
            next_internal: 1,
            known_claude_models: HashSet::new(),
            merges: HashMap::new(),
            searches: HashMap::new(),
            next_merge: 1,
            queue: VecDeque::new(),
            blocked: None,
            blocked_threads: HashMap::new(),
            draining: false,
            redrain: false,
            pool_pressure: None,
            remote_control: None,
            rc_rpc_tx: None,
            client_initialized: false,
            is_remote_client: false,
            serves_external: false,
            remote_projects: remote_projects::State::default(),
            agents: agents::State::default(),
            cua: cua::State::default(),
        }
    }

    pub(super) fn current_pool_pressure(&self) -> crate::orchestrator::PoolPressureSnapshot {
        self.pool_pressure
            .as_ref()
            .map(|rx| rx.borrow().clone())
            .unwrap_or_default()
    }

    fn is_ios_remote_client(&self) -> bool {
        self.is_remote_client
            && self
                .initialize_params
                .as_ref()
                .and_then(|params| params["clientInfo"]["name"].as_str())
                == Some(remote_projects::IOS_REMOTE_CLIENT_NAME)
    }

    fn schedule_remote_project_waiters(&mut self, waiters: Vec<Value>) {
        for waiter in waiters {
            if self.must_wait(&waiter, &self.queue) {
                self.queue.push_back(waiter);
            } else {
                self.dispatch(waiter);
            }
        }
    }

    fn retire_remote_projects_refresh(&mut self, retired: remote_projects::RetiredRefresh) {
        if let Some(id) = retired.internal_request_id {
            self.internal.remove(&id);
        }
        if !retired.waiters.is_empty() {
            self.schedule_remote_project_waiters(retired.waiters);
        }
    }

    fn remote_projects_tick(&mut self) {
        let retired = self.remote_projects.take_timed_out_refresh();
        self.retire_remote_projects_refresh(retired);
    }

    fn send_client(&self, message: Value) {
        // A stalled desktop must not stall the backends indefinitely; the
        // desktop restarts the app-server when its connection breaks.
        if self.client.try_send(message).is_err() {
            note!("desktop output queue is full or closed");
        }
    }

    fn send_backend_checked(&self, side: Side, mut message: Value) -> bool {
        if side == Side::Codex
            && let Some(local_provider) = &self.local_provider
        {
            local_provider.to_native(&mut message);
        }
        let sender = match side {
            Side::Codex => Some(&self.codex),
            _ => self
                .facades
                .get(&side)
                .and_then(|facade| facade.sender.as_ref()),
        };
        if sender.is_none_or(|sender| sender.try_send(message).is_err()) {
            note!("{side:?} input queue is full or closed");
            return false;
        }
        true
    }

    fn send_backend(&mut self, side: Side, message: Value) {
        self.send_backend_checked(side, message);
    }

    fn internal_request_tracked(
        &mut self,
        side: Side,
        method: &str,
        params: Value,
        continuation: Continuation,
    ) -> Option<String> {
        let id = format!("{INTERNAL_ID}{}", self.next_internal);
        self.next_internal += 1;
        self.internal.insert(id.clone(), (side, continuation));
        if !self.send_backend_checked(side, json!({"id": id, "method": method, "params": params})) {
            let (_, continuation) = self.internal.remove(&id).unwrap();
            self.continue_with(
                side,
                continuation,
                Err(json!({"code":-32000,"message":"Native backend input queue is unavailable"})),
            );
            return None;
        }
        Some(id)
    }

    fn internal_request(
        &mut self,
        side: Side,
        method: &str,
        params: Value,
        continuation: Continuation,
    ) {
        let _ = self.internal_request_tracked(side, method, params, continuation);
    }

    fn forward(&mut self, side: Side, mut message: Value) {
        if side != Side::Codex && !self.facade_available(side) {
            if let Some(id) = message.get("id") {
                self.send_client(error(
                    id.clone(),
                    format!(
                        "{} is reconnecting; retry this request shortly",
                        side.service()
                    ),
                ));
            }
            return;
        }
        if side.is_acp()
            && message["method"] == "thread/start"
            && !explicit_full_access(&message["params"])
        {
            if explicit_sandbox_specified(&message["params"]) {
                self.send_client(error(
                    message["id"].clone(),
                    "Local ACP chats require Full access",
                ));
                return;
            }
            // Clients like Codex iOS omit sandbox/permissions on thread/start when
            // using the configured default; confirm Full access via config/read +
            // configRequirements/read while holding subsequent requests in order.
            let cwd = message["params"]["cwd"].clone();
            self.blocked = Some(Block::AcpPermissions);
            self.internal_request(
                Side::Codex,
                "config/read",
                json!({"cwd": cwd, "includeLayers": false}),
                Continuation::AcpStartConfig {
                    side,
                    request: message,
                },
            );
            return;
        }
        if let Some(agent) = self.acp_backend(side)
            && agent.uses_qualified_models()
            && let Some(params) = message.get_mut("params")
            && let Some(model) = selected_model(params)
                .and_then(|model| dedicated_model(&agent.agent.provider_id, model))
        {
            let model = model.to_owned();
            if params["collaborationMode"]["settings"]["model"].is_string() {
                params["collaborationMode"]["settings"]["model"] = json!(model);
            } else {
                params["model"] = json!(model);
            }
            if params["modelProvider"].is_string() {
                params["modelProvider"] = json!(agent.agent.provider_id);
            }
        }
        if side == Side::Claude
            && message["params"]["modelProvider"] == "openai"
            && let Some(provider) = message["params"]["threadId"]
                .as_str()
                .and_then(|thread| self.prediction_providers.get(thread))
        {
            // The desktop can echo the resume response's compatibility alias.
            // Resolve it only after thread ownership has selected Claude.
            message["params"]["modelProvider"] = json!(provider);
        }
        if side != Side::Codex
            && matches!(
                message["method"].as_str(),
                Some(
                    "turn/start"
                        | "turn/steer"
                        | "turn/interrupt"
                        | "thread/compact/start"
                        | "thread/queue/add"
                        | "thread/queue/update"
                        | "thread/queue/delete"
                        | "thread/queue/reorder"
                        | "thread/queue/start"
                )
            )
            && let Some(thread) = message["params"]["threadId"].as_str()
            && !self.facade_loaded.contains(thread)
        {
            let thread_id = thread.to_owned();
            self.block_thread(&thread_id, Block::Resume);
            self.internal_request(
                side,
                "thread/resume",
                json!({"threadId":thread_id,"excludeTurns":true,"initialTurnsPage":{"limit":1}}),
                Continuation::Resume {
                    thread_id: thread_id.clone(),
                    request: message,
                },
            );
            return;
        }
        if side != Side::Codex
            && matches!(
                message["method"].as_str(),
                Some("thread/start" | "thread/resume")
            )
            && !self.cua_catalog_ready()
        {
            self.request_cua_catalog();
            self.block(Block::CuaCatalog, message);
            return;
        }
        if side != Side::Codex
            && matches!(
                message["method"].as_str(),
                Some("turn/start" | "thread/queue/start")
            )
            && let Some(thread) = message["params"]["threadId"].as_str()
            && self.deferred_attach.remove(thread)
        {
            let thread_id = thread.to_owned();
            self.block_thread(&thread_id, Block::Resume);
            self.internal_request(
                side,
                "claudex/delegation/attach",
                json!({"threadId": thread_id}),
                Continuation::AttachDelegation {
                    thread_id,
                    request: Some(message),
                },
            );
            return;
        }
        if side != Side::Codex
            && matches!(
                message["method"].as_str(),
                Some("turn/start" | "thread/queue/start")
            )
            && let Some(thread) = message["params"]["threadId"].as_str()
            && self.cua_take_deferred_attach(thread)
        {
            let thread_id = thread.to_owned();
            if self.cua_attach_tools(side, &thread_id, Some(message.clone())) {
                self.block_thread(&thread_id, Block::Resume);
                return;
            }
        }
        if side != Side::Codex && message["method"] == "thread/resume" {
            self.sync_shared_agents();
        }
        if side != Side::Codex
            && message["method"] == "thread/resume"
            && message["params"]["threadId"]
                .as_str()
                .is_some_and(|thread| self.agents.registry.agents.contains_key(thread))
            && let Some(params) = message["params"].as_object_mut()
        {
            // Desktop supplies its own launch settings when opening a chat.
            // A delegated session owns its inherited permissions, instructions
            // and tools: opening it only hydrates and subscribes, including while
            // its turn is active. Explicit settings/turn requests still apply.
            params.retain(|key, _| {
                matches!(
                    key.as_str(),
                    "threadId" | "path" | "excludeTurns" | "initialTurnsPage"
                )
            });
        }
        if side != Side::Codex
            && message["method"]
                .as_str()
                .is_some_and(|method| INPUT_METHODS.contains(&method))
            && let Some(params) = message.get_mut("params")
            && let Err(failure) = inline_local_images(params)
        {
            self.read_image(side, message, failure);
            return;
        }
        let delegation_scope = match self.prepare_agent_tools(side, &mut message) {
            Ok(scope) => scope,
            Err(failure) => {
                self.send_client(error(message["id"].clone(), failure.to_string()));
                return;
            }
        };
        let cua_config = self.prepare_cua_tools(side, &mut message);
        self.invalidate_agent_snapshot(&message);
        if message["method"] == "turn/interrupt"
            && let Some(thread) = message["params"]["threadId"].as_str()
        {
            self.interrupt_descendants(thread);
            if side != Side::Codex {
                let turn_id = message["params"]["turnId"]
                    .as_str()
                    .or_else(|| {
                        self.facade_turns
                            .get(thread)
                            .and_then(|turn| turn["id"].as_str())
                    })
                    .map(str::to_owned);
                self.cua_turn_ended(thread, "Interrupt", turn_id.as_deref());
            }
        }
        // Keep the original start/read payload for recreating prewarms or
        // filtering reverse-mapped synthetic item IDs on response.
        let tracked_params = message["params"].clone();
        if message["method"] == "thread/items/read" {
            self.prepare_agent_items_read(&mut message);
        }
        if side == Side::Codex
            && let Err(e) = self.apply_local_provider_settings(&mut message)
        {
            self.send_client(error(message["id"].clone(), e.to_string()));
            return;
        }
        if let Some(id) = message.get("id") {
            self.forwarded.insert(
                (side, id_key(id)),
                Forwarded {
                    method: message["method"].as_str().unwrap_or("").to_owned(),
                    params: tracked_params,
                    delegation_scope,
                    cua_config,
                },
            );
        }
        self.send_backend(side, message);
    }

    fn claude_available(&self) -> bool {
        self.facade_available(Side::Claude)
    }

    fn read_image(&mut self, target: Side, request: Value, failure: ImageReadError) {
        // The signed Codex child can open files the desktop explicitly attached
        // from its private temporary directory, including capture thumbnails.
        let read = failure.index.and_then(|index| {
            let path = request["params"]["input"][index]["path"].as_str()?;
            (self.native_attachment_reads && Path::new(path).is_absolute())
                .then(|| (index, path.to_owned()))
        });
        let Some((index, path)) = read else {
            self.send_client(error(request["id"].clone(), failure.message));
            if let Some(thread) = request["params"]["threadId"].as_str() {
                self.unblock_thread(thread, Block::Image);
            }
            return;
        };
        if let Some(thread) = request["params"]["threadId"].as_str() {
            self.block_thread(thread, Block::Image);
        }
        self.internal_request(
            Side::Codex,
            "fs/readFile",
            json!({"path":path}),
            Continuation::ReadImage {
                target,
                request,
                index,
                failure: failure.message,
            },
        );
    }

    fn facade_available(&self, side: Side) -> bool {
        self.facades
            .get(&side)
            .is_some_and(|facade| facade.sender.is_some() && facade.initialized)
    }

    fn facade_sides(&self) -> Vec<Side> {
        let mut sides: Vec<_> = self.facades.keys().copied().collect();
        sides.sort_unstable();
        sides
    }

    fn available_facades(&self) -> Vec<Side> {
        self.facade_sides()
            .into_iter()
            .filter(|&side| self.facade_available(side))
            .collect()
    }

    /// `None` until the facade's catalog is known.
    fn is_claude_model(&self, model: &str) -> Option<bool> {
        if self.known_claude_models.contains(model) || native_claude_alias(model) {
            return Some(true);
        }
        if !self.claude_available() {
            return Some(false);
        }
        self.facades[&Side::Claude]
            .models
            .as_ref()
            .map(|models| models.iter().any(|entry| entry["id"] == model))
    }

    fn acp_backend(&self, side: Side) -> Option<&HostedAcp> {
        match side {
            Side::Acp(index) => self.acp.get(index),
            _ => None,
        }
    }

    fn acp_model_side(&self, model: &str) -> Option<Side> {
        self.acp.iter().enumerate().find_map(|(index, backend)| {
            let matches = if backend.uses_qualified_models() {
                dedicated_model(&backend.agent.provider_id, model).is_some()
            } else {
                backend.admits_model(model)
            };
            matches.then_some(Side::Acp(index))
        })
    }

    fn model_side(&self, model: &str) -> Option<Side> {
        if let Some(side) = self.acp_model_side(model) {
            return Some(side);
        }
        self.is_claude_model(model)
            .map(|owned| if owned { Side::Claude } else { Side::Codex })
    }

    /// The backend that owns a provider. Codex owns every provider a configured
    /// facade does not claim.
    fn provider_side(&self, provider: &str) -> Side {
        let side = if provider == CLAUDE_PROVIDER {
            Side::Claude
        } else if let Some(index) = self
            .acp
            .iter()
            .position(|backend| backend.agent.provider_id == provider)
        {
            Side::Acp(index)
        } else {
            return Side::Codex;
        };
        if self.facades.contains_key(&side) {
            side
        } else {
            Side::Codex
        }
    }

    /// Whether the desktop may pick this facade catalog entry.
    fn selectable_model(&self, side: Side, entry: &Value) -> bool {
        entry["id"]
            .as_str()
            .is_some_and(|id| match self.acp_backend(side) {
                Some(agent) => agent.admits_model(id),
                None => id != CLAUDE_DEFAULT_ALIAS,
            })
    }

    fn request_facade_models(&mut self, side: Side) {
        if !self.facade_available(side)
            || self.facades[&side].models.is_some()
            || self.facades[&side].models_in_flight
        {
            return;
        }
        self.refresh_facade_models(side);
    }

    fn refresh_facade_models(&mut self, side: Side) {
        if !self.facade_available(side) || self.facades[&side].models_in_flight {
            return;
        }
        self.facades.get_mut(&side).unwrap().models_in_flight = true;
        self.internal_request(
            side,
            "model/list",
            json!({"limit": 1000}),
            Continuation::FacadeModels,
        );
    }

    /// Hold client traffic until a routing fact arrives, preserving order.
    fn block(&mut self, reason: Block, message: Value) {
        self.queue.push_front(message);
        self.blocked = Some(reason);
    }

    fn unblock(&mut self, reason: Block) {
        if self.blocked != Some(reason) {
            return;
        }
        self.blocked = None;
        self.drain();
    }

    /// Hold one thread's traffic until a routing fact about it arrives. The
    /// request that needed the fact is held by its continuation.
    fn block_thread(&mut self, thread: &str, reason: Block) {
        self.blocked_threads.insert(thread.to_owned(), reason);
    }

    fn unblock_thread(&mut self, thread: &str, reason: Block) {
        if self.blocked_threads.get(thread) != Some(&reason) {
            return;
        }
        self.blocked_threads.remove(thread);
        self.drain();
    }

    /// Whether a request must stay behind an outstanding routing fact or an
    /// earlier waiting request it may depend on: one for the same thread, or
    /// one without a thread.
    fn must_wait(&self, message: &Value, earlier: &VecDeque<Value>) -> bool {
        // Control-lane requests (`turn/interrupt`) for a thread whose backend
        // is already known and that has no per-thread in-flight continuation
        // (`Probe`/`Adopt`/`Resume`/`Image`/`LocalProvider`) bypass global
        // catalog blocks and unrelated queued turns so slow discovery never
        // starves Stop without reordering a thread's own deferred work.
        if message["method"].as_str().is_some_and(|method| {
            crate::orchestrator::request_lane(method) == crate::orchestrator::Lane::Control
        }) && let Some(thread) = message["params"]["threadId"].as_str()
            && self.threads.contains_key(thread)
            && !self.blocked_threads.contains_key(thread)
        {
            return false;
        }
        if self.blocked.is_some() {
            return true;
        }
        let thread = message["params"]["threadId"].as_str();
        if thread.is_some_and(|thread| self.blocked_threads.contains_key(thread)) {
            return true;
        }
        earlier.iter().any(|queued| {
            let queued = queued["params"]["threadId"].as_str();
            queued.is_none() || queued == thread
        })
    }

    /// Dispatch every queued request that no longer has to wait, in order.
    fn drain(&mut self) {
        // A dispatch can settle another routing fact synchronously.
        if self.draining {
            self.redrain = true;
            return;
        }
        self.draining = true;
        loop {
            self.redrain = false;
            let mut waiting = VecDeque::new();
            while let Some(message) = self.queue.pop_front() {
                if self.must_wait(&message, &waiting) {
                    waiting.push_back(message);
                } else {
                    self.dispatch(message);
                }
            }
            self.queue = waiting;
            if !self.redrain {
                break;
            }
        }
        self.draining = false;
    }

    fn client_message(&mut self, message: Value) {
        if message.get("__routerParseError").is_some() {
            self.send_client(
                json!({"id": null, "error": {"code": -32700, "message": "Invalid JSON"}}),
            );
            return;
        }
        // Responses to server requests are routed by their id and never wait.
        if message.get("method").is_none() && message.get("id").is_some() {
            self.client_response(message);
            return;
        }
        if let Some(mode) = search::Mode::from_cancel(&message["method"])
            && self.has_search(&message["params"]["requestId"], mode)
        {
            self.cancel_search(&message, mode);
            return;
        }
        if self.must_wait(&message, &self.queue) {
            self.queue.push_back(message);
        } else {
            self.dispatch(message);
        }
    }

    fn client_response(&mut self, mut message: Value) {
        if self.serves_external
            && let Some(refused) = message
                .as_object_mut()
                .and_then(|message| message.remove(crate::delegation::REFUSED))
        {
            self.agent_refused(&refused);
        }
        self.agent_server_request_resolved(&id_key(&message["id"]));
        let decoded = message["id"].as_str().and_then(|id| {
            self.facade_requests.remove(id);
            self.facade_sides().into_iter().find_map(|side| {
                let raw = id.strip_prefix(&side.request_prefix()?)?;
                Some((side, serde_json::from_str::<Value>(raw).ok()?))
            })
        });
        match decoded {
            Some((side, id)) => {
                message["id"] = id;
                self.send_backend(side, message);
            }
            None => self.send_backend(Side::Codex, message),
        }
    }

    fn dispatch(&mut self, mut message: Value) {
        self.refresh_local_provider_routing();
        let Some(method) = message["method"].as_str().map(str::to_owned) else {
            self.send_backend(Side::Codex, message);
            return;
        };
        let Some(id) = message.get("id").cloned() else {
            if method == "initialized" {
                for side in self.available_facades() {
                    self.send_backend(side, message.clone());
                }
            }
            self.send_backend(Side::Codex, message);
            if method == "initialized" {
                self.client_initialized = true;
                self.recover_agents();
                self.request_cua_catalog();
                if let Some(status) = self
                    .remote_control
                    .as_ref()
                    .and_then(crate::remote_control::RemoteControlHandle::latest_status)
                {
                    self.send_client(status);
                }
            }
            return;
        };
        if cloud::is_cloud(&message["params"])
            || (matches!(
                method.as_str(),
                "thread/start" | "turn/start" | "thread/settings/update"
            ) && cloud::selected(&message["params"]).is_some())
        {
            self.sync_shared_agents();
            if let Some(cloud) = &mut self.cloud {
                let agent = message["params"]["threadId"]
                    .as_str()
                    .and_then(|id| self.agents.registry.agents.get(id))
                    .and_then(|agent| cloud.delegated(agent));
                cloud.request(self.client.clone(), message, agent);
            } else {
                self.send_client(error(id, "Cloud history is disabled for this connection"));
            }
            return;
        }
        if self.is_ios_remote_client()
            && message["params"]["threadId"].is_null()
            && matches!(
                method.as_str(),
                "thread/resume" | "turn/start" | "thread/settings/update"
            )
        {
            let _ = self
                .remote_projects
                .resolve_incoming_paths(&method, &mut message["params"]);
        }
        let params = message["params"].clone();
        if crate::remote_control::RemoteControlHandle::is_remote_control_method(&method) {
            if self.is_remote_client {
                self.send_client(error(
                    id,
                    "Remote Control management is only available from Desktop",
                ));
                return;
            }
            if let Some(tx) = &self.rc_rpc_tx {
                if tx.try_send((id.clone(), method, params)).is_err() {
                    self.send_client(json!({
                        "id": id,
                        "error": {
                            "code": -32603,
                            "message": "Comradex Remote Control service is busy or unavailable"
                        }
                    }));
                }
                return;
            }
        }
        let routed_list_cursor = params["cursor"].as_str().is_some_and(|cursor| {
            cursor.starts_with(CURSOR_PREFIX) || agents::is_agent_list_cursor(cursor)
        });
        if matches!(
            method.as_str(),
            "thread/list" | "thread/search" | "thread/search/stream"
        ) && self.hold_agent_query(&message)
        {
            return;
        }
        if method == "thread/list"
            && (!self.facades.is_empty()
                || routed_list_cursor
                || self.has_known_agents()
                || self.cloud.is_some())
        {
            for field in ["includedThreadIds", "excludedThreadIds"] {
                if let Err(error) = crate::protocol::thread_id_filter(&params, field) {
                    self.send_client(error.response(id));
                    return;
                }
            }
        }
        if method == "thread/list" && self.is_ios_remote_client() && params["cwd"].is_null() {
            match self.remote_projects.prepare_thread_list(message) {
                remote_projects::RefreshAction::Proceed(msg) => message = msg,
                remote_projects::RefreshAction::Queued => return,
                remote_projects::RefreshAction::Start { generation } => {
                    if let Some(req_id) = self.internal_request_tracked(
                        Side::Codex,
                        "project/list",
                        json!({"cursor": null, "limit": 100}),
                        Continuation::RemoteProjects { generation },
                    ) {
                        self.remote_projects
                            .set_in_flight_request_id(generation, req_id);
                    }
                    return;
                }
            }
        }
        // Only thread/list has a provider filter. Both native searches already
        // span providers and must be registered before a cancel can arrive.
        if method == "thread/list"
            && self.local_provider.is_some()
            && params["modelProviders"].is_null()
        {
            self.internal_request(
                Side::Codex,
                "config/read",
                json!({"includeLayers":false,"cwd":null}),
                Continuation::LocalProviderList { request: message },
            );
            return;
        }
        match method.as_str() {
            "initialize" => {
                self.initialize_params = Some(params.clone());
                for side in self.facade_sides() {
                    if let Some(facade) = self.facades.get_mut(&side)
                        && facade.sender.is_some()
                    {
                        facade.initialized = true;
                        self.internal_request(
                            side,
                            "initialize",
                            params.clone(),
                            Continuation::Ignore,
                        );
                    }
                }
                self.forward(Side::Codex, message);
            }
            "model/list"
                if params["modelProvider"].is_null()
                    && (!self.available_facades().is_empty()
                        || self.local_provider.is_some()
                        || self
                            .cloud
                            .as_ref()
                            .is_some_and(|cloud| cloud.config.writable)) =>
            {
                self.request_local_provider_models();
                for side in self.available_facades() {
                    self.refresh_facade_models(side);
                }
                self.start_merge(id, MergeKind::Models, params);
            }
            "model/list"
                if params["modelProvider"] == crate::local_provider::PROVIDER
                    && self.local_provider.is_some() =>
            {
                let config = &self.local_provider.as_ref().unwrap().config;
                let models: Vec<Value> = config
                    .models
                    .iter()
                    .filter(|model| self.local_provider_model(&model.id))
                    .map(|model| model.picker(&config.name, config.reasoning))
                    .collect();
                self.send_client(json!({"id":id,"result":{"data":models,"nextCursor":null}}));
            }
            "model/list" if cloud::picker_provider(&params["modelProvider"]).is_some() => {
                let models: Vec<_> = self
                    .cloud
                    .iter()
                    .flat_map(|history| history.models())
                    .filter(|model| model["id"] == params["modelProvider"])
                    .collect();
                self.send_client(json!({"id":id,"result":{"data":models,"nextCursor":null}}));
            }
            // The desktop scopes an existing chat's picker to its provider.
            "model/list" => {
                let side = params["modelProvider"]
                    .as_str()
                    .map_or(Side::Codex, |provider| self.provider_side(provider));
                self.forward(side, message);
            }
            "thread/loaded/list"
                if !self.available_facades().is_empty() || self.cloud.is_some() =>
            {
                self.start_merge(id, MergeKind::Loaded, params);
            }
            "thread/attachmentOwner/list" if !self.available_facades().is_empty() => {
                self.start_merge(id, MergeKind::Owners, params);
            }
            "thread/search/stream"
                if !self.facades.is_empty()
                    || search::is_merged_cursor(&params["cursor"])
                    || self.has_known_agents() =>
            {
                self.start_search(id, search::Mode::Streaming, params);
            }
            "thread/search"
                if !self.facades.is_empty()
                    || search::is_merged_cursor(&params["cursor"])
                    || self.has_known_agents() =>
            {
                self.start_search(id, search::Mode::Regular, params);
            }
            "thread/search/cancel" | "thread/search/stream/cancel"
                if !self.facades.is_empty()
                    || !self.searches.is_empty()
                    || self.agents.has_held_work() =>
            {
                let mode = search::Mode::from_cancel(&message["method"]).unwrap();
                self.cancel_search(&message, mode);
            }
            "thread/list"
                if !self.available_facades().is_empty()
                    || self.cloud.is_some()
                    || routed_list_cursor
                    || self.has_known_agents()
                    || (!self.facades.is_empty() && params["includedThreadIds"].is_array()) =>
            {
                self.start_merge(id, MergeKind::Threads, params);
            }
            "thread/sample/cancel" => {
                // A cancel names only the sample's request id, which tells
                // which backend received that sample.
                let request = id_key(&params["requestId"]);
                let side = self
                    .facade_sides()
                    .into_iter()
                    .find(|&side| {
                        self.forwarded
                            .get(&(side, request.clone()))
                            .is_some_and(|forwarded| forwarded.method == "thread/sample")
                    })
                    .unwrap_or(Side::Codex);
                self.forward(side, message);
            }
            "thread/start"
                if params["modelProvider"]
                    .as_str()
                    .is_some_and(|provider| self.provider_side(provider).is_acp())
                    && selected_model(&params).is_none_or(|model| !model.starts_with("acp:")) =>
            {
                self.forward(
                    self.provider_side(params["modelProvider"].as_str().unwrap()),
                    message,
                );
            }
            "thread/start" => match selected_model(&params) {
                Some(model) => match self.model_side(model) {
                    None => {
                        // Block first: a failed request completes synchronously.
                        self.block(Block::Models, message);
                        self.request_facade_models(Side::Claude);
                    }
                    Some(side) => self.forward(side, message),
                },
                None => {
                    // The desktop saves its picked model as a Codex config
                    // default, then can prewarm without an explicit model.
                    // Resolve it in this cwd instead of assuming the default
                    // belongs to Codex or caching another project's config.
                    self.blocked = Some(Block::DefaultModel);
                    self.internal_request(
                        Side::Codex,
                        "config/read",
                        json!({"cwd":params["cwd"],"includeLayers":false}),
                        Continuation::StartDefault { request: message },
                    );
                }
            },
            _ => match params["threadId"].as_str() {
                Some(thread) => {
                    let thread = thread.to_owned();
                    self.route_by_thread(&thread, message);
                }
                None => self.forward(Side::Codex, message),
            },
        }
    }

    fn route_by_thread(&mut self, thread: &str, mut message: Value) {
        self.sync_shared_agents();
        let side = match self.threads.get(thread) {
            Some(side) => *side,
            None if !self.facades.is_empty() => {
                let thread_id = thread.to_owned();
                self.block_thread(&thread_id, Block::Probe);
                self.probe_thread(thread_id, message, self.available_facades().into());
                return;
            }
            None => Side::Codex,
        };
        let method = message["method"].as_str().unwrap_or("").to_owned();
        if self.is_ios_remote_client()
            && matches!(
                method.as_str(),
                "thread/resume" | "turn/start" | "thread/settings/update"
            )
            && matches!(
                self.remote_projects
                    .resolve_incoming_paths(&method, &mut message["params"]),
                remote_projects::EchoResolution::NeedsAuthoritativeRead
            )
        {
            self.block_thread(thread, Block::RemoteCwdCheck);
            self.internal_request(
                side,
                "thread/read",
                json!({"threadId": thread, "includeTurns": false}),
                Continuation::RemoteCwdCheck {
                    thread_id: thread.to_owned(),
                    request: message,
                },
            );
            return;
        }
        self.continue_route_by_thread(side, thread, message);
    }

    fn continue_route_by_thread(&mut self, side: Side, thread: &str, message: Value) {
        let method = message["method"].as_str().unwrap_or("").to_owned();
        if side == Side::Codex && self.route_local_provider_selection(thread, &message) {
            return;
        }
        // Desktop supplies its own launch model/settings when opening a chat,
        // which `forward` strips for delegated facade threads. Do not reject
        // the resume on Desktop's default model before stripping occurs.
        let delegated_facade_resume = side != Side::Codex
            && method == "thread/resume"
            && self.agents.registry.agents.contains_key(thread);
        if !delegated_facade_resume
            && let Some(model) = selected_model(&message["params"]).map(str::to_owned)
        {
            let target = self
                .acp_backend(side)
                .filter(|agent| agent.uses_qualified_models() && !model.starts_with("acp:"))
                .filter(|_| {
                    matches!(
                        method.as_str(),
                        "thread/resume" | "turn/start" | "thread/settings/update"
                    )
                })
                .map(|_| side)
                .or_else(|| self.model_side(&model));
            let Some(target) = target else {
                self.block(Block::Models, message);
                self.request_facade_models(Side::Claude);
                return;
            };
            if target != side {
                if matches!(method.as_str(), "turn/start" | "thread/settings/update")
                    && side == Side::Codex
                    && self.fresh.contains_key(thread)
                {
                    self.adopt(target, thread, message);
                } else {
                    self.send_client(error(
                        message["id"].clone(),
                        format!(
                            "This chat runs on {}; start a new chat to use {model}",
                            side.name()
                        ),
                    ));
                }
                return;
            }
        }
        if side != Side::Codex && APP_METHODS.contains(&method.as_str()) {
            // Genuine Codex serves apps; it does not know facade threads.
            let mut message = message;
            if let Some(params) = message["params"].as_object_mut() {
                params.remove("threadId");
            }
            self.forward(Side::Codex, message);
            return;
        }
        if method == "thread/section/move" {
            self.move_to_section(side, message);
            return;
        }
        if side == Side::Codex && method == "turn/start" {
            self.fresh.remove(thread);
        }
        self.forward(side, message);
    }

    fn probe_thread(&mut self, thread_id: String, request: Value, mut remaining: VecDeque<Side>) {
        if let Some(side) = remaining.pop_front() {
            self.internal_request(
                side,
                "thread/read",
                json!({"threadId": thread_id}),
                Continuation::Probe {
                    thread_id,
                    request,
                    remaining,
                },
            );
            return;
        }
        if let Some(side) = self
            .facade_sides()
            .into_iter()
            .find(|side| self.facades.contains_key(side) && !self.facade_available(*side))
        {
            self.send_client(error(
                request["id"].clone(),
                format!(
                    "{} is reconnecting; thread ownership cannot be checked yet",
                    side.service()
                ),
            ));
        } else {
            self.threads.insert(thread_id.clone(), Side::Codex);
            self.dispatch(request);
        }
        self.unblock_thread(&thread_id, Block::Probe);
    }

    /// Each backend files its own threads, and neither can place a thread
    /// relative to the other's: a `beforeThreadId` on the other backend
    /// appends instead. Sections belong to genuine Codex, so a Claude thread's
    /// destination is first looked up there.
    fn move_to_section(&mut self, side: Side, mut message: Value) {
        let foreign_before = message["params"]["beforeThreadId"]
            .as_str()
            .is_some_and(|before| self.threads.get(before).is_some_and(|owner| *owner != side));
        if foreign_before {
            message["params"]["beforeThreadId"] = Value::Null;
        }
        if side == Side::Codex
            || message["params"]["sectionId"]
                .as_str()
                .is_none_or(|section| section.trim().is_empty())
        {
            self.forward(side, message);
            return;
        }
        let thread_id = message["params"]["threadId"]
            .as_str()
            .unwrap_or("")
            .to_owned();
        self.block_thread(&thread_id, Block::Section);
        self.internal_request(
            Side::Codex,
            "threadSection/list",
            json!({"cursor": null, "limit": 100}),
            Continuation::Section {
                side,
                thread_id,
                request: message,
            },
        );
    }

    /// A deleted thread's id never returns: forget its ownership and state.
    fn forget_thread(&mut self, thread: &str) {
        self.threads.remove(thread);
        self.fresh.remove(thread);
        self.facade_loaded.remove(thread);
        self.deferred_attach.remove(thread);
        self.prediction_providers.remove(thread);
        self.facade_turns.remove(thread);
        self.remote_projects.forget_thread(thread);
        self.agent_thread_deleted(thread);
        self.cua_forget_thread(thread);
    }

    /// Facade threads keep their own copy of the section they are filed in.
    fn section_changed(&mut self, section_id: Value, section: Value) {
        if !section_id.is_string() {
            return;
        }
        for side in self.available_facades() {
            self.internal_request(
                side,
                SECTION_CHANGED_METHOD,
                json!({"sectionId": section_id, "section": section}),
                Continuation::Ignore,
            );
        }
    }

    /// Move the desktop's prewarmed, still-empty Codex thread to a facade under
    /// the same id, then run the requested turn there.
    fn adopt(&mut self, side: Side, thread: &str, turn: Value) {
        if !self.facade_available(side) {
            self.send_client(error(
                turn["id"].clone(),
                format!(
                    "{} is reconnecting; retry this request shortly",
                    side.service()
                ),
            ));
            return;
        }
        if !self.cua_catalog_ready() {
            self.request_cua_catalog();
            self.block(Block::CuaCatalog, turn);
            return;
        }
        let fresh = self
            .fresh
            .get(thread)
            .expect("fresh thread checked before adoption")
            .clone();
        let mut params = fresh.params;
        if side.is_acp() {
            let method = turn["method"].as_str().unwrap_or("turn/start");
            let mut overrides = fresh.permissions;
            remember_permissions(&mut overrides, &turn["params"]);
            let overrides = match crate::desktop::normalize(method, &overrides) {
                Ok((overrides, _warnings)) => overrides,
                Err(failure) => {
                    self.send_client(failure.response(turn["id"].clone()));
                    return;
                }
            };
            if let Some(policy) = overrides
                .get("sandboxPolicy")
                .filter(|value| !value.is_null())
            {
                if policy["type"] != "dangerFullAccess" {
                    self.send_client(error(
                        turn["id"].clone(),
                        "Local ACP chats require Full access",
                    ));
                    return;
                }
                params.as_object_mut().unwrap().remove("permissions");
                params["sandbox"] = json!("danger-full-access");
            } else if !explicit_sandbox_specified(&params) && fresh.effective_full_access {
                let effective_policy = params
                    .get("approvalPolicy")
                    .filter(|value| !value.is_null())
                    .or(fresh.effective_approval_policy.as_ref());
                if let Some(policy) = effective_policy
                    && !matches!(policy.as_str(), Some("never" | "on-request"))
                {
                    self.send_client(error(
                        turn["id"].clone(),
                        "Local ACP chats require Full access",
                    ));
                    return;
                }
                params["sandbox"] = json!("danger-full-access");
                if params.get("approvalPolicy").is_none_or(Value::is_null)
                    && let Some(policy) = fresh.effective_approval_policy
                {
                    params["approvalPolicy"] = policy;
                }
                if params.get("approvalsReviewer").is_none_or(Value::is_null)
                    && let Some(reviewer) = fresh.effective_approvals_reviewer
                    && matches!(
                        reviewer.as_str(),
                        Some("user" | "auto_review" | "guardian_subagent")
                    )
                {
                    params["approvalsReviewer"] = reviewer;
                }
            }
            for key in ["approvalPolicy", "approvalsReviewer"] {
                if let Some(value) = overrides.get(key).filter(|value| !value.is_null()) {
                    params[key] = value.clone();
                }
            }
            if !explicit_full_access(&params) {
                self.send_client(error(
                    turn["id"].clone(),
                    "Local ACP chats require Full access",
                ));
                return;
            }
        }
        if let Some(config) = params["config"].as_object_mut() {
            config.remove("mcp_servers.comradex_agents");
            config.remove("mcp_servers.claudex_agents");
        }
        if let Some(tools) = params["dynamicTools"].as_array_mut() {
            let known = crate::delegation::previous_dynamic_specs();
            tools.retain(|tool| !known.contains(tool));
        }
        let mut start = json!({"method":"thread/start","params":params});
        if let Err(failure) = self.prepare_agent_tools(side, &mut start) {
            self.send_client(error(turn["id"].clone(), failure.to_string()));
            return;
        }
        let mut cua_cfg = self.prepare_cua_tools(side, &mut start);
        if let Some(cfg) = cua_cfg.as_mut() {
            cfg.merge_params(&turn["params"]);
        }
        if let Some(cfg) = cua_cfg {
            self.cua_remember_thread(thread, Some(cfg), &json!({}));
        }
        let mut params = start["params"].clone();
        let model = selected_model(&turn["params"]);
        let model = self
            .acp_backend(side)
            .and_then(|agent| dedicated_model(&agent.agent.provider_id, model?))
            .or(model);
        params["model"] = json!(model);
        if let Some(agent) = self.acp_backend(side) {
            params["modelProvider"] = json!(agent.agent.provider_id);
        }
        if let Some(effort) = turn["params"].get("effort").filter(|v| !v.is_null()) {
            params["effort"] = effort.clone();
        }
        let thread_id = thread.to_owned();
        self.block_thread(&thread_id, Block::Adopt);
        self.internal_request(
            side,
            ADOPT_THREAD_METHOD,
            json!({"threadId": thread_id, "params": params, "metadata": {
                "projectId":fresh.metadata["projectId"],
                "gitInfo":fresh.metadata["gitInfo"],
                "daybreakEnabled":fresh.metadata["daybreakEnabled"]
            }}),
            Continuation::Adopt {
                thread_id: thread_id.clone(),
                turn,
            },
        );
    }

    fn start_merge(&mut self, client_id: Value, kind: MergeKind, params: Value) {
        let merge = self.next_merge;
        self.next_merge += 1;
        let mut codex_params = params.clone();
        let mut list_cursor = ListCursor::default();
        let codex_method = match kind {
            MergeKind::Models => "model/list",
            MergeKind::Loaded => "thread/loaded/list",
            MergeKind::Owners => "thread/attachmentOwner/list",
            MergeKind::Threads => "thread/list",
        };
        if matches!(kind, MergeKind::Threads) {
            // Local Codex rejects a nonempty `originators` filter; strip it for
            // the native query and apply it locally when merging results.
            if codex_params["originators"]
                .as_array()
                .is_some_and(|list| !list.is_empty())
            {
                codex_params.as_object_mut().unwrap().remove("originators");
            }
            if agents::shared_listing(&params) {
                codex_params.as_object_mut().unwrap().remove("cursor");
                codex_params["limit"] = json!(1000);
            } else if !params["cursor"].is_null() {
                list_cursor = match ListCursor::decode(&params["cursor"]) {
                    Ok(cursor) => cursor,
                    Err(_) => {
                        self.send_client(error(client_id, "Invalid thread-list cursor"));
                        return;
                    }
                };
                codex_params["cursor"] = list_cursor.codex.clone();
                if let Some(resume) = &list_cursor.resume {
                    codex_params["limit"] = json!(resume.native_limit);
                }
            }
        }
        let query = match kind {
            MergeKind::Models => None,
            MergeKind::Loaded => Some(("thread/loaded/list", json!({"limit": 1000}))),
            MergeKind::Owners => Some((
                "thread/attachmentOwner/list",
                claude_owner_query(&params, None),
            )),
            MergeKind::Threads => Some(("thread/list", claude_list_query(&params, None))),
        };
        let facades = if query.is_some() {
            self.available_facades()
        } else {
            vec![]
        };
        let pending_cloud = matches!(kind, MergeKind::Threads)
            && self
                .cloud
                .as_mut()
                .is_some_and(|cloud| cloud.refresh(&params, self.events.as_ref()));
        self.merges.insert(
            merge,
            Merge {
                client_id,
                kind,
                params,
                list_cursor,
                codex: None,
                codex_pages: vec![],
                codex_read_states: serde_json::Map::new(),
                facade_items: vec![],
                facade_read_states: serde_json::Map::new(),
                pending_facades: facades.iter().copied().collect(),
                pending_cloud,
            },
        );
        self.internal_request(
            Side::Codex,
            codex_method,
            codex_params,
            Continuation::Merge {
                merge,
                side: Side::Codex,
            },
        );
        if let Some((method, params)) = query {
            for side in facades {
                self.internal_request(
                    side,
                    method,
                    params.clone(),
                    Continuation::Merge { merge, side },
                );
            }
        }
    }

    fn merge_part(&mut self, merge: u64, side: Side, result: Result<Value, Value>) {
        let Some(state) = self.merges.get_mut(&merge) else {
            return;
        };
        let mut next_page = None;
        match (side, result) {
            (Side::Codex, Ok(mut page))
                if matches!(state.kind, MergeKind::Threads)
                    && agents::shared_listing(&state.params) =>
            {
                state
                    .codex_pages
                    .extend(page["data"].as_array().cloned().unwrap_or_default());
                if let Some(receipts) = page["readStates"].as_object_mut() {
                    state.codex_read_states.append(receipts);
                }
                if let Some(cursor) = page["nextCursor"].as_str() {
                    let mut query = state.params.clone();
                    if query["originators"]
                        .as_array()
                        .is_some_and(|list| !list.is_empty())
                    {
                        query.as_object_mut().unwrap().remove("originators");
                    }
                    query["limit"] = json!(1000);
                    query["cursor"] = json!(cursor);
                    next_page = Some(("thread/list", query));
                } else {
                    page["data"] = json!(std::mem::take(&mut state.codex_pages));
                    if !state.codex_read_states.is_empty() {
                        page["readStates"] =
                            Value::Object(std::mem::take(&mut state.codex_read_states));
                    }
                    state.codex = Some(Ok(page));
                }
            }
            (Side::Codex, result) => state.codex = Some(result),
            (side, Ok(page)) => {
                state.facade_items.extend(
                    page["data"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .cloned()
                        .map(|item| (side, item)),
                );
                if let Some(read_states) = page["readStates"].as_object() {
                    state.facade_read_states.extend(read_states.clone());
                }
                match page["nextCursor"].as_str() {
                    Some(cursor) => {
                        let cursor = json!(cursor);
                        next_page = Some(match state.kind {
                            MergeKind::Loaded => (
                                "thread/loaded/list",
                                json!({"limit": 1000, "cursor": cursor}),
                            ),
                            MergeKind::Owners => (
                                "thread/attachmentOwner/list",
                                claude_owner_query(&state.params, Some(cursor)),
                            ),
                            _ => (
                                "thread/list",
                                claude_list_query(&state.params, Some(cursor)),
                            ),
                        });
                    }
                    None => {
                        state.pending_facades.remove(&side);
                    }
                }
            }
            // A facade failure never hides the other backends.
            (side, Err(error)) => {
                note!("{} list failed: {error}", side.name());
                state.pending_facades.remove(&side);
            }
        }
        if let Some((method, query)) = next_page {
            self.internal_request(side, method, query, Continuation::Merge { merge, side });
        }
        self.finish_merges();
    }

    fn finish_merges(&mut self) {
        let models_ready = self.available_facades().into_iter().all(|side| {
            let facade = &self.facades[&side];
            facade.models.is_some() && !facade.models_in_flight
        }) && !self.local_provider_refreshing;
        let ready: Vec<u64> = self
            .merges
            .iter()
            .filter(|(_, m)| {
                m.codex.is_some()
                    && m.pending_facades.is_empty()
                    && !m.pending_cloud
                    && (!matches!(m.kind, MergeKind::Models) || models_ready)
            })
            .map(|(id, _)| *id)
            .collect();
        for merge in ready {
            let state = self.merges.remove(&merge).unwrap();
            let reply = self.merged(state);
            self.send_client(reply);
        }
    }

    fn merged(&mut self, mut state: Merge) -> Value {
        let mut result = match state.codex.unwrap() {
            Ok(result) => result,
            Err(error) => return json!({"id": state.client_id, "error": error}),
        };
        let last_page = result["nextCursor"].is_null();
        // Preserve backend order for ties and across pages of a section.
        state.facade_items.sort_by_key(|(side, _)| *side);
        match state.kind {
            MergeKind::Models => {
                if last_page && let Some(data) = result["data"].as_array_mut() {
                    let mut seen: HashSet<Value> =
                        data.iter().map(|model| model["id"].clone()).collect();
                    for side in self.available_facades() {
                        if let Some(models) = &self.facades[&side].models {
                            data.extend(
                                models
                                    .iter()
                                    .filter(|model| seen.insert(model["id"].clone()))
                                    .cloned(),
                            );
                        }
                    }
                    if let Some(cloud) = &self.cloud {
                        data.extend(
                            cloud
                                .models()
                                .filter(|model| seen.insert(model["id"].clone())),
                        );
                    }
                    if let Some(local_provider) = &self.local_provider {
                        self.local_provider_conflicts = local_provider
                            .config
                            .models
                            .iter()
                            .filter(|model| seen.contains(&json!(model.id)))
                            .map(|model| model.id.clone())
                            .collect();
                        data.extend(
                            local_provider
                                .config
                                .models
                                .iter()
                                .filter(|model| seen.insert(json!(model.id)))
                                .map(|model| {
                                    model.picker(
                                        &local_provider.config.name,
                                        local_provider.config.reasoning,
                                    )
                                }),
                        );
                    }
                }
            }
            MergeKind::Loaded => {
                if let Some(local_provider) = &self.local_provider
                    && let Some(data) = result["data"].as_array_mut()
                {
                    for id in data {
                        if let Some(native) = id.as_str() {
                            *id = json!(local_provider.public_id(native));
                        }
                    }
                }
                for (side, item) in &state.facade_items {
                    if let Some(id) = item.as_str() {
                        self.threads.insert(id.to_owned(), *side);
                    }
                }
                if last_page && let Some(data) = result["data"].as_array_mut() {
                    data.extend(state.facade_items.into_iter().map(|(_, item)| item));
                    if let Some(cloud) = &self.cloud {
                        data.extend(cloud.loaded());
                    }
                    let mut seen = HashSet::new();
                    data.retain(|id| seen.insert(id.to_string()));
                }
            }
            MergeKind::Owners => {
                for (side, owner) in &state.facade_items {
                    if let Some(id) = owner["threadId"].as_str() {
                        self.threads.insert(id.to_owned(), *side);
                    }
                }
                // Facade owners follow Codex's, like other combined lists.
                if last_page && let Some(data) = result["data"].as_array_mut() {
                    data.extend(state.facade_items.into_iter().map(|(_, item)| item));
                    let mut seen = HashSet::new();
                    data.retain(|owner| seen.insert(owner["threadId"].to_string()));
                }
            }
            MergeKind::Threads => {
                let field = sort_field(&state.params);
                let descending = descending(&state.params);
                // Codex orders a section by its own positions, which cannot
                // interleave with the facades': their members follow Codex's.
                let section_order = state.params["sortKey"] == "section_position";
                let data = result["data"].as_array().cloned().unwrap_or_default();
                // An adopted prewarm can still exist in Codex's metadata.
                // Its facade owns that id; never publish both copies or let the
                // Codex copy overwrite it when the desktop hydrates its list.
                for (side, thread) in &state.facade_items {
                    if let Some(id) = thread["id"].as_str() {
                        self.threads.insert(id.to_owned(), *side);
                    }
                }
                for item in &data {
                    if let Some(id) = list_thread(item)["id"].as_str() {
                        self.threads.entry(id.to_owned()).or_insert(Side::Codex);
                    }
                }
                // Each facade thread belongs to the page whose Codex sort
                // values bracket it, so cursors stay Codex-driven and stable.
                let end = if last_page {
                    None
                } else {
                    data.last().map(|item| sort_value(item, field))
                };
                let in_window = |value: i64| {
                    let after_previous = state.list_cursor.boundary.is_none_or(|boundary| {
                        if descending {
                            value < boundary
                        } else {
                            value > boundary
                        }
                    });
                    let before_end = end.is_none_or(|end| {
                        if descending {
                            value >= end
                        } else {
                            value <= end
                        }
                    });
                    after_previous && before_end
                };
                let originators = state.params["originators"]
                    .as_array()
                    .filter(|list| !list.is_empty());
                let mut merged: Vec<Value> = data
                    .into_iter()
                    .filter(|item| {
                        let thread = list_thread(item);
                        thread["id"]
                            .as_str()
                            .is_none_or(|id| self.threads.get(id) == Some(&Side::Codex))
                            && originators.is_none_or(|list| list.contains(&thread["originator"]))
                    })
                    .collect();
                for (_, thread) in state.facade_items {
                    let placed = if section_order {
                        last_page
                    } else {
                        in_window(sort_value(&thread, field))
                    };
                    if originators.is_none_or(|list| list.contains(&thread["originator"])) && placed
                    {
                        merged.push(thread);
                    }
                }
                if !section_order {
                    if let Some(cloud) = &self.cloud {
                        merged.extend(
                            cloud
                                .visible(&state.params)
                                .filter(|row| in_window(sort_value(row, field)))
                                .cloned(),
                        );
                    }
                    merged.sort_by_key(|item| {
                        let value = sort_value(item, field);
                        if descending { -value } else { value }
                    });
                }
                // Receipts come from each thread's own backend, for this page's
                // threads only. Null still means Codex's receipts are unavailable.
                if !state.facade_read_states.is_empty() || result["readStates"].is_object() {
                    let mut read_states = result["readStates"]
                        .as_object()
                        .cloned()
                        .unwrap_or_default();
                    for thread in &merged {
                        if let Some(id) = list_thread(thread)["id"].as_str()
                            && let Some(read_state) = state.facade_read_states.get(id)
                        {
                            read_states.insert(id.to_owned(), read_state.clone());
                        }
                    }
                    result["readStates"] = json!(read_states);
                }
                result["data"] = json!(merged);
                self.decorate_agent_listing(&state.params, &mut result);
                filter_thread_ids(&state.params, result["data"].as_array_mut().unwrap());
                let pagination = if agents::shared_listing(&state.params) {
                    agents::paginate_listing(&state.params, &mut result)
                } else {
                    state.list_cursor.paginate(&state.params, &mut result, end)
                };
                if let Err(failure) = pagination {
                    return error(state.client_id, failure.to_string());
                }
                if result["readStates"].is_object() {
                    let visible: HashSet<_> = result["data"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter_map(|row| list_thread(row)["id"].as_str())
                        .map(str::to_owned)
                        .collect();
                    result["readStates"]
                        .as_object_mut()
                        .unwrap()
                        .retain(|id, _| visible.contains(id));
                }
                if result.get("backwardsCursor").is_some() {
                    result["backwardsCursor"] = Value::Null;
                }
                if self.is_ios_remote_client() {
                    self.remote_projects
                        .normalize_thread_list(&state.params, &mut result);
                }
            }
        }
        json!({"id": state.client_id, "result": result})
    }

    fn backend_message(&mut self, side: Side, mut message: Value) {
        if side == Side::Codex {
            self.refresh_local_provider_routing();
        }
        if side == Side::Codex && !self.local_provider_incoming(&mut message) {
            return;
        }
        if self.search_notification(side, &message) {
            return;
        }
        let method = message["method"].as_str().map(str::to_owned);
        if side == Side::Codex && method.as_deref() == Some("project/changed") {
            let retired = self.remote_projects.invalidate();
            self.retire_remote_projects_refresh(retired);
        }
        if side == Side::Codex
            && (self.remote_control.is_some() || self.is_remote_client)
            && method.as_deref() == Some("remoteControl/status/changed")
        {
            return;
        }
        let id = message.get("id").cloned();
        match (method, id) {
            (None, Some(id)) => self.backend_response(side, id, message),
            (Some(method), Some(id)) => {
                if side == Side::Codex && self.cua_rewrite_codex_request(&mut message) {
                    self.send_client(message);
                    return;
                }
                self.learn(side, &message);
                if self.agent_dynamic_call(side, &message) || self.cua_dynamic_call(side, &message)
                {
                    return;
                }
                let thread = message["params"]["threadId"].as_str().map(str::to_owned);
                if let Some(prefix) = side.request_prefix() {
                    let request_id = format!("{prefix}{id}");
                    if let Some(thread) = &thread {
                        self.facade_requests
                            .insert(request_id.clone(), (side, thread.clone()));
                    }
                    message["id"] = json!(request_id);
                }
                if let Some(thread) = thread {
                    let wire_id = id_key(&message["id"]);
                    self.agent_server_request(&wire_id, &thread, &method, &message["params"]);
                    if self.serves_external
                        && let Some(owner) = self.external_owner(&thread)
                    {
                        message["params"]["comradexAgent"] = owner;
                    }
                }
                self.send_client(message);
            }
            (Some(method), None) => {
                if side == Side::Codex && self.cua_filter_codex_notification(&method, &mut message)
                {
                    return;
                }
                if side != Side::Codex && method == "thread/sample/textDelta" {
                    let req_key = id_key(&message["params"]["requestId"]);
                    if self
                        .forwarded
                        .get(&(side, req_key))
                        .is_some_and(|forwarded| forwarded.method == "thread/sample")
                    {
                        self.send_client(message);
                    }
                    return;
                }
                let ids = thread_ids(&message);
                if side != Side::Codex && ids.is_empty() {
                    // Facade-wide plugin events duplicate genuine Codex's own.
                    return;
                }
                if ids
                    .iter()
                    .any(|id| self.threads.get(id).is_some_and(|owner| *owner != side))
                {
                    // A thread that moved to a facade no longer belongs to Codex.
                    return;
                }
                if self.hold_or_suppress_agent_notification(side, &method, &message) {
                    return;
                }
                self.deliver_backend_notification(side, method, message);
            }
            (None, None) => {}
        }
    }

    fn deliver_backend_notification(&mut self, side: Side, method: String, mut message: Value) {
        let ids = thread_ids(&message);
        if ids
            .iter()
            .any(|id| self.threads.get(id).is_some_and(|owner| *owner != side))
        {
            // A thread that moved to a facade no longer belongs to Codex.
            return;
        }
        self.learn(side, &message);
        if method == "thread/deleted" {
            for id in &ids {
                self.forget_thread(id);
            }
        }
        if method == "thread/settings/updated"
            && let Some(thread) = message["params"]["threadId"].as_str()
            && let Some(cwd) = message["params"]["threadSettings"]["cwd"].as_str()
        {
            self.remote_projects
                .reconcile_authoritative_cwd(thread, cwd);
        }
        self.agent_notification(side, &message);
        self.decorate_agent_message(&mut message);
        if side == Side::Codex && method == "turn/started" {
            for id in &ids {
                self.fresh.remove(id);
            }
        }
        if method == "serverRequest/resolved"
            && let Some(request) = message["params"].get("requestId").cloned()
        {
            if let Some(prefix) = side.request_prefix() {
                let request_id = format!("{prefix}{request}");
                self.facade_requests.remove(&request_id);
                message["params"]["requestId"] = json!(request_id);
            }
            self.agent_server_request_resolved(&id_key(&message["params"]["requestId"]));
        }
        if side != Side::Codex
            && let Some(thread) = message["params"]["threadId"].as_str()
        {
            match method.as_str() {
                "turn/started" => {
                    self.facade_turns
                        .insert(thread.to_owned(), message["params"]["turn"].clone());
                }
                "turn/completed" => {
                    let prev = self.facade_turns.remove(thread);
                    let turn_id = message["params"]["turn"]["id"]
                        .as_str()
                        .or_else(|| prev.as_ref().and_then(|t| t["id"].as_str()))
                        .map(str::to_owned);
                    let hook = if message["params"]["turn"]["status"] == "interrupted" {
                        "Interrupt"
                    } else {
                        "Stop"
                    };
                    self.cua_turn_ended(thread, hook, turn_id.as_deref());
                }
                _ => {}
            }
        }
        if self.serves_external
            && method == crate::agent_approvals::REVIEWED
            && let Some(thread) = message["params"]["threadId"].as_str()
            && let Some(owner) = self.external_owner(thread)
        {
            message["params"]["comradexAgent"] = owner;
        }
        for outgoing in self.expand_wake_item_notification(&method, message) {
            self.send_client(outgoing);
        }
    }

    fn learn(&mut self, side: Side, message: &Value) {
        for id in thread_ids(message) {
            self.threads.entry(id).or_insert(side);
        }
    }

    fn backend_response(&mut self, side: Side, id: Value, mut message: Value) {
        let result = match message.get("error") {
            Some(error) => Err(error.clone()),
            None => Ok(message["result"].clone()),
        };
        if let Ok(result) = &result {
            self.remember_agent_snapshot(result);
        }
        if let Some(key) = id.as_str() {
            if self
                .internal
                .get(key)
                .is_some_and(|(owner, _)| *owner == side)
            {
                let (_, continuation) = self.internal.remove(key).unwrap();
                self.continue_with(side, continuation, result);
                return;
            }
            if key.starts_with(INTERNAL_ID) {
                // Retired internal request (e.g. timed-out project/list); never leak to client.
                return;
            }
        }
        let forwarded = self.forwarded.remove(&(side, id_key(&id)));
        if let Some(forwarded) = &forwarded {
            if side == Side::Codex
                && let Ok(result) = &result
            {
                self.remember_local_provider_result(forwarded, result);
                self.normalize_local_provider_history(forwarded, &mut message["result"]);
                if forwarded.method == "initialize" && self.local_provider.is_some() {
                    self.internal_request(
                        Side::Codex,
                        "config/read",
                        json!({"includeLayers":false,"cwd":null}),
                        Continuation::LocalProviderDefaults,
                    );
                }
            }
            if side == Side::Codex
                && result.is_ok()
                && forwarded.method == "thread/settings/update"
                && let Some(fresh) = forwarded.params["threadId"]
                    .as_str()
                    .and_then(|thread| self.fresh.get_mut(thread))
            {
                remember_permissions(&mut fresh.permissions, &forwarded.params);
                if let Some(settings) = forwarded.params.as_object() {
                    for (key, value) in settings {
                        if key != "threadId" {
                            fresh.settings[key] = value.clone();
                        }
                    }
                }
            }
            if result.is_ok()
                && matches!(
                    forwarded.method.as_str(),
                    "thread/unsubscribe" | "thread/archive"
                )
                && let Some(thread) = forwarded.params["threadId"].as_str()
            {
                self.facade_loaded.remove(thread);
                self.agent_thread_unloaded(thread);
                self.cua_close_shadow(thread);
                // Its later turn events no longer reach this connection.
                self.facade_turns.remove(thread);
            }
            if side == Side::Codex
                && result.is_ok()
                && matches!(
                    forwarded.method.as_str(),
                    "config/mcpServer/reload" | "plugin/install" | "plugin/uninstall"
                )
            {
                self.refresh_cua_catalog();
            }
            if result.is_ok()
                && forwarded.method == "thread/delete"
                && let Some(thread) = forwarded.params["threadId"].as_str()
            {
                self.forget_thread(thread);
            }
            if let Ok(result) = &result
                && matches!(
                    forwarded.method.as_str(),
                    "thread/settings/update" | "turn/start"
                )
                && let Some(thread) = forwarded.params["threadId"].as_str()
                && let Some(cwd) = result["thread"]["cwd"]
                    .as_str()
                    .or_else(|| result["threadSettings"]["cwd"].as_str())
                    .or_else(|| forwarded.params["cwd"].as_str())
            {
                self.remote_projects
                    .reconcile_authoritative_cwd(thread, cwd);
            }
            if side == Side::Codex
                && result.is_ok()
                && matches!(
                    forwarded.method.as_str(),
                    "project/create" | "project/update" | "project/delete" | "project/import"
                )
            {
                let retired = self.remote_projects.invalidate();
                self.retire_remote_projects_refresh(retired);
            }
            if self.is_ios_remote_client()
                && side == Side::Codex
                && forwarded.method == "thread/list"
                && message["result"].is_object()
            {
                self.remote_projects
                    .normalize_thread_list(&forwarded.params, &mut message["result"]);
            }
            if side == Side::Codex
                && let Ok(result) = &result
            {
                match forwarded.method.as_str() {
                    "threadSection/update" => self.section_changed(
                        result["section"]["id"].clone(),
                        result["section"].clone(),
                    ),
                    "threadSection/delete" => {
                        self.section_changed(forwarded.params["sectionId"].clone(), Value::Null)
                    }
                    _ => {}
                }
            }
            if let Ok(result) = &result
                && forwarded.method == "thread/resume"
            {
                self.restore_active_turn(side, result);
            }
            if result
                .as_ref()
                .is_ok_and(|result| result["turn"]["status"] == "inProgress")
                && matches!(
                    forwarded.method.as_str(),
                    "turn/start" | "thread/queue/start"
                )
            {
                self.agent_notification(side,&json!({"method":"turn/started","params":{"threadId":forwarded.params["threadId"],"turn":message["result"]["turn"]}}));
            }
            if side != Side::Codex && forwarded.method == "model/list" {
                let complete_catalog = forwarded.params["cursor"].is_null()
                    && message
                        .pointer("/result/nextCursor")
                        .is_none_or(Value::is_null);
                if let Some(models) = message
                    .pointer_mut("/result/data")
                    .and_then(Value::as_array_mut)
                {
                    models.retain(|model| self.selectable_model(side, model));
                    if side == Side::Claude {
                        if complete_catalog {
                            self.known_claude_models.clear();
                        }
                        for model in models.iter() {
                            if let Some(id) = model["id"].as_str() {
                                self.known_claude_models.insert(id.to_owned());
                            }
                        }
                    }
                    if let Some(config) = self
                        .acp_backend(side)
                        .filter(|agent| !agent.uses_qualified_models())
                    {
                        let exact_default = models
                            .iter()
                            .any(|model| model["id"] == config.agent.model.as_str());
                        let mut marked_default = false;
                        for model in models {
                            let is_default = if exact_default {
                                model["id"] == config.agent.model.as_str()
                            } else if !marked_default
                                && model["id"].as_str().is_some_and(|id| {
                                    crate::local_acp::matches_pattern(&config.agent.model, id)
                                })
                            {
                                marked_default = true;
                                true
                            } else {
                                false
                            };
                            model["isDefault"] = json!(is_default);
                        }
                    }
                }
            }
            self.decorate_agent_pages(&forwarded.method, &forwarded.params, &mut message);
            if side == Side::Claude
                && forwarded.method == "thread/resume"
                && message["result"]["claudexPredictionFork"] == true
                && let Some(thread) = message["result"]["thread"]["id"].as_str()
                && let Some(provider) = message["result"]["modelProvider"].as_str()
            {
                self.prediction_providers
                    .insert(thread.into(), provider.into());
                // The unmodified desktop gates composer predictions on this
                // top-level field. Keep the actual model, nested thread provider,
                // persisted metadata and backend routing unchanged.
                message["result"]["modelProvider"] = json!("openai");
            }
        }
        if side != Side::Codex
            && let (Some(forwarded), Err(error)) = (&forwarded, &result)
        {
            note!("{} {} failed: {error}", side.name(), forwarded.method);
        }
        if let Some(forwarded) = forwarded
            && let Ok(result) = &result
            && let Some(thread) = result["thread"]["id"].as_str()
        {
            if let Some(scope) = &forwarded.delegation_scope {
                self.agents.scopes.insert(scope.clone(), thread.to_owned());
                self.agents.attached.insert(thread.to_owned());
            }
            if side != Side::Codex
                && matches!(forwarded.method.as_str(), "thread/start" | "thread/resume")
            {
                self.cua_remember_thread(thread, forwarded.cua_config, result);
            }
            if side != Side::Codex && forwarded.method == "thread/resume" {
                if result["thread"]["status"]["type"] == "active" {
                    self.deferred_attach.insert(thread.to_owned());
                    self.cua_mark_deferred_attach(thread);
                } else {
                    self.deferred_attach.remove(thread);
                    self.cua_take_deferred_attach(thread);
                    self.internal_request(
                        side,
                        "claudex/delegation/attach",
                        json!({"threadId":thread}),
                        Continuation::AttachDelegation {
                            thread_id: thread.to_owned(),
                            request: None,
                        },
                    );
                    self.cua_attach_tools(side, thread, None);
                }
            }
            self.threads.insert(thread.to_owned(), side);
            if forwarded.method == "thread/start" {
                if self.is_ios_remote_client() {
                    self.remote_projects
                        .remember_session_start(&forwarded.params, &result["thread"]);
                }
                self.flush_held_agent_notifications_for_thread(side, thread);
            }
            if matches!(forwarded.method.as_str(), "thread/resume" | "thread/read")
                && let Some(cwd) = result["thread"]["cwd"].as_str()
            {
                self.remote_projects
                    .reconcile_authoritative_cwd(thread, cwd);
            }
            if side != Side::Codex
                && matches!(forwarded.method.as_str(), "thread/start" | "thread/resume")
            {
                self.facade_loaded.insert(thread.to_owned());
            }
            if forwarded.method == "thread/start"
                || (forwarded.method == "thread/resume" && forwarded.params["threadId"] == thread)
            {
                self.restore_parent_wakes(thread, result["thread"]["status"]["type"] == "active");
            }
            if side == Side::Codex && forwarded.method == "thread/start" {
                let effective_full_access = result["sandbox"]["type"] == "dangerFullAccess"
                    && result["activePermissionProfile"].is_null();
                let effective_approval_policy = result
                    .get("approvalPolicy")
                    .filter(|value| !value.is_null())
                    .cloned();
                let effective_approvals_reviewer = result
                    .get("approvalsReviewer")
                    .filter(|value| !value.is_null())
                    .cloned();
                self.fresh.insert(
                    thread.to_owned(),
                    FreshThread {
                        params: forwarded.params,
                        metadata: result["thread"].clone(),
                        permissions: json!({}),
                        settings: json!({}),
                        effective_full_access,
                        effective_approval_policy,
                        effective_approvals_reviewer,
                    },
                );
            } else if side == Side::Codex
                && forwarded.method == "thread/metadata/update"
                && let Some(fresh) = self.fresh.get_mut(thread)
            {
                fresh.metadata = result["thread"].clone();
            }
        }
        self.decorate_agent_message(&mut message);
        self.send_client(message);
    }

    fn continue_with(
        &mut self,
        side: Side,
        continuation: Continuation,
        result: Result<Value, Value>,
    ) {
        match continuation {
            Continuation::Ignore => {}
            Continuation::LocalProviderDefaults => {
                if let Ok(result) = result {
                    self.codex_provider = result["config"]["model_provider"]
                        .as_str()
                        .unwrap_or("openai")
                        .into();
                }
            }
            Continuation::LocalProviderList { mut request } => match result {
                Ok(result) => {
                    self.codex_provider = result["config"]["model_provider"]
                        .as_str()
                        .unwrap_or("openai")
                        .into();
                    request["params"]["modelProviders"] =
                        json!([self.codex_provider, crate::local_provider::PROVIDER]);
                    self.dispatch(request);
                }
                Err(e) => self.send_client(json!({"id":request["id"],"error":e})),
            },
            Continuation::LocalProviderProbe { thread_id, request } => {
                self.local_provider_probe_received(thread_id, request, result)
            }
            Continuation::LocalProviderStart { replacement } => {
                self.local_provider_start_received(replacement, result)
            }
            Continuation::LocalProviderSettings { replacement } => match result {
                Ok(_) => self.local_provider_restore_metadata(replacement),
                Err(e) => self.local_provider_replacement_failed(replacement, e),
            },
            Continuation::LocalProviderMetadata { mut replacement } => match result {
                Ok(result) => {
                    if result["thread"].is_object() {
                        replacement.started.as_mut().unwrap()["thread"] = result["thread"].clone();
                    }
                    self.local_provider_replacement_ready(replacement);
                }
                Err(e) => self.local_provider_replacement_failed(replacement, e),
            },
            Continuation::Probe {
                thread_id,
                request,
                remaining,
            } => {
                let blocked = thread_id.clone();
                match result {
                    Ok(_) => {
                        self.threads.insert(thread_id, side);
                        self.dispatch(request);
                    }
                    Err(failure)
                        if failure["code"] == -32602
                            && failure["message"]
                                .as_str()
                                .is_some_and(|m| m.starts_with("Thread not found:")) =>
                    {
                        self.probe_thread(thread_id, request, remaining);
                        return;
                    }
                    Err(failure) => self.send_client(json!({"id":request["id"],"error":failure})),
                }
                self.unblock_thread(&blocked, Block::Probe);
            }
            Continuation::FacadeModels => {
                let updated: Option<Vec<Value>> = match result {
                    Ok(result) => Some(
                        result["data"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter(|entry| self.selectable_model(side, entry))
                            .map(|model| {
                                let mut model = model.clone();
                                model["isDefault"] = json!(false);
                                if let Some(agent) = self
                                    .acp_backend(side)
                                    .filter(|agent| agent.uses_qualified_models())
                                {
                                    let id = format!(
                                        "acp:{}/{}",
                                        agent.agent.provider_id,
                                        model["id"].as_str().unwrap_or_default()
                                    );
                                    if let Some(name) = model["displayName"].as_str() {
                                        model["displayName"] = json!(format!(
                                            "{name} · {}",
                                            agent.agent.provider_name
                                        ));
                                    }
                                    model["id"] = json!(id);
                                    model["model"] = json!(id);
                                }
                                model
                            })
                            .collect(),
                    ),
                    Err(error) => {
                        note!("{} model catalog failed: {error}", side.name());
                        None
                    }
                };
                if let Some(models) = updated {
                    if side == Side::Claude {
                        self.known_claude_models.clear();
                        for model in &models {
                            if let Some(id) = model["id"].as_str() {
                                self.known_claude_models.insert(id.to_owned());
                            }
                        }
                    }
                    let facade = self.facades.get_mut(&side).unwrap();
                    facade.models = Some(models);
                    facade.models_in_flight = false;
                } else {
                    let facade = self.facades.get_mut(&side).unwrap();
                    if facade.models.is_none() {
                        facade.models = Some(vec![]);
                    }
                    facade.models_in_flight = false;
                }
                self.finish_merges();
                if side == Side::Claude {
                    self.unblock(Block::Models);
                }
            }
            Continuation::Adopt { thread_id, turn } => {
                let blocked = thread_id.clone();
                match result {
                    Ok(adopted) => {
                        self.remember_agent_snapshot(&adopted);
                        self.cua_remember_thread(&thread_id, None, &adopted);
                        self.fresh.remove(&thread_id);
                        self.threads.insert(thread_id.clone(), side);
                        self.facade_loaded.insert(thread_id.clone());
                        self.forward(side, turn);
                        self.internal_request(
                            Side::Codex,
                            "thread/unsubscribe",
                            json!({"threadId": thread_id}),
                            Continuation::Ignore,
                        );
                    }
                    Err(failure) => {
                        self.send_client(json!({"id": turn["id"], "error": failure}));
                    }
                }
                self.unblock_thread(&blocked, Block::Adopt);
            }
            Continuation::Resume { thread_id, request } => {
                let blocked = thread_id.clone();
                match result {
                    Ok(resumed) => {
                        self.remember_agent_snapshot(&resumed);
                        if side != Side::Codex {
                            self.cua_remember_thread(&thread_id, None, &resumed);
                        }
                        self.restore_active_turn(side, &resumed);
                        self.facade_loaded.insert(thread_id.clone());
                        if side != Side::Codex {
                            if resumed["thread"]["status"]["type"] == "active" {
                                self.deferred_attach.insert(thread_id.clone());
                                self.cua_mark_deferred_attach(&thread_id);
                            } else if matches!(
                                request["method"].as_str(),
                                Some("turn/start" | "thread/queue/start")
                            ) {
                                self.deferred_attach.remove(&thread_id);
                                self.cua_mark_deferred_attach(&thread_id);
                                self.internal_request(
                                    side,
                                    "claudex/delegation/attach",
                                    json!({"threadId": thread_id}),
                                    Continuation::AttachDelegation {
                                        thread_id: blocked,
                                        request: Some(request),
                                    },
                                );
                                return;
                            } else {
                                self.deferred_attach.insert(thread_id.clone());
                                self.cua_mark_deferred_attach(&thread_id);
                            }
                        }
                        self.forward(side, request);
                    }
                    Err(failure) => self.send_client(json!({"id":request["id"],"error":failure})),
                }
                self.unblock_thread(&blocked, Block::Resume);
            }
            Continuation::AttachDelegation { thread_id, request } => {
                if let Err(error) = result {
                    note!(
                        "{} claudex/delegation/attach failed for {thread_id}: {error}",
                        side.name()
                    );
                }
                if let Some(request) = request {
                    if self.cua_take_deferred_attach(&thread_id)
                        && self.cua_attach_tools(side, &thread_id, Some(request.clone()))
                    {
                        return;
                    }
                    self.forward(side, request);
                    self.unblock_thread(&thread_id, Block::Resume);
                }
            }
            Continuation::ReadImage {
                target,
                mut request,
                index,
                failure,
            } => {
                let thread = request["params"]["threadId"].as_str().map(str::to_owned);
                let image = result.ok().and_then(|result| {
                    let encoded = result["dataBase64"].as_str()?;
                    if encoded.len() > MAX_INLINED_IMAGES {
                        return None;
                    }
                    let bytes = STANDARD.decode(encoded).ok()?;
                    if bytes.len() > crate::translate::MAX_LOCAL_IMAGE_BYTES {
                        return None;
                    }
                    let mime = crate::translate::image_mime(&bytes).ok()?;
                    Some(image_url(mime, &bytes))
                });
                if let Some(url) = image {
                    let params = &mut request["params"];
                    inline_image(&mut params["input"][index], url);
                    if let Err(failure) = inline_local_images(params) {
                        self.read_image(target, request, failure);
                        return;
                    }
                    self.forward(target, request);
                } else {
                    self.send_client(error(request["id"].clone(), failure));
                }
                if let Some(thread) = thread {
                    self.unblock_thread(&thread, Block::Image);
                }
            }
            Continuation::Section {
                side,
                thread_id,
                mut request,
            } => {
                let wanted = request["params"]["sectionId"]
                    .as_str()
                    .unwrap_or("")
                    .to_owned();
                match result {
                    Ok(page) => {
                        let section = page["data"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .find(|section| section["id"] == wanted.as_str())
                            .cloned();
                        match (section, page["nextCursor"].as_str()) {
                            (Some(section), _) => {
                                request["params"]["claudexSection"] = section;
                                self.forward(side, request);
                            }
                            (None, Some(cursor)) => {
                                // The thread stays blocked while the next page is read.
                                self.internal_request(
                                    Side::Codex,
                                    "threadSection/list",
                                    json!({"cursor": cursor, "limit": 100}),
                                    Continuation::Section {
                                        side,
                                        thread_id,
                                        request,
                                    },
                                );
                                return;
                            }
                            (None, None) => self.send_client(error(
                                request["id"].clone(),
                                format!("section {wanted} does not exist"),
                            )),
                        }
                    }
                    Err(failure) => self.send_client(json!({"id":request["id"],"error":failure})),
                }
                self.unblock_thread(&thread_id, Block::Section);
            }
            Continuation::StartDefault { mut request } => {
                match result {
                    Ok(result) => match result["config"]["model"].as_str() {
                        Some(model) if request["params"].is_object() => {
                            request["params"]["model"] = json!(model);
                            self.dispatch(request);
                        }
                        _ => self.forward(Side::Codex, request),
                    },
                    Err(failure) => self.send_client(json!({"id":request["id"],"error":failure})),
                }
                self.unblock(Block::DefaultModel);
            }
            Continuation::AcpStartConfig { side, request } => match result {
                Ok(result) => {
                    let config = &result["config"];
                    let full_access = config["sandbox_mode"] == "danger-full-access"
                        && config["default_permissions"].is_null();
                    let approval_policy_ok = if !request["params"]["approvalPolicy"].is_null()
                        || config["approval_policy"].is_null()
                    {
                        Ok(None)
                    } else if let Some(policy) = config["approval_policy"].as_str()
                        && matches!(policy, "never" | "on-request")
                    {
                        Ok(Some(policy.to_owned()))
                    } else {
                        Err(())
                    };
                    if let (true, Ok(approval_policy)) = (full_access, approval_policy_ok) {
                        let approvals_reviewer =
                            if !request["params"]["approvalsReviewer"].is_null() {
                                None
                            } else {
                                config["approvals_reviewer"]
                                    .as_str()
                                    .filter(|r| {
                                        matches!(*r, "user" | "auto_review" | "guardian_subagent")
                                    })
                                    .map(str::to_owned)
                            };
                        self.internal_request(
                            Side::Codex,
                            "configRequirements/read",
                            json!({}),
                            Continuation::AcpStartRequirements {
                                side,
                                request,
                                approval_policy,
                                approvals_reviewer,
                            },
                        );
                    } else {
                        self.send_client(error(
                            request["id"].clone(),
                            "Local ACP chats require Full access",
                        ));
                        self.unblock(Block::AcpPermissions);
                    }
                }
                Err(_) => {
                    self.send_client(error(
                        request["id"].clone(),
                        "Local ACP chats require Full access",
                    ));
                    self.unblock(Block::AcpPermissions);
                }
            },
            Continuation::AcpStartRequirements {
                side,
                mut request,
                approval_policy,
                approvals_reviewer,
            } => {
                let allowed = match result {
                    Ok(result) => {
                        let reqs = &result["requirements"];
                        if reqs.is_null() {
                            true
                        } else {
                            match &reqs["allowedSandboxModes"] {
                                Value::Null => true,
                                Value::Array(modes) => {
                                    modes.iter().any(|mode| mode == "danger-full-access")
                                }
                                _ => false,
                            }
                        }
                    }
                    Err(_) => false,
                };
                if allowed {
                    if let Some(params) = request["params"].as_object_mut() {
                        params.insert("sandbox".into(), json!("danger-full-access"));
                        if let Some(policy) = approval_policy {
                            params.insert("approvalPolicy".into(), json!(policy));
                        }
                        if let Some(reviewer) = approvals_reviewer {
                            params.insert("approvalsReviewer".into(), json!(reviewer));
                        }
                    }
                    self.forward(side, request);
                } else {
                    self.send_client(error(
                        request["id"].clone(),
                        "Local ACP chats require Full access",
                    ));
                }
                self.unblock(Block::AcpPermissions);
            }
            Continuation::Merge { merge, side } => self.merge_part(merge, side, result),
            Continuation::RemoteProjects { generation } => {
                match self.remote_projects.handle_project_page(generation, result) {
                    remote_projects::PageOutcome::Stale => {}
                    remote_projects::PageOutcome::NextPage { generation, cursor } => {
                        if let Some(req_id) = self.internal_request_tracked(
                            Side::Codex,
                            "project/list",
                            json!({"cursor": cursor, "limit": 100}),
                            Continuation::RemoteProjects { generation },
                        ) {
                            self.remote_projects
                                .set_in_flight_request_id(generation, req_id);
                        }
                    }
                    remote_projects::PageOutcome::Done(waiters) => {
                        self.schedule_remote_project_waiters(waiters);
                    }
                }
            }
            Continuation::RemoteCwdCheck {
                thread_id,
                mut request,
            } => {
                if let Ok(read_result) = result
                    && let Some(real_cwd) = read_result["thread"]["cwd"].as_str()
                {
                    self.remote_projects.apply_authoritative_recovery(
                        &thread_id,
                        real_cwd,
                        read_result["thread"]["path"].as_str(),
                        read_result["thread"]["createdAt"].as_i64(),
                        &mut request["params"],
                    );
                }
                self.continue_route_by_thread(side, &thread_id, request);
                self.unblock_thread(&thread_id, Block::RemoteCwdCheck);
            }
            Continuation::Search(key) => self.search_response(key, side, result),
            Continuation::Delegation { side, step } => self.agent_continue(side, step, result),
            Continuation::Cua(step) => self.cua_continue(side, step, result),
        }
    }

    /// Fail pending work for the disconnected facade without changing ownership.
    fn facade_failed(&mut self, side: Side) {
        let facade = self.facades.get_mut(&side).unwrap();
        if facade.sender.take().is_none() {
            return;
        }
        *facade = Facade::default();
        note!("lost the {} facade connection", side.name());
        self.agent_backend_failed(side);
        self.cua_facade_failed(side);
        self.facade_loaded
            .retain(|thread| self.threads.get(thread) != Some(&side));
        let failed: Vec<(Side, String)> = self
            .forwarded
            .keys()
            .filter(|(owner, _)| *owner == side)
            .cloned()
            .collect();
        for key in failed {
            self.forwarded.remove(&key);
            if let Ok(id) = serde_json::from_str::<Value>(&key.1) {
                self.send_client(error(id, format!("{} disconnected", side.service())));
            }
        }
        let pending: Vec<String> = self
            .internal
            .iter()
            .filter(|(_, (owner, _))| *owner == side)
            .map(|(id, _)| id.clone())
            .collect();
        let failure =
            json!({"code": -32000, "message": format!("{} disconnected", side.service())});
        for id in pending {
            let (_, continuation) = self.internal.remove(&id).unwrap();
            self.continue_with(side, continuation, Err(failure.clone()));
        }
        self.finish_merges();
        // The facade ends its turns on shutdown, but that notification cannot
        // reach the desktop once the connection is gone, and a crash sends none.
        // Its saved record marks the same turns interrupted when it restarts.
        let requests: Vec<String> = self
            .facade_requests
            .iter()
            .filter(|(_, (owner, _))| *owner == side)
            .map(|(id, _)| id.clone())
            .collect();
        for request_id in requests {
            let (_, thread_id) = self.facade_requests.remove(&request_id).unwrap();
            self.agent_server_request_resolved(&id_key(&json!(request_id)));
            self.send_client(json!({"method":"serverRequest/resolved",
                "params":{"threadId":thread_id,"requestId":request_id}}));
        }
        let completed_at = crate::protocol::now();
        let threads: Vec<String> = self
            .facade_turns
            .keys()
            .filter(|&thread| self.threads.get(thread) == Some(&side))
            .cloned()
            .collect();
        for thread_id in threads {
            let mut turn = self.facade_turns.remove(&thread_id).unwrap();
            self.cua_turn_ended(&thread_id, "Interrupt", turn["id"].as_str());
            self.agent_thread_disconnected(&thread_id);
            turn["status"] = json!("interrupted");
            turn["error"] = json!({"message":format!("{} stopped while this turn was running", side.service()),
                "codexErrorInfo":null,"additionalDetails":null,"misalignment":null});
            // Items already streamed to the desktop stay as they are.
            turn["items"] = json!([]);
            turn["itemsView"] = json!("notLoaded");
            turn["completedAt"] = json!(completed_at);
            if let Some(started_at) = turn["startedAt"].as_u64() {
                turn["durationMs"] = json!(completed_at.saturating_sub(started_at) * 1000);
            }
            self.send_client(
                json!({"method":"turn/completed","params":{"threadId":thread_id,"turn":turn}}),
            );
            self.send_client(json!({"method":"thread/status/changed",
                "params":{"threadId":thread_id,"status":{"type":"idle"}}}));
        }
    }

    fn facade_connected(&mut self, side: Side, sender: mpsc::Sender<Value>) {
        note!("reconnected to {}", side.name());
        let facade = self.facades.get_mut(&side).unwrap();
        facade.sender = Some(sender);
        if let Some(params) = self.initialize_params.clone() {
            facade.initialized = true;
            self.internal_request(side, "initialize", params, Continuation::Ignore);
            self.send_backend(side, json!({"method":"initialized","params":{}}));
            self.request_facade_models(side);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| (*arg).to_owned()).collect()
    }

    #[test]
    fn recognizes_desktop_stdio_and_default_ssh_proxy_launches() {
        assert!(is_app_server_launch(&strings(&[
            "-c",
            "features.code_mode_host=true",
            "app-server",
            "--analytics-default-enabled",
            "-c",
            "chatgpt_base_url=\"x\"",
            "--plugin-mcp-launch-cwd",
            "unified-computer-use@openai-bundled",
            "cua_repl",
            "/home/test/.codex",
            "--mcp-launch-cwd",
            "node_repl",
            "/Applications/ChatGPT.app/Contents/Resources/cua_node/bin/node_repl",
            "/home/test/.codex",
        ])));
        assert!(is_app_server_launch(&strings(&["app-server"])));
        assert!(is_app_server_launch(&strings(&["app-server", "proxy"])));
        for other in [
            vec!["--version"],
            vec!["exec", "hi"],
            vec!["app-server", "proxy", "--sock", "/custom.sock"],
            vec!["app-server", "--listen", "ws://127.0.0.1:1"],
            vec!["app-server", "--mcp-launch-cwd", "node_repl", "/bin/node"],
            vec![
                "app-server",
                "--plugin-mcp-launch-cwd",
                "plugin",
                "server",
                "--listen",
            ],
            vec!["app-server", "generate-json-schema", "--out", "x"],
            vec!["-c"],
        ] {
            assert!(!is_app_server_launch(&strings(&other)), "{other:?}");
        }
    }

    #[test]
    fn cursors_round_trip_and_pass_foreign_cursors_through() {
        let cursor = ListCursor {
            codex: json!("codex-page-2"),
            boundary: Some(17),
            resume: None,
        };
        let decoded = ListCursor::decode(&json!(cursor.encode())).unwrap();
        assert_eq!(decoded.codex, "codex-page-2");
        assert_eq!(decoded.boundary, Some(17));
        let raw = ListCursor::decode(&json!("raw")).unwrap();
        assert_eq!(raw.codex, "raw");
        assert_eq!(raw.boundary, None);
    }

    #[tokio::test]
    async fn failed_ownership_probe_never_forwards_a_turn_to_codex() {
        let (client, mut replies) = mpsc::channel(16);
        let (codex, mut codex_requests) = mpsc::channel(16);
        let (claude, mut claude_requests) = mpsc::channel(16);
        let mut router = Router::new(
            client,
            codex,
            HashMap::from([(
                Side::Claude,
                Facade {
                    sender: Some(claude),
                    ..Facade::default()
                },
            )]),
            Vec::new(),
        );
        router.client_message(json!({"id":0,"method":"initialize","params":{}}));
        assert_eq!(codex_requests.recv().await.unwrap()["method"], "initialize");
        assert_eq!(
            claude_requests.recv().await.unwrap()["method"],
            "initialize"
        );
        router.client_message(json!({"id":1,"method":"turn/start","params":{
            "threadId":"unknown-owner","input":[{"type":"text","text":"first message","text_elements":[]}]}}));
        assert_eq!(
            claude_requests.recv().await.unwrap()["method"],
            "thread/read"
        );
        router.facade_failed(Side::Claude);
        let failure = replies.recv().await.unwrap();
        assert_eq!(failure["id"], 1);
        assert_eq!(failure["error"]["code"], -32000);
        assert!(
            codex_requests.try_recv().is_err(),
            "Ownership failure forwarded a turn to Codex"
        );
        assert!(!router.threads.contains_key("unknown-owner"));
    }

    #[tokio::test]
    async fn a_pending_facade_round_trip_holds_only_its_own_thread() {
        let (client, _replies) = mpsc::channel(16);
        let (codex, mut codex_requests) = mpsc::channel(16);
        let (claude, mut claude_requests) = mpsc::channel(16);
        let mut router = Router::new(
            client,
            codex,
            HashMap::from([(
                Side::Claude,
                Facade {
                    sender: Some(claude),
                    ..Facade::default()
                },
            )]),
            Vec::new(),
        );
        router.client_message(json!({"id":0,"method":"initialize","params":{}}));
        assert_eq!(codex_requests.recv().await.unwrap()["method"], "initialize");
        assert_eq!(
            claude_requests.recv().await.unwrap()["method"],
            "initialize"
        );
        router.client_message(json!({"id":1,"method":"turn/start","params":{
            "threadId":"slow","input":[{"type":"text","text":"first","text_elements":[]}]}}));
        let probe = claude_requests.recv().await.unwrap();
        assert_eq!(probe["method"], "thread/read");
        router.client_message(json!({"id":2,"method":"thread/read","params":{"threadId":"slow"}}));
        // A slow facade must not hold up genuine Codex or other chats.
        router.client_message(json!({"id":3,"method":"config/read","params":{}}));
        assert_eq!(codex_requests.try_recv().unwrap()["id"], 3);
        router.client_message(json!({"id":4,"method":"thread/read","params":{"threadId":"other"}}));
        assert_eq!(
            claude_requests.try_recv().unwrap()["params"]["threadId"],
            "other"
        );
        assert!(claude_requests.try_recv().is_err());
        router.backend_message(
            Side::Claude,
            json!({"id":probe["id"],"error":{"code":-32602,"message":"Thread not found: slow"}}),
        );
        // The thread's own requests then follow in their original order.
        assert_eq!(codex_requests.try_recv().unwrap()["id"], 1);
        assert_eq!(codex_requests.try_recv().unwrap()["id"], 2);
    }

    #[tokio::test]
    async fn control_lane_interrupt_bypasses_global_block_and_queued_turns() {
        let (client, _replies) = mpsc::channel(16);
        let (codex, mut codex_requests) = mpsc::channel(16);
        let (claude, mut claude_requests) = mpsc::channel(16);
        let mut router = Router::new(
            client,
            codex,
            HashMap::from([(
                Side::Claude,
                Facade {
                    sender: Some(claude),
                    initialized: true,
                    ..Facade::default()
                },
            )]),
            Vec::new(),
        );
        router.threads.insert("t-claude".into(), Side::Claude);
        router.facade_loaded.insert("t-claude".into());
        router.threads.insert("t-codex".into(), Side::Codex);
        // Simulate a slow global catalog block holding normal turns.
        router.blocked = Some(Block::Models);
        router.client_message(json!({
            "id": 10,
            "method": "turn/start",
            "params": {"threadId": "t-codex", "input": [{"type": "text", "text": "slow", "text_elements": []}]}
        }));
        assert!(
            codex_requests.try_recv().is_err(),
            "normal turn must wait while blocked"
        );

        // Control-lane turn/interrupt for known threads must bypass the block immediately.
        router.client_message(json!({
            "id": 11,
            "method": "turn/interrupt",
            "params": {"threadId": "t-codex", "turnId": "turn-1"}
        }));
        let forwarded_codex = codex_requests.try_recv().unwrap();
        assert_eq!(forwarded_codex["method"], "turn/interrupt");
        assert_eq!(forwarded_codex["id"], 11);

        router.client_message(json!({
            "id": 12,
            "method": "turn/interrupt",
            "params": {"threadId": "t-claude", "turnId": "turn-2"}
        }));
        let forwarded_claude = claude_requests.try_recv().unwrap();
        assert_eq!(forwarded_claude["method"], "turn/interrupt");
        assert_eq!(forwarded_claude["id"], 12);
    }

    fn acp_router_fixture() -> (
        Router,
        mpsc::Receiver<Value>,
        mpsc::Receiver<Value>,
        mpsc::Receiver<Value>,
    ) {
        let (client, replies) = mpsc::channel(16);
        let (codex, mut codex_requests) = mpsc::channel(16);
        let (acp, acp_requests) = mpsc::channel(16);
        let mut router = Router::new(
            client,
            codex,
            HashMap::from([(
                Side::Acp(0),
                Facade {
                    sender: Some(acp),
                    initialized: true,
                    models: Some(vec![json!({"id": "gemini-4-neon"})]),
                    ..Facade::default()
                },
            )]),
            vec![HostedAcp::local(crate::local_acp::LocalAcp {
                executable: PathBuf::from("agy"),
                args: Vec::new(),
                provider_id: "agy".into(),
                provider_name: "Antigravity".into(),
                model: "gemini-4-neon".into(),
                include_models: Vec::new(),
                initialize_timeout_seconds: 60,
                paused: false,
            })],
        );
        router.known_claude_models.clear();
        // Mark the CUA catalog check complete so thread/start forwards immediately.
        router.request_cua_catalog();
        let cua_status = codex_requests.try_recv().unwrap();
        assert_eq!(cua_status["method"], "mcpServerStatus/list");
        router.backend_message(
            Side::Codex,
            json!({"id": cua_status["id"], "result": {"data": [], "nextCursor": null}}),
        );
        (router, replies, codex_requests, acp_requests)
    }

    #[tokio::test]
    async fn acp_thread_start_without_sandbox_resolves_full_access_from_config_and_requirements() {
        let (mut router, mut replies, mut codex_requests, mut acp_requests) = acp_router_fixture();
        router.client_message(json!({
            "id": 21,
            "method": "thread/start",
            "params": {"model": "gemini-4-neon", "cwd": "/tmp/project"}
        }));
        // Subsequent requests must wait behind Block::AcpPermissions in order.
        router.client_message(json!({
            "id": 22,
            "method": "config/read",
            "params": {}
        }));
        let cfg = codex_requests.try_recv().unwrap();
        assert_eq!(cfg["method"], "config/read");
        assert_eq!(cfg["params"]["cwd"], "/tmp/project");
        assert!(codex_requests.try_recv().is_err());
        assert!(acp_requests.try_recv().is_err());

        router.backend_message(
            Side::Codex,
            json!({
                "id": cfg["id"],
                "result": {
                    "config": {
                        "sandbox_mode": "danger-full-access",
                        "approval_policy": "never",
                        "approvals_reviewer": "user"
                    }
                }
            }),
        );
        let reqs = codex_requests.try_recv().unwrap();
        assert_eq!(reqs["method"], "configRequirements/read");
        assert!(acp_requests.try_recv().is_err());

        router.backend_message(
            Side::Codex,
            json!({
                "id": reqs["id"],
                "result": {
                    "requirements": {
                        "allowedSandboxModes": ["workspace-write", "danger-full-access"]
                    }
                }
            }),
        );
        let forwarded = acp_requests.try_recv().unwrap();
        assert_eq!(forwarded["method"], "thread/start");
        assert_eq!(forwarded["params"]["sandbox"], "danger-full-access");
        assert_eq!(forwarded["params"]["approvalPolicy"], "never");
        assert_eq!(forwarded["params"]["approvalsReviewer"], "user");
        // Queued request drains only after Block::AcpPermissions unblocks.
        let queued = codex_requests.try_recv().unwrap();
        assert_eq!(queued["id"], 22);
        assert!(replies.try_recv().is_err());
    }

    #[tokio::test]
    async fn acp_thread_start_without_sandbox_rejects_managed_restrictions_profiles_and_untrusted()
    {
        // 1. Managed configRequirements disallowing danger-full-access
        let (mut router, mut replies, mut codex_requests, mut acp_requests) = acp_router_fixture();
        router.client_message(json!({
            "id": 31,
            "method": "thread/start",
            "params": {"model": "gemini-4-neon", "cwd": "/tmp/project"}
        }));
        let cfg = codex_requests.try_recv().unwrap();
        router.backend_message(
            Side::Codex,
            json!({"id": cfg["id"], "result": {"config": {"sandbox_mode": "danger-full-access"}}}),
        );
        let reqs = codex_requests.try_recv().unwrap();
        assert_eq!(reqs["method"], "configRequirements/read");
        router.backend_message(
            Side::Codex,
            json!({"id": reqs["id"], "result": {"requirements": {"allowedSandboxModes": ["workspace-write"]}}}),
        );
        let err = replies.try_recv().unwrap();
        assert_eq!(err["id"], 31);
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Full access")
        );
        assert!(acp_requests.try_recv().is_err());

        // 2. Named default_permissions profile active (fail-closed)
        router.client_message(json!({
            "id": 32,
            "method": "thread/start",
            "params": {"model": "gemini-4-neon", "cwd": "/tmp/project"}
        }));
        let cfg = codex_requests.try_recv().unwrap();
        router.backend_message(
            Side::Codex,
            json!({
                "id": cfg["id"],
                "result": {
                    "config": {
                        "sandbox_mode": "danger-full-access",
                        "default_permissions": "restricted-profile"
                    }
                }
            }),
        );
        let err = replies.try_recv().unwrap();
        assert_eq!(err["id"], 32);
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Full access")
        );

        // 3. Untrusted approval policy (fail-closed)
        router.client_message(json!({
            "id": 33,
            "method": "thread/start",
            "params": {"model": "gemini-4-neon", "cwd": "/tmp/project"}
        }));
        let cfg = codex_requests.try_recv().unwrap();
        router.backend_message(
            Side::Codex,
            json!({
                "id": cfg["id"],
                "result": {
                    "config": {
                        "sandbox_mode": "danger-full-access",
                        "approval_policy": "untrusted"
                    }
                }
            }),
        );
        let err = replies.try_recv().unwrap();
        assert_eq!(err["id"], 33);
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Full access")
        );
        assert!(acp_requests.try_recv().is_err());
    }

    #[tokio::test]
    async fn acp_thread_start_without_sandbox_rejects_non_full_access_config() {
        let (mut router, mut replies, mut codex_requests, mut acp_requests) = acp_router_fixture();
        router.client_message(json!({
            "id": 22,
            "method": "thread/start",
            "params": {"model": "gemini-4-neon", "cwd": "/tmp/project"}
        }));
        let cfg = codex_requests.try_recv().unwrap();
        assert_eq!(cfg["method"], "config/read");
        router.backend_message(
            Side::Codex,
            json!({
                "id": cfg["id"],
                "result": {
                    "config": {"sandbox_mode": "workspace-write"}
                }
            }),
        );
        let err = replies.try_recv().unwrap();
        assert_eq!(err["id"], 22);
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Full access")
        );
        assert!(acp_requests.try_recv().is_err());
    }

    #[tokio::test]
    async fn acp_thread_start_with_explicit_workspace_write_rejects_without_config_read() {
        let (mut router, mut replies, mut codex_requests, mut acp_requests) = acp_router_fixture();
        router.client_message(json!({
            "id": 23,
            "method": "thread/start",
            "params": {
                "model": "gemini-4-neon",
                "cwd": "/tmp/project",
                "sandbox": "workspace-write"
            }
        }));
        let err = replies.try_recv().unwrap();
        assert_eq!(err["id"], 23);
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Full access")
        );
        assert!(codex_requests.try_recv().is_err());
        assert!(acp_requests.try_recv().is_err());
    }

    #[tokio::test]
    async fn acp_adopt_uses_codex_effective_full_access_when_prewarm_omitted_sandbox() {
        let (mut router, mut replies, mut codex_requests, mut acp_requests) = acp_router_fixture();
        // Prewarm a Codex thread with omitted sandbox.
        router.client_message(json!({
            "id": 40,
            "method": "thread/start",
            "params": {"model": "gpt-5.4", "cwd": "/tmp/project"}
        }));
        let start = codex_requests.try_recv().unwrap();
        assert_eq!(start["method"], "thread/start");
        router.backend_message(
            Side::Codex,
            json!({
                "id": start["id"],
                "result": {
                    "thread": {"id": "t-prewarm"},
                    "sandbox": {"type": "dangerFullAccess"},
                    "approvalPolicy": "never",
                    "approvalsReviewer": "user",
                    "activePermissionProfile": null
                }
            }),
        );
        let _ = replies.try_recv().unwrap();

        // Turn starts with an ACP model on that prewarmed thread -> adopts cleanly.
        router.client_message(json!({
            "id": 41,
            "method": "turn/start",
            "params": {
                "threadId": "t-prewarm",
                "model": "gemini-4-neon",
                "input": [{"type": "text", "text": "hi", "text_elements": []}]
            }
        }));
        let adopt = acp_requests.try_recv().unwrap();
        assert_eq!(adopt["method"], ADOPT_THREAD_METHOD);
        assert_eq!(adopt["params"]["params"]["sandbox"], "danger-full-access");
        assert_eq!(adopt["params"]["params"]["approvalPolicy"], "never");
    }

    #[tokio::test]
    async fn remote_client_rejects_remote_control_management_and_suppresses_status() {
        let (mut router, mut replies, mut codex_requests, _acp_requests) = acp_router_fixture();
        router.is_remote_client = true;

        router.client_message(json!({
            "id": 50,
            "method": "remoteControl/enable",
            "params": {}
        }));
        let err = replies.try_recv().unwrap();
        assert_eq!(err["id"], 50);
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap()
                .contains("only available from Desktop")
        );
        assert!(codex_requests.try_recv().is_err());

        router.backend_message(
            Side::Codex,
            json!({"method": "remoteControl/status/changed", "params": {"enabled": true}}),
        );
        assert!(replies.try_recv().is_err());
    }

    #[tokio::test]
    async fn remote_client_thread_list_normalizes_worktrees_and_unregistered_cwds() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let repo = root.join("Code/comradex");
        let wt_gitdir = repo.join(".git/worktrees/c66d");
        std::fs::create_dir_all(&wt_gitdir).unwrap();
        std::fs::write(wt_gitdir.join("commondir"), "../..\n").unwrap();

        let worktree = root.join("Code/.worktrees/codex/c66d/comradex");
        std::fs::create_dir_all(&worktree).unwrap();
        std::fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", wt_gitdir.display()),
        )
        .unwrap();

        let scratch = root.join("Scratch/Codex/2026-12-18/how-can-i-fix-this-on");
        std::fs::create_dir_all(&scratch).unwrap();

        let (mut router, mut replies, mut codex_requests, mut acp_requests) = acp_router_fixture();
        router.is_remote_client = true;
        router.initialize_params =
            Some(json!({"clientInfo": {"name": "codex_chatgpt_ios_remote", "version": "1.0"}}));
        router.remote_projects.set_home_for_test(root.clone());

        router.client_message(json!({
            "id": 60,
            "method": "thread/list",
            "params": {"limit": 50}
        }));

        // Router fetches project/list (including pagination) before forwarding thread/list.
        let proj_page1 = codex_requests.try_recv().unwrap();
        assert_eq!(proj_page1["method"], "project/list");
        assert!(acp_requests.try_recv().is_err());

        router.backend_message(
            Side::Codex,
            json!({
                "id": proj_page1["id"],
                "result": {
                    "data": [{"id": "p1", "name": "other", "roots": [{"path": root.join("Code/other")}]}],
                    "nextCursor": "page-2"
                }
            }),
        );
        let proj_page2 = codex_requests.try_recv().unwrap();
        assert_eq!(proj_page2["method"], "project/list");
        assert_eq!(proj_page2["params"]["cursor"], "page-2");

        router.backend_message(
            Side::Codex,
            json!({
                "id": proj_page2["id"],
                "result": {
                    "data": [{"id": "p2", "name": "comradex", "roots": [{"path": &repo}]}],
                    "nextCursor": null
                }
            }),
        );

        let codex_list = codex_requests.try_recv().unwrap();
        assert_eq!(codex_list["method"], "thread/list");
        let acp_list = acp_requests.try_recv().unwrap();
        assert_eq!(acp_list["method"], "thread/list");

        router.backend_message(
            Side::Codex,
            json!({
                "id": codex_list["id"],
                "result": {
                    "data": [
                        {"id": "t-codex-wt", "cwd": &worktree, "createdAt": 1797724800, "updatedAt": 1797724800},
                        {"id": "t-codex-scratch", "cwd": &scratch, "createdAt": 1797638400, "updatedAt": 1797638400}
                    ],
                    "nextCursor": null
                }
            }),
        );
        router.backend_message(
            Side::Acp(0),
            json!({
                "id": acp_list["id"],
                "result": {
                    "data": [
                        {"id": "t-acp-wt", "cwd": &worktree, "createdAt": 1797724700, "updatedAt": 1797724700}
                    ],
                    "nextCursor": null
                }
            }),
        );

        let list_reply = replies.try_recv().unwrap();
        assert_eq!(list_reply["id"], 60);
        let rows = list_reply["result"]["data"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        let by_id: HashMap<&str, &str> = rows
            .iter()
            .map(|r| (r["id"].as_str().unwrap(), r["cwd"].as_str().unwrap()))
            .collect();
        let repo_str = repo.to_string_lossy();
        assert_eq!(by_id["t-codex-wt"], repo_str);
        assert_eq!(by_id["t-acp-wt"], repo_str);
        assert!(
            remote_projects::is_default_projectless_path(by_id["t-codex-scratch"]),
            "expected default projectless cwd, got {}",
            by_id["t-codex-scratch"]
        );

        // Echoing the rewritten display cwd on thread/resume strips cwd so the backend keeps the real worktree cwd.
        router.client_message(json!({
            "id": 61,
            "method": "thread/resume",
            "params": {"threadId": "t-codex-wt", "cwd": &*repo_str}
        }));
        let resume_req = codex_requests.try_recv().unwrap();
        assert_eq!(resume_req["method"], "thread/resume");
        assert!(resume_req["params"].get("cwd").is_none());
    }

    #[tokio::test]
    async fn remote_client_thread_list_falls_back_when_project_list_unsupported() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let repo = root.join("Code/comradex");
        let wt_gitdir = repo.join(".git/worktrees/c66d");
        std::fs::create_dir_all(&wt_gitdir).unwrap();
        std::fs::write(wt_gitdir.join("commondir"), "../..\n").unwrap();
        let worktree = root.join("Code/.worktrees/codex/c66d/comradex");
        std::fs::create_dir_all(&worktree).unwrap();
        std::fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", wt_gitdir.display()),
        )
        .unwrap();
        let other_dir = root.join("Notes");
        std::fs::create_dir_all(&other_dir).unwrap();

        let (mut router, mut replies, mut codex_requests, mut acp_requests) = acp_router_fixture();
        router.is_remote_client = true;
        router.initialize_params =
            Some(json!({"clientInfo": {"name": "codex_chatgpt_ios_remote", "version": "1.0"}}));

        router.client_message(json!({
            "id": 70,
            "method": "thread/list",
            "params": {"limit": 50}
        }));
        let proj = codex_requests.try_recv().unwrap();
        assert_eq!(proj["method"], "project/list");
        router.backend_message(
            Side::Codex,
            json!({
                "id": proj["id"],
                "error": {"code": -32601, "message": "Method not found"}
            }),
        );

        let codex_list = codex_requests.try_recv().unwrap();
        let acp_list = acp_requests.try_recv().unwrap();
        router.backend_message(
            Side::Codex,
            json!({
                "id": codex_list["id"],
                "result": {
                    "data": [
                        {"id": "t-wt", "cwd": &worktree, "createdAt": 100, "updatedAt": 100},
                        {"id": "t-notes", "cwd": &other_dir, "createdAt": 90, "updatedAt": 90}
                    ],
                    "nextCursor": null
                }
            }),
        );
        router.backend_message(
            Side::Acp(0),
            json!({"id": acp_list["id"], "result": {"data": [], "nextCursor": null}}),
        );

        let reply = replies.try_recv().unwrap();
        let rows = reply["result"]["data"].as_array().unwrap();
        assert_eq!(rows[0]["cwd"], json!(repo.to_string_lossy()));
        assert_eq!(rows[1]["cwd"], json!(other_dir.to_string_lossy()));

        // Second thread/list does NOT retry project/list after -32601.
        router.client_message(json!({
            "id": 71,
            "method": "thread/list",
            "params": {"limit": 50}
        }));
        let next_req = codex_requests.try_recv().unwrap();
        assert_eq!(next_req["method"], "thread/list");
    }

    #[tokio::test]
    async fn desktop_client_thread_list_does_not_rewrite_cwds_or_query_projects() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let repo = root.join("Code/comradex");
        let wt_gitdir = repo.join(".git/worktrees/c66d");
        std::fs::create_dir_all(&wt_gitdir).unwrap();
        std::fs::write(wt_gitdir.join("commondir"), "../..\n").unwrap();
        let worktree = root.join("Code/.worktrees/codex/c66d/comradex");
        std::fs::create_dir_all(&worktree).unwrap();
        std::fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", wt_gitdir.display()),
        )
        .unwrap();

        let (mut router, mut replies, mut codex_requests, mut acp_requests) = acp_router_fixture();
        assert!(!router.is_remote_client);

        router.client_message(json!({
            "id": 80,
            "method": "thread/list",
            "params": {"limit": 50}
        }));
        let codex_list = codex_requests.try_recv().unwrap();
        assert_eq!(codex_list["method"], "thread/list");
        let acp_list = acp_requests.try_recv().unwrap();
        router.backend_message(
            Side::Codex,
            json!({
                "id": codex_list["id"],
                "result": {
                    "data": [{"id": "t-wt", "cwd": &worktree, "createdAt": 100, "updatedAt": 100}],
                    "nextCursor": null
                }
            }),
        );
        router.backend_message(
            Side::Acp(0),
            json!({"id": acp_list["id"], "result": {"data": [], "nextCursor": null}}),
        );

        let reply = replies.try_recv().unwrap();
        assert_eq!(
            reply["result"]["data"][0]["cwd"],
            json!(worktree.to_string_lossy())
        );
    }

    #[tokio::test]
    async fn remote_client_codex_only_thread_list_and_added_folder_work() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let repo = root.join("Code/comradex");
        let wt_gitdir = repo.join(".git/worktrees/c66d");
        std::fs::create_dir_all(&wt_gitdir).unwrap();
        std::fs::write(wt_gitdir.join("commondir"), "../..\n").unwrap();
        let worktree = root.join("Code/.worktrees/codex/c66d/comradex");
        std::fs::create_dir_all(&worktree).unwrap();
        std::fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", wt_gitdir.display()),
        )
        .unwrap();
        let added = root.join("Code/added-from-mobile");
        std::fs::create_dir_all(&added).unwrap();

        let (client_tx, mut replies) = mpsc::channel(64);
        let (codex_tx, mut codex_requests) = mpsc::channel(64);
        let mut router = Router::new(client_tx, codex_tx, HashMap::new(), vec![]);
        router.is_remote_client = true;
        router.initialize_params =
            Some(json!({"clientInfo": {"name": "codex_chatgpt_ios_remote", "version": "1.0"}}));
        router.remote_projects.set_home_for_test(root.clone());

        // Start a chat in a folder added on mobile (not in project/list).
        router.client_message(json!({
            "id": 90,
            "method": "thread/start",
            "params": {"model": "gpt-5.4", "cwd": &added}
        }));
        let start_req = codex_requests.try_recv().unwrap();
        assert_eq!(start_req["method"], "thread/start");
        router.backend_message(
            Side::Codex,
            json!({
                "id": start_req["id"],
                "result": {"thread": {"id": "t-added", "cwd": &added}}
            }),
        );
        let _ = replies.try_recv().unwrap();

        // Codex-only thread/list (no facades) still fetches project/list and normalizes response.
        router.client_message(json!({
            "id": 91,
            "method": "thread/list",
            "params": {"limit": 50}
        }));
        let proj = codex_requests.try_recv().unwrap();
        assert_eq!(proj["method"], "project/list");
        router.backend_message(
            Side::Codex,
            json!({
                "id": proj["id"],
                "result": {
                    "data": [{"id": "p1", "name": "comradex", "roots": [{"path": &repo}]}],
                    "nextCursor": null
                }
            }),
        );
        let list_req = codex_requests.try_recv().unwrap();
        assert_eq!(list_req["method"], "thread/list");
        router.backend_message(
            Side::Codex,
            json!({
                "id": list_req["id"],
                "result": {
                    "data": [
                        {"id": "t-wt", "cwd": &worktree, "createdAt": 1797724800},
                        {"id": "t-added", "cwd": &added, "createdAt": 1797724800},
                        {"id": "t-junk", "cwd": "/private/tmp", "createdAt": 1797724800}
                    ],
                    "nextCursor": null
                }
            }),
        );
        let reply = replies.try_recv().unwrap();
        let rows = reply["result"]["data"].as_array().unwrap();
        assert_eq!(rows[0]["cwd"], json!(repo.to_string_lossy()));
        assert_eq!(rows[1]["cwd"], json!(added.to_string_lossy()));
        assert!(remote_projects::is_default_projectless_path(
            rows[2]["cwd"].as_str().unwrap()
        ));
    }

    #[tokio::test]
    async fn non_ios_remote_client_retains_native_cwds_and_skips_project_list() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let scratch = root.join("Scratch/Codex/2026-12-18/test");
        std::fs::create_dir_all(&scratch).unwrap();

        let (client_tx, mut replies) = mpsc::channel(64);
        let (codex_tx, mut codex_requests) = mpsc::channel(64);
        let mut router = Router::new(client_tx, codex_tx, HashMap::new(), vec![]);
        router.is_remote_client = true;
        router.initialize_params =
            Some(json!({"clientInfo": {"name": "backend_srv_sync", "version": "1.0"}}));

        router.client_message(json!({
            "id": 100,
            "method": "thread/list",
            "params": {"limit": 50}
        }));
        let list_req = codex_requests.try_recv().unwrap();
        assert_eq!(list_req["method"], "thread/list");
        router.backend_message(
            Side::Codex,
            json!({
                "id": list_req["id"],
                "result": {"data": [{"id": "t1", "cwd": &scratch}], "nextCursor": null}
            }),
        );
        let reply = replies.try_recv().unwrap();
        assert_eq!(
            reply["result"]["data"][0]["cwd"],
            json!(scratch.to_string_lossy())
        );
    }

    #[tokio::test]
    async fn ios_project_refresh_coalesces_lists_unblocks_unrelated_traffic_and_times_out() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let repo = root.join("Code/comradex");
        let wt_gitdir = repo.join(".git/worktrees/c66d");
        std::fs::create_dir_all(&wt_gitdir).unwrap();
        std::fs::write(wt_gitdir.join("commondir"), "../..\n").unwrap();
        let worktree = root.join("Code/.worktrees/codex/c66d/comradex");
        std::fs::create_dir_all(&worktree).unwrap();
        std::fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", wt_gitdir.display()),
        )
        .unwrap();

        let (client_tx, mut replies) = mpsc::channel(64);
        let (codex_tx, mut codex_requests) = mpsc::channel(64);
        let mut router = Router::new(client_tx, codex_tx, HashMap::new(), vec![]);
        router.is_remote_client = true;
        router.initialize_params =
            Some(json!({"clientInfo": {"name": "codex_chatgpt_ios_remote", "version": "1.0"}}));
        router.remote_projects.set_home_for_test(root.clone());

        // Two concurrent thread/list requests coalesce onto one project/list fetch.
        router.client_message(json!({"id": 110, "method": "thread/list", "params": {"limit": 10}}));
        router.client_message(json!({"id": 111, "method": "thread/list", "params": {"limit": 10}}));
        let proj = codex_requests.try_recv().unwrap();
        assert_eq!(proj["method"], "project/list");
        assert!(codex_requests.try_recv().is_err());

        // Unrelated traffic flows through immediately while project/list is hung!
        router.client_message(
            json!({"id": 112, "method": "thread/read", "params": {"threadId": "t-other"}}),
        );
        let read_req = codex_requests.try_recv().unwrap();
        assert_eq!(read_req["method"], "thread/read");
        assert_eq!(read_req["id"], 112);

        // Expire refresh deadline and tick: both queued lists dispatch with fallback,
        // and the timed-out internal project/list entry is retired from `router.internal`.
        router.remote_projects.expire_in_flight_for_test();
        router.remote_projects_tick();
        assert!(router.internal.is_empty());
        let list1 = codex_requests.try_recv().unwrap();
        let list2 = codex_requests.try_recv().unwrap();
        assert_eq!(list1["method"], "thread/list");
        assert_eq!(list2["method"], "thread/list");

        // Late reply for timed-out project/list is dropped (neither commits nor leaks to client).
        router.backend_message(
            Side::Codex,
            json!({
                "id": proj["id"],
                "result": {"data": [{"id": "p1", "roots": [{"path": &repo}]}], "nextCursor": null}
            }),
        );
        assert!(replies.try_recv().is_err());

        // Fallback still collapses linked worktrees to main repo.
        router.backend_message(
            Side::Codex,
            json!({
                "id": list1["id"],
                "result": {"data": [{"id": "t-wt", "cwd": &worktree}], "nextCursor": null}
            }),
        );
        let reply1 = replies.try_recv().unwrap();
        assert_eq!(reply1["id"], 110);
        assert_eq!(
            reply1["result"]["data"][0]["cwd"],
            json!(repo.to_string_lossy())
        );
    }

    #[tokio::test]
    async fn ios_project_changed_invalidates_and_explicit_cwd_filter_is_preserved() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let repo = root.join("Code/comradex");
        let wt_gitdir = repo.join(".git/worktrees/c66d");
        std::fs::create_dir_all(&wt_gitdir).unwrap();
        std::fs::write(wt_gitdir.join("commondir"), "../..\n").unwrap();
        let worktree = root.join("Code/.worktrees/codex/c66d/comradex");
        std::fs::create_dir_all(&worktree).unwrap();
        std::fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", wt_gitdir.display()),
        )
        .unwrap();

        let (client_tx, mut replies) = mpsc::channel(64);
        let (codex_tx, mut codex_requests) = mpsc::channel(64);
        let mut router = Router::new(client_tx, codex_tx, HashMap::new(), vec![]);
        router.is_remote_client = true;
        router.initialize_params =
            Some(json!({"clientInfo": {"name": "codex_chatgpt_ios_remote", "version": "1.0"}}));
        router.remote_projects.set_home_for_test(root.clone());

        // Explicit cwd filter skips project/list and keeps returned cwd in caller's namespace.
        router.client_message(json!({
            "id": 120,
            "method": "thread/list",
            "params": {"cwd": &worktree, "limit": 10}
        }));
        let filtered_req = codex_requests.try_recv().unwrap();
        assert_eq!(filtered_req["method"], "thread/list");
        router.backend_message(
            Side::Codex,
            json!({
                "id": filtered_req["id"],
                "result": {"data": [{"id": "t-wt", "cwd": &worktree}], "nextCursor": null}
            }),
        );
        let filtered_reply = replies.try_recv().unwrap();
        assert_eq!(
            filtered_reply["result"]["data"][0]["cwd"],
            json!(worktree.to_string_lossy())
        );

        // Unfiltered list triggers project/list, then project/changed invalidates it.
        router.client_message(json!({"id": 121, "method": "thread/list", "params": {"limit": 10}}));
        let proj1 = codex_requests.try_recv().unwrap();
        assert_eq!(proj1["method"], "project/list");
        router.backend_message(
            Side::Codex,
            json!({
                "id": proj1["id"],
                "result": {"data": [{"id": "p1", "roots": [{"path": &repo}]}], "nextCursor": null}
            }),
        );
        let _ = codex_requests.try_recv().unwrap(); // thread/list

        router.backend_message(
            Side::Codex,
            json!({"method": "project/changed", "params": {}}),
        );
        let _ = replies.try_recv().unwrap(); // forwarded project/changed

        router.client_message(json!({"id": 122, "method": "thread/list", "params": {"limit": 10}}));
        let proj2 = codex_requests.try_recv().unwrap();
        assert_eq!(proj2["method"], "project/list");
    }

    #[tokio::test]
    async fn ios_cold_daemon_recovers_worktree_alias_via_authoritative_read_and_reconciles_settings_move()
     {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let repo = root.join("Code/comradex");
        let other = root.join("Code/other");
        std::fs::create_dir_all(&other).unwrap();
        let wt_gitdir = repo.join(".git/worktrees/c66d");
        std::fs::create_dir_all(&wt_gitdir).unwrap();
        std::fs::write(wt_gitdir.join("commondir"), "../..\n").unwrap();
        let worktree = root.join("Code/.worktrees/codex/c66d/comradex");
        std::fs::create_dir_all(&worktree).unwrap();
        std::fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", wt_gitdir.display()),
        )
        .unwrap();

        let (client_tx, mut replies) = mpsc::channel(64);
        let (codex_tx, mut codex_requests) = mpsc::channel(64);
        let mut router = Router::new(client_tx, codex_tx, HashMap::new(), vec![]);
        router.is_remote_client = true;
        router.initialize_params =
            Some(json!({"clientInfo": {"name": "codex_chatgpt_ios_remote", "version": "1.0"}}));
        router.remote_projects.set_home_for_test(root.clone());

        // Cold daemon (no prior thread/list, no project/list): iOS resumes worktree thread echoing main repo cwd.
        router.client_message(json!({
            "id": 130,
            "method": "thread/resume",
            "params": {"threadId": "t-wt", "cwd": &repo}
        }));
        let auth_read = codex_requests.try_recv().unwrap();
        assert_eq!(auth_read["method"], "thread/read");
        assert_eq!(auth_read["params"]["threadId"], "t-wt");
        assert_eq!(auth_read["params"]["includeTurns"], false);

        // Unrelated thread traffic proceeds immediately while t-wt is checking authoritative cwd.
        router.client_message(json!({
            "id": 131,
            "method": "thread/read",
            "params": {"threadId": "t-other"}
        }));
        let other_read = codex_requests.try_recv().unwrap();
        assert_eq!(other_read["id"], 131);

        // Backend returns authoritative worktree cwd -> echoed main repo cwd is stripped on resume.
        router.backend_message(
            Side::Codex,
            json!({
                "id": auth_read["id"],
                "result": {"thread": {"id": "t-wt", "cwd": &worktree, "createdAt": 1797724800}}
            }),
        );
        let resume_req = codex_requests.try_recv().unwrap();
        assert_eq!(resume_req["method"], "thread/resume");
        assert_eq!(resume_req["id"], 130);
        assert!(resume_req["params"].get("cwd").is_none());

        // Explicit settings move to `other` reconciles and clears the stale worktree alias.
        router.client_message(json!({
            "id": 132,
            "method": "thread/settings/update",
            "params": {"threadId": "t-wt", "cwd": &other}
        }));
        let settings_req = codex_requests.try_recv().unwrap();
        assert_eq!(settings_req["method"], "thread/settings/update");
        assert_eq!(
            settings_req["params"]["cwd"],
            json!(other.to_string_lossy())
        );
        router.backend_message(
            Side::Codex,
            json!({
                "id": settings_req["id"],
                "result": {"thread": {"id": "t-wt", "cwd": &other}}
            }),
        );
        let _ = replies.try_recv().unwrap();

        // Later turn explicitly targeting `repo` triggers authoritative read (cache cleared),
        // sees real cwd is `other` (not a worktree of `repo`), and preserves `repo`!
        router.client_message(json!({
            "id": 133,
            "method": "turn/start",
            "params": {"threadId": "t-wt", "cwd": &repo, "input": []}
        }));
        let recheck = codex_requests.try_recv().unwrap();
        assert_eq!(recheck["method"], "thread/read");
        router.backend_message(
            Side::Codex,
            json!({
                "id": recheck["id"],
                "result": {"thread": {"id": "t-wt", "cwd": &other, "createdAt": 1797724800}}
            }),
        );
        let turn_req = codex_requests.try_recv().unwrap();
        assert_eq!(turn_req["method"], "turn/start");
        assert_eq!(turn_req["params"]["cwd"], json!(repo.to_string_lossy()));
    }
}
