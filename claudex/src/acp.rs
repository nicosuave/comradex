//! Agent Client Protocol (v1) agents behind the Claude control contract.
//!
//! The server drives every backend with Claude stream-json frames: user prompts,
//! permission and MCP control requests, replay acknowledgements and a terminal
//! `result`. This module speaks ACP to the agent and keeps that contract, so
//! turn lifecycle, approvals, steering and desktop tools work unchanged. Item
//! content is forwarded as `{"type":"acp","update":..}` frames, which the
//! translator maps to Codex items without passing through Claude's tool names.
use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt},
    process::{ChildStdin, Command},
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    sync::CancellationToken,
};

use crate::backend::{
    BackendConfig, BackendEvent, FACADE_ENVIRONMENT, MAX_FRAME, ProcessGroupGuard, STDERR_TAIL,
    SessionOptions, kill_group,
};

/// Persist the assigned paths across ACP resumes. Full-access ACP providers
/// otherwise run absolute paths from a remote brief even outside their cwd.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RemoteCheckout {
    pub root: PathBuf,
    pub path: PathBuf,
    pub git: PathBuf,
}

fn acp_command(executable: &Path, cwd: &Path, settings: &Value) -> Result<Command> {
    let Some(value) = settings.get("remoteCheckout") else {
        return Ok(Command::new(executable));
    };
    let checkout: RemoteCheckout = serde_json::from_value(value.clone())?;
    if cwd != checkout.path
        || cwd.canonicalize()? != checkout.path
        || checkout.root.canonicalize()? != checkout.root
        || checkout.git.canonicalize()? != checkout.git
        || !cwd.join(".git").is_file()
    {
        bail!("The assigned remote checkout is unavailable");
    }
    #[cfg(target_os = "macos")]
    {
        // Constrain this provider process and its local subprocesses only.
        // Git needs its common directory for the linked index and objects.
        let mut command = Command::new("/usr/bin/sandbox-exec");
        for (key, path) in [
            ("ROOT", checkout.root.as_path()),
            (
                "WORKTREES",
                checkout
                    .path
                    .parent()
                    .context("Missing worktree directory")?,
            ),
            ("TASK", checkout.path.as_path()),
            ("GIT", checkout.git.as_path()),
        ] {
            command.arg("-D").arg(format!("{key}={}", path.display()));
        }
        command
            .arg("-p")
            .arg(
                r#"(version 1)
            (allow default)
            (deny file-write* (subpath (param "ROOT")) (subpath (param "WORKTREES")))
            (allow file-write* (subpath (param "TASK")) (subpath (param "GIT")))"#,
            )
            .arg(executable);
        Ok(command)
    }
    #[cfg(not(target_os = "macos"))]
    {
        Ok(Command::new(executable))
    }
}

/// An ACP agent this process (or an installation) serves instead of Claude.
#[derive(Clone, Debug)]
pub struct AcpAgent {
    pub executable: PathBuf,
    pub args: Vec<String>,
    pub provider_id: String,
    pub provider_name: String,
    pub model: Option<String>,
    /// Recorded in an installed service's launcher.
    pub initialize_timeout_seconds: u64,
}

impl AcpAgent {
    /// The provider id defaults to the agent executable's name.
    pub fn new(
        executable: PathBuf,
        args: Vec<String>,
        provider_id: Option<String>,
        provider_name: Option<String>,
        model: Option<String>,
        initialize_timeout_seconds: u64,
    ) -> Result<Self> {
        let provider_id = match provider_id {
            Some(id) => id,
            None => executable
                .file_stem()
                .and_then(|name| name.to_str())
                .context("Cannot derive a provider id from the ACP agent; pass --provider-id")?
                .to_lowercase(),
        };
        if provider_id.is_empty()
            || !provider_id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            bail!("--provider-id must contain only letters, digits, - and _");
        }
        Ok(Self {
            provider_name: provider_name.unwrap_or_else(|| provider_id.clone()),
            executable,
            args,
            provider_id,
            model,
            initialize_timeout_seconds,
        })
    }
}

pub const PROTOCOL_VERSION: u64 = 1;
/// Codex reasoning efforts an agent's thought-level values can map onto.
const EFFORTS: &[&str] = &["low", "medium", "high", "xhigh", "max"];
/// Model setting that keeps the agent's own default selection.
pub const DEFAULT_MODEL: &str = "default";
/// The stdio MCP server name under which desktop tools reach the agent.
const DESKTOP_SERVER: &str = "codex_desktop";
/// Quiet settle delays for unsolicited ACP wakeups (when a background task or
/// internal subagent finishes after `session/prompt` returned, so no RPC reply
/// marks the end of the woken turn).
const WOKEN_SETTLE_AFTER_TEXT: Duration = Duration::from_secs(3);
const WOKEN_SETTLE_AFTER_USAGE: Duration = Duration::from_secs(2);
const WOKEN_SETTLE_AFTER_ACTIVITY: Duration = Duration::from_secs(30);

/// ACP updates that an idle agent can emit without starting active work.
/// Shared by `warm::quiet` and `Driver::update` so every waking update settles.
pub fn is_quiet_update(kind: Option<&str>) -> bool {
    matches!(
        kind,
        Some(
            "available_commands_update"
                | "current_mode_update"
                | "config_option_update"
                | "session_info_update"
                | "usage_update"
                | "user_message_chunk"
        ) | None
    )
}

type Pending = Arc<Mutex<HashMap<i64, oneshot::Sender<Result<Value, RpcFailure>>>>>;

/// A JSON-RPC error returned by the agent, or a transport failure (code None).
#[derive(Debug, Clone)]
pub struct RpcFailure {
    pub code: Option<i64>,
    pub message: String,
}

impl std::fmt::Display for RpcFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RpcFailure {}

enum Incoming {
    Message(Value),
    PromptFinished {
        id: i64,
        result: Result<Value, RpcFailure>,
    },
    Closed {
        success: bool,
        message: String,
    },
}

/// The client side of one agent's JSON-RPC stream.
struct Connection {
    stdin: tokio::sync::Mutex<Option<ChildStdin>>,
    pending: Pending,
    next_id: AtomicI64,
}

impl Connection {
    async fn write(&self, mut message: Value) -> Result<()> {
        message["jsonrpc"] = json!("2.0");
        let mut bytes = serde_json::to_vec(&message)?;
        if bytes.len() > MAX_FRAME {
            bail!("ACP message exceeds {MAX_FRAME} bytes");
        }
        bytes.push(b'\n');
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut stdin = self.stdin.lock().await;
            let stdin = stdin.as_mut().context("ACP agent stdin is closed")?;
            stdin
                .write_all(&bytes)
                .await
                .context("writing ACP agent stdin")?;
            stdin.flush().await.context("flushing ACP agent stdin")
        })
        .await
        .context("ACP agent stdin write timed out")?
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value, RpcFailure> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);
        if let Err(error) = self
            .write(json!({"id":id,"method":method,"params":params}))
            .await
        {
            self.pending.lock().unwrap().remove(&id);
            return Err(RpcFailure {
                code: None,
                message: format!("{error:#}"),
            });
        }
        rx.await.unwrap_or_else(|_| {
            Err(RpcFailure {
                code: None,
                message: "ACP agent connection closed".into(),
            })
        })
    }

    async fn notify(&self, method: &str, params: Value) -> Result<()> {
        self.write(json!({"method":method,"params":params})).await
    }

    async fn respond(&self, id: &Value, result: Value) -> Result<()> {
        self.write(json!({"id":id,"result":result})).await
    }

    async fn respond_error(&self, id: &Value, code: i64, message: &str) -> Result<()> {
        self.write(json!({"id":id,"error":{"code":code,"message":message}}))
            .await
    }
}

/// What the agent negotiated during initialize.
#[derive(Clone, Debug, Default)]
struct Agent {
    capabilities: Value,
    auth_methods: Value,
    info: Value,
}

impl Agent {
    fn session_capability(&self, name: &str) -> bool {
        self.capabilities["sessionCapabilities"][name].is_object()
    }

    /// Whether this ACP agent treats a concurrent `session/prompt` sent while
    /// a prompt is already in flight as a mid-turn steer (rather than requiring
    /// sequential queueing after `end_turn`).
    ///
    /// Matches Antigravity ACP Server (`agy acp`) >= 1.5.0 (same version gate
    /// used by T3 Code's `antigravitySteersWithPrompt`) or an explicit
    /// `promptCapabilities.concurrentSteer` advertisement.
    fn supports_concurrent_prompt_steer(&self) -> bool {
        if let Some(explicit) = self.capabilities["promptCapabilities"]["concurrentSteer"].as_bool()
        {
            return explicit;
        }
        let is_antigravity = self.capabilities["_meta"]["antigravity"].is_object()
            || self.info["name"]
                .as_str()
                .is_some_and(|name| name.to_ascii_lowercase().contains("antigravity"));
        is_antigravity
            && self.info["version"]
                .as_str()
                .and_then(parse_semver)
                .is_some_and(|version| version >= (1, 5, 0, true))
    }
}

/// Parse `major.minor[.patch][-prerelease][+build]` into `(major, minor, patch, is_stable)`.
/// Rejects trailing non-semver components and orders prereleases before their
/// corresponding stable release (`1.5.0-rc.1` < `1.5.0` < `1.6.0-rc.1`).
fn parse_semver(version: &str) -> Option<(u64, u64, u64, bool)> {
    let version = version.trim();
    let version = version.strip_prefix('v').unwrap_or(version);
    let without_build = version.split_once('+').map_or(version, |(head, _)| head);
    let (core, is_stable) = match without_build.split_once('-') {
        Some((head, pre)) if !pre.is_empty() => (head, false),
        Some(_) => return None,
        None => (without_build, true),
    };
    let mut parts = core.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = match parts.next() {
        Some(part) => part.parse().ok()?,
        None => 0,
    };
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch, is_stable))
}

enum CommandInput {
    Frame(Value),
    SetModel {
        model: String,
        reply: oneshot::Sender<Result<()>>,
    },
    SetEffort {
        effort: Option<String>,
        reply: oneshot::Sender<Result<()>>,
    },
}

pub struct AcpBackend {
    input: mpsc::Sender<CommandInput>,
    connection: Arc<Connection>,
    cancel: CancellationToken,
    tasks: Vec<JoinHandle<()>>,
    process_id: u32,
    alive: Arc<AtomicBool>,
    initialization: Value,
    session_id: String,
    agent: Agent,
    ephemeral: bool,
    bridge: Option<Bridge>,
}

impl AcpBackend {
    pub async fn spawn_cancellable(
        config: &BackendConfig,
        options: &SessionOptions,
        startup_cancel: CancellationToken,
    ) -> Result<(Self, mpsc::Receiver<BackendEvent>)> {
        if options.resume && options.fork_from.is_some() {
            bail!("Cannot resume and fork an ACP session simultaneously");
        }
        if options.resume_at.is_some() && options.fork_from.is_none() {
            bail!("ACP agents cannot rewind a session to an earlier message");
        }
        let mut command = acp_command(&config.executable, &options.cwd, &options.native_settings)?;
        for key in FACADE_ENVIRONMENT {
            command.env_remove(key);
        }
        if let Some(environment) = options.native_settings["env"].as_object() {
            for (key, value) in environment {
                if let Some(value) = value.as_str() {
                    command.env(key, value);
                }
            }
        }
        command
            .args(&config.extra_args)
            .current_dir(&options.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);
        let mut child = command
            .spawn()
            .with_context(|| format!("starting ACP agent {}", config.executable.display()))?;
        let process_id = child.id().context("ACP agent has no process ID")?;
        let stdin = child.stdin.take().context("missing ACP agent stdin")?;
        let stdout = child.stdout.take().context("missing ACP agent stdout")?;
        let mut stderr = child.stderr.take().context("missing ACP agent stderr")?;
        let connection = Arc::new(Connection {
            stdin: tokio::sync::Mutex::new(Some(stdin)),
            pending: Arc::default(),
            next_id: AtomicI64::new(0),
        });
        let cancel = CancellationToken::new();
        let alive = Arc::new(AtomicBool::new(true));
        let in_flight_prompts: Arc<Mutex<HashSet<i64>>> = Arc::default();
        let (incoming_tx, mut incoming) = mpsc::unbounded_channel();
        let reader = {
            let pending = connection.pending.clone();
            let in_flight_prompts = in_flight_prompts.clone();
            let cancel = cancel.clone();
            let alive = alive.clone();
            tokio::spawn(async move {
                let _process_guard = ProcessGroupGuard {
                    id: process_id,
                    alive: alive.clone(),
                };
                let tail = Arc::new(Mutex::new(Vec::<u8>::new()));
                let stderr_tail = tail.clone();
                let mut stderr_task = tokio::spawn(async move {
                    let mut buffer = [0; 4096];
                    while let Ok(count) = stderr.read(&mut buffer).await {
                        if count == 0 {
                            break;
                        }
                        let mut tail = stderr_tail.lock().unwrap();
                        tail.extend_from_slice(&buffer[..count]);
                        let excess = tail.len().saturating_sub(STDERR_TAIL);
                        tail.drain(..excess);
                    }
                });
                let mut lines = FramedRead::new(stdout, LinesCodec::new_with_max_length(MAX_FRAME));
                let outcome: Result<()> = async {
                    loop {
                        let line = tokio::select! {
                            _ = cancel.cancelled() => return Ok(()),
                            line = lines.next() => line,
                        };
                        let Some(line) = line else {
                            return Ok(());
                        };
                        let line = line.context("reading ACP agent stdout")?;
                        let trimmed = line.trim();
                        // Agents may log to stdout before or between frames.
                        if !trimmed.starts_with('{') {
                            continue;
                        }
                        let value: Value = serde_json::from_str(trimmed)
                            .context("malformed ACP JSON-RPC frame")?;
                        if value.get("method").is_none()
                            && (value.get("result").is_some() || value.get("error").is_some())
                        {
                            let Some(id) = value["id"].as_i64() else {
                                continue;
                            };
                            let result = match value.get("error") {
                                Some(error) => Err(RpcFailure {
                                    code: error["code"].as_i64(),
                                    message: error["message"]
                                        .as_str()
                                        .unwrap_or("ACP request failed")
                                        .to_owned(),
                                }),
                                None => Ok(value["result"].clone()),
                            };
                            if in_flight_prompts.lock().unwrap().remove(&id) {
                                if incoming_tx
                                    .send(Incoming::PromptFinished { id, result })
                                    .is_err()
                                {
                                    return Ok(());
                                }
                            } else if let Some(sender) = pending.lock().unwrap().remove(&id) {
                                let _ = sender.send(result);
                            }
                        } else if value.get("method").is_some()
                            && incoming_tx.send(Incoming::Message(value)).is_err()
                        {
                            return Ok(());
                        }
                    }
                }
                .await;
                let status = if cancel.is_cancelled() {
                    None
                } else {
                    tokio::time::timeout(Duration::from_millis(500), child.wait())
                        .await
                        .ok()
                        .and_then(Result::ok)
                };
                kill_group(process_id);
                let _ = child.start_kill();
                let status = match status {
                    Some(status) => Some(status),
                    None => child.wait().await.ok(),
                };
                alive.store(false, Ordering::Release);
                if tokio::time::timeout(Duration::from_millis(250), &mut stderr_task)
                    .await
                    .is_err()
                {
                    stderr_task.abort();
                }
                let success = outcome.is_ok() && status.is_some_and(|s| s.success());
                let mut message = match outcome {
                    Ok(()) => format!(
                        "ACP agent exited: {}",
                        status
                            .map(|s| s.to_string())
                            .unwrap_or_else(|| "unknown status".into())
                    ),
                    Err(error) => format!("{error:#}"),
                };
                let tail = String::from_utf8_lossy(&tail.lock().unwrap())
                    .trim()
                    .to_owned();
                if !tail.is_empty() {
                    message.push_str("; stderr: ");
                    message.push_str(&tail);
                }
                for (_, sender) in pending.lock().unwrap().drain() {
                    let _ = sender.send(Err(RpcFailure {
                        code: None,
                        message: message.clone(),
                    }));
                }
                let _ = incoming_tx.send(Incoming::Closed { success, message });
            })
        };
        let mut backend = Self {
            input: mpsc::channel(1).0,
            connection: connection.clone(),
            cancel: cancel.clone(),
            tasks: vec![reader],
            process_id,
            alive,
            initialization: Value::Null,
            session_id: String::new(),
            agent: Agent::default(),
            ephemeral: options.ephemeral,
            bridge: None,
        };
        let setup = tokio::select! {
            result = tokio::time::timeout(config.initialize_timeout, backend.setup(options)) =>
                result.unwrap_or_else(|_| Err(anyhow!("ACP agent did not finish initialization within {:?}", config.initialize_timeout))),
            _ = startup_cancel.cancelled() => Err(anyhow!("ACP agent startup cancelled")),
        };
        let session = match setup {
            Ok(session) => session,
            Err(error) => {
                // Prefer the agent's own exit diagnostic when it died during startup.
                let exit =
                    match tokio::time::timeout(Duration::from_millis(500), incoming.recv()).await {
                        Ok(Some(Incoming::Closed { message, .. })) => Some(message),
                        _ => None,
                    };
                backend.terminate().await?;
                return Err(match exit {
                    Some(message) => error.context(message),
                    None => error,
                });
            }
        };
        // Updates received while setting up the session (including a load
        // replay of earlier turns) belong to history the facade already has.
        while let Ok(message) = incoming.try_recv() {
            if let Incoming::Closed { message, .. } = message {
                backend.terminate().await?;
                bail!("ACP agent exited during session setup: {message}");
            }
        }
        let (events_tx, events) = mpsc::channel(128);
        let (input_tx, input) = mpsc::channel(64);
        backend.input = input_tx;
        events_tx
            .send(BackendEvent::Message(
                json!({"type":"system","subtype":"init","session_id":backend.session_id,"acp":backend.initialization["agent"]}),
            ))
            .await
            .map_err(|_| anyhow!("ACP event consumer closed"))?;
        let (bridge_calls, bridge_rx) = mpsc::channel(32);
        if let Some(bridge) = &backend.bridge {
            bridge.calls.set(bridge_calls).expect("new ACP bridge");
        }
        let driver = Driver {
            connection,
            session_id: backend.session_id.clone(),
            state: session.state,
            default_model: session.default_model,
            default_effort: session.default_effort,
            events: events_tx,
            cancel: cancel.clone(),
            prompt_capabilities: backend.agent.capabilities["promptCapabilities"].clone(),
            steers_with_prompt: backend.agent.supports_concurrent_prompt_steer(),
            instructions: session.instructions,
            queue: VecDeque::new(),
            woken: false,
            woken_idle_deadline: None,
            in_flight_prompts,
            active_prompts: HashSet::new(),
            latest_prompt_id: None,
            latest_prompt_stop: None,
            prompt_activity: false,
            deferred_error: None,
            cancelled: false,
            permissions: HashMap::new(),
            mcp_routes: HashMap::new(),
            mcp_serial: 0,
            tool_state: HashMap::new(),
            active_tools: HashSet::new(),
            desktop_tool_names: options
                .dynamic_tools
                .iter()
                .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
                .collect(),
            desktop_calls: HashSet::new(),
            context_window: None,
            turn_usage: None,
        };
        backend
            .tasks
            .push(tokio::spawn(driver.run(input, incoming, bridge_rx)));
        Ok((backend, events))
    }

    /// Initialize, then create, resume, load or fork the session and apply the
    /// requested model and effort. Returns per-session setup for the driver.
    async fn setup(&mut self, options: &SessionOptions) -> Result<SessionSetup> {
        let initialized = self
            .connection
            .request(
                "initialize",
                json!({"protocolVersion":PROTOCOL_VERSION,
                    "clientCapabilities":{"fs":{"readTextFile":false,"writeTextFile":false},"terminal":false},
                    "clientInfo":{"name":"claude-codex-server","title":"Codex","version":crate::protocol::VERSION}}),
            )
            .await
            .map_err(|error| anyhow!("ACP initialize failed: {error}"))?;
        if initialized["protocolVersion"].as_u64() != Some(PROTOCOL_VERSION) {
            bail!(
                "ACP agent negotiated protocol version {}; only version {PROTOCOL_VERSION} is supported",
                initialized["protocolVersion"]
            );
        }
        self.agent = Agent {
            capabilities: initialized["agentCapabilities"].clone(),
            auth_methods: initialized["authMethods"].clone(),
            info: initialized["agentInfo"].clone(),
        };
        let mcp_servers = if options.dynamic_tools.is_empty() {
            json!([])
        } else {
            // Agents may synchronously discover MCP tools during session setup.
            let bridge = Bridge::start(options.dynamic_tools.clone(), self.cancel.clone())?;
            let servers = json!([bridge.server_entry()?]);
            self.bridge = Some(bridge);
            servers
        };
        let cwd = options.cwd.to_string_lossy();
        let (method, params) = if let Some(source) = &options.fork_from {
            if !self.agent.session_capability("fork") {
                bail!("This ACP agent does not support forking sessions");
            }
            (
                "session/fork",
                json!({"sessionId":source,"cwd":cwd,"mcpServers":mcp_servers}),
            )
        } else if options.resume {
            if self.agent.session_capability("resume") {
                (
                    "session/resume",
                    json!({"sessionId":options.session_id,"cwd":cwd,"mcpServers":mcp_servers}),
                )
            } else if self.agent.capabilities["loadSession"] == true {
                (
                    "session/load",
                    json!({"sessionId":options.session_id,"cwd":cwd,"mcpServers":mcp_servers}),
                )
            } else {
                bail!(
                    "This ACP agent can neither resume nor load sessions, so a thread cannot continue past its first turn"
                );
            }
        } else {
            ("session/new", json!({"cwd":cwd,"mcpServers":mcp_servers}))
        };
        let session = self
            .connection
            .request(method, params)
            .await
            .map_err(|error| self.session_error(method, error))?;
        self.session_id = match method {
            "session/new" | "session/fork" => session["sessionId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .with_context(|| format!("{method} returned no sessionId"))?
                .to_owned(),
            _ => options.session_id.clone(),
        };
        let mut state = SessionState::from_response(&session);
        // Only a brand-new session exposes the agent's true defaults; resumed,
        // loaded, or forked sessions report their previously selected values.
        let (default_model, default_effort) = if method == "session/new" {
            (
                state
                    .option("model")
                    .and_then(|option| option["currentValue"].as_str())
                    .or_else(|| state.models["currentModelId"].as_str())
                    .map(str::to_owned),
                state
                    .option("thought_level")
                    .and_then(|option| option["currentValue"].as_str())
                    .map(str::to_owned),
            )
        } else {
            (None, None)
        };
        if options.model != DEFAULT_MODEL {
            state = select_model(&self.connection, &self.session_id, &state, &options.model)
                .await?
                .0;
        }
        if let Some(effort) = &options.effort {
            state =
                select_effort(&self.connection, &self.session_id, &state, effort, false).await?;
        }
        self.initialization = json!({
            "models": state.catalog(),
            "agent": {"agentInfo": self.agent.info, "agentCapabilities": self.agent.capabilities,
                "authMethods": self.agent.auth_methods},
        });
        Ok(SessionSetup {
            instructions: (method == "session/new")
                .then(|| instructions(options))
                .flatten(),
            state,
            default_model,
            default_effort,
        })
    }

    fn session_error(&self, method: &str, error: RpcFailure) -> anyhow::Error {
        // ACP reserves -32000 for authentication required.
        if error.code == Some(-32000) {
            let methods: Vec<&str> = self
                .agent
                .auth_methods
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|method| method["name"].as_str().or(method["id"].as_str()))
                .collect();
            return anyhow!(
                "The ACP agent requires authentication ({}). Sign in with the agent's own CLI, then retry: {}",
                if methods.is_empty() {
                    "no methods advertised".to_owned()
                } else {
                    methods.join(", ")
                },
                error.message
            );
        }
        anyhow!("ACP {method} failed: {error}")
    }

    pub fn is_running(&self) -> bool {
        !self.cancel.is_cancelled()
            && self.alive.load(Ordering::Acquire)
            && self.tasks.iter().all(|task| !task.is_finished())
    }

    pub fn initialization(&self) -> &Value {
        &self.initialization
    }

    pub async fn send(&self, message: Value) -> Result<()> {
        if self.cancel.is_cancelled() {
            bail!("ACP backend is closed");
        }
        self.input
            .send(CommandInput::Frame(message))
            .await
            .map_err(|_| anyhow!("ACP backend is closed"))
    }

    pub async fn set_model(&self, model: &str) -> Result<()> {
        if self.cancel.is_cancelled() {
            bail!("ACP backend is closed");
        }
        let (reply, rx) = oneshot::channel();
        self.input
            .send(CommandInput::SetModel {
                model: model.to_owned(),
                reply,
            })
            .await
            .map_err(|_| anyhow!("ACP backend is closed"))?;
        tokio::time::timeout(Duration::from_secs(10), rx)
            .await
            .context("ACP model switch timed out")?
            .context("ACP backend closed during model switch")?
    }

    pub async fn set_effort(&self, effort: Option<&str>) -> Result<()> {
        if self.cancel.is_cancelled() {
            bail!("ACP backend is closed");
        }
        let (reply, rx) = oneshot::channel();
        self.input
            .send(CommandInput::SetEffort {
                effort: effort.map(str::to_owned),
                reply,
            })
            .await
            .map_err(|_| anyhow!("ACP backend is closed"))?;
        tokio::time::timeout(Duration::from_secs(10), rx)
            .await
            .context("ACP effort switch timed out")?
            .context("ACP backend closed during effort switch")?
    }

    async fn delete_ephemeral(&self) {
        if self.ephemeral
            && !self.session_id.is_empty()
            && self.agent.session_capability("delete")
            && self.alive.load(Ordering::Acquire)
        {
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                self.connection
                    .request("session/delete", json!({"sessionId":self.session_id})),
            )
            .await;
        }
    }

    pub async fn shutdown(&mut self) -> Result<()> {
        self.delete_ephemeral().await;
        // EOF lets the agent persist the session before it exits.
        if let Ok(mut stdin) =
            tokio::time::timeout(Duration::from_millis(250), self.connection.stdin.lock()).await
        {
            stdin.take();
        }
        // The reader finishes once the agent exits and closes stdout. Agents
        // persist the session on exit, and a resumed session lacks whatever a
        // killed agent did not save, so allow a slow (loaded) agent time.
        if let Some(reader) = self.tasks.first_mut()
            && tokio::time::timeout(Duration::from_secs(30), reader)
                .await
                .is_ok()
        {
            self.tasks.remove(0);
        }
        self.terminate().await
    }

    pub async fn terminate(&mut self) -> Result<()> {
        self.delete_ephemeral().await;
        self.cancel.cancel();
        if self.alive.load(Ordering::Acquire) {
            kill_group(self.process_id);
        }
        for mut task in self.tasks.drain(..) {
            if tokio::time::timeout(Duration::from_secs(5), &mut task)
                .await
                .is_err()
            {
                task.abort();
                let _ = task.await;
            }
        }
        if let Ok(mut stdin) = self.connection.stdin.try_lock() {
            stdin.take();
        }
        drop(self.bridge.take());
        Ok(())
    }
}

async fn select_model(
    connection: &Connection,
    session_id: &str,
    state: &SessionState,
    model: &str,
) -> Result<(SessionState, bool)> {
    if let Some(option) = state.option("model") {
        if option["currentValue"] == model {
            return Ok((state.clone(), false));
        }
        if !select_values(option).any(|value| value["value"] == model) {
            bail!("Model {model} is not offered by this ACP agent; choose one from model/list");
        }
        return set_option(connection, session_id, state, option, model)
            .await
            .map(|next| (next, true));
    }
    if state.models.is_object() {
        if state.models["currentModelId"] == model {
            return Ok((state.clone(), false));
        }
        if !state.models["availableModels"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|entry| entry["modelId"] == model)
        {
            bail!("Model {model} is not offered by this ACP agent; choose one from model/list");
        }
        // Agents predating session config options expose this unstable method.
        connection
            .request(
                "session/set_model",
                json!({"sessionId":session_id,"modelId":model}),
            )
            .await
            .map_err(|error| anyhow!("ACP session/set_model failed: {error}"))?;
        let mut next = state.clone();
        next.models["currentModelId"] = json!(model);
        return Ok((next, true));
    }
    bail!("This ACP agent does not offer model selection; use model {DEFAULT_MODEL}")
}

/// Efforts map onto an agent's thought-level option by value. During initial
/// session setup (`strict == false`), an agent without a matching value keeps
/// its own reasoning default. On a live update (`strict == true`), an
/// unsupported effort fails so the session does not silently retain a stale
/// explicit effort from an earlier turn.
async fn select_effort(
    connection: &Connection,
    session_id: &str,
    state: &SessionState,
    effort: &str,
    strict: bool,
) -> Result<SessionState> {
    let Some(option) = state.option("thought_level") else {
        return Ok(state.clone());
    };
    let Some(value) = select_values(option)
        .filter_map(|value| value["value"].as_str())
        .find(|value| value.eq_ignore_ascii_case(effort))
        .map(str::to_owned)
    else {
        if strict {
            bail!("Effort {effort} is not offered by this ACP agent for the active model");
        }
        return Ok(state.clone());
    };
    if option["currentValue"] == value.as_str() {
        return Ok(state.clone());
    }
    set_option(connection, session_id, state, option, &value).await
}

async fn set_option(
    connection: &Connection,
    session_id: &str,
    state: &SessionState,
    option: &Value,
    value: &str,
) -> Result<SessionState> {
    let response = connection
        .request(
            "session/set_config_option",
            json!({"sessionId":session_id,"configId":option["id"],"value":value}),
        )
        .await
        .map_err(|error| anyhow!("ACP session/set_config_option failed: {error}"))?;
    let mut next = state.clone();
    if let Some(options) = response["configOptions"].as_array() {
        next.config_options = options.clone();
    } else if let Some(entry) = next
        .config_options
        .iter_mut()
        .find(|entry| entry["id"] == option["id"])
    {
        entry["currentValue"] = json!(value);
    }
    Ok(next)
}

impl Drop for AcpBackend {
    fn drop(&mut self) {
        self.cancel.cancel();
        if self.alive.load(Ordering::Acquire) {
            kill_group(self.process_id);
        }
    }
}

struct SessionSetup {
    instructions: Option<String>,
    state: SessionState,
    default_model: Option<String>,
    default_effort: Option<String>,
}

/// Session configuration as last reported by the agent.
#[derive(Clone, Debug, Default)]
struct SessionState {
    config_options: Vec<Value>,
    /// Unstable pre-config-option model state, still used by some agents.
    models: Value,
}

impl SessionState {
    fn from_response(response: &Value) -> Self {
        Self {
            config_options: response["configOptions"]
                .as_array()
                .cloned()
                .unwrap_or_default(),
            models: response["models"].clone(),
        }
    }

    fn option(&self, category: &str) -> Option<&Value> {
        self.config_options
            .iter()
            .find(|option| option["category"] == category && option["type"] == "select")
    }

    /// Models in the shape of Claude's initialize catalog, so model/list
    /// presents both backends identically.
    fn catalog(&self) -> Value {
        let efforts: Vec<String> = self
            .option("thought_level")
            .map(|option| {
                select_values(option)
                    .filter_map(|value| value["value"].as_str())
                    .map(str::to_ascii_lowercase)
                    .filter(|value| EFFORTS.contains(&value.as_str()))
                    .collect()
            })
            .unwrap_or_default();
        let entry = |value: &Value, name: &Value, description: &Value| {
            json!({"value": value, "displayName": name.as_str().or(value.as_str()),
                "description": description.as_str().unwrap_or(""), "supportedEffortLevels": efforts})
        };
        if let Some(option) = self.option("model") {
            return json!(
                select_values(option)
                    .map(|value| entry(&value["value"], &value["name"], &value["description"]))
                    .collect::<Vec<_>>()
            );
        }
        json!(
            self.models["availableModels"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|model| entry(&model["modelId"], &model["name"], &model["description"]))
                .collect::<Vec<_>>()
        )
    }
}

/// A select option's values, flattening grouped options.
fn select_values(option: &Value) -> impl Iterator<Item = &Value> {
    option["options"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|entry| match entry["options"].as_array() {
            Some(group) => group.iter().collect::<Vec<_>>(),
            None => vec![entry],
        })
}

/// ACP has no system prompt. Instructions are delivered once, ahead of the
/// first prompt of a new session; resumed sessions already contain them.
fn instructions(options: &SessionOptions) -> Option<String> {
    let parts: Vec<&str> = [&options.system_prompt, &options.append_system_prompt]
        .into_iter()
        .filter_map(|part| part.as_deref())
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect();
    (!parts.is_empty()).then(|| {
        format!(
            "<codex-instructions>\nThe Codex client supplied these session instructions. Follow them for this session.\n\n{}\n</codex-instructions>",
            parts.join("\n\n")
        )
    })
}

struct PermissionRequest {
    id: Value,
    call_id: String,
    options: Vec<Value>,
}

/// A desktop tool call routed from the MCP bridge to the server.
struct BridgeCall {
    message: Value,
    reply: mpsc::Sender<Value>,
}

struct Driver {
    connection: Arc<Connection>,
    session_id: String,
    state: SessionState,
    default_model: Option<String>,
    default_effort: Option<String>,
    events: mpsc::Sender<BackendEvent>,
    cancel: CancellationToken,
    prompt_capabilities: Value,
    /// True when this agent steers an active turn via a concurrent `session/prompt`.
    steers_with_prompt: bool,
    instructions: Option<String>,
    /// Steering input waiting either for the initial prompt's first activity
    /// (for concurrent steering) or for `end_turn` (for sequential fallback).
    queue: VecDeque<Value>,
    /// Whether the agent woke up on its own without an in-flight session/prompt.
    woken: bool,
    /// When a woken turn with no active tools, approvals, or MCP calls settles.
    woken_idle_deadline: Option<tokio::time::Instant>,
    /// JSON-RPC ids of all in-flight `session/prompt` requests, shared with the
    /// stdout reader so prompt completions stay strictly ordered with
    /// `session/update` frames and concurrent steer prompts are never orphaned.
    in_flight_prompts: Arc<Mutex<HashSet<i64>>>,
    /// Driver-local mirror of `in_flight_prompts` (prompts dispatched and not
    /// yet observed via `Incoming::PromptFinished`).
    active_prompts: HashSet<i64>,
    /// JSON-RPC id of the most recently dispatched `session/prompt` in the
    /// current turn, plus its stop reason once observed so turn completion is
    /// independent of out-of-order responses from superseded prompts.
    latest_prompt_id: Option<i64>,
    latest_prompt_stop: Option<String>,
    /// True once the agent has emitted its first activity for the current
    /// prompt batch, ensuring concurrent steers never overtake the opening prompt.
    prompt_activity: bool,
    /// Error recorded from one prompt while another concurrent prompt is still
    /// settling, reported once when the turn completes.
    deferred_error: Option<String>,
    cancelled: bool,
    permissions: HashMap<String, PermissionRequest>,
    mcp_routes: HashMap<String, (mpsc::Sender<Value>, Value)>,
    mcp_serial: u64,
    tool_state: HashMap<String, Value>,
    active_tools: HashSet<String>,
    desktop_tool_names: Vec<String>,
    desktop_calls: HashSet<String>,
    context_window: Option<u64>,
    /// Cumulative prompt usage across chained prompts within one Codex turn.
    turn_usage: Option<TurnUsage>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct TurnUsage {
    input_tokens: u64,
    cache_read_input_tokens: u64,
    cache_creation_input_tokens: u64,
    output_tokens: u64,
}

impl TurnUsage {
    fn from_acp(usage: &Value) -> Option<Self> {
        usage.is_object().then(|| {
            let read = usage["cachedReadTokens"].as_u64().unwrap_or(0);
            let write = usage["cachedWriteTokens"].as_u64().unwrap_or(0);
            Self {
                input_tokens: usage["inputTokens"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_sub(read + write),
                cache_read_input_tokens: read,
                cache_creation_input_tokens: write,
                output_tokens: usage["outputTokens"].as_u64().unwrap_or(0),
            }
        })
    }

    fn add(&mut self, other: Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.cache_read_input_tokens = self
            .cache_read_input_tokens
            .saturating_add(other.cache_read_input_tokens);
        self.cache_creation_input_tokens = self
            .cache_creation_input_tokens
            .saturating_add(other.cache_creation_input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
    }

    fn to_claude_usage(self) -> Value {
        json!({
            "input_tokens": self.input_tokens,
            "cache_read_input_tokens": self.cache_read_input_tokens,
            "cache_creation_input_tokens": self.cache_creation_input_tokens,
            "output_tokens": self.output_tokens,
        })
    }
}

impl Driver {
    fn is_running(&self) -> bool {
        !self.active_prompts.is_empty()
    }

    fn can_steer_now(&self) -> bool {
        self.steers_with_prompt
            && self.is_running()
            && self.prompt_activity
            && !self.cancelled
            && self.permissions.is_empty()
    }

    async fn flush_concurrent_steers(&mut self) -> Result<()> {
        while self.can_steer_now()
            && let Some(next) = self.queue.pop_front()
        {
            self.start_prompt(next).await?;
        }
        Ok(())
    }

    fn record_usage(&mut self, usage: &Value) {
        if let Some(usage) = TurnUsage::from_acp(usage) {
            self.turn_usage
                .get_or_insert_with(TurnUsage::default)
                .add(usage);
        }
    }
    fn arm_woken_deadline(&mut self, delay: Duration) {
        if self.woken
            && !self.is_running()
            && self.active_tools.is_empty()
            && self.permissions.is_empty()
            && self.mcp_routes.is_empty()
        {
            self.woken_idle_deadline = Some(tokio::time::Instant::now() + delay);
        } else {
            self.woken_idle_deadline = None;
        }
    }

    async fn finish_woken(&mut self) -> Result<()> {
        self.woken_idle_deadline = None;
        if !self.woken
            || self.is_running()
            || !self.active_tools.is_empty()
            || !self.permissions.is_empty()
            || !self.mcp_routes.is_empty()
        {
            return Ok(());
        }
        self.woken = false;
        if let Some(next) = self.queue.pop_front() {
            return self.start_prompt(next).await;
        }
        let usage = self.turn_usage.take();
        self.emit(result_frame(false, None, usage, self.context_window))
            .await
    }

    async fn run(
        mut self,
        mut input: mpsc::Receiver<CommandInput>,
        mut incoming: mpsc::UnboundedReceiver<Incoming>,
        mut bridge: mpsc::Receiver<BridgeCall>,
    ) {
        loop {
            // Biased: drain wire-ordered agent frames (updates and prompt
            // completions) before client frames or timers.
            let outcome: Result<bool> = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return,
                message = incoming.recv() => match message {
                    Some(Incoming::Message(message)) => self.agent_message(message).await.map(|_| true),
                    Some(Incoming::PromptFinished { id, result }) => {
                        self.prompt_finished(id, result).await
                    }
                    Some(Incoming::Closed { success, message }) => {
                        self.emit_exited(success, message).await;
                        return;
                    }
                    None => return,
                },
                command = input.recv() => match command {
                    Some(CommandInput::Frame(frame)) => self.frame(frame).await.map(|_| true),
                    Some(CommandInput::SetModel { model, reply }) => {
                        let result = self.handle_set_model(&model).await;
                        let _ = reply.send(result);
                        Ok(true)
                    }
                    Some(CommandInput::SetEffort { effort, reply }) => {
                        let result = self.handle_set_effort(effort.as_deref()).await;
                        let _ = reply.send(result);
                        Ok(true)
                    }
                    None => return,
                },
                // Without a bridge the channel is closed; the pattern disables the branch.
                Some(call) = bridge.recv() => self.bridge_call(call).await.map(|_| true),
                _ = async {
                    match self.woken_idle_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => self.finish_woken().await.map(|_| true),
            };
            match outcome {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => {
                    self.emit_exited(false, format!("{error:#}")).await;
                    return;
                }
            }
        }
    }

    async fn emit(&self, message: Value) -> Result<()> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => bail!("ACP backend cancelled"),
            result = self.events.send(BackendEvent::Message(message)) => {
                result.map_err(|_| anyhow!("ACP event consumer closed"))
            }
        }
    }

    async fn emit_exited(&self, success: bool, message: String) {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {}
            _ = self.events.send(BackendEvent::Exited { success, message }) => {}
        }
    }

    async fn handle_set_model(&mut self, model: &str) -> Result<()> {
        let target = if model == DEFAULT_MODEL {
            self.default_model
                .as_deref()
                .context("ACP agent did not advertise a default model to restore")?
        } else {
            model
        };
        let (next, changed) =
            select_model(&self.connection, &self.session_id, &self.state, target).await?;
        self.state = next;
        if changed {
            // A newly selected model can have a different context window.
            self.context_window = None;
        }
        Ok(())
    }

    async fn handle_set_effort(&mut self, effort: Option<&str>) -> Result<()> {
        let next = match effort {
            Some(effort) => {
                select_effort(
                    &self.connection,
                    &self.session_id,
                    &self.state,
                    effort,
                    true,
                )
                .await?
            }
            None => {
                if self.state.option("thought_level").is_none() {
                    return Ok(());
                }
                let default = self
                    .default_effort
                    .as_deref()
                    .context("ACP agent did not advertise a default effort to restore")?;
                select_effort(
                    &self.connection,
                    &self.session_id,
                    &self.state,
                    default,
                    true,
                )
                .await?
            }
        };
        self.state = next;
        Ok(())
    }

    /// A Claude-shaped frame from the server.
    async fn frame(&mut self, frame: Value) -> Result<()> {
        match frame["type"].as_str() {
            Some("user") => {
                if self.woken {
                    self.queue.push_back(frame);
                    Ok(())
                } else if self.is_running() {
                    if self.can_steer_now() && self.queue.is_empty() {
                        self.start_prompt(frame).await
                    } else {
                        self.queue.push_back(frame);
                        Ok(())
                    }
                } else {
                    self.start_prompt(frame).await
                }
            }
            Some("control_response") => {
                let response = &frame["response"];
                let key = response["request_id"].as_str().unwrap_or("");
                if let Some(request) = self.permissions.remove(key) {
                    self.answer_permission(request, response).await
                } else if let Some((reply, id)) = self.mcp_routes.remove(key) {
                    let message = if response["subtype"] == "error" {
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32603,"message":response["error"]}})
                    } else {
                        response["response"]["mcp_response"].clone()
                    };
                    // The bridge connection may have closed after a turn ended.
                    let _ = reply.send(message).await;
                    self.arm_woken_deadline(WOKEN_SETTLE_AFTER_ACTIVITY);
                    Ok(())
                } else {
                    Ok(())
                }
            }
            Some("control_request") if frame["request"]["subtype"] == "interrupt" => {
                self.interrupt().await
            }
            _ => Ok(()),
        }
    }

    async fn start_prompt(&mut self, frame: Value) -> Result<()> {
        let was_running = self.is_running();
        let mut prompt =
            match prompt_content(&frame["message"]["content"], &self.prompt_capabilities) {
                Ok(prompt) => prompt,
                Err(error) => {
                    if was_running {
                        // Acknowledge consumption so RunState does not stall
                        // waiting for this input while the prior prompt settles.
                        self.emit(json!({"type":"user","isReplay":true,"uuid":frame["uuid"],
                            "parent_tool_use_id":null,"message":{"role":"user","content":[]}}))
                            .await?;
                        self.deferred_error.get_or_insert(error);
                        return Ok(());
                    }
                    self.queue.clear();
                    self.active_tools.clear();
                    self.woken = false;
                    self.woken_idle_deadline = None;
                    let usage = self.turn_usage.take();
                    return self
                        .emit(result_frame(
                            false,
                            Some(&error),
                            usage,
                            self.context_window,
                        ))
                        .await;
                }
            };
        if let Some(instructions) = self.instructions.take() {
            prompt.insert(0, json!({"type":"text","text":instructions}));
        }
        // The replay acknowledgement tells the turn runner this input was consumed.
        self.emit(json!({"type":"user","isReplay":true,"uuid":frame["uuid"],
            "parent_tool_use_id":null,"message":{"role":"user","content":[]}}))
            .await?;
        let id = self.connection.next_id.fetch_add(1, Ordering::Relaxed);
        let params = json!({"sessionId":self.session_id,"prompt":prompt});
        self.in_flight_prompts.lock().unwrap().insert(id);
        if let Err(error) = self
            .connection
            .write(json!({"id":id,"method":"session/prompt","params":params}))
            .await
        {
            self.in_flight_prompts.lock().unwrap().remove(&id);
            if was_running {
                // A timed-out or failed write may have left a partial frame on
                // stdin; fail the transport instead of continuing on a broken pipe.
                return Err(error.context("ACP concurrent session/prompt write failed"));
            }
            let message = format!("ACP session/prompt failed: {error:#}");
            self.queue.clear();
            self.active_tools.clear();
            self.woken = false;
            self.woken_idle_deadline = None;
            let interrupted = std::mem::take(&mut self.cancelled);
            let usage = self.turn_usage.take();
            let mut result = result_frame(interrupted, Some(&message), usage, self.context_window);
            if interrupted {
                result["acp_stop_reason"] = json!("cancelled");
            }
            return self.emit(result).await;
        }
        self.active_prompts.insert(id);
        self.latest_prompt_id = Some(id);
        self.latest_prompt_stop = None;
        if !was_running {
            self.prompt_activity = false;
        }
        self.woken = false;
        self.woken_idle_deadline = None;
        Ok(())
    }

    async fn prompt_finished(&mut self, id: i64, done: Result<Value, RpcFailure>) -> Result<bool> {
        self.active_prompts.remove(&id);
        match done {
            Ok(response) => {
                self.record_usage(&response["usage"]);
                let stop = response["stopReason"].as_str().unwrap_or("end_turn");
                if self.latest_prompt_id == Some(id) {
                    self.latest_prompt_stop = Some(stop.to_owned());
                }
                if !matches!(stop, "end_turn" | "cancelled") {
                    let reason = match stop {
                        "max_tokens" => "The agent stopped at its maximum token limit".to_owned(),
                        "max_turn_requests" => {
                            "The agent stopped at its maximum number of model requests".to_owned()
                        }
                        "refusal" => "The agent refused to continue".to_owned(),
                        other => format!("The agent stopped: {other}"),
                    };
                    self.deferred_error.get_or_insert(reason);
                }
                if self.is_running() {
                    // A concurrent prompt is still in flight. Wait until every
                    // in-flight prompt finishes before emitting the single
                    // terminal result frame.
                    return Ok(true);
                }
                self.prompt_activity = false;
                let final_stop = self
                    .latest_prompt_stop
                    .take()
                    .unwrap_or_else(|| stop.to_owned());
                self.latest_prompt_id = None;
                let interrupted = self.cancelled || final_stop == "cancelled";
                if self.deferred_error.is_none()
                    && !interrupted
                    && final_stop == "end_turn"
                    && let Some(next) = self.queue.pop_front()
                {
                    self.start_prompt(next).await?;
                    return Ok(true);
                }
                self.queue.clear();
                self.active_tools.clear();
                self.woken = false;
                self.woken_idle_deadline = None;
                let effective_stop = if interrupted {
                    "cancelled"
                } else {
                    final_stop.as_str()
                };
                let error = self.deferred_error.take().or_else(|| {
                    (effective_stop == "cancelled")
                        .then(|| "The agent cancelled the turn".to_owned())
                });
                self.cancelled = false;
                let mut result = result_frame(
                    interrupted,
                    error.as_deref(),
                    self.turn_usage.take(),
                    self.context_window,
                );
                result["acp_stop_reason"] = json!(effective_stop);
                self.emit(result).await?;
            }
            Err(error) => {
                let message = format!("ACP session/prompt failed: {error}");
                if self.is_running() {
                    self.deferred_error.get_or_insert(message);
                    return Ok(true);
                }
                self.prompt_activity = false;
                let latest_cancelled =
                    self.latest_prompt_stop.take().as_deref() == Some("cancelled");
                self.latest_prompt_id = None;
                self.queue.clear();
                self.active_tools.clear();
                self.woken = false;
                self.woken_idle_deadline = None;
                let interrupted = std::mem::take(&mut self.cancelled) || latest_cancelled;
                let usage = self.turn_usage.take();
                let final_error = self.deferred_error.take().unwrap_or(message);
                let mut result =
                    result_frame(interrupted, Some(&final_error), usage, self.context_window);
                if interrupted {
                    result["acp_stop_reason"] = json!("cancelled");
                }
                self.emit(result).await?;
            }
        }
        Ok(true)
    }

    async fn interrupt(&mut self) -> Result<()> {
        self.queue.clear();
        self.woken_idle_deadline = None;
        // The client must answer outstanding permission requests as cancelled.
        for (_, request) in self.permissions.drain() {
            let _ = self
                .connection
                .respond(&request.id, json!({"outcome":{"outcome":"cancelled"}}))
                .await;
        }
        if !self.is_running() {
            let was_woken = std::mem::take(&mut self.woken);
            self.active_tools.clear();
            let usage = self.turn_usage.take();
            let mut result = if was_woken {
                self.cancelled = true;
                let _ = self
                    .connection
                    .notify("session/cancel", json!({"sessionId":self.session_id}))
                    .await;
                result_frame(
                    true,
                    Some("The agent cancelled the turn"),
                    usage,
                    self.context_window,
                )
            } else {
                result_frame(true, None, usage, self.context_window)
            };
            result["acp_stop_reason"] = json!("cancelled");
            return self.emit(result).await;
        }
        self.cancelled = true;
        self.connection
            .notify("session/cancel", json!({"sessionId":self.session_id}))
            .await
    }

    async fn agent_message(&mut self, message: Value) -> Result<()> {
        let method = message["method"].as_str().unwrap_or("");
        if let Some(id) = message.get("id").filter(|id| !id.is_null()) {
            return match method {
                "session/request_permission" => {
                    self.permission(id.clone(), &message["params"]).await
                }
                // Filesystem, terminal and elicitation capabilities are not advertised.
                _ => {
                    self.connection
                        .respond_error(
                            id,
                            -32601,
                            &format!("Method not supported by the Codex client: {method}"),
                        )
                        .await
                }
            };
        }
        match method {
            "session/update" if message["params"]["sessionId"] == self.session_id.as_str() => {
                self.update(message["params"]["update"].clone()).await
            }
            "$/cancel_request" => {
                let id = &message["params"]["requestId"];
                let key = self
                    .permissions
                    .iter()
                    .find(|(_, request)| request.id == *id)
                    .map(|(key, _)| key.clone());
                if let Some(key) = key {
                    if let Some(request) = self.permissions.remove(&key) {
                        self.active_tools.remove(&request.call_id);
                    }
                    self.arm_woken_deadline(WOKEN_SETTLE_AFTER_ACTIVITY);
                    self.emit(json!({"type":"control_cancel_request","request_id":key}))
                        .await?;
                    self.flush_concurrent_steers().await?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    async fn update(&mut self, mut update: Value) -> Result<()> {
        let kind = update["sessionUpdate"].as_str().map(str::to_owned);
        match kind.as_deref() {
            // Echoes of the client's own prompt; the facade records input itself.
            Some("user_message_chunk") => {
                if self.is_running() && !self.prompt_activity {
                    self.prompt_activity = true;
                    self.flush_concurrent_steers().await?;
                }
                return Ok(());
            }
            None => return Ok(()),
            Some("usage_update") => {
                self.context_window = update["size"].as_u64().or(self.context_window);
            }
            Some("config_option_update") => {
                if let Some(options) = update["configOptions"].as_array() {
                    self.state.config_options = options.clone();
                }
            }
            Some("tool_call" | "tool_call_update") => {
                let id = update["toolCallId"].as_str().unwrap_or("").to_owned();
                let state = self
                    .tool_state
                    .entry(id.clone())
                    .or_insert_with(|| json!({}));
                merge_tool(state, &update);
                if desktop_tool(state, &self.desktop_tool_names).is_some() {
                    self.desktop_calls.insert(id.clone());
                }
                if self.desktop_calls.contains(&id) {
                    // The server owns the lifecycle of bridged desktop tools.
                    update["desktopTool"] = json!(true);
                    self.active_tools.remove(&id);
                } else if !id.is_empty() {
                    if matches!(state["status"].as_str(), Some("completed" | "failed")) {
                        self.active_tools.remove(&id);
                    } else {
                        self.active_tools.insert(id);
                    }
                }
            }
            _ => {}
        }
        if !self.is_running() && !self.cancelled {
            if !is_quiet_update(kind.as_deref()) {
                self.woken = true;
            }
            if self.woken {
                match kind.as_deref() {
                    Some(
                        "agent_message_chunk"
                        | "compaction_summary_chunk"
                        | "notice"
                        | "compaction_update",
                    ) => {
                        self.arm_woken_deadline(WOKEN_SETTLE_AFTER_TEXT);
                    }
                    Some("usage_update") => {
                        self.arm_woken_deadline(WOKEN_SETTLE_AFTER_USAGE);
                    }
                    _ if !is_quiet_update(kind.as_deref()) => {
                        self.arm_woken_deadline(WOKEN_SETTLE_AFTER_ACTIVITY);
                    }
                    _ => {}
                }
            }
        }
        self.emit(json!({"type":"acp","update":update})).await?;
        if self.is_running() && !self.prompt_activity && !is_quiet_update(kind.as_deref()) {
            self.prompt_activity = true;
            self.flush_concurrent_steers().await?;
        }
        Ok(())
    }

    async fn permission(&mut self, id: Value, params: &Value) -> Result<()> {
        if self.cancelled || params["sessionId"] != self.session_id.as_str() {
            return self
                .connection
                .respond(&id, json!({"outcome":{"outcome":"cancelled"}}))
                .await;
        }
        if !self.is_running() {
            self.woken = true;
            self.woken_idle_deadline = None;
        }
        let call = &params["toolCall"];
        let call_id = call["toolCallId"].as_str().unwrap_or("").to_owned();
        let key = format!("acp-permission-{id}");
        // Register the pending permission BEFORE synthesizing the tool update so
        // `update()` cannot flush queued concurrent steers ahead of this approval.
        self.permissions.insert(
            key.clone(),
            PermissionRequest {
                id,
                call_id: call_id.clone(),
                options: params["options"].as_array().cloned().unwrap_or_default(),
            },
        );
        if !self.tool_state.contains_key(&call_id) {
            // Ensure the item exists before its approval is shown.
            let mut update = call.clone();
            update["sessionUpdate"] = json!("tool_call");
            if update["title"].as_str().is_none() {
                update["title"] = json!(call["name"].as_str().unwrap_or("Tool call"));
            }
            self.update(update).await?;
        } else {
            let mut update = call.clone();
            update["sessionUpdate"] = json!("tool_call_update");
            self.update(update).await?;
        }
        let state = self.tool_state[&call_id].clone();
        let (tool, input) = permission_subject(&state, &self.desktop_tool_names);
        self.woken_idle_deadline = None;
        self.emit(json!({"type":"control_request","request_id":key,"request":{
            "subtype":"can_use_tool","tool_name":tool,"input":input,"tool_use_id":call_id,
            "acp_tool_name":state["name"],"decision_reason":state["title"]}}))
            .await
    }

    async fn answer_permission(
        &mut self,
        request: PermissionRequest,
        response: &Value,
    ) -> Result<()> {
        let data = &response["response"];
        let allowed = response["subtype"] == "success" && data["behavior"] == "allow";
        let pick = |kinds: &[&str]| {
            kinds.iter().find_map(|kind| {
                request
                    .options
                    .iter()
                    .find(|option| option["kind"] == *kind)
                    .map(|option| option["optionId"].clone())
            })
        };
        let choice = if allowed {
            // The facade owns session grants. A per-call approval must never
            // install a persistent rule in the provider.
            pick(&["allow_once"])
        } else if data["interrupt"] == true {
            None
        } else {
            pick(&["reject_once", "reject_always"])
        };
        if !allowed || choice.is_none() {
            // A rejected or cancelled permission never executes; do not let its
            // synthesized pending tool keep a woken turn open indefinitely.
            self.active_tools.remove(&request.call_id);
        }
        let outcome = match choice {
            Some(option) => json!({"outcome":"selected","optionId":option}),
            None => json!({"outcome":"cancelled"}),
        };
        self.connection
            .respond(&request.id, json!({"outcome":outcome}))
            .await?;
        if !allowed && data["interrupt"] == true {
            self.interrupt().await?;
        } else {
            self.arm_woken_deadline(WOKEN_SETTLE_AFTER_ACTIVITY);
            self.flush_concurrent_steers().await?;
        }
        Ok(())
    }

    async fn bridge_call(&mut self, call: BridgeCall) -> Result<()> {
        if !self.is_running() {
            self.woken = true;
            self.woken_idle_deadline = None;
        }
        self.mcp_serial += 1;
        let key = format!("acp-mcp-{}", self.mcp_serial);
        self.mcp_routes
            .insert(key.clone(), (call.reply, call.message["id"].clone()));
        self.emit(json!({"type":"control_request","request_id":key,"request":{
            "subtype":"mcp_message","server_name":DESKTOP_SERVER,"message":call.message}}))
            .await?;
        if self.is_running() && !self.prompt_activity {
            self.prompt_activity = true;
            self.flush_concurrent_steers().await?;
        }
        Ok(())
    }
}

fn result_frame(
    interrupted: bool,
    error: Option<&str>,
    usage: Option<TurnUsage>,
    context_window: Option<u64>,
) -> Value {
    let mut frame = json!({"type":"result",
        "subtype": if error.is_none() { "success" } else { "error_during_execution" },
        "is_error": error.is_some() && !interrupted, "result": "",
        "errors": error.into_iter().collect::<Vec<_>>()});
    if let Some(usage) = usage {
        frame["usage"] = usage.to_claude_usage();
    }
    if let Some(size) = context_window {
        frame["modelUsage"] = json!({"acp": {"contextWindow": size}});
    }
    frame
}

/// Convert Claude content blocks from the turn runner into ACP content blocks.
fn prompt_content(content: &Value, capabilities: &Value) -> Result<Vec<Value>, String> {
    let blocks = match content {
        Value::String(text) => return Ok(vec![json!({"type":"text","text":text})]),
        Value::Array(blocks) => blocks,
        _ => return Err("Prompt content must be text or content blocks".into()),
    };
    blocks
        .iter()
        .map(|block| match block["type"].as_str() {
            Some("text") => Ok(json!({"type":"text","text":block["text"]})),
            Some("image") => {
                let source = &block["source"];
                match source["type"].as_str() {
                    Some("base64") if capabilities["image"] == true => Ok(
                        json!({"type":"image","data":source["data"],"mimeType":source["media_type"]}),
                    ),
                    Some("base64") => Err("This ACP agent does not accept image input".into()),
                    Some("url") => {
                        let uri = source["url"].as_str().unwrap_or("");
                        Ok(json!({"type":"resource_link","uri":uri,
                            "name":uri.rsplit('/').next().filter(|name| !name.is_empty()).unwrap_or("image")}))
                    }
                    _ => Err("Unsupported image source".into()),
                }
            }
            _ => Err(format!("Unsupported prompt block {}", block["type"])),
        })
        .collect()
}

/// Fold a tool_call or tool_call_update into the accumulated call state.
pub fn merge_tool(state: &mut Value, update: &Value) {
    for (key, value) in update.as_object().into_iter().flatten() {
        if key != "sessionUpdate" && !value.is_null() {
            state[key] = value.clone();
        }
    }
}

/// The desktop tool a call invokes through the bridge, if any. Agents name MCP
/// tools differently (`mcp__codex_desktop__x`, `x (codex_desktop MCP Server)`),
/// but each includes the server and tool names.
pub fn desktop_tool(call: &Value, names: &[String]) -> Option<String> {
    let label = format!(
        "{} {}",
        call["name"].as_str().unwrap_or(""),
        call["title"].as_str().unwrap_or("")
    );
    if !label.contains(DESKTOP_SERVER) {
        return None;
    }
    names
        .iter()
        .filter(|name| label.contains(name.as_str()))
        .max_by_key(|name| name.len())
        .cloned()
}

/// The command text of an execute call.
pub fn command_text(call: &Value) -> String {
    let input = &call["rawInput"];
    match &input["command"] {
        Value::String(command) => command.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(" "),
        _ => input["cmd"]
            .as_str()
            .or(call["title"].as_str())
            .unwrap_or("")
            .to_owned(),
    }
}

/// The primary file a call touches: a diff's path, else its first location.
pub fn call_path(call: &Value) -> Option<&str> {
    call["content"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|content| content["type"] == "diff")
        .and_then(|diff| diff["path"].as_str())
        .or_else(|| call["locations"][0]["path"].as_str())
}

/// The Claude-style tool name and input whose approval UI fits this call.
fn permission_subject(call: &Value, desktop_names: &[String]) -> (String, Value) {
    if let Some(name) = desktop_tool(call, desktop_names)
        && (call["rawInput"].is_object() || call["rawInput"].is_null())
    {
        let input = if call["rawInput"].is_object() {
            call["rawInput"].clone()
        } else {
            json!({})
        };
        return (format!("mcp__{DESKTOP_SERVER}__{name}"), input);
    }
    match call["kind"].as_str() {
        Some("execute") => ("Bash".into(), json!({"command":command_text(call)})),
        Some("edit" | "delete" | "move") => (
            "Edit".into(),
            json!({"file_path":call_path(call).or(call["title"].as_str()).unwrap_or("")}),
        ),
        Some("read") if call_path(call).is_some() => {
            ("Read".into(), json!({"file_path":call_path(call)}))
        }
        _ => {
            let name = call["title"]
                .as_str()
                .or(call["name"].as_str())
                .filter(|name| !name.is_empty())
                .unwrap_or("tool");
            let input = if call["rawInput"].is_object() {
                call["rawInput"].clone()
            } else {
                json!({})
            };
            (name.to_owned(), input)
        }
    }
}

/// A private Unix socket for the agent's stdio MCP relay.
struct Bridge {
    directory: PathBuf,
    socket: PathBuf,
    calls: Arc<OnceLock<mpsc::Sender<BridgeCall>>>,
}

impl Bridge {
    fn start(tools: Vec<Value>, cancel: CancellationToken) -> Result<Self> {
        // Socket paths are limited to about 100 bytes, so use the short
        // temporary directory rather than the facade state directory.
        let directory = std::env::temp_dir().join(format!(
            "claudex-mcp-{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        ));
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .context("creating MCP bridge directory")?;
        let bridge = Self {
            socket: directory.join("mcp.sock"),
            directory,
            calls: Arc::default(),
        };
        let listener =
            tokio::net::UnixListener::bind(&bridge.socket).context("binding MCP bridge")?;
        let tools = Arc::new(tools);
        let calls = bridge.calls.clone();
        tokio::spawn(async move {
            loop {
                let stream = tokio::select! {
                    _ = cancel.cancelled() => return,
                    accepted = listener.accept() => match accepted {
                        Ok((stream, _)) => stream,
                        Err(_) => return,
                    },
                };
                tokio::spawn(serve_bridge_connection(
                    stream,
                    tools.clone(),
                    calls.clone(),
                    cancel.clone(),
                ));
            }
        });
        Ok(bridge)
    }

    fn server_entry(&self) -> Result<Value> {
        let (command, args) = crate::cli::mcp_bridge_command(&self.socket)?;
        Ok(json!({"name":DESKTOP_SERVER,"command":command,"args":args,"env":[]}))
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket);
        let _ = std::fs::remove_dir(&self.directory);
    }
}

async fn serve_bridge_connection(
    stream: tokio::net::UnixStream,
    tools: Arc<Vec<Value>>,
    calls: Arc<OnceLock<mpsc::Sender<BridgeCall>>>,
    cancel: CancellationToken,
) {
    let (read, mut write) = stream.into_split();
    let (reply_tx, mut replies) = mpsc::channel::<Value>(32);
    let writer = tokio::spawn(async move {
        while let Some(message) = replies.recv().await {
            let mut bytes = message.to_string().into_bytes();
            bytes.push(b'\n');
            if write.write_all(&bytes).await.is_err() {
                return;
            }
        }
    });
    let mut lines = tokio::io::BufReader::new(read).lines();
    loop {
        let line = tokio::select! {
            _ = cancel.cancelled() => break,
            line = lines.next_line() => match line {
                Ok(Some(line)) => line,
                _ => break,
            },
        };
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            let _ = reply_tx
                .send(json!({"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}))
                .await;
            continue;
        };
        match crate::backend::mcp_local(&message, &tools) {
            crate::backend::McpLocal::Reply(reply) => {
                let _ = reply_tx.send(reply).await;
            }
            crate::backend::McpLocal::Notification => {}
            crate::backend::McpLocal::Call => {
                let Some(calls) = calls.get() else {
                    let _ = reply_tx
                        .send(json!({"jsonrpc":"2.0","id":message["id"],"error":{
                            "code":-32000,"message":"ACP session setup is still in progress"}}))
                        .await;
                    continue;
                };
                if calls
                    .send(BridgeCall {
                        message,
                        reply: reply_tx.clone(),
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
    }
    drop(reply_tx);
    let _ = writer.await;
}

/// Relay an agent-launched stdio MCP server to the facade's bridge socket.
#[cfg(unix)]
pub async fn run_bridge(socket: &Path) -> Result<()> {
    let stream = tokio::net::UnixStream::connect(socket)
        .await
        .with_context(|| format!("connecting MCP bridge {}", socket.display()))?;
    let (mut read, mut write) = stream.into_split();
    let input = async {
        tokio::io::copy(&mut tokio::io::stdin(), &mut write).await?;
        write.shutdown().await
    };
    let output = async {
        let mut stdout = tokio::io::stdout();
        tokio::io::copy(&mut read, &mut stdout).await?;
        stdout.flush().await
    };
    // Either side closing ends the relay: the agent stopped the server, or
    // the turn that owned the bridge finished.
    tokio::select! {
        result = input => result?,
        result = output => result?,
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_flattens_groups_and_maps_thought_levels() {
        let state = SessionState::from_response(&json!({"configOptions":[
            {"id":"model","name":"Model","category":"model","type":"select","currentValue":"a",
             "options":[{"group":"g","name":"Group","options":[{"value":"a","name":"Model A"}]},
                        {"value":"b","name":"Model B","description":"Second"}]},
            {"id":"effort","name":"Effort","category":"thought_level","type":"select","currentValue":"low",
             "options":[{"value":"low","name":"Low"},{"value":"High","name":"High"},{"value":"turbo","name":"Turbo"}]}
        ]}));
        assert_eq!(
            state.catalog(),
            json!([
                {"value":"a","displayName":"Model A","description":"","supportedEffortLevels":["low","high"]},
                {"value":"b","displayName":"Model B","description":"Second","supportedEffortLevels":["low","high"]}
            ])
        );
        let legacy = SessionState::from_response(&json!({"models":{"currentModelId":"x",
            "availableModels":[{"modelId":"x","name":"X"}]}}));
        assert_eq!(
            legacy.catalog(),
            json!([{"value":"x","displayName":"X","description":"","supportedEffortLevels":[]}])
        );
    }

    #[test]
    fn permission_subjects_select_matching_approval_ui() {
        let names = vec!["lookup".to_owned()];
        let execute = json!({"kind":"execute","title":"Run","rawInput":{"command":["ls","-la"]}});
        assert_eq!(
            permission_subject(&execute, &names),
            ("Bash".into(), json!({"command":"ls -la"}))
        );
        let edit = json!({"kind":"edit","title":"Edit","content":[{"type":"diff","path":"/w/a.rs","newText":"x"}]});
        assert_eq!(
            permission_subject(&edit, &names),
            ("Edit".into(), json!({"file_path":"/w/a.rs"}))
        );
        let read = json!({"kind":"read","title":"Read","locations":[{"path":"/w/b.rs"}]});
        assert_eq!(
            permission_subject(&read, &names),
            ("Read".into(), json!({"file_path":"/w/b.rs"}))
        );
        let desktop =
            json!({"kind":"other","title":"mcp__codex_desktop__lookup","rawInput":{"id":1}});
        assert_eq!(
            permission_subject(&desktop, &names),
            ("mcp__codex_desktop__lookup".into(), json!({"id":1}))
        );
        let zero_arg = json!({"kind":"other","name":"mcp_codex_desktop_lookup","rawInput":null});
        assert_eq!(
            permission_subject(&zero_arg, &names),
            ("mcp__codex_desktop__lookup".into(), json!({}))
        );
        let gemini = json!({"title":"lookup (codex_desktop MCP Server)","rawInput":{"id":2}});
        assert_eq!(desktop_tool(&gemini, &names).as_deref(), Some("lookup"));
        let fetch = json!({"kind":"fetch","title":"Fetch page","rawInput":{"url":"u"}});
        assert_eq!(
            permission_subject(&fetch, &names),
            ("Fetch page".into(), json!({"url":"u"}))
        );
    }

    #[test]
    fn prompt_blocks_respect_agent_capabilities() {
        let image = json!([{"type":"text","text":"see"},
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA=="}}]);
        assert!(prompt_content(&image, &json!({"image":false})).is_err());
        assert_eq!(
            prompt_content(&image, &json!({"image":true})).unwrap(),
            vec![
                json!({"type":"text","text":"see"}),
                json!({"type":"image","data":"AA==","mimeType":"image/png"})
            ]
        );
        assert_eq!(
            prompt_content(&json!("plain"), &json!({})).unwrap(),
            vec![json!({"type":"text","text":"plain"})]
        );
    }

    #[test]
    fn results_carry_usage_and_context_window() {
        let mut usage = TurnUsage::from_acp(
            &json!({"inputTokens":100,"outputTokens":7,"totalTokens":107,"cachedReadTokens":60}),
        )
        .unwrap();
        let frame = result_frame(false, None, Some(usage), Some(200_000));
        assert_eq!(frame["subtype"], "success");
        assert_eq!(frame["usage"]["input_tokens"], 40);
        assert_eq!(frame["usage"]["cache_read_input_tokens"], 60);
        assert_eq!(frame["modelUsage"]["acp"]["contextWindow"], 200_000);
        usage.add(
            TurnUsage::from_acp(
                &json!({"inputTokens":50,"outputTokens":5,"totalTokens":55,"cachedReadTokens":20,"cachedWriteTokens":10}),
            )
            .unwrap(),
        );
        let chained = result_frame(false, None, Some(usage), Some(200_000));
        assert_eq!(chained["usage"]["input_tokens"], 60);
        assert_eq!(chained["usage"]["cache_read_input_tokens"], 80);
        assert_eq!(chained["usage"]["cache_creation_input_tokens"], 10);
        assert_eq!(chained["usage"]["output_tokens"], 12);
        let interrupted = result_frame(true, Some("cancelled"), None, None);
        assert_eq!(interrupted["is_error"], false);
        assert_eq!(interrupted["subtype"], "error_during_execution");
    }

    #[test]
    fn concurrent_prompt_steer_detects_antigravity_1_5_plus_and_explicit_capability() {
        let agent = |name: &str, version: &str, capabilities: Value| Agent {
            capabilities,
            auth_methods: Value::Null,
            info: json!({"name": name, "version": version}),
        };
        assert!(
            agent("Antigravity ACP Server", "1.6.1", json!({})).supports_concurrent_prompt_steer()
        );
        assert!(
            agent("Antigravity ACP Server", "1.5.0", json!({})).supports_concurrent_prompt_steer()
        );
        assert!(
            !agent("Antigravity ACP Server", "1.5.0-rc.1", json!({}))
                .supports_concurrent_prompt_steer()
        );
        assert!(
            agent("Antigravity ACP Server", "1.6.0-rc.1", json!({}))
                .supports_concurrent_prompt_steer()
        );
        assert!(
            !agent("Antigravity ACP Server", "1.5.0.extra", json!({}))
                .supports_concurrent_prompt_steer()
        );
        assert!(
            !agent("Antigravity ACP Server", "1.4.9", json!({})).supports_concurrent_prompt_steer()
        );
        assert!(
            !agent(
                "Antigravity ACP Server",
                "1.6.1",
                json!({"promptCapabilities":{"concurrentSteer":false}})
            )
            .supports_concurrent_prompt_steer()
        );
        assert!(!agent("fake-acp", "2.0.0", json!({})).supports_concurrent_prompt_steer());
        assert!(
            agent(
                "custom-agy",
                "1.5.0",
                json!({"_meta":{"antigravity":{"tier":true}}})
            )
            .supports_concurrent_prompt_steer()
        );
        assert!(
            agent(
                "generic",
                "0.1.0",
                json!({"promptCapabilities":{"concurrentSteer":true}})
            )
            .supports_concurrent_prompt_steer()
        );
    }
}
