use std::{ffi::OsString, path::PathBuf, time::Duration};

use crate as claude_codex_server;
use crate::{
    backend::{BackendConfig, BackendProtocol},
    server::ServerConfig,
    transport,
};
use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use tokio_util::sync::CancellationToken;

pub const DESKTOP_COMMAND: &str = "desktop";

#[cfg(unix)]
pub(crate) fn mcp_bridge_command(socket: &std::path::Path) -> Result<(PathBuf, Vec<String>)> {
    #[cfg(target_os = "macos")]
    let (command, flag) = (PathBuf::from("/usr/bin/nc"), "-U");
    #[cfg(not(target_os = "macos"))]
    let (command, flag) = (std::env::current_exe()?, "--socket");
    let mut args = Vec::new();
    #[cfg(not(target_os = "macos"))]
    args.push("mcp-bridge".into());
    args.extend([
        flag.into(),
        socket
            .to_str()
            .context("MCP socket path must be UTF-8")?
            .into(),
    ]);
    Ok((command, args))
}

#[derive(Parser)]
#[command(
    version = concat!("0.179.0 (claude-codex-server ", env!("CARGO_PKG_VERSION"), "; core protocol subset)"),
    name = "comradex",
    bin_name = "comradex",
    about = "Codex app-server protocol over Claude Code's streaming subprocess"
)]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,
    #[arg(long, global = true)]
    sock: Option<PathBuf>,
    /// Desktop bootstrap currently passes features.code_mode_host=true.
    #[arg(short = 'c', long = "config", global = true)]
    config: Vec<String>,
    #[arg(long, default_value = "stdio://", global = true)]
    listen: String,
    #[arg(long, global = true)]
    stdio: bool,
    #[arg(
        long,
        env = "CLAUDE_CODE_EXECUTABLE",
        default_value = "claude",
        global = true
    )]
    claude: PathBuf,
    /// Passed directly to Claude; repeat for each argument. Intended for deployment configuration.
    #[arg(long, allow_hyphen_values = true, global = true)]
    claude_arg: Vec<String>,
    /// Separate state directory; never points at or modifies CODEX_HOME.
    #[arg(long, env = "CLAUDE_CODEX_HOME", global = true)]
    state_dir: Option<PathBuf>,
    /// Default model: sonnet for Claude; the agent's own default for ACP agents.
    #[arg(long, global = true)]
    model: Option<String>,
    /// Serve an Agent Client Protocol (v1) agent instead of Claude, e.g. `opencode`.
    #[arg(long, global = true)]
    acp_agent: Option<PathBuf>,
    /// Passed to the ACP agent; repeat for each argument, e.g. `--acp-arg=acp`.
    #[arg(
        long,
        allow_hyphen_values = true,
        global = true,
        requires = "acp_agent"
    )]
    acp_arg: Vec<String>,
    /// Model provider id reported to Codex (default: the agent executable name).
    #[arg(long, global = true, requires = "acp_agent")]
    provider_id: Option<String>,
    /// Model provider display name (default: the provider id).
    #[arg(long, global = true, requires = "acp_agent")]
    provider_name: Option<String>,
    #[arg(long, default_value_t = 60, global = true)]
    initialize_timeout_seconds: u64,
    #[arg(long, default_value_t = 300, global = true)]
    approval_timeout_seconds: u64,
    /// Keep a thread's Claude process this long after a turn so the next turn
    /// reuses it and its prompt cache; 0 starts a new process for every turn.
    #[arg(long, default_value_t = 3600, global = true)]
    idle_session_timeout_seconds: u64,
    /// Idle Claude processes kept across all threads; the oldest closes first.
    #[arg(long, default_value_t = 8, global = true)]
    max_idle_sessions: usize,
    /// Claude model that automatically reviews ACP agent permission requests.
    #[arg(long, default_value = "sonnet", global = true)]
    auto_review_model: String,
    /// Deadline for one automatic review; it then fails closed.
    #[arg(long, default_value_t = 90, global = true)]
    auto_review_timeout_seconds: u64,
    /// Replace PATH with the one the user's interactive login shell configures,
    /// so a LaunchAgent-started server matches the user's terminal.
    #[arg(long, global = true)]
    login_shell_path: bool,
    #[arg(long, global = true, hide = true)]
    hosted: bool,
}

#[derive(Subcommand)]
enum Command {
    #[command(hide = true)]
    SandboxProxyConnect { host: String, port: u16 },
    /// Relay an ACP agent's stdio MCP connection to the desktop tool bridge.
    #[cfg(unix)]
    #[command(hide = true)]
    McpBridge {
        #[arg(long)]
        socket: PathBuf,
    },
    /// Run the Codex-compatible app-server (also the default without a command).
    AppServer {
        #[command(subcommand)]
        action: Option<AppServerAction>,
    },
    /// Install this binary and its isolated macOS desktop connection.
    #[cfg(unix)]
    Install {
        /// Skip the dedicated localhost SSH connection; the local desktop
        /// router then reaches Claude without Remote Login.
        #[arg(long)]
        no_ssh: bool,
        /// Native authentication context; upgrades preserve the saved choice.
        #[arg(long, value_enum)]
        auth_session: Option<claude_codex_server::install::AuthSession>,
    },
    /// Add selected ACP models to the existing local desktop router.
    #[cfg(unix)]
    LocalAcp {
        /// Expose another model or glob pattern (for example `gemini-*`) from the same agent. Repeat to include more.
        #[arg(long = "include-model", value_name = "MODEL")]
        include_models: Vec<String>,
    },
    /// Add MLX-Serve models to the existing picker using native Codex tools.
    #[cfg(unix)]
    Mlx {
        /// MLX-Serve's OpenAI-compatible API base URL.
        #[arg(long, default_value = claude_codex_server::local_provider::MLX_URL)]
        url: String,
    },
    /// Add a self-hosted Responses-compatible endpoint to the local picker.
    #[cfg(unix)]
    LocalProvider {
        /// OpenAI-compatible base URL; the server must implement /responses.
        #[arg(long)]
        url: String,
        #[arg(long, default_value = "Self-hosted")]
        name: String,
        /// Working context window for models whose server does not advertise one.
        #[arg(long)]
        context_window: Option<u64>,
        /// Environment variable containing the server's API key (never the key itself).
        #[arg(long)]
        env_key: Option<String>,
        /// Server implements Codex custom tools and client-side tool search.
        #[arg(long)]
        codex_tools: bool,
        /// Server supports the Responses reasoning-effort parameter.
        #[arg(long)]
        reasoning: bool,
    },
    /// Check executables, service, local SSH, and native Claude authentication.
    #[cfg(unix)]
    Doctor,
    /// Manage the per-user macOS LaunchAgent.
    #[cfg(unix)]
    Service {
        #[arg(value_enum)]
        action: claude_codex_server::install::ServiceAction,
        /// Explicitly allow stopping active conversations.
        #[arg(long)]
        force: bool,
    },
    /// Stand in for genuine Codex as the desktop's local CLI. The desktop's
    /// app-server launch is routed between Codex and the Claude facade
    /// (reached through --sock); every other invocation runs Codex unchanged.
    #[cfg(unix)]
    Route {
        /// The genuine Codex executable the desktop would otherwise run.
        #[arg(long, env = "CLAUDE_CODEX_ROUTER_CODEX")]
        codex: PathBuf,
        /// Also append router diagnostics to this file.
        #[arg(long)]
        log: Option<PathBuf>,
        /// Codex command-line arguments exactly as the desktop passed them.
        #[arg(last = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Remove the service and managed SSH entries, keeping conversations and keys.
    #[cfg(unix)]
    Uninstall {
        #[arg(long)]
        force: bool,
    },
}

#[derive(Subcommand)]
enum AppServerAction {
    /// Proxy bytes to the private desktop socket; does not open the state store.
    Proxy,
}

#[cfg(unix)]
pub enum LegacyManagement {
    Install {
        claude: PathBuf,
        ssh: bool,
        auth_session: Option<crate::install::AuthSession>,
        agent: Option<crate::acp::AcpAgent>,
    },
    Uninstall {
        force: bool,
        agent: Option<crate::acp::AcpAgent>,
    },
    Service {
        action: crate::install::ServiceAction,
        force: bool,
        agent: Option<crate::acp::AcpAgent>,
    },
    Doctor {
        claude: PathBuf,
        agent: Option<crate::acp::AcpAgent>,
    },
    LocalAcp {
        agent: crate::acp::AcpAgent,
        models: Vec<String>,
    },
    Provider(crate::local_provider::Config),
}

impl Args {
    fn agent(&self) -> Result<Option<crate::acp::AcpAgent>> {
        self.acp_agent
            .as_ref()
            .map(|executable| {
                crate::acp::AcpAgent::new(
                    executable.clone(),
                    self.acp_arg.clone(),
                    self.provider_id.clone(),
                    self.provider_name.clone(),
                    self.model.clone(),
                    self.initialize_timeout_seconds,
                )
            })
            .transpose()
    }

    #[cfg(unix)]
    fn legacy_management(&self) -> Result<Option<LegacyManagement>> {
        Ok(Some(match &self.command {
            Some(Command::Install {
                no_ssh,
                auth_session,
            }) => LegacyManagement::Install {
                claude: self.claude.clone(),
                ssh: !no_ssh,
                auth_session: *auth_session,
                agent: self.agent()?,
            },
            Some(Command::Uninstall { force }) => LegacyManagement::Uninstall {
                force: *force,
                agent: self.agent()?,
            },
            Some(Command::Service { action, force }) => LegacyManagement::Service {
                action: *action,
                force: *force,
                agent: self.agent()?,
            },
            Some(Command::Doctor) => LegacyManagement::Doctor {
                claude: self.claude.clone(),
                agent: self.agent()?,
            },
            Some(Command::LocalAcp { include_models }) => LegacyManagement::LocalAcp {
                agent: self
                    .agent()?
                    .context("Pass --acp-agent and --model to configure an ACP agent")?,
                models: include_models.clone(),
            },
            Some(Command::Mlx { url }) => {
                let mut config = crate::local_provider::Config::new(url, "MLX-Serve");
                config.reasoning = true;
                LegacyManagement::Provider(config)
            }
            Some(Command::LocalProvider {
                url,
                name,
                context_window,
                env_key,
                codex_tools,
                reasoning,
            }) => {
                let mut config = crate::local_provider::Config::new(url, name);
                config.context_window = *context_window;
                config.env_key = env_key.clone();
                config.codex_tools = *codex_tools;
                config.reasoning = *reasoning;
                config.selected_models = self.model.clone().into_iter().collect();
                LegacyManagement::Provider(config)
            }
            _ => return Ok(None),
        }))
    }
}

pub fn run_cli(
    arguments: impl IntoIterator<Item = OsString>,
    #[cfg(unix)] on_management: impl FnOnce(LegacyManagement) -> Result<()>,
) -> Result<()> {
    let args = Args::parse_from(arguments);
    #[cfg(unix)]
    if let Some(command) = args.legacy_management()? {
        return on_management(command);
    }
    #[cfg(unix)]
    if let Some(Command::Route {
        codex,
        args: codex_args,
        ..
    }) = &args.command
        && !claude_codex_server::router::is_app_server_launch(codex_args)
    {
        use std::os::unix::process::CommandExt;
        // Replace this process so exit status, signals, and stdio are Codex's own.
        let error = std::process::Command::new(codex).args(codex_args).exec();
        return Err(error).with_context(|| format!("Cannot run {}", codex.display()));
    }
    #[cfg(unix)]
    if args.hosted
        && let Some(Command::Route {
            codex,
            args: codex_args,
            ..
        }) = &args.command
    {
        let socket = args.sock.clone().map_or_else(default_socket, Ok)?;
        let root = crate::local_acp::LocalAcp::root_for_socket(&socket)
            .context("Hosted routing requires the installed app-server socket layout")?;
        return crate::router_host::launch(root, codex, codex_args);
    }
    #[cfg(unix)]
    if args.hosted
        && matches!(
            &args.command,
            Some(Command::AppServer {
                action: Some(AppServerAction::Proxy)
            })
        )
    {
        let socket = args.sock.clone().map_or_else(default_socket, Ok)?;
        return crate::router_host::exec_proxy(&socket);
    }
    #[cfg(unix)]
    if args.hosted {
        bail!("A hosted launcher can only connect to the Comradex service");
    }
    // Children inherit PATH, so set it before the runtime starts other threads.
    if args.login_shell_path {
        match claude_codex_server::shell_env::login_shell()
            .context("Cannot determine the login shell")
            .and_then(|shell| claude_codex_server::shell_env::login_path(&shell))
        {
            // SAFETY: single-threaded; no runtime or other thread exists yet.
            Ok(path) => unsafe { std::env::set_var("PATH", path) },
            Err(error) => eprintln!("Keeping the inherited PATH: {error:#}"),
        }
    }
    #[cfg(target_os = "macos")]
    let codex_connection = if let Some(Command::Route {
        codex,
        args: codex_args,
        ..
    }) = &args.command
    {
        // SAFETY: this is before the runtime or any other threads are started.
        unsafe { claude_codex_server::router::prepare_local_launch(codex, codex_args)? }
    } else {
        None
    };
    #[cfg(all(unix, not(target_os = "macos")))]
    let codex_connection = None;
    #[cfg(unix)]
    let router_child = codex_connection.is_some();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(run(
        args,
        #[cfg(unix)]
        codex_connection,
    ));
    // A router child must exit when Codex exits even if the desktop still has
    // stdin open. Tokio's blocking stdin reader otherwise prevents shutdown.
    #[cfg(unix)]
    if router_child {
        runtime.shutdown_timeout(Duration::from_secs(1));
    }
    result
}

async fn run(
    args: Args,
    #[cfg(unix)] codex_connection: Option<std::os::unix::net::UnixStream>,
) -> Result<()> {
    let acp = args.agent()?;
    if let Some(Command::SandboxProxyConnect { host, port }) = &args.command {
        return claude_codex_server::ssh_proxy::connect(host, *port);
    }
    #[cfg(unix)]
    if let Some(Command::McpBridge { socket }) = &args.command {
        return claude_codex_server::acp::run_bridge(socket).await;
    }
    #[cfg(unix)]
    if let Some(Command::Route {
        codex,
        log,
        args: codex_args,
        ..
    }) = &args.command
    {
        let socket = match &args.sock {
            Some(path) => Some(path.clone()),
            None => default_socket().ok(),
        };
        return claude_codex_server::router::run(
            codex,
            codex_args,
            socket,
            log.clone(),
            codex_connection,
        )
        .await;
    }
    // This flag enables a Codex-specific host service; it does not change Claude
    // execution. Reject other overrides instead of silently discarding settings.
    for config in &args.config {
        if config != "features.code_mode_host=true" {
            bail!("Unsupported Codex config override: {config}");
        }
    }
    if matches!(
        args.command,
        Some(Command::AppServer {
            action: Some(AppServerAction::Proxy)
        })
    ) {
        let socket = match args.sock {
            Some(path) => path,
            None => default_socket()?,
        };
        return proxy(socket).await;
    }
    if args.sock.is_some() {
        bail!("--sock requires app-server proxy");
    }
    #[cfg(unix)]
    let local_acp = if !args.stdio && args.listen == "unix://" && acp.is_none() {
        let socket = default_socket()?;
        claude_codex_server::local_acp::LocalAcp::root_for_socket(&socket).and_then(|root| {
            match claude_codex_server::local_acp::LocalAcp::read(root) {
                Ok(config) => config.map(|config| (root.to_owned(), config)),
                Err(error) => {
                    eprintln!("Local ACP configuration is unavailable: {error:#}");
                    None
                }
            }
        })
    } else {
        None
    };
    let endpoint = if args.stdio {
        "stdio://".to_owned()
    } else if args.listen == "unix://" {
        let path = default_socket()?;
        std::fs::create_dir_all(path.parent().unwrap())?;
        format!("unix://{}", path.display())
    } else {
        args.listen
    };
    // Each agent keeps its own threads; one process owns a state directory.
    let state_name = match &acp {
        Some(agent) => format!("claude-codex-server-{}", agent.provider_id),
        None => "claude-codex-server".to_owned(),
    };
    let state = args.state_dir.unwrap_or_else(|| {
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".local/state")
            .join(&state_name)
    });
    // Claude threads use Claude's native auto mode; ACP agents are reviewed by Claude.
    let reviewer = claude_codex_server::auto_review::ReviewerConfig {
        executable: args.claude.clone(),
        model: args.auto_review_model.clone(),
        timeout: Duration::from_secs(args.auto_review_timeout_seconds),
    };
    let serves_acp = acp.is_some();
    let (backend, default_model, provider) = match acp {
        Some(agent) => {
            if !args.claude_arg.is_empty() {
                bail!("--claude-arg does not apply to an ACP agent; use --acp-arg");
            }
            (
                BackendConfig {
                    executable: agent.executable,
                    extra_args: agent.args,
                    initialize_timeout: Duration::from_secs(args.initialize_timeout_seconds),
                    protocol: BackendProtocol::Acp,
                    home: None,
                },
                agent
                    .model
                    .unwrap_or_else(|| claude_codex_server::acp::DEFAULT_MODEL.into()),
                claude_codex_server::protocol::Provider {
                    id: agent.provider_id,
                    name: agent.provider_name,
                },
            )
        }
        None => (
            BackendConfig {
                executable: args.claude,
                extra_args: args.claude_arg,
                initialize_timeout: Duration::from_secs(args.initialize_timeout_seconds),
                protocol: BackendProtocol::Claude,
                home: None,
            },
            args.model.unwrap_or_else(|| "sonnet".into()),
            claude_codex_server::protocol::Provider::default(),
        ),
    };
    let default_cwd = std::env::current_dir()?;
    let config = ServerConfig {
        backend,
        default_cwd: default_cwd.clone(),
        default_model,
        approval_timeout: Duration::from_secs(args.approval_timeout_seconds),
        idle_session_timeout: Duration::from_secs(args.idle_session_timeout_seconds),
        max_idle_sessions: args.max_idle_sessions,
        reviewer: serves_acp.then(|| reviewer.clone()),
        path: None,
        codex_plugins: None,
    };
    // Register handlers before a listener can advertise readiness.
    let termination = termination()?;
    let shutdown = CancellationToken::new();
    #[cfg(unix)]
    let local_acp = local_acp.map(|(root, config)| {
        let shutdown = shutdown.child_token();
        let cwd = default_cwd.clone();
        tokio::spawn(async move {
            if let Err(error) = config
                .serve(&root, cwd, reviewer, None, None, shutdown)
                .await
            {
                eprintln!("Local ACP server stopped: {error:#}");
            }
        })
    });
    let facade = transport::serve_facade(&endpoint, state, config, provider, shutdown.clone());
    tokio::pin!(facade);
    let result = tokio::select! {
        result = &mut facade => result,
        _ = termination => {
            shutdown.cancel();
            facade.await
        },
    };
    shutdown.cancel();
    #[cfg(unix)]
    if let Some(worker) = local_acp {
        let _ = worker.await;
    }
    result
}

fn default_socket() -> Result<PathBuf> {
    // Deliberately do not default to CODEX_HOME: the facade must never bind the
    // real Codex control socket, even when launched without deployment settings.
    let home = std::env::var_os("CLAUDE_CODEX_SOCKET_DIR")
        .map(PathBuf::from)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "Set CLAUDE_CODEX_SOCKET_DIR to a dedicated absolute directory for unix:// or proxy"
            )
        })?;
    if !home.is_absolute() {
        bail!("CLAUDE_CODEX_SOCKET_DIR must be absolute");
    }
    Ok(home.join("app-server-control.sock"))
}

#[cfg(unix)]
async fn proxy(path: PathBuf) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let stream = tokio::net::UnixStream::connect(path).await?;
    let (mut read, mut write) = stream.into_split();
    let input = async {
        tokio::io::copy(&mut tokio::io::stdin(), &mut write).await?;
        match write.shutdown().await {
            // The WebSocket peer may have completed its close handshake before
            // stdin reaches EOF. That is a normal proxy shutdown on macOS.
            Err(error) if error.kind() == std::io::ErrorKind::NotConnected => Ok(()),
            result => result,
        }
    };
    let output = async {
        let mut stdout = tokio::io::stdout();
        tokio::io::copy(&mut read, &mut stdout).await?;
        stdout.flush().await
    };
    tokio::try_join!(input, output)?;
    Ok(())
}

#[cfg(not(unix))]
async fn proxy(_path: PathBuf) -> Result<()> {
    bail!("Desktop SSH proxy requires Unix sockets")
}

fn termination() -> Result<impl std::future::Future<Output = ()>> {
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("Register SIGTERM handler")?;
    #[cfg(unix)]
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .context("Register SIGINT handler")?;
    Ok(async move {
        #[cfg(unix)]
        tokio::select! { _ = interrupt.recv() => {}, _ = terminate.recv() => {} }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    })
}

/// Homebrew keg paths (`<prefix>/Cellar/<formula>/<version>/...`) are deleted
/// when the formula is upgraded, which strands the LaunchAgent with a missing
/// executable. Prefer the version-independent `<prefix>/opt/<formula>/...`
/// symlink when it resolves to the same binary.
pub fn stable_executable_path(canonical: PathBuf) -> PathBuf {
    let components: Vec<_> = canonical.components().collect();
    let Some(cellar) = components
        .iter()
        .position(|component| component.as_os_str() == "Cellar")
    else {
        return canonical;
    };
    // <prefix>/Cellar/<formula>/<version>/<rest...>
    if components.len() < cellar + 4 {
        return canonical;
    }
    let mut candidate = PathBuf::new();
    for component in &components[..cellar] {
        candidate.push(component);
    }
    candidate.push("opt");
    candidate.push(components[cellar + 1]);
    for component in &components[cellar + 3..] {
        candidate.push(component);
    }
    match std::fs::canonicalize(&candidate) {
        Ok(resolved) if resolved == canonical => candidate,
        _ => canonical,
    }
}
