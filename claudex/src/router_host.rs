//! Host desktop router connections in the daemon. A local launcher hands off
//! its desktop pipes, then replaces itself with genuine Codex.
use std::{
    io::{self, IoSlice, IoSliceMut, Read},
    mem::MaybeUninit,
    os::{
        fd::{AsFd, OwnedFd},
        unix::{net::UnixStream as StdUnixStream, process::CommandExt},
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use rustix::{
    fs::{FileType, fstat},
    io::{FdFlags, fcntl_setfd},
    net::{
        RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
        SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
    },
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, Interest},
    net::{UnixStream, unix::pipe},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use crate::{
    local_acp::HostedAcp,
    remote_control::{
        self, CODEX_REMOTE_CONTROL_DISABLED_ENV, RemoteControlHandle, RemoteControlSeed,
    },
    router::{self, Connection, NativeEnvironment},
    transport::bind_private_socket,
};

const ATTACH: u8 = 1;
const ATTACH_V2: u8 = 2;
const FLAG_DISABLE_REMOTE_CONTROL: u8 = 1;
const FLAG_CODEX_SOCKET: u8 = 2;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_ROUTERS: usize = 64;

pub fn socket(root: &Path) -> PathBuf {
    root.join("sockets/router.sock")
}

pub fn remote_socket(root: &Path) -> PathBuf {
    root.join("sockets/remote-router.sock")
}

pub fn launch(root: &Path, codex: &Path, args: &[String]) -> Result<()> {
    if router::is_desktop_proxy(args) {
        // SSH keeps its original stdio connection connected to the daemon.
        return exec_proxy(&remote_socket(root));
    }
    let control = match StdUnixStream::connect(socket(root)) {
        Ok(control) => control,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            // The Desktop launcher may outlive an intentionally stopped or
            // removed daemon. Codex can still serve its own chats directly.
            return Err(Command::new(codex).args(args).exec())
                .with_context(|| format!("Cannot run {}", codex.display()));
        }
        Err(error) => {
            return Err(error).context("Connect to the Comradex service's desktop router");
        }
    };
    let (router, backend) = StdUnixStream::pair()?;
    let backend_input = backend.try_clone()?;
    let launch = attach_launcher(&socket(root), control, &router)?;
    drop(router);
    let mut command = Command::new(codex);
    if launch.disable_remote_control {
        command.env(CODEX_REMOTE_CONTROL_DISABLED_ENV, "1");
    }
    if let Some(socket_path) = launch.codex_socket
        && let Some(args_with_listen) = insert_unix_listen_arg(args, &socket_path)
    {
        drop(backend_input);
        drop(backend);
        let error = command
            .args(launch.overrides)
            .args(args_with_listen)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .exec();
        return Err(error).with_context(|| format!("Cannot run {}", codex.display()));
    }
    let error = command
        .args(launch.overrides)
        .args(args)
        .stdin(Stdio::from(OwnedFd::from(backend_input)))
        .stdout(Stdio::from(OwnedFd::from(backend)))
        .exec();
    Err(error).with_context(|| format!("Cannot run {}", codex.display()))
}

fn insert_unix_listen_arg(args: &[String], socket_path: &Path) -> Option<Vec<String>> {
    let app_server_idx = args.iter().position(|arg| arg == "app-server")?;
    if args
        .iter()
        .any(|arg| arg == "--listen" || arg.starts_with("--listen=") || arg == "--stdio")
    {
        return None;
    }
    let mut updated = Vec::with_capacity(args.len() + 2);
    updated.extend_from_slice(&args[..=app_server_idx]);
    updated.push("--listen".into());
    updated.push(format!("unix://{}", socket_path.display()));
    updated.extend_from_slice(&args[app_server_idx + 1..]);
    Some(updated)
}

fn send_attach(control: &StdUnixStream, router: &StdUnixStream, version: u8) -> Result<()> {
    control.set_read_timeout(Some(HANDSHAKE_TIMEOUT))?;
    control.set_write_timeout(Some(HANDSHAKE_TIMEOUT))?;
    let input = io::stdin();
    let output = io::stdout();
    let descriptors = [input.as_fd(), output.as_fd(), router.as_fd()];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(3))];
    let mut control_data = SendAncillaryBuffer::new(&mut space);
    assert!(control_data.push(SendAncillaryMessage::ScmRights(&descriptors)));
    if sendmsg(
        control,
        &[IoSlice::new(&[version])],
        &mut control_data,
        SendFlags::empty(),
    )? != 1
    {
        bail!("Incomplete desktop router attachment");
    }
    Ok(())
}

enum HandshakeError {
    /// Daemon closed the control socket before sending a reply byte (e.g. an
    /// older daemon that only recognizes legacy `ATTACH` v1).
    RejectedBeforeReply(anyhow::Error),
    Fatal(anyhow::Error),
}

fn attach_launcher(
    socket_path: &Path,
    control: StdUnixStream,
    router: &StdUnixStream,
) -> Result<LaunchConfig> {
    send_attach(&control, router, ATTACH_V2)?;
    match read_launch_config(&control) {
        Ok(config) => Ok(config),
        Err(HandshakeError::RejectedBeforeReply(_)) => {
            drop(control);
            let legacy = StdUnixStream::connect(socket_path)
                .context("Reconnect to the Comradex service's desktop router")?;
            send_attach(&legacy, router, ATTACH)?;
            launch_config(&legacy)
        }
        Err(HandshakeError::Fatal(error)) => Err(error),
    }
}

pub(super) struct LaunchConfig {
    pub overrides: Vec<String>,
    pub disable_remote_control: bool,
    pub codex_socket: Option<PathBuf>,
}

// The original one-byte acknowledgement remains a valid reply when a newer
// launcher attaches to an older daemon. Old launchers read only the first byte.
pub(super) fn launch_config(control: &StdUnixStream) -> Result<LaunchConfig> {
    read_launch_config(control).map_err(|err| match err {
        HandshakeError::RejectedBeforeReply(e) | HandshakeError::Fatal(e) => e,
    })
}

fn read_launch_config(
    mut control: &StdUnixStream,
) -> std::result::Result<LaunchConfig, HandshakeError> {
    let mut reply = [0];
    if let Err(err) = control.read_exact(&mut reply) {
        let retryable = matches!(
            err.kind(),
            io::ErrorKind::UnexpectedEof
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::BrokenPipe
        );
        let wrapped = anyhow::Error::from(err).context("Attach to Comradex desktop router");
        return Err(if retryable {
            HandshakeError::RejectedBeforeReply(wrapped)
        } else {
            HandshakeError::Fatal(wrapped)
        });
    }
    let (disable_remote_control, has_codex_socket) = match reply[0] {
        ATTACH => (false, false),
        ATTACH_V2 => {
            let mut flags = [0];
            control
                .read_exact(&mut flags)
                .context("Read desktop router attachment flags")
                .map_err(HandshakeError::Fatal)?;
            (
                (flags[0] & FLAG_DISABLE_REMOTE_CONTROL) != 0,
                (flags[0] & FLAG_CODEX_SOCKET) != 0,
            )
        }
        _ => {
            return Err(HandshakeError::Fatal(anyhow::anyhow!(
                "Comradex rejected the desktop router attachment"
            )));
        }
    };
    // The forked launcher reuses this socket for stdio. Read exactly the
    // handshake, even if Desktop's initialize request is already queued.
    let mut size = [0; 2];
    let first = control
        .read(&mut size[..1])
        .map_err(|e| HandshakeError::Fatal(e.into()))?;
    if first == 0 {
        if has_codex_socket {
            return Err(HandshakeError::Fatal(anyhow::anyhow!(
                "Truncated desktop router attachment: missing codex socket"
            )));
        }
        return Ok(LaunchConfig {
            overrides: Vec::new(),
            disable_remote_control,
            codex_socket: None,
        });
    }
    control
        .read_exact(&mut size[1..])
        .map_err(|e| HandshakeError::Fatal(e.into()))?;
    let mut bytes = vec![0; u16::from_be_bytes(size) as usize];
    control
        .read_exact(&mut bytes)
        .map_err(|e| HandshakeError::Fatal(e.into()))?;
    let config = String::from_utf8(bytes).map_err(|e| HandshakeError::Fatal(e.into()))?;
    let overrides = if config.is_empty() {
        Vec::new()
    } else if config.starts_with("mcp_servers.comradex_agents=") {
        vec!["-c".into(), config]
    } else {
        return Err(HandshakeError::Fatal(anyhow::anyhow!(
            "Unexpected desktop router launch configuration"
        )));
    };
    let codex_socket = if has_codex_socket {
        let mut sock_size = [0; 2];
        control
            .read_exact(&mut sock_size)
            .context("Read desktop router codex socket length")
            .map_err(HandshakeError::Fatal)?;
        let mut sock_bytes = vec![0; u16::from_be_bytes(sock_size) as usize];
        control
            .read_exact(&mut sock_bytes)
            .context("Read desktop router codex socket path")
            .map_err(HandshakeError::Fatal)?;
        let sock_str =
            String::from_utf8(sock_bytes).map_err(|e| HandshakeError::Fatal(e.into()))?;
        if sock_str.is_empty() {
            None
        } else {
            Some(PathBuf::from(sock_str))
        }
    } else {
        None
    };
    Ok(LaunchConfig {
        overrides,
        disable_remote_control,
        codex_socket,
    })
}

pub(super) async fn acknowledge(
    mut control: UnixStream,
    config: &str,
    disable_remote_control: bool,
    codex_socket: Option<&Path>,
) -> Result<()> {
    let mut flags = 0u8;
    if disable_remote_control {
        flags |= FLAG_DISABLE_REMOTE_CONTROL;
    }
    let sock_str = match codex_socket {
        Some(path) => {
            flags |= FLAG_CODEX_SOCKET;
            Some(
                path.to_str()
                    .context("Desktop codex socket path must be valid UTF-8")?,
            )
        }
        None => None,
    };
    let mut reply = if flags != 0 {
        vec![ATTACH_V2, flags]
    } else {
        vec![ATTACH]
    };
    reply.extend_from_slice(&u16::try_from(config.len())?.to_be_bytes());
    reply.extend_from_slice(config.as_bytes());
    if let Some(sock_str) = sock_str {
        reply.extend_from_slice(&u16::try_from(sock_str.len())?.to_be_bytes());
        reply.extend_from_slice(sock_str.as_bytes());
    }
    control.write_all(&reply).await?;
    Ok(())
}

pub(crate) fn exec_proxy(socket: &Path) -> Result<()> {
    let error = Command::new("/usr/bin/nc").arg("-U").arg(socket).exec();
    Err(error).context("Start the SSH app-server socket relay")
}

pub struct HostConfig<'a> {
    pub root: &'a Path,
    pub codex: &'a Path,
    pub codex_home: &'a Path,
    pub facade: &'a Path,
    pub cwd: &'a Path,
    pub path: Option<&'a str>,
    pub agents: Arc<[HostedAcp]>,
    pub pool_pressure:
        Option<tokio::sync::watch::Receiver<crate::orchestrator::PoolPressureSnapshot>>,
    pub remote_control: Option<RemoteControlSeed>,
    pub agent_home: crate::agent_home::AgentHome,
    pub worktree_root: Option<PathBuf>,
    /// The sessions of chats over the network, as configured now.
    pub remote_sessions: Arc<[crate::agent_host::Hello]>,
}

struct ClientContext {
    root: PathBuf,
    codex: PathBuf,
    facade: PathBuf,
    agents: Arc<[HostedAcp]>,
    pool_pressure: Option<tokio::sync::watch::Receiver<crate::orchestrator::PoolPressureSnapshot>>,
    shared_orchestration: crate::orchestrator::SharedOrchestration,
    remote_control: Option<RemoteControlHandle>,
    supports_unix_listen: bool,
}

async fn codex_supports_unix_listen(codex: &Path) -> bool {
    let mut cmd = tokio::process::Command::new(codex);
    cmd.args(["app-server", "--help"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let Ok(Ok(output)) = tokio::time::timeout(Duration::from_secs(3), cmd.output()).await else {
        return false;
    };
    if !output.status.success() {
        return false;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    text.contains("--listen") && text.contains("unix://")
}

pub async fn serve(config: HostConfig<'_>, shutdown: CancellationToken) -> Result<()> {
    let HostConfig {
        root,
        codex,
        codex_home,
        facade,
        cwd,
        path,
        agents,
        pool_pressure,
        remote_control,
        agent_home,
        worktree_root,
        remote_sessions,
    } = config;
    let (remote, _remote_guard) = bind_private_socket(&remote_socket(root)).await?;
    let (local, _local_guard) = bind_private_socket(&socket(root)).await?;
    // Binding refuses an active socket, so Desktop launches from this root now
    // attach here. Point their launcher at this build; never fail serving on it.
    match crate::install::refresh_hosted_launcher(root) {
        Ok(Some(executable)) => {
            eprintln!("Desktop launcher now runs {}", executable.display());
        }
        Ok(None) => {}
        Err(error) => eprintln!("Could not update the Desktop launcher: {error:#}"),
    }
    let shared_orchestration =
        crate::orchestrator::SharedOrchestration::with_worktree_root(worktree_root);
    let (agent_sessions, _agents_guard) =
        bind_private_socket(&crate::agent_host::socket(root)).await?;
    let agent_host = tokio::spawn(crate::agent_host::serve(
        agent_sessions,
        crate::agent_host::Config {
            codex: codex.to_owned(),
            facade: facade.to_owned(),
            cwd: cwd.to_owned(),
            path: path.map(str::to_owned),
            agents: agents.clone(),
            pool_pressure: pool_pressure.clone(),
            shared_orchestration: shared_orchestration.clone(),
            remote_sessions,
        },
        agent_home,
        shutdown.child_token(),
    ));
    let supports_unix_listen = if remote_control.is_some() {
        codex_supports_unix_listen(codex).await
    } else {
        false
    };
    let (rc_handle, rc_task) = match remote_control {
        Some(seed) => match remote_control::start(
            remote_control::RemoteControlConfig {
                root: root.to_owned(),
                codex: codex.to_owned(),
                codex_home: codex_home.to_owned(),
                facade: facade.to_owned(),
                cwd: cwd.to_owned(),
                path: path.map(str::to_owned),
                agents: agents.clone(),
                pool_pressure: pool_pressure.clone(),
                shared_orchestration: shared_orchestration.clone(),
                seed,
                upstream_base_url: None,
            },
            shutdown.child_token(),
        )
        .await
        {
            Ok((handle, task)) => (Some(handle), Some(task)),
            Err(error) => {
                eprintln!("Comradex Remote Control host failed to initialize: {error:#}");
                (None, None)
            }
        },
        None => (None, None),
    };
    let mut clients = JoinSet::new();
    loop {
        let (client, is_remote) = tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = clients.join_next(), if !clients.is_empty() => continue,
            client = local.accept() => (client?.0, false),
            client = remote.accept() => (client?.0, true),
        };
        let Ok(peer) = client.peer_cred() else {
            continue;
        };
        if clients.len() >= MAX_ROUTERS || peer.uid() != unsafe { libc::geteuid() } {
            continue;
        }
        let cwd = cwd.to_owned();
        let path = path.map(str::to_owned);
        let context = ClientContext {
            root: root.to_owned(),
            codex: codex.to_owned(),
            facade: facade.to_owned(),
            agents: agents.clone(),
            pool_pressure: pool_pressure.clone(),
            shared_orchestration: shared_orchestration.clone(),
            remote_control: rc_handle.clone(),
            supports_unix_listen,
        };
        let shutdown = shutdown.child_token();
        clients.spawn(async move {
            let result = if is_remote {
                let (read, write) = client.into_split();
                router::run_connection(
                    Connection {
                        codex: &context.codex,
                        args: &["app-server".into(), "proxy".into()],
                        claude_socket: Some(context.facade),
                        codex_connection: None,
                        codex_ws_socket: None,
                        launcher: None,
                        launcher_disable_remote_control: false,
                        launcher_codex_socket: None,
                        shutdown,
                        launcher_pid: None,
                        native_environment: Some(NativeEnvironment {
                            cwd: &cwd,
                            path: path.as_deref(),
                            codex_home: None,
                        }),
                        hosted_agents: Some(&context.agents),
                        pool_pressure: context.pool_pressure,
                        shared_orchestration: Some(context.shared_orchestration),
                        shared_remote_projects: None,
                        remote_control: None,
                        is_remote_client: false,
                        external_calls: None,
                    },
                    read,
                    write,
                )
                .await
            } else {
                let pid = peer.pid().and_then(|pid| u32::try_from(pid).ok());
                local_client(client, context, shutdown, pid).await
            };
            if let Err(error) = result {
                eprintln!("Desktop router connection closed: {error:#}");
            }
        });
    }
    while clients.join_next().await.is_some() {}
    let _ = agent_host.await;
    if let Some(task) = rc_task {
        let _ = task.await;
    }
    Ok(())
}

async fn terminate_desktop_codex(socket_path: &Path, launcher_pid: Option<u32>) {
    if let Some(pid) = launcher_pid
        && let Ok(stream) = UnixStream::connect(socket_path).await
        && stream
            .peer_cred()
            .ok()
            .and_then(|cred| cred.pid())
            .is_some_and(|peer_pid| peer_pid == pid as i32)
    {
        drop(stream);
        // SAFETY: SO_PEERCRED on our private 0700 socket confirmed `pid` is
        // still the exact Desktop codex process listening on `socket_path`.
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGTERM);
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline {
            if UnixStream::connect(socket_path).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    if UnixStream::connect(socket_path).await.is_err() {
        let _ = std::fs::remove_file(socket_path);
    }
}

async fn local_client(
    control: UnixStream,
    context: ClientContext,
    shutdown: CancellationToken,
    launcher_pid: Option<u32>,
) -> Result<()> {
    let Some(([read, write, backend], supports_v2)) = (tokio::select! {
        _ = shutdown.cancelled() => return Ok(()),
        result = tokio::time::timeout(HANDSHAKE_TIMEOUT, control.async_io(
            Interest::READABLE, || receive_descriptors(&control),
        )) => result??,
    }) else {
        return Ok(());
    };
    let input = desktop_input(read)?;
    let output = desktop_output(write)?;
    if FileType::from_raw_mode(fstat(&backend)?.st_mode) != FileType::Socket {
        bail!("Desktop router's Codex connection must be a socket");
    }
    let disable_rc = supports_v2 && context.remote_control.is_some();
    let shared_desktop_socket = if disable_rc && context.supports_unix_listen {
        let short_id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let sock = context.root.join(format!(
            "sockets/dc-{:x}-{short_id}.sock",
            launcher_pid.unwrap_or(0)
        ));
        let _ = std::fs::remove_file(&sock);
        Some(sock)
    } else {
        None
    };
    let (codex_connection, codex_ws_socket, launcher_codex_socket) =
        if let Some(ref sock) = shared_desktop_socket {
            drop(backend);
            (None, Some(sock.clone()), Some(sock.clone()))
        } else {
            (Some(StdUnixStream::from(backend)), None, None)
        };
    let result = router::run_connection(
        Connection {
            codex: &context.codex,
            args: &[],
            claude_socket: Some(context.facade),
            codex_connection,
            codex_ws_socket,
            launcher: Some(control),
            launcher_disable_remote_control: disable_rc,
            launcher_codex_socket,
            shutdown,
            launcher_pid,
            native_environment: None,
            hosted_agents: Some(&context.agents),
            pool_pressure: context.pool_pressure,
            shared_orchestration: Some(context.shared_orchestration),
            shared_remote_projects: None,
            remote_control: if disable_rc {
                context.remote_control
            } else {
                None
            },
            is_remote_client: false,
            external_calls: None,
        },
        input,
        output,
    )
    .await;
    if let Some(ref sock) = shared_desktop_socket {
        terminate_desktop_codex(sock, launcher_pid).await;
    }
    result
}

fn receive_descriptors(control: &UnixStream) -> io::Result<Option<([OwnedFd; 3], bool)>> {
    let mut message = [0];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(3))];
    let mut ancillary = RecvAncillaryBuffer::new(&mut space);
    #[cfg(target_os = "linux")]
    let flags = RecvFlags::DONTWAIT | RecvFlags::CMSG_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let flags = RecvFlags::DONTWAIT;
    let received = recvmsg(
        control,
        &mut [IoSliceMut::new(&mut message)],
        &mut ancillary,
        flags,
    )?;
    let mut descriptors = Vec::new();
    for ancillary in ancillary.drain() {
        if let RecvAncillaryMessage::ScmRights(fds) = ancillary {
            for fd in fds {
                fcntl_setfd(&fd, FdFlags::CLOEXEC)?;
                descriptors.push(fd);
            }
        }
    }
    if received.bytes == 0 && descriptors.is_empty() {
        return Ok(None);
    }
    let supports_v2 = match message[0] {
        ATTACH => false,
        ATTACH_V2 => true,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid router attachment",
            ));
        }
    };
    if received.bytes != 1 || received.flags.contains(ReturnFlags::CTRUNC) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid router attachment",
        ));
    }
    let array: [OwnedFd; 3] = descriptors.try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Expected three router descriptors",
        )
    })?;
    Ok(Some((array, supports_v2)))
}

fn desktop_input(fd: OwnedFd) -> Result<Box<dyn AsyncRead + Send + Unpin>> {
    if FileType::from_raw_mode(fstat(&fd)?.st_mode) == FileType::Socket {
        let stream = StdUnixStream::from(fd);
        stream.set_nonblocking(true)?;
        return Ok(Box::new(UnixStream::from_std(stream)?.into_split().0));
    }
    Ok(Box::new(pipe::Receiver::from_owned_fd(fd)?))
}

fn desktop_output(fd: OwnedFd) -> Result<Box<dyn AsyncWrite + Send + Unpin>> {
    if FileType::from_raw_mode(fstat(&fd)?.st_mode) == FileType::Socket {
        let stream = StdUnixStream::from(fd);
        stream.set_nonblocking(true)?;
        return Ok(Box::new(UnixStream::from_std(stream)?.into_split().1));
    }
    Ok(Box::new(pipe::Sender::from_owned_fd(fd)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::install::{facade_launcher_script, launcher_target};

    #[tokio::test]
    async fn launcher_accepts_legacy_ack_and_preserves_pipelined_desktop_input() {
        let (mut launcher, router) = StdUnixStream::pair().unwrap();
        router.set_nonblocking(true).unwrap();
        let mut sender = UnixStream::from_std(router.try_clone().unwrap()).unwrap();
        let config = "mcp_servers.comradex_agents={enabled=true}";
        acknowledge(UnixStream::from_std(router).unwrap(), config, false, None)
            .await
            .unwrap();
        sender.write_all(b"initialize\n").await.unwrap();
        drop(sender);
        let parsed = launch_config(&launcher).unwrap();
        assert_eq!(parsed.overrides, ["-c", config]);
        assert!(!parsed.disable_remote_control);
        assert!(parsed.codex_socket.is_none());
        let mut remaining = String::new();
        launcher.read_to_string(&mut remaining).unwrap();
        assert_eq!(remaining, "initialize\n");

        let (mut launcher, router) = StdUnixStream::pair().unwrap();
        router.set_nonblocking(true).unwrap();
        let mut sender = UnixStream::from_std(router.try_clone().unwrap()).unwrap();
        acknowledge(UnixStream::from_std(router).unwrap(), config, true, None)
            .await
            .unwrap();
        sender.write_all(b"initialize\n").await.unwrap();
        drop(sender);
        let parsed = launch_config(&launcher).unwrap();
        assert_eq!(parsed.overrides, ["-c", config]);
        assert!(parsed.disable_remote_control);
        assert!(parsed.codex_socket.is_none());
        let mut remaining = String::new();
        launcher.read_to_string(&mut remaining).unwrap();
        assert_eq!(remaining, "initialize\n");

        let (mut launcher, router) = StdUnixStream::pair().unwrap();
        router.set_nonblocking(true).unwrap();
        let mut sender = UnixStream::from_std(router.try_clone().unwrap()).unwrap();
        let shared_sock = Path::new("/tmp/dc-1-abc.sock");
        acknowledge(
            UnixStream::from_std(router).unwrap(),
            config,
            true,
            Some(shared_sock),
        )
        .await
        .unwrap();
        sender.write_all(b"initialize\n").await.unwrap();
        drop(sender);
        let parsed = launch_config(&launcher).unwrap();
        assert_eq!(parsed.overrides, ["-c", config]);
        assert!(parsed.disable_remote_control);
        assert_eq!(parsed.codex_socket.as_deref(), Some(shared_sock));
        let mut remaining = String::new();
        launcher.read_to_string(&mut remaining).unwrap();
        assert_eq!(remaining, "initialize\n");

        let (launcher, mut router) = StdUnixStream::pair().unwrap();
        std::io::Write::write_all(&mut router, &[ATTACH]).unwrap();
        drop(router);
        let parsed = launch_config(&launcher).unwrap();
        assert!(parsed.overrides.is_empty());
        assert!(!parsed.disable_remote_control);
        assert!(parsed.codex_socket.is_none());
    }

    #[test]
    fn insert_unix_listen_arg_places_flag_after_app_server() {
        let args: Vec<String> = [
            "-c",
            "features.code_mode_host=true",
            "app-server",
            "--analytics-default-enabled",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let updated = insert_unix_listen_arg(&args, Path::new("/tmp/dc-1.sock")).unwrap();
        assert_eq!(
            updated,
            vec![
                "-c",
                "features.code_mode_host=true",
                "app-server",
                "--listen",
                "unix:///tmp/dc-1.sock",
                "--analytics-default-enabled",
            ]
        );
        let with_listen: Vec<String> = ["app-server", "--listen", "stdio://"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        assert!(insert_unix_listen_arg(&with_listen, Path::new("/tmp/dc-1.sock")).is_none());
    }

    #[tokio::test]
    async fn serving_a_root_points_its_launcher_here_only_once_the_socket_is_ours() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_owned();
        for directory in ["bin", "sockets"] {
            std::fs::create_dir_all(root.join(directory)).unwrap();
        }
        std::fs::write(
            root.join("installation.json"),
            r#"{"application":"claude-codex-server","hosted":true}"#,
        )
        .unwrap();
        let launcher = root.join("bin/claude-codex-server");
        let stale = facade_launcher_script(Path::new("/removed/comradex"), true).unwrap();
        std::fs::write(&launcher, &stale).unwrap();
        let current = facade_launcher_script(&launcher_target(&launcher).unwrap(), true).unwrap();
        let daemon = |shutdown: CancellationToken| {
            let root = root.clone();
            async move {
                let facade = root.join("sockets/app-server-control.sock");
                serve(
                    HostConfig {
                        root: &root,
                        codex: Path::new("/missing/codex"),
                        codex_home: &root,
                        facade: &facade,
                        cwd: &root,
                        path: None,
                        agents: Arc::from(Vec::new()),
                        pool_pressure: None,
                        remote_control: None,
                        agent_home: crate::agent_home::AgentHome::fixture(&root),
                        worktree_root: None,
                        remote_sessions: Arc::default(),
                    },
                    shutdown,
                )
                .await
            }
        };

        let shutdown = CancellationToken::new();
        let first = tokio::spawn(daemon(shutdown.clone()));
        tokio::time::timeout(Duration::from_secs(10), async {
            while std::fs::read_to_string(&launcher).unwrap() != current {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the serving daemon points the launcher at its own build");

        // A second daemon for this root cannot take its sockets, so it leaves
        // the launcher naming the daemon that Desktop launches attach to.
        std::fs::write(&launcher, &stale).unwrap();
        assert!(daemon(CancellationToken::new()).await.is_err());
        assert_eq!(std::fs::read_to_string(&launcher).unwrap(), stale);

        shutdown.cancel();
        first.await.unwrap().unwrap();
    }
}
