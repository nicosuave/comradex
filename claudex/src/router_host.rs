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
    router::{self, Connection, NativeEnvironment},
    transport::bind_private_socket,
};

const ATTACH: u8 = 1;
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
    control.set_read_timeout(Some(HANDSHAKE_TIMEOUT))?;
    control.set_write_timeout(Some(HANDSHAKE_TIMEOUT))?;
    let (router, backend) = StdUnixStream::pair()?;
    let backend_input = backend.try_clone()?;
    let input = io::stdin();
    let output = io::stdout();
    let descriptors = [input.as_fd(), output.as_fd(), router.as_fd()];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(3))];
    let mut control_data = SendAncillaryBuffer::new(&mut space);
    assert!(control_data.push(SendAncillaryMessage::ScmRights(&descriptors)));
    if sendmsg(
        &control,
        &[IoSlice::new(&[ATTACH])],
        &mut control_data,
        SendFlags::empty(),
    )? != 1
    {
        bail!("Incomplete desktop router attachment");
    }
    let overrides = launch_overrides(&control)?;
    drop((control, router));
    let error = Command::new(codex)
        .args(overrides)
        .args(args)
        .stdin(Stdio::from(OwnedFd::from(backend_input)))
        .stdout(Stdio::from(OwnedFd::from(backend)))
        .exec();
    Err(error).with_context(|| format!("Cannot run {}", codex.display()))
}

// The original one-byte acknowledgement remains a valid reply when a newer
// launcher attaches to an older daemon. Old launchers read only the first byte.
pub(super) fn launch_overrides(mut control: &StdUnixStream) -> Result<Vec<String>> {
    let mut reply = [0];
    control
        .read_exact(&mut reply)
        .context("Attach to Comradex desktop router")?;
    if reply != [ATTACH] {
        bail!("Comradex rejected the desktop router attachment");
    }
    // The forked launcher reuses this socket for stdio. Read exactly the
    // handshake, even if Desktop's initialize request is already queued.
    let mut size = [0; 2];
    if control.read(&mut size[..1])? == 0 {
        return Ok(Vec::new());
    }
    control.read_exact(&mut size[1..])?;
    let mut bytes = vec![0; u16::from_be_bytes(size) as usize];
    control.read_exact(&mut bytes)?;
    let config = String::from_utf8(bytes)?;
    if config.is_empty() {
        return Ok(Vec::new());
    }
    if !config.starts_with("mcp_servers.comradex_agents=") {
        bail!("Unexpected desktop router launch configuration");
    }
    Ok(vec!["-c".into(), config])
}

pub(super) async fn acknowledge(mut control: UnixStream, config: &str) -> Result<()> {
    let mut reply = vec![ATTACH];
    reply.extend_from_slice(&u16::try_from(config.len())?.to_be_bytes());
    reply.extend_from_slice(config.as_bytes());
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
    pub facade: &'a Path,
    pub cwd: &'a Path,
    pub path: Option<&'a str>,
    pub agents: Arc<[HostedAcp]>,
    pub pool_pressure:
        Option<tokio::sync::watch::Receiver<crate::orchestrator::PoolPressureSnapshot>>,
}

struct ClientContext {
    codex: PathBuf,
    facade: PathBuf,
    agents: Arc<[HostedAcp]>,
    pool_pressure: Option<tokio::sync::watch::Receiver<crate::orchestrator::PoolPressureSnapshot>>,
    shared_orchestration: crate::orchestrator::SharedOrchestration,
}

pub async fn serve(config: HostConfig<'_>, shutdown: CancellationToken) -> Result<()> {
    let HostConfig {
        root,
        codex,
        facade,
        cwd,
        path,
        agents,
        pool_pressure,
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
    let shared_orchestration = crate::orchestrator::SharedOrchestration::new();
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
            codex: codex.to_owned(),
            facade: facade.to_owned(),
            agents: agents.clone(),
            pool_pressure: pool_pressure.clone(),
            shared_orchestration: shared_orchestration.clone(),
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
                        launcher: None,
                        shutdown,
                        launcher_pid: None,
                        native_environment: Some(NativeEnvironment {
                            cwd: &cwd,
                            path: path.as_deref(),
                        }),
                        hosted_agents: Some(&context.agents),
                        pool_pressure: context.pool_pressure,
                        shared_orchestration: Some(context.shared_orchestration),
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
    Ok(())
}

async fn local_client(
    control: UnixStream,
    context: ClientContext,
    shutdown: CancellationToken,
    launcher_pid: Option<u32>,
) -> Result<()> {
    let Some([read, write, backend]) = (tokio::select! {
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
    router::run_connection(
        Connection {
            codex: &context.codex,
            args: &[],
            claude_socket: Some(context.facade),
            codex_connection: Some(StdUnixStream::from(backend)),
            launcher: Some(control),
            shutdown,
            launcher_pid,
            native_environment: None,
            hosted_agents: Some(&context.agents),
            pool_pressure: context.pool_pressure,
            shared_orchestration: Some(context.shared_orchestration),
        },
        input,
        output,
    )
    .await
}

fn receive_descriptors(control: &UnixStream) -> io::Result<Option<[OwnedFd; 3]>> {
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
    if received.bytes != 1 || message != [ATTACH] || received.flags.contains(ReturnFlags::CTRUNC) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid router attachment",
        ));
    }
    descriptors.try_into().map(Some).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Expected three router descriptors",
        )
    })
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
        acknowledge(UnixStream::from_std(router).unwrap(), config)
            .await
            .unwrap();
        sender.write_all(b"initialize\n").await.unwrap();
        drop(sender);
        assert_eq!(launch_overrides(&launcher).unwrap(), ["-c", config]);
        let mut remaining = String::new();
        launcher.read_to_string(&mut remaining).unwrap();
        assert_eq!(remaining, "initialize\n");

        let (launcher, mut router) = StdUnixStream::pair().unwrap();
        std::io::Write::write_all(&mut router, &[ATTACH]).unwrap();
        drop(router);
        assert!(launch_overrides(&launcher).unwrap().is_empty());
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
                        facade: &facade,
                        cwd: &root,
                        path: None,
                        agents: Arc::from(Vec::new()),
                        pool_pressure: None,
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
