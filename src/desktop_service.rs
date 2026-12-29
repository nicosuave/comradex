use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use claude_codex_server::{
    acp::AcpAgent,
    agent_home::AgentHome,
    agent_host::Hello,
    auto_review::ReviewerConfig,
    backend::{BackendConfig, BackendProtocol},
    codex_plugins,
    install::{AuthSession, DedicatedAcp, HostedInstallation, Installation},
    local_acp::{HostedAcp, LocalAcp},
    local_provider,
    protocol::Provider,
    remote_control::RemoteControlSeed,
    router_host,
    server::ServerConfig,
    transport,
};
use comradex::config::CodexAppServerConfig;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

pub fn facade_socket(root: &Path) -> PathBuf {
    root.join("sockets/app-server-control.sock")
}

pub async fn install_picker(
    path: &Path,
    claude: &Path,
    ssh: bool,
    auth_session: Option<AuthSession>,
) -> Result<()> {
    let installation = Installation::current(None)?;
    if !path.exists() && super::service::installed_config_path()?.is_none() {
        super::init(path)?;
    }
    let previous = super::load_config(path)?.proxy.codex_app_server;
    super::service::require_config(path)?;
    let agents = installation.dedicated_acp()?;
    installation
        .install_hosted(claude, ssh, auth_session, |installed| {
            let agents = &agents;
            async move {
                let HostedInstallation {
                    root,
                    claude,
                    codex,
                    plugin_executable,
                    plugin_home,
                    auth_session,
                } = installed;
                let path_override = tokio::task::spawn_blocking(|| {
                    use claude_codex_server::shell_env::{login_path, login_shell};
                    login_shell()
                        .and_then(|shell| login_path(&shell).ok())
                        .and_then(|path| path.into_string().ok())
                })
                .await?;
                let config = CodexAppServerConfig {
                    root,
                    claude,
                    codex,
                    plugin_executable: Some(plugin_executable),
                    plugin_home,
                    agents_home: previous.as_ref().and_then(|host| host.agents_home.clone()),
                    path: path_override,
                    isolated_auth: auth_session == AuthSession::Isolated,
                    paused: false,
                    dedicated_acp: agents
                        .iter()
                        .map(|agent| {
                            let mut backend = agent.backend.clone();
                            backend.agent.paused = previous.as_ref().is_some_and(|host| {
                                host.dedicated_acp.iter().any(|old| {
                                    old.dedicated_root == backend.dedicated_root && old.agent.paused
                                })
                            });
                            backend
                        })
                        .collect(),
                };
                DedicatedAcp::activate(agents, apply_picker_config(path, Some(&config), true)).await
            }
        })
        .await?;
    for agent in agents {
        agent.finish()?;
    }
    Ok(())
}

pub async fn uninstall_picker(path: &Path, force: bool) -> Result<()> {
    let installed = super::service::require_config(path)?;
    let config = super::load_config(path)?;
    let installation = Installation::current(None)?;
    if let Some(host) = &config.proxy.codex_app_server {
        if installation.root() != host.root {
            bail!(
                "The configured model picker uses a custom root; remove its codex_app_server section"
            );
        }
        ensure_idle(host, force)?;
    }
    if config.proxy.codex_app_server.is_some() || installation.was_hosted()? {
        disconnect_picker(&installation, config.proxy.codex_app_server.as_ref(), force).await?;
    }
    if config.proxy.codex_app_server.is_some() {
        apply_picker_config(path, None, installed).await?;
    }
    Ok(())
}

async fn disconnect_picker(
    installation: &Installation,
    host: Option<&CodexAppServerConfig>,
    force: bool,
) -> Result<()> {
    if let Some(host) = host {
        for agent in installation.dedicated_acp()? {
            if host
                .dedicated_acp
                .iter()
                .any(|backend| backend.dedicated_root == agent.backend.dedicated_root)
            {
                agent.disconnect(force).await?;
            }
        }
    }
    installation.uninstall(force).await
}

pub async fn disconnect_installed_picker() -> Result<()> {
    let Ok(Some(path)) = super::service::installed_config_path() else {
        return Ok(());
    };
    let Ok(config) = super::load_config(&path) else {
        return Ok(());
    };
    let Some(host) = config.proxy.codex_app_server.as_ref() else {
        return Ok(());
    };
    let installation = Installation::current(None)?;
    if installation.root() == host.root && installation.was_hosted()? {
        disconnect_picker(&installation, Some(host), true).await?;
    }
    Ok(())
}

async fn apply_picker_config(
    path: &Path,
    picker: Option<&CodexAppServerConfig>,
    activate: bool,
) -> Result<()> {
    let original = fs::read_to_string(path)?;
    let mut document: toml_edit::DocumentMut = original.parse()?;
    let proxy = document
        .entry("proxy")
        .or_insert_with(|| toml_edit::Item::Table(toml_edit::Table::new()));
    if let Some(inline) = proxy.as_inline_table() {
        *proxy = toml_edit::Item::Table(inline.clone().into_table());
    }
    let proxy = proxy.as_table_mut().context("proxy must be a TOML table")?;
    if let Some(picker) = picker {
        let section: toml_edit::DocumentMut = toml::to_string(picker)?.parse()?;
        proxy.insert(
            "codex_app_server",
            toml_edit::Item::Table(section.into_table()),
        );
    } else {
        proxy.remove("codex_app_server");
    }
    let path = fs::canonicalize(path)?;
    tokio::task::spawn_blocking(move || {
        super::service::require_config(&path)?;
        let updated = document.to_string();
        if fs::read_to_string(&path)? != original {
            bail!("Comradex configuration changed during model picker setup; retry the command");
        }
        super::write_config_validated(&path, &updated)?;
        if !activate {
            return Ok(());
        }
        let restore = || {
            let current = fs::read_to_string(&path)?;
            if current == original {
                return Ok(());
            }
            if current != updated {
                bail!("Comradex configuration changed during model picker setup");
            }
            super::write_config_validated(&path, &original)
                .context("Restore the previous Comradex configuration")
        };
        let activate = || {
            let config = super::load_config(&path)?;
            super::service::install_with_config_rollback(
                &path,
                &super::state_dir(&config),
                &restore,
            )
        };
        if let Err(error) = activate() {
            restore().with_context(|| format!("Model picker setup failed ({error:#})"))?;
            return Err(error);
        }
        Ok(())
    })
    .await?
}

fn installed_picker(path: &Path) -> Result<CodexAppServerConfig> {
    super::load_config(path)?
        .proxy
        .codex_app_server
        .context("Run `comradex enable-model-picker` first")
}

fn ensure_idle(host: &CodexAppServerConfig, force: bool) -> Result<()> {
    if !force {
        Installation::check_hosted_idle(&host.root)?;
        for agent in &host.dedicated_acp {
            Installation::check_idle_state(&agent.state(&host.root))?;
        }
    }
    Ok(())
}

pub async fn legacy_management(command: claude_codex_server::cli::LegacyManagement) -> Result<()> {
    use claude_codex_server::{cli::LegacyManagement, install::ServiceAction};
    let path = match super::service::installed_config_path()? {
        Some(path) => path,
        None => super::default_config_path(std::env::var_os("HOME"))?,
    };
    match command {
        LegacyManagement::Install {
            claude,
            ssh,
            auth_session,
            agent,
        } => {
            install_picker(&path, &claude, ssh, auth_session).await?;
            if let Some(mut agent) = agent
                && !installed_picker(&path)?
                    .dedicated_acp
                    .iter()
                    .any(|backend| backend.agent.provider_id == agent.provider_id)
            {
                agent
                    .model
                    .get_or_insert_with(|| claude_codex_server::acp::DEFAULT_MODEL.into());
                set_agent(&path, agent, Vec::new()).await?;
                tokio::task::spawn_blocking(super::service::restart).await??;
            }
            Ok(())
        }
        LegacyManagement::Uninstall { force, agent } => match agent {
            Some(agent) => remove_agent(&path, agent, force).await,
            None => uninstall_picker(&path, force).await,
        },
        LegacyManagement::Doctor { claude, agent } => {
            let config = installed_picker(&path)?;
            let dedicated = agent.filter(|agent| {
                config
                    .dedicated_acp
                    .iter()
                    .any(|backend| backend.agent.provider_id == agent.provider_id)
            });
            Installation::current(dedicated)?.doctor(&claude).await
        }
        LegacyManagement::LocalAcp { agent, models } => set_agent(&path, agent, models).await,
        LegacyManagement::Provider(config) => set_provider(&path, config).await,
        LegacyManagement::Service {
            action,
            force,
            agent: Some(agent),
        } => {
            if matches!(action, ServiceAction::Uninstall) {
                remove_agent(&path, agent, force).await
            } else {
                legacy_agent_service(&path, &agent.provider_id, action, force).await
            }
        }
        LegacyManagement::Service {
            action: ServiceAction::Status,
            ..
        } => {
            println!("{}", super::service::status_description()?);
            Ok(())
        }
        LegacyManagement::Service {
            action: ServiceAction::Uninstall,
            force,
            ..
        } => uninstall_picker(&path, force).await,
        LegacyManagement::Service { action, force, .. } => {
            let mut host = installed_picker(&path)?;
            ensure_idle(&host, force)?;
            let paused = matches!(action, ServiceAction::Stop);
            if host.paused != paused {
                host.paused = paused;
                apply_picker_config(&path, Some(&host), true).await?;
            } else if matches!(action, ServiceAction::Restart) {
                tokio::task::spawn_blocking(super::service::restart).await??;
            } else if !paused {
                let state = super::state_dir(&super::load_config(&path)?);
                tokio::task::spawn_blocking(move || super::service::install(&path, &state))
                    .await??;
            }
            println!("Model picker {}", if paused { "stopped" } else { "ready" });
            Ok(())
        }
    }
}

async fn legacy_agent_service(
    path: &Path,
    provider: &str,
    action: claude_codex_server::install::ServiceAction,
    force: bool,
) -> Result<()> {
    use claude_codex_server::install::ServiceAction;
    let activate = super::service::require_config(path)?;
    let mut host = installed_picker(path)?;
    let paused = matches!(action, ServiceAction::Stop);
    if let Some(backend) = host
        .dedicated_acp
        .iter_mut()
        .find(|backend| backend.agent.provider_id == provider)
    {
        if matches!(action, ServiceAction::Status) {
            return report_agent_status(&host.root, backend).await;
        }
        if !force {
            Installation::check_idle_state(&backend.state(&host.root))?;
        }
        if backend.agent.paused != paused {
            backend.agent.paused = paused;
            return apply_picker_config(path, Some(&host), activate).await;
        }
        if activate && matches!(action, ServiceAction::Restart) {
            tokio::task::spawn_blocking(super::service::restart).await??;
        }
        return report_agent_status(&host.root, backend).await;
    }
    let agent = LocalAcp::read(&host.root)?
        .filter(|agent| agent.provider_id == provider)
        .with_context(|| format!("ACP provider {provider} is not installed"))?;
    let mut backend = HostedAcp::local(agent);
    if matches!(action, ServiceAction::Status) {
        return report_agent_status(&host.root, &backend).await;
    }
    if !force {
        Installation::check_idle_state(&backend.state(&host.root))?;
    }
    let file = LocalAcp::config_path(&host.root);
    let previous = fs::read(&file)?;
    backend.agent.paused = paused;
    write_agent_config(
        &host.root,
        &file,
        &serde_json::to_vec_pretty(&backend.agent)?,
    )?;
    if activate && let Err(error) = tokio::task::spawn_blocking(super::service::restart).await? {
        write_agent_config(&host.root, &file, &previous)?;
        return Err(error);
    }
    report_agent_status(&host.root, &backend).await
}

async fn report_agent_status(root: &Path, backend: &HostedAcp) -> Result<()> {
    let status = if backend.agent.paused {
        "stopped"
    } else if Installation::socket_ready(&backend.socket(root))
        .await
        .is_ok()
    {
        "ready"
    } else {
        "unavailable"
    };
    println!("{}: {status}", backend.agent.provider_name);
    Ok(())
}

async fn remove_agent(path: &Path, agent: AcpAgent, force: bool) -> Result<()> {
    let activate = super::service::require_config(path)?;
    let mut host = installed_picker(path)?;
    if let Some(index) = host
        .dedicated_acp
        .iter()
        .position(|backend| backend.agent.provider_id == agent.provider_id)
    {
        let backend = host.dedicated_acp.remove(index);
        if !force {
            Installation::check_idle_state(&backend.state(&host.root))?;
        }
        let installation = Installation::current(Some(agent))?;
        installation.uninstall(force).await?;
        apply_picker_config(path, Some(&host), activate).await?;
        installation.forget_hosted()?;
    } else if LocalAcp::read(&host.root)?
        .is_some_and(|local| local.provider_id == agent.provider_id)
    {
        if !force {
            Installation::check_hosted_idle(&host.root)?;
        }
        let local = LocalAcp::config_path(&host.root);
        let previous = fs::read(&local)?;
        fs::remove_file(&local)?;
        if activate && let Err(error) = tokio::task::spawn_blocking(super::service::restart).await?
        {
            write_agent_config(&host.root, &local, &previous)?;
            return Err(error);
        }
    }
    Ok(())
}

pub async fn set_agent(path: &Path, agent: AcpAgent, models: Vec<String>) -> Result<()> {
    super::service::require_config(path)?;
    let picker = installed_picker(path)?;
    let resolved = Installation::prepare_hosted_agent(&picker.root, agent, models)?;
    let config_path = LocalAcp::config_path(&picker.root);
    let bytes = serde_json::to_vec_pretty(&resolved)?;
    write_agent_config(&picker.root, &config_path, &bytes)?;
    println!(
        "Configured {}. Run `comradex service restart` and reopen Codex Desktop to apply the change.",
        resolved.models().collect::<Vec<_>>().join(", ")
    );
    Ok(())
}

fn write_agent_config(root: &Path, config_path: &Path, bytes: &[u8]) -> Result<()> {
    tempfile::NamedTempFile::new_in(root).and_then(|mut file| {
        use std::io::Write;
        file.write_all(bytes)?;
        file.as_file().sync_all()?;
        file.persist(config_path).map_err(|error| error.error)
    })?;
    Ok(())
}

pub async fn set_provider(path: &Path, options: local_provider::Config) -> Result<()> {
    super::service::require_config(path)?;
    let picker = installed_picker(path)?;
    let config = Installation::resolve_provider(&picker.root, options).await?;
    config.write(&picker.root)?;
    println!(
        "Configured {} models from {}. Reopen Codex Desktop to refresh the model picker.",
        config.models.len(),
        config.name
    );
    Ok(())
}

fn hosted_agents(config: &CodexAppServerConfig) -> Result<Vec<HostedAcp>> {
    let local = LocalAcp::read(&config.root)?;
    Ok(local
        .into_iter()
        .map(HostedAcp::local)
        .chain(config.dedicated_acp.iter().cloned())
        .filter(|backend| !backend.agent.paused)
        .collect())
}

pub async fn wait_ready(config: &CodexAppServerConfig) -> Result<()> {
    let root = &config.root;
    let facade = facade_socket(root);
    let local = router_host::socket(root);
    let acp: Vec<_> = hosted_agents(config)?
        .iter()
        .map(|agent| agent.socket(root))
        .collect();
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if Installation::socket_ready(&facade).await.is_ok()
                && tokio::net::UnixStream::connect(&local).await.is_ok()
            {
                let mut ready = true;
                for socket in &acp {
                    if Installation::socket_ready(socket).await.is_err() {
                        ready = false;
                        break;
                    }
                }
                if ready {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("Wait for the model picker app-server and router")
}

/// The sockets beside which outside sessions' agents are recorded.
pub fn agent_facades(config: &CodexAppServerConfig) -> [PathBuf; 2] {
    let home = std::env::var_os("HOME").map_or_else(|| config.root.clone(), PathBuf::from);
    let agents = config
        .agents_home
        .clone()
        .unwrap_or_else(|| AgentHome::default_root(&home));
    [facade_socket(&config.root), AgentHome::facade_in(&agents)]
}

pub async fn serve(
    config: CodexAppServerConfig,
    worktree_root: Option<PathBuf>,
    pool_pressure: Option<
        tokio::sync::watch::Receiver<claude_codex_server::orchestrator::PoolPressureSnapshot>,
    >,
    remote_sessions: Arc<[Hello]>,
    shutdown: CancellationToken,
) -> Result<()> {
    let socket = facade_socket(&config.root);
    private_directory(&config.root)?;
    private_directory(socket.parent().expect("app-server socket has a directory"))?;
    let agents = hosted_agents(&config)?;
    let cwd = std::env::var_os("HOME").map_or_else(|| config.root.clone(), PathBuf::from);
    let plugins = codex_plugins::Config {
        executable: config
            .plugin_executable
            .clone()
            .unwrap_or_else(|| config.codex.clone()),
        home: config.plugin_home.clone(),
        cwd: cwd.clone(),
        overrides: Vec::new(),
    };
    let facade = ServerConfig {
        backend: BackendConfig {
            executable: config.claude.clone(),
            extra_args: Vec::new(),
            initialize_timeout: Duration::from_secs(60),
            protocol: BackendProtocol::Claude,
            home: None,
        },
        default_cwd: cwd.clone(),
        default_model: "opus".into(),
        approval_timeout: Duration::from_secs(300),
        idle_session_timeout: Duration::from_secs(3600),
        max_idle_sessions: 8,
        reviewer: None,
        path: config.path.clone(),
        codex_plugins: Some(plugins.clone()),
    };
    let reviewer = ReviewerConfig {
        executable: config.claude.clone(),
        model: "sonnet".into(),
        timeout: Duration::from_secs(90),
    };
    let agent_home = AgentHome {
        root: config
            .agents_home
            .clone()
            .unwrap_or_else(|| AgentHome::default_root(&cwd)),
        service_root: config.root.clone(),
        codex: codex_plugins::Config {
            executable: config.codex.clone(),
            ..plugins.clone()
        },
        claude: facade.clone(),
        acp: agents
            .iter()
            .map(|agent| {
                let (server, provider) = agent.clone().server(
                    cwd.clone(),
                    reviewer.clone(),
                    config.path.clone(),
                    Some(plugins.clone()),
                );
                (agent.clone(), server, provider)
            })
            .collect(),
    };
    let mut servers = JoinSet::new();
    let endpoint = format!("unix://{}", socket.display());
    let state = config.root.join("state");
    let stop = shutdown.child_token();
    servers.spawn(async move {
        transport::serve_facade(&endpoint, state, facade, Provider::default(), stop).await
    });
    for acp in agents.iter().cloned() {
        if let Some(root) = &acp.dedicated_root {
            private_directory(root)?;
            private_directory(&root.join("sockets"))?;
        }
        let reviewer = reviewer.clone();
        let root = config.root.clone();
        let default_cwd = cwd.clone();
        let path = config.path.clone();
        let stop = shutdown.child_token();
        let plugins = plugins.clone();
        servers.spawn(async move {
            acp.serve(&root, default_cwd, reviewer, path, Some(plugins), stop)
                .await
        });
    }
    let stop = shutdown.child_token();
    let remote_control_seed = read_remote_control_seed(&config.plugin_home);
    servers.spawn(async move {
        router_host::serve(
            router_host::HostConfig {
                root: &config.root,
                codex: &config.codex,
                codex_home: &config.plugin_home,
                facade: &socket,
                cwd: &cwd,
                path: config.path.as_deref(),
                agents: agents.into(),
                pool_pressure,
                remote_control: Some(remote_control_seed),
                agent_home,
                worktree_root,
                remote_sessions,
            },
            stop,
        )
        .await
    });
    let result = tokio::select! {
        biased;
        _ = shutdown.cancelled() => Ok(()),
        job = servers.join_next() => match job.expect("desktop services were started") {
            Ok(Ok(())) => Err(anyhow::anyhow!("Codex app-server listener exited unexpectedly")),
            Ok(Err(error)) => Err(error.context("Codex app-server listener failed")),
            Err(error) => Err(error.into()),
        },
    };
    shutdown.cancel();
    while servers.join_next().await.is_some() {}
    result
}

fn read_remote_control_seed(codex_home: &Path) -> RemoteControlSeed {
    let db_path = codex_home.join("state_5.sqlite");
    if !db_path.is_file() {
        return RemoteControlSeed::default();
    }
    let Ok(conn) = rusqlite::Connection::open_with_flags(
        &db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return RemoteControlSeed::default();
    };
    let _ = conn.busy_timeout(Duration::from_millis(250));
    let mut stmt = match conn.prepare(
        "SELECT account_id, server_id, environment_id, server_name, remote_control_enabled \
         FROM remote_control_enrollments \
         WHERE websocket_url = 'wss://chatgpt.com/backend-api/wham/remote/control/server' \
           AND app_server_client_name = 'Codex Desktop' \
         ORDER BY updated_at DESC LIMIT 1",
    ) {
        Ok(stmt) => stmt,
        Err(_) => return RemoteControlSeed::default(),
    };
    stmt.query_row([], |row| {
        let account_id: Option<String> = row.get(0)?;
        let server_id: Option<String> = row.get(1)?;
        let environment_id: Option<String> = row.get(2)?;
        let server_name: Option<String> = row.get(3)?;
        let enabled: Option<i64> = row.get(4)?;
        Ok(RemoteControlSeed {
            enabled: enabled == Some(1),
            account_id,
            server_id,
            environment_id,
            server_name,
        })
    })
    .unwrap_or_default()
}

fn private_directory(path: &Path) -> Result<()> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder
        .create(path)
        .with_context(|| format!("Create {}", path.display()))?;
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir()
        || metadata.permissions().mode() & 0o077 != 0
        || metadata.uid() != unsafe { libc::geteuid() }
    {
        bail!(
            "Codex app-server directory must be private to this user: {}",
            path.display()
        );
    }
    Ok(())
}
