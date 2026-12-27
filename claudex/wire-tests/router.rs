#![cfg(all(feature = "desktop-test-backends", unix))]
//! The local router between genuine Codex (a deterministic stand-in here) and
//! the Claude facade, exercised end to end through its stdio transport.

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{collections::HashSet, path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
};

const DEADLINE: Duration = Duration::from_secs(15);
/// Deployment settings of an enclosing facade session must not leak into the
/// fixtures (for example, a real plugin sidecar).
#[path = "agents.rs"]
mod agents;

const DEPLOYMENT_ENV: &[&str] = &[
    "CLAUDE_CODEX_HOME",
    "CLAUDE_CODEX_PLUGIN_EXECUTABLE",
    "CLAUDE_CODEX_PLUGIN_HOME",
    "CLAUDE_CODEX_SOCKET_DIR",
    "CODEX_HOME",
];
const DESKTOP_ARGS: &[&str] = &[
    "-c",
    "features.code_mode_host=true",
    "app-server",
    "--analytics-default-enabled",
];

struct MlxFixture(tokio::task::JoinHandle<()>);

impl MlxFixture {
    async fn enable(facade: &Facade) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let models = ["mlx-test", "mlx-other", "mlx-start-fails", "gpt-fake"].map(|id| {
            json!({
            "id":id,"context_length":32768,"capabilities":["chat","tool_use","streaming"],
            "input_modalities":["text"]})
        });
        let body = json!({"data":models}).to_string();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                use tokio::io::AsyncReadExt;
                let mut request = [0; 8192];
                if stream.read(&mut request).await.is_err() {
                    continue;
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        let config = claude_codex_server::local_provider::Config::discover(&url)
            .await
            .unwrap();
        config.write(facade._state.path()).unwrap();
        Self(task)
    }
}

impl Drop for MlxFixture {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The facade's login-session service, listening on its private socket.
struct Facade {
    _child: Child,
    socket: std::path::PathBuf,
    _state: tempfile::TempDir,
    process_group: Option<u32>,
}

impl Drop for Facade {
    fn drop(&mut self) {
        if let Some(group) = self.process_group {
            // This test-owned service and its supervised ACP worker share a
            // private process group, so a failed test cannot leave workers.
            unsafe {
                libc::kill(-(group as i32), libc::SIGTERM);
            }
        }
    }
}

impl Facade {
    async fn start(claude: &str) -> Self {
        Self::start_with_model(claude, "fake-claude").await
    }

    async fn start_with_model(claude: &str, model: &str) -> Self {
        let state = tempfile::tempdir().unwrap();
        let socket = state.path().join("f.sock");
        let child = Self::launch_with_model(&state, &socket, claude, model).await;
        Self {
            _child: child,
            socket,
            _state: state,
            process_group: None,
        }
    }

    async fn start_with_local_acp() -> Self {
        Self::start_with_acp(|root| Self::fake_acp(root, "fake-provider")).await
    }

    fn fake_acp(root: &Path, provider: &str) -> claude_codex_server::local_acp::LocalAcp {
        claude_codex_server::local_acp::LocalAcp {
            executable: env!("CARGO_BIN_EXE_fake-acp").into(),
            args: vec![
                format!("--store={}", root.join("native-acp").display()),
                "--extra-model".into(),
            ],
            provider_id: provider.into(),
            provider_name: "Fake Provider".into(),
            model: "fake-b".into(),
            include_models: vec!["fake-a".into()],
            initialize_timeout_seconds: 3,
            paused: false,
        }
    }

    async fn start_with_acp(
        config: impl FnOnce(&Path) -> claude_codex_server::local_acp::LocalAcp,
    ) -> Self {
        let state = tempfile::tempdir_in("/tmp").unwrap();
        let root = state.path();
        let sockets = root.join("sockets");
        let socket = sockets.join("app-server-control.sock");
        std::fs::create_dir(&sockets).unwrap();
        let config = config(root);
        std::fs::write(
            claude_codex_server::local_acp::LocalAcp::config_path(root),
            serde_json::to_vec(&config).unwrap(),
        )
        .unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_comradex"));
        command.arg("desktop");
        use std::os::unix::process::CommandExt;
        command.as_std_mut().process_group(0);
        for name in DEPLOYMENT_ENV {
            command.env_remove(name);
        }
        let child = command
            .args([
                "app-server",
                "--listen",
                "unix://",
                "--claude",
                env!("CARGO_BIN_EXE_fake-claude"),
                "--model",
                "opus",
            ])
            .args(["--initialize-timeout-seconds", "3"])
            .env("CLAUDE_CODEX_SOCKET_DIR", &sockets)
            .arg("--state-dir")
            .arg(root.join("state"))
            .current_dir(root)
            .stdin(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let acp_socket = claude_codex_server::local_acp::LocalAcp::socket(root);
        let process_group = child.id();
        tokio::time::timeout(DEADLINE, async {
            for path in [&socket, &acp_socket] {
                while tokio::net::UnixStream::connect(path).await.is_err() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        })
        .await
        .expect("both local facades are listening");
        Self {
            _child: child,
            socket,
            _state: state,
            process_group,
        }
    }

    async fn launch(state: &tempfile::TempDir, socket: &Path, claude: &str) -> Child {
        Self::launch_with_model(state, socket, claude, "fake-claude").await
    }

    async fn launch_with_model(
        state: &tempfile::TempDir,
        socket: &Path,
        claude: &str,
        model: &str,
    ) -> Child {
        let mut command = Command::new(env!("CARGO_BIN_EXE_comradex"));
        command.arg("desktop");
        for name in DEPLOYMENT_ENV {
            command.env_remove(name);
        }
        let child = command
            .args(["app-server", "--claude", claude, "--model", model])
            .args(["--initialize-timeout-seconds", "3"])
            .arg("--listen")
            .arg(format!("unix://{}", socket.display()))
            .arg("--state-dir")
            .arg(state.path().join("state"))
            .current_dir(state.path())
            .stdin(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        tokio::time::timeout(DEADLINE, async {
            // A restarted service can leave the old socket path behind before
            // rebinding it. Wait for a live listener, not just the path.
            while tokio::net::UnixStream::connect(socket).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("facade socket");
        child
    }
}

struct Desktop {
    _child: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
    history: Vec<Value>,
    serial: u64,
    deadline: Duration,
}

impl Desktop {
    async fn connect(socket: &Path, seeded_codex_threads: usize) -> Self {
        Self::connect_with_codex(
            socket,
            seeded_codex_threads,
            env!("CARGO_BIN_EXE_fake-codex"),
            DEADLINE,
        )
        .await
    }

    async fn connect_with_codex(
        socket: &Path,
        seeded_codex_threads: usize,
        codex: &str,
        deadline: Duration,
    ) -> Self {
        Self::connect_router(socket, seeded_codex_threads, codex, deadline, false, &[]).await
    }

    async fn connect_router(
        socket: &Path,
        seeded_codex_threads: usize,
        codex: &str,
        deadline: Duration,
        hosted: bool,
        opt_out: &[&str],
    ) -> Self {
        Self::connect_router_env(
            socket,
            seeded_codex_threads,
            codex,
            deadline,
            hosted,
            opt_out,
            &[],
        )
        .await
    }

    async fn connect_router_env(
        socket: &Path,
        seeded_codex_threads: usize,
        codex: &str,
        deadline: Duration,
        hosted: bool,
        opt_out: &[&str],
        extra_env: &[(&str, &str)],
    ) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_comradex"));
        command.arg(if hosted { "--hosted" } else { "desktop" });
        for name in DEPLOYMENT_ENV {
            command.env_remove(name);
        }
        command
            .arg("--sock")
            .arg(socket)
            .args(["route", "--codex", codex]);
        for (key, value) in extra_env {
            command.env(key, value);
        }
        let child = command
            .arg("--")
            .args(DESKTOP_ARGS)
            .env("FAKE_CODEX_THREADS", seeded_codex_threads.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self::initialize(child, deadline, opt_out).await
    }

    async fn initialize(mut child: Child, deadline: Duration, opt_out: &[&str]) -> Self {
        let mut desktop = Self {
            input: child.stdin.take().unwrap(),
            output: BufReader::new(child.stdout.take().unwrap()).lines(),
            _child: child,
            history: vec![],
            serial: 0,
            deadline,
        };
        let init = desktop
            .ok(
                "initialize",
                json!({"clientInfo":{"name":"codex_desktop","version":"1"},
                    "capabilities":{"experimentalApi":true,"optOutNotificationMethods":opt_out}}),
            )
            .await;
        assert!(
            init["userAgent"]
                .as_str()
                .is_some_and(|agent| agent.contains("codex")),
            "{init}"
        );
        desktop
            .send(json!({"method":"initialized","params":{}}))
            .await;
        desktop
    }

    async fn send(&mut self, value: Value) {
        let line = format!("{value}\n");
        tokio::time::timeout(DEADLINE, self.input.write_all(line.as_bytes()))
            .await
            .unwrap()
            .unwrap();
    }

    async fn next(&mut self) -> Value {
        let line = tokio::time::timeout(self.deadline, self.output.next_line())
            .await
            .expect("router output")
            .unwrap()
            .expect("router stdout open");
        serde_json::from_str(&line).unwrap()
    }

    /// Returns the next matching message, keeping the others for later.
    async fn until(&mut self, predicate: impl Fn(&Value) -> bool) -> Value {
        if let Some(position) = self.history.iter().position(&predicate) {
            return self.history.remove(position);
        }
        loop {
            let message = self.next().await;
            if predicate(&message) {
                return message;
            }
            self.history.push(message);
        }
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.serial += 1;
        let id = self.serial;
        self.send(json!({"id": id, "method": method, "params": params}))
            .await;
        self.until(|v| v["id"] == id && v.get("method").is_none())
            .await
    }

    async fn ok(&mut self, method: &str, params: Value) -> Value {
        let reply = self.call(method, params).await;
        assert!(reply.get("error").is_none(), "{method} failed: {reply}");
        reply["result"].clone()
    }

    async fn thread(&mut self, params: Value) -> String {
        self.ok("thread/start", params).await["thread"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// A facade lists a thread only once it holds a turn, a name, or a section.
    async fn named_thread(&mut self, params: Value) -> String {
        let thread = self.thread(params).await;
        self.ok(
            "thread/name/set",
            json!({"threadId": thread, "name": "Listed"}),
        )
        .await;
        thread
    }

    async fn turn(&mut self, thread: &str, model: &str, text: &str) -> Value {
        self.call(
            "turn/start",
            json!({"threadId": thread, "model": model,
                "input": [{"type": "text", "text": text, "text_elements": []}]}),
        )
        .await
    }

    async fn completed(&mut self, thread: &str) -> Value {
        self.until(|v| v["method"] == "turn/completed" && v["params"]["threadId"] == thread)
            .await
    }

    /// The fake models echo wake prompts. Start the next scripted turn only
    /// after the router has delivered the requested completion(s).
    async fn completion_wakes(&mut self, parent: &str, children: &[&str]) {
        let mut remaining = children.iter().copied().collect::<HashSet<_>>();
        while !remaining.is_empty() {
            let wake = self.completed(parent).await;
            let text = wake["params"]["turn"]["items"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["type"] == "agentMessage")
                .unwrap()["text"]
                .as_str()
                .unwrap();
            assert!(!text.contains("wait_agent"), "{text}");
            assert!(text.contains("list_agents"), "{text}");
            if text.contains("finished (") {
                remaining.retain(|child| !text.contains(*child));
            } else {
                assert!(text.contains("blocked on"), "{text}");
            }
        }
    }

    async fn delegate(&mut self, parent: &str, model: &str, actions: Value) -> Vec<Value> {
        let request = self.turn(parent, model, &script(actions)).await;
        assert!(request.get("error").is_none(), "{request}");
        let turn_id = request["result"]["turn"]["id"].as_str().unwrap();
        let completed = self
            .until(|v| {
                v["method"] == "turn/completed"
                    && v["params"]["threadId"] == parent
                    && v["params"]["turn"]["id"] == turn_id
            })
            .await;
        reports(&completed)
    }

    async fn collect(&mut self, parent: &str, model: &str, child: &str) -> Value {
        self.completion_wakes(parent, &[child]).await;
        let replies = self
            .delegate(
                parent,
                model,
                json!([{"tool":"list_agents","arguments":{}}]),
            )
            .await;
        listed_agent(&replies[0], child)
    }

    async fn crash_router(&mut self) {
        #[cfg(target_os = "macos")]
        {
            // The desktop's direct child is now Codex. Crash the actual router
            // worker, preserving coverage of recovery without orderly shutdown.
            let children = Command::new("pgrep")
                .args(["-P", &self._child.id().unwrap().to_string()])
                .output()
                .await
                .unwrap();
            for pid in String::from_utf8_lossy(&children.stdout).split_whitespace() {
                let args = Command::new("ps")
                    .args(["-p", pid, "-o", "args="])
                    .output()
                    .await
                    .unwrap();
                if String::from_utf8_lossy(&args.stdout).contains(" route --codex ") {
                    let status = Command::new("kill")
                        .args(["-KILL", pid])
                        .status()
                        .await
                        .unwrap();
                    assert!(status.success());
                    tokio::time::timeout(DEADLINE, self._child.wait())
                        .await
                        .expect("Codex exited after router crash")
                        .unwrap();
                    return;
                }
            }
            panic!("router worker was not found");
        }
        #[cfg(not(target_os = "macos"))]
        self._child.kill().await.unwrap();
    }
}

async fn seed_dedicated_acp(
    root: &Path,
    id: &str,
) -> (claude_codex_server::local_acp::HostedAcp, String) {
    use claude_codex_server::local_acp::{HostedAcp, LocalAcp};
    use std::os::unix::fs::DirBuilderExt;
    let root = root.join(id);
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    let executable = env!("CARGO_BIN_EXE_fake-acp");
    let agent_arg = format!("--store={}", root.join("native").display());
    let mut command = Command::new(env!("CARGO_BIN_EXE_comradex"));
    for name in DEPLOYMENT_ENV {
        command.env_remove(name);
    }
    let child = command
        .args([
            "app-server",
            "--stdio",
            "--acp-agent",
            executable,
            "--provider-id",
            id,
            "--model",
            "fake-a",
        ])
        .arg(format!("--acp-arg={agent_arg}"))
        .arg("--state-dir")
        .arg(root.join("state"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut legacy = Desktop::initialize(child, DEADLINE, &[]).await;
    let thread = legacy
        .thread(json!({"model":"fake-a", "cwd":root, "sandbox":"danger-full-access"}))
        .await;
    let turn = legacy.turn(&thread, "fake-a", "legacy prompt").await;
    assert!(turn.get("error").is_none(), "{turn}");
    let completed = legacy.completed(&thread).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    drop(legacy.input);
    assert!(
        tokio::time::timeout(DEADLINE, legacy._child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    (
        HostedAcp {
            agent: LocalAcp {
                executable: executable.into(),
                args: vec![agent_arg],
                provider_id: id.into(),
                provider_name: id.into(),
                model: "fake-a".into(),
                include_models: Vec::new(),
                initialize_timeout_seconds: 3,
                paused: false,
            },
            dedicated_root: Some(root),
        },
        thread,
    )
}

#[tokio::test]
async fn one_daemon_serves_the_relay_facades_and_desktop_router() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir_in("/tmp").unwrap();
    let path = root.path();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    let relay = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = relay.local_addr().unwrap();
    let config = path.join("comradex.toml");
    let codex = env!("CARGO_BIN_EXE_fake-codex");
    let claude = env!("CARGO_BIN_EXE_fake-claude");
    let legacy_socket = path.join("legacy.sock");
    let mut legacy = Facade::launch_with_model(&root, &legacy_socket, claude, "opus").await;
    let mut old_desktop = Desktop::connect(&legacy_socket, 0).await;
    let old_thread = old_desktop
        .thread(json!({"model":"opus", "cwd":path}))
        .await;
    old_desktop
        .turn(&old_thread, "opus", "before migration")
        .await;
    let completed = old_desktop.completed(&old_thread).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    drop(old_desktop);
    assert_eq!(
        unsafe { libc::kill(legacy.id().unwrap() as _, libc::SIGTERM) },
        0
    );
    assert!(
        tokio::time::timeout(DEADLINE, legacy.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    let (previous_a, old_a) = seed_dedicated_acp(path, "legacy-a").await;
    let (previous_b, old_b) = seed_dedicated_acp(path, "legacy-b").await;
    let legacy_sockets = [previous_a.socket(path), previous_b.socket(path)];
    std::fs::write(
        &config,
        format!(
            r#"
            [proxy]
            installation_secret = "unified-fixture-installation"
            affinity_key = "unified-fixture-affinity-at-least-32"
            [proxy.codex_app_server]
            root = {}
            claude = {}
            codex = {}
            plugin_home = {}
            [listeners.default]
            address = "{address}"
            pool = "default"
            [pools.default]
            members = ["caller"]
            [accounts.caller]
            kind = "inbound"
        "#,
            json!(path),
            json!(claude),
            json!(codex),
            json!(path.join("codex-home"))
        ),
    )
    .unwrap();
    let mut document: toml::Value =
        toml::from_str(&std::fs::read_to_string(&config).unwrap()).unwrap();
    document["proxy"]["codex_app_server"]
        .as_table_mut()
        .unwrap()
        .insert(
            "dedicated_acp".into(),
            toml::Value::try_from(vec![previous_a, previous_b]).unwrap(),
        );
    std::fs::write(&config, toml::to_string(&document).unwrap()).unwrap();
    std::fs::write(
        path.join("local-acp.json"),
        json!({
            "executable":env!("CARGO_BIN_EXE_fake-acp"),
            "args":[format!("--store={}",path.join("native-acp").display())],
            "provider_id":"fake-provider","provider_name":"Fake Provider",
            "model":"fake-a","initialize_timeout_seconds":3
        })
        .to_string(),
    )
    .unwrap();
    drop(relay);
    let mut daemon = Command::new(env!("CARGO_BIN_EXE_comradex"))
        .arg("--config")
        .arg(config)
        .arg("serve")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let facade = path.join("sockets/app-server-control.sock");
    let acp = claude_codex_server::local_acp::LocalAcp::socket(path);
    let host = claude_codex_server::router_host::socket(path);
    tokio::time::timeout(DEADLINE, async {
        for socket in [&facade, &acp].into_iter().chain(legacy_sockets.iter()) {
            loop {
                if let Ok(stream) = tokio::net::UnixStream::connect(socket).await {
                    assert_eq!(
                        stream.peer_cred().unwrap().pid(),
                        daemon.id().map(|id| id as _)
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    })
    .await
    .expect("daemon should bind all desktop sockets");
    tokio::time::timeout(DEADLINE, async {
        while tokio::net::TcpStream::connect(address).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("daemon should bind the account relay");
    assert_eq!(
        tokio::net::UnixStream::connect(&host)
            .await
            .unwrap()
            .peer_cred()
            .unwrap()
            .pid(),
        daemon.id().map(|id| id as _)
    );
    let mut desktop = Desktop::connect_router(&facade, 0, codex, DEADLINE, true, &[]).await;
    // The hosted launcher must pass the server fallback through the daemon
    // handshake before it execs the native backend.
    desktop
        .ok(
            "fake/remoteTurn",
            json!({"parent":"hosted-remote",
        "actions":[{"tool":"list_agents","arguments":{}}]}),
        )
        .await;
    let replies = reports(&desktop.completed("hosted-remote").await);
    assert_eq!(result(&replies[0])["agents"], json!([]));
    let pid = desktop._child.id().unwrap();
    let process = Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "comm="])
        .output()
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&process.stdout)
            .trim()
            .ends_with("fake-codex")
    );
    let catalog = desktop.ok("model/list", json!({})).await;
    let models = catalog["data"].as_array().unwrap();
    for model in [
        "gpt-fake",
        "opus",
        "fake-a",
        "acp:legacy-a/fake-a",
        "acp:legacy-b/fake-a",
    ] {
        assert!(
            models.iter().any(|entry| entry["id"] == model),
            "{model}: {catalog}"
        );
    }
    let page = desktop.ok("thread/list", json!({"limit":100})).await;
    assert!(ids(&page).contains(&old_a));
    assert!(ids(&page).contains(&old_b));
    for (provider, original) in [("legacy-a", old_a), ("legacy-b", old_b)] {
        let resumed = desktop
            .ok("thread/resume", json!({"threadId":original}))
            .await;
        assert_eq!(resumed["thread"]["modelProvider"], provider);
        assert!(
            resumed["thread"].to_string().contains("legacy prompt"),
            "{resumed}"
        );
        let turn = desktop.turn(&original, "fake-a", "history").await;
        assert!(turn.get("error").is_none(), "{turn}");
        let completed = desktop.completed(&original).await;
        assert_eq!(
            completed["params"]["turn"]["status"], "completed",
            "{completed}"
        );
        assert!(completed.to_string().contains("turns=2"), "{completed}");
        let new = desktop.ok("thread/start", json!({
            "model":format!("acp:{provider}/fake-a"), "cwd":path, "sandbox":"danger-full-access"
        })).await;
        assert_eq!(new["thread"]["modelProvider"], provider);
        assert_eq!(new["thread"]["model"], "fake-a");
    }
    let resumed = desktop
        .ok("thread/resume", json!({"threadId":old_thread}))
        .await;
    assert_eq!(resumed["thread"]["id"], old_thread);
    assert!(
        resumed["thread"].to_string().contains("before migration"),
        "{resumed}"
    );
    let thread = old_thread;
    desktop
        .ok(
            "turn/start",
            json!({
                "threadId":thread,
                "input":[
                    {"type":"text","text":"look","text_elements":[]},
                    {"type":"localImage","path":path.join("desktop-private.png")}
                ],
            }),
        )
        .await;
    let completed = desktop.completed(&thread).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    let record = desktop
        .ok(
            "thread/read",
            json!({"threadId":thread,"includeTurns":true}),
        )
        .await;
    assert!(
        record
            .to_string()
            .contains("data:image/png;base64,iVBORw0KGgpzY3JlZW5zaG90")
    );
    let acp_thread = desktop
        .thread(json!({"model":"fake-a", "cwd":path, "sandbox":"danger-full-access"}))
        .await;
    let turn = desktop.turn(&acp_thread, "fake-a", "hosted ACP").await;
    assert!(turn.get("error").is_none(), "{turn}");
    let completed = desktop.completed(&acp_thread).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    #[cfg(target_os = "macos")]
    check_ssh_proxy(&facade, "--hosted").await;
    drop(desktop);
    assert_eq!(
        unsafe { libc::kill(daemon.id().unwrap() as _, libc::SIGTERM) },
        0
    );
    assert!(
        tokio::time::timeout(DEADLINE, daemon.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(!facade.exists() && !acp.exists() && !host.exists());
    assert!(legacy_sockets.into_iter().all(|socket| !socket.exists()));
    let mut fallback = Desktop::connect_router(&facade, 0, codex, DEADLINE, true, &[]).await;
    let models = fallback.ok("model/list", json!({})).await;
    assert!(
        models["data"]
            .as_array()
            .unwrap()
            .iter()
            .all(|model| model["id"].as_str().unwrap().starts_with("gpt-"))
    );
}

fn ids(page: &Value) -> Vec<String> {
    page["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            item["thread"]["id"]
                .as_str()
                .or_else(|| item["id"].as_str())
                .unwrap()
                .to_owned()
        })
        .collect()
}

fn script(actions: Value) -> String {
    format!("delegate-script:{actions}")
}

fn reports(completed: &Value) -> Vec<Value> {
    let text = completed["params"]["turn"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "agentMessage")
        .unwrap()["text"]
        .as_str()
        .unwrap();
    serde_json::from_str(text).unwrap()
}

fn streamed_answer(desktop: &Desktop, completed: &Value) -> String {
    // Current Codex can return a completed turn with itemsView=notLoaded.
    // The subscribed stream remains the source of its actual answer text.
    let params = &completed["params"];
    let turn = &params["turn"]["id"];
    let messages: Vec<&Value> = desktop
        .history
        .iter()
        .filter(|message| {
            message["params"]["threadId"] == params["threadId"]
                && message["params"]["turnId"] == *turn
        })
        .collect();
    let final_text: String = messages
        .iter()
        .filter(|message| {
            message["method"] == "item/completed"
                && message["params"]["item"]["type"] == "agentMessage"
        })
        .filter_map(|message| message["params"]["item"]["text"].as_str())
        .collect();
    if !final_text.is_empty() {
        return final_text;
    }
    messages
        .iter()
        .filter(|message| message["method"] == "item/agentMessage/delta")
        .filter_map(|message| message["params"]["delta"].as_str())
        .collect()
}

fn listed_agent(report: &Value, child: &str) -> Value {
    result(report)["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["agent_id"] == child)
        .unwrap()
        .clone()
}

fn result(report: &Value) -> Value {
    assert_eq!(report["isError"], false, "{report}");
    serde_json::from_str(report["content"][0]["text"].as_str().unwrap()).unwrap()
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn local_codex_keeps_the_desktops_child_pid_and_parent() {
    let missing = tempfile::tempdir().unwrap();
    let mut desktop = Desktop::connect(&missing.path().join("absent.sock"), 0).await;
    let backend = desktop.ok("fake/state", json!({})).await;
    assert_eq!(backend["pid"], desktop._child.id().unwrap());
    assert_eq!(backend["parentPid"], std::process::id());

    // Killing the app's direct child must also release the router's inherited
    // stdout, even while the desktop's stdin remains open.
    desktop._child.kill().await.unwrap();
    tokio::time::timeout(DEADLINE, async {
        while desktop.output.next_line().await.unwrap().is_some() {}
    })
    .await
    .expect("router exited after Codex was killed");
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn local_router_closes_codex_when_desktop_input_closes() {
    let missing = tempfile::tempdir().unwrap();
    let desktop = Desktop::connect(&missing.path().join("absent.sock"), 0).await;
    let Desktop {
        mut _child,
        input,
        mut output,
        ..
    } = desktop;
    drop(input);
    let status = tokio::time::timeout(DEADLINE, _child.wait())
        .await
        .expect("Codex exited on desktop EOF")
        .unwrap();
    assert!(status.success(), "unexpected Codex exit status: {status}");
    tokio::time::timeout(DEADLINE, async {
        while output.next_line().await.unwrap().is_some() {}
    })
    .await
    .expect("router released desktop stdout");
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn failed_local_codex_exec_does_not_leave_the_router_running() {
    let temp = tempfile::tempdir().unwrap();
    let output = tokio::time::timeout(
        DEADLINE,
        Command::new(env!("CARGO_BIN_EXE_comradex"))
            .arg("desktop")
            .arg("--sock")
            .arg(temp.path().join("absent.sock"))
            .args(["route", "--codex"])
            .arg(temp.path().join("missing-codex"))
            .arg("--")
            .args(DESKTOP_ARGS)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("failed exec released all inherited pipes")
    .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Cannot run"));
}

#[tokio::test]
async fn remote_parent_delegates_to_all_harnesses_without_a_desktop_start() {
    let facade = Facade::start_with_local_acp().await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    for (harness, model, expected) in [
        ("codex", "gpt-fake-mini", "Codex: history"),
        ("claude", "opus", "Echo: history"),
        ("acp", "fake-a", "model=fake-a"),
    ] {
        let parent = format!("remote-{harness}");
        desktop.ok("fake/remoteTurn", json!({
            "parent":parent,"cwd":facade._state.path(),"sandbox":"danger-full-access",
            "approvalPolicy":"never","approvalsReviewer":"user",
            "actions":[
                {"tool":"spawn_agent","arguments":{"harness":harness,"model":model,"message":"history"}}
            ]
        })).await;
        let replies = reports(&desktop.completed(&parent).await);
        let child = result(&replies[0]);
        assert_eq!(child["parent_thread_id"], parent);
        assert_eq!(child["harness"], harness);
        let id = child["agent_id"].as_str().unwrap();
        desktop.completion_wakes(&parent, &[id]).await;
        desktop
            .ok(
                "fake/remoteTurn",
                json!({
                    "parent":parent,"cwd":facade._state.path(),"sandbox":"danger-full-access",
                    "approvalPolicy":"never","approvalsReviewer":"user",
                    "actions":[{"tool":"list_agents","arguments":{}}]
                }),
            )
            .await;
        let listed = reports(&desktop.completed(&parent).await);
        let waited = listed_agent(&listed[0], id);
        assert_eq!(waited["status"], "completed", "{waited}");
        assert!(
            waited["report"].as_str().unwrap().contains(expected),
            "{waited}"
        );
        assert_eq!(result(&listed[0])["agents"].as_array().unwrap().len(), 1);
        let snapshot = desktop
            .ok("thread/resume", json!({"threadId":child["agent_id"]}))
            .await;
        assert_eq!(snapshot["approvalPolicy"], "never");
        assert_eq!(snapshot["sandbox"]["type"], "dangerFullAccess");
        assert_eq!(snapshot["thread"]["parentThreadId"], parent);
    }
}

#[tokio::test]
async fn remote_delegation_requires_native_identity_current_turn_and_inherited_access() {
    let facade = Facade::start_with_local_acp().await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop
        .ok(
            "fake/remoteTurn",
            json!({
                "parent":"mobile","sandbox":"danger-full-access",
                "actions":[{"tool":"list_agents","arguments":{}}]
            }),
        )
        .await;
    let first = reports(&desktop.completed("mobile").await);
    assert_eq!(result(&first[0])["agents"], json!([]));
    // The second turn must not reuse the first turn's full access.
    desktop.ok("fake/remoteTurn",json!({
        "parent":"mobile","sandbox":"workspace-write","actions":[
            {"tool":"list_agents","arguments":{},"meta":{}},
            {"tool":"list_agents","arguments":{},"meta":{"threadId":"mobile",
                "x-codex-turn-metadata":{"thread_id":"another","turn_id":"remote-turn-mobile"}}},
            {"tool":"list_agents","arguments":{},"meta":{"threadId":"mobile",
                "x-codex-turn-metadata":{"thread_id":"mobile","turn_id":"stale"}}},
            {"tool":"spawn_agent","arguments":{"harness":"acp","model":"fake-a","message":"task"}},
            {"tool":"list_agents","arguments":{}}
        ]
    })).await;
    let replies = reports(&desktop.completed("mobile").await);
    for (reply, error) in
        replies
            .iter()
            .zip(["identity", "identity", "active parent turn", "full-access"])
    {
        assert_eq!(reply["isError"], true, "{reply}");
        assert!(
            reply["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains(error),
            "{reply}"
        );
    }
    assert_eq!(result(&replies[4])["agents"], json!([]));
    desktop.ok("fake/remoteTurn",json!({
        "parent":"native-child","source":{"subAgent":{"thread_spawn":{"parent_thread_id":"mobile"}}},
        "actions":[{"tool":"list_agents","arguments":{}}]
    })).await;
    let replies = reports(&desktop.completed("native-child").await);
    assert_eq!(replies[0]["isError"], true);
}

#[tokio::test]
async fn inherited_mcp_endpoint_cannot_use_another_native_callers_permissions() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({"model":"gpt-fake","approvalPolicy":"never"}))
        .await;
    let actions = json!([
        {"tool":"spawn_agent","arguments":{"harness":"claude","model":"opus","message":"task"},"meta":{"threadId":"native-child"}},
        {"tool":"spawn_agent","arguments":{"harness":"claude","model":"opus","message":"task"},"meta":{}},
        {"tool":"list_agents","arguments":{}}
    ]);
    desktop.turn(&parent, "gpt-fake", &script(actions)).await;
    let completed = desktop.completed(&parent).await;
    let reports = reports(&completed);
    for report in &reports[..2] {
        assert_eq!(report["isError"], true);
        assert!(
            report["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("does not match")
        );
    }
    assert!(result(&reports[2])["agents"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn refused_followup_preserves_queued_messages_for_the_next_native_turn() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({"model":"opus","approvalPolicy":"never"}))
        .await;
    let actions = json!([
        {"tool":"spawn_agent","arguments":{"harness":"codex","model":"gpt-fake","message":"task"}}
    ]);
    let spawned = desktop.delegate(&parent, "opus", actions).await;
    let child = result(&spawned[0])["agent_id"].as_str().unwrap().to_owned();
    desktop.completion_wakes(&parent, &[&child]).await;
    let actions = json!([
        {"tool":"send_message","arguments":{"agent_id":child,"message":"queued context"}},
        {"tool":"followup_task","arguments":{"agent_id":child,"message":"fail-turn-start"}},
        {"tool":"followup_task","arguments":{"agent_id":child,"message":"retry task"}}
    ]);
    desktop.turn(&parent, "opus", &script(actions)).await;
    let completed = desktop.completed(&parent).await;
    let reports = reports(&completed);
    assert_eq!(reports[1]["isError"], true);
    assert_eq!(
        desktop.collect(&parent, "opus", &child).await["report"],
        "Codex: queued context\n\nretry task"
    );
}

#[tokio::test]
async fn native_mcp_delegation_works_in_both_directions_with_linked_history() {
    for (parent_model, harness, child_model, expected) in [
        ("gpt-fake", "claude", "opus", "Echo: delegated task"),
        ("opus", "codex", "gpt-fake", "Codex: delegated task"),
    ] {
        let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
        let mut desktop = Desktop::connect(&facade.socket, 0).await;
        let parent=desktop.thread(json!({"model":parent_model,"cwd":facade._state.path(),
            "sandbox":"workspace-write","approvalPolicy":"never","approvalsReviewer":"auto_review"})).await;
        let actions = json!([
            {"tool":"spawn_agent","arguments":{"harness":harness,"model":child_model,"message":"delegated task","name":"Cross-harness worker"}}
        ]);
        assert!(
            desktop
                .turn(&parent, parent_model, &script(actions))
                .await
                .get("error")
                .is_none()
        );
        let completed = desktop.completed(&parent).await;
        let reports = reports(&completed);
        let child = result(&reports[0])["agent_id"].as_str().unwrap().to_owned();
        desktop.completion_wakes(&parent, &[&child]).await;
        let listed = desktop
            .delegate(
                &parent,
                parent_model,
                json!([{"tool":"list_agents","arguments":{}}]),
            )
            .await;
        let waited = listed_agent(&listed[0], &child);
        assert_eq!(waited["status"], "completed");
        assert_eq!(waited["report"], expected);
        assert_eq!(result(&listed[0])["agents"].as_array().unwrap().len(), 1);
        let list = desktop
            .ok("thread/list", json!({"parentThreadId":parent}))
            .await;
        assert_eq!(ids(&list).as_slice(), std::slice::from_ref(&child));
        assert_eq!(
            list["data"][0]["source"]["subAgent"]["thread_spawn"]["parent_thread_id"],
            parent
        );
        assert_eq!(list["data"][0]["agentNickname"], "Cross-harness worker");
        // Both backends store delegated children as ordinary native sessions.
        // A matching top-level chat must stay out of subagent-only searches.
        desktop
            .ok(
                "thread/name/set",
                json!({"threadId":parent,"name":"Cross-harness parent"}),
            )
            .await;
        for method in ["thread/search", "thread/search/stream"] {
            for kind in ["subAgent", "subAgentThreadSpawn"] {
                let page = desktop
                    .ok(
                        method,
                        json!({"searchTerm":"Cross-harness","sourceKinds":[kind]}),
                    )
                    .await;
                assert_eq!(
                    ids(&page).as_slice(),
                    std::slice::from_ref(&child),
                    "{page}"
                );
                assert_eq!(page["data"][0]["thread"]["parentThreadId"], parent);
                assert!(page["nextCursor"].is_null());
            }
            let page = desktop
                .ok(method, json!({"searchTerm":"Cross-harness"}))
                .await;
            assert_eq!(
                ids(&page).as_slice(),
                std::slice::from_ref(&parent),
                "{page}"
            );
        }
        let normal = desktop.ok("thread/list", json!({})).await;
        assert!(
            !ids(&normal).contains(&child),
            "Delegates appeared as unrelated top-level chats"
        );
        let read = desktop
            .ok("thread/read", json!({"threadId":child,"includeTurns":true}))
            .await;
        assert_eq!(read["thread"]["parentThreadId"], parent);
        assert_eq!(read["thread"]["canAcceptDirectInput"], true);
        let permissions = desktop.ok("thread/resume", json!({"threadId":child})).await;
        assert_eq!(permissions["approvalPolicy"], "never");
        assert_eq!(permissions["approvalsReviewer"], "auto_review");
        assert_eq!(permissions["sandbox"]["type"], "workspaceWrite");
        assert_eq!(permissions["sandbox"]["networkAccess"], false);
        let history = desktop
            .ok(
                "thread/read",
                json!({"threadId":parent,"includeTurns":true}),
            )
            .await;
        let spawn = history["thread"]["turns"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|turn| turn["items"].as_array().unwrap())
            .find(|item| item["type"] == "collabAgentToolCall")
            .unwrap();
        assert_eq!(spawn["receiverThreadIds"], json!([child]));
        assert_eq!(spawn["tool"], "spawnAgent");
    }
}

#[tokio::test]
async fn codex_delegates_only_configured_acp_models_with_inherited_full_access() {
    let facade = Facade::start_with_local_acp().await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    for (harness, sandbox, model, rejection) in [
        (
            "acp",
            "workspace-write",
            "fake-b",
            Some("full-access parent"),
        ),
        ("codex", "read-only", "fake-b", Some("full-access parent")),
        (
            "acp",
            "danger-full-access",
            "fake-c",
            Some("not configured"),
        ),
        ("acp", "danger-full-access", "fake-b", None),
        ("codex", "danger-full-access", "fake-b", None),
    ] {
        let parent = desktop
            .thread(json!({"model":"gpt-fake","cwd":facade._state.path(),
            "sandbox":sandbox,"approvalPolicy":"never","approvalsReviewer":"user"}))
            .await;
        let actions = vec![json!({"tool":"spawn_agent","arguments":{
            "harness":harness,"model":model,"effort":"high","message":"history"}})];
        desktop
            .turn(&parent, "gpt-fake", &script(json!(actions)))
            .await;
        let completed = desktop.completed(&parent).await;
        let replies = reports(&completed);
        let children = desktop
            .ok("thread/list", json!({"parentThreadId":parent}))
            .await;
        if let Some(reason) = rejection {
            assert_eq!(replies[0]["isError"], true, "{replies:?}");
            assert!(replies[0].to_string().contains(reason), "{replies:?}");
            assert!(ids(&children).is_empty());
            continue;
        }
        assert_ne!(replies[0]["isError"], true, "{replies:?}");
        let spawned = result(&replies[0]);
        let child = spawned["agent_id"].as_str().unwrap();
        assert_eq!(ids(&children), [child]);
        assert_eq!(spawned["harness"], "acp");
        let waited = desktop.collect(&parent, "gpt-fake", child).await;
        assert_eq!(waited["status"], "completed", "{waited}");
        assert!(
            waited["report"]
                .as_str()
                .unwrap()
                .contains("model=fake-b effort=high"),
            "{waited}"
        );
        let opened = desktop
            .ok(
                "thread/resume",
                json!({"threadId":child,"model":"fake-a","sandbox":"workspace-write"}),
            )
            .await;
        assert_eq!(opened["thread"]["parentThreadId"], parent);
        assert_eq!(opened["modelProvider"], "fake-provider");
        assert_eq!(opened["model"], model);
        assert_eq!(opened["approvalPolicy"], "never");
        assert_eq!(opened["approvalsReviewer"], "user");
        assert_eq!(opened["sandbox"]["type"], "dangerFullAccess");
    }
}

#[tokio::test]
async fn delegated_acp_reports_tool_results_and_missing_replies() {
    let facade = Facade::start_with_acp(|root| Facade::fake_acp(root, "agy")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({"model":"gpt-fake","cwd":facade._state.path(),
        "sandbox":"danger-full-access","approvalPolicy":"never","approvalsReviewer":"user"}))
        .await;
    for (prompt, status, report) in [
        ("tool-exec", "completed", "ran"),
        ("persistent-permission", "completed", "cancelled"),
        (
            "empty-report",
            "errored",
            "ACP agent ended the turn without returning a report",
        ),
        (
            "provider-error-report",
            "errored",
            "⚠ NOT_FOUND (code 404): Requested entity was not found.",
        ),
    ] {
        let actions = script(json!([
            {"tool":"spawn_agent","arguments":{"harness":"acp","model":"fake-b","message":prompt}}
        ]));
        desktop.turn(&parent, "gpt-fake", &actions).await;
        let replies = reports(&desktop.completed(&parent).await);
        let agent = desktop
            .collect(
                &parent,
                "gpt-fake",
                result(&replies[0])["agent_id"].as_str().unwrap(),
            )
            .await;
        assert_eq!(agent["status"], status, "{agent}");
        assert_eq!(agent["report"], report, "{agent}");
    }
}

#[tokio::test]
async fn acp_parent_delegates_to_codex_claude_and_acp_children() {
    let facade = Facade::start_with_acp(|root| Facade::fake_acp(root, "agy")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;

    // Direct ACP start with sandboxPolicy: dangerFullAccess (as well as adopted
    // prewarmed chats) receives comradex_agents and can delegate to every harness.
    let parent = desktop
        .thread(json!({"model":"fake-b","cwd":facade._state.path(),
            "sandboxPolicy":{"type":"dangerFullAccess"},
            "approvalPolicy":"never","approvalsReviewer":"user"}))
        .await;
    let prompt = format!(
        "delegate:{}",
        json!([
            {"tool":"spawn_agent","arguments":{"harness":"codex","model":"gpt-fake","name":"Codex child","message":"from acp"}},
            {"tool":"spawn_agent","arguments":{"harness":"claude","model":"opus","name":"Claude child","message":"from acp"}},
            {"tool":"spawn_agent","arguments":{"harness":"acp","model":"fake-a","name":"ACP child","message":"history"}}
        ])
    );
    desktop.turn(&parent, "fake-b", &prompt).await;
    let completed = desktop.completed(&parent).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    let reply_text = completed["params"]["turn"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "agentMessage")
        .and_then(|item| item["text"].as_str())
        .unwrap();
    let results: Vec<Value> =
        serde_json::from_str(reply_text.strip_prefix("DELEGATE_RESULTS:").unwrap()).unwrap();
    for entry in &results {
        assert_ne!(entry["isError"], true, "{entry}");
    }
    let codex_id = result(&results[0])["agent_id"].as_str().unwrap().to_owned();
    let claude_id = result(&results[1])["agent_id"].as_str().unwrap().to_owned();
    let acp_id = result(&results[2])["agent_id"].as_str().unwrap().to_owned();
    let ids_to_collect = [codex_id.as_str(), claude_id.as_str(), acp_id.as_str()];
    desktop.completion_wakes(&parent, &ids_to_collect).await;
    desktop
        .turn(
            &parent,
            "fake-b",
            r#"delegate:[{"tool":"list_agents","arguments":{}}]"#,
        )
        .await;
    let listed = desktop.completed(&parent).await;
    assert_eq!(listed["params"]["turn"]["status"], "completed", "{listed}");
    let text = listed["params"]["turn"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "agentMessage")
        .unwrap()["text"]
        .as_str()
        .unwrap();
    let reports: Vec<Value> =
        serde_json::from_str(text.strip_prefix("DELEGATE_RESULTS:").unwrap()).unwrap();
    assert_eq!(result(&reports[0])["agents"].as_array().unwrap().len(), 3);
    for id in ids_to_collect {
        assert_eq!(listed_agent(&reports[0], id)["status"], "completed");
    }
    assert!(
        listed_agent(&reports[0], &acp_id)["report"]
            .as_str()
            .unwrap()
            .contains("model=fake-a")
    );

    let children = desktop
        .ok("thread/list", json!({"parentThreadId": parent}))
        .await;
    let child_ids = ids(&children);
    assert_eq!(child_ids.len(), 3, "{children}");
    assert!(child_ids.contains(&codex_id));
    assert!(child_ids.contains(&claude_id));
    assert!(child_ids.contains(&acp_id));

    let read = desktop
        .ok(
            "thread/read",
            json!({"threadId": parent, "includeTurns": true}),
        )
        .await;
    let spawn_items: Vec<_> = read["thread"]["turns"][0]["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["type"] == "collabAgentToolCall" && item["tool"] == "spawnAgent")
        .collect();
    assert_eq!(spawn_items.len(), 3, "{read}");

    // An older ACP thread saved directly without delegation tools receives
    // comradex_agents when resumed through the router.
    let acp_socket = claude_codex_server::local_acp::LocalAcp::socket(facade._state.path());
    let stream = tokio::net::UnixStream::connect(&acp_socket).await.unwrap();
    let (mut socket, _) = tokio_tungstenite::client_async("ws://localhost/", stream)
        .await
        .unwrap();
    async fn direct_rpc(
        socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::UnixStream>,
        id: i64,
        method: &str,
        params: Value,
    ) -> Value {
        use tokio_tungstenite::tungstenite::Message;
        socket
            .send(Message::Text(
                json!({"id":id,"method":method,"params":params})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        loop {
            let msg = tokio::time::timeout(DEADLINE, socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Message::Text(text) = msg else { continue };
            let value: Value = serde_json::from_str(&text).unwrap();
            if value["id"] == id {
                assert!(value.get("error").is_none(), "{value}");
                return value["result"].clone();
            }
        }
    }
    direct_rpc(
        &mut socket,
        1,
        "initialize",
        json!({"clientInfo":{"name":"legacy","version":"1"},"capabilities":{"experimentalApi":true}}),
    )
    .await;
    socket
        .send(tokio_tungstenite::tungstenite::Message::Text(
            json!({"method":"initialized"}).to_string().into(),
        ))
        .await
        .unwrap();
    let legacy = direct_rpc(
        &mut socket,
        2,
        "thread/start",
        json!({"model":"fake-b","cwd":facade._state.path(),"sandbox":"danger-full-access",
            "approvalPolicy":"never","approvalsReviewer":"user"}),
    )
    .await["thread"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    // Run an initial turn directly on the ACP facade so this is a genuinely
    // existing ACP session before the router touches it.
    direct_rpc(
        &mut socket,
        3,
        "turn/start",
        json!({"threadId":legacy,"input":[{"type":"text","text":"initial legacy turn","text_elements":[]}]}),
    )
    .await;
    loop {
        use tokio_tungstenite::tungstenite::Message;
        let msg = tokio::time::timeout(DEADLINE, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Message::Text(text) = msg else { continue };
        let value: Value = serde_json::from_str(&text).unwrap();
        if value["method"] == "turn/completed" && value["params"]["threadId"] == legacy {
            assert_eq!(value["params"]["turn"]["status"], "completed", "{value}");
            break;
        }
    }
    let _ = socket.close(None).await;
    // Implicit resume (sending turn/start directly through the router without
    // a prior thread/resume) must attach comradex_agents before the turn starts.
    let legacy_prompt = format!(
        "delegate:{}",
        json!([
            {"tool":"spawn_agent","arguments":{"harness":"codex","model":"gpt-fake","message":"from legacy acp"}}
        ])
    );
    desktop.turn(&legacy, "fake-b", &legacy_prompt).await;
    let legacy_done = desktop.completed(&legacy).await;
    assert_eq!(
        legacy_done["params"]["turn"]["status"], "completed",
        "{legacy_done}"
    );
    let legacy_reply = legacy_done["params"]["turn"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "agentMessage")
        .and_then(|item| item["text"].as_str())
        .unwrap();
    let legacy_results: Vec<Value> =
        serde_json::from_str(legacy_reply.strip_prefix("DELEGATE_RESULTS:").unwrap()).unwrap();
    desktop
        .completion_wakes(
            &legacy,
            &[result(&legacy_results[0])["agent_id"].as_str().unwrap()],
        )
        .await;
}

#[tokio::test]
#[ignore = "requires CLAUDEX_NATIVE_AGY pointing to a signed-in Antigravity CLI and uses a Neon turn"]
async fn live_neon_delegation_reads_git_head() {
    let facade = Facade::start_with_acp(|_| claude_codex_server::local_acp::LocalAcp {
        executable: std::env::var_os("CLAUDEX_NATIVE_AGY")
            .expect("absolute agy path")
            .into(),
        args: vec!["acp".into()],
        provider_id: "agy".into(),
        provider_name: "Antigravity".into(),
        model: "gemini-4-neon".into(),
        include_models: vec![],
        initialize_timeout_seconds: 30,
        paused: false,
    })
    .await;
    let workspace = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let result = std::process::Command::new("git")
            .current_dir(workspace.path())
            .args(args)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8(result.stdout).unwrap()
    };
    git(&["init", "-q"]);
    git(&[
        "-c",
        "user.name=ACP test",
        "-c",
        "user.email=test@example.invalid",
        "-c",
        "commit.gpgSign=false",
        "-c",
        "core.hooksPath=/dev/null",
        "commit",
        "-qm",
        "fixture",
        "--allow-empty",
    ]);
    let head = git(&["rev-parse", "HEAD"]);
    let mut desktop = Desktop::connect_with_codex(
        &facade.socket,
        0,
        env!("CARGO_BIN_EXE_fake-codex"),
        Duration::from_secs(120),
    )
    .await;
    let parent = desktop
        .thread(json!({"model":"gpt-fake","cwd":workspace.path(),
        "sandbox":"danger-full-access","approvalPolicy":"never","approvalsReviewer":"user"}))
        .await;
    let actions = script(json!([
        {"tool":"spawn_agent","arguments":{"harness":"acp","model":"gemini-4-neon","effort":"high",
            "message":"Execute the shell command `git status --short && git rev-parse HEAD` in the current workspace. Return only the full commit hash printed by git."}}
    ]));
    desktop.turn(&parent, "gpt-fake", &actions).await;
    let replies = reports(&desktop.completed(&parent).await);
    let agent = desktop
        .collect(
            &parent,
            "gpt-fake",
            result(&replies[0])["agent_id"].as_str().unwrap(),
        )
        .await;
    assert_eq!(agent["status"], "completed", "{agent}");
    assert!(
        agent["report"].as_str().unwrap().contains(head.trim()),
        "{agent}"
    );
    let read = desktop
        .ok(
            "thread/read",
            json!({"threadId":agent["agent_id"],"includeTurns":true}),
        )
        .await;
    let items = read["thread"]["turns"][0]["items"].as_array().unwrap();
    assert!(
        items.iter().any(|item| item["type"] == "commandExecution"
            && item["status"] == "completed"
            && item["command"]
                .as_str()
                .is_some_and(|cmd| cmd.contains("rev-parse"))),
        "{items:?}"
    );
}

#[tokio::test]
async fn codex_parent_delegates_after_switching_to_approve_for_me() {
    for method in ["thread/settings/update", "turn/start"] {
        let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
        let mut desktop = Desktop::connect(&facade.socket, 0).await;
        let parent = desktop
            .thread(json!({"model":"gpt-fake","cwd":facade._state.path(),
            "sandbox":"workspace-write","approvalPolicy":"on-request","approvalsReviewer":"user"}))
            .await;
        let actions = script(json!([
            {"tool":"spawn_agent","arguments":{"harness":"claude","model":"opus","message":"delegated task"}}
        ]));
        if method == "thread/settings/update" {
            desktop
                .ok(
                    method,
                    json!({"threadId":parent,"approvalsReviewer":"auto_review"}),
                )
                .await;
        }
        desktop
            .ok(
                "turn/start",
                json!({"threadId":parent,"model":"gpt-fake",
            "approvalsReviewer":"auto_review",
            "input":[{"type":"text","text":actions,"text_elements":[]}]}),
            )
            .await;
        let completed = desktop.completed(&parent).await;
        let reports = reports(&completed);
        assert_ne!(reports[0]["isError"], true, "{method}: {reports:?}");
        let child = result(&reports[0])["agent_id"].clone();
        assert_eq!(
            desktop
                .collect(&parent, "gpt-fake", child.as_str().unwrap())
                .await["report"],
            "Echo: delegated task"
        );
        let settings = desktop.ok("thread/resume", json!({"threadId":child})).await;
        assert_eq!(settings["approvalsReviewer"], "auto_review");
        assert_eq!(settings["approvalPolicy"], "on-request");
        assert_eq!(settings["sandbox"]["type"], "workspaceWrite");
        let state = desktop.ok("fake/state", json!({})).await;
        assert!(
            !state["requests"]
                .as_array()
                .unwrap()
                .contains(&json!("thread/resume")),
            "Delegation must not resume the active Codex parent: {state}"
        );
    }
}

#[tokio::test]
async fn desktop_can_open_running_delegate_without_reconfiguring_it() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({"model":"gpt-fake","cwd":facade._state.path(),
            "sandbox":"workspace-write","approvalPolicy":"never","approvalsReviewer":"auto_review"}))
        .await;
    desktop.turn(&parent, "gpt-fake", &script(json!([
        {"tool":"spawn_agent","arguments":{"harness":"claude","model":"opus","message":"hang"}}
    ]))).await;
    let completed = desktop.completed(&parent).await;
    let child = result(&reports(&completed)[0])["agent_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let before = desktop.ok("thread/resume", json!({"threadId":child})).await;
    assert_eq!(before["thread"]["turns"][0]["status"], "inProgress");
    let open = json!({"threadId":child,"path":before["thread"]["path"],
        "excludeTurns":true,"initialTurnsPage":{"limit":10},
        "cwd":facade._state.path(),"model":"fable","effort":"high",
        "approvalPolicy":"on-request","approvalsReviewer":"user","sandbox":"danger-full-access",
        "developerInstructions":"Desktop opening context","baseInstructions":"Desktop base context",
        "dynamicTools":[]});
    let opened = desktop.ok("thread/resume", open.clone()).await;
    assert_eq!(opened["model"], "opus");
    assert_eq!(opened["approvalPolicy"], before["approvalPolicy"]);
    assert_eq!(opened["approvalsReviewer"], before["approvalsReviewer"]);
    assert_eq!(opened["sandbox"], before["sandbox"]);
    assert_eq!(opened["thread"]["turns"], json!([]));
    assert_eq!(
        opened["initialTurnsPage"]["data"][0]["status"],
        "inProgress"
    );
    assert_eq!(opened["thread"]["parentThreadId"], parent);
    // Direct control still reaches the running child after hydration.
    desktop
        .ok(
            "turn/interrupt",
            json!({"threadId":child,"turnId":before["thread"]["turns"][0]["id"]}),
        )
        .await;
    let completed = desktop.completed(&child).await;
    assert_eq!(completed["params"]["turn"]["status"], "interrupted");
    let idle = desktop.ok("thread/resume", open).await;
    assert_eq!(idle["model"], "opus");
    assert_eq!(idle["sandbox"], before["sandbox"]);
    let saved: Value =
        serde_json::from_slice(&std::fs::read(before["thread"]["path"].as_str().unwrap()).unwrap())
            .unwrap();
    assert!(
        saved["settings"]["developer_instructions"]
            .as_str()
            .unwrap()
            .starts_with("You are a delegated child agent")
    );
    assert_eq!(saved["settings"]["base_instructions"], Value::Null);
    assert!(
        !saved["settings"]["dynamic_tools"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":child,"model":"fable"}),
        )
        .await;
    let changed = desktop.ok("thread/resume", json!({"threadId":child})).await;
    assert_eq!(changed["model"], "fable");
}

#[tokio::test]
async fn delegation_wake_steer_queue_and_followup_preserve_one_native_child() {
    for (parent_model, harness, child_model) in [
        ("gpt-fake", "claude", "opus"),
        ("opus", "codex", "gpt-fake"),
    ] {
        let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
        let mut desktop = Desktop::connect(&facade.socket, 0).await;
        let parent = desktop
            .thread(json!({"model":parent_model,"approvalPolicy":"never"}))
            .await;
        let spawned = desktop.delegate(&parent, parent_model, json!([
            {"tool":"spawn_agent","arguments":{"harness":harness,"model":child_model,"message":"hang"}},
            {"tool":"list_agents","arguments":{}},
            {"tool":"send_message","arguments":{"agent_id":"$agent","message":"finish task"}}
        ])).await;
        let child = result(&spawned[0])["agent_id"].as_str().unwrap().to_owned();
        assert_eq!(listed_agent(&spawned[1], &child)["status"], "running");
        let first = desktop.collect(&parent, parent_model, &child).await;
        assert!(first["report"].as_str().unwrap().contains("finish task"));
        let followup = desktop.delegate(&parent, parent_model, json!([
            {"tool":"send_message","arguments":{"agent_id":child,"message":"queued context"}},
            {"tool":"followup_task","arguments":{"agent_id":child,"message":"follow-up task"}}
        ])).await;
        assert_eq!(result(&followup[0])["queued"], true);
        assert_eq!(result(&followup[1])["agent_id"], child);
        let second = desktop.collect(&parent, parent_model, &child).await;
        assert!(
            second["report"]
                .as_str()
                .unwrap()
                .contains("queued context\n\nfollow-up task")
        );
        let read = desktop
            .ok("thread/read", json!({"threadId":child,"includeTurns":true}))
            .await;
        assert_eq!(read["thread"]["turns"].as_array().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn delegated_native_approvals_round_trip_on_the_child_thread() {
    for (parent_model, harness, child_model) in [
        ("gpt-fake", "claude", "opus"),
        ("opus", "codex", "gpt-fake"),
    ] {
        let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
        let mut desktop = Desktop::connect(&facade.socket, 0).await;
        let parent=desktop.thread(json!({"model":parent_model,"approvalPolicy":"on-request","approvalsReviewer":"user"})).await;
        let message = if harness == "claude" {
            "tool"
        } else {
            "permission"
        };
        desktop.turn(&parent,parent_model,&script(json!([
            {"tool":"spawn_agent","arguments":{"harness":harness,"model":child_model,"message":message}}
        ]))).await;
        let approval = desktop
            .until(|message| message["method"] == "item/commandExecution/requestApproval")
            .await;
        let child = approval["params"]["threadId"].as_str().unwrap().to_owned();
        assert_ne!(child, parent);
        desktop
            .send(json!({"id":approval["id"],"result":{"decision":"decline"}}))
            .await;
        let completed = desktop.completed(&parent).await;
        let reports = reports(&completed);
        assert_eq!(result(&reports[0])["agent_id"], child);
        assert!(
            desktop.collect(&parent, parent_model, &child).await["report"]
                .as_str()
                .unwrap()
                .to_lowercase()
                .contains("denied")
        );
    }
}

/// Opt-in model-backed verification. Uses normal native authentication, creates
/// only test threads, archives them afterwards, and never installs or restarts
/// the user's service.
#[tokio::test]
#[ignore = "requires CLAUDEX_NATIVE_CODEX, CLAUDEX_NATIVE_CLAUDE and native authentication; makes model calls"]
async fn native_shared_delegation() {
    let codex = std::env::var("CLAUDEX_NATIVE_CODEX").expect("genuine Codex executable");
    let claude = std::env::var("CLAUDEX_NATIVE_CLAUDE").expect("native Claude executable");
    let gpt = std::env::var("CLAUDEX_NATIVE_GPT_MODEL").unwrap_or_else(|_| "gpt-6-luna".into());
    let facade = if std::env::var_os("CLAUDEX_NATIVE_FACADE_SOCKET").is_none() {
        Some(Facade::start_with_model(&claude, "opus").await)
    } else {
        None
    };
    let scratch = tempfile::tempdir().unwrap();
    let socket = std::env::var_os("CLAUDEX_NATIVE_FACADE_SOCKET")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| facade.as_ref().unwrap().socket.clone());
    let mut desktop =
        Desktop::connect_with_codex(&socket, 0, &codex, Duration::from_secs(120)).await;
    for (parent_model, harness, child_model, reviewer) in [
        (gpt.as_str(), "claude", "opus", "user"),
        ("opus", "codex", gpt.as_str(), "user"),
        ("gpt-6.1-sol", "claude", "opus", "auto_review"),
    ] {
        let parent = desktop
            .thread(json!({"model":parent_model,"cwd":scratch.path(),
            "sandbox":"workspace-write","approvalPolicy":"on-request","approvalsReviewer":"user"}))
            .await;
        let prompt = format!(
            "Verify cross-harness delegation. Use the comradex_agents MCP tools, not native subagent tools or shell subprocesses. Call spawn_agent with harness={harness}, model={child_model}, name=Native verification, and message=Reply exactly CROSS_HARNESS_CHILD_OK without using other tools. End your turn after spawning. On automatic notification collect the report with list_agents and reply CROSS_HARNESS_PARENT_OK. Do not edit files or run other tools."
        );
        // Change the review mode on the turn, as the desktop composer does. It
        // also restates the workspace with cwd as a writable root, which the
        // native settings report omits and never re-sends while unchanged.
        let reply = desktop
            .call(
                "turn/start",
                json!({"threadId":parent,"model":parent_model,
            "cwd":scratch.path(),"approvalPolicy":"on-request","approvalsReviewer":reviewer,
            "sandboxPolicy":{"type":"workspaceWrite","writableRoots":[scratch.path()],
                "networkAccess":false,"excludeTmpdirEnvVar":false,"excludeSlashTmp":false},
            "input":[{"type":"text","text":prompt,"text_elements":[]}]}),
            )
            .await;
        assert!(reply.get("error").is_none(), "{reply}");
        let mut spawn_turn = None;
        let completed = loop {
            let message = desktop
                .until(|message| {
                    message["method"] == "turn/completed" && message["params"]["threadId"] == parent
                        || message.get("method").is_some() && message.get("id").is_some()
                })
                .await;
            if message["method"] == "turn/completed" {
                assert_eq!(
                    message["params"]["turn"]["status"], "completed",
                    "{message}"
                );
                if let Some(spawn) = spawn_turn {
                    assert!(
                        streamed_answer(&desktop, &message).contains("CROSS_HARNESS_PARENT_OK"),
                        "{message}"
                    );
                    break spawn;
                }
                spawn_turn = Some(message);
                continue;
            }
            if message["method"] == "mcpServer/elicitation/request"
                && message["params"]["serverName"] == "comradex_agents"
                && message["params"]["_meta"]["codex_approval_kind"] == "mcp_tool_call"
            {
                let arguments = &message["params"]["_meta"]["tool_params"];
                if arguments.get("harness").is_some() {
                    assert_eq!(arguments["harness"], harness);
                    assert_eq!(arguments["model"], child_model);
                }
                desktop
                    .send(json!({"id":message["id"],"result":{"action":"accept","content":{}}}))
                    .await;
                continue;
            }
            panic!("Unexpected approval outside the native delegation probe: {message}");
        };
        assert_eq!(
            completed["params"]["turn"]["status"], "completed",
            "{completed}"
        );
        let spawn = completed["params"]["turn"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["type"] == "collabAgentToolCall" && item["tool"] == "spawnAgent")
            .unwrap_or_else(||panic!("Native model did not spawn through the shared tool: {completed}; MCP startup: {:?}",desktop.history.iter().filter(|message|message["method"] == "mcpServer/startupStatus/updated").collect::<Vec<_>>()));
        let child = spawn["receiverThreadIds"][0].as_str().unwrap();
        let child = desktop
            .ok("thread/read", json!({"threadId":child,"includeTurns":true}))
            .await;
        assert_eq!(child["thread"]["parentThreadId"], parent);
        // The child's task is attributed to the turn that delegated it.
        let root = &completed["params"]["turn"]["rootTurnId"];
        assert!(root.is_string(), "{completed}");
        assert_eq!(child["thread"]["turns"][0]["rootTurnId"], *root, "{child}");
        let settings = desktop
            .ok("thread/resume", json!({"threadId":child["thread"]["id"]}))
            .await;
        assert_eq!(settings["approvalsReviewer"], reviewer);
        let report = child["thread"]["turns"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|turn| turn["items"].as_array().unwrap())
            .filter(|item| item["type"] == "agentMessage")
            .filter_map(|item| item["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(report.contains("CROSS_HARNESS_CHILD_OK"), "{report}");
        eprintln!(
            "Verified native {parent_model} -> {harness}/{child_model}: child {child_id}",
            child_id = child["thread"]["id"]
        );
        desktop
            .ok("thread/archive", json!({"threadId":child["thread"]["id"]}))
            .await;
        desktop
            .ok("thread/archive", json!({"threadId":parent}))
            .await;
    }
}

#[tokio::test]
async fn attachment_owners_include_claude_threads() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let owner = desktop
        .thread(json!({"model":"fake-claude","sandbox":"danger-full-access"}))
        .await;
    desktop
        .ok(
            "thread/attachment/add",
            json!({"threadId":owner,"attachmentType":"worktree","identityKey":"/repo/worktree",
                "payload":{"root":"/repo/worktree"}}),
        )
        .await;
    // The desktop's archive cleanup query for a managed worktree.
    let query = json!({"attachmentType":"worktree","identityKey":"/repo/worktree",
        "archived":false,"cursor":null,"limit":100});
    let owners = desktop
        .ok("thread/attachmentOwner/list", query.clone())
        .await;
    assert_eq!(
        owners,
        json!({"data":[{"threadId":owner,"archived":false}],"nextCursor":null})
    );
    let mut other = query;
    other["identityKey"] = json!("/repo/other");
    let none = desktop.ok("thread/attachmentOwner/list", other).await;
    assert_eq!(none["data"], json!([]));
}

#[tokio::test]
async fn desktop_samples_claude_threads_on_their_warm_process() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({"model":"fake-claude","sandbox":"danger-full-access"}))
        .await;
    assert!(
        desktop
            .turn(&parent, "fake-claude", "parent context")
            .await
            .get("error")
            .is_none()
    );
    let turn = desktop.completed(&parent).await["params"]["turn"]["id"].clone();
    let stale = desktop
        .call(
            "thread/sample",
            json!({"threadId":parent,"expectedTurnId":"earlier","prompt":"next?"}),
        )
        .await;
    assert!(
        stale["error"]["message"]
            .as_str()
            .unwrap()
            .contains("stale"),
        "{stale}"
    );
    // The desktop 0.165 composer request, including Codex-only options.
    let request = json!({"threadId":parent,"expectedTurnId":turn,"prompt":"next?",
        "effort":"low","threadSource":"composer_predictions",
        "turnTrigger":"composer_predictions","disableMcp":true,
        "responsesapiClientMetadata":{"prediction_trigger":"live"}});
    let sample = desktop.ok("thread/sample", request.clone()).await;
    assert_eq!(sample["sourceTurnId"], turn);
    assert!(sample["responseId"].is_string());
    let payload: Value = serde_json::from_str(sample["text"].as_str().unwrap()).unwrap();
    assert!(
        payload["suggestion"]
            .as_str()
            .unwrap()
            .contains("prediction 1")
    );

    let mut hanging = request.clone();
    hanging["prompt"] = json!("hang-prediction");
    desktop
        .send(json!({"id":"hanging-sample","method":"thread/sample","params":hanging}))
        .await;
    // Give the side question time to start, so cancel interrupts it.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let cancel = desktop
        .ok(
            "thread/sample/cancel",
            json!({"requestId":"hanging-sample"}),
        )
        .await;
    assert_eq!(cancel, json!({}));
    let cancelled = desktop
        .until(|message| message["id"] == "hanging-sample")
        .await;
    assert!(
        cancelled["error"]["message"]
            .as_str()
            .unwrap()
            .contains("cancelled"),
        "{cancelled}"
    );
    // The parent stays sampleable after a cancelled question.
    let again = desktop.ok("thread/sample", request).await;
    assert!(again["text"].as_str().unwrap().contains("prediction"));
    // A sample creates no thread, so the desktop hears only about the parent.
    for message in &desktop.history {
        if let Some(thread) = message["params"]["threadId"]
            .as_str()
            .or_else(|| message["params"]["thread"]["id"].as_str())
        {
            assert_eq!(thread, parent, "{message}");
        }
    }
}

#[tokio::test]
async fn desktop_prediction_requests_keep_the_claude_provider_and_route_the_temporary_fork() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({"model":"fake-claude","sandbox":"danger-full-access"}))
        .await;
    assert!(
        desktop
            .turn(&parent, "fake-claude", "parent context")
            .await
            .get("error")
            .is_none()
    );
    let completed = desktop.completed(&parent).await;
    let resumed = desktop
        .ok(
            "thread/resume",
            json!({"threadId":parent,"excludeTurns":true}),
        )
        .await;
    assert_eq!(resumed["modelProvider"], "openai");
    assert_eq!(resumed["thread"]["modelProvider"], "anthropic");
    assert_eq!(resumed["claudexPredictionFork"], true);
    // A renderer may reuse the top-level compatibility provider on later resume.
    let echoed = desktop
        .ok(
            "thread/resume",
            json!({"threadId":parent,"modelProvider":resumed["modelProvider"],"excludeTurns":true}),
        )
        .await;
    assert_eq!(echoed["thread"]["modelProvider"], "anthropic");
    // Desktop 0.165 adds the MCP pruning flag and an unload delay.
    let fork = desktop
        .ok(
            "thread/fork",
            json!({
                "threadId":parent,"experimentalPredictionMode":true,"ephemeral":true,
                "excludeTurns":true,"threadSource":"composer_predictions",
                "experimentalDisablePredictionMcp":true,
                "config":{"thread_unload_delay_secs":10}
            }),
        )
        .await;
    let prediction = fork["thread"]["id"].as_str().unwrap();
    // The desktop supplies no model override on this special fork's turn.
    desktop
        .ok(
            "turn/start",
            json!({
                "threadId":prediction,"turnTrigger":"composer_predictions",
                "responsesapiClientMetadata":{
                    "prediction_source_thread_id":parent,
                    "prediction_source_turn_id":completed["params"]["turn"]["id"],
                    "prediction_trigger":"live"
                },
                "clientUserMessageId":uuid::Uuid::new_v4().to_string(),
                "input":[{"type":"text","text":"fork-info","text_elements":[]}],
                "effort":"low","outputSchema":null
            }),
        )
        .await;
    let result = desktop.completed(prediction).await;
    assert_eq!(result["params"]["turn"]["status"], "completed");
    let text = result["params"]["turn"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "agentMessage")
        .unwrap()["text"]
        .as_str()
        .unwrap();
    let payload: Value = serde_json::from_str(text).unwrap();
    assert!(
        payload["suggestion"]
            .as_str()
            .unwrap()
            .contains("prediction 1 prompt 1")
    );
    let retained = desktop
        .ok(
            "thread/read",
            json!({"threadId":parent,"includeTurns":true}),
        )
        .await;
    assert_eq!(retained["thread"]["modelProvider"], "anthropic");
    assert_eq!(retained["thread"]["turns"].as_array().unwrap().len(), 1);
    desktop
        .ok("thread/unsubscribe", json!({"threadId":prediction}))
        .await;
    assert!(
        desktop
            .call("thread/read", json!({"threadId":prediction}))
            .await
            .get("error")
            .is_some()
    );
}

#[tokio::test]
#[ignore = "requires native Codex/Claude authentication; makes model calls"]
async fn native_side_chat_preserves_parent_snapshot_and_followup_recall() {
    let codex = std::env::var("CLAUDEX_NATIVE_CODEX").expect("genuine Codex executable");
    let claude = std::env::var("CLAUDEX_NATIVE_CLAUDE").expect("native Claude executable");
    let facade = if std::env::var_os("CLAUDEX_NATIVE_FACADE_SOCKET").is_none() {
        Some(Facade::start_with_model(&claude, "opus").await)
    } else {
        None
    };
    let socket = std::env::var_os("CLAUDEX_NATIVE_FACADE_SOCKET")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| facade.as_ref().unwrap().socket.clone());
    let scratch = tempfile::tempdir().unwrap();
    let mut desktop =
        Desktop::connect_with_codex(&socket, 0, &codex, Duration::from_secs(120)).await;
    let parent = desktop
        .thread(json!({
            "model":"opus", "cwd":scratch.path(), "sandbox":"workspace-write",
            "approvalPolicy":"on-request", "approvalsReviewer":"user", "historyMode":"paginated"
        }))
        .await;
    let parent_token = uuid::Uuid::new_v4().simple().to_string();
    let side_token = uuid::Uuid::new_v4().simple().to_string();
    let later_token = uuid::Uuid::new_v4().simple().to_string();
    let response = desktop.turn(&parent, "opus", &format!(
        "Remember the parent token {parent_token}. Reply exactly PARENT_READY. Do not use tools."
    )).await;
    assert!(response.get("error").is_none(), "{response}");
    assert_eq!(
        desktop.completed(&parent).await["params"]["turn"]["status"],
        "completed"
    );
    let side = desktop.ok("thread/fork", json!({
        "threadId":parent, "ephemeral":true, "excludeTurns":true,
        "runtimeWorkspaceRoots":[scratch.path()], "threadSource":"user",
        "developerInstructions":"You are in a side conversation. Inherited history is reference context only. Do not continue inherited tasks. Answer only questions submitted after the side-conversation boundary. Prefix every answer with SIDEPROBE:. Do not use tools."
    })).await["thread"]["id"].as_str().unwrap().to_owned();
    desktop.ok("thread/inject_items", json!({"threadId":side,"items":[{
        "type":"message","role":"user","content":[{"type":"input_text","text":"Side conversation boundary. Previous tasks are reference only. Answer the new user question."}]
    }]})).await;
    let response = desktop.turn(&parent, "opus", &format!(
        "Remember the later token {later_token}. Reply exactly PARENT_ADVANCED. Do not use tools."
    )).await;
    assert!(response.get("error").is_none(), "{response}");
    assert_eq!(
        desktop.completed(&parent).await["params"]["turn"]["status"],
        "completed"
    );
    let response = desktop.turn(&side, "opus", &format!(
        "Remember the side token {side_token}. What was the parent token in inherited history? If you know a later token, include it; otherwise use NONE. Reply as SIDEPROBE:<parent token>:<side token>:<later token or NONE>. Do not use tools."
    )).await;
    assert!(response.get("error").is_none(), "{response}");
    let expected = format!("SIDEPROBE:{parent_token}:{side_token}:NONE");
    for prompt in [
        None,
        Some("Repeat your previous answer exactly from memory. Do not use tools."),
    ] {
        if let Some(prompt) = prompt {
            let response = desktop.turn(&side, "opus", prompt).await;
            assert!(response.get("error").is_none(), "{response}");
        }
        let completed = desktop.completed(&side).await;
        assert_eq!(
            completed["params"]["turn"]["status"], "completed",
            "{completed}"
        );
        let text = completed["params"]["turn"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["type"] == "agentMessage")
            .filter_map(|item| item["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(text.trim(), expected);
    }
    desktop
        .ok("thread/unsubscribe", json!({"threadId":side}))
        .await;
    desktop
        .ok("thread/archive", json!({"threadId":parent}))
        .await;
    eprintln!(
        "Verified native side chat: instruction override, boundary injection, parent snapshot and second-turn recall"
    );
}

#[tokio::test]
async fn delegated_interruption_and_scope_boundaries_are_enforced() {
    for (parent_model, harness, child_model) in [
        ("gpt-fake", "claude", "opus"),
        ("opus", "codex", "gpt-fake"),
    ] {
        let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
        let mut desktop = Desktop::connect(&facade.socket, 0).await;
        let parent = desktop
            .thread(json!({"model":parent_model,"approvalPolicy":"never"}))
            .await;
        desktop.turn(&parent,parent_model,&script(json!([
            {"tool":"spawn_agent","arguments":{"harness":harness,"model":child_model,"message":"hang"}}
        ]))).await;
        let completed = desktop.completed(&parent).await;
        let child = result(&reports(&completed)[0])["agent_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let unrelated = desktop.thread(json!({"model":parent_model})).await;
        desktop
            .turn(
                &unrelated,
                parent_model,
                &script(json!([
                    {"tool":"interrupt_agent","arguments":{"agent_id":child}}
                ])),
            )
            .await;
        let rejected = desktop.completed(&unrelated).await;
        let denied = reports(&rejected);
        assert_eq!(denied[0]["isError"], true);
        assert!(
            denied[0]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("outside the caller's task tree")
        );
        desktop
            .turn(
                &parent,
                parent_model,
                &script(json!([
                    {"tool":"interrupt_agent","arguments":{"agent_id":child}}
                ])),
            )
            .await;
        let stopped = desktop.completed(&parent).await;
        assert_eq!(result(&reports(&stopped)[0])["agent_id"], child);
        assert_eq!(
            desktop.collect(&parent, parent_model, &child).await["status"],
            "interrupted"
        );
    }
}

#[tokio::test]
async fn delegated_children_survive_router_reload_and_paginate_without_duplicates() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({"model":"gpt-fake","approvalPolicy":"never"}))
        .await;
    let mut expected = HashSet::new();
    for index in 0..3 {
        let replies = desktop.delegate(&parent, "gpt-fake", json!([
            {"tool":"spawn_agent","arguments":{"harness":"claude","model":"opus","message":"task","name":format!("Worker {index}")}}
        ])).await;
        let child = result(&replies[0])["agent_id"].as_str().unwrap().to_owned();
        desktop.completion_wakes(&parent, &[&child]).await;
        expected.insert(child);
    }
    drop(desktop);
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let mut seen = HashSet::new();
    let mut cursor = Value::Null;
    for _ in 0..5 {
        let page = desktop
            .ok(
                "thread/list",
                json!({"parentThreadId":parent,"limit":1,"cursor":cursor}),
            )
            .await;
        assert_eq!(page["data"].as_array().unwrap().len(), 1);
        for id in ids(&page) {
            assert!(seen.insert(id), "duplicate child on a later page");
        }
        cursor = page["nextCursor"].clone();
        if cursor.is_null() {
            break;
        }
    }
    assert_eq!(seen, expected);
    let filtered = desktop
        .ok(
            "thread/list",
            json!({"parentThreadId":parent,"sourceKinds":["appServer"]}),
        )
        .await;
    assert!(filtered["data"].as_array().unwrap().is_empty());
    for child in expected {
        let read = desktop
            .ok("thread/read", json!({"threadId":child,"includeTurns":true}))
            .await;
        assert_eq!(read["thread"]["parentThreadId"], parent);
    }
}

#[tokio::test]
async fn router_disconnect_and_crash_recovery_stop_native_claude_children() {
    for graceful in [true, false] {
        let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
        let mut desktop = Desktop::connect(&facade.socket, 0).await;
        let parent = desktop
            .thread(json!({"model":"gpt-fake","approvalPolicy":"never"}))
            .await;
        desktop.turn(&parent,"gpt-fake",&script(json!([
            {"tool":"spawn_agent","arguments":{"harness":"claude","model":"opus","message":"hang"}}
        ]))).await;
        let completed = desktop.completed(&parent).await;
        let child = result(&reports(&completed)[0])["agent_id"]
            .as_str()
            .unwrap()
            .to_owned();
        if graceful {
            let Desktop {
                mut _child, input, ..
            } = desktop;
            drop(input);
            tokio::time::timeout(DEADLINE, _child.wait())
                .await
                .unwrap()
                .unwrap();
        } else {
            desktop.crash_router().await;
            drop(desktop);
        }
        let mut desktop = Desktop::connect(&facade.socket, 0).await;
        if !graceful {
            desktop.completed(&child).await;
        }
        let read = desktop
            .ok("thread/read", json!({"threadId":child,"includeTurns":true}))
            .await;
        assert_eq!(
            read["thread"]["turns"].as_array().unwrap().last().unwrap()["status"],
            "interrupted"
        );
        assert_eq!(read["thread"]["parentThreadId"], parent);
    }
}

#[tokio::test]
async fn nested_delegation_keeps_one_tree_across_both_harnesses() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({"model":"gpt-fake","approvalPolicy":"never"}))
        .await;
    let nested = script(json!([
        {"tool":"spawn_agent","arguments":{"harness":"codex","model":"gpt-fake","message":"nested task"}}
    ]));
    let reports = desktop.delegate(&parent, "gpt-fake", json!([
        {"tool":"spawn_agent","arguments":{"harness":"claude","model":"opus","message":nested}}
    ])).await;
    let outer = result(&reports[0])["agent_id"].clone();
    // A nested completion can wake the same parent again before list_agents
    // replies. Keep a real wake buffered to exercise that ordering every time.
    let wake = desktop.completed(&parent).await;
    desktop.history.push(wake);
    let listed = desktop
        .delegate(
            &parent,
            "gpt-fake",
            json!([{"tool":"list_agents","arguments":{}}]),
        )
        .await;
    desktop
        .completion_wakes(&parent, &[outer.as_str().unwrap()])
        .await;
    assert_eq!(result(&listed[0])["agents"].as_array().unwrap().len(), 2);
    let all = desktop
        .ok("thread/list", json!({"ancestorThreadId":parent}))
        .await;
    assert_eq!(all["data"].as_array().unwrap().len(), 2);
    assert!(
        all["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|child| child["parentThreadId"] == outer)
    );
    let direct = desktop
        .ok("thread/list", json!({"parentThreadId":parent}))
        .await;
    assert_eq!(direct["data"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn ssh_proxy_lists_both_backends_and_runs_claude_over_websocket() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    check_ssh_proxy(&facade.socket, "desktop").await;
}

async fn check_ssh_proxy(facade: &Path, entrypoint: &str) {
    use tokio_tungstenite::tungstenite::Message;
    let mut command = Command::new(env!("CARGO_BIN_EXE_comradex"));
    command.arg(entrypoint);
    for name in DEPLOYMENT_ENV {
        command.env_remove(name);
    }
    let mut child = command
        .arg("--sock")
        .arg(facade)
        .args([
            "route",
            "--codex",
            env!("CARGO_BIN_EXE_fake-codex"),
            "--",
            "app-server",
            "proxy",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let stream = tokio::io::join(child.stdout.take().unwrap(), child.stdin.take().unwrap());
    let (mut socket, _) = tokio::time::timeout(
        DEADLINE,
        tokio_tungstenite::client_async("ws://codex-app-server/rpc", stream),
    )
    .await
    .unwrap()
    .expect("desktop SSH WebSocket handshake");
    async fn rpc<S>(
        socket: &mut tokio_tungstenite::WebSocketStream<S>,
        id: u64,
        method: &str,
        params: Value,
    ) -> Value
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        socket
            .send(Message::Text(
                json!({"id":id,"method":method,"params":params})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        loop {
            let message = tokio::time::timeout(DEADLINE, socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Message::Text(text) = message else {
                continue;
            };
            let value: Value = serde_json::from_str(&text).unwrap();
            if value["id"] == id {
                assert!(value.get("error").is_none(), "{value}");
                return value["result"].clone();
            }
        }
    }
    rpc(&mut socket, 1, "initialize", json!({"clientInfo":{"name":"codex_desktop","version":"1"},"capabilities":{"experimentalApi":true}})).await;
    socket
        .send(Message::Text(
            json!({"method":"initialized"}).to_string().into(),
        ))
        .await
        .unwrap();
    let models = rpc(
        &mut socket,
        2,
        "model/list",
        json!({"includeHidden":true,"limit":100}),
    )
    .await;
    let models = models["data"].as_array().unwrap();
    assert!(models.iter().any(|model| model["id"] == "gpt-fake"));
    assert!(models.iter().any(|model| model["id"] == "opus"));
    let thread = rpc(
        &mut socket,
        3,
        "thread/start",
        json!({"model":"opus","sandbox":"workspace-write","approvalPolicy":"on-request"}),
    )
    .await;
    let id = &thread["thread"]["id"];
    rpc(&mut socket, 4, "turn/start", json!({"threadId":id,"input":[{"type":"text","text":"hello through SSH","text_elements":[]}]})).await;
    loop {
        let message = tokio::time::timeout(DEADLINE, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Message::Text(text) = message else {
            continue;
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        if value["method"] == "turn/completed" {
            assert_eq!(value["params"]["turn"]["status"], "completed", "{value}");
            break;
        }
    }
    socket.close(None).await.unwrap();
}

#[tokio::test]
async fn resuming_claude_upgrades_the_saved_delegation_efforts() {
    let claude = env!("CARGO_BIN_EXE_fake-claude");
    let mut facade = Facade::start(claude).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let started = desktop
        .ok(
            "thread/start",
            json!({"model":"opus","sandbox":"danger-full-access"}),
        )
        .await;
    let thread = &started["thread"]["id"];
    let path = started["thread"]["path"].as_str().unwrap();
    drop(desktop);
    facade._child.kill().await.unwrap();
    let read = || serde_json::from_slice::<Value>(&std::fs::read(path).unwrap()).unwrap();
    let mut saved = read();
    let tools = saved["settings"]["dynamic_tools"].as_array_mut().unwrap();
    let spawn = tools
        .iter_mut()
        .find(|tool| tool["name"] == "spawn_agent")
        .unwrap();
    spawn["input_schema"]["properties"]["effort"] =
        json!({"type":"string","enum":["low","medium","high","xhigh","max","ultra"]});
    std::fs::write(path, serde_json::to_vec(&saved).unwrap()).unwrap();
    facade._child = Facade::launch(&facade._state, &facade.socket, claude).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop
        .ok("thread/resume", json!({"threadId":thread}))
        .await;
    // This read follows the router's asynchronous delegation attachment.
    desktop.ok("thread/read", json!({"threadId":thread})).await;
    let saved = read();
    let tools = saved["settings"]["dynamic_tools"].as_array().unwrap();
    let spawn = tools
        .iter()
        .find(|tool| tool["name"] == "spawn_agent")
        .unwrap();
    assert!(
        spawn["input_schema"]["properties"]["effort"]["enum"]
            .as_array()
            .unwrap()
            .contains(&json!("persistent"))
    );
}

#[tokio::test]
async fn resuming_thread_migrates_legacy_claudex_agents_namespace_to_comradex_agents() {
    let claude = env!("CARGO_BIN_EXE_fake-claude");
    let mut facade = Facade::start(claude).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let started = desktop
        .ok(
            "thread/start",
            json!({"model":"opus","sandbox":"danger-full-access"}),
        )
        .await;
    let thread = &started["thread"]["id"];
    let path = started["thread"]["path"].as_str().unwrap();
    drop(desktop);
    facade._child.kill().await.unwrap();
    let read = || serde_json::from_slice::<Value>(&std::fs::read(path).unwrap()).unwrap();
    let mut saved = read();
    let legacy_spec = claude_codex_server::delegation::previous_dynamic_specs()
        .into_iter()
        .find(|spec| {
            spec["name"] == claude_codex_server::delegation::LEGACY_NAMESPACE
                && spec["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|tool| tool["name"] == "read_agent")
                && spec["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|tool| tool["name"] == "wait_agent")
        })
        .unwrap();
    let legacy = claude_codex_server::dynamic_tools::parse(&json!([legacy_spec])).unwrap();
    saved["settings"]["dynamic_tools"] = json!(legacy);
    std::fs::write(path, serde_json::to_vec(&saved).unwrap()).unwrap();
    facade._child = Facade::launch(&facade._state, &facade.socket, claude).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop
        .ok("thread/resume", json!({"threadId":thread}))
        .await;
    desktop.ok("thread/read", json!({"threadId":thread})).await;
    let saved = read();
    let tools = saved["settings"]["dynamic_tools"].as_array().unwrap();
    assert!(tools.iter().all(|tool| {
        tool["namespace"] == claude_codex_server::delegation::NAMESPACE
            && tool["name"] != "wait_agent"
            && tool["input_schema"]["properties"]
                .get("notify_parent")
                .is_none()
            && tool["mcp_name"]
                .as_str()
                .unwrap()
                .starts_with("comradex_agents__")
    }));
}

#[tokio::test]
async fn codex_delegation_checks_and_forwards_persistent_effort() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let models = desktop.ok("model/list", json!({})).await;
    assert_eq!(
        models["data"][0]["supportedReasoningEfforts"][0]["reasoningEffort"],
        "persistent"
    );
    let parent = desktop
        .thread(json!({"model":"opus","cwd":facade._state.path(),
        "sandbox":"workspace-write","approvalPolicy":"never"}))
        .await;
    let actions = script(json!([
        {"tool":"spawn_agent","arguments":{"harness":"codex","model":"gpt-fake-mini","effort":"persistent","message":"unsupported"}},
        {"tool":"spawn_agent","arguments":{"harness":"codex","model":"gpt-fake","effort":"persistent","message":"long task"}}
    ]));
    desktop.turn(&parent, "opus", &actions).await;
    let results = reports(&desktop.completed(&parent).await);
    assert_eq!(results[0]["isError"], true, "{results:?}");
    assert!(
        results[0]
            .to_string()
            .contains("does not advertise persistent")
    );
    let child = result(&results[1])["agent_id"].as_str().unwrap().to_owned();
    assert_eq!(
        desktop.collect(&parent, "opus", &child).await["report"],
        "Codex: long task"
    );
    let state = desktop.ok("fake/state", json!({})).await;
    assert_eq!(
        state["threadConfigs"][child]["model_reasoning_effort"],
        "persistent"
    );
}

#[tokio::test]
async fn native_ultrafast_capability_and_turn_override_survive_routing() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;

    let merged = desktop.ok("model/list", json!({})).await;
    assert_eq!(merged["data"][0]["serviceTiers"][0]["id"], "ultrafast");
    assert!(
        merged["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == "opus")
    );

    let native = desktop
        .ok("model/list", json!({"modelProvider":"openai"}))
        .await;
    assert_eq!(
        native["data"],
        json!(merged["data"].as_array().unwrap()[..2])
    );

    let thread = desktop.thread(json!({"model":"gpt-fake"})).await;
    desktop
        .ok(
            "turn/start",
            json!({
                "threadId":thread,"serviceTierForTurn":"ultrafast",
                "input":[{"type":"text","text":"report service tier","text_elements":[]}]
            }),
        )
        .await;
    let completed = desktop.completed(&thread).await;
    assert_eq!(completed["params"]["turn"]["items"][0]["text"], "ultrafast");
}

#[tokio::test]
async fn provider_scoped_model_lists_reach_the_backend_that_owns_the_provider() {
    let mut facade = Facade::start_with_local_acp().await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    // The facade connections are up once the combined catalog lists both.
    desktop.ok("model/list", json!({})).await;
    let names = |page: &Value| -> Vec<String> {
        page["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|model| model["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let query = |provider: &str| json!({"modelProvider":provider,"includeHidden":true,"limit":100});

    // The desktop scopes an existing chat's picker to its thread's provider.
    let claude = desktop.ok("model/list", query("anthropic")).await;
    let claude_names = names(&claude);
    for model in ["opus", "sonnet"] {
        assert!(claude_names.contains(&model.to_owned()), "{claude_names:?}");
    }
    for other in ["default", "gpt-fake", "fake-a", "fake-b"] {
        assert!(
            !claude_names.contains(&other.to_owned()),
            "{claude_names:?}"
        );
    }
    let default = claude["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|model| model["isDefault"] == true)
        .unwrap();
    assert_eq!(default["id"], "opus");

    // Only configured ACP models are selectable, with the primary model as default.
    let acp = desktop.ok("model/list", query("fake-provider")).await;
    let mut acp_names = names(&acp);
    acp_names.sort();
    assert_eq!(acp_names, ["fake-a", "fake-b"]);
    for model in acp["data"].as_array().unwrap() {
        assert_eq!(model["isDefault"], model["id"] == "fake-b", "{model}");
    }

    for provider in ["anthropic", "fake-provider"] {
        let failure = desktop
            .call("model/list", json!({"modelProvider":provider,"limit":0}))
            .await;
        assert_eq!(failure["error"]["code"], -32602, "{failure}");
        assert!(failure.get("result").is_none(), "{failure}");
    }

    // Every other provider belongs to Codex.
    let native = names(&desktop.ok("model/list", query("openai")).await);
    assert_eq!(native, ["gpt-fake", "gpt-fake-mini"]);

    // Let the service stop its ACP worker.
    let pid = facade._child.id().unwrap();
    // SAFETY: the live child PID belongs to this unreaped process.
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGTERM) }, 0);
    tokio::time::timeout(DEADLINE, facade._child.wait())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn one_picker_and_one_sidebar_span_codex_and_claude() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;

    let models = desktop.ok("model/list", json!({})).await;
    let names: Vec<&str> = models["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(&names[..2], ["gpt-fake", "gpt-fake-mini"]);
    for claude in ["fake-claude", "opus", "sonnet"] {
        assert!(names.contains(&claude), "{names:?}");
    }
    let defaults: Vec<_> = models["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["isDefault"] == true)
        .collect();
    assert_eq!(defaults.len(), 1);
    assert_eq!(defaults[0]["id"], "gpt-fake");

    let desktop_mcp = json!({
        "mcp_servers.artifact_session":{"command":"/desktop/node_repl", "enabled":true},
        "mcp_servers.cua_repl":{"command":"/desktop/node", "enabled":true}
    });
    let codex = desktop
        .thread(json!({"model": "gpt-fake", "config":desktop_mcp}))
        .await;
    let reply = desktop.turn(&codex, "gpt-fake", "hello codex").await;
    assert!(reply.get("error").is_none(), "{reply}");
    desktop.completed(&codex).await;
    let state = desktop.ok("fake/state", json!({})).await;
    for (key, value) in desktop_mcp.as_object().unwrap() {
        assert_eq!(state["threadConfigs"][&codex][key], *value);
    }

    let claude = desktop
        .thread(json!({"model": "opus", "config": {
            "mcp_servers.node_repl":{"command":"node", "args":["desktop-repl.js"]},
            "mcp_servers.artifact_session":{"command":"/desktop/node_repl", "env":{"NODE_REPL_TRUSTED_SERVICES":"{\"artifact_session\":\"@oai/artifact-tool/artifact-session/service\"}"}},
            "mcp_servers.cua_repl":{"command":"/desktop/node", "args":["/desktop/@oai/cua-repl/bin/cua-repl.mjs"], "enabled":true},
            "memories.dual_write":true, "memories.version":"v2"
        }}))
        .await;
    assert_ne!(claude, codex);
    let reply = desktop.turn(&claude, "opus", "hello claude").await;
    assert!(reply.get("error").is_none(), "{reply}");
    desktop.completed(&claude).await;
    let read = desktop.ok("thread/read", json!({"threadId": claude})).await;
    assert_eq!(read["thread"]["modelProvider"], "anthropic");

    // Each backend keeps its own threads; switching families needs a new chat.
    let wrong = desktop.turn(&claude, "gpt-fake", "again").await;
    assert!(
        wrong["error"]["message"]
            .as_str()
            .unwrap()
            .contains("runs on Claude")
    );
    let wrong = desktop.turn(&codex, "opus", "again").await;
    assert!(
        wrong["error"]["message"]
            .as_str()
            .unwrap()
            .contains("runs on Codex")
    );

    let listed = desktop
        .ok("thread/list", json!({"limit": 50, "sortKey": "created_at"}))
        .await;
    let listed = ids(&listed);
    assert!(
        listed.contains(&codex) && listed.contains(&claude),
        "{listed:?}"
    );
    // Codex threads created later sort ahead of the Claude thread.
    assert!(listed.iter().position(|id| *id == codex) < listed.iter().position(|id| *id == claude));
    let loaded = desktop.ok("thread/loaded/list", json!({})).await;
    let loaded: Vec<&str> = loaded["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(loaded.contains(&codex.as_str()) && loaded.contains(&claude.as_str()));
}

#[tokio::test]
async fn selected_local_acp_models_join_the_picker_and_adopt_only_their_own_chats() {
    let mut facade = Facade::start_with_local_acp().await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let catalog = desktop.ok("model/list", json!({})).await;
    let models = catalog["data"].as_array().unwrap();
    for model in ["gpt-fake", "opus", "fake-a", "fake-b"] {
        assert_eq!(
            models.iter().filter(|entry| entry["id"] == model).count(),
            1
        );
    }
    assert!(models.iter().all(|entry| entry["id"] != "fake-c"));
    assert!(
        models
            .iter()
            .any(|entry| entry["id"] == "fake-b" && entry["displayName"] == "Fake B")
    );
    let defaults: Vec<_> = models
        .iter()
        .filter(|entry| entry["isDefault"] == true)
        .collect();
    assert_eq!(defaults.len(), 1);
    assert_eq!(defaults[0]["id"], "gpt-fake");

    let claude = desktop.named_thread(json!({"model":"opus"})).await;
    let denied = desktop
        .call(
            "thread/start",
            json!({"model":"fake-b","permissions":":workspace"}),
        )
        .await;
    assert_eq!(
        denied["error"]["message"],
        "Local ACP chats require Full access"
    );
    let prewarmed = desktop
        .thread(json!({"sandbox":"workspace-write","approvalPolicy":"on-request"}))
        .await;
    // A permission selection can be acknowledged by Codex before the model
    // changes. The adoption must respect that selection over stale prewarm data.
    desktop
        .ok(
            "thread/settings/update",
            json!({
                "threadId":prewarmed, "permissions":":danger-full-access"
            }),
        )
        .await;
    desktop
        .ok(
            "thread/settings/update",
            json!({
                "threadId":prewarmed, "model":"fake-b"
            }),
        )
        .await;
    let turn = desktop.turn(&prewarmed, "fake-b", "history").await;
    assert!(turn.get("error").is_none(), "{turn}");
    let reply = desktop
        .until(|frame| {
            frame["method"] == "item/completed"
                && frame["params"]["threadId"] == prewarmed
                && frame["params"]["item"]["type"] == "agentMessage"
        })
        .await;
    assert!(
        reply["params"]["item"]["text"]
            .as_str()
            .unwrap()
            .contains("model=fake-b"),
        "{reply}"
    );
    let completed = desktop.completed(&prewarmed).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    let native = desktop.ok("fake/state", json!({})).await;
    assert_eq!(native["unsubscribed"], json!([prewarmed]));
    assert!(
        !native["requests"]
            .as_array()
            .unwrap()
            .contains(&json!("turn/start"))
    );

    let wrong = desktop.turn(&prewarmed, "opus", "stay on ACP").await;
    assert!(
        wrong["error"]["message"]
            .as_str()
            .unwrap()
            .contains("start a new chat")
    );
    let wrong = desktop.turn(&claude, "fake-b", "stay on Claude").await;
    assert!(
        wrong["error"]["message"]
            .as_str()
            .unwrap()
            .contains("runs on Claude")
    );

    // A second picked model can use the same ACP provider in the same chat.
    let turn = desktop.turn(&prewarmed, "fake-a", "history").await;
    assert!(turn.get("error").is_none(), "{turn}");
    let completed = desktop.completed(&prewarmed).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    let reply = desktop
        .until(|frame| {
            frame["method"] == "item/completed"
                && frame["params"]["threadId"] == prewarmed
                && frame["params"]["turnId"] == turn["result"]["turn"]["id"]
                && frame["params"]["item"]["type"] == "agentMessage"
        })
        .await;
    assert!(
        reply["params"]["item"]["text"]
            .as_str()
            .unwrap()
            .contains("model=fake-a"),
        "{reply}"
    );

    // A new desktop connection has no memory of the adoption. Resolve the
    // persisted thread's owner before consulting any merged thread list.
    let mut reopened = Desktop::connect(&facade.socket, 0).await;
    let thread = reopened
        .ok("thread/read", json!({"threadId":prewarmed}))
        .await;
    assert_eq!(thread["thread"]["modelProvider"], "fake-provider");
    assert_eq!(thread["thread"]["model"], "fake-a");
    let threads = reopened.ok("thread/list", json!({})).await;
    let threads = ids(&threads);
    assert_eq!(threads.iter().filter(|id| **id == prewarmed).count(), 1);
    assert!(threads.contains(&claude));

    // Stop the parent as launchd would, so the supervised worker also exits.
    let pid = facade._child.id().unwrap();
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGTERM) }, 0);
    assert!(
        tokio::time::timeout(DEADLINE, facade._child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    let socket = claude_codex_server::local_acp::LocalAcp::socket(facade._state.path());
    assert!(tokio::net::UnixStream::connect(socket).await.is_err());
}

#[tokio::test]
async fn wildcard_local_acp_pattern_admits_matching_models_and_routes_turns() {
    let facade = Facade::start_with_acp(|root| claude_codex_server::local_acp::LocalAcp {
        executable: env!("CARGO_BIN_EXE_fake-acp").into(),
        args: vec![
            format!("--store={}", root.join("native-acp").display()),
            "--extra-model".into(),
            "--claude-model".into(),
        ],
        provider_id: "fake-provider".into(),
        provider_name: "Fake Provider".into(),
        model: "fake-b".into(),
        include_models: vec!["fake-?".into()],
        initialize_timeout_seconds: 3,
        paused: false,
    })
    .await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let catalog = desktop.ok("model/list", json!({})).await;
    let models = catalog["data"].as_array().unwrap();
    for model in [
        "gpt-fake",
        "opus",
        "fake-claude",
        "fake-a",
        "fake-b",
        "fake-c",
    ] {
        assert_eq!(
            models.iter().filter(|entry| entry["id"] == model).count(),
            1,
            "expected {model} once in {models:?}"
        );
    }
    assert!(
        models.iter().all(|entry| entry["id"] != "claude-opus-5-5"),
        "ACP Claude model should not match fake-? wildcard: {models:?}"
    );

    let thread = desktop
        .thread(json!({"model": "fake-c", "sandbox": "danger-full-access"}))
        .await;
    let turn = desktop.turn(&thread, "fake-c", "history").await;
    assert!(turn.get("error").is_none(), "{turn}");
    let reply = desktop
        .until(|frame| {
            frame["method"] == "item/completed"
                && frame["params"]["threadId"] == thread
                && frame["params"]["item"]["type"] == "agentMessage"
        })
        .await;
    assert!(
        reply["params"]["item"]["text"]
            .as_str()
            .unwrap()
            .contains("model=fake-c"),
        "{reply}"
    );
    let completed = desktop.completed(&thread).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    let read = desktop.ok("thread/read", json!({"threadId": thread})).await;
    assert_eq!(read["thread"]["modelProvider"], "fake-provider");
    assert_eq!(read["thread"]["model"], "fake-c");
}

#[tokio::test]
async fn a_prewarmed_codex_thread_moves_to_claude_on_its_first_claude_turn() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    // The desktop prewarms without a model, then submits with the picked one.
    let thread = desktop
        .thread(
            json!({"cwd": "/tmp", "sandbox": "danger-full-access", "config": {
                "mcp_servers.node_repl":{"command":"node", "args":["desktop-repl.js"]},
                "mcp_servers.artifact_session":{"command":"", "enabled":false},
                "mcp_servers.cua_repl":{"command":"/desktop/electron", "enabled":false},
                "memories.dual_write":true, "memories.version":"v2"
            }}),
        )
        .await;
    let reply = desktop.turn(&thread, "sonnet", "first message").await;
    assert!(reply.get("error").is_none(), "{reply}");
    let completed = desktop.completed(&thread).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    let read = desktop.ok("thread/read", json!({"threadId": thread})).await;
    assert_eq!(read["thread"]["id"], thread.as_str());
    assert_eq!(read["thread"]["modelProvider"], "anthropic");
    assert_eq!(read["thread"]["model"], "sonnet");
    let state = desktop.ok("fake/state", json!({})).await;
    assert_eq!(state["unsubscribed"], json!([thread]));
    assert!(
        !state["requests"]
            .as_array()
            .unwrap()
            .contains(&json!("turn/start")),
        "the Claude turn must not reach Codex: {state}"
    );
    // A second router learns ownership from the facade itself.
    let mut fresh = Desktop::connect(&facade.socket, 0).await;
    let read = fresh.ok("thread/read", json!({"threadId": thread})).await;
    assert_eq!(read["thread"]["modelProvider"], "anthropic");
    fresh
        .ok(
            "thread/resume",
            json!({"threadId": thread, "model": "sonnet"}),
        )
        .await;
    let followup = fresh.turn(&thread, "sonnet", "second").await;
    assert!(followup.get("error").is_none(), "{followup}");
    fresh.completed(&thread).await;
}

#[tokio::test]
async fn merged_pages_keep_every_thread_exactly_once_in_order() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 7).await;
    let mut claude = HashSet::new();
    for n in 0..3 {
        let thread = desktop.thread(json!({"model": "haiku"})).await;
        desktop.turn(&thread, "haiku", &format!("c{n}")).await;
        desktop.completed(&thread).await;
        claude.insert(thread);
    }
    let codex_new = desktop.thread(json!({})).await;
    desktop.turn(&codex_new, "gpt-fake", "x").await;
    desktop.completed(&codex_new).await;

    let mut cursor = Value::Null;
    let mut seen = vec![];
    let mut created = vec![];
    loop {
        let page = desktop
            .ok(
                "thread/list",
                json!({"limit": 3, "cursor": cursor, "sortKey": "created_at"}),
            )
            .await;
        for thread in page["data"].as_array().unwrap() {
            created.push(thread["createdAt"].as_i64().unwrap());
        }
        seen.extend(ids(&page));
        assert_eq!(page["backwardsCursor"], Value::Null);
        cursor = page["nextCursor"].clone();
        if cursor.is_null() {
            break;
        }
    }
    let unique: HashSet<_> = seen.iter().cloned().collect();
    assert_eq!(unique.len(), seen.len(), "duplicated: {seen:?}");
    assert_eq!(seen.len(), 7 + 1 + 3, "{seen:?}");
    assert!(claude.is_subset(&unique));
    assert!(created.windows(2).all(|w| w[0] >= w[1]), "{created:?}");
}

#[tokio::test]
async fn streaming_search_merges_all_backends_and_pages_both_directions() {
    let facade = Facade::start_with_local_acp().await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let mut expected = Vec::new();
    for model in ["gpt-fake", "opus", "fake-a"] {
        let id = desktop
            .thread(json!({"model":model, "cwd":"/tmp", "sandbox":"danger-full-access"}))
            .await;
        desktop
            .ok(
                "thread/name/set",
                json!({"threadId":id,"name":format!("mixed history {model}")}),
            )
            .await;
        expected.push(id);
    }

    desktop
        .send(json!({"id":"stream-first","method":"thread/search/stream",
        "params":{"searchTerm":"mixed history","limit":1}}))
        .await;
    let partial = desktop
        .until(|v| v["method"] == "thread/search/partial")
        .await;
    assert_eq!(partial["params"]["requestId"], "stream-first");
    assert!(expected.contains(&ids(&partial["params"])[0]));
    let first = desktop.until(|v| v["id"] == "stream-first").await;
    assert!(first["error"].is_null(), "{first}");
    let first = &first["result"];
    let second = desktop
        .ok(
            "thread/search/stream",
            json!({
                "searchTerm":"mixed history","limit":1,"cursor":first["nextCursor"]
            }),
        )
        .await;
    let third = desktop
        .ok(
            "thread/search/stream",
            json!({
                "searchTerm":"mixed history","limit":1,"cursor":second["nextCursor"]
            }),
        )
        .await;
    for page in [first, &second, &third] {
        assert_eq!(ids(page).len(), 1, "{page}");
        assert!(
            page["data"][0]["snippet"]
                .as_str()
                .unwrap()
                .starts_with("mixed history")
        );
    }
    assert!(third["nextCursor"].is_null());
    let mut actual: Vec<_> = [first, &second, &third].into_iter().flat_map(ids).collect();
    assert_eq!(actual[0], expected[0]); // fake Codex's fixture time is newer
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);

    let backwards = desktop
        .ok(
            "thread/search/stream",
            json!({
                "searchTerm":"mixed history","limit":2,"sortDirection":"asc",
                "cursor":second["backwardsCursor"]
            }),
        )
        .await;
    assert_eq!(
        ids(&backwards),
        [ids(&second)[0].clone(), ids(first)[0].clone()]
    );
    let invalid = desktop
        .call(
            "thread/search/stream",
            json!({
                "searchTerm":"another query","cursor":second["nextCursor"]
            }),
        )
        .await;
    assert_eq!(invalid["error"]["code"], -32602);
}

#[tokio::test]
async fn both_search_methods_find_message_text_in_claude_and_acp_history() {
    let facade = Facade::start_with_local_acp().await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let mut expected = HashSet::new();
    for model in ["opus", "fake-a"] {
        let id = desktop
            .thread(json!({
                "model":model,"cwd":"/tmp","sandbox":"danger-full-access"
            }))
            .await;
        for text in ["initial message", "the interior phrase is searchable"] {
            let reply = desktop.turn(&id, model, text).await;
            assert!(reply["error"].is_null(), "{reply}");
            let done = desktop.completed(&id).await;
            assert_eq!(done["params"]["turn"]["status"], "completed");
        }
        expected.insert(id);
    }
    let native = desktop.thread(json!({"model":"gpt-fake"})).await;
    desktop
        .ok(
            "thread/name/set",
            json!({"threadId":native,"name":"native INTERIOR PHRASE"}),
        )
        .await;
    expected.insert(native.clone());

    for method in ["thread/search", "thread/search/stream"] {
        let mut cursor = Value::Null;
        let mut seen = HashSet::new();
        let mut first = None;
        for index in 0..expected.len() {
            let page = desktop
                .ok(
                    method,
                    json!({"searchTerm":"INTERIOR PHRASE","limit":1,"cursor":cursor}),
                )
                .await;
            let rows = page["data"].as_array().unwrap();
            assert_eq!(rows.len(), 1, "{page}");
            let row = &rows[0];
            let id = row["thread"]["id"].as_str().unwrap();
            assert!(seen.insert(id.to_owned()), "{page}");
            if id == native {
                assert_eq!(row["snippet"], "native INTERIOR PHRASE");
            } else {
                assert_eq!(row["snippet"], "the interior phrase is searchable");
                assert_eq!(row["thread"]["preview"], "initial message");
            }
            assert!(page["backwardsCursor"].is_string(), "{page}");
            if index == 0 {
                first = Some(id.to_owned());
            } else if index == 1 {
                let backwards = desktop
                    .ok(
                        method,
                        json!({"searchTerm":"INTERIOR PHRASE","limit":2,"sortDirection":"asc",
                            "cursor":page["backwardsCursor"]}),
                    )
                    .await;
                assert_eq!(ids(&backwards), [id, first.as_deref().unwrap()]);
            }
            cursor = page["nextCursor"].clone();
            assert_eq!(cursor.is_null(), index == expected.len() - 1, "{page}");
        }
        assert_eq!(seen, expected);
        if method == "thread/search" {
            let requests = desktop.ok("fake/state", json!({})).await;
            let methods = requests["requests"].as_array().unwrap();
            assert!(methods.contains(&json!("thread/search")));
            assert!(!methods.contains(&json!("thread/search/stream")));
            assert!(
                desktop
                    .history
                    .iter()
                    .all(|frame| frame["method"] != "thread/search/partial"),
                "{:?}",
                desktop.history
            );
        }
    }
}

#[tokio::test]
async fn streaming_search_advances_past_native_backend_pages() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 221).await;
    let claude = desktop.thread(json!({"model":"haiku"})).await;
    desktop
        .ok(
            "thread/name/set",
            json!({"threadId":claude,"name":"codex-seed Claude"}),
        )
        .await;
    let mut cursor = Value::Null;
    let mut actual = Vec::new();
    for expected_size in [100, 100, 22] {
        let page = desktop
            .ok(
                "thread/search/stream",
                json!({"searchTerm":"codex-seed","limit":100,"cursor":cursor}),
            )
            .await;
        let rows = ids(&page);
        assert_eq!(rows.len(), expected_size);
        actual.extend(rows);
        cursor = page["nextCursor"].clone();
    }
    assert!(cursor.is_null());
    let mut expected = vec![claude];
    expected.extend((0..221).rev().map(|n| format!("codex-seed-{n:03}")));
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn cancelling_search_stops_only_the_targeted_search_mode() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 1).await;
    desktop
        .send(json!({"id":52,"method":"thread/search/stream/cancel",
        "params":{"requestId":"already finished"}}))
        .await;
    assert_eq!(desktop.until(|v| v["id"] == 52).await["result"], json!({}));
    for (request_id, method) in [
        ("regular", "thread/search"),
        ("streaming", "thread/search/stream"),
    ] {
        desktop
            .send(json!({"id":request_id,"method":method,"params":{"searchTerm":"hold search"}}))
            .await;
    }
    let other = desktop
        .ok("thread/search/stream", json!({"searchTerm":"codex-seed"}))
        .await;
    assert_eq!(ids(&other), ["codex-seed-000"]);
    for (request_id, method) in [
        ("regular", "thread/search/stream/cancel"),
        ("streaming", "thread/search/cancel"),
        ("streaming", "thread/search/stream/cancel"),
        ("streaming", "thread/search/stream/cancel"),
        ("regular", "thread/search/cancel"),
        ("regular", "thread/search/cancel"),
    ] {
        assert_eq!(
            desktop.ok(method, json!({"requestId":request_id})).await,
            json!({})
        );
    }
    for request_id in ["regular", "streaming"] {
        let end = desktop.until(|v| v["id"] == request_id).await;
        assert_eq!(end["error"]["message"], "thread search cancelled");
    }
    let native = desktop.ok("fake/state", json!({})).await;
    let requests = native["requests"].as_array().unwrap();
    for cancel in ["thread/search/cancel", "thread/search/stream/cancel"] {
        assert_eq!(
            requests.iter().filter(|method| *method == cancel).count(),
            1
        );
    }
    assert!(
        desktop
            .history
            .iter()
            .all(|frame| frame["method"] != "thread/search/partial"
                || frame["params"]["requestId"].is_u64()),
        "{:?}",
        desktop.history
    );
}

#[tokio::test]
async fn excluded_threads_are_removed_before_paging_a_facade_only_result() {
    let facade = Facade::start_with_local_acp().await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let excluded = desktop.thread(json!({"model":"gpt-fake"})).await;
    let mut remaining = HashSet::new();
    for model in ["opus", "opus", "fake-a"] {
        remaining.insert(
            desktop
                .named_thread(json!({"model":model,"sandbox":"danger-full-access"}))
                .await,
        );
    }
    let mut cursor = Value::Null;
    for _ in 0..3 {
        let page = desktop
            .ok(
                "thread/list",
                json!({
                    "excludedThreadIds":[excluded], "limit":1, "cursor":cursor
                }),
            )
            .await;
        let rows = ids(&page);
        assert_eq!(rows.len(), 1, "{page}");
        assert!(remaining.remove(&rows[0]), "{page}");
        if let Some(receipts) = page["readStates"].as_object() {
            assert!(receipts.keys().all(|id| id == &rows[0]), "{page}");
        }
        cursor = page["nextCursor"].clone();
        assert_eq!(cursor.is_null(), remaining.is_empty(), "{page}");
    }
}

#[tokio::test]
async fn excluded_thread_pages_resume_inside_a_native_window_in_both_directions() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 5).await;
    let excluded = desktop.named_thread(json!({"model":"opus"})).await;
    let native = desktop.thread(json!({"model":"gpt-fake"})).await;
    let claude = desktop.named_thread(json!({"model":"opus"})).await;
    let mut expected = vec![native, claude];
    expected.extend((0..5).rev().map(|n| format!("codex-seed-{n:03}")));
    for direction in ["desc", "asc"] {
        let mut seen = Vec::new();
        let mut cursor = Value::Null;
        for index in 0..expected.len() {
            let limit = if index % 2 == 0 { 2 } else { 1 };
            let page = desktop.ok("thread/list",json!({
                "excludedThreadIds":[excluded],"limit":limit,"cursor":cursor,"sortDirection":direction
            })).await;
            let rows = ids(&page);
            assert!(!rows.is_empty() && rows.len() <= limit, "{page}");
            seen.extend(rows);
            cursor = page["nextCursor"].clone();
            if cursor.is_null() {
                break;
            }
        }
        assert!(cursor.is_null());
        assert_eq!(seen, expected);
        expected.reverse();
    }
}

#[tokio::test]
async fn mixed_thread_lists_apply_id_filters_to_every_backend() {
    let facade = Facade::start_with_local_acp().await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let native = desktop.thread(json!({"model":"gpt-fake"})).await;
    let claude = desktop.named_thread(json!({"model":"opus"})).await;
    let acp = desktop
        .named_thread(json!({"model":"fake-a","sandbox":"danger-full-access"}))
        .await;
    let both = desktop
        .ok(
            "thread/list",
            json!({
                "includedThreadIds":[native,claude,acp],"excludedThreadIds":[claude],"limit":25
            }),
        )
        .await;
    assert_eq!(
        ids(&both).into_iter().collect::<HashSet<_>>(),
        HashSet::from([native.clone(), acp.clone()])
    );
    assert!(both["readStates"].get(&claude).is_none());
    let page = desktop
        .ok(
            "thread/list",
            json!({
                "includedThreadIds":[native,claude,acp],"excludedThreadIds":[claude],"limit":1
            }),
        )
        .await;
    assert_eq!(ids(&page).as_slice(), std::slice::from_ref(&native));
    assert!(page["readStates"].get(&acp).is_none());
    let next = desktop
        .ok(
            "thread/list",
            json!({
                "includedThreadIds":[native,claude,acp],"excludedThreadIds":[claude],"limit":1,
                "cursor":page["nextCursor"]
            }),
        )
        .await;
    assert_eq!(ids(&next).as_slice(), std::slice::from_ref(&acp));
    assert!(next["nextCursor"].is_null());
    let empty = desktop
        .ok("thread/list", json!({"includedThreadIds":[]}))
        .await;
    assert!(ids(&empty).is_empty());
    assert!(empty["nextCursor"].is_null());
    let only = desktop
        .ok(
            "thread/list",
            json!({"includedThreadIds":[claude],"limit":1}),
        )
        .await;
    assert_eq!(ids(&only).as_slice(), std::slice::from_ref(&claude));
    let remaining = desktop
        .ok("thread/list", json!({"excludedThreadIds":[native,acp]}))
        .await;
    assert_eq!(ids(&remaining), [claude]);
    let invalid = desktop
        .call("thread/list", json!({"includedThreadIds":["malformed"]}))
        .await;
    assert_eq!(invalid["error"]["code"], -32602);
}

#[tokio::test]
#[ignore = "requires the official Codex 0.177.3 executable via COMRADEX_TEST_CODEX_0177"]
async fn codex_0177_mixed_history_conformance() {
    let codex = std::env::var("COMRADEX_TEST_CODEX_0177").expect("path to Codex 0.177.3");
    let version = Command::new(&codex)
        .arg("--version")
        .output()
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&version.stdout).trim(),
        "codex-cli 0.177.3"
    );
    let home = tempfile::tempdir().unwrap();
    let cwd = home.path().canonicalize().unwrap();
    let sessions = cwd.join("sessions/2026/01/01");
    std::fs::create_dir_all(&sessions).unwrap();
    let native = "019b76da-a800-7000-8000-000000000001";
    let timestamp = "2026-01-01T00:00:00.000Z";
    let prompt = "protocol fixture native history";
    let mut history = [
        json!({"timestamp":timestamp,"type":"session_meta","payload":{
            "id":native,"timestamp":timestamp,"cwd":cwd,"originator":"codex_cli_rs",
            "cli_version":"0.177.3","source":"cli","model_provider":"openai"}}),
        json!({"timestamp":timestamp,"type":"event_msg","payload":{
            "type":"user_message","message":prompt,"images":[],"local_images":[],"text_elements":[]}}),
        json!({"timestamp":timestamp,"type":"response_item","payload":{
            "type":"message","role":"user","content":[{"type":"input_text","text":prompt}]}}),
    ];
    let local = "019b76da-a800-7000-8000-000000000002";
    for (id, provider) in [
        (native, "openai"),
        (local, claude_codex_server::local_provider::PROVIDER),
    ] {
        history[0]["payload"]["id"] = json!(id);
        history[0]["payload"]["model_provider"] = json!(provider);
        std::fs::write(
            sessions.join(format!("rollout-2026-01-01T00-00-00-{id}.jsonl")),
            history
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n")
                + "\n",
        )
        .unwrap();
    }
    let facade = Facade::start_with_local_acp().await;
    let _mlx = MlxFixture::enable(&facade).await;
    let mut command = Command::new(env!("CARGO_BIN_EXE_comradex"));
    for name in DEPLOYMENT_ENV {
        command.env_remove(name);
    }
    let child = command
        .arg("desktop")
        .arg("--sock")
        .arg(&facade.socket)
        .args(["route", "--codex", &codex, "--", "app-server"])
        .env("CODEX_HOME", &cwd)
        .env_remove("OPENAI_API_KEY")
        .env_remove("CODEX_API_KEY")
        .current_dir(&cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut desktop = Desktop::initialize(child, DEADLINE, &[]).await;
    let mut facade_ids = HashSet::new();
    for model in ["opus", "fake-a"] {
        let id = desktop
            .thread(json!({
                "model":model,"cwd":cwd,"sandbox":"danger-full-access"
            }))
            .await;
        desktop
            .ok(
                "thread/name/set",
                json!({
                    "threadId":id,"name":format!("protocol fixture {model}")
                }),
            )
            .await;
        facade_ids.insert(id);
    }
    for method in ["thread/search/stream", "thread/search"] {
        let first = desktop
            .ok(method, json!({"searchTerm":"protocol fixture","limit":2}))
            .await;
        assert_eq!(ids(&first).into_iter().collect::<HashSet<_>>(), facade_ids);
        let second = desktop
            .ok(
                method,
                json!({
                    "searchTerm":"protocol fixture","limit":2,"cursor":first["nextCursor"]
                }),
            )
            .await;
        assert_eq!(ids(&second), [local, native]);
        assert!(second["nextCursor"].is_null());
        assert_eq!(second["data"][0]["snippet"], prompt);
    }

    let remaining = desktop.ok("thread/list", json!({
        "includedThreadIds":facade_ids.iter().map(String::as_str).chain([native]).collect::<Vec<_>>(),
        "excludedThreadIds":facade_ids
    })).await;
    assert_eq!(ids(&remaining), [native]);
    let empty = desktop
        .ok("thread/list", json!({"includedThreadIds":[]}))
        .await;
    assert!(ids(&empty).is_empty());
    assert!(empty["nextCursor"].is_null());
}

/// Every source kind, as the desktop lists a section's members.
const ALL_SOURCE_KINDS: &[&str] = &[
    "cli",
    "vscode",
    "exec",
    "appServer",
    "subAgent",
    "subAgentReview",
    "subAgentCompact",
    "subAgentThreadSpawn",
    "subAgentOther",
    "unknown",
];

/// Thread ids in a section, paging the way the desktop does.
async fn section_members(desktop: &mut Desktop, section: &str, limit: u64) -> Vec<String> {
    let mut members = vec![];
    let mut cursor = Value::Null;
    loop {
        let page = desktop
            .ok(
                "thread/list",
                json!({"cursor":cursor,"limit":limit,"modelProviders":[],"sectionId":section,
                    "sortKey":"section_position","sourceKinds":ALL_SOURCE_KINDS,"useStateDbOnly":true}),
            )
            .await;
        members.extend(ids(&page));
        cursor = page["nextCursor"].clone();
        if cursor.is_null() {
            return members;
        }
    }
}

#[tokio::test]
async fn claude_threads_share_codex_sections_through_the_router() {
    const PINNED: &str = "01984de2-8f74-7c91-a3b2-5c5e937cf318";
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let codex = desktop.thread(json!({"model": "gpt-fake"})).await;
    let claude = desktop.named_thread(json!({"model": "opus"})).await;
    let second = desktop.named_thread(json!({"model": "opus"})).await;
    desktop
        .ok(
            "thread/section/move",
            json!({"threadId": codex, "sectionId": PINNED, "beforeThreadId": null}),
        )
        .await;
    // Neither backend can order its threads around the other's: a Claude
    // thread placed before a Codex one follows Codex's members.
    desktop
        .ok(
            "thread/section/move",
            json!({"threadId": claude, "sectionId": PINNED, "beforeThreadId": codex}),
        )
        .await;
    desktop
        .ok(
            "thread/section/move",
            json!({"threadId": second, "sectionId": PINNED, "beforeThreadId": claude}),
        )
        .await;
    let read = desktop.ok("thread/read", json!({"threadId": claude})).await;
    assert_eq!(
        read["thread"]["section"],
        json!({"id": PINNED, "name": "Pinned", "appearance": null})
    );
    let pinned = section_members(&mut desktop, PINNED, 100).await;
    assert_eq!(pinned, [codex.clone(), second.clone(), claude.clone()]);
    assert_eq!(section_members(&mut desktop, PINNED, 1).await, pinned);
    // Codex's sections page two at a time; the router reads every page to
    // find a destination.
    desktop
        .ok("threadSection/create", json!({"name": "Someday"}))
        .await;
    let work = desktop
        .ok("threadSection/create", json!({"name": "Work"}))
        .await["section"]
        .clone();
    let work_id = work["id"].as_str().unwrap();
    desktop
        .ok(
            "thread/section/move",
            json!({"threadId": second, "sectionId": work_id}),
        )
        .await;
    assert_eq!(
        section_members(&mut desktop, PINNED, 100).await,
        [codex.clone(), claude.clone()]
    );
    assert_eq!(
        section_members(&mut desktop, work_id, 100).await.as_slice(),
        std::slice::from_ref(&second)
    );
    let missing = desktop
        .call(
            "thread/section/move",
            json!({"threadId": claude, "sectionId": "0199ffff-0000-7000-8000-000000000000"}),
        )
        .await;
    assert!(
        missing["error"]["message"]
            .as_str()
            .unwrap()
            .contains("does not exist"),
        "{missing}"
    );
    // Codex renames and deletions reach the Claude thread's copy.
    desktop
        .ok(
            "threadSection/update",
            json!({"sectionId": work_id, "name": "Renamed"}),
        )
        .await;
    let read = desktop.ok("thread/read", json!({"threadId": second})).await;
    assert_eq!(read["thread"]["section"]["name"], "Renamed");
    desktop
        .ok("threadSection/delete", json!({"sectionId": work_id}))
        .await;
    let read = desktop.ok("thread/read", json!({"threadId": second})).await;
    assert_eq!(read["thread"]["section"], Value::Null);
    let unsectioned = desktop
        .ok("thread/list", json!({"limit": 100, "sectionId": null}))
        .await;
    assert!(ids(&unsectioned).contains(&second), "{unsectioned}");
    assert!(!ids(&unsectioned).contains(&claude), "{unsectioned}");
    desktop
        .ok(
            "thread/section/move",
            json!({"threadId": claude, "sectionId": null}),
        )
        .await;
    assert_eq!(section_members(&mut desktop, PINNED, 100).await, [codex]);
}

#[tokio::test]
async fn deleting_a_claude_thread_forgets_it_and_apps_go_to_codex() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let codex = desktop.thread(json!({"model": "gpt-fake"})).await;
    let claude = desktop.thread(json!({"model": "opus"})).await;
    // Apps do not depend on the chat's model; Codex never sees the Claude id.
    desktop
        .ok("app/list", json!({"threadId": claude, "limit": 10}))
        .await;
    desktop
        .ok(
            "app/read",
            json!({"threadId": claude, "appIds": ["fixture"]}),
        )
        .await;
    desktop
        .ok("app/installed", json!({"threadId": codex}))
        .await;
    let state = desktop.ok("fake/state", json!({})).await;
    assert_eq!(
        state["apps"],
        json!([{"limit": 10}, {"appIds": ["fixture"]}, {"threadId": codex}])
    );

    let goal = desktop
        .ok("thread/goal/get", json!({"threadId": claude}))
        .await;
    assert_eq!(goal, json!({"goal": null}));
    desktop
        .ok("thread/delete", json!({"threadId": claude}))
        .await;
    desktop
        .until(|v| v["method"] == "thread/deleted" && v["params"]["threadId"] == claude)
        .await;
    let listed = desktop.ok("thread/list", json!({"limit": 100})).await;
    assert_eq!(ids(&listed).as_slice(), std::slice::from_ref(&codex));
    // The router no longer assumes Claude owns the id: it asks the facade,
    // which no longer knows it, and then genuine Codex.
    let read = desktop
        .call("thread/read", json!({"threadId": claude}))
        .await;
    assert!(read["error"].is_object(), "{read}");
    let state = desktop.ok("fake/state", json!({})).await;
    assert!(
        state["requests"]
            .as_array()
            .unwrap()
            .contains(&json!("thread/read")),
        "{state}"
    );
}

#[tokio::test]
async fn claude_server_requests_round_trip_with_namespaced_ids() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_approval-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let thread = desktop
        .thread(json!({"model": "fake-claude", "sandbox": "danger-full-access"}))
        .await;
    let reply = desktop.turn(&thread, "fake-claude", "echo routed").await;
    assert!(reply.get("error").is_none(), "{reply}");
    let request = desktop
        .until(|v| v["method"] == "item/commandExecution/requestApproval")
        .await;
    assert!(request["id"].as_str().unwrap().starts_with("claudex:"));
    desktop
        .send(json!({"id": request["id"], "result": {"decision": "accept"}}))
        .await;
    let resolved = desktop
        .until(|v| v["method"] == "serverRequest/resolved")
        .await;
    assert_eq!(resolved["params"]["requestId"], request["id"]);
    desktop.completed(&thread).await;
}

#[tokio::test]
async fn losing_the_facade_ends_its_running_turns_for_the_desktop() {
    let mut facade = Facade::start(env!("CARGO_BIN_EXE_approval-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let thread = desktop
        .thread(json!({"model": "fake-claude", "sandbox": "danger-full-access"}))
        .await;
    let reply = desktop.turn(&thread, "fake-claude", "echo routed").await;
    assert!(reply.get("error").is_none(), "{reply}");
    let request = desktop
        .until(|v| v["method"] == "item/commandExecution/requestApproval")
        .await;
    // The desktop's own connection stays up across a facade crash or restart,
    // so the router must end what the desktop is showing as running.
    facade._child.kill().await.unwrap();
    let resolved = desktop
        .until(|v| v["method"] == "serverRequest/resolved")
        .await;
    assert_eq!(resolved["params"]["requestId"], request["id"]);
    assert_eq!(resolved["params"]["threadId"], thread);
    let completed = desktop.completed(&thread).await;
    let turn = &completed["params"]["turn"];
    assert_eq!(turn["id"], reply["result"]["turn"]["id"]);
    assert_eq!(turn["status"], "interrupted");
    assert!(turn["error"]["message"].is_string(), "{completed}");
    desktop
        .until(|v| {
            v["method"] == "thread/status/changed"
                && v["params"]["threadId"] == thread
                && v["params"]["status"]["type"] == "idle"
        })
        .await;
}

#[tokio::test]
async fn without_the_facade_the_router_is_plain_codex() {
    let missing = tempfile::tempdir().unwrap();
    let mut desktop = Desktop::connect(&missing.path().join("absent.sock"), 2).await;
    let models = desktop.ok("model/list", json!({})).await;
    assert_eq!(models["data"].as_array().unwrap().len(), 2);
    let rejected = desktop.call("thread/start", json!({"model":"opus"})).await;
    assert!(
        rejected["error"]["message"]
            .as_str()
            .unwrap()
            .contains("reconnecting")
    );
    let thread = desktop.thread(json!({"model": "gpt-fake"})).await;
    let read = desktop.ok("thread/read", json!({"threadId": thread})).await;
    assert_eq!(read["thread"]["modelProvider"], "openai");
    let listed = desktop.ok("thread/list", json!({"limit": 1})).await;
    assert_eq!(listed["nextCursor"], "fake:1");
    assert_eq!(listed["backwardsCursor"], "fake-backwards");
}

#[tokio::test]
async fn desktop_creation_metadata_settings_and_collaboration_mode_reach_claude() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    // The desktop may prewarm on Codex, assign a project, then pick Claude
    // through settings before submitting a collaboration-mode turn.
    let thread = desktop
        .thread(json!({"cwd":"/tmp","sandbox":"danger-full-access"}))
        .await;
    desktop.ok("thread/metadata/update", json!({"threadId":thread,
        "projectId":"desktop-project", "gitInfo":{"branch":"main","sha":"abc","originUrl":"https://example.test/repo"},
        "daybreakEnabled":false})).await;
    desktop.ok("thread/settings/update", json!({"threadId":thread,
        "collaborationMode":{"mode":"default","settings":{"model":"opus","reasoning_effort":"medium","developer_instructions":null}}})).await;
    let read = desktop.ok("thread/read", json!({"threadId":thread})).await;
    assert_eq!(read["thread"]["modelProvider"], "anthropic");
    assert_eq!(read["thread"]["projectId"], "desktop-project");
    assert_eq!(read["thread"]["gitInfo"]["branch"], "main");
    let turn = desktop.call("turn/start",json!({"threadId":thread,
        "model":null, "input":[{"type":"text","text":"desktop first message","text_elements":[]}],
        "collaborationMode":{"mode":"default","settings":{"model":"opus","reasoning_effort":"medium","developer_instructions":null}}})).await;
    assert!(turn.get("error").is_none(), "{turn}");
    desktop.completed(&thread).await;
    // Metadata patches and subsequent settings persist without erasing omitted fields.
    desktop
        .ok(
            "thread/metadata/update",
            json!({"threadId":thread,"gitInfo":{"branch":"feature","sha":null}}),
        )
        .await;
    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":thread,"model":"sonnet","effort":"high"}),
        )
        .await;
    let mut resumed = Desktop::connect(&facade.socket, 0).await;
    let read = resumed
        .ok("thread/resume", json!({"threadId":thread}))
        .await;
    assert_eq!(read["thread"]["projectId"], "desktop-project");
    assert_eq!(
        read["thread"]["gitInfo"],
        json!({"branch":"feature","sha":null,"originUrl":"https://example.test/repo"})
    );
    assert_eq!(read["model"], "sonnet");
    assert_eq!(read["reasoningEffort"], "high");
    let listed = desktop.ok("thread/list", json!({"limit":100})).await;
    let copies: Vec<_> = listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["id"] == thread)
        .collect();
    assert_eq!(
        copies.len(),
        1,
        "Both prewarm copies appeared in the desktop list: {listed}"
    );
    assert_eq!(copies[0]["modelProvider"], "anthropic");
    let state = desktop.ok("fake/state", json!({})).await;
    assert!(
        !state["requests"]
            .as_array()
            .unwrap()
            .contains(&json!("turn/start")),
        "Claude turn reached Codex: {state}"
    );
}

#[tokio::test]
async fn desktop_read_only_helper_does_not_receive_delegation_tools() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let thread = desktop
        .thread(json!({"model":"opus", "ephemeral":true,
        "permissions":":read-only", "approvalPolicy":"never",
        "allowProviderModelFallback":true, "dynamicTools":null}))
        .await;
    let reply = desktop
        .call(
            "turn/start",
            json!({"threadId":thread,
        "permissions":":read-only", "approvalPolicy":"never",
        "input":[{"type":"text","text":"helper","text_elements":[]}]}),
        )
        .await;
    assert!(reply.get("error").is_none(), "{reply}");
    let completed = desktop.completed(&thread).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    let read = desktop
        .ok(
            "thread/read",
            json!({"threadId":thread,"includeTurns":true}),
        )
        .await;
    assert!(read.to_string().contains("Echo: helper"), "{read}");
    let state = desktop.ok("fake/state", json!({})).await;
    assert!(
        !state["requests"]
            .as_array()
            .unwrap()
            .contains(&json!("turn/start")),
        "{state}"
    );
}

#[tokio::test]
async fn current_desktop_projectless_task_submits_first_and_followup_messages() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let cwd = tempfile::tempdir().unwrap();
    let thread=desktop.thread(json!({"cwd":cwd.path(),"model":"opus",
        "daybreakEnabled":false,"daybreakProgramPropagationEnrolled":true,
        "permissions":":workspace", "approvalPolicy":"on-request","approvalsReviewer":"auto_review",
        "historyMode":"paginated","threadSource":"user","dynamicTools":[],"runtimeWorkspaceRoots":[cwd.path()],
        "config":{"mcp_servers.node_repl":{"command":"node","args":["desktop-repl.js"]},
            "mcp_servers.artifact_session":{"command":"", "enabled":false},
            "mcp_servers.cua_repl":{"command":"/desktop/electron", "enabled":false},
            "memories.version":"v2","memories.dual_write":true,"features.request_permissions_tool":true}})).await;
    // main's project-assignment write must complete before the desktop sends
    // the first message, including projectless tasks (empty projectId).
    desktop
        .ok(
            "thread/metadata/update",
            json!({"threadId":thread,"projectId":""}),
        )
        .await;
    let fixture: Value =
        serde_json::from_str(include_str!("../tests/fixtures/desktop-turn.json")).unwrap();
    for _ in 0..2 {
        let mut request = fixture["request"].clone();
        request["threadId"] = json!(thread);
        request["cwd"] = json!(cwd.path());
        request["runtimeWorkspaceRoots"] = json!([cwd.path()]);
        request["sandboxPolicy"]["writableRoots"] = json!([cwd.path()]);
        let reply = desktop.call("turn/start", request).await;
        assert!(reply.get("error").is_none(), "{reply}");
        let completed = desktop.completed(&thread).await;
        assert_eq!(
            completed["params"]["turn"]["status"], "completed",
            "{completed}"
        );
    }
    let read = desktop
        .ok(
            "thread/read",
            json!({"threadId":thread,"includeTurns":true}),
        )
        .await;
    assert_eq!(read["thread"]["turns"].as_array().unwrap().len(), 2);
    assert_eq!(read["thread"]["modelProvider"], "anthropic");
    assert_eq!(read["thread"]["daybreakEnabled"], false);
    let state = desktop.ok("fake/state", json!({})).await;
    assert!(
        !state["requests"]
            .as_array()
            .unwrap()
            .contains(&json!("turn/start")),
        "{state}"
    );
}

#[tokio::test]
async fn model_less_prewarm_uses_the_effective_saved_claude_default() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop
        .ok(
            "config/batchWrite",
            json!({"edits":[{"keyPath":"model","value":"opus","mergeStrategy":"upsert"}]}),
        )
        .await;
    let thread = desktop
        .thread(json!({"cwd":"/tmp","sandbox":"danger-full-access"}))
        .await;
    desktop
        .ok(
            "thread/metadata/update",
            json!({"threadId":thread,"projectId":""}),
        )
        .await;
    let reply = desktop
        .call(
            "turn/start",
            json!({"threadId":thread,
        "input":[{"type":"text","text":"inherit saved model","text_elements":[]}]}),
        )
        .await;
    assert!(reply.get("error").is_none(), "{reply}");
    desktop.completed(&thread).await;
    let read = desktop.ok("thread/read", json!({"threadId":thread})).await;
    assert_eq!(read["thread"]["modelProvider"], "anthropic");
    assert_eq!(read["thread"]["model"], "opus");
    let state = desktop.ok("fake/state", json!({})).await;
    assert!(
        !state["requests"]
            .as_array()
            .unwrap()
            .contains(&json!("thread/start")),
        "Claude default reached Codex: {state}"
    );
}

#[tokio::test]
async fn service_restart_reconnects_without_sending_claude_requests_to_codex() {
    let mut facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop.ok("model/list", json!({})).await;
    let thread = desktop
        .thread(json!({"model":"opus","sandbox":"danger-full-access"}))
        .await;
    desktop.turn(&thread, "opus", "first").await;
    desktop.completed(&thread).await;
    facade._child.kill().await.unwrap();
    // Observe the disconnect through the merged catalog, rather than racing
    // the operating system's close notification with a fixed sleep.
    tokio::time::timeout(DEADLINE, async {
        loop {
            let models = desktop.ok("model/list", json!({})).await;
            if models["data"].as_array().unwrap().len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let failed = desktop.call("thread/start", json!({"model":"opus"})).await;
    assert!(
        failed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("reconnecting"),
        "{failed}"
    );
    let failed = desktop
        .call("model/list", json!({"modelProvider":"anthropic"}))
        .await;
    assert!(
        failed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("reconnecting"),
        "{failed}"
    );
    let failed = desktop.turn(&thread, "opus", "while disconnected").await;
    assert!(
        failed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("reconnecting"),
        "{failed}"
    );
    facade._child = Facade::launch(
        &facade._state,
        &facade.socket,
        env!("CARGO_BIN_EXE_fake-claude"),
    )
    .await;
    tokio::time::timeout(DEADLINE, async {
        loop {
            let models = desktop.ok("model/list", json!({})).await;
            if models["data"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["id"] == "opus")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    // The router restores the thread subscription on the new facade connection.
    let reply = desktop.turn(&thread, "opus", "after reconnect").await;
    assert!(reply.get("error").is_none(), "{reply}");
    desktop.completed(&thread).await;
    let state = desktop.ok("fake/state", json!({})).await;
    assert!(
        !state["requests"]
            .as_array()
            .unwrap()
            .contains(&json!("turn/start")),
        "Claude turn reached Codex: {state}"
    );
}

#[tokio::test]
async fn dropped_images_reach_claude_inline_when_steering_and_queueing() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    // Stands in for a screenshot dragged from the capture thumbnail, which
    // only the desktop's process tree (where the router runs) may open.
    let dropped = tempfile::tempdir().unwrap();
    let image = dropped.path().join("Screenshot.png");
    let png = b"\x89PNG\r\n\x1a\nscreenshot";
    std::fs::write(&image, png).unwrap();
    let attachment = json!({"type":"localImage","path":image});
    let inlined =
        json!({"type":"image","url":format!("data:image/png;base64,{}", STANDARD.encode(png))});

    let thread = desktop
        .thread(json!({"model": "fake-claude", "sandbox": "danger-full-access"}))
        .await;
    let reply = desktop.turn(&thread, "fake-claude", "steer-wait").await;
    let turn = reply["result"]["turn"]["id"].clone();
    desktop
        .until(|v| {
            v["method"] == "item/completed" && v["params"]["item"]["text"] == "Waiting for steering"
        })
        .await;

    let missing = desktop
        .call(
            "turn/steer",
            json!({"threadId":thread,"expectedTurnId":turn,
        "input":[{"type":"localImage","path":dropped.path().join("gone.png")}]}),
        )
        .await;
    assert!(
        missing["error"]["message"]
            .as_str()
            .is_some_and(|message| message.starts_with("Cannot read attached image")),
        "{missing}"
    );
    desktop
        .ok(
            "turn/steer",
            json!({"threadId":thread,"expectedTurnId":turn,
        "input":[{"type":"text","text":"look","text_elements":[]},attachment]}),
        )
        .await;
    let steered = desktop
        .until(|v| {
            v["method"] == "item/started"
                && v["params"]["item"]["type"] == "userMessage"
                && v["params"]["item"]["content"][0]["text"] == "look"
        })
        .await;
    assert_eq!(steered["params"]["item"]["content"][1], inlined);
    desktop
        .ok(
            "turn/steer",
            json!({"threadId":thread,"expectedTurnId":turn,
        "input":[{"type":"text","text":"done","text_elements":[]}]}),
        )
        .await;
    let completed = desktop.completed(&thread).await;
    assert!(
        completed["params"]["turn"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["text"] == "Steered: look + done"),
        "{completed}"
    );

    // Queued input is replayed by the facade later, so it must be stored inline.
    let queued = desktop
        .ok(
            "thread/queue/add",
            json!({"threadId":thread,
        "clientUserMessageId":"queued-image","input":[attachment]}),
        )
        .await;
    assert_eq!(queued["queuedSubmission"]["input"], json!([inlined]));
}

#[tokio::test]
async fn other_codex_invocations_run_genuine_codex() {
    let output = Command::new(env!("CARGO_BIN_EXE_comradex"))
        .arg("desktop")
        .args([
            "route",
            "--codex",
            env!("CARGO_BIN_EXE_fake-codex"),
            "--",
            "--version",
        ])
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "codex-cli 9.9.9-fake\n"
    );
}

#[tokio::test]
async fn local_provider_search_can_cancel_immediately_and_resume_across_modes() {
    let facade = Facade::start_with_local_acp().await;
    let _mlx = MlxFixture::enable(&facade).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop.ok("model/list", json!({})).await;
    let mut expected = HashSet::new();
    for model in ["mlx-test", "opus", "fake-a"] {
        let id = desktop
            .thread(json!({"model":model,"sandbox":"danger-full-access"}))
            .await;
        desktop
            .ok(
                "thread/name/set",
                json!({"threadId":id,"name":"mixed provider search"}),
            )
            .await;
        expected.insert(id);
    }
    let before = desktop.ok("fake/state", json!({})).await;
    for (method, other) in [
        ("thread/search", "thread/search/stream"),
        ("thread/search/stream", "thread/search"),
    ] {
        desktop
            .send(json!({"id":"held","method":method,"params":{"searchTerm":"hold search"}}))
            .await;
        desktop
            .ok(&format!("{method}/cancel"), json!({"requestId":"held"}))
            .await;
        let cancelled = desktop.until(|m| m["id"] == "held").await;
        assert_eq!(cancelled["error"]["message"], "thread search cancelled");
        let first = desktop
            .ok(
                method,
                json!({"searchTerm":"mixed provider search","limit":1}),
            )
            .await;
        assert!(first["nextCursor"].is_string());
        let rest = desktop
            .ok(
                other,
                json!({"searchTerm":"mixed provider search","cursor":first["nextCursor"]}),
            )
            .await;
        assert_eq!(
            ids(&first)
                .into_iter()
                .chain(ids(&rest))
                .collect::<HashSet<_>>(),
            expected
        );
        assert!(rest["nextCursor"].is_null());
    }
    let after = desktop.ok("fake/state", json!({})).await;
    let requests =
        &after["requests"].as_array().unwrap()[before["requests"].as_array().unwrap().len()..];
    assert!(!requests.contains(&json!("config/read")), "{requests:?}");
}

#[tokio::test]
async fn mlx_picker_and_native_threads_preserve_gpt_claude_and_acp_routes() {
    use claude_codex_server::local_provider::PROVIDER;
    let facade = Facade::start_with_local_acp().await;
    let _mlx = MlxFixture::enable(&facade).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let models = desktop.ok("model/list", json!({})).await;
    let data = models["data"].as_array().unwrap();
    for model in ["gpt-fake", "opus", "fake-a", "fake-b", "mlx-test"] {
        assert!(data.iter().any(|entry| entry["id"] == model), "{models}");
    }
    // A server advertising a native model id cannot take over the GPT entry.
    assert_eq!(
        data.iter()
            .filter(|entry| entry["id"] == "gpt-fake")
            .count(),
        1
    );
    assert_eq!(
        data.iter().find(|entry| entry["id"] == "gpt-fake").unwrap()["isDefault"],
        true
    );
    let scoped = desktop
        .ok("model/list", json!({"modelProvider":PROVIDER}))
        .await;
    let mut scoped_models: Vec<_> = scoped["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|model| model["id"].as_str().unwrap())
        .collect();
    scoped_models.sort_unstable();
    assert_eq!(scoped_models, ["mlx-other", "mlx-start-fails", "mlx-test"]);
    let mlx = desktop
        .thread(json!({"model":"mlx-test","sandbox":"workspace-write","approvalPolicy":"never"}))
        .await;
    desktop.turn(&mlx, "mlx-test", "local first turn").await;
    desktop.completed(&mlx).await;
    let read = desktop.ok("thread/read", json!({"threadId":mlx})).await;
    assert_eq!(read["thread"]["modelProvider"], PROVIDER);
    assert_eq!(read["sandbox"]["type"], "workspaceWrite");
    let resumed = desktop
        .ok(
            "thread/resume",
            json!({"threadId":mlx,"modelProvider":"openai"}),
        )
        .await;
    assert_eq!(resumed["thread"]["modelProvider"], PROVIDER);

    let gpt = desktop.thread(json!({"model":"gpt-fake"})).await;
    desktop.turn(&gpt, "gpt-fake", "native GPT").await;
    desktop.completed(&gpt).await;
    let claude = desktop
        .thread(json!({"model":"opus","sandbox":"danger-full-access"}))
        .await;
    desktop.turn(&claude, "opus", "native Claude").await;
    desktop.completed(&claude).await;
    let acp = desktop
        .thread(json!({"model":"fake-b","sandbox":"danger-full-access"}))
        .await;
    desktop.turn(&acp, "fake-b", "native ACP").await;
    desktop.completed(&acp).await;
    for (id, provider) in [
        (&gpt, "openai"),
        (&claude, "anthropic"),
        (&acp, "fake-provider"),
    ] {
        assert_eq!(
            desktop.ok("thread/read", json!({"threadId":id})).await["thread"]["modelProvider"],
            provider
        );
    }
    let state = desktop.ok("fake/state", json!({})).await;
    assert!(state["threadConfigs"][&mlx][format!("model_providers.{PROVIDER}")].is_object());
    assert!(state["threadConfigs"][&gpt]["model_catalog_json"].is_null());
    let listed = desktop.ok("thread/list", json!({})).await;
    for id in [&mlx, &gpt, &claude, &acp] {
        assert!(ids(&listed).contains(id), "{listed}");
    }
    assert!(desktop.turn(&gpt, "mlx-test", "wrong provider").await["error"].is_object());
    assert!(desktop.turn(&mlx, "gpt-fake", "wrong provider").await["error"].is_object());
}

#[tokio::test]
async fn mlx_resume_retains_the_model_across_a_desktop_reconnect() {
    use claude_codex_server::local_provider::{Integration, PROVIDER};
    let facade = Facade::start_with_local_acp().await;
    let _mlx = MlxFixture::enable(&facade).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop.ok("model/list", json!({})).await;
    let thread = desktop.thread(json!({"model":"mlx-test"})).await;
    desktop.turn(&thread, "mlx-test", "first").await;
    desktop.completed(&thread).await;

    let resumed = desktop
        .ok(
            "thread/resume",
            json!({"threadId":thread,"excludeTurns":true}),
        )
        .await;
    assert_eq!(resumed["model"], "mlx-test");
    assert_eq!(resumed["thread"]["modelProvider"], PROVIDER);
    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":thread,"model":"mlx-other"}),
        )
        .await;
    let routing = Integration::read(facade._state.path()).unwrap().unwrap();
    assert_eq!(routing.threads[&thread].model, "mlx-other");

    let state_path = facade._state.path().join("local-provider-threads.json");
    let mut state: Value = serde_json::from_slice(&std::fs::read(&state_path).unwrap()).unwrap();
    state[&thread]["model"] = json!("gpt-fake-mini");
    std::fs::write(&state_path, state.to_string()).unwrap();
    desktop.ok("thread/read", json!({"threadId":thread})).await;
    let resumed = desktop
        .ok(
            "thread/resume",
            json!({"threadId":thread,"excludeTurns":true}),
        )
        .await;
    assert_eq!(resumed["model"], "mlx-other");
    let turn = desktop.turn(&thread, "mlx-other", "after resume").await;
    assert!(turn.get("error").is_none(), "{turn}");
    desktop.completed(&thread).await;
}

#[tokio::test]
async fn mlx_settings_update_persists_model_with_notifications_disabled() {
    use claude_codex_server::local_provider::Integration;
    let facade = Facade::start_with_local_acp().await;
    let _mlx = MlxFixture::enable(&facade).await;
    let mut desktop = Desktop::connect_router(
        &facade.socket,
        0,
        env!("CARGO_BIN_EXE_fake-codex"),
        DEADLINE,
        false,
        &["thread/settings/updated"],
    )
    .await;
    desktop.ok("model/list", json!({})).await;
    let thread = desktop.thread(json!({"model":"mlx-test"})).await;
    desktop.turn(&thread, "mlx-test", "first").await;
    desktop.completed(&thread).await;

    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":thread,"model":"mlx-other"}),
        )
        .await;
    let rejected = desktop
        .call(
            "thread/settings/update",
            json!({"threadId":thread,"model":"mlx-start-fails"}),
        )
        .await;
    assert_eq!(rejected["error"]["message"], "fixture refused MLX settings");
    assert!(desktop.history.iter().all(|message| {
        message["method"] != "thread/settings/updated" || message["params"]["threadId"] != thread
    }));
    let routing = Integration::read(facade._state.path()).unwrap().unwrap();
    assert_eq!(routing.threads[&thread].model, "mlx-other");
    let resumed = desktop
        .ok(
            "thread/resume",
            json!({"threadId":thread,"excludeTurns":true}),
        )
        .await;
    assert_eq!(resumed["model"], "mlx-other");
}

#[tokio::test]
async fn mlx_visualize_references_render_on_completion_and_history_reads() {
    let facade = Facade::start_with_local_acp().await;
    let _mlx = MlxFixture::enable(&facade).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop.ok("model/list", json!({})).await;
    let gpt = desktop.thread(json!({"model":"gpt-fake"})).await;
    let mlx = desktop.thread(json!({"model":"gpt-fake"})).await;
    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":mlx,"model":"mlx-test"}),
        )
        .await;

    let reference = r#"visualize{"path":"/tmp/pelican-ride.html","mode":"wide"}"#;
    let example = r#"visualize{"path":"/tmp/example.html"}"#;
    let payload = r#"{"path":"/tmp/pelican-ride.html","mode":"wide"}"#;
    let marked = format!("\u{e200}visualize\u{e202}{payload}\u{e201}");
    let answer = format!("Ready\n\n{reference}\n\n```text\n{example}\n```\n\n{marked}");
    let expected = format!("Codex: Ready\n\n{marked}\n\n```text\n{example}\n```\n\n{marked}");

    desktop.turn(&mlx, "mlx-test", &answer).await;
    let turn = desktop.completed(&mlx).await["params"]["turn"].clone();
    assert_eq!(turn["items"][0]["text"], expected);
    let item = desktop
        .until(|message| {
            message["method"] == "item/completed" && message["params"]["threadId"] == mlx
        })
        .await;
    assert_eq!(item["params"]["item"], turn["items"][0]);

    for (method, params, text_pointer) in [
        (
            "thread/read",
            json!({"threadId":mlx,"includeTurns":true}),
            "/thread/turns/0/items/0/text",
        ),
        (
            "thread/resume",
            json!({"threadId":mlx,"initialTurnsPage":{}}),
            "/initialTurnsPage/data/0/items/0/text",
        ),
        (
            "thread/turns/list",
            json!({"threadId":mlx}),
            "/data/0/items/0/text",
        ),
        (
            "thread/items/list",
            json!({"threadId":mlx}),
            "/data/0/item/text",
        ),
        (
            "thread/items/read",
            json!({"threadId":mlx,"turnId":turn["id"],"itemIds":[turn["items"][0]["id"]]}),
            "/data/0/item/text",
        ),
        (
            "thread/timeline/list",
            json!({"threadId":mlx}),
            "/data/1/item/text",
        ),
    ] {
        let reply = desktop.ok(method, params).await;
        assert_eq!(
            reply.pointer(text_pointer),
            Some(&json!(expected)),
            "{method}"
        );
    }

    desktop.turn(&gpt, "gpt-fake", &answer).await;
    let turn = desktop.completed(&gpt).await;
    assert_eq!(
        turn["params"]["turn"]["items"][0]["text"],
        format!("Codex: {answer}")
    );
    let history = desktop
        .ok("thread/items/list", json!({"threadId":gpt}))
        .await;
    assert_eq!(
        history["data"][0]["item"]["text"],
        format!("Codex: {answer}")
    );
    let timeline = desktop
        .ok("thread/timeline/list", json!({"threadId":gpt}))
        .await;
    assert_eq!(timeline["data"][0]["type"], "turnStarted");
    assert_eq!(
        timeline["data"][1]["item"]["text"],
        format!("Codex: {answer}")
    );
    assert_eq!(timeline["data"][2]["type"], "turnCompleted");
}

#[tokio::test]
async fn mlx_prewarm_keeps_public_identity_metadata_permissions_and_notifications() {
    use claude_codex_server::local_provider::{Integration, PROVIDER};
    let facade = Facade::start_with_local_acp().await;
    let _mlx = MlxFixture::enable(&facade).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop.ok("model/list", json!({})).await;
    let thread = desktop
        .thread(
            json!({"model":"gpt-fake","sandbox":"workspace-write","approvalPolicy":"on-request"}),
        )
        .await;
    desktop
        .ok(
            "thread/metadata/update",
            json!({"threadId":thread,"projectId":"my-project"}),
        )
        .await;
    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":thread,"approvalPolicy":"never"}),
        )
        .await;
    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":thread,"model":"mlx-test"}),
        )
        .await;
    let routing = Integration::read(facade._state.path()).unwrap().unwrap();
    let native = routing.native_id(&thread).to_owned();
    assert_ne!(native, thread);
    let read = desktop.ok("thread/read", json!({"threadId":thread})).await;
    assert_eq!(read["thread"]["id"], thread);
    assert_eq!(read["thread"]["modelProvider"], PROVIDER);
    assert_eq!(read["thread"]["projectId"], "my-project");
    assert_eq!(read["approvalPolicy"], "never");
    assert_eq!(read["sandbox"]["type"], "workspaceWrite");
    desktop.turn(&thread, "mlx-test", "first").await;
    desktop.completed(&thread).await;
    desktop.turn(&thread, "mlx-test", "follow up").await;
    desktop.completed(&thread).await;
    let loaded = desktop.ok("thread/loaded/list", json!({})).await;
    assert!(loaded["data"].as_array().unwrap().contains(&json!(thread)));
    assert!(!loaded["data"].as_array().unwrap().contains(&json!(native)));
    let listed = desktop.ok("thread/list", json!({})).await;
    assert_eq!(
        ids(&listed).iter().filter(|id| **id == thread).count(),
        1,
        "{listed}"
    );
    assert!(!ids(&listed).contains(&native));
    let resumed = desktop
        .ok(
            "thread/resume",
            json!({"threadId":thread,"modelProvider":"openai"}),
        )
        .await;
    assert_eq!(resumed["thread"]["id"], thread);
    assert_eq!(resumed["thread"]["modelProvider"], PROVIDER);
    assert!(
        !desktop
            .history
            .iter()
            .any(|message| message["method"] == "thread/closed"
                && message["params"]["threadId"] == thread)
    );
    assert!(
        !desktop
            .history
            .iter()
            .any(|message| message["params"]["thread"]["id"] == native)
    );
}

#[tokio::test]
async fn mlx_empty_selection_can_return_to_gpt_and_failed_replacement_keeps_original() {
    let facade = Facade::start_with_local_acp().await;
    let _mlx = MlxFixture::enable(&facade).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop.ok("model/list", json!({})).await;
    let thread = desktop.thread(json!({"model":"gpt-fake"})).await;
    let failed = desktop
        .call(
            "thread/settings/update",
            json!({"threadId":thread,"model":"mlx-start-fails"}),
        )
        .await;
    assert!(
        failed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("refused MLX start")
    );
    assert_eq!(
        desktop.ok("thread/read", json!({"threadId":thread})).await["thread"]["modelProvider"],
        "openai"
    );
    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":thread,"model":"mlx-test"}),
        )
        .await;
    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":thread,"model":"gpt-fake"}),
        )
        .await;
    let read = desktop.ok("thread/read", json!({"threadId":thread})).await;
    assert_eq!(read["thread"]["id"], thread);
    assert_eq!(read["thread"]["modelProvider"], "openai");
    desktop
        .turn(&thread, "gpt-fake", "GPT after changing selection")
        .await;
    desktop.completed(&thread).await;
}

#[tokio::test]
async fn mlx_offline_discovery_keeps_cached_models_and_existing_routes_available() {
    let facade = Facade::start_with_local_acp().await;
    let mlx = MlxFixture::enable(&facade).await;
    drop(mlx);
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let models = desktop.ok("model/list", json!({})).await;
    for model in ["gpt-fake", "opus", "fake-b", "mlx-test"] {
        assert!(
            models["data"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["id"] == model),
            "{models}"
        );
    }
    let thread = desktop.thread(json!({"model":"gpt-fake"})).await;
    desktop
        .turn(&thread, "gpt-fake", "works with MLX offline")
        .await;
    desktop.completed(&thread).await;
}

#[tokio::test]
async fn mlx_empty_selection_uses_existing_claude_and_acp_adoption() {
    let facade = Facade::start_with_local_acp().await;
    let _mlx = MlxFixture::enable(&facade).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop.ok("model/list", json!({})).await;
    for (model, provider) in [("opus", "anthropic"), ("fake-b", "fake-provider")] {
        let thread = desktop
            .thread(json!({"model":"gpt-fake","sandbox":"danger-full-access"}))
            .await;
        desktop
            .ok(
                "thread/settings/update",
                json!({"threadId":thread,"model":"mlx-test"}),
            )
            .await;
        desktop
            .ok(
                "thread/settings/update",
                json!({"threadId":thread,"model":model}),
            )
            .await;
        desktop
            .turn(&thread, model, "uses the selected native facade")
            .await;
        desktop.completed(&thread).await;
        assert_eq!(
            desktop.ok("thread/read", json!({"threadId":thread})).await["thread"]["modelProvider"],
            provider
        );
    }
    let state = desktop.ok("fake/state", json!({})).await;
    assert!(
        !state["requests"]
            .as_array()
            .unwrap()
            .contains(&json!("turn/start")),
        "A facade model was sent to native Codex: {state}"
    );
}

#[tokio::test]
async fn mlx_aliased_mcp_parent_is_authenticated_without_authorizing_an_inherited_child() {
    let facade = Facade::start_with_local_acp().await;
    let _mlx = MlxFixture::enable(&facade).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    desktop.ok("model/list", json!({})).await;
    let thread = desktop
        .thread(json!({"model":"gpt-fake","sandbox":"workspace-write"}))
        .await;
    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":thread,"model":"mlx-test"}),
        )
        .await;
    let text = script(json!([
        {"tool":"list_agents","arguments":{}},
        {"tool":"list_agents","arguments":{},"meta":{"threadId":"a-different-native-child"}}
    ]));
    desktop.turn(&thread, "mlx-test", &text).await;
    let results = reports(&desktop.completed(&thread).await);
    assert_ne!(results[0]["isError"], true, "{results:?}");
    assert_eq!(results[1]["isError"], true, "{results:?}");
    assert!(
        results[1]
            .to_string()
            .contains("does not match its delegation scope")
    );
}

/// Opt-in end-to-end check against the installed genuine Codex and MLX-Serve.
/// Creates only its own disposable chats and executes printf / sleep in a temp
/// workspace. Run with CLAUDEX_LIVE_CODEX and, optionally, CLAUDEX_MLX_MODEL.
#[tokio::test]
#[ignore = "requires real Codex authentication and a running MLX-Serve"]
async fn mlx_live_native_tools_stream_interrupt_fork_and_cold_resume() {
    use claude_codex_server::local_provider::{Config, PROVIDER};
    let codex = std::env::var("CLAUDEX_LIVE_CODEX")
        .expect("Set CLAUDEX_LIVE_CODEX to the genuine Codex executable");
    let url = std::env::var("CLAUDEX_MLX_URL")
        .unwrap_or_else(|_| claude_codex_server::local_provider::MLX_URL.into());
    let model = std::env::var("CLAUDEX_MLX_MODEL")
        .unwrap_or_else(|_| "ddalcu/Inkling-2-Mini-MLX-8bit".into());
    let gpt_model = std::env::var("CLAUDEX_GPT_MODEL").unwrap_or_else(|_| "gpt-6.2-sol".into());
    let facade = Facade::start_with_local_acp().await;
    let mut options = Config::new(&url, "MLX-Serve");
    options.reasoning = true;
    let config = options.refresh().await.expect("MLX-Serve model discovery");
    assert!(
        config.model(&model).is_some(),
        "MLX-Serve does not advertise {model}"
    );
    config.write(facade._state.path()).unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let local_test_config = json!({"model_reasoning_effort":"low"});
    let mut desktop =
        Desktop::connect_with_codex(&facade.socket, 0, &codex, Duration::from_secs(180)).await;
    let models = desktop.ok("model/list", json!({})).await;
    for id in [&model, &gpt_model, &"opus".to_owned(), &"fake-b".to_owned()] {
        assert!(
            models["data"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["model"] == *id),
            "{id} absent from merged catalog"
        );
    }
    let thread = desktop
        .thread(json!({"cwd":workspace.path(),"model":gpt_model,
        "sandbox":"workspace-write","approvalPolicy":"never","historyMode":"paginated",
        "config":local_test_config}))
        .await;
    desktop
        .ok(
            "thread/settings/update",
            json!({"threadId":thread,"model":model,"effort":"low"}),
        )
        .await;
    desktop.turn(&thread,&model,"Use the shell tool to run `printf MLX_TOOL_OK`. You must actually run it. Then reply with the command output.").await;
    let completed = desktop.completed(&thread).await;
    assert_eq!(
        completed["params"]["turn"]["status"], "completed",
        "{completed}"
    );
    let command = desktop.history.iter().find(|message| {
        message["method"] == "item/completed"
            && message["params"]["threadId"] == thread
            && message["params"]["item"]["type"] == "commandExecution"
            && message["params"]["item"]["aggregatedOutput"]
                .as_str()
                .is_some_and(|s| s.contains("MLX_TOOL_OK"))
    });
    assert!(
        command.is_some(),
        "No real command execution returned MLX_TOOL_OK: {completed}"
    );
    assert!(
        desktop
            .history
            .iter()
            .any(|message| message["method"] == "item/agentMessage/delta"
                && message["params"]["threadId"] == thread),
        "No streamed answer delta"
    );
    eprintln!("MLX live: native shell execution and streaming passed");
    // This native Codex version creates the durable rollout on the first
    // turn; metadata writes to an empty native prewarm are not supported.
    desktop
        .ok(
            "thread/metadata/update",
            json!({"threadId":thread,"projectId":""}),
        )
        .await;
    // The post-restart turn below also verifies a real history-dependent follow-up.
    let interrupted = desktop.turn(&thread,&model,"Run the shell command `sleep 30; printf INTERRUPT_PROBE_DONE` now. Do not answer before it finishes.").await;
    let turn_id = interrupted["result"]["turn"]["id"].clone();
    desktop
        .until(|message| {
            message["method"] == "item/started"
                && message["params"]["threadId"] == thread
                && message["params"]["item"]["type"] == "commandExecution"
                && message["params"]["item"]["command"]
                    .as_str()
                    .is_some_and(|s| s.contains("sleep 30"))
        })
        .await;
    desktop
        .ok(
            "turn/interrupt",
            json!({"threadId":thread,"turnId":turn_id}),
        )
        .await;
    assert_eq!(
        desktop.completed(&thread).await["params"]["turn"]["status"],
        "interrupted"
    );
    eprintln!("MLX live: follow-up and native interruption passed");
    desktop._child.kill().await.unwrap();
    desktop._child.wait().await.unwrap();
    drop(desktop);
    let mut desktop =
        Desktop::connect_with_codex(&facade.socket, 0, &codex, Duration::from_secs(180)).await;
    let listed = desktop
        .ok("thread/list", json!({"cwd":workspace.path(),"limit":100}))
        .await;
    assert!(
        ids(&listed).contains(&thread),
        "Cold list lost the public prewarm identity: {listed}"
    );
    let resumed = desktop
        .ok(
            "thread/resume",
            json!({"threadId":thread,"modelProvider":"openai","excludeTurns":true,"config":local_test_config}),
        )
        .await;
    assert_eq!(resumed["thread"]["id"], thread);
    assert_eq!(resumed["thread"]["modelProvider"], PROVIDER);
    desktop
        .turn(
            &thread,
            &model,
            "Recall the first successful shell command's output. Reply with that marker only.",
        )
        .await;
    let resumed_turn = desktop.completed(&thread).await;
    assert_eq!(
        resumed_turn["params"]["turn"]["status"], "completed",
        "{resumed_turn}"
    );
    assert!(
        streamed_answer(&desktop, &resumed_turn).contains("MLX_TOOL_OK"),
        "{resumed_turn}"
    );
    let fork = desktop
        .ok(
            "thread/fork",
            json!({"threadId":thread,"excludeTurns":true}),
        )
        .await;
    let fork_id = fork["thread"]["id"].as_str().unwrap().to_owned();
    assert_eq!(fork["thread"]["forkedFromId"], thread, "{fork}");
    assert_eq!(fork["thread"]["modelProvider"], PROVIDER);
    eprintln!("MLX live: cold list/resume and native fork identity passed");
    let gpt = desktop.thread(json!({"cwd":workspace.path(),"model":gpt_model,
        "sandbox":"workspace-write","approvalPolicy":"never","config":{"model_reasoning_effort":"low"}})).await;
    let gpt_read = desktop.ok("thread/read", json!({"threadId":gpt})).await;
    assert_eq!(gpt_read["thread"]["modelProvider"], "openai");
    desktop
        .turn(
            &gpt,
            &gpt_model,
            "Reply with exactly GPT_ROUTE_OK. Do not use tools.",
        )
        .await;
    let gpt_turn = desktop.completed(&gpt).await;
    assert_eq!(
        gpt_turn["params"]["turn"]["status"], "completed",
        "{gpt_turn}"
    );
    assert!(
        streamed_answer(&desktop, &gpt_turn).contains("GPT_ROUTE_OK"),
        "{gpt_turn}"
    );
    eprintln!("MLX live: real GPT completion through the existing provider passed");
    for id in [fork_id, thread, gpt] {
        desktop.ok("thread/delete", json!({"threadId":id})).await;
    }
}

#[tokio::test]
async fn cua_repl_bridges_computer_and_browser_to_claude_and_acp() {
    let facade = Facade::start_with_local_acp().await;
    let cua_log = facade._state.path().join("cua.jsonl");
    let cua_log_str = cua_log.to_string_lossy().into_owned();
    let mut desktop = Desktop::connect_router_env(
        &facade.socket,
        0,
        env!("CARGO_BIN_EXE_fake-codex"),
        DEADLINE,
        false,
        &[],
        &[
            ("FAKE_CODEX_CUA", "1"),
            ("FAKE_CODEX_CUA_LOG", &cua_log_str),
        ],
    )
    .await;

    // Populate model picker so Claude & ACP models are known to the router.
    let _ = desktop.ok("model/list", json!({})).await;

    // 1) Claude thread: elicitation rewritten to visible threadId, multimodal image returned, turn_ended fired.
    let claude_thread = desktop
        .thread(json!({
            "cwd": facade._state.path(),
            "model": "opus",
            "sandbox": "workspace-write",
            "approvalPolicy": "on-request",
            "config": {"mcp_servers.cua_repl": {"enabled": true}}
        }))
        .await;
    desktop
        .turn(&claude_thread, "opus", "cua-call:elicit")
        .await;
    let elicitation = desktop
        .until(|m| m["method"] == "mcpServer/elicitation/request")
        .await;
    assert_eq!(
        elicitation["params"]["threadId"], claude_thread,
        "{elicitation}"
    );
    assert_eq!(
        elicitation["params"]["serverName"], "cua_repl",
        "{elicitation}"
    );
    desktop
        .send(json!({"id": elicitation["id"], "result": {"action": "accept", "content": {}}}))
        .await;
    let claude_done = desktop.completed(&claude_thread).await;
    assert_eq!(
        claude_done["params"]["turn"]["status"], "completed",
        "{claude_done}"
    );
    let claude_answer: Value =
        serde_json::from_str(&streamed_answer(&desktop, &claude_done)).unwrap();
    assert_eq!(claude_answer["result"]["isError"], false, "{claude_answer}");
    assert_eq!(
        claude_answer["result"]["content"][0]["text"],
        "cua approved: Chess.app"
    );
    assert_eq!(claude_answer["result"]["content"][1]["type"], "image");
    assert_eq!(
        claude_answer["result"]["content"][1]["mimeType"],
        "image/png"
    );
    assert_eq!(
        claude_answer["result"]["content"][1]["data"],
        "iVBORw0KGgo="
    );

    // 2) ACP thread: cua_repl tools are eagerly exposed on codex_desktop (without turn_ended),
    //    Antigravity toolSummary is tolerated, and multimodal result returns intact.
    let acp_thread = desktop
        .thread(json!({
            "cwd": facade._state.path(),
            "model": "fake-a",
            "sandbox": "danger-full-access",
            "approvalPolicy": "never"
        }))
        .await;
    desktop
        .turn(&acp_thread, "fake-a", "cua:await cua.getState();")
        .await;
    let acp_done = desktop.completed(&acp_thread).await;
    assert_eq!(
        acp_done["params"]["turn"]["status"], "completed",
        "{acp_done}"
    );
    let acp_answer: Value = serde_json::from_str(&streamed_answer(&desktop, &acp_done)).unwrap();
    assert_eq!(acp_answer["isError"], false, "{acp_answer}");
    assert!(
        acp_answer["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("await cua.getState();")),
        "{acp_answer}"
    );
    assert_eq!(acp_answer["content"][1]["type"], "image");
    assert_eq!(acp_answer["content"][1]["data"], "iVBORw0KGgo=");

    // 3) Prewarmed Codex thread adopted by Claude also gets cua_repl.
    let adopted = desktop
        .thread(json!({
            "cwd": facade._state.path(),
            "model": "gpt-fake",
            "sandbox": "workspace-write",
            "approvalPolicy": "on-request"
        }))
        .await;
    desktop
        .turn(&adopted, "opus", "cua-call:await cua.getBrowser();")
        .await;
    let adopted_done = desktop.completed(&adopted).await;
    assert_eq!(
        adopted_done["params"]["turn"]["status"], "completed",
        "{adopted_done}"
    );
    let adopted_answer: Value =
        serde_json::from_str(&streamed_answer(&desktop, &adopted_done)).unwrap();
    assert!(
        adopted_answer["result"]["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("await cua.getBrowser();")),
        "{adopted_answer}"
    );

    // Confirm turn_ended hooks fired for all 3 threads (allow brief async flush).
    let mut entries = Vec::new();
    for _ in 0..40 {
        let raw = std::fs::read_to_string(&cua_log).unwrap_or_default();
        entries = raw
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .collect();
        let ended_count = entries.iter().filter(|e| e["tool"] == "turn_ended").count();
        if ended_count >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let ended: Vec<&Value> = entries
        .iter()
        .filter(|e| e["tool"] == "turn_ended")
        .collect();
    assert!(
        ended.len() >= 3,
        "expected turn_ended for Claude, ACP, and adopted threads; got {entries:?}"
    );
    assert!(
        ended
            .iter()
            .all(|e| e["arguments"]["hook_event_name"] == "Stop"),
        "{ended:?}"
    );

    // Verify no ephemeral shadow thread/started notifications leaked to Desktop.
    assert!(
        !desktop.history.iter().any(|m| {
            m["method"] == "thread/started" && m["params"]["thread"]["ephemeral"] == json!(true)
        }),
        "ephemeral shadow thread leaked to desktop"
    );

    // Verify cua_repl calls render as native mcpToolCall items (not generic dynamicToolCall).
    assert!(
        desktop.history.iter().any(|m| {
            m["method"] == "item/completed"
                && m["params"]["item"]["type"] == "mcpToolCall"
                && m["params"]["item"]["server"] == "cua_repl"
                && m["params"]["item"]["tool"] == "js"
                && m["params"]["item"]["pluginId"] == "unified-computer-use@openai-bundled"
        }),
        "expected native mcpToolCall item for cua_repl"
    );

    for id in [claude_thread, acp_thread, adopted] {
        desktop.ok("thread/delete", json!({"threadId": id})).await;
    }
}

#[tokio::test]
async fn resuming_claude_attaches_cua_repl_tools() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;

    // First session without CUA creates and saves a Claude thread with no cua_repl tools.
    let mut legacy = Desktop::connect(&facade.socket, 0).await;
    let _ = legacy.ok("model/list", json!({})).await;
    let thread = legacy
        .thread(json!({
            "cwd": facade._state.path(),
            "model": "opus",
            "sandbox": "workspace-write",
            "approvalPolicy": "on-request"
        }))
        .await;
    legacy.turn(&thread, "opus", "hello").await;
    let done = legacy.completed(&thread).await;
    assert_eq!(done["params"]["turn"]["status"], "completed", "{done}");
    drop(legacy);

    // Second session with CUA enabled resumes the saved thread and immediately runs cua_repl__js.
    let mut desktop = Desktop::connect_router_env(
        &facade.socket,
        0,
        env!("CARGO_BIN_EXE_fake-codex"),
        DEADLINE,
        false,
        &[],
        &[("FAKE_CODEX_CUA", "1")],
    )
    .await;
    let _ = desktop.ok("model/list", json!({})).await;
    let _ = desktop
        .ok(
            "thread/resume",
            json!({"threadId": thread, "excludeTurns": true}),
        )
        .await;
    desktop
        .turn(&thread, "opus", "cua-call:await cua.getState();")
        .await;
    let resumed_done = desktop.completed(&thread).await;
    assert_eq!(
        resumed_done["params"]["turn"]["status"], "completed",
        "{resumed_done}"
    );
    let answer: Value = serde_json::from_str(&streamed_answer(&desktop, &resumed_done)).unwrap();
    assert_eq!(answer["result"]["isError"], false, "{answer}");
    assert!(
        answer["result"]["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("await cua.getState();")),
        "{answer}"
    );
    desktop
        .ok("thread/delete", json!({"threadId": thread}))
        .await;
}

#[tokio::test]
async fn desktop_delegation_rejects_stale_waits_and_unchanged_lists_without_losing_wakes() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({"model":"gpt-fake","approvalPolicy":"never"}))
        .await;
    // An old Codex conversation can still send an opt-out and both forms of wait.
    let replies = desktop.delegate(&parent, "gpt-fake", json!([
        {"tool":"spawn_agent","arguments":{"harness":"claude","model":"opus","message":"hang","notify_parent":false}},
        {"tool":"wait_agent","arguments":{"agent_id":"$agent","timeout_ms":60000}},
        {"tool":"wait_agent","arguments":{"agent_id":"$agent","timeout_ms":0}},
        {"tool":"list_agents","arguments":{}},
        {"tool":"list_agents","arguments":{}},
        {"tool":"spawn_agent","arguments":{"harness":"claude","model":"opus","message":"hang"}},
        {"tool":"list_agents","arguments":{}}
    ])).await;
    let first = result(&replies[0]);
    let child = first["agent_id"].as_str().unwrap();
    assert_eq!(first["notify_parent"], true);
    for i in [1, 2, 4] {
        assert_eq!(replies[i]["isError"], true, "{replies:?}");
        assert!(replies[i].to_string().contains("End your turn"));
    }
    assert_eq!(listed_agent(&replies[3], child)["status"], "running");
    assert_eq!(result(&replies[6])["agents"].as_array().unwrap().len(), 2);
    let check = desktop
        .delegate(
            &parent,
            "gpt-fake",
            json!([
                {"tool":"list_agents","arguments":{}},
                {"tool":"send_message","arguments":{"agent_id":child,"message":"finished review"}}
            ]),
        )
        .await;
    assert_eq!(result(&check[0])["agents"].as_array().unwrap().len(), 2);
    let report = desktop.collect(&parent, "gpt-fake", child).await;
    assert!(
        report["report"]
            .as_str()
            .unwrap()
            .contains("finished review")
    );
    let history = desktop
        .ok(
            "thread/read",
            json!({"threadId":parent,"includeTurns":true}),
        )
        .await;
    let calls: Vec<_> = history["thread"]["turns"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|t| t["items"].as_array().unwrap())
        .filter(|i| i["type"] == "collabAgentToolCall")
        .collect();
    assert!(calls.iter().all(|item| item["tool"] != "wait"));
    assert_eq!(
        calls
            .iter()
            .filter(|item| item["tool"] == "listAgents")
            .count(),
        4
    );
}

#[tokio::test]
async fn delegation_event_driven_parent_wake_and_blocked_request_visibility() {
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({
            "model": "gpt-fake",
            "cwd": facade._state.path(),
            "sandbox": "workspace-write",
            "approvalPolicy": "never",
            "approvalsReviewer": "auto_review"
        }))
        .await;
    // Parent spawns a child and ends its turn without polling wait_agent.
    desktop
        .turn(
            &parent,
            "gpt-fake",
            &script(json!([
                {"tool": "spawn_agent", "arguments": {
                    "harness": "claude",
                    "model": "opus",
                    "name": "Async Worker",
                    "message": "hang"
                }}
            ])),
        )
        .await;
    let first_parent_turn = desktop.completed(&parent).await;
    let child = result(&reports(&first_parent_turn)[0])["agent_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let child_resume = desktop
        .ok("thread/resume", json!({"threadId": child}))
        .await;
    let child_turn_id = child_resume["thread"]["turns"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    // Steer the running child to completion; router should wake the idle parent automatically.
    desktop
        .ok(
            "turn/steer",
            json!({
                "threadId": child,
                "expectedTurnId": child_turn_id,
                "input": [{"type": "text", "text": "finish async work", "text_elements": []}]
            }),
        )
        .await;
    let wake_turn = desktop.completed(&parent).await;
    assert_eq!(wake_turn["params"]["turn"]["status"], "completed");
    let wake_items = wake_turn["params"]["turn"]["items"].as_array().unwrap();
    assert!(
        !wake_items.iter().any(|item| item["type"] == "userMessage"),
        "parent wake turn must not expose synthetic userMessage, got: {wake_items:?}"
    );
    let wake_reply = streamed_answer(&desktop, &wake_turn);
    assert!(
        wake_reply.contains("Async Worker")
            && wake_reply.contains(&child)
            && wake_reply.contains("finished (completed)"),
        "expected compact completion wake turn on parent, got: {wake_reply}"
    );

    // Child blocked on approval surfaces `pending_request` via list_agents and
    // triggers a blocked-request wake when the parent is not waiting.
    let approval_parent = desktop
        .thread(json!({
            "model": "gpt-fake",
            "cwd": facade._state.path(),
            "approvalPolicy": "on-request",
            "approvalsReviewer": "user"
        }))
        .await;
    desktop
        .turn(
            &approval_parent,
            "gpt-fake",
            &script(json!([
                {"tool": "spawn_agent", "arguments": {
                    "harness": "claude",
                    "model": "opus",
                    "name": "Approval Worker",
                    "message": "tool"
                }}
            ])),
        )
        .await;
    let spawn_done = desktop.completed(&approval_parent).await;
    let approval_child = result(&reports(&spawn_done)[0])["agent_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let approval = desktop
        .until(|message| {
            message["method"] == "item/commandExecution/requestApproval"
                && message["params"]["threadId"] == approval_child
        })
        .await;
    let blocked_wake = desktop.completed(&approval_parent).await;
    let blocked_text = streamed_answer(&desktop, &blocked_wake);
    assert!(
        blocked_text.contains("Approval Worker")
            && blocked_text.contains(&approval_child)
            && blocked_text.contains("blocked on a approval request"),
        "expected blocked-request wake on parent, got: {blocked_text}"
    );
    // Clean up pending approval so the child completes cleanly.
    desktop
        .send(json!({"id": approval["id"], "result": {"decision": "decline"}}))
        .await;
    let _ = desktop.completed(&approval_child).await;

    // A Claude parent (backed by real `server.rs`, which emits userMessage items)
    // waking from a Codex child must swap the synthetic wake userMessage into a
    // native `subAgentActivity` item on both live completion and `thread/read`.
    let claude_parent = desktop
        .thread(json!({
            "model": "opus",
            "cwd": facade._state.path(),
            "sandboxPolicy": {
                "type": "workspaceWrite",
                "writableRoots": [],
                "networkAccess": false,
                "excludeTmpdirEnvVar": false,
                "excludeSlashTmp": false
            },
            "approvalPolicy": "never",
            "approvalsReviewer": "auto_review"
        }))
        .await;
    desktop
        .turn(
            &claude_parent,
            "opus",
            &script(json!([
                {"tool": "spawn_agent", "arguments": {
                    "harness": "codex",
                    "model": "gpt-fake",
                    "name": "Codex Reviewer",
                    "message": "slow"
                }}
            ])),
        )
        .await;
    let claude_spawn_turn = desktop.completed(&claude_parent).await;
    let codex_child = result(&reports(&claude_spawn_turn)[0])["agent_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let claude_wake_turn = desktop.completed(&claude_parent).await;
    let claude_wake_items = claude_wake_turn["params"]["turn"]["items"]
        .as_array()
        .unwrap();
    assert!(
        !claude_wake_items
            .iter()
            .any(|item| item["type"] == "userMessage"),
        "wake turn should swap synthetic userMessage to subAgentActivity, got: {claude_wake_items:?}"
    );
    let live_activity = claude_wake_items
        .iter()
        .find(|item| item["type"] == "subAgentActivity")
        .expect("wake turn should contain native subAgentActivity item");
    assert_eq!(live_activity["agentThreadId"], codex_child);
    assert_eq!(live_activity["agentPath"], "/root/Codex Reviewer");
    assert_eq!(live_activity["kind"], "completed");

    let read_parent = desktop
        .ok(
            "thread/read",
            json!({"threadId": claude_parent, "includeTurns": true}),
        )
        .await;
    let read_wake_items = read_parent["thread"]["turns"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["items"]
        .as_array()
        .unwrap();
    assert!(
        !read_wake_items
            .iter()
            .any(|item| item["type"] == "userMessage"),
        "thread/read should swap wake userMessage to subAgentActivity, got: {read_wake_items:?}"
    );
    let read_activity = read_wake_items
        .iter()
        .find(|item| item["type"] == "subAgentActivity")
        .expect("thread/read wake turn should contain native subAgentActivity item");
    assert_eq!(read_activity["id"], live_activity["id"]);
    assert_eq!(read_activity["agentThreadId"], codex_child);
    assert_eq!(read_activity["agentPath"], "/root/Codex Reviewer");
    assert_eq!(read_activity["kind"], "completed");
}

fn init_git_repo(path: &Path) {
    for args in [
        vec!["init"],
        vec!["config", "user.email", "test@example.com"],
        vec!["config", "user.name", "Test User"],
    ] {
        assert!(
            std::process::Command::new("git")
                .arg("-C")
                .arg(path)
                .args(&args)
                .status()
                .unwrap()
                .success()
        );
    }
    std::fs::write(path.join("README.md"), "repo\n").unwrap();
    for args in [vec!["add", "."], vec!["commit", "-m", "initial"]] {
        assert!(
            std::process::Command::new("git")
                .arg("-C")
                .arg(path)
                .args(&args)
                .status()
                .unwrap()
                .success()
        );
    }
}

#[tokio::test]
async fn delegation_capabilities_narrowing_idempotency_and_worktree_lifecycle() {
    let repo_dir = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());

    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({
            "model": "opus",
            "cwd": repo_dir.path(),
            "sandbox": "danger-full-access",
            "approvalPolicy": "never",
            "approvalsReviewer": "user"
        }))
        .await;
    let actions = json!([
        {"tool": "list_capabilities", "arguments": {}},
        {"tool": "spawn_agent", "arguments": {
            "harness": "codex",
            "model": "gpt-fake",
            "name": "Readonly Reviewer",
            "message": "review code",
            "sandbox": "read-only",
            "approval_policy": "on-request",
            "idempotency_key": "review-key-1"
        }},
        {"tool": "spawn_agent", "arguments": {
            "harness": "codex",
            "model": "gpt-fake",
            "name": "Readonly Reviewer",
            "message": "review code",
            "sandbox": "read-only",
            "approval_policy": "on-request",
            "idempotency_key": "review-key-1"
        }},
    ]);
    let tool_reports = desktop.delegate(&parent, "opus", actions).await;

    // 0: list_capabilities
    let caps = result(&tool_reports[0]);
    let harnesses = caps["harnesses"].as_array().unwrap();
    assert!(harnesses.iter().any(|h| h["harness"] == "codex"));
    assert!(harnesses.iter().any(|h| h["harness"] == "claude"));
    let claude_entry = harnesses.iter().find(|h| h["harness"] == "claude").unwrap();
    assert_eq!(claude_entry["models"][0]["provider"], "anthropic");
    assert!(claude_entry["pacing"]["remaining"].as_u64().is_some());
    assert_eq!(caps["caller_ceiling"]["sandbox"], "danger-full-access");

    // 1 & 2: idempotency deduplication + narrowed permissions
    let reviewer_first = result(&tool_reports[1]);
    let reviewer_second = result(&tool_reports[2]);
    let reviewer_id = reviewer_first["agent_id"].as_str().unwrap().to_owned();
    assert_eq!(reviewer_second["agent_id"], reviewer_id);
    assert_eq!(reviewer_second["deduplicated"], true);
    desktop.completion_wakes(&parent, &[&reviewer_id]).await;
    desktop.delegate(&parent, "opus", json!([
        {"tool":"followup_task","arguments":{"agent_id":reviewer_id,"message":"second review"}}
    ])).await;
    let review = desktop.collect(&parent, "opus", &reviewer_id).await;
    let reviewer_resumed = desktop
        .ok("thread/resume", json!({"threadId": reviewer_id}))
        .await;
    assert_eq!(reviewer_resumed["sandbox"]["type"], "readOnly");
    assert_eq!(reviewer_resumed["approvalPolicy"], "on-request");
    assert!(review["report"].as_str().unwrap().contains("second review"));
    // Retrying the original spawn's idempotency_key after a follow-up must still deduplicate.
    desktop
        .turn(
            &parent,
            "opus",
            &script(json!([
                {"tool": "spawn_agent", "arguments": {
                    "harness": "codex",
                    "model": "gpt-fake",
                    "name": "Readonly Reviewer",
                    "message": "duplicate after followup",
                    "sandbox": "read-only",
                    "approval_policy": "on-request",
                    "idempotency_key": "review-key-1"
                }}
            ])),
        )
        .await;
    let retry_after_followup = desktop.completed(&parent).await;
    let retry_result = result(&reports(&retry_after_followup)[0]);
    assert_eq!(retry_result["agent_id"], reviewer_id);
    assert_eq!(retry_result["deduplicated"], true);

    // Isolated worktree child + follow-up + async clean removal on delete
    let worktree = desktop
        .delegate(
            &parent,
            "opus",
            json!([
                {"tool": "spawn_agent", "arguments": {
                    "harness": "claude",
                    "model": "opus",
                    "name": "Worktree Coder",
                    "message": "isolated edit",
                    "sandbox": "workspace-write",
                    "isolation": "worktree"
                }},
            ]),
        )
        .await;
    let wt_spawn = result(&worktree[0]);
    let wt_id = wt_spawn["agent_id"].as_str().unwrap().to_owned();
    desktop.completion_wakes(&parent, &[&wt_id]).await;
    desktop.delegate(&parent, "opus", json!([
        {"tool":"followup_task","arguments":{"agent_id":wt_id,"message":"followup in worktree"}}
    ])).await;
    let followup = desktop.collect(&parent, "opus", &wt_id).await;
    let wt_path = std::path::PathBuf::from(wt_spawn["worktree_path"].as_str().unwrap());
    assert!(wt_path.exists(), "worktree should exist at {wt_path:?}");
    assert_ne!(
        std::fs::canonicalize(&wt_path).unwrap(),
        std::fs::canonicalize(repo_dir.path()).unwrap()
    );
    assert!(
        followup["report"]
            .as_str()
            .unwrap()
            .contains("followup in worktree")
    );
    desktop
        .ok("thread/delete", json!({"threadId": wt_id}))
        .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while wt_path.exists() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !wt_path.exists(),
        "deleting pristine worktree child should remove its worktree directory asynchronously"
    );

    // Dirty worktree MUST be preserved when its thread is deleted (never --force wiped).
    desktop
        .turn(
            &parent,
            "opus",
            &script(json!([
                {"tool": "spawn_agent", "arguments": {
                    "harness": "claude",
                    "model": "opus",
                    "name": "Dirty Coder",
                    "message": "edit file",
                    "sandbox": "workspace-write",
                    "isolation": "worktree"
                }}
            ])),
        )
        .await;
    let dirty_done = desktop.completed(&parent).await;
    let dirty_reports = reports(&dirty_done);
    let dirty_id = result(&dirty_reports[0])["agent_id"]
        .as_str()
        .unwrap()
        .to_owned();
    desktop.completion_wakes(&parent, &[&dirty_id]).await;
    let dirty_path =
        std::path::PathBuf::from(result(&dirty_reports[0])["worktree_path"].as_str().unwrap());
    std::fs::write(dirty_path.join("uncommitted.txt"), "valuable work\n").unwrap();
    desktop
        .ok("thread/delete", json!({"threadId": dirty_id}))
        .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        dirty_path.join("uncommitted.txt").exists(),
        "deleting a thread with uncommitted work must preserve its worktree"
    );

    // Narrow parent cannot escalate sandbox or approval_policy.
    let ws_parent = desktop
        .thread(json!({
            "model": "gpt-fake",
            "cwd": repo_dir.path(),
            "sandbox": "workspace-write",
            "approvalPolicy": "on-request",
            "approvalsReviewer": "user"
        }))
        .await;
    desktop
        .turn(
            &ws_parent,
            "gpt-fake",
            &script(json!([
                {"tool": "spawn_agent", "arguments": {
                    "harness": "claude",
                    "model": "opus",
                    "message": "escalate sandbox",
                    "sandbox": "danger-full-access"
                }},
                {"tool": "spawn_agent", "arguments": {
                    "harness": "claude",
                    "model": "opus",
                    "message": "escalate approval",
                    "approval_policy": "never"
                }}
            ])),
        )
        .await;
    let esc_completed = desktop.completed(&ws_parent).await;
    let esc_reports = reports(&esc_completed);
    assert_eq!(esc_reports[0]["isError"], true);
    assert_eq!(esc_reports[1]["isError"], true);
}

#[tokio::test]
async fn delegation_v0209_catalog_migrates_and_dedicated_acp_discovery_roundtrips() {
    // Part 1: Seed a persisted Claude thread with the frozen literal v0.20.9
    // 6-tool catalog, restart BOTH the facade and Desktop router so nothing is
    // cached in memory, and verify `claudex/delegation/attach` migrates it.
    let state = tempfile::tempdir().unwrap();
    let socket = state.path().join("f.sock");
    let mut facade_child = Facade::launch_with_model(
        &state,
        &socket,
        env!("CARGO_BIN_EXE_fake-claude"),
        "fake-claude",
    )
    .await;
    let mut desktop = Desktop::connect(&socket, 0).await;

    let v0209_spec = claude_codex_server::delegation::previous_dynamic_specs()
        .into_iter()
        .find(|spec| {
            let tools = spec["tools"].as_array().unwrap();
            spec["name"] == claude_codex_server::delegation::NAMESPACE
                && tools.len() == 6
                && tools.iter().any(|tool| {
                    tool["name"] == "spawn_agent"
                        && tool["inputSchema"]["properties"]["effort"]["enum"]
                            .as_array()
                            .is_some_and(|efforts| efforts.contains(&json!("persistent")))
                })
        })
        .expect("v0.20.9 six-tool catalog with persistent effort");
    let thread = desktop
        .thread(json!({
            "model": "opus",
            "cwd": state.path(),
            "approvalPolicy": "never",
            "approvalsReviewer": "user"
        }))
        .await;
    let initial = desktop
        .ok("thread/resume", json!({"threadId": thread}))
        .await;
    let record_path = initial["thread"]["path"].as_str().unwrap().to_owned();

    // Shut down BOTH Desktop router and facade before overwriting the persisted
    // record so the restarted facade genuinely loads the 6-tool v0.20.9 catalog.
    drop(desktop);
    let _ = facade_child.kill().await;
    let _ = facade_child.wait().await;
    let _ = std::fs::remove_file(&socket);

    let mut saved: Value = serde_json::from_slice(&std::fs::read(&record_path).unwrap()).unwrap();
    let legacy_tools = claude_codex_server::dynamic_tools::parse(&json!([v0209_spec])).unwrap();
    assert_eq!(legacy_tools.len(), 6);
    saved["settings"]["dynamic_tools"] = json!(legacy_tools);
    std::fs::write(&record_path, serde_json::to_vec(&saved).unwrap()).unwrap();

    let _restarted_facade = Facade::launch_with_model(
        &state,
        &socket,
        env!("CARGO_BIN_EXE_fake-claude"),
        "fake-claude",
    )
    .await;
    let mut desktop = Desktop::connect(&socket, 0).await;
    desktop
        .ok("thread/resume", json!({"threadId": thread}))
        .await;
    let current = claude_codex_server::dynamic_tools::parse(&json!([
        claude_codex_server::delegation::dynamic_spec()
    ]))
    .unwrap();
    let expected = json!(current);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let updated: Value = serde_json::from_slice(&std::fs::read(&record_path).unwrap()).unwrap();
        if updated["settings"]["dynamic_tools"] == expected {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "v0.20.9 catalog was not migrated to the current Desktop catalog: {updated}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    drop(desktop);

    // Part 2: Real ACP discovery -> spawn round-trip: `list_capabilities`
    // advertises the configured ACP model, and `spawn_agent` succeeds with that
    // discovered model ID.
    let acp_facade = Facade::start_with_acp(|root| Facade::fake_acp(root, "agy")).await;
    let mut acp_desktop = Desktop::connect(&acp_facade.socket, 0).await;
    let parent = acp_desktop
        .thread(json!({
            "model": "gpt-fake",
            "cwd": acp_facade._state.path(),
            "sandbox": "danger-full-access",
            "approvalPolicy": "never",
            "approvalsReviewer": "user"
        }))
        .await;
    acp_desktop
        .turn(
            &parent,
            "gpt-fake",
            &script(json!([
                {"tool": "list_capabilities", "arguments": {"harness": "acp"}}
            ])),
        )
        .await;
    let caps_done = acp_desktop.completed(&parent).await;
    let caps = result(&reports(&caps_done)[0]);
    let acp_entry = caps["harnesses"]
        .as_array()
        .expect("harnesses array")
        .iter()
        .find(|entry| entry["harness"] == "acp")
        .expect("acp harness entry");
    let acp_models = acp_entry["models"].as_array().expect("acp models array");
    assert!(
        !acp_models.is_empty(),
        "list_capabilities must advertise configured ACP models: {caps}"
    );
    let discovered_model = acp_models[0]["id"].as_str().unwrap().to_owned();
    acp_desktop
        .turn(
            &parent,
            "gpt-fake",
            &script(json!([
                {"tool": "spawn_agent", "arguments": {
                    "harness": "acp",
                    "model": discovered_model,
                    "message": "history"
                }}
            ])),
        )
        .await;
    let spawn_done = acp_desktop.completed(&parent).await;
    let spawn_reports = reports(&spawn_done);
    assert_ne!(spawn_reports[0]["isError"], true, "{spawn_reports:?}");
    assert_eq!(
        acp_desktop
            .collect(
                &parent,
                "gpt-fake",
                result(&spawn_reports[0])["agent_id"].as_str().unwrap()
            )
            .await["status"],
        "completed"
    );
}

#[tokio::test]
async fn delegation_interrupted_parent_preserves_dirty_worktree_and_does_not_restart() {
    let repo_dir = tempfile::tempdir().unwrap();
    init_git_repo(repo_dir.path());
    let facade = Facade::start(env!("CARGO_BIN_EXE_fake-claude")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let parent = desktop
        .thread(json!({
            "model": "gpt-fake",
            "cwd": repo_dir.path(),
            "sandbox": "workspace-write",
            "approvalPolicy": "never",
            "approvalsReviewer": "auto_review"
        }))
        .await;
    let started = desktop
        .turn(
            &parent,
            "gpt-fake",
            &script(json!([
                {"tool": "spawn_agent", "arguments": {
                    "harness": "claude",
                    "model": "opus",
                    "name": "Hanging Worktree Worker",
                    "message": "hang",
                    "isolation": "worktree"
                }},
                {"hold_turn":true}
            ])),
        )
        .await;
    let parent_turn_id = started["result"]["turn"]["id"].as_str().unwrap().to_owned();
    let child_started = desktop
        .until(|m| {
            m["method"] == "thread/started" && m["params"]["thread"]["parentThreadId"] == parent
        })
        .await;
    let child_id = child_started["params"]["thread"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let child_cwd = std::path::PathBuf::from(
        child_started["params"]["thread"]["cwd"]
            .as_str()
            .expect("worktree child cwd"),
    );
    // Simulate files written by the child in its isolated worktree while running.
    std::fs::write(child_cwd.join("in-progress.txt"), "do not wipe\n").unwrap();

    // Interrupt the parent; both parent and child should stop, the worktree
    // edits MUST survive, and the parent must NOT be auto-restarted.
    desktop
        .ok(
            "turn/interrupt",
            json!({"threadId": parent, "turnId": parent_turn_id}),
        )
        .await;
    let _ = desktop.completed(&parent).await;
    let _ = desktop.completed(&child_id).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        child_cwd.join("in-progress.txt").exists(),
        "interrupting parent must never force-delete child worktree files"
    );
    let parent_read = desktop
        .ok(
            "thread/read",
            json!({"threadId": parent, "includeTurns": true}),
        )
        .await;
    assert_eq!(
        parent_read["thread"]["turns"].as_array().unwrap().len(),
        1,
        "interrupted parent must not be restarted by child interruption: {parent_read}"
    );
}

#[tokio::test]
async fn acp_queue_auto_resumes_and_attaches_delegation_tools_on_start() {
    let facade = Facade::start_with_acp(|root| Facade::fake_acp(root, "agy")).await;
    let mut desktop = Desktop::connect(&facade.socket, 0).await;
    let acp_socket_path = claude_codex_server::local_acp::LocalAcp::socket(facade._state.path());
    async fn direct_rpc(
        socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::UnixStream>,
        id: i64,
        method: &str,
        params: Value,
    ) -> Value {
        use tokio_tungstenite::tungstenite::Message;
        socket
            .send(Message::Text(
                json!({"id":id,"method":method,"params":params})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        loop {
            let msg = tokio::time::timeout(DEADLINE, socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Message::Text(text) = msg else { continue };
            let value: Value = serde_json::from_str(&text).unwrap();
            if value["id"] == id {
                assert!(value.get("error").is_none(), "{value}");
                return value["result"].clone();
            }
        }
    }

    let delegate_prompt = format!(
        "delegate:{}",
        json!([
            {"tool":"spawn_agent","arguments":{"harness":"codex","model":"gpt-fake","message":"from queued acp"}}
        ])
    );

    // 1. Unloaded idle ACP thread: thread/queue/{add,update,start} without a prior
    // thread/resume must auto-resume the thread and attach comradex_agents before start.
    let stream = tokio::net::UnixStream::connect(&acp_socket_path)
        .await
        .unwrap();
    let (mut socket, _) = tokio_tungstenite::client_async("ws://localhost/", stream)
        .await
        .unwrap();
    direct_rpc(
        &mut socket,
        1,
        "initialize",
        json!({"clientInfo":{"name":"legacy-acp-queue","version":"1"}}),
    )
    .await;
    let unloaded = direct_rpc(
        &mut socket,
        2,
        "thread/start",
        json!({"model":"fake-b","cwd":facade._state.path(),"sandbox":"danger-full-access",
            "approvalPolicy":"never","approvalsReviewer":"user"}),
    )
    .await["thread"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let _ = socket.close(None).await;

    let added = desktop
        .ok(
            "thread/queue/add",
            json!({
                "threadId": unloaded,
                "clientUserMessageId": "router-acp-q1",
                "input": [{"type": "text", "text": "initial draft", "text_elements": []}],
                "responsesapiClientMetadata": {"origin": "composer"}
            }),
        )
        .await["queuedSubmission"]
        .clone();
    desktop
        .ok(
            "thread/queue/update",
            json!({
                "threadId": unloaded,
                "queuedSubmissionId": added["id"],
                "input": [{"type": "text", "text": delegate_prompt, "text_elements": []}],
                "responsesapiClientMetadata": {"origin": "composer-edit"}
            }),
        )
        .await;
    desktop
        .ok("thread/queue/start", json!({"threadId": unloaded}))
        .await;
    let unloaded_done = desktop.completed(&unloaded).await;
    assert_eq!(
        unloaded_done["params"]["turn"]["status"], "completed",
        "{unloaded_done}"
    );
    let unloaded_reply = unloaded_done["params"]["turn"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "agentMessage")
        .and_then(|item| item["text"].as_str())
        .unwrap();
    let unloaded_results: Vec<Value> =
        serde_json::from_str(unloaded_reply.strip_prefix("DELEGATE_RESULTS:").unwrap()).unwrap();
    desktop
        .completion_wakes(
            &unloaded,
            &[result(&unloaded_results[0])["agent_id"].as_str().unwrap()],
        )
        .await;

    // 2. Active ACP thread resumed via thread/resume (which defers delegation attach):
    // starting the queued follow-up after the active turn ends must attach comradex_agents.
    let stream = tokio::net::UnixStream::connect(&acp_socket_path)
        .await
        .unwrap();
    let (mut socket, _) = tokio_tungstenite::client_async("ws://localhost/", stream)
        .await
        .unwrap();
    direct_rpc(
        &mut socket,
        1,
        "initialize",
        json!({"clientInfo":{"name":"legacy-acp-active","version":"1"}}),
    )
    .await;
    let active_thread = direct_rpc(
        &mut socket,
        2,
        "thread/start",
        json!({"model":"fake-b","cwd":facade._state.path(),"sandbox":"danger-full-access",
            "approvalPolicy":"never","approvalsReviewer":"user"}),
    )
    .await["thread"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let active_turn = direct_rpc(
        &mut socket,
        3,
        "turn/start",
        json!({"threadId": active_thread,
            "input":[{"type":"text","text":"slow","text_elements":[]}]}),
    )
    .await["turn"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let _ = socket.close(None).await;

    let resumed = desktop
        .ok("thread/resume", json!({"threadId": active_thread}))
        .await;
    assert_eq!(resumed["thread"]["status"]["type"], "active", "{resumed}");
    desktop
        .ok(
            "thread/queue/add",
            json!({
                "threadId": active_thread,
                "clientUserMessageId": "router-acp-q2",
                "input": [{"type": "text", "text": delegate_prompt, "text_elements": []}]
            }),
        )
        .await;
    desktop
        .ok(
            "turn/interrupt",
            json!({"threadId": active_thread, "turnId": active_turn}),
        )
        .await;
    let interrupted = desktop.completed(&active_thread).await;
    assert_eq!(
        interrupted["params"]["turn"]["status"], "interrupted",
        "{interrupted}"
    );

    desktop
        .ok("thread/queue/start", json!({"threadId": active_thread}))
        .await;
    let queued_done = desktop.completed(&active_thread).await;
    assert_eq!(
        queued_done["params"]["turn"]["status"], "completed",
        "{queued_done}"
    );
    let queued_reply = queued_done["params"]["turn"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "agentMessage")
        .and_then(|item| item["text"].as_str())
        .unwrap();
    let queued_results: Vec<Value> =
        serde_json::from_str(queued_reply.strip_prefix("DELEGATE_RESULTS:").unwrap()).unwrap();
    desktop
        .completion_wakes(
            &active_thread,
            &[result(&queued_results[0])["agent_id"].as_str().unwrap()],
        )
        .await;
}
