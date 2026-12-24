//! Agents started by sessions outside Codex Desktop, through the real daemon
//! and the stdio command that Claude Code and Antigravity launch.
use super::*;

const TASKS: &str = "io.modelcontextprotocol/tasks";

struct Daemon {
    root: tempfile::TempDir,
    process: Child,
}

impl Daemon {
    async fn start() -> Self {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let path = root.path();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::create_dir(path.join("project")).unwrap();
        let relay = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = relay.local_addr().unwrap();
        std::fs::write(
            path.join("comradex.toml"),
            format!(
                r#"
                [proxy]
                installation_secret = "agents-fixture-installation"
                affinity_key = "agents-fixture-affinity-at-least-32"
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
                json!(env!("CARGO_BIN_EXE_fake-claude")),
                json!(env!("CARGO_BIN_EXE_fake-codex")),
                json!(path.join("codex-home"))
            ),
        )
        .unwrap();
        drop(relay);
        let process = Self::serve(path).await;
        Self { root, process }
    }

    async fn serve(path: &Path) -> Child {
        let child = Command::new(env!("CARGO_BIN_EXE_comradex"))
            .arg("--config")
            .arg(path.join("comradex.toml"))
            .arg("serve")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let socket = claude_codex_server::agent_host::socket(path);
        tokio::time::timeout(DEADLINE, async {
            while tokio::net::UnixStream::connect(&socket).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("daemon should accept agent sessions");
        child
    }

    async fn restart(&mut self) {
        assert_eq!(
            unsafe { libc::kill(self.process.id().unwrap() as _, libc::SIGTERM) },
            0
        );
        assert!(
            tokio::time::timeout(DEADLINE, self.process.wait())
                .await
                .expect("daemon should stop while agents run")
                .unwrap()
                .success()
        );
        self.process = Self::serve(self.root.path()).await;
    }

    fn session(&self, id: &str, entrypoint: &str, args: &[&str]) -> Session {
        let mut child = Command::new(env!("CARGO_BIN_EXE_comradex"))
            .arg("--config")
            .arg(self.root.path().join("comradex.toml"))
            .arg("agents-mcp")
            .args(args)
            .env("CLAUDE_PROJECT_DIR", self.root.path().join("project"))
            .env("CLAUDE_CODE_SESSION_ID", id)
            .env("CLAUDE_CODE_ENTRYPOINT", entrypoint)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Session {
            input: child.stdin.take().unwrap(),
            output: BufReader::new(child.stdout.take().unwrap()).lines(),
            _child: child,
            serial: 0,
            meta: json!({
                "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                "io.modelcontextprotocol/clientCapabilities":{
                    "elicitation":{"form":{}},"extensions":{TASKS:{}}}
            }),
        }
    }
}

struct Session {
    _child: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
    serial: u64,
    meta: Value,
}

impl Session {
    async fn send(&mut self, message: Value) {
        self.input
            .write_all(format!("{message}\n").as_bytes())
            .await
            .unwrap();
    }

    async fn next(&mut self) -> Value {
        let line = tokio::time::timeout(DEADLINE, self.output.next_line())
            .await
            .expect("agent server should answer")
            .unwrap()
            .expect("agent server should stay open");
        serde_json::from_str(&line).unwrap()
    }

    async fn start(&mut self, method: &str, mut params: Value) -> u64 {
        self.serial += 1;
        if !self.meta.is_null() {
            params["_meta"] = self.meta.clone();
        }
        let id = self.serial;
        self.send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .await;
        id
    }

    async fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.start(method, params).await;
        loop {
            let message = self.next().await;
            if message["id"] == id && message.get("method").is_none() {
                return message;
            }
        }
    }

    async fn call(&mut self, name: &str, arguments: Value) -> Value {
        let reply = self
            .request("tools/call", json!({"name":name,"arguments":arguments}))
            .await;
        assert!(reply.get("error").is_none(), "{reply}");
        reply["result"].clone()
    }

    /// Start work and return its task ID.
    async fn task(&mut self, name: &str, arguments: Value) -> String {
        let result = self.call(name, arguments).await;
        assert_eq!(result["resultType"], "task", "{result}");
        assert_eq!(result["status"], "working", "{result}");
        result["taskId"].as_str().unwrap().to_owned()
    }

    async fn until(&mut self, task: &str, status: &str) -> Value {
        let deadline = tokio::time::Instant::now() + DEADLINE;
        loop {
            let reply = self.request("tasks/get", json!({"taskId":task})).await;
            let view = &reply["result"];
            if view["status"] == status {
                return view.clone();
            }
            assert!(
                ["working", "input_required"].contains(&view["status"].as_str().unwrap_or(""))
                    && tokio::time::Instant::now() < deadline,
                "waiting for {status}: {reply}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn text(result: &Value) -> &str {
    result["content"][0]["text"].as_str().unwrap()
}

fn spawn(name: &str, message: &str) -> Value {
    json!({"name":name,"harness":"codex","model":"gpt-fake","message":message})
}

#[tokio::test]
async fn outside_sessions_run_agents_as_tasks() {
    let mut daemon = Daemon::start().await;
    let mut claude = daemon.session("session-a", "cli", &[]);
    let found = claude.request("server/discover", json!({})).await;
    assert_eq!(found["result"]["supportedVersions"], json!(["2026-07-28"]));
    let listed = claude.request("tools/list", json!({})).await;
    let tools = listed["result"]["tools"].as_array().unwrap();
    let tool = |name: &str| tools.iter().find(|tool| tool["name"] == name).unwrap();
    assert!(
        tool("spawn_agent")["inputSchema"]["required"]
            .as_array()
            .unwrap()
            .contains(&json!("name"))
    );
    tool("read_agent");

    // The parent can read and steer running work by the name it chose.
    let first = claude.task("spawn_agent", spawn("scout", "hang")).await;
    assert!(first.starts_with("scout."), "{first}");
    let duplicate = claude.call("spawn_agent", spawn("scout", "again")).await;
    assert_eq!(duplicate["isError"], true, "{duplicate}");
    let id = first.split('.').nth(1).unwrap();
    let confusing = claude.call("spawn_agent", spawn(id, "again")).await;
    assert_eq!(confusing["isError"], true, "{confusing}");
    let running = result(&claude.call("read_agent", json!({"agent_id":"scout"})).await);
    assert_eq!(running["status"], "running", "{running}");
    let steer = json!({"agent_id":"scout","message":"look left"});
    claude.call("send_message", steer).await;
    let done = claude.until(&first, "completed").await;
    assert_eq!(text(&done["result"]), "Codex steered: look left");
    let read = result(
        &claude
            .call("read_agent", json!({"agent_id":"scout","after":0}))
            .await,
    );
    assert!(read.to_string().contains("look left"), "{read}");

    // A question reaches the person and only their answer lets it through.
    let ask = json!({"agent_id":"scout","message":"permission"});
    let second = claude.task("followup_task", ask.clone()).await;
    let waiting = claude.until(&second, "input_required").await;
    let requests = waiting["inputRequests"].as_object().unwrap();
    let (key, request) = requests.iter().next().unwrap();
    assert_eq!(request["method"], "elicitation/create");
    let message = request["params"]["message"].as_str().unwrap();
    assert!(
        message.contains("scout") && message.contains("printf fixture"),
        "{message}"
    );
    let answer = json!({"taskId":second,"inputResponses":{key.as_str():{
        "action":"accept","content":{"decision":"Allow once"}}}});
    claude.request("tasks/update", answer).await;
    let done = claude.until(&second, "completed").await;
    assert_eq!(text(&done["result"]), "Native Codex approved");

    // The desktop app cancels tasks that ask, so the request is declined, the
    // agent carries on, and the parent learns what was declined.
    let mut desktop = daemon.session("session-a", "claude-desktop", &[]);
    let third = desktop.task("followup_task", ask.clone()).await;
    let done = desktop.until(&third, "completed").await;
    let report = text(&done["result"]);
    assert!(
        report.starts_with("Native Codex denied") && report.contains("run printf fixture"),
        "{report}"
    );

    // Stopping a task keeps the agent.
    let hang = json!({"agent_id":"scout","message":"hang"});
    let fourth = claude.task("followup_task", hang.clone()).await;
    claude
        .request("tasks/cancel", json!({"taskId":fourth}))
        .await;
    claude.until(&fourth, "cancelled").await;
    let again = json!({"agent_id":"scout","message":"resume"});
    let fifth = claude.task("followup_task", again).await;
    let done = claude.until(&fifth, "completed").await;
    assert_eq!(text(&done["result"]), "Codex: resume");

    // An agent's own agent asks through the task that started it all.
    let nested = |wait: bool| {
        let mut actions = vec![json!({"tool":"spawn_agent","arguments":{
            "harness":"codex","model":"gpt-fake","message":"permission"}})];
        if wait {
            actions.push(json!({"tool":"wait_agent","arguments":{"agent_id":"$agent"}}));
        }
        format!("delegate-script:{}", json!(actions))
    };
    let task = claude
        .task("spawn_agent", spawn("lead", &nested(true)))
        .await;
    let waiting = claude.until(&task, "input_required").await;
    let key = waiting["inputRequests"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    let answer = json!({"taskId":task,"inputResponses":{key.as_str():{
        "action":"accept","content":{"decision":"Allow once"}}}});
    claude.request("tasks/update", answer).await;
    let done = claude.until(&task, "completed").await;
    assert!(
        text(&done["result"]).contains("Native Codex approved"),
        "{done}"
    );
    // If that task ends first, the question is declined, never left hanging.
    let task = claude
        .task("spawn_agent", spawn("hasty", &nested(false)))
        .await;
    claude.until(&task, "completed").await;
    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        let listed = result(&claude.call("list_agents", json!({})).await);
        let denied = listed["agents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|agent| agent["report"] == "Native Codex denied");
        if denied {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{listed}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Another session sees none of it.
    let mut other = daemon.session("session-b", "cli", &[]);
    let listed = result(&other.call("list_agents", json!({})).await);
    assert_eq!(listed["agents"], json!([]));
    let foreign = other.request("tasks/get", json!({"taskId":fifth})).await;
    assert_eq!(foreign["error"]["code"], -32602, "{foreign}");
    let foreign = other.call("read_agent", json!({"agent_id":"scout"})).await;
    assert_eq!(foreign["isError"], true, "{foreign}");

    // The configured ceiling holds, whatever the model asks for.
    let mut wide = spawn("wide", "hello");
    wide["sandbox"] = json!("danger-full-access");
    let refused = other.call("spawn_agent", wide).await;
    assert!(text(&refused).contains("broader than parent"), "{refused}");
    let mut unasked = spawn("unasked", "hello");
    unasked["approval_policy"] = json!("never");
    let refused = other.call("spawn_agent", unasked).await;
    assert_eq!(refused["isError"], true, "{refused}");

    // Claude agents work the same way.
    let mut agent = spawn("reviewer", "hello");
    agent["harness"] = json!("claude");
    agent["model"] = json!("opus");
    let task = other.task("spawn_agent", agent).await;
    let done = other.until(&task, "completed").await;
    assert!(
        text(&done["result"]).contains("hello"),
        "{}",
        done["result"]
    );

    // A client without tasks gets the agent at once and waits for it.
    other.meta["io.modelcontextprotocol/clientCapabilities"]["extensions"] = json!({});
    let started = other.call("spawn_agent", spawn("plain", "hello")).await;
    assert_eq!(started["resultType"], "complete", "{started}");
    let waited = result(&other.call("wait_agent", json!({"agent_id":"plain"})).await);
    assert_eq!(waited["report"], "Codex: hello", "{waited}");

    // The open connection survives a daemon restart, and so does the task ID.
    let sixth = claude.task("followup_task", hang).await;
    daemon.restart().await;
    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        let reply = claude.request("tasks/get", json!({"taskId":sixth})).await;
        assert!(reply.get("error").is_none(), "{reply}");
        if reply["result"]["status"] != "working" {
            assert_ne!(reply["result"]["status"], "completed", "{reply}");
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{reply}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Its report is no longer this older task's, so it is not passed off as one.
    let stale = claude.request("tasks/get", json!({"taskId":second})).await;
    assert_eq!(stale["result"]["status"], "failed", "{stale}");
}

#[tokio::test]
async fn follow_ups_to_nested_agents_have_their_own_tasks() {
    let daemon = Daemon::start().await;
    let mut claude = daemon.session("session-a", "cli", &[]);
    let script = json!([
        {"tool":"spawn_agent","arguments":{"harness":"codex","model":"gpt-fake","message":"hello"}},
        {"tool":"wait_agent","arguments":{"agent_id":"$agent"}}
    ]);
    let lead = claude
        .task(
            "spawn_agent",
            spawn("lead", &format!("delegate-script:{script}")),
        )
        .await;
    claude.until(&lead, "completed").await;
    let lead_id = lead.split('.').nth(1).unwrap();
    let listed = result(&claude.call("list_agents", json!({})).await);
    let nested = listed["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["parent_thread_id"] == lead_id)
        .unwrap()["agent_id"]
        .clone();

    // The agent that started it is done, so its question needs its own task.
    let ask = json!({"agent_id":nested,"message":"permission"});
    let first = claude.task("followup_task", ask).await;
    let waiting = claude.until(&first, "input_required").await;
    let requests = waiting["inputRequests"].as_object().unwrap();
    let key = requests.keys().next().unwrap();
    let answer = json!({"taskId":first,"inputResponses":{key.as_str():{
        "action":"accept","content":{"decision":"Allow once"}}}});
    claude.request("tasks/update", answer).await;
    let done = claude.until(&first, "completed").await;
    assert_eq!(text(&done["result"]), "Native Codex approved");

    let again = json!({"agent_id":nested,"message":"again"});
    let second = claude.task("followup_task", again).await;
    assert_ne!(first, second);
    let done = claude.until(&second, "completed").await;
    assert_eq!(text(&done["result"]), "Codex: again");
    let kept = claude.until(&first, "completed").await;
    assert_eq!(text(&kept["result"]), "Native Codex approved");
}

#[tokio::test]
async fn refusals_stay_with_the_work_that_asked() {
    let mut daemon = Daemon::start().await;
    let mut claude = daemon.session("session-a", "cli", &[]);
    let task = claude
        .task("spawn_agent", spawn("scout", "permission"))
        .await;
    claude.until(&task, "input_required").await;

    // The session moves to an app that cannot show the pending question.
    let mut desktop = daemon.session("session-a", "claude-desktop", &[]);
    let resumed = desktop.request("tasks/get", json!({"taskId":task})).await;
    assert_ne!(resumed["result"]["status"], "input_required", "{resumed}");
    let done = desktop.until(&task, "completed").await;
    let refused = text(&done["result"]).to_owned();
    assert!(
        refused.starts_with("Native Codex denied") && refused.contains("run printf fixture"),
        "{refused}"
    );

    // The refusal outlives a restart.
    daemon.restart().await;
    let done = desktop.until(&task, "completed").await;
    assert_eq!(text(&done["result"]), refused);

    // Without tasks, it is reported once and not with later work.
    let mut plain = daemon.session("session-b", "cli", &[]);
    plain.meta["io.modelcontextprotocol/clientCapabilities"]["extensions"] = json!({});
    plain
        .call("spawn_agent", spawn("scout", "permission"))
        .await;
    let wait = json!({"agent_id":"scout"});
    let waited = result(&plain.call("wait_agent", wait.clone()).await);
    assert_eq!(waited["report"], "Native Codex denied", "{waited}");
    assert!(
        waited["declined_requests"]
            .to_string()
            .contains("run printf fixture"),
        "{waited}"
    );
    let again = json!({"agent_id":"scout","message":"again"});
    plain.call("followup_task", again).await;
    let waited = plain.call("wait_agent", wait).await;
    assert!(text(&waited).contains("Codex: again"), "{waited}");
    assert!(!text(&waited).contains("printf fixture"), "{waited}");
}

#[tokio::test]
async fn blocking_sessions_hold_calls_and_ask_during_them() {
    let daemon = Daemon::start().await;
    // Claude Code's own variables must not apply when it launched the client.
    let mut agy = daemon.session("session-a", "claude-desktop", &["--blocking"]);
    let workspace = daemon.root.path().join("the workspace");
    std::fs::create_dir(&workspace).unwrap();
    // Only the older handshake lets a server ask during a call.
    let refused = agy.request("server/discover", json!({})).await;
    assert_eq!(refused["error"]["code"], -32601, "{refused}");
    agy.meta = json!({"progressToken":"p","antigravity.google/conversation_id":"talk"});
    agy.request(
        "initialize",
        json!({"protocolVersion":"2025-11-25","capabilities":{"elicitation":{},"roots":{}},
            "clientInfo":{"name":"agy","version":"1"}}),
    )
    .await;
    agy.send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
        .await;

    let call = json!({"name":"spawn_agent","arguments":spawn("scout", "permission")});
    let id = agy.start("tools/call", call).await;
    let mut progressed = false;
    let mut asked = String::new();
    let reply = loop {
        let message = agy.next().await;
        match message["method"].as_str() {
            Some("roots/list") => {
                let uri = format!("file://{}", workspace.display()).replace(' ', "%20");
                agy.send(json!({"jsonrpc":"2.0","id":message["id"],"result":{
                    "roots":[{"uri":uri}]}}))
                    .await;
            }
            Some("elicitation/create") => {
                asked = message["params"]["message"].as_str().unwrap().to_owned();
                agy.send(json!({"jsonrpc":"2.0","id":message["id"],"result":{
                    "action":"accept","content":{"decision":"Allow once"}}}))
                    .await;
            }
            Some("notifications/progress") => progressed = true,
            None if message["id"] == id => break message,
            _ => panic!("{message}"),
        }
    };
    assert_eq!(text(&reply["result"]), "Native Codex approved");
    assert!(progressed);
    // The agent worked where the client said, not where the server started.
    assert!(asked.contains("the workspace"), "{asked}");

    // Cancelling the call stops the work.
    let call = json!({"name":"followup_task","arguments":{"agent_id":"scout","message":"hang"}});
    let id = agy.start("tools/call", call).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    agy.send(json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":id}}))
        .await;
    let reply = loop {
        let message = agy.next().await;
        if message["id"] == id {
            break message;
        }
    };
    assert_eq!(reply["result"]["isError"], true, "{reply}");
    assert!(text(&reply["result"]).contains("followup_task"), "{reply}");
}
