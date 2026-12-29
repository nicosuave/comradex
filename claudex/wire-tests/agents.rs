//! Agents started by sessions outside Codex Desktop, through the real daemon
//! and the stdio command that Claude Code and Antigravity launch.
use super::*;

const EVENTS: &str = "io.modelcontextprotocol/events";
const TASKS: &str = "io.modelcontextprotocol/tasks";

struct Daemon {
    root: tempfile::TempDir,
    process: Child,
}

impl Daemon {
    async fn start() -> Self {
        Self::start_with(|_| String::new()).await
    }

    /// Start with more configuration, given the daemon's directory.
    async fn start_with(more: impl FnOnce(&Path) -> String) -> Self {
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
                {}
                "#,
                json!(path),
                json!(env!("CARGO_BIN_EXE_fake-claude")),
                json!(env!("CARGO_BIN_EXE_fake-codex")),
                json!(path.join("codex-home")),
                more(path)
            ),
        )
        .unwrap();
        drop(relay);
        let process = Self::serve(path).await;
        Self { root, process }
    }

    async fn serve(path: &Path) -> Child {
        let mut command = Command::new(env!("CARGO_BIN_EXE_comradex"));
        command.env_remove("COMRADEX_CLOUD_HISTORY");
        if path.join("cloud.toml").is_file() {
            command.env("COMRADEX_CLOUD_HISTORY", path.join("cloud.toml"));
        }
        let child = command
            .arg("--config")
            .arg(path.join("comradex.toml"))
            .arg("serve")
            // Everything that defaults to a home stays in the test's directory.
            .env("HOME", path)
            .env_remove("CODEX_HOME")
            .env_remove("CLAUDE_CONFIG_DIR")
            .env("FAKE_CODEX_LOG", path.join("codex.log"))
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

    /// What every Codex that this daemon started was asked.
    fn codex_log(&self) -> Vec<Value> {
        std::fs::read_to_string(self.root.path().join("codex.log"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    async fn logged(&self, matches: impl Fn(&Value) -> bool) -> Value {
        let deadline = tokio::time::Instant::now() + DEADLINE;
        loop {
            let log = self.codex_log();
            if let Some(entry) = log.iter().rev().find(|entry| matches(entry)) {
                return entry.clone();
            }
            assert!(tokio::time::Instant::now() < deadline, "{log:#?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn remote_key(&self) -> String {
        let output = Command::new(env!("CARGO_BIN_EXE_comradex"))
            .arg("--config")
            .arg(self.root.path().join("comradex.toml"))
            .args(["remote-agents", "--new-key"])
            .env("HOME", self.root.path())
            .output()
            .await
            .unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("New owner key: "))
            .unwrap()
            .to_owned()
    }

    async fn restart(&mut self) {
        self.stop().await;
        self.process = Self::serve(self.root.path()).await;
    }

    async fn stop(&mut self) {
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
    }

    /// The saved record of an agent.
    fn record(&self, task: &str) -> Value {
        serde_json::from_slice(&std::fs::read(self.record_path(task)).unwrap()).unwrap()
    }

    fn record_path(&self, task: &str) -> std::path::PathBuf {
        let id = task.split('.').nth(1).unwrap();
        self.root.path().join(format!(
            ".comradex/subagents/sockets/app-server-control.agents/{id}.json"
        ))
    }

    async fn recorded(&self, task: &str, status: &str) -> Value {
        let deadline = tokio::time::Instant::now() + DEADLINE;
        loop {
            let record = self.record(task);
            if record["status"] == status {
                return record;
            }
            assert!(tokio::time::Instant::now() < deadline, "{record:#}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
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

/// How the fake Codex reports a turn that carries on earlier work.
const CARRIED_ON: &str = "Codex: Comradex restarted while you were working";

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
    assert!(!tools.iter().any(|tool| tool["name"] == "wait_agent"));
    assert_eq!(listed["result"]["cacheScope"], "private");
    assert_eq!(listed["result"]["ttlMs"], 0);

    // The parent can read and steer running work by the name it chose.
    let first = claude.task("spawn_agent", spawn("scout", "hang")).await;
    assert!(first.starts_with("scout."), "{first}");
    // A cached tool call cannot start polling a running background task.
    let stale = claude
        .call("wait_agent", json!({"agent_id":"scout","timeout_ms":0}))
        .await;
    assert_eq!(stale["isError"], true, "{stale}");
    assert!(text(&stale).contains("automatically"), "{stale}");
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
    // A poll that does not declare tasks is refused and leaves the question.
    let declared = claude.meta.clone();
    for capabilities in [json!({}), json!({"elicitation":{"form":{}}})] {
        claude.meta["io.modelcontextprotocol/clientCapabilities"] = capabilities;
        for method in ["tasks/get", "tasks/update", "tasks/cancel"] {
            let refused = claude.request(method, json!({"taskId":second})).await;
            assert_eq!(refused["error"]["code"], -32021, "{refused}");
            let required = &refused["error"]["data"]["requiredCapabilities"];
            assert!(required["extensions"][TASKS].is_object(), "{refused}");
        }
    }
    claude.meta = declared;
    let still = claude.until(&second, "input_required").await;
    assert_eq!(still["inputRequests"], waiting["inputRequests"]);
    assert_eq!(still["ttlMs"], Value::Null);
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
    let listed = other.request("tools/list", json!({})).await;
    assert!(
        listed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "wait_agent")
    );
    let started = other.call("spawn_agent", spawn("plain", "hello")).await;
    assert_eq!(started["resultType"], "complete", "{started}");
    let waited = result(&other.call("wait_agent", json!({"agent_id":"plain"})).await);
    assert_eq!(waited["report"], "Codex: hello", "{waited}");

    // An agent that fails still gives its task a result.
    let task = claude
        .task("spawn_agent", spawn("unlucky", "provider error"))
        .await;
    let done = claude.until(&task, "completed").await;
    assert_eq!(done["result"]["isError"], true, "{done}");
    assert!(text(&done["result"]).contains("provider refused"), "{done}");

    // The open connection survives a daemon restart, and so does the task ID.
    let kept = claude.until(&second, "completed").await;
    let sixth = claude.task("followup_task", hang).await;
    daemon.restart().await;
    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        let reply = claude.request("tasks/get", json!({"taskId":sixth})).await;
        assert!(reply.get("error").is_none(), "{reply}");
        if reply["result"]["status"] != "working" {
            assert_eq!(reply["result"]["status"], "completed", "{reply}");
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{reply}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The agent has done other work since, but each task keeps its own result.
    let older = claude.until(&second, "completed").await;
    assert_eq!(text(&older["result"]), "Native Codex approved");
    assert_eq!(older, kept);
    assert!(older["ttlMs"].as_u64().unwrap() >= 7 * 86_400_000);
    let unlucky = claude.until(&task, "completed").await;
    assert_eq!(unlucky["result"]["isError"], true, "{unlucky}");
}

#[tokio::test]
async fn a_person_can_overrule_the_automatic_reviewer() {
    let daemon = Daemon::start().await;
    let mut claude = daemon.session("session-a", "cli", &["--approvals", "auto"]);
    let answer = |task: &str, waiting: &Value, choice: &str| {
        let requests = waiting["inputRequests"].as_object().unwrap();
        assert_eq!(requests.len(), 1, "{waiting}");
        let (key, request) = requests.iter().next().unwrap();
        let message = request["params"]["message"].as_str().unwrap();
        assert!(
            message.contains("touch /outside") && message.contains("Outside the project"),
            "{message}"
        );
        json!({"taskId":task,"inputResponses":{key.as_str():{
            "action":"accept","content":{"decision":choice}}}})
    };

    // The agent has finished by now, and goes on once the person allows it.
    let task = claude
        .task("spawn_agent", spawn("scout", "too risky"))
        .await;
    let waiting = claude.until(&task, "input_required").await;
    let allow = answer(&task, &waiting, "Allow once");
    claude.request("tasks/update", allow).await;
    let done = claude.until(&task, "completed").await;
    assert_eq!(text(&done["result"]), "Overruled: true");

    // Answered only after its chat was closed, it goes on in the same sandbox.
    let again = json!({"agent_id":"scout","message":"too risky"});
    let task = claude.task("followup_task", again.clone()).await;
    let waiting = claude.until(&task, "input_required").await;
    let scout = task.split('.').nth(1).unwrap();
    let closed = |entry: &&Value| {
        entry["method"] == "thread/unsubscribe" && entry["params"]["threadId"] == scout
    };
    let before = daemon.codex_log().iter().filter(closed).count();
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while daemon.codex_log().iter().filter(closed).count() == before {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let allow = answer(&task, &waiting, "Allow once");
    claude.request("tasks/update", allow).await;
    let done = claude.until(&task, "completed").await;
    let report = text(&done["result"]);
    assert!(report.starts_with("Overruled:"), "{report}");

    // Denied, its first report stands.
    let task = claude.task("followup_task", again.clone()).await;
    let waiting = claude.until(&task, "input_required").await;
    let deny = answer(&task, &waiting, "Deny");
    claude.request("tasks/update", deny).await;
    let done = claude.until(&task, "completed").await;
    assert_eq!(text(&done["result"]), "Codex: too risky");

    // An app that cannot show the question still learns what was turned down.
    let mut desktop = daemon.session("session-a", "claude-desktop", &["--approvals", "auto"]);
    let task = desktop.task("followup_task", again).await;
    let done = desktop.until(&task, "completed").await;
    let report = text(&done["result"]);
    assert!(
        report.contains("run touch /outside (automatic review turned it down"),
        "{report}"
    );
}

#[tokio::test]
async fn agents_have_their_own_home_and_let_go_of_finished_chats() {
    let mut daemon = Daemon::start().await;
    let own = daemon.root.path().join(".comradex/subagents");
    let codex_home = json!(own.join("codex"));
    let persons_home = json!(daemon.root.path().join("codex-home"));
    let mut claude = daemon.session("session-a", "cli", &[]);
    let id = |task: &str| task.split('.').nth(1).unwrap().to_owned();

    // The chat is kept apart from the person's, with their sign-in.
    let task = claude.task("spawn_agent", spawn("scout", "hello")).await;
    claude.until(&task, "completed").await;
    let scout = id(&task);
    let started = daemon
        .logged(|entry| entry["method"] == "thread/start")
        .await;
    assert_eq!(started["home"], codex_home, "{started}");
    let status = daemon
        .logged(|entry| entry["method"] == "getAuthStatus")
        .await;
    assert_eq!(status["home"], persons_home, "{status}");
    let login = daemon
        .logged(|entry| entry["method"] == "account/login/start")
        .await;
    assert_eq!(login["home"], codex_home, "{login}");
    assert_eq!(login["params"]["chatgptAccountId"], "fixture-account");
    let methods: Vec<_> = daemon
        .codex_log()
        .into_iter()
        .filter(|entry| entry["home"] == codex_home)
        .map(|entry| entry["method"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(methods[..2], ["initialize", "account/login/start"]);

    // Once finished it is let go, and a follow-up opens it again.
    let let_go = async |times: usize| {
        let deadline = tokio::time::Instant::now() + DEADLINE;
        loop {
            let log = daemon.codex_log();
            let closed = log.iter().filter(|entry| {
                entry["method"] == "thread/unsubscribe"
                    && entry["params"]["threadId"] == scout.as_str()
                    && entry["home"] == codex_home
            });
            if closed.count() == times {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "{log:#?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let_go(1).await;
    let follow_up = json!({"agent_id":"scout","message":"again"});
    let task = claude.task("followup_task", follow_up).await;
    let done = claude.until(&task, "completed").await;
    assert_eq!(text(&done["result"]), "Codex: again");
    let_go(2).await;

    // The person's own Codex renews the sign-in.
    let renew = json!({"agent_id":"scout","message":"renew login"});
    let task = claude.task("followup_task", renew).await;
    let done = claude.until(&task, "completed").await;
    let renewed: Value = serde_json::from_str(text(&done["result"])).unwrap();
    assert_eq!(renewed["chatgptAccountId"], "fixture-account", "{renewed}");
    let status = daemon
        .logged(|entry| entry["method"] == "getAuthStatus")
        .await;
    assert_eq!(status["params"]["refreshToken"], true, "{status}");
    assert_eq!(status["home"], persons_home, "{status}");

    // Claude agents are kept apart too.
    let mut reviewer = spawn("reviewer", "transcripts");
    reviewer["harness"] = json!("claude");
    reviewer["model"] = json!("opus");
    let task = claude.task("spawn_agent", reviewer).await;
    let done = claude.until(&task, "completed").await;
    let transcripts = own.join("claude/projects").canonicalize().unwrap();
    assert_eq!(text(&done["result"]), transcripts.to_str().unwrap());

    // An agent for the person to open is an ordinary chat of theirs.
    let mut shown = spawn("shown", "hello");
    shown["show_in_codex"] = json!(true);
    let task = claude.task("spawn_agent", shown).await;
    claude.until(&task, "completed").await;
    let started = daemon
        .logged(|entry| entry["method"] == "thread/start")
        .await;
    assert_eq!(started["home"], Value::Null, "{started}");
    let shown = id(&task);
    daemon
        .logged(|entry| {
            entry["method"] == "thread/unsubscribe" && entry["params"]["threadId"] == shown.as_str()
        })
        .await;
    let follow_up = json!({"agent_id":"shown","message":"again"});
    let task = claude.task("followup_task", follow_up).await;
    let done = claude.until(&task, "completed").await;
    assert_eq!(text(&done["result"]), "Codex: again");

    // Both kinds share one set of names and one list, also after a restart.
    let duplicate = claude.call("spawn_agent", spawn("shown", "again")).await;
    assert_eq!(duplicate["isError"], true, "{duplicate}");
    daemon.restart().await;
    let listed = result(&claude.call("list_agents", json!({})).await);
    let mut names: Vec<_> = listed["agents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|agent| agent["name"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    assert_eq!(names, ["reviewer", "scout", "shown"], "{listed}");
}

#[tokio::test]
async fn a_message_that_crosses_with_the_result_starts_no_second_task() {
    let daemon = Daemon::start().await;
    let mut claude = daemon.session("session-a", "cli", &[]);
    let task = claude.task("spawn_agent", spawn("scout", "hang")).await;
    // Codex finishes the turn before it acknowledges this message.
    let steer = json!({"agent_id":"scout","message":"acknowledge late"});
    let steered = claude.call("followup_task", steer).await;
    assert_eq!(steered["resultType"], "complete", "{steered}");
    let done = claude.until(&task, "completed").await;
    assert_eq!(text(&done["result"]), "Codex steered: acknowledge late");
}

#[tokio::test]
async fn mcp_events_resume_at_the_last_delivered_completion() {
    const SUBSCRIPTION: &str = "io.modelcontextprotocol/subscriptionId";
    let mut daemon = Daemon::start().await;
    // A local session keeps stdio events even when its name resembles a project ID.
    let mut worker = daemon.session("remote-project", "cli", &[]);
    let mut listener = daemon.session("remote-project", "cli", &[]);
    listener.meta["io.modelcontextprotocol/clientCapabilities"]["extensions"] = json!({EVENTS:{}});
    let found = listener.request("server/discover", json!({})).await;
    let extensions = &found["result"]["capabilities"]["extensions"];
    assert!(extensions[EVENTS].is_object() && extensions[TASKS].is_object());
    let catalog = listener.request("events/list", json!({})).await;
    let event = &catalog["result"]["events"][0];
    assert_eq!(event["name"], "agent.finished");
    assert_eq!(event["delivery"], json!(["push", "poll"]));
    let invalid = listener
        .request(
            "events/stream",
            json!({"name":"agent.finished","arguments":{"session":"other"}}),
        )
        .await;
    assert_eq!(invalid["error"]["code"], -32602);
    let stream = listener
        .start(
            "events/stream",
            json!({"name":"agent.finished","heartbeatMs":30000}),
        )
        .await;
    let active = listener.next().await;
    assert_eq!(active["method"], "notifications/events/active", "{active}");
    let first_cursor = &active["params"]["cursor"];
    assert!(first_cursor.is_string());
    assert_eq!(active["params"]["_meta"][SUBSCRIPTION], stream);
    assert_eq!(active["params"]["truncated"], false);

    let task = worker
        .task("spawn_agent", spawn("scout", "private report"))
        .await;
    let notification = listener.next().await;
    assert_eq!(
        notification["method"], "notifications/events/event",
        "{notification}"
    );
    let first = &notification["params"];
    assert_eq!(first["_meta"][SUBSCRIPTION], stream);
    assert_eq!(first["name"], "agent.finished");
    assert_eq!(
        first["data"],
        json!({"agent_id":task.split('.').nth(1).unwrap(),"status":"completed"})
    );
    assert!(!first.to_string().contains("private report"));
    assert_eq!(
        text(&worker.until(&task, "completed").await["result"]),
        "Codex: private report"
    );

    // The surviving relay resumes the cursor automatically. Cancelling before
    // the next restart must also remove that stream from its replay queue.
    daemon.restart().await;
    let resumed = listener.next().await;
    assert_eq!(
        resumed["method"], "notifications/events/active",
        "{resumed}"
    );
    assert_eq!(resumed["params"]["cursor"], first["cursor"]);
    assert_eq!(resumed["params"]["truncated"], false);
    listener
        .send(json!({
            "jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":stream}
        }))
        .await;
    listener.request("ping", json!({})).await;
    let next = worker
        .task(
            "followup_task",
            json!({"agent_id":"scout","message":"again"}),
        )
        .await;
    worker.until(&next, "completed").await;
    let ping = listener.start("ping", json!({})).await;
    assert_eq!(listener.next().await["id"], ping);
    daemon.restart().await;
    let ping = listener.start("ping", json!({})).await;
    assert_eq!(listener.next().await["id"], ping);

    // Poll and push share ordering and stable IDs. Neither mode can use the
    // other session's cursor to read that session's metadata.
    let page = listener
        .request(
            "events/poll",
            json!({"name":"agent.finished","cursor":first_cursor,"maxEvents":1}),
        )
        .await;
    assert_eq!(page["result"]["hasMore"], true, "{page}");
    assert_eq!(page["result"]["events"][0]["eventId"], first["eventId"]);
    assert_eq!(page["result"]["cursor"], first["cursor"]);
    let stream = listener
        .start(
            "events/stream",
            json!({"name":"agent.finished","cursor":first["cursor"],"heartbeatMs":1000}),
        )
        .await;
    assert_eq!(
        listener.next().await["method"],
        "notifications/events/active"
    );
    let second = listener.next().await;
    assert_eq!(second["method"], "notifications/events/event");
    assert_eq!(second["params"]["_meta"][SUBSCRIPTION], stream);
    assert_ne!(second["params"]["eventId"], first["eventId"]);
    let beat = listener.next().await;
    assert_eq!(beat["method"], "notifications/events/heartbeat");
    assert_eq!(beat["params"]["cursor"], second["params"]["cursor"]);

    let mut other = daemon.session("session-b", "cli", &[]);
    let foreign = other
        .request(
            "events/poll",
            json!({"name":"agent.finished","cursor":first_cursor}),
        )
        .await;
    assert_eq!(foreign["result"]["events"], json!([]));
    assert_eq!(foreign["result"]["truncated"], true);
    let now = worker
        .request(
            "events/poll",
            json!({"name":"agent.finished","cursor":null}),
        )
        .await;
    assert_eq!(now["result"]["events"], json!([]));
    let stale = worker
        .request(
            "events/poll",
            json!({"name":"agent.finished","cursor":first_cursor,"maxAgeMs":0}),
        )
        .await;
    assert_eq!(stale["result"]["events"], json!([]));
    assert_eq!(stale["result"]["truncated"], true);
}

#[tokio::test]
async fn mcp_events_age_limit_does_not_drop_live_work_during_reconnect() {
    let mut daemon = Daemon::start().await;
    let mut listener = daemon.session("session-a", "cli", &[]);
    listener
        .start(
            "events/stream",
            json!({"name":"agent.finished","maxAgeMs":0}),
        )
        .await;
    let active = listener.next().await;
    assert_eq!(active["method"], "notifications/events/active");

    // Hold the test relay offline until a completion is in the new daemon's journal.
    let pid = listener._child.id().unwrap() as libc::pid_t;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    daemon.restart().await;
    let mut worker = daemon.session("session-a", "cli", &[]);
    let task = worker.task("spawn_agent", spawn("scout", "done")).await;
    worker.until(&task, "completed").await;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);

    let resumed = listener.next().await;
    assert_eq!(resumed["method"], "notifications/events/active");
    assert_eq!(resumed["params"]["truncated"], false, "{resumed}");
    assert_eq!(resumed["params"]["cursor"], active["params"]["cursor"]);
    let event = listener.next().await;
    assert_eq!(event["method"], "notifications/events/event");
    assert_eq!(
        event["params"]["data"]["agent_id"],
        task.split('.').nth(1).unwrap()
    );
}

#[tokio::test]
async fn mcp_events_report_each_failed_start_once() {
    let mut daemon = Daemon::start().await;
    let mut client = daemon.session("session-a", "cli", &[]);
    let start = client
        .request("events/poll", json!({"name":"agent.finished"}))
        .await;
    let poll = json!({"name":"agent.finished","cursor":start["result"]["cursor"]});
    let failed = client
        .call("spawn_agent", spawn("scout", "fail-turn-start"))
        .await;
    assert_eq!(failed["isError"], true, "{failed}");
    let listed = result(&client.call("list_agents", json!({})).await);
    let scout = &listed["agents"][0];
    assert_eq!(scout["status"], "errored", "{listed}");
    assert!(scout["turn_id"].is_null());

    // Queueing saves the same terminal record again. Only the next attempt
    // should get another event, even if neither attempt has a turn ID.
    let queued = client
        .call("send_message", json!({"agent_id":"scout","message":"note"}))
        .await;
    assert_eq!(result(&queued)["queued"], true);
    let first = client.request("events/poll", poll.clone()).await;
    assert_eq!(
        first["result"]["events"].as_array().unwrap().len(),
        1,
        "{first}"
    );
    let failed = client
        .call(
            "followup_task",
            json!({"agent_id":"scout","message":"fail-turn-start"}),
        )
        .await;
    assert_eq!(failed["isError"], true, "{failed}");
    let page = client.request("events/poll", poll.clone()).await;
    let events = &page["result"]["events"];
    assert_eq!(events.as_array().unwrap().len(), 2, "{page}");
    for event in events.as_array().unwrap() {
        assert_eq!(
            event["data"],
            json!({"agent_id":scout["agent_id"],"status":"errored"})
        );
    }
    assert_ne!(events[0]["eventId"], events[1]["eventId"]);
    daemon.restart().await;
    let replay = client.request("events/poll", poll).await;
    assert_eq!(replay["result"]["events"], *events);
}

#[tokio::test]
async fn a_session_without_an_id_keeps_its_agents_across_a_restart() {
    let mut daemon = Daemon::start().await;
    let mut claude = daemon.session("", "cli", &[]);
    let task = claude.task("spawn_agent", spawn("scout", "hello")).await;
    claude.until(&task, "completed").await;
    daemon.restart().await;
    let done = claude.until(&task, "completed").await;
    assert_eq!(text(&done["result"]), "Codex: hello");
    let listed = result(&claude.call("list_agents", json!({})).await);
    assert_eq!(listed["agents"][0]["name"], "scout", "{listed}");
}

#[tokio::test]
async fn agents_carry_on_after_a_restart() {
    let mut daemon = Daemon::start().await;
    let mut claude = daemon.session("session-a", "cli", &["--max-sandbox", "read-only"]);
    let task = claude.task("spawn_agent", spawn("scout", "hang")).await;
    let stopped = claude.task("spawn_agent", spawn("stopped", "hang")).await;
    claude
        .request("tasks/cancel", json!({"taskId":stopped}))
        .await;
    claude.until(&stopped, "cancelled").await;

    // Nobody has to be connected for the agent to carry on.
    drop(claude);
    daemon.stop().await;
    let record = daemon.record(&task);
    assert_eq!(record["status"], "starting", "{record:#}");
    assert!(record["stopped_at"].is_u64(), "{record:#}");
    let before = daemon.codex_log().len();
    daemon.process = Daemon::serve(daemon.root.path()).await;
    daemon.recorded(&task, "completed").await;

    // It got the same chat and access, and one more turn.
    let log = daemon.codex_log().split_off(before);
    let asked = |method: &str| -> Vec<&Value> {
        log.iter()
            .filter(|entry| entry["method"] == method)
            .collect()
    };
    let opened = asked("thread/resume");
    assert_eq!(opened.len(), 1, "{log:#?}");
    assert_eq!(opened[0]["params"]["sandbox"], "read-only", "{log:#?}");
    assert_eq!(asked("turn/start").len(), 1, "{log:#?}");
    assert_eq!(asked("thread/start").len(), 0, "{log:#?}");

    // The task from before has the result, also once the agent did other work.
    let mut claude = daemon.session("session-a", "cli", &["--max-sandbox", "read-only"]);
    let done = claude.until(&task, "completed").await;
    assert!(text(&done["result"]).starts_with(CARRIED_ON), "{done}");
    let again = json!({"agent_id":"scout","message":"again"});
    let next = claude.task("followup_task", again).await;
    assert_ne!(next, task);
    let other = claude.until(&next, "completed").await;
    assert_eq!(text(&other["result"]), "Codex: again");
    daemon.restart().await;
    assert_eq!(claude.until(&task, "completed").await, done);
    claude.until(&stopped, "cancelled").await;
}

#[tokio::test]
async fn a_whole_tree_of_agents_carries_on() {
    let mut daemon = Daemon::start().await;
    let mut claude = daemon.session("session-a", "cli", &[]);
    let script = json!([
        {"tool":"spawn_agent","arguments":{
            "name":"nested","harness":"claude","model":"opus","message":"hang"}},
        {"tool":"wait_agent","arguments":{"agent_id":"$agent"}}
    ]);
    let script = format!("delegate-script:{script}");
    let lead = claude.task("spawn_agent", spawn("lead", &script)).await;
    let nested = loop {
        let listed = result(&claude.call("list_agents", json!({})).await);
        let agents = listed["agents"].as_array().unwrap().clone();
        let running = |agent: &Value| agent["name"] == "nested" && agent["status"] == "running";
        if let Some(agent) = agents.into_iter().find(running) {
            break agent["agent_id"].as_str().unwrap().to_owned();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let before = daemon.record(&format!("nested.{nested}."))["turn_id"].clone();
    daemon.restart().await;
    let done = claude.until(&lead, "completed").await;
    assert!(text(&done["result"]).starts_with(CARRIED_ON), "{done}");
    let record = daemon
        .recorded(&format!("nested.{nested}."), "completed")
        .await;
    assert_eq!(record["earlier_turns"], json!([before]), "{record:#}");
    assert!(
        record["report"]
            .as_str()
            .unwrap()
            .contains("Comradex restarted"),
        "{record:#}"
    );
}

#[tokio::test]
async fn agents_carry_on_when_codex_or_the_service_crashes() {
    let mut daemon = Daemon::start().await;
    let mut claude = daemon.session("session-a", "cli", &[]);
    let task = claude.task("spawn_agent", spawn("scout", "hang")).await;
    let codex = daemon.record(&task)["owner_pid"].as_i64().unwrap();
    assert_eq!(unsafe { libc::kill(codex as _, libc::SIGKILL) }, 0);
    let done = claude.until(&task, "completed").await;
    assert!(text(&done["result"]).starts_with(CARRIED_ON), "{done}");

    let hang = json!({"agent_id":"scout","message":"hang"});
    let task = claude.task("followup_task", hang).await;
    daemon.process.kill().await.unwrap();
    daemon.process = Daemon::serve(daemon.root.path()).await;
    let done = claude.until(&task, "completed").await;
    assert!(text(&done["result"]).starts_with(CARRIED_ON), "{done}");
}

#[tokio::test]
async fn acp_agents_know_their_task_after_a_restart() {
    let mut daemon = Daemon::start_with(|path| {
        let mut acp = Facade::fake_acp(path, "agy");
        acp.model = "fake-a".into();
        acp.include_models.clear();
        let config = claude_codex_server::local_acp::LocalAcp::config_path(path);
        std::fs::write(config, serde_json::to_vec(&acp).unwrap()).unwrap();
        String::new()
    })
    .await;
    let mut claude = daemon.session("session-a", "cli", &["--max-sandbox", "danger-full-access"]);
    let start =
        |message: &str| json!({"name":message,"harness":"acp","model":"fake-a","message":message});
    let working = claude.task("spawn_agent", start("hang")).await;
    let silent = claude.task("spawn_agent", start("hang-silently")).await;
    let store = daemon.root.path().join("native-acp");
    let sessions = || -> Vec<Value> {
        std::fs::read_dir(&store)
            .into_iter()
            .flatten()
            .map(|file| std::fs::read(file.unwrap().path()).unwrap())
            .filter_map(|session| serde_json::from_slice(&session).ok())
            .collect()
    };
    let has = |session: &Value, message: &str| {
        let prompts = session["prompts"].as_array().unwrap();
        let blocks = prompts.iter().flat_map(|p| p.as_array().unwrap());
        blocks.filter(|block| block["text"] == message).count() == 1
    };
    let deadline = tokio::time::Instant::now() + DEADLINE;
    while !sessions().iter().any(|session| has(session, "hang")) {
        assert!(tokio::time::Instant::now() < deadline, "{:#?}", sessions());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Let the facade read what the agent did.
    tokio::time::sleep(Duration::from_millis(300)).await;
    daemon.restart().await;

    for (task, original) in [(working, "hang"), (silent, "hang-silently")] {
        let done = claude.until(&task, "completed").await;
        assert_eq!(done["result"]["isError"], false, "{done}");
        let report = text(&done["result"]);
        assert!(
            report.starts_with("Echo: Comradex restarted while you were working"),
            "{report}"
        );
        // Its session has the task, once, before the request to carry on.
        let known = sessions()
            .iter()
            .filter(|session| session["replies"].as_array().unwrap().len() == 1)
            .filter(|session| has(session, original))
            .count();
        assert_eq!(known, 1, "{original}: {:#?}", sessions());
    }
}

#[tokio::test]
async fn work_that_cannot_be_carried_on_says_why() {
    let mut daemon = Daemon::start().await;
    let mut claude = daemon.session("session-a", "cli", &[]);
    let task = claude.task("spawn_agent", spawn("scout", "hang")).await;
    daemon.stop().await;
    let mut record = daemon.record(&task);
    record["stopped_at"] = json!(1);
    std::fs::write(daemon.record_path(&task), record.to_string()).unwrap();
    daemon.process = Daemon::serve(daemon.root.path()).await;
    let done = claude.until(&task, "completed").await;
    assert_eq!(done["result"]["isError"], true, "{done}");
    let why = text(&done["result"]);
    assert!(
        why.contains("Comradex restarted") && why.contains("too long ago"),
        "{why}"
    );
    let again = json!({"agent_id":"scout","message":"again"});
    let next = claude.task("followup_task", again).await;
    let done = claude.until(&next, "completed").await;
    assert_eq!(text(&done["result"]), "Codex: again");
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

    let listed = agy.request("tools/list", json!({})).await;
    let tools = listed["result"]["tools"].as_array().unwrap();
    assert!(tools.iter().any(|tool| tool["name"] == "spawn_agent"));
    assert!(!tools.iter().any(|tool| tool["name"] == "wait_agent"));
    let stale = agy.call("wait_agent", json!({"agent_id":"scout"})).await;
    assert_eq!(stale["isError"], true, "{stale}");
    assert!(text(&stale).contains("automatically"), "{stale}");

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

/// A chat app that connects over the network, as a cloud session does.
struct Remote {
    http: reqwest::Client,
    url: String,
    client: String,
    token: String,
    refresh: String,
    meta: Value,
}

const CALLBACK: &str = "https://claude.ai/api/mcp/auth_callback";
const VERIFIER: &str = "a-verifier-that-is-long-enough-for-the-login-0000";
/// The S256 challenge of `VERIFIER`.
const CHALLENGE: &str = "Qp75kI3i6qowWP7H94nsrAFE9WMCZmRJjHT-z35shc8";

impl Remote {
    async fn connect(url: &str, key: &str) -> Self {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let mut remote = Self {
            http,
            url: url.into(),
            client: String::new(),
            token: String::new(),
            refresh: String::new(),
            meta: json!({
                "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                "io.modelcontextprotocol/clientCapabilities":{
                    "elicitation":{"form":{}},"extensions":{TASKS:{}}}
            }),
        };
        // Finding the login starts from being turned away.
        let refused = remote.post("server/discover", json!({})).await;
        assert_eq!(refused.status(), 401);
        let challenge = refused.headers()["www-authenticate"].to_str().unwrap();
        let metadata = challenge.split('"').nth(1).unwrap().to_owned();
        let host = url.find("://").unwrap() + 3;
        let split = url[host..].find('/').map_or(url.len(), |at| host + at);
        let (origin, path) = url.split_at(split);
        assert_eq!(
            metadata,
            format!("{origin}/.well-known/oauth-protected-resource{path}/mcp")
        );
        let metadata = remote.get(&metadata).await;
        assert_eq!(metadata["resource"], format!("{url}/mcp"));
        let server = remote
            .get(&format!(
                "{origin}/.well-known/oauth-authorization-server{path}"
            ))
            .await;
        assert_eq!(server["issuer"], url);

        let register = |callback: &str| {
            remote
                .http
                .post(server["registration_endpoint"].as_str().unwrap())
                .json(&json!({"client_name":"<b>Claude</b>","redirect_uris":[callback]}))
                .send()
        };
        let insecure = register("http://chat.example/callback").await.unwrap();
        assert_eq!(insecure.status(), 400);
        let other = register("https://chat.example/callback").await.unwrap();
        assert_eq!(other.status(), 201);
        let registered: Value = register(CALLBACK).await.unwrap().json().await.unwrap();
        let client = registered["client_id"].as_str().unwrap().to_owned();

        let resource = format!("{url}/mcp");
        let page = remote
            .http
            .get(server["authorization_endpoint"].as_str().unwrap())
            .query(&[
                ("response_type", "code"),
                ("client_id", &client),
                ("redirect_uri", CALLBACK),
                ("code_challenge", CHALLENGE),
                ("code_challenge_method", "S256"),
                ("resource", &resource),
                ("state", "kept"),
            ])
            .send()
            .await
            .unwrap();
        assert_eq!(page.status(), 200);
        let page = page.text().await.unwrap();
        assert!(page.contains("&lt;b&gt;Claude") && page.contains("<strong>claude.ai</strong>"));
        let id = page.split("name=\"request\" value=\"").nth(1).unwrap();
        let id = id.split('"').next().unwrap();
        let action = page.split("action=\"").nth(1).unwrap();
        let action = action.split('"').next().unwrap();
        let decide = |key: &str| {
            remote
                .http
                .post(format!("{origin}{action}"))
                .form(&[("request", id), ("key", key), ("decision", "approve")])
                .send()
        };
        assert_eq!(decide("a guess").await.unwrap().status(), 403);
        let approved = decide(key).await.unwrap();
        assert_eq!(approved.status(), 303);
        let location = approved.headers()["location"].to_str().unwrap();
        assert!(location.starts_with(CALLBACK) && location.contains("state=kept"));
        let code = location.split("code=").nth(1).unwrap().to_owned();

        let exchange = [
            ("grant_type", "authorization_code"),
            ("client_id", &client),
            ("code", &code),
            ("redirect_uri", CALLBACK),
            ("code_verifier", VERIFIER),
        ];
        let tokens = remote.tokens(&exchange).await.unwrap();
        assert!(remote.tokens(&exchange).await.is_none(), "one use per code");
        remote.client = client.clone();
        remote.keep(&tokens);
        remote
    }

    fn keep(&mut self, tokens: &Value) {
        self.token = tokens["access_token"].as_str().unwrap().into();
        self.refresh = tokens["refresh_token"].as_str().unwrap().into();
    }

    async fn tokens(&self, form: &[(&str, &str)]) -> Option<Value> {
        let reply = self
            .http
            .post(format!("{}/oauth/token", self.url))
            .form(form)
            .send()
            .await
            .unwrap();
        reply.status().is_success().then_some(())?;
        Some(reply.json().await.unwrap())
    }

    async fn get(&self, url: &str) -> Value {
        let reply = self.http.get(url).send().await.unwrap();
        reply.json().await.unwrap()
    }

    fn message(&self, method: &str, mut params: Value) -> reqwest::RequestBuilder {
        let name = params["name"]
            .as_str()
            .or_else(|| params["taskId"].as_str())
            .unwrap_or("")
            .to_owned();
        params["_meta"] = self.meta.clone();
        self.http
            .post(format!("{}/mcp", self.url))
            .bearer_auth(&self.token)
            .header("MCP-Protocol-Version", "2026-07-28")
            .header("Mcp-Method", method)
            .header("Mcp-Name", name)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
    }

    async fn post(&self, method: &str, params: Value) -> reqwest::Response {
        self.message(method, params).send().await.unwrap()
    }

    async fn request(&self, method: &str, params: Value) -> Value {
        let reply = self.post(method, params).await;
        assert_eq!(reply.status(), 200);
        reply.json().await.unwrap()
    }

    async fn call(&self, name: &str, arguments: Value) -> Value {
        let params = json!({"name":name,"arguments":arguments});
        self.request("tools/call", params).await
    }

    async fn finish_delegation(&self, start: &Value) -> Value {
        let id = start["result"]["taskId"]
            .as_str()
            .unwrap_or_else(|| panic!("{start}"));
        let end = tokio::time::Instant::now() + DEADLINE;
        loop {
            let view = &self.request("tasks/get", json!({"taskId":id})).await["result"];
            if view["status"] == "completed" {
                return view.clone();
            }
            assert!(
                tokio::time::Instant::now() < end && view["status"] != "failed",
                "{view}"
            );
            if let Some(requests) = view["inputRequests"].as_object() {
                for question in requests.keys() {
                    self.request(
                        "tasks/update",
                        json!({"taskId":id,"inputResponses":{question:{
                        "action":"accept","content":{"decision":"Allow once"}}}}),
                    )
                    .await;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn until(&self, task: &str, status: &str) -> Value {
        let deadline = tokio::time::Instant::now() + DEADLINE;
        loop {
            let reply = self.request("tasks/get", json!({"taskId":task})).await;
            let view = &reply["result"];
            assert_eq!(view["taskId"], task, "{reply}");
            if view["status"] == status {
                return view.clone();
            }
            assert!(tokio::time::Instant::now() < deadline, "{status}: {reply}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

// Only the provider executables and Git upstream are fixtures. Exercise the
// daemon, MCP transports, repository selection and task storage together.
fn hosted_project(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let checkout = path.join("project/engine");
    std::fs::create_dir(&checkout).unwrap();
    init_git_repo(&checkout);
    for args in [
        vec!["remote", "add", "origin", "git@github.com:org/engine.git"],
        vec!["config", "ssh.variant", "ssh"],
        vec![
            "config",
            "core.sshCommand",
            "sh -c 'exec git upload-pack .' fixture",
        ],
    ] {
        assert!(
            std::process::Command::new("git")
                .current_dir(&checkout)
                .args(args)
                .status()
                .unwrap()
                .success()
        );
    }
    let cli = path.join("hosted");
    std::fs::write(&cli, r#"#!/bin/sh
set -eu
id=b2b2e9e3-80bf-4060-aec9-6ed72c8f97cd
dir=$(dirname "$0")
case "$1" in
  identity) printf '{"principal":"%064d"}' 1 ;;
  start-repo|send)
    cat >/dev/null
    if [ "$1" = start-repo ]; then
      test "$3" = org/engine
      message=$2
      turn=t1
    else
      test "$2" = "$id"
      message=$3
      turn=t2
    fi
    echo "$turn" > "$dir/turn"
    printf '{"sessionId":"%s","messageId":"%s","status":"started","turnId":"%s"}' "$id" "$message" "$turn" ;;
  watch) printf '{"method":"cloud/attached","params":{"threadId":"%s"}}\n' "$id" ;;
  read)
    turn=$(cat "$dir/turn")
    printf '{"id":"%s","turns":[{"id":"%s","status":"completed","items":[{"type":"agentMessage","id":"a","text":"Codex %s"}]}]}' "$id" "$turn" "$turn" ;;
  --help) echo '--cloud description' ;;
  --setting-sources)
    test "$2" = user
    case "$3" in
      --cloud=*)
        test "$(pwd -P)" = "$(cd "$dir/project/engine" && pwd -P)"
        echo launch >> "$dir/starts"
        printf '%s' "$3" | awk 'NR==1{sub(/^--cloud=/,"")} NR>1{printf "\\n"} {printf "%s",$0}' > "$dir/prompt"
        printf 'Created cloud session: test\nView: https://claude.ai/code/session_project\n' ;;
      -p)
        test "$(cat)" = again
        touch "$dir/next"
        printf '{"ok":true,"session_id":"session_project"}' ;;
      *) exit 2 ;;
    esac ;;
  events)
    test "$2" = session_project
    if [ -f "$dir/pending" ]; then
      printf '{"ok":true,"session_id":"session_project","raw":[]}'
      exit 0
    fi
    printf '{"ok":true,"session_id":"session_project","raw":[{"type":"user","event_id":"a","text":"%s"},{"type":"assistant","text":"Claude first"},{"type":"result","is_error":false}' "$(cat "$dir/prompt")"
    if [ -e "$dir/next" ]; then
      printf ',{"type":"user","event_id":"b","text":"again"},{"type":"assistant","text":"Claude next"},{"type":"result","is_error":false}'
    fi
    printf ']}' ;;
  *) exit 3 ;;
esac
"#).unwrap();
    std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(path.join("cloud.toml"),format!(
        "cwd={path:?}\ncodex={cli:?}\nclaude_cli={cli:?}\nclaude={cli:?}\nwritable=true\ndelegation=true\nexternal_mcp=true\n"
    )).unwrap();
}

fn hosted_spawn(provider: &str) -> Value {
    json!({"name":"review","message":"review","model":"test","harness":provider,
        "execution":"cloud","repository":"engine"})
}

#[tokio::test]
async fn external_mcp_cloud_stdio_scopes_tasks_and_rejects_unavailable_access() {
    let mut daemon = Daemon::start_with(|path| {
        hosted_project(path);
        String::new()
    })
    .await;
    let mut local = daemon.session("local", "cli", &[]);
    let tools = local.request("tools/list", json!({})).await;
    let props = &tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "spawn_agent")
        .unwrap()["inputSchema"]["properties"];
    assert!(
        props["execution"].is_object()
            && props["repository"].is_object()
            && props["repo"].is_null()
    );
    let mut limited = daemon.session("limited", "cli", &["--max-sandbox", "read-only"]);
    assert_eq!(
        limited.call("spawn_agent", hosted_spawn("codex")).await["isError"],
        true
    );
    let task = local.task("spawn_agent", hosted_spawn("codex")).await;
    let done = local.until(&task, "completed").await;
    assert_eq!(text(&done["result"]), "Codex t1");
    let next = local
        .task(
            "followup_task",
            json!({"agent_id":"review","message":"again"}),
        )
        .await;
    assert_ne!(task, next);
    assert_eq!(
        text(&local.until(&next, "completed").await["result"]),
        "Codex t2"
    );
    let record = daemon.record(&next);
    assert_eq!(record["cloud"]["target"], "org/engine");
    assert!(record["worktree"].is_null());
    assert_eq!(
        limited.request("tasks/get", json!({"taskId":task})).await["error"]["code"],
        -32602
    );
    daemon.restart().await;
    assert_eq!(
        text(&local.until(&task, "completed").await["result"]),
        "Codex t1"
    );
    assert_eq!(
        text(&local.until(&next, "completed").await["result"]),
        "Codex t2"
    );
    let config = daemon.root.path().join("cloud.toml");
    let original = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!(
            "{original}repo = 'org/other'
"
        ),
    )
    .unwrap();
    daemon.restart().await;
    let mut pinned = daemon.session("pinned", "cli", &[]);
    let mismatch = pinned.call("spawn_agent", hosted_spawn("codex")).await;
    assert_eq!(mismatch["isError"], true);
    assert!(
        text(&mismatch).contains("configured cloud target"),
        "{mismatch}"
    );
    let disabled = std::fs::read_to_string(&config)
        .unwrap()
        .replace("external_mcp=true", "");
    std::fs::write(config, disabled).unwrap();
    daemon.restart().await;
    let mut fresh = daemon.session("other", "cli", &[]);
    let denied = fresh.call("spawn_agent", hosted_spawn("codex")).await;
    assert_eq!(denied["isError"], true);
    assert!(text(&denied).contains("disabled"));
    assert_eq!(
        local.request("tasks/get", json!({"taskId":task})).await["error"]["code"],
        -32602
    );
}

#[tokio::test]
async fn external_mcp_cloud_http_uses_only_selected_checkout_and_keeps_claude_receipts() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = port.local_addr().unwrap();
    drop(port);
    let url = format!("http://{address}/comradex");
    let mut daemon = Daemon::start_with(|path| {
        hosted_project(path);
        std::fs::create_dir(path.join("other")).unwrap();
        format!(
            "[proxy.remote_agents]\naddress = \"{address}\"\npublic_url = \"{url}\"\n\
           [proxy.remote_agents.projects]\ncode = {}\nother = {}\n",
            json!(path.join("project")),
            json!(path.join("other"))
        )
    })
    .await;
    let ready = async || {
        tokio::time::timeout(DEADLINE, async {
            while tokio::net::TcpStream::connect(address).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    };
    ready().await;
    let key = daemon.remote_key().await;
    let cloud = Remote::connect(&url, &key).await;
    let mut args = hosted_spawn("claude");
    args["project"] = json!("code");
    for extra in [
        json!({"repository":"../engine"}),
        json!({"repo":"other/repo"}),
        json!({"isolation":"worktree"}),
        json!({"show_in_codex":true}),
        json!({"sandbox":"workspace-write"}),
        json!({"harness":"acp"}),
    ] {
        let mut bad = args.clone();
        bad.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let error = cloud.call("spawn_agent", bad).await;
        assert_eq!(error["result"]["isError"], true, "{error}");
    }
    assert!(!daemon.root.path().join("prompt").exists());
    let pending = daemon.root.path().join("pending");
    std::fs::write(&pending, "").unwrap();
    let first = cloud.call("spawn_agent", args).await;
    let id = first["result"]["taskId"]
        .as_str()
        .unwrap_or_else(|| panic!("{first}"));
    // Claude has acknowledged the session, but no provider turn exists yet.
    let cancel = cloud.request("tasks/cancel", json!({"taskId":id})).await;
    assert!(
        cancel["error"]["message"]
            .as_str()
            .unwrap()
            .contains("provider"),
        "{cancel}"
    );
    daemon.stop().await;
    std::fs::remove_file(pending).unwrap();
    daemon.process = Daemon::serve(daemon.root.path()).await;
    ready().await;
    assert_eq!(
        text(&cloud.until(id, "completed").await["result"]),
        "Claude first"
    );
    assert_eq!(
        std::fs::read_to_string(daemon.root.path().join("starts")).unwrap(),
        "launch
"
    );
    let follow = json!({"agent_id":"review","project":"code","message":"again"});
    let next = cloud.call("followup_task", follow).await;
    let next_id = next["result"]["taskId"]
        .as_str()
        .unwrap_or_else(|| panic!("{next}"));
    assert_ne!(id, next_id);
    assert_eq!(
        text(&cloud.until(next_id, "completed").await["result"]),
        "Claude next"
    );
    let read = cloud
        .call("read_agent", json!({"project":"code","agent_id":"review"}))
        .await;
    assert!(text(&read["result"]).contains("Claude next"), "{read}");
    let wrong = cloud
        .call(
            "followup_task",
            json!({"project":"other","agent_id":"review","message":"again"}),
        )
        .await;
    assert_eq!(wrong["result"]["isError"], true);
    daemon.restart().await;
    ready().await;
    assert_eq!(
        text(&cloud.until(id, "completed").await["result"]),
        "Claude first"
    );
    assert_eq!(
        text(&cloud.until(next_id, "completed").await["result"]),
        "Claude next"
    );
    assert!(
        !daemon
            .codex_log()
            .iter()
            .any(|m| m["method"] == "thread/start")
    );
}

#[tokio::test]
async fn cloud_chats_run_agents_as_tasks_after_the_owner_lets_them_in() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = port.local_addr().unwrap();
    drop(port);
    // Under a path, as when it shares its host with another service.
    let url = format!("http://{address}/comradex");
    let mut daemon = Daemon::start_with(|path| {
        let other = path.join("other");
        std::fs::create_dir(&other).unwrap();
        let pkg = path.join("standalone");
        std::fs::create_dir(&pkg).unwrap();
        init_git_repo(&pkg);
        std::fs::create_dir(path.join("empty")).unwrap();
        let mut acp = Facade::fake_acp(path, "agy");
        acp.model = "fake-a".into();
        acp.include_models.clear();
        std::fs::write(
            claude_codex_server::local_acp::LocalAcp::config_path(path),
            serde_json::to_vec(&acp).unwrap(),
        )
        .unwrap();
        format!(
            "[proxy.remote_agents]\naddress = \"{address}\"\npublic_url = \"{url}\"\n\
             acp_full_access = true\n\
             [proxy.remote_agents.projects]\nmain = {}\nother = {}\npkg = {}\n",
            json!(path.join("project")),
            json!(other),
            json!(pkg)
        )
    })
    .await;
    let ready = async || {
        tokio::time::timeout(DEADLINE, async {
            while tokio::net::TcpStream::connect(address).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("remote agents should listen");
    };
    ready().await;
    let config = daemon.root.path().join("comradex.toml");
    let daemon_home = &daemon.root.path().to_owned();
    let command = async |option: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_comradex"))
            .arg("--config")
            .arg(&config)
            .args(["remote-agents", option])
            .env("HOME", daemon_home)
            .output()
            .await
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    let new_key = |output: &str| {
        let line = output
            .lines()
            .find_map(|line| line.strip_prefix("New owner key: "));
        line.unwrap().to_owned()
    };
    let key = new_key(&command("--new-key").await);
    let mut cloud = Remote::connect(&url, &key).await;
    cloud.meta["antigravity.google/conversation_id"] = json!("same-chat-across-projects");

    let found = cloud.request("server/discover", json!({})).await;
    let extensions = &found["result"]["capabilities"]["extensions"];
    assert!(extensions[TASKS].is_object());
    assert!(extensions[EVENTS].is_null());
    let events = cloud.post("events/list", json!({})).await;
    assert_eq!(events.status(), 404);
    assert_eq!(
        events.json::<Value>().await.unwrap()["error"]["code"],
        -32601
    );
    let listed = cloud.request("tools/list", json!({})).await;
    let tools = listed["result"]["tools"].as_array().unwrap();
    assert!(!tools.iter().any(|tool| tool["name"] == "wait_agent"));
    let spawn_tool = tools.iter().find(|tool| tool["name"] == "spawn_agent");
    let schema = &spawn_tool.unwrap()["inputSchema"];
    assert_eq!(
        schema["properties"]["project"]["enum"],
        json!(["main", "other", "pkg"])
    );
    let found = cloud.call("list_capabilities", json!({})).await;
    let ceiling = &result(&found["result"])["caller_ceiling"];
    assert_eq!(ceiling["sandbox"], "workspace-write", "{ceiling}");
    assert_eq!(ceiling["acp_sandbox"], "danger-full-access", "{ceiling}");
    let missing = cloud.call("spawn_agent", spawn("scout", "hello")).await;
    assert_eq!(missing["error"]["code"], -32602, "{missing}");

    // The run is a task, and its question is answered through the task.
    let within = |mut arguments: Value, project: &str| {
        arguments["project"] = json!(project);
        arguments
    };
    let started = cloud
        .call("spawn_agent", within(spawn("scout", "permission"), "main"))
        .await;
    assert_eq!(started["result"]["resultType"], "task", "{started}");
    let task = started["result"]["taskId"].as_str().unwrap().to_owned();
    assert!(
        task.starts_with("scout.") && task.ends_with("@main"),
        "{task}"
    );
    let waiting = cloud.until(&task, "input_required").await;
    let (question, request) = waiting["inputRequests"]
        .as_object()
        .unwrap()
        .iter()
        .next()
        .unwrap();
    assert_eq!(request["method"], "elicitation/create");
    let answer = |task: &str, question: &str| {
        json!({"taskId":task,"inputResponses":{question:{
            "action":"accept","content":{"decision":"Allow once"}}}})
    };
    cloud.request("tasks/update", answer(&task, question)).await;
    let done = cloud.until(&task, "completed").await;
    assert_eq!(text(&done["result"]), "Native Codex approved");

    // The checks on a task may come from a service that does not declare
    // questions. The chat that started it still gets to answer.
    let asking = cloud.meta.clone();
    let mut polling = asking.clone();
    polling["io.modelcontextprotocol/clientCapabilities"] = json!({"extensions":{TASKS:{}}});
    let again = json!({"agent_id":"scout","message":"permission","project":"main"});
    let started = cloud.call("followup_task", again.clone()).await;
    let polled = started["result"]["taskId"].as_str().unwrap().to_owned();
    cloud.meta = polling.clone();
    let waiting = cloud.until(&polled, "input_required").await;
    let question = waiting["inputRequests"].as_object().unwrap().keys().next();
    let still = cloud.until(&polled, "input_required").await;
    assert_eq!(still["inputRequests"], waiting["inputRequests"]);
    cloud
        .request("tasks/update", answer(&polled, question.unwrap()))
        .await;
    let done = cloud.until(&polled, "completed").await;
    assert_eq!(text(&done["result"]), "Native Codex approved");

    // Each project has its own agents, and local sessions do not see them.
    let listed = cloud.call("list_agents", json!({"project":"other"})).await;
    assert_eq!(result(&listed["result"])["agents"], json!([]));
    let elsewhere = task.replace("@main", "@other");
    let foreign = cloud
        .request("tasks/get", json!({"taskId":elsewhere}))
        .await;
    assert_eq!(foreign["error"]["code"], -32602, "{foreign}");
    assert!(foreign.get("result").is_none(), "{foreign}");
    let mut local = daemon.session("remote-main", "cli", &[]);
    let listed = result(&local.call("list_agents", json!({})).await);
    assert_eq!(listed["agents"], json!([]));
    let mut wide = within(spawn("wide", "hello"), "main");
    wide["sandbox"] = json!("danger-full-access");
    let refused = cloud.call("spawn_agent", wide).await;
    assert_eq!(refused["result"]["isError"], true, "{refused}");

    // A chat that cannot show a question has it declined, not left hanging.
    cloud.meta = polling;
    let started = cloud.call("followup_task", again).await;
    let mute = started["result"]["taskId"].as_str().unwrap().to_owned();
    let done = cloud.until(&mute, "completed").await;
    assert!(text(&done["result"]).starts_with("Native Codex denied"));
    cloud.meta = asking;

    // Stopping the task stops the agent.
    let hang = json!({"agent_id":"scout","message":"hang","project":"main"});
    let started = cloud.call("followup_task", hang).await;
    let hanging = started["result"]["taskId"].as_str().unwrap().to_owned();
    // Even if its folder is gone, which must not affect anything else either.
    let folder = daemon.root.path().join("project");
    let moved = daemon.root.path().join("moved");
    std::fs::rename(&folder, &moved).unwrap();
    for method in ["server/discover", "tools/list", "ping"] {
        let reply = cloud.request(method, json!({})).await;
        assert!(reply["result"].is_object(), "{reply}");
    }
    let refused = cloud
        .call("spawn_agent", within(spawn("late", "hello"), "main"))
        .await;
    assert_eq!(refused["result"]["isError"], true, "{refused}");
    let elsewhere = cloud
        .call("spawn_agent", within(spawn("late", "hello"), "other"))
        .await;
    assert_eq!(elsewhere["result"]["resultType"], "task", "{elsewhere}");
    cloud
        .request("tasks/cancel", json!({"taskId":hanging}))
        .await;
    cloud.until(&hanging, "cancelled").await;
    std::fs::rename(&moved, &folder).unwrap();

    // A directory containing checkouts must never be an agent's cwd, even
    // for a caller with an old tool list or a pre-isolation agent.
    let collection = daemon.root.path().join("other").canonicalize().unwrap();
    let engine = collection.join("engine");
    std::fs::create_dir(&engine).unwrap();
    init_git_repo(&engine);
    let upstream = daemon.root.path().join("upstream");
    std::fs::create_dir(&upstream).unwrap();
    init_git_repo(&upstream);
    std::fs::write(upstream.join("trunk-only"), "new").unwrap();
    for (dir, args) in [
        (&upstream, vec!["add", "trunk-only"]),
        (&upstream, vec!["commit", "-m", "advance trunk"]),
        (
            &engine,
            vec!["remote", "add", "origin", upstream.to_str().unwrap()],
        ),
    ] {
        assert!(
            std::process::Command::new("git")
                .current_dir(dir)
                .args(args)
                .status()
                .unwrap()
                .success()
        );
    }
    std::os::unix::fs::symlink(&engine, collection.join("alias")).unwrap();
    let listed = cloud.request("tools/list", json!({})).await;
    let tools = listed["result"]["tools"].as_array().unwrap();
    let schema = &tools.iter().find(|t| t["name"] == "spawn_agent").unwrap()["inputSchema"];
    assert_eq!(schema["properties"]["repository"]["type"], "string");
    let first = within(spawn("isolated", "hello"), "other");
    for bad in [
        json!({}),
        json!({"repository":"../engine"}),
        json!({"repository":"alias"}),
        json!({"repository":"engine","isolation":"inherit"}),
    ] {
        let mut args = first.clone();
        args.as_object_mut()
            .unwrap()
            .extend(bad.as_object().unwrap().clone());
        let denied = cloud.call("spawn_agent", args).await;
        assert_eq!(denied["result"]["isError"], true, "{denied}");
    }
    let old = cloud
        .call(
            "followup_task",
            json!({"project":"other","agent_id":"late","message":"hello"}),
        )
        .await;
    assert_eq!(old["result"]["isError"], true, "{old}");
    let mut args = first;
    args["repository"] = json!("engine");
    let start = cloud.call("spawn_agent", args).await;
    let id = start["result"]["taskId"].as_str().expect("isolated task");
    cloud.until(id, "completed").await;
    let record = daemon.record(id);
    let checkout = Path::new(record["worktree"]["path"].as_str().unwrap());
    let registry = daemon
        .record_path(id)
        .parent()
        .unwrap()
        .canonicalize()
        .unwrap();
    let managed = registry.join("worktrees");
    assert_eq!(checkout.parent(), Some(managed.as_path()));
    assert!(!checkout.starts_with(&collection));
    assert_eq!(record["sandbox"]["writableRoots"], json!([checkout]));
    assert!(checkout.join("trunk-only").is_file());
    assert!(!engine.join("trunk-only").exists());
    let start = cloud
        .call(
            "spawn_agent",
            json!({"name":"neon","project":"other","repository":"engine",
        "harness":"acp","model":"fake-a","message":"check-remote-checkout"}),
        )
        .await;
    let id = start["result"]["taskId"]
        .as_str()
        .unwrap_or_else(|| panic!("{start}"));
    let done = cloud.until(id, "completed").await;
    let agents = result(&cloud.call("list_agents", json!({"project":"other"})).await["result"]);
    let record = agents["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["name"] == "neon")
        .unwrap();
    let neon = Path::new(
        record["worktree_path"]
            .as_str()
            .unwrap_or_else(|| panic!("{record}")),
    );
    assert_ne!(checkout, neon);
    assert_eq!(neon.parent(), Some(managed.as_path()));
    assert_eq!(std::fs::read_dir(&collection).unwrap().count(), 2);
    assert!(
        text(&done["result"]).contains(neon.to_str().unwrap()),
        "{done}"
    );
    assert!(neon.join("agent-output").is_file());
    let again = json!({"project":"other","agent_id":"neon","message":"check-remote-checkout"});
    let next = cloud.call("followup_task", again.clone()).await;
    let done = cloud
        .until(
            next["result"]["taskId"]
                .as_str()
                .unwrap_or_else(|| panic!("{next}")),
            "completed",
        )
        .await;
    assert!(
        text(&done["result"]).contains(neon.to_str().unwrap()),
        "{done}"
    );
    assert!(!collection.join("stray").exists());
    assert!(!collection.join("engine-neon").exists());
    assert_eq!(
        std::fs::read_to_string(engine.join("README.md")).unwrap(),
        "repo\n"
    );

    // What the protocol and a browser may not do.
    let declared = cloud.meta.clone();
    cloud.meta["io.modelcontextprotocol/clientCapabilities"] = json!({});
    let undeclared = cloud.post("tasks/get", json!({"taskId":task})).await;
    assert_eq!(undeclared.status(), 400);
    let undeclared: Value = undeclared.json().await.unwrap();
    assert_eq!(undeclared["error"]["code"], -32021, "{undeclared}");
    cloud.meta = declared;
    let odd = cloud.message("tools/list", json!({}));
    let odd = odd.header("Mcp-Method", "tools/call").send().await.unwrap();
    assert_eq!(odd.status(), 400);
    let odd: Value = odd.json().await.unwrap();
    assert_eq!(odd["error"]["code"], -32020, "{odd}");
    assert_eq!(cloud.post("nothing/here", json!({})).await.status(), 404);
    let page = cloud.message("tools/list", json!({}));
    let page = page.header("Origin", "https://evil.example").send().await;
    assert_eq!(page.unwrap().status(), 403);
    let rebound = cloud.message("tools/list", json!({}));
    let rebound = rebound.header("Host", "evil.example").send().await;
    assert_eq!(rebound.unwrap().status(), 400);

    let standalone = cloud
        .call("spawn_agent", within(spawn("standalone", "hello"), "pkg"))
        .await;
    cloud.finish_delegation(&standalone).await;
    // An ACP lead passes the same checkout to both types of child.
    let children = |name: &str| {
        format!(
            "delegate:{}",
            json!([
                {"tool":"spawn_agent","arguments":{"name":name,"harness":"codex","model":"gpt-fake","message":"hello"}},
                {"tool":"wait_agent","arguments":{"agent_id":"$agent"}},
                {"tool":"spawn_agent","arguments":{"name":format!("{name}-acp"),"harness":"acp","model":"fake-a","message":"check-remote-checkout"}},
                {"tool":"wait_agent","arguments":{"agent_id":"$agent"}}
            ])
        )
    };
    let delegate =
        |name: &str| json!({"project":"other","agent_id":"neon","message":children(name)});
    let delegated = cloud.call("followup_task", delegate("before")).await;
    let details = cloud.finish_delegation(&delegated).await;
    assert!(
        text(&details["result"]).contains(neon.to_str().unwrap()),
        "{details}"
    );
    let nested_record = async |name: &str| {
        let list = result(&cloud.call("list_agents", json!({"project":"other"})).await["result"]);
        let child = list["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["name"] == name)
            .unwrap_or_else(|| panic!("{list}"));
        format!("nested.{}.", child["agent_id"].as_str().unwrap())
    };
    let nested = nested_record("before").await;
    assert_eq!(
        daemon.record(&nested)["sandbox"]["writableRoots"],
        json!([neon])
    );

    // Restart while a child shares its parent's checkout.
    let script = json!([{"tool":"spawn_agent","arguments":{
        "name":"carry-child","harness":"codex","sandbox":"read-only","model":"gpt-fake","message":"hang"}},
        {"tool":"wait_agent","arguments":{"agent_id":"$agent"}}]);
    let mut lead = within(
        spawn("carry-lead", &format!("delegate-script:{script}")),
        "other",
    );
    lead["repository"] = json!("engine");
    lead["sandbox"] = json!("read-only");
    let carry = cloud.call("spawn_agent", lead).await;
    let lead_task = carry["result"]["taskId"]
        .as_str()
        .unwrap_or_else(|| panic!("{carry}"));
    let carrying = tokio::time::timeout(DEADLINE, async {
        loop {
            let list =
                result(&cloud.call("list_agents", json!({"project":"other"})).await["result"]);
            if let Some(agent) = list["agents"]
                .as_array()
                .unwrap()
                .iter()
                .find(|a| a["name"] == "carry-child" && a["status"] == "running")
            {
                break format!("nested.{}.", agent["agent_id"].as_str().unwrap());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();

    // Change the worktree root, remap one project, and narrow the ceiling.
    let custom = collection.join("separate checkouts");
    let original = std::fs::read_to_string(&config).unwrap();
    let with_root = |root: &Path| {
        original.replacen(
            "[proxy]",
            &format!("[proxy]\nworktree_root = {}", json!(root)),
            1,
        )
    };
    let invalid = daemon.root.path().join("relative.toml");
    std::fs::write(&invalid, with_root(Path::new("relative"))).unwrap();
    let checked = Command::new(env!("CARGO_BIN_EXE_comradex"))
        .arg("--config")
        .arg(&invalid)
        .arg("check")
        .output()
        .await
        .unwrap();
    assert!(!checked.status.success());
    assert!(String::from_utf8_lossy(&checked.stderr).contains("worktree_root"));
    let updated = with_root(&custom)
        .replace(
            "[proxy.remote_agents]",
            "[proxy.remote_agents]\nmax_sandbox = \"read-only\"",
        )
        .replace(
            &json!(daemon.root.path().join("standalone")).to_string(),
            &json!(daemon.root.path().join("empty")).to_string(),
        );
    std::fs::write(&config, updated).unwrap();
    assert!(!custom.exists());

    // The login and the tasks outlive a restart of the service.
    daemon.restart().await;
    ready().await;
    let form = [
        ("grant_type", "refresh_token"),
        ("client_id", &cloud.client),
        ("refresh_token", &cloud.refresh),
    ];
    let tokens = cloud.tokens(&form).await.unwrap();
    cloud.keep(&tokens);
    let kept = cloud.until(&hanging, "cancelled").await;
    assert_eq!(kept["taskId"], hanging);
    cloud.until(lead_task, "completed").await;
    let recovered = daemon.recorded(&carrying, "completed").await;
    assert!(
        recovered["report"]
            .as_str()
            .unwrap()
            .starts_with(CARRIED_ON),
        "{recovered}"
    );
    let stale = cloud
        .call(
            "followup_task",
            json!({"project":"pkg","agent_id":"standalone","message":"again"}),
        )
        .await;
    assert_eq!(stale["result"]["isError"], true, "{stale}");
    let resumed = cloud.call("followup_task", again).await;
    let done = cloud
        .until(resumed["result"]["taskId"].as_str().unwrap(), "completed")
        .await;
    assert!(
        text(&done["result"]).contains(neon.to_str().unwrap()),
        "{done}"
    );

    assert!(
        !custom.exists(),
        "resuming an existing checkout must not relocate it"
    );
    let delegated = cloud.call("followup_task", delegate("after")).await;
    let details = cloud.finish_delegation(&delegated).await;
    assert!(
        text(&details["result"]).contains(neon.to_str().unwrap()),
        "{details}"
    );
    let list = result(&cloud.call("list_agents", json!({"project":"other"})).await["result"]);
    let after = list["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["name"] == "after")
        .unwrap();
    assert_eq!(
        daemon.record(&format!("nested.{}.", after["agent_id"].as_str().unwrap()))["sandbox"]["type"],
        "readOnly"
    );
    let spawn_custom = |name: &str| {
        json!({"name":name,"project":"other","repository":"engine",
        "harness":"acp","model":"fake-a","message":"check-remote-checkout"})
    };
    for name in ["first-custom", "second-custom"] {
        let started = cloud.call("spawn_agent", spawn_custom(name)).await;
        let task = started["result"]["taskId"]
            .as_str()
            .unwrap_or_else(|| panic!("{started}"));
        let done = cloud.until(task, "completed").await;
        assert_eq!(done["result"]["isError"], false, "{done}");
        let agents = result(&cloud.call("list_agents", json!({"project":"other"})).await["result"]);
        let agent = agents["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["name"] == name)
            .unwrap();
        let path = Path::new(agent["worktree_path"].as_str().unwrap());
        assert_eq!(path.parent(), Some(custom.as_path()));
        assert!(path.join("agent-output").is_file());
        assert!(text(&done["result"]).contains(path.to_str().unwrap()));
        if name == "first-custom" {
            std::fs::set_permissions(&custom, std::fs::Permissions::from_mode(0o750)).unwrap();
        }
    }
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(&custom).unwrap().permissions().mode() & 0o777,
        0o750
    );
    assert_eq!(std::fs::read_dir(&custom).unwrap().count(), 2);

    // Revoking stops what the chats left running, but not a local session's agent.
    let started = cloud
        .call("spawn_agent", within(spawn("left", "hang"), "main"))
        .await;
    assert_eq!(started["result"]["resultType"], "task", "{started}");
    let hanging = started["result"]["taskId"].as_str().unwrap().to_owned();
    let mut local = daemon.session("session-b", "cli", &[]);
    let kept = local.task("spawn_agent", spawn("local", "hang")).await;
    let revoked = command("--revoke-all").await;
    assert!(revoked.contains("Disconnected 1 "), "{revoked}");
    assert!(revoked.contains("Stopped 1 "), "{revoked}");
    assert_eq!(cloud.post("tools/list", json!({})).await.status(), 401);
    let state = local.request("tasks/get", json!({"taskId":kept})).await;
    assert_eq!(state["result"]["status"], "working", "{state}");
    assert_ne!(new_key(&revoked), key);
    let cloud = Remote::connect(&url, &new_key(&revoked)).await;
    cloud.until(&hanging, "cancelled").await;

    // Nor is their work carried on if the service was not running meanwhile.
    let started = cloud
        .call("spawn_agent", within(spawn("late", "hang"), "main"))
        .await;
    let late = started["result"]["taskId"].as_str().unwrap().to_owned();
    daemon.stop().await;
    let revoked = command("--revoke-all").await;
    assert!(revoked.contains("Stopped 1 "), "{revoked}");
    assert_eq!(daemon.record(&late)["status"], "interrupted");
    daemon.process = Daemon::serve(daemon.root.path()).await;
    let done = local.until(&kept, "completed").await;
    assert!(text(&done["result"]).starts_with(CARRIED_ON), "{done}");
    assert_eq!(daemon.record(&late)["status"], "interrupted");
}
