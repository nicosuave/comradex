//! Deterministic stand-in for genuine `codex app-server`, used to test the
//! local router. Threads live in memory; `FAKE_CODEX_THREADS=n` seeds `n`
//! persisted threads with descending timestamps. `fake/state` reports what the
//! router asked of this backend. Sections start with Codex's built-in pinned
//! section; `threadSection/list` pages two sections at a time.
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{self, BufRead, BufReader, Write},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

struct Mcp {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    serial: u64,
}

impl Mcp {
    fn start(config: &Value) -> Self {
        let mut child = Command::new(config["command"].as_str().unwrap())
            .args(
                config["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|arg| arg.as_str().unwrap()),
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut mcp = Self {
            input: child.stdin.take().unwrap(),
            output: BufReader::new(child.stdout.take().unwrap()),
            child,
            serial: 0,
        };
        mcp.request("initialize",json!({"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"fake-codex","version":"1"}}));
        writeln!(
            mcp.input,
            "{}",
            json!({"jsonrpc":"2.0","method":"notifications/initialized"})
        )
        .unwrap();
        let tools = mcp.request("tools/list", json!({}));
        assert!(
            tools["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["name"] == "spawn_agent")
        );
        mcp
    }
    fn request(&mut self, method: &str, params: Value) -> Value {
        self.serial += 1;
        writeln!(
            self.input,
            "{}",
            json!({"jsonrpc":"2.0","id":self.serial,"method":method,"params":params})
        )
        .unwrap();
        self.input.flush().unwrap();
        loop {
            let mut line = String::new();
            assert!(
                self.output.read_line(&mut line).unwrap() > 0,
                "MCP closed before replying"
            );
            let reply: Value = serde_json::from_str(&line).unwrap();
            if reply["id"] == self.serial {
                return reply;
            }
        }
    }
}
impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

type Histories = Arc<Mutex<HashMap<String, Vec<Value>>>>;

fn complete(thread: &str, turn: &str, text: &str, status: &str, histories: &Histories) {
    let item = json!({"type":"agentMessage","id":uuid::Uuid::new_v4().to_string(),"text":text,"phase":"final_answer"});
    let turn = json!({"id":turn,"status":status,"items":[item],
        "error":if status == "failed" { json!({"message":text}) } else { Value::Null }});
    let mut history = histories.lock().unwrap();
    let turns = history.entry(thread.into()).or_default();
    if let Some(entry) = turns.iter_mut().find(|entry| entry["id"] == turn["id"]) {
        *entry = turn.clone();
    } else {
        turns.push(turn.clone());
    }
    drop(history);
    emit(
        json!({"method":"item/completed","params":{"threadId":thread,"turnId":turn["id"],"item":item}}),
    );
    emit(json!({"method":"turn/completed","params":{"threadId":thread,"turn":turn}}));
}

/// Genuine Codex keeps threads on disk. Only tests that restart it need that.
struct Disk(Option<std::path::PathBuf>);

impl Disk {
    fn new(log: Option<&std::ffi::OsStr>, home: Option<&str>) -> Self {
        Self(log.map(|log| {
            let home = home.unwrap_or_default().replace('/', "-");
            std::path::PathBuf::from(format!("{}{home}.threads", log.to_string_lossy()))
        }))
    }

    fn load(&self) -> Option<Value> {
        serde_json::from_slice(&std::fs::read(self.0.as_ref()?).ok()?).ok()
    }

    fn save(
        &self,
        serial: u64,
        threads: &[Value],
        effective: &HashMap<String, Value>,
        histories: &Histories,
    ) {
        if let Some(path) = &self.0 {
            let histories = &*histories.lock().unwrap();
            let state = json!({"serial":serial,"threads":threads,"effective":effective,
                "histories":histories});
            std::fs::write(path, state.to_string()).unwrap();
        }
    }
}

fn substitute(value: &mut Value, agent: &str) {
    match value {
        Value::String(text) if text == "$agent" => *text = agent.into(),
        Value::Array(values) => {
            for value in values {
                substitute(value, agent);
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                substitute(value, agent);
            }
        }
        _ => {}
    }
}

fn script(
    thread: String,
    turn: String,
    actions: Vec<Value>,
    mcp: Arc<Mutex<Mcp>>,
    histories: Histories,
    cancel: Arc<AtomicBool>,
) {
    std::thread::spawn(move || {
        let mut agent = String::new();
        let mut results = vec![];
        for mut action in actions {
            if cancel.load(Ordering::Acquire) {
                return;
            }
            // Leave this turn in progress until the test interrupts it.
            if action["hold_turn"] == true {
                return;
            }
            substitute(&mut action, &agent);
            let reply = mcp.lock().unwrap().request(
                "tools/call",
                json!({"name":action["tool"],"arguments":action["arguments"],
                    "_meta":action.get("meta").cloned().unwrap_or_else(||json!({"threadId":thread,
                        "x-codex-turn-metadata":{"thread_id":thread,"turn_id":turn}}))}),
            );
            let result = reply["result"].clone();
            if let Some(text) = result["content"][0]["text"].as_str()
                && let Ok(value) = serde_json::from_str::<Value>(text)
                && let Some(id) = value["agent_id"].as_str()
            {
                agent = id.into();
            }
            results.push(result);
        }
        if !cancel.load(Ordering::Acquire) {
            complete(
                &thread,
                &turn,
                &json!(results).to_string(),
                "completed",
                &histories,
            );
        }
    });
}

fn settings(params: &Value) -> Value {
    let sandbox = match params["sandbox"].as_str().unwrap_or("danger-full-access") {
        "workspace-write" => {
            let config = &params["config"]["sandbox_workspace_write"];
            json!({"type":"workspaceWrite","writableRoots":config["writable_roots"].as_array().cloned().unwrap_or_default(),
                "networkAccess":config["network_access"].as_bool().unwrap_or(false),"excludeSlashTmp":config["exclude_slash_tmp"].as_bool().unwrap_or(false),
                "excludeTmpdirEnvVar":config["exclude_tmpdir_env_var"].as_bool().unwrap_or(false)})
        }
        "read-only" => json!({"type":"readOnly","networkAccess":false}),
        _ => json!({"type":"dangerFullAccess"}),
    };
    json!({"cwd":params["cwd"].as_str().map(str::to_owned).unwrap_or_else(||std::env::current_dir().unwrap().to_string_lossy().into()),
        "approvalPolicy":params["approvalPolicy"].as_str().unwrap_or("on-request"),
        "approvalsReviewer":params["approvalsReviewer"].as_str().unwrap_or("user"),
        "sandbox":sandbox,"disabledPluginIds":params["disabledPluginIds"].as_array().cloned().unwrap_or_default(),
        "runtimeWorkspaceRoots":params["runtimeWorkspaceRoots"].as_array().cloned().unwrap_or_default(),
        "reasoningEffort":params["config"]["model_reasoning_effort"],"activePermissionProfile":null})
}

fn emit(value: Value) {
    let mut out = io::stdout().lock();
    if let Err(error) = writeln!(out, "{value}").and_then(|()| out.flush())
        && !matches!(
            error.kind(),
            io::ErrorKind::BrokenPipe
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::NotConnected
        )
    {
        panic!("write fake codex stdout: {error}");
    }
}

fn update_settings(
    thread: &str,
    params: &Value,
    effective: &mut HashMap<String, Value>,
    notify: bool,
) {
    let Some(settings) = effective.get_mut(thread) else {
        return;
    };
    let previous = settings.clone();
    if let Some(model) = params["collaborationMode"]["settings"]["model"]
        .as_str()
        .or_else(|| params["model"].as_str())
    {
        settings["model"] = json!(model);
    }
    for field in [
        "cwd",
        "approvalPolicy",
        "approvalsReviewer",
        "disabledPluginIds",
    ] {
        if let Some(value) = params.get(field).filter(|value| !value.is_null()) {
            settings[field] = value.clone();
        }
    }
    if let Some(policy) = params.get("sandboxPolicy").filter(|value| !value.is_null()) {
        settings["sandbox"] = policy.clone();
    }
    if notify && *settings != previous {
        let mut reported = settings.clone();
        reported["sandboxPolicy"] = reported.as_object_mut().unwrap().remove("sandbox").unwrap();
        emit(json!({"method":"thread/settings/updated","params":{
            "threadId":thread,"threadSettings":reported}}));
    }
}

fn thread(id: &str, created: i64, model: &str, turns: usize) -> Value {
    json!({"id": id, "preview": "", "modelProvider": "openai", "model": model, "source":"appServer",
        "createdAt": created, "updatedAt": created, "recencyAt": created, "turns": [],
        "status": {"type": "idle"}, "fakeTurns": turns})
}

const PINNED_SECTION: &str = "01984de2-8f74-7c91-a3b2-5c5e937cf318";

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "--version") {
        println!("codex-cli 9.9.9-fake");
        return;
    }
    assert!(
        args.iter().any(|arg| arg == "app-server"),
        "unexpected fake codex invocation: {args:?}"
    );
    let seeded: i64 = std::env::var("FAKE_CODEX_THREADS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    // Seeded threads predate everything the test creates afterwards.
    let mut threads: Vec<Value> = (0..seeded)
        .map(|n| thread(&format!("codex-seed-{n:03}"), 1_000 + n * 10, "gpt-fake", 1))
        .collect();
    let mut unsubscribed: Vec<String> = vec![];
    let mut requests: Vec<String> = vec![];
    let mut app_params: Vec<Value> = vec![];
    let mut thread_configs = HashMap::<String, Value>::new();
    let mut sections = vec![json!({"id": PINNED_SECTION, "name": "Pinned", "appearance": null})];
    // Section id -> member thread ids in position order.
    let mut members = HashMap::<String, Vec<String>>::new();
    let mut serial = 0u64;
    let mut default_model = "gpt-fake".to_owned();
    let mut notify_settings = true;
    let mut effective = HashMap::<String, Value>::new();
    let mut mcps = HashMap::<String, Arc<Mutex<Mcp>>>::new();
    let histories: Histories = Arc::new(Mutex::new(HashMap::new()));
    let mut active = HashMap::<String, (String, Arc<AtomicBool>)>::new();
    let mut permissions = HashMap::<String, (String, String)>::new();
    let mut closed = std::collections::HashSet::<String>::new();
    let mut overruled = std::collections::HashSet::<String>::new();
    let mut pending_cua_elicit = HashMap::<String, Value>::new();
    let cua_enabled = std::env::var("FAKE_CODEX_CUA").as_deref() == Ok("1");
    let cua_log = std::env::var("FAKE_CODEX_CUA_LOG").ok();
    let mut held_searches = HashMap::<(String, String), Value>::new();
    // Every request of every fake Codex in a daemon, with the home it used.
    let log = std::env::var_os("FAKE_CODEX_LOG");
    let home = std::env::var("CODEX_HOME").ok();
    let mut renewals = HashMap::<String, (String, String)>::new();
    let mut closing = std::collections::HashSet::<String>::new();
    let disk = Disk::new(log.as_deref(), home.as_deref());
    if let Some(saved) = disk.load() {
        serial = saved["serial"].as_u64().unwrap();
        threads = saved["threads"].as_array().unwrap().clone();
        effective = serde_json::from_value(saved["effective"].clone()).unwrap();
        let mut kept: HashMap<String, Vec<Value>> =
            serde_json::from_value(saved["histories"].clone()).unwrap();
        for turn in kept.values_mut().flatten() {
            if turn["status"] == "inProgress" {
                turn["status"] = json!("interrupted");
            }
        }
        *histories.lock().unwrap() = kept;
        closed.extend(threads.iter().map(|t| t["id"].as_str().unwrap().to_owned()));
    }
    for line in io::stdin().lock().lines() {
        let line = match line {
            Ok(line) => line,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
                ) =>
            {
                break;
            }
            Err(error) => panic!("read fake codex stdin: {error}"),
        };
        disk.save(serial, &threads, &effective, &histories);
        let message: Value = serde_json::from_str(&line).unwrap();
        let Some(method) = message["method"].as_str() else {
            if let Some(call_id) = pending_cua_elicit.remove(message["id"].as_str().unwrap_or("")) {
                let accepted = message["result"]["action"] == "accept";
                emit(json!({
                    "id": call_id,
                    "result": {
                        "isError": !accepted,
                        "content": [
                            {"type": "text", "text": if accepted { "cua approved: Chess.app" } else { "cua denied" }},
                            {"type": "image", "mimeType": "image/png", "data": "iVBORw0KGgo="}
                        ]
                    }
                }));
                continue;
            }
            if let Some((thread, turn)) = renewals.remove(message["id"].as_str().unwrap_or("")) {
                let report = message["result"].to_string();
                complete(&thread, &turn, &report, "completed", &histories);
                continue;
            }
            if let Some((thread, turn)) = permissions.remove(message["id"].as_str().unwrap_or("")) {
                let allowed = message["result"]["decision"] == "accept"
                    || message["result"]["decision"] == "acceptForSession";
                complete(
                    &thread,
                    &turn,
                    if allowed {
                        "Native Codex approved"
                    } else {
                        "Native Codex denied"
                    },
                    "completed",
                    &histories,
                );
            }
            continue;
        };
        let Some(id) = message.get("id").cloned() else {
            continue;
        };
        requests.push(method.to_owned());
        let p = &message["params"];
        if let Some(path) = &log {
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .unwrap();
            let entry = json!({"home":home,"args":args,"method":method,"params":p});
            file.write_all(format!("{entry}\n").as_bytes()).unwrap();
        }
        let result = match method {
            "getAuthStatus" => {
                use base64::Engine as _;
                let claims = json!({"renewed":p["refreshToken"],
                    "https://api.openai.com/auth":{"chatgpt_account_id":"fixture-account"}});
                let claims =
                    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(claims.to_string());
                Ok(json!({"authMethod":"chatgpt","authToken":format!("fixture.{claims}.token")}))
            }
            "account/login/start" => Ok(json!({"type":p["type"]})),
            // As in Codex, a chat that was let go cannot be resumed until it closed.
            "thread/resume"
                if log.is_some() && closing.remove(p["threadId"].as_str().unwrap_or("")) =>
            {
                Err("thread is closing; retry thread/resume after the thread is closed")
            }
            "initialize" => {
                notify_settings = p["capabilities"]["optOutNotificationMethods"]
                    .as_array()
                    .is_none_or(|methods| !methods.contains(&json!("thread/settings/updated")));
                Ok(
                    json!({"userAgent": "codex_cli_rs/9.9.9-fake", "codexHome": "/fake",
                    "platformFamily": "unix", "platformOs": "macos", "args": args}),
                )
            }
            "model/list" => Ok(json!({"data": [
                {"id": "gpt-fake", "model": "gpt-fake", "displayName": "GPT Fake", "isDefault": true,
                    "supportedReasoningEfforts":[{"reasoningEffort":"persistent","description":"Keep working on long-running tasks"}],
                    "serviceTiers": [{"id":"ultrafast", "name":"Ultrafast", "description":"Fixture speed tier"}]},
                {"id": "gpt-fake-mini", "model": "gpt-fake-mini", "displayName": "GPT Fake Mini", "isDefault": false}
            ], "nextCursor": null})),
            "skills/list" => Ok(json!({"data": [], "nextCursor": null})),
            "mcpServerStatus/list" => {
                if cua_enabled && (p["serverName"].is_null() || p["serverName"] == "cua_repl") {
                    Ok(json!({
                        "data": [{
                            "name": "cua_repl",
                            "environmentId": "local",
                            "pluginId": "unified-computer-use@openai-bundled",
                            "tools": {
                                "turn_ended": {
                                    "name": "turn_ended",
                                    "description": "internal turn_ended hook",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {
                                            "hook_event_name": {"type": "string"},
                                            "session_id": {"type": "string"},
                                            "turn_id": {"type": "string"}
                                        },
                                        "required": ["hook_event_name", "session_id", "turn_id"],
                                        "additionalProperties": false
                                    }
                                },
                                "js": {
                                    "name": "js",
                                    "description": "Control native apps or browsers via cua_repl.",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {
                                            "code": {"type": "string"},
                                            "title": {"type": "string"}
                                        },
                                        "required": ["code"],
                                        "additionalProperties": false
                                    }
                                },
                                "js_reset": {
                                    "name": "js_reset",
                                    "description": "Reset persistent cua_repl JS session.",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {},
                                        "additionalProperties": false
                                    }
                                }
                            }
                        }],
                        "nextCursor": null
                    }))
                } else {
                    Ok(json!({"data": [], "nextCursor": null}))
                }
            }
            "mcpServer/tool/call" if cua_enabled && p["server"] == "cua_repl" => {
                let tool = p["tool"].as_str().unwrap_or("");
                let thread_id = p["threadId"].as_str().unwrap_or("");
                if let Some(path) = &cua_log {
                    let mut file = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)
                        .unwrap();
                    writeln!(
                        file,
                        "{}",
                        json!({"threadId": thread_id, "tool": tool, "arguments": p["arguments"]})
                    )
                    .unwrap();
                }
                match tool {
                    "js" => {
                        let code = p["arguments"]["code"].as_str().unwrap_or("");
                        if code.contains("elicit") {
                            serial += 1;
                            let req_id = format!("cua-elicit-{serial}");
                            pending_cua_elicit.insert(req_id.clone(), id);
                            emit(json!({
                                "id": req_id,
                                "method": "mcpServer/elicitation/request",
                                "params": {
                                    "threadId": thread_id,
                                    "turnId": null,
                                    "serverName": "cua_repl",
                                    "mode": "form",
                                    "message": "Allow controlling Chess.app?",
                                    "requestedSchema": {"type": "object", "properties": {}}
                                }
                            }));
                            continue;
                        }
                        Ok(json!({
                            "isError": false,
                            "content": [
                                {"type": "text", "text": format!("cua eval({thread_id}): {code}")},
                                {"type": "image", "mimeType": "image/png", "data": "iVBORw0KGgo="}
                            ]
                        }))
                    }
                    "js_reset" => Ok(json!({
                        "isError": false,
                        "content": [{"type": "text", "text": "js kernel reset"}]
                    })),
                    "turn_ended" => Ok(json!({
                        "isError": false,
                        "content": [{"type": "text", "text": "{}"}]
                    })),
                    _ => Err("unknown cua_repl tool"),
                }
            }
            "config/read" => Ok(json!({"config":{"model":default_model}})),
            "config/batchWrite" => {
                for edit in p["edits"].as_array().into_iter().flatten() {
                    if edit["keyPath"] == "model" {
                        default_model = edit["value"].as_str().unwrap().to_owned();
                    }
                }
                Ok(
                    json!({"status":"ok","version":"fake-config-version","filePath":"/fake/config.toml","overriddenMetadata":null}),
                )
            }
            "thread/start" => {
                let provider = p["modelProvider"].as_str().unwrap_or("openai");
                if p["model"] == "mlx-start-fails" {
                    emit(
                        json!({"id":id,"error":{"code":-32600,"message":"fixture refused MLX start"}}),
                    );
                    continue;
                }
                serial += 1;
                let id = format!("0199{serial:04}-0000-7000-8000-000000000000");
                let model = p["model"].as_str().unwrap_or("gpt-fake");
                let created = 2_000_000_000 + serial as i64;
                let mut started = thread(&id, created, model, 0);
                started["modelProvider"] = json!(provider);
                if p["ephemeral"] == json!(true) {
                    started["ephemeral"] = json!(true);
                }
                thread_configs.insert(id.clone(), p["config"].clone());
                effective.insert(id.clone(), settings(p));
                if p["config"]["mcp_servers.comradex_agents"].is_object() {
                    mcps.insert(
                        id.clone(),
                        Arc::new(Mutex::new(Mcp::start(
                            &p["config"]["mcp_servers.comradex_agents"],
                        ))),
                    );
                }
                if p["ephemeral"] != json!(true) {
                    threads.push(started.clone());
                }
                emit(json!({"method": "thread/started", "params": {"thread": started}}));
                let mut result = effective[&id].clone();
                result["thread"] = started;
                result["model"] = json!(model);
                result["modelProvider"] = json!(provider);
                Ok(result)
            }
            "turn/start" => {
                if p["input"].as_array().into_iter().flatten().any(|part| {
                    part["text"]
                        .as_str()
                        .is_some_and(|text| text.contains("fail-turn-start"))
                }) {
                    emit(
                        json!({"id":id,"error":{"code":-32603,"message":"fixture refused turn start"}}),
                    );
                    continue;
                }
                let thread_id = p["threadId"].as_str().unwrap_or("");
                update_settings(thread_id, p, &mut effective, notify_settings);
                match threads.iter_mut().find(|t| t["id"] == thread_id) {
                    Some(thread) => {
                        thread["fakeTurns"] = json!(thread["fakeTurns"].as_u64().unwrap() + 1);
                        if let Some(model) = p["model"].as_str() {
                            thread["model"] = json!(model);
                        }
                        serial += 1;
                        let turn = json!({"id": format!("codex-turn-{serial}"), "items": [], "status": "inProgress"});
                        let turn_id = turn["id"].as_str().unwrap().to_owned();
                        let cancel = Arc::new(AtomicBool::new(false));
                        active.insert(thread_id.into(), (turn_id.clone(), cancel.clone()));
                        histories
                            .lock()
                            .unwrap()
                            .entry(thread_id.into())
                            .or_default()
                            .push(turn.clone());
                        disk.save(serial, &threads, &effective, &histories);
                        emit(json!({"id": id, "result": {"turn": turn}}));
                        emit(
                            json!({"method": "turn/started", "params": {"threadId": thread_id, "turn": turn}}),
                        );
                        let text = p["input"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|part| part["text"].as_str())
                            .collect::<Vec<_>>()
                            .join("\n");
                        if let Some(script_text) = text.strip_prefix("delegate-script:") {
                            let actions: Vec<Value> = serde_json::from_str(script_text).unwrap();
                            script(
                                thread_id.into(),
                                turn_id,
                                actions,
                                mcps[thread_id].clone(),
                                histories.clone(),
                                cancel,
                            );
                        } else if text == "provider error" {
                            let error = "The model provider refused the request";
                            complete(thread_id, &turn_id, error, "failed", &histories);
                        } else if text == "renew login" {
                            let request = format!("renew-login-{serial}");
                            renewals.insert(request.clone(), (thread_id.into(), turn_id));
                            emit(
                                json!({"id":request,"method":"account/chatgptAuthTokens/refresh",
                                "params":{"reason":"unauthorized"}}),
                            );
                        } else if text == "hang" {
                            // Await native steering or interruption from the router.
                        } else if text == "permission"
                            && effective[thread_id]["approvalPolicy"] != "never"
                        {
                            let request = format!("native-codex-approval-{serial}");
                            permissions
                                .insert(request.clone(), (thread_id.into(), turn_id.clone()));
                            emit(
                                json!({"id":request,"method":"item/commandExecution/requestApproval","params":{
                                "threadId":thread_id,"turnId":turn_id,"itemId":"native-command","command":"printf fixture","cwd":effective[thread_id]["cwd"]}}),
                            );
                        } else {
                            if text == "too risky" {
                                emit(
                                    json!({"method":"item/autoApprovalReview/completed","params":{
                                    "threadId":thread_id,"turnId":turn_id,"reviewId":format!("review-{serial}"),
                                    "targetItemId":"native-command","startedAtMs":1,"completedAtMs":2,
                                    "decisionSource":"agent","review":{"status":"denied","riskLevel":"high",
                                        "userAuthorization":"low","rationale":"Outside the project"},
                                    "action":{"type":"command","source":"unifiedExec",
                                        "command":"touch /outside","cwd":effective[thread_id]["cwd"]}}}),
                                );
                            }
                            let report = if text == "permission" {
                                "Native Codex denied without prompting".to_owned()
                            } else if text.contains("touch /outside") {
                                format!("Overruled: {}", overruled.contains(thread_id))
                            } else if text == "report service tier" {
                                p["serviceTierForTurn"]
                                    .as_str()
                                    .unwrap_or("default")
                                    .to_owned()
                            } else {
                                format!("Codex: {text}")
                            };
                            complete(thread_id, &turn_id, &report, "completed", &histories);
                        }
                        continue;
                    }
                    None => Err("thread not found"),
                }
            }
            "fs/readFile"
                if p["path"]
                    .as_str()
                    .is_some_and(|path| path.ends_with("/desktop-private.png")) =>
            {
                Ok(json!({"dataBase64":"iVBORw0KGgpzY3JlZW5zaG90"}))
            }
            "thread/read" | "thread/resume" => {
                let thread_id = p["threadId"].as_str().unwrap();
                // Genuine Codex opens a closed thread with its configured
                // sandbox unless told otherwise, and an open one as it is.
                if method == "thread/resume"
                    && closed.remove(thread_id)
                    && let Some(settings) = effective.get_mut(thread_id)
                {
                    settings["sandbox"] = self::settings(p)["sandbox"].clone();
                }
                if method == "thread/resume"
                    && p["config"]["mcp_servers.comradex_agents"].is_object()
                {
                    mcps.insert(
                        thread_id.into(),
                        Arc::new(Mutex::new(Mcp::start(
                            &p["config"]["mcp_servers.comradex_agents"],
                        ))),
                    );
                }
                threads
                    .iter_mut()
                    .find(|t| t["id"] == thread_id)
                    .map(|t| {
                        if method == "thread/resume" && t["modelProvider"] == "claudex-local" {
                            // Genuine Codex uses its current config default when
                            // resuming a local-provider thread without a model.
                            t["model"] = p["model"].as_str().unwrap_or(&default_model).into();
                        }
                        let mut thread = t.clone();
                        thread["turns"] = json!(
                            histories
                                .lock()
                                .unwrap()
                                .get(thread_id)
                                .cloned()
                                .unwrap_or_default()
                        );
                        let mut result = effective
                            .get(thread_id)
                            .cloned()
                            .unwrap_or_else(|| json!({}));
                        result["thread"] = thread;
                        result["model"] = t["model"].clone();
                        result["modelProvider"] = t["modelProvider"].clone();
                        if p["initialTurnsPage"].is_object() {
                            result["initialTurnsPage"] = json!({"data":result["thread"]["turns"]});
                        }
                        result
                    })
                    .ok_or("thread not found")
            }
            "thread/timeline/list" => {
                let thread = p["threadId"].as_str().unwrap();
                let histories = histories.lock().unwrap();
                let turns = histories.get(thread).map_or(&[][..], Vec::as_slice);
                claude_codex_server::timeline::list(thread, turns, p)
                    .map_err(|_| "invalid timeline cursor")
            }
            "thread/turns/list" | "thread/items/list" | "thread/items/read" => {
                let histories = histories.lock().unwrap();
                let turns = histories.get(p["threadId"].as_str().unwrap());
                if method == "thread/turns/list" {
                    Ok(json!({"data":turns.cloned().unwrap_or_default()}))
                } else {
                    let entries: Vec<_> = turns
                        .into_iter()
                        .flatten()
                        .filter(|turn| p["turnId"].is_null() || p["turnId"] == turn["id"])
                        .flat_map(|turn| {
                            turn["items"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .map(|item| json!({"turnId":turn["id"],"item":item}))
                        })
                        .filter(|entry| {
                            p["itemIds"]
                                .as_array()
                                .is_none_or(|ids| ids.contains(&entry["item"]["id"]))
                        })
                        .collect();
                    Ok(json!({"data":entries}))
                }
            }
            "turn/interrupt" => match active.get(p["threadId"].as_str().unwrap()) {
                Some((turn, cancel)) if *turn == p["turnId"] => {
                    cancel.store(true, Ordering::Release);
                    complete(
                        p["threadId"].as_str().unwrap(),
                        turn,
                        "Native Codex interrupted",
                        "interrupted",
                        &histories,
                    );
                    Ok(json!({}))
                }
                _ => Err("no matching native turn"),
            },
            "thread/approveGuardianDeniedAction"
                if closed.contains(p["threadId"].as_str().unwrap()) =>
            {
                Err("thread not found")
            }
            "thread/approveGuardianDeniedAction"
                if p["event"]["status"] == "denied"
                    && p["event"]["action"]["source"] == "unified_exec" =>
            {
                overruled.insert(p["threadId"].as_str().unwrap().into());
                Ok(json!({}))
            }
            "turn/steer" => {
                let thread_id = p["threadId"].as_str().unwrap();
                match active.get(thread_id) {
                    Some((turn, _)) if *turn == p["expectedTurnId"] => {
                        complete(
                            thread_id,
                            turn,
                            &format!("Codex steered: {}", p["input"][0]["text"].as_str().unwrap()),
                            "completed",
                            &histories,
                        );
                        if p["input"][0]["text"] == "acknowledge late" {
                            std::thread::sleep(std::time::Duration::from_millis(500));
                        }
                        Ok(json!({"turnId":turn}))
                    }
                    _ => Err("no matching native turn"),
                }
            }
            "thread/name/set" => {
                if let Some(thread) = threads.iter_mut().find(|t| t["id"] == p["threadId"]) {
                    thread["name"] = p["name"].clone();
                }
                Ok(json!({}))
            }
            "thread/metadata/update" => match threads.iter_mut().find(|t| t["id"] == p["threadId"])
            {
                Some(thread) => {
                    for field in ["projectId", "gitInfo", "daybreakEnabled"] {
                        if let Some(value) = p.get(field) {
                            thread[field] = value.clone();
                        }
                    }
                    Ok(json!({"thread":thread}))
                }
                None => Err("thread not found"),
            },
            "thread/settings/update" => match threads.iter_mut().find(|t| t["id"] == p["threadId"])
            {
                Some(_) if p["model"] == "mlx-start-fails" => Err("fixture refused MLX settings"),
                Some(thread) => {
                    if let Some(model) = p.get("model") {
                        thread["model"] = model.clone();
                    }
                    update_settings(
                        p["threadId"].as_str().unwrap(),
                        p,
                        &mut effective,
                        notify_settings,
                    );
                    Ok(json!({}))
                }
                None => Err("thread not found"),
            },
            "thread/unsubscribe" => {
                unsubscribed.push(p["threadId"].as_str().unwrap_or("").to_owned());
                closing.insert(p["threadId"].as_str().unwrap_or("").to_owned());
                closed.insert(p["threadId"].as_str().unwrap_or("").to_owned());
                emit(json!({"method":"thread/closed","params":{"threadId":p["threadId"]}}));
                threads.retain(|t| t["id"] != p["threadId"] || t["fakeTurns"] != 0);
                Ok(json!({"status": "unsubscribed"}))
            }
            "thread/loaded/list" => Ok(
                json!({"data": threads.iter().map(|t| t["id"].clone()).collect::<Vec<_>>(), "nextCursor": null}),
            ),
            // Fake Codex threads own no attachments.
            "thread/attachmentOwner/list" => Ok(json!({"data": [], "nextCursor": null})),
            "app/list" | "app/installed" | "app/read" => {
                app_params.push(p.clone());
                Ok(json!({"data": [], "nextCursor": null}))
            }
            "threadSection/list" => {
                let start: usize = p["cursor"]
                    .as_str()
                    .map(|c| c.strip_prefix("fake-section:").unwrap().parse().unwrap())
                    .unwrap_or(0);
                let end = (start + 2).min(sections.len());
                let next = (end < sections.len()).then(|| format!("fake-section:{end}"));
                Ok(json!({"data": &sections[start..end], "nextCursor": next}))
            }
            "threadSection/create" => {
                serial += 1;
                let section = json!({"id": format!("0199{serial:04}-0000-7000-8000-5ec710000000"),
                    "name": p["name"], "appearance": null});
                sections.push(section.clone());
                Ok(json!({"section": section}))
            }
            "threadSection/update" => {
                match sections.iter_mut().find(|s| s["id"] == p["sectionId"]) {
                    Some(section) => {
                        section["name"] = p["name"].clone();
                        Ok(json!({"section": section}))
                    }
                    None => Err("thread section not found"),
                }
            }
            "threadSection/delete" => {
                // As in Codex's state DB, members become unsectioned.
                sections.retain(|s| s["id"] != p["sectionId"]);
                members.remove(p["sectionId"].as_str().unwrap_or(""));
                for thread in threads.iter_mut() {
                    if thread["section"]["id"] == p["sectionId"] {
                        thread["section"] = Value::Null;
                    }
                }
                Ok(json!({}))
            }
            "thread/section/move" => {
                let thread_id = p["threadId"].as_str().unwrap_or("").to_owned();
                let section = sections.iter().find(|s| s["id"] == p["sectionId"]).cloned();
                let before = p["beforeThreadId"].as_str();
                if !threads.iter().any(|t| t["id"] == thread_id.as_str()) {
                    Err("thread not found")
                } else if !p["sectionId"].is_null() && section.is_none() {
                    Err("section does not exist")
                } else if before.is_some_and(|before| {
                    !members
                        .get(p["sectionId"].as_str().unwrap_or(""))
                        .is_some_and(|list| list.iter().any(|id| id == before))
                }) {
                    Err("before thread is not in section")
                } else {
                    for list in members.values_mut() {
                        list.retain(|id| *id != thread_id);
                    }
                    if let Some(section) = &section {
                        let list = members
                            .entry(section["id"].as_str().unwrap().to_owned())
                            .or_default();
                        let index = before
                            .and_then(|before| list.iter().position(|id| id == before))
                            .unwrap_or(list.len());
                        list.insert(index, thread_id.clone());
                    }
                    let thread = threads
                        .iter_mut()
                        .find(|t| t["id"] == thread_id.as_str())
                        .unwrap();
                    thread["section"] = section.unwrap_or(Value::Null);
                    Ok(json!({}))
                }
            }
            "thread/search" | "thread/search/stream" if p["searchTerm"] == "hold search" => {
                held_searches.insert((method.to_owned(), id.to_string()), id.clone());
                continue;
            }
            "thread/search/cancel" | "thread/search/stream/cancel" => {
                let search_method = method.strip_suffix("/cancel").unwrap().to_owned();
                if let Some(search) =
                    held_searches.remove(&(search_method, p["requestId"].to_string()))
                {
                    emit(json!({"id":search,"error":{"code":-32600,
                        "message":"thread search cancelled"}}));
                    // The router must never pass a late private notification to the client.
                    emit(json!({"method":"thread/search/partial",
                        "params":{"requestId":search,"data":[]}}));
                }
                Ok(json!({}))
            }
            "thread/list" | "thread/search" | "thread/search/stream" => {
                let field = match p["sortKey"].as_str() {
                    Some("updated_at") => "updatedAt",
                    Some("recency_at") => "recencyAt",
                    _ => "createdAt",
                };
                let mut listed: Vec<Value> = threads
                    .iter()
                    .filter(|t| {
                        (method != "thread/list"
                            || p["modelProviders"].as_array().map_or(
                                t["modelProvider"] == "openai",
                                |providers| {
                                    providers.is_empty() || providers.contains(&t["modelProvider"])
                                },
                            ))
                            && (method == "thread/list"
                                || p["sourceKinds"].as_array().is_none_or(|kinds| {
                                    kinds.is_empty() || kinds.contains(&t["source"])
                                }))
                            && (p["parentThreadId"].is_null()
                                || t["parentThreadId"] == p["parentThreadId"])
                            && (p["ancestorThreadId"].is_null()
                                || t["parentThreadId"] == p["ancestorThreadId"])
                            && p["searchTerm"].as_str().is_none_or(|term| {
                                t["id"].as_str().unwrap().contains(term)
                                    || t["name"].as_str().is_some_and(|name| name.contains(term))
                            })
                            && p["includedThreadIds"]
                                .as_array()
                                .is_none_or(|ids| ids.contains(&t["id"]))
                            && p["excludedThreadIds"]
                                .as_array()
                                .is_none_or(|ids| !ids.contains(&t["id"]))
                            && p.get("sectionId")
                                .is_none_or(|section| t["section"]["id"] == *section)
                    })
                    .cloned()
                    .collect();
                if p["sortKey"] == "section_position" {
                    let order = members
                        .get(p["sectionId"].as_str().unwrap_or(""))
                        .cloned()
                        .unwrap_or_default();
                    listed.sort_by_key(|t| order.iter().position(|id| t["id"] == id.as_str()));
                } else {
                    listed.sort_by_key(|t| (t[field].as_i64().unwrap(), t["id"].to_string()));
                    if p["sortDirection"] != "asc" {
                        listed.reverse();
                    }
                }
                let start: usize = p["cursor"]
                    .as_str()
                    .map(|c| c.strip_prefix("fake:").unwrap().parse().unwrap())
                    .unwrap_or(0);
                let limit = p["limit"].as_u64().unwrap_or(50) as usize;
                let end = (start + limit).min(listed.len());
                let page: Vec<Value> = listed[start.min(end)..end]
                    .iter()
                    .map(|t| {
                        if method != "thread/list" {
                            json!({"thread": t, "snippet": t["name"].as_str().unwrap_or("")})
                        } else {
                            t.clone()
                        }
                    })
                    .collect();
                let next = (end < listed.len()).then(|| format!("fake:{end}"));
                if method == "thread/search/stream" && !page.is_empty() {
                    emit(json!({"method":"thread/search/partial",
                        "params":{"requestId":id,"data":page}}));
                }
                Ok(json!({"data": page, "nextCursor": next, "backwardsCursor": "fake-backwards"}))
            }
            // A second client starts a native thread without any router RPC.
            // Desktop sees the thread, but gets neither its permissions nor
            // turn/started until subscribing with thread/resume.
            "fake/remoteTurn" => {
                let config = args
                    .windows(2)
                    .find(|pair| {
                        pair[0] == "-c" && pair[1].starts_with("mcp_servers.comradex_agents=")
                    })
                    .expect("missing app-server delegation configuration");
                let doc: toml::Value = toml::from_str(&config[1]).unwrap();
                let mcp = Mcp::start(&json!(doc["mcp_servers"]["comradex_agents"]));
                let parent = p["parent"].as_str().unwrap();
                let subscribed = effective.insert(parent.into(), settings(p)).is_some();
                serial += 1;
                let turn = format!("remote-turn-{parent}-{serial}");
                let active_turn = json!({
                    "id":turn,"rootTurnId":"remote-root","items":[],"status":"inProgress"
                });
                histories
                    .lock()
                    .unwrap()
                    .entry(parent.into())
                    .or_default()
                    .push(active_turn.clone());
                if subscribed {
                    // Desktop can opt out of settings updates between turns.
                    emit(
                        json!({"method":"turn/started","params":{"threadId":parent,"turn":active_turn}}),
                    );
                } else {
                    let mut started = thread(parent, 2_000_000_000, "gpt-fake", 1);
                    if let Some(source) = p.get("source") {
                        started["source"] = source.clone();
                    }
                    threads.push(started.clone());
                    emit(json!({"method":"thread/started","params":{"thread":started}}));
                }
                emit(json!({"method":"thread/status/changed","params":{
                    "threadId":parent,"status":{"type":"active","activeFlags":[]}}}));
                emit(json!({"id":id,"result":{}}));
                script(
                    parent.into(),
                    turn,
                    p["actions"].as_array().unwrap().clone(),
                    Arc::new(Mutex::new(mcp)),
                    histories.clone(),
                    Arc::new(AtomicBool::new(false)),
                );
                continue;
            }
            "fake/state" => Ok(
                json!({"unsubscribed": unsubscribed, "requests": requests, "apps": app_params, "threadConfigs":thread_configs,
                    "pid":std::process::id(), "parentPid":unsafe { libc::getppid() }}),
            ),
            _ => Err("unsupported"),
        };
        emit(match result {
            Ok(result) => json!({"id": id, "result": result}),
            Err(message) => json!({"id": id, "error": {"code": -32600, "message": message}}),
        });
    }
}
