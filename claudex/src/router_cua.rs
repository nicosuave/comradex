//! Router-owned bridge for Codex Desktop's unified Computer Use / Browser / Chrome
//! runtime (`cua_repl`).
//!
//! `cua_repl` (`node_repl`) requires Codex Desktop's signed process ancestry and
//! `BROWSER_USE_ACCESS_*` pipe environment, which are only present on the direct
//! genuine Codex child (`Side::Codex`), never on the Comradex daemon's standalone
//! plugin transport. This module discovers `cua_repl` from `Side::Codex`, exposes
//! its model-facing tools (`js`, `js_reset`) to Claude and ACP threads via
//! `dynamicTools`, lazily spawns an ephemeral shadow thread on `Side::Codex` per
//! facade thread that invokes `cua_repl`, rewrites shadow-thread elicitations back
//! to the visible thread id, and fires the `turn_ended` hook on turn completion
//! or interruption.
use super::*;

pub(super) const NAMESPACE: &str = "cua_repl";
const SERVER: &str = "cua_repl";
const ALLOWED_TOOLS: &[&str] = &["js", "js_reset"];
const TURN_ENDED_TOOL: &str = "turn_ended";
const UNIFIED_PLUGIN_ID: &str = "unified-computer-use@openai-bundled";
const SURFACE_PLUGIN_IDS: &[&str] = &[
    "computer-use@openai-bundled",
    "browser@openai-bundled",
    "chrome@openai-bundled",
];
const MAX_DYNAMIC_REPLIES: usize = 128;
const MAX_RETIRED_SHADOWS: usize = 256;

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Catalog {
    pub environment_id: Option<String>,
    pub tools: Vec<Value>,
}

impl Catalog {
    pub(super) fn dynamic_spec(&self) -> Value {
        json!({
            "type": "namespace",
            "name": NAMESPACE,
            "description": "Control macOS desktop apps (@Computer) and browsers (@Browser, @Chrome) via Codex Desktop's unified Computer Use runtime.",
            "tools": self.tools,
        })
    }
}

#[derive(Default)]
enum CatalogState {
    #[default]
    Unrequested,
    Pending,
    Ready(Option<Catalog>),
}

#[derive(Clone, Debug, Default)]
pub(super) struct ThreadConfig {
    pub cwd: Option<String>,
    pub approval_policy: Option<Value>,
    pub approvals_reviewer: Option<Value>,
    pub sandbox: Option<String>,
    pub cua_mcp_override: Option<Value>,
    pub disabled_plugin_ids: Vec<String>,
    pub read_only: bool,
}

impl ThreadConfig {
    pub(super) fn merge_params(&mut self, params: &Value) {
        if let Some(cwd) = params["cwd"]
            .as_str()
            .or_else(|| params["thread"]["cwd"].as_str())
            .filter(|s| !s.is_empty())
        {
            self.cwd = Some(cwd.to_owned());
        }
        if let Some(policy) = params
            .get("approvalPolicy")
            .filter(|value| !value.is_null())
        {
            self.approval_policy = Some(policy.clone());
        }
        if let Some(reviewer) = params
            .get("approvalsReviewer")
            .filter(|value| !value.is_null())
        {
            self.approvals_reviewer = Some(reviewer.clone());
        }
        if let Some((sandbox, read_only)) = extract_sandbox_mode(params) {
            self.sandbox = Some(sandbox);
            self.read_only = read_only;
        }
        if let Some(override_cfg) = params["config"]
            .as_object()
            .and_then(|config| config.get("mcp_servers.cua_repl"))
            .filter(|value| !value.is_null())
        {
            self.cua_mcp_override = Some(override_cfg.clone());
        }
        if let Some(disabled) = params["disabledPluginIds"].as_array() {
            self.disabled_plugin_ids = disabled
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
        }
    }

    pub(super) fn eligible(&self) -> bool {
        if self.read_only {
            return false;
        }
        if self
            .cua_mcp_override
            .as_ref()
            .is_some_and(|cfg| cfg["enabled"] == json!(false))
        {
            return false;
        }
        if self
            .disabled_plugin_ids
            .iter()
            .any(|id| id == UNIFIED_PLUGIN_ID)
        {
            return false;
        }
        if SURFACE_PLUGIN_IDS
            .iter()
            .all(|plugin| self.disabled_plugin_ids.iter().any(|id| id == plugin))
        {
            return false;
        }
        true
    }

    fn shadow_start_params(&self) -> Value {
        let cwd = self
            .cwd
            .clone()
            .or_else(|| std::env::var("HOME").ok().filter(|s| !s.is_empty()))
            .unwrap_or_else(|| "/".into());
        let sandbox = self
            .sandbox
            .as_deref()
            .filter(|mode| *mode != "read-only")
            .unwrap_or("workspace-write");
        let approval_policy = self
            .approval_policy
            .clone()
            .unwrap_or_else(|| json!("on-request"));
        let mut params = json!({
            "cwd": cwd,
            "ephemeral": true,
            "approvalPolicy": approval_policy,
            "sandbox": sandbox,
            "baseInstructions": "CUA MCP transport only. No model turns are submitted.",
        });
        if let Some(reviewer) = &self.approvals_reviewer {
            params["approvalsReviewer"] = reviewer.clone();
        }
        if let Some(cua_override) = &self.cua_mcp_override {
            params["config"] = json!({"mcp_servers.cua_repl": cua_override});
        }
        if !self.disabled_plugin_ids.is_empty() {
            params["disabledPluginIds"] = json!(self.disabled_plugin_ids);
        }
        params
    }
}

fn extract_sandbox_mode(params: &Value) -> Option<(String, bool)> {
    if let Some(permissions) = params["permissions"].as_str() {
        return match permissions {
            ":read-only" => Some(("read-only".into(), true)),
            ":danger-full-access" => Some(("danger-full-access".into(), false)),
            ":workspace" => Some(("workspace-write".into(), false)),
            _ => None,
        };
    }
    if let Some(sandbox) = params["sandbox"].as_str() {
        return match sandbox {
            "read-only" => Some(("read-only".into(), true)),
            "danger-full-access" => Some(("danger-full-access".into(), false)),
            "workspace-write" => Some(("workspace-write".into(), false)),
            _ => None,
        };
    }
    let policy_type = params["sandboxPolicy"]["type"]
        .as_str()
        .or_else(|| params["sandbox"]["type"].as_str());
    match policy_type {
        Some("readOnly") => Some(("read-only".into(), true)),
        Some("dangerFullAccess") => Some(("danger-full-access".into(), false)),
        Some("workspaceWrite") => Some(("workspace-write".into(), false)),
        _ => None,
    }
}

struct PendingCall {
    side: Side,
    rpc_id: Value,
    visible_thread: String,
    turn_id: Option<String>,
    call_id: Option<String>,
    tool: String,
    arguments: Value,
}

enum ShadowState {
    Starting {
        queued: Vec<PendingCall>,
    },
    Ready {
        shadow_id: String,
        last_turn_ended: Option<String>,
    },
}

pub(super) enum Step {
    Catalog,
    ShadowStarted {
        visible_thread: String,
    },
    ToolCall {
        side: Side,
        rpc_id: Value,
        visible_thread: String,
        shadow_id: String,
    },
    Attach {
        thread_id: String,
        request: Option<Value>,
    },
}

#[derive(Default)]
pub(super) struct State {
    catalog: CatalogState,
    threads: HashMap<String, ThreadConfig>,
    shadows: HashMap<String, ShadowState>,
    shadow_to_visible: HashMap<String, String>,
    retired_shadows: VecDeque<String>,
    pending_calls: HashSet<(Side, String)>,
    dynamic_replies: VecDeque<(Side, Value, Value)>,
    deferred_attach: HashSet<String>,
}

fn parse_catalog(result: &Value) -> Option<Catalog> {
    let server = result["data"]
        .as_array()?
        .iter()
        .find(|entry| entry["name"] == SERVER)?;
    let environment_id = server["environmentId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let raw_tools = server["tools"].as_object()?;
    let mut tools = Vec::new();
    for allowed in ALLOWED_TOOLS {
        let Some(spec) = raw_tools
            .get(*allowed)
            .or_else(|| raw_tools.values().find(|tool| tool["name"] == *allowed))
        else {
            continue;
        };
        if !spec["inputSchema"].is_object() {
            continue;
        }
        if jsonschema::validator_for(&spec["inputSchema"]).is_err() {
            continue;
        }
        tools.push(json!({
            "type": "function",
            "name": *allowed,
            "description": spec["description"].as_str().unwrap_or(""),
            "inputSchema": spec["inputSchema"].clone(),
        }));
    }
    if tools.is_empty() {
        return None;
    }
    Some(Catalog {
        environment_id,
        tools,
    })
}

/// Convert a Codex `McpServerToolCallResponse` into a `DynamicToolCallResponse`
/// that `dynamic_tools::tool_result` maps cleanly back to MCP content blocks
/// (including base64 images and audio) for both Claude and ACP.
pub(super) fn mcp_result_to_dynamic(result: &Value) -> Value {
    let success = result["isError"] != json!(true);
    let mut items = Vec::new();
    if let Some(content) = result["content"].as_array() {
        for block in content {
            match block["type"].as_str() {
                Some("text") => {
                    if let Some(text) = block["text"].as_str() {
                        items.push(json!({"type": "inputText", "text": text}));
                    }
                }
                Some("image") => {
                    if let (Some(mime), Some(data)) =
                        (block["mimeType"].as_str(), block["data"].as_str())
                    {
                        items.push(json!({
                            "type": "inputImage",
                            "imageUrl": format!("data:{mime};base64,{data}"),
                        }));
                    } else if let Some(url) = block["url"].as_str() {
                        items.push(json!({"type": "inputImage", "imageUrl": url}));
                    }
                }
                Some("audio") => {
                    if let (Some(mime), Some(data)) =
                        (block["mimeType"].as_str(), block["data"].as_str())
                    {
                        items.push(json!({
                            "type": "inputAudio",
                            "audioUrl": format!("data:{mime};base64,{data}"),
                        }));
                    } else if let Some(url) = block["url"].as_str() {
                        items.push(json!({"type": "inputAudio", "audioUrl": url}));
                    }
                }
                _ => {
                    items.push(json!({"type": "inputText", "text": block.to_string()}));
                }
            }
        }
    }
    let meta = result
        .get("_meta")
        .filter(|value| !value.is_null())
        .cloned();
    if items.is_empty()
        && let Some(structured) = result
            .get("structuredContent")
            .filter(|value| !value.is_null())
    {
        let mut response = json!({
            "success": success,
            "structuredContent": structured,
        });
        if let Some(meta) = meta {
            response["_meta"] = meta;
        }
        return response;
    }
    if items.is_empty() {
        items.push(json!({"type": "inputText", "text": ""}));
    }
    let mut response = json!({
        "success": success,
        "contentItems": items,
    });
    if let Some(meta) = meta {
        response["_meta"] = meta;
    }
    response
}

fn strip_cua_dynamic_tools(tools: &mut Vec<Value>) {
    tools.retain(|tool| {
        let is_cua_namespace = tool["type"] == "namespace" && tool["name"] == NAMESPACE;
        let is_cua_function = tool["type"] == "function"
            && tool["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("cua_repl__"));
        !(is_cua_namespace || is_cua_function)
    });
}

fn rpc_error_message(error: &Value) -> String {
    error["message"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| error.to_string())
}

impl Router {
    pub(super) fn cua_catalog_ready(&self) -> bool {
        matches!(self.cua.catalog, CatalogState::Ready(_))
    }

    pub(super) fn cua_has_catalog(&self) -> bool {
        matches!(self.cua.catalog, CatalogState::Ready(Some(_)))
    }

    pub(super) fn request_cua_catalog(&mut self) {
        if self.facades.is_empty() || !matches!(self.cua.catalog, CatalogState::Unrequested) {
            return;
        }
        self.cua.catalog = CatalogState::Pending;
        self.internal_request(
            Side::Codex,
            "mcpServerStatus/list",
            json!({"serverName": SERVER, "detail": "toolsAndAuthOnly"}),
            Continuation::Cua(Step::Catalog),
        );
    }

    pub(super) fn refresh_cua_catalog(&mut self) {
        if self.facades.is_empty() || matches!(self.cua.catalog, CatalogState::Pending) {
            return;
        }
        self.cua.catalog = CatalogState::Pending;
        self.internal_request(
            Side::Codex,
            "mcpServerStatus/list",
            json!({"serverName": SERVER, "detail": "toolsAndAuthOnly"}),
            Continuation::Cua(Step::Catalog),
        );
    }

    /// Capture thread CUA config and inject `cua_repl` into `dynamicTools` for
    /// eligible facade `thread/start` and `thread/resume` requests.
    pub(super) fn prepare_cua_tools(
        &mut self,
        side: Side,
        message: &mut Value,
    ) -> Option<ThreadConfig> {
        if side == Side::Codex || self.facades.is_empty() {
            return None;
        }
        let method = message["method"].as_str().unwrap_or("").to_owned();
        if !matches!(
            method.as_str(),
            "thread/start" | "thread/resume" | "turn/start" | "thread/settings/update"
        ) {
            return None;
        }
        let params = &mut message["params"];
        let mut cfg = params["threadId"]
            .as_str()
            .and_then(|thread| self.cua.threads.get(thread))
            .cloned()
            .unwrap_or_default();
        cfg.merge_params(params);

        // When the router owns `cua_repl` bridging, consume `mcp_servers.cua_repl`
        // so desktop config normalization does not warn that it was ignored.
        if self.cua_has_catalog()
            && let Some(config) = params["config"].as_object_mut()
        {
            config.remove("mcp_servers.cua_repl");
        }

        if let Some(thread) = params["threadId"].as_str() {
            self.cua.threads.insert(thread.to_owned(), cfg.clone());
            if !cfg.eligible() {
                self.cua_close_shadow(thread);
            }
        }

        if matches!(method.as_str(), "thread/start" | "thread/resume") {
            let resume = method == "thread/resume";
            if let CatalogState::Ready(Some(catalog)) = &self.cua.catalog {
                if resume && !params["dynamicTools"].is_array() {
                    return Some(cfg);
                }
                let mut tools = params["dynamicTools"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                strip_cua_dynamic_tools(&mut tools);
                if cfg.eligible() {
                    tools.push(catalog.dynamic_spec());
                }
                if !tools.is_empty() || params["dynamicTools"].is_array() {
                    params["dynamicTools"] = json!(tools);
                }
            }
        }
        Some(cfg)
    }

    pub(super) fn cua_remember_thread(
        &mut self,
        thread: &str,
        forwarded: Option<ThreadConfig>,
        response_result: &Value,
    ) {
        let entry = self.cua.threads.entry(thread.to_owned()).or_default();
        if let Some(cfg) = forwarded {
            *entry = cfg;
        }
        entry.merge_params(response_result);
    }

    pub(super) fn cua_attach_tools(
        &mut self,
        side: Side,
        thread_id: &str,
        request: Option<Value>,
    ) -> bool {
        if side == Side::Codex {
            return false;
        }
        let CatalogState::Ready(Some(catalog)) = &self.cua.catalog else {
            return false;
        };
        if self
            .cua
            .threads
            .get(thread_id)
            .is_some_and(|cfg| cfg.read_only)
        {
            return false;
        }
        let eligible = self
            .cua
            .threads
            .get(thread_id)
            .is_none_or(ThreadConfig::eligible);
        let tools = if eligible {
            json!([catalog.dynamic_spec()])
        } else {
            json!([])
        };
        self.internal_request(
            side,
            crate::protocol::CUA_ATTACH_METHOD,
            json!({"threadId": thread_id, "tools": tools}),
            Continuation::Cua(Step::Attach {
                thread_id: thread_id.to_owned(),
                request,
            }),
        );
        true
    }

    pub(super) fn cua_mark_deferred_attach(&mut self, thread_id: &str) {
        if self.cua_has_catalog() {
            self.cua.deferred_attach.insert(thread_id.to_owned());
        }
    }

    pub(super) fn cua_take_deferred_attach(&mut self, thread_id: &str) -> bool {
        self.cua.deferred_attach.remove(thread_id)
    }

    pub(super) fn cua_dynamic_call(&mut self, side: Side, message: &Value) -> bool {
        if side == Side::Codex
            || message["method"] != "item/tool/call"
            || message["params"]["namespace"].as_str() != Some(NAMESPACE)
        {
            return false;
        }
        let rpc_id = message["id"].clone();
        if let Some((_, _, result)) = self
            .cua
            .dynamic_replies
            .iter()
            .find(|(s, request, _)| *s == side && *request == rpc_id)
        {
            self.send_backend(side, json!({"id": rpc_id, "result": result.clone()}));
            return true;
        }
        let dedupe_key = (side, id_key(&rpc_id));
        if self.cua.pending_calls.contains(&dedupe_key) {
            return true;
        }
        let visible_thread = message["params"]["threadId"]
            .as_str()
            .unwrap_or("")
            .to_owned();
        let turn_id = message["params"]["turnId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| {
                self.facade_turns
                    .get(&visible_thread)
                    .and_then(|turn| turn["id"].as_str())
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            });
        let call_id = message["params"]["callId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let tool = message["params"]["tool"].as_str().unwrap_or("").to_owned();
        let arguments = message["params"]
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));

        if !ALLOWED_TOOLS.contains(&tool.as_str()) {
            self.cua_reply(
                side,
                rpc_id,
                crate::dynamic_tools::failure(&format!("Unknown cua_repl tool '{tool}'")),
            );
            return true;
        }
        if visible_thread.is_empty() {
            self.cua_reply(
                side,
                rpc_id,
                crate::dynamic_tools::failure("cua_repl call is missing threadId"),
            );
            return true;
        }
        if let Some(cfg) = self.cua.threads.get(&visible_thread)
            && !cfg.eligible()
        {
            self.cua_reply(
                side,
                rpc_id,
                crate::dynamic_tools::failure("cua_repl is disabled for this thread"),
            );
            return true;
        }
        self.cua.pending_calls.insert(dedupe_key);
        let call = PendingCall {
            side,
            rpc_id,
            visible_thread: visible_thread.clone(),
            turn_id,
            call_id,
            tool,
            arguments,
        };
        match self.cua.shadows.get_mut(&visible_thread) {
            Some(ShadowState::Ready { shadow_id, .. }) => {
                let shadow_id = shadow_id.clone();
                self.dispatch_cua_call(&shadow_id, call);
            }
            Some(ShadowState::Starting { queued }) => {
                queued.push(call);
            }
            None => {
                let start_params = self
                    .cua
                    .threads
                    .get(&visible_thread)
                    .cloned()
                    .unwrap_or_default()
                    .shadow_start_params();
                self.cua.shadows.insert(
                    visible_thread.clone(),
                    ShadowState::Starting { queued: vec![call] },
                );
                self.internal_request(
                    Side::Codex,
                    "thread/start",
                    start_params,
                    Continuation::Cua(Step::ShadowStarted { visible_thread }),
                );
            }
        }
        true
    }

    fn dispatch_cua_call(&mut self, shadow_id: &str, call: PendingCall) {
        let mut params = json!({
            "threadId": shadow_id,
            "server": SERVER,
            "tool": call.tool,
            "arguments": call.arguments,
        });
        if let Some(turn_id) = &call.turn_id {
            let turn_meta = json!({
                "session_id": call.visible_thread,
                "turn_id": turn_id,
            });
            let mut meta = serde_json::Map::new();
            meta.insert("x-codex-turn-metadata".into(), json!(turn_meta.to_string()));
            if let Some(call_id) = &call.call_id {
                meta.insert("callId".into(), json!(call_id));
            }
            params["_meta"] = Value::Object(meta);
        }
        if let CatalogState::Ready(Some(catalog)) = &self.cua.catalog
            && let Some(env_id) = &catalog.environment_id
        {
            params["environmentId"] = json!(env_id);
        }
        self.internal_request(
            Side::Codex,
            "mcpServer/tool/call",
            params,
            Continuation::Cua(Step::ToolCall {
                side: call.side,
                rpc_id: call.rpc_id,
                visible_thread: call.visible_thread,
                shadow_id: shadow_id.to_owned(),
            }),
        );
    }

    fn cua_reply(&mut self, side: Side, rpc_id: Value, result: Value) {
        self.cua.pending_calls.remove(&(side, id_key(&rpc_id)));
        self.cua
            .dynamic_replies
            .push_back((side, rpc_id.clone(), result.clone()));
        if self.cua.dynamic_replies.len() > MAX_DYNAMIC_REPLIES {
            self.cua.dynamic_replies.pop_front();
        }
        self.send_backend(side, json!({"id": rpc_id, "result": result}));
    }

    /// Rewrite a server-to-client request from `Side::Codex` when it targets a
    /// CUA shadow thread so Codex Desktop binds the dialog to the visible thread.
    /// Returns `true` if the message targeted a CUA shadow thread.
    pub(super) fn cua_rewrite_codex_request(&self, message: &mut Value) -> bool {
        let Some(shadow_id) = message["params"]["threadId"].as_str() else {
            return false;
        };
        let Some(visible) = self.cua.shadow_to_visible.get(shadow_id) else {
            return false;
        };
        message["params"]["threadId"] = json!(visible);
        if message["params"].get("turnId").is_some()
            && let Some(turn_id) = self
                .facade_turns
                .get(visible)
                .and_then(|turn| turn["id"].as_str())
        {
            message["params"]["turnId"] = json!(turn_id);
        }
        true
    }

    /// Handle a notification from `Side::Codex` that references a CUA shadow
    /// thread. Returns `true` if the notification was suppressed (caller must
    /// drop it). Otherwise `message` may have had its `threadId` rewritten to
    /// the visible thread id and should be forwarded to Desktop.
    pub(super) fn cua_filter_codex_notification(&self, method: &str, message: &mut Value) -> bool {
        let ids = thread_ids(message);
        if ids.is_empty() {
            return false;
        }
        let mut visible_target = None;
        let mut is_retired = false;
        for id in &ids {
            if let Some(visible) = self.cua.shadow_to_visible.get(id) {
                visible_target = Some(visible.clone());
                break;
            }
            if self.cua.retired_shadows.iter().any(|retired| retired == id) {
                is_retired = true;
            }
        }
        if let Some(visible) = visible_target {
            if matches!(
                method,
                "serverRequest/resolved" | "item/mcpToolCall/progress"
            ) {
                if message["params"]["threadId"].is_string() {
                    message["params"]["threadId"] = json!(visible);
                }
                return false;
            }
            // Suppress shadow lifecycle/startup chatter (`thread/started`,
            // `mcpServer/startupStatus/updated`, `warning`, etc.).
            return true;
        }
        if is_retired {
            return true;
        }
        // If Codex emits an ephemeral `thread/started` before the `thread/start`
        // response arrives for an in-flight CUA shadow thread (and no client
        // `thread/start` is in flight on Codex), suppress it too.
        if method == "thread/started"
            && message["params"]["thread"]["ephemeral"] == json!(true)
            && self
                .cua
                .shadows
                .values()
                .any(|shadow| matches!(shadow, ShadowState::Starting { .. }))
            && !self
                .forwarded
                .iter()
                .any(|((owner, _), fwd)| *owner == Side::Codex && fwd.method == "thread/start")
        {
            return true;
        }
        false
    }

    /// Fire `cua_repl`'s `turn_ended` hook when a visible facade thread completes
    /// or interrupts a turn. Deduplicates per `(thread, turn_id)` so calling from
    /// both `turn/interrupt` and the subsequent `turn/completed` only fires once.
    pub(super) fn cua_turn_ended(
        &mut self,
        visible_thread: &str,
        hook_event_name: &str,
        turn_id: Option<&str>,
    ) {
        let Some(ShadowState::Ready {
            shadow_id,
            last_turn_ended,
        }) = self.cua.shadows.get_mut(visible_thread)
        else {
            return;
        };
        let effective_turn_id = turn_id
            .filter(|s| !s.is_empty())
            .unwrap_or("turn")
            .to_owned();
        if last_turn_ended.as_deref() == Some(effective_turn_id.as_str()) {
            return;
        }
        *last_turn_ended = Some(effective_turn_id.clone());
        let shadow_id = shadow_id.clone();
        let mut params = json!({
            "threadId": shadow_id,
            "server": SERVER,
            "tool": TURN_ENDED_TOOL,
            "arguments": {
                "hook_event_name": hook_event_name,
                "session_id": visible_thread,
                "turn_id": effective_turn_id,
            },
        });
        if let CatalogState::Ready(Some(catalog)) = &self.cua.catalog
            && let Some(env_id) = &catalog.environment_id
        {
            params["environmentId"] = json!(env_id);
        }
        self.internal_request(
            Side::Codex,
            "mcpServer/tool/call",
            params,
            Continuation::Ignore,
        );
    }

    pub(super) fn cua_close_shadow(&mut self, visible_thread: &str) {
        let Some(shadow) = self.cua.shadows.remove(visible_thread) else {
            return;
        };
        match shadow {
            ShadowState::Ready { shadow_id, .. } => {
                self.cua.shadow_to_visible.remove(&shadow_id);
                self.cua.retired_shadows.push_back(shadow_id.clone());
                if self.cua.retired_shadows.len() > MAX_RETIRED_SHADOWS {
                    self.cua.retired_shadows.pop_front();
                }
                self.internal_request(
                    Side::Codex,
                    "thread/unsubscribe",
                    json!({"threadId": shadow_id}),
                    Continuation::Ignore,
                );
            }
            ShadowState::Starting { queued } => {
                for call in queued {
                    self.cua_reply(
                        call.side,
                        call.rpc_id,
                        crate::dynamic_tools::failure(
                            "Thread closed before cua_repl session started",
                        ),
                    );
                }
            }
        }
    }

    pub(super) fn cua_forget_thread(&mut self, visible_thread: &str) {
        self.cua.threads.remove(visible_thread);
        self.cua.deferred_attach.remove(visible_thread);
        self.cua_close_shadow(visible_thread);
    }

    pub(super) fn cua_facade_failed(&mut self, side: Side) {
        self.cua.pending_calls.retain(|(owner, _)| *owner != side);
        self.cua
            .dynamic_replies
            .retain(|(owner, _, _)| *owner != side);
    }

    pub(super) fn cua_shutdown(&mut self) {
        let visible_threads: Vec<String> = self.cua.shadows.keys().cloned().collect();
        for thread in visible_threads {
            self.cua_close_shadow(&thread);
        }
    }

    pub(super) fn cua_continue(&mut self, side: Side, step: Step, result: Result<Value, Value>) {
        match step {
            Step::Catalog => {
                let catalog = match result {
                    Ok(value) => parse_catalog(&value),
                    Err(error) => {
                        note!("cua_repl catalog probe failed: {error}");
                        None
                    }
                };
                self.cua.catalog = CatalogState::Ready(catalog);
                self.unblock(Block::CuaCatalog);
            }
            Step::ShadowStarted { visible_thread } => match result {
                Ok(value) => {
                    let Some(shadow_id) = value["thread"]["id"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                    else {
                        if let Some(ShadowState::Starting { queued }) =
                            self.cua.shadows.remove(&visible_thread)
                        {
                            for call in queued {
                                self.cua_reply(
                                    call.side,
                                    call.rpc_id,
                                    crate::dynamic_tools::failure(
                                        "Codex shadow thread started without an id",
                                    ),
                                );
                            }
                        }
                        return;
                    };
                    let queued = match self.cua.shadows.remove(&visible_thread) {
                        Some(ShadowState::Starting { queued }) => queued,
                        _ => {
                            // Thread was closed while starting: clean up immediately.
                            self.cua.retired_shadows.push_back(shadow_id.clone());
                            if self.cua.retired_shadows.len() > MAX_RETIRED_SHADOWS {
                                self.cua.retired_shadows.pop_front();
                            }
                            self.internal_request(
                                Side::Codex,
                                "thread/unsubscribe",
                                json!({"threadId": shadow_id}),
                                Continuation::Ignore,
                            );
                            return;
                        }
                    };
                    self.cua
                        .shadow_to_visible
                        .insert(shadow_id.clone(), visible_thread.clone());
                    self.cua.shadows.insert(
                        visible_thread,
                        ShadowState::Ready {
                            shadow_id: shadow_id.clone(),
                            last_turn_ended: None,
                        },
                    );
                    for call in queued {
                        self.dispatch_cua_call(&shadow_id, call);
                    }
                }
                Err(error) => {
                    let msg = format!(
                        "Failed to start Codex Computer Use session: {}",
                        rpc_error_message(&error)
                    );
                    if let Some(ShadowState::Starting { queued }) =
                        self.cua.shadows.remove(&visible_thread)
                    {
                        for call in queued {
                            self.cua_reply(
                                call.side,
                                call.rpc_id,
                                crate::dynamic_tools::failure(&msg),
                            );
                        }
                    }
                }
            },
            Step::ToolCall {
                side: call_side,
                rpc_id,
                visible_thread,
                shadow_id,
            } => {
                let dynamic_result = match result {
                    Ok(value) => mcp_result_to_dynamic(&value),
                    Err(error) => {
                        let msg = rpc_error_message(&error);
                        // If the shadow thread vanished on Codex, drop it so a
                        // subsequent call transparently recreates it.
                        if msg.to_ascii_lowercase().contains("thread")
                            && msg.to_ascii_lowercase().contains("not found")
                            && matches!(
                                self.cua.shadows.get(&visible_thread),
                                Some(ShadowState::Ready { shadow_id: current, .. }) if current == &shadow_id
                            )
                        {
                            self.cua.shadows.remove(&visible_thread);
                            self.cua.shadow_to_visible.remove(&shadow_id);
                        }
                        crate::dynamic_tools::failure(&format!("cua_repl call failed: {msg}"))
                    }
                };
                self.cua_reply(call_side, rpc_id, dynamic_result);
            }
            Step::Attach { thread_id, request } => {
                if let Err(error) = result {
                    note!(
                        "{} {} failed for {thread_id}: {error}",
                        side.name(),
                        crate::protocol::CUA_ATTACH_METHOD
                    );
                }
                if let Some(request) = request {
                    self.forward(side, request);
                    self.unblock_thread(&thread_id, Block::Resume);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_cua_status() -> Value {
        json!({
            "data": [{
                "name": "cua_repl",
                "environmentId": "local",
                "pluginId": "unified-computer-use@openai-bundled",
                "tools": {
                    "turn_ended": {
                        "name": "turn_ended",
                        "description": "internal hook",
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
                        "description": "Control native apps or browsers.",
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
                        "description": "Reset cua_repl session.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "additionalProperties": false
                        }
                    }
                }
            }],
            "nextCursor": null
        })
    }

    fn setup_router() -> (
        Router,
        mpsc::Receiver<Value>,
        mpsc::Receiver<Value>,
        mpsc::Receiver<Value>,
    ) {
        let (client, client_rx) = mpsc::channel(64);
        let (codex, codex_rx) = mpsc::channel(64);
        let (claude, claude_rx) = mpsc::channel(64);
        let mut router = Router::new(
            client,
            codex,
            HashMap::from([(
                Side::Claude,
                Facade {
                    sender: Some(claude),
                    models: Some(vec![json!({"id": "claude-opus"})]),
                    ..Facade::default()
                },
            )]),
            Vec::new(),
        );
        router.known_claude_models.insert("claude-opus".into());
        (router, client_rx, codex_rx, claude_rx)
    }

    async fn init_with_cua(
        router: &mut Router,
        codex_rx: &mut mpsc::Receiver<Value>,
        claude_rx: &mut mpsc::Receiver<Value>,
    ) {
        router.client_message(json!({"id": 0, "method": "initialize", "params": {}}));
        let codex_init = codex_rx.recv().await.unwrap();
        let claude_init = claude_rx.recv().await.unwrap();
        router.backend_message(Side::Codex, json!({"id": codex_init["id"], "result": {}}));
        router.backend_message(Side::Claude, json!({"id": claude_init["id"], "result": {}}));
        router.client_message(json!({"method": "initialized", "params": {}}));
        assert_eq!(codex_rx.recv().await.unwrap()["method"], "initialized");
        assert_eq!(claude_rx.recv().await.unwrap()["method"], "initialized");
        let status_req = codex_rx.recv().await.unwrap();
        assert_eq!(status_req["method"], "mcpServerStatus/list");
        assert_eq!(status_req["params"]["serverName"], "cua_repl");
        router.backend_message(
            Side::Codex,
            json!({"id": status_req["id"], "result": sample_cua_status()}),
        );
    }

    #[test]
    fn parse_catalog_filters_internal_turn_ended_and_preserves_order() {
        let catalog = parse_catalog(&sample_cua_status()).expect("catalog parsed");
        assert_eq!(catalog.environment_id.as_deref(), Some("local"));
        let names: Vec<_> = catalog
            .tools
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        assert_eq!(names, vec!["js", "js_reset"]);
    }

    #[test]
    fn mcp_result_to_dynamic_preserves_text_image_and_audio_blocks() {
        let dynamic = mcp_result_to_dynamic(&json!({
            "isError": false,
            "_meta": {"browserActivity": {"state": "open"}},
            "content": [
                {"type": "text", "text": "snapshot ok"},
                {"type": "image", "mimeType": "image/png", "data": "iVBORw0="},
                {"type": "audio", "mimeType": "audio/wav", "data": "UklGRg=="}
            ]
        }));
        assert_eq!(dynamic["success"], true);
        assert_eq!(dynamic["_meta"]["browserActivity"]["state"], "open");
        let parsed = crate::dynamic_tools::tool_result(&dynamic).unwrap();
        assert!(parsed.success);
        assert_eq!(
            parsed.mcp["content"],
            json!([
                {"type": "text", "text": "snapshot ok"},
                {"type": "image", "mimeType": "image/png", "data": "iVBORw0="},
                {"type": "audio", "mimeType": "audio/wav", "data": "UklGRg=="}
            ])
        );
    }

    #[tokio::test]
    async fn cua_bridge_injects_tools_lazily_starts_shadow_rewrites_elicitation_and_fires_turn_ended()
     {
        let (mut router, mut client_rx, mut codex_rx, mut claude_rx) = setup_router();
        init_with_cua(&mut router, &mut codex_rx, &mut claude_rx).await;
        // Drain initialize response sent to client.
        assert_eq!(client_rx.recv().await.unwrap()["id"], 0);

        // Start a Claude thread with a desktop cua_repl config override.
        router.client_message(json!({
            "id": 1,
            "method": "thread/start",
            "params": {
                "model": "claude-opus",
                "cwd": "/tmp/project",
                "approvalPolicy": "on-request",
                "sandbox": "workspace-write",
                "config": {
                    "mcp_servers.cua_repl": {"enabled": true}
                }
            }
        }));
        let start = claude_rx.recv().await.unwrap();
        assert_eq!(start["method"], "thread/start");
        // Router consumed mcp_servers.cua_repl and injected cua_repl namespace.
        assert!(start["params"]["config"]["mcp_servers.cua_repl"].is_null());
        let dynamic_tools = start["params"]["dynamicTools"].as_array().unwrap();
        assert!(
            dynamic_tools
                .iter()
                .any(|tool| tool["type"] == "namespace" && tool["name"] == "cua_repl")
        );
        // Lazy: no shadow thread started yet on Codex.
        assert!(codex_rx.try_recv().is_err());

        router.backend_message(
            Side::Claude,
            json!({"id": 1, "result": {"thread": {"id": "claude-t1", "cwd": "/tmp/project"}, "cwd": "/tmp/project"}}),
        );
        assert_eq!(client_rx.recv().await.unwrap()["id"], 1);

        // Start a turn so active turnId is tracked for elicitation rewriting.
        router.backend_message(
            Side::Claude,
            json!({"method": "turn/started", "params": {"threadId": "claude-t1", "turn": {"id": "turn-1", "status": "inProgress"}}}),
        );
        assert_eq!(client_rx.recv().await.unwrap()["method"], "turn/started");

        // Claude invokes cua_repl__js via dynamic tool call.
        router.backend_message(
            Side::Claude,
            json!({
                "id": "tool-call-1",
                "method": "item/tool/call",
                "params": {
                    "threadId": "claude-t1",
                    "turnId": "turn-1",
                    "callId": "call-1",
                    "namespace": "cua_repl",
                    "tool": "js",
                    "arguments": {"code": "await cua.getState();"}
                }
            }),
        );

        // Router lazily starts an ephemeral shadow thread on Side::Codex.
        let shadow_start = codex_rx.recv().await.unwrap();
        assert_eq!(shadow_start["method"], "thread/start");
        assert_eq!(shadow_start["params"]["ephemeral"], true);
        assert_eq!(shadow_start["params"]["cwd"], "/tmp/project");
        assert_eq!(
            shadow_start["params"]["config"]["mcp_servers.cua_repl"]["enabled"],
            true
        );
        router.backend_message(
            Side::Codex,
            json!({"id": shadow_start["id"], "result": {"thread": {"id": "shadow-1"}}}),
        );

        // Shadow thread lifecycle noise is suppressed from Desktop.
        router.backend_message(
            Side::Codex,
            json!({"method": "thread/started", "params": {"thread": {"id": "shadow-1", "ephemeral": true}}}),
        );
        router.backend_message(
            Side::Codex,
            json!({"method": "mcpServer/startupStatus/updated", "params": {"threadId": "shadow-1", "name": "cua_repl", "status": "ready"}}),
        );
        assert!(client_rx.try_recv().is_err());

        // Router dispatches mcpServer/tool/call on the shadow thread with active turn metadata.
        let mcp_call = codex_rx.recv().await.unwrap();
        assert_eq!(mcp_call["method"], "mcpServer/tool/call");
        assert_eq!(mcp_call["params"]["threadId"], "shadow-1");
        assert_eq!(mcp_call["params"]["server"], "cua_repl");
        assert_eq!(mcp_call["params"]["tool"], "js");
        assert_eq!(mcp_call["params"]["environmentId"], "local");
        let turn_meta: Value = serde_json::from_str(
            mcp_call["params"]["_meta"]["x-codex-turn-metadata"]
                .as_str()
                .expect("x-codex-turn-metadata"),
        )
        .unwrap();
        assert_eq!(turn_meta["session_id"], "claude-t1");
        assert_eq!(turn_meta["turn_id"], "turn-1");
        assert_eq!(mcp_call["params"]["_meta"]["callId"], "call-1");

        // Codex emits an interactive elicitation on shadow-1 -> rewritten to claude-t1 + turn-1.
        router.backend_message(
            Side::Codex,
            json!({
                "id": 900,
                "method": "mcpServer/elicitation/request",
                "params": {
                    "threadId": "shadow-1",
                    "turnId": null,
                    "serverName": "cua_repl",
                    "mode": "form",
                    "message": "Allow controlling Chess.app?",
                    "requestedSchema": {"type": "object", "properties": {}}
                }
            }),
        );
        let elicitation = client_rx.recv().await.unwrap();
        assert_eq!(elicitation["id"], 900);
        assert_eq!(elicitation["method"], "mcpServer/elicitation/request");
        assert_eq!(elicitation["params"]["threadId"], "claude-t1");
        assert_eq!(elicitation["params"]["turnId"], "turn-1");

        // Desktop answers elicitation -> routed back to Side::Codex.
        router.client_message(json!({"id": 900, "result": {"action": "accept", "content": {}}}));
        let elic_reply = codex_rx.recv().await.unwrap();
        assert_eq!(elic_reply["id"], 900);
        assert_eq!(elic_reply["result"]["action"], "accept");

        // Codex returns multimodal result -> translated back to Claude.
        router.backend_message(
            Side::Codex,
            json!({
                "id": mcp_call["id"],
                "result": {
                    "isError": false,
                    "content": [
                        {"type": "text", "text": "apps: [Chess]"},
                        {"type": "image", "mimeType": "image/png", "data": "AAAA"}
                    ]
                }
            }),
        );
        let tool_reply = claude_rx.recv().await.unwrap();
        assert_eq!(tool_reply["id"], "tool-call-1");
        assert_eq!(tool_reply["result"]["success"], true);
        assert_eq!(
            tool_reply["result"]["contentItems"],
            json!([
                {"type": "inputText", "text": "apps: [Chess]"},
                {"type": "inputImage", "imageUrl": "data:image/png;base64,AAAA"}
            ])
        );

        // Turn completes -> router fires turn_ended hook once.
        router.backend_message(
            Side::Claude,
            json!({"method": "turn/completed", "params": {"threadId": "claude-t1", "turn": {"id": "turn-1", "status": "completed"}}}),
        );
        let turn_ended = codex_rx.recv().await.unwrap();
        assert_eq!(turn_ended["method"], "mcpServer/tool/call");
        assert_eq!(turn_ended["params"]["server"], "cua_repl");
        assert_eq!(turn_ended["params"]["tool"], "turn_ended");
        assert_eq!(turn_ended["params"]["arguments"]["hook_event_name"], "Stop");
        assert_eq!(turn_ended["params"]["arguments"]["session_id"], "claude-t1");
        assert_eq!(turn_ended["params"]["arguments"]["turn_id"], "turn-1");

        // Deleting the visible thread unsubscribes the shadow thread on Codex.
        router.client_message(
            json!({"id": 2, "method": "thread/delete", "params": {"threadId": "claude-t1"}}),
        );
        let del = claude_rx.recv().await.unwrap();
        assert_eq!(del["method"], "thread/delete");
        router.backend_message(Side::Claude, json!({"id": 2, "result": {}}));
        let unsub = codex_rx.recv().await.unwrap();
        assert_eq!(unsub["method"], "thread/unsubscribe");
        assert_eq!(unsub["params"]["threadId"], "shadow-1");
    }

    #[tokio::test]
    async fn cua_bridge_respects_disabled_config_and_read_only_sandbox() {
        let (mut router, _client_rx, mut codex_rx, mut claude_rx) = setup_router();
        init_with_cua(&mut router, &mut codex_rx, &mut claude_rx).await;

        // Explicitly disabled via config.
        router.client_message(json!({
            "id": 1,
            "method": "thread/start",
            "params": {
                "model": "claude-opus",
                "cwd": "/tmp",
                "config": {"mcp_servers.cua_repl": {"enabled": false}}
            }
        }));
        let start1 = claude_rx.recv().await.unwrap();
        assert!(
            !start1["params"]["dynamicTools"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|tool| tool["name"] == "cua_repl")
        );

        // Read-only sandbox.
        router.client_message(json!({
            "id": 2,
            "method": "thread/start",
            "params": {
                "model": "claude-opus",
                "cwd": "/tmp",
                "sandbox": "read-only"
            }
        }));
        let start2 = claude_rx.recv().await.unwrap();
        assert!(
            !start2["params"]["dynamicTools"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|tool| tool["name"] == "cua_repl")
        );

        // Unified plugin disabled.
        router.client_message(json!({
            "id": 3,
            "method": "thread/start",
            "params": {
                "model": "claude-opus",
                "cwd": "/tmp",
                "disabledPluginIds": ["unified-computer-use@openai-bundled"]
            }
        }));
        let start3 = claude_rx.recv().await.unwrap();
        assert!(
            !start3["params"]["dynamicTools"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|tool| tool["name"] == "cua_repl")
        );
    }

    #[tokio::test]
    async fn cua_interrupt_deduplicates_turn_ended_with_subsequent_turn_completed() {
        let (mut router, _client_rx, mut codex_rx, mut claude_rx) = setup_router();
        init_with_cua(&mut router, &mut codex_rx, &mut claude_rx).await;

        router.client_message(json!({
            "id": 1,
            "method": "thread/start",
            "params": {"model": "claude-opus", "cwd": "/tmp"}
        }));
        let _ = claude_rx.recv().await.unwrap();
        router.backend_message(
            Side::Claude,
            json!({"id": 1, "result": {"thread": {"id": "claude-t2"}, "cwd": "/tmp"}}),
        );
        router.backend_message(
            Side::Claude,
            json!({"method": "turn/started", "params": {"threadId": "claude-t2", "turn": {"id": "turn-9", "status": "inProgress"}}}),
        );
        // Trigger lazy shadow creation.
        router.backend_message(
            Side::Claude,
            json!({
                "id": "call-9",
                "method": "item/tool/call",
                "params": {"threadId": "claude-t2", "turnId": "turn-9", "callId": "c9", "namespace": "cua_repl", "tool": "js_reset", "arguments": {}}
            }),
        );
        let shadow_start = codex_rx.recv().await.unwrap();
        router.backend_message(
            Side::Codex,
            json!({"id": shadow_start["id"], "result": {"thread": {"id": "shadow-9"}}}),
        );
        let _ = codex_rx.recv().await.unwrap(); // js_reset call

        // Desktop interrupts turn-9 -> fires turn_ended("Interrupt") immediately.
        router.client_message(json!({
            "id": 2,
            "method": "turn/interrupt",
            "params": {"threadId": "claude-t2", "turnId": "turn-9"}
        }));
        let hook1 = codex_rx.recv().await.unwrap();
        assert_eq!(hook1["method"], "mcpServer/tool/call");
        assert_eq!(hook1["params"]["tool"], "turn_ended");
        assert_eq!(hook1["params"]["arguments"]["hook_event_name"], "Interrupt");

        // Subsequent turn/completed for the same turn-9 must NOT send a duplicate turn_ended.
        router.backend_message(
            Side::Claude,
            json!({"method": "turn/completed", "params": {"threadId": "claude-t2", "turn": {"id": "turn-9", "status": "interrupted"}}}),
        );
        assert!(codex_rx.try_recv().is_err());
    }
}
