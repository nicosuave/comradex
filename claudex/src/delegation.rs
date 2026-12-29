//! Shared, parent-scoped MCP delegation. Execution stays in the native harnesses.
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, sync::mpsc};
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    sync::CancellationToken,
};

use crate::{
    orchestrator::{PacingHarness, PendingRequest},
    worktree::WorktreeRecord,
};

pub const NAMESPACE: &str = "comradex_agents";
pub const LEGACY_NAMESPACE: &str = "claudex_agents";
/// The fallback endpoint for native clients which bypass the desktop transport.
/// Thread-specific scopes are UUIDs and take precedence on routed starts.
pub(crate) const SERVER_SCOPE: &str = "app-server";
/// Parents outside the router (Claude Code, Antigravity) are not native threads.
pub const EXTERNAL_PREFIX: &str = "external:";
/// How the host of outside sessions names itself to the services it uses.
pub const EXTERNAL_CLIENT: &str = "comradex_agents";
/// Marks an answer that the host gave because nobody could be asked.
pub const REFUSED: &str = "comradexRefused";
pub const MAX_REFUSALS: usize = 20;
/// Asks for the result of one turn, for the agent host. Not a tool.
pub const TURN_RESULT: &str = "comradex/turnResult";
/// Has an agent that was stopped under its work carry it on, for the agent
/// host. Not a tool. With `give_up`, records why it cannot instead.
pub const CARRY_ON: &str = "comradex/carryOn";
/// Work that was stopped longer ago is left for its session to decide on.
const CARRY_ON_WITHIN: Duration = Duration::from_secs(86_400);
/// Work that stops this often may itself be what stops Comradex.
const MAX_CARRIED_ON: usize = 10;
/// How long the result of a turn is kept after it ends.
pub const RESULT_RETENTION: Duration = Duration::from_secs(7 * 86_400);
pub const MAX_DEPTH: u64 = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Harness {
    Codex,
    Claude,
    Acp,
}

impl From<Harness> for PacingHarness {
    fn from(harness: Harness) -> Self {
        match harness {
            Harness::Codex => Self::Codex,
            Harness::Claude => Self::Claude,
            Harness::Acp => Self::Acp,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct SpawnOptions<'a> {
    pub effort: Option<&'a str>,
    pub sandbox: Option<&'a str>,
    pub approval_policy: Option<&'a str>,
    pub cwd_override: Option<&'a Path>,
}

fn default_notify_parent() -> bool {
    true
}

fn tool(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    json!({"name":name,"description":description,"inputSchema":{
        "type":"object","properties":properties,"required":required,"additionalProperties":false}})
}

/// The full 0.22.1 catalog. Keep this exact descriptor for saved chats,
/// validation of older calls and the outside task host, which still uses waits.
pub fn task_catalog() -> Vec<Value> {
    let text = json!({"type":"string","minLength":1,"maxLength":100_000});
    let target = json!({"type":"string","minLength":1});
    vec![
        tool(
            "list_capabilities",
            "List available delegation harnesses, advertised models, reasoning efforts, supported narrowing modes, and available agent slots. Optionally filter by harness or query.",
            json!({
                "harness":{"type":"string","enum":["codex","claude","acp"]},
                "query":{"type":"string","minLength":1,"maxLength":120}
            }),
            &[],
        ),
        tool(
            "spawn_agent",
            "Start a visible child agent in Codex, Claude or the configured ACP provider. ACP requires an advertised model and a full-access parent. Supply a self-contained task briefing. Workspace and native approvals are inherited by default and may be explicitly narrowed (never escalated). Optional isolation='worktree' creates an isolated git worktree, idempotency_key deduplicates retries, and notify_parent (default true) wakes the parent automatically when the child finishes or blocks on input if you end your turn instead of polling wait_agent.",
            json!({
                "harness":{"type":"string","enum":["codex","claude","acp"]},
                "model":target,
                "execution":{"type":"string","enum":["local","cloud"],"description":"Default local. Use cloud only for explicitly requested hosted work. Uses the current GitHub project unless pinned in cloud config. No local edits are uploaded."},
                "repo":{"type":"string","minLength":1,"maxLength":256,"description":"Cloud only. Omit for the current project. Override with an absolute checkout path for either provider or OWNER/REPO for Codex. Claude requires a clean pushed branch. Fixed targets cannot be overridden."},
                "message":text,
                "name":{"type":"string","minLength":1,"maxLength":120},
                "effort":{"type":"string","enum":["low","medium","high","xhigh","max","ultra","persistent"],
                    "description":"Use an effort advertised by the selected model. Persistent is available on supported Codex models for long-running tasks."},
                "sandbox":{"type":"string","enum":["read-only","workspace-write","danger-full-access"],
                    "description":"Optional narrower sandbox mode (must be <= parent's effective sandbox; never escalates)."},
                "approval_policy":{"type":"string","enum":["on-request","never"],
                    "description":"Optional narrower approval policy (e.g. on-request from a never parent; never escalates)."},
                "isolation":{"type":"string","enum":["inherit","worktree"],
                    "description":"Use 'worktree' to run the child in its own detached git worktree at HEAD so parallel coding agents do not collide."},
                "idempotency_key":{"type":"string","minLength":1,"maxLength":128,
                    "description":"Optional deduplication key scoped to this parent thread; retries return the existing child instead of spawning a duplicate."},
                "notify_parent":{"type":"boolean",
                    "description":"When true (default), automatically wake the parent thread if the child finishes or blocks on approval/input while the parent is not actively waiting."}
            }),
            &["harness", "model", "message"],
        ),
        tool(
            "list_agents",
            "List this task's delegated agents and their current status, pending requests, worktree paths, and final reports.",
            json!({}),
            &[],
        ),
        tool(
            "wait_agent",
            "Wait for a delegated agent to finish or fail. A timeout returns its current state (including any pending approval/input request) and does not cancel it. Maximum timeout is 60 seconds. Prefer ending your turn and letting notify_parent wake you for long-running work.",
            json!({"agent_id":target,"timeout_ms":{"type":"integer","minimum":0,"maximum":60_000}}),
            &["agent_id"],
        ),
        tool(
            "send_message",
            "Steer a running delegated agent without interrupting it, or queue a message for its next follow-up. Does not start an idle agent.",
            json!({"agent_id":target,"message":text}),
            &["agent_id", "message"],
        ),
        tool(
            "followup_task",
            "Start a new task in an idle delegated agent's existing native session. If it is running, steer its current task. Preserves its harness, model, worktree, and permissions.",
            json!({"agent_id":target,"message":text,
                "drain_queue":{"type":"boolean","description":"Only for an oversized idle cloud queue. Submit one fitting prefix followed by message. An oversized entry may be split. Check queued_remaining before continuing."}}),
            &["agent_id", "message"],
        ),
        tool(
            "interrupt_agent",
            "Interrupt a delegated agent and its running descendants through their native turn controls. Does not delete its thread or edits.",
            json!({"agent_id":target}),
            &["agent_id"],
        ),
        tool(
            "read_agent",
            "Read what a delegated agent has done so far, including while it is still running: its messages, commands with output, file changes and tool calls. Returns the most recent entries by default; pass after=0 to page from the start, then after=next_after to continue.",
            json!({"agent_id":target,"after":{"type":"integer","minimum":0},
                "limit":{"type":"integer","minimum":1,"maximum":crate::agent_log::MAX_LIMIT}}),
            &["agent_id"],
        ),
    ]
}

/// Both Desktop transports must advertise the same notification-only tools.
pub fn catalog() -> Vec<Value> {
    let mut tools = task_catalog();
    tools.retain(|tool| tool["name"] != "wait_agent");
    for tool in &mut tools {
        match tool["name"].as_str() {
            Some("spawn_agent") => {
                tool["inputSchema"]["properties"]
                    .as_object_mut()
                    .unwrap()
                    .remove("notify_parent");
                tool["description"] = json!(
                    "Start a visible child in Codex, Claude or the configured ACP provider. ACP requires an advertised model and a full-access parent. Supply a self-contained briefing. Workspace and approvals are inherited and may be narrowed. Children continue after your turn ends. When only waiting remains, end your turn. Completion, failure or a request for input automatically starts a new turn for you. Collect reports with list_agents after notification. Do not poll."
                );
            }
            Some("list_agents") => {
                tool["description"] = json!(
                    "Collect this task's agent statuses, pending requests, worktree paths and final reports after a notification or on request. Do not poll. End your turn to receive further updates."
                );
            }
            _ => {}
        }
    }
    tools
}

pub(crate) fn task_spec() -> Value {
    dynamic_spec_from(NAMESPACE, task_catalog())
}

pub fn dynamic_spec() -> Value {
    dynamic_spec_for(NAMESPACE)
}

pub fn dynamic_spec_for(namespace: &str) -> Value {
    dynamic_spec_from(namespace, catalog())
}

fn dynamic_spec_from(namespace: &str, tools: Vec<Value>) -> Value {
    let tools: Vec<Value> = tools
        .into_iter()
        .map(|mut t| {
            t["type"] = json!("function");
            t
        })
        .collect();
    json!({"type":"namespace","name":namespace,"description":"Cross-harness child agents with native workspace permissions.","tools":tools})
}

/// Exact router-owned descriptors for saved chats in both namespaces.
/// 0.22.1 offered waits, 0.20.18 lacked read_agent, and 0.20.9 had six tools.
pub fn previous_dynamic_specs() -> Vec<Value> {
    let text = json!({"type":"string","minLength":1,"maxLength":100_000});
    let target = json!({"type":"string","minLength":1});
    let v0209 = |effort: Value| {
        vec![
            tool(
                "spawn_agent",
                "Start a visible child agent in Codex, Claude or the configured ACP provider. ACP requires an advertised model and a full-access parent. Supply a self-contained task briefing. Workspace and native approvals are inherited. Returns agent_id immediately; use wait_agent for the result.",
                json!({"harness":{"type":"string","enum":["codex","claude","acp"]},"model":target,"message":text,
                    "name":{"type":"string","minLength":1,"maxLength":120},
                    "effort":effort}),
                &["harness", "model", "message"],
            ),
            tool(
                "list_agents",
                "List this task's delegated agents and their current status and final reports.",
                json!({}),
                &[],
            ),
            tool(
                "wait_agent",
                "Wait for a delegated agent to finish or fail. A timeout returns its current state and does not cancel it. Maximum timeout is 60 seconds.",
                json!({"agent_id":target,"timeout_ms":{"type":"integer","minimum":0,"maximum":60_000}}),
                &["agent_id"],
            ),
            tool(
                "send_message",
                "Steer a running delegated agent without interrupting it, or queue a message for its next follow-up. Does not start an idle agent.",
                json!({"agent_id":target,"message":text}),
                &["agent_id", "message"],
            ),
            tool(
                "followup_task",
                "Start a new task in an idle delegated agent's existing native session. If it is running, steer its current task. Preserves its harness, model and permissions.",
                json!({"agent_id":target,"message":text}),
                &["agent_id", "message"],
            ),
            tool(
                "interrupt_agent",
                "Interrupt a delegated agent and its running descendants through their native turn controls. Does not delete its thread or edits.",
                json!({"agent_id":target}),
                &["agent_id"],
            ),
        ]
    };
    let with_persistent = json!({"type":"string","enum":["low","medium","high","xhigh","max","ultra","persistent"],
        "description":"Use an effort advertised by the selected model. Persistent is available on supported Codex models for long-running tasks."});
    let without_persistent =
        json!({"type":"string","enum":["low","medium","high","xhigh","max","ultra"]});
    let fixed_targets = |mut tools: Vec<Value>| {
        let spawn = tools
            .iter_mut()
            .find(|tool| tool["name"] == "spawn_agent")
            .unwrap();
        let props = &mut spawn["inputSchema"]["properties"];
        props["execution"]["description"] = json!(
            "Default local. Use cloud only for explicitly requested hosted work with a configured target. No local edits are uploaded."
        );
        props["repo"]["description"] =
            json!("For Codex cloud, verify the configured owner/repo target.");
        tools
    };
    let previous = |mut tools: Vec<Value>, cloud: bool| {
        for tool in &mut tools {
            if tool["name"] == "followup_task" {
                tool["inputSchema"]["properties"]
                    .as_object_mut()
                    .unwrap()
                    .remove("drain_queue");
            }
            if !cloud && tool["name"] == "spawn_agent" {
                let props = tool["inputSchema"]["properties"].as_object_mut().unwrap();
                props.remove("execution");
                props.remove("repo");
            }
        }
        tools
    };
    let v02018: Vec<Value> = previous(task_catalog(), false)
        .into_iter()
        .filter(|tool| tool["name"] != "read_agent")
        .collect();
    let mut specs = Vec::new();
    for ns in [NAMESPACE, LEGACY_NAMESPACE] {
        for tools in [catalog(), task_catalog()] {
            let fixed = fixed_targets(tools);
            specs.push(dynamic_spec_from(ns, previous(fixed.clone(), true)));
            specs.push(dynamic_spec_from(ns, fixed));
        }
        specs.push(dynamic_spec_from(ns, previous(catalog(), false)));
        specs.push(dynamic_spec_from(ns, previous(task_catalog(), false)));
        specs.push(dynamic_spec_from(ns, task_catalog()));
        specs.push(dynamic_spec_from(ns, v02018.clone()));
        specs.push(dynamic_spec_from(ns, v0209(with_persistent.clone())));
        specs.push(dynamic_spec_from(ns, v0209(without_persistent.clone())));
        specs.push(dynamic_spec_for(ns));
    }
    specs
}

pub fn validate(name: &str, arguments: &Value) -> Result<()> {
    let spec = task_catalog()
        .into_iter()
        .find(|t| t["name"] == name)
        .context("Unknown delegation tool")?;
    if name == "spawn_agent" {
        if arguments["execution"] == "cloud" {
            if arguments["harness"] == "acp"
                || arguments["isolation"] == "worktree"
                || arguments.get("sandbox").is_some()
                || arguments.get("approval_policy").is_some()
            {
                bail!(
                    "Cloud agents require Codex or Claude with provider-managed settings and no local worktree"
                );
            }
        } else if arguments.get("repo").is_some() {
            bail!("repo requires cloud execution");
        }
    }
    let validator = jsonschema::validator_for(&spec["inputSchema"])?;
    if !validator.is_valid(arguments) {
        bail!("Delegation arguments do not match the tool schema");
    }
    Ok(())
}

fn sandbox_rank(sandbox: &Value) -> Option<u8> {
    match sandbox["type"].as_str() {
        Some("readOnly") => Some(0),
        Some("workspaceWrite") => Some(1),
        Some("dangerFullAccess") => Some(2),
        _ => None,
    }
}

fn requested_sandbox_rank(mode: &str) -> Option<u8> {
    match mode {
        "read-only" => Some(0),
        "workspace-write" => Some(1),
        "danger-full-access" => Some(2),
        _ => None,
    }
}

fn approval_policy_rank(policy: &Value) -> Option<u8> {
    match policy.as_str() {
        Some("on-request") => Some(0),
        Some("never") => Some(1),
        _ => None,
    }
}

fn resolve_target_policy(parent_policy: &Value, requested: Option<&str>) -> Result<Value> {
    let Some(requested) = requested else {
        return Ok(parent_policy.clone());
    };
    let req_value = json!(requested);
    let Some(parent_rank) = approval_policy_rank(parent_policy) else {
        if *parent_policy == req_value {
            return Ok(req_value);
        }
        bail!("Parent approval policy cannot be overridden by child approval_policy");
    };
    let Some(req_rank) = approval_policy_rank(&req_value) else {
        bail!("Unsupported child approval_policy {requested}");
    };
    if req_rank > parent_rank {
        bail!(
            "Requested approval_policy '{requested}' is broader than parent approval policy {}",
            parent_policy
        );
    }
    Ok(req_value)
}

fn resolve_target_sandbox(
    parent_sandbox: &Value,
    requested: Option<&str>,
    effective_cwd: &str,
    worktree_isolated: bool,
) -> Result<Value> {
    let Some(parent_rank) = sandbox_rank(parent_sandbox) else {
        bail!("Unsupported parent sandbox policy");
    };
    let target_rank = match requested {
        Some(mode) => {
            let Some(rank) = requested_sandbox_rank(mode) else {
                bail!("Unsupported child sandbox mode '{mode}'");
            };
            if rank > parent_rank {
                bail!(
                    "Requested sandbox '{mode}' is broader than parent sandbox {}",
                    parent_sandbox["type"].as_str().unwrap_or("unknown")
                );
            }
            rank
        }
        None => parent_rank,
    };
    match target_rank {
        0 => Ok(json!({
            "type": "readOnly",
            "networkAccess": if parent_rank == 0 {
                parent_sandbox["networkAccess"].as_bool().unwrap_or(false)
            } else {
                false
            }
        })),
        1 => {
            if parent_rank == 1 {
                let mut narrowed = parent_sandbox.clone();
                if worktree_isolated {
                    narrowed["writableRoots"] = json!([effective_cwd]);
                }
                Ok(narrowed)
            } else {
                Ok(json!({
                    "type": "workspaceWrite",
                    "writableRoots": [effective_cwd],
                    "networkAccess": false,
                    "excludeSlashTmp": false,
                    "excludeTmpdirEnvVar": false
                }))
            }
        }
        2 => Ok(json!({"type": "dangerFullAccess"})),
        _ => bail!("Unsupported sandbox rank"),
    }
}

/// In a caller's snapshot: its ACP agents may have full access although its
/// sandbox is narrower. ACP agents cannot be sandboxed, only asked about.
pub const ACP_FULL_ACCESS: &str = "acpFullAccess";

/// What a caller may give an agent of `harness`. `limit` is the caller's own
/// [`Agent::limit`]: an ACP agent let past its session's sandbox must not pass
/// that on, because Codex and Claude run commands without asking at full access.
/// Also returns the limit for the new agent.
pub fn access_for(
    snapshot: &Value,
    limit: Option<&Value>,
    harness: Harness,
) -> (Value, Option<Value>) {
    let mut snapshot = snapshot.clone();
    if let Some(limit) = limit {
        snapshot["sandbox"] = limit.clone();
        snapshot[ACP_FULL_ACCESS] = json!(true);
    }
    if harness != Harness::Acp || snapshot[ACP_FULL_ACCESS] != true {
        return (snapshot, None);
    }
    let limit = std::mem::replace(&mut snapshot["sandbox"], json!({"type":"dangerFullAccess"}));
    (snapshot, Some(limit))
}

/// Translate an effective native snapshot, never guessed defaults or model arguments.
pub fn child_params(
    snapshot: &Value,
    harness: Harness,
    model: &str,
    effort: Option<&str>,
) -> Result<Value> {
    child_params_with_options(
        snapshot,
        harness,
        model,
        &SpawnOptions {
            effort,
            ..SpawnOptions::default()
        },
    )
}

/// Translate an effective native snapshot with optional permission narrowing and
/// isolated worktree cwd override.
/// Ask Codex to start or open a thread with this effective sandbox policy.
pub fn set_codex_sandbox(params: &mut Value, sandbox: &Value) -> Result<()> {
    let mode = match sandbox["type"].as_str() {
        Some("dangerFullAccess") => "danger-full-access",
        Some("workspaceWrite") => "workspace-write",
        Some("readOnly") => "read-only",
        _ => bail!("Codex cannot reproduce the child's sandbox policy"),
    };
    params["sandbox"] = json!(mode);
    if mode == "workspace-write" {
        params["config"] = json!({"sandbox_workspace_write":{
            "writable_roots":sandbox["writableRoots"].as_array().cloned().unwrap_or_default(),
            "network_access":sandbox["networkAccess"].as_bool().unwrap_or(false),
            "exclude_slash_tmp":sandbox["excludeSlashTmp"].as_bool().unwrap_or(false),
            "exclude_tmpdir_env_var":sandbox["excludeTmpdirEnvVar"].as_bool().unwrap_or(false)}});
    } else if mode == "read-only" && sandbox["networkAccess"] == true {
        bail!("Read-only network access cannot be inherited by this Codex start contract");
    }
    Ok(())
}

pub fn child_params_with_options(
    snapshot: &Value,
    harness: Harness,
    model: &str,
    options: &SpawnOptions<'_>,
) -> Result<Value> {
    let parent_cwd = snapshot["cwd"]
        .as_str()
        .context("Parent has no effective cwd")?;
    let effective_cwd = match options.cwd_override {
        Some(path) => path
            .to_str()
            .context("Worktree path must be valid UTF-8")?
            .to_owned(),
        None => parent_cwd.to_owned(),
    };
    let parent_policy = snapshot
        .get("approvalPolicy")
        .filter(|v| !v.is_null())
        .context("Parent has no effective approval policy")?;
    let reviewer = snapshot
        .get("approvalsReviewer")
        .filter(|v| !v.is_null())
        .context("Parent has no effective approval reviewer")?;
    let parent_sandbox = snapshot
        .get("sandbox")
        .filter(|v| v.is_object())
        .context("Parent has no effective sandbox policy")?;
    if let Some(profile) = snapshot["activePermissionProfile"]["id"].as_str()
        && ![":workspace", ":danger-full-access", ":read-only"].contains(&profile)
    {
        bail!("Custom permission profile {profile} cannot be inherited across harnesses");
    }
    if snapshot["thread"]["environments"]
        .as_array()
        .is_some_and(|environments| {
            environments
                .iter()
                .any(|environment| environment["environmentId"] != "local")
        })
    {
        bail!("Cross-harness agents require the parent's local execution environment");
    }
    let policy = resolve_target_policy(parent_policy, options.approval_policy)?;
    let sandbox = resolve_target_sandbox(
        parent_sandbox,
        options.sandbox,
        &effective_cwd,
        options.cwd_override.is_some(),
    )?;
    let mut params = json!({"cwd":effective_cwd,"model":model,"approvalPolicy":policy,"approvalsReviewer":reviewer,
        "ephemeral":snapshot["thread"]["ephemeral"].as_bool().unwrap_or(false),
        "projectId":snapshot["thread"]["projectId"],"historyMode":snapshot["thread"]["historyMode"],
        "disabledPluginIds":snapshot["disabledPluginIds"].as_array().cloned().unwrap_or_default(),
        "developerInstructions":"You are a delegated child agent. Complete the supplied task within its scope, preserve user work, and return a concise result with evidence and validation. Use comradex_agents for cross-harness delegation. Do not commit, push, deploy or send messages to others unless the task explicitly authorizes it."});
    match harness {
        Harness::Claude | Harness::Acp => {
            if harness == Harness::Acp && sandbox["type"] != "dangerFullAccess" {
                bail!("Local ACP agents require a full-access parent");
            }
            if ![json!("on-request"), json!("never")].contains(&policy) {
                bail!("{harness:?} cannot reproduce the child's approval policy");
            }
            let native: crate::sandbox::Policy = serde_json::from_value(sandbox.clone())
                .context("Unsupported child sandbox policy")?;
            native.validate()?;
            if native.is_read_only() {
                bail!(
                    "Read-only Claude sessions are limited to standalone ephemeral helpers, not delegated agents"
                );
            }
            params["sandboxPolicy"] = sandbox;
            params["threadSource"] = json!("subagent");
            if let Some(effort) = options.effort {
                params["effort"] = json!(effort);
            }
        }
        Harness::Codex => {
            set_codex_sandbox(&mut params, &sandbox)?;
            if let Some(effort) = options.effort {
                params["config"]["model_reasoning_effort"] = json!(effort);
            }
            if options.cwd_override.is_some() {
                params["runtimeWorkspaceRoots"] = json!([effective_cwd]);
            } else if let Some(roots) = snapshot.get("runtimeWorkspaceRoots") {
                params["runtimeWorkspaceRoots"] = roots.clone();
            }
        }
    }
    Ok(params)
}

/// Compute the normalized expected permissions for a child spawned from `snapshot`
/// with `options`, used for fail-closed verification against the backend's
/// reported effective snapshot before any task is submitted.
pub fn expected_child_permissions(snapshot: &Value, options: &SpawnOptions<'_>) -> Result<Value> {
    let mut synthetic = snapshot.clone();
    let parent_cwd = snapshot["cwd"]
        .as_str()
        .context("Parent has no effective cwd")?;
    let effective_cwd = match options.cwd_override {
        Some(path) => path
            .to_str()
            .context("Worktree path must be valid UTF-8")?
            .to_owned(),
        None => parent_cwd.to_owned(),
    };
    let parent_policy = snapshot
        .get("approvalPolicy")
        .filter(|v| !v.is_null())
        .context("Parent has no effective approval policy")?;
    let parent_sandbox = snapshot
        .get("sandbox")
        .filter(|v| v.is_object())
        .context("Parent has no effective sandbox policy")?;
    synthetic["cwd"] = json!(effective_cwd);
    synthetic["approvalPolicy"] = resolve_target_policy(parent_policy, options.approval_policy)?;
    synthetic["sandbox"] = resolve_target_sandbox(
        parent_sandbox,
        options.sandbox,
        synthetic["cwd"].as_str().unwrap(),
        options.cwd_override.is_some(),
    )?;
    permissions(&synthetic)
}

/// Check the backend's effective result before submitting any child task. A
/// machine policy may reject or alter requested settings; requests are not proof.
pub fn permissions(snapshot: &Value) -> Result<Value> {
    let policy = snapshot
        .get("approvalPolicy")
        .context("Missing effective approval policy")?;
    let reviewer = snapshot["approvalsReviewer"]
        .as_str()
        .context("Missing effective approval reviewer")?;
    let reviewer = if reviewer == "guardian_subagent" {
        "auto_review"
    } else {
        reviewer
    };
    let cwd =
        Path::new(snapshot["cwd"].as_str().context("Missing effective cwd")?).canonicalize()?;
    let sandbox = &snapshot["sandbox"];
    let sandbox = match sandbox["type"].as_str() {
        Some("dangerFullAccess") => json!({"type":"dangerFullAccess"}),
        Some("workspaceWrite") => {
            let mut roots = sandbox["writableRoots"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            for root in &mut roots {
                if let Some(path) = root.as_str() {
                    *root = json!(Path::new(path).canonicalize()?);
                }
            }
            // Both harnesses always grant cwd and omit it from reported roots,
            // while desktop requests list it explicitly.
            roots.push(json!(cwd));
            roots.sort_by_key(Value::to_string);
            roots.dedup();
            json!({"type":"workspaceWrite","writableRoots":roots,
                "networkAccess":sandbox["networkAccess"].as_bool().unwrap_or(false),
                "excludeSlashTmp":sandbox["excludeSlashTmp"].as_bool().unwrap_or(false),
                "excludeTmpdirEnvVar":sandbox["excludeTmpdirEnvVar"].as_bool().unwrap_or(false)})
        }
        Some("readOnly") => {
            json!({"type":"readOnly","networkAccess":sandbox["networkAccess"].as_bool().unwrap_or(false)})
        }
        _ => bail!("Missing or unsupported effective sandbox policy"),
    };
    let mut disabled_plugins: Vec<String> = snapshot["disabledPluginIds"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect();
    disabled_plugins.sort();
    disabled_plugins.dedup();
    Ok(json!({"cwd":cwd,"approvalPolicy":policy,
        "approvalsReviewer":reviewer,"sandbox":sandbox,
        "disabledPluginIds":disabled_plugins}))
}

/// Verify that `child` normalized permissions are no broader than `parent`
/// normalized permissions (i.e. `child <= parent`). When `worktree_cwd` is
/// supplied, `child.cwd` must match that canonical worktree path instead of
/// `parent.cwd`.
pub fn permissions_within(child: &Value, parent: &Value, worktree_cwd: Option<&Path>) -> bool {
    if child["approvalsReviewer"] != parent["approvalsReviewer"] {
        return false;
    }
    let expected_cwd = match worktree_cwd {
        Some(path) => match path.canonicalize() {
            Ok(canon) => json!(canon),
            Err(_) => return false,
        },
        None => parent["cwd"].clone(),
    };
    if child["cwd"] != expected_cwd {
        return false;
    }
    // Child must disable at least every plugin disabled on the parent.
    let parent_disabled = parent["disabledPluginIds"].as_array();
    let child_disabled = child["disabledPluginIds"].as_array();
    if let (Some(p_dis), Some(c_dis)) = (parent_disabled, child_disabled) {
        if !p_dis.iter().all(|id| c_dis.contains(id)) {
            return false;
        }
    } else if parent_disabled != child_disabled {
        return false;
    }
    // Approval policy: child <= parent.
    let policy_ok = match (
        approval_policy_rank(&child["approvalPolicy"]),
        approval_policy_rank(&parent["approvalPolicy"]),
    ) {
        (Some(c), Some(p)) => c <= p,
        _ => child["approvalPolicy"] == parent["approvalPolicy"],
    };
    if !policy_ok {
        return false;
    }
    // Sandbox: child <= parent.
    let (Some(c_rank), Some(p_rank)) = (
        sandbox_rank(&child["sandbox"]),
        sandbox_rank(&parent["sandbox"]),
    ) else {
        return false;
    };
    if c_rank > p_rank {
        return false;
    }
    match (c_rank, p_rank) {
        (0, 0) => {
            let c_net = child["sandbox"]["networkAccess"].as_bool().unwrap_or(false);
            let p_net = parent["sandbox"]["networkAccess"]
                .as_bool()
                .unwrap_or(false);
            !c_net || p_net
        }
        (0, 1) => {
            let c_net = child["sandbox"]["networkAccess"].as_bool().unwrap_or(false);
            let p_net = parent["sandbox"]["networkAccess"]
                .as_bool()
                .unwrap_or(false);
            !c_net || p_net
        }
        (0, 2) => true,
        (1, 1) => {
            let c_net = child["sandbox"]["networkAccess"].as_bool().unwrap_or(false);
            let p_net = parent["sandbox"]["networkAccess"]
                .as_bool()
                .unwrap_or(false);
            if c_net && !p_net {
                return false;
            }
            let c_tmp = child["sandbox"]["excludeSlashTmp"]
                .as_bool()
                .unwrap_or(false);
            let p_tmp = parent["sandbox"]["excludeSlashTmp"]
                .as_bool()
                .unwrap_or(false);
            if p_tmp && !c_tmp {
                return false;
            }
            let c_tmpdir = child["sandbox"]["excludeTmpdirEnvVar"]
                .as_bool()
                .unwrap_or(false);
            let p_tmpdir = parent["sandbox"]["excludeTmpdirEnvVar"]
                .as_bool()
                .unwrap_or(false);
            if p_tmpdir && !c_tmpdir {
                return false;
            }
            let Some(c_roots) = child["sandbox"]["writableRoots"].as_array() else {
                return false;
            };
            let Some(p_roots) = parent["sandbox"]["writableRoots"].as_array() else {
                return false;
            };
            c_roots
                .iter()
                .all(|root| *root == expected_cwd || p_roots.contains(root))
        }
        (1, 2) => {
            let Some(c_roots) = child["sandbox"]["writableRoots"].as_array() else {
                return false;
            };
            c_roots.iter().all(|root| *root == expected_cwd)
        }
        (2, 2) => true,
        _ => false,
    }
}

/// Saved with the turn's report so a restart cannot lose a queued wake.
/// Older records have no receipt and must not retroactively wake their parents.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParentWake {
    #[default]
    None,
    Pending,
    Delivered,
    Cancelled,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum CloudProject {
    Codex,
    Claude(PathBuf),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CloudRun {
    /// Absent on fixed targets and sessions saved before project selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<CloudProject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
    pub session: String,
    pub target: String,
    pub generation: String,
    pub previous_turn: Option<String>,
    pub prompt_digest: String,
    // Claude's raw history and condensed CLI logs use different turn IDs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reader: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation_error: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub report_metadata: Vec<Value>,
    pub verified_head: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Agent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloud: Option<CloudRun>,
    pub id: String,
    pub parent: String,
    pub root: String,
    pub harness: Harness,
    pub name: String,
    pub depth: u64,
    pub thread: Value,
    pub turn_id: Option<String>,
    pub status: String,
    pub report: Option<String>,
    pub queued: Vec<String>,
    pub spawn_parent_turn: String,
    pub spawn_item: Value,
    pub owner_pid: u32,
    pub archived: bool,
    #[serde(default = "default_notify_parent")]
    pub notify_parent: bool,
    #[serde(default)]
    pub parent_wake: ParentWake,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// True once the initial `spawn_agent` native turn was accepted. Remains
    /// true across subsequent `followup_task` cycles (which temporarily clear
    /// `turn_id` and set `status = "starting"`), so retries of the original
    /// spawn's `idempotency_key` never lose deduplication.
    #[serde(default)]
    pub spawn_accepted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<WorktreeRecord>,
    /// What the current turn was refused because nobody could be asked.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refusals: Vec<String>,
    /// When the current turn began and ended, in Unix seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<u64>,
    /// The sandbox its session is otherwise held to, for an ACP agent that was
    /// let past it. Agents that this one starts are held to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<Value>,
    /// The sandbox it started with. Codex does not keep it with a chat, and
    /// would open the chat again with the person's own default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<Value>,
    /// Since when its work waits to be carried on, after Comradex or its
    /// harness stopped under it. It counts as running meanwhile.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_at: Option<u64>,
    /// Distinguishes completions when work fails before it has a native turn.
    #[serde(default)]
    pub start_generation: u64,
    /// Earlier turns of the work that `turn_id` carries on, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub earlier_turns: Vec<String>,
    /// What it was asked, until a turn has begun with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unsent: Option<String>,
    /// The settings of the outside session that last gave it work. Carrying
    /// that work on is held to them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<Value>,
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

fn process_alive(pid: u32) -> bool {
    if pid == 0 || pid > i32::MAX as u32 {
        return false;
    }
    // ESRCH is evidence that this router owner is gone; permission errors are
    // not evidence of death. Never interrupt another live desktop connection.
    unsafe {
        libc::kill(pid as i32, 0) == 0
            || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
    }
}

/// A short stable mark for a turn (FNV-1a), safe in file names and task IDs.
pub fn turn_mark(turn: &str) -> String {
    let hash = turn.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    });
    format!("{hash:016x}")
}

impl Agent {
    pub fn begin_turn(&mut self, turn: &str) {
        if self.turn_id.as_deref() != Some(turn) {
            // Without a turn, this is the first of new work or carries on work
            // that was set aside.
            if self.turn_id.is_some() {
                self.clear_turn();
            }
            self.turn_id = Some(turn.to_owned());
            self.started_at.get_or_insert_with(unix_now);
        }
        self.unsent = None;
    }

    /// Forget the turn that ended, before another one begins.
    pub fn clear_turn(&mut self) {
        self.parent_wake = ParentWake::None;
        self.turn_id = None;
        self.refusals.clear();
        self.started_at = None;
        self.finished_at = None;
        self.stopped_at = None;
        self.start_generation += 1;
        self.earlier_turns.clear();
    }

    /// Keep unfinished work to be carried on in another turn.
    pub fn set_aside(&mut self) {
        self.stopped_at.get_or_insert_with(unix_now);
        self.earlier_turns.extend(self.turn_id.take());
        self.status = "starting".into();
    }

    /// Whether nothing works on what it has not finished.
    pub fn abandoned(&self) -> bool {
        self.running() && (self.stopped_at.is_some() || !process_alive(self.owner_pid))
    }

    /// Why work that was set aside should not be carried on after all.
    pub fn stale(&self) -> Option<&'static str> {
        let stopped = self.stopped_at?;
        if unix_now().saturating_sub(stopped) > CARRY_ON_WITHIN.as_secs() {
            Some("that was too long ago")
        } else if self.earlier_turns.len() > MAX_CARRIED_ON {
            Some("it had been carried on too often")
        } else {
            None
        }
    }

    /// Whether `mark` is that of the current work.
    fn has_turn(&self, mark: &str) -> bool {
        self.turns().any(|turn| turn_mark(turn) == mark)
    }

    /// The turns of the current work, oldest first.
    fn turns(&self) -> impl Iterator<Item = &String> {
        // Cloud acknowledgements can precede the native turn ID. Use the
        // submission generation throughout the MCP task, including on recovery.
        let current = self
            .cloud
            .as_ref()
            .map(|run| &run.generation)
            .or(self.turn_id.as_ref());
        self.earlier_turns.iter().chain(current)
    }

    pub fn note_finished(&mut self) {
        if !self.running() {
            self.stopped_at = None;
            self.unsent = None;
            self.finished_at.get_or_insert_with(unix_now);
        }
    }

    /// Returns false when `turn` is over and another has begun, or when enough
    /// refusals are recorded.
    pub fn refuse(&mut self, turn: Option<&str>, request: &str) -> bool {
        let current = turn.is_some() && self.turn_id.as_deref() == turn;
        if !current || self.refusals.len() >= MAX_REFUSALS {
            return false;
        }
        self.refusals.push(request.to_owned());
        true
    }

    pub fn check_acp_report(&mut self) {
        if self.harness != Harness::Acp || self.status != "completed" {
            return;
        }
        let report = self.report.as_deref().unwrap_or_default().trim();
        if report.is_empty() {
            self.status = "errored".into();
            self.report = Some("ACP agent ended the turn without returning a report".into());
        } else if self.thread["modelProvider"] == "agy"
            && report == "⚠ NOT_FOUND (code 404): Requested entity was not found."
        {
            // agy 1.5.12 emits this executor failure as the entire assistant
            // reply and ends the prompt normally. Preserve the provider text.
            self.status = "errored".into();
        }
    }

    fn filename(&self) -> String {
        // Older routers parse every .json record and reject unknown harnesses.
        // They can continue opening the native registry alongside ACP children.
        let extension = if self.harness == Harness::Acp {
            "acp"
        } else {
            "json"
        };
        format!("{}.{extension}", self.id)
    }
    // A saved Desktop agent can predate mandatory notifications.
    pub fn wakes_parent(&self) -> bool {
        !self.serves_external() || self.notify_parent
    }

    pub fn state(&self) -> Value {
        self.state_with_pending(&[])
    }
    pub fn state_with_pending(&self, pending: &[&PendingRequest]) -> Value {
        let mut value = json!({
            "agent_id": self.id,
            "parent_thread_id": self.parent,
            "harness": self.harness,
            "name": self.name,
            "status": self.status,
            "report": self.report,
            "notify_parent": self.wakes_parent(),
        });
        if let Some(run) = &self.cloud {
            value["execution"] = json!("cloud");
            value["session_id"] = json!(run.session);
            value["target"] = json!(run.target);
            value["turn_id"] = json!(self.turn_id);
            if !run.report_metadata.is_empty() {
                value["report_metadata"] = json!(run.report_metadata);
            }
            if let Some(head) = &run.verified_head {
                value["verified_head"] = json!(head);
            }
            if let Some(error) = &run.observation_error {
                value["observation_error"] = json!(error);
            }
        }
        if let Some(key) = &self.idempotency_key {
            value["idempotency_key"] = json!(key);
        }
        if let Some(worktree) = &self.worktree {
            value["worktree_path"] = json!(worktree.path);
            if worktree.cwd() != worktree.path.as_path() {
                value["worktree_cwd"] = json!(worktree.cwd());
            }
        }
        if !self.refusals.is_empty() {
            value["declined_requests"] = json!(self.refusals);
        }
        if self.serves_external() {
            // The agent host tells one task's result from the next by turn.
            value["turn_id"] = json!(self.turn_id);
            // Work keeps its task when another turn carries it on.
            value["task_turn"] = json!(self.turns().next());
            if self.stopped_at.is_some() {
                value["set_aside"] = json!(true);
            }
            value["started_at"] = json!(self.started_at);
            value["finished_at"] = json!(self.finished_at);
        }
        if let Some(first) = pending.first() {
            value["pending_request"] = first.to_json();
            value["pending_requests"] =
                json!(pending.iter().map(|req| req.to_json()).collect::<Vec<_>>());
        }
        value
    }
    pub fn running(&self) -> bool {
        matches!(
            self.status.as_str(),
            "running" | "starting" | "interrupting"
        )
    }
    /// Whether a session outside the router owns this agent. Codex has no
    /// parent chat to show it under, so it stays an ordinary visible chat.
    pub fn is_external(&self) -> bool {
        self.parent.starts_with(EXTERNAL_PREFIX)
    }
    /// Whether an outside session can address this agent: its own agents, and
    /// all that those started.
    pub fn serves_external(&self) -> bool {
        self.root.starts_with(EXTERNAL_PREFIX)
    }
    pub fn decorate(&self, thread: &mut Value) {
        if self.is_external() {
            // The person may have renamed it since.
            if thread["name"].as_str().is_none_or(str::is_empty) {
                thread["name"] = json!(self.name);
            }
            return;
        }
        let path = crate::orchestrator::subagent_activity_path(&self.name);
        thread["parentThreadId"] = json!(self.parent);
        thread["source"] = json!({"subAgent":{"thread_spawn":{"parent_thread_id":self.parent,
            "depth":self.depth,"agent_path":path,"agent_nickname":self.name,"agent_role":"delegate"}}});
        thread["threadSource"] = json!("subagent");
        thread["agentNickname"] = json!(self.name);
        thread["agentRole"] = json!("delegate");
        thread["name"] = json!(self.name);
        // These are real native sessions, unlike Claude's embedded Agent transcripts.
        thread["canAcceptDirectInput"] = json!(true);
    }
}

/// Holds one file per finished turn, beside the agents' own.
const RESULTS: &str = "results";

#[derive(Default)]
pub struct Registry {
    pub agents: BTreeMap<String, Agent>,
    pub(crate) events: Option<Arc<crate::agent_host::events::Journal>>,
    directory: Option<PathBuf>,
}

impl Registry {
    pub fn worktrees_dir(&self) -> PathBuf {
        match &self.directory {
            Some(dir) => dir.join("worktrees"),
            None => std::env::temp_dir().join("comradex-worktrees"),
        }
    }
    // A crash after dispatch but before receipt is indistinguishable from a
    // dropped acknowledgement. Reserve on disk *before* starting the helper.
    // Keep these outside the Agent catalog until we know the provider identity.
    fn cloud_reservation(&self, parent: &str, key: &str) -> Option<PathBuf> {
        use sha2::{Digest, Sha256};
        let name = Sha256::digest(serde_json::to_vec(&(parent, key)).unwrap());
        Some(
            self.directory
                .as_ref()?
                .join(format!("{name:x}.cloud-pending")),
        )
    }

    pub fn check_cloud_reservation(&self, parent: &str, key: &str) -> Result<()> {
        let Some(path) = self.cloud_reservation(parent, key) else {
            return Ok(());
        };
        match fs::read_to_string(path) {
            Ok(detail) => bail!(
                "Cloud launch unresolved for this idempotency_key. {detail} Check hosted sessions before retrying. Use a new key only after confirming the task was not started."
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub fn reserve_cloud(&self, parent: &str, key: &str, detail: &str) -> Result<()> {
        use std::io::Write;
        let path = self
            .cloud_reservation(parent, key)
            .context("Configure persistent delegation storage before a keyed cloud launch")?;
        let mut file = fs::File::create_new(&path)
            .context("Cannot reserve cloud launch. Check hosted sessions before retrying")?;
        if let Err(e) = file
            .write_all(detail.as_bytes())
            .and_then(|_| file.sync_all())
        {
            let _ = fs::remove_file(path);
            return Err(e.into());
        }
        Ok(())
    }

    pub fn resolve_cloud(&self, parent: &str, key: &str, uncertain: Option<&str>) -> Result<()> {
        let Some(path) = self.cloud_reservation(parent, key) else {
            return Ok(());
        };
        if let Some(detail) = uncertain {
            Self::write(path.parent().unwrap(), &path, detail.as_bytes())
        } else {
            fs::remove_file(path)?;
            Ok(())
        }
    }

    pub fn find_by_idempotency(&self, parent: &str, key: &str) -> Option<&Agent> {
        self.agents.values().find(|agent| {
            agent.parent == parent
                && agent.idempotency_key.as_deref() == Some(key)
                // Deduplicate against an agent whose initial native turn was
                // accepted (survives follow-up `starting` transitions, while
                // never matching unstarted or recovered-without-turn entries).
                && (agent.spawn_accepted || agent.turn_id.is_some() || agent.status == "completed")
        })
    }
    /// Load a single persisted agent record from disk if not yet present in
    /// this connection's in-memory snapshot (e.g. created on another hosted
    /// connection).
    pub fn reload_agent(&mut self, id: &str) -> Option<Agent> {
        if let Some(existing) = self.agents.get(id) {
            return Some(existing.clone());
        }
        let directory = self.directory.as_ref()?;
        if uuid::Uuid::parse_str(id).is_err() {
            return None;
        }
        for ext in ["json", "acp"] {
            let path = directory.join(format!("{id}.{ext}"));
            let Ok(bytes) = fs::read(&path) else {
                continue;
            };
            let Ok(mut agent) = serde_json::from_slice::<Agent>(&bytes) else {
                continue;
            };
            if agent.id != id {
                continue;
            }
            agent.check_acp_report();
            self.agents.insert(agent.id.clone(), agent.clone());
            return Some(agent);
        }
        None
    }
    pub fn has_worktree_consumer(&self, exclude_id: &str, worktree_root: &Path) -> bool {
        self.agents.values().any(|other| {
            if other.id == exclude_id {
                return false;
            }
            if other
                .worktree
                .as_ref()
                .is_some_and(|wt| wt.path == worktree_root)
            {
                return true;
            }
            other.thread["cwd"].as_str().is_some_and(|cwd| {
                let cwd_path = Path::new(cwd);
                cwd_path.starts_with(worktree_root)
                    || std::fs::canonicalize(cwd_path)
                        .is_ok_and(|canon| canon.starts_with(worktree_root))
            })
        })
    }
    pub fn open(directory: PathBuf) -> Result<Self> {
        fs::create_dir_all(&directory)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))?;
        }
        let mut registry = Self {
            directory: Some(directory.clone()),
            ..Self::default()
        };
        for entry in fs::read_dir(directory)? {
            let path = entry?.path();
            if !matches!(
                path.extension().and_then(|v| v.to_str()),
                Some("json" | "acp")
            ) {
                continue;
            }
            let mut agent: Agent = serde_json::from_slice(&fs::read(&path)?)?;
            agent.check_acp_report();
            if uuid::Uuid::parse_str(&agent.id).is_err()
                || path.file_stem().and_then(|v| v.to_str()) != Some(&agent.id)
            {
                bail!("Invalid persisted delegation identity");
            }
            registry.agents.insert(agent.id.clone(), agent);
        }
        Ok(registry)
    }
    pub fn save(&self, agent: &Agent) -> Result<()> {
        if agent.thread["ephemeral"] == true {
            return Ok(());
        }
        let Some(directory) = &self.directory else {
            return Ok(());
        };
        let mut finished = None;
        // First, so that no later turn replaces a result that was not kept.
        if agent.serves_external() && !agent.running() {
            let results = directory.join(RESULTS);
            fs::create_dir_all(&results)?;
            let state = serde_json::to_vec(&agent.state())?;
            // Carried-on work has one completion under its oldest turn. A failed
            // start uses a separate mark that cannot be a native task's turn.
            let mut marks = agent.turns().map(|turn| turn_mark(turn));
            let first = marks
                .next()
                .unwrap_or_else(|| format!("start-{}", agent.start_generation));
            let mut new = false;
            for mark in std::iter::once(first.clone()).chain(marks) {
                let path = Self::result_path(directory, &agent.id, &mark);
                new |= !path.exists();
                Self::write(&results, &path, &state)?;
            }
            if new {
                finished = Some(first);
                Self::prune_results(&results);
            }
        }
        Self::write(
            directory,
            &directory.join(agent.filename()),
            &serde_json::to_vec(agent)?,
        )?;
        if let (Some(mark), Some(events)) = (finished, &self.events) {
            events.finished(agent, &mark);
        }
        Ok(())
    }

    fn result_path(directory: &Path, agent: &str, mark: &str) -> PathBuf {
        directory.join(RESULTS).join(format!("{agent}.{mark}.json"))
    }

    fn prune_results(results: &Path) {
        for entry in fs::read_dir(results).into_iter().flatten().flatten() {
            let expired = entry
                .metadata()
                .and_then(|metadata| metadata.modified())
                .is_ok_and(|modified| {
                    modified
                        .elapsed()
                        .is_ok_and(|elapsed| elapsed > RESULT_RETENTION)
                });
            if expired {
                let _ = fs::remove_file(entry.path());
            }
        }
    }

    /// The state an agent ended a turn in, or is in now if that is its current
    /// turn. `None` if it had no such turn or the result is no longer kept.
    pub fn turn_state(&self, id: &str, mark: &str) -> Option<Value> {
        let agent = self.agents.get(id)?;
        if agent.has_turn(mark) {
            return Some(agent.state());
        }
        if mark.len() != 16 || !mark.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return None;
        }
        let path = Self::result_path(self.directory.as_ref()?, id, mark);
        serde_json::from_slice(&fs::read(path).ok()?).ok()
    }

    fn write(directory: &Path, path: &Path, bytes: &[u8]) -> Result<()> {
        let temporary = directory.join(format!(".{}.tmp", uuid::Uuid::new_v4()));
        let write = || -> Result<()> {
            use std::io::Write;
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
            }
            let mut file = options.open(&temporary)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            fs::rename(&temporary, path)?;
            Ok(())
        };
        let result = write();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result
    }
    /// Forget a delegated agent whose thread was deleted.
    pub fn remove(&mut self, id: &str) -> Result<()> {
        let Some(agent) = self.agents.get(id) else {
            return Ok(());
        };
        if let Some(directory) = &self.directory
            && let Err(error) = fs::remove_file(directory.join(agent.filename()))
            && error.kind() != std::io::ErrorKind::NotFound
        {
            return Err(error.into());
        }
        if let Some(directory) = &self.directory {
            let prefix = format!("{id}.");
            for entry in fs::read_dir(directory.join(RESULTS))
                .into_iter()
                .flatten()
                .flatten()
            {
                if entry.file_name().to_string_lossy().starts_with(&prefix) {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        self.agents.remove(id);
        Ok(())
    }
    pub fn root<'a>(&'a self, caller: &'a str) -> &'a str {
        self.agents.get(caller).map_or(caller, |agent| &agent.root)
    }
    pub fn target(&self, caller: &str, id: &str) -> Result<&Agent> {
        let agent = self.agents.get(id).context("Unknown delegated agent")?;
        if caller == id || self.root(caller) != agent.root {
            bail!("Agent is outside the caller's task tree");
        }
        Ok(agent)
    }
    /// The caller's own agent with this name.
    pub fn named(&self, caller: &str, name: &str) -> Option<&Agent> {
        self.agents
            .values()
            .find(|agent| agent.parent == caller && agent.name == name)
    }
    /// What the outside session that an agent works for allowed it, or allowed
    /// the agent that started it.
    pub fn access<'a>(&'a self, agent: &'a Agent) -> Option<&'a Value> {
        let mut current = Some(agent);
        for _ in 0..=MAX_DEPTH {
            let agent = current?;
            if agent.access.is_some() {
                return agent.access.as_ref();
            }
            current = self.agents.get(&agent.parent);
        }
        None
    }
    pub fn related(&self, agent: &Agent, ancestor: &str, any_depth: bool) -> bool {
        if !any_depth {
            return agent.parent == ancestor;
        }
        let mut parent = agent.parent.as_str();
        for _ in 0..=MAX_DEPTH {
            if parent == ancestor {
                return true;
            }
            match self.agents.get(parent) {
                Some(agent) => parent = &agent.parent,
                None => return false,
            }
        }
        false
    }
    pub fn decorate(&self, thread: &mut Value) {
        if let Some(agent) = thread["id"].as_str().and_then(|id| self.agents.get(id)) {
            agent.decorate(thread);
        }
    }
}

/// Calls arrive with a transport-bound scope; no tool accepts parent_thread_id.
pub struct McpCall {
    pub scope: String,
    pub message: Value,
    pub reply: mpsc::Sender<Value>,
}

pub struct Bridge {
    directory: PathBuf,
    pub socket: PathBuf,
    cancel: CancellationToken,
}

impl Bridge {
    pub fn bind(scope: String, calls: mpsc::Sender<McpCall>, tools: Vec<Value>) -> Result<Self> {
        // Match the existing ACP bridge's short socket path on macOS.
        let socket_id = uuid::Uuid::new_v4().simple().to_string();
        let directory = std::env::temp_dir().join(format!("comradex-agents-{}", &socket_id[..12]));
        fs::create_dir(&directory)?;
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))?;
        let socket = directory.join("m.sock");
        let listener = tokio::net::UnixListener::bind(&socket).inspect_err(|_| {
            let _ = fs::remove_dir(&directory);
        })?;
        let cancel = CancellationToken::new();
        let serving = cancel.clone();
        let tools = Arc::new(tools);
        tokio::spawn(async move {
            loop {
                let stream = tokio::select! {
                    _ = serving.cancelled() => break,
                    stream = listener.accept() => match stream { Ok((stream,_)) => stream, Err(_) => break }
                };
                tokio::spawn(serve(
                    stream,
                    scope.clone(),
                    tools.clone(),
                    calls.clone(),
                    serving.clone(),
                ));
            }
        });
        Ok(Self {
            directory,
            socket,
            cancel,
        })
    }
    pub fn config(&self) -> Result<Value> {
        let (command, args) = crate::cli::mcp_bridge_command(&self.socket)?;
        Ok(json!({"command":command,"args":args,"tool_timeout_sec":120,"enabled":true}))
    }

    /// Codex parses -c values as TOML. Keep the override local to this process,
    /// including when two Desktop windows have different routers.
    pub(crate) fn launch_config(&self) -> Result<String> {
        let config = self.config()?;
        let fields = config
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join(",");
        Ok(format!("mcp_servers.{NAMESPACE}={{{fields}}}"))
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        self.cancel.cancel();
        let _ = fs::remove_file(&self.socket);
        let _ = fs::remove_dir(&self.directory);
    }
}

async fn serve(
    stream: tokio::net::UnixStream,
    scope: String,
    tools: Arc<Vec<Value>>,
    calls: mpsc::Sender<McpCall>,
    cancel: CancellationToken,
) {
    let (read, mut write) = stream.into_split();
    let (reply, mut replies) = mpsc::channel::<Value>(32);
    let writer = tokio::spawn(async move {
        while let Some(message) = replies.recv().await {
            if write
                .write_all(format!("{message}\n").as_bytes())
                .await
                .is_err()
            {
                break;
            }
        }
    });
    let mut lines = FramedRead::new(read, LinesCodec::new_with_max_length(1024 * 1024));
    loop {
        let line = tokio::select! {
            _ = cancel.cancelled() => break,
            line = lines.next() => match line { Some(Ok(line)) => line, _ => break }
        };
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            break;
        };
        match crate::backend::mcp_local(&message, &tools) {
            crate::backend::McpLocal::Reply(message) => {
                if reply.send(message).await.is_err() {
                    break;
                }
            }
            crate::backend::McpLocal::Notification => {}
            crate::backend::McpLocal::Call => {
                if calls
                    .try_send(McpCall {
                        scope: scope.clone(),
                        message,
                        reply: reply.clone(),
                    })
                    .is_err()
                {
                    break;
                }
            }
        }
    }
    // Outstanding callers must not keep a disconnected helper's writer alive.
    writer.abort();
}

#[cfg(test)]
mod tests {
    use super::*;
    fn snapshot() -> Value {
        json!({"cwd":"/tmp","approvalPolicy":"never","approvalsReviewer":"auto_review",
            "sandbox":{"type":"workspaceWrite","writableRoots":["/tmp"],"networkAccess":false},
            "runtimeWorkspaceRoots":["/tmp"],"thread":{"ephemeral":false}})
    }
    #[test]
    fn desktop_catalog_uses_notifications_on_both_transports() {
        for tools in [json!(catalog()), dynamic_spec()["tools"].clone()] {
            let tools = tools.as_array().unwrap();
            assert!(!tools.iter().any(|t| t["name"] == "wait_agent"));
            let spawn = tools.iter().find(|t| t["name"] == "spawn_agent").unwrap();
            assert!(
                spawn["inputSchema"]["properties"]
                    .get("notify_parent")
                    .is_none()
            );
            assert!(
                spawn["description"]
                    .as_str()
                    .unwrap()
                    .contains("end your turn")
            );
            assert!(tools.iter().any(|t| t["name"] == "list_agents"));
        }
    }

    #[test]
    fn inherited_permissions_are_explicit_in_both_harnesses() {
        let source = snapshot();
        let claude = child_params(&source, Harness::Claude, "opus", Some("high")).unwrap();
        assert_eq!(claude["sandboxPolicy"], source["sandbox"]);
        assert_eq!(claude["approvalPolicy"], "never");
        assert_eq!(claude["approvalsReviewer"], "auto_review");
        let codex = child_params(&source, Harness::Codex, "gpt-fake", None).unwrap();
        assert_eq!(codex["sandbox"], "workspace-write");
        assert_eq!(
            codex["config"]["sandbox_workspace_write"]["network_access"],
            false
        );
        assert_eq!(
            codex["config"]["sandbox_workspace_write"]["writable_roots"],
            json!(["/tmp"])
        );
    }
    #[test]
    fn native_local_environment_is_supported_but_remote_targets_are_not_substituted() {
        let mut source = snapshot();
        source["thread"]["environments"] =
            json!([{"environmentId":"local","cwd":"/tmp","runtimeWorkspaceRoots":["/tmp"]}]);
        assert!(child_params(&source, Harness::Claude, "opus", None).is_ok());
        source["thread"]["environments"][0]["environmentId"] = json!("ssh:another-host");
        assert!(child_params(&source, Harness::Claude, "opus", None).is_err());
        assert!(child_params(&source, Harness::Codex, "gpt-fake", None).is_err());
    }

    #[test]
    fn read_only_delegation_is_supported_by_codex_but_not_claude() {
        for ephemeral in [false, true] {
            let mut source = snapshot();
            source["sandbox"] = json!({"type":"readOnly","networkAccess":false});
            source["activePermissionProfile"] = json!({"id":":read-only"});
            source["thread"]["ephemeral"] = json!(ephemeral);
            let error = child_params(&source, Harness::Claude, "opus", None).unwrap_err();
            assert!(
                error.to_string().contains("not delegated agents"),
                "{error}"
            );
            let codex = child_params(&source, Harness::Codex, "gpt-fake", None).unwrap();
            assert_eq!(codex["sandbox"], "read-only");
            assert_eq!(codex["ephemeral"], ephemeral);
        }
    }

    #[test]
    fn unsupported_and_unknown_parent_permissions_fail_closed() {
        for sandbox in [
            json!({"type":"readOnly"}),
            json!({"type":"externalSandbox"}),
            json!({"type":"workspaceWrite","excludeSlashTmp":true}),
        ] {
            let mut source = snapshot();
            source["sandbox"] = sandbox;
            assert!(child_params(&source, Harness::Claude, "opus", None).is_err());
        }
        let mut source = snapshot();
        source.as_object_mut().unwrap().remove("approvalPolicy");
        assert!(child_params(&source, Harness::Codex, "gpt-fake", None).is_err());
        source = snapshot();
        source["activePermissionProfile"] = json!({"id":"restricted"});
        assert!(child_params(&source, Harness::Claude, "opus", None).is_err());
        // Unknown or path-controlling fields remain rejected by the schema.
        assert!(
            validate(
                "spawn_agent",
                &json!({"harness":"claude","model":"opus","message":"task","cwd":"/etc"})
            )
            .is_err()
        );
        assert!(validate("spawn_agent",&json!({"harness":"claude","model":"opus","message":"task","parent_thread_id":"other"})).is_err());
    }

    #[test]
    fn permission_narrowing_allows_strictly_narrower_child_and_refuses_escalation() {
        let mut full_parent = snapshot();
        full_parent["sandbox"] = json!({"type":"dangerFullAccess"});
        full_parent["approvalPolicy"] = json!("never");

        // Full-access parent can narrow to read-only Codex reviewer with on-request approvals.
        let narrowed = child_params_with_options(
            &full_parent,
            Harness::Codex,
            "gpt-fake",
            &SpawnOptions {
                effort: None,
                sandbox: Some("read-only"),
                approval_policy: Some("on-request"),
                cwd_override: None,
            },
        )
        .unwrap();
        assert_eq!(narrowed["sandbox"], "read-only");
        assert_eq!(narrowed["approvalPolicy"], "on-request");

        // Full-access parent can narrow to workspace-write Claude child.
        let narrowed_claude = child_params_with_options(
            &full_parent,
            Harness::Claude,
            "opus",
            &SpawnOptions {
                effort: None,
                sandbox: Some("workspace-write"),
                approval_policy: Some("on-request"),
                cwd_override: None,
            },
        )
        .unwrap();
        assert_eq!(narrowed_claude["sandboxPolicy"]["type"], "workspaceWrite");
        assert_eq!(narrowed_claude["approvalPolicy"], "on-request");

        // Workspace-write parent CANNOT escalate to danger-full-access.
        let ws_parent = snapshot();
        assert!(
            child_params_with_options(
                &ws_parent,
                Harness::Codex,
                "gpt-fake",
                &SpawnOptions {
                    sandbox: Some("danger-full-access"),
                    ..SpawnOptions::default()
                },
            )
            .is_err()
        );

        // on-request parent CANNOT escalate to never.
        let mut req_parent = snapshot();
        req_parent["approvalPolicy"] = json!("on-request");
        assert!(
            child_params_with_options(
                &req_parent,
                Harness::Claude,
                "opus",
                &SpawnOptions {
                    approval_policy: Some("never"),
                    ..SpawnOptions::default()
                },
            )
            .is_err()
        );

        // permissions_within validates child <= parent and rejects escalation.
        let p_full = permissions(&full_parent).unwrap();
        let c_ro = expected_child_permissions(
            &full_parent,
            &SpawnOptions {
                sandbox: Some("read-only"),
                approval_policy: Some("on-request"),
                ..SpawnOptions::default()
            },
        )
        .unwrap();
        assert!(permissions_within(&c_ro, &p_full, None));
        assert!(!permissions_within(&p_full, &c_ro, None));
    }

    #[test]
    fn cloud_project_schema_keeps_previous_desktop_chats() {
        let mut old = dynamic_spec();
        let spawn = old["tools"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|tool| tool["name"] == "spawn_agent")
            .unwrap();
        let props = &mut spawn["inputSchema"]["properties"];
        assert!(
            props["repo"]["description"]
                .as_str()
                .unwrap()
                .contains("checkout")
        );
        props["repo"]["description"] =
            json!("For Codex cloud, verify the configured owner/repo target.");
        props["execution"]["description"] = json!(
            "Default local. Use cloud only for explicitly requested hosted work with a configured target. No local edits are uploaded."
        );
        assert!(previous_dynamic_specs().contains(&old));
    }

    #[test]
    fn list_capabilities_and_new_spawn_fields_validate() {
        assert!(validate("list_capabilities", &json!({})).is_ok());
        assert!(
            validate(
                "list_capabilities",
                &json!({"harness":"acp","query":"neon"})
            )
            .is_ok()
        );
        assert!(
            validate(
                "spawn_agent",
                &json!({
                    "harness": "codex",
                    "model": "gpt-fake",
                    "message": "review",
                    "sandbox": "read-only",
                    "approval_policy": "on-request",
                    "isolation": "worktree",
                    "idempotency_key": "review-1",
                    "notify_parent": true
                })
            )
            .is_ok()
        );
    }

    #[test]
    fn a_turn_keeps_its_result_after_the_next_one_begins() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::open(dir.path().join("agents")).unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let mut agent: Agent = serde_json::from_value(json!({"id":id,"parent":"external:s",
            "root":"external:s","harness":"codex","name":"scout","depth":1,"thread":{},
            "turn_id":null,"status":"running","report":null,"queued":[],
            "spawn_parent_turn":"external","spawn_item":{},"owner_pid":1,"archived":false}))
        .unwrap();
        let finish = |agent: &mut Agent, turn: &str| {
            agent.begin_turn(turn);
            agent.status = "completed".into();
            agent.report = Some(format!("report of {turn}"));
            agent.note_finished();
        };
        finish(&mut agent, "one");
        registry.save(&agent).unwrap();
        finish(&mut agent, "two");
        registry.save(&agent).unwrap();
        registry.agents.insert(id.clone(), agent.clone());
        let report = |registry: &Registry, turn: &str| {
            let state = registry.turn_state(&id, &turn_mark(turn));
            state.map(|state| state["report"].as_str().unwrap().to_owned())
        };
        assert_eq!(report(&registry, "one").unwrap(), "report of one");
        assert_eq!(report(&registry, "two").unwrap(), "report of two");
        assert_eq!(report(&registry, "three"), None);
        assert_eq!(registry.turn_state(&id, "../../escape"), None);

        // An old result goes when another is kept, and all go with the agent.
        let results = dir.path().join("agents").join(RESULTS);
        let old = results.join(format!("{id}.{}.json", turn_mark("one")));
        let expired = SystemTime::now() - RESULT_RETENTION - Duration::from_secs(60);
        fs::File::options()
            .write(true)
            .open(&old)
            .unwrap()
            .set_modified(expired)
            .unwrap();
        finish(&mut agent, "three");
        registry.save(&agent).unwrap();
        assert!(!old.exists());
        assert_eq!(report(&registry, "two").unwrap(), "report of two");
        registry.remove(&id).unwrap();
        assert_eq!(fs::read_dir(results).unwrap().count(), 0);
    }
}
