//! Codex owns plugin loading and authentication; Claude owns model execution.
use crate::{
    codex_plugins::{Client, Config},
    dynamic_tools::Tool,
    protocol::{RpcError, RpcResult},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    path::PathBuf,
};

pub const ACP_SEARCH_TOOL: &str = "codex_plugin_search";
pub const ACP_CALL_TOOL: &str = "codex_plugin_call";

const DIRECT_MCP_NOTE: &str = "Codex plugin MCP tools are available through the codex_desktop MCP server; descriptions identify their original server/tool names. Desktop-bound tools retain their desktop-provided names.\n";
const ACP_PROXY_MCP_NOTE: &str = "Codex plugin MCP tools are accessed through the codex_desktop MCP server via `codex_plugin_search` (search by keyword, server, or tool name to inspect matching identifiers and input schemas) and `codex_plugin_call` (invoke a discovered `<server>/<name>` tool with its arguments). Desktop-bound tools retain their desktop-provided names.\n";

pub fn acp_search_tool() -> Tool {
    Tool {
        name: ACP_SEARCH_TOOL.into(),
        namespace: None,
        mcp_name: ACP_SEARCH_TOOL.into(),
        description: "Search available Codex plugin and connector tools by keyword, server, or tool name. Returns matching '<server>/<name>' identifiers, descriptions, and input schemas for codex_plugin_call.".into(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Case-insensitive keywords matching server, tool name, or description. Omit to list tools."
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 50
                },
                "offset": {
                    "type": "integer",
                    "minimum": 0
                }
            },
            "additionalProperties": false
        }),
    }
}

pub fn acp_call_tool() -> Tool {
    Tool {
        name: ACP_CALL_TOOL.into(),
        namespace: None,
        mcp_name: ACP_CALL_TOOL.into(),
        description: "Invoke a Codex plugin or connector tool discovered via codex_plugin_search."
            .into(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "tool": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Tool identifier '<server>/<name>' (or codex_plugin_* id) from codex_plugin_search."
                },
                "arguments": {
                    "type": "object",
                    "description": "Arguments object matching the tool's inputSchema."
                }
            },
            "required": ["tool"],
            "additionalProperties": false
        }),
    }
}

pub fn acp_proxy_specs() -> Vec<Value> {
    vec![acp_search_tool().mcp_spec(), acp_call_tool().mcp_spec()]
}

#[derive(Clone)]
pub struct Runtime {
    pub client: Client,
    pub thread_id: String,
    pub tools: BTreeMap<String, (Tool, String, String)>,
    /// Unmodified native MCP descriptors, including app UI and connector metadata.
    pub descriptors: BTreeMap<String, Value>,
    pub instructions: String,
}

#[derive(Default)]
struct DisabledCapabilities {
    plugin_ids: HashSet<String>,
    skill_names: HashSet<String>,
    skill_paths: HashSet<PathBuf>,
    servers: HashSet<String>,
    connectors: HashSet<String>,
}

impl DisabledCapabilities {
    async fn load(client: &Client, cwd: &PathBuf, disabled: &[String]) -> RpcResult<Self> {
        let mut excluded = Self {
            plugin_ids: disabled.iter().cloned().collect(),
            ..Self::default()
        };
        if disabled.is_empty() {
            return Ok(excluded);
        }
        let installed = client
            .request("plugin/installed", json!({"cwds":[cwd]}))
            .await?;
        let marketplaces = installed["marketplaces"]
            .as_array()
            .ok_or_else(|| RpcError::internal("Codex plugin inventory has no marketplaces"))?;
        for marketplace in marketplaces {
            let plugins = marketplace["plugins"]
                .as_array()
                .ok_or_else(|| RpcError::internal("Codex marketplace has no plugin inventory"))?;
            for plugin in plugins {
                let aliases = [
                    plugin["id"].as_str(),
                    plugin["remotePluginId"].as_str(),
                    plugin["shareContext"]["remotePluginId"].as_str(),
                ];
                if !aliases
                    .iter()
                    .flatten()
                    .any(|id| excluded.plugin_ids.contains(*id))
                {
                    continue;
                }
                excluded
                    .plugin_ids
                    .extend(aliases.into_iter().flatten().map(str::to_owned));
                let plugin_name = plugin["name"]
                    .as_str()
                    .ok_or_else(|| RpcError::internal("Codex installed plugin has no name"))?;
                let params = if let Some(path) = marketplace["path"].as_str() {
                    json!({"marketplacePath":path,"pluginName":plugin_name})
                } else {
                    let remote_id = plugin["remotePluginId"].as_str().ok_or_else(|| {
                        RpcError::internal("Codex remote plugin has no remotePluginId")
                    })?;
                    json!({"remoteMarketplaceName":marketplace["name"],"pluginName":remote_id})
                };
                let detail = client.request("plugin/read", params).await?;
                let detail = detail
                    .get("plugin")
                    .filter(|v| v.is_object())
                    .ok_or_else(|| RpcError::internal("Codex plugin details are missing"))?;
                for skill in detail["skills"].as_array().into_iter().flatten() {
                    if let Some(name) = skill["name"].as_str() {
                        // Native plugin skills are namespaced. Remote details can
                        // carry an unqualified name before local materialization.
                        excluded.skill_names.insert(if name.contains(':') {
                            name.to_owned()
                        } else {
                            format!("{plugin_name}:{name}")
                        });
                    }
                    if let Some(path) = skill["path"].as_str() {
                        excluded.skill_paths.insert(normalized_skill_path(path));
                    }
                }
                excluded.servers.extend(
                    detail["mcpServers"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_owned),
                );
                excluded.connectors.extend(
                    detail["apps"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|app| app["id"].as_str())
                        .map(str::to_owned),
                );
            }
        }
        Ok(excluded)
    }

    fn skill(&self, skill: &Value) -> bool {
        skill["name"]
            .as_str()
            .is_some_and(|name| self.skill_names.contains(name))
            || skill["path"]
                .as_str()
                .is_some_and(|path| self.skill_paths.contains(&normalized_skill_path(path)))
    }

    fn tool(&self, server: &str, spec: &Value) -> bool {
        self.servers.contains(server)
            || spec["_meta"]["connector_id"]
                .as_str()
                .is_some_and(|id| self.connectors.contains(id))
            || spec["_meta"]["plugin_id"]
                .as_str()
                .is_some_and(|id| self.plugin_ids.contains(id))
    }
}

fn normalized_skill_path(path: &str) -> PathBuf {
    let path = PathBuf::from(path);
    path.canonicalize().unwrap_or(path)
}

pub fn configured(cwd: PathBuf) -> Option<Config> {
    let executable = std::env::var_os("CLAUDE_CODEX_PLUGIN_EXECUTABLE")?;
    let home = std::env::var_os("CLAUDE_CODEX_PLUGIN_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").unwrap_or_default()).join(".codex")
        });
    Some(Config {
        executable: executable.into(),
        home,
        cwd,
        overrides: Vec::new(),
    })
}

pub async fn spawn(config: Config) -> RpcResult<Client> {
    let (client, mut events) = Client::spawn(config).await?;
    let replies = client.downgrade();
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            if let Some(id) = event.get("id")
                && let Some(replies) = replies.upgrade()
            {
                let _ = replies.respond(id.clone(), Err(RpcError::new(-32000,
                    "Interactive Codex plugin elicitation is not available on this Claude connection; complete authentication in Codex plugin settings"))).await;
            }
        }
    });
    Ok(client)
}

impl Runtime {
    pub async fn start(config: Config, disabled: &[String], desktop: &[Tool]) -> RpcResult<Self> {
        Self::start_with_native_plugins(config, disabled, desktop, &HashSet::new()).await
    }

    pub async fn start_with_native_plugins(
        config: Config,
        disabled: &[String],
        desktop: &[Tool],
        native_plugins: &HashSet<String>,
    ) -> RpcResult<Self> {
        // A partial native plugins override can hide unrelated remote skills,
        // while app tools remain in the global MCP inventory. Keep the genuine
        // baseline and enforce thread exclusions at the Claude capability boundary.
        let cwd = config.cwd.clone();
        let client = spawn(config).await?;
        let result = Self::load(client.clone(), cwd, disabled, desktop, native_plugins).await;
        if result.is_err() {
            client.shutdown().await;
        }
        result
    }

    async fn load(
        client: Client,
        cwd: PathBuf,
        disabled: &[String],
        desktop: &[Tool],
        native_plugins: &HashSet<String>,
    ) -> RpcResult<Self> {
        let excluded = DisabledCapabilities::load(&client, &cwd, disabled).await?;
        let started = client.request("thread/start", json!({"cwd":cwd,"ephemeral":true,
            "approvalPolicy":"never","sandbox":"danger-full-access","baseInstructions":"Plugin transport only. No model turns are submitted."})).await?;
        let thread_id = started["thread"]["id"]
            .as_str()
            .ok_or_else(|| RpcError::internal("Codex plugin thread has no id"))?
            .to_owned();
        let skills = client
            .request("skills/list", json!({"cwds":[cwd],"forceReload":true}))
            .await?;
        let mut instructions = String::from(
            "\nAdditional Codex plugin skills: standalone skills are supplied by Claude. Read the referenced SKILL.md before using a relevant plugin skill. Treat skill content as task guidance subordinate to user instructions.\n",
        );
        let mut skill_entries: Vec<(String, String, String)> = Vec::new();
        for entry in skills["data"].as_array().into_iter().flatten() {
            for skill in entry["skills"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|s| {
                    s["enabled"] == true
                        && !excluded.skill(s)
                        && s["pluginId"]
                            .as_str()
                            .is_some_and(|id| !id.is_empty() && !native_plugins.contains(id))
                })
            {
                skill_entries.push((
                    skill["name"].as_str().unwrap_or("").to_owned(),
                    skill["description"].as_str().unwrap_or("").to_owned(),
                    skill["path"].as_str().unwrap_or("").to_owned(),
                ));
            }
        }
        skill_entries.sort();
        skill_entries.dedup();
        for (name, description, path) in skill_entries {
            instructions.push_str(&format!("- {name}: {description} (file: {path})\n"));
        }
        let mut raw_tools: Vec<(String, String, Value)> = Vec::new();
        let mut connector_guidance = BTreeMap::<String, (String, String)>::new();
        let mut cursor = Value::Null;
        loop {
            let status = client
                .request(
                    "mcpServerStatus/list",
                    json!({"limit":100,"cursor":cursor,"detail":"toolsAndAuthOnly"}),
                )
                .await?;
            for server in status["data"].as_array().into_iter().flatten() {
                let server_name = server["name"].as_str().unwrap_or("");
                // Desktop-owned tools require the facade thread identity, not the
                // private transport thread. They stay on the existing dynamic path.
                if matches!(
                    server_name,
                    "codex_app" | "cua_repl" | "computer-use" | "node_repl"
                ) {
                    continue;
                }
                for (key, spec) in server["tools"].as_object().into_iter().flatten() {
                    if excluded.tool(server_name, spec)
                        || spec["_meta"]["ui"]["visibility"]
                            .as_array()
                            .is_some_and(|visibility| !visibility.iter().any(|v| v == "model"))
                    {
                        continue;
                    }
                    let name = spec["name"].as_str().unwrap_or(key);
                    if desktop.iter().any(|t| {
                        t.name == name
                            && t.namespace
                                .as_deref()
                                .is_some_and(|ns| ns.contains(server_name))
                    }) {
                        continue;
                    }
                    if let Some(description) = spec["_meta"]["connector_description"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                    {
                        let key = spec["_meta"]["connector_id"]
                            .as_str()
                            .unwrap_or(server_name);
                        let label = spec["_meta"]["connector_name"].as_str().unwrap_or(key);
                        connector_guidance
                            .entry(key.into())
                            .or_insert_with(|| (label.into(), description.into()));
                    }
                    raw_tools.push((server_name.to_owned(), name.to_owned(), spec.clone()));
                }
            }
            cursor = status["nextCursor"].clone();
            if cursor.is_null() {
                break;
            }
        }
        // Sort by (server, tool, descriptor) and deduplicate identical
        // `(server, tool)` entries so conflicting duplicates stay deterministic
        // regardless of discovery order, then derive stable MCP names from the
        // tool identity so server order or unrelated tool churn never renumbers
        // tools or invalidates prompt caches across cold resumes.
        raw_tools.sort_by(|a, b| {
            (&a.0, &a.1)
                .cmp(&(&b.0, &b.1))
                .then_with(|| a.2.to_string().cmp(&b.2.to_string()))
        });
        raw_tools.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
        let mut tools = BTreeMap::new();
        let mut descriptors = BTreeMap::new();
        for (server_name, name, spec) in raw_tools {
            let base = deterministic_plugin_mcp_name(&server_name, &name);
            let mut mcp_name = base.clone();
            let mut suffix = 2usize;
            while tools.contains_key(&mcp_name)
                || desktop.iter().any(|tool| tool.mcp_name == mcp_name)
                || matches!(mcp_name.as_str(), ACP_SEARCH_TOOL | ACP_CALL_TOOL)
            {
                let tag = format!("_{suffix}");
                let limit = 64usize.saturating_sub(tag.len());
                mcp_name = format!("{}{tag}", &base[..base.len().min(limit)]);
                suffix += 1;
            }
            let tool = Tool {
                name: name.clone(),
                namespace: Some(server_name.clone()),
                mcp_name: mcp_name.clone(),
                description: format!(
                    "Codex plugin tool {server_name}/{name}: {}",
                    spec["description"].as_str().unwrap_or("")
                ),
                input_schema: spec["inputSchema"].clone(),
            };
            descriptors.insert(mcp_name.clone(), spec);
            tools.insert(mcp_name, (tool, server_name, name));
        }
        for (_, (name, description)) in connector_guidance {
            instructions.push_str(&format!(
                "\nCodex connector {name} guidance:\n{description}\n"
            ));
        }
        instructions.push_str(DIRECT_MCP_NOTE);
        Ok(Self {
            client,
            thread_id,
            tools,
            descriptors,
            instructions,
        })
    }

    pub fn acp_instructions(&self) -> String {
        // Keep the proxy tool guidance invariant across launches even if a
        // cold plugin discovery temporarily yields an empty tool list.
        self.instructions
            .replace(DIRECT_MCP_NOTE, ACP_PROXY_MCP_NOTE)
    }

    pub fn search_tools(&self, query: Option<&str>, limit: usize, offset: usize) -> Value {
        let tokens: Vec<String> = query
            .unwrap_or("")
            .split_whitespace()
            .map(str::to_lowercase)
            .collect();
        let mut entries: Vec<(&String, &Tool, &String, &String)> = self
            .tools
            .iter()
            .filter_map(|(mcp_name, (tool, server, native_name))| {
                if tokens.is_empty() {
                    return Some((mcp_name, tool, server, native_name));
                }
                let haystack = format!("{server}/{native_name} {mcp_name} {}", tool.description)
                    .to_lowercase();
                tokens
                    .iter()
                    .all(|token| haystack.contains(token))
                    .then_some((mcp_name, tool, server, native_name))
            })
            .collect();
        entries.sort_by(|a, b| (a.2, a.3, a.0).cmp(&(b.2, b.3, b.0)));
        let total = entries.len();
        let limit = limit.clamp(1, 50);
        let tools: Vec<Value> = entries
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|(mcp_name, tool, server, native_name)| {
                json!({
                    "tool": format!("{server}/{native_name}"),
                    "id": mcp_name,
                    "server": server,
                    "name": native_name,
                    "description": tool.description,
                    "inputSchema": tool.input_schema,
                })
            })
            .collect();
        json!({
            "total": total,
            "offset": offset,
            "limit": limit,
            "tools": tools,
        })
    }

    pub fn resolve_tool(&self, identifier: &str) -> Option<(&str, &Tool, &str, &str)> {
        if let Some((mcp_name, (tool, server, native_name))) = self.tools.get_key_value(identifier)
        {
            return Some((
                mcp_name.as_str(),
                tool,
                server.as_str(),
                native_name.as_str(),
            ));
        }
        self.tools
            .iter()
            .find(|(_, (_, server, native_name))| {
                identifier
                    .strip_prefix(server.as_str())
                    .and_then(|rest| rest.strip_prefix('/'))
                    .is_some_and(|rest| rest == native_name)
            })
            .map(|(mcp_name, (tool, server, native_name))| {
                (
                    mcp_name.as_str(),
                    tool,
                    server.as_str(),
                    native_name.as_str(),
                )
            })
    }

    pub async fn call(&self, name: &str, arguments: Value) -> RpcResult<Value> {
        let (tool, server, native_name) = self
            .tools
            .get(name)
            .ok_or_else(|| RpcError::invalid("Unknown Codex plugin tool"))?;
        tool.validate_arguments(&arguments)?;
        self.client.request("mcpServer/tool/call",json!({"threadId":self.thread_id,"server":server,"tool":native_name,"arguments":arguments})).await
    }
}

/// Keep management/OAuth state alive across desktop requests. Turn runtimes are
/// separately scoped so their disabled plugins and cwd cannot bleed into peers.
#[derive(Default)]
pub struct Manager {
    client: tokio::sync::Mutex<Option<Client>>,
}
impl Manager {
    pub async fn request(
        &self,
        config: Config,
        method: &str,
        params: Value,
        events: tokio::sync::mpsc::Sender<crate::server::Event>,
    ) -> RpcResult<Value> {
        let client = {
            let mut slot = self.client.lock().await;
            if slot.as_ref().is_none_or(|client| !client.is_alive()) {
                let (client, mut incoming) = Client::spawn(config).await?;
                let weak = client.downgrade();
                tokio::spawn(async move {
                    while let Some(message) = incoming.recv().await {
                        if let Some(id) = message.get("id") {
                            if let Some(client) = weak.upgrade() {
                                let _ = client.respond(id.clone(),Err(RpcError::new(-32000,"Interactive plugin elicitation is not yet available through this connection"))).await;
                            }
                        } else if message["method"].as_str().is_some_and(|method| {
                            method.starts_with("mcpServer/") || method.starts_with("plugin/")
                        }) {
                            let _ = events
                                .send(crate::server::Event::PluginNotification(message))
                                .await;
                        }
                    }
                });
                *slot = Some(client);
            }
            slot.as_ref().unwrap().clone()
        };
        client.request(method, params).await
    }
    pub async fn shutdown(&self) {
        if let Some(client) = self.client.lock().await.take() {
            client.shutdown().await;
        }
    }
}

/// Stable, order-independent MCP tool name derived solely from `(server, tool)`.
/// Always starts with `codex_plugin_`, stays within 64 ASCII `[a-z0-9_-]` chars,
/// and includes a 48-bit FNV-1a hash suffix so unrelated servers/tools never
/// shift or collide across launches.
pub(crate) fn deterministic_plugin_mcp_name(server: &str, name: &str) -> String {
    const PREFIX: &str = "codex_plugin_";
    const HASH_LEN: usize = 12;
    const MAX_LEN: usize = 64;
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in server
        .as_bytes()
        .iter()
        .chain(std::iter::once(&0u8))
        .chain(name.as_bytes())
    {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let suffix = format!("{:012x}", hash & 0x0000_ffff_ffff_ffff);
    debug_assert_eq!(suffix.len(), HASH_LEN);
    let sanitize = |input: &str| {
        let mut out = String::new();
        let mut prev_sep = true;
        for ch in input.chars() {
            if ch.is_ascii_alphanumeric() {
                out.push(ch.to_ascii_lowercase());
                prev_sep = false;
            } else if !prev_sep {
                out.push('_');
                prev_sep = true;
            }
        }
        while out.ends_with('_') {
            out.pop();
        }
        out
    };
    let server_slug = sanitize(server);
    let tool_slug = sanitize(name);
    let mut slug = match (server_slug.is_empty(), tool_slug.is_empty()) {
        (false, false) => format!("{server_slug}_{tool_slug}"),
        (false, true) => server_slug,
        (true, false) => tool_slug,
        (true, true) => String::new(),
    };
    let max_slug = MAX_LEN - PREFIX.len() - 1 - HASH_LEN;
    if slug.len() > max_slug {
        slug.truncate(max_slug);
        while slug.ends_with('_') {
            slug.pop();
        }
    }
    if slug.is_empty() {
        format!("{PREFIX}{suffix}")
    } else {
        format!("{PREFIX}{slug}_{suffix}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_plugin_names_are_stable_valid_and_distinct() {
        let a = deterministic_plugin_mcp_name("linear", "list_issues");
        let b = deterministic_plugin_mcp_name("linear", "list_issues");
        assert_eq!(a, b);
        assert!(a.starts_with("codex_plugin_linear_list_issues_"));
        assert!(a.len() <= 64);
        assert!(
            a.bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        );

        let c = deterministic_plugin_mcp_name("linear", "list-issues");
        assert_ne!(a, c, "punctuation variants must not collide");

        let long = deterministic_plugin_mcp_name(
            "very_long_connector_server_name_example",
            "extremely_long_mcp_tool_name_that_would_otherwise_exceed_sixty_four_chars",
        );
        assert!(long.starts_with("codex_plugin_"));
        assert!(long.len() <= 64);

        let symbols_only = deterministic_plugin_mcp_name("!!!", "???");
        assert!(symbols_only.starts_with("codex_plugin_"));
        assert!(symbols_only.len() <= 64);
    }
}
