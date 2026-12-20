//! Desktop function/namespace tools exposed through Claude's SDK MCP server.
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::protocol::{RpcError, RpcResult, required_str};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Tool {
    pub name: String,
    pub namespace: Option<String>,
    pub mcp_name: String,
    pub description: String,
    pub input_schema: Value,
}

/// Raised so Claude Code does not truncate large bridged desktop/plugin outputs.
const CLAUDE_MAX_RESULT_SIZE_CHARS: usize = 500_000;

impl Tool {
    pub fn mcp_spec(&self) -> Value {
        json!({"name": self.mcp_name, "description": self.description,
            "inputSchema": self.input_schema})
    }

    /// MCP tool descriptor for Claude Code's in-process SDK MCP server.
    /// `always_load` keeps core desktop tools eagerly loaded even when Claude's
    /// deferred `ToolSearch` is enabled.
    pub fn claude_mcp_spec(&self, always_load: bool) -> Value {
        let mut spec = self.mcp_spec();
        spec["_meta"] = if always_load {
            json!({
                "anthropic/alwaysLoad": true,
                "anthropic/maxResultSizeChars": CLAUDE_MAX_RESULT_SIZE_CHARS,
            })
        } else {
            json!({
                "anthropic/maxResultSizeChars": CLAUDE_MAX_RESULT_SIZE_CHARS,
            })
        };
        spec
    }

    pub fn validate_arguments(&self, arguments: &Value) -> RpcResult<()> {
        let validator = jsonschema::validator_for(&self.input_schema)
            .map_err(|_| RpcError::invalid("Invalid dynamic tool input schema"))?;
        if !validator.is_valid(arguments) {
            return Err(RpcError::invalid(
                "Dynamic tool arguments do not match its input schema",
            ));
        }
        Ok(())
    }
}

pub fn parse(value: &Value) -> RpcResult<Vec<Tool>> {
    let specs = value
        .as_array()
        .ok_or_else(|| RpcError::invalid("dynamicTools must be an array"))?;
    let mut tools = Vec::new();
    for spec in specs {
        if spec["type"] == "namespace" {
            let namespace = required_str(spec, "name")?;
            for tool in spec["tools"]
                .as_array()
                .ok_or_else(|| RpcError::invalid("Namespace tools must be an array"))?
            {
                add(&mut tools, tool, Some(namespace))?;
            }
        } else {
            add(&mut tools, spec, None)?;
        }
    }
    Ok(tools)
}

fn add(tools: &mut Vec<Tool>, spec: &Value, namespace: Option<&str>) -> RpcResult<()> {
    let name = required_str(spec, "name")?;
    if tools
        .iter()
        .any(|t| t.name == name && t.namespace.as_deref() == namespace)
    {
        return Err(RpcError::invalid(
            "Duplicate dynamic tool name in namespace",
        ));
    }
    if spec["type"] != "function" || !spec["inputSchema"].is_object() {
        return Err(RpcError::invalid(
            "Dynamic tools require a function with an object input schema",
        ));
    }
    jsonschema::validator_for(&spec["inputSchema"])
        .map_err(|_| RpcError::invalid("Invalid dynamic tool input schema"))?;
    let preferred = namespace.map_or_else(|| name.to_owned(), |ns| format!("{ns}__{name}"));
    // MCP names have a smaller alphabet than desktop namespace identifiers.
    // Preserve readable names when possible and retain exact routing separately.
    let mcp_name = if preferred.len() <= 64
        && preferred
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        && !tools.iter().any(|t| t.mcp_name == preferred)
        && !preferred.starts_with("desktop_tool_")
        && !matches!(
            preferred.as_str(),
            crate::plugin_runtime::ACP_SEARCH_TOOL | crate::plugin_runtime::ACP_CALL_TOOL
        ) {
        preferred
    } else {
        format!("desktop_tool_{}", tools.len())
    };
    tools.push(Tool {
        name: name.into(),
        namespace: namespace.map(str::to_owned),
        mcp_name,
        description: spec["description"].as_str().unwrap_or("").to_owned(),
        input_schema: spec["inputSchema"].clone(),
    });
    Ok(())
}

/// Remap any legacy persisted desktop tool whose `mcp_name` collides with the
/// reserved ACP plugin proxy names so loaded threads cannot produce duplicate
/// MCP tool descriptors.
pub fn normalize_reserved_names(tools: &mut [Tool]) {
    let mut used: std::collections::HashSet<String> = tools
        .iter()
        .map(|tool| tool.mcp_name.clone())
        .filter(|name| {
            !matches!(
                name.as_str(),
                crate::plugin_runtime::ACP_SEARCH_TOOL | crate::plugin_runtime::ACP_CALL_TOOL
            )
        })
        .collect();
    let mut index = 0usize;
    for tool in tools.iter_mut() {
        if matches!(
            tool.mcp_name.as_str(),
            crate::plugin_runtime::ACP_SEARCH_TOOL | crate::plugin_runtime::ACP_CALL_TOOL
        ) {
            let candidate = loop {
                let candidate = format!("desktop_tool_{index}");
                index += 1;
                if used.insert(candidate.clone()) {
                    break candidate;
                }
            };
            tool.mcp_name = candidate;
        }
    }
}

pub(crate) struct ToolResult {
    pub success: bool,
    pub items: Value,
    pub mcp: Value,
}

pub(crate) fn tool_result(result: &Value) -> RpcResult<ToolResult> {
    let success = result["success"]
        .as_bool()
        .ok_or_else(|| RpcError::invalid("Dynamic tool response needs success"))?;
    let items = match (
        result.get("contentItems"),
        result.get("structuredContent"),
        result.get("errorMessage"),
    ) {
        (Some(items), None, None) => items
            .as_array()
            .ok_or_else(|| RpcError::invalid("Dynamic tool contentItems must be an array"))?,
        (None, Some(value), None) => {
            let mut reply = text_result(value.to_string(), success);
            // MCP structuredContent is an object. JSON text preserves scalars,
            // arrays and null too, and gives older MCP consumers the same data.
            if value.is_object() {
                reply.mcp["structuredContent"] = value.clone();
            }
            return Ok(reply);
        }
        (None, None, Some(message)) if !success => {
            let text = message
                .as_str()
                .ok_or_else(|| RpcError::invalid("Dynamic tool errorMessage must be a string"))?;
            return Ok(text_result(text.to_owned(), false));
        }
        (None, None, Some(_)) => {
            return Err(RpcError::invalid(
                "Dynamic tool error requires success: false",
            ));
        }
        _ => {
            return Err(RpcError::invalid(
                "Expected exactly one of contentItems, structuredContent or errorMessage",
            ));
        }
    };
    let mut content = Vec::new();
    for item in items {
        match item["type"].as_str() {
            Some("inputText") => content.push(
                json!({"type":"text", "text":required_str(item, "text").or_else(|e| {
                if item["text"] == "" { Ok("") } else { Err(e) }
            })?}),
            ),
            Some(kind @ ("inputImage" | "inputAudio")) => {
                let url = required_str(
                    item,
                    if kind == "inputImage" {
                        "imageUrl"
                    } else {
                        "audioUrl"
                    },
                )?;
                if let Some((mime, data)) = url
                    .strip_prefix("data:")
                    .and_then(|v| v.split_once(";base64,"))
                {
                    content.push(
                        json!({"type":if kind == "inputImage" {"image"} else {"audio"},
                        "mimeType":mime,"data":data}),
                    );
                } else {
                    content.push(json!({"type":"resource_link", "uri":url,
                        "name":if kind == "inputImage" {"Tool image"} else {"Tool audio"}}));
                }
            }
            _ => {
                return Err(RpcError::invalid(
                    "Unsupported dynamic tool response content",
                ));
            }
        }
    }
    Ok(ToolResult {
        success,
        items: result["contentItems"].clone(),
        mcp: json!({"content":content,"isError":!success}),
    })
}

pub(crate) fn text_result(text: String, success: bool) -> ToolResult {
    ToolResult {
        success,
        items: json!([{"type":"inputText","text":text}]),
        mcp: json!({"content":[{"type":"text","text":text}],"isError":!success}),
    }
}

pub fn failure(message: &str) -> Value {
    json!({"success":false,"contentItems":[{"type":"inputText","text":message}]})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claude_mcp_spec_adds_anthropic_meta_without_polluting_generic_spec() {
        let tool = Tool {
            name: "spawn_agent".into(),
            namespace: Some("comradex_agents".into()),
            mcp_name: "comradex_agents__spawn_agent".into(),
            description: "Spawn a child agent".into(),
            input_schema: json!({"type":"object"}),
        };
        assert!(tool.mcp_spec().get("_meta").is_none());
        let eager = tool.claude_mcp_spec(true);
        assert_eq!(eager["_meta"]["anthropic/alwaysLoad"], json!(true));
        assert_eq!(
            eager["_meta"]["anthropic/maxResultSizeChars"],
            json!(CLAUDE_MAX_RESULT_SIZE_CHARS)
        );
        let deferred = tool.claude_mcp_spec(false);
        assert!(deferred["_meta"].get("anthropic/alwaysLoad").is_none());
        assert_eq!(
            deferred["_meta"]["anthropic/maxResultSizeChars"],
            json!(CLAUDE_MAX_RESULT_SIZE_CHARS)
        );
    }

    #[test]
    fn desktop_tools_do_not_collide_with_reserved_acp_plugin_proxy_names() {
        let parsed = parse(&json!([
            {"type":"function","name":"codex_plugin_search","description":"x","inputSchema":{"type":"object"}},
            {"type":"function","name":"codex_plugin_call","description":"y","inputSchema":{"type":"object"}}
        ]))
        .unwrap();
        assert_eq!(parsed.len(), 2);
        assert_ne!(parsed[0].mcp_name, crate::plugin_runtime::ACP_SEARCH_TOOL);
        assert_ne!(parsed[1].mcp_name, crate::plugin_runtime::ACP_CALL_TOOL);
        assert!(parsed[0].mcp_name.starts_with("desktop_tool_"));
        assert!(parsed[1].mcp_name.starts_with("desktop_tool_"));
    }
}
