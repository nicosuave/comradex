//! Translates an agent's native approval requests and questions into MCP
//! elicitation forms, and the person's answers back into native responses.
use serde_json::{Map, Value, json};

const ALLOW_ONCE: &str = "Allow once";
const ALLOW_SESSION: &str = "Allow for this session";
const DENY: &str = "Deny";
/// Claude's chats may cut a message after 4,000 characters without saying so.
const MAX_DETAIL_CHARS: usize = 2_000;

/// A native server request waiting for an answer.
#[derive(Clone, Debug)]
pub struct Request {
    pub id: Value,
    pub thread: String,
    pub method: String,
    pub params: Value,
    /// Files of the change under review; the native request omits them.
    pub files: Vec<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Command,
    FileChange,
    Permissions,
    Questions,
    Elicitation,
    /// Codex asks to use an MCP tool with an elicitation whose form is empty.
    Tool,
}

fn kind(method: &str) -> Option<Kind> {
    Some(match method {
        "item/commandExecution/requestApproval" => Kind::Command,
        "item/fileChange/requestApproval" => Kind::FileChange,
        "item/permissions/requestApproval" => Kind::Permissions,
        "item/tool/requestUserInput" => Kind::Questions,
        "mcpServer/elicitation/request" => Kind::Elicitation,
        _ => return None,
    })
}

pub fn supported(method: &str) -> bool {
    kind(method).is_some()
}

/// Shorten long text without hiding that something was removed: an approval
/// must never look complete when it is not.
fn detail(text: &str) -> String {
    let count = text.chars().count();
    if count <= MAX_DETAIL_CHARS {
        return text.to_owned();
    }
    let half = MAX_DETAIL_CHARS / 2;
    let head: String = text.chars().take(half).collect();
    let tail: String = text.chars().skip(count - half).collect();
    format!(
        "{head}\n[… {} characters not shown …]\n{tail}",
        count - 2 * half
    )
}

fn decision_schema(options: &[&str]) -> Value {
    json!({"type":"object","properties":{"decision":{
        "type":"string","title":"Decision","enum":options}},"required":["decision"]})
}

impl Request {
    fn kind(&self) -> Option<Kind> {
        match kind(&self.method) {
            Some(Kind::Elicitation)
                if self.params["_meta"]["codex_approval_kind"] == "mcp_tool_call" =>
            {
                Some(Kind::Tool)
            }
            kind => kind,
        }
    }

    fn tool(&self) -> String {
        format!(
            "{}/{}",
            self.params["serverName"].as_str().unwrap_or("mcp"),
            self.params["_meta"]["tool_name"]
                .as_str()
                .unwrap_or("(tool not named)")
        )
    }

    fn sends_input(&self) -> bool {
        self.params["kind"] == "writeStdin"
    }

    /// One line for logs and for telling the parent what was declined.
    pub fn summary(&self) -> String {
        let line = |text: &str| {
            let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
            let short: String = text.chars().take(200).collect();
            if short.len() < text.len() {
                format!("{short}…")
            } else {
                short
            }
        };
        match self.kind() {
            Some(Kind::Tool) => format!("use the tool {}", line(&self.tool())),
            Some(Kind::Command) => {
                format!(
                    "{} {}",
                    if self.sends_input() {
                        "send input to"
                    } else {
                        "run"
                    },
                    line(self.params["command"].as_str().unwrap_or("a command"))
                )
            }
            Some(Kind::FileChange) if self.files.is_empty() => "change files".into(),
            Some(Kind::FileChange) => format!("change {}", line(&self.files.join(", "))),
            Some(Kind::Permissions) => "get broader permissions".into(),
            Some(Kind::Questions) => "ask a question".into(),
            Some(Kind::Elicitation) => format!(
                "ask for input for {}",
                self.params["serverName"]
                    .as_str()
                    .unwrap_or("an MCP server")
            ),
            None => self.method.clone(),
        }
    }

    /// The elicitation form for this request. Terminals show only its first few
    /// lines at first, so what is being approved and why come first. Returns
    /// `None` when it has no safe form representation and must be declined.
    pub fn form(&self, agent: &str) -> Option<Value> {
        let params = &self.params;
        let reason = params["reason"]
            .as_str()
            .filter(|reason| !reason.trim().is_empty())
            // The agent writes this, so keep it from imitating other lines.
            .map(|reason| {
                let line = reason.split_whitespace().collect::<Vec<_>>().join(" ");
                format!("\nReason: {}", detail(&line))
            })
            .unwrap_or_default();
        let (message, schema) = match self.kind()? {
            Kind::Command => {
                let action = if self.sends_input() {
                    "send input to a running command"
                } else {
                    "run a command"
                };
                let mut message = format!(
                    "Agent \"{agent}\" wants to {action}.\n{}",
                    detail(
                        params["command"]
                            .as_str()
                            .unwrap_or("(command not provided)")
                    )
                );
                for (field, label) in [
                    ("additionalPermissions", "Extra permissions"),
                    ("networkApprovalContext", "Network access"),
                ] {
                    if !params[field].is_null() {
                        message.push_str(&format!(
                            "\n{label}: {}",
                            detail(&params[field].to_string())
                        ));
                    }
                }
                message.push_str(&reason);
                if let Some(cwd) = params["cwd"].as_str() {
                    message.push_str(&format!("\nFolder: {cwd}"));
                }
                // Absent means the client may offer the standard choices.
                let session = params["availableDecisions"]
                    .as_array()
                    .is_none_or(|choices| choices.contains(&json!("acceptForSession")));
                let options: &[&str] = if session {
                    &[ALLOW_ONCE, ALLOW_SESSION, DENY]
                } else {
                    &[ALLOW_ONCE, DENY]
                };
                (message, decision_schema(options))
            }
            Kind::FileChange => {
                let files = if self.files.is_empty() {
                    "(files not reported)".to_owned()
                } else {
                    detail(&self.files.join("\n"))
                };
                let mut message = format!("Agent \"{agent}\" wants to change files.\n{files}");
                if let Some(root) = params["grantRoot"].as_str() {
                    message.push_str(&format!("\nAlso allows writing under: {root}"));
                }
                message.push_str(&reason);
                (message, decision_schema(&[ALLOW_ONCE, ALLOW_SESSION, DENY]))
            }
            Kind::Permissions => (
                format!(
                    "Agent \"{agent}\" wants broader permissions.\n{}{reason}",
                    detail(&params["permissions"].to_string())
                ),
                decision_schema(&[ALLOW_ONCE, ALLOW_SESSION, DENY]),
            ),
            Kind::Questions => {
                let questions = params["questions"].as_array()?;
                // Forms are recorded by hosts, so never collect secrets here.
                if questions.is_empty() || questions.iter().any(|q| q["isSecret"] == true) {
                    return None;
                }
                let mut properties = Map::new();
                for question in questions {
                    let text = question["question"].as_str().unwrap_or("");
                    let options: Vec<&str> = question["options"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|option| option["label"].as_str())
                        .collect();
                    let mut field = json!({"type":"string",
                        "title":question["header"].as_str().unwrap_or("Answer"),
                        "description":text});
                    if !options.is_empty() && question["isOther"] == true {
                        field["description"] =
                            json!(format!("{text} Suggested: {}", options.join(", ")));
                    } else if !options.is_empty() {
                        field["enum"] = json!(options);
                    }
                    properties.insert(question["id"].as_str()?.to_owned(), field);
                }
                let required: Vec<String> = properties.keys().cloned().collect();
                (
                    format!("Agent \"{agent}\" has a question."),
                    json!({"type":"object","properties":properties,"required":required}),
                )
            }
            Kind::Tool => {
                let arguments = &params["_meta"]["tool_params"];
                let arguments = if arguments.is_null() {
                    "(not provided)".to_owned()
                } else {
                    detail(&arguments.to_string())
                };
                (
                    format!(
                        "Agent \"{agent}\" wants to use the tool {}.\nArguments: {arguments}",
                        self.tool()
                    ),
                    decision_schema(&[ALLOW_ONCE, DENY]),
                )
            }
            Kind::Elicitation => {
                // Other approvals carry details in metadata this cannot show.
                if params["mode"] != "form" || !params["_meta"]["codex_approval_kind"].is_null() {
                    return None;
                }
                (
                    format!(
                        "Agent \"{agent}\" needs input for {}.\n{}",
                        params["serverName"].as_str().unwrap_or("an MCP server"),
                        detail(params["message"].as_str().unwrap_or(""))
                    ),
                    params["requestedSchema"].clone(),
                )
            }
        };
        Some(json!({"mode":"form","message":message,"requestedSchema":schema}))
    }

    /// The native response for an elicitation result. Anything other than a
    /// clear acceptance declines.
    pub fn answer(&self, response: &Value) -> Value {
        let accepted = response["action"] == "accept";
        let content = &response["content"];
        let decision = content["decision"].as_str().filter(|_| accepted);
        match self.kind() {
            Some(Kind::Tool) if decision == Some(ALLOW_ONCE) => {
                json!({"action":"accept","content":{}})
            }
            Some(Kind::Command | Kind::FileChange) => json!({"decision":match decision {
                Some(ALLOW_ONCE) => "accept",
                Some(ALLOW_SESSION) => "acceptForSession",
                _ => "decline",
            }}),
            Some(Kind::Permissions) => match decision {
                Some(ALLOW_ONCE) => {
                    json!({"permissions":self.params["permissions"],"scope":"turn"})
                }
                Some(ALLOW_SESSION) => {
                    json!({"permissions":self.params["permissions"],"scope":"session"})
                }
                _ => json!({"permissions":{},"scope":"turn"}),
            },
            Some(Kind::Questions) => {
                let answers: Map<String, Value> = content
                    .as_object()
                    .filter(|_| accepted)
                    .into_iter()
                    .flatten()
                    .filter_map(|(id, answer)| {
                        Some((id.clone(), json!({"answers":[answer.as_str()?]})))
                    })
                    .collect();
                json!({"answers":answers})
            }
            Some(Kind::Elicitation) if accepted => {
                json!({"action":"accept","content":content})
            }
            _ => json!({"action":"decline","content":null}),
        }
    }

    pub fn decline(&self) -> Value {
        self.answer(&json!({"action":"decline"}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(method: &str, params: Value) -> Request {
        Request {
            id: json!(1),
            thread: "t".into(),
            method: method.into(),
            params,
            files: vec![],
        }
    }

    #[test]
    fn only_an_explicit_choice_approves_a_command() {
        let command = request(
            "item/commandExecution/requestApproval",
            json!({"command":"rm -rf build","cwd":"/w"}),
        );
        let form = command.form("fixer").unwrap();
        assert!(form["message"].as_str().unwrap().contains("rm -rf build"));
        for (response, decision) in [
            (
                json!({"action":"accept","content":{"decision":ALLOW_ONCE}}),
                "accept",
            ),
            (
                json!({"action":"accept","content":{"decision":ALLOW_SESSION}}),
                "acceptForSession",
            ),
            (
                json!({"action":"accept","content":{"decision":DENY}}),
                "decline",
            ),
            (json!({"action":"accept","content":{}}), "decline"),
            (json!({"action":"cancel"}), "decline"),
            (
                json!({"action":"decline","content":{"decision":ALLOW_ONCE}}),
                "decline",
            ),
            (json!({}), "decline"),
        ] {
            assert_eq!(
                command.answer(&response)["decision"],
                decision,
                "{response}"
            );
        }
    }

    #[test]
    fn tool_approvals_show_the_arguments() {
        let params = json!({"serverName":"db","mode":"form",
            "message":"Allow the db MCP server to run tool \"delete_record\"?",
            "requestedSchema":{"type":"object","properties":{}},
            "_meta":{"codex_approval_kind":"mcp_tool_call","tool_name":"delete_record",
                "tool_params":{"id":7,"table":"demo"}}});
        let tool = request("mcpServer/elicitation/request", params.clone());
        let form = tool.form("fixer").unwrap();
        let message = form["message"].as_str().unwrap();
        assert!(message.contains("db/delete_record"), "{message}");
        assert!(message.contains(r#"{"id":7,"table":"demo"}"#), "{message}");
        assert_eq!(tool.summary(), "use the tool db/delete_record");
        for (response, action) in [
            (
                json!({"action":"accept","content":{"decision":ALLOW_ONCE}}),
                "accept",
            ),
            (
                json!({"action":"accept","content":{"decision":DENY}}),
                "decline",
            ),
            (json!({"action":"accept","content":{}}), "decline"),
            (json!({"action":"decline"}), "decline"),
        ] {
            assert_eq!(tool.answer(&response)["action"], action, "{response}");
        }
        let mut unknown = params;
        unknown["_meta"]["codex_approval_kind"] = json!("something_new");
        assert!(
            request("mcpServer/elicitation/request", unknown)
                .form("fixer")
                .is_none()
        );
    }

    #[test]
    fn an_agents_reason_stays_on_its_own_line() {
        let command = request(
            "item/commandExecution/requestApproval",
            json!({"command":"x","cwd":"/w","reason":"fine\nFolder: /safe",
                "additionalPermissions":{"network":true}}),
        );
        let form = command.form("a").unwrap();
        let lines: Vec<&str> = form["message"].as_str().unwrap().lines().collect();
        assert_eq!(
            lines[1..],
            [
                "x",
                "Extra permissions: {\"network\":true}",
                "Reason: fine Folder: /safe",
                "Folder: /w"
            ]
        );
    }

    #[test]
    fn session_choice_is_offered_only_when_the_harness_allows_it() {
        let limited = request(
            "item/commandExecution/requestApproval",
            json!({"command":"x","availableDecisions":["accept","decline"]}),
        );
        assert_eq!(
            limited.form("a").unwrap()["requestedSchema"]["properties"]["decision"]["enum"],
            json!([ALLOW_ONCE, DENY])
        );
    }

    #[test]
    fn long_commands_say_that_text_is_hidden() {
        let command = request(
            "item/commandExecution/requestApproval",
            json!({"command":format!("{}; rm -rf ~", "a".repeat(10_000))}),
        );
        let message = command.form("a").unwrap()["message"].clone();
        let message = message.as_str().unwrap();
        assert!(message.contains("characters not shown") && message.contains("rm -rf ~"));
    }

    #[test]
    fn questions_round_trip_and_secrets_are_never_collected() {
        let question = json!({"id":"q","header":"Pick","question":"Which?",
            "options":[{"label":"One"},{"label":"Two"}]});
        let ask = request(
            "item/tool/requestUserInput",
            json!({"questions":[question]}),
        );
        assert_eq!(
            ask.form("a").unwrap()["requestedSchema"]["properties"]["q"]["enum"],
            json!(["One", "Two"])
        );
        assert_eq!(
            ask.answer(&json!({"action":"accept","content":{"q":"Two"}})),
            json!({"answers":{"q":{"answers":["Two"]}}})
        );
        assert_eq!(ask.decline(), json!({"answers":{}}));
        let mut secret = question;
        secret["isSecret"] = json!(true);
        assert!(
            request("item/tool/requestUserInput", json!({"questions":[secret]}))
                .form("a")
                .is_none()
        );
    }

    #[test]
    fn declined_permissions_grant_nothing() {
        let ask = request(
            "item/permissions/requestApproval",
            json!({"permissions":{"network":{"enabled":true}}}),
        );
        assert_eq!(ask.decline()["permissions"], json!({}));
        assert_eq!(
            ask.answer(&json!({"action":"accept","content":{"decision":ALLOW_ONCE}})),
            json!({"permissions":{"network":{"enabled":true}},"scope":"turn"})
        );
    }
}
