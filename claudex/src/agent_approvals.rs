//! Translates an agent's native approval requests and questions into MCP
//! elicitation forms, and the person's answers back into native responses.
use serde_json::{Map, Value, json};

const ALLOW_ONCE: &str = "Allow once";
const ALLOW_SESSION: &str = "Allow for this session";
const DENY: &str = "Deny";
/// Sent when the automatic reviewer has decided on an agent's action.
pub const REVIEWED: &str = "item/autoApprovalReview/completed";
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
    /// The automatic reviewer turned an action down. The agent already has that
    /// answer; the person may overrule it.
    Denied,
}

fn kind(method: &str) -> Option<Kind> {
    Some(match method {
        "item/commandExecution/requestApproval" => Kind::Command,
        "item/fileChange/requestApproval" => Kind::FileChange,
        "item/permissions/requestApproval" => Kind::Permissions,
        "item/tool/requestUserInput" => Kind::Questions,
        "mcpServer/elicitation/request" => Kind::Elicitation,
        REVIEWED => Kind::Denied,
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

/// Text on one line, so that it cannot imitate other lines of a form.
fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn snake_case(name: &str) -> String {
    let mut snake = String::new();
    for c in name.chars() {
        if c.is_ascii_uppercase() {
            snake.push('_');
        }
        snake.push(c.to_ascii_lowercase());
    }
    snake
}

fn snake_case_keys(value: &Value) -> Value {
    match value {
        Value::Object(fields) => fields
            .iter()
            .map(|(name, value)| (snake_case(name), snake_case_keys(value)))
            .collect::<Map<_, _>>()
            .into(),
        Value::Array(items) => items.iter().map(snake_case_keys).collect(),
        value => value.clone(),
    }
}

impl Request {
    /// The question for a person when the automatic reviewer turned an action
    /// down. Reviews that ended otherwise need none.
    pub fn denied(params: &Value) -> Option<Self> {
        if params["review"]["status"] != "denied" {
            return None;
        }
        Some(Self {
            id: json!(format!("denied-review:{}", params["reviewId"].as_str()?)),
            thread: params["threadId"].as_str()?.into(),
            method: REVIEWED.into(),
            params: params.clone(),
            files: vec![],
        })
    }

    pub fn is_denied(&self) -> bool {
        self.kind() == Some(Kind::Denied)
    }

    /// What the reviewer turned down: a verb phrase and its object.
    pub fn denied_action(&self) -> (&'static str, String) {
        let action = &self.params["action"];
        let text = |field: &str| {
            action[field]
                .as_str()
                .unwrap_or("(not reported)")
                .to_owned()
        };
        let list = |field: &str| {
            let items = action[field].as_array().into_iter().flatten();
            items.filter_map(Value::as_str).collect::<Vec<_>>()
        };
        match action["type"].as_str().unwrap_or("") {
            "command" => ("run", text("command")),
            // The arguments start with the program's name.
            "execve" => (
                "run",
                format!("{} {}", text("program"), json!(list("argv"))),
            ),
            "writeStdin" => ("send input to a running command:", text("stdin")),
            "applyPatch" => ("change", list("files").join("\n")),
            "networkAccess" => ("connect to", text("target")),
            "mcpToolCall" => (
                "use the tool",
                format!("{}/{}", text("server"), text("toolName")),
            ),
            "requestPermissions" => ("get the permissions", action["permissions"].to_string()),
            _ => ("do", action.to_string()),
        }
    }

    /// The reviewer's decision in the form that Codex takes back to overrule it.
    pub fn denied_event(&self) -> Value {
        let params = &self.params;
        let mut action = snake_case_keys(&params["action"]);
        for field in ["type", "source", "protocol"] {
            if let Some(name) = action[field].as_str() {
                action[field] = json!(snake_case(name));
            }
        }
        json!({"id":params["reviewId"],"target_item_id":params["targetItemId"],
            "turn_id":params["turnId"],"started_at_ms":params["startedAtMs"],
            "completed_at_ms":params["completedAtMs"],"status":"denied",
            "risk_level":params["review"]["riskLevel"],
            "user_authorization":params["review"]["userAuthorization"],
            "rationale":params["review"]["rationale"],
            "decision_source":params["decisionSource"],"action":action})
    }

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
            let text = one_line(text);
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
            Some(Kind::Denied) => {
                let (verb, object) = self.denied_action();
                format!("{verb} {}", line(&object))
            }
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
            .map(|reason| format!("\nReason: {}", detail(&one_line(reason))))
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
            Kind::Denied => {
                let (verb, object) = self.denied_action();
                let mut message = format!(
                    "Automatic review stopped agent \"{agent}\". It wants to {verb}\n{}",
                    detail(&object)
                );
                if params["action"]["type"] == "mcpToolCall" {
                    message.push_str("\nArguments: (not reported)");
                }
                if let Some(why) = params["review"]["rationale"].as_str() {
                    message.push_str(&format!("\nReviewer: {}", detail(&one_line(why))));
                }
                if let Some(cwd) = params["action"]["cwd"].as_str() {
                    message.push_str(&format!("\nFolder: {cwd}"));
                }
                (message, decision_schema(&[ALLOW_ONCE, DENY]))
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
            Some(Kind::Denied) => json!({"approved":decision == Some(ALLOW_ONCE)}),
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
    fn a_denied_action_can_be_overruled_exactly_as_it_was() {
        let params = json!({"threadId":"t","turnId":"u","reviewId":"r","targetItemId":null,
            "startedAtMs":1,"completedAtMs":2,"decisionSource":"agent",
            "review":{"status":"denied","riskLevel":"high","userAuthorization":"low",
                "rationale":"Deletes\nFolder: /safe"},
            "action":{"type":"command","source":"unifiedExec","command":"rm -rf ../x","cwd":"/w"}});
        let denied = Request::denied(&params).unwrap();
        let form = denied.form("fixer").unwrap();
        let lines: Vec<&str> = form["message"].as_str().unwrap().lines().collect();
        assert_eq!(
            lines[1..],
            [
                "rm -rf ../x",
                "Reviewer: Deletes Folder: /safe",
                "Folder: /w"
            ]
        );
        assert_eq!(
            denied.denied_event(),
            json!({"id":"r","target_item_id":null,"turn_id":"u","started_at_ms":1,
                "completed_at_ms":2,"status":"denied","risk_level":"high",
                "user_authorization":"low","rationale":"Deletes\nFolder: /safe",
                "decision_source":"agent","action":{"type":"command","source":"unified_exec",
                    "command":"rm -rf ../x","cwd":"/w"}})
        );
        let answer =
            |choice: &str| denied.answer(&json!({"action":"accept","content":{"decision":choice}}));
        assert_eq!(answer(ALLOW_ONCE)["approved"], true);
        assert_eq!(answer(DENY)["approved"], false);
        assert_eq!(denied.decline()["approved"], false);

        let mut permissions = params.clone();
        permissions["action"] = json!({"type":"requestPermissions",
            "permissions":{"fileSystem":{"globScanMaxDepth":2}}});
        assert_eq!(
            Request::denied(&permissions).unwrap().denied_event()["action"],
            json!({"type":"request_permissions",
                "permissions":{"file_system":{"glob_scan_max_depth":2}}})
        );
        let mut approved = params;
        approved["review"]["status"] = json!("approved");
        assert!(Request::denied(&approved).is_none());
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
