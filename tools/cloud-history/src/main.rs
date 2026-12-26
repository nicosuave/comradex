//! Adapter for the upstream Codex native Cloud history service.
use anyhow::{Context, Result, bail, ensure};
use codex_cloud_client::*;
use codex_http_client::{HttpClientFactory, OutboundProxyPolicy};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

// Same origin as the pinned Codex CLI. Never take an origin from a thread or client.
const ORIGIN: &str = "https://codex-cloud-backend.chatgpt.com";

fn status(s: ItemStatus) -> &'static str {
    match s {
        ItemStatus::Completed => "completed",
        ItemStatus::Declined => "declined",
        ItemStatus::InProgress => "inProgress",
        _ => "failed",
    }
}

fn item(summary: ItemSummary) -> Value {
    match summary {
        ItemSummary::UserMessage { id, content, .. } => {
            let content: Vec<_> = content
                .into_iter()
                .map(|p| match p {
                    UserMessageInput::Text { text, .. } => {
                        json!({"type":"text","text":text,"text_elements":[]})
                    }
                    UserMessageInput::Mention { name, path } => {
                        json!({"type":"mention","name":name,"path":path})
                    }
                    UserMessageInput::Image {
                        image: ImageReference::Url(url),
                        ..
                    } if url.starts_with("data:image/") => json!({"type":"image","url":url}),
                    UserMessageInput::Image { .. } => {
                        json!({"type":"text","text":"[Cloud image]","text_elements":[]})
                    }
                })
                .collect();
            json!({"type":"userMessage","id":id,"content":content})
        }
        ItemSummary::AgentMessage {
            id, text, phase, ..
        } => {
            let phase = phase.map(|p| match p {
                AgentMessagePhase::Commentary => "commentary",
                AgentMessagePhase::FinalAnswer => "final_answer",
                AgentMessagePhase::PartialAnswer => "partial_answer",
            });
            json!({"type":"agentMessage","id":id,"phase":phase,"text":text,"memoryCitation":null})
        }
        ItemSummary::Reasoning { id, summary, .. } => {
            json!({"type":"reasoning","id":id,"summary":summary,"content":[]})
        }
        ItemSummary::CommandExecution(c) => json!({"type":"commandExecution","id":c.id,
            "command":c.command,"cwd":c.cwd,"status":status(c.status),"aggregatedOutput":c.aggregated_output,
            "exitCode":c.exit_code,"durationMs":c.duration_ms,"commandActions":[],"source":"agent",
            "pluginId":null,"scriptPath":null,"processId":null}),
        ItemSummary::FileChange {
            id,
            changes,
            status: s,
        } => {
            let changes: Vec<_> = changes
                .into_iter()
                .map(|c| {
                    let kind = match c.kind {
                        PatchKind::Add => json!({"type":"add"}),
                        PatchKind::Delete => json!({"type":"delete"}),
                        PatchKind::Update { move_path } => {
                            json!({"type":"update","move_path":move_path})
                        }
                        PatchKind::Unknown => json!({"type":"update","move_path":null}),
                    };
                    json!({"path":c.path,"kind":kind,"diff":c.diff})
                })
                .collect();
            json!({"type":"fileChange","id":id,"changes":changes,"status":status(s)})
        }
    }
}

#[derive(Default)]
struct Pages {
    seen: HashSet<String>,
    cursor: Option<String>,
}

impl Pages {
    fn query(&self) -> HistoryQuery {
        HistoryQuery {
            cursor: self.cursor.clone(),
            limit: Some(100),
            order: HistoryOrder::Ascending,
            ..Default::default()
        }
    }
    fn advance(&mut self, next: Option<String>) -> Result<bool> {
        let Some(cursor) = next.filter(|s| !s.is_empty()) else {
            return Ok(false);
        };
        ensure!(
            self.seen.insert(cursor.clone()),
            "Repeated Cloud history cursor"
        );
        self.cursor = Some(cursor);
        Ok(true)
    }
}

async fn list(client: &Client) -> Result<Value> {
    let mut pages = Pages::default();
    let mut data = Vec::new();
    loop {
        let page = client
            .list_threads(&ThreadListQuery {
                cursor: pages.cursor.clone(),
                sort_key: ThreadSortKey::UpdatedAt,
                limit: Some(100),
                ..Default::default()
            })
            .await?;
        for t in page.data {
            data.push(
                json!({"id":t.id,"model":t.model,"name":t.name,"preview":t.preview,
                             "createdAt":t.created_at,"updatedAt":t.updated_at}),
            );
        }
        if !pages.advance(page.next_cursor)? {
            break;
        }
    }
    Ok(json!({"data":data}))
}

#[derive(Default)]
struct Transcript {
    positions: HashMap<String, usize>,
    turns: Vec<Value>,
    seen: HashSet<(String, String)>,
}

impl Transcript {
    fn push_turn(&mut self, t: TurnSummary) -> Result<()> {
        let state = match t.status {
            TurnStatus::InProgress => "inProgress",
            TurnStatus::Completed => "completed",
            TurnStatus::Interrupted => "interrupted",
            TurnStatus::Failed => "failed",
            TurnStatus::Unknown(_) => bail!("Unsupported Cloud turn state"),
        };
        let error=t.error.map(|e|json!({"message":e.message,"additionalDetails":e.additional_details,"codexErrorInfo":null}));
        if self
            .positions
            .insert(t.id.clone(), self.turns.len())
            .is_none()
        {
            self.turns.push(json!({"id":t.id,"rootTurnId":t.id,"items":[],"itemsView":"full",
                "status":state,"startedAt":t.started_at,"completedAt":t.completed_at,"durationMs":t.duration_ms,
                "error":error}));
        } else {
            bail!("Cloud turn list changed during read; retry")
        }
        Ok(())
    }
    fn push_item(&mut self, turn_id: String, summary: Option<ItemSummary>) -> Result<()> {
        let index = *self
            .positions
            .get(&turn_id)
            .context("Cloud history changed during read; retry")?;
        let items = self.turns[index]["items"].as_array_mut().unwrap();
        let Some(summary) = summary else {
            let id = format!("unavailable-{turn_id}-{}", items.len());
            items.push(json!({"type":"agentMessage","id":id,"text":"[Unsupported Cloud item]","phase":null,"memoryCitation":null}));
            return Ok(());
        };
        let entry = item(summary);
        if self
            .seen
            .insert((turn_id, entry["id"].as_str().unwrap().to_owned()))
        {
            items.push(entry);
        }
        Ok(())
    }
}

async fn read(client: &Client, id: String) -> Result<Value> {
    let mut history = Transcript::default();
    let mut pages = Pages::default();
    loop {
        let page = client
            .list_turns(&ListTurnsRequest {
                thread_id: id.clone(),
                page: pages.query(),
            })
            .await?;
        for turn in page.data {
            history.push_turn(turn.summary)?;
        }
        if !pages.advance(page.next_cursor)? {
            break;
        }
    }
    let mut pages = Pages::default();
    loop {
        let page = client
            .list_items(&ListItemsRequest {
                thread_id: id.clone(),
                turn_id: None,
                page: pages.query(),
            })
            .await?;
        for entry in page.data {
            history.push_item(entry.turn_id, entry.summary)?;
        }
        if !pages.advance(page.next_cursor)? {
            break;
        }
    }
    Ok(json!({"id":id,"turns":history.turns}))
}

fn submission(
    thread_id: String,
    client_user_message_id: String,
    text: String,
) -> AddUserMessageRequest {
    AddUserMessageRequest {
        thread_id,
        client_user_message_id,
        input: vec![UserMessageInput::Text {
            text,
            text_elements: vec![],
        }],
        skill_files: vec![],
        turn_trigger: None,
        model: None,
        effort: None,
        service_tier: None,
        mode: SubmissionMode::StartIfIdle,
        shared_access: false,
    }
}

// Match the native client's GitHub project layout. Only accept owner/repo,
// never forward a local origin URL, credentials or a path to the executor.
fn project(repo: &str) -> Result<EnvironmentSelection> {
    let (owner, name) = repo.split_once('/').context("Expected OWNER/REPO")?;
    for part in [owner, name] {
        ensure!(
            !matches!(part, "" | "." | "..")
                && part
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_')),
            "Invalid GitHub repository"
        );
    }
    Ok(EnvironmentSelection::Project(ProjectEnvironment {
        name: name.into(),
        origin_urls: vec![format!("https://github.com/{repo}")],
        cwd: Some(format!("/workspace/{repo}")),
    }))
}

// Prewarming alone doesn't publish a thread. Admit exactly one initial message.
// A lost acknowledgement is ambiguous, so return the identities for reconciliation.
async fn submit(
    client: &Client,
    existing: Option<String>,
    message_id: String,
    environment: Option<EnvironmentSelection>,
) -> Result<Value> {
    use std::io::Read;
    let mut text = String::new();
    std::io::stdin().take(262145).read_to_string(&mut text)?;
    ensure!(
        !text.trim().is_empty() && text.len() <= 262144,
        "Invalid prompt"
    );
    ensure!(!message_id.trim().is_empty(), "Missing message ID");
    let thread = match existing {
        Some(id) => {
            let active = client.activate(&id).await?;
            ensure!(active.thread.id == id, "Cloud activated a different thread");
            id
        }
        None => {
            client
                .prewarm_thread(None, None, environment)
                .await?
                .thread
                .id
        }
    };
    let request = submission(thread.clone(), message_id.clone(), text);
    let mut receipt = json!({"sessionId":thread,"messageId":message_id,"status":"unknown"});
    if let Ok(admission) = client.add_user_message(&request).await
        && admission.thread_id == thread
        && admission.client_user_message_id == message_id
    {
        receipt["status"] = match admission.outcome {
            AdmissionOutcome::Started(t) => {
                receipt["turnId"] = json!(t.id);
                json!("started")
            }
            AdmissionOutcome::Steered(t) => {
                receipt["turnId"] = json!(t.id);
                json!("steered")
            }
            AdmissionOutcome::Duplicate { turn_id } => {
                receipt["turnId"] = json!(turn_id);
                json!("duplicate")
            }
            AdmissionOutcome::Queued { submission_id } => {
                receipt["submissionId"] = json!(submission_id);
                json!("queued")
            }
        };
    }
    Ok(receipt)
}

#[tokio::main]
async fn main() -> Result<()> {
    let creds = Credentials::new(
        &std::env::var("CODEX_CLOUD_ACCESS_TOKEN")?,
        &std::env::var("CODEX_CLOUD_ACCOUNT_ID")?,
    )?;
    let client = Client::new(
        &HttpClientFactory::new(OutboundProxyPolicy::RespectSystemProxy),
        ORIGIN,
        creds,
    )?;
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.as_slice() {
        [cmd] if cmd == "list" => list(&client).await?,
        [cmd, id] if cmd == "read" => read(&client, id.clone()).await?,
        [cmd] if cmd == "environments" => {
            let data: Vec<_> = client
                .list_saved_environments()
                .await?
                .into_iter()
                .map(|e| json!({"id":e.id,"name":e.name}))
                .collect();
            json!({"data":data})
        }
        [cmd, message_id, repo] if cmd == "start-repo" => {
            submit(&client, None, message_id.clone(), Some(project(repo)?)).await?
        }
        [cmd, message_id, env @ ..] if cmd == "start" && env.len() <= 1 => {
            submit(
                &client,
                None,
                message_id.clone(),
                env.first().cloned().map(EnvironmentSelection::Saved),
            )
            .await?
        }
        [cmd, id, message_id] if cmd == "send" => {
            submit(&client, Some(id.clone()), message_id.clone(), None).await?
        }
        _ => bail!(
            "Expected list, environments, read <thread-id>, start-repo <message-id> <owner/repo>, start <message-id> [environment-id] or send <thread-id> <message-id>"
        ),
    };
    serde_json::to_writer(std::io::stdout().lock(), &result)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn project_requires_a_plain_github_slug() {
        for bad in [
            "https://github.com/o/r",
            "o/../r",
            "a/..",
            "o/",
            "o/r?q",
            "x@y/r",
        ] {
            assert!(project(bad).is_err());
        }
        let EnvironmentSelection::Project(p) = project("o/my.repo").unwrap() else {
            panic!()
        };
        assert_eq!(p.origin_urls, ["https://github.com/o/my.repo"]);
        assert_eq!(p.cwd.as_deref(), Some("/workspace/o/my.repo"));
    }
    #[test]
    fn submission_starts_if_idle_without_overriding_permissions_or_settings() {
        let r = submission("thread".into(), "unique".into(), "a\nb".into());
        assert_eq!(r.thread_id, "thread");
        assert_eq!(r.client_user_message_id, "unique");
        assert!(matches!(r.mode, SubmissionMode::StartIfIdle));
        assert!(!r.shared_access && r.model.is_none() && r.effort.is_none());
        assert!(matches!(&r.input[..], [UserMessageInput::Text { text, .. }] if text == "a\nb"));
    }
    #[test]
    fn history_pages_keep_order_and_reject_cycles() {
        let mut p = Pages::default();
        assert!(p.advance(Some("A".into())).unwrap());
        assert_eq!(p.query().cursor.as_deref(), Some("A"));
        assert!(matches!(p.query().order, HistoryOrder::Ascending));
        assert!(p.advance(Some("B".into())).unwrap());
        assert!(p.advance(Some("A".into())).is_err());
        assert!(!p.advance(None).unwrap());
    }
    #[test]
    fn whole_thread_joins_by_id_and_keeps_multiline_output() {
        let mut h = Transcript::default();
        for id in ["a", "b"] {
            h.push_turn(TurnSummary {
                id: id.into(),
                status: TurnStatus::Completed,
                started_at: None,
                completed_at: None,
                duration_ms: None,
                error: None,
            })
            .unwrap();
        }
        let msg = ItemSummary::AgentMessage {
            id: "m".into(),
            text: "hello\nworld".into(),
            phase: None,
            questions: None,
            file_environment: None,
        };
        for _ in 0..2 {
            h.push_item("b".into(), Some(msg.clone())).unwrap();
        }
        h.push_item(
            "a".into(),
            Some(ItemSummary::UserMessage {
                id: "u".into(),
                client_id: None,
                content: vec![UserMessageInput::Text {
                    text: "question".into(),
                    text_elements: vec![],
                }],
            }),
        )
        .unwrap();
        assert_eq!(h.turns[0]["items"][0]["content"][0]["text"], "question");
        assert_eq!(h.turns[1]["items"].as_array().unwrap().len(), 1);
        assert_eq!(h.turns[1]["items"][0]["text"], "hello\nworld");
        assert!(h.push_item("unknown".into(), None).is_err());
    }
}
