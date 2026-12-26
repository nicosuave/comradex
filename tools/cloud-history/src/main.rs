//! Read-only adapter for the upstream Codex native Cloud history service.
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
    let mut args = std::env::args().skip(1);
    let result = match (args.next().as_deref(), args.next()) {
        (Some("list"), None) => list(&client).await?,
        (Some("read"), Some(id)) => read(&client, id).await?,
        _ => bail!("Expected list or read <thread-id>"),
    };
    serde_json::to_writer(std::io::stdout().lock(), &result)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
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
