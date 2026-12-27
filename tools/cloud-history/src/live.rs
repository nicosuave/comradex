//! Attach carries account notifications as well as the selected transcript.
//! Only emit typed updates for this thread. In particular, never forward a
//! server request as a local approval, or leak opaque account payloads.
use super::{item, patches, turn};
use anyhow::{Result, bail, ensure};
use codex_cloud_client::{Client, Event, ItemDelta, ItemLifecycle, TranscriptUpdate};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::io::{self, Write};

pub(super) async fn watch(client: &Client, id: &str) -> Result<()> {
    let events = client.attach(id).await?;
    forward(events, id, io::stdout().lock()).await
}

async fn forward(
    mut events: impl futures_util::Stream<Item = Result<Event, codex_cloud_client::Error>> + Unpin,
    id: &str,
    mut out: impl Write,
) -> Result<()> {
    let mut warned = false;
    // Attach has no replay. The consumer can now reconcile history without
    // losing a completion between the history read and the live subscription.
    emit(&mut out, notification(id, "cloud/attached", json!({})))?;
    while let Some(event) = events.next().await {
        let event = event?;
        // Native server requests are opaque. Follow the pinned preview's
        // generic warning, without inventing approval state or a request ID.
        if matches!(event, Event::ServerRequest(_)) && std::mem::replace(&mut warned, true) {
            continue;
        }
        if let Some(message) = convert(id, event)? {
            emit(&mut out, message)?;
        }
    }
    // Attach has no terminal success frame. EOF requires reconciliation.
    bail!("Cloud watch disconnected")
}

fn emit(out: &mut impl Write, message: Value) -> Result<()> {
    serde_json::to_writer(&mut *out, &message)?;
    out.write_all(b"\n")?;
    out.flush()?;
    Ok(())
}

fn notification(id: &str, method: &str, mut params: Value) -> Value {
    params["threadId"] = json!(id);
    json!({"method":method,"params":params})
}

fn convert(id: &str, event: Event) -> Result<Option<Value>> {
    match event {
        Event::Transcript(event) => {
            ensure!(event.thread_id == id, "Unexpected attached thread");
            transcript(id, event.update)
        }
        Event::Notification(_) => Ok(event
            .thread_status_for(id)
            .map(|status| notification(id, "thread/status/changed", json!({"status":status})))),
        Event::ServerRequest(_) => Ok(Some(notification(
            id,
            "cloud/unsupportedInteraction",
            json!({}),
        ))),
    }
}

fn transcript(id: &str, update: TranscriptUpdate) -> Result<Option<Value>> {
    use TranscriptUpdate::*;
    let delta = |method: &str, d: ItemDelta| {
        notification(
            id,
            method,
            json!({"turnId":d.turn_id,"itemId":d.item_id,"delta":d.delta}),
        )
    };
    let lifecycle = |method: &str, time_key: &str, e: ItemLifecycle| {
        notification(
            id,
            method,
            json!({"turnId":e.turn_id,"item":item(e.item),(time_key):e.at_ms}),
        )
    };
    Ok(Some(match update {
        TurnStarted(t) => notification(id, "turn/started", json!({"turn":turn(t, "notLoaded")?})),
        TurnCompleted(t) => {
            notification(id, "turn/completed", json!({"turn":turn(t, "notLoaded")?}))
        }
        ItemStarted(i) => lifecycle("item/started", "startedAtMs", i),
        ItemCompleted(i) => lifecycle("item/completed", "completedAtMs", i),
        AgentMessageDelta(d) => delta("item/agentMessage/delta", d),
        CommandOutputDelta(d) => delta("item/commandExecution/outputDelta", d),
        FileChangeOutputDelta(d) => delta("item/fileChange/outputDelta", d),
        FileChangePatchUpdated(p) => notification(
            id,
            "item/fileChange/patchUpdated",
            json!({
                "turnId":p.turn_id,"itemId":p.item_id,"changes":patches(p.changes)
            }),
        ),
        Voice(_) => return Ok(None),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use codex_cloud_client::{ItemSummary, TurnStatus, TurnSummary, UserMessageInput};

    #[test]
    fn watch_preserves_multiline_ndjson_and_routing() {
        let mut out = vec![];
        for (update, method) in [
            (
                TranscriptUpdate::AgentMessageDelta as fn(ItemDelta) -> TranscriptUpdate,
                "item/agentMessage/delta",
            ),
            (
                TranscriptUpdate::CommandOutputDelta,
                "item/commandExecution/outputDelta",
            ),
            (
                TranscriptUpdate::FileChangeOutputDelta,
                "item/fileChange/outputDelta",
            ),
        ] {
            let event = update(ItemDelta {
                turn_id: "t".into(),
                item_id: "i".into(),
                delta: "a\nb".into(),
            });
            let value = transcript("thread", event).unwrap().unwrap();
            assert_eq!(
                value,
                json!({"method":method,"params":{"threadId":"thread","turnId":"t","itemId":"i","delta":"a\nb"}})
            );
            emit(&mut out, value).unwrap();
        }
        assert_eq!(out.iter().filter(|&&b| b == b'\n').count(), 3);
        for line in String::from_utf8(out).unwrap().lines() {
            let event: Value = serde_json::from_str(line).unwrap();
            assert_eq!(event["params"]["delta"], "a\nb");
        }
    }

    #[test]
    fn watch_preserves_message_identity_and_never_claims_summary_is_full_history() {
        let event = TranscriptUpdate::ItemCompleted(ItemLifecycle {
            turn_id: "t".into(),
            at_ms: 42,
            item: ItemSummary::UserMessage {
                id: "i".into(),
                client_id: Some("client-message".into()),
                content: vec![UserMessageInput::Text {
                    text: "next".into(),
                    text_elements: vec![],
                }],
            },
        });
        let message = transcript("thread", event).unwrap().unwrap();
        assert_eq!(message["params"]["item"]["clientId"], "client-message");
        assert_eq!(message["params"]["completedAtMs"], 42);
        let done = TranscriptUpdate::TurnCompleted(TurnSummary {
            id: "t".into(),
            status: TurnStatus::Interrupted,
            started_at: None,
            completed_at: Some(18),
            duration_ms: None,
            error: None,
        });
        let message = transcript("thread", done).unwrap().unwrap();
        assert_eq!(message["method"], "turn/completed");
        assert_eq!(message["params"]["turn"]["id"], "t");
        assert_eq!(message["params"]["turn"]["status"], "interrupted");
        assert_eq!(message["params"]["turn"]["itemsView"], "notLoaded");
    }

    #[tokio::test]
    async fn unexpected_eof_is_a_failure_even_after_receiving_events() {
        let mut out = vec![];
        let events = futures_util::stream::iter([
            Ok(Event::ServerRequest("first".into())),
            Ok(Event::ServerRequest("second".into())),
        ]);
        assert!(forward(events, "thread", &mut out).await.is_err());
        let messages: Vec<Value> = serde_json::Deserializer::from_slice(&out)
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            messages,
            vec![
                json!({"method":"cloud/attached","params":{"threadId":"thread"}}),
                json!({"method":"cloud/unsupportedInteraction","params":{"threadId":"thread"}}),
            ]
        );
    }

    #[test]
    fn only_matching_status_flags_identify_pending_interactions() {
        // Native ThreadStatusChanged for t, with both active flags.
        let update = || {
            Event::Notification(
                vec![
                    0x1a, 15, 0x12, 13, 0x0a, 8, 0x22, 6, 0x0a, 4, 0x0a, 2, 1, 2, 0x12, 1, b't',
                ]
                .into(),
            )
        };
        assert!(convert("other", update()).unwrap().is_none());
        assert_eq!(
            convert("t", update()).unwrap().unwrap(),
            json!({"method":"thread/status/changed","params":{"threadId":"t",
            "status":{"type":"active","activeFlags":["waitingOnApproval","waitingOnUserInput"]}}})
        );
    }

    #[test]
    fn watch_does_not_expose_account_notifications_or_answer_approvals() {
        let raw = Event::Notification("other account activity".into());
        assert!(convert("thread", raw).unwrap().is_none());
        let request = Event::ServerRequest("private request".into());
        assert_eq!(
            convert("thread", request).unwrap().unwrap(),
            json!({"method":"cloud/unsupportedInteraction","params":{"threadId":"thread"}})
        );
    }
}
