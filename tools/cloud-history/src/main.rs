//! CLI bridge to the native Codex Cloud thread service.
mod live;
mod login;
use anyhow::{Context, Result, bail, ensure};
use codex_cloud_client::*;
use codex_http_client::{HttpClientFactory, OutboundProxyPolicy};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::process::ExitCode;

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

fn patches(changes: Vec<FileUpdate>) -> Vec<Value> {
    changes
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
        .collect()
}

fn item(summary: ItemSummary) -> Value {
    match summary {
        ItemSummary::UserMessage {
            id,
            content,
            client_id,
        } => {
            let content: Vec<_> = content
                .into_iter()
                .map(|p| match p {
                    UserMessageInput::Text { text, text_elements } => {
                        let elements: Vec<_> = text_elements.into_iter().map(|e| {
                            json!({"byteRange":{"start":e.start,"end":e.end},"placeholder":e.placeholder})
                        }).collect();
                        json!({"type":"text","text":text,"text_elements":elements})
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
            json!({"type":"userMessage","id":id,"clientId":client_id,"content":content})
        }
        ItemSummary::AgentMessage {
            id,
            text,
            phase,
            questions,
            ..
        } => {
            let questions = questions.map(|questions| {
                questions
                    .into_iter()
                    .map(|q| json!({"title":q.title,"options":q.options}))
                    .collect::<Vec<_>>()
            });
            let phase = phase.map(|p| match p {
                AgentMessagePhase::Commentary => "commentary",
                AgentMessagePhase::FinalAnswer => "final_answer",
                AgentMessagePhase::PartialAnswer => "partial_answer",
            });
            json!({"type":"agentMessage","id":id,"phase":phase,"text":text,"questions":questions,"memoryCitation":null})
        }
        ItemSummary::Reasoning { id, summary, .. } => {
            json!({"type":"reasoning","id":id,"summary":summary,"content":[]})
        }
        ItemSummary::CommandExecution(c) => {
            let source = match c.source {
                CommandExecutionSource::Agent => "agent",
                CommandExecutionSource::UserShell => "userShell",
                CommandExecutionSource::UnifiedExecStartup => "unifiedExecStartup",
                CommandExecutionSource::UnifiedExecInteraction => "unifiedExecInteraction",
            };
            json!({"type":"commandExecution","id":c.id,
            "command":c.command,"cwd":c.cwd,"status":status(c.status),"aggregatedOutput":c.aggregated_output,
            "exitCode":c.exit_code,"durationMs":c.duration_ms,"commandActions":[],"source":source,
            "pluginId":null,"scriptPath":null,"processId":null})
        }
        ItemSummary::FileChange {
            id,
            changes,
            status: s,
        } => {
            let changes = patches(changes);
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

fn turn(t: TurnSummary, items_view: &str) -> Result<Value> {
    let state = match t.status {
        TurnStatus::InProgress => "inProgress",
        TurnStatus::Completed => "completed",
        TurnStatus::Interrupted => "interrupted",
        TurnStatus::Failed => "failed",
        TurnStatus::Unknown(_) => bail!("Unsupported Cloud turn state"),
    };
    let error = t.error.map(|e| {
        json!({"message":e.message,"additionalDetails":e.additional_details,"codexErrorInfo":null})
    });
    Ok(
        json!({"id":t.id,"rootTurnId":t.id,"items":[],"itemsView":items_view,
                "status":state,"startedAt":t.started_at,"completedAt":t.completed_at,"durationMs":t.duration_ms,
                "error":error}),
    )
}

impl Transcript {
    fn push_turn(&mut self, t: TurnSummary) -> Result<()> {
        if self
            .positions
            .insert(t.id.clone(), self.turns.len())
            .is_none()
        {
            self.turns.push(turn(t, "full")?);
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
        let turn = &mut self.turns[index];
        let Some(summary) = summary else {
            // Opaque entries have no message role or ID. A synthetic assistant
            // reply here would overwrite real final answers during recovery.
            let count = turn["unsupportedItemCount"].as_u64().unwrap_or(0);
            turn["unsupportedItemCount"] = json!(count + 1);
            return Ok(());
        };
        let entry = item(summary);
        if self
            .seen
            .insert((turn_id, entry["id"].as_str().unwrap().to_owned()))
        {
            turn["items"].as_array_mut().unwrap().push(entry);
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

struct Options {
    mode: SubmissionMode,
    model: Option<String>,
    effort: Option<String>,
    expected_turn: Option<String>,
}

fn setting(key: &str) -> Result<Option<String>> {
    std::env::var_os(key)
        .map(|raw| {
            let value = raw
                .into_string()
                .map_err(|_| anyhow::anyhow!("Invalid {key}"))?;
            ensure!(
                !value.is_empty()
                    && value.len() <= 256
                    && !value.chars().any(|c| c.is_whitespace() || c.is_control()),
                "Invalid {key}"
            );
            Ok(value)
        })
        .transpose()
}

impl Options {
    fn from_env(command: &str) -> Result<Self> {
        let mode = match command {
            "send" | "start" | "start-repo" => SubmissionMode::StartIfIdle,
            "steer" => SubmissionMode::Steer,
            "queue" => SubmissionMode::Queue,
            _ => bail!("Unknown Cloud submission mode"),
        };
        let options = Self {
            mode,
            model: setting("COMRADEX_CLOUD_MODEL")?,
            effort: setting("COMRADEX_CLOUD_EFFORT")?,
            expected_turn: setting("COMRADEX_CLOUD_EXPECTED_TURN")?,
        };
        options.validate()?;
        Ok(options)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            !matches!(self.mode, SubmissionMode::Queue)
                || (self.model.is_none() && self.effort.is_none()),
            "Queued input inherits the existing model and effort"
        );
        ensure!(
            matches!(self.mode, SubmissionMode::Steer) == self.expected_turn.is_some(),
            "An expected turn is required for steer only"
        );
        if let Some(turn) = &self.expected_turn {
            identifier(turn)?;
        }
        Ok(())
    }
}

// The upstream steer RPC targets the active turn and does not accept a
// compare-and-set ID. Reject stale caller state just before admission.
fn check_turn(expected: &str, current: Option<&TurnSummary>) -> Result<()> {
    ensure!(
        current.is_some_and(|t| t.id == expected && t.status == TurnStatus::InProgress),
        "The requested Cloud turn is no longer active"
    );
    Ok(())
}

fn submission(
    thread_id: String,
    client_user_message_id: String,
    text: String,
    options: Options,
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
        model: options.model,
        effort: options.effort,
        service_tier: None,
        mode: options.mode,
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

// Never print provider payloads or config errors. The caller distinguishes
// definite pre-admission failures from a lost or uncertain acknowledgement.
#[derive(Debug, PartialEq, Eq)]
enum Failure {
    InvalidRequest,
    LoginRequired,
    Preflight,
    StaleTurn,
    Rejected,
    Provider,
    Disconnected,
}

impl Failure {
    fn code(&self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::LoginRequired => "login_required",
            Self::Preflight => "preflight_failed",
            Self::StaleTurn => "stale_turn",
            Self::Rejected => "rejected",
            Self::Provider => "provider_error",
            Self::Disconnected => "disconnected",
        }
    }
}

type Outcome<T> = std::result::Result<T, Failure>;

struct Submission {
    existing: Option<String>,
    message_id: String,
    environment: Option<EnvironmentSelection>,
    options: Options,
    text: String,
}

enum Command {
    Identity,
    List,
    Read(String),
    Environments,
    Submit(Submission),
    Interrupt(InterruptTurnRequest),
    Watch(String),
}

fn identifier(id: &str) -> Result<String> {
    ensure!(
        !id.is_empty()
            && id.len() <= 256
            && id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_')),
        "Invalid resource ID"
    );
    Ok(id.to_owned())
}

fn thread_id(id: &str) -> Result<String> {
    uuid::Uuid::parse_str(id)?;
    Ok(id.to_owned())
}

impl Command {
    fn parse(args: &[String], input: impl Read) -> Result<Self> {
        let (cmd, tail) = args.split_first().context("Expected a command")?;
        let (existing, message_id, environment) = match (cmd.as_str(), tail) {
            ("identity", []) => return Ok(Self::Identity),
            ("list", []) => return Ok(Self::List),
            ("environments", []) => return Ok(Self::Environments),
            ("read", [id]) => return Ok(Self::Read(thread_id(id)?)),
            ("watch", [id]) => return Ok(Self::Watch(thread_id(id)?)),
            ("interrupt", [id, turn]) => {
                return Ok(Self::Interrupt(InterruptTurnRequest {
                    thread_id: thread_id(id)?,
                    turn_id: identifier(turn)?,
                    shared_access: false,
                }));
            }
            ("start-repo", [message, repo]) => (None, message, Some(project(repo)?)),
            ("start", [message]) => (None, message, None),
            ("start", [message, env]) => (
                None,
                message,
                Some(EnvironmentSelection::Saved(identifier(env)?)),
            ),
            ("send" | "steer" | "queue", [id, message]) => (Some(thread_id(id)?), message, None),
            _ => bail!("Invalid command"),
        };
        let options = Options::from_env(cmd)?;
        let message_id = identifier(message_id)?;
        let mut text = String::new();
        input.take(4 * 65536 + 1).read_to_string(&mut text)?;
        ensure!(
            !text.trim().is_empty() && text.chars().count() <= 65536,
            "Invalid prompt"
        );
        Ok(Self::Submit(Submission {
            existing,
            message_id,
            environment,
            options,
            text,
        }))
    }
}

// Even a failed RPC may follow admission. Only an explicit local rejection
// or the client's typed archived-thread error establishes non-admission.
fn mutation<T>(result: std::result::Result<T, MutationError>) -> Outcome<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(MutationError::OutcomeUnknown(_)) => Ok(None),
        Err(MutationError::InvalidRequest) => Err(Failure::InvalidRequest),
        Err(MutationError::ThreadArchived { .. }) => Err(Failure::Rejected),
    }
}

fn receipt(
    request: &AddUserMessageRequest,
    expected: Option<&str>,
    outcome: Option<AdmissionOutcome>,
) -> Value {
    let mut result = json!({"sessionId":request.thread_id, "messageId":request.client_user_message_id, "status":"unknown"});
    let Some(outcome) = outcome else {
        return result;
    };
    let (status, turn, submission, allowed) = match outcome {
        AdmissionOutcome::Started(t) => (
            "started",
            Some(t.id),
            None,
            matches!(request.mode, SubmissionMode::StartIfIdle),
        ),
        AdmissionOutcome::Steered(t) => (
            "steered",
            Some(t.id),
            None,
            matches!(request.mode, SubmissionMode::Steer),
        ),
        AdmissionOutcome::Duplicate { turn_id } => ("duplicate", turn_id, None, true),
        AdmissionOutcome::Queued { submission_id } => (
            "queued",
            None,
            Some(submission_id),
            matches!(request.mode, SubmissionMode::Queue),
        ),
    };
    if let Some(id) = turn {
        let Ok(id) = identifier(&id) else {
            return result;
        };
        result["turnId"] = json!(id);
    }
    if let Some(id) = submission {
        let Ok(id) = identifier(&id) else {
            return result;
        };
        result["submissionId"] = json!(id);
    }
    // A racing turn change can redirect a steer. Preserve the returned IDs
    // even when the operation or target could not be confirmed.
    if allowed && expected.is_none_or(|id| result["turnId"] == id) {
        result["status"] = json!(status);
    }
    result
}

async fn submit(client: &Client, input: Submission) -> Outcome<Value> {
    let Submission {
        existing,
        message_id,
        environment,
        mut options,
        text,
    } = input;
    let thread = match existing {
        Some(id) => {
            // No user message has been submitted during activation or checks.
            let active = client.activate(&id).await.map_err(|err| match err {
                MutationError::ThreadArchived { .. } => Failure::Rejected,
                _ => Failure::Preflight,
            })?;
            if active.thread.id != id {
                return Err(Failure::Preflight);
            }
            if let Some(expected) = &options.expected_turn {
                let latest = client
                    .list_turns(&ListTurnsRequest {
                        thread_id: id.clone(),
                        page: HistoryQuery {
                            limit: Some(1),
                            order: HistoryOrder::Descending,
                            ..Default::default()
                        },
                    })
                    .await
                    .map_err(|_| Failure::Preflight)?;
                check_turn(expected, latest.data.first().map(|t| &t.summary))
                    .map_err(|_| Failure::StaleTurn)?;
            }
            id
        }
        None => {
            let prepared = client
                .prewarm_thread_with_service_name(
                    options.model.clone(),
                    None,
                    environment,
                    None,
                    options.effort.clone(),
                )
                .await
                .map_err(|_| Failure::Preflight)?;
            thread_id(&prepared.thread.id).map_err(|_| Failure::Preflight)?
        }
    };
    let expected = options.expected_turn.take();
    let request = submission(thread, message_id, text, options);
    let admitted = mutation(client.add_user_message(&request).await)?
        .filter(|a| {
            a.thread_id == request.thread_id
                && a.client_user_message_id == request.client_user_message_id
        })
        .map(|a| a.outcome);
    Ok(receipt(&request, expected.as_deref(), admitted))
}

async fn run() -> Outcome<()> {
    let args = std::env::args_os()
        .skip(1)
        .map(|s| s.into_string().map_err(|_| Failure::InvalidRequest))
        .collect::<Outcome<Vec<_>>>()?;
    let command =
        Command::parse(&args, std::io::stdin().lock()).map_err(|_| Failure::InvalidRequest)?;
    let factory = HttpClientFactory::new(OutboundProxyPolicy::RespectSystemProxy);
    let login = login::credentials(&factory)
        .await
        .map_err(|_| Failure::LoginRequired)?;
    let output = |value: Value| {
        serde_json::to_writer(std::io::stdout().lock(), &value).map_err(|_| Failure::Provider)
    };
    if matches!(command, Command::Identity) {
        return output(json!({"principal":login.principal}));
    }
    let client =
        Client::new(&factory, ORIGIN, login.credentials).map_err(|_| Failure::Preflight)?;
    let result = match command {
        Command::Identity => unreachable!(),
        Command::List => list(&client).await.map_err(|_| Failure::Provider)?,
        Command::Read(id) => read(&client, id).await.map_err(|_| Failure::Provider)?,
        Command::Environments => {
            let data: Vec<_> = client
                .list_saved_environments()
                .await
                .map_err(|_| Failure::Provider)?
                .into_iter()
                .map(|e| json!({"id":e.id,"name":e.name}))
                .collect();
            json!({"data":data})
        }
        Command::Submit(input) => submit(&client, input).await?,
        Command::Interrupt(request) => {
            let status = match mutation(client.interrupt_turn(&request).await)? {
                Some(()) => "interrupted",
                None => "unknown",
            };
            json!({"sessionId":request.thread_id,"turnId":request.turn_id,"status":status})
        }
        Command::Watch(id) => {
            return live::watch(&client, &id)
                .await
                .map_err(|_| Failure::Disconnected);
        }
    };
    output(result)
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}", json!({"error":error.code()}));
            ExitCode::FAILURE
        }
    }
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
        let r = submission(
            "thread".into(),
            "unique".into(),
            "a\nb".into(),
            Options {
                mode: SubmissionMode::StartIfIdle,
                model: None,
                effort: None,
                expected_turn: None,
            },
        );
        assert_eq!(r.thread_id, "thread");
        assert_eq!(r.client_user_message_id, "unique");
        assert!(matches!(r.mode, SubmissionMode::StartIfIdle));
        assert!(!r.shared_access && r.model.is_none() && r.effort.is_none());
        assert!(matches!(&r.input[..], [UserMessageInput::Text { text, .. }] if text == "a\nb"));
    }
    #[test]
    fn steer_preserves_requested_settings_and_queue_rejects_them() {
        let mut options = Options {
            mode: SubmissionMode::Queue,
            model: Some("model".into()),
            effort: Some("high".into()),
            expected_turn: None,
        };
        assert!(options.validate().is_err());
        options.mode = SubmissionMode::Steer;
        options.expected_turn = Some("turn".into());
        options.validate().unwrap();
        let r = submission("thread".into(), "unique".into(), "steering".into(), options);
        assert!(matches!(r.mode, SubmissionMode::Steer));
        assert_eq!(r.model.as_deref(), Some("model"));
        assert_eq!(r.effort.as_deref(), Some("high"));
        assert!(!r.shared_access);
    }

    #[test]
    fn steer_rejects_inactive_and_stale_turns() {
        let mut turn = TurnSummary {
            id: "active".into(),
            status: TurnStatus::InProgress,
            started_at: None,
            completed_at: None,
            duration_ms: None,
            error: None,
        };
        check_turn("active", Some(&turn)).unwrap();
        assert!(check_turn("stale", Some(&turn)).is_err());
        assert!(check_turn("active", None).is_err());
        turn.status = TurnStatus::Completed;
        assert!(check_turn("active", Some(&turn)).is_err());
    }

    #[test]
    fn admission_keeps_identities_on_races_and_uncertainty() {
        let request = |mode| {
            submission(
                "thread".into(),
                "message".into(),
                "hello".into(),
                Options {
                    mode,
                    model: None,
                    effort: None,
                    expected_turn: None,
                },
            )
        };
        let mut response = receipt(
            &request(SubmissionMode::Queue),
            None,
            Some(AdmissionOutcome::Queued {
                submission_id: "queued-id".into(),
            }),
        );
        assert_eq!(
            response,
            json!({"sessionId":"thread","messageId":"message","status":"queued","submissionId":"queued-id"})
        );
        response = receipt(
            &request(SubmissionMode::Queue),
            None,
            Some(AdmissionOutcome::Duplicate { turn_id: None }),
        );
        assert_eq!(
            response,
            json!({"sessionId":"thread","messageId":"message","status":"duplicate"})
        );

        let turn = TurnSummary {
            id: "new".into(),
            status: TurnStatus::InProgress,
            started_at: None,
            completed_at: None,
            duration_ms: None,
            error: None,
        };
        let steer = request(SubmissionMode::Steer);
        assert_eq!(
            receipt(
                &steer,
                Some("new"),
                Some(AdmissionOutcome::Steered(turn.clone()))
            )["status"],
            "steered"
        );
        for admission in [
            AdmissionOutcome::Steered(turn.clone()),
            AdmissionOutcome::Started(turn.clone()),
            AdmissionOutcome::Duplicate {
                turn_id: Some("new".into()),
            },
        ] {
            assert_eq!(
                receipt(&steer, Some("old"), Some(admission)),
                json!({"sessionId":"thread","messageId":"message","status":"unknown","turnId":"new"})
            );
        }
        assert_eq!(
            receipt(
                &request(SubmissionMode::StartIfIdle),
                None,
                Some(AdmissionOutcome::Started(turn))
            )["status"],
            "started"
        );
        let lost = mutation(Err(MutationError::OutcomeUnknown(Error::Timeout))).unwrap();
        assert_eq!(
            receipt(&steer, Some("old"), lost),
            json!({"sessionId":"thread","messageId":"message","status":"unknown"})
        );
        assert_eq!(
            mutation::<()>(Err(MutationError::InvalidRequest)),
            Err(Failure::InvalidRequest)
        );
        assert_eq!(
            mutation::<()>(Err(MutationError::ThreadArchived {
                thread_id: "thread".into()
            })),
            Err(Failure::Rejected)
        );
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
        h.push_item("b".into(), None).unwrap();
        assert_eq!(h.turns[1]["unsupportedItemCount"], 1);
        assert_eq!(h.turns[0]["items"][0]["content"][0]["text"], "question");
        assert_eq!(h.turns[1]["items"].as_array().unwrap().len(), 1);
        assert_eq!(h.turns[1]["items"][0]["text"], "hello\nworld");
        assert!(h.push_item("unknown".into(), None).is_err());
    }
}
