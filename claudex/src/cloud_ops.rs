//! Shared hosted operations. No provider mutation is retried, even on lost replies.
use super::{
    cli::{self, CodexTarget},
    *,
};
use crate::delegation::CloudProject;
use futures_util::StreamExt;
use tokio_util::codec::{FramedRead, LinesCodec};

fn check_prompt(text: &str) -> Result<()> {
    ensure!(
        !text.trim().is_empty() && text.chars().count() <= 65536,
        "Expected 1 to 65536 characters of nonblank text"
    );
    Ok(())
}

pub(super) fn validate_repo(repo: &str) -> Result<()> {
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
    Ok(())
}

/// Resolve once per launch, on a private config clone. Codex accepts a GitHub
/// slug directly. Claude needs the checkout to verify and launch its branch.
pub(in super::super) async fn resolve_project(
    cfg: &mut Config,
    provider: Provider,
    cwd: &Path,
    requested: Option<&str>,
) -> Result<(String, CloudProject)> {
    let mut dir = cwd;
    if let Some(repo) = requested {
        if Path::new(repo).is_absolute() {
            dir = Path::new(repo);
        } else {
            validate_repo(repo)?;
            if provider == Provider::Codex {
                cfg.repo = Some(repo.to_owned());
                return Ok((repo.to_owned(), CloudProject::Codex));
            }
        }
    }
    let (root, slug) = timeout(Duration::from_secs(5), cli::direct::project(dir))
        .await
        .context("Git project lookup timed out")??;
    let project = match provider {
        Provider::Codex => {
            cfg.repo = Some(slug.clone());
            CloudProject::Codex
        }
        Provider::Claude => {
            if let Some(repo) = requested {
                ensure!(
                    Path::new(repo).is_absolute() || repo.eq_ignore_ascii_case(&slug),
                    "Claude needs a checkout of the requested repository. Pass its absolute path as repo"
                );
            }
            cfg.claude_repo = Some(root.clone());
            CloudProject::Claude(root)
        }
    };
    Ok((slug, project))
}

pub(in super::super) async fn start(
    cfg: &Config,
    provider: Provider,
    text: &str,
    model: Option<&str>,
    effort: Option<&str>,
    client_id: Option<&str>,
) -> Result<Value> {
    check_prompt(text)?;
    match provider {
        Provider::Claude => {
            cli::direct::start(
                cfg,
                cfg.claude_repo
                    .as_deref()
                    .context("Configure claude_repo")?,
                text,
                model,
                effort,
            )
            .await
        }
        Provider::Codex => {
            ensure!(
                cfg.repo.is_none() || cfg.environment.is_none(),
                "Choose a repository or a saved environment"
            );
            if let Some(env) = &cfg.environment {
                cli::identifier(env)?;
            }
            let target = if let Some(repo) = &cfg.repo {
                validate_repo(repo)?;
                CodexTarget::Repo(repo)
            } else {
                CodexTarget::Start(cfg.environment.as_deref())
            };
            cli::codex(cfg, target, text, model, effort, None, client_id).await
        }
    }
}

pub(in super::super) async fn send(
    cfg: &Config,
    provider: Provider,
    id: &str,
    text: &str,
    mode: &str,
    client_id: Option<&str>,
) -> Result<Value> {
    ensure!(provider.valid(id), "Expected a native cloud session ID");
    ensure!(
        matches!(mode, "send" | "queue"),
        "Unsupported cloud send mode"
    );
    check_prompt(text)?;
    match provider {
        Provider::Codex => {
            cli::codex(
                cfg,
                CodexTarget::Existing(id, mode),
                text,
                None,
                None,
                None,
                client_id,
            )
            .await
        }
        Provider::Claude => cli::send_claude(cfg, id, text).await,
    }
}

pub(in super::super) async fn steer(
    cfg: &Config,
    provider: Provider,
    id: &str,
    text: &str,
    turn: &str,
    client_id: Option<&str>,
) -> Result<Value> {
    ensure!(
        provider == Provider::Codex && provider.valid(id),
        "Steering requires a Codex Cloud session"
    );
    cli::identifier(turn)?;
    check_prompt(text)?;
    let result = cli::codex(
        cfg,
        CodexTarget::Existing(id, "steer"),
        text,
        None,
        None,
        Some(turn),
        client_id,
    )
    .await?;
    ensure!(
        result["turnId"] == turn && result["status"] == "steered",
        "Steer target unconfirmed. Check the cloud thread before retrying"
    );
    Ok(result)
}

pub(in super::super) async fn interrupt(
    cfg: &Config,
    provider: Provider,
    id: &str,
    turn: &str,
) -> Result<Value> {
    ensure!(
        provider == Provider::Codex && provider.valid(id),
        "Only Codex Cloud supports interrupt"
    );
    cli::identifier(turn)?;
    let receipt = cfg.codex_query(&["interrupt", id, turn], 30).await?;
    ensure!(
        receipt["sessionId"] == id
            && receipt["turnId"] == turn
            && receipt["status"] == "interrupted",
        "Cloud interruption unconfirmed"
    );
    Ok(receipt)
}

async fn deliver(tx: &mpsc::Sender<Value>, event: Value) -> Result<()> {
    ensure!(
        serde_json::to_vec(&event)?.len() < MAX_FRAME,
        "Cloud event exceeds the app-server limit"
    );
    tx.send(event)
        .await
        .map_err(|_| anyhow::anyhow!("Cloud listener closed"))
}

// Delegates own one turn, whereas the CLI watches the whole thread. Select
// before building notifications or applying their (smaller) frame limit.
type SelectTurn<'a> = dyn FnMut(&[Value]) -> Option<String> + Send + 'a;

struct Run<'a> {
    select: &'a mut SelectTurn<'a>,
    target: Option<String>,
}

impl Run<'_> {
    fn retain(&mut self, turns: &mut Vec<Value>) {
        if self.target.is_none() {
            self.target = (self.select)(turns);
        }
        turns.retain(|t| self.target.is_some() && t["id"].as_str() == self.target.as_deref());
    }
}

pub(in super::super) async fn observe_run(
    cfg: &Config,
    provider: Provider,
    id: &str,
    tx: mpsc::Sender<Value>,
    mut select: impl FnMut(&[Value]) -> Option<String> + Send,
) -> Result<()> {
    let run = Run {
        select: &mut select,
        target: None,
    };
    tokio::select! {
        _ = tx.closed() => Ok(()),
        result = stream(cfg,provider,id,&tx,Some(vec![]),Some(run)) => result,
    }
}

#[cfg(test)]
pub(in super::super) async fn observe(
    cfg: &Config,
    provider: Provider,
    id: &str,
    tx: mpsc::Sender<Value>,
    baseline: Vec<Value>,
) -> Result<()> {
    tokio::select! {
        _ = tx.closed() => Ok(()),
        result = stream(cfg,provider,id,&tx,Some(baseline),None) => result,
    }
}

pub(in super::super) async fn watch(
    cfg: &Config,
    provider: Provider,
    id: &str,
    tx: mpsc::Sender<Value>,
) -> Result<()> {
    tokio::select! {
        _ = tx.closed() => Ok(()),
        result = stream(cfg,provider,id,&tx,None,None) => result,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Item {
    Snapshot,
    Live,
    Completed,
}

#[derive(Default)]
struct Attached {
    finished: HashSet<String>,
    active: HashMap<String, HashMap<String, Item>>,
    // Only authoritative live answers, retained until the turn reaches
    // history. The summary and its items can become visible separately.
    answers: HashMap<String, Vec<Value>>,
    waiting_for_items: HashMap<String, u8>,
}

fn terminal(turn: &Value) -> bool {
    turn["itemsView"] != "notLoaded"
        && matches!(
            turn["status"].as_str(),
            Some("completed" | "failed" | "interrupted")
        )
}

fn codex_answer(item: &Value) -> bool {
    item["type"] == "agentMessage"
        && (item["phase"].is_null() || item["phase"] == "final_answer")
        && item["text"]
            .as_str()
            .is_some_and(|text| !text.trim().is_empty())
}

impl Attached {
    fn reconcile_codex(&mut self, turns: &mut Vec<Value>, pending: &mut HashSet<String>) {
        let mut deferred = false;
        turns.retain_mut(|turn| {
            if deferred {
                return false;
            }
            let Some(id) = turn["id"].as_str().map(str::to_owned) else {
                return true;
            };
            if self.finished.contains(&id) || !terminal(turn) {
                return true;
            }
            let success = turn["status"] == "completed";
            let Some(items) = turn["items"].as_array_mut() else {
                return true;
            };
            if let Some(answers) = self.answers.remove(&id) {
                for answer in answers {
                    if let Some(existing) = items.iter_mut().find(|it| it["id"] == answer["id"]) {
                        *existing = answer;
                    } else {
                        items.push(answer);
                    }
                }
            }
            if success && !items.iter().any(codex_answer) {
                let checks = self.waiting_for_items.entry(id.clone()).or_default();
                if *checks < 2 {
                    *checks += 1;
                    pending.insert(id);
                    deferred = true;
                    // Keep consuming live events during the bounded retry.
                    // Do not let a later queued turn overtake this one.
                    return false;
                }
            }
            self.waiting_for_items.remove(&id);
            true
        });
    }

    // Seed the state with the Desktop baseline without emitting it. Future
    // snapshots and live events share the same turn and item lifecycle.
    async fn snapshot(
        &mut self,
        provider: Provider,
        public: &str,
        turns: &[Value],
        tx: Option<&mpsc::Sender<Value>>,
    ) -> Result<()> {
        for turn in turns {
            let id = turn["id"].as_str().context("Missing turn ID")?;
            if self.finished.contains(id) {
                continue;
            }
            let done = terminal(turn);
            if tx.is_none() && done {
                self.finished.insert(id.into());
                continue;
            }
            if !self.active.contains_key(id)
                && let Some(tx) = tx
            {
                let mut start = turn.clone();
                start["items"] = json!([]);
                start["status"] = json!("inProgress");
                start["completedAt"] = Value::Null;
                start["durationMs"] = Value::Null;
                start["error"] = Value::Null;
                deliver(
                    tx,
                    json!({"method":"turn/started","params":{"threadId":public,"turn":start}}),
                )
                .await?;
            }
            let items = self.active.entry(id.into()).or_default();
            for item in turn["items"].as_array().into_iter().flatten() {
                let key = item["id"].as_str().context("Missing item ID")?;
                let prior = items.get(key).copied();
                if prior == Some(Item::Completed) {
                    continue;
                }
                // Codex agent messages have no status, even when interrupted
                // mid-token. Only a lifecycle event or final history closes one.
                let complete = done
                    || match item["status"].as_str() {
                        Some(s) => s != "inProgress",
                        None => provider == Provider::Claude || item["type"] == "userMessage",
                    };
                if let Some(tx) = tx
                    && (prior.is_none() || complete)
                {
                    let params = json!({"threadId":public,"turnId":id,"item":item});
                    if prior.is_none() {
                        deliver(tx, json!({"method":"item/started","params":params})).await?;
                    }
                    if complete {
                        deliver(tx, json!({"method":"item/completed","params":params})).await?;
                    }
                }
                if complete {
                    items.insert(key.into(), Item::Completed);
                } else if prior.is_none() {
                    items.insert(key.into(), Item::Snapshot);
                }
            }
            if done {
                self.active.remove(id);
                self.finished.insert(id.into());
                if let Some(tx) = tx {
                    deliver(
                        tx,
                        json!({"method":"turn/completed","params":{"threadId":public,"turn":turn}}),
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }

    // Attach has no replay cursor. A delta buffered during the history read
    // might overlap a snapshot anywhere, including repeated text. For an
    // item first seen in history, use only authoritative replacements. Items
    // first seen live continue streaming, including through later refreshes.
    fn forward(&mut self, event: &Value) -> bool {
        let p = &event["params"];
        let Some(turn) = turn_id(p) else { return true };
        if self.finished.contains(turn) {
            return false;
        }
        let method = event["method"].as_str().unwrap_or_default();
        if method == "turn/started" && self.active.contains_key(turn) {
            return false;
        }
        let items = self.active.entry(turn.into()).or_default();
        let Some(item) = p["itemId"].as_str().or_else(|| p["item"]["id"].as_str()) else {
            return true;
        };
        match method {
            "item/completed" => {
                if items.insert(item.into(), Item::Completed) == Some(Item::Completed) {
                    return false;
                }
                if codex_answer(&p["item"]) {
                    self.answers
                        .entry(turn.into())
                        .or_default()
                        .push(p["item"].clone());
                }
                true
            }
            "item/started" => {
                if items.contains_key(item) {
                    return false;
                }
                items.insert(item.into(), Item::Live);
                true
            }
            _ => *items.entry(item.into()).or_insert(Item::Live) == Item::Live,
        }
    }
}

fn turn_id(p: &Value) -> Option<&str> {
    p["turnId"].as_str().or_else(|| p["turn"]["id"].as_str())
}

fn notification(line: &str, id: &str) -> Result<Value> {
    let event: Value = serde_json::from_str(line)?;
    ensure!(
        event["params"]["threadId"] == id && event.get("id").is_none(),
        "Invalid cloud notification target"
    );
    ensure!(
        matches!(
            event["method"].as_str(),
            Some(
                "cloud/attached"
                    | "cloud/unsupportedInteraction"
                    | "cloud/inputRequired"
                    | "turn/started"
                    | "turn/completed"
                    | "item/started"
                    | "item/completed"
                    | "item/agentMessage/delta"
                    | "item/commandExecution/outputDelta"
                    | "item/fileChange/outputDelta"
                    | "item/fileChange/patchUpdated"
                    | "thread/status/changed"
            )
        ),
        "Unrecognized cloud notification"
    );
    Ok(event)
}

// RemoteTrigger rereads every page, including during long runs. Keep the
// external raw reader responsive when active or waiting for a queued turn.
fn idle_polls(
    idle: u32,
    full_log: bool,
    watching: bool,
    previous: &[Value],
    current: &[Value],
) -> u32 {
    if previous == current && (full_log || (watching && current.last().is_some_and(terminal))) {
        (idle + 1).min(3)
    } else {
        0
    }
}

async fn stream(
    cfg: &Config,
    provider: Provider,
    id: &str,
    tx: &mpsc::Sender<Value>,
    baseline: Option<Vec<Value>>,
    mut run: Option<Run<'_>>,
) -> Result<()> {
    use tokio::time::{Instant, sleep_until};
    ensure!(provider.valid(id), "Expected a native cloud session ID");
    let mut reader = cfg.reader(provider).context("Cloud reader disabled")?;
    let watching = baseline.is_none();
    let public = if watching {
        cfg.aliases
            .public(provider, id)
            .unwrap_or_else(|| provider.public_id(id))
    } else {
        provider.public_id(id)
    };
    let mut prev = baseline.unwrap_or_default();
    let mut reconciled = Attached::default();
    reconciled.snapshot(provider, &public, &prev, None).await?;
    if provider == Provider::Claude {
        let mut failures = 0;
        let mut idle = 0;
        loop {
            match reader.turns(id).await {
                Ok(mut next) => {
                    if let Some(run) = &mut run {
                        run.retain(&mut next);
                    }
                    if cfg.auto_import() {
                        for turn in &mut next {
                            if !terminal(turn)
                                && let Some(items) = turn["items"].as_array_mut()
                            {
                                items.retain(|item| {
                                    item["type"] != "agentMessage" || item["truncated"] != true
                                });
                            }
                        }
                    }
                    idle = idle_polls(
                        idle,
                        matches!(reader, Reader::Claude(..)),
                        watching,
                        &prev,
                        &next,
                    );
                    if idle == 0 {
                        reconciled
                            .snapshot(provider, &public, &next, Some(tx))
                            .await?;
                    }
                    prev = next;
                    failures = 0;
                }
                Err(error) if failures >= 4 => return Err(error),
                Err(_) => failures += 1,
            }
            tokio::time::sleep(Duration::from_secs(3 << failures.max(idle))).await;
        }
    }
    drop(prev);
    let path = cfg
        .codex
        .as_deref()
        .context("Configure the Codex cloud helper")?;
    let mut command = Command::new(path);
    command.env_remove("COMRADEX_CLOUD_PRINCIPAL");
    if let Some(tag) = cfg.codex_principal().await? {
        command.env("COMRADEX_CLOUD_PRINCIPAL", tag);
    }
    let mut child = command
        .args(["watch", id])
        .kill_on_drop(true)
        .env_remove(cli::ROUTINE_TOKEN)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut lines = FramedRead::new(
        child.stdout.take().unwrap(),
        LinesCodec::new_with_max_length(MAX_FRAME),
    );
    let attach_deadline = Instant::now() + Duration::from_secs(30);
    let mut attached = false;
    let mut refresh = Instant::now() + Duration::from_secs(3);
    let mut pending = HashSet::<String>::new();
    let mut eof = false;
    let mut eof_deadline = attach_deadline;
    let mut failures = 0;
    loop {
        let line = tokio::select! {
            biased;
            _ = sleep_until(eof_deadline), if eof => bail!("Cloud event stream disconnected"),
            _ = sleep_until(attach_deadline), if !attached => bail!("Cloud attachment timed out"),
            // An immediate reconciliation must precede even an already
            // buffered EOF. Tokio's timers can round a deadline up a tick.
            _ = std::future::ready(()), if !watching && refresh <= Instant::now() => None,
            _ = sleep_until(refresh), if !watching => None,
            line = lines.next(), if !eof => match line {
                Some(line) => Some(line?),
                None => {
                    ensure!(!pending.is_empty(), "Cloud event stream disconnected");
                    eof = true;
                    eof_deadline = Instant::now() + Duration::from_secs(30);
                    None
                }
            },
        };
        if let Some(line) = line {
            let mut event = notification(&line, id)?;
            let method = event["method"].as_str().unwrap();
            if method == "cloud/attached" {
                if attached {
                    continue;
                }
                attached = true;
                if !watching {
                    // Reconcile once subscription is established, then keep
                    // checking even if the subscription goes completely quiet.
                    refresh = Instant::now();
                    continue;
                }
            }
            ensure!(attached, "Cloud notification before attachment");
            if !watching {
                let turn = turn_id(&event["params"]);
                if let Some(target) = run.as_ref().and_then(|r| r.target.as_deref())
                    && turn.is_some_and(|id| id != target)
                {
                    continue;
                }
                if method == "turn/completed" {
                    let turn = turn.context("Missing completed turn ID")?;
                    if !reconciled.finished.contains(turn) && pending.insert(turn.to_owned()) {
                        refresh = Instant::now();
                    }
                    continue;
                }
                if run.as_ref().is_some_and(|r| r.target.is_none()) {
                    if method == "turn/started" {
                        refresh = Instant::now();
                    }
                    continue;
                }
                if !reconciled.forward(&event) {
                    continue;
                }
            }
            event["params"]["threadId"] = json!(public);
            deliver(tx, event).await?;
            continue;
        }

        let history = if !attached {
            tokio::time::timeout_at(attach_deadline, reader.turns(id))
                .await
                .context("Cloud attachment timed out")?
        } else if eof {
            tokio::time::timeout_at(eof_deadline, reader.turns(id))
                .await
                .context("Cloud event stream disconnected")?
        } else {
            reader.turns(id).await
        };
        match history {
            Ok(mut next) => {
                if let Some(run) = &mut run {
                    run.retain(&mut next);
                    if let Some(target) = &run.target {
                        pending.retain(|id| id == target);
                    }
                }
                reconciled.reconcile_codex(&mut next, &mut pending);
                reconciled
                    .snapshot(provider, &public, &next, Some(tx))
                    .await?;
                pending.retain(|turn| !reconciled.finished.contains(turn));
                failures = 0;
            }
            Err(error) if failures >= 4 => return Err(error),
            Err(_) => failures += 1,
        }
        ensure!(
            !eof || !pending.is_empty(),
            "Cloud event stream disconnected"
        );
        let seconds = if failures > 0 {
            1 << failures
        } else if !pending.is_empty() {
            2
        } else {
            15
        };
        refresh = Instant::now() + Duration::from_secs(seconds);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};

    const ID: &str = "c7bdd38e-dd77-41e3-b20e-a1207147cb8d";

    fn helper(dir: &Path, script: &str) -> Config {
        let helper = dir.join("reader");
        fs::write(
            &helper,
            format!("#!/bin/sh\nset -eu\ncd '{}'\n{script}\n", dir.display()),
        )
        .unwrap();
        fs::set_permissions(&helper, fs::Permissions::from_mode(0o700)).unwrap();
        Config {
            codex: Some(helper),
            ..Default::default()
        }
    }

    #[test]
    fn cloud_reconciliation_backs_off_unchanged_full_log_polls() {
        let active = [json!({"status":"inProgress","items":[]})];
        let done = [json!({"status":"completed","items":[]})];
        for watching in [true, false] {
            assert_eq!(idle_polls(0, true, watching, &active, &active), 1);
            assert_eq!(idle_polls(3, true, watching, &active, &active), 3);
            assert_eq!(idle_polls(3, true, watching, &active, &done), 0);
            assert_eq!(idle_polls(0, false, watching, &active, &active), 0);
            assert_eq!(
                idle_polls(0, false, watching, &done, &done),
                u32::from(watching)
            );
        }
    }

    #[tokio::test]
    async fn cloud_reconciliation_watch_resolves_alias_and_reports_clean_eof() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = helper(
            dir.path(),
            r#"
[ "$1" = watch ]
printf '{"method":"cloud/attached","params":{"threadId":"%s"}}\n' "$2" "$2"
printf '{"method":"thread/status/changed","params":{"threadId":"%s","status":{"type":"idle"}}}\n' "$2"
"#,
        );
        let alias = Provider::Codex.public_id("draft");
        let bindings = dir.path().join("cloud.toml.sessions");
        fs::create_dir(&bindings).unwrap();
        fs::write(bindings.join(&alias), ID).unwrap();
        cfg.aliases = desktop::Aliases::open(dir.path().join("cloud.toml")).unwrap();
        let (tx, mut rx) = mpsc::channel(8);
        let error = watch(&cfg, Provider::Codex, ID, tx).await.unwrap_err();
        assert!(error.to_string().contains("disconnected"), "{error}");
        for method in ["cloud/attached", "thread/status/changed"] {
            let msg = rx.try_recv().unwrap();
            assert_eq!(msg["method"], method);
            assert_eq!(msg["params"]["threadId"], alias);
        }
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn cloud_reconciliation_follows_only_the_selected_turn_through_late_history() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = helper(
            dir.path(),
            r#"
case "$1" in
watch)
    printf '{"method":"cloud/attached","params":{"threadId":"%s"}}\n' "$2" "$2"
    printf '{"method":"item/started","params":{"threadId":"%s","turnId":"t","item":{"id":"a","type":"agentMessage","text":""}}}\n' "$2"
    printf '{"method":"item/agentMessage/delta","params":{"threadId":"%s","turnId":"t","itemId":"a","delta":"%s"}}\n' "$2" "東京" "$2" "é東京" "$2" "éé"
    printf '{"method":"turn/completed","params":{"threadId":"%s","turn":{"id":"t","status":"completed","itemsView":"notLoaded"}}}\n' "$2"
    ;;
read)
    if [ -f second ]; then
        status=completed
        text=é東京é東京éé
    else
        if [ -f first ]; then touch second; else touch first; fi
        status=inProgress
        text=é東京
    fi
    printf '{"id":"%s","turns":[{"id":"old","status":"completed","items":[{"id":"u","type":"userMessage"}]},{"id":"t","status":"%s","items":[{"id":"a","type":"agentMessage","text":"%s"}]}]}\n' "$2" "$status" "$text"
    ;;
*) exit 3 ;;
esac"#,
        );
        let (tx, mut rx) = mpsc::channel(16);
        let error = timeout(
            Duration::from_secs(5),
            observe_run(&cfg, Provider::Codex, ID, tx, |turns| {
                assert_eq!(turns.len(), 2);
                Some("t".into())
            }),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(error.to_string().contains("disconnected"), "{error}");
        for method in [
            "turn/started",
            "item/started",
            "item/completed",
            "turn/completed",
        ] {
            let event = rx.try_recv().unwrap();
            assert_eq!(event["method"], method);
            assert_eq!(turn_id(&event["params"]), Some("t"));
            if method == "item/completed" {
                assert_eq!(event["params"]["item"]["text"], "é東京é東京éé");
            }
            if method == "turn/completed" {
                assert_eq!(event["params"]["turn"]["items"][0]["text"], "é東京é東京éé");
            }
        }
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn cloud_reconciliation_preserves_live_deltas_and_completes_snapshot_items_once() {
        let (tx, mut rx) = mpsc::channel(16);
        let mut seen = Attached::default();
        let old = json!({"id":"t","status":"inProgress","items":[{"id":"u","type":"userMessage"},{"id":"c","type":"commandExecution","status":"inProgress","aggregatedOutput":"abc"}]});
        seen.snapshot(Provider::Codex, "visible", &[old], None)
            .await
            .unwrap();
        let output = json!({"method":"item/commandExecution/outputDelta","params":{"turnId":"t","itemId":"c","delta":"bcd"}});
        assert!(!seen.forward(&output));
        let finished = json!({"method":"item/completed","params":{"turnId":"t","item":{"id":"c","type":"commandExecution","status":"completed","aggregatedOutput":"abcd"}}});
        assert!(seen.forward(&finished));
        assert!(!seen.forward(&finished));
        assert!(!seen.forward(&output));
        let start = json!({"method":"item/started","params":{"turnId":"t","item":{"id":"a","type":"agentMessage"}}});
        let live = json!({"method":"item/agentMessage/delta","params":{"turnId":"t","itemId":"a","delta":"é"}});
        assert!(seen.forward(&start));
        assert!(seen.forward(&live));
        let mut next = json!({"id":"t","status":"inProgress","items":[finished["params"]["item"],{"id":"a","type":"agentMessage","text":"é"}]});
        seen.snapshot(
            Provider::Codex,
            "visible",
            std::slice::from_ref(&next),
            Some(&tx),
        )
        .await
        .unwrap();
        assert!(rx.try_recv().is_err());
        assert!(seen.forward(&live));
        next["status"] = json!("completed");
        next["items"][1]["text"] = json!("éé");
        for _ in 0..2 {
            seen.snapshot(
                Provider::Codex,
                "visible",
                std::slice::from_ref(&next),
                Some(&tx),
            )
            .await
            .unwrap();
        }
        let done = rx.try_recv().unwrap();
        assert_eq!(done["method"], "item/completed");
        assert_eq!(done["params"]["item"]["text"], "éé");
        assert_eq!(done["params"]["threadId"], "visible");
        assert_eq!(rx.try_recv().unwrap()["method"], "turn/completed");
        assert!(rx.try_recv().is_err());
        assert!(!seen.forward(&live));
    }

    #[tokio::test]
    async fn cloud_reconciliation_keeps_live_answer_when_terminal_history_lags() {
        let mut attached = Attached::default();
        let mut pending = HashSet::new();
        let summary = json!({"id":"t","status":"completed","items":[]});
        let mut initial = vec![summary.clone()];
        attached.reconcile_codex(&mut initial, &mut pending);
        assert!(initial.is_empty() && pending.contains("t"));
        let item = json!({"type":"agentMessage","id":"a","text":"final","phase":"final_answer"});
        let event = json!({"method":"item/completed","params":{"turnId":"t","item":item}});
        assert!(attached.forward(&event));
        let mut history = vec![summary];
        attached.reconcile_codex(&mut history, &mut pending);
        let (tx, mut rx) = mpsc::channel(4);
        attached
            .snapshot(Provider::Codex, "thread", &history, Some(&tx))
            .await
            .unwrap();
        let completed = rx.try_recv().unwrap();
        assert_eq!(completed["method"], "turn/completed");
        assert_eq!(completed["params"]["turn"]["items"][0], item);
        assert!(rx.try_recv().is_err());
        assert!(!attached.forward(&event));
    }

    #[tokio::test]
    async fn cloud_reconciliation_finds_completion_when_attach_stalls() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = helper(
            dir.path(),
            r#"
case "$1" in
watch) exec sleep 30 ;;
read) printf '{"id":"%s","turns":[{"id":"t","status":"completed","items":[{"type":"agentMessage","id":"m","text":"ok"}]}]}\n' "$2" ;;
*) exit 3 ;;
esac"#,
        );
        let (tx, mut rx) = mpsc::channel(8);
        let observer = observe(
            &cfg,
            Provider::Codex,
            ID,
            tx,
            vec![json!({"id":"t","status":"inProgress","items":[]})],
        );
        tokio::pin!(observer);
        tokio::select! {
            end=&mut observer=>panic!("observer ended early: {end:?}"),
            result=timeout(Duration::from_secs(6),rx.recv())=>{
                let first=result.unwrap().unwrap();
                assert_eq!(first["method"],"item/started");
                assert_eq!(rx.try_recv().unwrap()["method"], "item/completed");
                let msg=rx.try_recv().unwrap();
                assert_eq!(msg["method"],"turn/completed");
                assert_eq!(msg["params"]["turn"]["id"],"t");
            }
        }
    }

    #[tokio::test]
    async fn cloud_reconciliation_corrects_claude_item_in_final_turn_once() {
        let (tx, mut rx) = mpsc::channel(8);
        let mut seen = Attached::default();
        let mut turn = json!({"id":"t","status":"inProgress","items":[{"id":"a","type":"agentMessage","text":"preview"}]});
        seen.snapshot(
            Provider::Claude,
            "visible",
            std::slice::from_ref(&turn),
            Some(&tx),
        )
        .await
        .unwrap();
        turn["items"][0]["text"] = json!("full");
        turn["status"] = json!("completed");
        seen.snapshot(Provider::Claude, "visible", &[turn], Some(&tx))
            .await
            .unwrap();
        for method in [
            "turn/started",
            "item/started",
            "item/completed",
            "turn/completed",
        ] {
            let msg = rx.try_recv().unwrap();
            assert_eq!(msg["method"], method);
            if method == "turn/completed" {
                assert_eq!(msg["params"]["turn"]["items"][0]["text"], "full");
            }
        }
        assert!(rx.try_recv().is_err());
    }
}
