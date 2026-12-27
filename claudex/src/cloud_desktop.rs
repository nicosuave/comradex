//! A Desktop prewarm has an id before there is a prompt. Allocate only that
//! id locally. Bind it to the hosted session when the first send succeeds.
use super::super::selected_model;
use super::*;
use std::sync::{
    Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};
use tokio_util::sync::CancellationToken;

impl Provider {
    fn picker(self) -> &'static str {
        match self {
            Self::Codex => "cloud:codex",
            Self::Claude => "cloud:claude",
        }
    }
}

pub(in super::super) fn picker_provider(value: &Value) -> Option<Provider> {
    [Provider::Codex, Provider::Claude]
        .into_iter()
        .find(|k| value == k.picker())
}

pub(in super::super) fn selected(p: &Value) -> Option<Provider> {
    selected_model(p)
        .and_then(|model| picker_provider(&json!(model)))
        .or_else(|| picker_provider(&p["modelProvider"]))
}

impl Config {
    // CLI and delegated launches already have a stable public ID. A failed
    // local index write must never turn a confirmed launch into a retry.
    pub(in super::super) async fn remember_claude(&self, receipt: &Value) {
        // An external reader can be removed later. Keep the binding for
        // the built-in reader even while broader discovery is configured.
        let Some(raw) = receipt["sessionId"]
            .as_str()
            .filter(|s| Provider::Claude.valid(s))
        else {
            return;
        };
        if self.aliases.prepare().is_err()
            || self
                .aliases
                .bind(&Provider::Claude.public_id(raw), raw)
                .await
                .is_err()
        {
            eprintln!(
                "comradex: Claude session started but could not be indexed. Keep its session ID for reads"
            );
        }
    }

    pub(super) fn can_send(&self, provider: Provider) -> bool {
        self.writable
            && self.reader(provider).is_some()
            && (provider == Provider::Codex || self.claude_cli.is_some())
    }

    fn can_start(&self, provider: Provider) -> bool {
        self.can_send(provider) && (provider == Provider::Codex || self.claude_repo.is_some())
    }

    pub(super) fn decorate(&self, record: &mut Record, provider: Provider) {
        record.thread["canAcceptDirectInput"] = json!(self.can_send(provider));
        if self.can_send(provider) {
            record.settings.model = provider.picker().to_owned();
            record.thread["model"] = json!(provider.picker());
        }
    }
}

// Each id gets its own small, atomic binding so concurrent Desktop processes
// never overwrite each other's changes. No prompt or transcript is stored.
#[derive(Clone, Default)]
pub(super) struct Aliases {
    directory: Option<PathBuf>,
    ids: Arc<Mutex<HashMap<String, String>>>,
}

impl Aliases {
    pub(super) fn open(mut config: PathBuf) -> Result<Self> {
        config.as_mut_os_string().push(".sessions");
        let this = Self {
            directory: Some(config.clone()),
            ..Self::default()
        };
        this.load(&config, None)?;
        Ok(this)
    }

    pub(super) async fn refresh(&self, provider: Provider) -> Result<()> {
        if let Some(dir) = self.directory.clone() {
            let aliases = self.clone();
            tokio::task::spawn_blocking(move || aliases.load(&dir, Some(provider))).await??;
        }
        Ok(())
    }

    fn load(&self, config: &Path, scope: Option<Provider>) -> Result<()> {
        if !config.try_exists()? {
            return Ok(());
        }
        ensure!(
            config.symlink_metadata()?.is_dir(),
            "Invalid cloud session directory"
        );
        for file in std::fs::read_dir(config)? {
            let file = file?;
            let Some(alias) = file.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Some(provider) = Provider::from_params(&json!({"threadId":alias})) else {
                continue;
            };
            if scope.is_none_or(|p| p == provider)
                && let Some(raw) = Self::read_binding(&file.path(), provider)?
            {
                self.ids.lock().unwrap().insert(alias, raw);
            }
        }
        Ok(())
    }

    fn read_binding(path: &Path, provider: Provider) -> Result<Option<String>> {
        let metadata = path.symlink_metadata()?;
        if !metadata.is_file() || metadata.len() > 256 {
            return Ok(None);
        }
        let raw = std::fs::read_to_string(path)?;
        Ok(provider.valid(&raw).then_some(raw))
    }

    fn prepare(&self) -> Result<()> {
        if let Some(path) = &self.directory {
            crate::native_profile::private_directory(path)?;
        }
        Ok(())
    }

    async fn bind(&self, alias: &str, native: &str) -> Result<()> {
        self.ids.lock().unwrap().insert(alias.into(), native.into());
        if let Some(path) = &self.directory {
            let path = path.join(alias);
            let native = native.to_owned();
            tokio::task::spawn_blocking(move || {
                crate::install::atomic_write(&path, native.as_bytes(), 0o600)
            })
            .await??;
        }
        Ok(())
    }

    pub(super) fn public(&self, provider: Provider, native: &str) -> Option<String> {
        self.ids.lock().unwrap().iter().find_map(|(alias, raw)| {
            (raw == native && Provider::from_params(&json!({"threadId":alias})) == Some(provider))
                .then(|| alias.clone())
        })
    }

    // get_run_log reads a known session only.
    pub(super) fn claude_catalog(&self, cfg: &Config) -> Vec<Entry> {
        let ids: Vec<_> = self.ids.lock().unwrap().keys().cloned().collect();
        let mut rows = Vec::new();
        for id in ids {
            if Provider::from_params(&json!({"threadId":id})) != Some(Provider::Claude) {
                continue;
            }
            if let Some(mut entry) = self.entry(cfg, Provider::Claude, &id) {
                entry.row["canAcceptDirectInput"] = json!(cfg.can_send(Provider::Claude));
                if let Some(time) = self
                    .directory
                    .as_ref()
                    .and_then(|dir| std::fs::metadata(dir.join(&id)).ok()?.modified().ok())
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                {
                    for key in ["createdAt", "updatedAt", "recencyAt"] {
                        entry.row[key] = json!(time.as_secs());
                    }
                }
                rows.push(entry);
            }
        }
        rows.sort_by_key(|e| std::cmp::Reverse(e.row["updatedAt"].as_i64()));
        rows
    }

    pub(super) fn entry(&self, cfg: &Config, provider: Provider, id: &str) -> Option<Entry> {
        let cached = self.ids.lock().unwrap().get(id).cloned();
        let native = cached.or_else(|| {
            // A different window may have launched this thread after our
            // last catalog refresh. It may not be listed by the provider yet.
            let dir = self.directory.as_ref()?;
            if !dir.symlink_metadata().ok()?.is_dir()
                || Provider::from_params(&json!({"threadId":id})) != Some(provider)
            {
                return None;
            }
            let raw = Self::read_binding(&dir.join(id), provider).ok()??;
            self.ids.lock().unwrap().insert(id.to_owned(), raw.clone());
            Some(raw)
        })?;
        let mut row = record_for(&cfg.cwd, provider, &native, None).view(false, false);
        row["id"] = json!(id);
        row["sessionId"] = json!(id);
        row["name"] = json!(format!("[{} cloud] {native}", provider.key()));
        Some(Entry {
            native,
            row,
            principal: None,
        })
    }
}

#[derive(Default)]
pub(super) struct Sessions(Arc<Mutex<HashMap<String, Session>>>);

#[derive(Default)]
struct Session(Handle);

impl Drop for Session {
    fn drop(&mut self) {
        self.0.closed.cancel();
    }
}

#[derive(Default, Clone)]
struct Handle {
    closed: CancellationToken,
    loaded: Arc<AtomicBool>,
    state: Arc<tokio::sync::Mutex<State>>,
}

// Reserve the session before fetching history. A concurrent send must not
// overwrite (or be overwritten by) an older resume snapshot.
pub(super) struct Resume {
    sessions: Weak<Mutex<HashMap<String, Session>>>,
    key: String,
    handle: Handle,
    state: tokio::sync::OwnedMutexGuard<State>,
}

impl Drop for Resume {
    fn drop(&mut self) {
        if !self.handle.loaded.load(Ordering::Acquire)
            && let Some(sessions) = self.sessions.upgrade()
        {
            let mut sessions = sessions.lock().unwrap();
            if !self.handle.closed.is_cancelled() {
                sessions.remove(&self.key);
            }
        }
    }
}

impl Sessions {
    pub(super) fn remove(&self, key: &str) -> bool {
        self.0.lock().unwrap().remove(key).is_some()
    }

    pub(super) fn draft(&self, key: &str) -> Option<Box<Record>> {
        let sessions = self.0.lock().unwrap();
        let state = sessions.get(key)?.0.state.try_lock().ok()?;
        match &state.target {
            Target::Draft(record) => Some(record.clone()),
            _ => None,
        }
    }

    pub(super) fn reserve(&self, key: &str) -> Result<Resume> {
        let mut sessions = self.0.lock().unwrap();
        let handle = sessions.entry(key.into()).or_default().0.clone();
        let state = handle
            .state
            .clone()
            .try_lock_owned()
            .context("A cloud request is already in progress for this thread")?;
        Ok(Resume {
            sessions: Arc::downgrade(&self.0),
            key: key.into(),
            handle,
            state,
        })
    }
}

#[derive(Default)]
enum Target {
    Draft(Box<Record>),
    Bound(String),
    // Includes resumes that have not succeeded and launches that timed out.
    #[default]
    Unavailable,
}

#[derive(Default)]
struct State {
    target: Target,
    observer: CancellationToken,
    active: Arc<Mutex<Option<String>>>,
    submissions: HashSet<String>,
    // Claude acknowledges before assigning native turn IDs. Match the exact
    // prompt before projecting a newly created Desktop turn onto its history.
    claude_pending: Arc<Mutex<Vec<[u8; 32]>>>,
}

impl History {
    pub(in super::super) fn loaded(&self) -> Vec<Value> {
        self.sessions
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, s)| s.0.loaded.load(Ordering::Acquire))
            .map(|(id, _)| json!(id))
            .collect()
    }

    // A disconnected Desktop may no longer read replies. Wait for admitted
    // submissions and alias persistence, never for the client's output queue.
    pub(in super::super) async fn drain_writes(&self) {
        self.shutdown.cancel();
        self.writes.close();
        self.writes.wait().await;
    }

    pub(in super::super) fn models(&self) -> impl Iterator<Item = Value> + '_ {
        [Provider::Codex, Provider::Claude]
            .into_iter()
            .filter(|&p| self.config.can_start(p))
            .map(|provider| {
                let mut entry = protocol::model_entry(provider.picker(), false);
                let (title, target) = match provider {
                    Provider::Codex => (
                        "Codex Cloud",
                        self.config
                            .repo
                            .as_deref()
                            .or(self.config.environment.as_deref())
                            .unwrap_or("default environment"),
                    ),
                    Provider::Claude => (
                        "Claude Code Cloud",
                        self.config
                            .claude_repo
                            .as_deref()
                            .and_then(Path::file_name)
                            .and_then(|name| name.to_str())
                            .unwrap_or("Claude Code on the web"),
                    ),
                };
                entry["displayName"] = json!(title);
                entry["description"] = json!(format!(
                    "Run remotely in {target} with the provider's permissions. Text only."
                ));
                entry["inputModalities"] = json!(["text"]);
                entry["supportedReasoningEfforts"] =
                    json!([{"reasoningEffort":"none","description":"Cloud default"}]);
                entry
            })
    }

    pub(super) fn start(&mut self, client: mpsc::Sender<Value>, message: Value) {
        let p = &message["params"];
        let id = message["id"].clone();
        let Some(provider) = selected(p).filter(|&k| self.config.can_start(k)) else {
            let _ = client.try_send(error(
                id,
                "Cloud target unavailable or Desktop writes disabled",
            ));
            return;
        };
        if let Err(failure) = validate_settings(p, provider) {
            let _ = client.try_send(error(id, failure.to_string()));
            return;
        }
        let mut record = record_for(&self.config.cwd, provider, &protocol::id(), None);
        self.config.decorate(&mut record, provider);
        let session = Session::default();
        session.0.state.try_lock().unwrap().target = Target::Draft(Box::new(record.clone()));
        session.0.loaded.store(true, Ordering::Release);
        self.sessions
            .0
            .lock()
            .unwrap()
            .insert(record.id().to_owned(), session);
        let mut result = record.response(false, false);
        result["modelProvider"] = json!(provider.picker());
        let _ = client.try_send(protocol::response(id, result));
        let _ = client.try_send(protocol::notification(
            "thread/started",
            json!({"thread":record.view(false,true)}),
        ));
    }

    pub(super) fn write(
        &mut self,
        provider: Provider,
        client: mpsc::Sender<Value>,
        message: Value,
    ) {
        let id = message["id"].clone();
        let public = message["params"]["threadId"].as_str().unwrap().to_owned();
        let Some(handle) = self
            .sessions
            .0
            .lock()
            .unwrap()
            .get(&public)
            .map(|s| s.0.clone())
        else {
            let _ = client.try_send(error(id, "Resume this cloud conversation first"));
            return;
        };
        let Ok(mut state) = handle.state.clone().try_lock_owned() else {
            let _ = client.try_send(error(
                id,
                "A cloud request is already in progress for this thread",
            ));
            return;
        };
        let Ok(permit) = self.permits.clone().try_acquire_owned() else {
            let _ = client.try_send(error(id, "Cloud connection busy; retry"));
            return;
        };
        self.opened = None;
        self.updated = None;
        let config = self.config.clone();
        let shutdown = self.shutdown.clone();
        self.writes.spawn(async move {
            let _permit = permit;
            let mut reconnect = None;
            let result = state
                .submit(&config, provider, &public, &message, &mut reconnect)
                .await;
            handle.loaded.store(
                !matches!(state.target, Target::Unavailable),
                Ordering::Release,
            );
            let deliver = async {
                let queue_ended = result.is_err()
                    && provider == Provider::Claude
                    && message["method"] == "thread/queue/add"
                    && state.active.lock().unwrap().is_none()
                    && state.claude_pending.lock().unwrap().is_empty();
                let (reply, pending) = match result {
                    Ok((result, pending)) => (protocol::response(id, result), pending),
                    Err(failure) => (error(id, failure.to_string()), None),
                };
                if client.send(reply).await.is_err() || handle.closed.is_cancelled() {
                    return;
                }
                if queue_ended {
                    let _ = client.send(status(&public, false)).await;
                }
                if let Some(turn) = pending {
                    let _ = client.send(status(&public, true)).await;
                    let _ = client
                        .send(protocol::notification(
                            "turn/started",
                            json!({"threadId":public,"turn":turn}),
                        ))
                        .await;
                }
                if let Some(baseline) = reconnect {
                    state.observe(handle.closed, client, config, provider, public, baseline);
                }
            };
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => (),
                _ = deliver => (),
            }
        });
    }
}

pub(super) fn validate_settings(p: &Value, provider: Provider) -> Result<()> {
    let mode = &p["collaborationMode"];
    let settings = &mode["settings"];
    let default = |v: &Value, expected: &str| v.is_null() || v == expected;
    let empty = |v: &Value| {
        v.is_null()
            || v.as_array().is_some_and(Vec::is_empty)
            || v.as_object().is_some_and(|map| map.is_empty())
    };
    ensure!(
        default(&p["model"], provider.picker())
            && default(&settings["model"], provider.picker())
            && (default(&p["modelProvider"], provider.picker())
                || p["modelProvider"] == provider.model_provider()),
        "Start a new chat to change cloud execution target"
    );
    ensure!(
        (default(&p["sandbox"], "danger-full-access")
            || p["sandbox"] == json!({"type":"dangerFullAccess"}))
            && (p["sandboxPolicy"].is_null()
                || p["sandboxPolicy"] == json!({"type":"dangerFullAccess"}))
            && default(&p["permissions"], ":danger-full-access")
            && p["activePermissionProfile"].is_null()
            && default(&p["approvalPolicy"], "on-request")
            && default(&p["approvalsReviewer"], "user"),
        "Cloud sessions use hosted permissions and cannot apply local sandbox or approval overrides"
    );
    ensure!(
        default(&p["effort"], "none")
            && default(&p["reasoningEffort"], "none")
            && default(&settings["reasoning_effort"], "none")
            && default(&settings["reasoningEffort"], "none")
            && p["serviceTier"].is_null()
            && p["serviceTierForTurn"].is_null()
            && default(&p["summary"], "auto")
            && (mode.is_null() || mode["mode"] == "default"),
        "The cloud account manages this session's settings"
    );
    ensure!(
        p["ephemeral"] != true
            && p["history"].is_null()
            && p["path"].is_null()
            && p["outputSchema"].is_null()
            && p["toolOutput"].is_null()
            && default(&p["developerInstructions"], "")
            && default(&p["baseInstructions"], "")
            && default(&settings["developer_instructions"], "")
            && default(&settings["developerInstructions"], "")
            // An empty list explicitly disables environment access. An
            // empty context map explicitly clears the previous selection.
            && p["environments"].is_null()
            && p["additionalContext"].is_null()
            && [
                "environmentOverrides",
                "dynamicTools",
                "disabledPluginIds"
            ]
            .iter()
            .all(|&key| empty(&p[key])),
        "Cloud sessions support plain prompts only, without local instructions, tools or environment overrides"
    );
    // Desktop adds its own feature flags, memory and tool discovery metadata.
    // A config-layer override must not bypass the typed fields above.
    if !p["config"].is_null() {
        for (key, value) in p["config"]
            .as_object()
            .context("Expected Desktop configuration")?
        {
            ensure!(
                value.is_null()
                    || key.starts_with("features.")
                    || matches!(
                        key.as_str(),
                        "memories.dual_write"
                            | "memories.version"
                            | "mcp_servers.node_repl"
                            | "mcp_servers.artifact_session"
                            | "mcp_servers.cua_repl"
                            | "mcp_servers.codex_app.enabled_tools"
                            | "plugins.codex-app-tools@openai-bundled.mcp_servers.codex_app.enabled_tools"
                            | "apps.connector_openai_pages.tools"
                    )
                    || (key == "model_reasoning_effort" && value == "none"),
                "Cloud sessions cannot apply local configuration overrides"
            );
        }
    }
    Ok(())
}

fn prompt(p: &Value) -> Result<String> {
    let mut parts = vec![];
    for input in p["input"].as_array().context("Missing cloud input")? {
        ensure!(
            input["type"] == "text",
            "Only text can be sent to a cloud session"
        );
        parts.push(input["text"].as_str().context("Expected text input")?);
    }
    let text = parts.join("\n");
    ensure!(
        !text.trim().is_empty() && text.chars().count() <= 65_536,
        "Expected 1 to 65536 characters of nonblank text"
    );
    Ok(text)
}

fn status(public: &str, active: bool) -> Value {
    let status = if active {
        json!({"type":"active","activeFlags":[]})
    } else {
        json!({"type":"idle"})
    };
    protocol::notification(
        "thread/status/changed",
        json!({"threadId":public,"status":status}),
    )
}

impl Resume {
    pub(super) async fn finish(
        mut self,
        config: Config,
        provider: Provider,
        record: &Record,
        client: mpsc::Sender<Value>,
        reply: Value,
    ) {
        let state = &mut self.state;
        if self.handle.closed.is_cancelled() {
            let _ = client
                .send(error(reply["id"].clone(), "Cloud session was closed"))
                .await;
            return;
        }
        state.target = Target::Bound(record.session_id.clone());
        self.handle.loaded.store(true, Ordering::Release);
        state.claude_pending.lock().unwrap().clear();
        let active = record
            .turns
            .last()
            .filter(|t| t["status"] == "inProgress")
            .and_then(|t| t["id"].as_str())
            .map(str::to_owned);
        let observe = active.is_some() || provider == Provider::Codex;
        *state.active.lock().unwrap() = active;
        state.observer.cancel();
        if client.send(reply).await.is_ok() && observe {
            state.observe(
                self.handle.closed.clone(),
                client,
                config,
                provider,
                record.id().to_owned(),
                record.turns.clone(),
            );
        }
    }
}

/// A successful start includes a turn for the Desktop lifecycle notifications.
type Submission = (Value, Option<Value>);

impl State {
    async fn submit(
        &mut self,
        cfg: &Config,
        provider: Provider,
        public: &str,
        message: &Value,
        reconnect: &mut Option<Vec<Value>>,
    ) -> Result<Submission> {
        let p = &message["params"];
        let method = message["method"].as_str().unwrap();
        let native = match &self.target {
            Target::Draft(_) => None,
            Target::Bound(id) => Some(id.clone()),
            Target::Unavailable => {
                bail!("Reopen the cloud session to confirm the previous submission")
            }
        };
        validate_settings(p, provider)?;
        let active = self.active.lock().unwrap().clone();
        if method == "thread/settings/update" {
            ensure!(
                p["cwd"].is_null() || p["cwd"] == json!(cfg.cwd),
                "The cloud account manages the working directory"
            );
            return Ok((json!({}), None));
        }
        if method == "turn/interrupt" {
            let turn = p["turnId"].as_str().context("Missing turnId")?;
            ensure!(
                active.as_deref() == Some(turn),
                "turnId does not match the active cloud turn"
            );
            ops::interrupt(
                cfg,
                provider,
                native.as_deref().context("Missing hosted thread")?,
                turn,
            )
            .await?;
            return Ok((json!({}), None));
        }
        let text = prompt(p)?;
        let client_id = p
            .get("clientUserMessageId")
            .filter(|id| !id.is_null())
            .map(|id| id.as_str().context("Expected clientUserMessageId"))
            .transpose()?;
        if let Some(key) = client_id {
            cli::identifier(key)?;
            ensure!(
                !self.submissions.contains(key),
                "Message already submitted. Check the cloud conversation"
            );
        }
        if method == "turn/steer" {
            let turn = p["expectedTurnId"]
                .as_str()
                .context("Missing expectedTurnId")?;
            ensure!(
                active.as_deref() == Some(turn),
                "expectedTurnId does not match the active cloud turn"
            );
            let result = ops::steer(
                cfg,
                provider,
                native.as_deref().context("Missing hosted thread")?,
                &text,
                turn,
                client_id,
            )
            .await;
            self.remember(client_id, result)?;
            return Ok((json!({"turnId":turn}), None));
        }
        if method == "thread/queue/add" {
            let client_id = client_id.context("Missing clientUserMessageId")?;
            let native = native
                .as_deref()
                .context("Start a cloud turn before queueing")?;
            ensure!(
                active.is_some(),
                "Start a turn to send to an idle cloud session"
            );
            if provider == Provider::Claude {
                // Keep the watcher alive if the active turn finishes while
                // the CLI is submitting this queued message.
                let mut waiting = self.claude_pending.lock().unwrap();
                ensure!(
                    self.active.lock().unwrap().is_some(),
                    "Cloud turn just finished. Start a turn instead"
                );
                waiting.push(Sha256::digest(cfg.logged_prompt(provider, &text).as_bytes()).into());
            }
            let result = ops::send(cfg, provider, native, &text, "queue", Some(client_id)).await;
            if result.is_err() && provider == Provider::Claude {
                let mut waiting = self.claude_pending.lock().unwrap();
                waiting.pop();
                if waiting.is_empty() && self.active.lock().unwrap().is_none() {
                    self.observer.cancel();
                }
            }
            let receipt = self.remember(Some(client_id), result)?;
            ensure!(
                receipt["status"] == "queued",
                "The provider already accepted this message without queuing it. Check the cloud conversation"
            );
            let submission = if provider == Provider::Claude {
                client_id
            } else {
                receipt["submissionId"].as_str().filter(|s| !s.is_empty())
                    .context("Cloud message queued without a submission ID. Check the cloud conversation")?
            };
            return Ok((
                json!({"queuedSubmission":{"id":submission,"clientUserMessageId":client_id,"input":p["input"]}}),
                None,
            ));
        }
        ensure!(
            method == "turn/start"
                && active.is_none()
                && self.claude_pending.lock().unwrap().is_empty(),
            "Cloud turn already active"
        );
        let launching = native.is_none();
        let receipt = if let Some(raw) = native {
            let baseline = cfg.read_turns(provider, &raw).await?;
            ensure!(
                !baseline.last().is_some_and(|t| t["status"] == "inProgress"),
                "Cloud turn already active; reopen this thread"
            );
            // Reattach even if the follow-up fails. An acknowledgement could
            // be lost after admission, and unrelated work can arrive meanwhile.
            self.observer.cancel();
            *reconnect = Some(baseline);
            let result = ops::send(cfg, provider, &raw, &text, "send", client_id).await;
            self.remember(client_id, result)?
        } else {
            cfg.aliases.prepare()?;
            let result = ops::start(cfg, provider, &text, None, None, client_id).await;
            if result.as_ref().err().is_none_or(cli::uncertain) {
                self.target = Target::Unavailable;
            }
            let receipt = self.remember(client_id, result)?;
            let raw = receipt["sessionId"]
                .as_str()
                .filter(|s| provider.valid(s))
                .context("Unconfirmed cloud session ID")?;
            self.target = Target::Bound(raw.to_owned());
            *reconnect = Some(vec![]);
            cfg.aliases.bind(public,raw).await.with_context(||format!("Cloud task started as {raw}, but its Desktop ID could not be saved. Check the session before retrying"))?;
            receipt
        };
        let turn_id = if provider == Provider::Claude {
            let submitted = if launching {
                cli::direct::task(&text)
            } else {
                text.as_str().into()
            };
            *self.claude_pending.lock().unwrap() =
                vec![Sha256::digest(cfg.logged_prompt(provider, &submitted).as_bytes()).into()];
            protocol::id()
        } else {
            // A duplicate can refer to a completed turn already in baseline.
            // Attach will not emit another completion, so never invent a start.
            match receipt["status"].as_str() {
                Some("queued") => {
                    bail!("Cloud message was queued. Check the conversation before sending again")
                }
                Some("started") => (),
                _ => bail!(
                    "Message already accepted. Check the cloud conversation before sending again"
                ),
            }
            receipt["turnId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .context(
                    "Cloud submission acknowledged without a turn ID. Reopen before sending again",
                )?
                .to_owned()
        };
        let turn = protocol::new_turn(&turn_id, None);
        *self.active.lock().unwrap() = Some(turn_id);
        Ok((json!({"turn":turn}), Some(turn)))
    }

    fn remember(&mut self, key: Option<&str>, result: Result<Value>) -> Result<Value> {
        if let Some(id) = key
            && result.as_ref().err().is_none_or(cli::uncertain)
        {
            self.submissions.insert(id.to_owned());
        }
        result
    }

    fn observe(
        &mut self,
        closed: CancellationToken,
        client: mpsc::Sender<Value>,
        cfg: Config,
        provider: Provider,
        public: String,
        baseline: Vec<Value>,
    ) {
        self.observer.cancel();
        self.observer = closed.child_token();
        let stop = self.observer.clone();
        let Target::Bound(native) = &self.target else {
            return;
        };
        let native = native.clone();
        let active = self.active.clone();
        let prompts = self.claude_pending.clone();
        // Snapshot this before spawning. A queue/add can arrive as soon as
        // the state lock is released and must never claim the resumed turn.
        let desktop = (provider == Provider::Claude && !prompts.lock().unwrap().is_empty())
            .then(|| active.lock().unwrap().clone())
            .flatten();
        tokio::spawn(async move {
            let (tx, mut rx) = mpsc::channel(16);
            let observe = ops::observe(&cfg, provider, &native, tx, baseline);
            tokio::pin!(observe);
            let mut finished = false;
            let mut pending = desktop.is_some();
            let mut bound: Option<String> = None;
            loop {
                let mut event = tokio::select! {
                    biased;
                    _=stop.cancelled()=>return,
                    _=client.closed()=>return,
                    _=&mut observe, if !finished => {finished=true;continue;}
                    event=rx.recv()=>match event {
                        Some(event)=>event,
                        None=>break,
                    }
                };
                event["params"]["threadId"] = json!(public);
                let method = event["method"].as_str().unwrap_or_default().to_owned();
                if provider == Provider::Claude {
                    let p = &event["params"];
                    let native_turn = p["turnId"].as_str().or_else(|| p["turn"]["id"].as_str());
                    if method == "item/started"
                        && p["item"]["type"] == "userMessage"
                        && let Some(text) = p["item"]["content"][0]["text"].as_str()
                    {
                        let hash: [u8; 32] = Sha256::digest(text.as_bytes()).into();
                        let mut waiting = prompts.lock().unwrap();
                        if waiting.first() == Some(&hash) {
                            waiting.remove(0);
                            if pending && bound.is_none() {
                                bound = native_turn.map(str::to_owned);
                            }
                        }
                    }
                    if pending && (bound.is_none() || native_turn != bound.as_deref()) {
                        continue;
                    }
                    if let (Some(native), Some(id)) = (&bound, &desktop) {
                        project_turn(&mut event, native, id);
                    }
                }
                let completed = method == "turn/completed";
                if method == "turn/started" {
                    let turn = event["params"]["turn"]["id"].as_str().map(str::to_owned);
                    {
                        let mut current = active.lock().unwrap();
                        if *current == turn {
                            continue;
                        }
                        *current = turn;
                    }
                    if client.send(status(&public, true)).await.is_err() {
                        return;
                    }
                } else if completed {
                    let mut current = active.lock().unwrap();
                    if current.as_deref() == event["params"]["turn"]["id"].as_str() {
                        *current = None;
                        pending = false;
                    }
                } else if matches!(
                    method.as_str(),
                    "cloud/inputRequired" | "cloud/unsupportedInteraction"
                ) {
                    event = notice(
                        &public,
                        "The cloud session requested an interaction that Desktop cannot handle. Check the provider's session",
                    );
                }
                if client.send(event).await.is_err() {
                    return;
                }
                if completed && active.lock().unwrap().is_none() {
                    let queued = !prompts.lock().unwrap().is_empty();
                    let _ = client.send(status(&public, queued)).await;
                    if provider == Provider::Claude && !queued {
                        return;
                    }
                }
            }
            if !stop.is_cancelled() {
                let _ = client.send(notice(&public,"Cloud updates disconnected. Resume this chat to refresh. Remote work may still be running.")).await;
            }
        });
    }
}

// Late corrections to the first Claude turn must use the same Desktop
// identity even after the observer has advanced to a queued turn.
fn project_turn(event: &mut Value, native: &str, desktop: &str) {
    let p = &mut event["params"];
    if p["turn"]["id"] == native {
        p["turn"]["id"] = json!(desktop);
        p["turn"]["rootTurnId"] = json!(desktop);
    }
    if p["turnId"] == native {
        p["turnId"] = json!(desktop);
    }
}

fn notice(public: &str, text: &str) -> Value {
    protocol::notification("warning", json!({"threadId":public,"message":text}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn cloud_desktop_corrections_preserve_turn_identity() {
        let mut correction =
            json!({"method":"item/completed","params":{"turnId":"p1","item":{"text":"complete"}}});
        project_turn(&mut correction, "p1", "draft");
        assert_eq!(correction["params"]["turnId"], "draft");
        let mut queued =
            json!({"method":"turn/completed","params":{"turn":{"id":"p2","rootTurnId":"p2"}}});
        project_turn(&mut queued, "p1", "draft");
        assert_eq!(queued["params"]["turn"]["id"], "p2");
    }

    #[tokio::test]
    async fn cloud_claude_matches_prompts_and_observes_the_queue() {
        let dir = tempfile::tempdir().unwrap();
        let reader = dir.path().join("reader");
        let mut events = vec![];
        for (index, prompt) in ["other device", "my task", "queued"].iter().enumerate() {
            events.push(
                json!({"event_type":"user","event_id":format!("p{index}"),"sequence_num":index*2,
                "payload":{"message":{"content":prompt}}}),
            );
            events.push(json!({"event_type":"result","event_id":format!("a{index}"),"sequence_num":index*2+1,
                "payload":{"result":format!("done {index}")}}));
        }
        let body = json!({"ok":true,"session_id":"session_1","raw":{"data":events}});
        std::fs::write(&reader, format!("#!/bin/sh\necho '{body}'\n")).unwrap();
        std::fs::set_permissions(&reader, std::fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = Config {
            cwd: dir.path().into(),
            claude: Some(reader),
            ..Default::default()
        };
        let mut state = State {
            target: Target::Bound("session_1".into()),
            ..Default::default()
        };
        *state.active.lock().unwrap() = Some("draft-turn".into());
        *state.claude_pending.lock().unwrap() = ["my task", "queued"]
            .map(|s| Sha256::digest(s.as_bytes()).into())
            .to_vec();
        let (tx, mut rx) = mpsc::channel(32);
        state.observe(
            CancellationToken::new(),
            tx,
            cfg,
            Provider::Claude,
            "desktop".into(),
            vec![],
        );
        let mut done = vec![];
        let mut statuses = vec![];
        while let Some(event) = timeout(Duration::from_secs(4), rx.recv()).await.unwrap() {
            if event["method"] == "thread/status/changed" {
                statuses.push(event["params"]["status"]["type"].clone());
            }
            if event["method"] == "turn/completed" {
                done.push((
                    event["params"]["turn"]["id"].clone(),
                    event["params"]["turn"]["items"][1]["text"].clone(),
                ));
            }
        }
        assert_eq!(statuses.last(), Some(&json!("idle")));
        assert!(statuses.len() > 1 && statuses[..statuses.len() - 1].iter().all(|v| v == "active"));
        assert_eq!(
            done,
            vec![
                (json!("draft-turn"), json!("done 1")),
                (json!("p2"), json!("done 2"))
            ]
        );
    }
}
