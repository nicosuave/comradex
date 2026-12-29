//! Hosted children share the parent's task tree, admission guards and wake
//! mailbox. Provider threads never enter the local harness dispatch table.
use super::*;
use crate::delegation::{CloudProject, CloudRun};
use anyhow::{bail, ensure};
use cloud::{Config, Provider, ops};
use sha2::{Digest, Sha256};

pub(in super::super) enum CloudEvent {
    Accepted {
        call: String,
        agent: Box<Agent>,
        receipt: Value,
    },
    Reply {
        call: String,
        uncertain: bool,
        result: Result<Value, String>,
    },
    Controlled {
        call: String,
        child: String,
        result: Result<Value, Value>,
    },
    Progress {
        child: String,
        generation: String,
        event: Value,
    },
    Failed {
        child: String,
        generation: String,
        reason: String,
    },
}

// Keep only unread pages of one cursor per run. A parent can interleave
// agents without repeatedly fetching their entire histories.
#[derive(Clone, Default)]
pub(super) struct Pages(std::sync::Arc<std::sync::Mutex<VecDeque<Continuation>>>);

struct Continuation {
    session: String,
    generation: String,
    next: u64,
    touched: Instant,
    log: AgentLog,
}

impl Pages {
    fn take(&self, run: &CloudRun, after: Option<u64>) -> Option<AgentLog> {
        let mut pages = self.0.lock().unwrap();
        pages.retain(|page| page.touched.elapsed() < Duration::from_secs(60));
        let index = pages.iter().position(|page| {
            page.session == run.session
                && page.generation == run.generation
                && Some(page.next) == after
        })?;
        pages.remove(index).map(|page| page.log)
    }

    fn save(&self, run: CloudRun, next: u64, mut log: AgentLog) {
        log.discard_through(next);
        let mut pages = self.0.lock().unwrap();
        pages.retain(|page| page.session != run.session);
        if pages.len() >= 4 {
            pages.pop_front();
        }
        pages.push_back(Continuation {
            session: run.session,
            generation: run.generation,
            next,
            touched: Instant::now(),
            log,
        });
    }
}

fn digest(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

const PROMPT_LIMIT: usize = 65_536;
const SEPARATOR: &str = "\n\n";
const PRELUDE: &str = "You are a delegated cloud agent. Work only on the supplied task. Do not commit, push, deploy or contact others unless the task explicitly authorizes it. Report your results with evidence and any proposed changes.";

pub(super) fn check_queue(queued: &[String], message: &str) -> Result<()> {
    // Each entry needs a separator before the next, including the eventual
    // follow-up. Always leave space for at least one nonblank character.
    ensure!(
        !message.trim().is_empty(),
        "Expected a nonblank cloud message"
    );
    let mut remaining = PROMPT_LIMIT - 1;
    for part in queued.iter().map(String::as_str).chain([message]) {
        remaining = remaining.checked_sub(part.chars().count() + SEPARATOR.len())
            .context("Cloud queue full. The 65536 character limit includes separators and the follow-up. Start a followup_task before queuing more")?;
    }
    Ok(())
}

// Only edit the submission's private snapshot. The registry keeps all queued
// messages until a matching receipt arrives. Never launch extra turns.
fn followup_text(queued: &mut Vec<String>, message: &str, drain: bool) -> Result<String> {
    ensure!(
        !message.trim().is_empty(),
        "Expected a nonblank cloud follow-up"
    );
    let mut remaining = PROMPT_LIMIT
        .checked_sub(message.chars().count())
        .context("Cloud follow-up exceeds 65536 characters")?;
    let mut text = String::new();
    let mut consumed = 0;
    for entry in queued.iter_mut() {
        let fit = remaining.saturating_sub(SEPARATOR.len());
        let boundary = entry.char_indices().nth(fit).map(|(byte, _)| byte);
        if let Some(byte) = boundary {
            ensure!(
                drain,
                "Cloud queue and follow-up exceed 65536 characters. Shorten the message or set drain_queue=true to send one fitting prefix and keep the remainder"
            );
            // Prefer whole entries. Split a single oversized message only when
            // explicitly draining and it could never fit with this instruction.
            if consumed == 0 {
                ensure!(
                    byte > 0,
                    "Shorten the follow-up to make room for queued text"
                );
                text.push_str(&entry[..byte]);
                text.push_str(SEPARATOR);
                entry.drain(..byte);
            }
            break;
        }
        remaining -= entry.chars().count() + SEPARATOR.len();
        text.push_str(entry);
        text.push_str(SEPARATOR);
        consumed += 1;
    }
    queued.drain(..consumed);
    text.push_str(message);
    Ok(text)
}

fn check_access(snapshot: &Value, external: bool) -> Result<()> {
    let permissions = delegation::permissions(snapshot)?;
    if external {
        // The operator grants hosted execution separately from local command
        // permissions. Only a direct MCP request can exercise that grant.
        ensure!(
            matches!(
                permissions["sandbox"]["type"].as_str(),
                Some("workspaceWrite" | "dangerFullAccess")
            ) && snapshot["remoteProject"].is_boolean(),
            "Cloud delegation is disabled for this MCP session"
        );
        return Ok(());
    }
    ensure!(
        permissions["sandbox"]["type"] == "dangerFullAccess"
            && permissions["approvalPolicy"] == "never"
            && permissions["disabledPluginIds"] == json!([])
            && snapshot["thread"]["ephemeral"] != true
            && snapshot["activePermissionProfile"]["id"]
                .as_str()
                .is_none_or(|s| s == ":danger-full-access"),
        "Hosted work requires a persistent full-access parent with approval policy never and no disabled plugins. Cloud permissions are managed by the configured provider"
    );
    Ok(())
}

async fn launch_target(
    cfg: &mut Config,
    provider: Provider,
    fixed: Option<String>,
    external: bool,
    cwd: Option<&Path>,
    requested: Option<&str>,
) -> Result<(String, Option<CloudProject>)> {
    if !external && let Some(pin) = fixed {
        return Ok((pin, None));
    }
    let cwd = cwd.context("Missing parent directory")?;
    let (slug, project) = ops::resolve_project(cfg, provider, cwd, requested).await?;
    // MCP project selection and a configured pin must agree. Never send
    // another project's prompt to a fixed destination as a fallback.
    if let Some(pin) = fixed {
        let matches = match &project {
            CloudProject::Codex => pin.eq_ignore_ascii_case(&slug),
            CloudProject::Claude(root) => pin == format!("repo/{}", root.display()),
        };
        ensure!(
            matches,
            "Selected MCP project does not match the configured cloud target"
        );
        return Ok((pin, None));
    }
    Ok((slug, Some(project)))
}

impl Router {
    pub(super) fn cloud_target(
        &self,
        harness: Harness,
    ) -> Result<(Config, Provider, Option<String>)> {
        let cfg = &self
            .cloud
            .as_ref()
            .context("Cloud sessions are not configured")?
            .config;
        ensure!(
            cfg.delegation
                && cfg.writable
                && (!self.is_remote_client || cfg.remote_control)
                && (!self.serves_external || cfg.external_mcp),
            "Cloud delegation is disabled"
        );
        ensure!(
            !self.serves_external || harness != Harness::Codex || cfg.environment.is_none(),
            "MCP cloud delegation requires a GitHub project instead of a saved Codex environment"
        );
        let (provider, target) = match harness {
            Harness::Codex => (
                Provider::Codex,
                cfg.repo.clone().or_else(|| {
                    cfg.environment
                        .as_ref()
                        .map(|id| format!("environment/{id}"))
                }),
            ),
            Harness::Claude => {
                ensure!(
                    cfg.claude_cli.is_some(),
                    "Configure the signed-in Claude Code CLI"
                );
                (
                    Provider::Claude,
                    cfg.claude_repo
                        .as_ref()
                        .map(|repo| format!("repo/{}", repo.display())),
                )
            }
            Harness::Acp => bail!("Hosted ACP is unavailable"),
        };
        ensure!(
            cfg.reader(provider).is_some(),
            "Cloud delegation requires a history reader"
        );
        Ok((cfg.clone(), provider, target))
    }

    // Never resolve a new checkout on resume. A fixed target remains a constraint,
    // including for agents saved by versions that required one.
    fn cloud_run_config(&self, agent: &Agent) -> Result<(Config, Provider)> {
        let run = agent.cloud.as_ref().context("Missing cloud session")?;
        let (mut cfg, provider, fixed) = self.cloud_target(agent.harness)?;
        match (&run.project, fixed, provider) {
            (None, Some(target), _) if target == run.target => {}
            (Some(CloudProject::Codex), None, Provider::Codex) => {
                cfg.repo = Some(run.target.clone())
            }
            (Some(CloudProject::Claude(root)), None, Provider::Claude) => {
                cfg.claude_repo = Some(root.clone())
            }
            _ => bail!("The configured cloud target has changed"),
        }
        cfg.bind_account(run.principal.as_deref())?;
        Ok((cfg, provider))
    }

    pub(super) fn launch_cloud(&mut self, call: String, mut agent: Agent, snapshot: Value) {
        let pending = &self.agents.pending[&call];
        let validation = (|| {
            if self.serves_external {
                ensure!(
                    agent.is_external()
                        && pending.snapshot.is_some()
                        && snapshot["cloudRoot"].is_string()
                        && pending.arguments.get("repo").is_none(),
                    "Cloud work must be requested directly from the selected MCP project"
                );
            }
            check_access(&snapshot, self.serves_external)?;
            let (cfg, provider, target) = self.cloud_target(agent.harness)?;
            if target.is_some()
                && let Some(requested) = pending.arguments["repo"].as_str()
            {
                ensure!(
                    provider == Provider::Codex && cfg.repo.as_deref() == Some(requested),
                    "Requested repository does not match the configured cloud target"
                );
            }
            Ok::<_, anyhow::Error>((
                cfg,
                provider,
                target,
                self.events.clone().context("Cloud router unavailable")?,
            ))
        })();
        let (mut cfg, provider, target, events) = match validation {
            Ok(ok) => ok,
            Err(e) => {
                self.finish_agent_call(&call, Err(e.to_string()));
                return;
            }
        };
        // Display under the parent even when the caller explicitly selects another project.
        let cwd = snapshot["cwd"].as_str().map(PathBuf::from);
        agent.thread["cwd"] = json!(cwd.as_ref().unwrap_or(&cfg.cwd));
        let args = pending.arguments.clone();
        if provider == Provider::Claude {
            self.agents.pending.get_mut(&call).unwrap().deadline =
                Instant::now() + Duration::from_secs(335);
        }
        let message = args["message"].as_str().unwrap();
        let text = format!("{PRELUDE}{SEPARATOR}{message}");
        if message.trim().is_empty() || text.chars().count() > PROMPT_LIMIT {
            self.finish_agent_call(
                &call,
                Err(format!(
                    "Expected 1 to {} nonblank cloud task characters after delegation instructions",
                    PROMPT_LIMIT - PRELUDE.len() - SEPARATOR.len()
                )),
            );
            return;
        }
        if let Some(key) = agent.idempotency_key.as_deref()
            && let Err(error) = self.agents.registry.reserve_cloud(
                &agent.parent,
                key,
                &format!("{} submission {call}.", provider.key()),
            )
        {
            self.finish_agent_call(&call, Err(error.to_string()));
            return;
        }
        self.agents.cloud_submissions.insert(call.clone(), None);
        // The provider's acknowledgement binds this task to a unique thread.
        let external = self.serves_external;
        tokio::spawn(async move {
            let target = match launch_target(
                &mut cfg,
                provider,
                target,
                external,
                cwd.as_deref(),
                args["repo"].as_str(),
            )
            .await
            {
                Ok(target) => target,
                Err(error) => return answer(events, call, Err(error)).await,
            };
            let result = ops::start(
                &cfg,
                provider,
                &text,
                args["model"].as_str(),
                args["effort"].as_str(),
                Some(&call),
            )
            .await;
            if provider == Provider::Claude
                && let Ok(receipt) = &result
            {
                cfg.remember_claude(receipt).await;
            }
            submit_result(
                events,
                call,
                agent,
                result,
                provider,
                target,
                digest(&cfg.logged_prompt(provider, &text)),
                reader_name(&cfg, provider),
                None,
            )
            .await;
        });
    }

    pub(super) fn access_cloud_agent(
        &self,
        call: &str,
        agent: &Agent,
    ) -> Result<(Config, Provider, mpsc::Sender<Input>)> {
        let snap = self
            .caller_snapshot(call)
            .context("Refresh the parent permissions before controlling a cloud agent")?;
        let (snap, _) = delegation::access_for(
            snap,
            self.agent_limit(&self.agents.pending[call].parent),
            agent.harness,
        );
        if self.serves_external {
            ensure!(
                self.agents.pending[call].parent == agent.parent
                    && self.agents.pending[call].snapshot.is_some()
                    && agent.is_external(),
                "Only the owning MCP session can control hosted work"
            );
            let access = agent
                .access
                .as_ref()
                .context("Missing MCP project settings")?;
            ensure!(
                access["remoteProject"] == snap["remoteProject"]
                    && access["cloudRoot"]
                        == json!(
                            Path::new(snap["cwd"].as_str().context("Missing project")?)
                                .canonicalize()?
                        ),
                "This cloud agent belongs to another project"
            );
        }
        check_access(&snap, self.serves_external)?;
        let (cfg, provider) = self.cloud_run_config(agent)?;
        Ok((
            cfg,
            provider,
            self.events.clone().context("Cloud router unavailable")?,
        ))
    }

    pub(super) fn cloud_control(&mut self, call: String, agent: Agent) {
        let (cfg, provider, events) = match self.access_cloud_agent(&call, &agent) {
            Ok(ok) => ok,
            Err(e) => {
                self.finish_agent_call(&call, Err(e.to_string()));
                return;
            }
        };
        let run = agent.cloud.as_ref().unwrap().clone();
        if observation_lost(&agent) {
            self.recover_cloud_agent(&agent, true);
        }
        let pending = &self.agents.pending[&call];
        if pending.name == "read_agent" {
            let args = pending.arguments.clone();
            let pages = (!agent.running()).then(|| self.agents.cloud_pages.clone());
            let after = args["after"].as_u64();
            let limit = args["limit"]
                .as_u64()
                .map_or(agent_log::DEFAULT_LIMIT, |n| n as usize);
            let cached = pages.as_ref().and_then(|pages| pages.take(&run, after));
            let (id, name, status) = (agent.id, agent.name, agent.status);
            tokio::spawn(async move {
                let result = async {
                    let log = if let Some(log) = cached {
                        if provider == Provider::Codex {
                            cfg.verify_cached_account().await?;
                        }
                        log
                    } else {
                        let turns = cfg.read_turns(provider, &run.session).await?;
                        AgentLog::from_turns(&turns, true)
                    };
                    let mut data = log.read(after, limit);
                    if let Some(pages) = pages
                        && data["has_more"] == true
                        && let Some(next) = data["next_after"].as_u64()
                    {
                        pages.save(run, next, log);
                    }
                    data["agent_id"] = json!(id);
                    data["name"] = json!(name);
                    data["status"] = json!(status);
                    Ok(data)
                }
                .await;
                answer(events, call, result).await;
            });
        } else if pending.name == "interrupt_agent" {
            self.cloud_interrupt(&agent, Some(call));
        } else if agent.running() {
            let Some(turn) = agent
                .turn_id
                .clone()
                .filter(|_| provider == Provider::Codex)
            else {
                self.finish_agent_call(&call,Err("This provider cannot steer an active cloud agent. Use followup_task after completion".into()));
                return;
            };
            let text = pending.arguments["message"].as_str().unwrap().to_owned();
            tokio::spawn(async move {
                let result =
                    ops::steer(&cfg, provider, &run.session, &text, &turn, Some(&call)).await;
                let _ = events
                    .send(Input::CloudAgent(Box::new(CloudEvent::Controlled {
                        call,
                        child: agent.id,
                        result: result.map_err(|e| json!({"message":e.to_string()})),
                    })))
                    .await;
            });
        } else {
            let mut agent = agent;
            let queued_count = agent.queued.len();
            let text = match followup_text(
                &mut agent.queued,
                pending.arguments["message"].as_str().unwrap(),
                pending.arguments["drain_queue"] == true,
            ) {
                Ok(text) => text,
                Err(e) => {
                    self.finish_agent_call(&call, Err(e.to_string()));
                    return;
                }
            };
            if !self.reserve_followup(&call, &agent) {
                return;
            }
            let pending = self.agents.pending.get_mut(&call).unwrap();
            pending.queued_count = queued_count;
            pending.deadline = Instant::now() + Duration::from_secs(200);
            self.agents.cloud_submissions.insert(call.clone(), None);
            tokio::spawn(async move {
                let previous = match followup_boundary(&cfg, provider, &agent, &run).await {
                    Ok(previous) => previous,
                    Err(e) => return answer(events, call, Err(e)).await,
                };
                let result =
                    ops::send(&cfg, provider, &run.session, &text, "send", Some(&call)).await;
                submit_result(
                    events,
                    call,
                    agent,
                    result,
                    provider,
                    (run.target, run.project),
                    digest(&cfg.logged_prompt(provider, &text)),
                    reader_name(&cfg, provider),
                    previous,
                )
                .await;
            });
        }
    }

    pub(super) fn cloud_interrupt(&mut self, agent: &Agent, call: Option<String>) {
        let run = agent.cloud.as_ref().unwrap();
        let validation = (|| {
            ensure!(agent.running(), "Agent has no active cloud turn");
            let (cfg, provider) = self.cloud_run_config(agent)?;
            ensure!(
                provider == Provider::Codex,
                "Cannot interrupt this hosted agent here. Use the provider's session controls"
            );
            Ok::<_, anyhow::Error>((
                cfg,
                agent.turn_id.clone().context("Cloud turn not confirmed")?,
                self.events.clone().context("Cloud router unavailable")?,
            ))
        })();
        let (cfg, turn, events) = match validation {
            Ok(ok) => ok,
            Err(e) => {
                if let Some(call) = call {
                    self.finish_agent_call(&call, Err(e.to_string()));
                } else {
                    note!(
                        "Cloud agent {} still requires provider control: {e}",
                        agent.id
                    );
                }
                return;
            }
        };
        let session = run.session.clone();
        let child = agent.id.clone();
        tokio::spawn(async move {
            let result = ops::interrupt(&cfg, Provider::Codex, &session, &turn)
                .await
                .map(|mut r| {
                    r["agent_id"] = json!(child);
                    r
                });
            if let Some(call) = call {
                answer(events, call, result).await;
            } else if let Err(e) = result {
                note!("Cloud interrupt unconfirmed for {child}: {e}");
            }
        });
    }

    pub(in super::super) async fn drain_cloud_submissions(
        &mut self,
        receiver: &mut mpsc::Receiver<Input>,
    ) {
        if self.agents.cloud_submissions.is_empty() {
            return;
        }
        // Eight bounded preflight probes plus one 90-second dispatch.
        let deadline = Instant::now() + Duration::from_secs(335);
        while !self.agents.cloud_submissions.is_empty() {
            match tokio::time::timeout_at(deadline, receiver.recv()).await {
                Ok(Some(Input::CloudAgent(event))) => self.cloud_agent_event(*event),
                Ok(Some(_)) => continue,
                _ => {
                    note!(
                        "Cloud submission unconfirmed at shutdown. Check hosted sessions before retrying"
                    );
                    break;
                }
            }
        }
    }

    pub(in super::super) fn cloud_agent_event(&mut self, event: CloudEvent) {
        match event {
            CloudEvent::Reply {
                call,
                result,
                uncertain,
            } => {
                if let Some(cancelled) = self.agents.cloud_submissions.remove(&call)
                    && let Some(pending) = cancelled
                        .as_ref()
                        .or_else(|| self.agents.pending.get(&call))
                    && let Some(key) = pending.arguments["idempotency_key"].as_str()
                {
                    let detail = result
                        .as_ref()
                        .err()
                        .filter(|_| uncertain)
                        .map(|error| format!("Submission {call}. {error}"));
                    if let Err(error) =
                        self.agents
                            .registry
                            .resolve_cloud(&pending.parent, key, detail.as_deref())
                    {
                        note!("Cannot update cloud reservation: {error:#}");
                    }
                }
                self.finish_agent_call(&call, result);
            }
            CloudEvent::Accepted {
                call,
                agent,
                receipt,
            } => self.accept_cloud(call, *agent, receipt),
            CloudEvent::Controlled {
                call,
                child,
                result,
            } => {
                self.agent_continue(Side::Codex, Step::Controlled { call, child }, result);
            }
            CloudEvent::Progress {
                child,
                generation,
                event,
            } => {
                if !self.current_cloud(&child, &generation) {
                    return;
                }
                let p = &event["params"];
                match event["method"].as_str() {
                    Some("cloud/inputRequired" | "cloud/unsupportedInteraction") => {
                        // Older helpers emit inputRequired for an opaque account
                        // event. Only a scoped status can confirm a blocked child.
                        self.send_client(crate::protocol::notification("warning", json!({
                            "threadId":child,
                            "message":"An unsupported cloud interaction was received. Check the provider session."
                        })));
                        return;
                    }
                    Some("thread/status/changed") => self.cloud_requests(&child, &p["status"]),
                    Some("turn/started") => {
                        // observe_run emits the native start only after finding
                        // the submitted user item. The regular router persists
                        // that binding, making it available for control right away.
                        if let Some(agent) = self.agents.registry.agents.get_mut(&child)
                            && let Some(run) = agent.cloud.as_mut()
                        {
                            run.observation_error = None;
                        }
                    }
                    _ => {}
                }
                self.agent_notification(Side::Codex, &event);
            }
            CloudEvent::Failed {
                child,
                generation,
                reason,
            } => {
                if self.current_cloud(&child, &generation) {
                    self.observation_failed(&child, &reason);
                }
            }
        }
    }

    fn cloud_requests(&mut self, child: &str, status: &Value) {
        // The provider exposes aggregate flags, not individual request IDs.
        // Give each transition its own lifecycle without repeating steady flags.
        for (flag, method) in [
            ("waitingOnApproval", "cloud/requestApproval"),
            ("waitingOnUserInput", "cloud/requestUserInput"),
        ] {
            let waiting = status["type"] == "active"
                && status["activeFlags"]
                    .as_array()
                    .is_some_and(|flags| flags.iter().any(|v| v == flag));
            let current = self
                .agents
                .mailbox
                .pending_requests_for(child)
                .into_iter()
                .find(|r| r.method == method)
                .map(|r| r.request_id.clone());
            match (waiting, current) {
                (true, None) => self.agent_server_request(
                    &format!("cloud-{}", uuid::Uuid::new_v4()),
                    child,
                    method,
                    &json!({"message":"Review this request in the cloud provider session"}),
                ),
                (false, Some(id)) => self.agent_server_request_resolved(&id),
                _ => {}
            }
        }
    }

    fn observation_failed(&mut self, child: &str, reason: &str) {
        // Losing a reader says nothing about the remote turn. Keep its slot
        // and turn ID for control, and stop automatic retries on this connection.
        self.agents.cloud_tasks.remove(child);
        self.agents.mailbox.clear_thread_requests(child);
        let Some(agent) = self.agents.registry.agents.get_mut(child) else {
            return;
        };
        let Some(run) = &mut agent.cloud else { return };
        run.observation_error = Some(format!(
            "Cloud observation lost. The task may still be running. Use read_agent or reconnect to retry observation. {reason}"
        ));
        let snapshot = agent.clone();
        if let Err(error) = self.agents.registry.save(&snapshot) {
            note!("Cannot persist cloud observation state: {error:#}");
        }
        let state = self.agent_state(&snapshot);
        self.publish_agent_update(snapshot, true);
        self.agents.owned.remove(child);
        self.agents
            .shared
            .pause_cloud_observer(child, self.agents.connection_id);
        let waits: Vec<_> = self
            .agents
            .pending
            .iter()
            .filter(|(_, call)| call.name == "wait_agent" && call.arguments["agent_id"] == child)
            .map(|(id, _)| id.clone())
            .collect();
        for id in waits {
            self.finish_agent_call(&id, Ok(state.clone()));
        }
    }

    fn current_cloud(&self, child: &str, generation: &str) -> bool {
        self.agents.owned.contains(child)
            && self.agents.registry.agents.get(child).is_some_and(|a| {
                a.running() && a.cloud.as_ref().is_some_and(|r| r.generation == generation)
            })
    }

    pub(super) fn persist_cloud_spawn(&self, agent: &Agent) {
        // Until the accepted record replaces the reservation, a crash or
        // write failure must leave the original key blocked.
        if let Err(error) = self.agents.registry.save(agent) {
            note!("Cannot persist cloud receipt for {}: {error:#}", agent.id);
        } else if let Some(key) = agent.idempotency_key.as_deref()
            && let Err(error) = self.agents.registry.resolve_cloud(&agent.parent, key, None)
        {
            note!("Cannot clear cloud reservation: {error:#}");
        }
    }

    fn accept_cloud(&mut self, call: String, mut agent: Agent, receipt: Value) {
        if self
            .agents
            .pending
            .get(&call)
            .is_some_and(|p| p.deadline <= Instant::now())
        {
            self.finish_agent_call(
                &call,
                Err(
                    "Cloud delegation timed out. Check the provider session before retrying".into(),
                ),
            );
        }
        let mut cancelled_call = self.agents.cloud_submissions.remove(&call).flatten();
        if agent.harness == Harness::Codex
            && let Some(run) = &mut agent.cloud
        {
            run.principal = self
                .cloud
                .as_ref()
                .and_then(|c| c.config.bound_account())
                .map(str::to_owned);
        }
        let initial = !agent.spawn_accepted;
        let child = agent.id.clone();
        let turn = receipt["turnId"].as_str().map(str::to_owned);
        agent.clear_turn();
        agent.status = "running".into();
        agent.report = None;
        agent.owner_pid = self.owner_pid;
        agent.unsent = None;
        let cancelled = !self.agents.pending.contains_key(&call);
        if let Some(pending) = cancelled_call
            .as_mut()
            .or_else(|| self.agents.pending.get_mut(&call))
        {
            if !initial && let Some(live) = self.agents.registry.agents.get(&child) {
                // The submitted snapshot already retains any unsent suffix.
                agent
                    .queued
                    .extend(live.queued.iter().skip(pending.queued_count).cloned());
                pending.queued_count = 0;
            }
            pending.child = Some(child.clone());
            if let CallPhase::Spawn(phase) = &mut pending.phase {
                if let Some(guard) = phase.launch_guard.as_mut()
                    && !guard.rekey(&child)
                {
                    self.finish_agent_call(
                        &call,
                        Err(
                            "Hosted child already registered. Check the existing cloud session"
                                .into(),
                        ),
                    );
                    return;
                }
                agent.spawn_item = json!({"type":"collabAgentToolCall","id":call,"tool":"spawnAgent","status":"completed","senderThreadId":agent.parent,"receiverThreadIds":[child],"prompt":pending.arguments["message"],"model":pending.arguments["model"],"reasoningEffort":pending.arguments["effort"],"agentsStates":{child.clone():{"status":"running","message":null}}});
            }
        }
        if let Some(turn) = &turn {
            agent.begin_turn(turn);
        }
        agent.spawn_accepted = true;
        agent.thread["status"] = json!({"type":"active","activeFlags":[]});
        if cancelled {
            if agent.harness == Harness::Codex && turn.is_some() {
                self.cloud_interrupt(&agent, None);
            }
            agent.status = "interrupted".into();
            agent.parent_wake = ParentWake::Cancelled;
            agent.report = Some("Delegation cancelled before acknowledgement. Check the hosted session and stop the task there if it is still running.".into());
            agent.thread["status"] = json!({"type":"idle"});
            agent.note_finished();
            if let Some(Call {
                phase: CallPhase::Spawn(phase),
                ..
            }) = &mut cancelled_call
                && let Some(guard) = phase.idem_guard.take()
            {
                guard.commit(child.clone());
            }
        }
        sync_spawn_item_state(&mut agent);
        self.agents.owned.insert(child.clone());
        self.agents
            .registry
            .agents
            .insert(child.clone(), agent.clone());
        self.start_agent_log(&child);
        if initial {
            self.emit_agent_spawn(&child);
        }
        if cancelled {
            if initial {
                self.persist_cloud_spawn(&agent);
            } else if let Err(error) = self.agents.registry.save(&agent) {
                note!("Cannot persist cancelled cloud follow-up: {error:#}");
            }
            self.publish_agent_update(agent, true);
            return;
        }
        self.agent_continue(
            Side::Codex,
            Step::TurnStarted {
                call,
                child: child.clone(),
                initial_spawn: initial,
            },
            Ok(json!({"turn":{"id":turn}})),
        );
        if !self.agents.stopping {
            self.observe_cloud(&agent);
        }
    }

    pub(super) fn recover_cloud_agent(&mut self, agent: &Agent, retry: bool) {
        if !agent.running()
            || self.serves_external != agent.serves_external()
            || self.agents.cloud_tasks.contains_key(&agent.id)
            || self.cloud_target(agent.harness).is_err()
        {
            return;
        }
        if self
            .agents
            .shared
            .claim_cloud_observer(agent, self.agents.connection_id, retry)
        {
            self.agents.owned.insert(agent.id.clone());
            self.publish_agent_update(agent.clone(), true);
            self.start_agent_log(&agent.id);
            self.observe_cloud(agent);
        }
    }

    fn observe_cloud(&mut self, agent: &Agent) {
        let (Some(events), Some(run)) = (self.events.clone(), agent.cloud.clone()) else {
            return;
        };
        let (cfg, provider) = match self.cloud_run_config(agent) {
            Ok(pair) => pair,
            Err(error) => {
                self.observation_failed(&agent.id, &error.to_string());
                return;
            }
        };
        if let Err(error) = check_reader(&run, &cfg, provider) {
            self.observation_failed(&agent.id, &error.to_string());
            return;
        }
        let child = agent.id.clone();
        let mut turn = agent.turn_id.clone();
        let task = tokio::spawn(async move {
            let mut last = String::new();
            for retry in 0..5 {
                if retry > 0 {
                    tokio::time::sleep(Duration::from_secs(1 << retry)).await;
                }
                match observe_run(&cfg, provider, &run, &mut turn, &child, &events).await {
                    Ok(()) => return,
                    Err(e) => last = e.to_string(),
                }
            }
            let _ = events
                .send(Input::CloudAgent(Box::new(CloudEvent::Failed {
                    child,
                    generation: run.generation,
                    reason: last,
                })))
                .await;
        });
        self.agents
            .cloud_tasks
            .insert(agent.id.clone(), AbortOnDropHandle::new(task));
    }
}

async fn answer(events: mpsc::Sender<Input>, call: String, result: Result<Value>) {
    let _ = events
        .send(Input::CloudAgent(Box::new(CloudEvent::Reply {
            call,
            uncertain: result.as_ref().is_err_and(cloud::uncertain),
            result: result.map_err(|e| e.to_string()),
        })))
        .await;
}

#[allow(clippy::too_many_arguments)]
async fn submit_result(
    events: mpsc::Sender<Input>,
    call: String,
    mut agent: Agent,
    result: Result<Value>,
    provider: Provider,
    (target, project): (String, Option<CloudProject>),
    prompt_digest: String,
    reader: &str,
    previous: Option<String>,
) {
    let receipt = match result {
        Ok(r) => r,
        Err(e) => {
            answer(events, call, Err(e)).await;
            return;
        }
    };
    let session = receipt["sessionId"]
        .as_str()
        .expect("validated cloud receipt")
        .to_owned();
    agent.id = provider.public_id(&session);
    if agent.cloud.is_none() {
        let cwd = agent.thread["cwd"].as_str().unwrap_or("/");
        agent.thread =
            cloud::record_for(Path::new(cwd), provider, &session, None).view(false, false);
        agent.thread["name"] = json!(agent.name);
    }
    agent.cloud = Some(CloudRun {
        project,
        principal: None,
        session,
        target,
        generation: call.clone(),
        previous_turn: previous,
        prompt_digest,
        reader: Some(reader.to_owned()),
        observation_error: None,
        report_metadata: vec![],
        verified_head: receipt["verifiedHead"]
            .as_str()
            .map(str::to_owned)
            .or_else(|| agent.cloud.as_ref()?.verified_head.clone()),
    });
    let _ = events
        .send(Input::CloudAgent(Box::new(CloudEvent::Accepted {
            call,
            agent: Box::new(agent),
            receipt,
        })))
        .await;
}

pub(super) fn observation_lost(agent: &Agent) -> bool {
    agent
        .cloud
        .as_ref()
        .is_some_and(|run| run.observation_error.is_some())
}

fn reader_name(cfg: &Config, provider: Provider) -> &'static str {
    match provider {
        Provider::Codex => "codex",
        Provider::Claude if cfg.claude.is_some() => "claude",
        Provider::Claude => "claude_cli",
    }
}

fn check_reader(run: &CloudRun, cfg: &Config, provider: Provider) -> Result<()> {
    if let Some(reader) = &run.reader {
        ensure!(
            reader == reader_name(cfg, provider),
            "Cloud history reader changed. Restore {reader} to follow this run"
        );
    }
    Ok(())
}

// A follow-up can repeat a prompt already in the session, including one the
// previous observer missed. Snapshot the actual tail before dispatch. Codex
// instead echoes the per-submission client ID, even for queued messages.
async fn followup_boundary(
    cfg: &Config,
    provider: Provider,
    agent: &Agent,
    run: &CloudRun,
) -> Result<Option<String>> {
    if provider == Provider::Codex {
        return Ok(None);
    }
    let turns = cfg
        .read_turns(provider, &run.session)
        .await
        .context("Could not establish the Claude history boundary. No follow-up sent")?;
    if let Some(prior) = &agent.turn_id
        && run
            .reader
            .as_deref()
            .is_none_or(|reader| reader == reader_name(cfg, provider))
    {
        ensure!(
            turns.iter().any(|t| t["id"] == *prior),
            "Claude history is missing the previous turn. No follow-up sent"
        );
    }
    let tail = turns
        .last()
        .and_then(|t| t["id"].as_str())
        .filter(|id| !id.is_empty())
        .context("Claude history is empty. No follow-up sent")?;
    Ok(Some(tail.to_owned()))
}

fn matching_turn(provider: Provider, run: &CloudRun, turns: &[Value]) -> Option<String> {
    let start = match &run.previous_turn {
        Some(previous) => turns.iter().position(|t| t["id"] == *previous)? + 1,
        None => 0,
    };
    let matched = turns[start..].iter().find(|turn| {
        turn["items"].as_array().into_iter().flatten().any(|item| {
            item["type"] == "userMessage"
                && match provider {
                    // generation is the client message ID passed to the helper and
                    // verified in the receipt. Text alone is never proof of identity.
                    Provider::Codex => item["clientId"] == run.generation,
                    Provider::Claude => item["content"][0]["text"]
                        .as_str()
                        .is_some_and(|text| digest(text) == run.prompt_digest),
                }
        })
    })?;
    matched["id"].as_str().map(str::to_owned)
}

// A terminal summary can reach history before the last message. Do not lose
// the confirmed completion if the provider never supplies that item.
async fn reconcile_report(cfg: &Config, provider: Provider, run: &CloudRun, turn: &mut Value) {
    if turn["status"] != "completed" {
        return;
    }
    for delay in [1, 2, 4] {
        if turn["items"].as_array().into_iter().flatten().any(|item| {
            item["type"] == "agentMessage"
                && !matches!(
                    item["phase"].as_str(),
                    Some("commentary" | "partial_answer")
                )
                && item["text"]
                    .as_str()
                    .is_some_and(|text| !text.trim().is_empty())
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_secs(delay)).await;
        if let Ok(turns) = cfg.read_turns(provider, &run.session).await
            && let Some(latest) = turns.into_iter().find(|t| {
                t["id"] == turn["id"] && t["status"] == "completed" && t["itemsView"] != "notLoaded"
            })
        {
            *turn = latest;
        }
    }
}

async fn observe_run(
    cfg: &Config,
    provider: Provider,
    run: &CloudRun,
    turn: &mut Option<String>,
    child: &str,
    events: &mpsc::Sender<Input>,
) -> Result<()> {
    let (tx, mut rx) = mpsc::channel(16);
    let known = turn.clone();
    let stream = ops::observe_run(cfg, provider, &run.session, tx, |turns| {
        if let Some(expected) = &known {
            return turns
                .iter()
                .any(|t| t["id"] == *expected)
                .then(|| expected.clone());
        }
        matching_turn(provider, run, turns)
    });
    tokio::pin!(stream);
    let mut ended: Option<Result<()>> = None;
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut started = false;
    loop {
        let mut event = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline), if !started => {
                let _ = events.send(Input::CloudAgent(Box::new(CloudEvent::Failed {
                    child: child.into(), generation: run.generation.clone(),
                    reason: "The submitted turn did not appear in cloud history".into(),
                }))).await;
                return Ok(());
            }
            event=rx.recv()=>match event {
                Some(event)=>event,
                None=>{if let Some(end)=ended {end?;} bail!("Cloud stream ended")}
            },
            result=&mut stream, if ended.is_none()=>{rx.close();ended=Some(result); continue}
            else=>{ended.unwrap()?;bail!("Cloud stream ended")}
        };
        if event["method"] == "turn/started" {
            let id = event["params"]["turn"]["id"]
                .as_str()
                .context("Missing cloud turn ID")?;
            *turn = Some(id.to_owned());
            started = true;
        }
        let done = event["method"] == "turn/completed";
        if done {
            reconcile_report(cfg, provider, run, &mut event["params"]["turn"]).await;
        }
        events
            .send(Input::CloudAgent(Box::new(CloudEvent::Progress {
                child: child.into(),
                generation: run.generation.clone(),
                event,
            })))
            .await
            .map_err(|_| anyhow::anyhow!("Router stopped"))?;
        if done {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};
    const ID: &str = "b2b2e9e3-80bf-4060-aec9-6ed72c8f97cd";

    fn setup(
        path: &Path,
    ) -> (
        Router,
        mpsc::Receiver<Value>,
        mpsc::Receiver<Input>,
        mpsc::Receiver<Value>,
    ) {
        let script = path.join("helper");
        let config = path.join("cloud.toml");
        fs::write(&script,format!(r#"#!/bin/sh
set -eu
cd '{}'
if [ "$1" = identity ]; then printf '{{"principal":"%064d"}}' 1; exit 0; fi
echo "$1" >> calls
case "$1" in
  start-repo)
    [ "$3" = org/repo ] && [ "$COMRADEX_CLOUD_MODEL" = gpt-test ] || exit 4
    cat > prompt
    if [ -f wrong-message ]; then set -- "$1" wrong "$3"; fi
    echo t1 > turn
    printf '{{"sessionId":"{ID}","messageId":"%s","status":"started","turnId":"t1"}}\n' "$2" ;;
  watch) echo '{{"method":"cloud/attached","params":{{"threadId":"{ID}"}}}}' ;;
  read)
    printf '{{"id":"{ID}","turns":[{{"id":"%s","status":"completed","items":[{{"type":"agentMessage","id":"a","text":"done"}}]}}]}}\n' "$(cat turn)" ;;
  send)
    cat > next
    echo t2 > turn
    printf '{{"sessionId":"{ID}","messageId":"%s","status":"started","turnId":"t2"}}\n' "$3" ;;
  interrupt)
    printf '%s %s' "$2" "$3" > interrupted
    printf '{{"sessionId":"%s","turnId":"%s","status":"interrupted"}}\n' "$2" "$3" ;;
  steer)
    cat > steer
    printf '{{"sessionId":"{ID}","messageId":"%s","status":"steered","turnId":"t1"}}\n' "$3" ;;
  *) exit 4 ;;
esac"#,path.display())).unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(
            &config,
            format!(
                "cwd={path:?}\ncodex={script:?}\nwritable=true\ndelegation=true\nrepo='org/repo'\n"
            ),
        )
        .unwrap();
        let (client, rx) = mpsc::channel(64);
        let (native, out) = mpsc::channel(64);
        let (events, input) = mpsc::channel(64);
        let mut router = Router::new(client, native, HashMap::new(), vec![]);
        router.events = Some(events);
        router.agents.connection_id = 1;
        router.cloud = Some(cloud::History::new(Config::load(config).unwrap()));
        router.agents.registry = Registry::open(path.join("agents")).unwrap();
        router.agents.active.insert("p".into(), "original".into());
        router.agents.snapshots.insert("p".into(),json!({"cwd":path,"thread":{"id":"p","ephemeral":false},"approvalPolicy":"never","approvalsReviewer":"user","sandbox":{"type":"dangerFullAccess"}}));
        (router, out, input, rx)
    }

    fn call(r: &mut Router, name: &str, args: Value) {
        r.agent_call(
            Side::Codex,
            "p".into(),
            name.into(),
            args,
            Reply::Dynamic {
                side: Side::Codex,
                id: json!(name),
            },
        );
    }

    async fn pump(r: &mut Router, input: &mut mpsc::Receiver<Input>) {
        let Some(Input::CloudAgent(e)) = tokio::time::timeout(Duration::from_secs(4), input.recv())
            .await
            .unwrap()
        else {
            panic!("expected cloud message")
        };
        r.cloud_agent_event(*e);
    }

    fn spawn() -> Value {
        json!({"execution":"cloud","repo":"org/repo","harness":"codex","model":"gpt-test","message":"review","idempotency_key":"once"})
    }

    fn git(dir: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .current_dir(dir)
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.org",
                "-c",
                "commit.gpgSign=false",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn checkout(dir: &Path, origin: &str) -> PathBuf {
        let root = dir.join("project");
        git(dir, &["init", "-b", "main", "project"]);
        git(&root, &["commit", "--allow-empty", "-m", "initial"]);
        git(&root, &["remote", "add", "origin", origin]);
        root.canonicalize().unwrap()
    }

    #[tokio::test]
    async fn cloud_agent_codex_uses_linked_worktree_and_keeps_target_after_reconnect() {
        let tmp = tempfile::tempdir().unwrap();
        let root = checkout(tmp.path(), "https://github.com/org/repo.git");
        git(&root, &["worktree", "add", "--detach", "../linked"]);
        let nested = tmp.path().join("linked/src");
        fs::create_dir(&nested).unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        r.cloud.as_mut().unwrap().config.repo = None;
        r.agents.snapshots.get_mut("p").unwrap()["cwd"] = json!(nested);
        let mut args = spawn();
        args.as_object_mut().unwrap().remove("repo");
        call(&mut r, "spawn_agent", args);
        pump(&mut r, &mut input).await;
        let reply = out.try_recv().unwrap();
        assert_eq!(reply["result"]["success"], true, "{reply}");
        let child = Provider::Codex.public_id(ID);
        assert_eq!(
            r.agents.registry.agents[&child].thread["cwd"],
            json!(nested)
        );
        assert!(r.cloud.as_ref().unwrap().config.repo.is_none());
        r.stop_agents();
        drop(r);

        git(
            &root,
            &[
                "remote",
                "set-url",
                "origin",
                "git@github.com:other/project.git",
            ],
        );
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        r.cloud.as_mut().unwrap().config.repo = None;
        r.recover_agents();
        while r.agents.registry.agents[&child].running() {
            pump(&mut r, &mut input).await;
        }
        call(
            &mut r,
            "followup_task",
            json!({"agent_id":child,"message":"again"}),
        );
        pump(&mut r, &mut input).await;
        let reply = out.try_recv().unwrap();
        assert_eq!(reply["result"]["success"], true, "{reply}");
        let saved = Registry::open(tmp.path().join("agents")).unwrap();
        let agent = &saved.agents[&child];
        assert_eq!(agent.cloud.as_ref().unwrap().target, "org/repo");
        assert_eq!(agent.turn_id.as_deref(), Some("t2"));
        assert_eq!(
            fs::read_to_string(tmp.path().join("next")).unwrap(),
            "again"
        );
        r.cloud.as_mut().unwrap().config.repo = Some("different/pin".into());
        assert!(r.cloud_run_config(agent).is_err());
    }

    #[tokio::test]
    async fn cloud_agent_claude_launches_from_selected_pushed_root() {
        let tmp = tempfile::tempdir().unwrap();
        let root = checkout(tmp.path(), "git@github.com:org/claude-project.git");
        let nested = root.join("nested");
        fs::create_dir(&nested).unwrap();
        // Serve the fixture's pushed refs locally, without a network connection.
        let remote = tmp.path().join("upstream.git");
        git(&root, &["clone", "--bare", ".", remote.to_str().unwrap()]);
        git(&root, &["config", "ssh.variant", "ssh"]);
        git(
            &root,
            &[
                "config",
                "core.sshCommand",
                &format!(
                    "sh -c 'exec git upload-pack \"$1\"' fixture \"{}\"",
                    remote.display()
                ),
            ],
        );
        let script = tmp.path().join("claude");
        fs::write(
            &script,
            format!(
                r#"#!/bin/sh
set -eu
case "$1" in
  --help) echo '--cloud description' ;;
  --setting-sources)
    test "$2" = user
    case "$3" in --cloud=*) ;; *) exit 2 ;; esac
    pwd -P > '{}/launched'
    printf 'Created cloud session: test\nView: https://claude.ai/code/session_project\n' ;;
  *) exit 3 ;;
esac"#,
                tmp.path().display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        r.cloud.as_mut().unwrap().config.claude_cli = Some(script);
        r.agents.snapshots.get_mut("p").unwrap()["cwd"] = json!(nested);
        let args =
            json!({"execution":"cloud","harness":"claude","model":"opus","message":"review"});
        fs::write(root.join("untracked"), "local only").unwrap();
        call(&mut r, "spawn_agent", args.clone());
        pump(&mut r, &mut input).await;
        let reply = out.try_recv().unwrap();
        assert!(reply.to_string().contains("clean checkout"), "{reply}");
        fs::remove_file(root.join("untracked")).unwrap();
        call(&mut r, "spawn_agent", args);
        pump(&mut r, &mut input).await;
        let reply = out.try_recv().unwrap();
        assert_eq!(reply["result"]["success"], true, "{reply}");
        assert_eq!(
            fs::read_to_string(tmp.path().join("launched"))
                .unwrap()
                .trim(),
            root.to_str().unwrap()
        );
        let saved = Registry::open(tmp.path().join("agents")).unwrap();
        let child = Provider::Claude.public_id("session_project");
        let agent = &saved.agents[&child];
        let run = agent.cloud.as_ref().unwrap();
        assert_eq!(run.target, "org/claude-project");
        assert_eq!(
            run.verified_head.as_ref().unwrap(),
            &git(&root, &["rev-parse", "HEAD"])
        );
        assert!(r.cloud.as_ref().unwrap().config.claude_repo.is_none());
        assert_eq!(r.cloud_run_config(agent).unwrap().0.claude_repo, Some(root));
    }

    #[tokio::test]
    async fn cloud_agent_project_overrides_and_invalid_origins() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path();
        let mut cfg = Config::default();
        let root = checkout(cwd, "ssh://git@github.com/owner/demo.git");
        for provider in [Provider::Claude, Provider::Codex] {
            assert!(
                ops::resolve_project(&mut cfg, provider, cwd, None)
                    .await
                    .is_err()
            );
            let (target, _) = ops::resolve_project(&mut cfg, provider, cwd, root.to_str())
                .await
                .unwrap();
            assert_eq!(target, "owner/demo");
        }
        assert!(
            ops::resolve_project(&mut cfg, Provider::Claude, &root, Some("other/name"))
                .await
                .is_err()
        );
        ops::resolve_project(&mut cfg, Provider::Codex, cwd, Some("other/name"))
            .await
            .unwrap();
        assert_eq!(cfg.repo.as_deref(), Some("other/name"));
        for url in [
            "https://example.com/org/repo.git",
            "https://github.com/org/../repo",
            "https://user@github.com/org/repo",
            "https://github.com/org/repo?extra",
        ] {
            git(&root, &["remote", "set-url", "origin", url]);
            let error = ops::resolve_project(&mut cfg, Provider::Codex, &root, None)
                .await
                .unwrap_err();
            assert!(!error.to_string().contains(url));
        }
        git(
            &root,
            &["remote", "set-url", "origin", "https://github.com/org/repo"],
        );
        git(
            &root,
            &[
                "remote",
                "set-url",
                "--add",
                "origin",
                "git@github.com:org/two.git",
            ],
        );
        assert!(
            ops::resolve_project(&mut cfg, Provider::Claude, &root, None)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    #[ignore = "starts one hosted task per provider in COMRADEX_TEST_PROJECT"]
    async fn cloud_agent_live_parent_project() {
        let cfg = Config::load(cloud::config_path().unwrap()).unwrap();
        assert!(cfg.writable && cfg.delegation);
        assert!(cfg.repo.is_none() && cfg.environment.is_none() && cfg.claude_repo.is_none());
        let cwd = std::env::var("COMRADEX_TEST_PROJECT").unwrap();
        let expected = std::env::var("COMRADEX_TEST_REPO").unwrap();
        for (harness, model) in [("codex", "gpt-6.3-astra"), ("claude", "opus")] {
            let tmp = tempfile::tempdir().unwrap();
            let (mut r, mut out, mut input, _rx) = setup(tmp.path());
            r.cloud = Some(cloud::History::new(cfg.clone()));
            r.agents.snapshots.get_mut("p").unwrap()["cwd"] = json!(cwd);
            call(
                &mut r,
                "spawn_agent",
                json!({
                    "execution":"cloud", "harness":harness, "model":model,
                    "message":"Connectivity test. No tools, file access or edits. Reply only PROJECT_OK."
                }),
            );
            tokio::time::timeout(Duration::from_secs(240), async {
                loop {
                    let Some(Input::CloudAgent(event)) = input.recv().await else {
                        panic!("Missing cloud event for {harness}");
                    };
                    r.cloud_agent_event(*event);
                    if let Ok(reply) = out.try_recv() {
                        assert_eq!(reply["result"]["success"], true, "{reply}");
                    }
                    let Some(agent) = r.agents.registry.agents.values().next() else {
                        continue;
                    };
                    assert!(!observation_lost(agent));
                    assert_eq!(agent.cloud.as_ref().unwrap().target, expected);
                    if !agent.running() {
                        assert_eq!(agent.report.as_deref(), Some("PROJECT_OK"));
                        eprintln!("{harness} returned PROJECT_OK for {expected}");
                        break;
                    }
                }
            })
            .await
            .expect("Check the hosted session before retrying");
        }
    }

    #[tokio::test]
    async fn cloud_agent_repeated_claude_prompt_uses_live_boundary_and_pins_start() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        let script = tmp.path().join("claude");
        let session = "session_repeated";
        let mut raw = vec![
            json!({"type":"user","event_id":"first","text":"start"}),
            json!({"type":"result","is_error":false}),
            json!({"type":"user","event_id":"missed","text":"repeat"}),
            json!({"type":"assistant","text":"stale"}),
            json!({"type":"result","is_error":false}),
        ];
        let before = json!({"ok":true,"session_id":session,"raw":raw});
        raw.extend([
            json!({"type":"user","event_id":"current","text":"repeat"}),
            json!({"type":"assistant","text":"fresh"}),
            json!({"type":"result","is_error":false}),
        ]);
        let after = json!({"ok":true,"session_id":session,"raw":raw});
        fs::write(
            &script,
            format!(
                r#"#!/bin/sh
set -eu
cd '{}'
case "$1" in
  events)
    if [ -f submitted ]; then echo '{after}'; else echo '{before}'; fi ;;
  --setting-sources)
    test "$2" = user && test "$3" = -p || exit 7
    cat > submitted
    echo '{{"ok":true,"session_id":"{session}"}}' ;;
  *) exit 4 ;;
esac"#,
                tmp.path().display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = &mut r.cloud.as_mut().unwrap().config;
        cfg.claude = Some(script.clone());
        cfg.claude_cli = Some(script);
        cfg.claude_repo = Some(tmp.path().to_path_buf());
        let child = register_completed(&mut r, Harness::Claude, session);
        r.agents.registry.agents.get_mut(&child).unwrap().turn_id = Some("first".into());
        call(
            &mut r,
            "followup_task",
            json!({"agent_id":child,"message":"repeat"}),
        );
        pump(&mut r, &mut input).await;
        let reply = out.try_recv().unwrap();
        assert_eq!(reply["result"]["success"], true, "{reply}");
        assert_eq!(
            fs::read_to_string(tmp.path().join("submitted")).unwrap(),
            "repeat"
        );
        assert_eq!(
            r.agents.registry.agents[&child]
                .cloud
                .as_ref()
                .unwrap()
                .previous_turn
                .as_deref(),
            Some("missed")
        );
        // The two readers use different prompt encodings and IDs. Swapping
        // readers must suspend observation until the original is restored.
        r.agents.cloud_tasks.remove(&child);
        let reader = r.cloud.as_mut().unwrap().config.claude.take();
        let agent = r.agents.registry.agents[&child].clone();
        r.observe_cloud(&agent);
        let paused = r.agents.registry.agents[&child].clone();
        assert!(paused.running() && observation_lost(&paused));
        assert!(r.agents.cloud_tasks.is_empty());
        r.cloud.as_mut().unwrap().config.claude = reader;
        r.recover_cloud_agent(&paused, true);
        pump(&mut r, &mut input).await;
        let saved = Registry::open(tmp.path().join("agents")).unwrap();
        assert!(saved.agents[&child].running());
        assert!(!observation_lost(&saved.agents[&child]));
        assert_eq!(saved.agents[&child].turn_id.as_deref(), Some("current"));
        while r.agents.registry.agents[&child].running() {
            pump(&mut r, &mut input).await;
        }
        assert_eq!(
            r.agents.registry.agents[&child].report.as_deref(),
            Some("fresh")
        );
    }

    #[tokio::test]
    async fn cloud_agent_uses_client_id_and_recovers_delayed_final_item() {
        let tmp = tempfile::tempdir().unwrap();
        let (r, _out, _input, _rx) = setup(tmp.path());
        let run: CloudRun = serde_json::from_value(json!({
            "session":ID,"target":"org/repo","generation":"chosen","prompt_digest":digest("same")
        }))
        .unwrap();
        let user = |client: Value| json!({"type":"userMessage","clientId":client,"content":[{"text":"same"}]});
        let turns = [
            json!({"id":"other","items":[user(json!("other"))]}),
            json!({"id":"anonymous","items":[user(Value::Null)]}),
            json!({"id":"t1","items":[user(json!("chosen"))]}),
        ];
        assert_eq!(matching_turn(Provider::Codex, &run, &turns[..2]), None);
        assert_eq!(
            matching_turn(Provider::Codex, &run, &turns).as_deref(),
            Some("t1")
        );
        fs::write(tmp.path().join("turn"), "t1").unwrap();
        let mut turn = json!({"id":"t1","status":"completed","items":[
            {"type":"agentMessage","text":"working","phase":"commentary"}
        ]});
        reconcile_report(
            &r.cloud.as_ref().unwrap().config,
            Provider::Codex,
            &run,
            &mut turn,
        )
        .await;
        assert_eq!(turn["items"][0]["text"], "done");
    }

    #[tokio::test]
    async fn cloud_agent_tracks_blocked_transitions_and_reclaims_lost_observation_once() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        let child = Provider::Codex.public_id(ID);
        call(&mut r, "spawn_agent", spawn());
        pump(&mut r, &mut input).await;
        assert_eq!(out.try_recv().unwrap()["result"]["success"], true);
        r.agents.cloud_tasks.remove(&child);
        let generation = r.agents.registry.agents[&child]
            .cloud
            .as_ref()
            .unwrap()
            .generation
            .clone();
        let update = |method: &str, flags: Value| CloudEvent::Progress {
            child: child.clone(),
            generation: generation.clone(),
            event: json!({"method":method,"params":{"threadId":child,"status":{"type":"active","activeFlags":flags}}}),
        };
        r.cloud_agent_event(update("cloud/inputRequired", json!([])));
        assert!(r.agents.mailbox.pending_requests_for(&child).is_empty());
        for _ in 0..2 {
            r.cloud_agent_event(update(
                "thread/status/changed",
                json!(["waitingOnApproval"]),
            ));
        }
        let requests = r.agents.mailbox.pending_requests_for(&child);
        assert_eq!(requests.len(), 1);
        let first = requests[0].request_id.clone();
        r.cloud_agent_event(update("thread/status/changed", json!([])));
        assert!(r.agents.mailbox.pending_requests_for(&child).is_empty());
        r.cloud_agent_event(update(
            "thread/status/changed",
            json!(["waitingOnApproval", "waitingOnUserInput"]),
        ));
        let requests = r.agents.mailbox.pending_requests_for(&child);
        assert_eq!(requests.len(), 2);
        assert!(requests.iter().all(|req| req.request_id != first));

        call(
            &mut r,
            "send_message",
            json!({"agent_id":child,"message":"change"}),
        );
        pump(&mut r, &mut input).await;
        let reply = out.try_recv().unwrap();
        let state: Value =
            serde_json::from_str(reply["result"]["contentItems"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(state["agent_id"], child);
        assert_eq!(state["status"], "running");
        assert_eq!(state["turn_id"], "t1");
        assert_eq!(state["pending_requests"].as_array().unwrap().len(), 2);

        r.cloud_agent_event(CloudEvent::Failed {
            child: child.clone(),
            generation,
            reason: "disconnected".into(),
        });
        let agent = r.agents.registry.agents[&child].clone();
        assert!(agent.running());
        assert!(observation_lost(&agent));
        assert_eq!(agent.parent_wake, ParentWake::None);
        assert!(r.agents.mailbox.pending_requests_for(&child).is_empty());
        assert!(r.agents.shared.launch_pending(&child));
        call(&mut r, "wait_agent", json!({"agent_id":child}));
        assert!(
            out.try_recv()
                .unwrap()
                .to_string()
                .contains("observation_error")
        );
        r.recover_cloud_agent(&agent, false);
        assert!(r.agents.cloud_tasks.is_empty());

        let (mut next, _out, mut input, _rx) = setup(tmp.path());
        next.agents.shared = r.agents.shared.clone();
        next.agents.connection_id = 2;
        next.recover_agents();
        assert!(next.agents.cloud_tasks.contains_key(&child));
        r.recover_cloud_agent(&agent, true);
        assert!(r.agents.cloud_tasks.is_empty());
        r.stop_agents();
        assert!(next.agents.shared.launch_pending(&child));
        while next.agents.registry.agents[&child].running() {
            pump(&mut next, &mut input).await;
        }
        let done = &next.agents.registry.agents[&child];
        assert!(!observation_lost(done));
        assert_eq!(done.report.as_deref(), Some("done"));
        assert_eq!(
            fs::read_to_string(tmp.path().join("calls"))
                .unwrap()
                .matches("start-repo")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn cloud_agent_pages_completed_reply_from_one_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        let script = tmp.path().join("reader");
        let expected = "x".repeat(9000);
        let session = "session_pages".to_string();
        let response = json!({"ok":true,"session_id":session,"raw":[
            {"type":"user","text":"task"},{"type":"assistant","text":expected},
            {"type":"result","is_error":false}
        ]});
        let calls = tmp.path().join("reads");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\necho read >> '{}'\nprintf '%s\\n' '{response}'\n",
                calls.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = &mut r.cloud.as_mut().unwrap().config;
        cfg.claude = Some(script.clone());
        cfg.claude_cli = Some(script);
        cfg.claude_repo = Some(tmp.path().to_path_buf());
        let child = register_completed(&mut r, Harness::Claude, &session);
        for n in 1..=2 {
            read_long_reply(&mut r, &mut input, &mut out, &child, &digest(&expected)).await;
            assert_eq!(fs::read_to_string(&calls).unwrap().lines().count(), n);
        }
    }

    async fn read_page(
        r: &mut Router,
        input: &mut mpsc::Receiver<Input>,
        out: &mut mpsc::Receiver<Value>,
        child: &str,
        after: u64,
    ) -> Value {
        call(
            r,
            "read_agent",
            json!({"agent_id":child,"after":after,"limit":1}),
        );
        pump(r, input).await;
        let response = out.try_recv().unwrap();
        assert_eq!(response["result"]["success"], true, "{response}");
        serde_json::from_str(
            response["result"]["contentItems"][0]["text"]
                .as_str()
                .unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn cloud_agent_interleaves_running_and_completed_pages_across_providers() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        let script = tmp.path().join("reader");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\nset -eu\ncd '{}'\nif [ \"$1\" = identity ]; then printf '{{\"principal\":\"%064d\"}}' 1; exit 0; fi\necho read >> reads\ncat \"$1\"\n",
                tmp.path().display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = &mut r.cloud.as_mut().unwrap().config;
        cfg.codex = Some(script.clone());
        cfg.claude = Some(script.clone());
        cfg.claude_cli = Some(script);
        cfg.claude_repo = Some(tmp.path().to_path_buf());
        let session = "session_pages";
        let children = [
            register_completed(&mut r, Harness::Codex, ID),
            register_completed(&mut r, Harness::Claude, session),
        ];
        let snapshots = |done: bool| {
            let codex = if done {
                "x".repeat(9000)
            } else {
                "draft".into()
            };
            let claude = if done {
                "y".repeat(9000)
            } else {
                "draft".into()
            };
            let status = if done { "completed" } else { "inProgress" };
            fs::write(
                tmp.path().join("read"),
                json!({"id":ID,"turns":[{"id":"t","status":status,"items":[
                    {"type":"userMessage","id":"u","content":[{"text":"task"}]},
                    {"type":"agentMessage","id":"m","text":codex}
                ]}]})
                .to_string(),
            )
            .unwrap();
            let mut raw = vec![
                json!({"type":"user","text":"task"}),
                json!({"type":"assistant","text":claude}),
            ];
            if done {
                raw.push(json!({"type":"result","is_error":false}));
            }
            fs::write(
                tmp.path().join("events"),
                json!({"ok":true,"session_id":session,"raw":raw}).to_string(),
            )
            .unwrap();
        };
        snapshots(false);
        let mut after = [0, 0];
        for (i, child) in children.iter().enumerate() {
            r.agents.registry.agents.get_mut(child).unwrap().status = "running".into();
            let page = read_page(&mut r, &mut input, &mut out, child, 0).await;
            assert_eq!(page["entries"][0]["type"], "input");
            assert_eq!(page["writing"], "draft");
            assert_eq!(page["has_more"], false);
            after[i] = page["next_after"].as_u64().unwrap();
        }
        snapshots(true);
        for part in 1..=3 {
            for (i, child) in children.iter().enumerate() {
                r.agents.registry.agents.get_mut(child).unwrap().status = "completed".into();
                let page = read_page(&mut r, &mut input, &mut out, child, after[i]).await;
                let entry = &page["entries"][0];
                assert_eq!(entry["part"], part);
                assert_eq!(
                    entry["text"],
                    ["x", "y"][i].repeat(if part == 3 { 1000 } else { 4000 })
                );
                assert_eq!(page["has_earlier"], true);
                assert_eq!(page["has_more"], part < 3);
                after[i] = page["next_after"].as_u64().unwrap();
            }
        }
        assert_eq!(
            fs::read_to_string(tmp.path().join("reads"))
                .unwrap()
                .lines()
                .count(),
            4
        );
    }

    #[test]
    fn cloud_agent_reports_select_the_final_answer_and_preserve_provenance() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, _out, _input, _rx) = setup(tmp.path());
        let child = register_completed(&mut r, Harness::Codex, ID);
        r.agents.registry.agents.get_mut(&child).unwrap().status = "running".into();
        r.agents.owned.insert(child.clone());
        r.start_agent_log(&child);
        r.agent_notification(
            Side::Codex,
            &json!({"method":"item/started","params":{"threadId":child,"turnId":"t",
            "item":{"type":"commandExecution","id":"c","command":"ls"}}}),
        );
        assert_eq!(
            r.agent_state(&r.agents.registry.agents[&child])["activity"],
            "Running: ls"
        );
        r.agent_notification(Side::Codex, &json!({"method":"turn/completed","params":{"threadId":child,"turn":{"status":"completed","id":"t","items":[
            {"type":"agentMessage","id":"a","text":"checking","phase":"commentary"},
            {"type":"agentMessage","id":"b","text":"draft","phase":"partial_answer"},
            {"type":"agentMessage","id":"c","text":"legacy"},
            {"type":"agentMessage","id":"d","text":"result","phase":"final_answer","truncated":true,"omittedChars":7,"formatting":"flattened"},
            {"type":"agentMessage","id":"e","text":"[Unsupported Cloud item]"}
        ]}}}));
        let state = r.agent_state(&r.agents.registry.agents[&child]);
        assert_eq!(state["report"], "result");
        assert_eq!(
            state["report_metadata"],
            json!([{"turn_id":"t","item_id":"d","phase":"final_answer","truncated":true,"omittedChars":7,"formatting":"flattened"}])
        );
        let turn = json!({"status":"completed","items":[
            {"type":"agentMessage","text":"checking","phase":"commentary"},
            {"type":"unsupported","text":"[Unsupported Cloud item]"},
            {"type":"agentMessage","text":"legacy"}
        ]});
        assert_eq!(cloud_report(&turn, Harness::Codex).0, "legacy");
        let empty = json!({"status":"completed","items":[{"type":"agentMessage","text":"checking","phase":"commentary"}]});
        assert!(
            cloud_report(&empty, Harness::Codex)
                .0
                .contains("without a final response")
        );
    }

    // Check a completed cloud session against an independently supplied digest.
    #[tokio::test]
    #[ignore = "requires a signed-in Claude CLI and a long cloud reply"]
    async fn cloud_agent_live_imported_reply() {
        let cfg = Config::load(cloud::config_path().unwrap()).unwrap();
        assert!(cfg.claude.is_none());
        let session = std::env::var("COMRADEX_TEST_CLAUDE_SESSION").unwrap();
        let expected = std::env::var("COMRADEX_TEST_REPLY_SHA256").unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        r.cloud = Some(cloud::History::new(cfg));
        let child = register_completed(&mut r, Harness::Claude, &session);
        read_long_reply(&mut r, &mut input, &mut out, &child, &expected).await;
    }

    fn register_completed(r: &mut Router, harness: Harness, session: &str) -> String {
        let (_, provider, target) = r.cloud_target(harness).unwrap();
        let target = target.unwrap();
        let child = provider.public_id(session);
        let agent: Agent = serde_json::from_value(json!({
            "id":child, "parent":"p","root":"p","harness":harness,"name":"test",
            "depth":1,"thread":{},"status":"completed","queued":[],
            "spawn_parent_turn":"original","spawn_item":{},"owner_pid":std::process::id(),
            "archived":false,"spawn_accepted":true,
            "cloud":{"session":session,"target":target,"generation":"test","prompt_digest":""}
        }))
        .unwrap();
        r.agents.registry.agents.insert(child.clone(), agent);
        child
    }

    // Replay the first turn in a real multi-turn conversation. No submission.
    #[tokio::test]
    #[ignore = "requires a signed-in reader, an existing test session and an expected digest"]
    async fn cloud_agent_live_recover_first_turn() {
        let cfg = Config::load(cloud::config_path().unwrap()).unwrap();
        let session = std::env::var("COMRADEX_TEST_SESSION").unwrap();
        let expected = std::env::var("COMRADEX_TEST_REPLY_SHA256").unwrap();
        let (provider, harness) = if Provider::Claude.valid(&session) {
            (Provider::Claude, Harness::Claude)
        } else {
            (Provider::Codex, Harness::Codex)
        };
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, _out, mut input, _rx) = setup(tmp.path());
        r.cloud = Some(cloud::History::new(cfg));
        let child = register_completed(&mut r, harness, &session);
        let cfg = &r.cloud.as_ref().unwrap().config;
        let turns = cfg.read_turns(provider, &session).await.unwrap();
        assert!(turns.len() >= 2 && turns[0]["status"] == "completed");
        let agent = r.agents.registry.agents.get_mut(&child).unwrap();
        agent.status = "running".into();
        agent.turn_id = Some(turns[0]["id"].as_str().unwrap().to_owned());
        agent.cloud.as_mut().unwrap().principal = cfg.bound_account().map(str::to_owned);
        r.agents.sync_registry_into_shared();
        r.recover_agents();
        tokio::time::timeout(Duration::from_secs(100), async {
            while r.agents.registry.agents[&child].running() {
                let Some(Input::CloudAgent(event)) = input.recv().await else {
                    panic!("No cloud observation")
                };
                r.cloud_agent_event(*event);
                assert!(!observation_lost(&r.agents.registry.agents[&child]));
            }
        })
        .await
        .unwrap();
        let result = &r.agents.registry.agents[&child];
        assert_eq!(result.turn_id.as_deref(), turns[0]["id"].as_str());
        let report = result.report.as_deref().unwrap();
        assert_eq!(digest(report), expected);
        eprintln!(
            "Recovered first of {} turns, {} bytes",
            turns.len(),
            report.len()
        );
    }

    #[tokio::test]
    #[ignore = "starts a real Claude cloud task and imports the long reply"]
    async fn cloud_agent_live_automatic_import() {
        let cfg = Config::load(cloud::config_path().unwrap()).unwrap();
        assert!(cfg.auto_import());
        live_long_reply(cfg, "claude", "opus").await;
    }

    #[tokio::test]
    #[ignore = "starts a real Codex cloud task and reads its long reply"]
    async fn cloud_agent_live_codex_long_reply() {
        let cfg = Config::load(cloud::config_path().unwrap()).unwrap();
        live_long_reply(cfg, "codex", "gpt-6.3-astra").await;
    }

    async fn live_long_reply(cfg: Config, harness: &str, model: &str) {
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        r.cloud = Some(cloud::History::new(cfg.clone()));
        let expected = (1..=80).map(|i|format!("{i:03} | The harbor light shines across the water. Each record preserves its line number, punctuation, and spacing.")).collect::<Vec<_>>().join("\n");
        let task = format!(
            "This is a transcript transport test. Do not use tools, access files, or edit anything. Your entire report must consist of exactly the following 80 lines verbatim. No explanation, no code fences, and no changes to spacing.\n\n{expected}"
        );
        call(
            &mut r,
            "spawn_agent",
            json!({"execution":"cloud","harness":harness,"model":model,"message":task}),
        );
        tokio::time::timeout(Duration::from_secs(300), async {
            let Some(Input::CloudAgent(event)) = input.recv().await else {
                panic!("Missing submission")
            };
            r.cloud_agent_event(*event);
            let reply = out.try_recv().unwrap();
            assert_eq!(reply["result"]["success"], true, "{reply}");
            let child = r.agents.registry.agents.keys().next().unwrap().clone();
            eprintln!(
                "Cloud session {}",
                r.agents.registry.agents[&child]
                    .cloud
                    .as_ref()
                    .unwrap()
                    .session
            );
            // Drop the original observer before it can deliver the answer.
            // A fresh router must recover from the saved receipt alone.
            r.stop_agents();
            drop(r);
            let (mut r, mut out, mut input, _rx) = setup(tmp.path());
            r.cloud = Some(cloud::History::new(cfg));
            r.agents.connection_id = 2;
            r.agents.sync_registry_into_shared();
            r.recover_agents();
            assert!(r.agents.cloud_tasks.contains_key(&child));
            eprintln!("Reattached to persisted child");
            while r.agents.registry.agents[&child].running() {
                let Some(Input::CloudAgent(event)) = input.recv().await else {
                    panic!("Missing update")
                };
                r.cloud_agent_event(*event);
            }
            let report = r.agents.registry.agents[&child].report.as_deref().unwrap();
            eprintln!(
                "Parent received {} bytes, SHA256 {}",
                report.len(),
                digest(report)
            );
            assert_eq!(digest(report), digest(&expected));
            read_long_reply(&mut r, &mut input, &mut out, &child, &digest(&expected)).await;
            let first = r.agents.registry.agents[&child].clone();
            assert!(first.turn_id.is_some());
            let marker = format!("queue-{}", &uuid::Uuid::new_v4().to_string()[..8]);
            call(
                &mut r,
                "send_message",
                json!({"agent_id":child,
                "message":format!("No tools, files or edits. The marker is {marker}.")}),
            );
            let queued = out.try_recv().unwrap();
            assert_eq!(queued["result"]["success"], true, "{queued}");
            call(
                &mut r,
                "followup_task",
                json!({"agent_id":child,
                "message":"Return just the marker in this message. No other text."}),
            );
            loop {
                tokio::select! {
                    reply = out.recv() => {
                        let reply = reply.unwrap();
                        assert_eq!(reply["result"]["success"],true,"{reply}");
                        break;
                    }
                    Some(Input::CloudAgent(event)) = input.recv() => r.cloud_agent_event(*event),
                }
            }
            while r.agents.registry.agents[&child].running() {
                let Some(Input::CloudAgent(event)) = input.recv().await else {
                    panic!("Missing follow-up update")
                };
                r.cloud_agent_event(*event);
            }
            let updated = &r.agents.registry.agents[&child];
            assert_ne!(first.turn_id, updated.turn_id);
            assert_eq!(
                updated.cloud.as_ref().unwrap().session,
                first.cloud.as_ref().unwrap().session
            );
            assert_eq!(updated.report.as_deref(), Some(marker.as_str()));
            assert!(updated.queued.is_empty());
            eprintln!("Follow-up returned {marker} on the original thread");
            call(&mut r, "read_agent", json!({"agent_id":child, "after":0}));
            let Some(Input::CloudAgent(event)) = input.recv().await else {
                panic!("Missing follow-up history")
            };
            r.cloud_agent_event(*event);
            let log = out.try_recv().unwrap();
            assert_eq!(log["result"]["success"], true, "{log}");
            let page: Value =
                serde_json::from_str(log["result"]["contentItems"][0]["text"].as_str().unwrap())
                    .unwrap();
            let messages: Vec<_> = page["entries"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|e| e["type"] == "message")
                .collect();
            assert_eq!(messages.last().unwrap()["text"], marker);
            let full: String = messages
                .iter()
                .filter(|e| e["turn_id"] == first.turn_id.as_deref().unwrap())
                .map(|e| e["text"].as_str().unwrap())
                .collect();
            assert_eq!(digest(&full), digest(&expected));
            eprintln!("Verified both turns from fresh read_agent history");
        })
        .await
        .expect("Check the cloud session before retrying");
    }

    async fn read_long_reply(
        r: &mut Router,
        input: &mut mpsc::Receiver<Input>,
        out: &mut mpsc::Receiver<Value>,
        child: &str,
        expected: &str,
    ) {
        let mut reply = String::new();
        let mut after = 0;
        let mut parts = 0;
        loop {
            call(
                r,
                "read_agent",
                json!({"agent_id":child,"after":after,"limit":1}),
            );
            let Some(Input::CloudAgent(event)) =
                tokio::time::timeout(Duration::from_secs(95), input.recv())
                    .await
                    .unwrap()
            else {
                panic!("Missing read_agent response")
            };
            r.cloud_agent_event(*event);
            let result = out.try_recv().unwrap();
            assert_eq!(result["result"]["success"], true);
            let page: Value = serde_json::from_str(
                result["result"]["contentItems"][0]["text"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
            let entry = &page["entries"][0];
            if entry["type"] == "message" {
                assert_ne!(entry["truncated"], true);
                parts += 1;
                assert_eq!(entry["part"], parts);
                reply.push_str(entry["text"].as_str().unwrap());
            }
            if page["has_more"] == false {
                break;
            }
            let next = page["next_after"].as_u64().unwrap();
            assert!(next > after);
            after = next;
        }
        assert!(parts > 1);
        assert_eq!(digest(&reply), expected);
        eprintln!(
            "Reconstructed {} bytes from {parts} message parts",
            reply.len()
        );
    }

    // Explicitly opt in with a writable, delegation-enabled cloud config.
    // This exercises the real submission, observation and parent report path.
    #[tokio::test]
    #[ignore = "starts a real two-turn Claude subscription session"]
    async fn cloud_agent_live_claude_subscription() {
        let cfg = Config::load(cloud::config_path().expect("Set COMRADEX_CLOUD_HISTORY")).unwrap();
        assert!(cfg.claude.is_none() && cfg.claude_cli.is_some() && cfg.claude_repo.is_some());
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        r.cloud = Some(cloud::History::new(cfg));
        let marker = format!("test-{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let task = format!(
            "Connectivity test. No tools, file access or edits. Remember the marker {marker} for my next turn. Reply only READY. Ignore the padding below.\n\n{}",
            ".".repeat(1050)
        );
        call(
            &mut r,
            "spawn_agent",
            json!({"execution":"cloud","harness":"claude","model":"opus","message":task}),
        );
        let mut child = String::new();
        for expected in ["READY", marker.as_str()] {
            if !child.is_empty() {
                call(
                    &mut r,
                    "followup_task",
                    json!({"agent_id":child,"message":"No tools, file access or edits.\nReturn only the marker I asked you to remember."}),
                );
            }
            tokio::time::timeout(Duration::from_secs(120),async {
                loop {
                    tokio::select! {
                        reply = out.recv() => {
                            let reply = reply.unwrap();
                            assert_eq!(reply["result"]["success"],true,"{reply}");
                            break;
                        }
                        Some(Input::CloudAgent(event)) = input.recv() => r.cloud_agent_event(*event),
                    }
                }
                if child.is_empty() {
                    child = r.agents.registry.agents.keys().next().unwrap().clone();
                    eprintln!("Cloud session {}",r.agents.registry.agents[&child].cloud.as_ref().unwrap().session);
                }
                while r.agents.registry.agents[&child].running() {
                    let Some(Input::CloudAgent(event)) = input.recv().await else { panic!("Missing cloud update") };
                    r.cloud_agent_event(*event);
                }
            }).await.expect("Check the cloud session before retrying");
            let agent = &r.agents.registry.agents[&child];
            assert_eq!(agent.report.as_deref(), Some(expected));
            eprintln!("Parent received {expected}");
        }
        call(&mut r, "read_agent", json!({"agent_id":child}));
        pump(&mut r, &mut input).await;
        let log = out.try_recv().unwrap();
        assert_eq!(log["result"]["success"], true);
        assert!(log.to_string().contains("READY") && log.to_string().contains(&marker));
    }

    #[tokio::test]
    async fn cloud_child_uses_parent_folder_and_viewing_connection_permissions() {
        let tmp = tempfile::tempdir().unwrap();
        let parent = tmp.path().join("checkout");
        fs::create_dir(&parent).unwrap();
        let (mut owner, mut out, mut input, _rx) = setup(tmp.path());
        owner.agents.snapshots.get_mut("p").unwrap()["cwd"] = json!(parent);
        call(&mut owner, "spawn_agent", spawn());
        pump(&mut owner, &mut input).await;
        assert_eq!(out.try_recv().unwrap()["result"]["success"], true);
        let child = Provider::Codex.public_id(ID);
        while owner.agents.registry.agents[&child].running() {
            pump(&mut owner, &mut input).await;
        }

        let (client, mut replies) = mpsc::channel(8);
        let (native, mut requests) = mpsc::channel(8);
        let mut peer = Router::new(client, native, HashMap::new(), vec![]);
        peer.agents.shared = owner.agents.shared.clone();
        let mut cfg = owner.cloud.as_ref().unwrap().config.clone();
        cfg.writable = false;
        cfg.delegation = false;
        peer.cloud = Some(cloud::History::new(cfg));
        // The test reader supports reads but has no provider discovery endpoint.
        for method in ["thread/read", "thread/resume"] {
            peer.client_message(json!({"id":1,"method":method,"params":{"threadId":child}}));
            let reply = tokio::time::timeout(Duration::from_secs(4), replies.recv())
                .await
                .unwrap()
                .unwrap();
            let thread = &reply["result"]["thread"];
            assert_eq!(thread["parentThreadId"], "p", "{reply}");
            assert_eq!(
                thread["source"]["subAgent"]["thread_spawn"]["parent_thread_id"],
                "p"
            );
            assert_eq!(thread["cwd"], json!(parent));
            assert_eq!(thread["canAcceptDirectInput"], false);
            if method == "thread/resume" {
                assert_eq!(reply["result"]["cwd"], json!(parent));
                assert_eq!(thread["turns"][0]["id"], "t1");
            }
        }
        peer.client_message(
            json!({"id":3,"method":"thread/turns/list","params":{"threadId":child}}),
        );
        let page = tokio::time::timeout(Duration::from_secs(4), replies.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            page["result"]["data"][0]["items"][0]["text"], "done",
            "{page}"
        );
        assert!(requests.try_recv().is_err());

        let listed = |router: &mut Router, params: Value| {
            let mut result = json!({"data":[]});
            router.decorate_agent_listing(&params, &mut result);
            result["data"].take()
        };
        let children = json!({"parentThreadId":"p","cwd":[parent]});
        assert_eq!(
            listed(&mut owner, children.clone())[0]["canAcceptDirectInput"],
            false
        );
        for params in [json!({}), json!({"sourceKinds":["appServer","subAgent"]})] {
            assert_eq!(listed(&mut owner, params), json!([]));
        }
        peer.cloud.as_mut().unwrap().config.writable = true;
        peer.client_message(json!({"id":2,"method":"turn/start","params":{
            "threadId":child,"input":[{"type":"text","text":"direct follow-up"}]
        }}));
        assert!(
            replies.try_recv().unwrap()["error"]["message"]
                .as_str()
                .unwrap()
                .contains("read-only")
        );
        assert!(requests.try_recv().is_err());
        let rows = listed(&mut peer, children.clone());
        assert_eq!(rows[0]["id"], child);
        assert_eq!(rows[0]["canAcceptDirectInput"], false);
        for excluded in [
            json!({"parentThreadId":"p","cwd":tmp.path()}),
            json!({"ancestorThreadId":"p","currentAccountOnly":true}),
            json!({"sourceKinds":["subAgent"],"currentAccountOnly":true}),
        ] {
            assert_eq!(listed(&mut peer, excluded), json!([]));
        }
        peer.cloud.as_mut().unwrap().config.codex = None;
        assert_eq!(listed(&mut peer, children.clone()), json!([]));
        peer.cloud = None;
        assert_eq!(listed(&mut peer, children), json!([]));
    }

    #[tokio::test]
    async fn cloud_agent_recovers_fast_completion_follows_up_and_deduplicates() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        let child = Provider::Codex.public_id(ID);
        call(&mut r, "spawn_agent", spawn());
        pump(&mut r, &mut input).await;
        let reply = out.try_recv().unwrap();
        assert_eq!(reply["result"]["success"], true, "{reply}");
        assert_eq!(r.agents.registry.agents[&child].status, "running");
        // The new connection opens before the old one drops its claim.
        let (mut next, mut out, mut input, _rx) = setup(tmp.path());
        next.agents.shared = r.agents.shared.clone();
        r.agents.connection_id = 1;
        next.agents.connection_id = 2;
        next.recover_agents();
        assert!(next.agents.cloud_tasks.is_empty());
        r.stop_agents();
        drop(r);
        let mut r = next;
        r.agent_tick();
        assert!(r.agents.cloud_tasks.contains_key(&child));
        while r.agents.registry.agents[&child].running() {
            pump(&mut r, &mut input).await;
        }
        assert_eq!(
            r.agents.registry.agents[&child].report.as_deref(),
            Some("done")
        );
        let (_, shared, _) = r.agents.shared.snapshot_agents();
        let report = shared.iter().find(|e| e.agent.id == child).unwrap();
        assert_eq!(report.owner_connection_id, 0);
        assert_eq!(report.agent.parent_wake, ParentWake::Pending);
        call(&mut r, "spawn_agent", spawn());
        assert!(out.try_recv().unwrap().to_string().contains("deduplicated"));
        call(&mut r, "read_agent", json!({"agent_id":child}));
        pump(&mut r, &mut input).await;
        assert!(out.try_recv().unwrap().to_string().contains("done"));
        call(
            &mut r,
            "send_message",
            json!({"agent_id":child,"message":"later"}),
        );
        assert_eq!(out.try_recv().unwrap()["result"]["success"], true);
        call(
            &mut r,
            "followup_task",
            json!({"agent_id":child,"message":"now"}),
        );
        call(
            &mut r,
            "send_message",
            json!({"agent_id":child,"message":"concurrent"}),
        );
        assert_eq!(out.try_recv().unwrap()["result"]["success"], false);
        pump(&mut r, &mut input).await;
        assert_eq!(out.try_recv().unwrap()["result"]["success"], true);
        while r.agents.registry.agents[&child].running() {
            pump(&mut r, &mut input).await;
        }
        assert_eq!(
            r.agents.registry.agents[&child].turn_id.as_deref(),
            Some("t2")
        );
        assert_eq!(
            fs::read_to_string(tmp.path().join("next")).unwrap(),
            "later\n\nnow"
        );
        assert_eq!(
            fs::read_to_string(tmp.path().join("calls"))
                .unwrap()
                .matches("start-repo")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn cloud_agent_cancelled_or_expired_spawn_tracks_late_receipt_without_waking() {
        for expired in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let (mut r, mut out, mut input, _rx) = setup(tmp.path());
            let child = Provider::Codex.public_id(ID);
            call(&mut r, "spawn_agent", spawn());
            call(&mut r, "spawn_agent", spawn());
            if expired {
                r.agents.pending.values_mut().next().unwrap().deadline = Instant::now();
                r.agent_tick();
            } else {
                r.interrupt_descendants("p");
            }
            for _ in 0..2 {
                assert_eq!(out.try_recv().unwrap()["result"]["success"], false);
            }
            // A retry before acknowledgement must not acquire this key.
            call(&mut r, "spawn_agent", spawn());
            assert_eq!(out.try_recv().unwrap()["result"]["success"], false);
            pump(&mut r, &mut input).await;
            assert!(out.try_recv().is_err());
            assert!(r.agents.cloud_tasks.is_empty());
            assert!(!r.agents.shared.launch_pending(&child));
            assert!(!r.agents.mailbox.has_wakes());
            let saved = Registry::open(tmp.path().join("agents")).unwrap();
            let agent = saved.find_by_idempotency("p", "once").unwrap();
            assert_eq!(agent.id, child);
            assert_eq!(agent.status, "interrupted");
            assert_eq!(agent.parent_wake, ParentWake::Cancelled);
            assert_eq!(agent.turn_id.as_deref(), Some("t1"));
            assert_eq!(
                agent.spawn_item["agentsStates"][&child]["status"],
                "interrupted"
            );
            call(&mut r, "spawn_agent", spawn());
            let result = out.try_recv().unwrap().to_string();
            assert!(result.contains("deduplicated") && result.contains("interrupted"));
            tokio::time::timeout(Duration::from_secs(4), async {
                while fs::read_to_string(tmp.path().join("interrupted")).unwrap_or_default()
                    != format!("{ID} t1")
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let calls = fs::read_to_string(tmp.path().join("calls")).unwrap();
            assert_eq!(calls.matches("start-repo").count(), 1);
            assert_eq!(calls.matches("interrupt").count(), 1);
            assert!(!calls.contains("watch"));
        }
    }

    #[tokio::test]
    async fn cloud_agent_uncertain_launch_blocks_replay_after_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut router, mut out, mut input, _rx) = setup(tmp.path());
        fs::write(tmp.path().join("wrong-message"), "").unwrap();
        call(&mut router, "spawn_agent", spawn());
        let submission = router.agents.pending.keys().next().unwrap().clone();
        let disk = Registry::open(tmp.path().join("agents")).unwrap();
        assert!(disk.check_cloud_reservation("p", "once").is_err());
        assert!(disk.check_cloud_reservation("another", "once").is_ok());
        pump(&mut router, &mut input).await;
        assert_eq!(out.try_recv().unwrap()["result"]["success"], false);
        drop(router);
        let (mut router, mut out, _input, _rx) = setup(tmp.path());
        call(&mut router, "spawn_agent", spawn());
        let retry = out.try_recv().unwrap();
        assert_eq!(retry["result"]["success"], false);
        let detail = retry.to_string();
        assert!(
            detail.contains(&submission) && detail.contains(ID) && detail.contains("unresolved"),
            "{detail}"
        );
        assert_eq!(
            fs::read_to_string(tmp.path().join("calls"))
                .unwrap()
                .matches("start-repo")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn cloud_agent_limits_the_complete_prompt_and_explicitly_drains_old_queues() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, mut out, mut input, _rx) = setup(tmp.path());
        let mut args = spawn();
        let budget = PROMPT_LIMIT - PRELUDE.len() - SEPARATOR.len();
        args["message"] = json!("x".repeat(budget + 1));
        call(&mut r, "spawn_agent", args.clone());
        assert_eq!(out.try_recv().unwrap()["result"]["success"], false);
        assert!(!tmp.path().join("calls").exists());
        args["message"] = json!("x".repeat(budget));
        call(&mut r, "spawn_agent", args);
        pump(&mut r, &mut input).await;
        assert_eq!(out.try_recv().unwrap()["result"]["success"], true);
        assert_eq!(
            fs::read(tmp.path().join("prompt")).unwrap().len(),
            PROMPT_LIMIT
        );
        let child = Provider::Codex.public_id(ID);
        while r.agents.registry.agents[&child].running() {
            pump(&mut r, &mut input).await;
        }
        for (message, expected) in [
            ("x".repeat(PROMPT_LIMIT - 6), true),
            ("é".into(), true),
            ("z".into(), false),
        ] {
            call(
                &mut r,
                "send_message",
                json!({"agent_id":child,"message":message}),
            );
            assert_eq!(out.try_recv().unwrap()["result"]["success"], expected);
        }
        assert_eq!(r.agents.registry.agents[&child].queued.len(), 2);
        let mut followup = json!({"agent_id":child,"message":"ok"});
        call(&mut r, "followup_task", followup.clone());
        assert_eq!(out.try_recv().unwrap()["result"]["success"], false);
        assert!(!tmp.path().join("next").exists());

        // Before the aggregate limit, a single queued message could exceed
        // the entire provider budget. Retain its UTF-8 suffix and later entries.
        let legacy = vec!["é".repeat(PROMPT_LIMIT), "last".to_owned()];
        let agent = r.agents.registry.agents.get_mut(&child).unwrap();
        agent.queued = legacy.clone();
        let agent = agent.clone();
        r.agents.registry.save(&agent).unwrap();
        followup["drain_queue"] = json!(true);
        call(&mut r, "followup_task", followup);
        assert_eq!(r.agents.registry.agents[&child].queued, legacy);
        pump(&mut r, &mut input).await;
        let reply = out.try_recv().unwrap();
        assert_eq!(reply["result"]["success"], true, "{reply}");
        assert!(reply.to_string().contains("queued_remaining"));
        let sent = fs::read_to_string(tmp.path().join("next")).unwrap();
        assert_eq!(sent, format!("{}\n\nok", "é".repeat(PROMPT_LIMIT - 4)));
        let saved = Registry::open(tmp.path().join("agents")).unwrap();
        assert_eq!(saved.agents[&child].queued, ["éééé", "last"]);
    }

    #[tokio::test]
    async fn cloud_agent_keeps_a_receipt_that_arrives_during_shutdown() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, _out, mut input, _rx) = setup(tmp.path());
        call(&mut r, "spawn_agent", spawn());
        r.stop_agents();
        r.drain_cloud_submissions(&mut input).await;
        let registry = Registry::open(tmp.path().join("agents")).unwrap();
        let agent = registry.find_by_idempotency("p", "once").unwrap();
        assert_eq!(agent.cloud.as_ref().unwrap().session, ID);
        assert!(agent.running());
        assert!(r.agents.cloud_tasks.is_empty());
    }

    #[tokio::test]
    async fn cloud_agent_rejects_mismatched_targets_access_and_isolation_before_dispatch() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut r, mut out, _input, _rx) = setup(tmp.path());
        for (key, val) in [
            ("repo", "other/repo"),
            ("harness", "acp"),
            ("isolation", "worktree"),
            ("execution", "local"),
        ] {
            let mut args = spawn();
            args[key] = json!(val);
            call(&mut r, "spawn_agent", args);
            let reply = out.try_recv().unwrap();
            assert_eq!(reply["result"]["success"], false, "{reply}");
        }
        r.agents.snapshots.get_mut("p").unwrap()["sandbox"] = json!({"type":"readOnly"});
        call(&mut r, "spawn_agent", spawn());
        assert_eq!(out.try_recv().unwrap()["result"]["success"], false);
        assert!(!tmp.path().join("calls").exists());
    }
}
