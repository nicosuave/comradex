//! Backend processes (Claude or an ACP agent) kept between turns.
//!
//! Every Claude launch renders its request prefix again: MCP servers race to
//! connect, and the Codex plugin catalog is rebuilt. Any difference invalidates
//! the prompt cache for the whole conversation, so a thread keeps its process
//! while idle and the next turn reuses it when nothing it was launched with changed.
//!
//! An idle Claude process can also start work by itself: a background command
//! or agent that outlived its turn finishes, and Claude answers the
//! notification. The process is then handed back to the server as a new turn.
//! While such work is running, the process is not an idle cache: it is neither
//! expired nor evicted, since closing it would kill the work.
use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use serde_json::{Value, json};
use tokio::{sync::mpsc, task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::backend::{Backend, BackendEvent, BackendProtocol, SessionOptions};

pub struct WarmSession {
    pub backend: Backend,
    pub output: mpsc::Receiver<BackendEvent>,
    pub plugins: Option<crate::plugin_runtime::Runtime>,
    /// Background tasks still running in the process.
    pub background: HashSet<String>,
    /// Frames read while idle that the next turn must still process.
    pub replay: Vec<Value>,
    /// Live model, effort, fast mode, and permission mode active on this
    /// process (mutable without restart where supported).
    pub model: String,
    pub effort: Option<String>,
    pub fast_mode: bool,
    pub permission_mode: String,
}

/// After a background task finishes, Claude may take a moment to answer it.
const ANSWER_GRACE: Duration = Duration::from_secs(60);
/// Idle status frames kept for replay; older ones carry nothing a turn needs.
const MAX_REPLAY: usize = 256;

/// Track Claude's background tasks (commands, monitors, agents, workflows).
pub fn track_background(background: &mut HashSet<String>, frame: &Value) {
    if frame["type"] != "system" || !frame["parent_tool_use_id"].is_null() {
        return;
    }
    let Some(id) = frame["task_id"].as_str() else {
        return;
    };
    match frame["subtype"].as_str() {
        Some("task_started") => {
            background.insert(id.to_owned());
        }
        Some("task_notification") => {
            background.remove(id);
        }
        Some("task_updated")
            if matches!(
                frame["patch"]["status"].as_str(),
                Some("completed" | "failed" | "killed" | "stopped")
            ) =>
        {
            background.remove(id);
        }
        _ => {}
    }
}

impl WarmSession {
    pub async fn close(self) {
        let Self {
            mut backend,
            output,
            plugins,
            ..
        } = self;
        // Drop the event receiver before shutdown so a full bounded channel
        // cannot block the backend driver while shutdown waits for it to exit.
        drop(output);
        // Shutdown sends EOF first so the backend persists its transcript.
        let _ = backend.shutdown().await;
        if let Some(runtime) = plugins {
            runtime.client.shutdown().await;
        }
    }
}

/// An idle session owned by a watcher task until a turn reclaims it.
pub struct Parked {
    pub key: Value,
    pub session_id: String,
    pub model: String,
    pub effort: Option<String>,
    pub fast_mode: bool,
    pub permission_mode: String,
    /// True for delegated/subagent threads, which must not evict warm user threads.
    pub subagent: bool,
    pub parked_at: Instant,
    pub(crate) prediction: Option<crate::backend::PredictionClient>,
    running: Arc<AtomicUsize>,
    woke: Arc<AtomicBool>,
    reclaim: CancellationToken,
    watcher: JoinHandle<Option<WarmSession>>,
}

/// Where an idle session goes when Claude starts work by itself.
pub struct Wake {
    pub thread_id: String,
    pub session_id: String,
    pub events: mpsc::Sender<crate::server::Event>,
}

impl Parked {
    /// `turn_ended` is cancelled once the server has finished the turn that
    /// parked this session.
    pub fn new(
        key: Value,
        session_id: String,
        subagent: bool,
        session: WarmSession,
        timeout: Option<Duration>,
        wake: Wake,
        turn_ended: CancellationToken,
    ) -> Self {
        let reclaim = CancellationToken::new();
        let running = Arc::new(AtomicUsize::new(session.background.len()));
        let woke = Arc::new(AtomicBool::new(false));
        let prediction = session.backend.prediction_client();
        let model = session.model.clone();
        let effort = session.effort.clone();
        let fast_mode = session.fast_mode;
        let permission_mode = session.permission_mode.clone();
        Self {
            watcher: tokio::spawn(watch(
                session,
                turn_ended,
                reclaim.clone(),
                timeout,
                key.clone(),
                wake,
                running.clone(),
                woke.clone(),
            )),
            running,
            woke,
            key,
            session_id,
            model,
            effort,
            fast_mode,
            permission_mode,
            subagent,
            parked_at: Instant::now(),
            prediction,
            reclaim,
        }
    }

    /// Background tasks that closing this session would stop.
    pub fn running_background(&self) -> usize {
        self.running.load(Ordering::Relaxed)
    }

    /// Claude started work by itself; the session is on its way to a new turn.
    pub fn woke(&self) -> bool {
        self.woke.load(Ordering::Relaxed)
    }

    /// False once the watcher closed the session or handed it back as a wake.
    pub fn is_open(&self) -> bool {
        !self.watcher.is_finished()
    }

    pub async fn take(self) -> Option<WarmSession> {
        self.reclaim.cancel();
        self.watcher.await.ok().flatten()
    }

    pub async fn close(self) {
        if let Some(session) = self.take().await {
            session.close().await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn watch(
    mut session: WarmSession,
    turn_ended: CancellationToken,
    reclaim: CancellationToken,
    timeout: Option<Duration>,
    key: Value,
    wake: Wake,
    running: Arc<AtomicUsize>,
    woke: Arc<AtomicBool>,
) -> Option<WarmSession> {
    // The session is parked just before its turn ends. A wake sent in between
    // would find the thread still active and be discarded along with its work.
    tokio::select! {
        _ = turn_ended.cancelled() => {}
        _ = reclaim.cancelled() => {}
    }
    // Running background work suspends expiry; it resumes once the work ends.
    let mut deadline = session
        .background
        .is_empty()
        .then(|| timeout.map(|timeout| Instant::now() + timeout))
        .flatten();
    loop {
        tokio::select! {
            _ = reclaim.cancelled() => {
                // Frames queued before the reclaim belong to the next turn,
                // including the start of work Claude began by itself.
                while let Ok(event) = session.output.try_recv() {
                    match event {
                        BackendEvent::Message(frame) => {
                            track_background(&mut session.background, &frame);
                            session.replay.push(frame);
                        }
                        BackendEvent::Exited { .. } => break,
                    }
                }
                if session.backend.is_running() {
                    return Some(session);
                }
                break;
            }
            _ = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => break,
            event = session.output.recv() => match event {
                Some(BackendEvent::Message(frame)) => {
                    let was_running = !session.background.is_empty();
                    track_background(&mut session.background, &frame);
                    running.store(session.background.len(), Ordering::Relaxed);
                    let busy = !quiet(&BackendEvent::Message(frame.clone()));
                    session.replay.push(frame);
                    if busy {
                        woke.store(true, Ordering::Relaxed);
                        let woke = crate::server::Event::Woke {
                            thread_id: wake.thread_id,
                            session_id: wake.session_id,
                            key,
                            session,
                        };
                        // A closed event loop drops the session, which kills the process.
                        let _ = wake.events.send(woke).await;
                        return None;
                    }
                    if session.replay.len() > MAX_REPLAY {
                        session.replay.drain(..MAX_REPLAY / 2);
                    }
                    if session.background.is_empty() {
                        if was_running {
                            deadline = timeout.map(|timeout| Instant::now() + timeout.max(ANSWER_GRACE));
                        }
                    } else {
                        deadline = None;
                    }
                }
                _ => break,
            },
        }
    }
    session.close().await;
    None
}

/// Idle Claude only reports status. Anything else means it started work, which
/// needs a turn to observe and approve it.
fn quiet(event: &BackendEvent) -> bool {
    match event {
        BackendEvent::Message(frame) => match frame["type"].as_str() {
            Some("system") => {
                frame["subtype"] != "session_state_changed" || frame["state"] == "idle"
            }
            Some("rate_limit_event") => true,
            // ACP agents announce commands, modes, config, titles and usage while idle.
            Some("acp") => crate::acp::is_quiet_update(frame["update"]["sessionUpdate"].as_str()),
            _ => false,
        },
        BackendEvent::Exited { .. } => false,
    }
}

/// Launch settings a later turn must match to reuse the process. None when the
/// launch is turn-specific. Model, effort, fast mode, and live-switchable
/// permission modes are omitted because warm processes update them via control
/// RPCs, falling back to a restart only on error.
pub fn launch_key(protocol: BackendProtocol, options: &SessionOptions) -> Option<Value> {
    if options.output_schema.is_some() || options.sandbox.is_read_only() {
        return None;
    }
    if protocol == BackendProtocol::Acp {
        // ACP agents do not read Claude permission modes, sandboxes, or
        // launch-time instructions on resume. Only settings that actually
        // affect the spawned ACP process or its plugin runtime belong here.
        return Some(json!({
            "cwd": options.cwd,
            "ephemeral": options.ephemeral,
            "dynamicTools": options.dynamic_tools,
            "env": options.native_settings["env"],
            "enabledPlugins": options.native_settings["enabledPlugins"],
        }));
    }
    // `fastMode` is toggled live via `apply_flag_settings`, so strip it from
    // the launch-compatibility fingerprint.
    let mut native_settings = options.native_settings.clone();
    if let Some(map) = native_settings.as_object_mut() {
        map.remove("fastMode");
    }
    // Claude Code requires launch-time opt-in for `bypassPermissions`, and
    // workspace-write sandboxes alter `--managed-settings` for `auto` mode.
    // All other same-sandbox permission mode transitions update live.
    Some(json!({
        "cwd": options.cwd,
        "ephemeral": options.ephemeral,
        "bypassPermissions": options.permission_mode == "bypassPermissions",
        "workspaceAutoMode": options.sandbox.is_workspace() && options.permission_mode == "auto",
        "systemPrompt": options.system_prompt,
        "appendSystemPrompt": options.append_system_prompt,
        "systemPromptSnapshot": options.system_prompt_snapshot,
        "dynamicTools": options.dynamic_tools,
        "nativeSettings": native_settings,
        "sandbox": options.sandbox,
    }))
}

/// Why a parked session cannot serve this launch, or None when it can.
pub fn mismatch(parked: &Parked, options: &SessionOptions, key: Option<&Value>) -> Option<String> {
    if parked.key.is_null() {
        return Some("it was kept only for background work".into());
    }
    if !options.resume || options.fork_from.is_some() || options.resume_at.is_some() {
        return Some("history was rewound or forked".into());
    }
    if options.session_id != parked.session_id {
        return Some("native session changed".into());
    }
    let Some(key) = key else {
        return Some("turn needs its own launch".into());
    };
    let changed: Vec<&str> = parked
        .key
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(name, value)| key.get(name.as_str()) != Some(*value))
        .map(|(name, _)| name.as_str())
        .collect();
    (!changed.is_empty()).then(|| format!("changed {}", changed.join(", ")))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::{backend::BackendConfig, server::Event};

    async fn idle_session(output: mpsc::Receiver<BackendEvent>) -> WarmSession {
        let script = r#"
            read -r line
            id=${line#*\"request_id\":\"}
            id=${id%%\"*}
            printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s","response":{"models":[]}}}\n' "$id"
            while read -r line; do :; done
        "#;
        let config = BackendConfig {
            executable: "/bin/sh".into(),
            extra_args: vec!["-c".into(), script.into()],
            initialize_timeout: Duration::from_secs(5),
            protocol: BackendProtocol::Claude,
            home: None,
        };
        let options = SessionOptions {
            cwd: std::env::temp_dir(),
            state_dir: std::env::temp_dir().join("claudex-warm-tests"),
            session_id: "session".into(),
            resume: false,
            fork_from: None,
            resume_at: None,
            model: "fake".into(),
            permission_mode: "default".into(),
            system_prompt: None,
            append_system_prompt: None,
            system_prompt_snapshot: true,
            effort: None,
            output_schema: None,
            ephemeral: true,
            dynamic_tools: vec![],
            native_settings: json!({}),
            sandbox: Default::default(),
        };
        let (backend, _) = Backend::spawn(&config, &options).await.unwrap();
        WarmSession {
            backend,
            output,
            plugins: None,
            background: HashSet::new(),
            replay: vec![],
            model: "fake".into(),
            effort: None,
            fast_mode: false,
            permission_mode: "default".into(),
        }
    }

    #[tokio::test]
    async fn work_started_before_the_turn_ends_wakes_the_thread_afterwards() {
        let (output, receiver) = mpsc::channel(8);
        let work = json!({"type":"assistant","message":{"content":[]}});
        output
            .send(BackendEvent::Message(work.clone()))
            .await
            .unwrap();
        let (events, mut wakes) = mpsc::channel(8);
        let turn_ended = CancellationToken::new();
        let parked = Parked::new(
            Value::Null,
            "session".into(),
            false,
            idle_session(receiver).await,
            None,
            Wake {
                thread_id: "thread".into(),
                session_id: "session".into(),
                events,
            },
            turn_ended.clone(),
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(200), wakes.recv())
                .await
                .is_err(),
            "woke while the turn was still active"
        );
        assert!(!parked.woke());

        turn_ended.cancel();
        let event = tokio::time::timeout(Duration::from_secs(5), wakes.recv())
            .await
            .unwrap();
        let Some(Event::Woke {
            thread_id, session, ..
        }) = event
        else {
            panic!("expected a wake");
        };
        assert_eq!(thread_id, "thread");
        assert_eq!(session.replay, [work]);
        session.close().await;
    }
}
