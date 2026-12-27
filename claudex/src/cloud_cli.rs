//! Hosted session commands. Comradex reads prompts from stdin.
#[path = "cloud_claude.rs"]
pub(super) mod direct;
#[path = "cloud_exec.rs"]
mod native;
use super::ops;
use super::{Config, Provider, invoke, load_catalog};
use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use serde_json::{Value, json};
use std::{
    io::{IsTerminal, Read},
    time::Duration,
};

pub(super) const ROUTINE_TOKEN: &str = "COMRADEX_CLAUDE_ROUTINE_TOKEN";
const UNCERTAIN: &str = "Submission unconfirmed. Check the cloud conversation before retrying";

// Callers may release a draft or pending submission only when we know that
// the provider did not receive it. Never infer this from diagnostic text.
#[derive(Debug)]
enum AdmissionError {
    Unconfirmed(String),
    Rejected(&'static str),
}

impl std::fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unconfirmed(reason) => write!(f, "{reason}. {UNCERTAIN}"),
            Self::Rejected(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for AdmissionError {}

pub(super) fn unconfirmed(reason: impl Into<String>) -> anyhow::Error {
    AdmissionError::Unconfirmed(reason.into()).into()
}

#[cfg(test)]
pub(in super::super) fn uncertain(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<AdmissionError>(),
        Some(AdmissionError::Unconfirmed(_))
    )
}

// The helper writes a single machine-readable diagnostic on failure. Only
// these codes are guaranteed to precede admission or confirm a rejection.
pub(super) fn rejection(stderr: &[u8]) -> Option<&'static str> {
    let body: Value = serde_json::from_slice(stderr).ok()?;
    if body.as_object()?.len() != 1 {
        return None;
    }
    Some(match body["error"].as_str()? {
        "invalid_request" => "Invalid Codex Cloud request",
        "login_required" => "Check the selected ChatGPT account and sign in with codex login",
        "preflight_failed" => "Codex Cloud preflight failed before submission",
        "stale_turn" => "The requested Codex Cloud turn is no longer active",
        "rejected" => "Codex Cloud rejected the request",
        _ => return None,
    })
}

#[derive(Subcommand)]
pub enum CloudCommand {
    /// Run via the signed-in Codex CLI, streaming JSONL until the turn ends.
    Exec(native::ExecArgs),
    /// Stream live events for an existing hosted session as JSONL.
    Watch {
        provider: Provider,
        session_id: String,
    },
    /// Change the active Codex turn. Pass the intended turn ID.
    Steer {
        provider: Provider,
        session_id: String,
        turn_id: String,
    },
    /// Enqueue stdin for a later turn.
    Queue {
        provider: Provider,
        session_id: String,
    },
    /// Interrupt the named Codex turn.
    Interrupt {
        provider: Provider,
        session_id: String,
        turn_id: String,
    },
    /// Launch a hosted session with the prompt on stdin.
    Start {
        #[command(subcommand)]
        target: Target,
    },
    /// Send stdin to an existing cloud session by native ID.
    Send {
        provider: Provider,
        session_id: String,
    },
    /// Return a transcript by native ID, even before it appears in the catalog.
    Read {
        provider: Provider,
        session_id: String,
    },
    /// List saved Codex Cloud environments.
    Environments,
    /// List native session IDs and corresponding Desktop IDs.
    List { provider: Provider },
}

#[derive(Subcommand)]
pub enum Target {
    /// Use Codex Cloud's default or a saved managed environment.
    Codex {
        #[arg(long)]
        environment: Option<String>,
        /// Check out a GitHub repository in the default managed environment.
        #[arg(long, value_name = "OWNER/REPO", conflicts_with = "environment")]
        repo: Option<String>,
    },
    /// Start a Claude Code subscription session for a GitHub checkout.
    Claude {
        #[arg(long, required_unless_present = "routine", conflicts_with = "routine")]
        repo: Option<std::path::PathBuf>,
        #[arg(long)]
        routine: Option<String>,
    },
}

fn config() -> Result<Config> {
    Config::load(
        std::env::var_os("COMRADEX_CLOUD_HISTORY")
            .context("Set COMRADEX_CLOUD_HISTORY to the absolute cloud config path")?
            .into(),
    )
}

fn prompt() -> Result<String> {
    let mut text = String::new();
    ensure!(
        !std::io::stdin().is_terminal(),
        "Pipe a UTF-8 prompt on stdin"
    );
    std::io::stdin().take(262145).read_to_string(&mut text)?;
    ensure!(
        !text.trim().is_empty() && text.chars().count() <= 65536,
        "Expected 1 to 65536 characters of nonblank text"
    );
    Ok(text)
}

pub(super) fn identifier(id: &str) -> Result<()> {
    ensure!(
        !id.is_empty()
            && id.len() <= 256
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
        "Invalid cloud resource ID"
    );
    Ok(())
}

fn configured_receipt(cfg: &Config, provider: Provider, id: &str) -> Value {
    let mut result = receipt(provider, id);
    if let Some(alias) = cfg.aliases.public(provider, id) {
        result["desktopThreadId"] = json!(alias);
    }
    result
}

fn receipt(provider: Provider, id: &str) -> Value {
    let mut result = json!({"provider":provider.key(), "sessionId":id,
        "desktopThreadId":provider.public_id(id)});
    if provider == Provider::Claude {
        result["url"] = json!(format!("https://claude.ai/code/{id}"));
    }
    result
}

impl CloudCommand {
    pub async fn run(self) -> Result<()> {
        let result = match self {
            Self::Start {
                target:
                    Target::Claude {
                        routine: Some(routine),
                        ..
                    },
            } => {
                identifier(&routine)?;
                let token = std::env::var(ROUTINE_TOKEN)
                    .context("Set COMRADEX_CLAUDE_ROUTINE_TOKEN for this invocation")?;
                ensure!(!token.trim().is_empty(), "Empty routine token");
                fire(&routine, &token, &prompt()?).await?
            }
            Self::Start {
                target: Target::Claude { repo, .. },
            } => {
                let cfg = config()?;
                let receipt = direct::start(
                    &cfg,
                    &repo.context("Expected --repo")?,
                    &prompt()?,
                    None,
                    None,
                )
                .await?;
                cfg.remember_claude(&receipt).await;
                receipt
            }
            Self::Start {
                target: Target::Codex { environment, repo },
            } => {
                let mut cfg = config()?;
                cfg.environment = environment;
                cfg.repo = repo;
                ops::start(&cfg, Provider::Codex, &prompt()?, None, None, None).await?
            }
            Self::Exec(exec) => return exec.run().await,
            Self::Watch {
                provider,
                session_id,
            } => {
                let cfg = config()?;
                let (tx, mut rx) = tokio::sync::mpsc::channel(16);
                let stream = ops::watch(&cfg, provider, &session_id, tx);
                tokio::pin!(stream);
                loop {
                    tokio::select! {
                        biased;
                        Some(event) = rx.recv() => println!("{event}"),
                        result = &mut stream => {
                            while let Ok(event) = rx.try_recv() { println!("{event}"); }
                            return result;
                        }
                    }
                }
            }
            Self::Interrupt {
                provider,
                session_id,
                turn_id,
            } => ops::interrupt(&config()?, provider, &session_id, &turn_id).await?,
            Self::Queue {
                provider,
                session_id,
            } => ops::send(&config()?, provider, &session_id, &prompt()?, "queue", None).await?,
            Self::Steer {
                provider,
                session_id,
                turn_id,
            } => {
                ops::steer(
                    &config()?,
                    provider,
                    &session_id,
                    &prompt()?,
                    &turn_id,
                    None,
                )
                .await?
            }
            Self::Environments => {
                let cfg = config()?;
                let path = cfg
                    .codex
                    .as_deref()
                    .context("Configure the Codex cloud helper")?;
                let result = invoke(path, &["environments"], 30, None).await?;
                ensure!(result["data"].is_array(), "Invalid environment list");
                result
            }
            Self::Send {
                provider,
                session_id,
            } => ops::send(&config()?, provider, &session_id, &prompt()?, "send", None).await?,
            Self::Read {
                provider,
                session_id,
            } => {
                ensure!(
                    provider.valid(&session_id),
                    "Expected a native cloud session ID"
                );
                let cfg = config()?;
                let mut result = configured_receipt(&cfg, provider, &session_id);
                result["turns"] = Value::Array(cfg.read_turns(provider, &session_id).await?);
                result
            }
            Self::List { provider } => {
                let entries = load_catalog(&config()?, provider).await?;
                let data: Vec<_> = entries
                    .into_iter()
                    .map(|e| {
                        let mut row = receipt(provider, &e.native);
                        row["desktopThreadId"] = e.row["id"].clone();
                        row["name"] = e.row["name"].clone();
                        row["updatedAt"] = e.row["updatedAt"].clone();
                        row
                    })
                    .collect();
                json!({"data":data})
            }
        };
        println!("{result}");
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum CodexTarget<'a> {
    Start(Option<&'a str>),
    Repo(&'a str),
    Existing(&'a str, &'a str),
}

pub(super) async fn codex(
    cfg: &Config,
    target: CodexTarget<'_>,
    text: &str,
    model: Option<&str>,
    effort: Option<&str>,
    expected: Option<&str>,
    client_id: Option<&str>,
) -> Result<Value> {
    let path = cfg
        .codex
        .as_deref()
        .context("Configure the Codex cloud helper")?;
    let message = if let Some(id) = client_id {
        identifier(id)?;
        id.to_owned()
    } else {
        uuid::Uuid::new_v4().to_string()
    };
    let args = match target {
        CodexTarget::Start(None) => vec!["start", &message],
        CodexTarget::Start(Some(env)) => vec!["start", &message, env],
        CodexTarget::Repo(repo) => vec!["start-repo", &message, repo],
        CodexTarget::Existing(id, mode) => vec![mode, id, &message],
    };
    let body = super::invoke_with(
        path,
        &args,
        90,
        Some(text),
        model,
        effort,
        expected,
        cfg.codex_principal().await?,
    )
    .await
    .map_err(|mut error| {
        if let Some(AdmissionError::Unconfirmed(reason)) = error.downcast_mut::<AdmissionError>() {
            reason.push_str(&format!(" (message {message})"));
        }
        error
    })?;
    codex_receipt(cfg, target, &message, expected, &body)
}

fn codex_receipt(
    cfg: &Config,
    target: CodexTarget<'_>,
    message: &str,
    expected: Option<&str>,
    body: &Value,
) -> Result<Value> {
    let id = body["sessionId"]
        .as_str()
        .filter(|s| {
            Provider::Codex.valid(s)
                && !matches!(target, CodexTarget::Existing(old, _) if old != *s)
        })
        .ok_or_else(|| unconfirmed(format!("Invalid Codex session receipt (message {message})")))?;
    let status = body["status"].as_str();
    let turn = body["turnId"].as_str().filter(|id| identifier(id).is_ok());
    let queued = body["submissionId"]
        .as_str()
        .filter(|id| identifier(id).is_ok());
    let valid = match (target, status) {
        (CodexTarget::Existing(_, "steer"), Some("steered")) => {
            turn.is_some() && turn == expected && body["submissionId"].is_null()
        }
        (CodexTarget::Existing(_, "queue"), Some("queued")) => {
            queued.is_some() && body["turnId"].is_null()
        }
        (CodexTarget::Existing(_, "queue"), Some("duplicate")) => {
            (body["turnId"].is_null() || turn.is_some()) && body["submissionId"].is_null()
        }
        (
            CodexTarget::Start(_) | CodexTarget::Repo(_) | CodexTarget::Existing(_, "send"),
            Some("started" | "duplicate"),
        ) => turn.is_some() && body["submissionId"].is_null(),
        _ => false,
    };
    if !valid || body["messageId"] != message {
        let reason = if status == Some("unknown") {
            "Codex Cloud did not confirm admission"
        } else {
            "Invalid Codex admission receipt"
        };
        return Err(unconfirmed(format!(
            "{reason} (thread {id}, message {message})"
        )));
    }
    let mut result = configured_receipt(cfg, Provider::Codex, id);
    for key in ["status", "messageId", "turnId", "submissionId"] {
        if let Some(value) = body[key].as_str() {
            result[key] = json!(value);
        }
    }
    Ok(result)
}

pub(super) async fn send_claude(cfg: &Config, id: &str, text: &str) -> Result<Value> {
    let path = cfg
        .claude_cli
        .as_deref()
        .context("Configure claude_cli for Claude Code follow-ups")?;
    let body = invoke(
        path,
        &["-p", "--cloud", id, "--output-format", "json"],
        90,
        Some(text),
    )
    .await?;
    if body["ok"] != true || body["session_id"] != id {
        return Err(unconfirmed(format!(
            "Invalid Claude receipt for session {id}"
        )));
    }
    let mut result = configured_receipt(cfg, Provider::Claude, id);
    result["status"] = json!("queued");
    Ok(result)
}

fn fire_request(routine: &str, token: &str, text: &str) -> Result<reqwest::RequestBuilder> {
    identifier(routine)?;
    let client = reqwest::Client::builder()
        .use_preconfigured_tls(crate::remote_control::build_public_tls_config()?)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(60))
        .build()?;
    Ok(client
        .post(format!(
            "https://api.anthropic.com/v1/claude_code/routines/{routine}/fire"
        ))
        .bearer_auth(token)
        .header("anthropic-version", "2026-10-21")
        .json(&json!({"text":text})))
}

async fn fire(routine: &str, token: &str, text: &str) -> Result<Value> {
    let response = fire_request(routine, token, text)?
        .send()
        .await
        .map_err(|e| e.without_url())
        .context(UNCERTAIN)?;
    ensure!(
        response.status().is_success(),
        "Claude routine returned HTTP {}. {UNCERTAIN}",
        response.status()
    );
    let body: Value = response
        .json()
        .await
        .map_err(|e| e.without_url())
        .context(UNCERTAIN)?;
    fire_receipt(&body)
}

fn fire_receipt(body: &Value) -> Result<Value> {
    let id = body["claude_code_session_id"]
        .as_str()
        .filter(|s| Provider::Claude.valid(s))
        .context(UNCERTAIN)?;
    let mut result = receipt(Provider::Claude, id);
    result["status"] = json!("started");
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloud_receipt_must_identify_the_requested_operation_and_admitted_work() {
        let id = "a7f94e11-0c42-4aa5-9b11-58c50a2904ad";
        let cfg = Config::default();
        let start = CodexTarget::Start(None);
        let send = CodexTarget::Existing(id, "send");
        let queue = CodexTarget::Existing(id, "queue");
        for (target, status, turn, submission) in [
            (start, "started", None, None),
            (start, "queued", None, Some("s")),
            (send, "steered", Some("t"), None),
            (send, "started", Some("bad id"), None),
            (queue, "started", Some("t"), None),
            (queue, "queued", None, None),
            (queue, "queued", None, Some("")),
            (queue, "queued", Some("t"), Some("s")),
        ] {
            let body = json!({"sessionId": id, "messageId":"m", "status":status, "turnId":turn, "submissionId":submission});
            let error = codex_receipt(&cfg, target, "m", None, &body).unwrap_err();
            assert!(uncertain(&error));
            assert!(error.to_string().contains(id));
        }
        let duplicate = json!({"sessionId":id,"messageId":"m","status":"duplicate"});
        assert_eq!(
            codex_receipt(&cfg, queue, "m", None, &duplicate).unwrap()["status"],
            "duplicate"
        );
    }

    #[test]
    fn claude_start_uses_a_scoped_json_request_and_checks_the_session() {
        let request = fire_request("trig_abc", "test-only", "line one\nline two")
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(request.method(), reqwest::Method::POST);
        assert_eq!(
            request.url().as_str(),
            "https://api.anthropic.com/v1/claude_code/routines/trig_abc/fire"
        );
        assert_eq!(request.headers()["authorization"], "Bearer test-only");
        assert_eq!(request.headers()["anthropic-version"], "2026-10-21");
        assert_eq!(
            serde_json::from_slice::<Value>(request.body().unwrap().as_bytes().unwrap()).unwrap(),
            json!({"text":"line one\nline two"})
        );
        assert!(fire_request("../other", "test-only", "text").is_err());
        assert!(fire_receipt(&json!({"claude_code_session_id":"../other"})).is_err());
        let receipt = fire_receipt(&json!({"claude_code_session_id":"session_abc"})).unwrap();
        assert_eq!(receipt["sessionId"], "session_abc");
        assert_eq!(receipt["url"], "https://claude.ai/code/session_abc");
        assert_eq!(
            receipt["desktopThreadId"],
            Provider::Claude.public_id("session_abc")
        );
    }
}
