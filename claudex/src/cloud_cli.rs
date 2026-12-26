//! Explicit local CLI only. Desktop reads never create, activate or message a session.
use super::{Config, Provider, invoke, load_catalog, read_turns};
use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use serde_json::{Value, json};
use std::{
    io::{IsTerminal, Read},
    time::Duration,
};

pub(super) const ROUTINE_TOKEN: &str = "COMRADEX_CLAUDE_ROUTINE_TOKEN";
const UNCERTAIN: &str = "Submission unconfirmed. Check the cloud conversation before retrying";

#[derive(Subcommand)]
pub enum CloudCommand {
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
    /// Fire a Claude Code routine with COMRADEX_CLAUDE_ROUTINE_TOKEN.
    Claude {
        #[arg(long)]
        routine: String,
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

fn identifier(id: &str) -> Result<()> {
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
                target: Target::Claude { routine },
            } => {
                identifier(&routine)?;
                let token = std::env::var(ROUTINE_TOKEN)
                    .context("Set COMRADEX_CLAUDE_ROUTINE_TOKEN for this invocation")?;
                ensure!(!token.trim().is_empty(), "Empty routine token");
                fire(&routine, &token, &prompt()?).await?
            }
            Self::Start {
                target: Target::Codex { environment, repo },
            } => {
                if let Some(id) = &environment {
                    identifier(id)?;
                }
                let target = if let Some(ref repo) = repo {
                    let (owner, name) = repo.split_once('/').context("Expected OWNER/REPO")?;
                    for part in [owner, name] {
                        ensure!(
                            !matches!(part, "" | "." | "..")
                                && part.bytes().all(|c| c.is_ascii_alphanumeric()
                                    || matches!(c, b'.' | b'-' | b'_')),
                            "Invalid GitHub repository"
                        );
                    }
                    CodexTarget::Repo(repo)
                } else {
                    CodexTarget::Start(environment.as_deref())
                };
                codex(&config()?, target, &prompt()?).await?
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
            } => {
                ensure!(
                    provider.valid(&session_id),
                    "Expected a native cloud session ID"
                );
                let cfg = config()?;
                let text = prompt()?;
                match provider {
                    Provider::Codex => {
                        codex(&cfg, CodexTarget::Existing(&session_id), &text).await?
                    }
                    Provider::Claude => send_claude(&cfg, &session_id, &text).await?,
                }
            }
            Self::Read {
                provider,
                session_id,
            } => {
                ensure!(
                    provider.valid(&session_id),
                    "Expected a native cloud session ID"
                );
                let cfg = config()?;
                let path = cfg.reader(provider).context("Cloud reader disabled")?;
                let mut result = receipt(provider, &session_id);
                result["turns"] = Value::Array(read_turns(provider, path, &session_id).await?);
                result
            }
            Self::List { provider } => {
                let entries = load_catalog(&config()?, provider).await?;
                let data: Vec<_> = entries
                    .into_iter()
                    .map(|e| {
                        let mut row = receipt(provider, &e.native);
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
enum CodexTarget<'a> {
    Start(Option<&'a str>),
    Repo(&'a str),
    Existing(&'a str),
}

async fn codex(cfg: &Config, target: CodexTarget<'_>, text: &str) -> Result<Value> {
    let path = cfg
        .codex
        .as_deref()
        .context("Configure the Codex cloud helper")?;
    let message = uuid::Uuid::new_v4().to_string();
    let args = match target {
        CodexTarget::Start(None) => vec!["start", &message],
        CodexTarget::Start(Some(env)) => vec!["start", &message, env],
        CodexTarget::Repo(repo) => vec!["start-repo", &message, repo],
        CodexTarget::Existing(id) => vec!["send", id, &message],
    };
    let body = invoke(path, &args, 90, Some(text))
        .await
        .with_context(|| format!("{UNCERTAIN} (message {message})"))?;
    let id = body["sessionId"]
        .as_str()
        .filter(|s| {
            Provider::Codex.valid(s) && !matches!(target, CodexTarget::Existing(old) if old != *s)
        })
        .context(UNCERTAIN)?;
    ensure!(
        body["messageId"] == message
            && matches!(
                body["status"].as_str(),
                Some("started" | "queued" | "steered" | "duplicate")
            ),
        "{UNCERTAIN} (thread {id}, message {message})"
    );
    let mut result = receipt(Provider::Codex, id);
    for key in ["status", "messageId", "turnId", "submissionId"] {
        if let Some(value) = body[key].as_str() {
            result[key] = json!(value);
        }
    }
    Ok(result)
}

async fn send_claude(cfg: &Config, id: &str, text: &str) -> Result<Value> {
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
    .await
    .context(UNCERTAIN)?;
    ensure!(
        body["ok"] == true && body["session_id"] == id,
        "{UNCERTAIN}"
    );
    let mut result = receipt(Provider::Claude, id);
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
