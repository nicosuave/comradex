//! Run one Cloud turn with the Codex CLI's own sign-in and stream its JSONL.
//! No history helper or access to its credentials is needed.
use super::*;
use futures_util::StreamExt;
use std::process::Stdio;
use tokio::{io::AsyncWriteExt, process::Command};
use tokio_util::codec::{FramedRead, LinesCodec};
use uuid::Uuid;

#[derive(clap::Args)]
pub struct ExecArgs {
    #[arg(value_parser = ["codex"], value_name = "PROVIDER")]
    _provider: String,
    /// Start in this saved Cloud environment instead of inferring a project from cwd.
    #[arg(long, conflicts_with = "resume")]
    environment: Option<String>,
    /// Continue an idle Cloud conversation by native thread UUID.
    #[arg(long, value_name = "UUID")]
    resume: Option<Uuid>,
    /// Choose a model when creating a thread. Resumed threads keep their settings.
    #[arg(long, conflicts_with = "resume")]
    model: Option<String>,
}

impl ExecArgs {
    pub(super) async fn run(self) -> Result<()> {
        let cfg = config()?;
        let path = cfg
            .codex_cli
            .context("Configure codex_cli for cloud exec")?;
        let mut command = Command::new(path);
        command.args(["exec", "--cloud", "--json"]);
        if let Some(id) = &self.environment {
            identifier(id)?;
            ensure!(!id.starts_with('-'), "Invalid cloud environment");
            command.args(["--env", id]);
        }
        if let Some(model) = &self.model {
            ensure!(
                !model.starts_with('-') && !model.trim().is_empty(),
                "Invalid cloud model"
            );
            command.args(["--model", model]);
        }
        if let Some(id) = self.resume {
            command.arg("resume").arg(id.to_string());
        }
        let text = prompt()?;
        let mut child = command
            .arg("-")
            .env_remove(ROUTINE_TOKEN)
            .env_remove("CODEX_ACCESS_TOKEN")
            .env_remove("CODEX_API_KEY")
            .env_remove("OPENAI_API_KEY")
            .env_remove("CODEX_CLOUD_ACCESS_TOKEN")
            .env_remove("CODEX_CLOUD_ACCOUNT_ID")
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .context("Cannot start configured Codex CLI")?;
        let mut input = child.stdin.take().unwrap();
        let mut events = FramedRead::new(
            child.stdout.take().unwrap(),
            LinesCodec::new_with_max_length(super::super::MAX_FRAME),
        );
        let write = async move {
            input.write_all(text.as_bytes()).await?;
            input.shutdown().await?;
            Ok::<_, anyhow::Error>(())
        };
        let stream = async {
            let mut stdout = tokio::io::stdout();
            enum Phase {
                AwaitThread,
                AwaitTurn,
                InProgress,
                Complete,
            }
            let mut phase = Phase::AwaitThread;
            let mut thread = self.resume;
            let mut turn = None;
            while let Some(event) = events.next().await {
                let line = event.context("Invalid Codex event frame")?;
                let data: Value = serde_json::from_str(&line).context("Invalid Codex JSONL")?;
                let kind = data["type"].as_str().context("Missing Codex event type")?;
                if kind == "thread.started" || data.get("thread_id").is_some() {
                    let id = data["thread_id"]
                        .as_str()
                        .and_then(|s| Uuid::parse_str(s).ok())
                        .context("Invalid Codex Cloud thread ID")?;
                    ensure!(
                        thread.is_none_or(|expected| id == expected),
                        "Unexpected Codex Cloud thread"
                    );
                    thread = Some(id);
                }
                if let Some(value) = data.get("turn_id") {
                    let id = value.as_str().context("Invalid Codex Cloud turn ID")?;
                    identifier(id)?;
                    ensure!(
                        turn.as_deref().is_none_or(|prior| prior == id),
                        "Unexpected Codex Cloud turn"
                    );
                    turn = Some(id.to_owned());
                }
                phase = match (phase, kind) {
                    (Phase::AwaitThread, "thread.started") => Phase::AwaitTurn,
                    (Phase::AwaitTurn, "turn.started") => Phase::InProgress,
                    (Phase::InProgress, "item.started" | "item.updated" | "item.completed") => {
                        Phase::InProgress
                    }
                    (Phase::InProgress, "turn.completed" | "turn.failed") => Phase::Complete,
                    (_, "error") => {
                        anyhow::bail!("Codex Cloud reported an error. Check your ChatGPT sign-in")
                    }
                    _ => anyhow::bail!("Unexpected Codex Cloud event sequence"),
                };
                stdout.write_all(line.as_bytes()).await?;
                stdout.write_all(b"\n").await?;
                stdout.flush().await?;
                ensure!(kind != "turn.failed", "Codex Cloud turn failed");
            }
            Ok::<_, anyhow::Error>(matches!(phase, Phase::Complete))
        };
        let (_, completed) = tokio::try_join!(write, stream).context(UNCERTAIN)?;
        let status = child.wait().await.context(UNCERTAIN)?;
        ensure!(
            status.success() && completed,
            "Codex Cloud did not finish successfully ({status}). Check CLI support, sign-in and the cloud conversation before retrying"
        );
        Ok(())
    }
}
