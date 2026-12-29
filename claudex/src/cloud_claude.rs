//! Start an ordinary Claude Code on the web session for a pushed GitHub branch.
use super::*;
use std::{borrow::Cow, path::Path, process::Stdio};
use tokio::{io::AsyncReadExt, process::Command, time::timeout};

fn in_repo(program: &Path, repo: &Path) -> Command {
    let mut cmd = Command::new(program);
    cmd.current_dir(repo)
        .env_remove(ROUTINE_TOKEN)
        .env_remove("GIT_DIR")
        .env_remove("GIT_COMMON_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0")
        // Claude can otherwise fall back to uploading a bundle of local branches.
        .env_remove("CCR_FORCE_BUNDLE")
        .env("CLAUDE_CODE_DISABLE_FEATURE_FLAGS", "1")
        .env("DISABLE_GROWTHBOOK", "1");
    cmd
}

// Never echo git's output in errors. In particular, an origin URL may be private.
async fn probe(cmd: &mut Command) -> Result<String> {
    timeout(Duration::from_secs(30), async {
        let mut child = cmd
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut bytes = Vec::new();
        child
            .stdout
            .take()
            .unwrap()
            .take(65537)
            .read_to_end(&mut bytes)
            .await?;
        ensure!(
            bytes.len() <= 65536 && child.wait().await?.success(),
            "Cloud preflight failed"
        );
        Ok::<_, anyhow::Error>(
            String::from_utf8(bytes)?
                .trim_end_matches(['\r', '\n'])
                .to_owned(),
        )
    })
    .await
    .context("Cloud preflight timed out")?
}

fn github_slug(url: &str) -> Option<&str> {
    let path = [
        "git@github.com:",
        "https://github.com/",
        "ssh://git@github.com/",
    ]
    .into_iter()
    .find_map(|prefix| url.strip_prefix(prefix))?;
    let slug = path.strip_suffix(".git").unwrap_or(path);
    super::ops::validate_repo(slug).ok()?;
    Some(slug)
}

async fn git(repo: &Path, args: &[&str]) -> Result<String> {
    probe(in_repo(Path::new("git"), repo).args(args)).await
}

pub(in super::super) async fn origin(repo: &Path) -> Result<String> {
    let url = git(repo, &["remote", "get-url", "--all", "origin"]).await?;
    ensure!(github_slug(&url).is_some(), "Expected one GitHub origin");
    Ok(url)
}

// Resolve the actual checkout, including linked worktrees and nested projects.
pub(in super::super) async fn project(cwd: &Path) -> Result<(std::path::PathBuf, String)> {
    ensure!(cwd.is_absolute(), "Expected an absolute project directory");
    let root = git(cwd, &["rev-parse", "--show-toplevel"])
        .await
        .context("Cloud delegation requires a Git checkout or an explicit repo")?;
    let root = std::path::PathBuf::from(root);
    ensure!(root.is_absolute(), "Expected an absolute Git checkout");
    let url = git(&root, &["remote", "get-url", "--all", "origin"])
        .await
        .context("Cloud delegation needs a GitHub origin")?;
    let slug = github_slug(&url).context("Expected one GitHub origin")?;
    Ok((root, slug.to_owned()))
}

pub(in super::super) async fn common_dir(repo: &Path) -> Result<std::path::PathBuf> {
    let path = git(
        repo,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .await?;
    ensure!(
        Path::new(&path).is_absolute(),
        "Missing Git common directory"
    );
    Ok(std::fs::canonicalize(path)?)
}

async fn pushed_branch(repo: &Path) -> Result<(String, String)> {
    ensure!(
        Path::new(&git(repo, &["rev-parse", "--show-toplevel"]).await?) == repo,
        "Expected the root of a trusted Git checkout"
    );
    origin(repo).await?;
    let full = git(repo, &["symbolic-ref", "--quiet", "HEAD"])
        .await
        .context("Claude Cloud needs a named branch")?;
    let branch = full
        .strip_prefix("refs/heads/")
        .filter(|name| !name.is_empty() && !name.starts_with('-'))
        .context("Expected a local branch")?;
    let head = git(repo, &["rev-parse", "--verify", "HEAD"]).await?;
    ensure!(
        git(
            repo,
            &[
                "status",
                "--porcelain",
                "--untracked-files=normal",
                "--ignore-submodules=none"
            ]
        )
        .await?
        .is_empty(),
        "Claude Cloud requires a clean checkout. Local changes will not be uploaded"
    );
    let remote = git(
        repo,
        &["ls-remote", "--exit-code", "--refs", "origin", &full],
    )
    .await
    .context("Could not verify the selected branch on GitHub")?;
    ensure!(
        remote == format!("{head}\t{full}"),
        "Push the current branch or synchronize it with origin before starting Claude Cloud"
    );
    Ok((branch.to_owned(), head))
}

pub(in super::super) fn subscription(command: &mut Command) {
    for key in [
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_BASE_URL",
        "CLAUDE_CODE_USE_BEDROCK",
        "CLAUDE_CODE_USE_VERTEX",
        "CLAUDE_CODE_USE_FOUNDRY",
    ] {
        command.env_remove(key);
    }
}

// Claude also accepts an ID or a URL in --cloud. Keep a task that begins
// with a reference in description mode, including on CLIs matching a prefix.
fn attachment_prefix(text: &str) -> bool {
    let trimmed = text.trim_start();
    [
        "session_",
        "cse_",
        "https://claude.ai/code/",
        "http://claude.ai/code/",
        "claude.ai/code/",
    ]
    .iter()
    .any(|prefix| {
        trimmed
            .get(..prefix.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
    })
}

pub(in super::super) fn task(text: &str) -> Cow<'_, str> {
    if attachment_prefix(text) {
        format!("Task\n{text}").into()
    } else {
        text.into()
    }
}

#[cfg(target_os = "linux")]
fn linux_arg_limit() -> usize {
    // SAFETY: sysconf takes a constant selector and no pointers.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    32 * usize::try_from(page_size).unwrap_or(4096)
}

fn launch_command(cli: &Path, repo: &Path, text: &str) -> Result<Command> {
    let trimmed = text.trim();
    ensure!(
        !trimmed.is_empty()
            && (!attachment_prefix(trimmed) || trimmed.contains(char::is_whitespace))
            && !text.contains('\0'),
        "Expected a new task description, not a Claude session id or URL"
    );
    let arg = format!("--cloud={}", task(text));
    // Linux limits a single argument, including its NUL, to 32 pages.
    #[cfg(target_os = "linux")]
    ensure!(
        arg.len() < linux_arg_limit(),
        "Claude Cloud task exceeds the Linux argument limit. Shorten the UTF-8 text"
    );
    let mut command = in_repo(cli, repo);
    command.args(["--setting-sources", "user"]).arg(arg);
    subscription(&mut command);
    Ok(command)
}

pub(in super::super) async fn start(
    cfg: &Config,
    repo: &Path,
    text: &str,
    model: Option<&str>,
    effort: Option<&str>,
) -> Result<Value> {
    let cli = cfg
        .claude_cli
        .as_deref()
        .context("Configure claude_cli for Claude Code on the web")?;
    ensure!(
        repo.is_absolute() && repo.is_dir(),
        "Expected an absolute checkout path"
    );
    if let Some(model) = model {
        ensure!(
            !model.is_empty()
                && model.len() <= 256
                && !model.starts_with('-')
                && model
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric()
                        || matches!(b, b'.' | b'-' | b'_' | b'[' | b']')),
            "Invalid Claude Cloud model"
        );
    }
    if let Some(effort) = effort {
        ensure!(
            matches!(effort, "low" | "medium" | "high" | "xhigh" | "max"),
            "Unsupported Claude Cloud effort"
        );
    }
    let repo = tokio::fs::canonicalize(repo).await?;
    let mut command = launch_command(cli, &repo, text)?;
    let help = probe_help(cli, &repo).await?;
    ensure!(help, "Claude Code must support --cloud");
    let (branch, head) = pushed_branch(&repo).await?;
    command.env("NO_COLOR", "1").env("TERM", "xterm-256color");
    if let Some(model) = model {
        command.args(["--model", model]);
    }
    if let Some(effort) = effort {
        command.args(["--effort", effort]);
    }
    let id = crate::commands::terminal_receipt(command, parse_launch)
        .await
        .context("Cannot start Claude Code in a private terminal")?
        .map_err(|error| {
            if error.is::<AdmissionError>() {
                error
            } else {
                unconfirmed(error.to_string())
            }
        })?;
    let mut result = receipt(Provider::Claude, &id);
    result["status"] = json!("started");
    result["branch"] = json!(branch);
    result["verifiedHead"] = json!(head);
    Ok(result)
}

// Keep visible text only. CSI cursor movements can separate words, while
// OSC hyperlinks contain a second (invisible) copy of the session URL.
pub(in super::super) fn visible(bytes: &[u8]) -> String {
    let mut out = Vec::with_capacity(bytes.len());
    let mut it = bytes.iter().copied();
    while let Some(byte) = it.next() {
        match byte {
            0x1b => match it.next() {
                Some(b'[') => {
                    if let Some(end) = it.find(|b| (0x40..=0x7e).contains(b))
                        && matches!(end, b'G' | b'C' | b'H')
                    {
                        out.push(b' ');
                    }
                }
                Some(b']') => {
                    while let Some(b) = it.next() {
                        if b == 7 || (b == 0x1b && it.next() == Some(b'\\')) {
                            break;
                        }
                    }
                }
                Some(b'(' | b')') => {
                    it.next();
                }
                _ => {}
            },
            b'\r' => out.push(b'\n'),
            b'\n' | b'\t' | 32..=126 => out.push(byte),
            _ => {}
        }
    }
    String::from_utf8(out).expect("ASCII only")
}

fn parse_launch(bytes: &[u8], eof: bool) -> Result<Option<String>> {
    let text = visible(bytes);
    let mut created = false;
    let mut receipt = None;
    for line in text.split_inclusive('\n') {
        if !created {
            let lower = line.trim_start().to_ascii_lowercase();
            if [
                "do you trust the files",
                "do you trust this folder",
                "trust this folder",
                "yes, i trust this folder",
                "no, exit",
            ]
            .iter()
            .any(|word| lower.starts_with(word))
            {
                return Err(AdmissionError::Rejected(
                    "Claude requires an interactive trust decision in this checkout",
                )
                .into());
            }
            if [
                "not logged in",
                "please log in",
                "please sign in",
                "select login method",
            ]
            .iter()
            .any(|word| lower.starts_with(word))
            {
                return Err(AdmissionError::Rejected(
                    "Sign in to Claude Code before launching a cloud session",
                )
                .into());
            }
        }
        if !eof && !line.ends_with('\n') {
            break;
        }
        let line = line.trim();
        if line.starts_with("Created cloud session:") {
            created = true;
            continue;
        }
        if !created {
            continue;
        }
        let Some(url) = line.strip_prefix("View:").map(str::trim) else {
            continue;
        };
        let id = url
            .strip_prefix("https://claude.ai/code/")
            .and_then(|s| s.split(['?', '#']).next())
            .filter(|id| Provider::Claude.valid(id))
            .context("Invalid Claude session URL")?;
        ensure!(
            receipt.is_none_or(|prior| prior == id),
            "Ambiguous Claude session receipt"
        );
        receipt = Some(id);
    }
    Ok(receipt.map(str::to_owned))
}

async fn probe_help(cli: &Path, repo: &Path) -> Result<bool> {
    let mut command = in_repo(cli, repo);
    subscription(&mut command);
    command.arg("--help");
    Ok(probe(&mut command)
        .await?
        .lines()
        .any(|line| line.trim_start().starts_with("--cloud ")))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cloud_receipt_requires_complete_visible_output_and_one_id() {
        let start = "Created cloud session: test\nView: https://claude.ai/code/session_abc";
        assert!(parse_launch(start.as_bytes(), false).unwrap().is_none());
        assert_eq!(
            parse_launch(start.as_bytes(), true).unwrap().as_deref(),
            Some("session_abc")
        );
        assert!(
            parse_launch(
                format!("{start}\nView: https://claude.ai/code/cse_other\n").as_bytes(),
                false
            )
            .is_err()
        );
        let osc = "Created cloud session: test\r\nView: \x1b]8;;https://example.org/\x07https://claude.ai/code/cse_ok\x1b]8;;\x07\r\n";
        assert_eq!(
            parse_launch(osc.as_bytes(), false).unwrap().as_deref(),
            Some("cse_ok")
        );
        assert!(
            parse_launch(b"View: https://claude.ai/code/session_only\n", true)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn cloud_cli_uses_subscription_creation_for_an_arbitrary_new_task() {
        let cli = Path::new("/usr/local/bin/claude");
        let repo = Path::new("/example/project");
        let cmd = launch_command(cli, repo, "--literal\nsecond line").unwrap();
        assert_eq!(cmd.as_std().get_current_dir(), Some(repo));
        assert_eq!(
            cmd.as_std().get_args().collect::<Vec<_>>(),
            [
                "--setting-sources",
                "user",
                "--cloud=--literal\nsecond line"
            ]
        );
        for prefix in [
            "https://claude.ai/code/session_existing",
            "claude.ai/code/cse_some",
            "session_existing",
        ] {
            let description = format!("{prefix}\nPlease review this conversation.");
            let cmd = launch_command(cli, repo, &description).unwrap();
            assert_eq!(
                cmd.as_std().get_args().nth(2).unwrap().to_str().unwrap(),
                format!("--cloud=Task\n{description}")
            );
        }
        #[cfg(target_os = "linux")]
        {
            let limit = linux_arg_limit();
            let mut text = "𐐷".repeat((limit - "--cloud=".len()) / 4);
            assert!(launch_command(cli, repo, &text).is_err());
            text.pop();
            assert!(launch_command(cli, repo, &text).is_ok());
        }
        for task in [
            "session_existing",
            "https://claude.ai/code/session_existing",
            "cse_abc",
            "",
        ] {
            assert!(launch_command(cli, repo, task).is_err());
        }
    }
}
