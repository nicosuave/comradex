//! Teleport needs a repository identity, not its contents. Run with an
//! isolated empty Git database and all Git transports disabled. Claude keeps
//! its native project history keyed by the stable, empty working directory.
use super::*;
use fs2::FileExt;
use std::{
    io::{self, Seek, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
};

fn pending(turns: &[Value]) -> impl Iterator<Item = &Value> {
    turns
        .iter()
        .filter(|t| t["status"] == "completed")
        .flat_map(|t| t["items"].as_array().into_iter().flatten())
        .filter(|item| omitted(item).is_some())
}

// Key the cooldown to the missing messages, never the newest turn. A new
// shortened reply (or a different installed Claude version) bypasses it.
fn attempt_key(cli: &Path, config: &Path, turns: &[Value]) -> Option<String> {
    let mut hash = Sha256::new();
    let cli = cli.canonicalize().unwrap_or_else(|_| cli.to_owned());
    hash.update(cli.as_os_str().as_encoded_bytes());
    hash.update([0]);
    hash.update(config.as_os_str().as_encoded_bytes());
    let mut missing = pending(turns).peekable();
    missing.peek()?;
    for item in missing {
        hash.update([0]);
        hash.update(item["id"].as_str().unwrap_or_default());
        hash.update([0]);
        hash.update(item["text"].as_str()?);
    }
    Some(format!("{:x}", hash.finalize()))
}

impl Imports {
    pub(in super::super) async fn automate(
        &mut self,
        cli: &Path,
        repo: &Path,
        id: &str,
        turns: &mut [Value],
    ) {
        if pending(turns).next().is_none() {
            return;
        }
        // A watcher may have already recovered this exact session. Reuse
        // proven matches without another Git process or file lock.
        if self.automatic.session == id {
            restore_text(turns, &self.automatic.messages);
            if pending(turns).next().is_none() {
                return;
            }
        }
        if let Err(error) = self.import(cli, repo, id, turns).await {
            eprintln!(
                "comradex: Claude automatic import unavailable ({error}). The reply is shortened"
            );
        }
    }

    async fn import(
        &mut self,
        cli: &Path,
        repo: &Path,
        id: &str,
        turns: &mut [Value],
    ) -> Result<()> {
        ensure!(Provider::Claude.valid(id), "Invalid Claude session ID");
        let config = crate::native_profile::Source::current()?.config;
        let common = cli::direct::common_dir(repo).await?;
        let key = format!("{:x}", Sha256::digest(id.as_bytes()));
        let base = common.join(format!("comradex-teleport-{}", &key[..24]));
        // Transcripts from before file locking still work in read-only repos.
        if !base.with_extension("lock").exists() {
            self.automatic
                .restore(&config, &base.join("checkout"), id, turns)
                .await;
            if pending(turns).next().is_none() {
                return Ok(());
            }
        }
        let mut lock = ImportLock::acquire(&base).await?;
        let mut dir = lock.directory(&base);
        self.automatic
            .restore(&config, &dir.join("checkout"), id, turns)
            .await;
        let Some(attempt) = attempt_key(cli, &config, turns) else {
            return Ok(());
        };
        if lock.recent(&attempt) {
            return Ok(());
        }
        lock.failed = Some(attempt);
        let origin = cli::direct::origin(repo).await?;
        // Do not enter or delete any existing path, including one left by
        // an interrupted import. Remember a new stable project key instead.
        let mut scratch = fs::DirBuilder::new();
        scratch.mode(0o700);
        if let Err(err) = scratch.create(&dir) {
            if err.kind() != io::ErrorKind::AlreadyExists {
                return Err(err.into());
            }
            lock.generation = Some(uuid::Uuid::new_v4());
            dir = lock.directory(&base);
            scratch.create(&dir)?;
        }
        let guard = Scratch(dir);
        let cwd = guard.0.join("checkout");
        let mut cmd = guard.command(cli, &origin).await?;
        cli::direct::subscription(&mut cmd);
        cmd.env_remove(cli::ROUTINE_TOKEN)
            .env("TERM", "xterm-256color")
            .args(["--safe-mode", "--teleport", id]);
        // Older, compacted replies might never appear. Wait for the latest
        // target so a partial history can't end an export prematurely.
        let target = pending(turns).last().unwrap()["id"].clone();
        let result = crate::commands::terminal_export(
            cmd,
            &guard.0.join("reply.txt"),
            |data, echo| ready(data, id, echo),
            async {
                loop {
                    self.automatic.restore(&config, &cwd, id, turns).await;
                    if !pending(turns).any(|item| item["id"] == target) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            },
        )
        .await;
        lock.failed = attempt_key(cli, &config, turns);
        lock.save()?;
        result?;
        ensure!(
            lock.failed.is_none(),
            "No matching complete Claude transcript"
        );
        Ok(())
    }
}

// Keep the inode stable for all waiters. The kernel drops the exclusive lock
// on process death. Only the recovery directory suffix and a digest of any
// failed attempt are persisted, never prompts, session IDs or transcript text.
struct ImportLock {
    file: fs::File,
    generation: Option<uuid::Uuid>,
    previous: String,
    failed: Option<String>,
    saved: bool,
}

impl ImportLock {
    async fn acquire(base: &Path) -> Result<Self> {
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(base.with_extension("lock"))?;
        let meta = file.metadata()?;
        ensure!(
            meta.is_file() && meta.nlink() == 1 && meta.uid() == unsafe { libc::geteuid() },
            "Invalid import lock"
        );
        timeout(Duration::from_secs(40), async {
            loop {
                match file.try_lock_exclusive() {
                    Ok(()) => return Ok::<_, io::Error>(()),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        tokio::time::sleep(Duration::from_millis(250)).await
                    }
                    Err(e) => return Err(e),
                }
            }
        })
        .await
        .context("Another import is still open")??;
        let mut state = String::new();
        Read::take(&mut file, 128).read_to_string(&mut state)?;
        let (generation, previous) = state.split_once('\n').unwrap_or_default();
        Ok(Self {
            file,
            generation: generation.parse().ok(),
            previous: previous.into(),
            failed: None,
            saved: false,
        })
    }

    fn directory(&self, base: &Path) -> PathBuf {
        self.generation.map_or_else(
            || base.to_path_buf(),
            |id| base.with_extension(id.to_string()),
        )
    }

    fn recent(&self, attempt: &str) -> bool {
        self.previous == attempt
            && self
                .file
                .metadata()
                .and_then(|m| m.modified())
                .is_ok_and(|time| {
                    time.elapsed()
                        .is_ok_and(|age| age < Duration::from_secs(300))
                })
    }

    fn save(&mut self) -> io::Result<()> {
        self.file.rewind()?;
        self.file.set_len(0)?;
        write!(
            self.file,
            "{}\n{}",
            self.generation.map(|id| id.to_string()).unwrap_or_default(),
            self.failed.as_deref().unwrap_or_default()
        )?;
        self.saved = true;
        Ok(())
    }
}

impl Drop for ImportLock {
    fn drop(&mut self) {
        // Also throttle a failed preflight or a cancelled export.
        if !self.saved && self.failed.is_some() {
            let _ = self.save();
        }
    }
}

// Require Claude's teleport preamble and a settled, empty input line
// between the two horizontal rules. Never choose a menu or trust option.
fn ready(data: &[u8], id: &str, echo: Option<&str>) -> Result<bool> {
    let screen = String::from_utf8_lossy(data);
    let Some((before, after)) = screen.rsplit_once('❯') else {
        return Ok(false);
    };
    // "❯ Yes, ..." can be part of the transcript while it is being
    // painted. A trust question and selectable answers identify a menu.
    let prior =
        before[before.ceil_char_boundary(before.len().saturating_sub(512))..].to_ascii_lowercase();
    let tail = after.to_ascii_lowercase();
    let interaction = |s: &str| {
        [
            "trust this folder",
            "do you trust",
            "trust the files",
            "sign in to claude",
        ]
        .iter()
        .any(|hint| s.contains(hint))
    };
    ensure!(
        !(interaction(&tail)
            || (interaction(&prior) && (tail.contains("yes,") || tail.contains("no,")))),
        "Claude requires interaction"
    );
    let Some((_, preamble)) = before.split_once("Teleporting") else {
        return Ok(false);
    };
    // Claude positions the cursor with CSI before printing the ID.
    // Match a visible token, never the CSI's numeric column or an OSC URL.
    let preamble = cli::direct::visible(&preamble.as_bytes()[..preamble.floor_char_boundary(512)]);
    if preamble
        .split(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '-' | '_'))
        .find(|token| Provider::Claude.valid(token))
        != Some(id)
    {
        return Ok(false);
    }
    // Fullscreen moves the cursor down. Classic prints line breaks. Require
    // both rules and no editor contents, even for an apparent placeholder.
    let down = "\r\x1b[1B";
    let Some(editor) = after.strip_prefix('\u{a0}') else {
        return Ok(false);
    };
    let editor = echo
        .and_then(|command| editor.strip_prefix(command))
        .unwrap_or(editor);
    let fullscreen = before
        .strip_suffix(down)
        .is_some_and(|s| s.ends_with("────────"))
        && editor
            .strip_prefix(down)
            .is_some_and(|s| s.starts_with("────────"))
        && editor.contains("\x1b[?25h");
    let classic = before.ends_with("\r\n")
        && before.trim_end_matches(['\r', '\n']).ends_with("────────")
        && editor.starts_with('\r')
        && editor
            .trim_start_matches(['\r', '\n'])
            .starts_with("────────")
        && editor.contains("shift+tab");
    Ok(fullscreen || classic)
}

struct Scratch(PathBuf);
impl Scratch {
    async fn command(&self, cli: &Path, origin: &str) -> Result<Command> {
        let cwd = self.0.join("checkout");
        let metadata = self.0.join("metadata");
        fs::create_dir(&cwd)?;
        let mut init = Command::new("git");
        let mut cmd = Command::new(cli);
        for command in [&mut init, &mut cmd] {
            for key in [
                "GIT_DIR",
                "GIT_COMMON_DIR",
                "GIT_WORK_TREE",
                "GIT_INDEX_FILE",
                "GIT_OBJECT_DIRECTORY",
                "GIT_ALTERNATE_OBJECT_DIRECTORIES",
                "GIT_NAMESPACE",
                "GIT_CONFIG",
                "GIT_CONFIG_PARAMETERS",
            ] {
                command.env_remove(key);
            }
            command
                .current_dir(&cwd)
                .env("GIT_CEILING_DIRECTORIES", &self.0)
                .env("GIT_ALLOW_PROTOCOL", "")
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_COUNT", "0");
        }
        // No template hooks, commits, shared objects, refs, or index. Even
        // if teleport tries to fetch a branch it cannot populate a checkout.
        let status = timeout(
            Duration::from_secs(5),
            init.args(["init", "--quiet", "--bare", "--template="])
                .arg(&metadata)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .status(),
        )
        .await??;
        ensure!(status.success(), "Cannot initialize private Git metadata");
        // Git requires a repository-local remote for "remote get-url".
        // origin() accepts only GitHub URLs with simple owner/repo names.
        let mut config = fs::OpenOptions::new()
            .append(true)
            .open(metadata.join("config"))?;
        writeln!(config, "[remote \"origin\"]\n\turl = {origin}")?;
        cmd.env("GIT_DIR", metadata)
            .env("GIT_WORK_TREE", &cwd)
            .env("GIT_CONFIG_COUNT", "1")
            .env("GIT_CONFIG_KEY_0", "core.hooksPath")
            .env("GIT_CONFIG_VALUE_0", "/dev/null");
        Ok(cmd)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.0.join("reply.txt"));
        let _ = fs::remove_dir_all(self.0.join("checkout"));
        let _ = fs::remove_dir_all(self.0.join("metadata"));
        if fs::remove_dir(&self.0).is_err() {
            eprintln!(
                "comradex: could not remove Claude import directory at {}",
                self.0.display()
            );
        }
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn cloud_teleport_lock_is_exclusive_and_failure_expires() {
        use super::*;
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("import");
        let mut first = ImportLock::acquire(&base).await.unwrap();
        let second = fs::File::open(base.with_extension("lock")).unwrap();
        assert_eq!(
            second.try_lock_exclusive().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        first.failed = Some("attempt".into());
        drop(first);
        let next = ImportLock::acquire(&base).await.unwrap();
        assert!(next.recent("attempt"));
        assert!(!next.recent("new attempt"));
        next.file
            .set_modified(SystemTime::now() - Duration::from_secs(301))
            .unwrap();
        assert!(!next.recent("attempt"));
    }

    #[test]
    fn cloud_teleport_requires_its_session_and_an_empty_editor() {
        let input = "Teleporting session_one\r\n────────\r\x1b[1B❯\u{a0}\r\x1b[1B────────\x1b[?25h";
        let ready = |data: &[u8], id: &str| super::ready(data, id, None);
        assert!(ready(input.as_bytes(), "session_one").unwrap());
        assert!(!ready(input.as_bytes(), "session_on").unwrap());
        let positioned = input.replace(
            "Teleporting session_one",
            "Teleporting\x1b[14Gsession…\r\r\n\x1b[2Gsession_one",
        );
        assert!(ready(positioned.as_bytes(), "session_one").unwrap());
        let echo = format!("{positioned}\x1b[77B/export\x1b[11G../reply.txt\x1b[?25h");
        assert!(
            super::ready(echo.as_bytes(), "session_one", Some("/export ../reply.txt")).unwrap()
        );
        let wrong = input.replace("session_one", "session_other\r\nsession_one");
        assert!(!ready(wrong.as_bytes(), "session_one").unwrap());
        assert!(
            !ready(
                "Teleporting session_one\r❯ Yes, a quoted reply".as_bytes(),
                "session_one"
            )
            .unwrap()
        );
        assert!(
            !ready(
                format!("{input}\r❯ Choose a setting").as_bytes(),
                "session_one"
            )
            .unwrap()
        );
        let echo = "/export ../reply.txt";
        let redrawn = input.replace('\u{a0}', &format!("\u{a0}{echo}"));
        assert!(!ready(redrawn.as_bytes(), "session_one").unwrap());
        assert!(super::ready(redrawn.as_bytes(), "session_one", Some(echo)).unwrap());
        let classic = "Teleporting session_one\r\n────────\r\r\n❯\u{a0}\r\r\n────────\r\n(shift+tab to cycle)";
        assert!(ready(classic.as_bytes(), "session_one").unwrap());
        assert!(!ready(input.as_bytes(), "session_other").unwrap());
        assert!(
            !ready(
                "❯\u{a0}\r\x1b[1B────────\x1b[?25h".as_bytes(),
                "session_one"
            )
            .unwrap()
        );
        assert!(!ready(input.replace("❯", "❯text").as_bytes(), "session_one").unwrap());
        assert!(
            ready(
                "Teleporting session_one\rTrust this folder?\r❯ No, exit".as_bytes(),
                "session_one"
            )
            .is_err()
        );
    }
}
