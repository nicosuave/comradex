//! Isolated git worktree management for parallel delegated agents.
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

const GIT_OP_TIMEOUT: Duration = Duration::from_secs(30);

/// Remote projects can point to a single checkout, a directory of checkouts,
/// or a plain workspace. Only the last can run directly in the configured folder.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RemoteLayout {
    Repository,
    Collection,
    Plain,
}

pub fn remote_layout(root: &Path) -> Result<RemoteLayout> {
    let root = root.canonicalize()?;
    for dir in root.ancestors() {
        if dir.join(".git").try_exists()? {
            return Ok(RemoteLayout::Repository);
        }
    }
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() && entry.path().join(".git").try_exists()? {
            return Ok(RemoteLayout::Collection);
        }
    }
    Ok(RemoteLayout::Plain)
}

/// Refuse non-directories, broken links and paths that resolve to a volume's
/// filesystem root, including before the configured directory has been created.
pub fn validate_worktree_root(root: &Path) -> Result<()> {
    if !root.is_absolute()
        || root
            .components()
            .any(|c| c == std::path::Component::ParentDir)
    {
        bail!("expected an absolute directory without parent components");
    }
    for ancestor in root.ancestors() {
        match fs::symlink_metadata(ancestor) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
            Ok(_) => {
                let resolved = ancestor.canonicalize()?;
                if !resolved.is_dir() || (ancestor == root && resolved.parent().is_none()) {
                    bail!("expected a directory below the filesystem root");
                }
                return Ok(());
            }
        }
    }
    bail!("no existing parent directory")
}

/// Only accept a directly contained primary checkout.
pub fn collection_repo(root: &Path, name: &str) -> Result<PathBuf> {
    if name.is_empty() || name.starts_with('.') || name.contains(['/', '\\']) || name.contains('\0')
    {
        bail!("Specify repository as a single checkout name under the project");
    }
    let repo = root.join(name);
    if !repo.join(".git").is_dir()
        || repo.canonicalize()? != repo
        || repo.join(".git").canonicalize()? != repo.join(".git")
    {
        bail!("The selected repository must be a primary Git checkout inside the project");
    }
    Ok(repo)
}

/// Persisted metadata for an isolated git worktree owned by a delegated child.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeRecord {
    /// Canonical root of the detached git worktree checkout.
    pub path: PathBuf,
    /// Canonical working directory inside `path` (preserving the parent's
    /// repository-relative subdirectory, if any).
    #[serde(default)]
    pub effective_cwd: PathBuf,
    /// Stable canonical git common directory (`.git`) used to manage/remove
    /// this worktree even if an ancestor worktree is deleted.
    #[serde(default)]
    pub git_common_dir: PathBuf,
    /// Canonical top-level root of the source checkout when created.
    pub repo_root: PathBuf,
    /// Commit SHA at which the detached worktree was created.
    pub head_commit: String,
}

impl WorktreeRecord {
    /// Return the working directory to run the child in, falling back to `path`
    /// for records persisted before `effective_cwd` existed.
    pub fn cwd(&self) -> &Path {
        if self.effective_cwd.as_os_str().is_empty() {
            &self.path
        } else {
            &self.effective_cwd
        }
    }

    /// Check both sides of Git's linked-checkout registration. A directory
    /// or a .git file by itself can belong to a replacement checkout.
    pub fn verify(&self) -> Result<()> {
        let marker = self.path.join(".git");
        let read = |path: &Path| -> Result<String> {
            let meta = fs::symlink_metadata(path)?;
            if !meta.is_file() || meta.len() > 8192 {
                bail!("Invalid worktree metadata");
            }
            Ok(fs::read_to_string(path)?
                .trim_end_matches(['\r', '\n'])
                .to_owned())
        };
        let pointer = read(&marker)?;
        let git = self
            .path
            .join(
                pointer
                    .strip_prefix("gitdir: ")
                    .context("Missing linked worktree")?,
            )
            .canonicalize()?;
        if self.path.canonicalize()? != self.path
            || !self.cwd().starts_with(&self.path)
            || self.cwd().canonicalize()? != self.cwd()
            || git.parent() != Some(self.git_common_dir.join("worktrees").as_path())
            || git.join(read(&git.join("commondir"))?).canonicalize()? != self.git_common_dir
            || git.join(read(&git.join("gitdir"))?).canonicalize()? != marker
        {
            bail!("Worktree registration changed");
        }
        Ok(())
    }

    fn git_anchor(&self) -> &Path {
        if !self.git_common_dir.as_os_str().is_empty() && self.git_common_dir.exists() {
            &self.git_common_dir
        } else {
            &self.repo_root
        }
    }
}

/// Resolve the git top-level repository root, stable common git dir, and HEAD
/// commit for `cwd`.
pub fn inspect_repo(cwd: &Path) -> Result<(PathBuf, PathBuf, String)> {
    let (root, common) = repo_paths(cwd)?;
    Ok((
        root,
        common,
        git_stdout(cwd, &["rev-parse", "HEAD"])?.trim().to_owned(),
    ))
}

fn repo_paths(cwd: &Path) -> Result<(PathBuf, PathBuf)> {
    let cwd = fs::canonicalize(cwd).with_context(|| format!("Resolve {}", cwd.display()))?;
    let root = git_stdout(&cwd, &["rev-parse", "--show-toplevel"])
        .context("Worktree isolation requires the parent cwd to be inside a git repository")?;
    let common = git_stdout(&cwd, &["rev-parse", "--git-common-dir"])
        .context("Resolve git common directory")?;
    let root = fs::canonicalize(root.trim())
        .with_context(|| format!("Resolve repository root {}", root.trim()))?;
    let common_raw = PathBuf::from(common.trim());
    let common_abs = if common_raw.is_absolute() {
        common_raw
    } else {
        cwd.join(common_raw)
    };
    let git_common_dir = fs::canonicalize(&common_abs)
        .with_context(|| format!("Resolve git common directory {}", common_abs.display()))?;
    Ok((root, git_common_dir))
}

fn absolutize_base_dir(base_dir: &Path) -> Result<PathBuf> {
    let abs = if base_dir.is_absolute() {
        base_dir.to_path_buf()
    } else {
        std::env::current_dir()
            .context("Resolve current working directory for worktree base")?
            .join(base_dir)
    };
    validate_worktree_root(&abs)?;
    // A configured root may already exist. Only set permissions on creation.
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&abs)?;
    let resolved = fs::canonicalize(&abs)
        .with_context(|| format!("Resolve worktree base {}", abs.display()))?;
    validate_worktree_root(&resolved)?;
    Ok(resolved)
}

/// Create a detached git worktree under `base_dir` at the parent repository's
/// HEAD, preserving the parent's repository-relative subdirectory.
pub fn create_worktree(parent_cwd: &Path, base_dir: &Path, slug: &str) -> Result<WorktreeRecord> {
    Checkout::prepare(parent_cwd, None)?.create(base_dir, slug, None)
}

struct Checkout {
    repo_root: PathBuf,
    git_common_dir: PathBuf,
    relative: PathBuf,
    fetch: bool,
}

impl Checkout {
    fn prepare(parent: &Path, project: Option<&Path>) -> Result<Self> {
        let parent = parent.canonicalize()?;
        let (repo_root, git_common_dir) = repo_paths(&parent)?;
        if let Some(project) = project
            && project != parent
        {
            let name = repo_root
                .file_name()
                .and_then(|n| n.to_str())
                .context("Invalid repository")?;
            if parent != repo_root
                || collection_repo(project, name)? != repo_root
                || git_common_dir != repo_root.join(".git")
            {
                bail!("Selected repository does not belong to the project");
            }
        }
        let relative = parent.strip_prefix(&repo_root)?.to_owned();
        let fetch = project.is_some()
            && git_stdout(&repo_root, &["remote"])?
                .lines()
                .any(|s| s == "origin");
        Ok(Self {
            repo_root,
            git_common_dir,
            relative,
            fetch,
        })
    }

    fn create(
        self,
        base_dir: &Path,
        slug: &str,
        fetched: Option<FetchedHead>,
    ) -> Result<WorktreeRecord> {
        let Self {
            repo_root,
            git_common_dir,
            relative,
            ..
        } = self;
        let revision = fetched
            .as_ref()
            .map_or("HEAD", |head| head.reference.as_str());
        let head_commit = git_stdout(
            &repo_root,
            &["rev-parse", "--verify", &format!("{revision}^{{commit}}")],
        )?
        .trim()
        .to_owned();
        let abs_base = absolutize_base_dir(base_dir)?;
        let safe_slug: String = slug
            .chars()
            .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_'))
            .take(32)
            .collect();
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..12];
        let dir_name = if safe_slug.is_empty() {
            format!("wt-{suffix}")
        } else {
            format!("{safe_slug}-{suffix}")
        };
        let target = abs_base.join(dir_name);
        // Reserve a fresh name so a failed add can never clean up someone else's directory.
        fs::create_dir(&target)?;
        let mut record = WorktreeRecord {
            path: target,
            effective_cwd: PathBuf::new(),
            git_common_dir,
            repo_root,
            head_commit,
        };
        let added = git_for_anchor(&record)
            .args(["worktree", "add", "--detach"])
            .arg(&record.path)
            .arg(&record.head_commit)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let checked = (|| -> Result<PathBuf> {
            if !added.context("Run git worktree add")?.success() {
                bail!("git worktree add failed");
            }
            record.verify()?;
            let sub = record.path.join(relative);
            if !sub.is_dir() || sub.canonicalize()? != sub {
                bail!("Parent subdirectory is unavailable at the selected revision");
            }
            Ok(sub)
        })();
        match checked {
            Ok(cwd) => {
                record.effective_cwd = cwd;
                Ok(record)
            }
            Err(error) => {
                // A post-checkout hook may fail after Git has registered the tree.
                if record.verify().is_ok() {
                    force_remove_abandoned_worktree(&record)?;
                } else {
                    let _ = fs::remove_dir(&record.path);
                }
                Err(error)
            }
        }
    }
}

/// Pin the fetched commit until Git has registered this particular checkout.
/// Concurrent tasks never update or resolve a shared ref or FETCH_HEAD.
struct FetchedHead {
    repo: PathBuf,
    reference: String,
}

impl Drop for FetchedHead {
    fn drop(&mut self) {
        let _ = git_stdout(&self.repo, &["update-ref", "-d", &self.reference]);
    }
}

async fn fetch_head(repo: &Path, deadline: Duration) -> Result<FetchedHead> {
    let head = FetchedHead {
        repo: repo.to_owned(),
        reference: format!("refs/comradex/tasks/{}", uuid::Uuid::new_v4().simple()),
    };
    let mut cmd = tokio::process::Command::from(git_command());
    let mut child = cmd
        .current_dir(repo)
        .args([
            "fetch",
            "--quiet",
            "--no-tags",
            "--no-recurse-submodules",
            "--no-write-fetch-head",
            "--no-auto-maintenance",
            "--refmap=",
            "origin",
            &format!("HEAD:{}", head.reference),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .context("Start git fetch")?;
    let group = crate::backend::ProcessGroupGuard {
        id: child.id().context("Missing git fetch process")?,
        alive: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
    };
    let status = match tokio::time::timeout(deadline, child.wait()).await {
        Ok(status) => status?,
        Err(_) => {
            drop(group);
            let _ = child.wait().await;
            bail!("Timed out fetching the default branch from origin");
        }
    };
    group
        .alive
        .store(false, std::sync::atomic::Ordering::Release);
    if !status.success() {
        bail!("Could not fetch the default branch from origin");
    }
    Ok(head)
}

/// Keep the guard in the event queue until the router accepts ownership.
pub async fn create_worktree_async(
    parent_cwd: PathBuf,
    base_dir: PathBuf,
    slug: String,
    remote: Option<PathBuf>,
) -> Result<AbandonedWorktreeGuard> {
    let checkout =
        tokio::task::spawn_blocking(move || Checkout::prepare(&parent_cwd, remote.as_deref()))
            .await??;
    let fetched = if checkout.fetch {
        Some(fetch_head(&checkout.repo_root, GIT_OP_TIMEOUT).await?)
    } else {
        None
    };
    tokio::time::timeout(
        GIT_OP_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            checkout
                .create(&base_dir, &slug, fetched)
                .map(AbandonedWorktreeGuard::new)
        }),
    )
    .await
    .context("Timed out creating isolated git worktree")?
    .context("Worktree creation task failed")?
}

/// Check whether `record` has no uncommitted/untracked files AND its HEAD has
/// not moved away from the original `head_commit`.
pub fn is_safe_to_remove(record: &WorktreeRecord) -> Result<bool> {
    if !record.path.exists() {
        return Ok(true);
    }
    let status = git_stdout(&record.path, &["status", "--porcelain"])?;
    if !status.trim().is_empty() {
        return Ok(false);
    }
    let current_head = git_stdout(&record.path, &["rev-parse", "HEAD"])?;
    Ok(current_head.trim() == record.head_commit)
}

/// Remove a worktree ONLY when it is completely clean and still at its initial
/// `head_commit`. Returns `Ok(true)` if removed (or already absent), `Ok(false)`
/// if preserved because it contains edits or new commits.
pub fn remove_worktree_if_clean(record: &WorktreeRecord) -> Result<bool> {
    if !record.path.exists() {
        let _ = git_worktree_prune(record);
        return Ok(true);
    }
    if !is_safe_to_remove(record)? {
        return Ok(false);
    }
    let output = git_for_anchor(record)
        .args(["worktree", "remove"])
        .arg(&record.path)
        .output()
        .context("Run git worktree remove")?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("git worktree remove failed: {}", stderr.trim());
    }
    Ok(true)
}

/// Force-remove an abandoned worktree for a spawn that failed or was cancelled
/// *before* any child turn ever ran. Never use on a thread that has executed.
pub fn force_remove_abandoned_worktree(record: &WorktreeRecord) -> Result<()> {
    if !record.path.exists() {
        let _ = git_worktree_prune(record);
        return Ok(());
    }
    let output = git_for_anchor(record)
        .args(["worktree", "remove", "--force"])
        .arg(&record.path)
        .output()
        .context("Run git worktree remove --force")?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("git worktree remove --force failed: {}", stderr.trim());
    }
    Ok(())
}

/// Async wrapper for non-destructive worktree removal off the router event loop.
pub async fn remove_worktree_if_clean_async(record: WorktreeRecord) -> Result<bool> {
    tokio::time::timeout(
        GIT_OP_TIMEOUT,
        tokio::task::spawn_blocking(move || remove_worktree_if_clean(&record)),
    )
    .await
    .context("Timed out removing clean worktree")?
    .context("Worktree cleanup task failed")?
}

/// RAII guard owning an isolated worktree during pre-execution launch phases.
/// If dropped before `commit()` (due to spawn failure, cancellation, or
/// timeout), schedules asynchronous forced cleanup of the unused checkout so
/// abandoned worktrees can never leak.
#[derive(Debug)]
pub struct AbandonedWorktreeGuard {
    record: Option<WorktreeRecord>,
}

impl AbandonedWorktreeGuard {
    pub fn new(record: WorktreeRecord) -> Self {
        Self {
            record: Some(record),
        }
    }

    pub fn record(&self) -> Option<&WorktreeRecord> {
        self.record.as_ref()
    }

    /// Transfer ownership of the worktree to an accepted child agent so
    /// dropping this guard will not remove it.
    pub fn commit(mut self) -> Option<WorktreeRecord> {
        self.record.take()
    }
}

impl Drop for AbandonedWorktreeGuard {
    fn drop(&mut self) {
        let Some(record) = self.record.take() else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = force_remove_abandoned_worktree_async(record).await;
            });
        } else {
            let _ = force_remove_abandoned_worktree(&record);
        }
    }
}

/// Async wrapper for forced teardown of an abandoned pre-execution worktree.
pub async fn force_remove_abandoned_worktree_async(record: WorktreeRecord) -> Result<()> {
    tokio::time::timeout(
        GIT_OP_TIMEOUT,
        tokio::task::spawn_blocking(move || force_remove_abandoned_worktree(&record)),
    )
    .await
    .context("Timed out removing abandoned worktree")?
    .context("Abandoned worktree cleanup task failed")?
}

fn git_command() -> Command {
    let mut command = Command::new("git");
    command
        .env_remove("GIT_DIR")
        .env_remove("GIT_COMMON_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null());
    command
}

fn git_for_anchor(record: &WorktreeRecord) -> Command {
    let mut command = git_command();
    let anchor = record.git_anchor();
    if anchor == record.git_common_dir && !anchor.as_os_str().is_empty() {
        command.arg("--git-dir").arg(anchor);
    } else {
        command.arg("-C").arg(anchor);
    }
    command
}

fn git_worktree_prune(record: &WorktreeRecord) -> Result<()> {
    let _ = git_for_anchor(record)
        .args(["worktree", "prune"])
        .output()?;
    Ok(())
}

fn git_stdout(cwd: &Path, args: &[&str]) -> Result<String> {
    let output = git_command()
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()
        .with_context(|| format!("Run git {}", args.join(" ")))?;
    if !output.status.success() {
        bail!("git {} failed", args[0]);
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn init_repo(dir: &Path) {
        for args in [
            vec!["init"],
            vec!["config", "user.email", "test@example.com"],
            vec!["config", "user.name", "Test User"],
        ] {
            let status = Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(&args)
                .status()
                .unwrap();
            assert!(status.success());
        }
        fs::create_dir_all(dir.join("packages/api")).unwrap();
        fs::write(dir.join("README.md"), "hello\n").unwrap();
        fs::write(dir.join("packages/api/mod.rs"), "pub fn ok() {}\n").unwrap();
        for args in [vec!["add", "."], vec!["commit", "-m", "initial"]] {
            let status = Command::new("git")
                .arg("-C")
                .arg(dir)
                .args(&args)
                .status()
                .unwrap();
            assert!(status.success());
        }
    }

    #[test]
    fn clean_removal_preserves_dirty_files_and_detached_commits() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        fs::create_dir(&repo).unwrap();
        init_repo(&repo);
        let worktrees = temp.path().join("worktrees");

        let record = create_worktree(&repo, &worktrees, "Parallel Coder").unwrap();
        assert!(record.path.exists());
        assert_eq!(record.cwd(), record.path.as_path());

        // Dirty file must prevent clean removal.
        fs::write(record.path.join("child.txt"), "isolated\n").unwrap();
        assert!(!repo.join("child.txt").exists());
        assert!(!remove_worktree_if_clean(&record).unwrap());
        assert!(record.path.exists());

        // Committing the file advances HEAD beyond head_commit — still preserved!
        for args in [vec!["add", "."], vec!["commit", "-m", "child work"]] {
            assert!(
                Command::new("git")
                    .arg("-C")
                    .arg(&record.path)
                    .args(&args)
                    .status()
                    .unwrap()
                    .success()
            );
        }
        assert!(!remove_worktree_if_clean(&record).unwrap());
        assert!(record.path.exists());

        // A pristine worktree IS removed cleanly.
        let pristine = create_worktree(&repo, &worktrees, "Pristine").unwrap();
        assert!(remove_worktree_if_clean(&pristine).unwrap());
        assert!(!pristine.path.exists());
    }

    #[test]
    fn preserves_subdirectory_and_survives_nested_parent_worktree_removal() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        fs::create_dir(&repo).unwrap();
        init_repo(&repo);
        let worktrees = temp.path().join("worktrees");

        let sub = repo.join("packages/api");
        let parent_wt = create_worktree(&sub, &worktrees, "Parent").unwrap();
        assert!(parent_wt.cwd().ends_with("packages/api"));
        assert!(parent_wt.cwd().join("mod.rs").exists());

        // Nested isolated worktree anchored to stable git_common_dir survives
        // removal of parent_wt and cleans up cleanly afterwards.
        let child_wt = create_worktree(parent_wt.cwd(), &worktrees, "Child").unwrap();
        assert_eq!(child_wt.git_common_dir, parent_wt.git_common_dir);
        assert!(remove_worktree_if_clean(&parent_wt).unwrap());
        assert!(!parent_wt.path.exists());
        assert!(remove_worktree_if_clean(&child_wt).unwrap());
        assert!(!child_wt.path.exists());
    }

    #[test]
    fn abandoned_worktree_guard_removes_on_drop_and_preserves_on_commit() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        fs::create_dir(&repo).unwrap();
        init_repo(&repo);
        let worktrees = temp.path().join("worktrees");

        let abandoned = create_worktree(&repo, &worktrees, "Abandoned").unwrap();
        let abandoned_path = abandoned.path.clone();
        {
            let _guard = AbandonedWorktreeGuard::new(abandoned);
            assert!(abandoned_path.exists());
        }
        assert!(!abandoned_path.exists());

        let committed = create_worktree(&repo, &worktrees, "Committed").unwrap();
        let committed_path = committed.path.clone();
        {
            let guard = AbandonedWorktreeGuard::new(committed);
            let record = guard.commit().unwrap();
            assert_eq!(record.path, committed_path);
        }
        assert!(committed_path.exists());
    }

    #[test]
    fn layout_and_root_checks_do_not_treat_errors_as_plain_workspaces() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let file = root.join("file");
        fs::write(&file, "file").unwrap();
        let alias = root.join("alias");
        std::os::unix::fs::symlink("/", &alias).unwrap();
        for invalid in [file.clone(), alias, root.join(".."), file.join("nested")] {
            assert!(validate_worktree_root(&invalid).is_err());
            assert!(absolutize_base_dir(&invalid).is_err());
        }
        assert!(remote_layout(&file).is_err());
        let missing = root.join("fresh/trees");
        assert!(remote_layout(&missing).is_err());
        validate_worktree_root(&missing).unwrap();
        assert!(!missing.exists());
        assert!(absolutize_base_dir(&missing).unwrap().is_dir());
    }

    #[test]
    fn verifies_checkout_identity_and_cleans_failed_hooks() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("trees");
        let repo = temp.path().join("repo");
        let other = temp.path().join("other");
        for dir in [&repo, &other] {
            fs::create_dir(dir).unwrap();
            init_repo(dir);
        }
        let hook = repo.join(".git/hooks/post-checkout");
        fs::write(&hook, "#!/bin/sh\nexit 1\n").unwrap();
        fs::set_permissions(&hook, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(create_worktree(&repo, &base, "failed").is_err());
        assert_eq!(fs::read_dir(&base).unwrap().count(), 0);
        assert_eq!(
            git_stdout(&repo, &["worktree", "list"])
                .unwrap()
                .lines()
                .count(),
            1
        );
        fs::remove_file(hook).unwrap();
        let saved = create_worktree(&repo, &base, "task").unwrap();
        saved.verify().unwrap();
        remove_worktree_if_clean(&saved).unwrap();
        git_stdout(
            &other,
            &["worktree", "add", "--detach", saved.path.to_str().unwrap()],
        )
        .unwrap();
        assert!(saved.verify().is_err());
    }

    #[tokio::test]
    async fn remote_default_branch_is_pinned_per_launch_without_a_local_commit() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        let origin = temp.path().join("origin");
        let base = temp.path().join("trees");
        fs::create_dir(&repo).unwrap();
        fs::create_dir(&origin).unwrap();
        init_repo(&origin);
        git_stdout(&repo, &["init"]).unwrap();
        git_stdout(
            &repo,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        )
        .unwrap();
        let repo = repo.canonicalize().unwrap();
        let launch = || Checkout::prepare(&repo, Some(&repo)).unwrap();
        let older = fetch_head(&repo, GIT_OP_TIMEOUT).await.unwrap();
        fs::write(origin.join("README.md"), "updated").unwrap();
        git_stdout(&origin, &["commit", "-am", "advance"]).unwrap();
        let (a, b) = tokio::join!(
            fetch_head(&repo, GIT_OP_TIMEOUT),
            fetch_head(&repo, GIT_OP_TIMEOUT)
        );
        let newer = a.unwrap();
        let another = b.unwrap();
        assert_ne!(newer.reference, another.reference);
        drop(another);
        let current = launch().create(&base, "new", Some(newer)).unwrap();
        let original = launch().create(&base, "old", Some(older)).unwrap();
        assert_eq!(
            fs::read_to_string(current.path.join("README.md")).unwrap(),
            "updated"
        );
        assert_eq!(
            fs::read_to_string(original.path.join("README.md")).unwrap(),
            "hello\n"
        );
        assert!(
            git_stdout(&repo, &["for-each-ref", "refs/comradex/tasks"])
                .unwrap()
                .is_empty()
        );
        assert!(!repo.join(".git/FETCH_HEAD").exists());
        assert!(git_stdout(&repo, &["rev-parse", "--verify", "HEAD"]).is_err());
    }

    #[tokio::test]
    async fn failed_fetch_is_private_and_a_stalled_transport_is_stopped() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        init_repo(repo);
        let helper = repo.join("upload");
        let install = |body: &str| {
            fs::write(&helper, format!("#!/bin/sh\n{body}\n")).unwrap();
            fs::set_permissions(&helper, fs::Permissions::from_mode(0o700)).unwrap();
        };
        git_stdout(repo, &["remote", "add", "origin", repo.to_str().unwrap()]).unwrap();
        git_stdout(
            repo,
            &[
                "config",
                "remote.origin.uploadpack",
                helper.to_str().unwrap(),
            ],
        )
        .unwrap();
        install("echo private-origin-detail >&2; exit 1");
        let error = fetch_head(repo, GIT_OP_TIMEOUT).await.err().unwrap();
        assert!(!format!("{error:#}").contains("private-origin-detail"));
        install("echo $$ > transport-pid; exec sleep 30");
        let error = fetch_head(repo, Duration::from_secs(1))
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("Timed out"), "{error}");
        let pid = fs::read_to_string(repo.join("transport-pid"))
            .unwrap()
            .trim()
            .parse::<i32>()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            // Signal zero checks whether the helper is still present.
            while unsafe { libc::kill(pid, 0) } == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn remote_subdirectory_preserves_the_assigned_relative_path() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        fs::create_dir(&repo).unwrap();
        init_repo(&repo);
        let project = repo.join("packages/api").canonicalize().unwrap();
        assert_eq!(remote_layout(&project).unwrap(), RemoteLayout::Repository);
        let guard = create_worktree_async(
            project.clone(),
            temp.path().join("trees"),
            "child".into(),
            Some(project.clone()),
        )
        .await
        .unwrap();
        let record = guard.commit().unwrap();
        assert_eq!(record.cwd(), record.path.join("packages/api"));
        fs::write(record.cwd().join("mod.rs"), "changed").unwrap();
        assert_ne!(
            fs::read_to_string(project.join("mod.rs")).unwrap(),
            "changed"
        );
    }

    #[test]
    fn rejects_non_git_directory() {
        let temp = tempfile::tempdir().unwrap();
        let plain = temp.path().join("plain");
        fs::create_dir(&plain).unwrap();
        assert!(create_worktree(&plain, &temp.path().join("wt"), "test").is_err());
    }
}
