//! Isolated git worktree management for parallel delegated agents.
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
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

pub fn remote_layout(root: &Path) -> RemoteLayout {
    if root.join(".git").exists() {
        return RemoteLayout::Repository;
    }
    if root.join(".worktrees").exists()
        || fs::read_dir(root).is_ok_and(|mut entries| {
            entries.any(|entry| entry.is_ok_and(|e| e.path().join(".git").exists()))
        })
    {
        return RemoteLayout::Collection;
    }
    RemoteLayout::Plain
}

/// Only accept a directly contained primary checkout. Validate the destination
/// one component at a time before git creates anything in it.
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

fn collection_base(root: &Path, repo: &Path) -> Result<PathBuf> {
    let name = repo.file_name().context("Missing repository name")?;
    let mut base = root.to_owned();
    for part in [
        std::ffi::OsStr::new(".worktrees"),
        std::ffi::OsStr::new("manual"),
        name,
    ] {
        base.push(part);
        match fs::create_dir(&base) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
        if !base.is_dir() || base.canonicalize()? != base {
            bail!("The project's worktree directory must not be redirected");
        }
    }
    Ok(base)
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
    let cwd = fs::canonicalize(cwd).with_context(|| format!("Resolve {}", cwd.display()))?;
    let root = git_stdout(&cwd, &["rev-parse", "--show-toplevel"])
        .context("Worktree isolation requires the parent cwd to be inside a git repository")?;
    let common = git_stdout(&cwd, &["rev-parse", "--git-common-dir"])
        .context("Resolve git common directory")?;
    let head = git_stdout(&cwd, &["rev-parse", "HEAD"])
        .context("Worktree isolation requires at least one commit (valid HEAD)")?;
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
    Ok((root, git_common_dir, head.trim().to_owned()))
}

fn absolutize_base_dir(base_dir: &Path) -> Result<PathBuf> {
    let abs = if base_dir.is_absolute() {
        base_dir.to_path_buf()
    } else {
        std::env::current_dir()
            .context("Resolve current working directory for worktree base")?
            .join(base_dir)
    };
    fs::create_dir_all(&abs)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&abs, fs::Permissions::from_mode(0o700));
    }
    fs::canonicalize(&abs).with_context(|| format!("Resolve worktree base {}", abs.display()))
}

/// Create a detached git worktree under `base_dir` at the parent repository's
/// HEAD, preserving the parent's repository-relative subdirectory.
pub fn create_worktree(parent_cwd: &Path, base_dir: &Path, slug: &str) -> Result<WorktreeRecord> {
    create_checkout(parent_cwd, base_dir, slug, None)
}

fn create_checkout(
    parent_cwd: &Path,
    base_dir: &Path,
    slug: &str,
    remote: Option<&Path>,
) -> Result<WorktreeRecord> {
    let canonical_parent = fs::canonicalize(parent_cwd)
        .with_context(|| format!("Resolve parent cwd {}", parent_cwd.display()))?;
    let (repo_root, git_common_dir, mut head_commit) = inspect_repo(&canonical_parent)?;
    let mut abs_base = None;
    if let Some(project) = remote {
        if repo_root != parent_cwd {
            bail!("Remote repository is not the selected checkout");
        }
        if project != repo_root {
            let name = repo_root
                .file_name()
                .and_then(|n| n.to_str())
                .context("Invalid repository")?;
            if collection_repo(project, name)? != repo_root
                || git_common_dir != repo_root.join(".git")
            {
                bail!("Selected repository does not belong to the project");
            }
            abs_base = Some(collection_base(project, &repo_root)?);
        }
        // Fetch the default branch without changing the primary checkout,
        // its index or FETCH_HEAD. Local-only repositories use their HEAD.
        if git_stdout(&repo_root, &["remote"])?
            .lines()
            .any(|s| s == "origin")
        {
            git_stdout(
                &repo_root,
                &[
                    "fetch",
                    "--quiet",
                    "--no-tags",
                    "--no-recurse-submodules",
                    "--no-write-fetch-head",
                    "--no-auto-maintenance",
                    "origin",
                    "+HEAD:refs/comradex/trunk",
                ],
            )?;
            head_commit = git_stdout(
                &repo_root,
                &["rev-parse", "--verify", "refs/comradex/trunk^{commit}"],
            )?
            .trim()
            .to_owned();
        }
    }
    let relative_subdir = canonical_parent
        .strip_prefix(&repo_root)
        .unwrap_or_else(|_| Path::new(""))
        .to_path_buf();
    let abs_base = match abs_base {
        Some(base) => base,
        None => absolutize_base_dir(base_dir)?,
    };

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
    let output = Command::new("git")
        .arg("--git-dir")
        .arg(&git_common_dir)
        .args(["worktree", "add", "--detach"])
        .arg(&target)
        .arg(&head_commit)
        .output()
        .context("Run git worktree add")?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("git worktree add failed: {}", stderr.trim());
    }
    let path = fs::canonicalize(&target)
        .with_context(|| format!("Resolve created worktree {}", target.display()))?;
    let effective_cwd = if relative_subdir.as_os_str().is_empty() {
        path.clone()
    } else {
        let sub = path.join(&relative_subdir);
        if !sub.is_dir() {
            let record = WorktreeRecord {
                path: path.clone(),
                effective_cwd: path.clone(),
                git_common_dir: git_common_dir.clone(),
                repo_root: repo_root.clone(),
                head_commit: head_commit.clone(),
            };
            let _ = force_remove_abandoned_worktree(&record);
            bail!(
                "Parent subdirectory '{}' does not exist at HEAD ({})",
                relative_subdir.display(),
                &head_commit[..head_commit.len().min(12)]
            );
        }
        fs::canonicalize(&sub)
            .with_context(|| format!("Resolve worktree subdirectory {}", sub.display()))?
    };
    Ok(WorktreeRecord {
        path,
        effective_cwd,
        git_common_dir,
        repo_root,
        head_commit,
    })
}

/// Async wrapper executing `create_worktree` off the router event loop with a
/// bounded timeout.
pub async fn create_worktree_async(
    parent_cwd: PathBuf,
    base_dir: PathBuf,
    slug: String,
    remote: Option<PathBuf>,
) -> Result<WorktreeRecord> {
    // A timed-out blocking task can still finish. Keep ownership of its
    // unstarted checkout until the caller has accepted the result.
    let mut guard = tokio::time::timeout(
        GIT_OP_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            create_checkout(&parent_cwd, &base_dir, &slug, remote.as_deref())
                .map(AbandonedWorktreeGuard::new)
        }),
    )
    .await
    .context("Timed out creating isolated git worktree")?
    .context("Worktree creation task failed")??;
    Ok(guard.record.take().expect("new worktree guard"))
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

fn git_for_anchor(record: &WorktreeRecord) -> Command {
    let mut command = Command::new("git");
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
    let output = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()
        .with_context(|| format!("Run git {}", args.join(" ")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("git {} failed: {}", args.join(" "), stderr.trim());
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
    fn rejects_non_git_directory() {
        let temp = tempfile::tempdir().unwrap();
        let plain = temp.path().join("plain");
        fs::create_dir(&plain).unwrap();
        assert!(create_worktree(&plain, &temp.path().join("wt"), "test").is_err());
    }
}
