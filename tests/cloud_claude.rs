#![cfg(unix)]

use std::{
    fs,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Output, Stdio},
};

fn script(path: &Path, source: &str) {
    fs::write(path, source).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

fn git(repo: &Path, args: &[&str]) {
    let result = Command::new("git")
        .current_dir(repo)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .args([
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=test@example.com",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let repo = root.join("repo");
    fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-b", "feature/cloud"]);
    git(&repo, &["commit", "--allow-empty", "-m", "first"]);
    git(
        &repo,
        &["remote", "add", "origin", "git@github.com:org/repo.git"],
    );
    // Serve ls-remote through Git's SSH transport, entirely on the local filesystem.
    script(
        &root.join("local-ssh"),
        r#"#!/bin/sh
set -eu
exec git upload-pack "$TEST_ORIGIN"
"#,
    );
    script(
        &root.join("claude"),
        r#"#!/bin/sh
set -eu
[ -z "${COMRADEX_CLAUDE_ROUTINE_TOKEN-}" ] && [ -z "${CCR_FORCE_BUNDLE-}" ] || exit 2
[ "$CLAUDE_CODE_DISABLE_FEATURE_FLAGS" = 1 ] && [ "$DISABLE_GROWTHBOOK" = 1 ] || exit 3
[ "$PWD" = "$TEST_CHECKOUT" ] || exit 4
if [ "$1" = --help ]; then echo "$TEST_HELP"; exit; fi
[ -t 0 ] && [ -t 1 ] && [ -t 2 ] || exit 5
[ -z "${ANTHROPIC_API_KEY-}" ] || exit 6
[ "$#" = 3 ] && [ "$1" = --setting-sources ] && [ "$2" = user ] || exit 7
printf '%s' "$3" > ../args
echo launch >> ../calls
case "${TEST_CASE-ok}" in
    trust) echo 'Do you trust the files in this folder?'; if read -r ans; then echo answered > ../answered; fi; exit 7 ;;
    login) echo 'Please sign in to continue'; exit 7 ;;
    wrong) echo 'Created cloud session: redacted'; echo 'View: https://example.org/code/session_created'; exit ;;
    partial) echo 'Created cloud session: incomplete'; exit ;;
esac
printf '\033[32mCreated cloud session: Do you trust the files in this folder?\033[0m\r\n'
printf 'View: https://claude.ai/code/session_cre'
sleep 0.04
printf 'ated?from=cli\r\n'
# The caller must release the launcher after the receipt, without typing.
if read -r ans; then echo answered > ../answered; fi
"#,
    );
    fs::write(
        root.join("config.toml"),
        format!("cwd = {root:?}\nclaude_cli = {:?}\n", root.join("claude")),
    )
    .unwrap();
    dir
}

fn start(root: &Path, changes: &[(&str, &str)]) -> Output {
    let repo = root.join("repo");
    let mut child = Command::new(env!("CARGO_BIN_EXE_comradex"))
        .current_dir(root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_ALLOW_PROTOCOL", "ssh")
        .env_remove("GIT_SSH_COMMAND")
        .env("GIT_SSH_VARIANT", "ssh")
        .env("GIT_SSH", root.join("local-ssh"))
        .env("TEST_ORIGIN", &repo)
        .env("TEST_CHECKOUT", repo.canonicalize().unwrap())
        .env("ANTHROPIC_API_KEY", "unused")
        .env("TEST_HELP", "  --cloud [description|session_id|url]")
        .env("COMRADEX_CLAUDE_ROUTINE_TOKEN", "unused")
        .env("CCR_FORCE_BUNDLE", "1")
        .env("COMRADEX_CLOUD_HISTORY", root.join("config.toml"))
        .envs(changes.iter().copied())
        .args(["cloud", "start", "claude", "--repo"])
        .arg(repo)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"--literal\nsecond line")
        .unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn cloud_claude_uses_a_private_launch_terminal_and_returns_the_remote_id() {
    let dir = fixture();
    let root = dir.path();
    let result = start(root, &[]);
    assert!(result.status.success(), "{result:?}");
    let receipt: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(receipt["sessionId"], "session_created");
    assert_eq!(receipt["url"], "https://claude.ai/code/session_created");
    assert_eq!(receipt["branch"], "feature/cloud");
    assert_eq!(receipt["status"], "started");
    assert!(receipt["environment"].is_null());
    assert_eq!(
        fs::read_to_string(root.join("args")).unwrap(),
        "--cloud=--literal\nsecond line"
    );
    assert!(!root.join("answered").exists());
    assert_eq!(fs::read_to_string(root.join("calls")).unwrap(), "launch\n");
}

#[test]
fn cloud_claude_never_answers_prompts_or_retries_missing_receipts() {
    let dir = fixture();
    let root = dir.path();
    for case in ["trust", "login", "wrong", "partial"] {
        let result = start(root, &[("TEST_CASE", case)]);
        assert!(!result.status.success());
        let err = String::from_utf8_lossy(&result.stderr);
        assert_eq!(
            err.contains("Submission unconfirmed"),
            matches!(case, "wrong" | "partial"),
            "{case}: {err}"
        );
        if case == "trust" {
            assert!(err.contains("trust decision"), "{err}");
        }
        if case == "login" {
            assert!(err.contains("Sign in to Claude Code"), "{err}");
        }
        assert!(!err.contains("redacted"));
        assert!(result.stdout.is_empty());
    }
    assert!(!root.join("answered").exists());
    assert_eq!(
        fs::read_to_string(root.join("calls"))
            .unwrap()
            .lines()
            .count(),
        4
    );
}

#[test]
fn cloud_claude_has_no_pool_selector() {
    let dir = fixture();
    let root = dir.path();
    let invalid = Command::new(env!("CARGO_BIN_EXE_comradex"))
        .args([
            "cloud",
            "start",
            "claude",
            "--environment",
            "ccpool_test",
            "--repo",
        ])
        .arg(root.join("repo"))
        .env("COMRADEX_CLOUD_HISTORY", root.join("config.toml"))
        .output()
        .unwrap();
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("unexpected argument"));
    assert!(!root.join("calls").exists());
}

#[test]
fn rejects_old_claude_dirty_checkout_detached_head_and_unpushed_branch_without_submission() {
    let dir = fixture();
    let root = dir.path();
    let repo = root.join("repo");
    assert!(
        !start(root, &[("TEST_HELP", "unsupported")])
            .status
            .success()
    );
    let upstream = root.join("upstream");
    fs::create_dir(&upstream).unwrap();
    git(&upstream, &["init", "-b", "feature/cloud"]);
    git(&upstream, &["commit", "--allow-empty", "-m", "different"]);
    assert!(
        !start(root, &[("TEST_ORIGIN", upstream.to_str().unwrap())])
            .status
            .success()
    );
    git(&repo, &["checkout", "--detach"]);
    assert!(!start(root, &[]).status.success());
    git(&repo, &["checkout", "feature/cloud"]);
    fs::write(repo.join("unsaved"), "untracked").unwrap();
    assert!(!start(root, &[]).status.success());
    assert!(!root.join("calls").exists());
}

fn read_response(
    id: u32,
    session: &str,
    summary: &str,
    shown: usize,
    cursor: Option<&str>,
) -> serde_json::Value {
    use serde_json::json;
    let header = json!({"session_id":session,"events_shown":shown,"events_fetched":shown+1,"next_cursor":cursor});
    let response = json!({"status":200,"json":header.to_string(),"summary":summary});
    json!({"jsonrpc":"2.0","id":id,"result":{"content":[{"type":"text","text":response.to_string()}]}})
}

fn mcp_read(root: &Path, responses: &[serde_json::Value]) -> Output {
    mcp_with_terminal(root, responses, "")
}

fn mcp_with_terminal(root: &Path, responses: &[serde_json::Value], terminal: &str) -> Output {
    let mut server = String::from(
        r#"#!/bin/sh
set -eu
[ "$*" = "--setting-sources user mcp serve" ]
[ ! -t 0 ] && [ ! -t 1 ]
[ -z "${ANTHROPIC_API_KEY-}${COMRADEX_CLAUDE_ROUTINE_TOKEN-}" ]
read -r init
case "$init" in *'"method":"initialize"'*) ;; *) exit 2 ;; esac
echo '{"jsonrpc":"2.0","id":1,"result":{"capabilities":{"tools":{}}}}'
read -r ready
case "$ready" in *'"method":"notifications/initialized"'*) ;; *) exit 3 ;; esac
echo '{"jsonrpc":"2.0","method":"notifications/tools/list_changed"}'
"#,
    );
    server.insert_str(server.find("[ \"$*\"").unwrap(), terminal);
    for response in responses {
        server.push_str(&format!(
            "read -r call\nprintf '%s\\n' \"$call\" >> mcp-calls\nprintf '%s\\n' '{response}'\n"
        ));
    }
    script(&root.join("claude"), &server);
    Command::new(env!("CARGO_BIN_EXE_comradex"))
        .current_dir(root)
        .env("COMRADEX_CLOUD_HISTORY", root.join("config.toml"))
        .env("CLAUDE_CONFIG_DIR", root.join("profile"))
        .env("ANTHROPIC_API_KEY", "unused")
        .env("COMRADEX_CLAUDE_ROUTINE_TOKEN", "unused")
        .args(["cloud", "read", "claude", "session_created"])
        .output()
        .unwrap()
}

#[test]
fn cloud_claude_default_reader_tracks_launch_and_reads_paginated_history() {
    use serde_json::{Value, json};
    let dir = fixture();
    let root = dir.path();
    let started = start(root, &[]);
    assert!(started.status.success(), "{started:?}");
    let receipt: Value = serde_json::from_slice(&started.stdout).unwrap();
    let list = Command::new(env!("CARGO_BIN_EXE_comradex"))
        .env("COMRADEX_CLOUD_HISTORY", root.join("config.toml"))
        .args(["cloud", "list", "claude"])
        .output()
        .unwrap();
    assert!(list.status.success(), "{list:?}");
    let data: Value = serde_json::from_slice(&list.stdout).unwrap();
    assert_eq!(
        data["data"][0]["desktopThreadId"],
        receipt["desktopThreadId"]
    );
    let latest = "[2026-12-26T21:45:47Z] user: second\n[2026-12-26T21:45:48Z] result: error_during_execution is_error=true turns=1 duration=1s — Failed";
    let first = "(log advisory)\n[2026-12-26T21:45:37Z] user: first\nmore\n[2026-12-26T21:45:37.217169Z] env[info]: Starting\n[2026-12-26T21:45:42Z] assistant: READY\nline two\n[2026-12-26T21:45:43Z] result: success is_error=false turns=1 duration=3s — READY";
    let result = mcp_read(
        root,
        &[
            read_response(2, "session_created", latest, 2, Some("opaque+cursor=")),
            read_response(3, "session_created", first, 4, None),
        ],
    );
    assert!(result.status.success(), "{result:?}");
    let data: Value = serde_json::from_slice(&result.stdout).unwrap();
    let turns = data["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0]["status"], "completed");
    assert_eq!(turns[0]["items"].as_array().unwrap().len(), 2);
    assert_eq!(turns[0]["items"][0]["content"][0]["text"], "first\nmore");
    assert_eq!(turns[0]["items"][1]["text"], "READY\nline two");
    assert_eq!(turns[1]["status"], "failed");
    assert_eq!(turns[1]["error"]["message"], "Failed");
    let calls: Vec<Value> = fs::read_to_string(root.join("mcp-calls"))
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["method"], "tools/call");
    assert_eq!(
        calls[0]["params"],
        json!({"name":"RemoteTrigger","arguments":{"action":"get_run_log","session_id":"session_created"}})
    );
    assert_eq!(calls[1]["params"]["arguments"]["cursor"], "opaque+cursor=");
}

#[test]
fn cloud_claude_default_reader_rejects_wrong_session_or_incomplete_pages() {
    let dir = fixture();
    let root = dir.path();
    let entry = "[2026-12-26T21:45:37Z] user: private";
    for pages in [
        vec![read_response(2, "session_elsewhere", entry, 1, None)],
        vec![read_response(2, "session_created", entry, 2, None)],
        vec![
            read_response(2, "session_created", entry, 1, Some("loop")),
            read_response(3, "session_created", entry, 1, Some("loop")),
        ],
        vec![read_response(99, "session_created", entry, 1, None)],
        vec![
            serde_json::json!({"jsonrpc":"2.0","id":2,"result":{"isError":true,"content":[{"type":"text","text":"private"}]}}),
        ],
    ] {
        let out = mcp_read(root, &pages);
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&out.stderr).contains("private"));
    }
}

#[test]
fn cloud_claude_auto_import_defaults_to_no_checkout_and_reuses_the_transcript() {
    use serde_json::{Value, json};
    let dir = fixture();
    let root = dir.path();
    let repo = root.join("repo");
    fs::write(repo.join("tracked.txt"), "must remain in the parent").unwrap();
    git(&repo, &["add", "tracked.txt"]);
    git(&repo, &["commit", "-m", "tracked file"]);
    let config = root.join("config.toml");
    let settings = format!(
        "cwd={root:?}\nclaude_cli={:?}\nclaude_repo={repo:?}\n",
        root.join("claude")
    );
    fs::write(&config, format!("{settings}claude_auto_import=false\n")).unwrap();
    let full = "a".repeat(2000) + "\ncomplete";
    let short = "a".repeat(2000) + "… [+9 chars]";
    let base =
        format!("[2026-12-26T21:45:37Z] user: review\n[2026-12-26T21:45:38Z] assistant: {short}");
    let local = "22222222-2222-4222-8222-222222222222";
    let records = [
        json!({"sessionId":local,"type":"derived-from","sessions":[{"type":"claude_code_session","via":"teleport"}]}),
        json!({"sessionId":local,"type":"attachment","remoteSourced":true,"attachment":{"type":"remote_session_change","url":"https://claude.ai/code/session_created"}}),
        json!({"sessionId":local,"type":"assistant","remoteSourced":true,"message":{"role":"assistant","content":[{"type":"text","text":full}]}}),
    ];
    let script = format!(
        r#"if [ "$1" = --safe-mode ]; then
    [ "$*" = "--safe-mode --teleport session_created" ]
    [ -t 0 ] && [ -t 1 ]
    [ -z "${{ANTHROPIC_API_KEY-}}${{COMRADEX_CLAUDE_ROUTINE_TOKEN-}}" ]
    [ -z "$(ls -A)" ]
    [ "$(git remote get-url origin)" = git@github.com:org/repo.git ]
    [ "$(git rev-parse --show-toplevel)" = "$(pwd -P)" ]
    [ "$(git rev-parse --absolute-git-dir)" = "$(cd ../metadata && pwd -P)" ]
    [ -z "$(git status --porcelain)" ]
    [ -z "$(git for-each-ref)" ]
    [ ! -e "$GIT_DIR/objects/info/alternates" ]
    if git rev-parse --verify HEAD 2>/dev/null; then exit 11; fi
    if git fetch '{root}/repo' HEAD 2>/dev/null; then exit 12; fi
    [ ! -e "$GIT_DIR/index" ]
    pwd -P >> '{root}/imports'
    printf '❯ Yes, that was a prior message\r\n'
    sleep 0.4
    printf 'Teleporting session_created\r\n────────\r\033[1B❯ \r\033[1B────────\033[?25h'
    IFS= read -r input
    [ "$input" = "/export ../reply.txt" ]
    project=$(pwd -P | LC_ALL=C sed 's/[^a-zA-Z0-9]/-/g')
    mkdir -p "$CLAUDE_CONFIG_DIR/projects/$project"
    history="$CLAUDE_CONFIG_DIR/projects/$project/{local}.jsonl"
    printf '%s\n' '{header}' '{attachment}' > "$history"
    echo wrapped > ../reply.txt
    # A nonempty export does not guarantee a flushed native history.
    sleep 1
    printf '%s\n' '{assistant}' >> "$history"
    # The CLI can keep repainting its footer after writing the export.
    # A reader waiting for a quiet terminal here misses the file.
    for tick in 1 2 3 4 5 6 7 8 9 10 11 12; do
        printf .
        sleep 0.1
    done
    exit
fi
"#,
        root = root.display(),
        header = records[0],
        attachment = records[1],
        assistant = records[2]
    );
    let read = |summary: &str, count| {
        let out = mcp_with_terminal(
            root,
            &[read_response(2, "session_created", summary, count, None)],
            &script,
        );
        assert!(out.status.success(), "{out:?}");
        let history = serde_json::from_slice::<Value>(&out.stdout).unwrap();
        let turn = history["turns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|turn| turn["items"][0]["content"][0]["text"] == "review")
            .unwrap();
        turn["items"][1].clone()
    };
    assert_eq!(read(&base, 2)["truncated"], true);
    assert!(!root.join("imports").exists());
    let done = base + "\n[2026-12-26T21:45:40Z] result: success is_error=false turns=1 duration=2s";
    assert_eq!(read(&done, 3)["truncated"], true);
    assert!(!root.join("imports").exists());
    fs::write(&config, settings).unwrap();
    let stale = repo.join(".git/comradex-teleport-74583a4cf273c11bd859b83e");
    fs::create_dir(&stale).unwrap();
    fs::write(stale.join("unexpected"), "untouched").unwrap();
    let queued = format!(
        "[2026-12-26T21:45:30Z] user: first\n[2026-12-26T21:45:31Z] result: error_during_execution is_error=true — Failed\n{done}\n[2026-12-26T21:45:41Z] user: more"
    );
    let failed = format!(
        "{queued}\n[2026-12-26T21:45:42Z] result: error_during_execution is_error=true — Failed"
    );
    for (log, count) in [(&queued, 6), (&failed, 7), (&done, 3)] {
        let item = read(log, count);
        assert_eq!(item["source"], "claudeImport");
        assert!(item.get("formatting").is_none());
        assert_eq!(item["text"], full);
    }
    assert_eq!(
        fs::read_to_string(stale.join("unexpected")).unwrap(),
        "untouched"
    );
    let calls = fs::read_to_string(root.join("imports")).unwrap();
    assert_eq!(calls.lines().count(), 1);
    assert!(!Path::new(calls.trim()).parent().unwrap().exists());
    git(&repo, &["symbolic-ref", "HEAD"]);
}

#[test]
fn cloud_claude_auto_import_backs_off_across_readers_until_another_shortened_reply() {
    let dir = fixture();
    let root = dir.path();
    let settings = format!(
        "cwd={root:?}\nclaude_cli={:?}\nclaude_repo={:?}\n",
        root.join("claude"),
        root.join("repo")
    );
    fs::write(root.join("config.toml"), settings).unwrap();
    let terminal = format!(
        r#"if [ "$1" = --safe-mode ]; then
    echo attempt >> '{}/imports'
    exit 1
fi
"#,
        root.display()
    );
    let short = "a".repeat(2000) + "… [+9 chars]";
    let first = format!(
        "[2026-12-26T21:45:37Z] user: review\n[2026-12-26T21:45:38Z] assistant: {short}\n[2026-12-26T21:45:40Z] result: success is_error=false turns=1"
    );
    let later = format!(
        "{first}\n[2026-12-26T21:45:41Z] user: more\n[2026-12-26T21:45:42Z] assistant: ok\n[2026-12-26T21:45:43Z] result: success is_error=false turns=1"
    );
    let another = format!(
        "{later}\n[2026-12-26T21:45:44Z] user: more\n[2026-12-26T21:45:45Z] assistant: {short}\n[2026-12-26T21:45:46Z] result: success is_error=false turns=1"
    );
    for (log, count, expected) in [
        (&first, 3, 1),
        (&first, 3, 1),
        (&later, 6, 1),
        (&another, 9, 2),
    ] {
        let output = mcp_with_terminal(
            root,
            &[read_response(2, "session_created", log, count, None)],
            &terminal,
        );
        assert!(output.status.success(), "{output:?}");
        let history: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(history["turns"][0]["items"][1]["truncated"], true);
        assert_eq!(
            fs::read_to_string(root.join("imports"))
                .unwrap()
                .lines()
                .count(),
            expected
        );
    }
}
