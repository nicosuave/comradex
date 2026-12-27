#![cfg(unix)]

use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Child, Command, Stdio},
};

const ID: &str = "a7f94e11-0c42-4aa5-9b11-58c50a2904ad";
const INPUT: &str = "--literal $(echo x)\nsecond line";

fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("codex");
    fs::write(
        &bin,
        r#"#!/bin/sh
set -eu
[ ! -t 0 ] && [ ! -t 1 ] || exit 2
[ -z "${COMRADEX_CLAUDE_ROUTINE_TOKEN-}" ] || exit 3
[ -z "${OPENAI_API_KEY-}${CODEX_API_KEY-}${CODEX_ACCESS_TOKEN-}${CODEX_CLOUD_ACCESS_TOKEN-}${CODEX_CLOUD_ACCOUNT_ID-}" ] || exit 8
echo "$*" >> calls
cat > input
echo '{"type":"thread.started","thread_id":"a7f94e11-0c42-4aa5-9b11-58c50a2904ad"}'
case "$*" in
  *'--model handshake '*)
    # Refuse to finish until the consumer has received the first event.
    n=0
    while [ ! -e received ]; do
      n=$((n+1))
      [ "$n" -lt 100 ] || exit 4
      sleep 0.05
    done ;;
  *'--model malformed '*) echo 'not JSON'; exit 0 ;;
  *'--model early '*) echo '{"type":"turn.completed","usage":{}}'; exit 0 ;;
  *'--model truncated '*) exit 0 ;;
esac
echo '{"type":"turn.started"}'
case "$*" in
  *'--model failed '*) echo '{"type":"turn.failed","error":{"message":"failed"}}'; exit 0 ;;
  *'--model repeat '*) echo '{"type":"turn.started"}' ;;
  *'--model mixed '*) echo '{"type":"item.started","thread_id":"e5300960-73d5-4764-b31c-fecce4153552"}' ;;
  *'--model turns '*) echo '{"type":"item.started","turn_id":"t1"}'; echo '{"type":"item.completed","turn_id":"t2"}' ;;
  *'--model incomplete '*) exit 0 ;;
  *'--model error '*) echo '{"type":"error","message":"private failure"}' ;;
esac
echo '{"type":"turn.completed","usage":{}}'
case "$*" in
  *'--model extra '*) echo '{"type":"turn.completed","usage":{}}' ;;
  *'--model nonzero '*) exit 5 ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        dir.path().join("config.toml"),
        format!("cwd = {:?}\ncodex_cli = {bin:?}\n", dir.path()),
    )
    .unwrap();
    dir
}

fn execute(dir: &Path, args: &[&str]) -> Child {
    let mut child = Command::new(env!("CARGO_BIN_EXE_comradex"))
        .args(["cloud", "exec"])
        .env("OPENAI_API_KEY", "not-used")
        .env("CODEX_API_KEY", "not-used")
        .env("CODEX_ACCESS_TOKEN", "not-used")
        .env("CODEX_CLOUD_ACCESS_TOKEN", "not-used")
        .env("CODEX_CLOUD_ACCOUNT_ID", "not-used")
        .args(args)
        .current_dir(dir)
        .env("COMRADEX_CLOUD_HISTORY", dir.join("config.toml"))
        .env("COMRADEX_CLAUDE_ROUTINE_TOKEN", "test-only")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(INPUT.as_bytes())
        .unwrap();
    child
}

#[test]
fn cloud_exec_streams_before_exit_and_resumes_by_native_id() {
    let dir = fixture();
    let d = dir.path();
    let mut child = execute(
        d,
        &[
            "codex",
            "--environment",
            "asenvcfg_A",
            "--model",
            "handshake",
        ],
    );
    let mut events = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    events.read_line(&mut line).unwrap();
    fs::write(d.join("received"), b"").unwrap();
    let mut rest = String::new();
    events.read_to_string(&mut rest).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        line,
        format!("{{\"type\":\"thread.started\",\"thread_id\":\"{ID}\"}}\n")
    );
    assert_eq!(
        rest,
        "{\"type\":\"turn.started\"}\n{\"type\":\"turn.completed\",\"usage\":{}}\n"
    );
    assert_eq!(fs::read_to_string(d.join("input")).unwrap(), INPUT);
    let resumed = execute(d, &["codex", "--resume", ID])
        .wait_with_output()
        .unwrap();
    assert!(
        resumed.status.success(),
        "{}",
        String::from_utf8_lossy(&resumed.stderr)
    );
    assert_eq!(
        fs::read_to_string(d.join("calls")).unwrap(),
        format!(
            "exec --cloud --json --env asenvcfg_A --model handshake -\nexec --cloud --json resume {ID} -\n"
        )
    );
}

#[test]
fn cloud_exec_never_retries_failed_incomplete_or_wrong_thread_output() {
    let dir = fixture();
    let d = dir.path();
    let cases = [
        "malformed",
        "failed",
        "truncated",
        "nonzero",
        "early",
        "repeat",
        "mixed",
        "turns",
        "incomplete",
        "error",
        "extra",
    ];
    for model in cases {
        let output = execute(d, &["codex", "--model", model])
            .wait_with_output()
            .unwrap();
        assert!(!output.status.success(), "{model}");
        assert!(!String::from_utf8_lossy(&output.stdout).contains("not JSON"));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("private"));
    }
    let mismatch = execute(
        d,
        &["codex", "--resume", "e5300960-73d5-4764-b31c-fecce4153552"],
    )
    .wait_with_output()
    .unwrap();
    assert!(!mismatch.status.success());
    assert!(mismatch.stdout.is_empty());
    assert_eq!(
        fs::read_to_string(d.join("calls")).unwrap().lines().count(),
        cases.len() + 1
    );
}

#[test]
fn cloud_exec_rejects_unsupported_options_before_launch() {
    let dir = fixture();
    for args in [
        &["claude"][..],
        &["codex", "--resume", "not-a-uuid"],
        &["codex", "--resume", ID, "--environment", "asenvcfg_A"],
        &["codex", "--resume", ID, "--model", "model"],
        &["codex", "--environment", "not/an/id"],
        &["codex", "--model=--local-provider"],
    ] {
        let output = execute(dir.path(), args).wait_with_output().unwrap();
        assert!(!output.status.success(), "{args:?}");
    }
    assert!(!dir.path().join("calls").exists());
}
