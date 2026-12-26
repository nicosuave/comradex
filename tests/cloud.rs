#![cfg(unix)]

use serde_json::Value;
use std::{
    fs,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Output, Stdio},
};

const ID: &str = "a7f94e11-0c42-4aa5-9b11-58c50a2904ad";
const TEXT: &str = "--literal $(echo x)\nsecond line";

fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("fixture");
    fs::write(&bin, r#"#!/bin/sh
set -eu
[ ! -t 0 ] && [ ! -t 1 ] || exit 5
[ -z "${COMRADEX_CLAUDE_ROUTINE_TOKEN-}" ] || exit 6
echo "$*" >> calls
case "$*" in
  'list --json') echo '{"ok":true,"sessions":[],"routines":[{"runs":[{"id":"session_A","title":"New run"},{"id":"session_A"},{"id":"bad"}]}]}' ;;
  'events session_A --raw') echo '{"ok":true,"session_id":"session_A","raw":{"data":[]}}' ;;
  '-p --cloud session_A --output-format json') cat > input; echo '{"ok":true,"session_id":"session_A"}' ;;
  '-p --cloud session_B --output-format json') cat > input; echo '{"ok":true,"session_id":"session_A"}' ;;
  environments) echo '{"data":[{"id":"asenvcfg_A","name":"Production"}]}' ;;
  start\ *|start-repo\ *|send\ *)
    cat > input
    if [ "$1" = send ]; then mid="$3"; else mid="$2"; fi
    printf '{"status":"started","sessionId":"a7f94e11-0c42-4aa5-9b11-58c50a2904ad","messageId":"%s","turnId":"t"}' "$mid" ;;
  *) exit 7 ;;
esac
"#).unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        dir.path().join("config.toml"),
        format!(
            "cwd = {:?}\ncodex = {bin:?}\nclaude = {bin:?}\nclaude_cli = {bin:?}\n",
            dir.path()
        ),
    )
    .unwrap();
    dir
}

fn cli(dir: &Path, args: &[&str], input: &str) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_comradex"));
    cmd.arg("cloud")
        .args(args)
        .current_dir(dir)
        .env("COMRADEX_CLOUD_HISTORY", dir.join("config.toml"))
        .env("COMRADEX_CLAUDE_ROUTINE_TOKEN", "test-only")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

fn success(out: Output) -> Value {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

#[test]
fn start_codex_then_send_with_distinct_message_ids_and_no_prompt_in_argv() {
    let tmp = fixture();
    let d = tmp.path();
    assert_eq!(
        success(cli(d, &["environments"], ""))["data"][0]["id"],
        "asenvcfg_A"
    );
    let first = success(cli(d, &["start", "codex", "--repo", "org/repo"], TEXT));
    assert_eq!(first["sessionId"], ID);
    assert_eq!(fs::read_to_string(d.join("input")).unwrap(), TEXT);
    let second = success(cli(d, &["send", "codex", ID], "next"));
    assert_ne!(first["messageId"], second["messageId"]);
    assert_eq!(first["desktopThreadId"], second["desktopThreadId"]);
    let saved = success(cli(
        d,
        &["start", "codex", "--environment", "asenvcfg_A"],
        "next",
    ));
    let calls = fs::read_to_string(d.join("calls")).unwrap();
    assert_eq!(
        calls,
        format!(
            "environments\nstart-repo {} org/repo\nsend {ID} {}\nstart {} asenvcfg_A\n",
            first["messageId"].as_str().unwrap(),
            second["messageId"].as_str().unwrap(),
            saved["messageId"].as_str().unwrap()
        )
    );
}

#[test]
fn claude_runs_are_discoverable_and_mismatched_sends_fail_once() {
    let tmp = fixture();
    let d = tmp.path();
    let rows = success(cli(d, &["list", "claude"], ""));
    assert_eq!(rows["data"].as_array().unwrap().len(), 1);
    let read = success(cli(d, &["read", "claude", "session_A"], ""));
    assert_eq!(read["desktopThreadId"], rows["data"][0]["desktopThreadId"]);
    assert_eq!(
        success(cli(d, &["send", "claude", "session_A"], TEXT))["status"],
        "queued"
    );
    assert_eq!(fs::read_to_string(d.join("input")).unwrap(), TEXT);
    assert!(
        !cli(d, &["send", "claude", "session_B"], TEXT)
            .status
            .success()
    );
    assert_eq!(
        fs::read_to_string(d.join("calls"))
            .unwrap()
            .matches("session_B")
            .count(),
        1
    );
}

#[test]
fn invalid_targets_and_empty_prompts_never_launch_a_process() {
    let tmp = fixture();
    let d = tmp.path();
    for args in [
        &["start", "codex", "--repo", "../bad"][..],
        &["send", "claude", "invalid"],
        &["start", "agy"],
        &["start", "codex", "--repo", "o/r", "--environment", "a"],
    ] {
        assert!(!cli(d, args, TEXT).status.success());
    }
    assert!(!cli(d, &["start", "codex"], "  ").status.success());
    assert!(!d.join("calls").exists());
}
