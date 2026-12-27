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
echo "$*" >> "${0%/*}/calls"
case "$*" in
  'list --json') echo '{"ok":true,"sessions":[],"routines":[{"runs":[{"id":"session_A","title":"New run"},{"id":"session_A"},{"id":"bad"}]}]}' ;;
  'events session_A --raw') echo '{"ok":true,"session_id":"session_A","raw":{"data":[]}}' ;;
  '--setting-sources user -p --cloud session_'?' --output-format json')
    [ "$PWD" = / ] && [ -z "${ANTHROPIC_API_KEY-}" ] || exit 8
    cat > "${0%/*}/input"
    echo '{"ok":true,"session_id":"session_A"}' ;;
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
        .env("ANTHROPIC_API_KEY", "not-used")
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

#[test]
fn control_and_watch_only_the_requested_turn() {
    let tmp = fixture();
    let d = tmp.path();
    fs::write(d.join("fixture"),r#"#!/bin/sh
set -eu
case "$1" in
    steer) test "$COMRADEX_CLOUD_EXPECTED_TURN" = t; cat > input; printf '{"sessionId":"%s","messageId":"%s","turnId":"t","status":"steered"}' "$2" "$3" ;;
    queue) cat > input; printf '{"sessionId":"%s","messageId":"%s","submissionId":"s","status":"queued"}' "$2" "$3" ;;
    interrupt) printf '{"sessionId":"%s","turnId":"t","status":"interrupted"}' "$2" ;;
    watch)
        printf '{"method":"cloud/attached","params":{"threadId":"%s"}}\n' "$2"
        printf '{"method":"turn/completed","params":{"threadId":"%s","turn":{"id":"t","status":"completed"}}}\n' "$2" ;;
    *) exit 4 ;;
esac"#).unwrap();
    let steer = success(cli(d, &["steer", "codex", ID, "t"], TEXT));
    assert_eq!(fs::read_to_string(d.join("input")).unwrap(), TEXT);
    assert_eq!(
        success(cli(d, &["queue", "codex", ID], "next"))["submissionId"],
        "s"
    );
    assert_eq!(
        success(cli(d, &["interrupt", "codex", ID, "t"], ""))["status"],
        "interrupted"
    );
    assert!(
        !cli(d, &["interrupt", "codex", ID, "wrong"], "")
            .status
            .success()
    );
    assert!(
        !cli(d, &["interrupt", "claude", "session_A", "t"], "")
            .status
            .success()
    );
    let watch = cli(d, &["watch", "codex", ID], "");
    assert!(!watch.status.success());
    assert!(
        String::from_utf8_lossy(&watch.stderr).contains("Cloud event stream disconnected"),
        "{watch:?}"
    );
    let events: Vec<Value> = serde_json::Deserializer::from_slice(&watch.stdout)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(events.last().unwrap()["method"], "turn/completed");
    assert_eq!(
        events.last().unwrap()["params"]["threadId"],
        steer["desktopThreadId"]
    );
}

#[test]
fn cloud_admission_distinguishes_rejection_from_uncertainty_without_leaking_output() {
    let tmp = fixture();
    let d = tmp.path();
    fs::write(d.join("fixture"), r#"#!/bin/sh
set -eu
echo "$1" >> calls
case "$(cat)" in
    login) echo '{"error":"login_required"}' >&2; exit 1 ;;
    stale) echo '{"error":"stale_turn"}' >&2; exit 1 ;;
    rejected) echo '{"error":"rejected"}' >&2; exit 1 ;;
    malformed) echo 'private malformed output' ;;
    failed) echo 'private command diagnostic' >&2; exit 1 ;;
    unknown) printf '{"status":"unknown","sessionId":"%s","messageId":"%s"}' "$2" "$3" ;;
    wrong) printf '{"status":"steered","turnId":"wrong","sessionId":"%s","messageId":"%s"}' "$2" "$3" ;;
    missing) printf '{"status":"steered","sessionId":"%s","messageId":"%s"}' "$2" "$3" ;;
    started) printf '{"status":"started","turnId":"t","sessionId":"%s","messageId":"%s"}' "$2" "$3" ;;
esac"#).unwrap();
    let cases = [
        ("login", "codex login", false),
        ("stale", "no longer active", false),
        ("rejected", "rejected", false),
        ("malformed", "Invalid cloud command output", true),
        ("failed", "Cloud command failed", true),
        ("unknown", ID, true),
        ("wrong", ID, true),
        ("missing", ID, true),
        ("started", ID, true),
    ];
    for (case, reason, uncertain) in cases {
        let output = cli(d, &["steer", "codex", ID, "t"], case);
        assert!(!output.status.success(), "{case}");
        assert!(output.stdout.is_empty());
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(err.contains(reason), "{case}: {err}");
        assert_eq!(
            err.contains("Submission unconfirmed"),
            uncertain,
            "{case}: {err}"
        );
        assert!(!err.contains("private"));
    }
    assert_eq!(
        fs::read_to_string(d.join("calls")).unwrap().lines().count(),
        cases.len()
    );
    fs::set_permissions(d.join("fixture"), fs::Permissions::from_mode(0o600)).unwrap();
    let output = cli(d, &["send", "codex", ID], TEXT);
    assert!(!output.status.success());
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(
        err.contains("Cannot start configured cloud executable"),
        "{err}"
    );
    assert!(!err.contains("Submission unconfirmed"));
}
