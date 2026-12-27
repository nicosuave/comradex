use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use std::process::Command;
use tempfile::TempDir;

const THREAD: &str = "123e4567-e89b-42d3-a456-426614174000";
const ACCOUNT: &str = "123e4567-e89b-42d3-a456-426614174001";
const USER: &str = "fixture-user";

struct Home(TempDir);

impl Home {
    fn new() -> Self {
        let home = Self(tempfile::tempdir().unwrap());
        home.config("");
        home
    }

    fn config(&self, extra: &str) {
        std::fs::write(
            self.0.path().join("config.toml"),
            format!("cli_auth_credentials_store = 'file'\n{extra}\n"),
        )
        .unwrap();
    }

    fn auth(&self, value: Value) {
        std::fs::write(self.0.path().join("auth.json"), value.to_string()).unwrap();
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_comradex-cloud-history"));
        cmd.env_clear()
            .env("HOME", self.0.path())
            .env("CODEX_HOME", self.0.path())
            .current_dir(self.0.path())
            .args(args);
        cmd
    }

    fn identity(&self) -> Command {
        self.command(&["identity"])
    }
}

fn jwt(account: &str, user: &str, expiry: i64, restricted: bool) -> String {
    let claims = json!({
        "exp": expiry,
        "https://api.openai.com/auth": {
            "chatgpt_account_id": account,
            "chatgpt_user_id": user,
            "chatgpt_account_is_fedramp": restricted
        }
    });
    format!(
        "fixture.{}.fixture",
        URL_SAFE_NO_PAD.encode(claims.to_string())
    )
}

fn record(account: &str, user: &str, access: String) -> Value {
    json!({
        "auth_mode":"chatgpt",
        "last_refresh":"2026-01-01T00:00:00Z",
        "tokens":{
            "account_id":account,
            "id_token":jwt(account,user,4102444800,false),
            "access_token":access,
            "refresh_token":"test-only-value"
        }
    })
}

fn principal(cmd: &mut Command) -> String {
    let output = cmd.output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty());
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    let tag = value["principal"].as_str().unwrap();
    assert_eq!(value, json!({"principal":tag}));
    assert_eq!(tag.len(), 64);
    assert!(
        tag.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    );
    tag.to_owned()
}

fn fails(cmd: &mut Command, code: &str) {
    let output = cmd.output().unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let error: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(error, json!({"error":code}));
}

#[test]
fn invalid_commands_and_prompts_fail_before_login() {
    let home = Home::new();
    for args in [
        &["not-a-command"][..],
        &["list", "extra"],
        &["watch", "not-a-uuid"],
        &["read"],
        &["start-repo", "message", "file://local"],
        &["interrupt", THREAD, "bad turn"],
        &["send", THREAD, ""],
        &["start", "message"], // closed stdin
    ] {
        fails(&mut home.command(args), "invalid_request");
    }
    fails(&mut home.identity(), "login_required");
}

#[test]
fn overrides_are_all_or_nothing_and_account_scoped() {
    let home = Home::new();
    home.auth(record(ACCOUNT, USER, jwt(ACCOUNT, USER, 4102444800, false)));
    let stored = principal(&mut home.identity());
    for key in ["CODEX_CLOUD_ACCESS_TOKEN", "CODEX_CLOUD_ACCOUNT_ID"] {
        fails(
            home.identity().env(key, "test-only-value"),
            "login_required",
        );
    }
    let explicit = |account: &str, token: &str| {
        let mut cmd = home.identity();
        cmd.env("CODEX_CLOUD_ACCESS_TOKEN", token)
            .env("CODEX_CLOUD_ACCOUNT_ID", account);
        cmd
    };
    for (account, token) in [
        ("", "token"),
        (ACCOUNT, ""),
        (ACCOUNT, "  "),
        (" spaced", "token"),
    ] {
        fails(&mut explicit(account, token), "login_required");
    }
    let tag = principal(&mut explicit(ACCOUNT, "one"));
    assert_ne!(tag, stored);
    assert_eq!(tag, principal(&mut explicit(ACCOUNT, "rotated")));
    assert_ne!(tag, principal(&mut explicit(THREAD, "one")));
    fails(
        explicit(THREAD, "one").env("COMRADEX_CLOUD_PRINCIPAL", tag),
        "login_required",
    );
}

#[test]
fn identity_tracks_selected_workspace_and_user_through_refresh() {
    let home = Home::new();
    home.auth(record(ACCOUNT, USER, jwt(ACCOUNT, USER, 4102444800, false)));
    let tag = principal(&mut home.identity());
    home.auth(record(ACCOUNT, USER, jwt(ACCOUNT, USER, 4102444801, false)));
    assert_eq!(
        tag,
        principal(home.identity().env("COMRADEX_CLOUD_PRINCIPAL", &tag))
    );
    home.auth(record(
        ACCOUNT,
        "another",
        jwt(ACCOUNT, "another", 4102444800, false),
    ));
    assert_ne!(tag, principal(&mut home.identity()));
    fails(
        home.identity().env("COMRADEX_CLOUD_PRINCIPAL", &tag),
        "login_required",
    );

    // On workspace switch the pinned library updates selection using the
    // access token, even if the original ID token still names the old one.
    let mut switched = record(ACCOUNT, USER, jwt(THREAD, USER, 4102444800, false));
    switched["tokens"]["account_id"] = json!(THREAD);
    home.auth(switched);
    let new_tag = principal(&mut home.identity());
    assert_ne!(tag, new_tag);
    home.auth(record(THREAD, USER, jwt(THREAD, USER, 4102444800, false)));
    assert_eq!(new_tag, principal(&mut home.identity()));
}

#[test]
fn invalid_or_unsupported_logins_never_select_a_fallback() {
    let home = Home::new();
    for token in [
        jwt(ACCOUNT, USER, 1, false),
        jwt(ACCOUNT, USER, 4102444800, true),
        jwt(THREAD, USER, 4102444800, false),
        jwt(ACCOUNT, "another", 4102444800, false),
        "malformed".to_owned(),
    ] {
        home.auth(record(ACCOUNT, USER, token));
        fails(&mut home.identity(), "login_required");
    }
    home.auth(json!({"OPENAI_API_KEY":"test-only-value"}));
    fails(&mut home.identity(), "login_required");
    home.auth(record(ACCOUNT, USER, jwt(ACCOUNT, USER, 4102444800, false)));
    for key in ["CODEX_ACCESS_TOKEN", "OPENAI_FEDERATION_RULE_ID"] {
        fails(
            home.identity().env(key, "test-only-value"),
            "login_required",
        );
    }
    for config in [
        "forced_login_method = 'api'",
        "forced_chatgpt_workspace_id = '123e4567-e89b-42d3-a456-426614174000'",
        "chatgpt_base_url = 'https://example.invalid/backend-api'",
        "profile = 'legacy'\n[profiles.legacy]\nchatgpt_base_url = 'https://example.invalid'",
    ] {
        home.config(config);
        fails(&mut home.identity(), "login_required");
    }
}
