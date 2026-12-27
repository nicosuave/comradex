//! Use the selected Codex login. The helper borrows credentials for a single
//! invocation and never refreshes, persists or forwards them to the router.
use super::Credentials;
use anyhow::{Context, Result, bail, ensure};
use codex_config::{ConfigLoadOptions, NoopThreadConfigLoader, config_toml::ConfigToml};
use codex_http_client::HttpClientFactory;
use codex_login::{
    AuthConfig, AuthKeyringBackendKind, AuthRouteConfig,
    token_data::{parse_chatgpt_jwt_claims, parse_jwt_expiration},
};
use codex_protocol::auth::AuthMode;
use sha2::{Digest, Sha256};
use std::time::SystemTime;

pub(super) struct Login {
    pub credentials: Credentials,
    pub principal: String,
}

impl Login {
    fn new(token: &str, account: &str, user: Option<&str>) -> Result<Self> {
        for value in [Some(token), Some(account), user].into_iter().flatten() {
            ensure!(
                !value.is_empty() && !value.chars().any(|c| c.is_control() || c.is_whitespace()),
                "Invalid Cloud login"
            );
        }
        // Domain-separate explicit account overrides from signed-in users.
        // Credential rotation must not invalidate a user's session bindings.
        let mut hash = Sha256::new();
        hash.update(b"comradex:codex-cloud\0");
        hash.update(account.as_bytes());
        if let Some(user) = user {
            hash.update([0]);
            hash.update(user.as_bytes());
        }
        let principal = format!("{:x}", hash.finalize());
        if let Some(expected) = std::env::var_os("COMRADEX_CLOUD_PRINCIPAL") {
            ensure!(expected.to_str() == Some(&principal), "Cloud login changed");
        }
        Ok(Self {
            credentials: Credentials::new(token, account)?,
            principal,
        })
    }
}

pub(super) async fn credentials(factory: &HttpClientFactory) -> Result<Login> {
    match (
        std::env::var_os("CODEX_CLOUD_ACCESS_TOKEN"),
        std::env::var_os("CODEX_CLOUD_ACCOUNT_ID"),
    ) {
        (None, None) => (),
        (Some(token), Some(account)) => {
            let token = token.to_str().context("Invalid Codex Cloud override")?;
            let account = account.to_str().context("Invalid Codex Cloud override")?;
            return Login::new(token, account, None);
        }
        _ => bail!("Set both Codex Cloud override variables or neither"),
    }
    ensure!(
        !codex_login::is_workload_identity_selected(),
        "Codex Cloud requires a ChatGPT login"
    );
    let home = codex_utils_home_dir::find_codex_home()?;
    // No cwd, project settings, or command-specific --profile. Pinned Codex
    // also rejects the obsolete profile selector in the base configuration.
    let mut options = ConfigLoadOptions::default();
    options.loader_overrides.ignore_project_config = true;
    let layers = codex_config::loader::load_config_layers_state(
        codex_exec_server::LOCAL_FS.as_ref(),
        home.as_path(),
        None,
        &[],
        options,
        &NoopThreadConfigLoader,
    )
    .await?;
    layers.ensure_config_server_applied()?;
    let effective = layers.effective_config();
    let requirements = layers.requirements();
    let backend = match requirements
        .feature_requirements
        .as_ref()
        .and_then(|features| features.value.entries.get("secret_auth_storage").copied())
        .or_else(|| {
            effective
                .get("features")?
                .get("secret_auth_storage")?
                .as_bool()
        }) {
        Some(true) => AuthKeyringBackendKind::Secrets,
        Some(false) => AuthKeyringBackendKind::Direct,
        None => AuthKeyringBackendKind::default(),
    };
    let config: ConfigToml = effective.try_into()?;
    ensure!(config.profile.is_none(), "Unsupported legacy Codex profile");
    ensure!(
        requirements
            .chatgpt_base_url
            .as_ref()
            .map(|url| url.value.as_str())
            .or(config.chatgpt_base_url.as_deref())
            .is_none_or(|url| url.trim_end_matches('/') == "https://chatgpt.com/backend-api"),
        "Codex Cloud requires the production ChatGPT backend"
    );
    let storage = AuthConfig {
        codex_home: home.to_path_buf(),
        auth_credentials_store_mode: requirements
            .cli_auth_credentials_store
            .as_ref()
            .map(|v| v.value)
            .or(config.cli_auth_credentials_store)
            .unwrap_or_default(),
        keyring_backend_kind: backend,
        forced_login_method: config.forced_login_method,
        forced_chatgpt_workspace_id: config
            .forced_chatgpt_workspace_id
            .map(|ids| {
                ids.into_vec()
                    .into_iter()
                    .map(|id| id.trim().to_string())
                    .filter(|id| !id.is_empty())
                    .collect::<Vec<_>>()
            })
            .filter(|v| !v.is_empty()),
        managed_auth_policy: requirements.managed_auth_policy(),
        chatgpt_base_url: None,
        auth_route_config: AuthRouteConfig::from_http_client_factory(factory.clone()),
    };
    storage.validate()?;
    // Filter before hydration: an account lookup for a PAT or agent identity
    // would make even the local identity command issue a network request.
    let auth = storage
        .load_auth_with_modes(
            false,
            Some(&[AuthMode::Chatgpt, AuthMode::ChatgptAuthTokens]),
        )
        .await?
        .context("Sign in with ChatGPT using codex login")?;
    let selected = auth.get_token_data()?;
    let account = selected.account_id.as_deref().context("Missing account")?;
    let user = selected
        .id_token
        .chatgpt_user_id
        .as_deref()
        .context("Missing user")?;
    let token = &selected.access_token;
    // The login library normalizes the selected workspace after a switch.
    // Refuse inconsistent local records before assigning a cache namespace.
    let claims = parse_chatgpt_jwt_claims(token)?;
    ensure!(
        !selected.id_token.is_fedramp_account()
            && !claims.is_fedramp_account()
            && selected.id_token.chatgpt_account_id.as_deref() == Some(account)
            && claims.chatgpt_account_id.as_deref() == Some(account)
            && claims.chatgpt_user_id.as_deref() == Some(user),
        "Invalid selected Cloud login"
    );
    if let Some(expiry) = parse_jwt_expiration(token)? {
        ensure!(
            SystemTime::from(expiry) > SystemTime::now(),
            "Codex sign-in expired"
        );
    }
    Login::new(token, account, Some(user))
}
