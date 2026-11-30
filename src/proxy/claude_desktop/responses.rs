//! Claude Desktop's opt-in bridge to the public Responses API.
use super::*;
use crate::chatgpt_plan::{ChatGptPlan, ConnectionError};
use std::collections::BTreeMap;

mod output;
mod request;

const MODEL_PREFIX: &str = "claude-sonnet-gpt-";
const TOOL_NAMESPACE: &str = "claude_tools";
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(300);

pub(super) fn model_slug(alias: &str) -> Option<&str> {
    alias
        .strip_prefix(MODEL_PREFIX)
        .filter(|slug| valid_slug(slug))
}

fn valid_slug(slug: &str) -> bool {
    !slug.is_empty()
        && slug.len() <= 128
        && slug
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

pub(super) async fn catalog(plan: &ChatGptPlan) -> Result<Vec<Value>> {
    Ok(plan
        .models()
        .await?
        .into_iter()
        .filter(|model| valid_slug(&model.slug))
        .map(|model| {
            json!({
                "type": "model",
                "id": format!("{MODEL_PREFIX}{}", model.slug),
                "display_name": format!("{} (ChatGPT plan)", model.display_name),
                "anthropic_family_tier": "sonnet",
            })
        })
        .collect())
}

pub(super) fn connection_error(error: &anyhow::Error) -> (StatusCode, &'static str, &'static str) {
    match error.downcast_ref::<ConnectionError>() {
        Some(ConnectionError::SignInRequired) => (
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "connect a ChatGPT plan with comradex account plan-login",
        ),
        Some(ConnectionError::ConsentRequired) => (
            StatusCode::FORBIDDEN,
            "permission_error",
            "grant ChatGPT plan usage with comradex account plan-login --consent",
        ),
        Some(ConnectionError::UsagePaused) => (
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limit_error",
            PLAN_LIMIT_MESSAGE,
        ),
        None => (
            StatusCode::BAD_GATEWAY,
            "api_error",
            "could not reach the ChatGPT plan endpoint",
        ),
    }
}

pub(super) async fn forward(
    plan: &ChatGptPlan,
    alias: &str,
    model: &str,
    inbound: &HeaderMap,
    message: &Value,
    max_request_bytes: usize,
) -> Response<ProxyBody> {
    let mut turn = match request::responses_request(message, model) {
        Ok(turn) => turn,
        Err(error) => {
            return messages_error(StatusCode::BAD_REQUEST, "invalid_request_error", error);
        }
    };
    if let Some(key) = prompt_cache_key(inbound, message) {
        turn.body["prompt_cache_key"] = json!(key);
    }
    let body = turn.body.to_string();
    if body.len() > max_request_bytes {
        return messages_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "invalid_request_error",
            "translated request is too large",
        );
    }
    let upstream = match plan.responses(Bytes::from(body), RESPONSE_TIMEOUT).await {
        Ok(upstream) => upstream,
        Err(error) => {
            let (status, kind, message) = connection_error(&error);
            return messages_error(status, kind, message);
        }
    };
    let upstream = upstream.map(incoming_body);
    if !upstream.status().is_success() {
        return output::http_error(upstream, plan).await;
    }
    let request_id = upstream.headers().get("x-request-id").cloned();
    let mut downstream = output::translate(
        upstream.into_body(),
        alias.to_owned(),
        turn.tool_names,
        message["stream"] == true,
        plan.clone(),
    )
    .await;
    if let Some(request_id) = request_id {
        downstream.headers_mut().insert("x-request-id", request_id);
    }
    downstream
}

fn prompt_cache_key(headers: &HeaderMap, message: &Value) -> Option<String> {
    let metadata = &message["metadata"];
    let encoded_user = metadata["user_id"]
        .as_str()
        .and_then(|value| serde_json::from_str::<Value>(value).ok());
    let session = headers
        .get("x-claude-code-session-id")
        .and_then(|value| value.to_str().ok())
        .or_else(|| metadata["session_id"].as_str())
        .or_else(|| {
            encoded_user
                .as_ref()
                .and_then(|user| user["session_id"].as_str())
        })
        .filter(|value| !value.is_empty() && value.len() <= 256)?;
    let mut hash = blake3::Hasher::new_derive_key("comradex Claude Desktop ChatGPT plan cache");
    hash.update(session.as_bytes());
    Some(hash.finalize().to_hex().to_string())
}

type Translation<T> = std::result::Result<T, &'static str>;

const PLAN_LIMIT_MESSAGE: &str =
    "ChatGPT plan limit reached. Manage usage at https://chatgpt.com/settings/usage";
