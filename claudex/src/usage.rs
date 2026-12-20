//! Current model-request occupancy is distinct from cumulative turn billing.
use serde_json::{Value, json};

#[derive(Default)]
pub struct Tracker {
    pub model: Option<String>,
    usage: Value,
    /// Context window an ACP agent reported with its latest usage update.
    window: Option<u64>,
}

impl Tracker {
    pub fn receive(&mut self, message: &Value) -> Option<Value> {
        if !message["parent_tool_use_id"].is_null() {
            return None;
        }
        let (usage, replace) = match message["type"].as_str() {
            // ACP reports context occupancy rather than per-request usage.
            Some("acp") if message["update"]["sessionUpdate"] == "usage_update" => {
                let update = &message["update"];
                self.window = update["size"].as_u64().or(self.window);
                return Some(crate::protocol::usage(
                    update["used"].as_u64().unwrap_or(0),
                    0,
                    0,
                    0,
                ));
            }
            Some("assistant") => {
                self.model = message["message"]["model"]
                    .as_str()
                    .map(str::to_owned)
                    .or(self.model.take());
                (&message["message"]["usage"], true)
            }
            Some("stream_event") => match message["event"]["type"].as_str() {
                Some("message_start") => {
                    self.model = message["event"]["message"]["model"]
                        .as_str()
                        .map(str::to_owned);
                    (&message["event"]["message"]["usage"], true)
                }
                Some("message_delta") => (&message["event"]["usage"], false),
                _ => return None,
            },
            _ => return None,
        };
        let fields = usage.as_object()?;
        if replace {
            self.usage = json!({});
        }
        for (key, value) in fields {
            if value.is_u64() {
                self.usage[key] = value.clone();
            }
        }
        Some(from_native(&self.usage))
    }

    pub fn context_window(&self, result: &Value) -> Option<u64> {
        if self.window.is_some() {
            return self.window;
        }
        let models = result["modelUsage"].as_object()?;
        if let Some(model) = &self.model {
            return models.get(model)?["contextWindow"].as_u64();
        }
        (models.len() == 1)
            .then(|| models.values().next().unwrap()["contextWindow"].as_u64())
            .flatten()
    }
}

pub fn from_native(usage: &Value) -> Value {
    crate::protocol::usage(
        usage["input_tokens"].as_u64().unwrap_or(0),
        usage["cache_read_input_tokens"].as_u64().unwrap_or(0),
        usage["cache_creation_input_tokens"].as_u64().unwrap_or(0),
        usage["output_tokens"].as_u64().unwrap_or(0),
    )
}

/// Structured Codex `TurnError` payload constructed from backend diagnostics.
#[derive(Clone, Debug, PartialEq)]
pub struct TurnFailure {
    pub message: String,
    pub codex_error_info: Value,
    pub additional_details: Option<String>,
}

impl TurnFailure {
    pub fn plain(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            codex_error_info: Value::Null,
            additional_details: None,
        }
    }

    pub fn to_wire(&self) -> Value {
        json!({
            "message": self.message,
            "codexErrorInfo": self.codex_error_info,
            "additionalDetails": self.additional_details,
            "misalignment": null,
        })
    }
}

impl From<String> for TurnFailure {
    fn from(message: String) -> Self {
        Self::plain(message)
    }
}

impl From<&str> for TurnFailure {
    fn from(message: &str) -> Self {
        Self::plain(message)
    }
}

/// Tracks root-turn Claude error and rate-limit diagnostics until the terminal
/// `result` frame arrives. Warnings alone do not fail a turn because Claude Code
/// owns retries before emitting `result`.
#[derive(Default)]
pub struct TurnDiagnostics {
    assistant_error: Option<String>,
    api_error_status: Option<u16>,
    rejected_rate_limit: Option<Value>,
}

impl TurnDiagnostics {
    pub fn observe(&mut self, message: &Value) {
        if !message["parent_tool_use_id"].is_null() {
            return;
        }
        match message["type"].as_str() {
            Some("rate_limit_event") => {
                let info = &message["rate_limit_info"];
                if info["status"] == "rejected" {
                    self.rejected_rate_limit = Some(info.clone());
                } else {
                    self.rejected_rate_limit = None;
                }
            }
            Some("stream_event") if message["event"]["type"] == "message_start" => {
                // A new streamed attempt supersedes an earlier transient failure.
                self.assistant_error = None;
                self.api_error_status = None;
                self.rejected_rate_limit = None;
            }
            Some("assistant") => {
                let error_code = message["error"].as_str().filter(|s| !s.is_empty());
                let status = message["api_error_status"]
                    .as_u64()
                    .and_then(|s| u16::try_from(s).ok());
                if error_code.is_some()
                    || status.is_some_and(|s| s >= 400)
                    || message["is_api_error_message"] == true
                {
                    self.assistant_error = error_code.map(str::to_owned);
                    self.api_error_status = status;
                } else {
                    // A healthy assistant reply confirms any prior retry recovered.
                    self.assistant_error = None;
                    self.api_error_status = None;
                    self.rejected_rate_limit = None;
                }
            }
            _ => {}
        }
    }

    /// Evaluate a terminal `result` frame and return `Some(TurnFailure)` when
    /// the turn failed (including HTTP 4xx/5xx `api_error_status`).
    pub fn evaluate_result(&self, result: &Value) -> Option<TurnFailure> {
        let result_status = result["api_error_status"]
            .as_u64()
            .and_then(|s| u16::try_from(s).ok());
        let subtype = result["subtype"].as_str().unwrap_or("");
        // Only the terminal result decides whether the turn failed; a recovered
        // transient assistant error must never fail a successful result.
        let failed = result["is_error"] == true
            || (!subtype.is_empty() && subtype != "success")
            || result_status.is_some_and(|s| s >= 400);
        if !failed {
            return None;
        }
        let status = result_status.or(self.api_error_status);

        let raw = result["errors"]
            .as_array()
            .map(|errors| {
                errors
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("; ")
            })
            .filter(|text| !text.is_empty())
            .or_else(|| {
                result["result"]
                    .as_str()
                    .filter(|text| !text.is_empty())
                    .map(str::to_owned)
            })
            .unwrap_or_default()
            .replace("Please run /login", "Run `claude auth login` in a terminal");

        let subscription_rejected =
            self.rejected_rate_limit.is_some() && matches!(status, None | Some(429));
        let limited = status == Some(429)
            || subscription_rejected
            || (self.assistant_error.as_deref() == Some("rate_limit")
                && matches!(status, None | Some(429)));

        let mut additional_details = None;
        let mut message = if let Some(code) = status.filter(|&s| s >= 500) {
            if !raw.is_empty() {
                additional_details = Some(raw);
            }
            if code == 529 {
                "Anthropic is overloaded (529). Try again shortly.".to_owned()
            } else {
                format!("Anthropic returned HTTP {code}. Try again shortly.")
            }
        } else if limited && raw.is_empty() {
            if subscription_rejected {
                let window = self
                    .rejected_rate_limit
                    .as_ref()
                    .and_then(|info| info["rateLimitType"].as_str())
                    .map(|kind| kind.replace('_', " "));
                match window {
                    Some(window) if !window.is_empty() => {
                        format!("Claude Code subscription limit reached ({window}).")
                    }
                    _ => "Claude Code subscription limit reached.".to_owned(),
                }
            } else {
                "Rate limit exceeded (HTTP 429). Try again shortly.".to_owned()
            }
        } else {
            raw
        };

        if subscription_rejected
            && let Some(resets_at) = self
                .rejected_rate_limit
                .as_ref()
                .and_then(|info| {
                    info["resetsAt"]
                        .as_i64()
                        .or_else(|| info["resetsAt"].as_f64().map(|v| v as i64))
                })
                .filter(|&ts| ts > 0)
            && !message.to_ascii_lowercase().contains("resets")
            && let Some(formatted) = format_reset_time(resets_at)
        {
            if !message.is_empty() && !message.ends_with('.') {
                message.push('.');
            }
            if !message.is_empty() {
                message.push(' ');
            }
            message.push_str(&format!("Resets at {formatted}."));
        }

        if message.is_empty() {
            message = match status {
                Some(code) => format!("Claude Code could not finish its reply (HTTP {code})"),
                None => format!("Claude turn failed: {}", result["subtype"]),
            };
        }

        let codex_error_info = if subscription_rejected {
            json!("usageLimitExceeded")
        } else if limited {
            json!("rateLimitExceeded")
        } else if status == Some(529) || self.assistant_error.as_deref() == Some("overloaded") {
            json!("serverOverloaded")
        } else if status.is_some_and(|s| s >= 500) {
            json!("internalServerError")
        } else if status == Some(401)
            || self.assistant_error.as_deref() == Some("authentication_failed")
        {
            json!("unauthorized")
        } else if status == Some(404) || self.assistant_error.as_deref() == Some("model_not_found")
        {
            json!("modelNotFound")
        } else if status == Some(400) || self.assistant_error.as_deref() == Some("invalid_request")
        {
            json!("badRequest")
        } else {
            Value::Null
        };

        if subscription_rejected {
            additional_details = self.rejected_rate_limit.as_ref().map(Value::to_string);
        }

        Some(TurnFailure {
            message,
            codex_error_info,
            additional_details,
        })
    }
}

fn format_reset_time(epoch_seconds: i64) -> Option<String> {
    #[cfg(unix)]
    {
        let time = epoch_seconds as libc::time_t;
        let mut tm = std::mem::MaybeUninit::<libc::tm>::zeroed();
        let ptr = unsafe { libc::localtime_r(&time, tm.as_mut_ptr()) };
        if ptr.is_null() {
            return None;
        }
        let tm = unsafe { tm.assume_init() };
        let mut buf = [0u8; 64];
        let fmt = b"%Y-%m-%d %H:%M %Z\0";
        let len = unsafe {
            libc::strftime(
                buf.as_mut_ptr().cast::<libc::c_char>(),
                buf.len(),
                fmt.as_ptr().cast::<libc::c_char>(),
                &tm,
            )
        };
        if len == 0 {
            return None;
        }
        String::from_utf8(buf[..len].to_vec()).ok()
    }
    #[cfg(not(unix))]
    {
        Some(format!("{epoch_seconds}s epoch"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejected_rate_limit_event_surfaces_usage_limit_and_reset_time() {
        let mut diag = TurnDiagnostics::default();
        diag.observe(&json!({
            "type": "rate_limit_event",
            "parent_tool_use_id": null,
            "rate_limit_info": {
                "status": "rejected",
                "rateLimitType": "five_hour",
                "resetsAt": 1893456000
            }
        }));
        diag.observe(&json!({
            "type": "assistant",
            "parent_tool_use_id": null,
            "error": "rate_limit",
            "api_error_status": 429
        }));
        let failure = diag
            .evaluate_result(&json!({
                "type": "result",
                "subtype": "success",
                "is_error": true,
                "api_error_status": 429,
                "result": ""
            }))
            .expect("expected failure");
        assert_eq!(failure.codex_error_info, json!("usageLimitExceeded"));
        assert!(failure.message.contains("five hour"), "{}", failure.message);
        assert!(
            failure.message.contains("Resets at "),
            "{}",
            failure.message
        );
        assert!(
            failure
                .additional_details
                .as_deref()
                .is_some_and(|d| d.contains("five_hour"))
        );
    }

    #[test]
    fn non_rejected_rate_limit_warning_does_not_fail_successful_turn() {
        let mut diag = TurnDiagnostics::default();
        diag.observe(&json!({
            "type": "rate_limit_event",
            "parent_tool_use_id": null,
            "rate_limit_info": {"status": "allowed_warning", "rateLimitType": "five_hour"}
        }));
        assert!(
            diag.evaluate_result(&json!({
                "type": "result",
                "subtype": "success",
                "is_error": false,
                "result": "ok"
            }))
            .is_none()
        );
    }

    #[test]
    fn api_error_statuses_map_to_codex_error_info() {
        let mut diag = TurnDiagnostics::default();
        let overloaded = diag
            .evaluate_result(&json!({
                "type": "result",
                "subtype": "success",
                "is_error": true,
                "api_error_status": 529,
                "result": "Overloaded"
            }))
            .unwrap();
        assert_eq!(overloaded.codex_error_info, json!("serverOverloaded"));
        assert!(overloaded.message.contains("overloaded (529)"));
        assert_eq!(overloaded.additional_details.as_deref(), Some("Overloaded"));

        let bare_429 = diag
            .evaluate_result(&json!({
                "type": "result",
                "subtype": "success",
                "is_error": true,
                "api_error_status": 429,
                "result": ""
            }))
            .unwrap();
        assert_eq!(bare_429.codex_error_info, json!("rateLimitExceeded"));
        assert!(bare_429.message.contains("429"));

        let server_err = diag
            .evaluate_result(&json!({
                "type": "result",
                "subtype": "success",
                "is_error": false,
                "api_error_status": 503,
                "result": ""
            }))
            .unwrap();
        assert_eq!(server_err.codex_error_info, json!("internalServerError"));
        assert!(server_err.message.contains("HTTP 503"));

        // A transient error followed by a healthy assistant message and
        // successful result must not fail the turn.
        let mut recovered = TurnDiagnostics::default();
        recovered.observe(&json!({
            "type": "assistant",
            "parent_tool_use_id": null,
            "error": "overloaded",
            "api_error_status": 503
        }));
        recovered.observe(&json!({
            "type": "assistant",
            "parent_tool_use_id": null,
            "message": {"role": "assistant", "content": [{"type": "text", "text": "ok"}]}
        }));
        assert!(
            recovered
                .evaluate_result(&json!({
                    "type": "result",
                    "subtype": "success",
                    "is_error": false,
                    "result": "ok"
                }))
                .is_none()
        );

        diag.observe(&json!({
            "type": "assistant",
            "parent_tool_use_id": null,
            "error": "authentication_failed",
            "api_error_status": 401
        }));
        let auth = diag
            .evaluate_result(&json!({
                "type": "result",
                "subtype": "success",
                "is_error": true,
                "api_error_status": 401,
                "result": "Not logged in. Please run /login"
            }))
            .unwrap();
        assert_eq!(auth.codex_error_info, json!("unauthorized"));
        assert!(
            auth.message
                .contains("Run `claude auth login` in a terminal")
        );
    }
}
