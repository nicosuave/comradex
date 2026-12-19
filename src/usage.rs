use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::routing::QuotaWindowStatus;

pub const USAGE_URL: &str = "https://chatgpt.com/backend-api/wham/usage";
pub const REFRESH_INTERVAL_SECONDS: u64 = 5 * 60;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageSnapshot {
    pub observed_at_unix: i64,
    pub windows: BTreeMap<String, QuotaWindowStatus>,
    pub reset_credits_available: Option<u64>,
    /// Credit balance, when the provider reported one. `None` leaves it unknown.
    pub credit_balance: Option<CreditBalance>,
}

/// Purchased or granted credits that fund requests after an account's included quota is spent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreditBalance {
    #[serde(default)]
    pub has_credits: bool,
    #[serde(default)]
    pub unlimited: bool,
    /// The provider's balance, verbatim. Its unit is the provider's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub balance: Option<String>,
}

impl CreditBalance {
    pub fn available(&self) -> bool {
        self.has_credits || self.unlimited
    }

    /// A provider field that is absent or of another type reads as no credits.
    fn parse(credits: &serde_json::Value) -> Option<Self> {
        let credits = credits.as_object()?;
        let flag = |name: &str| {
            credits
                .get(name)
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
        };
        Some(Self {
            has_credits: flag("has_credits"),
            unlimited: flag("unlimited"),
            balance: match credits.get("balance") {
                Some(serde_json::Value::String(balance)) => Some(balance.clone()),
                Some(serde_json::Value::Number(balance)) => Some(balance.to_string()),
                _ => None,
            },
        })
    }
}

#[derive(Debug, Deserialize)]
struct WhamUsageResponse {
    rate_limit: Option<WhamRateLimit>,
    rate_limit_reset_credits: Option<serde_json::Value>,
    credits: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct WhamRateLimit {
    primary_window: Option<WhamWindow>,
    secondary_window: Option<WhamWindow>,
    tertiary_window: Option<WhamWindow>,
}

#[derive(Debug, Deserialize)]
struct WhamWindow {
    used_percent: Option<f32>,
    reset_at: Option<i64>,
    limit_window_seconds: Option<u64>,
}

pub fn parse_usage_response(bytes: &[u8], observed_at_unix: i64) -> Result<UsageSnapshot> {
    let response: WhamUsageResponse =
        serde_json::from_slice(bytes).context("parse Codex usage response")?;
    let limits = response
        .rate_limit
        .context("Codex usage response omitted rate_limit")?;
    let mut windows = BTreeMap::new();
    for (name, window) in [
        ("primary", limits.primary_window),
        ("secondary", limits.secondary_window),
        ("tertiary", limits.tertiary_window),
    ] {
        let Some(window) = window else {
            continue;
        };
        let used_percent = window
            .used_percent
            .filter(|percent| percent.is_finite())
            .map(|percent| percent.clamp(0.0, 100.0).round() as u8);
        let reset_at_unix = window.reset_at.filter(|timestamp| *timestamp > 0);
        let limit_window_seconds = window.limit_window_seconds.filter(|seconds| *seconds > 0);
        if used_percent.is_none() && reset_at_unix.is_none() && limit_window_seconds.is_none() {
            continue;
        }
        windows.insert(
            name.to_owned(),
            QuotaWindowStatus {
                used_percent,
                reset_at_unix,
                limit_window_seconds,
            },
        );
    }
    if windows.is_empty() {
        bail!("Codex usage response contained no usable quota windows")
    }
    Ok(UsageSnapshot {
        observed_at_unix,
        windows,
        reset_credits_available: response.rate_limit_reset_credits.and_then(|summary| {
            summary
                .get("available_count")
                .and_then(serde_json::Value::as_u64)
        }),
        credit_balance: response.credits.as_ref().and_then(CreditBalance::parse),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_usage_windows_and_expiration_metadata() {
        let snapshot = parse_usage_response(
            br#"{
                "rate_limit": {
                    "primary_window": {
                        "used_percent": 17.4,
                        "reset_at": 1789000000,
                        "limit_window_seconds": 604800
                    },
                    "secondary_window": {
                        "used_percent": 81.6,
                        "reset_at": 1789100000,
                        "limit_window_seconds": 2628000
                    },
                    "tertiary_window": null
                }
            }"#,
            1788800000,
        )
        .unwrap();

        assert_eq!(snapshot.observed_at_unix, 1788800000);
        assert_eq!(snapshot.windows["primary"].used_percent, Some(17));
        assert_eq!(snapshot.windows["primary"].reset_at_unix, Some(1789000000));
        assert_eq!(
            snapshot.windows["primary"].limit_window_seconds,
            Some(604800)
        );
        assert_eq!(snapshot.windows["secondary"].used_percent, Some(82));
        assert!(!snapshot.windows.contains_key("tertiary"));
    }

    #[test]
    fn parses_the_credit_balance_without_trusting_its_types() {
        let credits = |payload: &str| {
            let body =
                format!(r#"{{"rate_limit":{{"primary_window":{{"used_percent":100}}}}{payload}}}"#);
            parse_usage_response(body.as_bytes(), 1)
                .unwrap()
                .credit_balance
        };
        let funded =
            credits(r#","credits":{"has_credits":true,"unlimited":false,"balance":"12.5"}"#)
                .unwrap();
        assert!(funded.available());
        assert_eq!(funded.balance.as_deref(), Some("12.5"));
        assert_eq!(
            credits(r#","credits":{"has_credits":false,"balance":7}"#),
            Some(CreditBalance {
                has_credits: false,
                unlimited: false,
                balance: Some("7".into()),
            })
        );
        assert!(
            credits(r#","credits":{"unlimited":true,"balance":null}"#)
                .unwrap()
                .available()
        );
        // A malformed flag reads as no credits and keeps the usage windows.
        assert!(
            !credits(r#","credits":{"has_credits":"yes"}"#)
                .unwrap()
                .available()
        );
        for unknown in ["", r#","credits":null"#, r#","credits":"none""#] {
            assert_eq!(credits(unknown), None, "{unknown}");
        }
    }

    #[test]
    fn rejects_payloads_without_usable_windows() {
        for payload in [
            br#"{}"#.as_slice(),
            br#"{"rate_limit":{}}"#.as_slice(),
            br#"{"rate_limit":{"primary_window":null}}"#.as_slice(),
        ] {
            assert!(parse_usage_response(payload, 1).is_err());
        }
    }

    #[test]
    fn normalizes_untrusted_numeric_fields() {
        let snapshot = parse_usage_response(
            br#"{"rate_limit":{
                "primary_window":{"used_percent":-5,"reset_at":-1,"limit_window_seconds":0},
                "tertiary_window":{"used_percent":120,"reset_at":1789200000}
            }}"#,
            10,
        )
        .unwrap();

        assert_eq!(snapshot.windows["primary"].used_percent, Some(0));
        assert_eq!(snapshot.windows["primary"].reset_at_unix, None);
        assert_eq!(snapshot.windows["primary"].limit_window_seconds, None);
        assert_eq!(snapshot.windows["tertiary"].used_percent, Some(100));
    }
}
