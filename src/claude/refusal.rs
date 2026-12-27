//! Recognizes Anthropic refusing an account rather than a request: its plan ended, a payment is
//! past due, or the account or organization is on hold. Signing in again does not help, and
//! every request on the account fails the same way until its owner settles it with Anthropic.

use async_compression::tokio::bufread::{BrotliDecoder, GzipDecoder, ZstdDecoder};
use hyper::{HeaderMap, StatusCode};
use tokio::io::{AsyncRead, AsyncReadExt};

/// Refusals are a few hundred bytes; anything larger is some other error.
const DECODED_LIMIT: u64 = 64 * 1024;

/// `error.details.error_code` values that condemn the account whatever the request was.
/// Missing scopes, network allowlists, and revoked tokens are deliberately absent: those
/// accounts are fine, or a new sign-in fixes them.
const ACCOUNT_CODES: [&str; 5] = [
    "oauth_not_allowed_for_organization",
    "organization_disabled",
    "organization_on_hold",
    "account_on_hold",
    "verification_required",
];

/// Refusals that Anthropic has also sent without a code.
const ACCOUNT_MESSAGES: [(StatusCode, &str, &str); 2] = [
    (
        StatusCode::FORBIDDEN,
        "OAuth authentication is currently not allowed for this organization",
        "oauth_not_allowed_for_organization",
    ),
    (
        StatusCode::BAD_REQUEST,
        "This organization has been disabled",
        "organization_disabled",
    ),
];

/// Whether a response with this status can carry an account refusal in its body.
pub fn possible(status: StatusCode) -> bool {
    matches!(status, StatusCode::BAD_REQUEST | StatusCode::FORBIDDEN)
}

/// The refusal's code, given a complete response body as received from the wire.
pub async fn account_refusal(
    status: StatusCode,
    headers: &HeaderMap,
    body: &[u8],
) -> Option<&'static str> {
    if !possible(status) {
        return None;
    }
    let body = decoded(headers, body).await?;
    let body: serde_json::Value = serde_json::from_slice(&body).ok()?;
    let error = body.get("error")?;
    let code = error
        .pointer("/details/error_code")
        .and_then(|v| v.as_str());
    if let Some(code) = code {
        return ACCOUNT_CODES.into_iter().find(|known| *known == code);
    }
    // Match the whole message: a 400 can quote the request.
    let message = error.get("message")?.as_str()?.trim_end_matches('.');
    ACCOUNT_MESSAGES
        .into_iter()
        .find(|(expected, text, _)| *expected == status && *text == message)
        .map(|(_, _, code)| code)
}

/// Clients advertise compression, and Anthropic uses it even for short errors.
async fn decoded(headers: &HeaderMap, body: &[u8]) -> Option<Vec<u8>> {
    let encoding = match headers.get("content-encoding") {
        Some(encoding) => encoding.to_str().ok()?,
        None => "identity",
    };
    match encoding {
        "identity" => read(body).await,
        "br" => read(BrotliDecoder::new(body)).await,
        "gzip" => read(GzipDecoder::new(body)).await,
        "zstd" => read(ZstdDecoder::new(body)).await,
        _ => None,
    }
}

async fn read(source: impl AsyncRead + Unpin) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    source
        .take(DECODED_LIMIT + 1)
        .read_to_end(&mut bytes)
        .await
        .ok()?;
    (bytes.len() as u64 <= DECODED_LIMIT).then_some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_compression::tokio::bufread::{BrotliEncoder, GzipEncoder, ZstdEncoder};
    use serde_json::json;

    async fn refusal(status: u16, error: serde_json::Value) -> Option<&'static str> {
        let body = json!({"type":"error","error":error}).to_string();
        let status = StatusCode::from_u16(status).unwrap();
        account_refusal(status, &HeaderMap::new(), body.as_bytes()).await
    }

    #[tokio::test]
    async fn only_refusals_of_the_account_are_recognized() {
        let coded = |code: &str| json!({"type":"permission_error","message":"No.","details":{"error_code":code}});
        for code in ACCOUNT_CODES {
            assert_eq!(refusal(403, coded(code)).await, Some(code));
            assert_eq!(refusal(400, coded(code)).await, Some(code));
            assert_eq!(refusal(500, coded(code)).await, None);
        }
        for code in ["oauth_scope_insufficient", "ip_not_in_allowed_range", ""] {
            assert_eq!(refusal(403, coded(code)).await, None, "{code}");
        }
        for (status, message, code) in ACCOUNT_MESSAGES {
            let uncoded = |text: String| json!({"type":"permission_error","message":text});
            let status = status.as_u16();
            assert_eq!(
                refusal(status, uncoded(format!("{message}."))).await,
                Some(code)
            );
            // A request can be quoted in an error; that says nothing about the account.
            assert_eq!(
                refusal(status, uncoded(format!("Bad input: {message}."))).await,
                None
            );
        }
        for body in ["", "<html>", "[]", r#"{"error":"forbidden"}"#] {
            let found =
                account_refusal(StatusCode::FORBIDDEN, &HeaderMap::new(), body.as_bytes()).await;
            assert_eq!(found, None, "{body}");
        }
    }

    #[tokio::test]
    async fn compressed_refusals_are_read_within_a_bound() {
        async fn encode(encoding: &str, body: &[u8]) -> Vec<u8> {
            let mut out = Vec::new();
            match encoding {
                "br" => BrotliEncoder::new(body).read_to_end(&mut out).await,
                "gzip" => GzipEncoder::new(body).read_to_end(&mut out).await,
                _ => ZstdEncoder::new(body).read_to_end(&mut out).await,
            }
            .unwrap();
            out
        }
        let refusal = |padding: usize| {
            json!({"error":{"details":{"error_code":"account_on_hold"},"message":"x".repeat(padding)}})
                .to_string()
        };
        for encoding in ["br", "gzip", "zstd"] {
            let mut headers = HeaderMap::new();
            headers.insert("content-encoding", encoding.parse().unwrap());
            let small = encode(encoding, refusal(0).as_bytes()).await;
            let found = account_refusal(StatusCode::FORBIDDEN, &headers, &small).await;
            assert_eq!(found, Some("account_on_hold"), "{encoding}");
            let bomb = encode(encoding, refusal(DECODED_LIMIT as usize).as_bytes()).await;
            let found = account_refusal(StatusCode::FORBIDDEN, &headers, &bomb).await;
            assert_eq!(found, None, "{encoding}");
            let found = account_refusal(StatusCode::FORBIDDEN, &headers, b"not compressed").await;
            assert_eq!(found, None, "{encoding}");
        }
    }
}
