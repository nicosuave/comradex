/// Anthropic refusing an account because of its plan or billing, not the request.
mod refused_accounts {
    use super::*;
    use crate::routing::{
        AccountRoutingStatus,
        sessions::{SessionAction, manage_session},
    };

    /// Compression as Claude Code negotiates it; Anthropic compresses even short errors.
    fn compressed(mut headers: HeaderMap) -> HeaderMap {
        headers.insert("accept-encoding", "gzip, deflate, br, zstd".parse().unwrap());
        headers
    }
    fn refuse(harness: &Harness, accounts: &[&'static str]) {
        *harness.refused.lock().unwrap() = accounts.to_vec();
    }
    async fn status(harness: &Harness, account: &str) -> AccountRoutingStatus {
        harness.app.router.routing_snapshot().await.account_states[account].clone()
    }
    async fn reason(harness: &Harness, account: &str) -> Option<String> {
        status(harness, account).await.unavailable_reason
    }
    async fn ok(harness: &Harness, body: Vec<u8>, headers: HeaderMap) {
        let response = harness.send(body, compressed(headers)).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.bytes().await.unwrap(), STREAM);
    }
    async fn new_session(harness: &Harness, digit: char) {
        let session = SESSION.replace('c', &digit.to_string());
        let (body, headers) = session_request(&session);
        ok(harness, body, headers).await;
    }
    fn file_body() -> Vec<u8> {
        let mut body: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
        body["messages"] = json!([{"role":"user","content":[{"type":"document","source":{"type":"file","file_id":"file_1"}}]}]);
        serde_json::to_vec(&body).unwrap()
    }

    #[tokio::test]
    async fn new_work_fails_over_once_and_then_avoids_the_account() {
        let harness = Harness::new(true, StatusCode::OK).await;
        refuse(&harness, &["grace"]);
        new_session(&harness, '1').await;
        new_session(&harness, '2').await;
        // Even though grace is preferred, only the first session had to find out.
        assert_eq!(inference_accounts(&harness).await, ["grace", "ada", "ada"]);
        let grace = status(&harness, "grace").await;
        assert!(!grace.available);
        assert_eq!(
            grace.unavailable_reason.as_deref(),
            Some("subscription_blocked")
        );
        assert!(grace.retry_at_unix.is_some());
        assert!(status(&harness, "ada").await.available);
        harness.close().await;
    }

    #[tokio::test]
    async fn conversations_move_and_stay_moved_after_the_account_recovers() {
        for body in [request_body(), signed_body()] {
            let harness = Harness::new(true, StatusCode::OK).await;
            ok(&harness, body.clone(), native_headers()).await;
            refuse(&harness, &["grace"]);
            ok(&harness, body.clone(), native_headers()).await;
            refuse(&harness, &[]);
            harness.app.router.end_subscription_wait("grace").await;
            ok(&harness, body, native_headers()).await;
            assert_eq!(
                inference_accounts(&harness).await,
                ["grace", "grace", "ada", "ada"]
            );
            harness.close().await;
        }
    }

    #[tokio::test]
    async fn an_answer_already_streaming_from_the_account_finishes() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let mut headers = native_headers();
        headers.insert("x-test-hold", "1".parse().unwrap());
        let streaming = harness.send(request_body(), headers).await;
        assert_eq!(streaming.status(), StatusCode::OK);
        refuse(&harness, &["grace"]);
        ok(&harness, request_body(), native_headers()).await;
        assert_eq!(status(&harness, "grace").await.inflight, 1);
        harness.release_stream.notify_one();
        assert_eq!(streaming.bytes().await.unwrap(), STREAM);
        assert_eq!(inference_accounts(&harness).await, ["grace", "grace", "ada"]);
        harness.close().await;
    }

    #[tokio::test]
    async fn work_tied_to_the_account_reports_the_refusal_instead_of_moving() {
        #[derive(Debug, PartialEq)]
        enum Tie {
            File,
            Session,
            ModelPin,
        }
        for tie in [Tie::File, Tie::Session, Tie::ModelPin] {
            let harness = Harness::with(true, StatusCode::OK, |config| {
                if tie == Tie::ModelPin {
                    let pool = config.pools.get_mut("claude").unwrap();
                    pool.model_accounts
                        .insert("claude-sonnet-5".into(), "grace".into());
                }
            })
            .await;
            if tie == Tie::Session {
                let action = SessionAction::Move {
                    account: "grace".into(),
                };
                let app = &harness.app;
                manage_session(&app.config, &app.router, SESSION, Some("claude"), action)
                    .await
                    .unwrap();
            }
            let body = if tie == Tie::File {
                file_body()
            } else {
                request_body()
            };
            refuse(&harness, &["grace"]);
            // The client gets Anthropic's own answer, byte for byte.
            let response = harness
                .send(body.clone(), compressed(native_headers()))
                .await;
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{tie:?}");
            assert_eq!(response.headers()["content-encoding"], "br");
            assert_eq!(response.bytes().await.unwrap(), refusal_body(true).await);
            // Until the account is due to be asked again, the relay explains instead.
            let response = harness.send(body.clone(), native_headers()).await;
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            let error: serde_json::Value = response.json().await.unwrap();
            assert_eq!(
                error["error"]["message"],
                "Comradex has no Claude account for this request: grace is refused by Claude, usually because its plan ended or a payment is past due (check https://claude.ai/settings/billing)"
            );
            refuse(&harness, &[]);
            harness.app.router.end_subscription_wait("grace").await;
            ok(&harness, body, native_headers()).await;
            assert_eq!(inference_accounts(&harness).await, ["grace", "grace"]);
            assert_eq!(reason(&harness, "grace").await, None);
            harness.close().await;
        }
    }

    #[tokio::test]
    async fn a_refused_account_is_retried_with_failover_until_it_serves() {
        let harness = Harness::new(true, StatusCode::OK).await;
        refuse(&harness, &["grace"]);
        new_session(&harness, '1').await;
        harness.app.router.end_subscription_wait("grace").await;
        // Nothing has shown that the account works, so it is not reported as available.
        let grace = status(&harness, "grace").await;
        assert!(!grace.available);
        assert_eq!(grace.retry_at_unix, None);
        // The client never sees the failed attempt, and the wait starts over.
        new_session(&harness, '2').await;
        new_session(&harness, '3').await;
        assert_eq!(
            inference_accounts(&harness).await,
            ["grace", "ada", "grace", "ada", "ada"]
        );
        refuse(&harness, &[]);
        harness.app.router.end_subscription_wait("grace").await;
        new_session(&harness, '4').await;
        assert_eq!(inference_accounts(&harness).await.last().unwrap(), "grace");
        assert!(status(&harness, "grace").await.available);
        harness.close().await;
    }

    #[tokio::test]
    async fn usage_polls_notice_a_refusal_and_hasten_the_recovery() {
        let harness = Harness::new(true, StatusCode::OK).await;
        refuse(&harness, &["ada"]);
        let now = auth::now();
        assert!(!harness.app.refresh_claude_usage_at(now, false).await);
        let ada = status(&harness, "ada").await;
        assert_eq!(
            ada.unavailable_reason.as_deref(),
            Some("subscription_blocked")
        );
        assert!(ada.retry_at_unix.is_some());
        assert!(inference_accounts(&harness).await.is_empty());
        refuse(&harness, &[]);
        assert!(harness.app.refresh_claude_usage_at(now + 61, false).await);
        // Reported as refused until a request proves otherwise, but not waiting any longer.
        let ada = status(&harness, "ada").await;
        assert!(!ada.available);
        assert_eq!(ada.retry_at_unix, None);
        // The mock reports grace as out of quota.
        new_session(&harness, '1').await;
        assert_eq!(inference_accounts(&harness).await, ["ada"]);
        assert!(status(&harness, "ada").await.available);
        harness.close().await;
    }

    #[tokio::test]
    async fn only_requests_decide_whether_a_refused_account_works() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let owner = auth::read(harness.app.config.accounts["grace"].home().unwrap())
            .unwrap()
            .owner();
        let router = &harness.app.router;
        refuse(&harness, &["grace"]);
        new_session(&harness, '1').await;
        // Usage can be read, but requests are still refused.
        router.subscription_usage_readable("grace", &owner).await;
        assert!(!status(&harness, "grace").await.available);
        new_session(&harness, '2').await;
        assert!(status(&harness, "grace").await.retry_at_unix.is_some());
        // Usage polls that keep being refused do not postpone the next attempt.
        router.end_subscription_wait("grace").await;
        router
            .subscription_usage_refused("grace", "account_on_hold", &owner)
            .await;
        assert_eq!(status(&harness, "grace").await.retry_at_unix, None);
        refuse(&harness, &[]);
        new_session(&harness, '3').await;
        assert_eq!(
            inference_accounts(&harness).await,
            ["grace", "ada", "grace", "ada", "grace"]
        );
        assert!(status(&harness, "grace").await.available);
        harness.close().await;
    }

    #[tokio::test]
    async fn when_no_account_can_serve_the_client_gets_the_most_useful_answer() {
        // Every subscription refused: Claude Code explains Anthropic's own error.
        let harness = Harness::new(true, StatusCode::OK).await;
        refuse(&harness, &["grace", "ada"]);
        let response = harness.send(request_body(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(response.bytes().await.unwrap(), refusal_body(false).await);
        assert_eq!(inference_accounts(&harness).await, ["grace", "ada"]);
        harness.close().await;
        // A limit resets by itself, so it wins over a refusal, whichever came last.
        let harness = Harness::new(true, StatusCode::TOO_MANY_REQUESTS).await;
        refuse(&harness, &["ada"]);
        let response = harness.send(request_body(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(inference_accounts(&harness).await, ["grace", "ada"]);
        harness.close().await;
    }

    #[tokio::test]
    async fn a_refusal_does_not_speak_for_an_account_already_out_of_quota() {
        let harness = Harness::new(true, StatusCode::OK).await;
        ok(&harness, request_body(), native_headers()).await;
        report_usage(&harness, "ada", "1.0").await;
        refuse(&harness, &["grace"]);
        // The caller's own login can still serve new work.
        new_session(&harness, '1').await;
        harness.app.router.end_subscription_wait("grace").await;
        let response = harness.send(signed_body(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let error: serde_json::Value = response.json().await.unwrap();
        let message = error["error"]["message"].as_str().unwrap();
        assert!(message.contains("grace is refused by Claude"), "{message}");
        assert!(message.contains("ada has reached its usage limit"), "{message}");
        assert_eq!(
            inference_accounts(&harness).await,
            ["grace", "grace", "caller", "grace"]
        );
        harness.close().await;
    }

    #[tokio::test]
    async fn a_callers_own_refused_login_does_not_block_the_next_one() {
        let harness = Harness::new(false, StatusCode::OK).await;
        refuse(&harness, &["caller"]);
        let response = harness.send(signed_body(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(response.bytes().await.unwrap(), refusal_body(false).await);
        assert!(status(&harness, "caller").await.available);
        let mut headers = native_headers();
        headers.insert(
            "authorization",
            "Bearer sk-ant-oat01-other".parse().unwrap(),
        );
        ok(&harness, signed_body(), headers).await;
        assert_eq!(inference_accounts(&harness).await, ["caller", "other"]);
        harness.close().await;
    }

    #[tokio::test]
    async fn the_same_person_signed_in_to_another_organization_can_still_serve() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let home = harness.app.config.accounts["ada"].home().unwrap();
        let mut login = auth::read(home).unwrap();
        login.account_uuid = ACCOUNT.into();
        login.organization_uuid = SESSION.into();
        std::fs::write(
            home.join("claude-auth.json"),
            serde_json::to_vec(&login).unwrap(),
        )
        .unwrap();
        refuse(&harness, &["grace"]);
        ok(&harness, request_body(), native_headers()).await;
        assert_eq!(inference_accounts(&harness).await, ["grace", "ada"]);
        harness.close().await;
    }

    #[tokio::test]
    async fn a_new_sign_in_or_a_different_login_clears_the_refusal() {
        for different_login in [false, true] {
            let harness = Harness::new(true, StatusCode::OK).await;
            refuse(&harness, &["grace"]);
            new_session(&harness, '1').await;
            assert!(reason(&harness, "grace").await.is_some());
            if different_login {
                let home = harness.app.config.accounts["grace"].home().unwrap();
                let mut login = auth::read(home).unwrap();
                login.organization_uuid = SESSION.into();
                std::fs::write(
                    home.join("claude-auth.json"),
                    serde_json::to_vec(&login).unwrap(),
                )
                .unwrap();
            } else {
                harness.app.router.finish_login("grace", true).await;
            }
            assert_eq!(reason(&harness, "grace").await, None);
            harness.close().await;
        }
    }
}
