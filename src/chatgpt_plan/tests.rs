use std::sync::{Arc, Mutex};

use aws_lc_rs::{
    rand::SystemRandom,
    rsa::{KeyPair, KeySize, PublicKeyComponents},
    signature::{KeyPair as _, RSA_PKCS1_SHA256},
};
use serde_json::json;
use tokio::task::JoinHandle;

use super::*;

const CLIENT_ID: &str = "oaiapp_fixture";
const ACCESS: &str = "fixture-plan-access";

#[derive(Default)]
struct IssuerState {
    nonce: String,
    challenge: String,
    callback: String,
    host: String,
    login_count: usize,
    refresh_count: usize,
    revoke_count: usize,
    decline_plan: bool,
    responses: Vec<Value>,
    limit_exceeded: bool,
}

pub(crate) struct PlanFixture {
    pub(crate) plan: ChatGptPlan,
    state: Arc<Mutex<IssuerState>>,
    server: JoinHandle<()>,
}

impl PlanFixture {
    pub(crate) async fn new(state_dir: &Path) -> Self {
        let key = Arc::new(KeyPair::generate(KeySize::Rsa2048).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new(IssuerState::default()));
        let plan = ChatGptPlan::fixture(state_dir, "fixture", &origin);
        let server = tokio::spawn({
            let state = state.clone();
            async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let state = state.clone();
                    let key = key.clone();
                    let origin = origin.clone();
                    tokio::spawn(async move {
                        let service = service_fn(|request| reply(request, &origin, &key, &state));
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    });
                }
            }
        });
        Self {
            plan,
            state,
            server,
        }
    }

    pub(crate) fn requests(&self) -> Vec<Value> {
        self.state.lock().unwrap().responses.clone()
    }

    pub(crate) fn exhaust_plan(&self) {
        self.state.lock().unwrap().limit_exceeded = true;
    }

    pub(crate) async fn authorize(&self, consent: bool) -> PlanStatus {
        self.plan
            .login(consent, |url| {
                let params: std::collections::HashMap<_, _> =
                    url.query_pairs().into_owned().collect();
                assert_eq!(params["code_challenge_method"], "S256");
                assert_eq!(params["scope"], SCOPES);
                let mut state = self.state.lock().unwrap();
                let first = state.login_count == 0;
                if first {
                    assert_eq!(params["client_id"], "dynamic_agent_client");
                    assert_eq!(params["agent_name_hint"], "Comradex");
                    assert!(params["ext_agent_host_id"].starts_with("urn:uuid:"));
                    state.host = params["ext_agent_host_id"].clone();
                } else {
                    assert_eq!(params["client_id"], CLIENT_ID);
                    assert_eq!(params["ext_agent_host_id"], state.host);
                    assert!(!params.contains_key("agent_name_hint"));
                    assert_eq!(
                        params.get("prompt").map(String::as_str),
                        consent.then_some("consent")
                    );
                }
                state.nonce = params["nonce"].clone();
                state.challenge = params["code_challenge"].clone();
                state.callback = params["redirect_uri"].clone();
                drop(state);
                tokio::spawn(async move {
                    let client = reqwest::Client::builder().no_proxy().build().unwrap();
                    let mut callback = Url::parse(&params["redirect_uri"]).unwrap();
                    callback
                        .query_pairs_mut()
                        .append_pair("state", "wrong-state");
                    assert_eq!(
                        client.get(callback.clone()).send().await.unwrap().status(),
                        StatusCode::BAD_REQUEST
                    );
                    callback.set_query(None);
                    callback.query_pairs_mut().extend_pairs([
                        ("state", &params["state"]),
                        ("code", &"fixture-code".into()),
                    ]);
                    if first {
                        callback
                            .query_pairs_mut()
                            .append_pair("client_id", CLIENT_ID);
                    }
                    assert_eq!(
                        client.get(callback).send().await.unwrap().status(),
                        StatusCode::OK
                    );
                });
                Ok(())
            })
            .await
            .unwrap()
    }
}

impl Drop for PlanFixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn reply(
    request: Request<Incoming>,
    origin: &str,
    key: &KeyPair,
    state: &Mutex<IssuerState>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let (parts, body) = request.into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    let mut state = state.lock().unwrap();
    let response = match parts.uri.path() {
        "/.well-known/jwks.json" => {
            let components = PublicKeyComponents::from(key.public_key());
            json_response(json!({"keys":[{
                "kid":"fixture", "kty":"RSA", "alg":"RS256",
                "n":URL_SAFE_NO_PAD.encode(components.n), "e":URL_SAFE_NO_PAD.encode(components.e)
            }]}))
        }
        "/api/accounts/oauth/token" => {
            let form: std::collections::HashMap<_, _> = form_urlencoded::parse(&body).collect();
            assert_eq!(form["client_id"], CLIENT_ID);
            assert_eq!(form["resource"], format!("{origin}/v1"));
            match form["grant_type"].as_ref() {
                "authorization_code" => {
                    assert_eq!(form["code"], "fixture-code");
                    assert_eq!(form["redirect_uri"], state.callback);
                    assert_eq!(
                        URL_SAFE_NO_PAD.encode(Sha256::digest(form["code_verifier"].as_bytes())),
                        state.challenge
                    );
                    state.login_count += 1;
                    let token = signed_id(key, origin, &state.nonce);
                    json_response(json!({
                        "access_token":ACCESS, "refresh_token":"fixture-refresh",
                        "id_token":token, "token_type":"Bearer", "expires_in":3600,
                        "scope":if state.decline_plan { "openid email" } else { SCOPES }
                    }))
                }
                "refresh_token" => {
                    assert_eq!(form["refresh_token"], "fixture-refresh");
                    assert!(!form.contains_key("scope"));
                    state.refresh_count += 1;
                    json_response(json!({
                        "access_token":ACCESS, "refresh_token":"rotated-refresh",
                        "token_type":"Bearer", "expires_in":3600
                    }))
                }
                grant => panic!("unexpected grant {grant}"),
            }
        }
        "/api/accounts/oauth/revoke" => {
            let form: std::collections::HashMap<_, _> = form_urlencoded::parse(&body).collect();
            assert_eq!(form["client_id"], CLIENT_ID);
            assert_eq!(form["token"], "rotated-refresh");
            assert_eq!(form["token_type_hint"], "refresh_token");
            state.revoke_count += 1;
            Response::new(Full::default())
        }
        "/v1/models" => {
            assert_eq!(parts.headers[AUTHORIZATION], format!("Bearer {ACCESS}"));
            json_response(json!({"models":[
                {"slug":"gpt-fixture","display_name":"GPT Fixture","visibility":"list"},
                {"slug":"gpt-hidden","display_name":"Hidden","visibility":"hidden"}
            ]}))
        }
        "/v1/responses" => {
            assert_eq!(parts.headers[AUTHORIZATION], format!("Bearer {ACCESS}"));
            for name in ["x-api-key", "cookie", "session_id", "chatgpt-account-id"] {
                assert!(!parts.headers.contains_key(name), "{name}");
            }
            let request: Value = serde_json::from_slice(&body).unwrap();
            let tool = request["tools"][0]["tools"][0]["name"].as_str();
            let mut events =
                vec![json!({"type":"response.created","response":{"id":"resp_fixture"}})];
            let terminal = if state.limit_exceeded {
                json!({"type":"response.failed","response":{"error":{"code":"subscription_sharing_usage_limit_exceeded"}}})
            } else if let Some(tool) = tool
                && !request["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|item| item["type"] == "function_call_output")
            {
                let item = json!({
                    "type":"function_call", "namespace":"claude_tools", "name":tool,
                    "call_id":"call_fixture", "status":"completed", "arguments":"{\"key\":7}"
                });
                let mut starting = item.clone();
                starting["status"] = json!("in_progress");
                starting["arguments"] = json!("");
                events.extend([
                    json!({"type":"response.output_item.added","output_index":0,"item":starting}),
                    json!({"type":"response.function_call_arguments.delta","output_index":0,"delta":"{\"key\":"}),
                    json!({"type":"response.output_item.done","output_index":0,"item":item}),
                ]);
                json!({"type":"response.completed","response":{"id":"resp_fixture","output":[item]}})
            } else {
                json!({"type":"response.completed","response":{
                    "id":"resp_fixture","output":[{"type":"message","content":[{"type":"output_text","text":"Fixture response"}]}],
                    "usage":{"input_tokens":20,"input_tokens_details":{"cached_tokens":8},"output_tokens":3}
                }})
            };
            state.responses.push(request);
            events.push(terminal);
            let reply: String = events
                .iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect();
            Response::builder()
                .header(CONTENT_TYPE, "text/event-stream")
                .body(Full::new(Bytes::from(reply)))
                .unwrap()
        }
        path => panic!("unexpected inference URL {path}"),
    };
    Ok(response)
}

fn signed_id(key: &KeyPair, origin: &str, nonce: &str) -> String {
    let claims = json!({
        "iss":origin, "aud":CLIENT_ID, "sub":"fixture-user", "email":"fixture@example.test",
        "nonce":nonce, "exp":unix_now() + 3600
    });
    let header = json!({"alg":"RS256","kid":"fixture"});
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let mut signature = vec![0; key.public_key().modulus_len()];
    key.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        input.as_bytes(),
        &mut signature,
    )
    .unwrap();
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature))
}

fn json_response(body: Value) -> Response<Full<Bytes>> {
    Response::builder()
        .header(CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap()
}

#[test]
fn rejects_id_tokens_with_the_wrong_binding_or_signature() {
    let key = KeyPair::generate(KeySize::Rsa2048).unwrap();
    let components = PublicKeyComponents::from(key.public_key());
    let jwks = Jwks {
        keys: vec![Jwk {
            kid: "fixture".into(),
            kty: "RSA".into(),
            alg: Some("RS256".into()),
            n: Some(URL_SAFE_NO_PAD.encode(components.n)),
            e: Some(URL_SAFE_NO_PAD.encode(components.e)),
        }],
    };
    let token = signed_id(&key, ISSUER, "fixture-nonce");
    assert!(verify_identity(&token, &jwks, ISSUER, CLIENT_ID, "another-nonce").is_err());
    assert!(verify_identity(&token, &jwks, ISSUER, "another-client", "fixture-nonce").is_err());
    let signed = token.rsplit_once('.').unwrap().0;
    let wrong_signature = URL_SAFE_NO_PAD.encode([0u8; 256]);
    assert!(
        verify_identity(
            &format!("{signed}.{wrong_signature}"),
            &jwks,
            ISSUER,
            CLIENT_ID,
            "fixture-nonce",
        )
        .is_err()
    );
}

#[tokio::test]
async fn verifies_consent_refreshes_once_and_revokes_the_registration() {
    let state_dir = tempfile::tempdir().unwrap();
    let fixture = PlanFixture::new(state_dir.path()).await;
    fixture.state.lock().unwrap().decline_plan = true;
    let status = fixture.authorize(false).await;
    assert!(status.signed_in);
    assert!(!status.plan_enabled);
    assert!(matches!(
        fixture.plan.models().await.unwrap_err().downcast_ref(),
        Some(ConnectionError::ConsentRequired)
    ));

    fixture.state.lock().unwrap().decline_plan = false;
    assert!(fixture.authorize(true).await.plan_enabled);
    let mut record = fixture.plan.load().unwrap().unwrap();
    record.tokens.as_mut().unwrap().expires_at = 0;
    fixture.plan.save(&record).unwrap();
    let (first, second) = tokio::join!(fixture.plan.models(), fixture.plan.models());
    for models in [first.unwrap(), second.unwrap()] {
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].slug, "gpt-fixture");
    }
    assert_eq!(fixture.state.lock().unwrap().refresh_count, 1);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let path = fixture.plan.profile_dir().join("connection.json");
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    assert!(fixture.plan.logout().await.unwrap());
    assert_eq!(fixture.state.lock().unwrap().revoke_count, 1);
    assert!(!fixture.plan.status().unwrap().unwrap().signed_in);
    assert_eq!(fixture.plan.load().unwrap().unwrap().client_id, CLIENT_ID);
}
