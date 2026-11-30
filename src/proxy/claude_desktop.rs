//! Claude Desktop's third-party Messages endpoint and model discovery.
use super::*;
use crate::{chatgpt_plan::ChatGptPlan, config::ClaudeDesktopConfig};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use http_body_util::{LengthLimitError, Limited};
use hyper::HeaderMap;
use serde::Serialize;
use serde_json::{Value, json};
use std::{net::SocketAddr, path::Path};

mod responses;

const MLX_PREFIX: &str = "claude-sonnet-mlx-";
const MAX_MODEL_ID: usize = 512;
const MAX_CATALOG_BYTES: usize = 4 * 1024 * 1024;

impl App {
    pub async fn run_claude_desktop_listener(
        self: Arc<Self>,
        config: ClaudeDesktopConfig,
    ) -> Result<()> {
        let plan = config
            .chatgpt_plan
            .as_deref()
            .map(|name| {
                let state_dir = self
                    .config
                    .proxy
                    .state_dir
                    .as_deref()
                    .unwrap_or(Path::new("."));
                ChatGptPlan::new(state_dir, name)
            })
            .transpose()?;
        let tcp = TcpListener::bind(config.address)
            .await
            .context("bind Claude Desktop listener")?;
        self.serve_claude_desktop_tcp(config, tcp, plan).await
    }

    async fn serve_claude_desktop_tcp(
        self: Arc<Self>,
        config: ClaudeDesktopConfig,
        tcp: TcpListener,
        plan: Option<ChatGptPlan>,
    ) -> Result<()> {
        info!(address = %tcp.local_addr()?, "listening for Claude Desktop");
        let gateway = Arc::new((config, plan));
        let connections = Arc::new(Semaphore::new(self.config.proxy.max_inflight));
        loop {
            let (stream, peer) = tcp.accept().await?;
            if !peer.ip().is_loopback() {
                continue;
            }
            let Ok(connection) = connections.clone().try_acquire_owned() else {
                continue;
            };
            let app = self.clone();
            let gateway = gateway.clone();
            self.spawn_tracked(async move {
                let _connection = connection;
                let service = service_fn(move |request| {
                    let app = app.clone();
                    let gateway = gateway.clone();
                    async move {
                        Ok::<_, Infallible>(
                            app.claude_desktop_request(request, &gateway.0, gateway.1.as_ref())
                                .await,
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .timer(hyper_util::rt::TokioTimer::new())
                    .header_read_timeout(DOWNSTREAM_HEADER_READ_TIMEOUT)
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            })
            .await;
        }
    }

    async fn claude_desktop_request(
        &self,
        request: Request<Incoming>,
        config: &ClaudeDesktopConfig,
        plan: Option<&ChatGptPlan>,
    ) -> Response<ProxyBody> {
        if request.method() == Method::GET && self.service_health_path(request.uri()) {
            return self.health_response();
        }
        if !authenticated(request.headers(), &config.api_key) {
            return messages_error(
                StatusCode::UNAUTHORIZED,
                "authentication_error",
                "invalid gateway key",
            );
        }
        let path = request.uri().path();
        if request.method() == Method::GET && path == "/v1/models" {
            return self.claude_desktop_catalog(config, plan).await;
        }
        if request.method() != Method::POST || path != "/v1/messages" {
            return messages_error(
                StatusCode::NOT_FOUND,
                "not_found_error",
                "unknown Messages endpoint",
            );
        }

        let (parts, incoming) = request.into_parts();
        let body = match collect_limited(incoming, self.config.proxy.max_request_bytes).await {
            Ok(value) => value,
            Err(status) => {
                return messages_error(
                    status,
                    "invalid_request_error",
                    "could not read request body",
                );
            }
        };
        let Ok(mut message) = serde_json::from_slice::<Value>(&body) else {
            return messages_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "expected a JSON Messages request",
            );
        };
        let Some(model) = message["model"].as_str() else {
            return messages_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "model is required",
            );
        };
        if !message["safeguards"].is_null() {
            return messages_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "provider-side Auto mode review is unavailable",
            );
        }
        if let Some(plan) = plan
            && let Some(slug) = responses::model_slug(model)
        {
            return responses::forward(
                plan,
                model,
                slug,
                &parts.headers,
                &message,
                self.config.proxy.max_request_bytes,
            )
            .await;
        }
        if let Some(upstream) = config.mlx_serve
            && let Some(upstream_id) = mlx_model_id(model)
        {
            if let Some(error) = self.mlx_model_error(upstream, model).await {
                return error;
            }
            let body = message
                .as_object_mut()
                .expect("Messages request has a model");
            body.remove("model");
            let path = parts.uri.path_and_query().unwrap();
            return self
                .forward_mlx(
                    upstream,
                    path.as_str(),
                    parts.headers,
                    &upstream_id,
                    body,
                    config.mlx_response_timeout(),
                )
                .await
                .unwrap_or_else(|_| {
                    messages_error(
                        StatusCode::BAD_GATEWAY,
                        "api_error",
                        "MLX-Serve request failed",
                    )
                });
        }
        messages_error(
            StatusCode::NOT_FOUND,
            "not_found_error",
            "model is not configured",
        )
    }

    async fn claude_desktop_catalog(
        &self,
        config: &ClaudeDesktopConfig,
        plan: Option<&ChatGptPlan>,
    ) -> Response<ProxyBody> {
        let (local, chatgpt) = tokio::join!(
            async {
                match config.mlx_serve {
                    Some(address) => self.mlx_models(address).await.map_err(|_| {
                        (
                            StatusCode::BAD_GATEWAY,
                            "api_error",
                            "could not load MLX-Serve models",
                        )
                    }),
                    None => Ok(Vec::new()),
                }
            },
            async {
                match plan {
                    Some(plan) => responses::catalog(plan)
                        .await
                        .map_err(|error| responses::connection_error(&error)),
                    None => Ok(Vec::new()),
                }
            },
        );
        let mut models = Vec::new();
        let mut failure = None;
        for result in [local, chatgpt] {
            match result {
                Ok(entries) => models.extend(entries),
                Err(error) => failure = Some(error),
            }
        }
        if models.is_empty()
            && let Some((status, kind, message)) = failure
        {
            return messages_error(status, kind, message);
        }
        Response::builder()
            .header(CONTENT_TYPE, "application/json")
            .body(json_body(json!({
                "data": models,
                "has_more": false,
                "first_id": models.first().map(|model| &model["id"]),
                "last_id": models.last().map(|model| &model["id"]),
            })))
            .expect("static model catalog response")
    }

    async fn mlx_models(&self, upstream: SocketAddr) -> Result<Vec<Value>> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let request = Request::get(format!("http://{upstream}/v1/models")).body(empty_body())?;
            let response = self.client.request(request).await?;
            anyhow::ensure!(
                response.status().is_success(),
                "MLX-Serve catalog returned an error"
            );
            let bytes = Limited::new(response.into_body(), MAX_CATALOG_BYTES)
                .collect()
                .await
                .map_err(|error| anyhow::anyhow!("read MLX-Serve catalog: {error}"))?
                .to_bytes();
            let list: Value = serde_json::from_slice(&bytes)?;
            Ok(list["data"]
                .as_array()
                .context("missing model list")?
                .iter()
                .filter_map(mlx_catalog_model)
                .collect())
        })
        .await?
    }

    async fn mlx_model_error(
        &self,
        upstream: SocketAddr,
        alias: &str,
    ) -> Option<Response<ProxyBody>> {
        match self.mlx_models(upstream).await {
            Ok(models) if models.iter().any(|entry| entry["id"] == alias) => None,
            Ok(_) => Some(messages_error(
                StatusCode::NOT_FOUND,
                "not_found_error",
                "MLX-Serve model is unavailable",
            )),
            Err(_) => Some(messages_error(
                StatusCode::BAD_GATEWAY,
                "api_error",
                "could not load MLX-Serve models",
            )),
        }
    }

    async fn forward_mlx(
        &self,
        upstream: SocketAddr,
        path: &str,
        inbound: HeaderMap,
        model: &str,
        message: &serde_json::Map<String, Value>,
        response_timeout: Duration,
    ) -> Result<Response<ProxyBody>> {
        // MLX-Serve scans the raw JSON for model selection. Put the top-level
        // model first so a nested field in a tool schema cannot select it.
        #[derive(Serialize)]
        struct MlxMessage<'a> {
            model: &'a str,
            #[serde(flatten)]
            content: &'a serde_json::Map<String, Value>,
        }
        let body = serde_json::to_vec(&MlxMessage {
            model,
            content: message,
        })?;
        let mut request = Request::post(format!("http://{upstream}{path}"))
            .header(CONTENT_TYPE, "application/json")
            .body(bytes_body(body.into()))?;
        for name in ["anthropic-version", "anthropic-beta", "accept"] {
            if let Some(value) = inbound.get(name) {
                request.headers_mut().insert(name, value.clone());
            }
        }
        let response =
            match tokio::time::timeout(response_timeout, self.client.request(request)).await {
                Ok(response) => response?,
                Err(_) => {
                    return Ok(messages_error(
                        StatusCode::GATEWAY_TIMEOUT,
                        "api_error",
                        "MLX-Serve timed out waiting for a response",
                    ));
                }
            };
        // MLX-Serve can fall back to its default when a model disappears,
        // then echo the requested ID in its output. Recheck the registry
        // before exposing bytes from a potentially substituted model.
        if response.status().is_success()
            && let Some(error) = self.mlx_model_error(upstream, &mlx_alias(model)).await
        {
            return Ok(error);
        }
        let (mut parts, body) = response.into_parts();
        headers::strip_hop_by_hop(&mut parts.headers);
        Ok(Response::from_parts(parts, incoming_body(body)))
    }
}

fn authenticated(headers: &HeaderMap, expected: &str) -> bool {
    let key = headers
        .get("x-api-key")
        .map(|value| value.as_bytes())
        .or_else(|| {
            headers
                .get(AUTHORIZATION)?
                .as_bytes()
                .strip_prefix(b"Bearer ")
        });
    key.is_some_and(|key| blake3::hash(key) == blake3::hash(expected.as_bytes()))
}

async fn collect_limited(body: Incoming, limit: usize) -> Result<Bytes, StatusCode> {
    tokio::time::timeout(
        HTTP_UPSTREAM_UPLOAD_IDLE_TIMEOUT,
        Limited::new(body, limit).collect(),
    )
    .await
    .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
    .map(|body| body.to_bytes())
    .map_err(|error| {
        if error.is::<LengthLimitError>() {
            StatusCode::PAYLOAD_TOO_LARGE
        } else {
            StatusCode::BAD_REQUEST
        }
    })
}

fn messages_error(status: StatusCode, kind: &str, message: &str) -> Response<ProxyBody> {
    messages_error_response(status, error_event(kind, message))
}

fn messages_error_response(status: StatusCode, event: Value) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(json_body(event))
        .expect("static Messages error response")
}

fn error_event(kind: &str, message: &str) -> Value {
    json!({"type":"error","error":{"type":kind,"message":message}})
}

fn mlx_catalog_model(model: &Value) -> Option<Value> {
    // The loopback server also lists models proxied to cloud providers and LAN peers.
    if model["state"] == "remote" || !model["provider"].is_null() {
        return None;
    }
    if let Some(capabilities) = model["meta"]["capabilities"]
        .as_array()
        .or_else(|| model["capabilities"].as_array())
        && !capabilities.iter().any(|capability| capability == "chat")
    {
        return None;
    }
    let id = model["id"].as_str().filter(|id| valid_mlx_id(id))?;
    let context = model["meta"]["context_length"]
        .as_u64()
        .or_else(|| model["context_length"].as_u64())
        .or_else(|| model["max_model_len"].as_u64());
    let mut entry = json!({
        "type":"model",
        "id":mlx_alias(id),
        "display_name":format!("{id} (MLX-Serve)"),
        "anthropic_family_tier":"sonnet",
    });
    if let Some(context) = context {
        entry["max_input_tokens"] = json!(context);
        entry["supports_1m"] = json!(context >= 1_000_000);
    }
    Some(entry)
}

fn mlx_alias(id: &str) -> String {
    format!("{MLX_PREFIX}{}", URL_SAFE_NO_PAD.encode(id))
}

fn mlx_model_id(alias: &str) -> Option<String> {
    let encoded = alias.strip_prefix(MLX_PREFIX)?;
    if encoded.is_empty() || encoded.len() > MAX_MODEL_ID.div_ceil(3) * 4 {
        return None;
    }
    let id = String::from_utf8(URL_SAFE_NO_PAD.decode(encoded).ok()?).ok()?;
    valid_mlx_id(&id).then_some(id)
}

fn valid_mlx_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_MODEL_ID
        && id != "mlx-serve"
        && !id.starts_with('/')
        && !id.contains(['@', '"', '\\'])
        && !id.chars().any(char::is_control)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chatgpt_plan::tests::PlanFixture;

    const KEY: &str = "fixture-key-for-claude-desktop-only";

    #[tokio::test]
    async fn chatgpt_plan_gateway_uses_the_authorized_public_api_for_tool_round_trips() {
        let directory = tempfile::tempdir().unwrap();
        let fixture = PlanFixture::new(directory.path()).await;
        let (app, _, _, _) = super::super::tests::direct_test_app_with_upstream(
            directory.path(),
            crate::config::CANONICAL_UPSTREAM.into(),
        );
        let gateway = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = gateway.local_addr().unwrap();
        let listener = tokio::spawn(app.clone().serve_claude_desktop_tcp(
            ClaudeDesktopConfig {
                address,
                api_key: KEY.into(),
                mlx_serve: None,
                mlx_response_timeout_seconds: None,
                chatgpt_plan: Some("fixture".into()),
            },
            gateway,
            Some(fixture.plan.clone()),
        ));
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let catalog = || {
            client
                .get(format!("http://{address}/v1/models"))
                .bearer_auth(KEY)
                .send()
        };
        let send = |message: &Value| {
            client
                .post(format!("http://{address}/v1/messages"))
                .header("x-api-key", KEY)
                .header("x-claude-code-session-id", "fixture-session")
                .header("cookie", "fixture-downstream-only")
                .body(message.to_string())
                .send()
        };
        let mut message = json!({
            "model": "claude-sonnet-gpt-gpt-fixture",
            "stream": true,
            "max_tokens": 78,
            "tools": [{"name":"inspect", "input_schema":{"type":"object"}}],
            "messages": [{"role":"user", "content":[
                {"type":"text", "text":"Inspect key 7."},
                {"type":"image", "source":{"type":"url", "url":"https://example.test/image.png"}}
            ]}],
        });
        assert_eq!(catalog().await.unwrap().status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            send(&message).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        assert!(fixture.requests().is_empty());

        assert!(fixture.authorize(false).await.plan_enabled);
        let found: Value = catalog().await.unwrap().json().await.unwrap();
        assert_eq!(found["data"].as_array().unwrap().len(), 1);
        assert_eq!(found["data"][0]["id"], message["model"]);
        assert_eq!(
            found["data"][0]["display_name"],
            "GPT Fixture (ChatGPT plan)"
        );
        let tool_reply = send(&message).await.unwrap();
        assert_eq!(tool_reply.status(), StatusCode::OK);
        let stream = tool_reply.text().await.unwrap();
        assert!(stream.contains("\"name\":\"inspect\""));
        assert!(stream.contains("\"stop_reason\":\"tool_use\""));

        message["stream"] = json!(false);
        message["messages"].as_array_mut().unwrap().extend([
            json!({"role":"assistant", "content":[{
                "type":"text","text":"I’ll inspect the key."
            },{
                "type":"tool_use","id":"call_fixture","name":"inspect","input":{"key":7}
            }]}),
            json!({"role":"system","content":"Return the inspected value."}),
            json!({"role":"user","content":[{
                "type":"tool_result","tool_use_id":"call_fixture","content":"value 9"
            }]}),
        ]);
        let reply: Value = send(&message).await.unwrap().json().await.unwrap();
        assert_eq!(reply["content"][0]["text"], "Fixture response");
        assert_eq!(reply["usage"]["cache_read_input_tokens"], 8);
        let requests = fixture.requests();
        for request in &requests {
            assert_eq!(request["model"], "gpt-fixture");
            assert_eq!(request["store"], false);
            assert_eq!(request["stream"], true);
            assert_eq!(request["tools"][0]["type"], "namespace");
            assert_eq!(request["tools"][0]["tools"][0]["name"], "inspect");
            assert!(request.get("max_output_tokens").is_none());
        }
        assert_eq!(
            requests[0]["prompt_cache_key"],
            requests[1]["prompt_cache_key"]
        );
        assert_ne!(requests[0]["prompt_cache_key"], "fixture-session");
        assert_eq!(requests[1]["input"][0]["content"][1]["detail"], "auto");
        assert_eq!(requests[1]["input"][1]["role"], "assistant");
        assert_eq!(requests[1]["input"][1]["content"][0]["type"], "input_text");
        assert_eq!(requests[1]["input"][2]["namespace"], "claude_tools");
        assert_eq!(requests[1]["input"][3]["role"], "developer");
        assert_eq!(requests[1]["input"][4]["type"], "function_call_output");

        fixture.exhaust_plan();
        let limited = send(&message).await.unwrap();
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            limited.json::<Value>().await.unwrap()["error"]["code"],
            "subscription_sharing_usage_limit_exceeded"
        );
        assert_eq!(fixture.requests().len(), 3);
        assert_eq!(
            send(&message).await.unwrap().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(fixture.requests().len(), 3);

        listener.abort();
        app.shutdown_connections().await;
    }

    #[tokio::test]
    async fn mlx_catalog_and_streaming_tool_call_use_the_native_api() {
        let ml_server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ml_address = ml_server.local_addr().unwrap();
        let upstream = tokio::spawn(async move {
            let removed = Arc::new(AtomicBool::new(false));
            loop {
                let (stream, _) = ml_server.accept().await.unwrap();
                let removed = removed.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<Incoming>| {
                        let removed = removed.clone();
                        async move {
                            assert!(!request.headers().contains_key("x-api-key"));
                            assert!(!request.headers().contains_key(AUTHORIZATION));
                            let response = if request.uri().path() == "/v1/models" {
                                let mut data = json!([
                                    {"id":"owner/local-model","meta":{"context_length":1048576,"capabilities":["chat","tool_use"]}},
                                    {"id":"embed","meta":{"capabilities":["embeddings"]}},
                                    {"id":"gpt-model@cloud","provider":"cloud","state":"remote","capabilities":["chat"]}
                                ]);
                                if removed.load(Ordering::Relaxed) {
                                    data[0]["id"] = json!("owner/new-default");
                                }
                                Response::new(json_body(json!({"data": data})))
                            } else {
                                assert_eq!(
                                    request.uri().path_and_query().unwrap().as_str(),
                                    "/v1/messages?beta=true"
                                );
                                assert_eq!(
                                    request.headers()["anthropic-beta"],
                                    "context-1m-2025-08-07"
                                );
                                let raw = request.into_body().collect().await.unwrap().to_bytes();
                                assert!(raw.starts_with(b"{\"model\":\"owner/local-model\","));
                                let body: Value = serde_json::from_slice(&raw).unwrap();
                                assert_eq!(body["model"], "owner/local-model");
                                assert_eq!(body["tools"][0]["name"], "inspect");
                                assert_eq!(body["stream"], true);
                                match body["metadata"]["fixture"].as_str() {
                                    Some("slow") => {
                                        tokio::time::sleep(Duration::from_millis(1200)).await
                                    }
                                    Some("catalog_change") => {
                                        removed.store(true, Ordering::Relaxed)
                                    }
                                    _ => (),
                                }
                                // Some MLX-Serve versions echo the request's model
                                // name even when a different model answered.
                                Response::builder().header(CONTENT_TYPE, "text/event-stream")
                                .body(bytes_body(Bytes::from_static(
                                    b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"model\":\"owner/local-model\"}}\n\nevent: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_a\",\"name\":\"inspect\",\"input\":{}}}\n\n"
                                ))).unwrap()
                            };
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let directory = tempfile::tempdir().unwrap();
        let (app, _, _, _) = super::super::tests::direct_test_app_with_upstream(
            directory.path(),
            crate::config::CANONICAL_UPSTREAM.into(),
        );
        let gateway = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = gateway.local_addr().unwrap();
        let listener = tokio::spawn(app.clone().serve_claude_desktop_tcp(
            ClaudeDesktopConfig {
                address,
                api_key: KEY.into(),
                mlx_serve: Some(ml_address),
                mlx_response_timeout_seconds: std::num::NonZeroU32::new(1),
                chatgpt_plan: None,
            },
            gateway,
            None,
        ));
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://{address}/v1/models");
        assert_eq!(
            client.get(&url).send().await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        let catalog: Value = serde_json::from_slice(
            &client
                .get(url)
                .bearer_auth(KEY)
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(catalog["data"].as_array().unwrap().len(), 1);
        assert_eq!(catalog["data"][0]["supports_1m"], true);
        let unknown = format!("{MLX_PREFIX}{}", URL_SAFE_NO_PAD.encode("owner/removed"));
        for model in [
            unknown.as_str(),
            "claude-sonnet-gpt-removed",
            "claude-sonnet-acp-removed",
        ] {
            assert_eq!(
                client
                    .post(format!("http://{address}/v1/messages"))
                    .header("x-api-key", KEY)
                    .body(json!({"model": model, "messages": []}).to_string())
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::NOT_FOUND,
                "{model}"
            );
        }
        let send = |case| {
            client
                .post(format!("http://{address}/v1/messages?beta=true"))
                .header("x-api-key", KEY)
                .header("anthropic-beta", "context-1m-2025-08-07")
                .body(
                    json!({"model": catalog["data"][0]["id"], "stream": true,
                    "tools": [{"name":"inspect"}], "metadata":{"fixture":case}})
                    .to_string(),
                )
                .send()
        };
        let response = send("normal").await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "text/event-stream");
        assert!(
            response
                .text()
                .await
                .unwrap()
                .contains("\"name\":\"inspect\"")
        );
        assert_eq!(
            send("slow").await.unwrap().status(),
            StatusCode::GATEWAY_TIMEOUT
        );
        let missing = send("catalog_change").await.unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert!(
            !missing
                .text()
                .await
                .unwrap()
                .contains("content_block_start")
        );
        listener.abort();
        upstream.abort();
        app.shutdown_connections().await;
    }
}
