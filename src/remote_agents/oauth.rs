//! The login for the remote agent server: OAuth 2.1 for one owner, who approves
//! each chat app with the owner key. There are no accounts.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Instant,
};

use anyhow::Result;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode,
    body::Incoming,
    header::{self, HeaderValue},
};
use serde_json::{Value, json};
use tracing::{info, warn};
use url::Url;

use super::{
    MAX_FORM, PROTECTED_RESOURCE, PublicUrl, RESOURCE_METADATA, Reply, SERVER_METADATA, body,
    is_loopback, plain, reply_json,
    store::{ACCESS_SECONDS, CODE_LIFETIME, Store, Tokens, hash, random_token},
};
use crate::config::RemoteAgentsConfig;

const SCOPE: &str = "agents";
const MAX_WAITING: usize = 256;

type Form = HashMap<String, String>;

#[derive(Clone)]
struct Authorization {
    created: Instant,
    client: String,
    client_name: String,
    redirect: String,
    challenge: String,
    state: Option<String>,
    /// Hash of the owner key it was approved with.
    approved_with: Option<[u8; 32]>,
}

#[derive(Default)]
struct Waiting {
    /// Approval pages that are open, by the ID in their form.
    approvals: HashMap<String, Authorization>,
    /// Approvals that the app has not collected yet, by their code.
    codes: HashMap<String, Authorization>,
}

pub(super) struct OAuth {
    public: PublicUrl,
    access: String,
    projects: Vec<String>,
    store: Arc<Store>,
    waiting: Mutex<Waiting>,
}

/// Loopback callbacks use a new port each time.
fn same_redirect(registered: &str, requested: &str) -> bool {
    if registered == requested {
        return true;
    }
    let (Ok(mut registered), Ok(mut requested)) = (Url::parse(registered), Url::parse(requested))
    else {
        return false;
    };
    let local = |url: &Url| url.scheme() == "http" && is_loopback(url);
    local(&registered)
        && local(&requested)
        && registered.set_port(None).is_ok()
        && requested.set_port(None).is_ok()
        && registered == requested
}

/// Any app may ask to connect; the owner decides on the approval page, which
/// shows where the access would go.
fn usable_callback(redirect: &str) -> bool {
    Url::parse(redirect).is_ok_and(|url| {
        (url.scheme() == "https" || (url.scheme() == "http" && is_loopback(&url)))
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
    })
}

fn parse_form(bytes: &[u8]) -> Option<Form> {
    let mut form = Form::new();
    for (name, value) in url::form_urlencoded::parse(bytes) {
        // Repeated parameters are ambiguous and not allowed.
        if form.insert(name.into_owned(), value.into_owned()).is_some() {
            return None;
        }
    }
    Some(form)
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn error(status: StatusCode, code: &str, description: &str) -> Reply {
    reply_json(
        status,
        &json!({"error":code,"error_description":description}),
    )
}

fn invalid(description: &str) -> Reply {
    error(StatusCode::BAD_REQUEST, "invalid_request", description)
}

fn failed(problem: anyhow::Error) -> Reply {
    warn!(error = %format!("{problem:#}"), "remote agents login failed");
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "server_error",
        "The login could not be completed",
    )
}

fn redirect(to: &str) -> Reply {
    let Ok(location) = HeaderValue::from_str(to) else {
        return invalid("The callback is not usable");
    };
    let mut reply = Response::new(Full::new(Bytes::new()));
    *reply.status_mut() = StatusCode::SEE_OTHER;
    reply.headers_mut().insert(header::LOCATION, location);
    reply
}

fn token_reply(tokens: &Tokens) -> Reply {
    reply_json(
        StatusCode::OK,
        &json!({"access_token":tokens.access,"token_type":"Bearer",
            "expires_in":ACCESS_SECONDS,"refresh_token":tokens.refresh,"scope":SCOPE}),
    )
}

impl OAuth {
    pub(super) fn new(config: &RemoteAgentsConfig, public: PublicUrl, store: Store) -> Self {
        Self {
            public,
            access: super::access(config),
            projects: config
                .projects
                .iter()
                .map(|(name, path)| format!("{name} ({})", path.display()))
                .collect(),
            store: Arc::new(store),
            waiting: Mutex::default(),
        }
    }

    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        let Waiting { approvals, codes } = &mut *waiting;
        for entries in [approvals, codes] {
            entries.retain(|_, entry| entry.created.elapsed() < CODE_LIFETIME);
            while entries.len() >= MAX_WAITING {
                let oldest = entries.iter().min_by_key(|(_, entry)| entry.created);
                let Some(oldest) = oldest.map(|(id, _)| id.clone()) else {
                    break;
                };
                entries.remove(&oldest);
            }
        }
        waiting
    }

    /// Run database work away from the network threads.
    async fn stored<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || work(&store)).await?
    }

    pub(super) async fn allows(&self, token: String) -> Result<bool> {
        self.stored(move |store| store.allows(&token)).await
    }

    pub(super) fn challenge(&self) -> HeaderValue {
        HeaderValue::from_str(&format!(
            "Bearer resource_metadata=\"{}{}\", scope=\"{SCOPE}\"",
            self.public.origin,
            self.public.well_known(PROTECTED_RESOURCE, "/mcp"),
        ))
        .expect("a checked URL is a valid header value")
    }

    fn resource(&self) -> String {
        self.public.connector()
    }

    pub(super) async fn route(&self, path: &str, request: Request<Incoming>) -> Reply {
        let issuer = self.public.to_string();
        match (request.method(), path) {
            (&Method::GET, RESOURCE_METADATA) => reply_json(
                StatusCode::OK,
                &json!({"resource":self.resource(),"authorization_servers":[issuer],
                    "scopes_supported":[SCOPE],"bearer_methods_supported":["header"]}),
            ),
            (&Method::GET, SERVER_METADATA) => reply_json(
                StatusCode::OK,
                &json!({"issuer":issuer,
                    "authorization_endpoint":format!("{issuer}/oauth/authorize"),
                    "token_endpoint":format!("{issuer}/oauth/token"),
                    "registration_endpoint":format!("{issuer}/oauth/register"),
                    "revocation_endpoint":format!("{issuer}/oauth/revoke"),
                    "response_types_supported":["code"],
                    "grant_types_supported":["authorization_code","refresh_token"],
                    "token_endpoint_auth_methods_supported":["none"],
                    "revocation_endpoint_auth_methods_supported":["none"],
                    "code_challenge_methods_supported":["S256"],
                    "scopes_supported":[SCOPE],
                    "authorization_response_iss_parameter_supported":true}),
            ),
            (&Method::GET, "/oauth/authorize") => {
                let query = request.uri().query().unwrap_or("");
                match parse_form(query.as_bytes()) {
                    Some(query) => self.ask(query).await,
                    None => invalid("A parameter is repeated"),
                }
            }
            (&Method::POST, "/oauth/register") => match body(request, MAX_FORM).await {
                Ok(body) => self.register(&body).await,
                Err((status, text)) => plain(status, text),
            },
            (&Method::POST, path @ ("/oauth/authorize" | "/oauth/token" | "/oauth/revoke")) => {
                let form = match body(request, MAX_FORM).await {
                    Ok(body) => parse_form(&body),
                    Err((status, text)) => return plain(status, text),
                };
                let Some(form) = form else {
                    return invalid("A parameter is repeated");
                };
                match path {
                    "/oauth/authorize" => self.decide(form).await,
                    "/oauth/token" => self.token(form).await,
                    _ => self.revoke(form).await,
                }
            }
            _ => plain(StatusCode::NOT_FOUND, "Not found"),
        }
    }

    async fn register(&self, body: &[u8]) -> Reply {
        let request: Value = serde_json::from_slice(body).unwrap_or_default();
        let redirects: Option<Vec<String>> = request["redirect_uris"]
            .as_array()
            .filter(|redirects| (1..=16).contains(&redirects.len()))
            .and_then(|redirects| {
                redirects
                    .iter()
                    .map(|redirect| redirect.as_str().map(str::to_owned))
                    .collect()
            });
        let Some(redirects) = redirects else {
            return invalid("redirect_uris must have 1 to 16 callbacks");
        };
        if let Some(refused) = redirects.iter().find(|uri| !usable_callback(uri)) {
            info!(callback = %refused, "remote agents refused an app's callback");
            return error(
                StatusCode::BAD_REQUEST,
                "invalid_redirect_uri",
                "Callbacks must use HTTPS, or HTTP on this computer",
            );
        }
        let name: String = request["client_name"]
            .as_str()
            .unwrap_or("Unnamed app")
            .chars()
            .filter(|c| !c.is_control())
            .take(100)
            .collect();
        let (stored_name, stored) = (name.clone(), redirects.clone());
        match self
            .stored(move |store| store.register(&stored_name, &stored))
            .await
        {
            Ok(id) => reply_json(
                StatusCode::CREATED,
                &json!({"client_id":id,"client_name":name,"redirect_uris":redirects,
                    "grant_types":["authorization_code","refresh_token"],
                    "response_types":["code"],"token_endpoint_auth_method":"none"}),
            ),
            Err(error) => failed(error),
        }
    }

    /// Show the approval page. Mistakes are shown here instead of being sent
    /// to a callback that has not been checked.
    async fn ask(&self, mut query: Form) -> Reply {
        let client = query.remove("client_id").unwrap_or_default();
        let id = client.clone();
        let app = match self.stored(move |store| store.client(&id)).await {
            Ok(Some(app)) => app,
            Ok(None) => return invalid("Unknown app; connect it again"),
            Err(error) => return failed(error),
        };
        let redirect = query.remove("redirect_uri").unwrap_or_default();
        if !app
            .redirects
            .iter()
            .any(|registered| same_redirect(registered, &redirect))
        {
            return invalid("The callback is not registered");
        }
        let challenge = query.remove("code_challenge").unwrap_or_default();
        let resource = query.get("resource");
        if query.get("response_type").map(String::as_str) != Some("code")
            || query.get("code_challenge_method").map(String::as_str) != Some("S256")
            || challenge.len() != 43
            || resource.is_some_and(|resource| *resource != self.resource())
        {
            return invalid("The login request is not supported");
        }
        let authorization = Authorization {
            created: Instant::now(),
            client,
            client_name: app.name,
            redirect,
            challenge,
            state: query.remove("state"),
            approved_with: None,
        };
        let id = random_token();
        let page = self.page(StatusCode::OK, &authorization, &id, "");
        self.waiting().approvals.insert(id, authorization);
        page
    }

    fn page(&self, status: StatusCode, ask: &Authorization, id: &str, problem: &str) -> Reply {
        let destination = Url::parse(&ask.redirect).expect("the callback was checked");
        let place = if is_loopback(&destination) {
            "an app on the computer you are using now".to_owned()
        } else {
            destination.host_str().unwrap_or("").to_owned()
        };
        let projects: String = self
            .projects
            .iter()
            .map(|project| format!("<li>{}</li>", escape(project)))
            .collect();
        let html = format!(
            r#"<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Connect to Comradex</title><style>
:root{{color-scheme:light dark;--line:light-dark(#e4e4e7,#27272a);--muted:light-dark(#71717a,#a1a1aa);--card:light-dark(#fff,#18181b);--text:light-dark(#09090b,#fafafa)}}
*{{box-sizing:border-box}}body{{margin:0;min-height:100vh;display:grid;place-items:center;padding:1rem;background:light-dark(#fafafa,#09090b);color:var(--text);font:14px/1.5 system-ui,sans-serif}}
main{{width:100%;max-width:26rem;padding:1.5rem;border:1px solid var(--line);border-radius:.75rem;background:var(--card)}}
h1{{margin:0 0 .5rem;font-size:1.125rem}}p,ul{{margin:0 0 1rem}}ul{{padding-left:1.25rem}}li,code{{overflow-wrap:anywhere}}.muted{{color:var(--muted)}}[role=alert]{{color:light-dark(#dc2626,#f87171)}}
label{{display:block;margin-bottom:.375rem;font-weight:500}}input{{width:100%;height:2.25rem;padding:0 .75rem;border:1px solid var(--line);border-radius:.375rem;background:transparent;color:inherit;font:inherit}}
div{{display:flex;gap:.5rem;margin-top:1rem}}button{{flex:1;height:2.25rem;border:1px solid var(--line);border-radius:.375rem;background:transparent;color:inherit;font:inherit;font-weight:500;cursor:pointer}}button.main{{border-color:var(--text);background:var(--text);color:var(--card)}}
</style></head><body><main><h1>Connect to Comradex</h1>
<p>An app calling itself <strong>{name}</strong> wants to {access}.</p><ul>{projects}</ul>
<p class="muted">Access goes to <strong>{place}</strong><br><code>{redirect}</code></p>{problem}
<form method="post" action="{path}/oauth/authorize"><input type="hidden" name="request" value="{id}">
<label for="key">Owner key</label><input id="key" name="key" type="password" required autofocus autocomplete="off">
<p class="muted">If you do not have it, run <code>comradex remote-agents --new-key</code>.</p>
<div><button name="decision" value="deny" formnovalidate>Deny</button><button class="main" name="decision" value="approve">Approve</button></div></form></main></body></html>"#,
            name = escape(&ask.client_name),
            path = self.public.path,
            access = self.access,
            place = escape(&place),
            redirect = escape(&ask.redirect),
        );
        let mut reply = Response::new(Full::from(html));
        *reply.status_mut() = status;
        let headers = reply.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
        // Browsers apply form-action to the callback redirect too.
        let policy = format!(
            "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' {}; frame-ancestors 'none'; base-uri 'none'",
            destination.origin().ascii_serialization()
        );
        if let Ok(policy) = HeaderValue::from_str(&policy) {
            headers.insert(header::CONTENT_SECURITY_POLICY, policy);
        }
        reply
    }

    async fn decide(&self, form: Form) -> Reply {
        let id = form.get("request").map_or("", String::as_str);
        let approve = form.get("decision").map(String::as_str) == Some("approve");
        let key = hash(form.get("key").map_or("", |key| key.trim()));
        let owner = match self.stored(move |store| store.is_owner(&key)).await {
            Ok(owner) => owner,
            Err(error) => {
                warn!(error = %format!("{error:#}"), "remote agents cannot check the owner key");
                return plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Cannot check the owner key",
                );
            }
        };
        let mut waiting = self.waiting();
        let Some(ask) = waiting.approvals.get(id).cloned() else {
            return invalid("This page has expired; connect the app again");
        };
        // Deny is the default for anything but a clear approval. The key is
        // too long to guess, so wrong ones need no limit.
        if approve && !owner {
            return self.page(
                StatusCode::FORBIDDEN,
                &ask,
                id,
                r#"<p role="alert">That is not the owner key.</p>"#,
            );
        }
        waiting.approvals.remove(id);
        let mut to = Url::parse(&ask.redirect).expect("the callback was checked");
        {
            let mut query = to.query_pairs_mut();
            if let Some(state) = &ask.state {
                query.append_pair("state", state);
            }
            query.append_pair("iss", &self.public.to_string());
            if approve {
                info!(app = %ask.client_name, callback = %ask.redirect, "remote agents approved an app");
                let code = random_token();
                query.append_pair("code", &code);
                let created = Instant::now();
                let approved_with = Some(key);
                waiting.codes.insert(
                    code,
                    Authorization {
                        created,
                        approved_with,
                        ..ask
                    },
                );
            } else {
                query.append_pair("error", "access_denied");
            }
        }
        redirect(to.as_str())
    }

    async fn token(&self, form: Form) -> Reply {
        let field = |name: &str| form.get(name).cloned().unwrap_or_default();
        let client = field("client_id");
        if form
            .get("resource")
            .is_some_and(|resource| *resource != self.resource())
        {
            return error(
                StatusCode::BAD_REQUEST,
                "invalid_target",
                "Unknown resource",
            );
        }
        let tokens = match field("grant_type").as_str() {
            "authorization_code" => {
                // One try per code, right or wrong.
                let code = self.waiting().codes.remove(&field("code"));
                let verified = code.filter(|code| {
                    code.client == client
                        && code.redirect == field("redirect_uri")
                        && code.challenge == URL_SAFE_NO_PAD.encode(hash(&field("code_verifier")))
                });
                match verified.and_then(|code| code.approved_with) {
                    Some(key) => self.stored(move |store| store.grant(&client, &key)).await,
                    None => Ok(None),
                }
            }
            "refresh_token" => {
                let token = field("refresh_token");
                self.stored(move |store| store.refresh(&client, &token))
                    .await
            }
            _ => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "unsupported_grant_type",
                    "Use authorization_code or refresh_token",
                );
            }
        };
        match tokens {
            Ok(Some(tokens)) => token_reply(&tokens),
            Ok(None) => error(
                StatusCode::BAD_REQUEST,
                "invalid_grant",
                "The login has expired; connect again",
            ),
            Err(error) => failed(error),
        }
    }

    async fn revoke(&self, form: Form) -> Reply {
        let field = |name: &str| form.get(name).cloned().unwrap_or_default();
        let (client, token) = (field("client_id"), field("token"));
        match self
            .stored(move |store| store.revoke(&client, &token))
            .await
        {
            Ok(()) => plain(StatusCode::OK, ""),
            Err(error) => failed(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_loopback_callbacks_may_change_port() {
        let local = "http://localhost/callback";
        assert!(same_redirect(local, "http://localhost:3118/callback"));
        assert!(!same_redirect(local, "http://localhost:3118/other"));
        assert!(!same_redirect(local, "http://127.0.0.1:3118/callback"));
        assert!(!same_redirect(
            "https://claude.ai/api/mcp/auth_callback",
            "https://claude.ai:444/api/mcp/auth_callback"
        ));
    }

    #[test]
    fn callbacks_use_https_or_this_computer() {
        for usable in [
            "https://claude.ai/api/mcp/auth_callback",
            "https://chatgpt.com/connector_platform_oauth_redirect",
            "http://localhost:3118/callback",
        ] {
            assert!(usable_callback(usable), "{usable}");
        }
        for refused in [
            "http://example.com/callback",
            "https://me@example.com/callback",
            "https://example.com/callback#part",
            "javascript:alert(1)",
            "callback",
        ] {
            assert!(!usable_callback(refused), "{refused}");
        }
    }

    #[test]
    fn repeated_parameters_are_refused() {
        assert!(parse_form(b"a=1&b=2").is_some());
        assert!(parse_form(b"a=1&a=2").is_none());
    }
}
