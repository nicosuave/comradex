//! A Sign in with ChatGPT connection owned by Comradex.
use std::{
    convert::Infallible,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use aws_lc_rs::signature::{RSA_PKCS1_2048_8192_SHA256, RsaPublicKeyComponents};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::Incoming,
    header::{AUTHORIZATION, CONTENT_TYPE, HOST},
    server::conn::http1,
    service::service_fn,
};
use hyper_rustls::HttpsConnector;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioIo},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::{net::TcpListener, sync::oneshot, time::timeout};
use url::{Url, form_urlencoded};

use crate::{auth::atomic_write_auth, auth_lock::HomeAuthLock, transport::public_https_connector};

const ISSUER: &str = "https://auth.openai.com";
const RESOURCE: &str = "https://api.openai.com/v1";
const CALLBACK_PATH: &str = "/auth/callback";
const PLAN_SCOPE: &str = "chatgpt.tokens.use.direct";
const SCOPES: &str =
    "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct";
const CONTROL_TIMEOUT: Duration = Duration::from_secs(20);
const SIGN_IN_TIMEOUT: Duration = Duration::from_secs(180);
const MAX_CONTROL_BYTES: usize = 4 * 1024 * 1024;
const LIMIT_BACKOFF: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct ChatGptPlan {
    client: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
    root: PathBuf,
    profile: String,
    issuer: String,
    resource: String,
    paused_until: Arc<Mutex<Option<Instant>>>,
}

#[derive(Serialize, Deserialize)]
struct Registration {
    client_id: String,
    subject: String,
    email: String,
    tokens: Option<Tokens>,
}

#[derive(Serialize, Deserialize)]
struct Tokens {
    access: String,
    refresh: Option<String>,
    identity: String,
    scope: String,
    expires_at: u64,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    refresh_token: Option<String>,
    id_token: Option<String>,
    scope: Option<String>,
    expires_in: u64,
    token_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanStatus {
    pub email: String,
    pub signed_in: bool,
    pub plan_enabled: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum ConnectionError {
    #[error("sign in with comradex account plan-login")]
    SignInRequired,
    #[error("enable ChatGPT plan usage with comradex account plan-login --consent")]
    ConsentRequired,
    #[error("ChatGPT plan requests are temporarily paused after a usage limit")]
    UsagePaused,
}

#[derive(Debug, Deserialize)]
pub struct PlanModel {
    pub slug: String,
    pub display_name: String,
    visibility: String,
}

struct Authorization {
    verifier: String,
    state: String,
    nonce: String,
    callback: String,
}

impl ChatGptPlan {
    pub fn new(state_dir: &Path, profile: &str) -> Result<Self> {
        ensure!(valid_profile(profile), "invalid ChatGPT plan profile name");
        Ok(Self {
            client: Client::builder(TokioExecutor::new()).build(public_https_connector()?),
            root: state_dir.join("chatgpt-plan"),
            profile: profile.to_owned(),
            issuer: ISSUER.into(),
            resource: RESOURCE.into(),
            paused_until: Arc::new(Mutex::new(None)),
        })
    }

    #[cfg(test)]
    pub(crate) fn fixture(state_dir: &Path, profile: &str, origin: &str) -> Self {
        let mut plan = Self::new(state_dir, profile).unwrap();
        plan.issuer = origin.into();
        plan.resource = format!("{origin}/v1");
        plan
    }

    fn profile_dir(&self) -> PathBuf {
        self.root.join(&self.profile)
    }

    fn load(&self) -> Result<Option<Registration>> {
        read_private(&self.profile_dir().join("connection.json"))
    }

    fn save(&self, registration: &Registration) -> Result<()> {
        write_private(&self.profile_dir().join("connection.json"), registration)
    }

    pub fn status(&self) -> Result<Option<PlanStatus>> {
        Ok(self.load()?.as_ref().map(plan_status))
    }

    async fn host_id(&self) -> Result<String> {
        let _guard = HomeAuthLock::acquire_async(&self.root).await?;
        let path = self.root.join("host-id.json");
        if let Some(host) = read_private(&path)? {
            return Ok(host);
        }
        let host = format!("urn:uuid:{}", uuid::Uuid::new_v4());
        write_private(&path, &host)?;
        Ok(host)
    }

    /// Opens the real authorization URL through the caller's system browser.
    /// Credentials are committed only after the provider's ID token is verified.
    pub async fn login(
        &self,
        consent: bool,
        open_browser: impl FnOnce(Url) -> Result<()>,
    ) -> Result<PlanStatus> {
        let _sign_in = HomeAuthLock::try_acquire(&self.profile_dir().join("sign-in"))?
            .context("another sign-in or sign-out is already active for this profile")?;
        let saved = self.load()?;
        let host = self.host_id().await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let authorization = Authorization {
            verifier: random_string(),
            state: random_string(),
            nonce: random_string(),
            callback: format!("http://{}{CALLBACK_PATH}", listener.local_addr()?),
        };
        let authorize_url = authorization.url(self, &host, saved.as_ref(), consent)?;
        open_browser(authorize_url)?;
        let (code, client_id) = timeout(
            SIGN_IN_TIMEOUT,
            authorization.receive(
                &listener,
                saved.as_ref().map(|entry| entry.client_id.as_str()),
            ),
        )
        .await
        .context("ChatGPT sign-in timed out")??;

        let tokens = self
            .exchange(&[
                ("grant_type", "authorization_code"),
                ("client_id", &client_id),
                ("code", &code),
                ("code_verifier", &authorization.verifier),
                ("redirect_uri", &authorization.callback),
                ("resource", &self.resource),
            ])
            .await?;
        let id_token = tokens
            .id_token
            .as_deref()
            .context("OpenAI returned no ID token")?;
        let jwks = self.fetch_jwks().await?;
        let claims = verify_identity(
            id_token,
            &jwks,
            &self.issuer,
            &client_id,
            &authorization.nonce,
        )?;
        if let Some(saved) = saved {
            ensure!(
                saved.subject == claims.sub,
                "ChatGPT returned a different account"
            );
        }
        let email = claims
            .email
            .context("OpenAI returned no email for this account")?;
        let registration = Registration {
            client_id,
            subject: claims.sub,
            email,
            tokens: Some(tokens.into_tokens(None)?),
        };
        let _write = HomeAuthLock::acquire_async(&self.profile_dir()).await?;
        self.save(&registration)?;
        Ok(plan_status(&registration))
    }

    /// Returns whether the provider confirmed remote revocation.
    pub async fn logout(&self) -> Result<bool> {
        let _sign_in = HomeAuthLock::try_acquire(&self.profile_dir().join("sign-in"))?
            .context("another sign-in or sign-out is already active for this profile")?;
        let _write = HomeAuthLock::acquire_async(&self.profile_dir()).await?;
        let Some(mut registration) = self.load()? else {
            return Ok(true);
        };
        let Some(tokens) = registration.tokens.take() else {
            return Ok(true);
        };
        let mut revoked = tokens.refresh.is_none();
        if let Some(refresh) = &tokens.refresh {
            let form = [
                ("token", refresh.as_str()),
                ("token_type_hint", "refresh_token"),
                ("client_id", &registration.client_id),
            ];
            for attempt in 0..2 {
                match self.form_request("revoke", &form).await {
                    Ok(response) if response.status() == StatusCode::OK => {
                        revoked = true;
                        break;
                    }
                    Ok(response) if !response.status().is_server_error() => break,
                    _ if attempt == 0 => tokio::time::sleep(Duration::from_millis(300)).await,
                    _ => break,
                }
            }
        }
        self.save(&registration)?;
        Ok(revoked)
    }

    pub async fn models(&self) -> Result<Vec<PlanModel>> {
        #[derive(Deserialize)]
        struct Catalog {
            models: Vec<PlanModel>,
        }
        let token = self.access_token().await?;
        let request = Request::get(format!("{}/models", self.resource))
            .header(AUTHORIZATION, bearer(&token)?)
            .body(Full::default())?;
        let response = self.send(request, CONTROL_TIMEOUT).await?;
        let status = response.status();
        ensure!(
            status.is_success(),
            "OpenAI model discovery returned HTTP {status}"
        );
        let catalog: Catalog = control_json(response).await?;
        Ok(catalog
            .models
            .into_iter()
            .filter(|model| model.visibility == "list")
            .collect())
    }

    pub async fn responses(
        &self,
        body: Bytes,
        response_timeout: Duration,
    ) -> Result<Response<Incoming>> {
        if self
            .paused_until
            .lock()
            .unwrap()
            .is_some_and(|until| until > Instant::now())
        {
            return Err(ConnectionError::UsagePaused.into());
        }
        let token = self.access_token().await?;
        let request = Request::post(format!("{}/responses", self.resource))
            .header(AUTHORIZATION, bearer(&token)?)
            .header(CONTENT_TYPE, "application/json")
            .header("accept", "text/event-stream")
            .body(Full::new(body))?;
        self.send(request, response_timeout).await
    }

    pub(crate) fn pause_inference(&self, retry_after: Option<Duration>) {
        // A missing Retry-After conveys no reset time. Back off locally so clients
        // that retry immediately do not continue sending requests to OpenAI.
        let interval = retry_after
            .unwrap_or(LIMIT_BACKOFF)
            .max(Duration::from_secs(1));
        let until = Instant::now()
            .checked_add(interval)
            .unwrap_or_else(|| Instant::now() + LIMIT_BACKOFF);
        let mut paused = self.paused_until.lock().unwrap();
        *paused = Some(paused.map_or(until, |previous| previous.max(until)));
    }

    async fn access_token(&self) -> Result<String> {
        let lock = HomeAuthLock::acquire_async(&self.profile_dir()).await?;
        let tokens = active_tokens(self.load()?)?;
        if tokens.expires_at > unix_now().saturating_add(60) {
            return Ok(tokens.access);
        }
        drop(lock);
        // Once a rotating refresh starts, finish saving it even if a downstream
        // client drops the HTTP request that caused the refresh.
        let plan = self.clone();
        tokio::spawn(async move { plan.refresh().await }).await?
    }

    async fn refresh(&self) -> Result<String> {
        let _write = HomeAuthLock::acquire_async(&self.profile_dir()).await?;
        let mut registration = self.load()?.ok_or(ConnectionError::SignInRequired)?;
        let tokens = registration
            .tokens
            .as_ref()
            .ok_or(ConnectionError::SignInRequired)?;
        ensure_scope(tokens)?;
        if tokens.expires_at > unix_now().saturating_add(60) {
            return Ok(tokens.access.clone());
        }
        let refresh = tokens
            .refresh
            .as_deref()
            .ok_or(ConnectionError::SignInRequired)?;
        let result = self
            .exchange(&[
                ("grant_type", "refresh_token"),
                ("client_id", &registration.client_id),
                ("refresh_token", refresh),
                ("resource", &self.resource),
            ])
            .await;
        let renewed = match result {
            Ok(response) => response.into_tokens(Some(tokens))?,
            Err(error)
                if error
                    .downcast_ref::<OAuthError>()
                    .is_some_and(OAuthError::expired) =>
            {
                registration.tokens = None;
                self.save(&registration)?;
                return Err(ConnectionError::SignInRequired.into());
            }
            Err(error) => return Err(error),
        };
        registration.tokens = Some(renewed);
        self.save(&registration)?;
        Ok(active_tokens(Some(registration))?.access)
    }

    async fn fetch_jwks(&self) -> Result<Jwks> {
        let request =
            Request::get(format!("{}/.well-known/jwks.json", self.issuer)).body(Full::default())?;
        let response = self.send(request, CONTROL_TIMEOUT).await?;
        ensure!(
            response.status().is_success(),
            "OpenAI signing keys are unavailable"
        );
        control_json(response).await
    }

    async fn exchange(&self, form: &[(&str, &str)]) -> Result<TokenResponse> {
        let response = self.form_request("token", form).await?;
        let status = response.status();
        if status != StatusCode::OK {
            let body = control_json::<Value>(response).await.unwrap_or_default();
            let code = body["error"]
                .as_str()
                .or_else(|| body["error"]["code"].as_str());
            return Err(OAuthError {
                status,
                code: known_oauth_error(code),
            }
            .into());
        }
        control_json(response).await
    }

    async fn form_request(
        &self,
        endpoint: &str,
        form: &[(&str, &str)],
    ) -> Result<Response<Incoming>> {
        let body = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(form)
            .finish();
        let request = Request::post(format!("{}/api/accounts/oauth/{endpoint}", self.issuer))
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Full::new(Bytes::from(body)))?;
        self.send(request, CONTROL_TIMEOUT).await
    }

    async fn send(
        &self,
        mut request: Request<Full<Bytes>>,
        duration: Duration,
    ) -> Result<Response<Incoming>> {
        request.headers_mut().insert(
            hyper::header::USER_AGENT,
            hyper::header::HeaderValue::from_static(concat!(
                "Comradex/",
                env!("CARGO_PKG_VERSION")
            )),
        );
        timeout(duration, self.client.request(request))
            .await
            .context("OpenAI did not respond before the deadline")?
            .context("request to OpenAI failed")
    }
}

fn plan_status(registration: &Registration) -> PlanStatus {
    PlanStatus {
        email: registration.email.clone(),
        signed_in: registration.tokens.is_some(),
        plan_enabled: registration
            .tokens
            .as_ref()
            .is_some_and(|tokens| ensure_scope(tokens).is_ok()),
    }
}

fn active_tokens(registration: Option<Registration>) -> Result<Tokens> {
    let tokens = registration
        .and_then(|value| value.tokens)
        .ok_or(ConnectionError::SignInRequired)?;
    ensure_scope(&tokens)?;
    Ok(tokens)
}

fn ensure_scope(tokens: &Tokens) -> Result<()> {
    if tokens
        .scope
        .split_ascii_whitespace()
        .any(|scope| scope == PLAN_SCOPE)
    {
        return Ok(());
    }
    Err(ConnectionError::ConsentRequired.into())
}

impl TokenResponse {
    fn into_tokens(self, previous: Option<&Tokens>) -> Result<Tokens> {
        bearer(&self.access_token)?;
        ensure!(
            self.token_type.eq_ignore_ascii_case("bearer")
                && !self.access_token.is_empty()
                && self.expires_in > 0,
            "OpenAI returned invalid token metadata"
        );
        let identity = previous
            .map(|tokens| tokens.identity.clone())
            .or(self.id_token)
            .context("OpenAI returned no ID token")?;
        if previous
            .and_then(|tokens| tokens.refresh.as_ref())
            .is_some()
        {
            ensure!(
                self.refresh_token
                    .as_ref()
                    .is_some_and(|value| !value.is_empty()),
                "OpenAI returned no replacement refresh token"
            );
        }
        Ok(Tokens {
            access: self.access_token,
            refresh: self.refresh_token.filter(|token| !token.is_empty()),
            scope: self
                .scope
                .or_else(|| previous.map(|tokens| tokens.scope.clone()))
                .unwrap_or_default(),
            identity,
            expires_at: unix_now().saturating_add(self.expires_in),
        })
    }
}

#[derive(Debug, thiserror::Error)]
#[error("OpenAI OAuth returned HTTP {status} ({code})")]
struct OAuthError {
    status: StatusCode,
    code: &'static str,
}

impl OAuthError {
    fn expired(&self) -> bool {
        matches!(
            self.status,
            StatusCode::BAD_REQUEST | StatusCode::UNAUTHORIZED
        ) && matches!(
            self.code,
            "invalid_grant"
                | "invalid_refresh_token"
                | "token_expired"
                | "refresh_token_expired"
                | "refresh_token_invalidated"
                | "refresh_token_reused"
        )
    }
}

fn known_oauth_error(code: Option<&str>) -> &'static str {
    const KNOWN: &[&str] = &[
        "invalid_grant",
        "invalid_client",
        "invalid_refresh_token",
        "token_expired",
        "refresh_token_expired",
        "refresh_token_invalidated",
        "refresh_token_reused",
    ];
    KNOWN
        .iter()
        .copied()
        .find(|known| Some(*known) == code)
        .unwrap_or("unrecognized_error")
}

impl Authorization {
    fn url(
        &self,
        plan: &ChatGptPlan,
        host: &str,
        saved: Option<&Registration>,
        consent: bool,
    ) -> Result<Url> {
        let mut url = Url::parse(&format!("{}/api/accounts/authorize", plan.issuer))?;
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(self.verifier.as_bytes()));
        {
            let mut params = url.query_pairs_mut();
            params.extend_pairs([
                (
                    "client_id",
                    saved.map_or("dynamic_agent_client", |entry| &entry.client_id),
                ),
                ("ext_agent_host_id", host),
                ("response_type", "code"),
                ("redirect_uri", &self.callback),
                ("scope", SCOPES),
                ("resource", &plan.resource),
                ("state", &self.state),
                ("nonce", &self.nonce),
                ("code_challenge_method", "S256"),
                ("code_challenge", &challenge),
            ]);
            if let Some(entry) = saved {
                if let Some(tokens) = &entry.tokens {
                    params.append_pair("id_token_hint", &tokens.identity);
                }
                if consent {
                    params.append_pair("prompt", "consent");
                }
            } else {
                params.append_pair("agent_name_hint", "Comradex");
            }
        }
        Ok(url)
    }

    async fn receive(
        &self,
        listener: &TcpListener,
        registered: Option<&str>,
    ) -> Result<(String, String)> {
        let host = listener.local_addr()?.to_string();
        loop {
            let (stream, _) = listener.accept().await?;
            let (sender, receiver) = oneshot::channel();
            let sender = std::sync::Mutex::new(Some(sender));
            let service = service_fn(|request: Request<Incoming>| {
                let result = self.callback(&request, &host, registered);
                let response = if let Some(result) = result {
                    if let Some(sender) = sender.lock().unwrap().take() {
                        let _ = sender.send(result);
                    }
                    callback_page(StatusCode::OK, "Return to Comradex to finish signing in.")
                } else {
                    callback_page(
                        StatusCode::BAD_REQUEST,
                        "This is not the active ChatGPT sign-in callback.",
                    )
                };
                std::future::ready(Ok::<_, Infallible>(response))
            });
            let _ = timeout(
                Duration::from_secs(3),
                http1::Builder::new()
                    .keep_alive(false)
                    .serve_connection(TokioIo::new(stream), service),
            )
            .await;
            drop(sender);
            if let Ok(result) = receiver.await {
                return result;
            }
        }
    }

    fn callback(
        &self,
        request: &Request<Incoming>,
        host: &str,
        registered: Option<&str>,
    ) -> Option<Result<(String, String)>> {
        if request.method() != Method::GET
            || request.uri().path() != CALLBACK_PATH
            || request
                .headers()
                .get(HOST)
                .and_then(|value| value.to_str().ok())
                != Some(host)
        {
            return None;
        }
        let query = request.uri().query()?;
        let mut params = std::collections::HashMap::new();
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            if params.insert(key, value).is_some() {
                return None;
            }
        }
        if params.get("state")?.as_ref() != self.state {
            return None;
        }
        Some((|| {
            if params.contains_key("error") {
                bail!("ChatGPT sign-in was declined or cancelled");
            }
            let code = params
                .get("code")
                .filter(|code| !code.is_empty())
                .context("missing authorization code")?;
            let provided = params.get("client_id").map(|id| id.as_ref());
            let client_id = match (registered, provided) {
                (Some(expected), Some(returned)) if expected != returned => {
                    bail!("OpenAI returned a different registration");
                }
                (Some(expected), _) => expected,
                (None, Some(id)) if !id.is_empty() && id != "dynamic_agent_client" => id,
                _ => bail!("OpenAI returned no registered client ID"),
            };
            Ok((code.to_string(), client_id.to_owned()))
        })())
    }
}

fn callback_page(status: StatusCode, message: &'static str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .header("cache-control", "no-store")
        .header("referrer-policy", "no-referrer")
        .body(Full::new(Bytes::from_static(message.as_bytes())))
        .expect("static sign-in callback response")
}

#[derive(Deserialize)]
struct Jwks {
    keys: Vec<Jwk>,
}

#[derive(Deserialize)]
struct Jwk {
    kid: String,
    kty: String,
    #[serde(default)]
    alg: Option<String>,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    e: Option<String>,
}

#[derive(Deserialize)]
struct Claims {
    iss: String,
    #[serde(deserialize_with = "audiences")]
    aud: Vec<String>,
    #[serde(default)]
    azp: Option<String>,
    sub: String,
    email: Option<String>,
    nonce: String,
    exp: u64,
}

fn audiences<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Audiences {
        One(String),
        Many(Vec<String>),
    }
    Ok(match Audiences::deserialize(deserializer)? {
        Audiences::One(value) => vec![value],
        Audiences::Many(values) => values,
    })
}

fn verify_identity(
    token: &str,
    jwks: &Jwks,
    issuer: &str,
    client_id: &str,
    nonce: &str,
) -> Result<Claims> {
    let (signed, signature) = token
        .rsplit_once('.')
        .context("invalid OpenAI ID token format")?;
    let (header, claims) = signed
        .split_once('.')
        .context("invalid OpenAI ID token format")?;
    let header = decode_segment::<Value>(header)?;
    ensure!(
        header["alg"] == "RS256",
        "unexpected OpenAI ID token signing algorithm"
    );
    let kid = header["kid"]
        .as_str()
        .context("missing OpenAI ID token key ID")?;
    let key = jwks
        .keys
        .iter()
        .find(|key| {
            key.kid == kid
                && key.kty == "RSA"
                && key.alg.as_deref().is_none_or(|alg| alg == "RS256")
        })
        .context("OpenAI ID token signing key is unavailable")?;
    let n = decode_base64(
        key.n
            .as_deref()
            .context("OpenAI signing key has no modulus")?,
    )?;
    let e = decode_base64(
        key.e
            .as_deref()
            .context("OpenAI signing key has no exponent")?,
    )?;
    RsaPublicKeyComponents { n, e }
        .verify(
            &RSA_PKCS1_2048_8192_SHA256,
            signed.as_bytes(),
            &decode_base64(signature)?,
        )
        .map_err(|_| anyhow::anyhow!("OpenAI ID token signature did not verify"))?;
    let claims = decode_segment::<Claims>(claims)?;
    ensure!(
        claims.iss == issuer
            && claims.aud.iter().any(|aud| aud == client_id)
            && claims.azp.as_deref().is_none_or(|party| party == client_id)
            && (claims.aud.len() == 1 || claims.azp.as_deref() == Some(client_id))
            && claims.nonce == nonce
            && claims.exp > unix_now()
            && !claims.sub.is_empty(),
        "OpenAI ID token did not match this sign-in"
    );
    Ok(claims)
}

fn decode_base64(value: &str) -> Result<Vec<u8>> {
    URL_SAFE_NO_PAD
        .decode(value)
        .context("invalid base64 in OpenAI ID token")
}

fn decode_segment<T: DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_slice(&decode_base64(value)?)
        .map_err(|_| anyhow::anyhow!("invalid JSON in OpenAI ID token"))
}

fn bearer(value: &str) -> Result<hyper::header::HeaderValue> {
    let mut header = hyper::header::HeaderValue::from_str(&format!("Bearer {value}"))
        .context("OpenAI returned an invalid access token")?;
    header.set_sensitive(true);
    Ok(header)
}

async fn control_json<T: DeserializeOwned>(response: Response<Incoming>) -> Result<T> {
    let body = timeout(
        CONTROL_TIMEOUT,
        Limited::new(response.into_body(), MAX_CONTROL_BYTES).collect(),
    )
    .await
    .context("OpenAI response body timed out")?
    .map_err(|_| anyhow::anyhow!("could not read a bounded OpenAI response"))?
    .to_bytes();
    serde_json::from_slice(&body).map_err(|_| anyhow::anyhow!("OpenAI returned an invalid reply"))
}

fn read_private<T: DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| anyhow::anyhow!("invalid ChatGPT plan record {}", path.display())),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("read {}", path.display())),
    }
}

fn write_private<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    atomic_write_auth(path, &serde_json::to_vec(value)?)
}

pub(crate) fn valid_profile(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn random_string() -> String {
    URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>())
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
pub(crate) mod tests;
