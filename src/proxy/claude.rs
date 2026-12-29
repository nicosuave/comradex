use super::{
    App, DirectAccountLease, HttpClient, error_response, headers,
    replay_body::{ProxyBody, ReplayBody, bytes_body},
};
use crate::{
    claude::{auth, quota, refusal, wire},
    config::{AccountConfig, Config, ListenerConfig},
    state::Stats,
};
use anyhow::{Context as _, Result};
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Body, Frame, Incoming, SizeHint},
};
use std::{
    collections::{HashMap, HashSet},
    pin::Pin,
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::{Mutex, OwnedSemaphorePermit};
mod maintenance;

#[cfg(not(test))]
const RESPONSE_BODY_IDLE_TIMEOUT: Duration = super::HTTP_RESPONSE_BODY_IDLE_TIMEOUT;
#[cfg(test)]
const RESPONSE_BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(2);

pub(super) struct Claude {
    auth: auth::Resolver,
    client: HttpClient,
    upstream: String,
    usage_url: String,
    /// Per-account usage poll cooldown: (retry at, current throttle delay).
    usage_backoff: Mutex<HashMap<String, (u64, u64)>>,
    reporting_usage: Mutex<HashMap<String, ReportingUsage>>,
    activation: Mutex<Result<crate::claude::maintenance::ActivationLedger>>,
    sessions: Mutex<HashMap<String, Weak<Session>>>,
}
struct ReportingUsage {
    owner: crate::auth::QuotaOwner,
    value: serde_json::Map<String, serde_json::Value>,
}
#[derive(Default)]
struct Session {
    gate: Mutex<()>,
    active: AtomicUsize,
}
impl Claude {
    pub fn new(config: &Config) -> Result<Self> {
        let client =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .build(crate::transport::claude_http_connector()?);
        Ok(Self {
            auth: auth::Resolver::new(config),
            client,
            upstream: crate::claude::UPSTREAM.into(),
            usage_url: format!("{}/api/oauth/usage", crate::claude::UPSTREAM),
            usage_backoff: Mutex::new(HashMap::new()),
            reporting_usage: Mutex::new(HashMap::new()),
            activation: Mutex::new(crate::claude::maintenance::ActivationLedger::open(
                config
                    .proxy
                    .state_dir
                    .as_deref()
                    .unwrap_or(std::path::Path::new("."))
                    .join("claude-activation.json"),
            )),
            sessions: Mutex::new(HashMap::new()),
        })
    }
    async fn session(&self, key: &str) -> Arc<Session> {
        let mut sessions = self.sessions.lock().await;
        sessions.retain(|_, s| s.strong_count() > 0);
        if let Some(session) = sessions.get(key).and_then(Weak::upgrade) {
            return session;
        }
        let session = Arc::new(Session::default());
        sessions.insert(key.into(), Arc::downgrade(&session));
        session
    }
}

impl App {
    pub(super) async fn observe_claude_reporting_usage(
        &self,
        account: &str,
        owner: crate::auth::QuotaOwner,
        bytes: &[u8],
    ) {
        let value = crate::claude::maintenance::parse_reporting_usage(bytes);
        let mut observations = self.claude.reporting_usage.lock().await;
        if let Some(value) = value {
            observations.insert(account.into(), ReportingUsage { owner, value });
        } else {
            observations.remove(account);
        }
    }

    pub(crate) async fn claude_reporting_usage(
        &self,
        account: &str,
    ) -> Option<serde_json::Map<String, serde_json::Value>> {
        let AccountConfig::ClaudeHome { path } = &self.config.accounts[account] else {
            return None;
        };
        let path = path.clone();
        let current = tokio::task::spawn_blocking(move || auth::read(&path))
            .await
            .ok()?
            .ok()?;
        self.claude
            .reporting_usage
            .lock()
            .await
            .get(account)
            .filter(|observation| observation.owner == current.owner())
            .map(|observation| observation.value.clone())
    }

    pub(super) async fn handle_claude(
        &self,
        request: Request<Incoming>,
        listener: &ListenerConfig,
    ) -> Result<Response<ProxyBody>> {
        let root = format!("/{}/", self.config.proxy.installation_secret);
        let Some(path) = request.uri().path().strip_prefix(&root) else {
            return Ok(error_response(
                StatusCode::NOT_FOUND,
                "not_found",
                "unknown proxy path",
            ));
        };
        let path = format!("/{path}");
        let post = *request.method() == Method::POST;
        let count = post && path == "/v1/messages/count_tokens";
        let message = post && path == "/v1/messages";
        let permit = match self.http_slots.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                return Ok(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "at_capacity",
                    "HTTP request limit reached",
                ));
            }
        };
        let admission = Admission::new(self.stats.clone(), permit);
        // Comradex never rejects a request Anthropic might accept. Inference it can place on a
        // pooled account is routed; everything else goes upstream exactly as the client sent it.
        if !message && !count {
            if path == "/v1/models"
                && matches!(*request.method(), Method::GET | Method::HEAD)
                && wire::unpoolable_headers(request.headers()).is_none()
                && let Some(account) = &self.config.pools[&listener.pool].models_account
            {
                return self
                    .claude_models(request, admission, &listener.pool, account, &path)
                    .await;
            }
            tracing::debug!(%path, "forwarding Claude request without pooling");
            return self.claude_passthrough(request, admission).await;
        }
        if let Some(reason) = wire::unpoolable_headers(request.headers()) {
            tracing::warn!(reason, "forwarding Claude inference without pooling");
            return self.claude_passthrough(request, admission).await;
        }
        let (parts, incoming) = request.into_parts();
        let mut replay = match ReplayBody::read_encoded(
            incoming,
            false,
            self.config.proxy.replay_memory_bytes,
            self.config.proxy.max_request_bytes,
            self.config.proxy.max_spool_bytes,
            self.stats.clone(),
        )
        .await
        {
            Ok(body) => body,
            Err(_) => {
                return Ok(error_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "invalid_body",
                    "request body unavailable or exceeds relay capacity",
                ));
            }
        };
        // Retain the reservation while materializing and forwarding the original request.
        let body = replay.body(0)?.collect().await?.to_bytes();
        let native = match wire::inspect(&parts.headers, &body, count) {
            Ok(native) => native,
            Err(error) => {
                // Check names only; the request's headers and body are not logged.
                tracing::warn!(%error, "forwarding Claude inference without pooling");
                let request = Request::from_parts(parts, bytes_body(body));
                return self.claude_passthrough(request, admission).await;
            }
        };
        let routing_id = format!("claude:{}:{}", listener.pool, native.session);
        let session = self.claude.session(&routing_id).await;
        let _gate = tokio::time::timeout(Duration::from_secs(30), session.gate.lock())
            .await
            .context("Claude session admission timed out")?;
        let key = self.router.affinity.key(&routing_id);
        let pool = &self.config.pools[&listener.pool];
        let binding = self.router.affinity.get(&key).await;
        let session_route = self
            .router
            .affinity
            .session_route(
                "claude",
                &listener.pool,
                std::slice::from_ref(&native.session),
            )
            .await?;
        let placement_key = session_route.placement.as_ref().unwrap_or(&key);
        let placement_binding = if session_route.overridden() {
            self.router.affinity.get(placement_key).await
        } else {
            binding.clone()
        };
        // The session binding places portable work. Account-owned context follows the account
        // that served its conversation, which a helper sharing the session cannot move.
        let conversation_key = self.router.affinity.key(&format!(
            "claude-conversation:{routing_id}:{}",
            native.conversation
        ));
        let conversation = self.router.affinity.get(&conversation_key).await;
        let account_bound = native.portability == wire::Portability::Account;
        let hard = account_bound
            || (native.portability != wire::Portability::Portable && !session_route.overridden())
            || session.active.load(Ordering::Acquire) > 0;
        let pinned = pool.model_accounts.get(&native.model).cloned();
        let identity_owner = |device: bool| {
            pool.members
                .iter()
                .find(|name| match &self.config.accounts[*name] {
                    AccountConfig::ClaudeInbound => true,
                    AccountConfig::ClaudeHome { path } => auth::read(path).is_ok_and(|c| {
                        c.account_uuid == native.account
                            && (!device || c.device_id == native.device)
                    }),
                    _ => false,
                })
                .cloned()
        };
        let owner = if !native.rewritable {
            // Only an account whose identity already matches can serve this unchanged, and a
            // model pin naming another account cannot.
            // The same goes for an explicit session assignment to another account.
            let Some(owner) = identity_owner(true).filter(|owner| {
                pinned.as_ref().is_none_or(|pin| pin == owner)
                    && session_route.assigned.as_ref().is_none_or(|a| a == owner)
            }) else {
                tracing::warn!(
                    "forwarding Claude inference without pooling: identity cannot be rewritten"
                );
                let request = Request::from_parts(parts, bytes_body(body));
                return self.claude_passthrough(request, admission).await;
            };
            Some(owner)
        } else if hard {
            conversation
                .clone()
                .or(binding.clone())
                .map(|b| b.account_id)
                .or_else(|| identity_owner(false))
        } else {
            None
        };
        if account_bound && owner.is_none() {
            return Ok(error_response(
                StatusCode::CONFLICT,
                "claude_owner_required",
                "account-owned Claude context requires its original account",
            ));
        }
        if owner
            .as_ref()
            .zip(pinned.as_ref())
            .is_some_and(|(a, b)| a != b)
        {
            return Ok(error_response(
                StatusCode::CONFLICT,
                "claude_pin_conflict",
                "model pin conflicts with conversation ownership",
            ));
        }
        if let Err(error) = session_route.check_owner(owner.as_deref().or(pinned.as_deref())) {
            return Ok(error_response(
                StatusCode::CONFLICT,
                "session_owner_conflict",
                &error.to_string(),
            ));
        }
        // Thinking, compaction, and overlapping generations stay with their owner until it
        // exhausts its included quota, its subscription is refused, or its sign-in ends, then
        // move instead of stopping. The new account becomes the owner, so the conversation does
        // not return when the old account recovers.
        let movable = native.rewritable
            && !account_bound
            && pinned.is_none()
            && session_route.assigned.is_none();
        let mut exact = session_route.assigned.clone().or(owner).or(pinned);
        // An assignment, owner, or pin is a routing decision that must not silently fall back.
        let freely_placed = exact.is_none();
        let mut moved_from = None;
        let mut remaining = pool.clone();
        let mut last_rejection = None;
        let mut last_refusal = None;
        let mut refused_accounts = HashSet::new();
        let mut attempted_identities = HashSet::new();
        let mut try_binding = true;
        for _ in 0..pool.members.len() {
            if movable
                && let Some(account) = exact.clone()
                && self.router.out_of_service(&account).await
            {
                remaining.members.retain(|name| name != &account);
                exact = None;
                moved_from = Some(account);
            }
            let selection = if let Some(account) = &exact {
                self.router.select_exact(&remaining, account).await
            } else {
                let bound = match placement_binding
                    .as_ref()
                    .filter(|_| std::mem::take(&mut try_binding))
                {
                    Some(binding) => {
                        let selected = self
                            .router
                            .select_exact(&remaining, &binding.account_id)
                            .await;
                        if selected.is_none()
                            && movable
                            && self.router.out_of_service(&binding.account_id).await
                        {
                            moved_from = Some(binding.account_id.clone());
                        }
                        selected
                    }
                    None => None,
                };
                match bound {
                    Some(selection) => Some(selection),
                    None => {
                        self.router
                            .select(&listener.pool, &remaining, None, None)
                            .await
                    }
                }
            };
            let Some(selected) = selection else { break };
            let account = selected.account_id.clone();
            remaining.members.retain(|name| name != &account);
            let credentials = match &self.config.accounts[&account] {
                AccountConfig::ClaudeHome { path } => {
                    match self.claude.auth.resolve(path, None).await {
                        Ok(credentials) => Some(credentials),
                        Err(_) => {
                            // Movable work leaves an account whose sign-in has ended. An
                            // exact account is no longer a candidate, so other work stops.
                            if self.claude.auth.needs_login(path).await {
                                self.router.reauth_required(&account).await;
                                self.router.forget_session(&key, &account).await;
                                if binding.as_ref().is_some_and(|b| b.account_id == account) {
                                    moved_from = Some(account);
                                }
                            } else {
                                self.router.soft_failure(&account).await;
                            }
                            continue;
                        }
                    }
                }
                AccountConfig::ClaudeInbound => None,
                _ => unreachable!("validated provider pool"),
            };
            let identity = credentials
                .as_ref()
                .map(|c| format!("{}:{}", c.organization_uuid, c.account_uuid))
                .unwrap_or_else(|| native.account.clone());
            // Aliases of the same subscription do not provide additional quota.
            let quota_identity = credentials
                .as_ref()
                .map(|c| c.account_uuid.as_str())
                .unwrap_or(&native.account);
            if !attempted_identities.insert(quota_identity.to_owned()) {
                continue;
            }
            let identity_key = self.router.affinity.key(&format!(
                "claude-credential:{routing_id}:{account}:{identity}"
            ));
            if account_bound
                && credentials
                    .as_ref()
                    .is_some_and(|c| binding.is_some() || c.account_uuid != native.account)
                && self.router.affinity.get(&identity_key).await.is_none()
            {
                return Ok(error_response(
                    StatusCode::CONFLICT,
                    "claude_identity_changed",
                    "account-owned context cannot move to a different credential identity",
                ));
            }
            self.router
                .validate_selection(&selected, &listener.pool, pool)
                .await
                .map_err(|_| anyhow::anyhow!("Claude selection changed before dispatch"))?;
            let sent = match &credentials {
                Some(credentials) => {
                    match wire::rewrite(&body, &credentials.account_uuid, &credentials.device_id) {
                        Ok(body) => Bytes::from(body),
                        Err(_) => {
                            // Normally caught by the pre-routing probe; still never block.
                            tracing::warn!(
                                "forwarding Claude inference without pooling: identity cannot be rewritten"
                            );
                            let request = Request::from_parts(parts, bytes_body(body));
                            return self.claude_passthrough(request, admission).await;
                        }
                    }
                }
                None => body.clone(),
            };
            if message {
                self.router.note_session(&key, &account).await;
            }
            self.router.note_wired(&listener.pool, &account).await;
            session_route
                .observe(&self.router.affinity, &account)
                .await?;
            self.router.begin(&account).await;
            let lease = DirectAccountLease::new_for_selection(self.router.clone(), &selected);
            let inference = if message {
                self.router.start_inference(&account).await
            } else {
                None
            };
            let mut response = self
                .claude_send(
                    &parts.method,
                    &path,
                    parts.uri.query(),
                    &parts.headers,
                    sent.clone(),
                    credentials.as_ref(),
                )
                .await?;
            if response.status() == StatusCode::UNAUTHORIZED
                && let (Some(previous), AccountConfig::ClaudeHome { path: home }) =
                    (&credentials, &self.config.accounts[&account])
            {
                if let Ok(refreshed) = self
                    .claude
                    .auth
                    .resolve(home, Some(&previous.access_token))
                    .await
                {
                    self.router
                        .validate_selection(&selected, &listener.pool, pool)
                        .await
                        .map_err(|_| anyhow::anyhow!("Claude selection changed during refresh"))?;
                    response = self
                        .claude_send(
                            &parts.method,
                            &path,
                            parts.uri.query(),
                            &parts.headers,
                            sent,
                            Some(&refreshed),
                        )
                        .await?;
                    if response.status() == StatusCode::UNAUTHORIZED {
                        self.claude.auth.require_login(home).await;
                        self.router.reauth_required(&account).await;
                    }
                } else if self.claude.auth.needs_login(home).await {
                    self.router.reauth_required(&account).await;
                }
                if response.status() == StatusCode::UNAUTHORIZED
                    && self.claude.auth.needs_login(home).await
                {
                    // Another sign-in to the same subscription can still serve this.
                    attempted_identities.remove(quota_identity);
                    self.router.forget_session(&key, &account).await;
                    if binding.as_ref().is_some_and(|b| b.account_id == account) {
                        moved_from = Some(account);
                    }
                    drop(lease);
                    continue;
                }
            }
            let now = auth::now();
            let owner = credentials
                .as_ref()
                .map(auth::Credential::owner)
                .unwrap_or_default();
            if let Some(snapshot) = quota::snapshot(response.headers(), now) {
                self.router
                    .observe_usage_snapshot_for_owner(&account, snapshot, &owner)
                    .await;
            }
            let (response, refused) = account_refusal(response).await;
            let quota_reset = (response.status() == StatusCode::TOO_MANY_REQUESTS)
                .then(|| quota::shared_reset(response.headers(), now))
                .flatten();
            if let Some(reset) = quota_reset {
                self.router
                    .claude_quota_until(&account, reset, &owner)
                    .await;
            }
            if let Some(code) = refused {
                // An inbound account is whoever is calling; the next caller may be fine.
                if credentials.is_some() {
                    self.router
                        .subscription_refused(&account, code, &owner)
                        .await;
                }
                refused_accounts.insert(account.clone());
                // The same person's sign-in to another organization can still serve this.
                attempted_identities.remove(quota_identity);
            }
            if movable && (quota_reset.is_some() || refused.is_some()) {
                if exact.take().is_some()
                    || binding.as_ref().is_some_and(|b| b.account_id == account)
                {
                    moved_from = Some(account.clone());
                }
                self.router.forget_session(&key, &account).await;
                if refused.is_some() {
                    last_refusal = Some(response);
                } else {
                    last_rejection = Some(response);
                }
                drop(lease);
                continue;
            }
            if response.status().is_success() && !count {
                self.router.subscription_accepted(&account, &owner).await;
            }
            // Helpers on another account leave the session home alone. Migration from
            // that home updates it even when compaction replaced the first message, otherwise
            // the next compaction would inherit the old account again after its quota resets.
            let leads = binding.as_ref().is_none_or(|b| {
                b.account_id == account
                    || moved_from.as_ref() == Some(&b.account_id)
                    || conversation
                        .as_ref()
                        .is_some_and(|c| c.account_id == b.account_id)
            });
            if response.status().is_success()
                && !count
                && (!self.router.bind(identity_key, &account).await
                    || !self.router.bind(conversation_key.clone(), &account).await
                    || (session_route.overridden()
                        && !hard
                        && !self.router.bind(placement_key.clone(), &account).await)
                    || (leads && !self.router.bind(key.clone(), &account).await))
            {
                return Ok(error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "affinity_unavailable",
                    "could not persist Claude account binding",
                ));
            }
            if response.status().is_success()
                && let Some(from) = &moved_from
            {
                tracing::info!(
                    from = from.as_str(),
                    to = account.as_str(),
                    "moved Claude conversation off an account that cannot serve it"
                );
            }
            let (mut parts, incoming) = response.into_parts();
            headers::strip_hop_by_hop(&mut parts.headers);
            let inference = if parts.status.is_success() {
                inference
            } else {
                None
            };
            return Ok(Response::from_parts(
                parts,
                ClaudeBody::new(
                    incoming,
                    admission,
                    Some(session.clone()),
                    Some(lease),
                    inference,
                )
                .boxed(),
            ));
        }
        // A refusal speaks for the pool only when it applies to every account. Otherwise another
        // account's limit or the caller's own credential gives the client a better answer.
        if last_refusal.is_some() {
            let states = self.router.routing_snapshot().await.account_states;
            let all_refused = pool.members.iter().all(|name| {
                refused_accounts.contains(name)
                    || states.get(name).is_some_and(|state| {
                        state.unavailable_reason.as_deref() == Some("subscription_blocked")
                    })
            });
            if all_refused {
                last_rejection = last_refusal;
            }
        }
        if let Some(response) = last_rejection {
            let (mut parts, incoming) = response.into_parts();
            headers::strip_hop_by_hop(&mut parts.headers);
            return Ok(Response::from_parts(
                parts,
                ClaudeBody::new(incoming, admission, None, None, None).boxed(),
            ));
        }
        if freely_placed || !native.rewritable {
            // No pooled account can take it; the caller's own credential still might.
            tracing::warn!(
                "forwarding Claude inference without pooling: no eligible pooled account"
            );
            let request = Request::from_parts(parts, bytes_body(body));
            return self.claude_passthrough(request, admission).await;
        }
        // Work still tied to one account failed because of that account, not the whole pool.
        let candidates = exact.map_or_else(|| pool.members.clone(), |account| vec![account]);
        Ok(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "claude_account_unavailable",
            &self.claude_unavailable(&candidates).await,
        ))
    }

    /// Says why each account that could have served a request cannot. Only a usage limit
    /// mentions limits: clients and people both read this text to tell the two apart.
    async fn claude_unavailable(&self, accounts: &[String]) -> String {
        let states = self.router.routing_snapshot().await.account_states;
        let now = auth::now() as i64;
        let reasons = accounts.iter().map(|account| {
            let state = states.get(account);
            let reason = match state.and_then(|state| state.unavailable_reason.as_deref()) {
                Some("needs_login") => "is signed out and needs a new sign-in".into(),
                Some("login_in_progress") => "is being signed in".into(),
                Some("subscription_blocked") => {
                    "is refused by Claude, usually because its plan ended or a payment is past due \
                     (check https://claude.ai/settings/billing)"
                        .into()
                }
                Some("quota") => {
                    match state
                        .and_then(|state| state.retry_at_unix)
                        .filter(|at| *at > now)
                    {
                        Some(at) => format!(
                            "has reached its usage limit, which resets in {} min",
                            (at - now + 59) / 60
                        ),
                        None => "has reached its usage limit".into(),
                    }
                }
                _ => "is temporarily unavailable".to_owned(),
            };
            format!("{account} {reason}")
        });
        format!(
            "Comradex has no Claude account for this request: {}",
            reasons.collect::<Vec<_>>().join("; ")
        )
    }

    /// Model listing pinned to one account. The caller's own credential is replaced only
    /// because the pool explicitly configured `models_account`.
    async fn claude_models(
        &self,
        request: Request<Incoming>,
        admission: Admission,
        pool_name: &str,
        account: &str,
        path: &str,
    ) -> Result<Response<ProxyBody>> {
        let pool = &self.config.pools[pool_name];
        let Some(selected) = self.router.select_exact(pool, account).await else {
            return Ok(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "claude_account_unavailable",
                "model-listing account unavailable",
            ));
        };
        let credentials = match &self.config.accounts[account] {
            AccountConfig::ClaudeHome { path } => Some(self.claude.auth.resolve(path, None).await?),
            _ => None,
        };
        self.router
            .validate_selection(&selected, pool_name, pool)
            .await
            .map_err(|_| anyhow::anyhow!("Claude model-listing selection changed"))?;
        self.router.begin(account).await;
        let lease = DirectAccountLease::new_for_selection(self.router.clone(), &selected);
        let (parts, incoming) = request.into_parts();
        let Ok(mut replay) = ReplayBody::read_encoded(
            incoming,
            false,
            self.config.proxy.replay_memory_bytes,
            self.config.proxy.max_request_bytes,
            self.config.proxy.max_spool_bytes,
            self.stats.clone(),
        )
        .await
        else {
            return Ok(error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid_body",
                "request body unavailable or exceeds relay capacity",
            ));
        };
        let body = replay.body(0)?.collect().await?.to_bytes();
        let response = self
            .claude_send(
                &parts.method,
                path,
                parts.uri.query(),
                &parts.headers,
                body,
                credentials.as_ref(),
            )
            .await?;
        let (mut parts, incoming) = response.into_parts();
        headers::strip_hop_by_hop(&mut parts.headers);
        Ok(Response::from_parts(
            parts,
            ClaudeBody::new(incoming, admission, None, Some(lease), None).boxed(),
        ))
    }

    /// Forward a request without pooling: same method, path, headers, credential and body
    /// bytes, streamed both ways. Only hop-by-hop headers and the listener secret change.
    async fn claude_passthrough<B>(
        &self,
        request: Request<B>,
        admission: Admission,
    ) -> Result<Response<ProxyBody>>
    where
        B: Body<Data = Bytes> + Send + Sync + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let (mut parts, body) = request.into_parts();
        let root = format!("/{}", self.config.proxy.installation_secret);
        let path = parts.uri.path().strip_prefix(&root).unwrap_or_default();
        let mut uri = format!("{}{path}", self.claude.upstream);
        if let Some(query) = parts.uri.query() {
            uri.push('?');
            uri.push_str(query)
        }
        parts.uri = uri.parse()?;
        // The upstream connection is HTTP/1.1 whatever the client used to reach the listener.
        parts.version = hyper::Version::HTTP_11;
        headers::strip_hop_by_hop(&mut parts.headers);
        let (body, progress) =
            super::progress_body(body.map_err(|e| std::io::Error::other(e.into())).boxed());
        let request = Request::from_parts(parts, body);
        // Uploads may take as long as they keep making progress.
        let response = super::await_upstream_headers(
            async {
                self.claude
                    .client
                    .request(request)
                    .await
                    .context("Claude upstream request failed")
            },
            progress,
            Duration::from_secs(30),
            Duration::from_secs(120),
        )
        .await?;
        let (mut parts, incoming) = response.into_parts();
        headers::strip_hop_by_hop(&mut parts.headers);
        Ok(Response::from_parts(
            parts,
            ClaudeBody::new(incoming, admission, None, None, None).boxed(),
        ))
    }

    async fn claude_send(
        &self,
        method: &Method,
        path: &str,
        query: Option<&str>,
        inbound: &hyper::HeaderMap,
        body: Bytes,
        credential: Option<&auth::Credential>,
    ) -> Result<Response<Incoming>> {
        let mut uri = format!("{}{path}", self.claude.upstream);
        if let Some(query) = query {
            uri.push('?');
            uri.push_str(query)
        }
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .body(bytes_body(body))?;
        *request.headers_mut() = inbound.clone();
        headers::strip_hop_by_hop(request.headers_mut());
        request.headers_mut().remove("content-length");
        if let Some(credential) = credential {
            request.headers_mut().remove("x-api-key");
            request.headers_mut().insert(
                "authorization",
                format!("Bearer {}", credential.access_token).parse()?,
            );
        }
        tokio::time::timeout(
            Duration::from_secs(120),
            self.claude.client.request(request),
        )
        .await
        .context("Claude upstream header timeout")?
        .context("Claude upstream request failed")
    }
}

/// Look inside an error for a refusal of the account itself. Nothing has reached the client yet,
/// and the returned response still carries the whole body.
async fn account_refusal(
    response: Response<Incoming>,
) -> (Response<ProxyBody>, Option<&'static str>) {
    if !refusal::possible(response.status()) {
        return (super::map_http_response(response), None);
    }
    let (response, body) = super::buffer_rejection(response).await;
    let code = match body {
        Some(body) => refusal::account_refusal(response.status(), response.headers(), &body).await,
        None => None,
    };
    (response, code)
}

struct Admission {
    stats: Arc<Stats>,
    _permit: OwnedSemaphorePermit,
}
impl Admission {
    fn new(stats: Arc<Stats>, permit: OwnedSemaphorePermit) -> Self {
        stats.inflight_http.fetch_add(1, Ordering::Relaxed);
        Self {
            stats,
            _permit: permit,
        }
    }
}
impl Drop for Admission {
    fn drop(&mut self) {
        self.stats.inflight_http.fetch_sub(1, Ordering::Relaxed);
    }
}
struct ClaudeBody {
    inner: ProxyBody,
    idle: Pin<Box<tokio::time::Sleep>>,
    _admission: Admission,
    session: Option<Arc<Session>>,
    _lease: Option<DirectAccountLease>,
    inference: Option<crate::routing::router::InferenceTurn>,
}
impl ClaudeBody {
    fn new<B>(
        inner: B,
        admission: Admission,
        session: Option<Arc<Session>>,
        lease: Option<DirectAccountLease>,
        inference: Option<crate::routing::router::InferenceTurn>,
    ) -> Self
    where
        B: Body<Data = Bytes> + Send + Sync + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        if let Some(session) = &session {
            session.active.fetch_add(1, Ordering::AcqRel);
        }
        Self {
            inner: inner.map_err(std::io::Error::other).boxed(),
            idle: Box::pin(tokio::time::sleep(RESPONSE_BODY_IDLE_TIMEOUT)),
            _admission: admission,
            session,
            _lease: lease,
            inference,
        }
    }
}
impl Body for ClaudeBody {
    type Data = Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Ready(frame) => {
                if self.inner.is_end_stream()
                    || !matches!(&frame, Some(Ok(data)) if !data.is_trailers())
                {
                    self.inference.take();
                }
                self.idle
                    .as_mut()
                    .reset(tokio::time::Instant::now() + RESPONSE_BODY_IDLE_TIMEOUT);
                Poll::Ready(frame)
            }
            Poll::Pending => {
                std::task::ready!(self.idle.as_mut().poll(cx));
                self.inference.take();
                Poll::Ready(Some(Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "Claude upstream response idle timeout",
                ))))
            }
        }
    }
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}
impl Drop for ClaudeBody {
    fn drop(&mut self) {
        if let Some(session) = &self.session {
            session.active.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing::{AffinityStore, Router};
    use http_body_util::Full;
    use hyper::{HeaderMap, service::service_fn};
    use hyper_util::rt::TokioIo;
    use serde_json::json;
    use std::convert::Infallible;
    use tokio::net::TcpListener;

    include!("session_claude_tests.rs");
    include!("refused_claude_tests.rs");

    const SESSION: &str = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";
    const ACCOUNT: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    const OTHER: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
    const ENDED_GRANT: &str = "ended-grant";
    const STREAM:&[u8]=b": keepalive\r\nevent: ping\r\ndata: {}\r\n\r\nevent: future_event\ndata: {\"unknown\":true}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
    fn request_body() -> Vec<u8> {
        serde_json::to_vec(&json!({"model":"claude-sonnet-5","max_tokens":32,"stream":true,"metadata":{"user_id":json!({"account_uuid":ACCOUNT,"device_id":"a".repeat(64),"session_id":SESSION}).to_string()},"system":[{"type":"text","text":"x-anthropic-billing-header: cc_version=2.1.281.127; cc_entrypoint=sdk-cli;"}],"messages":[{"role":"user","content":"Ada Lovelace says hello."}],"future_field":[1,2,3]})).unwrap()
    }
    fn native_headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (key, value) in [
            ("authorization", "Bearer sk-ant-oat01-caller"),
            ("user-agent", "claude-cli/2.1.281 (external, sdk-cli)"),
            ("x-app", "cli"),
            ("x-claude-code-session-id", SESSION),
            (
                "anthropic-beta",
                "claude-code-20250219,oauth-2025-04-20,new-future-beta",
            ),
            ("anthropic-version", "2023-06-01"),
            ("content-type", "application/json"),
        ] {
            headers.insert(key, value.parse().unwrap());
        }
        headers
    }
    /// Anthropic's answer when an account's plan has ended or a payment is past due.
    async fn refusal_body(compressed: bool) -> Vec<u8> {
        use tokio::io::AsyncReadExt as _;
        let body = json!({"type":"error","error":{"type":"permission_error","message":"OAuth authentication is currently not allowed for this organization.","details":{"error_code":"oauth_not_allowed_for_organization"}},"request_id":"req_test"}).to_string().into_bytes();
        if !compressed {
            return body;
        }
        let mut encoded = Vec::new();
        async_compression::tokio::bufread::BrotliEncoder::new(&body[..])
            .read_to_end(&mut encoded)
            .await
            .unwrap();
        encoded
    }
    struct Harness {
        _directory: tempfile::TempDir,
        app: Arc<App>,
        url: String,
        seen: Arc<Mutex<Vec<(HeaderMap, Bytes, String)>>>,
        /// Accounts Anthropic refuses, for inference and usage alike.
        refused: Arc<std::sync::Mutex<Vec<&'static str>>>,
        release_stream: Arc<tokio::sync::Notify>,
        upstream_task: tokio::task::JoinHandle<()>,
        downstream_task: tokio::task::JoinHandle<Result<()>>,
    }
    impl Harness {
        async fn new(managed: bool, status: StatusCode) -> Self {
            Self::with(managed, status, |_| {}).await
        }
        async fn with(managed: bool, status: StatusCode, tweak: impl FnOnce(&mut Config)) -> Self {
            let directory = tempfile::tempdir().unwrap();
            let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let upstream_url = format!("http://{}", upstream.local_addr().unwrap());
            let seen = Arc::new(Mutex::new(Vec::new()));
            let observed = seen.clone();
            let refused = Arc::new(std::sync::Mutex::new(Vec::new()));
            let refuses = refused.clone();
            let release_stream = Arc::new(tokio::sync::Notify::new());
            let release = release_stream.clone();
            let upstream_task = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = upstream.accept().await else {
                        break;
                    };
                    let seen = observed.clone();
                    let release = release.clone();
                    let refuses = refuses.clone();
                    tokio::spawn(async move {
                        let service = service_fn(move |req: Request<Incoming>| {
                            let seen = seen.clone();
                            let release = release.clone();
                            let refuses = refuses.clone();
                            async move {
                                let (parts, body) = req.into_parts();
                                let body = body.collect().await.unwrap().to_bytes();
                                let first = parts
                                    .headers
                                    .get("authorization")
                                    .is_some_and(|v| v.as_bytes() == b"Bearer sk-ant-oat01-grace");
                                let bearer = parts.headers.get("authorization").cloned();
                                let refused = refuses.lock().unwrap().iter().any(|name| {
                                    bearer.as_ref().is_some_and(|v| {
                                        *v == format!("Bearer sk-ant-oat01-{name}")
                                    })
                                });
                                let brotli = parts
                                    .headers
                                    .get("accept-encoding")
                                    .is_some_and(|v| v.to_str().unwrap().contains("br"));
                                let hold = parts.headers.contains_key("x-test-hold");
                                let reject = parts.headers.contains_key("x-test-quota");
                                let ambiguous = parts.headers.contains_key("x-test-ambiguous");
                                let usage = parts.uri.path() == "/api/oauth/usage";
                                let token = parts.uri.path() == "/token";
                                let ended_grant = body
                                    .windows(ENDED_GRANT.len())
                                    .any(|w| w == ENDED_GRANT.as_bytes());
                                let unauthorized =
                                    parts.headers.contains_key("x-test-unauthorized");
                                seen.lock().await.push((
                                    parts.headers,
                                    body,
                                    parts.uri.to_string(),
                                ));
                                let response = if token && ended_grant {
                                    Response::builder()
                                        .status(StatusCode::BAD_REQUEST)
                                        .body(
                                            Full::new(Bytes::from_static(
                                                br#"{"error":"invalid_grant"}"#,
                                            ))
                                            .boxed(),
                                        )
                                        .unwrap()
                                } else if refused {
                                    let mut response =
                                        Response::builder().status(StatusCode::FORBIDDEN);
                                    if brotli {
                                        response = response.header("content-encoding", "br");
                                    }
                                    response
                                        .body(
                                            Full::new(Bytes::from(refusal_body(brotli).await))
                                                .boxed(),
                                        )
                                        .unwrap()
                                } else if unauthorized && first {
                                    Response::builder()
                                        .status(StatusCode::UNAUTHORIZED)
                                        .body(Full::new(Bytes::from_static(b"{}")).boxed())
                                        .unwrap()
                                } else if token {
                                    Response::builder().body(Full::new(Bytes::from_static(br#"{"access_token":"sk-ant-oat01-refreshed","refresh_token":"synthetic-rotated","expires_in":3600}"#)).boxed()).unwrap()
                                } else if usage {
                                    let reset = chrono::DateTime::from_timestamp(
                                        (auth::now() + 3600) as i64,
                                        0,
                                    )
                                    .unwrap()
                                    .to_rfc3339();
                                    let mut data = json!({"five_hour":{"utilization":if first {100}else{25},"resets_at":reset},"seven_day":{"utilization":10,"resets_at":reset},"cedar_ember":{"eligible":true,"next_grant_id":"mock-grant","grants":[{"id":"mock-grant","resets_left":2,"usable_now":true}]}});
                                    if first {
                                        data["seven_day_fable"] =
                                            json!({"utilization":25.5,"resets_at":reset});
                                    } else {
                                        data["limits"] = json!([
                                            {"kind":"session","group":"session","percent":25,"resets_at":reset,"scope":null,"is_active":true,"severity":"normal"},
                                            {"kind":"weekly_all","group":"weekly","percent":10,"resets_at":reset,"scope":null,"is_active":true,"severity":"normal"},
                                            {"kind":"weekly_scoped","group":"weekly","percent":100,"resets_at":reset,"scope":{"model":{"id":null,"display_name":"Fable"},"surface":null},"is_active":false,"severity":"critical"}
                                        ]);
                                    }
                                    Response::builder()
                                        .status(if status == StatusCode::TOO_MANY_REQUESTS {
                                            status
                                        } else {
                                            StatusCode::OK
                                        })
                                        // Anthropic's usage endpoint throttles with `retry-after: 0`.
                                        .header("retry-after", "0")
                                        .body(
                                            Full::new(Bytes::from(
                                                serde_json::to_vec(&data).unwrap(),
                                            ))
                                            .boxed(),
                                        )
                                        .unwrap()
                                } else if ambiguous {
                                    Response::builder()
                                        .status(StatusCode::TOO_MANY_REQUESTS)
                                        .header("retry-after", "10")
                                        .body(
                                            Full::new(Bytes::from_static(b"ambiguous limit"))
                                                .boxed(),
                                        )
                                        .unwrap()
                                } else if first
                                    && (status == StatusCode::TOO_MANY_REQUESTS || reject)
                                {
                                    Response::builder()
                                        .status(StatusCode::TOO_MANY_REQUESTS)
                                        .header("anthropic-ratelimit-unified-5h-status", "rejected")
                                        .header(
                                            "anthropic-ratelimit-unified-5h-reset",
                                            (auth::now() + 3600).to_string(),
                                        )
                                        .body(
                                            Full::new(Bytes::from_static(
                                                b"{\"error\":{\"type\":\"rate_limit_error\"}}",
                                            ))
                                            .boxed(),
                                        )
                                        .unwrap()
                                } else {
                                    let status = if status == StatusCode::TOO_MANY_REQUESTS {
                                        StatusCode::OK
                                    } else {
                                        status
                                    };
                                    let body = if hold {
                                        http_body_util::StreamBody::new(futures_util::stream::once(
                                            async move {
                                                release.notified().await;
                                                Ok::<_, Infallible>(Frame::data(
                                                    Bytes::from_static(STREAM),
                                                ))
                                            },
                                        ))
                                        .boxed()
                                    } else {
                                        Full::new(Bytes::from_static(STREAM)).boxed()
                                    };
                                    Response::builder()
                                        .status(status)
                                        .header("content-type", "text/event-stream")
                                        .header("x-request-id", "native-id")
                                        .body(body)
                                        .unwrap()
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
            let mut config: Config = toml::from_str(
                r#"
[proxy]
installation_secret="claude-test-secret"
affinity_key="0123456789abcdef0123456789abcdef"
[listeners.claude]
address="127.0.0.1:0"
pool="claude"
[pools.claude]
members=["caller"]
[accounts.caller]
kind="claude_inbound"
"#,
            )
            .unwrap();
            config.proxy.state_dir = Some(directory.path().to_owned());
            if managed {
                config.accounts.clear();
                config.pools.get_mut("claude").unwrap().members =
                    vec!["grace".into(), "ada".into()];
                config.pools.get_mut("claude").unwrap().preferred = Some("grace".into());
                for (name, account, device) in [("grace", ACCOUNT, 'a'), ("ada", OTHER, 'b')] {
                    let path = directory.path().join(name);
                    std::fs::create_dir_all(&path).unwrap();
                    std::fs::write(path.join("claude-auth.json"),serde_json::to_vec(&json!({"access_token":format!("sk-ant-oat01-{name}"),"refresh_token":"synthetic","expires_at":auth::now()+3600,"account_uuid":account,"organization_uuid":OTHER,"device_id":device.to_string().repeat(64)})).unwrap()).unwrap();
                    config
                        .accounts
                        .insert(name.into(), AccountConfig::ClaudeHome { path });
                }
            }
            tweak(&mut config);
            let affinity = Arc::new(
                AffinityStore::load(
                    directory.path().join("affinity.json"),
                    &config.proxy.affinity_key,
                    Duration::from_secs(3600),
                )
                .unwrap(),
            );
            let router = Arc::new(Router::new(&config, affinity));
            let listener = config.listeners["claude"].clone();
            let mut app =
                App::new_unvalidated(Arc::new(config), router, Arc::new(Stats::default())).unwrap();
            Arc::get_mut(&mut app).unwrap().claude.usage_url =
                format!("{upstream_url}/api/oauth/usage");
            Arc::get_mut(&mut app)
                .unwrap()
                .claude
                .auth
                .use_test_endpoint(&format!("{upstream_url}/token"));
            Arc::get_mut(&mut app).unwrap().claude.upstream = upstream_url;
            let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/claude-test-secret", tcp.local_addr().unwrap());
            let downstream_task =
                tokio::spawn(app.clone().serve_tcp("claude".into(), listener, tcp));
            Self {
                _directory: directory,
                app,
                url,
                seen,
                refused,
                release_stream,
                upstream_task,
                downstream_task,
            }
        }
        async fn send(&self, body: Vec<u8>, headers: HeaderMap) -> reqwest::Response {
            reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap()
                .post(format!("{}/v1/messages?beta=true", self.url))
                .headers(headers)
                .body(body)
                .send()
                .await
                .unwrap()
        }
        async fn close(self) {
            self.app.shutdown_connections().await;
            self.upstream_task.abort();
            self.downstream_task.abort();
        }
    }
    #[tokio::test]
    async fn native_bytes_headers_and_sse_are_forwarded_unchanged() {
        let harness = Harness::new(false, StatusCode::OK).await;
        let body = request_body();
        let headers = native_headers();
        let response = harness.send(body.clone(), headers.clone()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-request-id"], "native-id");
        assert_eq!(response.bytes().await.unwrap(), STREAM);
        {
            let seen = harness.seen.lock().await;
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].1, body);
            assert_eq!(seen[0].0["anthropic-beta"], headers["anthropic-beta"]);
            assert_eq!(seen[0].0["authorization"], headers["authorization"]);
            assert_eq!(seen[0].2, "/v1/messages?beta=true");
        }
        harness.close().await;
    }
    #[tokio::test]
    async fn shared_quota_rolls_over_once_and_keeps_the_replacement_sticky() {
        let harness = Harness::new(true, StatusCode::TOO_MANY_REQUESTS).await;
        let original = request_body();
        for _ in 0..2 {
            let response = harness.send(original.clone(), native_headers()).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.bytes().await.unwrap(), STREAM);
        }
        {
            let seen = harness.seen.lock().await;
            assert_eq!(seen.len(), 3);
            assert_eq!(seen[0].0["authorization"], "Bearer sk-ant-oat01-grace");
            assert_eq!(seen[1].0["authorization"], "Bearer sk-ant-oat01-ada");
            assert_eq!(seen[2].0["authorization"], "Bearer sk-ant-oat01-ada");
            assert_eq!(
                seen[1].1,
                wire::rewrite(&original, OTHER, &"b".repeat(64)).unwrap()
            );
        }
        harness.close().await;
    }
    async fn forwarded(harness: &Harness) -> Vec<(HeaderMap, Bytes, String)> {
        harness
            .seen
            .lock()
            .await
            .iter()
            .filter(|r| !r.2.starts_with("/api/oauth/usage") && r.2 != "/token")
            .cloned()
            .collect()
    }
    #[tokio::test]
    async fn any_client_with_a_coherent_identity_is_pooled() {
        let harness = Harness::new(true, StatusCode::OK).await;
        for ua in [
            "claude-cli/2.1.281 (external, t3-code, agent-sdk/0.3.276)",
            "OpenCode/1.0",
        ] {
            let mut headers = native_headers();
            headers.insert("user-agent", ua.parse().unwrap());
            headers.remove("x-app");
            // A helper without the Claude Code beta or SDK headers.
            headers.insert("anthropic-beta", "oauth-2025-04-20".parse().unwrap());
            let response = harness.send(request_body(), headers).await;
            assert_eq!(response.status(), StatusCode::OK, "{ua}");
            assert_eq!(response.bytes().await.unwrap(), STREAM);
        }
        let seen = forwarded(&harness).await;
        assert_eq!(seen.len(), 2);
        for (headers, body, _) in &seen {
            assert_eq!(headers["authorization"], "Bearer sk-ant-oat01-grace");
            assert_eq!(body, &request_body());
        }
        assert_eq!(
            seen[0].0["user-agent"],
            "claude-cli/2.1.281 (external, t3-code, agent-sdk/0.3.276)"
        );
        harness.close().await;
    }
    #[tokio::test]
    async fn unpoolable_requests_are_forwarded_unchanged() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut api_key = native_headers();
        api_key.remove("authorization");
        api_key.insert("x-api-key", "sk-ant-api03-caller".parse().unwrap());
        let mut api_bearer = native_headers();
        api_bearer.insert(
            "authorization",
            "Bearer sk-ant-api03-caller".parse().unwrap(),
        );
        let mut encoded = native_headers();
        encoded.insert("content-encoding", "gzip".parse().unwrap());
        let odd_identity = serde_json::to_vec(
            &json!({"model":"claude-sonnet-5","metadata":{"user_id":"opaque"},"messages":[]}),
        )
        .unwrap();
        let cases: Vec<(Method, &str, HeaderMap, Vec<u8>)> = vec![
            (
                Method::POST,
                "/v1/messages?beta=true",
                api_key,
                request_body(),
            ),
            (
                Method::POST,
                "/v1/messages?beta=true",
                api_bearer,
                request_body(),
            ),
            (
                Method::POST,
                "/v1/messages?beta=true",
                encoded,
                b"\x1f\x8bnot-json".to_vec(),
            ),
            (
                Method::POST,
                "/v1/messages?beta=true",
                native_headers(),
                odd_identity,
            ),
            (
                Method::POST,
                "/v1/files",
                native_headers(),
                b"file bytes".to_vec(),
            ),
            (Method::GET, "/v1/messages", native_headers(), Vec::new()),
            (
                Method::GET,
                "/v1/models?limit=5",
                native_headers(),
                Vec::new(),
            ),
        ];
        for (method, path, headers, body) in &cases {
            let response = client
                .request(method.clone(), format!("{}{path}", harness.url))
                .headers(headers.clone())
                .body(body.clone())
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{method} {path}");
            assert_eq!(response.bytes().await.unwrap(), STREAM);
        }
        let seen = forwarded(&harness).await;
        assert_eq!(seen.len(), cases.len());
        for ((_, path, headers, body), (sent, received, uri)) in cases.iter().zip(&seen) {
            assert_eq!(uri, path);
            assert_eq!(received, body, "{path}");
            for name in [
                "authorization",
                "x-api-key",
                "content-encoding",
                "user-agent",
            ] {
                assert_eq!(sent.get(name), headers.get(name), "{path} {name}");
            }
        }
        harness.close().await;
    }

    #[tokio::test]
    async fn unrewritable_identity_uses_only_its_own_account_or_passes_through() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let old = |device: &str| {
            String::from_utf8(request_body())
                .unwrap()
                .replace("cc_entrypoint=sdk-cli;", "cch=00000;")
                .replace("cc_version=2.1.281.127", "cc_version=2.1.100.1")
                .replace(&"a".repeat(64), device)
                .into_bytes()
        };
        // Matches grace exactly: served by grace with the body untouched.
        let matching = old(&"a".repeat(64));
        let response = harness.send(matching.clone(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await;
        // Same account on another device matches no pooled identity: forwarded as sent.
        let foreign = old(&"c".repeat(64));
        let response = harness.send(foreign.clone(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await;
        // The matching account needs login: the caller's own credential is used instead.
        harness.app.router.reauth_required("grace").await;
        let response = harness.send(matching.clone(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await;
        let seen = forwarded(&harness).await;
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[2].0["authorization"], "Bearer sk-ant-oat01-caller");
        assert_eq!(seen[2].1, matching);
        assert_eq!(seen[0].0["authorization"], "Bearer sk-ant-oat01-grace");
        assert_eq!(seen[0].1, matching);
        assert_eq!(seen[1].0["authorization"], "Bearer sk-ant-oat01-caller");
        assert_eq!(seen[1].1, foreign);
        harness.close().await;
    }
    #[tokio::test]
    async fn unrewritable_identity_pinned_elsewhere_passes_through() {
        let harness = Harness::with(true, StatusCode::OK, |config| {
            config
                .pools
                .get_mut("claude")
                .unwrap()
                .model_accounts
                .insert("claude-sonnet-5".into(), "ada".into());
        })
        .await;
        let body = String::from_utf8(request_body())
            .unwrap()
            .replace("cc_entrypoint=sdk-cli;", "cch=00000;")
            .replace("cc_version=2.1.281.127", "cc_version=2.1.100.1")
            .into_bytes();
        let response = harness.send(body.clone(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await;
        let seen = forwarded(&harness).await;
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0["authorization"], "Bearer sk-ant-oat01-caller");
        assert_eq!(seen[0].1, body);
        harness.close().await;
    }
    #[tokio::test]
    async fn freely_placed_inference_uses_the_caller_when_no_account_is_eligible() {
        let harness = Harness::new(true, StatusCode::OK).await;
        harness.app.router.reauth_required("grace").await;
        harness.app.router.reauth_required("ada").await;
        let response = harness.send(request_body(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await;
        let seen = forwarded(&harness).await;
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0["authorization"], "Bearer sk-ant-oat01-caller");
        assert_eq!(seen[0].1, request_body());
        harness.close().await;
    }
    #[tokio::test]
    async fn http2_clients_are_forwarded_over_http1() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let mut headers = native_headers();
        headers.insert("x-api-key", "sk-ant-api03-caller".parse().unwrap());
        let response = reqwest::Client::builder()
            .no_proxy()
            .http2_prior_knowledge()
            .build()
            .unwrap()
            .post(format!("{}/v1/messages", harness.url))
            .headers(headers)
            .body(request_body())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.bytes().await.unwrap(), STREAM);
        assert_eq!(forwarded(&harness).await[0].1, request_body());
        harness.close().await;
    }
    #[tokio::test]
    async fn native_typescript_sdk_request_keeps_its_original_attribution() {
        let harness = Harness::new(false, StatusCode::OK).await;
        let ua = "claude-cli/2.1.281 (external, sdk-ts, agent-sdk/0.3.276)";
        let mut headers = native_headers();
        headers.insert("user-agent", ua.parse().unwrap());
        let body = String::from_utf8(request_body())
            .unwrap()
            .replace("cc_entrypoint=sdk-cli;", "cc_entrypoint=sdk-ts;")
            .into_bytes();
        let response = harness.send(body.clone(), headers).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.bytes().await.unwrap(), STREAM);
        let seen = harness.seen.lock().await;
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0["user-agent"], ua);
        assert_eq!(seen[0].1, body);
        drop(seen);
        harness.close().await;
    }

    #[tokio::test]
    async fn claude_background_usage_skips_limited_preferred_account_before_inference() {
        let harness = Harness::new(true, StatusCode::OK).await;
        assert!(
            harness
                .app
                .refresh_claude_usage_at(auth::now(), false)
                .await
        );
        let status = harness.app.router.routing_snapshot().await;
        assert!(!status.account_states["grace"].available);
        assert_eq!(status.account_states["grace"].usage_percent, Some(100));
        assert_eq!(status.account_states["ada"].usage_percent, Some(25));
        let response = harness.send(request_body(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await;
        let seen = harness.seen.lock().await;
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[2].0["authorization"], "Bearer sk-ant-oat01-ada");
        assert!(
            seen[..2]
                .iter()
                .all(|r| r.0["user-agent"].as_bytes().starts_with(b"comradex/"))
        );
        drop(seen);
        harness.close().await;
    }

    #[tokio::test]
    async fn claude_background_refresh_and_foreground_share_one_rotating_grant() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let path = harness.app.config.accounts["grace"]
            .home()
            .unwrap()
            .join("claude-auth.json");
        let mut credential: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        credential["expires_at"] = (auth::now() - 1).into();
        std::fs::write(&path, serde_json::to_vec(&credential).unwrap()).unwrap();
        let (_, response) = tokio::join!(
            harness.app.refresh_managed_accounts_at(auth::now()),
            harness.send(request_body(), native_headers())
        );
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await;
        let updated = auth::read(path.parent().unwrap()).unwrap();
        assert_eq!(updated.refresh_token, "synthetic-rotated");
        assert_eq!(updated.account_uuid, ACCOUNT);
        assert_eq!(
            harness
                .seen
                .lock()
                .await
                .iter()
                .filter(|r| r.2 == "/token")
                .count(),
            1
        );
        assert_eq!(
            harness
                .app
                .stats
                .refresh_accounts_checked
                .load(Ordering::Relaxed),
            2
        );
        harness.close().await;
    }

    #[tokio::test]
    async fn claude_usage_rate_limit_does_not_spin_or_poison_inference_quota() {
        let harness = Harness::new(true, StatusCode::TOO_MANY_REQUESTS).await;
        assert!(
            !harness
                .app
                .refresh_claude_usage_at(auth::now(), false)
                .await
        );
        assert!(
            harness
                .app
                .refresh_claude_usage_at(auth::now() + 1, false)
                .await
        );
        assert_eq!(harness.seen.lock().await.len(), 2);
        assert!(harness.app.router.routing_snapshot().await.account_states["grace"].available);
        harness.close().await;
    }

    #[tokio::test]
    async fn claude_usage_success_keeps_the_normal_poll_interval() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let now = auth::now();
        assert!(harness.app.refresh_claude_usage_at(now, false).await);
        let polled = harness.seen.lock().await.len();
        // Another account's failure reruns the shared usage loop within a minute.
        assert!(harness.app.refresh_claude_usage_at(now + 60, false).await);
        assert_eq!(harness.seen.lock().await.len(), polled);
        // An explicit refresh, such as the menu bar Refresh action, polls right away.
        assert!(harness.app.refresh_claude_usage_at(now + 60, true).await);
        assert!(harness.seen.lock().await.len() > polled);
        let polled = harness.seen.lock().await.len();
        let next = now + 60 + crate::usage::REFRESH_INTERVAL_SECONDS;
        assert!(harness.app.refresh_claude_usage_at(next, false).await);
        assert!(harness.seen.lock().await.len() > polled);
        harness.close().await;
    }

    #[tokio::test]
    async fn claude_usage_zero_retry_after_backs_off_from_the_normal_poll_interval() {
        let harness = Harness::new(true, StatusCode::TOO_MANY_REQUESTS).await;
        let now = auth::now();
        assert!(!harness.app.refresh_claude_usage_at(now, false).await);
        assert_eq!(harness.seen.lock().await.len(), 2);
        // A zero retry-after must not become a one-minute polling loop.
        assert!(harness.app.refresh_claude_usage_at(now + 61, false).await);
        assert_eq!(harness.seen.lock().await.len(), 2);
        // Provider throttling holds even an explicit refresh.
        assert!(harness.app.refresh_claude_usage_at(now + 61, true).await);
        assert_eq!(harness.seen.lock().await.len(), 2);
        let next = now + crate::usage::REFRESH_INTERVAL_SECONDS;
        assert!(!harness.app.refresh_claude_usage_at(next, false).await);
        assert_eq!(harness.seen.lock().await.len(), 4);
        // Continued throttling doubles the wait.
        let doubled = next + crate::usage::REFRESH_INTERVAL_SECONDS;
        assert!(harness.app.refresh_claude_usage_at(doubled, false).await);
        assert_eq!(harness.seen.lock().await.len(), 4);
        assert!(
            !harness
                .app
                .refresh_claude_usage_at(next + 2 * crate::usage::REFRESH_INTERVAL_SECONDS, false)
                .await
        );
        assert_eq!(harness.seen.lock().await.len(), 6);
        harness.close().await;
    }

    #[tokio::test]
    async fn usage_poll_started_before_a_quota_rejection_keeps_it() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let owner = auth::read(harness.app.config.accounts["ada"].home().unwrap())
            .unwrap()
            .owner();
        let router = &harness.app.router;
        let now = auth::now();
        router.claude_quota_until("ada", now + 3600, &owner).await;
        let usage = br#"{"five_hour":{"utilization":25,"resets_at":null},"seven_day":null}"#;
        let stale = crate::claude::maintenance::parse_usage(usage, now - 5).unwrap();
        router
            .observe_claude_usage_for_owner("ada", stale, &owner)
            .await;
        assert!(!router.routing_snapshot().await.account_states["ada"].available);
        let fresh = crate::claude::maintenance::parse_usage(usage, now + 1).unwrap();
        router
            .observe_claude_usage_for_owner("ada", fresh, &owner)
            .await;
        assert!(router.routing_snapshot().await.account_states["ada"].available);
        harness.close().await;
    }

    #[tokio::test]
    async fn claude_partial_inference_usage_preserves_the_other_shared_window() {
        let harness = Harness::new(true, StatusCode::OK).await;
        assert!(
            harness
                .app
                .refresh_claude_usage_at(auth::now(), false)
                .await
        );
        let credential = auth::read(harness.app.config.accounts["ada"].home().unwrap()).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            "anthropic-ratelimit-unified-5h-utilization",
            "0.30".parse().unwrap(),
        );
        headers.insert(
            "anthropic-ratelimit-unified-5h-reset",
            (auth::now() + 3600).to_string().parse().unwrap(),
        );
        harness
            .app
            .router
            .observe_usage_snapshot_for_owner(
                "ada",
                quota::snapshot(&headers, auth::now()).unwrap(),
                &credential.owner(),
            )
            .await;
        let state = harness.app.router.routing_snapshot().await;
        assert_eq!(
            state.account_states["ada"].usage_windows["5h"].used_percent,
            Some(30)
        );
        assert_eq!(
            state.account_states["ada"]
                .usage_windows
                .get("7d")
                .and_then(|w| w.used_percent),
            Some(10)
        );
        harness.close().await;
    }

    #[tokio::test]
    async fn claude_prefer_preserve_changes_apply_to_new_work_and_keep_existing_sessions() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let first = harness.send(request_body(), native_headers()).await;
        assert_eq!(first.status(), StatusCode::OK);
        let _ = first.bytes().await;
        harness
            .app
            .router
            .set_preferred("claude", Some("ada".into()))
            .await;
        harness
            .app
            .router
            .set_preserved("claude", Some("grace".into()))
            .await;
        let same = harness.send(request_body(), native_headers()).await;
        assert_eq!(same.status(), StatusCode::OK);
        let _ = same.bytes().await;
        let fresh_session = "dddddddd-dddd-4ddd-8ddd-dddddddddddd";
        let fresh = String::from_utf8(request_body())
            .unwrap()
            .replace(SESSION, fresh_session)
            .into_bytes();
        let mut headers = native_headers();
        headers.insert("x-claude-code-session-id", fresh_session.parse().unwrap());
        let response = harness.send(fresh, headers).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await;
        let seen = harness.seen.lock().await;
        assert_eq!(seen[0].0["authorization"], "Bearer sk-ant-oat01-grace");
        assert_eq!(seen[1].0["authorization"], seen[0].0["authorization"]);
        assert_eq!(seen[2].0["authorization"], "Bearer sk-ant-oat01-ada");
        drop(seen);
        harness.close().await;
    }
    #[tokio::test]
    async fn permission_and_capability_errors_do_not_rotate_accounts() {
        for status in [
            StatusCode::FORBIDDEN,
            StatusCode::BAD_REQUEST,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            let harness = Harness::new(true, status).await;
            let response = harness.send(request_body(), native_headers()).await;
            assert_eq!(response.status(), status);
            assert_eq!(response.bytes().await.unwrap(), STREAM);
            assert_eq!(harness.seen.lock().await.len(), 1);
            harness.close().await;
        }
    }
    /// Reports fresh shared 5-hour and 7-day usage for a managed account.
    async fn report_usage(harness: &Harness, account: &str, utilization: &str) {
        let mut headers = HeaderMap::new();
        for window in ["5h", "7d"] {
            headers.insert(
                hyper::header::HeaderName::try_from(format!(
                    "anthropic-ratelimit-unified-{window}-utilization"
                ))
                .unwrap(),
                utilization.parse().unwrap(),
            );
        }
        let home = harness.app.config.accounts[account].home().unwrap();
        let owner = auth::read(home).unwrap().owner();
        harness
            .app
            .router
            .observe_claude_usage_for_owner(
                account,
                quota::snapshot(&headers, auth::now() + 1).unwrap(),
                &owner,
            )
            .await;
    }
    async fn inference_accounts(harness: &Harness) -> Vec<String> {
        harness
            .seen
            .lock()
            .await
            .iter()
            .filter(|r| r.2.starts_with("/v1/messages"))
            .map(|r| {
                r.0["authorization"]
                    .to_str()
                    .unwrap()
                    .replace("Bearer sk-ant-oat01-", "")
            })
            .collect()
    }
    fn session_request(session: &str) -> (Vec<u8>, HeaderMap) {
        let body = String::from_utf8(request_body())
            .unwrap()
            .replace(SESSION, session)
            .into_bytes();
        let mut headers = native_headers();
        headers.insert("x-claude-code-session-id", session.parse().unwrap());
        (body, headers)
    }
    #[tokio::test]
    async fn helper_on_another_account_does_not_take_over_signed_conversation() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let response = harness.send(request_body(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        // Maintenance sends the helper elsewhere without touching grace's quota.
        assert!(harness.app.router.begin_login("grace").await);
        let mut helper: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
        helper["model"] = "claude-haiku-4-5".into();
        helper["messages"] = json!([{"role":"user","content":"Write a short title."}]);
        let response = harness
            .send(serde_json::to_vec(&helper).unwrap(), native_headers())
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        harness.app.router.finish_login("grace", false).await;
        let mut body: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
        body["messages"] = json!([{"role":"user","content":"Ada Lovelace says hello."},{"role":"assistant","content":[{"type":"thinking","thinking":"synthetic","signature":"opaque"}]},{"role":"user","content":"continue"}]);
        let response = harness
            .send(serde_json::to_vec(&body).unwrap(), native_headers())
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        assert_eq!(
            inference_accounts(&harness).await,
            ["grace", "ada", "grace"]
        );
        harness.close().await;
    }
    #[tokio::test]
    async fn signed_conversation_moves_once_when_its_owner_exhausts_quota() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let response = harness.send(request_body(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        assert!(
            harness
                .app
                .refresh_claude_usage_at(auth::now(), false)
                .await
        );
        // Files still require their account even when the rest of the history can move.
        let mut body: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
        body["messages"] = json!([{"role":"user","content":[{"type":"document","source":{"type":"file","file_id":"file_1"}}]},{"role":"user","content":"continue"}]);
        let response = harness
            .send(serde_json::to_vec(&body).unwrap(), native_headers())
            .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(inference_accounts(&harness).await, ["grace"]);
        body["messages"] = json!([{"role":"user","content":"Ada Lovelace says hello."},{"role":"assistant","content":[{"type":"thinking","thinking":"synthetic","signature":"opaque"}]},{"role":"user","content":"continue"}]);
        let response = harness
            .send(serde_json::to_vec(&body).unwrap(), native_headers())
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        // The new owner keeps the conversation after the old account recovers.
        report_usage(&harness, "grace", "0.1").await;
        let response = harness
            .send(serde_json::to_vec(&body).unwrap(), native_headers())
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        assert_eq!(inference_accounts(&harness).await, ["grace", "ada", "ada"]);
        assert_eq!(
            harness.seen.lock().await.last().unwrap().1,
            wire::rewrite(&serde_json::to_vec(&body).unwrap(), OTHER, &"b".repeat(64)).unwrap()
        );
        let session = harness
            .app
            .router
            .affinity
            .key(&format!("claude:claude:{SESSION}"));
        assert_eq!(
            harness
                .app
                .router
                .affinity
                .get(&session)
                .await
                .unwrap()
                .account_id,
            "ada"
        );
        harness.close().await;
    }
    /// Replaces an account's saved login with one the token endpoint refuses to renew.
    fn end_login(harness: &Harness, account: &str, access_expires_at: u64) {
        let AccountConfig::ClaudeHome { path } = &harness.app.config.accounts[account] else {
            panic!("managed account")
        };
        let mut login = auth::read(path).unwrap();
        login.refresh_token = ENDED_GRANT.into();
        login.expires_at = access_expires_at;
        std::fs::write(
            path.join("claude-auth.json"),
            serde_json::to_vec(&login).unwrap(),
        )
        .unwrap();
    }
    fn signed_body() -> Vec<u8> {
        let mut body: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
        body["messages"] = json!([{"role":"user","content":"Ada Lovelace says hello."},{"role":"assistant","content":[{"type":"thinking","thinking":"synthetic","signature":"opaque"}]},{"role":"user","content":"continue"}]);
        serde_json::to_vec(&body).unwrap()
    }
    #[tokio::test]
    async fn conversation_moves_when_its_owners_sign_in_ends() {
        #[derive(Debug)]
        enum Found {
            Maintenance,
            Request,
            RejectedToken,
        }
        for found in [Found::Maintenance, Found::Request, Found::RejectedToken] {
            for body in [signed_body(), request_body()] {
                let harness = Harness::new(true, StatusCode::OK).await;
                let response = harness.send(body.clone(), native_headers()).await;
                assert_eq!(response.status(), StatusCode::OK);
                let _ = response.bytes().await.unwrap();
                let mut headers = native_headers();
                match found {
                    Found::Maintenance => {
                        end_login(&harness, "grace", 1);
                        harness.app.refresh_claude_credentials_at(auth::now()).await;
                    }
                    Found::Request => end_login(&harness, "grace", 1),
                    Found::RejectedToken => {
                        end_login(&harness, "grace", auth::now() + 3600);
                        headers.insert("x-test-unauthorized", "1".parse().unwrap());
                    }
                }
                let response = harness.send(body.clone(), headers).await;
                assert_eq!(response.status(), StatusCode::OK, "{found:?}");
                let _ = response.bytes().await.unwrap();
                // Signing the old account back in does not pull the conversation back.
                harness.app.router.finish_login("grace", true).await;
                let AccountConfig::ClaudeHome { path } = &harness.app.config.accounts["grace"]
                else {
                    panic!("managed account")
                };
                let mut login = auth::read(path).unwrap();
                login.refresh_token = "renewed".into();
                login.expires_at = auth::now() + 3600;
                std::fs::write(
                    path.join("claude-auth.json"),
                    serde_json::to_vec(&login).unwrap(),
                )
                .unwrap();
                let response = harness.send(body, native_headers()).await;
                assert_eq!(response.status(), StatusCode::OK, "{found:?}");
                let _ = response.bytes().await.unwrap();
                let accounts = inference_accounts(&harness).await;
                assert_eq!(accounts.last().unwrap(), "ada", "{found:?}");
                assert_eq!(
                    accounts.iter().filter(|a| *a == "ada").count(),
                    2,
                    "{found:?}: {accounts:?}"
                );
                harness.close().await;
            }
        }
    }
    #[tokio::test]
    async fn another_sign_in_to_the_same_subscription_serves_after_one_is_rejected() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let AccountConfig::ClaudeHome { path } = &harness.app.config.accounts["ada"] else {
            panic!("managed account")
        };
        let mut login = auth::read(path).unwrap();
        login.account_uuid = ACCOUNT.into();
        std::fs::write(
            path.join("claude-auth.json"),
            serde_json::to_vec(&login).unwrap(),
        )
        .unwrap();
        end_login(&harness, "grace", auth::now() + 3600);
        let mut headers = native_headers();
        headers.insert("x-test-unauthorized", "1".parse().unwrap());
        let response = harness.send(signed_body(), headers).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        assert_eq!(inference_accounts(&harness).await, ["grace", "ada"]);
        harness.close().await;
    }
    #[tokio::test]
    async fn signed_out_accounts_are_named_without_mentioning_limits() {
        async fn message(response: reqwest::Response) -> String {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            let error: serde_json::Value = response.json().await.unwrap();
            error["error"]["message"].as_str().unwrap().to_owned()
        }
        let harness = Harness::new(true, StatusCode::OK).await;
        let response = harness.send(request_body(), native_headers()).await;
        let _ = response.bytes().await.unwrap();
        // Renewing a healthy sign-in keeps the conversation, and does not blame ada.
        assert!(harness.app.router.begin_login("grace").await);
        assert_eq!(
            message(harness.send(signed_body(), native_headers()).await).await,
            "Comradex has no Claude account for this request: grace is being signed in"
        );
        harness.app.router.finish_login("grace", false).await;
        end_login(&harness, "grace", 1);
        // Files exist only on grace, so ada cannot help and is not blamed.
        let mut body: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
        body["messages"] = json!([{"role":"user","content":[{"type":"document","source":{"type":"file","file_id":"file_1"}}]}]);
        let response = harness
            .send(serde_json::to_vec(&body).unwrap(), native_headers())
            .await;
        assert_eq!(
            message(response).await,
            "Comradex has no Claude account for this request: grace is signed out and needs a new sign-in"
        );
        // Movable work has nowhere to go once every account is signed out or limited.
        harness
            .app
            .router
            .claude_quota_until(
                "ada",
                auth::now() + 3600,
                &auth::read(match &harness.app.config.accounts["ada"] {
                    AccountConfig::ClaudeHome { path } => path,
                    _ => panic!("managed account"),
                })
                .unwrap()
                .owner(),
            )
            .await;
        let message = message(harness.send(signed_body(), native_headers()).await).await;
        assert!(
            message.contains("grace is signed out and needs a new sign-in; ada has reached its usage limit, which resets in "),
            "{message}"
        );
        assert_eq!(inference_accounts(&harness).await, ["grace"]);
        harness.close().await;
    }
    #[tokio::test]
    async fn compaction_migrates_and_keeps_its_new_home_across_later_compactions() {
        for kind in ["text", "compaction", "signed_compaction"] {
            let messages = |summary: &str| {
                let first = match kind {
                    "text" => json!({"role":"user","content":summary}),
                    "compaction" => {
                        json!({"role":"assistant","content":[{"type":"compaction","content":summary}]})
                    }
                    _ => {
                        json!({"role":"assistant","content":[{"type":"compaction","content":summary,"signature":format!("{summary}-signature") }]})
                    }
                };
                json!([first, {"role":"user","content":"continue"}])
            };
            for upstream_rejection in [false, true] {
                let harness = Harness::new(true, StatusCode::OK).await;
                let response = harness.send(request_body(), native_headers()).await;
                assert_eq!(response.status(), StatusCode::OK);
                let _ = response.bytes().await.unwrap();
                let mut body: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
                body["messages"] = messages("First summary");
                let response = harness
                    .send(serde_json::to_vec(&body).unwrap(), native_headers())
                    .await;
                assert_eq!(response.status(), StatusCode::OK);
                let _ = response.bytes().await.unwrap();
                assert_eq!(inference_accounts(&harness).await, ["grace", "grace"]);

                // A new summary has no conversation binding yet; it inherits the session home.
                body["messages"] = messages("Second summary");
                let mut headers = native_headers();
                if upstream_rejection {
                    headers.insert("x-test-quota", "true".parse().unwrap());
                } else {
                    report_usage(&harness, "grace", "1.0").await;
                }
                let response = harness
                    .send(serde_json::to_vec(&body).unwrap(), headers)
                    .await;
                assert_eq!(response.status(), StatusCode::OK);
                let _ = response.bytes().await.unwrap();
                assert_eq!(
                    harness.seen.lock().await.last().unwrap().1,
                    wire::rewrite(&serde_json::to_vec(&body).unwrap(), OTHER, &"b".repeat(64))
                        .unwrap()
                );

                report_usage(&harness, "grace", "0.1").await;
                body["messages"] = messages("Third summary");
                let response = harness
                    .send(serde_json::to_vec(&body).unwrap(), native_headers())
                    .await;
                assert_eq!(response.status(), StatusCode::OK);
                let _ = response.bytes().await.unwrap();
                let expected = if upstream_rejection {
                    vec!["grace", "grace", "grace", "ada", "ada"]
                } else {
                    vec!["grace", "grace", "ada", "ada"]
                };
                assert_eq!(inference_accounts(&harness).await, expected);
                harness.close().await;
            }
        }
    }
    #[tokio::test]
    async fn new_sessions_balance_remaining_quota_across_active_sessions() {
        let harness = Harness::new(true, StatusCode::OK).await;
        harness.app.router.set_preferred("claude", None).await;
        let sessions = [
            SESSION,
            "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
            "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee",
            "ffffffff-ffff-4fff-8fff-ffffffffffff",
            "99999999-9999-4999-8999-999999999999",
        ];
        for session in &sessions[..3] {
            let (body, headers) = session_request(session);
            let response = harness.send(body, headers).await;
            assert_eq!(response.status(), StatusCode::OK);
            let _ = response.bytes().await.unwrap();
        }
        assert_eq!(
            inference_accounts(&harness).await,
            ["grace", "ada", "grace"]
        );
        // grace keeps 40% for two sessions; ada keeps 90% for one, then for two.
        report_usage(&harness, "grace", "0.6").await;
        report_usage(&harness, "ada", "0.1").await;
        for session in [sessions[3], sessions[4], sessions[0]] {
            let (body, headers) = session_request(session);
            let response = harness.send(body, headers).await;
            assert_eq!(response.status(), StatusCode::OK);
            let _ = response.bytes().await.unwrap();
        }
        assert_eq!(
            inference_accounts(&harness).await,
            ["grace", "ada", "grace", "ada", "ada", "grace"]
        );
        harness.close().await;
    }
    #[tokio::test]
    async fn token_count_does_not_block_a_signed_resume_on_the_same_account() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("{}/v1/messages/count_tokens?beta=true", harness.url))
            .headers(native_headers())
            .body(
                serde_json::to_vec(&json!({"model":"claude-sonnet-5","messages":[{"role":"user","content":"Ada Lovelace says hello."}]}))
                    .unwrap(),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        let mut body: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
        body["messages"] = json!([{"role":"user","content":"Ada Lovelace says hello."},{"role":"assistant","content":[{"type":"thinking","thinking":"synthetic","signature":"opaque"}]},{"role":"user","content":"continue"}]);
        let response = harness
            .send(serde_json::to_vec(&body).unwrap(), native_headers())
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        harness.close().await;
    }
    #[tokio::test]
    async fn stalled_response_body_releases_its_slot() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let mut headers = native_headers();
        headers.insert("x-test-hold", "true".parse().unwrap());
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("{}/v1/messages?beta=true", harness.url))
            .headers(headers)
            .body(request_body())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.bytes().await.is_err());
        assert_eq!(harness.app.stats.inflight_http.load(Ordering::Relaxed), 0);
        harness.close().await;
    }
    #[tokio::test]
    async fn cache_diagnostics_can_migrate_but_server_threads_cannot() {
        for (field, status, accounts) in [
            (
                json!({"diagnostics":{"previous_message_id":"msg_prior"}}),
                StatusCode::OK,
                &["grace", "ada"][..],
            ),
            (
                json!({"thread":{"type":"continue","previous_message_id":"msg_prior"}}),
                StatusCode::TOO_MANY_REQUESTS,
                &["grace"][..],
            ),
        ] {
            let harness = Harness::new(true, StatusCode::TOO_MANY_REQUESTS).await;
            let mut body: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
            body.as_object_mut()
                .unwrap()
                .extend(field.as_object().unwrap().clone());
            let response = harness
                .send(serde_json::to_vec(&body).unwrap(), native_headers())
                .await;
            assert_eq!(response.status(), status);
            let _ = response.bytes().await.unwrap();
            assert_eq!(inference_accounts(&harness).await, accounts);
            for (_, bytes, _) in harness.seen.lock().await.iter() {
                let sent: serde_json::Value = serde_json::from_slice(bytes).unwrap();
                for (key, value) in field.as_object().unwrap() {
                    assert_eq!(&sent[key], value);
                }
            }
            harness.close().await;
        }
    }
    #[tokio::test]
    async fn signed_continuation_moves_when_its_owner_rejects_quota() {
        for (content, status, accounts) in [
            (
                json!([{"type":"thinking","thinking":"synthetic","signature":"opaque"}]),
                StatusCode::OK,
                &["grace", "ada"][..],
            ),
            (
                json!([{"type":"compaction","content":"summary","signature":"opaque"}]),
                StatusCode::OK,
                &["grace", "ada"][..],
            ),
            (
                json!([
                    {"type":"server_tool_use","id":"srvtoolu_fetch","name":"web_fetch","input":{"url":"https://example.com"}},
                    {"type":"web_fetch_tool_result","tool_use_id":"srvtoolu_fetch","content":{"type":"web_fetch_result","content":{"type":"document","source":{"type":"text","media_type":"text/plain","data":"Fetched text"}}}}
                ]),
                StatusCode::OK,
                &["grace", "ada"][..],
            ),
            // Claude Code surfaces deferred tools as definitions whose schemas can name
            // container or file_id properties. Declarations are not owned state.
            (
                json!([
                    {"type":"thinking","thinking":"synthetic","signature":"opaque"},
                    {"type":"tool_addition","tool":{"type":"tool_definition","definition":{"name":"bash","description":"Run a command","input_schema":{"type":"object","properties":{"container":{"type":"string"},"file_id":{"type":"string"}}}}}}
                ]),
                StatusCode::OK,
                &["grace", "ada"][..],
            ),
            (
                json!([{"type":"compaction","content":"summary","signature":"opaque"},{"type":"document","source":{"type":"file","file_id":"file_1"}}]),
                StatusCode::TOO_MANY_REQUESTS,
                &["grace"][..],
            ),
            (
                json!([{"type":"thinking","thinking":"synthetic","signature":"opaque"},{"type":"server_tool_use","id":"owned"}]),
                StatusCode::TOO_MANY_REQUESTS,
                &["grace"][..],
            ),
        ] {
            let harness = Harness::new(true, StatusCode::TOO_MANY_REQUESTS).await;
            let mut body: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
            body["messages"] = json!([{"role":"assistant","content":content},{"role":"user","content":"continue"}]);
            let response = harness
                .send(serde_json::to_vec(&body).unwrap(), native_headers())
                .await;
            assert_eq!(response.status(), status);
            let _ = response.bytes().await.unwrap();
            assert_eq!(inference_accounts(&harness).await, accounts);
            harness.close().await;
        }
    }
    #[tokio::test]
    async fn overlapping_generation_moves_only_when_its_owner_rejects_quota() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let mut headers = native_headers();
        headers.insert("x-test-hold", "true".parse().unwrap());
        let first = harness.send(request_body(), headers).await;
        assert_eq!(first.status(), StatusCode::OK);
        assert_eq!(harness.app.stats.inflight_http.load(Ordering::Relaxed), 1);
        let second = harness.send(request_body(), native_headers()).await;
        assert_eq!(second.status(), StatusCode::OK);
        let _ = second.bytes().await.unwrap();
        let mut headers = native_headers();
        headers.insert("x-test-quota", "true".parse().unwrap());
        let third = harness.send(request_body(), headers).await;
        assert_eq!(third.status(), StatusCode::OK);
        let _ = third.bytes().await.unwrap();
        assert_eq!(
            inference_accounts(&harness).await,
            ["grace", "grace", "grace", "ada"]
        );
        let states = harness.app.router.lightweight_account_states().await;
        assert_eq!(states["grace"].active_inference_turns, 1);
        assert_eq!(states["ada"].active_inference_turns, 0);
        harness.release_stream.notify_one();
        assert_eq!(first.bytes().await.unwrap(), STREAM);
        assert_eq!(
            harness.app.router.lightweight_account_states().await["grace"].active_inference_turns,
            0
        );
        harness.close().await;
    }
    #[tokio::test]
    async fn ambiguous_quota_is_returned_without_rotating() {
        let harness = Harness::new(true, StatusCode::OK).await;
        let mut headers = native_headers();
        headers.insert("x-test-ambiguous", "true".parse().unwrap());
        let response = harness.send(request_body(), headers).await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            response.bytes().await.unwrap(),
            b"ambiguous limit".as_slice()
        );
        assert_eq!(harness.seen.lock().await.len(), 1);
        harness.close().await;
    }
    #[tokio::test]
    async fn signed_state_after_rollover_uses_proven_owner_and_survives_durable_reload() {
        let harness = Harness::new(true, StatusCode::TOO_MANY_REQUESTS).await;
        let response = harness.send(request_body(), native_headers()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        let mut body: serde_json::Value = serde_json::from_slice(&request_body()).unwrap();
        body["messages"] = json!([{"role":"assistant","content":[{"type":"thinking","thinking":"synthetic","signature":"opaque"}]},{"role":"user","content":"continue"}]);
        let response = harness
            .send(serde_json::to_vec(&body).unwrap(), native_headers())
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        let durable = AffinityStore::load(
            harness._directory.path().join("affinity.json"),
            &harness.app.config.proxy.affinity_key,
            Duration::from_secs(3600),
        )
        .unwrap();
        assert_eq!(
            durable
                .get(&durable.key(&format!("claude:claude:{SESSION}")))
                .await
                .unwrap()
                .account_id,
            "ada"
        );
        let identity = durable.key(&format!(
            "claude-credential:claude:claude:{SESSION}:ada:{OTHER}:{OTHER}"
        ));
        assert!(durable.get(&identity).await.is_some());
        let path = harness.app.config.accounts["ada"]
            .home()
            .unwrap()
            .join("claude-auth.json");
        let mut changed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        changed["organization_uuid"] = ACCOUNT.into();
        std::fs::write(path, serde_json::to_vec(&changed).unwrap()).unwrap();
        let mut owned = body.clone();
        owned["messages"][1]["content"] = json!([{"type":"text","text":"continue"},{"type":"document","source":{"type":"file","file_id":"file_1"}}]);
        assert_eq!(
            harness
                .send(serde_json::to_vec(&owned).unwrap(), native_headers())
                .await
                .status(),
            StatusCode::CONFLICT
        );
        assert_eq!(harness.seen.lock().await.len(), 3);
        // Another organization's signatures are dropped upstream rather than rejected.
        let response = harness
            .send(serde_json::to_vec(&body).unwrap(), native_headers())
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        assert_eq!(harness.seen.lock().await.len(), 4);
        harness.close().await;
    }
    #[tokio::test]
    #[ignore = "requires a synthetic local Claude Code capture; never use real credential captures"]
    async fn installed_native_capture_passes_without_body_or_header_reconstruction() {
        let file = std::env::var("COMRADEX_CLAUDE_CAPTURE").unwrap();
        let captures: serde_json::Value =
            serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
        let harness = Harness::new(false, StatusCode::OK).await;
        for capture in captures.as_array().unwrap() {
            let mut headers = HeaderMap::new();
            for (key, value) in capture["headers"].as_object().unwrap() {
                if ["host", "content-length", "connection"]
                    .contains(&key.to_ascii_lowercase().as_str())
                {
                    continue;
                }
                headers.insert(
                    key.parse::<hyper::header::HeaderName>().unwrap(),
                    value.as_str().unwrap().parse().unwrap(),
                );
            }
            let body = capture["body"].as_str().unwrap().as_bytes().to_vec();
            let response = harness.send(body.clone(), headers).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.bytes().await.unwrap(), STREAM);
            assert_eq!(harness.seen.lock().await.last().unwrap().1, body);
        }
        harness.close().await;
    }
    #[tokio::test]
    async fn background_usage_poll_reports_fable_without_changing_shared_quota() {
        let harness = Harness::new(true, StatusCode::OK).await;
        assert!(
            harness
                .app
                .refresh_claude_usage_at(auth::now(), false)
                .await
        );
        let before = harness.app.router.routing_snapshot().await;
        assert!(!before.account_states["grace"].available);
        assert!(before.account_states["ada"].available);
        assert_eq!(before.account_states["ada"].usage_percent, Some(25));
        for (account, percent) in [("grace", 25.5), ("ada", 100.0)] {
            for url in [
                "https://api.anthropic.com/api/oauth/usage",
                "https://api.anthropic.com/api/oauth/usage?cedar_ember=1&skip_spend=1",
            ] {
                let response = reqwest::Client::new()
                    .post(format!(
                        "{}/v0/management/api-call",
                        harness.url.strip_suffix("/claude-test-secret").unwrap()
                    ))
                    .bearer_auth(&harness.app.config.proxy.installation_secret)
                    .header("content-type", "application/json")
                    .body(json!({ "auth_index": account, "method": "GET", "url": url }).to_string())
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let envelope: serde_json::Value =
                    serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
                assert_eq!(envelope["status_code"], 200);
                let body: serde_json::Value =
                    serde_json::from_str(envelope["body"].as_str().unwrap()).unwrap();
                let (utilization, reset) = if account == "grace" {
                    (
                        &body["seven_day_fable"]["utilization"],
                        &body["seven_day_fable"]["resets_at"],
                    )
                } else {
                    assert!(body.get("seven_day_fable").is_none());
                    assert_eq!(body["limits"][2]["scope"]["model"]["display_name"], "Fable");
                    (
                        &body["limits"][2]["percent"],
                        &body["limits"][2]["resets_at"],
                    )
                };
                assert_eq!(*utilization, percent);
                assert_eq!(
                    chrono::DateTime::parse_from_rfc3339(reset.as_str().unwrap()).unwrap(),
                    chrono::DateTime::parse_from_rfc3339(
                        body["seven_day"]["resets_at"].as_str().unwrap()
                    )
                    .unwrap()
                );
            }
        }
        assert_eq!(before, harness.app.router.routing_snapshot().await);
        assert_eq!(harness.seen.lock().await.len(), 2);
        // The menu's control response carries the same identity-checked reporting data
        // without adding model-specific limits to account-wide routing windows.
        let state_dir = harness._directory.path();
        let control = crate::control::ControlServer::bind(
            state_dir,
            state_dir.join("comradex.toml"),
            harness.app.config.clone(),
            harness.app.router.clone(),
            harness.app.stats.clone(),
        )
        .unwrap()
        .with_app(harness.app.clone());
        let control_task = tokio::spawn(control.run());
        {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
            let mut stream =
                tokio::net::UnixStream::connect(crate::control::socket_path(state_dir))
                    .await
                    .unwrap();
            stream
                .write_all(b"{\"command\":\"ui_status\"}\n")
                .await
                .unwrap();
            let mut response = String::new();
            tokio::io::BufReader::new(stream)
                .read_line(&mut response)
                .await
                .unwrap();
            let response: serde_json::Value = serde_json::from_str(&response).unwrap();
            assert_eq!(response["ok"], true);
            let accounts = response["status"]["accounts"].as_array().unwrap();
            for account in accounts {
                let name = account["name"].as_str().unwrap();
                assert_eq!(
                    account["reporting_usage"],
                    serde_json::to_value(harness.app.claude_reporting_usage(name).await.unwrap())
                        .unwrap()
                );
                assert_eq!(account["usage_windows"].as_object().unwrap().len(), 2);
                // Display clients get each limit as its own labeled bucket; Fable never
                // counts toward routing.
                let limits: Vec<_> = account["usage_limits"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|limit| {
                        (
                            limit["id"].as_str().unwrap().to_owned(),
                            limit["affects_routing"].as_bool().unwrap(),
                        )
                    })
                    .collect();
                assert_eq!(
                    limits,
                    [
                        ("5h".to_owned(), true),
                        ("7d".to_owned(), true),
                        ("7d:model:fable".to_owned(), false),
                    ]
                );
            }
            assert_eq!(accounts.len(), 2);
        }
        control_task.abort();
        let selection = harness
            .app
            .router
            .select("claude", &harness.app.config.pools["claude"], None, None)
            .await
            .unwrap();
        assert_eq!(selection.account_id, "ada");
        harness.close().await;
    }

    #[tokio::test]
    async fn background_usage_poll_collects_claude_reset_data_without_claiming() {
        let harness = Harness::new(true, StatusCode::OK).await;
        assert!(
            harness
                .app
                .refresh_claude_usage_at(auth::now(), false)
                .await
        );
        for account in ["grace", "ada"] {
            let credits = harness.app.claude_reset_credits(account).await.unwrap();
            assert_eq!(credits["grants"][0]["resets_left"], 2);
        }
        let seen = harness.seen.lock().await;
        assert_eq!(seen.len(), 2);
        assert!(seen.iter().all(|request| request.2
            == "/api/oauth/usage?cedar_ember=1&skip_spend=1"
            && request.1.is_empty()));
        drop(seen);
        harness.close().await;
    }
}
