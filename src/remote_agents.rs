//! A remote MCP server that lets chats outside this computer, such as cloud
//! sessions, run agents through the daemon.
//!
//! It adds a login and HTTP to the same agent host that `comradex agents-mcp`
//! relays to over stdio. Every request carries what it needs, so each one gets
//! its own short connection to the host, and agents and their questions live in
//! the host between requests.
use std::{
    collections::BTreeSet,
    convert::Infallible,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use claude_codex_server::agent_host::{self, Hello, REMOTE_SESSION, Sandbox};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    body::Incoming,
    header::{self, HeaderValue},
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, UnixStream},
    sync::Semaphore,
    task::JoinSet,
};
use tracing::{info, warn};
use url::Url;

use crate::config::RemoteAgentsConfig;

mod oauth;
mod store;
pub use store::Store;

const PROTOCOL: &str = "2026-07-28";
const PROTOCOL_FIELD: &str = "io.modelcontextprotocol/protocolVersion";
const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const UNAVAILABLE: i64 = -32000;
const HEADER_MISMATCH: i64 = -32020;
const MISSING_CAPABILITY: i64 = -32021;
const UNSUPPORTED_PROTOCOL: i64 = -32022;
const MAX_MESSAGE: usize = 1024 * 1024;
const MAX_FORM: usize = 32 * 1024;
const MAX_CONNECTIONS: usize = 128;
const READ_TIMEOUT: Duration = Duration::from_secs(30);

const PROTECTED_RESOURCE: &str = "oauth-protected-resource";
const AUTHORIZATION_SERVER: &str = "oauth-authorization-server";
const RESOURCE_METADATA: &str = "/.well-known/oauth-protected-resource";
const SERVER_METADATA: &str = "/.well-known/oauth-authorization-server";

type Reply = Response<Full<Bytes>>;

/// The public address chats connect to: HTTPS, or HTTP on this computer for
/// testing. A path lets it share a host with other services.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicUrl {
    origin: String,
    /// Empty, or starts with a slash and does not end with one.
    path: String,
}

impl PublicUrl {
    pub fn parse(value: &str) -> Result<Self> {
        let url = Url::parse(value).context("It must be an absolute URL")?;
        ensure!(
            url.scheme() == "https" || (url.scheme() == "http" && is_loopback(&url)),
            "It must use HTTPS"
        );
        ensure!(
            url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "It must have only a scheme, host and path"
        );
        let path = url.path().strip_suffix('/').unwrap_or(url.path());
        let plain = |part: &str| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        };
        ensure!(
            path.is_empty() || path[1..].split('/').all(plain),
            "Its path may have only letters, digits, -, _ and ."
        );
        ensure!(
            !path.starts_with("/.well-known"),
            "Its path must not start with /.well-known"
        );
        Ok(Self {
            origin: url.origin().ascii_serialization(),
            path: path.to_owned(),
        })
    }

    /// The URL to add as a connector.
    pub fn connector(&self) -> String {
        format!("{self}/mcp")
    }

    /// The request paths to forward here, unchanged. The login metadata of a
    /// server under a path is published outside that path.
    pub fn forwarded(&self) -> Vec<String> {
        if self.path.is_empty() {
            return vec!["/".to_owned()];
        }
        vec![
            self.path.clone(),
            self.well_known(PROTECTED_RESOURCE, ""),
            self.well_known(AUTHORIZATION_SERVER, ""),
        ]
    }

    /// Where the login metadata for something under the path is published:
    /// the well-known part goes between the host and the path.
    fn well_known(&self, document: &str, resource: &str) -> String {
        format!("/.well-known/{document}{}{resource}", self.path)
    }

    /// A request path as it would be without the public path, if it is for this
    /// server.
    fn local<'a>(&self, path: &'a str) -> Option<&'a str> {
        for document in [PROTECTED_RESOURCE, AUTHORIZATION_SERVER] {
            let rest = path
                .strip_prefix("/.well-known/")
                .and_then(|path| path.strip_prefix(document));
            if let Some(rest) = rest {
                return match (document, rest.strip_prefix(self.path.as_str())?) {
                    (PROTECTED_RESOURCE, "" | "/mcp") => Some(RESOURCE_METADATA),
                    (AUTHORIZATION_SERVER, "") => Some(SERVER_METADATA),
                    _ => None,
                };
            }
        }
        path.strip_prefix(self.path.as_str())
            .filter(|path| path.starts_with('/'))
    }
}

impl std::fmt::Display for PublicUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}{}", self.origin, self.path)
    }
}

fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        Some(url::Host::Domain(domain)) => domain == "localhost",
        None => false,
    }
}

struct Server {
    config: RemoteAgentsConfig,
    public: PublicUrl,
    socket: PathBuf,
    oauth: oauth::OAuth,
}

/// Serve until the task is dropped. Requests in progress end with it, but
/// agents keep running.
pub async fn serve(config: RemoteAgentsConfig, state: &Path, socket: PathBuf) -> Result<()> {
    let public = PublicUrl::parse(&config.public_url)?;
    let store = Store::open(state)?;
    let listener = TcpListener::bind(config.address)
        .await
        .with_context(|| format!("bind {}", config.address))?;
    info!(address = %config.address, url = %public.connector(), "remote agents listening");
    let server = Arc::new(Server {
        oauth: oauth::OAuth::new(&config, public.clone(), store),
        public,
        socket,
        config,
    });
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut connections = JoinSet::new();
    loop {
        let (stream, _) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    warn!(%error, "remote agents cannot accept a connection");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            },
            Some(_) = connections.join_next() => continue,
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let server = server.clone();
        connections.spawn(async move {
            let _slot = slot;
            let service = service_fn(move |request| {
                let server = server.clone();
                async move { Ok::<_, Infallible>(secured(server.route(request).await)) }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(READ_TIMEOUT)
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

fn secured(mut reply: Reply) -> Reply {
    let headers = reply.headers_mut();
    for (name, value) in [
        (header::CACHE_CONTROL, "no-store"),
        // The approval form is checked by its Origin, which "no-referrer" hides.
        (header::REFERRER_POLICY, "same-origin"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    headers
        .entry(header::CONTENT_SECURITY_POLICY)
        .or_insert(HeaderValue::from_static(
            "default-src 'none'; frame-ancestors 'none'",
        ));
    reply
}

fn plain(status: StatusCode, text: &'static str) -> Reply {
    let mut reply = Response::new(Full::from(text));
    *reply.status_mut() = status;
    reply
}

fn reply_json(status: StatusCode, value: &Value) -> Reply {
    let mut reply = Response::new(Full::from(value.to_string()));
    *reply.status_mut() = status;
    reply.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    reply
}

fn rpc_error(status: StatusCode, id: &Value, code: i64, message: impl Into<String>) -> Reply {
    reply_json(
        status,
        &json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message.into()}}),
    )
}

async fn body(
    request: Request<Incoming>,
    limit: usize,
) -> Result<Bytes, (StatusCode, &'static str)> {
    match tokio::time::timeout(
        READ_TIMEOUT,
        Limited::new(request.into_body(), limit).collect(),
    )
    .await
    {
        Ok(Ok(body)) => Ok(body.to_bytes()),
        Ok(Err(error)) if error.is::<http_body_util::LengthLimitError>() => {
            Err((StatusCode::PAYLOAD_TOO_LARGE, "The request is too large"))
        }
        _ => Err((
            StatusCode::BAD_REQUEST,
            "The request was not received in full",
        )),
    }
}

/// The value of a header sent exactly once.
fn single(headers: &HeaderMap, name: impl header::AsHeaderName) -> Option<&str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

/// Why the headers do not describe the message, if they do not. A proxy may act
/// on the headers, so they must agree with what is run.
fn header_mismatch(headers: &HeaderMap, message: &Value) -> Option<String> {
    let params = &message["params"];
    let method = message["method"].as_str().unwrap_or("");
    let name = match method {
        "tools/call" => Some(&params["name"]),
        "tasks/get" | "tasks/update" | "tasks/cancel" => Some(&params["taskId"]),
        _ => None,
    };
    let named = |header: &'static str, expected: &Value| {
        let value = single(headers, header).map(|value| {
            value
                .strip_prefix("=?base64?")
                .and_then(|value| value.strip_suffix("?="))
                .map_or_else(
                    || Some(value.to_owned()),
                    |encoded| String::from_utf8(STANDARD.decode(encoded).ok()?).ok(),
                )
        });
        (value.flatten().as_deref() != expected.as_str())
            .then(|| format!("The {header} header does not match the request"))
    };
    named("mcp-protocol-version", &params["_meta"][PROTOCOL_FIELD])
        .or_else(|| named("mcp-method", &message["method"]))
        .or_else(|| name.and_then(|name| named("mcp-name", name)))
}

impl Server {
    async fn route(&self, request: Request<Incoming>) -> Reply {
        // The public host, or this computer's when a tunnel rewrites it.
        let host = single(request.headers(), header::HOST).unwrap_or("");
        let public = self
            .public
            .origin
            .split_once("://")
            .is_some_and(|(_, public)| public.eq_ignore_ascii_case(host));
        if !public && !Url::parse(&format!("http://{host}")).is_ok_and(|url| is_loopback(&url)) {
            return plain(StatusCode::BAD_REQUEST, "Unknown host");
        }
        // Only the approval page is used from a browser.
        if request.headers().contains_key(header::ORIGIN)
            && single(request.headers(), header::ORIGIN) != Some(self.public.origin.as_str())
        {
            return plain(StatusCode::FORBIDDEN, "Origin not allowed");
        }
        let Some(path) = self.public.local(request.uri().path()).map(str::to_owned) else {
            return plain(StatusCode::NOT_FOUND, "Not found");
        };
        if path == "/mcp" {
            self.mcp(request).await
        } else {
            self.oauth.route(&path, request).await
        }
    }

    async fn mcp(&self, request: Request<Incoming>) -> Reply {
        let token = single(request.headers(), header::AUTHORIZATION)
            .and_then(|value| value.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token.to_owned());
        let allowed = match token {
            Some(token) => self.oauth.allows(token).await,
            None => Ok(false),
        };
        match allowed {
            Ok(true) => {}
            Ok(false) => {
                let mut reply = plain(StatusCode::UNAUTHORIZED, "Sign in first");
                reply
                    .headers_mut()
                    .insert(header::WWW_AUTHENTICATE, self.oauth.challenge());
                return reply;
            }
            Err(error) => {
                warn!(error = %format!("{error:#}"), "remote agents cannot check a login");
                return plain(StatusCode::SERVICE_UNAVAILABLE, "Cannot check the login");
            }
        }
        if request.method() != Method::POST {
            let mut reply = plain(StatusCode::METHOD_NOT_ALLOWED, "Use POST");
            reply
                .headers_mut()
                .insert(header::ALLOW, HeaderValue::from_static("POST"));
            return reply;
        }
        let headers = request.headers().clone();
        let body = match body(request, MAX_MESSAGE).await {
            Ok(body) => body,
            Err((status, text)) => return plain(status, text),
        };
        let Ok(message) = serde_json::from_slice::<Value>(&body) else {
            return rpc_error(
                StatusCode::BAD_REQUEST,
                &Value::Null,
                PARSE_ERROR,
                "The request is not JSON",
            );
        };
        let id = message["id"].clone();
        if !message["method"].is_string() || !(id.is_null() || id.is_string() || id.is_number()) {
            return rpc_error(
                StatusCode::BAD_REQUEST,
                &Value::Null,
                INVALID_REQUEST,
                "Send one JSON-RPC request",
            );
        }
        if id.is_null() {
            return plain(StatusCode::ACCEPTED, "");
        }
        // Older clients send neither the field nor these headers.
        let modern = message["params"]["_meta"][PROTOCOL_FIELD].is_string()
            || single(&headers, "mcp-protocol-version") == Some(PROTOCOL);
        if modern && let Some(mismatch) = header_mismatch(&headers, &message) {
            return rpc_error(StatusCode::BAD_REQUEST, &id, HEADER_MISMATCH, mismatch);
        }
        let answer = match self.answer(message).await {
            Ok(answer) => answer,
            Err((code, text)) => return rpc_error(StatusCode::OK, &id, code, text),
        };
        let status = match answer["error"]["code"].as_i64() {
            Some(UNSUPPORTED_PROTOCOL | MISSING_CAPABILITY) => StatusCode::BAD_REQUEST,
            Some(METHOD_NOT_FOUND) if modern => StatusCode::NOT_FOUND,
            _ => StatusCode::OK,
        };
        reply_json(status, &answer)
    }

    /// Pass a request to the agent host for the project it names. Tools take
    /// the project as an argument, and task IDs end with it.
    async fn answer(&self, mut message: Value) -> Result<Value, (i64, String)> {
        let method = message["method"].as_str().unwrap_or("").to_owned();
        let project = match method.as_str() {
            "tools/call" => {
                let tool = message["params"]["name"].clone();
                let named = message["params"]["arguments"]
                    .as_object_mut()
                    .and_then(|arguments| arguments.remove("project"));
                match named {
                    Some(Value::String(name)) => name,
                    Some(_) => return Err((INVALID_PARAMS, "project must be a string".into())),
                    // What can run is the same everywhere.
                    None if tool == "list_capabilities" || self.config.projects.len() == 1 => {
                        self.any_project()
                    }
                    None => {
                        let text = format!("Name a project: {}", self.names());
                        return Err((INVALID_PARAMS, text));
                    }
                }
            }
            "tasks/get" | "tasks/update" | "tasks/cancel" => {
                let task = message["params"]["taskId"].as_str().unwrap_or("");
                let Some((task, project)) = task.rsplit_once('@') else {
                    return Err((INVALID_PARAMS, "Unknown task".into()));
                };
                let (task, project) = (json!(task), project.to_owned());
                message["params"]["taskId"] = task;
                project
            }
            _ => self.any_project(),
        };
        let Some(folder) = self.config.projects.get(&project) else {
            let text = format!("Unknown project. Choose from: {}", self.names());
            return Err((INVALID_PARAMS, text));
        };
        // Everything else works without the folder, such as stopping an agent.
        let starts = method == "tools/call"
            && matches!(
                message["params"]["name"].as_str(),
                Some("spawn_agent" | "followup_task")
            );
        if starts && !folder.is_dir() {
            let text = format!("The folder of project {project} is missing on this computer");
            return Ok(json!({"jsonrpc":"2.0","id":message["id"],"result":{
                "resultType":"complete","isError":true,
                "content":[{"type":"text","text":text}]}}));
        }
        let hello = hello(&self.config, &project, folder);
        let mut answer = exchange(&self.socket, &hello, &message)
            .await
            .map_err(|error| {
                warn!(error = %format!("{error:#}"), "remote agents cannot reach the agent host");
                let text = if method == "tools/call" {
                    "Comradex stopped during this call. Use list_agents to see what is running before trying again."
                } else {
                    "Comradex is not ready; try again shortly"
                };
                (UNAVAILABLE, text.to_owned())
            })?;
        // Looking up a missing field by index would add it, as null.
        let Some(result) = answer.get_mut("result") else {
            return Ok(answer);
        };
        if let Some(task) = result["taskId"].as_str() {
            result["taskId"] = json!(format!("{task}@{project}"));
        }
        if method == "tools/list" {
            for tool in result["tools"].as_array_mut().into_iter().flatten() {
                self.add_project(tool);
            }
        }
        Ok(answer)
    }

    fn any_project(&self) -> String {
        let first = self.config.projects.keys().next();
        first.cloned().unwrap_or_default()
    }

    fn names(&self) -> String {
        let names: Vec<&str> = self.config.projects.keys().map(String::as_str).collect();
        names.join(", ")
    }

    fn add_project(&self, tool: &mut Value) {
        if tool["name"] == "list_capabilities" {
            return;
        }
        let spawn = tool["name"] == "spawn_agent";
        let schema = &mut tool["inputSchema"];
        if spawn {
            use claude_codex_server::worktree::{RemoteLayout, remote_layout};
            let mut collections = Vec::new();
            let mut only_code = true;
            for (name, folder) in &self.config.projects {
                match remote_layout(folder) {
                    Ok(RemoteLayout::Collection) => collections.push(name.as_str()),
                    Ok(RemoteLayout::Plain) | Err(_) => only_code = false,
                    Ok(RemoteLayout::Repository) => {}
                }
            }
            if only_code {
                schema["properties"]["isolation"] = json!({"type":"string","enum":["worktree"],
                    "description":"Local agents use separate Git worktrees. Omit isolation for cloud execution."});
            }
            if !collections.is_empty() {
                schema["properties"]["repository"] = json!({"type":"string","minLength":1,
                    "description":format!("Required for {}. Name one repository directly under the project. Local agents get separate worktrees. Cloud agents use the selected repository at the provider.", collections.join(", "))});
                if collections.len() == self.config.projects.len() {
                    schema["required"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!("repository"));
                }
            }
        }
        let names: Vec<&String> = self.config.projects.keys().collect();
        schema["properties"]["project"] = json!({"type":"string","enum":names,
            "description":"The project folder the agent works in. Each project has its own agents."});
        match schema["required"].as_array_mut() {
            Some(required) => required.push(json!("project")),
            None => schema["required"] = json!(["project"]),
        }
    }
}

/// The session that owns a project's agents: one for every connected chat, so
/// that they share the agents and keep them after signing in again.
fn hello(config: &RemoteAgentsConfig, project: &str, folder: &Path) -> Hello {
    Hello {
        remote: true,
        cwd: folder.to_owned(),
        session: Some(format!("{REMOTE_SESSION}{project}")),
        sandbox: config.max_sandbox,
        acp_full_access: config.acp_full_access,
        approvals: config.approvals,
        blocking: false,
        // Each request says whether its client can show a question.
        can_ask: true,
    }
}

/// The sessions of all projects, for agents whose work outlives a restart.
pub fn sessions(config: &RemoteAgentsConfig) -> Vec<Hello> {
    let projects = config.projects.iter();
    projects
        .map(|(project, folder)| hello(config, project, folder))
        .collect()
}

/// Stop the work of every agent that chats started. `facades` are the sockets
/// beside which agents are recorded. Returns how many there were.
pub async fn stop_agents(
    config: &RemoteAgentsConfig,
    socket: &Path,
    facades: &[PathBuf],
) -> Result<usize> {
    // A service that is not running would have their work carried on later.
    if let Err(error) = UnixStream::connect(socket).await
        && matches!(
            error.kind(),
            ErrorKind::NotFound | ErrorKind::ConnectionRefused
        )
    {
        return agent_host::abandon_remote(facades);
    }
    tokio::time::timeout(READ_TIMEOUT, async {
        let mut stopped = BTreeSet::new();
        let mut hosted = BTreeSet::new();
        // A request let in just before could still be starting an agent, so
        // look until there was nothing to stop, and at least twice.
        for round in 0.. {
            let mut idle = true;
            for (project, folder) in &config.projects {
                let hello = hello(config, project, folder);
                let call = async |name: &str, arguments: Value| {
                    let message = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
                        "params":{"name":name,"arguments":arguments}});
                    let answer = exchange(socket, &hello, &message).await?;
                    let result = &answer["result"];
                    let text = result["content"][0]["text"].as_str().unwrap_or("");
                    ensure!(
                        result.is_object() && result["isError"] != true,
                        "{name} in project {project} failed: {}",
                        if text.is_empty() {
                            answer.to_string()
                        } else {
                            text.to_owned()
                        }
                    );
                    serde_json::from_str::<Value>(text).context("read the agent host's answer")
                };
                let listed = call("list_agents", json!({})).await?;
                for agent in listed["agents"].as_array().into_iter().flatten() {
                    if !matches!(
                        agent["status"].as_str(),
                        Some("starting" | "running" | "interrupting")
                    ) {
                        continue;
                    }
                    let id = agent["agent_id"].as_str().context("an agent has no ID")?;
                    if hosted.contains(id) {
                        continue;
                    }
                    if let Err(error) = call("interrupt_agent", json!({"agent_id":id})).await {
                        if agent["execution"] != "cloud" {
                            return Err(error);
                        }
                        // Claude cannot be interrupted here. Still stop the other agents.
                        hosted.insert(id.to_owned());
                        continue;
                    }
                    idle = false;
                    stopped.insert(id.to_owned());
                }
            }
            if idle && round > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        ensure!(
            hosted.is_empty(),
            "{} hosted task(s) may still be running. Stop them at the provider",
            hosted.len()
        );
        Ok(stopped.len())
    })
    .await
    .context("some agents did not stop in time")?
}

/// Send one request to the agent host and wait for its answer.
async fn exchange(socket: &Path, hello: &Hello, message: &Value) -> Result<Value> {
    let stream = UnixStream::connect(socket)
        .await
        .with_context(|| format!("connect to {}", socket.display()))?;
    // Closing the write half would end the session before it answers.
    let (read, mut write) = stream.into_split();
    let hello = serde_json::to_string(hello)?;
    write
        .write_all(format!("{hello}\n{message}\n").as_bytes())
        .await?;
    let mut lines = BufReader::new(read).lines();
    while let Some(line) = lines.next_line().await? {
        let answer: Value = serde_json::from_str(&line)?;
        if answer["method"].is_null() && answer["id"] == message["id"] {
            return Ok(answer);
        }
    }
    bail!("the agent host closed the session")
}

/// What approving a chat app lets it do, for the approval page.
fn access(config: &RemoteAgentsConfig) -> String {
    let access = match config.max_sandbox {
        Sandbox::ReadOnly => "run agents that can read files on this computer",
        Sandbox::WorkspaceWrite => {
            "run agents that can read files on this computer, and run commands and change files in these projects"
        }
        Sandbox::DangerFullAccess => {
            "run agents with full access to this computer: any command, any file, and the network"
        }
    };
    let mut access = access.to_owned();
    if config.acp_full_access && config.max_sandbox != Sandbox::DangerFullAccess {
        access.push_str(
            ". ACP agents, such as Antigravity, can get full access to this computer when approved",
        );
    }
    if config.max_sandbox != Sandbox::ReadOnly && agent_host::cloud_enabled() {
        access.push_str(". Connected apps can also run hosted tasks in these projects using your cloud subscriptions and provider permissions");
    }
    access
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_public_https_address_is_accepted() {
        for (value, expected) in [
            ("https://Agents.example.com/", "https://agents.example.com"),
            (
                "https://agents.example.com/comradex/",
                "https://agents.example.com/comradex",
            ),
            ("http://127.0.0.1:8790", "http://127.0.0.1:8790"),
        ] {
            assert_eq!(PublicUrl::parse(value).unwrap().to_string(), expected);
        }
        for refused in [
            "http://agents.example.com",
            "https://agents.example.com/a//b",
            "https://agents.example.com/a%22b",
            "https://agents.example.com/.well-known/a",
            "https://agents.example.com/a?b",
            "https://me@agents.example.com",
            "agents.example.com",
        ] {
            assert!(PublicUrl::parse(refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn only_requests_under_the_public_path_are_served() {
        let shared = PublicUrl::parse("https://example.com/comradex").unwrap();
        for (path, expected) in [
            ("/comradex/mcp", Some("/mcp")),
            ("/comradex/oauth/token", Some("/oauth/token")),
            (
                "/.well-known/oauth-protected-resource/comradex/mcp",
                Some(RESOURCE_METADATA),
            ),
            (
                "/.well-known/oauth-authorization-server/comradex",
                Some(SERVER_METADATA),
            ),
            ("/mcp", None),
            ("/comradexmcp", None),
            ("/.well-known/oauth-protected-resource/mcp", None),
            ("/.well-known/oauth-authorization-server", None),
        ] {
            assert_eq!(shared.local(path), expected, "{path}");
        }
        assert_eq!(
            shared.forwarded(),
            [
                "/comradex",
                "/.well-known/oauth-protected-resource/comradex",
                "/.well-known/oauth-authorization-server/comradex"
            ]
        );
        let alone = PublicUrl::parse("https://example.com").unwrap();
        assert_eq!(alone.forwarded(), ["/"]);
        assert_eq!(alone.local("/mcp"), Some("/mcp"));
        assert_eq!(alone.local(SERVER_METADATA), Some(SERVER_METADATA));
        assert_eq!(
            alone.local("/.well-known/oauth-protected-resource/mcp"),
            Some(RESOURCE_METADATA)
        );
    }

    #[test]
    fn headers_must_describe_the_message() {
        let message = json!({"id":1,"method":"tools/call","params":{"name":"spawn_agent",
            "_meta":{PROTOCOL_FIELD:PROTOCOL}}});
        let headers = |name: &str| {
            let mut headers = HeaderMap::new();
            headers.insert("mcp-protocol-version", PROTOCOL.parse().unwrap());
            headers.insert("mcp-method", "tools/call".parse().unwrap());
            headers.insert("mcp-name", name.parse().unwrap());
            headers
        };
        assert_eq!(header_mismatch(&headers("spawn_agent"), &message), None);
        let encoded = format!("=?base64?{}?=", STANDARD.encode("spawn_agent"));
        assert_eq!(header_mismatch(&headers(&encoded), &message), None);
        assert!(header_mismatch(&headers("list_agents"), &message).is_some());
        assert!(header_mismatch(&HeaderMap::new(), &message).is_some());
        let mut twice = headers("spawn_agent");
        twice.append("mcp-name", "spawn_agent".parse().unwrap());
        assert!(header_mismatch(&twice, &message).is_some());
    }
}
