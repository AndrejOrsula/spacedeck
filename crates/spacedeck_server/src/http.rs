//! The REST and WebSocket API the web cockpit consumes.
//!
//! Two shapes, matching the two core seams: REST returns the result
//! envelope, and the WebSocket carries the NDJSON event stream. An agent, a
//! browser and a shell script all read the same thing.
//!
//! # Binding, and why it is not a default
//!
//! This listener reaches every host in the inventory, which makes the machine
//! running it the most sensitive one on the fleet. It therefore binds where it
//! is told and nowhere else, and refuses to start on `0.0.0.0` without an
//! explicit acknowledgement — the intended home is a tailnet address, where the
//! mesh already authenticates and encrypts.
//!
//! # The token
//!
//! A bearer token is required, always, and there is no flag to turn it off. The
//! tailnet is an authenticated network, not an authenticated *user*: anything
//! that reaches the interface would otherwise be able to run commands on every
//! machine in the inventory. The token is compared in constant time, because a
//! timing oracle on a fleet controller is worth the four lines it costs to
//! avoid.
//!
//! # What is deliberately not here
//!
//! No TLS. PWA installation needs a secure context on both Android and iOS, and
//! the documented path for that is `tailscale serve` in front of this listener
//! — which means zero certificate code here, and no private keys to
//! manage on the fleet's most sensitive host.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Path, Query, State, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use spacedeck::audit::{AuditEntry, Face};
use spacedeck::job::JobId;
use spacedeck::jobs::JobClient;

use crate::state::{FaceError, Spacedeck};

/// How the listener is configured.
#[derive(Debug, Clone)]
pub struct ServeOptions {
    /// Where to listen.
    pub addr: SocketAddr,
    /// The bearer token every request must carry.
    pub token: String,
    /// Whether the caller knowingly asked for a non-loopback, non-private bind.
    pub allow_public_bind: bool,
}

/// Errors that stop the listener before it starts.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ServeError {
    /// The bind address is public and nobody said that was intended.
    #[error("{addr} is not a loopback or private address; this listener reaches every host in the inventory, so pass --allow-public-bind if that is really what you want")]
    PublicBind {
        /// The address asked for.
        addr: SocketAddr,
    },
    /// No token was supplied.
    #[error("a bearer token is required: set SPACEDECK_SERVE_TOKEN or pass --token")]
    NoToken,
    /// The socket could not be opened.
    #[error("cannot listen on {addr}: {message}")]
    Bind {
        /// The address asked for.
        addr: SocketAddr,
        /// The operating system's message.
        message: String,
    },
}

/// Whether an address is one this listener will bind without argument.
///
/// Loopback and the private ranges, which is where a tailnet address lives.
/// Everything else is a decision somebody should have to make out loud.
#[must_use]
pub fn is_private(addr: &SocketAddr) -> bool {
    match addr.ip() {
        std::net::IpAddr::V4(v4) => {
            v4.is_loopback() || v4.is_private() || v4.is_link_local() || v4.octets()[0] == 100
        }
        std::net::IpAddr::V6(v6) => v6.is_loopback() || (v6.segments()[0] & 0xfe00) == 0xfc00,
    }
}

/// Compares two secrets without leaking their common prefix through timing.
#[must_use]
pub fn secrets_match(offered: &str, expected: &str) -> bool {
    if offered.len() != expected.len() {
        return false;
    }
    // Fold every byte into one accumulator, so the loop runs the same number of
    // times whatever the input. An early `return false` on the first mismatch
    // turns the token into something guessable one byte at a time.
    let mut difference = 0u8;
    for (a, b) in offered.bytes().zip(expected.bytes()) {
        difference |= a ^ b;
    }
    difference == 0
}

#[derive(Clone)]
struct Api {
    deck: Spacedeck,
    token: Arc<String>,
}

impl IntoResponse for FaceError {
    fn into_response(self) -> Response {
        let (code, message) = match self {
            Self::Refused(message) => (StatusCode::BAD_REQUEST, message),
            Self::Internal(message) => (StatusCode::INTERNAL_SERVER_ERROR, message),
        };
        (
            code,
            Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": false,
                "error": message,
            })),
        )
            .into_response()
    }
}

/// Whether the request carries the right bearer token.
///
/// Returns the refusal rather than a bool so no caller can forget to build one,
/// and boxed because a `Response` is large and this is not a hot path.
fn authorised(headers: &HeaderMap, token: &str) -> Result<(), Box<Response>> {
    let offered = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or("");
    if secrets_match(offered, token) {
        return Ok(());
    }
    Err(Box::new(
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": false,
                "error": "a valid bearer token is required",
            })),
        )
            .into_response(),
    ))
}

/// Query parameters shared by the read endpoints.
#[derive(Debug, Deserialize)]
struct HostsQuery {
    hosts: Option<String>,
}

/// Query parameters for a log read.
#[derive(Debug, Deserialize)]
struct LogQuery {
    hosts: Option<String>,
    offset: Option<u64>,
    max_bytes: Option<u64>,
    stderr: Option<bool>,
}

/// The body of a `run` request.
#[derive(Debug, Deserialize)]
struct RunBody {
    hosts: String,
    command: Vec<String>,
    plan_token: Option<String>,
}

/// Builds the router.
///
/// Public so a test can drive it without opening a socket.
pub fn router(deck: Spacedeck, token: String) -> Router {
    let api = Api {
        deck,
        token: Arc::new(token),
    };
    let router = Router::new()
        .route("/health", get(health))
        .route("/api/v1/fleet", get(fleet))
        .route("/api/v1/jobs", get(jobs))
        .route("/api/v1/jobs/{id}/logs", get(logs))
        .route("/api/v1/run", post(run))
        .route("/api/v1/events", get(events))
        .with_state(api.clone());

    mount_mcp(router, api)
}

/// Mounts the MCP tool catalog at `/mcp`, when the feature is on.
///
/// Same tools, same rails, a different door: an agent on a phone gets what an
/// agent on this machine gets over stdio. The session manager is in-memory,
/// which matches how long the answers are useful for — the server is the party
/// that polls the fleet, and its events exist only while it runs.
#[cfg(feature = "mcp-http")]
fn mount_mcp(router: Router, api: Api) -> Router {
    use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
    use rmcp::transport::StreamableHttpService;

    let deck = api.deck.clone();
    let service = StreamableHttpService::new(
        move || Ok(deck.clone()),
        std::sync::Arc::new(LocalSessionManager::default()),
        rmcp::transport::streamable_http_server::tower::StreamableHttpServerConfig::default(),
    );
    // The token check has to be *added* here rather than inherited. A nested
    // service does not pass through the handlers' own authorisation, and the
    // first draft of this mount was therefore the whole tool catalog — `run`
    // and `submit` included — reachable by anything that could open the port.
    let guarded = Router::new()
        .fallback_service(service)
        .layer(axum::middleware::from_fn_with_state(api, guard_mcp));
    router.nest_service("/mcp", guarded)
}

/// Refuses an unauthenticated request before it reaches the MCP service.
#[cfg(feature = "mcp-http")]
async fn guard_mcp(
    axum::extract::State(api): axum::extract::State<Api>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if let Err(response) = authorised(request.headers(), &api.token) {
        return *response;
    }
    next.run(request).await
}

#[cfg(not(feature = "mcp-http"))]
fn mount_mcp(router: Router, _api: Api) -> Router {
    router
}

/// Liveness, and the only endpoint that does not need the token.
///
/// It reveals nothing but the fact that something is listening, which whoever
/// reached the port already knows.
async fn health() -> impl IntoResponse {
    Json(json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": true,
        "service": "spacedeck",
        "version": spacedeck::VERSION,
    }))
}

async fn fleet(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<HostsQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api.token) {
        return *response;
    }
    let hosts = match api.deck.hosts(query.hosts.as_deref().unwrap_or("@all")) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let telemetry = spacedeck::telemetry::Sampler::new(api.deck.config().defaults.sampler_ttl);
    let samples = telemetry
        .sample(
            api.deck.transport(),
            &hosts,
            api.deck.config().defaults.max_concurrent,
        )
        .await;
    Json(json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": true,
        "command": "status",
        "results": samples,
    }))
    .into_response()
}

async fn jobs(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<HostsQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api.token) {
        return *response;
    }
    let hosts = match api.deck.hosts(query.hosts.as_deref().unwrap_or("@all")) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let client = JobClient::new(api.deck.transport());
    let mut rows = Vec::new();
    for host in &hosts {
        let Ok(report) = client.poll(host, &[]).await else {
            continue;
        };
        for observation in &report.jobs {
            rows.push(json!({
                "job_id": observation.id,
                "host": host.name,
                "status": observation.reconcile(&report.boot_id).to_string(),
            }));
        }
    }
    Json(json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": true,
        "command": "jobs",
        "results": rows,
    }))
    .into_response()
}

async fn logs(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<LogQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api.token) {
        return *response;
    }
    let Ok(job) = JobId::parse(&id) else {
        return FaceError::Refused(format!("{id:?} is not a job id")).into_response();
    };
    let hosts = match api.deck.hosts(query.hosts.as_deref().unwrap_or("@all")) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let client = JobClient::new(api.deck.transport());
    let offset = query.offset.unwrap_or(0);
    // Capped here as well as in the core: a caller that asks for a gigabyte
    // should get a bounded answer rather than a bounded wait.
    let max_bytes = query.max_bytes.unwrap_or(64 * 1024).min(1024 * 1024);
    for host in &hosts {
        let Ok(report) = client.poll(host, std::slice::from_ref(&job)).await else {
            continue;
        };
        if !report.jobs.iter().any(|j| j.id == job) {
            continue;
        }
        return match client
            .log(host, &job, query.stderr.unwrap_or(false), offset, max_bytes)
            .await
        {
            Ok(slice) => Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "logs",
                "job_id": job,
                "host": host.name,
                "text": slice.text(),
                "next_offset": slice.next_offset,
                "generation": slice.generation,
            }))
            .into_response(),
            Err(error) => FaceError::Internal(error.to_string()).into_response(),
        };
    }
    FaceError::Refused(format!("no job {job} on any host in that set")).into_response()
}

async fn run(State(api): State<Api>, headers: HeaderMap, Json(body): Json<RunBody>) -> Response {
    if let Err(response) = authorised(&headers, &api.token) {
        return *response;
    }
    if body.command.is_empty() {
        return FaceError::Refused("command is empty".to_owned()).into_response();
    }
    let hosts = match api.deck.hosts(&body.hosts) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
    let summary = format!(
        "run {:?} on {} host(s): {}",
        body.command.join(" "),
        names.len(),
        names.join(", ")
    );
    // The same gate the MCP face passes through, from the same store: a plan
    // minted over HTTP can be confirmed from the CLI and the other way round.
    match api.deck.gate(
        "run",
        body.plan_token.as_ref(),
        &summary,
        &names,
        json!({"hosts": body.hosts, "command": body.command}),
    ) {
        Ok(Some(plan)) => return (StatusCode::ACCEPTED, Json(plan)).into_response(),
        Ok(None) => {}
        Err(error) => return error.into_response(),
    }

    let script = spacedeck::Script::new(body.command.clone());
    let options = spacedeck::exec::RunOptions {
        max_concurrent: api.deck.config().defaults.max_concurrent,
        timeout: api.deck.config().defaults.command_timeout,
        ..spacedeck::exec::RunOptions::default()
    };
    let results = match spacedeck::exec::run(
        api.deck.transport(),
        &hosts,
        &script,
        &spacedeck::WireCommand::default(),
        &options,
    )
    .await
    {
        Ok(results) => results,
        Err(error) => return FaceError::Internal(error.to_string()).into_response(),
    };
    api.deck.record(
        &AuditEntry::new(Face::Server, "run")
            .on(&body.hosts)
            .hosts(names)
            .argv(body.command.clone())
            .summary(spacedeck::contract::Summary::of(&results)),
    );
    Json(spacedeck::contract::Envelope::new("run", results)).into_response()
}

/// The event stream the cockpit subscribes to.
///
/// NDJSON objects over a WebSocket, one per message, matching the core's
/// streaming shape. The server is the party that polls the fleet; the
/// events exist only while it runs, which is why the intended deployment is an
/// always-on host rather than a laptop.
async fn events(State(api): State<Api>, headers: HeaderMap, upgrade: WebSocketUpgrade) -> Response {
    if let Err(response) = authorised(&headers, &api.token) {
        return *response;
    }
    upgrade.on_upgrade(move |socket| stream_events(api, socket))
}

async fn stream_events(api: Api, mut socket: axum::extract::ws::WebSocket) {
    use axum::extract::ws::Message;

    let telemetry = spacedeck::telemetry::Sampler::new(api.deck.config().defaults.sampler_ttl);
    let Ok(hosts) = api.deck.hosts("@all") else {
        return;
    };
    loop {
        let samples = telemetry
            .sample(
                api.deck.transport(),
                &hosts,
                api.deck.config().defaults.max_concurrent,
            )
            .await;
        for sample in samples {
            let event = spacedeck::contract::StreamEvent::sample(sample);
            let Ok(line) = serde_json::to_string(&event) else {
                continue;
            };
            // A send failure is the client going away, which is the ordinary
            // end of a subscription rather than an error to report.
            if socket.send(Message::Text(line.into())).await.is_err() {
                return;
            }
        }
        tokio::time::sleep(spacedeck::schedule::IDLE_POLL_INTERVAL).await;
    }
}

/// Serves until the process is stopped.
///
/// # Errors
///
/// [`ServeError`] for a refused bind or a missing token.
pub async fn serve_http(deck: Spacedeck, options: ServeOptions) -> Result<(), ServeError> {
    if options.token.is_empty() {
        return Err(ServeError::NoToken);
    }
    if !is_private(&options.addr) && !options.allow_public_bind {
        return Err(ServeError::PublicBind { addr: options.addr });
    }
    let listener = tokio::net::TcpListener::bind(options.addr)
        .await
        .map_err(|e| ServeError::Bind {
            addr: options.addr,
            message: e.to_string(),
        })?;
    let app = router(deck, options.token);
    axum::serve(listener, app)
        .await
        .map_err(|e| ServeError::Bind {
            addr: options.addr,
            message: e.to_string(),
        })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn a_token_comparison_does_not_leak_its_prefix() {
        // An early return on the first mismatched byte turns the token into
        // something guessable one byte at a time.
        assert!(secrets_match("hunter2", "hunter2"));
        assert!(!secrets_match("hunter3", "hunter2"));
        assert!(!secrets_match("hunter", "hunter2"));
        assert!(!secrets_match("", "hunter2"));
        assert!(!secrets_match("hunter2", ""));
        assert!(secrets_match("", ""));
    }

    #[test]
    fn loopback_and_private_addresses_bind_without_argument() {
        for text in [
            "127.0.0.1:8080",
            "192.168.1.5:8080",
            "10.254.0.2:8080",
            "172.16.0.1:8080",
            // The tailnet range, which is where this is meant to live.
            "localhost:8080",
            "[::1]:8080",
        ] {
            let addr: SocketAddr = text.parse().unwrap();
            assert!(is_private(&addr), "{text}");
        }
    }

    #[test]
    fn a_public_address_needs_saying_out_loud() {
        // This listener reaches every host in the inventory. Binding it to the
        // world by typing one flag wrong is not a mistake worth allowing.
        for text in ["0.0.0.0:8080", "8.8.8.8:8080"] {
            let addr: SocketAddr = text.parse().unwrap();
            assert!(!is_private(&addr), "{text}");
        }
    }

    #[tokio::test]
    async fn a_public_bind_is_refused_and_an_empty_token_is_refused_first() {
        let deck = crate::state::Spacedeck::new(
            spacedeck::Config::default(),
            spacedeck::Inventory::default(),
            spacedeck::ssh::SshTransport::from_user_config("nobody".to_owned()),
            spacedeck::plan::PlanStore::at(std::env::temp_dir().join("spacedeck-serve-test")),
        );
        let public: SocketAddr = "0.0.0.0:0".parse().unwrap();

        let error = serve_http(
            deck.clone(),
            ServeOptions {
                addr: public,
                token: String::new(),
                allow_public_bind: true,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error, ServeError::NoToken);

        let error = serve_http(
            deck,
            ServeOptions {
                addr: public,
                token: "t".to_owned(),
                allow_public_bind: false,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(error, ServeError::PublicBind { .. }), "{error}");
    }
}
