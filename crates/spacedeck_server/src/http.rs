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
//! There may be a second token, and it is the one to give a phone. The
//! read-only token authorises the `GET` routes, `resources/read` and the tools
//! that declare themselves read-only; every mutating route answers it 403 with
//! the reason, and every mutating tool refuses it by name. The two are not
//! interchangeable in the trail either: each record says which token acted, so
//! a fleet with a phone on it can tell the phone from the operator. Which token
//! a device gets is the operator's decision; this makes the decision possible.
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
use rmcp::handler::server::wrapper::Parameters;
use serde::Deserialize;
use serde_json::json;
use spacedeck::audit::{AuditEntry, Face};
use spacedeck::job::JobId;

use crate::state::{FaceError, Grant, Spacedeck};

/// How the listener is configured.
#[derive(Debug, Clone)]
pub struct ServeOptions {
    /// Where to listen.
    pub addr: SocketAddr,
    /// The bearer token every request must carry.
    pub token: String,
    /// A second token that authorises reads and nothing else.
    ///
    /// The listener reaches every host in the inventory, and the phone that
    /// installed the cockpit from a QR code carries whichever token it was
    /// given. This is the one to give it: it opens the `GET` routes,
    /// `resources/read` and the tools that declare themselves read-only, and
    /// every mutating route and tool refuses it with a reason. Which token the
    /// phone gets is the operator's choice; this makes the choice possible.
    pub readonly_token: Option<String>,
    /// Whether the caller knowingly asked for a non-loopback, non-private bind.
    pub allow_public_bind: bool,
    /// Directory holding the browser bundle, when one has been built.
    ///
    /// Served beside the compiled-in shell rather than instead of it: the shell
    /// is what tells a visitor the bundle is absent, and it has to keep working
    /// when it is.
    pub cockpit_dir: Option<std::path::PathBuf>,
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
            let octets = v4.octets();
            // Carrier-grade NAT is 100.64.0.0/**10**, which is where a Tailscale
            // address lives — not 100.0.0.0/8. Testing only the first octet, as
            // the first draft did, waved through 100.0.x and 100.128.x, both of
            // which are ordinary routable internet, so the acknowledgement this
            // function exists to demand was not being demanded.
            let cgnat = octets[0] == 100 && (64..=127).contains(&octets[1]);
            v4.is_loopback() || v4.is_private() || v4.is_link_local() || cgnat
        }
        std::net::IpAddr::V6(v6) => v6.is_loopback() || (v6.segments()[0] & 0xfe00) == 0xfc00,
    }
}

/// Compares two secrets without leaking their common prefix through timing.
#[must_use]
pub fn secrets_match(offered: &str, expected: &str) -> bool {
    // An empty expectation is not a secret and cannot be matched. `serve`
    // refuses to start without a token, but `router` is public so a test — or
    // any other consumer of this crate — can build the API without one, and
    // then every route on it, mutating included, answered an empty `Bearer`
    // header. The refusal belongs here rather than at one call site, because
    // this is the function that decides what "matches" means.
    if expected.is_empty() {
        return false;
    }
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
    readonly_token: Arc<Option<String>>,
    /// How many upgraded sockets are still waiting to prove who they are.
    ///
    /// The upgrade itself cannot be authenticated: a browser's `WebSocket`
    /// takes a URL and nothing else, so the token arrives as the first frame
    /// and the socket exists before it does. Unbounded, that is an accepted
    /// connection and a task per caller for the length of the deadline, for
    /// anyone who can reach the port. Bounded, it is a queue with a ceiling.
    unauthenticated_sockets: Arc<std::sync::atomic::AtomicUsize>,
}

impl IntoResponse for FaceError {
    fn into_response(self) -> Response {
        let status = match self.kind {
            crate::state::FaceErrorKind::Refused => StatusCode::BAD_REQUEST,
            crate::state::FaceErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (
            status,
            Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": false,
                // The classification an agent branches on, beside the sentence
                // a person reads.
                "code": self.code,
                "error": self.message,
            })),
        )
            .into_response()
    }
}

/// Which token the request carries, if either.
///
/// Returns the refusal rather than a bool so no caller can forget to build one,
/// and boxed because a `Response` is large and this is not a hot path.
fn authorised(headers: &HeaderMap, api: &Api) -> Result<Grant, Box<Response>> {
    match grant_of(headers, api) {
        Some(grant) => Ok(grant),
        None => Err(Box::new(
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "ok": false,
                    "error": "a valid bearer token is required",
                })),
            )
                .into_response(),
        )),
    }
}

/// [`authorised`], for a route that changes something.
///
/// The read-only token is refused here with 403 and a reason rather than 401:
/// the caller is authenticated and this is not what its token is for, and
/// telling it to try another token would be telling it to guess.
fn authorised_to_mutate(headers: &HeaderMap, api: &Api) -> Result<(), Box<Response>> {
    let grant = authorised(headers, api)?;
    if grant.may_mutate() {
        return Ok(());
    }
    Err(Box::new(
        (
            StatusCode::FORBIDDEN,
            Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": false,
                "error": "this is the read-only token: it opens the GET routes and the \
                          read-only tools, and this route changes something on the fleet",
            })),
        )
            .into_response(),
    ))
}

/// The token out of an `Authorization` header, whatever case the scheme is in.
///
/// RFC 7235 makes the scheme case-insensitive, and `strip_prefix("Bearer ")`
/// does not: a conformant client sending `bearer <token>` was refused with a
/// 401 that told it nothing about why.
fn bearer_token(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then_some(token)
}

/// Which of the listener's tokens the request presented.
///
/// Both comparisons run whichever matches, so the answer does not depend on
/// which token was tried first — the same reason the comparison itself is
/// constant-time.
fn grant_of(headers: &HeaderMap, api: &Api) -> Option<Grant> {
    let offered = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(bearer_token)
        .unwrap_or("");
    if secrets_match(offered, &api.token) {
        return Some(Grant::Full);
    }
    match api.readonly_token.as_deref() {
        Some(readonly) if !readonly.is_empty() && secrets_match(offered, readonly) => {
            Some(Grant::ReadOnly)
        }
        _ => None,
    }
}

/// What a plan's token is replaced by for a reader that could not spend it.
const REDACTED_TOKEN: &str = "(redacted: this token needs the full grant)";

/// Query parameters shared by the read endpoints.
#[derive(Debug, Deserialize)]
struct HostsQuery {
    hosts: Option<String>,
    /// Include jobs that have already finished.
    ///
    /// A finished job has left the target's active index, so listing them
    /// means reading job directories rather than one index per host — a
    /// different and more expensive read, which is why it is opt-in and not a
    /// filter applied to the answer.
    all: Option<bool>,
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
    /// Empty when `script` carries the payload.
    #[serde(default)]
    command: Vec<String>,
    /// A shell script body, run under `set -e`; one of the two, never both.
    script: Option<String>,
    plan_token: Option<String>,
}

/// Query parameters for the session list.
#[derive(Debug, Deserialize)]
struct SessionsQuery {
    hosts: Option<String>,
    include_exited: Option<bool>,
}

/// Query parameters for a session peek.
#[derive(Debug, Deserialize)]
struct PeekQuery {
    backend: Option<String>,
    lines: Option<u32>,
}

/// Query parameters for the history read.
#[derive(Debug, Deserialize)]
struct HistoryQuery {
    limit: Option<usize>,
    host: Option<String>,
    action: Option<String>,
    plans: Option<bool>,
    all_actors: Option<bool>,
}

/// Query parameters for the ledger totals.
#[derive(Debug, Deserialize)]
struct LedgerQuery {
    days: Option<u32>,
    by: Option<String>,
}

/// Query parameters for the idle read.
#[derive(Debug, Deserialize)]
struct GpusIdleQuery {
    hosts: Option<String>,
    window: Option<String>,
    threshold: Option<u32>,
}

/// Query parameters for the self-check.
#[derive(Debug, Deserialize)]
struct DoctorQuery {
    probe: Option<bool>,
}

/// The body of a cancel. The job is in the path.
#[derive(Debug, Deserialize)]
struct CancelBody {
    hosts: Option<String>,
    grace_secs: Option<u32>,
    plan_token: Option<String>,
}

/// The body of a submit.
#[derive(Debug, Deserialize)]
struct SubmitBody {
    /// The manifest, as inline TOML.
    manifest: String,
    drain: Option<bool>,
    /// Required, as on the MCP face: a retry after a timeout is the ordinary
    /// case, and without a token the retry places the work twice.
    idempotency_token: String,
    hosts: Option<String>,
    plan_token: Option<String>,
}

/// The body of a resume.
#[derive(Debug, Deserialize)]
struct ResumeBody {
    manifest_id: String,
    hosts: Option<String>,
    plan: Option<bool>,
    plan_token: Option<String>,
}

/// The body of a sync.
#[derive(Debug, Deserialize)]
struct SyncBody {
    profile: String,
    /// Report what would transfer and move nothing.
    plan: Option<bool>,
    plan_token: Option<String>,
}

/// The body of a one-off push.
#[derive(Debug, Deserialize)]
struct CopyBody {
    hosts: String,
    sources: Vec<String>,
    destination: String,
    exclude: Option<Vec<String>>,
    plan_token: Option<String>,
}

/// The body of a one-off pull.
#[derive(Debug, Deserialize)]
struct FetchBody {
    hosts: String,
    remote: String,
    into: String,
    exclude: Option<Vec<String>>,
    plan_token: Option<String>,
}

/// The body of a wake.
#[derive(Debug, Deserialize)]
struct WakeBody {
    hosts: String,
    via: Option<String>,
    plan_token: Option<String>,
}

/// The cockpit shell, compiled in.
///
/// Embedded rather than read from disk so that `spacedeck serve` is still one
/// binary with nothing beside it — the same property that makes the CLI easy to
/// drop onto a phone. The WASM bundle, when it exists, is the one thing that
/// does live beside it.
const SHELL: [(&str, &str, &str); 4] = [
    (
        "/",
        "text/html; charset=utf-8",
        include_str!("../assets/index.html"),
    ),
    (
        "/index.html",
        "text/html; charset=utf-8",
        include_str!("../assets/index.html"),
    ),
    (
        "/manifest.webmanifest",
        "application/manifest+json",
        include_str!("../assets/manifest.webmanifest"),
    ),
    (
        "/icon.svg",
        "image/svg+xml",
        include_str!("../assets/icon.svg"),
    ),
];

/// The service worker, served from the root on purpose.
///
/// A service worker's *scope* is the directory it was served from, so one
/// delivered from `/assets/sw.js` could not control `/` — the single commonest
/// reason an install silently does not work.
const SERVICE_WORKER: &str = include_str!("../assets/sw.js");

/// Builds the router.
///
/// Public so a test can drive it without opening a socket.
pub fn router(deck: Spacedeck, token: String) -> Router {
    router_with_cockpit(deck, token, None)
}

/// Builds the router with both tokens.
///
/// Public so a test can present each of them without opening a socket.
pub fn router_with_tokens(
    deck: Spacedeck,
    token: String,
    readonly_token: Option<String>,
    cockpit_dir: Option<std::path::PathBuf>,
) -> Router {
    build_router(deck, token, readonly_token, cockpit_dir)
}

/// Builds the router, optionally serving a built cockpit bundle from disk.
pub fn router_with_cockpit(
    deck: Spacedeck,
    token: String,
    cockpit_dir: Option<std::path::PathBuf>,
) -> Router {
    build_router(deck, token, None, cockpit_dir)
}

fn build_router(
    deck: Spacedeck,
    token: String,
    readonly_token: Option<String>,
    cockpit_dir: Option<std::path::PathBuf>,
) -> Router {
    let api = Api {
        deck,
        token: Arc::new(token),
        readonly_token: Arc::new(readonly_token),
        unauthenticated_sockets: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let mut router = Router::new();
    for (path, content_type, body) in SHELL {
        // The shell is public: it contains no fleet data, and a login screen
        // that needs a token to render is a login screen nobody can use.
        router = router.route(
            path,
            get(move || async move { ([(axum::http::header::CONTENT_TYPE, content_type)], body) }),
        );
    }
    // The bundle is files on disk rather than compiled in, because it is built
    // by a separate step and embedding it would make `cargo build` depend on a
    // wasm toolchain nobody needs to run the CLI.
    let mut router = router;
    if let Some(dir) = cockpit_dir {
        router = router.nest_service(
            "/cockpit.js",
            tower_http::services::ServeFile::new(dir.join("cockpit.js")),
        );
        router = router.nest_service(
            "/cockpit_bg.wasm",
            tower_http::services::ServeFile::new(dir.join("cockpit_bg.wasm")),
        );
    }
    let router = router
        .route(
            "/sw.js",
            get(|| async {
                (
                    [(axum::http::header::CONTENT_TYPE, "text/javascript")],
                    SERVICE_WORKER,
                )
            }),
        )
        .route("/health", get(health))
        .route("/api/v1/fleet", get(fleet))
        .route("/api/v1/jobs", get(jobs))
        .route("/api/v1/jobs/{id}/logs", get(logs))
        .route("/api/v1/sync", get(sync_profiles).post(run_sync))
        .route("/api/v1/copy", post(copy))
        .route("/api/v1/fetch", post(fetch))
        .route("/api/v1/schema", get(schema))
        .route("/api/v1/run", post(run))
        .route("/api/v1/events", get(events))
        // The routes the cockpit's `FleetOps` asks for. Each is an
        // adapter over the tool of the same name — one implementation, two
        // doors — and each notes its use under `Face::Server`, so a month of
        // phone use is a month the counter can read.
        .route("/api/v1/free", get(free))
        .route("/api/v1/ping/{host}", get(ping))
        .route("/api/v1/hosts/{host}", get(host_detail))
        .route("/api/v1/jobs/{id}", get(job_detail))
        .route("/api/v1/sessions", get(sessions))
        .route("/api/v1/sessions/{host}/{session}", get(peek))
        .route("/api/v1/history", get(history))
        .route("/api/v1/ledger", get(ledger))
        .route("/api/v1/doctor", get(doctor))
        .route("/api/v1/gpus/idle", get(gpus_idle))
        .route("/api/v1/plans", get(plans))
        .route("/api/v1/plans/{token}/revoke", post(revoke_plan))
        .route("/api/v1/jobs/{id}/cancel", post(cancel_job))
        .route("/api/v1/submit", post(submit))
        .route("/api/v1/resume", post(resume))
        .route("/api/v1/wake", post(wake))
        .with_state(api.clone());

    // Every request passes here on its way in, so the audit trail can say
    // which token acted without each handler remembering to. It refuses
    // nothing: the handlers own that, and a layer that answered 401 first
    // would also answer it for `/health` and for the cockpit bundle.
    let router = router.layer(axum::middleware::from_fn_with_state(
        api.clone(),
        note_grant,
    ));
    mount_mcp(router, api)
}

/// Puts the request's grant in scope for whatever it goes on to record.
async fn note_grant(
    State(api): State<Api>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    match grant_of(request.headers(), &api) {
        Some(grant) => crate::state::GRANT.scope(grant, next.run(request)).await,
        // No token, or one this listener does not know: the handler refuses
        // it, and there is no grant to name in a record that will not exist.
        None => next.run(request).await,
    }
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

    // Marked as served over a listener, so a tool call that reaches the
    // handler without the grant this mount inserts is refused rather than run
    //
    let deck = api.deck.clone().served_over_http();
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
    let grant = match authorised(request.headers(), &api) {
        Ok(grant) => grant,
        Err(response) => return *response,
    };
    // Into the request rather than into a task-local: the MCP service runs the
    // tool call on a task of its own, and rmcp carries the request's parts
    // into the call's context, so this is the one place the decision survives
    // to where the tool is refused.
    let mut request = request;
    request.extensions_mut().insert(grant);
    crate::state::GRANT.scope(grant, next.run(request)).await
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

/// The `spacedeck schema` document: every verb, argument and exit code.
///
/// Behind the token like every other API request: the document names every
/// verb and flag, which is a map of the surface, and a map is for the holder
/// of the key.
async fn schema(State(api): State<Api>, headers: HeaderMap) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "schema");
    match api.deck.schema() {
        Some(schema) => Json(schema.as_ref().clone()).into_response(),
        None => {
            FaceError::internal("the schema document was not attached to this server".to_owned())
                .into_response()
        }
    }
}

/// The sync profiles this server's own configuration declares.
///
/// Read-only, and it moves nothing: a profile is a declaration, and listing the
/// declarations is not running them.
///
/// Served from the server rather than read by the client, because the
/// *server's* configuration is the authoritative one for the fleet being
/// driven. Before it, `tui --remote` filled its Sync tab from the local config
/// — so a laptop showed its own profiles while acting on somebody else's fleet
/// — and the browser cockpit, which has no local config at all, showed an empty
/// tab. Same views, two targets, different answers.
async fn sync_profiles(State(api): State<Api>, headers: HeaderMap) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let profiles: Vec<_> = api
        .deck
        .config()
        .sync
        .iter()
        .map(|(name, profile)| {
            json!({
                "name": name,
                "direction": profile.direction.to_string(),
                // A profile whose endpoint does not parse still has a name, and
                // a Sync tab that omits it is how a broken profile becomes
                // invisible rather than obviously broken.
                "host_set": profile.host_set(name).unwrap_or_else(|_| "?".to_owned()),
            })
        })
        .collect();
    Json(json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": true,
        "command": "sync_profiles",
        "results": profiles,
        "summary": { "total": profiles.len() },
    }))
    .into_response()
}

/// A telemetry sweep of a host set: reachability, load, memory, disk and GPUs.
///
/// The same sample `status` and `gpus` print, in the envelope. It is a live
/// sweep and costs a connection per host, which is why the cockpit polls it on
/// a timer rather than per keystroke.
async fn fleet(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<HostsQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let hosts = match api.deck.hosts(query.hosts.as_deref().unwrap_or("@all")) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let telemetry = api.deck.sampler();
    let samples = telemetry
        .sample(
            api.deck.transport(),
            &hosts,
            api.deck.config().defaults.max_concurrent,
        )
        .await;
    // The trend behind each row, from the ring this sweep just appended to,
    // so the web cockpit draws the same sparkline the terminal one does.
    let trends = api.deck.trends(&hosts);
    // Reachability, not a constant. This said `ok: true` for a fleet with
    // three machines down, while `spacedeck status --json` over the same core
    // said `false` and exited 3 — so the cockpit's own fleet view could not
    // tell a healthy fleet from a dead one by the field that exists to say it.
    // A `jobs` or `logs` query answers `true` whatever it found, deliberately;
    // a host that never answered is not a finding, it is the query failing for
    // that host.
    let unreachable = samples.iter().filter(|s| !s.reachable).count();
    Json(json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": unreachable == 0,
        "command": "status",
        "results": samples,
        "trends": trends,
        "summary": {
            "total": samples.len(),
            "reachable": samples.len() - unreachable,
            "unreachable": unreachable,
        },
    }))
    .into_response()
}

/// Every job the host set is carrying, with its state, placement and age.
///
/// Fans out with a bound rather than asking hosts one at a time, so a fleet
/// with one machine down costs one timeout instead of N.
async fn jobs(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<HostsQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let hosts = match api.deck.hosts(query.hosts.as_deref().unwrap_or("@all")) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let client = api.deck.job_client();
    // Fanned out, like the CLI's `jobs`. Polled one at a time this endpoint
    // paid every unreachable host's `connect_timeout` in series: against a
    // fleet with sixteen hosts down it took 16.98s, where `spacedeck jobs`
    // answered the same question in 1.02s. Both cockpits read this, so the
    // whole Jobs view waited out the arithmetic.
    // Collected with a loop rather than a closure: a closure here has to
    // satisfy a higher-ranked bound the borrow of `client` cannot meet, and
    // axum rejects the handler rather than the call.
    let scope = if query.all.unwrap_or(false) {
        spacedeck::launch::PollScope::All
    } else {
        spacedeck::launch::PollScope::Active
    };
    let mut pending = Vec::with_capacity(hosts.len());
    for host in &hosts {
        pending.push(client.poll_scoped(host, &[], scope));
    }
    let polled =
        spacedeck::fanout::buffered(pending, spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY).await;

    let mut rows = Vec::new();
    let mut unreachable = 0usize;
    for (host, result) in hosts.iter().zip(polled) {
        let Ok(report) = result else {
            // Counted, not merely skipped. A host that could not be polled
            // contributes no rows, and without saying so the answer is a
            // shorter list that looks complete — the cockpit's Jobs view then
            // shows a quiet fleet rather than an unreachable one.
            unreachable += 1;
            continue;
        };
        for observation in &report.jobs {
            rows.push(json!({
                "job_id": observation.id,
                "host": host.name,
                "status": observation.reconcile(&report.boot_id).to_string(),
                // The label and the manifest, which `HttpOps` has always read
                // from this response and which this response never sent — so
                // the Jobs view showed them in the terminal build and left the
                // columns empty in the browser. The poll carries both now, so
                // they cost nothing to include.
                "tag": observation.tag,
                "manifest_id": observation.manifest,
                "gang_id": observation.gang,
            }));
        }
    }
    Json(json!({
        "schema": spacedeck::contract::SCHEMA,
        // The query succeeded whatever the jobs did, which is the exit-code
        // rule; a host that could not be *asked* is a different thing and is
        // what `unreachable` reports. Its CLI twin has carried this summary
        // from the start.
        "ok": true,
        "command": "jobs",
        "results": rows,
        "summary": {
            "total": rows.len(),
            "hosts": hosts.len(),
            "unreachable": unreachable,
        },
    }))
    .into_response()
}

/// A slice of one job's log, by byte offset.
///
/// Answers `next_offset` and `generation` beside the text: a follower pays only
/// for new bytes, and a changed generation is how it learns the file was
/// rotated or truncated under it rather than silently re-reading old output.
async fn logs(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<LogQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let Ok(job) = JobId::parse(&id) else {
        return FaceError::refused(format!("{id:?} is not a job id")).into_response();
    };
    let hosts = match api.deck.hosts(query.hosts.as_deref().unwrap_or("@all")) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let client = api.deck.job_client();
    let offset = query.offset.unwrap_or(0);
    // Capped here as well as in the core: a caller that asks for a gigabyte
    // should get a bounded answer rather than a bounded wait.
    let max_bytes = query.max_bytes.unwrap_or(64 * 1024).min(1024 * 1024);

    // The search for the host holding this job is fanned out for the same
    // reason the jobs listing is: walked serially it paid every switched-off
    // machine's `connect_timeout` before trying the next, so the cockpit's Log
    // view waited on the whole fleet to read one file. `buffered` keeps the
    // hosts' order, so the host that answers for a job is still the first one
    // in the inventory that has it, exactly as before.
    let mut pending = Vec::with_capacity(hosts.len());
    for host in &hosts {
        pending.push(client.poll(host, std::slice::from_ref(&job)));
    }
    let polled =
        spacedeck::fanout::buffered(pending, spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY).await;

    for (host, result) in hosts.iter().zip(polled) {
        let Ok(report) = result else {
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
            Err(error) => FaceError::internal(error.to_string()).into_response(),
        };
    }
    FaceError::coded(
        spacedeck::contract::ErrorCode::NotFound,
        format!("no job {job} on any host in that set"),
    )
    .into_response()
}

/// Fan-out exec over HTTP, behind the plan gate.
///
/// The one mutating REST endpoint, and the reason the gate exists on this face:
/// a request that would reach more hosts than `autoconfirm_max_hosts` is
/// answered with a plan and a token rather than executed, and the same token is
/// spendable from any face because the plan store is shared.
async fn run(State(api): State<Api>, headers: HeaderMap, Json(body): Json<RunBody>) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    let (script, recorded) = match crate::state::run_payload(&body.command, body.script.as_deref())
    {
        Ok(payload) => payload,
        Err(error) => return error.into_response(),
    };
    let hosts = match api.deck.exec_hosts(&body.hosts) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
    let summary = format!(
        "run {} on {} host(s): {}",
        spacedeck::render::sh_display(&recorded),
        names.len(),
        names.join(", ")
    );
    // The same gate the MCP face passes through, from the same store: a plan
    // minted over HTTP can be confirmed from the CLI and the other way round.
    match api.deck.gate(&crate::state::Gate {
        // `Face::Server`, not `Face::Mcp`. The gate hardcoded the MCP face, so
        // every plan the cockpit or a browser produced over HTTP was filed
        // under a face that had not been used.
        face: Face::Server,
        action: "run",
        token: body.plan_token.as_deref(),
        summary: &summary,
        on: &body.hosts,
        argv: recorded.clone(),
        hosts: &names,
        payload: json!({"hosts": body.hosts, "command": body.command, "script": body.script}),
    }) {
        Ok(Some(plan)) => return (StatusCode::ACCEPTED, Json(plan)).into_response(),
        Ok(None) => {}
        Err(error) => return error.into_response(),
    }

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
        Err(error) => return FaceError::internal(error.to_string()).into_response(),
    };
    api.deck.record(
        &AuditEntry::new(Face::Server, "run")
            .on(&body.hosts)
            .hosts(names)
            .argv(recorded)
            .summary(spacedeck::contract::Summary::of(&results)),
    );
    Json(spacedeck::contract::Envelope::new("run", results)).into_response()
}

/// Runs one of the MCP face's tools as an HTTP route.
///
/// The whole of the parity: a route is the tool of the same name, entered
/// under `Face::Server` so the trail and the counter say which door was used,
/// with the tool's refusal read back as this face's own. What each handler
/// below adds is the shape of the request — a path segment, a query, a body —
/// which is the only thing that genuinely differs between the two.
async fn served<F, T>(api: &Api, verb: &str, call: F) -> Response
where
    F: std::future::Future<
        Output = Result<rmcp::handler::server::wrapper::Json<T>, rmcp::ErrorData>,
    >,
    T: serde::Serialize,
{
    api.deck.note_usage(Face::Server, verb);
    match crate::state::FACE.scope(Face::Server, call).await {
        Ok(rmcp::handler::server::wrapper::Json(body)) => {
            // Through `Value` rather than straight to a response body: the
            // status depends on what the answer *is*, and a plan and a result
            // are two variants of one type.
            let Ok(body) = serde_json::to_value(&body) else {
                return FaceError::internal("this answer could not be rendered as JSON")
                    .into_response();
            };
            // A plan is not a result: the gate answers 202 over this face, as
            // `POST /api/v1/run` already did, so a client can branch on the
            // status before it parses anything.
            if body.get("confirmation_required") == Some(&json!(true)) {
                (StatusCode::ACCEPTED, Json(body)).into_response()
            } else {
                Json(body).into_response()
            }
        }
        Err(error) => FaceError::from(error).into_response(),
    }
}

/// Free capacity per host: a lease fact, not a telemetry one.
async fn free(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<HostsQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::FreeSlotsArgs {
        hosts: query.hosts,
        require: None,
        min_free_mem_mb: None,
    };
    served(&api, "free", api.deck.free_slots(Parameters(args))).await
}

/// One host's reachability, as the fleet sweep sees it.
async fn ping(State(api): State<Api>, headers: HeaderMap, Path(host): Path<String>) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::HostsArgs { hosts: Some(host) };
    served(&api, "ping", api.deck.fleet_status(Parameters(args))).await
}

/// What the capability probe says about one host.
async fn host_detail(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(host): Path<String>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::ConfigCheckArgs { hosts: Some(host) };
    served(&api, "host", api.deck.config_check(Parameters(args))).await
}

/// One job's record, wherever on the fleet it is.
async fn job_detail(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<HostsQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::JobStatusArgs {
        job_id: Some(id),
        manifest_id: None,
        gang_id: None,
        hosts: query.hosts,
    };
    served(&api, "job", api.deck.job_status(Parameters(args))).await
}

/// The terminal sessions on every host in the set.
async fn sessions(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<SessionsQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::ListSessionsArgs {
        hosts: query.hosts,
        include_exited: query.include_exited,
    };
    served(&api, "sessions", api.deck.list_sessions(Parameters(args))).await
}

/// One session's visible pane, without attaching to it.
async fn peek(
    State(api): State<Api>,
    headers: HeaderMap,
    Path((host, session)): Path<(String, String)>,
    Query(query): Query<PeekQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::PeekSessionArgs {
        host,
        session,
        backend: query.backend,
        lines: query.lines,
    };
    served(&api, "peek", api.deck.peek_session(Parameters(args))).await
}

/// What was run against this fleet, newest first.
async fn history(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<HistoryQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::HistoryArgs {
        limit: query.limit,
        host: query.host,
        action: query.action,
        plans: query.plans,
        all_actors: query.all_actors,
    };
    api.deck.note_usage(Face::Server, "history");
    match crate::state::FACE
        .scope(Face::Server, async { api.deck.history(Parameters(args)) })
        .await
    {
        Ok(rmcp::handler::server::wrapper::Json(body)) => Json(body).into_response(),
        Err(error) => FaceError::from(error).into_response(),
    }
}

/// Slot-hours by manifest, actor or host.
async fn ledger(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<LedgerQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::LedgerArgs {
        days: query.days,
        by: query.by,
    };
    served(&api, "ledger", api.deck.ledger(Parameters(args))).await
}

/// Why this machine cannot do what it is being asked to do.
async fn doctor(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<DoctorQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::DoctorArgs { probe: query.probe };
    served(&api, "doctor", api.deck.doctor(Parameters(args))).await
}

/// The cards the telemetry ring saw idle for a whole window.
async fn gpus_idle(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<GpusIdleQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::GpusIdleArgs {
        hosts: query.hosts,
        window: query.window,
        threshold: query.threshold,
    };
    served(&api, "gpus_idle", api.deck.gpus_idle(Parameters(args))).await
}

/// The plan tokens this fleet has minted and not yet consumed.
async fn plans(State(api): State<Api>, headers: HeaderMap) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let may_mutate = grant_of(&headers, &api).is_some_and(Grant::may_mutate);
    api.deck.note_usage(Face::Server, "plans");
    match crate::state::FACE
        .scope(Face::Server, async { api.deck.plans_list() })
        .await
    {
        Ok(rmcp::handler::server::wrapper::Json(mut body)) => {
            if !may_mutate {
                // The read-only token is the one handed to a phone from a QR
                // code, and a pending plan is an authorisation waiting to be
                // spent. Confirming still needs the mutating token, so the
                // token here is not a key the reader can turn — but it is the
                // name of one, and a credential a holder cannot use is a
                // credential they should not be handed. What is left is what
                // the same holder can already read through `history`: which
                // verb is waiting, on which hosts, and in what words.
                for plan in &mut body.plans {
                    REDACTED_TOKEN.clone_into(&mut plan.token);
                }
            }
            Json(body).into_response()
        }
        Err(error) => FaceError::from(error).into_response(),
    }
}

/// Withdraw a plan token before it is used or expires.
async fn revoke_plan(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(token): Path<String>,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "plans revoke");
    let args = crate::mcp::PlansRevokeArgs { plan_token: token };
    // No gate of its own: revoking removes an authorisation, so the failure
    // mode is that something does not happen.
    let rmcp::handler::server::wrapper::Json(body) = crate::state::FACE
        .scope(Face::Server, async {
            api.deck.plans_revoke(Parameters(args))
        })
        .await;
    Json(body).into_response()
}

/// Stop a job, killing its whole process group.
async fn cancel_job(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<CancelBody>,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::JobCancelArgs {
        job_id: Some(id),
        manifest_id: None,
        gang_id: None,
        hosts: body.hosts,
        grace_secs: body.grace_secs,
        plan_token: body.plan_token,
    };
    served(&api, "job_cancel", api.deck.job_cancel(Parameters(args))).await
}

/// Queue a manifest's jobs onto the fleet.
async fn submit(
    State(api): State<Api>,
    headers: HeaderMap,
    Json(body): Json<SubmitBody>,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::SubmitArgs {
        manifest: body.manifest,
        drain: body.drain,
        idempotency_token: body.idempotency_token,
        hosts: body.hosts,
        plan_token: body.plan_token,
    };
    served(&api, "submit", api.deck.submit(Parameters(args))).await
}

/// Re-adopt a half-drained manifest and place what fits.
async fn resume(
    State(api): State<Api>,
    headers: HeaderMap,
    Json(body): Json<ResumeBody>,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::ResumeArgs {
        manifest_id: body.manifest_id,
        hosts: body.hosts,
        plan: body.plan,
        plan_token: body.plan_token,
    };
    served(&api, "resume", api.deck.resume(Parameters(args))).await
}

/// Execute a named sync profile, or plan it.
async fn run_sync(
    State(api): State<Api>,
    headers: HeaderMap,
    Json(body): Json<SyncBody>,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    if body.plan.unwrap_or(false) {
        let args = crate::mcp::SyncArgs {
            profile: body.profile,
            plan_token: None,
        };
        return served(&api, "sync_plan", api.deck.sync_plan(Parameters(args))).await;
    }
    let args = crate::mcp::SyncArgs {
        profile: body.profile,
        plan_token: body.plan_token,
    };
    served(&api, "sync", api.deck.sync(Parameters(args))).await
}

/// Send local files to a host set, without a profile.
///
/// "Local" is the server's machine, not the browser's: this face runs where
/// the files are, and a phone asking for a copy is asking the server
/// to send its own files.
async fn copy(State(api): State<Api>, headers: HeaderMap, Json(body): Json<CopyBody>) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::CopyArgs {
        hosts: body.hosts,
        sources: body.sources,
        destination: body.destination,
        exclude: body.exclude,
        plan_token: body.plan_token,
    };
    served(&api, "copy", api.deck.copy(Parameters(args))).await
}

/// Bring a path back from each host, without a profile.
async fn fetch(
    State(api): State<Api>,
    headers: HeaderMap,
    Json(body): Json<FetchBody>,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::FetchArgs {
        hosts: body.hosts,
        remote: body.remote,
        into: body.into,
        exclude: body.exclude,
        plan_token: body.plan_token,
    };
    served(&api, "fetch", api.deck.fetch(Parameters(args))).await
}

/// Wake hosts that are off.
async fn wake(State(api): State<Api>, headers: HeaderMap, Json(body): Json<WakeBody>) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    let args = crate::mcp::WakeArgs {
        hosts: body.hosts,
        via: body.via,
        plan_token: body.plan_token,
    };
    served(&api, "wake", api.deck.wake(Parameters(args))).await
}

/// The event stream the cockpit subscribes to.
///
/// NDJSON objects over a WebSocket, one per message, matching the core's
/// streaming shape. The server is the party that polls the fleet; the
/// events exist only while it runs, which is why the intended deployment is an
/// always-on host rather than a laptop.
async fn events(State(api): State<Api>, headers: HeaderMap, upgrade: WebSocketUpgrade) -> Response {
    // A browser cannot put a header on an upgrade — `WebSocket` takes a URL
    // and nothing else — so the cockpit this route was written for could not
    // authenticate to it at all, and the route had no consumer. The header is
    // still honoured, for the clients that can send one; anything else sends
    // the token as its first frame and gets nothing until it does.
    let pre_authorised = authorised(&headers, &api).is_ok();
    if !pre_authorised {
        // Claimed before the upgrade, released by `stream_events` once the
        // token frame has been read — or once the deadline has passed without
        // one. Refusing here costs the caller a 503 and costs this process
        // nothing; accepting past the ceiling costs a task and a socket.
        let waiting = api
            .unauthenticated_sockets
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if waiting >= MAX_UNAUTHENTICATED_SOCKETS {
            api.unauthenticated_sockets
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "ok": false,
                    "code": "refused",
                    "error": format!(
                        "too many connections are waiting to authenticate; the limit is {MAX_UNAUTHENTICATED_SOCKETS}"
                    ),
                })),
            )
                .into_response();
        }
    }
    upgrade.on_upgrade(move |socket| stream_events(api, socket, pre_authorised))
}

/// How long a client has to send its token before the socket is closed.
///
/// Short: the frame is the first thing a client sends, and a socket waiting on
/// one is a socket an unauthenticated party is holding open.
const TOKEN_FRAME_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

/// How many sockets may be waiting for their token frame at once.
///
/// One cockpit reconnecting is one socket; a phone, a laptop and a tab are
/// three. Sixteen is far above what an operator's own fleet produces and far
/// below what an unauthenticated caller needs to make the ceiling interesting.
const MAX_UNAUTHENTICATED_SOCKETS: usize = 16;

/// Gives a waiting socket's place back, whichever way the wait ended.
struct ReleaseOnDrop(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

async fn stream_events(api: Api, socket: axum::extract::ws::WebSocket, pre_authorised: bool) {
    use axum::extract::ws::Message;
    use futures::{SinkExt as _, StreamExt as _};

    // Split, so the socket can be read while it is being written. The first
    // draft only wrote: a client that went away was noticed a sweep late, a
    // close frame was never answered, and the token frame below had nowhere
    // to arrive.
    let (mut sink, mut stream) = socket.split();

    if !pre_authorised {
        // Released however this block ends, so a refused or silent caller frees
        // its place in the queue rather than holding it for the process's life.
        let _release = ReleaseOnDrop(Arc::clone(&api.unauthenticated_sockets));
        let first = tokio::time::timeout(TOKEN_FRAME_DEADLINE, stream.next()).await;
        // No frame, the wrong kind of frame, or nothing within the deadline:
        // closed without a word about which it was.
        let Ok(Some(Ok(Message::Text(offered)))) = first else {
            let _ = sink.close().await;
            return;
        };
        // Either token opens the stream: it is a read, and the read-only
        // token is what a phone watching the fleet carries.
        let matches_full = secrets_match(offered.trim(), &api.token);
        let matches_readonly = api.readonly_token.as_deref().is_some_and(|readonly| {
            !readonly.is_empty() && secrets_match(offered.trim(), readonly)
        });
        if !matches_full && !matches_readonly {
            let _ = sink.close().await;
            return;
        }
    }

    let telemetry = api.deck.sampler();
    let Ok(hosts) = api.deck.hosts("@all") else {
        return;
    };
    loop {
        // The sampler is the process's own, so a second subscriber inside the
        // cache's window is answered from it rather than costing the fleet a
        // second sweep.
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
            if sink.send(Message::Text(line.into())).await.is_err() {
                return;
            }
        }
        // Read as well as write, so a close arrives when it is sent rather
        // than a sweep later. Anything else the client says is ignored: this
        // socket carries telemetry outward and takes no commands.
        tokio::select! {
            frame = stream.next() => match frame {
                None | Some(Err(_) | Ok(Message::Close(_))) => return,
                Some(Ok(_)) => {}
            },
            () = tokio::time::sleep(spacedeck::schedule::IDLE_POLL_INTERVAL) => {}
        }
    }
}

/// The checks that stop a listener before it starts.
///
/// Public so a caller can run them *before* announcing that it is serving. The
/// CLI printed "serving on ..." and then called `serve_http`, which refused a
/// public bind or an empty token — so both failures that prevent a listener
/// starting were announced as a successful start first.
///
/// # Errors
///
/// [`ServeError::NoToken`] for an empty token, [`ServeError::PublicBind`] for a
/// non-private address nobody asked for.
pub fn check_servable(options: &ServeOptions) -> Result<(), ServeError> {
    if options.token.is_empty() {
        return Err(ServeError::NoToken);
    }
    if !is_private(&options.addr) && !options.allow_public_bind {
        return Err(ServeError::PublicBind { addr: options.addr });
    }
    Ok(())
}

/// Serves until the process is stopped.
///
/// # Errors
///
/// [`ServeError`] for a refused bind or a missing token.
pub async fn serve_http(deck: Spacedeck, options: ServeOptions) -> Result<(), ServeError> {
    check_servable(&options)?;
    let listener = tokio::net::TcpListener::bind(options.addr)
        .await
        .map_err(|e| ServeError::Bind {
            addr: options.addr,
            message: e.to_string(),
        })?;
    let app = build_router(
        deck,
        options.token,
        options.readonly_token,
        options.cockpit_dir,
    );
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
        // Not a match, and this is the whole of `router` takes a token by
        // value and cannot refuse an empty one on a caller's behalf, so an
        // empty expectation used to let an empty header through with a full
        // grant.
        assert!(!secrets_match("", ""));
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
        for text in [
            "0.0.0.0:8080",
            "8.8.8.8:8080",
            // 100.64.0.0/**10**, not 100.0.0.0/8. Testing the first octet
            // alone — which the first draft did — waved these through as if
            // they were tailnet addresses. They are ordinary internet.
            "100.0.0.1:8080",
            "100.63.255.255:8080",
            "100.128.0.1:8080",
            "100.255.255.255:8080",
        ] {
            let addr: SocketAddr = text.parse().unwrap();
            assert!(!is_private(&addr), "{text}");
        }
    }

    #[test]
    fn the_carrier_grade_nat_range_is_its_real_boundaries() {
        for text in ["100.64.0.0:1", "100.100.100.100:1", "100.127.255.255:1"] {
            let addr: SocketAddr = text.parse().unwrap();
            assert!(is_private(&addr), "{text}");
        }
    }

    #[tokio::test]
    async fn a_public_bind_is_refused_and_an_empty_token_is_refused_first() {
        let deck = crate::state::Spacedeck::new(
            spacedeck::Config::default(),
            spacedeck::Inventory::default(),
            spacedeck::ssh::SshTransport::from_user_config("nobody".to_owned()),
            spacedeck::plan::PlanStore::at(
                std::env::temp_dir().join(format!("spacedeck-serve-test-{}", std::process::id())),
            ),
            None,
            None,
        );
        let public: SocketAddr = "0.0.0.0:0".parse().unwrap();

        let error = serve_http(
            deck.clone(),
            ServeOptions {
                addr: public,
                token: String::new(),
                readonly_token: None,
                allow_public_bind: true,
                cockpit_dir: None,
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
                readonly_token: None,
                allow_public_bind: false,
                cockpit_dir: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(error, ServeError::PublicBind { .. }), "{error}");
    }
}
