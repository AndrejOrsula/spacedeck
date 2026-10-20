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
    #[error(
        "{addr} is not a loopback or private address; this listener reaches every host in the inventory, so pass --allow-public-bind if that is really what you want"
    )]
    PublicBind {
        /// The address asked for.
        addr: SocketAddr,
    },
    /// No token was supplied.
    #[error("a bearer token is required: set SPACEDECK_SERVE_TOKEN or pass --token")]
    NoToken,
    /// A token is longer than the event stream's first frame may be.
    ///
    /// A browser authenticates its event socket only with that frame, which is
    /// capped at [`MAX_CLIENT_FRAME_BYTES`]; a longer token would serve every
    /// route but leave the cockpit unable to subscribe.
    #[error(
        "the {which} is {length} bytes; the browser cockpit sends it as one WebSocket frame of at most {max} bytes, so it could never subscribe to events"
    )]
    TokenTooLong {
        /// Which token: `bearer token` or `read-only token`.
        which: &'static str,
        /// Its length in bytes.
        length: usize,
        /// The longest token the event stream accepts.
        max: usize,
    },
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

/// Compares two secrets without leaking their common prefix or the expected
/// secret's length through timing.
#[must_use]
pub fn secrets_match(offered: &str, expected: &str) -> bool {
    use sha2::Digest as _;

    // An empty expectation is not a secret and cannot be matched. `serve`
    // refuses to start without a token, but `router` is public so a test — or
    // any other consumer of this crate — can build the API without one, and
    // then every route on it, mutating included, answered an empty `Bearer`
    // header. The refusal belongs here rather than at one call site, because
    // this is the function that decides what "matches" means.
    if expected.is_empty() {
        return false;
    }
    // Compare digests, never the secrets themselves. An early return on a
    // length mismatch let a caller find the operator-chosen token's length by
    // timing. The digests are always 32 bytes; hashing costs time in each
    // input's own length, the offered one the caller's and the expected one
    // the same on every request, so no choice of input reveals it.
    let offered = sha2::Sha256::digest(offered.as_bytes());
    let expected = sha2::Sha256::digest(expected.as_bytes());
    // Fold every byte into one accumulator, so the loop runs the same number of
    // times whatever the input. An early `return false` on the first mismatch
    // turns the token into something guessable one byte at a time.
    let mut difference = 0u8;
    for (a, b) in offered.iter().zip(expected.iter()) {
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
    /// How many event streams have completed authentication and are active.
    ///
    /// This is separate from the pre-authentication ceiling: a browser must
    /// first upgrade before it can send its token, while a client that can set
    /// headers can be admitted or refused at the HTTP boundary.
    authenticated_sockets: Arc<std::sync::atomic::AtomicUsize>,
    /// Each peer address's share of the pre-authentication queue.
    pending_peers: PeerSlots,
}

impl IntoResponse for FaceError {
    fn into_response(self) -> Response {
        let status = match self.code {
            // A read that could not establish an authoritative answer is a
            // gateway failure even when the shared operation reports an
            // internal error. The code is the structured contract;
            // flattening it to 500 makes a retryable unavailable fleet look
            // like a broken server.
            spacedeck::contract::ErrorCode::Unreachable => StatusCode::SERVICE_UNAVAILABLE,
            // What was asked for is not there: the catalog's own word for it
            // is "HTTP 404", and a missing sync profile, replay record or job
            // answered 400 beside a `not_found` code.
            spacedeck::contract::ErrorCode::NotFound => StatusCode::NOT_FOUND,
            _ => match self.kind {
                crate::state::FaceErrorKind::Refused => StatusCode::BAD_REQUEST,
                crate::state::FaceErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
            },
        };
        let mut body = serde_json::Map::from_iter([
            (
                "schema".to_owned(),
                serde_json::Value::String(spacedeck::contract::SCHEMA.to_owned()),
            ),
            ("ok".to_owned(), serde_json::Value::Bool(false)),
            (
                "code".to_owned(),
                serde_json::Value::String(self.code.to_string()),
            ),
            ("error".to_owned(), serde_json::Value::String(self.message)),
        ]);
        // Shared operations can carry bounded host/retry evidence. Preserve
        // those fields at the REST boundary so both faces expose the same
        // failure classification; the canonical envelope fields above win if
        // a delegated payload ever names one of them.
        if let Some(data) = self.data {
            match data {
                serde_json::Value::Object(fields) => {
                    for (key, value) in fields {
                        body.entry(key).or_insert(value);
                    }
                }
                value => {
                    body.insert("details".to_owned(), value);
                }
            }
        }
        (status, Json(serde_json::Value::Object(body))).into_response()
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
                    // Listener codes beside the operation catalog:
                    // every refusal on this face carries one, and these three
                    // — `unauthorized`, `refused`, `timeout` — are about the
                    // request's credentials and delivery, not the operation.
                    "code": "unauthorized",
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
                // The word the MCP face already sends in `data.code` for the
                // same refusal.
                "code": "refused",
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

// Every query struct below refuses a key it does not declare. They
// ignored one before, and an ignored `?on=a` — the CLI's spelling — fanned
// out to the whole fleet and answered for hosts nobody asked about. `on` is
// accepted as the alias of `hosts`, as the MCP tools accept it. Each route
// has its own struct, so a key one route reads is not silently accepted by
// another, and every field carries a doc comment: the HTTP reference page is
// generated from them, and a field without one stops generation.

/// The query of a read that takes no parameters: none, and any key refused.
///
/// Without an extractor a route never looks at its query, so `/hosts/a?hosts=b`
/// or `/ping/a?timeout=5` silently did the default.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NoQuery {}

/// Query parameters for the fleet sweep.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FleetQuery {
    /// Host-set expression to sweep. Defaults to `@all`.
    #[serde(alias = "on")]
    hosts: Option<String>,
}

/// Query parameters for the job listing.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct JobsQuery {
    /// Host-set expression to list. Defaults to `@all`.
    #[serde(alias = "on")]
    hosts: Option<String>,
    /// Include jobs that have already finished.
    ///
    /// A finished job has left the target's active index, so listing them
    /// means reading job directories rather than one index per host — a
    /// different and more expensive read, which is why it is opt-in and not a
    /// filter applied to the answer.
    all: Option<bool>,
}

/// Query parameters for the free-capacity read.
#[derive(Debug, Deserialize)]
#[serde(from = "FreeQueryInput", deny_unknown_fields)]
struct FreeQuery {
    /// Host-set expression to read. Defaults to `@all`.
    #[serde(alias = "on")]
    hosts: Option<String>,
    /// Tags every free-slot candidate must carry. Each value may be
    /// comma-separated (`gpu,fast`), and repeated `require` keys are merged.
    require: Option<Vec<String>>,
    /// Minimum free memory, in MiB, for every free-slot candidate.
    min_free_mem_mb: Option<u64>,
}

#[derive(Debug)]
struct FreeQueryInput {
    hosts: Option<String>,
    require: Option<Vec<String>>,
    min_free_mem_mb: Option<u64>,
}

impl From<FreeQueryInput> for FreeQuery {
    fn from(input: FreeQueryInput) -> Self {
        Self {
            hosts: input.hosts,
            require: input.require,
            min_free_mem_mb: input.min_free_mem_mb,
        }
    }
}

impl<'de> Deserialize<'de> for FreeQueryInput {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct FreeQueryVisitor;

        impl<'de> serde::de::Visitor<'de> for FreeQueryVisitor {
            type Value = FreeQueryInput;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("free-capacity query parameters")
            }

            fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
            where
                M: serde::de::MapAccess<'de>,
            {
                let mut hosts = None;
                let mut hosts_seen = false;
                let mut require = None;
                let mut min_free_mem_mb = None;
                let mut min_free_mem_seen = false;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "hosts" | "on" => {
                            if hosts_seen {
                                return Err(serde::de::Error::duplicate_field("hosts"));
                            }
                            hosts_seen = true;
                            hosts = Some(map.next_value()?);
                        }
                        "require" => {
                            let value = map.next_value::<String>()?;
                            append_comma_list(&mut require, &value);
                        }
                        "min_free_mem_mb" => {
                            if min_free_mem_seen {
                                return Err(serde::de::Error::duplicate_field("min_free_mem_mb"));
                            }
                            min_free_mem_seen = true;
                            min_free_mem_mb = Some(map.next_value()?);
                        }
                        _ => {
                            return Err(serde::de::Error::unknown_field(
                                &key,
                                &["hosts", "on", "require", "min_free_mem_mb"],
                            ));
                        }
                    }
                }

                Ok(FreeQueryInput {
                    hosts,
                    require,
                    min_free_mem_mb,
                })
            }
        }

        deserializer.deserialize_map(FreeQueryVisitor)
    }
}

/// Adds one comma-separated query value to the merged `require` list.
///
/// Empty items are dropped, so `require=` asks for nothing. This is applied to
/// each occurrence, making `require=gpu&require=fast` equivalent to
/// `require=gpu,fast` while unknown keys and duplicate aliases remain refused.
fn append_comma_list(list: &mut Option<Vec<String>>, value: &str) {
    let values = list.get_or_insert_with(Vec::new);
    values.extend(
        value
            .split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
            .map(str::to_owned),
    );
}

/// Query parameters for one job's record.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct JobQuery {
    /// Host-set expression to search. Defaults to `@all`.
    #[serde(alias = "on")]
    hosts: Option<String>,
}

/// Query parameters for a log read.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LogQuery {
    /// Host-set expression to search for the job. Defaults to `@all`.
    #[serde(alias = "on")]
    hosts: Option<String>,
    /// Byte offset to read from; pass back `next_offset`. Defaults to 0.
    offset: Option<u64>,
    /// Most log bytes to read. Defaults to 65536; larger requests are capped at
    /// 262144. Pass back `next_offset` for subsequent slices.
    max_bytes: Option<u64>,
    /// Read the error stream instead of the output stream.
    stderr: Option<bool>,
}

/// The body of a `run` request.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunBody {
    hosts: String,
    /// Empty when `script` carries the payload.
    #[serde(default)]
    command: Vec<String>,
    /// A shell script body, run under `set -e`; one of the two, never both.
    script: Option<String>,
    /// Seconds before a host is given up on. Zero means no limit.
    timeout_secs: Option<u64>,
    /// Hosts to operate on at once; it may only lower the configured cap.
    max_concurrent: Option<usize>,
    /// Working directory on the target. A leading `~` is not expanded.
    cwd: Option<String>,
    /// Explicit secret environment values delivered on stdin. The server does
    /// not look up these names in its own environment.
    #[serde(default)]
    env: spacedeck::env::SecretEnvironment,
    /// Preview and mint a confirmation token without running anything.
    #[serde(alias = "plan_only")]
    plan: Option<bool>,
    plan_token: Option<String>,
}

/// Query parameters for the session list.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionsQuery {
    /// Host-set expression to list. Defaults to `@all`.
    #[serde(alias = "on")]
    hosts: Option<String>,
    /// Include sessions that have already exited. Defaults to false.
    include_exited: Option<bool>,
}

/// Query parameters for a session peek.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PeekQuery {
    /// `tmux` or `zellij`, when one name exists in both.
    backend: Option<crate::requests::PeekBackend>,
    /// How many lines of the pane to return. Defaults to 200.
    lines: Option<u32>,
}

/// Query parameters for the dot-safe session peek alias.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PeekIdentityQuery {
    /// Inventory name of the host.
    host: String,
    /// Literal session name.
    session: String,
    /// `tmux` or `zellij`, when one name exists in both.
    backend: Option<crate::requests::PeekBackend>,
    /// How many lines of the pane to return. Defaults to 200.
    lines: Option<u32>,
}

/// Query parameters for the history read.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryQuery {
    /// How many records to return. Defaults to 20, capped at 200.
    limit: Option<usize>,
    /// Only records naming this host.
    host: Option<String>,
    /// Only this verb.
    action: Option<String>,
    /// Include actions that were only planned.
    plans: Option<bool>,
    /// Every actor, not only the one running this server.
    all_actors: Option<bool>,
}

/// Query parameters for the ledger totals.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LedgerQuery {
    /// How many days back to total. Defaults to 30.
    days: Option<u32>,
    /// `manifest`, `actor` or `host`. Defaults to `manifest`.
    by: Option<crate::requests::LedgerBy>,
}

/// Query parameters for the idle read.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GpusIdleQuery {
    /// Host-set expression to read. Defaults to `@all`.
    #[serde(alias = "on")]
    hosts: Option<String>,
    /// How far back to look, such as `30m` or `2h`. Defaults to `1h`.
    window: Option<String>,
    /// Utilisation percent a card stayed at or under. Defaults to 5.
    threshold: Option<u32>,
}

/// Query parameters for the self-check.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DoctorQuery {
    /// Probe every host as well, one connection each. Defaults to true.
    probe: Option<bool>,
}

/// The body of a cancel. The job is in the path; the body may be absent.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelBody {
    hosts: Option<String>,
    grace_secs: Option<u32>,
    #[serde(alias = "plan_only")]
    plan: Option<bool>,
    plan_token: Option<String>,
}

/// The body of a submit.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitBody {
    /// The manifest, as inline TOML.
    manifest: String,
    drain: Option<bool>,
    /// Required, as on the MCP face: a retry after a timeout is the ordinary
    /// case, and without a token the retry places the work twice.
    idempotency_token: String,
    /// Run ID echoed from a pending coordinated submit plan.
    run_id: Option<String>,
    hosts: Option<String>,
    #[serde(alias = "plan_only")]
    plan: Option<bool>,
    plan_token: Option<String>,
}

/// The body of a resume.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResumeBody {
    manifest_id: String,
    /// Selects the exact coordinated run; omission requires one catalog match.
    run_id: Option<String>,
    hosts: Option<String>,
    plan: Option<bool>,
    plan_token: Option<String>,
}

/// The body of a sync.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncBody {
    profile: String,
    /// Optional host set narrowed from the profile endpoint.
    #[serde(alias = "hosts")]
    on: Option<String>,
    /// Report what would transfer and move nothing.
    plan: Option<bool>,
    plan_token: Option<String>,
}

/// The private credential carried by a watch control route.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WatchControlBody {
    control_id: String,
}

/// Query for an owned watch status.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WatchStatusQuery {
    /// The caller-private identity the watch was started with. Required.
    control_id: String,
    /// Return events after this sequence number. Defaults to 0.
    after: Option<u64>,
}

/// The body of a one-off push.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyBody {
    hosts: String,
    sources: Vec<String>,
    destination: String,
    exclude: Option<Vec<String>>,
    /// Opt into creating missing remote destination parents.
    #[serde(default)]
    mkpath: bool,
    #[serde(alias = "plan_only")]
    plan: Option<bool>,
    plan_token: Option<String>,
}

/// The body of a one-off pull.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FetchBody {
    hosts: String,
    remote: String,
    into: String,
    exclude: Option<Vec<String>>,
    #[serde(alias = "plan_only")]
    plan: Option<bool>,
    plan_token: Option<String>,
}

/// The body of a wake.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WakeBody {
    hosts: String,
    via: Option<String>,
    #[serde(alias = "plan_only")]
    plan: Option<bool>,
    plan_token: Option<String>,
}

/// The cockpit shell, compiled in.
///
/// Embedded rather than read from disk so that `spacedeck serve` is still one
/// binary with nothing beside it — the same property that makes the CLI easy to
/// drop onto a phone. The WASM bundle, when it exists, is the one thing that
/// does live beside it.
///
/// The PNG icons are what an install reads where it will not read an SVG: the
/// Android launcher's raster sizes, a separate full-bleed `maskable` one so a
/// launcher's crop does not cut the rounded art, and iOS's home-screen icon,
/// which it only ever looks for at `/apple-touch-icon.png` or a `<link>`.
const SHELL: [(&str, &str, &[u8]); 8] = [
    (
        "/",
        "text/html; charset=utf-8",
        include_str!("../assets/index.html").as_bytes(),
    ),
    (
        "/index.html",
        "text/html; charset=utf-8",
        include_str!("../assets/index.html").as_bytes(),
    ),
    (
        "/manifest.webmanifest",
        "application/manifest+json",
        include_str!("../assets/manifest.webmanifest").as_bytes(),
    ),
    (
        "/icon.svg",
        "image/svg+xml",
        include_str!("../assets/icon.svg").as_bytes(),
    ),
    (
        "/icon-192.png",
        "image/png",
        include_bytes!("../assets/icon-192.png"),
    ),
    (
        "/icon-512.png",
        "image/png",
        include_bytes!("../assets/icon-512.png"),
    ),
    (
        "/icon-maskable-512.png",
        "image/png",
        include_bytes!("../assets/icon-maskable-512.png"),
    ),
    (
        "/apple-touch-icon.png",
        "image/png",
        include_bytes!("../assets/apple-touch-icon.png"),
    ),
];

/// The service worker's source, before the build is written into it.
///
/// Served from the root on purpose: a service worker's *scope* is the
/// directory it was served from, so one delivered from `/assets/sw.js` could
/// not control `/` — the single commonest reason an install silently does not
/// work.
const SERVICE_WORKER_SOURCE: &str = include_str!("../assets/sw.js");

/// What `sw.js` carries where the build's name goes.
const SHELL_BUILD_PLACEHOLDER: &str = "__SPACEDECK_SHELL_BUILD__";

/// FNV-1a over a sequence of files, in order.
///
/// Not a security digest; a change detector. A browser installs a new worker
/// only when the worker's bytes change, so the cache name has to change
/// whenever anything the worker caches does — including a shell edit inside
/// one version, which is every development build. Public so a test can show
/// that a one-byte change to a shell file is a different name.
#[must_use]
pub const fn shell_digest(files: &[&[u8]]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut file = 0;
    while file < files.len() {
        let bytes = files[file];
        let mut index = 0;
        while index < bytes.len() {
            hash ^= bytes[index] as u64;
            hash = hash.wrapping_mul(0x0100_0000_01b3);
            index += 1;
        }
        file += 1;
    }
    hash
}

/// The digest of every shell file, in table order, then the worker's source.
const SHELL_DIGEST: u64 = shell_digest(&[
    SHELL[0].2,
    SHELL[1].2,
    SHELL[2].2,
    SHELL[3].2,
    SHELL[4].2,
    SHELL[5].2,
    SHELL[6].2,
    SHELL[7].2,
    SERVICE_WORKER_SOURCE.as_bytes(),
]);

/// The service worker as served: its cache is named for this build.
fn service_worker() -> &'static str {
    static WORKER: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    WORKER.get_or_init(|| {
        SERVICE_WORKER_SOURCE.replace(
            SHELL_BUILD_PLACEHOLDER,
            &format!("{}-{SHELL_DIGEST:016x}", env!("CARGO_PKG_VERSION")),
        )
    })
}

/// Every shell and bundle response is revalidated before it is reused.
///
/// `no-cache` is not "do not store": the browser keeps the file and asks the
/// server before reusing it. Both the compiled-in shell and the bundle served
/// from disk carry validators, so an unchanged asset costs a 304. Without it
/// the page and the bundle were reused on heuristic freshness, and an upgraded
/// server could meet an old page with a new bundle — two files that share
/// element ids, event names and the token hand-off.
const SHELL_CACHE_CONTROL: (axum::http::HeaderName, &str) =
    (axum::http::header::CACHE_CONTROL, "no-cache");

/// An opaque, strong validator for one compiled-in shell asset.
///
/// The value is derived from the bytes rather than the route or package
/// version, so aliases with identical representations share a validator and a
/// changed asset cannot answer a conditional request with an old body.
fn shell_etag(body: &[u8]) -> axum::http::HeaderValue {
    let digest = shell_digest(&[body]);
    match axum::http::HeaderValue::try_from(format!("\"{digest:016x}\"")) {
        Ok(value) => value,
        Err(_) => axum::http::HeaderValue::from_static("\"0\""),
    }
}

/// Whether an `If-None-Match` value matches the current representation.
///
/// GET and HEAD use weak comparison: a `W/` validator, a comma-separated list
/// and `*` all have the HTTP meaning browsers expect. Commas inside a quoted
/// opaque tag are retained, matching `tower-http`'s disk-serving path.
fn if_none_match_matches(value: &axum::http::HeaderValue, etag: &axum::http::HeaderValue) -> bool {
    let bytes = value.as_bytes();
    if trim_ows(bytes) == b"*" {
        return true;
    }
    let mut start = 0;
    let mut in_quotes = false;
    for (index, byte) in bytes.iter().copied().enumerate() {
        match byte {
            b'"' => in_quotes = !in_quotes,
            b',' if !in_quotes => {
                if if_none_match_tag_matches(&bytes[start..index], etag.as_bytes()) {
                    return true;
                }
                start = index + 1;
            }
            _ => {}
        }
    }
    if_none_match_tag_matches(&bytes[start..], etag.as_bytes())
}

/// Weak comparison of one parsed `If-None-Match` entry.
fn if_none_match_tag_matches(candidate: &[u8], etag: &[u8]) -> bool {
    let candidate = trim_ows(candidate);
    if candidate == b"*" {
        return true;
    }
    let candidate = candidate.strip_prefix(b"W/").unwrap_or(candidate);
    let etag = etag.strip_prefix(b"W/").unwrap_or(etag);
    candidate == etag
}

/// RFC 9110 optional whitespace around a list member.
fn trim_ows(value: &[u8]) -> &[u8] {
    let start = value
        .iter()
        .position(|byte| *byte != b' ' && *byte != b'\t')
        .unwrap_or(value.len());
    let end = value
        .iter()
        .rposition(|byte| *byte != b' ' && *byte != b'\t')
        .map_or(0, |index| index + 1);
    if start >= end {
        &[]
    } else {
        &value[start..end]
    }
}

/// Builds an embedded shell response with its validator and conditional body.
fn compiled_shell_response(
    request: &axum::extract::Request,
    mut headers: HeaderMap,
    body: &'static [u8],
    etag: &axum::http::HeaderValue,
) -> Response {
    headers.insert(axum::http::header::ETAG, etag.clone());
    if (request.method() == axum::http::Method::GET || request.method() == axum::http::Method::HEAD)
        && request
            .headers()
            .get_all(axum::http::header::IF_NONE_MATCH)
            .iter()
            .any(|value| if_none_match_matches(value, etag))
    {
        return (StatusCode::NOT_MODIFIED, headers).into_response();
    }
    (headers, body).into_response()
}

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
    build_router(deck, token, readonly_token, cockpit_dir).0
}

/// Builds the router, optionally serving a built cockpit bundle from disk.
pub fn router_with_cockpit(
    deck: Spacedeck,
    token: String,
    cockpit_dir: Option<std::path::PathBuf>,
) -> Router {
    build_router(deck, token, None, cockpit_dir).0
}

/// What ends the streams a router holds open, so a drain need not wait them out.
///
/// A graceful connection shutdown waits for the response in flight, and an MCP
/// SSE stream is a response that never finishes on its own: without this, every
/// open agent session held `serve` for the whole shutdown grace.
type ShutdownHook = Box<dyn FnOnce() + Send>;

fn build_router(
    deck: Spacedeck,
    token: String,
    readonly_token: Option<String>,
    cockpit_dir: Option<std::path::PathBuf>,
) -> (Router, ShutdownHook) {
    let api = Api {
        deck,
        token: Arc::new(token),
        readonly_token: Arc::new(readonly_token),
        unauthenticated_sockets: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        authenticated_sockets: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        pending_peers: PeerSlots::default(),
    };
    let mut router = Router::new();
    for (path, content_type, body) in SHELL {
        // The shell is public: it contains no fleet data, and it is where a
        // token is entered — a token field that needed a token to render
        // would be one nobody could use.
        //
        // The page itself refuses to be framed. A page the operator visits
        // could otherwise put the cockpit in an invisible frame, where the
        // stored token applies, and tap-jack the keypad's `y` on a pending
        // confirmation. Both headers: `frame-ancestors` is the standard one,
        // `X-Frame-Options` the one older WebViews still read.
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static(content_type),
        );
        headers.insert(
            SHELL_CACHE_CONTROL.0,
            axum::http::HeaderValue::from_static(SHELL_CACHE_CONTROL.1),
        );
        if content_type.starts_with("text/html") {
            headers.insert(
                axum::http::header::CONTENT_SECURITY_POLICY,
                axum::http::HeaderValue::from_static("frame-ancestors 'none'"),
            );
            headers.insert(
                axum::http::header::X_FRAME_OPTIONS,
                axum::http::HeaderValue::from_static("DENY"),
            );
        }
        let etag = shell_etag(body);
        router = router.route(
            path,
            get(move |request: axum::extract::Request| {
                let headers = headers.clone();
                let etag = etag.clone();
                async move { compiled_shell_response(&request, headers, body, &etag) }
            }),
        );
    }
    // The bundle is files on disk rather than compiled in, because it is built
    // by a separate step and embedding it would make `cargo build` depend on a
    // wasm toolchain nobody needs to run the CLI.
    let mut router = router;
    if let Some(dir) = cockpit_dir {
        use tower::Layer as _;
        let revalidated = || {
            tower_http::set_header::SetResponseHeaderLayer::overriding(
                SHELL_CACHE_CONTROL.0,
                axum::http::HeaderValue::from_static(SHELL_CACHE_CONTROL.1),
            )
        };
        router = router.nest_service(
            "/cockpit.js",
            revalidated().layer(tower_http::services::ServeFile::new(dir.join("cockpit.js"))),
        );
        router = router.nest_service(
            "/cockpit_bg.wasm",
            revalidated().layer(tower_http::services::ServeFile::new(
                dir.join("cockpit_bg.wasm"),
            )),
        );
    }
    let api_routes = api_routes(&api);
    let router = router
        .route(
            "/sw.js",
            get(|request: axum::extract::Request| async move {
                let mut headers = HeaderMap::new();
                headers.insert(
                    axum::http::header::CONTENT_TYPE,
                    axum::http::HeaderValue::from_static("text/javascript"),
                );
                headers.insert(
                    SHELL_CACHE_CONTROL.0,
                    axum::http::HeaderValue::from_static(SHELL_CACHE_CONTROL.1),
                );
                let body = service_worker();
                compiled_shell_response(
                    &request,
                    headers,
                    body.as_bytes(),
                    &shell_etag(body.as_bytes()),
                )
            }),
        )
        .route("/health", get(health))
        .route("/api/v1/events", get(events))
        .merge(api_routes)
        .with_state(api.clone())
        // Last, so it sees every answer under `/api/v1` — the routes', the
        // extractors' rejections and the unmatched-path 404 — and only those.
        .layer(axum::middleware::from_fn(json_refusals));

    // Every request passes here on its way in, so the audit trail can say
    // which token acted without each handler remembering to. It refuses
    // nothing: `require_token` and the handlers own that, and a layer that
    // answered 401 first would also answer it for `/health` and for the
    // cockpit bundle.
    let router = router.layer(axum::middleware::from_fn_with_state(
        api.clone(),
        note_grant,
    ));
    mount_mcp(router, api)
}

/// The token-guarded `/api/v1` routes, the event stream excepted.
///
/// Its own function so the router builder stays readable as the shell grows.
fn api_routes(api: &Api) -> Router<Api> {
    // Every `/api/v1` route but the event stream refuses a request without a
    // valid token *before* its body is read. Each handler still checks
    // the token itself, and scope with it; this layer exists because a `Json`
    // extractor runs before the handler body does, so the handlers' own check
    // came after the whole body had been received. Nothing bounded that read
    // but the peer: a head promising 100 kB and then silence held a connection
    // open indefinitely, token or none. `route_layer` rather than `layer`, so
    // an unknown path is still 404 and not 401.
    //
    // The event stream is the exception, and stays outside: a browser's
    // `WebSocket` cannot send a header, so its token is the first frame, and
    // that route bounds its unauthenticated sockets itself.
    // Each mutation's method route carries `refuse_mutation_query` itself, not
    // the router: a router-level layer also wraps the method fallback, so a
    // wrong method with a query string heard about its query instead of 405.
    // On the method route it runs only for the method the route accepts, after
    // the token check below.
    Router::new()
        .route("/api/v1/fleet", get(fleet))
        .route("/api/v1/jobs", get(jobs))
        .route("/api/v1/jobs/{id}/logs", get(logs))
        .route(
            "/api/v1/sync",
            get(sync_profiles)
                .post(run_sync)
                .route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route(
            "/api/v1/copy",
            post(copy).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route(
            "/api/v1/fetch",
            post(fetch).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route("/api/v1/capabilities", get(capabilities))
        .route("/api/v1/schema", get(schema))
        .route(
            "/api/v1/run",
            post(run).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route(
            "/api/v1/watch",
            post(start_watch).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route("/api/v1/watch/{id}", get(watch_status))
        .route(
            "/api/v1/watch/{id}/heartbeat",
            post(watch_heartbeat).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route(
            "/api/v1/watch/{id}/stop",
            post(stop_watch).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        // The routes the cockpit's `FleetOps` asks for. Each is an
        // adapter over the tool of the same name — one implementation, two
        // doors — and each notes its use under `Face::Server`, so a month of
        // phone use is a month the counter can read.
        .route("/api/v1/free", get(free))
        .route("/api/v1/ping/{host}", get(ping))
        .route("/api/v1/hosts/{host}", get(host_detail))
        .route("/api/v1/config/check", get(config_check))
        .route("/api/v1/jobs/{id}", get(job_detail))
        .route("/api/v1/sessions", get(sessions))
        .route("/api/v1/sessions/peek", get(peek_alias))
        .route("/api/v1/sessions/{host}/{session}", get(peek))
        .route("/api/v1/history", get(history))
        .route("/api/v1/ledger", get(ledger))
        .route("/api/v1/doctor", get(doctor))
        .route("/api/v1/gpus/idle", get(gpus_idle))
        .route("/api/v1/plans", get(plans))
        .route(
            "/api/v1/plans/{token}/revoke",
            post(revoke_plan).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route(
            "/api/v1/jobs/{id}/cancel",
            post(cancel_job).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route(
            "/api/v1/submit",
            post(submit).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route(
            "/api/v1/resume",
            post(resume).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route(
            "/api/v1/replay",
            post(replay).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route(
            "/api/v1/wake",
            post(wake).route_layer(axum::middleware::from_fn(refuse_mutation_query)),
        )
        .route_layer(axum::middleware::from_fn_with_state(
            api.clone(),
            require_token,
        ))
}

/// How much of a framework refusal's plain-text body is kept as its `error`.
///
/// axum's rejection texts are a sentence or two; the bound only keeps a
/// pathological one from being read whole.
const REFUSAL_TEXT_BYTES: usize = 4096;

/// Puts every client error under `/api/v1` in the JSON error envelope.
///
/// The handlers' own refusals always were. What was not is everything that
/// refuses before a handler runs: an unknown path answered 404 with an empty
/// body, a wrong method 405 with an empty body, and a body or query the
/// extractors could not read 400, 415 or 422 as `text/plain` — so an agent that
/// parses every answer as JSON and branches on `code` failed to parse exactly
/// the refusals that say it sent the wrong thing. The status is kept, and so
/// are the response's headers (`Allow` on a 405); the text becomes `error`,
/// and `code` is `not_found` for a path that is not a route and
/// `invalid_arguments` for the rest. A response that is already JSON, or is
/// not a client error, passes through untouched.
async fn json_refusals(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let path = request.uri().path().to_owned();
    let method = request.method().clone();
    let response = next.run(request).await;
    let status = response.status();
    let api_path = path == "/api/v1" || path.starts_with("/api/v1/");
    if !api_path || !status.is_client_error() {
        return response;
    }
    let already_json = response
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("application/json"));
    if already_json {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let text = axum::body::to_bytes(body, REFUSAL_TEXT_BYTES)
        .await
        .map(|bytes| String::from_utf8_lossy(&bytes).trim().to_owned())
        .unwrap_or_default();
    let (code, error) = match status {
        StatusCode::NOT_FOUND if text.is_empty() => (
            spacedeck::contract::ErrorCode::NotFound,
            format!(
                "there is no route {method} {path}; the routes are listed in \
                 docs/reference/http.md"
            ),
        ),
        StatusCode::METHOD_NOT_ALLOWED => {
            let allowed = parts
                .headers
                .get(axum::http::header::ALLOW)
                .and_then(|value| value.to_str().ok())
                .filter(|value| !value.is_empty())
                .map(|value| format!("; this path accepts {value}"))
                .unwrap_or_default();
            (
                spacedeck::contract::ErrorCode::InvalidArguments,
                format!("{method} is not allowed on {path}{allowed}"),
            )
        }
        _ => (
            if status == StatusCode::NOT_FOUND {
                spacedeck::contract::ErrorCode::NotFound
            } else {
                spacedeck::contract::ErrorCode::InvalidArguments
            },
            if text.is_empty() {
                status
                    .canonical_reason()
                    .unwrap_or("the request was refused")
                    .to_owned()
            } else {
                text
            },
        ),
    };
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    parts.headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    let body = json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": false,
        "code": code,
        "error": error,
    });
    Response::from_parts(parts, axum::body::Body::from(body.to_string()))
}

/// Refuses a query string on any `/api/v1` request that is not a read, before
/// anything else happens.
///
/// A mutation's arguments are its JSON body, and its handler never looks at the
/// query. So `POST /api/v1/run?plan=true` ran what the caller meant as a
/// preview whenever the host count was within `autoconfirm_max_hosts`, and
/// `.../cancel?hosts=a` cancelled across `@all`. An argument that would be
/// ignored is refused instead, with 400 and `invalid_arguments`, and nothing is
/// read, planned, recorded or dialled. Layered on each mutation's method route,
/// inside `require_token`, so the token is checked first and an unknown path
/// or a method the route does not accept keeps its 404 or 405; inside
/// [`json_refusals`], so the answer is the envelope.
async fn refuse_mutation_query(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let method = request.method();
    let read = method == axum::http::Method::GET || method == axum::http::Method::HEAD;
    let path = request.uri().path();
    let api_path = path == "/api/v1" || path.starts_with("/api/v1/");
    match request.uri().query() {
        Some(query) if api_path && !read && !query.is_empty() => {
            let keys: Vec<&str> = query
                .split('&')
                .filter_map(|pair| pair.split('=').next())
                .filter(|key| !key.is_empty())
                .collect();
            // `?&` or `?=1` names no key to move; say what to remove instead.
            let fix = if keys.is_empty() {
                "remove the query string".to_owned()
            } else {
                format!("move {} into the body", keys.join(", "))
            };
            (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "ok": false,
                    "code": spacedeck::contract::ErrorCode::InvalidArguments,
                    "error": format!(
                        "{method} {path} takes its arguments in the JSON body, not the query \
                         string; {fix}"
                    ),
                })),
            )
                .into_response()
        }
        _ => next.run(request).await,
    }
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

/// Refuses an `/api/v1` request that carries no token this listener knows,
/// before anything reads its body.
///
/// The answers are the handlers' own, byte for byte: 401 for no valid token,
/// and 403 with the reason for the read-only token on a route that is not a
/// `GET` — every such route changes something, and the read-only token holder
/// is no more entitled to have its upload received than to have it acted on.
/// The handlers keep their checks, so a route mounted without this layer is
/// still refused, only later.
async fn require_token(
    State(api): State<Api>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let method = request.method();
    let refused = if method == axum::http::Method::GET || method == axum::http::Method::HEAD {
        authorised(request.headers(), &api).err()
    } else {
        authorised_to_mutate(request.headers(), &api).err()
    };
    match refused {
        Some(response) => *response,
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
fn mount_mcp(router: Router, api: Api) -> (Router, ShutdownHook) {
    use crate::mcp_sessions::{BoundedSessions, MAX_MCP_SESSIONS};
    use rmcp::transport::StreamableHttpService;

    // Marked as served over a listener, so a tool call that reaches the
    // handler without the grant this mount inserts is refused rather than run
    //
    let deck = api.deck.clone().served_over_http();
    // The same `Host` and `Origin` policy as the REST routes beside this mount.
    // rmcp 3.2's default config admits only `localhost`, `127.0.0.1`
    // and `::1` as `Host`, which refused the documented deployment — a tailnet
    // address or a MagicDNS name — with 403 while `/api/v1/*` on the same
    // listener answered. That allowlist is a DNS-rebinding defence, and every
    // request through this mount already needs the bearer token `guard_mcp`
    // checks, which a rebinding page cannot hold. `Origin` is left unchecked
    // (rmcp's empty allowlist) because the REST face has no CORS layer and no
    // `Origin` check either: both are token-gated, and neither sends CORS
    // headers, so a cross-origin page still cannot read an answer.
    //
    // The MCP transport specification says a server must validate `Origin`,
    // and this one does not; that is a known residual, not an oversight. It is
    // not exploitable as served: a page can reach this mount only with the
    // bearer token in `Authorization`, and a cross-origin request carrying that
    // header is not a simple request, so the browser sends a CORS preflight
    // first — which this listener answers with no `Access-Control-Allow-*`
    // header, so the browser never sends the real request. What is not done
    // is matching `Origin` against `Host`: behind `tailscale serve` or another
    // proxy the `Host` this listener sees may be rewritten, and nobody has
    // verified what each proxy sends, so the check would refuse the deployment
    // it was meant to protect.
    let config =
        rmcp::transport::streamable_http_server::tower::StreamableHttpServerConfig::default()
            // Duplicated text/structured run output can exceed the SDK's
            // SSE event cap. Terminal stateless replies use JSON; intermediate
            // messages, subscriptions and legacy sessions retain SSE.
            .with_json_response(true)
            .disable_allowed_hosts()
            .disable_allowed_origins();
    // Cancelled when the listener shuts down, which ends every open SSE stream
    // at once rather than after the whole shutdown grace. Taken from the
    // config's own token so this crate does not name `tokio_util` for it.
    let streams = config.cancellation_token.clone();
    let shutdown: ShutdownHook = Box::new(move || streams.cancel());
    let service = StreamableHttpService::new(
        move || Ok(deck.clone()),
        // At most this many legacy sessions; see `guard_mcp` for the
        // answer a refused `initialize` gets.
        std::sync::Arc::new(BoundedSessions::new(MAX_MCP_SESSIONS)),
        config,
    );
    // The token check has to be *added* here rather than inherited. A nested
    // service does not pass through the handlers' own authorisation, and the
    // first draft of this mount was therefore the whole tool catalog — `run`
    // and `submit` included — reachable by anything that could open the port.
    let guarded = Router::new()
        .fallback_service(service)
        .layer(axum::middleware::from_fn_with_state(api, guard_mcp));
    (router.nest_service("/mcp", guarded), shutdown)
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
    let (response, full) = crate::mcp_sessions::watching_admission(
        crate::state::GRANT.scope(grant, next.run(request)),
    )
    .await;
    if !full {
        return response;
    }
    // The SDK answers any session-manager error with 500; a full table is
    // neither the server's fault nor permanent, so say which.
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": false,
            "code": "refused",
            "error": format!(
                "{} MCP sessions are open, the most this server holds; close one or wait \
                 for an idle one to expire",
                crate::mcp_sessions::MAX_MCP_SESSIONS
            ),
        })),
    )
        .into_response()
}

#[cfg(not(feature = "mcp-http"))]
fn mount_mcp(router: Router, _api: Api) -> (Router, ShutdownHook) {
    (router, Box::new(|| {}))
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
async fn schema(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(NoQuery {}): Query<NoQuery>,
) -> Response {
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

/// Versions and safety semantics a remote client must understand before it
/// posts a mutation.
async fn capabilities(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(NoQuery {}): Query<NoQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "capabilities");
    Json(crate::answers::Capabilities {
        schema: crate::answers::schema(),
        api_version: crate::answers::API_VERSION,
        approval_version: crate::answers::APPROVAL_VERSION,
        features: crate::answers::CapabilitiesFeatures {
            plan_only: true,
            narrowed_sync: true,
            safe_plan_summaries: true,
            typed_mutations: true,
            interactive_watches: true,
            coordinated_runs: true,
        },
    })
    .into_response()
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
async fn sync_profiles(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(NoQuery {}): Query<NoQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "sync_profiles");
    let profiles: Vec<_> = api
        .deck
        .config()
        .sync
        .iter()
        .map(|(name, profile)| {
            json!({
                "name": name,
                "direction": profile.direction.to_string(),
                "mkpath": profile.mkpath,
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

/// A telemetry sweep of a host set: reachability, load, memory, disk, GPUs and
/// measured detached-job support and the fresh GPU-recovery capacity policy.
/// Each GPU keeps an optional wire memory marker (`supported`, `unsupported`
/// or `unknown`); human output renders the exact unsupported pair as `n/a` and
/// malformed or mixed readings as `unknown`. A reachable row preserves the
/// recovery state and warning beside its configured slots.
///
/// The same sample `status` and `gpus` print, in the envelope. It is a live
/// sweep and costs a connection per host, which is why the cockpit polls it on
/// a timer rather than per keystroke. A successful capability probe adds
/// `job_support` (`supported`, `degraded` or `unsupported`) to each row; a
/// failed or timed-out probe leaves telemetry intact and reports its uncertainty
/// in `job_support_error`.
async fn fleet(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<FleetQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "fleet");
    let hosts = match api.deck.hosts(query.hosts.as_deref().unwrap_or("@all")) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let client = api.deck.job_client();
    let telemetry = api.deck.sampler();
    let samples = spacedeck::ops::fleet_samples(
        &client,
        &telemetry,
        &hosts,
        api.deck.config().defaults.max_concurrent.max(1),
        api.deck.config().defaults.telemetry_timeout,
    )
    .await;
    // The trend behind each row, from the ring this sweep just appended to,
    // so the web cockpit draws the same sparkline the terminal one does.
    let trends = match api.deck.trends_bounded(&hosts).await {
        Ok(trends) => trends,
        Err(error) => return FaceError::internal(error).into_response(),
    };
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
    Query(query): Query<JobsQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "jobs");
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
    // One listing for every face. This route used to fan out and build
    // its own rows, and it neither dropped a job that had already reached a
    // terminal state nor sorted the answer — so the same fleet, at the same
    // instant, gave a person at a terminal and an agent over HTTP two different
    // lists in two different orders. The retention sweep travels with it:
    // an operator who drives the fleet from the cockpit collected nothing
    // before, and every job directory holds the mode-0600 `env` file the
    // retention window is what bounds.
    // Each host's poll is bounded like the other faces' (`telemetry_timeout`),
    // so one wedged host reads as unreachable instead of holding the route.
    let listing = spacedeck::listing::list_jobs_within(
        &client,
        &hosts,
        scope,
        api.deck.config().defaults.max_concurrent.max(1),
        spacedeck::listing::Retention::Days(api.deck.config().defaults.job_retention_days),
        api.deck.config().token_authority.as_ref(),
        api.deck.inventory().hosts(),
        api.deck.config().defaults.telemetry_timeout,
    )
    .await;
    let unreachable = listing.unreachable;
    // The CLI's row, so the two faces cannot drift again: this route once
    // omitted the label and manifest that `HttpOps` reads (leaving the
    // browser's Jobs columns empty), and later `run_id_error`.
    let rows: Vec<serde_json::Value> = listing
        .rows
        .iter()
        .map(spacedeck::listing::JobRecord::to_json)
        .collect();
    let body = json!({
        "schema": spacedeck::contract::SCHEMA,
        // The query succeeded whatever the jobs did, which is the exit-code
        // rule; a host that could not be *asked* is a different thing and is
        // what `unreachable` reports. Its CLI twin has carried this summary
        // from the start. A listing that reached no host at all did not
        // succeed, and says so below.
        "ok": true,
        "command": "jobs",
        "results": rows,
        "summary": {
            "total": rows.len(),
            "hosts": hosts.len(),
            "unreachable": unreachable,
            // Named where it happened, for the same reason the CLI prints it
            // on stderr: a sweep that has been failing on one host for a month
            // means the retention window bounds nothing there.
            "prune_failed": listing.prune_failed,
        },
    });
    listing_answer(body, hosts.len(), unreachable, "jobs")
}

/// A listing's answer: 200 as it is, or 503 when it reached no host.
///
/// The CLI rule of the design, on this face. `ok: true` beside an empty `results`
/// and every host unreachable read as "nothing running", and an agent that
/// believes that resubmits work that is still running. One host answering with
/// nothing is an answer and stays 200. The body keeps the listing's own
/// fields — an empty `results` and the counts — so a reader that decodes the
/// listing still can, and adds the refusal envelope's `code` and `error`.
fn listing_answer(
    mut body: serde_json::Value,
    hosts: usize,
    unreachable: usize,
    what: &str,
) -> Response {
    if hosts == 0 || unreachable < hosts {
        return Json(body).into_response();
    }
    body["ok"] = json!(false);
    body["code"] = json!(spacedeck::contract::ErrorCode::Unreachable);
    body["error"] = json!(format!(
        "no host answered the {what} listing: {unreachable} of {hosts} host(s) could not be \
         asked, so an empty list here says nothing about what is running"
    ));
    (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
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
    api.deck.note_usage(Face::Server, "logs");
    let Ok(job) = JobId::parse(&id) else {
        return FaceError::refused(format!("{id:?} is not a job id")).into_response();
    };
    let hosts = match api.deck.hosts(query.hosts.as_deref().unwrap_or("@all")) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let client = api.deck.job_client();
    let offset = query.offset.unwrap_or(0);
    // Clamp to the core's accepted per-read bound so an oversized request
    // still returns a slice.
    let max_bytes = query
        .max_bytes
        .unwrap_or(64 * 1024)
        .min(spacedeck::jobs::LOG_FOLLOW_CHUNK_BYTES);

    // The search for the host holding this job is the core's, and fanned out
    // there for the same reason the jobs listing is: walked serially it paid
    // every switched-off machine's `connect_timeout` before trying the next, so
    // the cockpit's Log view waited on the whole fleet to read one file. The
    // hosts' order is kept, so the host that answers for a job is still the
    // first one in the inventory that has it.
    let bounds = spacedeck::ops::ReadBounds::of(api.deck.config());
    let found = match spacedeck::ops::lookup_job(&client, &hosts, &job, bounds).await {
        spacedeck::ops::JobLookup::Found { location, .. } => Some(location),
        spacedeck::ops::JobLookup::NotFound { .. } => None,
        spacedeck::ops::JobLookup::Unavailable { evidence } => {
            return unavailable_job_lookup(&job, &evidence);
        }
    };
    if let Some(found) = found {
        let host = found.host;
        // Under the same deadline as the lookup: the host answered
        // its poll, which does not mean it will finish this read.
        let read = client.log(host, &job, query.stderr.unwrap_or(false), offset, max_bytes);
        return match spacedeck::transport::within(&host.name, bounds.deadline, read).await {
            Ok(slice) => Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "logs",
                "job_id": job,
                "host": host.name,
                "text": slice.text(),
                "next_offset": slice.next_offset,
                "size": slice.size,
                "generation": slice.generation,
            }))
            .into_response(),
            // Typed, like the lookup above: a read that timed out is a 503
            // with its host and retryability, not a bare 500.
            Err(error) => crate::state::coordinated_job_client_error(error).into_response(),
        };
    }
    FaceError::coded(
        spacedeck::contract::ErrorCode::NotFound,
        format!("no job {job} on any host in that set"),
    )
    .into_response()
}

fn unavailable_job_lookup(job: &JobId, evidence: &spacedeck::ops::JobLookupEvidence) -> Response {
    let error = evidence.unavailable_error(job.as_str());
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": false,
            "code": spacedeck::contract::ErrorCode::Unreachable,
            "kind": error.kind,
            "host": error.host,
            "retryable": error.retryable,
            "error": error.message,
            "lookup": evidence,
        })),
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
    api.deck.note_usage(Face::Server, "run");
    let (script, recorded) = match crate::state::run_payload(&body.command, body.script.as_deref())
    {
        Ok(payload) => payload,
        Err(error) => return error.into_response(),
    };
    let mut script = script;
    if let Some(cwd) = &body.cwd {
        script = script.with_cwd(cwd);
    }
    for (name, value) in body.env.iter() {
        script = script.with_secret_env(name, value);
    }
    let (hosts, reserved) = match api.deck.run_hosts(&body.hosts) {
        Ok(split) => split,
        Err(error) => return error.into_response(),
    };
    let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
    let options = spacedeck::exec::RunOptions {
        max_concurrent: body
            .max_concurrent
            .unwrap_or(api.deck.config().defaults.max_concurrent)
            .min(api.deck.config().defaults.max_concurrent)
            .max(1),
        timeout: body
            .timeout_secs
            .map_or(api.deck.config().defaults.command_timeout, |secs| {
                std::time::Duration::from_secs(secs)
            }),
        ..spacedeck::exec::RunOptions::for_commands(&api.deck.config().defaults)
    };
    let identities = match hosts
        .iter()
        .map(|host| spacedeck::transport::Transport::approval_identity(api.deck.transport(), host))
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(identities) => identities,
        Err(error) => return FaceError::internal(error.to_string()).into_response(),
    };
    let approval = spacedeck::plan::RunApproval::new(
        &script,
        &options,
        &api.deck.config().limits,
        &identities,
    );
    let summary = approval.summary(&recorded, &names);
    // HTTP, MCP and CLI bind the same effective private run material.
    match api.deck.gate_with_plan(
        &crate::state::Gate {
            // `Face::Server`, not `Face::Mcp`. The gate hardcoded the MCP face, so
            // every plan the cockpit or a browser produced over HTTP was filed
            // under a face that had not been used.
            face: Face::Server,
            action: "run",
            token: body.plan_token.as_deref(),
            summary: &summary,
            on: &body.hosts,
            argv: script.argv.clone(),
            hosts: &names,
            payload: approval.payload(),
            plan_only: false,
        },
        body.plan.unwrap_or(false),
    ) {
        Ok(Some(plan)) => return (StatusCode::ACCEPTED, Json(plan)).into_response(),
        Ok(None) => {}
        Err(error) => return error.into_response(),
    }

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
            .cwd(body.cwd.clone())
            .env(body.env.names().map(str::to_owned))
            .summary(spacedeck::contract::Summary::of(&results)),
    );
    run_response(
        spacedeck::contract::Envelope::new("run", results),
        &reserved,
    )
}

/// The run envelope, with the hosts a weekday reservation kept out as an
/// additive `reserved` array, as on the command line. An envelope
/// without skipped hosts is byte-for-byte what it was.
fn run_response(
    envelope: spacedeck::contract::Envelope,
    reserved: &[spacedeck::schedule::Exclusion],
) -> Response {
    if reserved.is_empty() {
        return Json(envelope).into_response();
    }
    match serde_json::to_value(&envelope) {
        Ok(mut body) => {
            body["reserved"] = json!(reserved);
            Json(body).into_response()
        }
        Err(error) => FaceError::internal(error.to_string()).into_response(),
    }
}

/// Runs a shared typed operation as an HTTP route.
///
/// REST and MCP use the same operation, here entered
/// under `Face::Server` so the trail and the counter say which door was used,
/// with the typed refusal rendered by this face. What each handler
/// below adds is the shape of the request — a path segment, a query, a body —
/// which is the only thing that genuinely differs between the two.
async fn served<F, T>(api: &Api, verb: &str, call: F) -> Response
where
    F: std::future::Future<Output = Result<T, FaceError>>,
    T: serde::Serialize,
{
    api.deck.note_usage(Face::Server, verb);
    match crate::state::FACE.scope(Face::Server, call).await {
        Ok(body) => {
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
        Err(error) => error.into_response(),
    }
}

/// Free capacity per host: a lease fact, with the effective capacity policy
/// carried beside it when the host answered. A failed recovery probe remains a
/// normal candidate with an `unknown` policy; only an occupancy transport
/// failure becomes an unreachable row.
async fn free(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<FreeQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::requests::FreeSlotsArgs {
        hosts: query.hosts,
        require: query.require,
        min_free_mem_mb: query.min_free_mem_mb,
    };
    served(&api, "free", api.deck.free_slots_operation(args)).await
}

/// One fresh literal round trip to a host.
async fn ping(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(host): Path<String>,
    Query(NoQuery {}): Query<NoQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "ping");
    let hosts = match api.deck.hosts(&host) {
        Ok(hosts) => hosts,
        Err(error) => return error.into_response(),
    };
    let Some(host_info) = hosts.into_iter().find(|candidate| candidate.name == host) else {
        return FaceError::coded(
            spacedeck::contract::ErrorCode::NotFound,
            format!("no host named {host:?}"),
        )
        .into_response();
    };
    // The same row every face renders — bounded by the contact
    // timeout, timed on failure too, so a slow refusal reads as one — and
    // the same `Ping` answer type on both branches, so the failure body
    // cannot drift from the documented shape. A probe that did not answer is
    // a transport failure whatever refused it, and the route says so with
    // 503 rather than reading a class the probe never produces.
    let timeout = api.deck.config().defaults.connect_timeout;
    let report = spacedeck::ops::ping_report(api.deck.transport(), &host_info, timeout).await;
    if report.ok {
        return Json(crate::answers::Ping::from(report)).into_response();
    }
    // A failed ping is a refusal like every other 503 under `/api/v1`, so it
    // carries a `code` beside its row: `unreachable` for a probe that
    // never ran, `internal` for one that ran and failed.
    let code = if report.ran {
        spacedeck::contract::ErrorCode::Internal
    } else {
        spacedeck::contract::ErrorCode::Unreachable
    };
    let Ok(mut body) = serde_json::to_value(crate::answers::Ping::from(report)) else {
        return FaceError::internal("this answer could not be rendered as JSON").into_response();
    };
    body["code"] = json!(code);
    (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
}

/// What the capability probe says about one host.
async fn host_detail(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(host): Path<String>,
    Query(NoQuery {}): Query<NoQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::requests::ConfigCheckArgs { hosts: Some(host) };
    served(&api, "host", api.deck.config_check_operation(args)).await
}

/// Whether each host can carry detached jobs, and what it is missing.
///
/// The `config check` verb and the MCP `config_check` tool over this face: the
/// capability probe for a whole host set, before work is placed or pushed.
async fn config_check(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<FleetQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::requests::ConfigCheckArgs { hosts: query.hosts };
    served(&api, "config_check", api.deck.config_check_operation(args)).await
}

/// One job's record, wherever on the fleet it is.
async fn job_detail(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<JobQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::requests::JobStatusArgs {
        job_id: Some(id),
        manifest_id: None,
        gang_id: None,
        hosts: query.hosts,
    };
    served(&api, "job", api.deck.job_status_operation(args)).await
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
    let args = crate::requests::ListSessionsArgs {
        hosts: query.hosts,
        include_exited: query.include_exited,
    };
    api.deck.note_usage(Face::Server, "sessions");
    match crate::state::FACE
        .scope(Face::Server, api.deck.list_sessions_operation(args))
        .await
    {
        Ok(answer) => {
            // The answer's `ok` is already the listing rule; only the status
            // and the envelope fields are this face's to add.
            let reached_none = !answer.ok;
            let Ok(body) = serde_json::to_value(&answer) else {
                return FaceError::internal("this answer could not be rendered as JSON")
                    .into_response();
            };
            if reached_none {
                let unreachable = answer.summary.unreachable;
                listing_answer(body, unreachable, unreachable, "sessions")
            } else {
                Json(body).into_response()
            }
        }
        Err(error) => error.into_response(),
    }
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
    let args = crate::requests::PeekSessionArgs {
        host,
        session,
        backend: query.backend,
        lines: query.lines,
    };
    served(&api, "peek", api.deck.peek_session_operation(args)).await
}

/// One session's visible pane through query identity components.
///
/// URL clients normalize dot-only path components, including percent-encoded
/// dots. This additive read-only alias keeps those literal session identities
/// out of the path while sharing the legacy handler's auth, operation and
/// envelope.
async fn peek_alias(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(query): Query<PeekIdentityQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let args = crate::requests::PeekSessionArgs {
        host: query.host,
        session: query.session,
        backend: query.backend,
        lines: query.lines,
    };
    served(&api, "peek", api.deck.peek_session_operation(args)).await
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
    let args = crate::requests::HistoryArgs {
        limit: query.limit,
        host: query.host,
        action: query.action,
        plans: query.plans,
        all_actors: query.all_actors,
    };
    api.deck.note_usage(Face::Server, "history");
    match crate::state::FACE
        .scope(Face::Server, async {
            api.deck.history_operation(args).await
        })
        .await
    {
        Ok(body) => Json(body).into_response(),
        Err(error) => error.into_response(),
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
    let args = crate::requests::LedgerArgs {
        days: query.days,
        by: query.by,
    };
    served(&api, "ledger", api.deck.ledger_operation(args)).await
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
    let args = crate::requests::DoctorArgs { probe: query.probe };
    served(&api, "doctor", api.deck.doctor_operation(args)).await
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
    let args = crate::requests::GpusIdleArgs {
        hosts: query.hosts,
        window: query.window,
        threshold: query.threshold,
    };
    served(&api, "gpus_idle", api.deck.gpus_idle_operation(args)).await
}

/// The plan tokens this fleet has minted and not yet consumed.
async fn plans(
    State(api): State<Api>,
    headers: HeaderMap,
    Query(NoQuery {}): Query<NoQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    let may_mutate = grant_of(&headers, &api).is_some_and(Grant::may_mutate);
    api.deck.note_usage(Face::Server, "plans");
    match crate::state::FACE
        .scope(
            Face::Server,
            api.deck.plans_list_operation(crate::requests::NoArgs {}),
        )
        .await
    {
        Ok(mut body) => {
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
        Err(error) => error.into_response(),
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
    let args = crate::requests::PlansRevokeArgs { plan_token: token };
    // No gate of its own: revoking removes an authorisation, so the failure
    // mode is that something does not happen.
    match crate::state::FACE
        .scope(Face::Server, async {
            api.deck.plans_revoke_operation(args).await
        })
        .await
    {
        Ok(body) => Json(body).into_response(),
        Err(error) => error.into_response(),
    }
}

/// Stop a job, killing its whole process group.
async fn cancel_job(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(id): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    // Every field is optional, so no body is `{}`: `curl -X POST
    // .../cancel` was refused 415 for a content type it had nothing to
    // describe. A body that is present is still JSON and still declared as
    // JSON, so nothing that was refused before is now read as something else.
    let body: CancelBody = match optional_json_body(&headers, &body) {
        Ok(body) => body,
        Err(response) => return *response,
    };
    let args = crate::requests::JobCancelArgs {
        job_id: Some(id),
        manifest_id: None,
        gang_id: None,
        hosts: body.hosts,
        grace_secs: body.grace_secs,
        plan: body.plan,
        plan_token: body.plan_token,
    };
    served(&api, "job_cancel", api.deck.job_cancel_operation(args)).await
}

/// A JSON body that may be absent, read as its type's default when it is.
///
/// Refusals keep the shapes axum's `Json` extractor gives them — 415 for a
/// present body not declared as JSON, 400 for one that does not parse, 422
/// for one of the wrong shape — in the JSON envelope the rest of the API uses.
fn optional_json_body<T: serde::de::DeserializeOwned + Default>(
    headers: &HeaderMap,
    body: &[u8],
) -> Result<T, Box<Response>> {
    if body.is_empty() {
        return Ok(T::default());
    }
    let declared_json = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|mime| {
            let mime = mime.trim().to_ascii_lowercase();
            mime == "application/json"
                || (mime.starts_with("application/") && mime.ends_with("+json"))
        });
    let refuse = |status: StatusCode, error: String| {
        Box::new(
            (
                status,
                Json(json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "ok": false,
                    "code": spacedeck::contract::ErrorCode::InvalidArguments,
                    "error": error,
                })),
            )
                .into_response(),
        )
    };
    if !declared_json {
        return Err(refuse(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "a request body must be sent with `Content-Type: application/json`; this route \
             also accepts no body at all"
                .to_owned(),
        ));
    }
    serde_json::from_slice(body).map_err(|error| {
        let status = if error.is_data() {
            StatusCode::UNPROCESSABLE_ENTITY
        } else {
            StatusCode::BAD_REQUEST
        };
        refuse(
            status,
            format!("the request body is not a valid cancel: {error}"),
        )
    })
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
    let args = crate::requests::SubmitArgs {
        manifest: body.manifest,
        drain: body.drain,
        idempotency_token: body.idempotency_token,
        run_id: body.run_id,
        hosts: body.hosts,
        plan: body.plan,
        plan_token: body.plan_token,
    };
    served(&api, "submit", Box::pin(api.deck.submit_operation(args))).await
}

/// Run an earlier record again, exactly as it ran.
///
/// The MCP `replay` tool over this face, behind the same plan gate: the
/// record supplies the host set, command or script path, working directory
/// and environment names. A submit record needs an `idempotency_token`, and a
/// run whose script arrived as a body is refused rather than replayed as
/// something else.
async fn replay(
    State(api): State<Api>,
    headers: HeaderMap,
    Json(args): Json<crate::requests::ReplayArgs>,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    Box::pin(served(&api, "replay", api.deck.replay_operation(args))).await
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
    let args = crate::requests::ResumeArgs {
        manifest_id: body.manifest_id,
        run_id: body.run_id,
        hosts: body.hosts,
        plan: body.plan,
        plan_token: body.plan_token,
    };
    Box::pin(served(&api, "resume", api.deck.resume_operation(args))).await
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
    let args = crate::requests::SyncArgs {
        profile: body.profile,
        on: body.on,
        plan: body.plan,
        plan_token: body.plan_token,
    };
    served(&api, "sync", api.deck.sync_operation(args)).await
}

/// Starts an owned, bounded sync or gang watch.
async fn start_watch(
    State(api): State<Api>,
    headers: HeaderMap,
    Json(request): Json<crate::watch::WatchStartRequest>,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "watch_start");
    match crate::watch::start(&api.deck, request).await {
        Ok(answer @ crate::watch::WatchStartAnswer::Plan(_)) => {
            (StatusCode::ACCEPTED, Json(answer)).into_response()
        }
        Ok(crate::watch::WatchStartAnswer::Started(started)) => {
            Json(crate::watch::WatchStartAnswer::Started(started)).into_response()
        }
        Err(error) => error.into_response(),
    }
}

/// Renews an owned watch lease.
async fn watch_heartbeat(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<WatchControlBody>,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "watch_heartbeat");
    match api.deck.watch_registry().heartbeat(&id, &body.control_id) {
        Ok(status) => Json(status).into_response(),
        Err(error) => crate::watch::registry_error(error).into_response(),
    }
}

/// Reads an owned watch's lifecycle and bounded event history.
async fn watch_status(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<WatchStatusQuery>,
) -> Response {
    if let Err(response) = authorised(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "watch_status");
    match api
        .deck
        .watch_registry()
        .status(&id, &query.control_id, query.after.unwrap_or(0))
    {
        Ok(status) => Json(status).into_response(),
        Err(error) => crate::watch::registry_error(error).into_response(),
    }
}

/// Stops an owned watch, detaching gang supervision where applicable.
async fn stop_watch(
    State(api): State<Api>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<WatchControlBody>,
) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    api.deck.note_usage(Face::Server, "watch_stop");
    match api.deck.watch_registry().stop(&id, &body.control_id) {
        Ok(status) => Json(status).into_response(),
        Err(error) => crate::watch::registry_error(error).into_response(),
    }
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
    let args = crate::requests::CopyArgs {
        hosts: body.hosts,
        sources: body.sources,
        destination: body.destination,
        exclude: body.exclude,
        mkpath: body.mkpath,
        plan: body.plan,
        plan_token: body.plan_token,
    };
    served(&api, "copy", api.deck.copy_operation(args)).await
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
    let args = crate::requests::FetchArgs {
        hosts: body.hosts,
        remote: body.remote,
        into: body.into,
        exclude: body.exclude,
        plan: body.plan,
        plan_token: body.plan_token,
    };
    served(&api, "fetch", api.deck.fetch_operation(args)).await
}

/// Wake hosts that are off.
async fn wake(State(api): State<Api>, headers: HeaderMap, Json(body): Json<WakeBody>) -> Response {
    if let Err(response) = authorised_to_mutate(&headers, &api) {
        return *response;
    }
    let args = crate::requests::WakeArgs {
        hosts: body.hosts,
        via: body.via,
        plan: body.plan,
        plan_token: body.plan_token,
    };
    served(&api, "wake", api.deck.wake_operation(args)).await
}

/// The event stream the cockpit subscribes to.
///
/// NDJSON objects over a WebSocket, one per message, matching the core's
/// streaming shape. The server is the party that polls the fleet; the
/// events exist only while it runs, which is why the intended deployment is an
/// always-on host rather than a laptop.
async fn events(
    State(api): State<Api>,
    peer: Option<axum::Extension<axum::extract::ConnectInfo<SocketAddr>>>,
    quota: Option<axum::Extension<PendingSocketQuota>>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    // A browser cannot put a header on an upgrade — `WebSocket` takes a URL
    // and nothing else — so the cockpit this route was written for could not
    // authenticate to it at all, and the route had no consumer. The header is
    // still honoured, for the clients that can send one; anything else sends
    // the token as its first frame and gets nothing until it does.
    let event_limit = api.deck.config().limits.max_event_connections;
    if event_limit == 0 {
        return event_socket_refused(
            "event stream disabled by limits.max_event_connections (the configured limit is zero)",
        );
    }

    let pre_authorised = authorised(&headers, &api).is_ok();
    let authenticated = if pre_authorised {
        // A header-authenticated client can be refused before the upgrade. A
        // browser cannot take this path, because its token is the first frame.
        match try_acquire(&api.authenticated_sockets, event_limit) {
            Some(permit) => Some(permit),
            None => {
                return event_socket_refused(&format!(
                    "too many authenticated event sockets; the limit is {event_limit}"
                ));
            }
        }
    } else {
        None
    };
    let unauthenticated = if pre_authorised {
        None
    } else {
        // Claimed before the upgrade, released by `stream_events` once the
        // token frame has been read — or once the deadline has passed without
        // one. Refusing here costs the caller a 503 and costs this process
        // nothing; accepting past the ceiling costs a task and a socket.
        //
        // The peer's own share first: the global ceiling alone let one
        // token-less address hold every place and keep the cockpit out. The
        // peer is known only when the listener is `serve_listener`, which
        // stamps it on the request; a router served some other way keeps the
        // global ceiling and nothing finer.
        let peer = match (peer, quota) {
            (
                Some(axum::Extension(axum::extract::ConnectInfo(peer))),
                Some(axum::Extension(PendingSocketQuota(quota))),
            ) => Some((peer.ip(), quota)),
            _ => None,
        };
        match admit_pending_socket(&api.pending_peers, &api.unauthenticated_sockets, peer) {
            Ok(permit) => Some(permit),
            Err(reason) => return unauthenticated_socket_refused(&reason),
        }
    };
    if pre_authorised {
        // Count one successful subscription at connection establishment. The
        // sampling loop below may emit many events, but those are one stream,
        // not many external operations.
        api.deck.note_usage(Face::Server, "events");
    }
    // Bounded before anything is read: the codec refuses a longer frame from
    // its header, so a token-less peer cannot make the process buffer the
    // default 64 MiB per message while it waits for a token.
    upgrade
        .max_message_size(MAX_CLIENT_FRAME_BYTES)
        .max_frame_size(MAX_CLIENT_FRAME_BYTES)
        .on_upgrade(move |socket| {
            stream_events(api, socket, pre_authorised, authenticated, unauthenticated)
        })
}

/// The most a client may send on the event socket in one message or frame.
///
/// The client sends one thing that matters, its token; after that only
/// control frames. The WebSocket codec's defaults (64 MiB per message, 16 MiB
/// per frame) let each of the sixteen sockets waiting for a token make this
/// process buffer that much before any comparison. Four kibibytes holds any
/// token an operator types or generates, and `serve` refuses a longer one
/// before it binds.
pub const MAX_CLIENT_FRAME_BYTES: usize = 4096;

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

/// How many of those sockets every loopback peer together may hold.
///
/// Loopback has no per-address share, because behind `tailscale serve` every
/// tailnet client arrives from it. Without a bound below the ceiling, though,
/// another account on the same machine could hold all sixteen — renewing each
/// at its deadline — and keep out a cockpit reaching a directly bound tailnet
/// address, in both documented deployments. Twelve still covers the whole
/// tailnet's cockpits reconnecting behind the proxy and leaves four places for
/// peers that are not loopback. The proxy's forwarding headers are not used to
/// tell loopback clients apart: a local account can send them too.
const MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS: usize = 12;

/// How many event frames a per-socket pump may retain while its reader drains.
///
/// A queue rather than an unbounded task handoff keeps a slow browser from
/// turning a polling tick into retained memory. Each item is also capped by
/// [`MAX_EVENT_FRAME_BYTES`], so this is an 8 × 64 KiB data budget.
const EVENT_QUEUE_CAPACITY: usize = 8;

/// Maximum serialized event frame, in bytes.
///
/// This matches the transport chunk budget. An event that cannot fit is
/// refused with a visible close reason instead of being cut into invalid JSON.
const MAX_EVENT_FRAME_BYTES: usize = 64 << 10;

/// Maximum time allowed for a single outbound frame, including flushing it to
/// the peer. A reader that stays behind is disconnected so its queue cannot
/// pin the sampler or a socket permit indefinitely.
const EVENT_SEND_DEADLINE: std::time::Duration = std::time::Duration::from_secs(1);

/// A socket's place in the pre-authentication queue: the global one, and its
/// peer's share when the peer is known. Both are given back when dropped.
struct PendingPermit {
    _global: SocketPermit,
    _peer: Option<PeerPermit>,
}

/// Claims a place for a socket that will wait for its token frame.
///
/// `peer` is the peer's address and its per-peer quota, when the listener
/// stamped them; loopback peers are then held together to
/// [`MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS`]. The peer's share is taken before
/// the global place, so a peer past its share never occupies a global one. The
/// error is the refusal's reason.
fn admit_pending_socket(
    peers: &PeerSlots,
    global: &Arc<std::sync::atomic::AtomicUsize>,
    peer: Option<(std::net::IpAddr, usize)>,
) -> Result<PendingPermit, String> {
    let peer_permit = match peer {
        Some((address, quota)) => Some(
            peers
                .try_acquire(address, quota, Some(MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS))
                .ok_or_else(|| match peer_key(address) {
                    PeerKey::Loopback => format!(
                        "too many loopback connections are waiting to authenticate; loopback \
                         peers share a limit of {MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS}"
                    ),
                    PeerKey::Address(_) => format!(
                        "too many connections from {address} are waiting to authenticate; the \
                         per-peer limit is {quota}"
                    ),
                })?,
        ),
        None => None,
    };
    let global = try_acquire(global, MAX_UNAUTHENTICATED_SOCKETS).ok_or_else(|| {
        format!(
            "too many connections are waiting to authenticate; the limit is \
             {MAX_UNAUTHENTICATED_SOCKETS}"
        )
    })?;
    Ok(PendingPermit {
        _global: global,
        _peer: peer_permit,
    })
}

/// Gives a socket's place back, whichever way the wait or stream ended.
struct SocketPermit(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for SocketPermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Attempts one bounded reservation without transiently exceeding the limit.
fn try_acquire(
    counter: &Arc<std::sync::atomic::AtomicUsize>,
    limit: usize,
) -> Option<SocketPermit> {
    if limit == 0 {
        return None;
    }
    let mut current = counter.load(std::sync::atomic::Ordering::Acquire);
    loop {
        if current >= limit {
            return None;
        }
        match counter.compare_exchange_weak(
            current,
            current + 1,
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Acquire,
        ) {
            Ok(_) => return Some(SocketPermit(Arc::clone(counter))),
            Err(observed) => current = observed,
        }
    }
}

/// A queue item sent from the sampler to one socket's writer.
enum EventFrame {
    /// A complete, bounded JSON event.
    Text(String),
    /// A protocol-visible reason for stopping the stream.
    Close {
        /// WebSocket close code.
        code: axum::extract::ws::CloseCode,
        /// Human and log readable reason.
        reason: String,
    },
}

/// Serializes one event without allocating beyond its frame budget.
fn encode_event(event: &spacedeck::contract::StreamEvent) -> Result<String, bool> {
    struct BoundedWriter {
        bytes: Vec<u8>,
        exceeded: bool,
    }

    impl std::io::Write for BoundedWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > MAX_EVENT_FRAME_BYTES.saturating_sub(self.bytes.len()) {
                self.exceeded = true;
                return Err(std::io::Error::other("event frame exceeds its byte limit"));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut writer = BoundedWriter {
        bytes: Vec::with_capacity(MAX_EVENT_FRAME_BYTES),
        exceeded: false,
    };
    match serde_json::to_writer(&mut writer, event) {
        Ok(()) => String::from_utf8(writer.bytes).map_err(|_| false),
        Err(_) => Err(writer.exceeded),
    }
}

/// Refuses a socket at the HTTP boundary with a machine-readable reason.
fn event_socket_refused(reason: &str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": false,
            "code": "event_socket_limit",
            "error": reason,
        })),
    )
        .into_response()
}

/// Preserves the existing refusal shape for the unauthenticated ceiling.
fn unauthenticated_socket_refused(reason: &str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": false,
            "code": "refused",
            "error": reason,
        })),
    )
        .into_response()
}

/// Sends a close frame, bounded by the same deadline as event data.
async fn send_close<S>(
    sink: &mut S,
    code: axum::extract::ws::CloseCode,
    reason: impl Into<axum::extract::ws::Utf8Bytes>,
) where
    S: futures::Sink<axum::extract::ws::Message> + Unpin,
{
    use futures::SinkExt as _;

    let _ = tokio::time::timeout(
        EVENT_SEND_DEADLINE,
        sink.send(axum::extract::ws::Message::Close(Some(
            axum::extract::ws::CloseFrame {
                code,
                reason: reason.into(),
            },
        ))),
    )
    .await;
}

enum SendResult {
    Sent,
    PeerGone,
    TimedOut,
}

/// Sends one event and bounds time spent flushing a slow peer.
async fn send_event<S>(sink: &mut S, line: String) -> SendResult
where
    S: futures::Sink<axum::extract::ws::Message> + Unpin,
{
    use futures::SinkExt as _;

    match tokio::time::timeout(
        EVENT_SEND_DEADLINE,
        sink.send(axum::extract::ws::Message::Text(line.into())),
    )
    .await
    {
        Ok(Ok(())) => SendResult::Sent,
        Ok(Err(_)) => SendResult::PeerGone,
        Err(_) => SendResult::TimedOut,
    }
}

/// Produces bounded event frames for one authenticated subscriber.
async fn events_pump(api: Api, sender: tokio::sync::mpsc::Sender<EventFrame>) {
    let telemetry = api.deck.sampler();
    let Ok(hosts) = api.deck.hosts("@all") else {
        let _ = sender
            .send(EventFrame::Close {
                code: axum::extract::ws::close_code::POLICY,
                reason: "event stream could not resolve the configured fleet".to_owned(),
            })
            .await;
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
                api.deck.config().defaults.max_concurrent.max(1),
            )
            .await;
        for sample in samples {
            let event = spacedeck::contract::StreamEvent::sample(sample);
            let frame = match encode_event(&event) {
                Ok(line) => EventFrame::Text(line),
                Err(true) => EventFrame::Close {
                    code: axum::extract::ws::close_code::SIZE,
                    reason: format!(
                        "event stream frame exceeded the {MAX_EVENT_FRAME_BYTES}-byte limit"
                    ),
                },
                Err(false) => EventFrame::Close {
                    code: axum::extract::ws::close_code::PROTOCOL,
                    reason: "event stream produced an invalid JSON frame".to_owned(),
                },
            };
            let stop = matches!(&frame, EventFrame::Close { .. });
            if sender.send(frame).await.is_err() {
                return;
            }
            if stop {
                return;
            }
        }
        tokio::time::sleep(spacedeck::schedule::IDLE_POLL_INTERVAL).await;
    }
}

/// Reads a header-less client's token frame and trades its waiting place for
/// an authenticated one.
///
/// The error is the close reason a browser can surface in its log; every
/// refusal is a policy close. No frame, the wrong kind of frame, or nothing
/// within the deadline is refused; so is a frame past the size bound, which
/// arrives as a read error raised from its header before its payload was
/// buffered.
async fn first_frame_permit<S>(api: &Api, stream: &mut S) -> Result<SocketPermit, String>
where
    S: futures::Stream<Item = Result<axum::extract::ws::Message, axum::Error>> + Unpin,
{
    use axum::extract::ws::Message;
    use futures::StreamExt as _;

    let offered = match tokio::time::timeout(TOKEN_FRAME_DEADLINE, stream.next()).await {
        Ok(Some(Ok(Message::Text(offered)))) => offered,
        Ok(Some(Err(_))) => {
            return Err(format!(
                "event stream token frame was unreadable or longer than \
                 {MAX_CLIENT_FRAME_BYTES} bytes"
            ));
        }
        _ => return Err("event stream requires a text token as its first frame".to_owned()),
    };
    // Either token opens the stream: it is a read, and the read-only token is
    // what a phone watching the fleet carries.
    let matches_full = secrets_match(offered.trim(), &api.token);
    let matches_readonly = api
        .readonly_token
        .as_deref()
        .is_some_and(|readonly| !readonly.is_empty() && secrets_match(offered.trim(), readonly));
    if !matches_full && !matches_readonly {
        return Err("event stream token was refused".to_owned());
    }
    let event_limit = api.deck.config().limits.max_event_connections;
    try_acquire(&api.authenticated_sockets, event_limit)
        .ok_or_else(|| "event stream refused: authenticated socket limit reached".to_owned())
}

async fn stream_events(
    api: Api,
    socket: axum::extract::ws::WebSocket,
    pre_authorised: bool,
    mut authenticated: Option<SocketPermit>,
    unauthenticated: Option<PendingPermit>,
) {
    use axum::extract::ws::{Message, close_code};
    use futures::StreamExt as _;

    // Split, so the socket can be read while it is being written. The first
    // draft only wrote: a client that went away was noticed a sweep late, a
    // close frame was never answered, and the token frame below had nowhere
    // to arrive.
    let (mut sink, mut stream) = socket.split();

    if !pre_authorised {
        // Released however this block ends, so a refused or silent caller frees
        // its place in the queue rather than holding it for the process's life.
        let Some(release) = unauthenticated else {
            send_close(
                &mut sink,
                close_code::POLICY,
                "event stream authentication state was unavailable",
            )
            .await;
            return;
        };
        match first_frame_permit(&api, &mut stream).await {
            Ok(permit) => {
                drop(release);
                authenticated = Some(permit);
                // Header-less browser clients authenticate with their first
                // frame. Stamp after that decision, once, before the stream
                // starts polling.
                api.deck.note_usage(Face::Server, "events");
            }
            Err(reason) => {
                send_close(&mut sink, close_code::POLICY, reason).await;
                return;
            }
        }
    }

    let Some(_authenticated) = authenticated else {
        send_close(
            &mut sink,
            close_code::POLICY,
            "event stream authentication state was unavailable",
        )
        .await;
        return;
    };

    let (sender, mut receiver) = tokio::sync::mpsc::channel(EVENT_QUEUE_CAPACITY);
    let pump = tokio::spawn(events_pump(api.clone(), sender));
    loop {
        tokio::select! {
            frame = receiver.recv() => {
                let Some(frame) = frame else { break; };
                match frame {
                    EventFrame::Text(line) => match send_event(&mut sink, line).await {
                        SendResult::Sent => {}
                        SendResult::PeerGone => break,
                        SendResult::TimedOut => {
                            send_close(
                                &mut sink,
                                close_code::POLICY,
                                "event stream closed: reader exceeded the send deadline",
                            )
                            .await;
                            break;
                        }
                    },
                    EventFrame::Close { code, reason } => {
                        send_close(&mut sink, code, reason).await;
                        break;
                    }
                }
            }
            frame = stream.next() => match frame {
                None | Some(Err(_) | Ok(Message::Close(_))) => break,
                Some(Ok(_)) => {}
            },
        }
    }
    pump.abort();
    let _ = pump.await;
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
/// [`ServeError::NoToken`] for an empty token, [`ServeError::TokenTooLong`]
/// for a token the event stream's first frame cannot carry,
/// [`ServeError::PublicBind`] for a non-private address nobody asked for.
pub fn check_servable(options: &ServeOptions) -> Result<(), ServeError> {
    if options.token.is_empty() {
        return Err(ServeError::NoToken);
    }
    for (which, token) in [
        ("bearer token", Some(options.token.as_str())),
        ("read-only token", options.readonly_token.as_deref()),
    ] {
        if let Some(token) = token
            && token.len() > MAX_CLIENT_FRAME_BYTES
        {
            return Err(ServeError::TokenTooLong {
                which,
                length: token.len(),
                max: MAX_CLIENT_FRAME_BYTES,
            });
        }
    }
    if !is_private(&options.addr) && !options.allow_public_bind {
        return Err(ServeError::PublicBind { addr: options.addr });
    }
    Ok(())
}

/// Serves until SIGINT or SIGTERM, then drains in-flight requests.
///
/// A clean stop on either signal returns `Ok(())`: the listener was started,
/// served, and was stopped the way it was asked to be.
///
/// Before the first accept it raises the process's open-file soft limit toward
/// the hard one and fits [`ServeLimits::max_connections`] under what it got,
/// and says on stderr how many connections it will hold.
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
    let (app, end_streams) = build_router(
        deck,
        options.token,
        options.readonly_token,
        options.cockpit_dir,
    );
    // Registered before the first accept, so a signal that arrives while the
    // first connection is being served is not the default "terminate now".
    let signal = shutdown_signal().map_err(|e| ServeError::Bind {
        addr: options.addr,
        message: format!("cannot install the shutdown signal handlers: {e}"),
    })?;
    let descriptors = raise_descriptor_limit();
    let limits = ServeLimits::default().fitted_to_descriptors(descriptors);
    // On stderr, beside the CLI's "serving on" banner on stdout, so `--json`
    // output stays one document and an operator whose unit file left the
    // open-file limit at 1024 can see why the cap is not the default.
    match descriptors {
        Some(limit) => eprintln!(
            "spacedeck: holding at most {} connections (open-file limit {limit})",
            limits.max_connections
        ),
        None => eprintln!(
            "spacedeck: holding at most {} connections",
            limits.max_connections
        ),
    }
    let shutdown = async move {
        signal.await;
        // Before the drain starts rather than after: an open MCP SSE stream is
        // a response that never completes, and the drain waits for responses.
        end_streams();
    };
    serve_listener(listener, app, limits, shutdown).await;
    Ok(())
}

/// What one listener will put up with from its peers.
///
/// The defaults are what `spacedeck serve` starts from. Every field is public
/// so a test, or another embedder of this crate, can shorten a deadline rather
/// than wait out the production one; the struct is `#[non_exhaustive]` so a
/// new bound is not a breaking change, which means building one starts from
/// [`ServeLimits::default`] and assigns the fields it changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ServeLimits {
    /// How long a peer has to send a complete request head, on a new
    /// connection and between requests on a kept-alive one.
    ///
    /// `axum::serve` sets no header timer at all, so half a request line held
    /// a connection — and a file descriptor — open for as long as the peer
    /// liked: 300 such connections were still open after 55 s. Ten seconds is
    /// far longer than any real client on a tailnet takes to send a few
    /// hundred bytes of headers, and short enough that a peer trickling them
    /// has to keep reconnecting to hold anything.
    pub header_read_timeout: std::time::Duration,
    /// How long a request's body may take to arrive, counted from the moment
    /// its head was complete.
    ///
    /// The header deadline ends once the head is in, and nothing else bounded
    /// the body: a head promising 100 kB and then silence held the connection
    /// indefinitely. A request without a valid token is refused before its
    /// body is read at all; this is the bound on the rest, including a holder
    /// of the token whose upload has stalled. Past it the body read fails, the
    /// request is answered with an error, and the connection is closed.
    /// Every body this API accepts is a JSON document of at most 2 MB (4 MB at
    /// `/mcp`), which a tailnet link delivers in well under a second; a 2 MB
    /// body needs about 550 kbit/s sustained to arrive within the default
    /// 30 s, and a 4 MB one twice that. A slower link sees its upload answered
    /// 408.
    pub body_read_timeout: std::time::Duration,
    /// How many connections the listener holds at once, across every peer.
    ///
    /// Past this the listener stops accepting until one closes, so the kernel's
    /// backlog absorbs a burst instead of this process's descriptor table. An
    /// operator's fleet — a cockpit, a phone, an agent or two, each with a
    /// handful of connections — is two orders of magnitude below it.
    ///
    /// A connection upgraded to a WebSocket still counts here while it lives,
    /// and the event stream bounds such sockets further on its own
    /// (`limits.max_event_connections`, and sixteen waiting for a token).
    /// `serve_http` lowers this to three quarters of the open-file soft limit,
    /// so the SSH sessions and telemetry probes the requests start still have
    /// descriptors when the listener is full.
    pub max_connections: usize,
    /// How many connections one peer may hold at once.
    ///
    /// Checked after accept, because the peer is not known before it; a
    /// connection past the quota is closed without a response. A global
    /// unicast IPv6 peer is counted by its /64, which is what one host is
    /// normally handed, so rotating through its own addresses does not
    /// multiply its share; a unique-local or link-local one — every tailnet
    /// node, every LAN host — by its full address, because its /64 is shared.
    /// A loopback peer has no share of its own and only the global cap applies:
    /// behind `tailscale serve` every tailnet client arrives from loopback,
    /// and a per-address quota there would be one quota for everybody.
    pub max_connections_per_peer: usize,
    /// How many event-stream sockets one peer may hold while they wait for
    /// their token frame.
    ///
    /// The global ceiling on such sockets is sixteen, and each may be held for
    /// the token-frame deadline and then taken again, so without a per-peer
    /// share one token-less peer could hold all sixteen indefinitely and keep
    /// the browser cockpit — which must upgrade before it can authenticate —
    /// locked out. Four covers a reconnecting cockpit, a phone and a tab on one
    /// address. Peers are keyed as for
    /// [`max_connections_per_peer`](Self::max_connections_per_peer), except
    /// that loopback peers, which have no per-address share, together hold at
    /// most twelve of the sixteen, so another local account cannot take every
    /// place from peers reaching a directly bound address.
    pub max_pending_sockets_per_peer: usize,
    /// How long shutdown waits for in-flight requests before it returns
    /// anyway.
    ///
    /// Upgraded event-stream sockets are not waited for: a stream never finishes
    /// on its own, and it ends with the process. `serve_http` ends open MCP SSE
    /// streams when shutdown begins, for the same reason.
    pub shutdown_grace: std::time::Duration,
}

impl Default for ServeLimits {
    fn default() -> Self {
        Self {
            header_read_timeout: std::time::Duration::from_secs(10),
            body_read_timeout: std::time::Duration::from_secs(30),
            max_connections: 1024,
            max_connections_per_peer: 256,
            max_pending_sockets_per_peer: 4,
            shutdown_grace: std::time::Duration::from_secs(10),
        }
    }
}

impl ServeLimits {
    /// These limits with [`max_connections`](Self::max_connections) fitted
    /// under an open-file soft limit.
    ///
    /// A quarter of the limit is left for everything that is not an accepted
    /// connection — the SSH sessions a request starts, telemetry probes, state
    /// files, the listener itself. Under systemd the soft limit is commonly
    /// 1024, the same number as the default cap, and a full listener then left
    /// no descriptor for the SSH dial the request was made for. `None` means
    /// the limit is unknown or unlimited, and changes nothing.
    #[must_use]
    pub fn fitted_to_descriptors(mut self, soft_limit: Option<u64>) -> Self {
        if let Some(limit) = soft_limit {
            let usable = usize::try_from(limit - limit / 4).unwrap_or(usize::MAX);
            self.max_connections = self.max_connections.min(usable).max(1);
        }
        self
    }
}

/// How far `serve` raises its open-file soft limit, when the hard limit allows.
///
/// Enough for the default connection cap with the quarter kept back, and far
/// below what a child `ssh` could mind inheriting.
#[cfg(unix)]
const DESCRIPTOR_TARGET: u64 = 65_536;

/// The highest soft open-file limit macOS accepts, whatever the hard limit.
///
/// `setrlimit` there refuses a soft limit above `OPEN_MAX` even when the hard
/// limit is unlimited, so asking for [`DESCRIPTOR_TARGET`] failed and left the
/// default soft limit of 256 — a connection cap of 192.
#[cfg(unix)]
const DESCRIPTOR_FALLBACK: u64 = 10_240;

/// The soft limits to ask for, in order, given the current soft and hard ones.
///
/// First [`DESCRIPTOR_TARGET`] under the hard limit, then the same under
/// [`DESCRIPTOR_FALLBACK`] for a kernel that refused the first; only those that
/// would raise the limit, and never the same one twice.
#[cfg(unix)]
fn descriptor_targets(soft: u64, hard: Option<u64>) -> Vec<u64> {
    let target = hard.map_or(DESCRIPTOR_TARGET, |hard| hard.min(DESCRIPTOR_TARGET));
    let mut targets = Vec::with_capacity(2);
    for candidate in [target, target.min(DESCRIPTOR_FALLBACK)] {
        if candidate > soft && !targets.contains(&candidate) {
            targets.push(candidate);
        }
    }
    targets
}

/// Raises the open-file soft limit toward the hard one, and says what it is.
///
/// `None` where the limit is unlimited or this platform has none to read.
#[cfg(unix)]
fn raise_descriptor_limit() -> Option<u64> {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let limit = getrlimit(Resource::Nofile);
    let soft = limit.current?;
    for target in descriptor_targets(soft, limit.maximum) {
        if setrlimit(
            Resource::Nofile,
            Rlimit {
                current: Some(target),
                maximum: limit.maximum,
            },
        )
        .is_ok()
        {
            return Some(target);
        }
    }
    // Refused or not needed: what the process already had is the answer.
    Some(soft)
}

#[cfg(not(unix))]
fn raise_descriptor_limit() -> Option<u64> {
    None
}

/// Resolves on the first SIGINT or, on Unix, SIGTERM.
///
/// On Unix both handlers are installed when this is called rather than when the
/// future is first polled, so the caller can report a failure to install them
/// before it starts serving, and a SIGINT that arrives before the first poll is
/// not the default "terminate now". (`tokio::signal::ctrl_c` installs its
/// handler only on first poll, which is why it is used only where there is no
/// Unix signal API.)
fn shutdown_signal() -> std::io::Result<impl std::future::Future<Output = ()> + Send + 'static> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        Ok(async move {
            // `None` means the handler could not be kept registered; waiting
            // forever would make the signal do nothing at all, so it counts as
            // the signal.
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
        })
    }
    #[cfg(not(unix))]
    Ok(async move {
        // An error here means the handler could not be kept registered;
        // waiting forever would make Ctrl-C do nothing at all, so treat it as
        // the signal.
        let _ = tokio::signal::ctrl_c().await;
    })
}

/// Serves `app` on `listener` under `limits` until `shutdown` resolves.
///
/// This is the loop `serve_http` runs, public so a test can drive the real
/// connection handling — the header and body deadlines, the per-peer bounds,
/// the peer address the event stream reads, the drain — on a port of its own.
/// Each connection is HTTP/1.1 with upgrades, which is what the WebSocket event
/// stream and streamable-HTTP MCP need; the request carries
/// [`axum::extract::ConnectInfo`]`<SocketAddr>` for the peer.
///
/// `limits` is used as given: fitting the connection cap to the open-file
/// limit is `serve_http`'s job, via [`ServeLimits::fitted_to_descriptors`].
///
/// On shutdown the listener is closed first, so nothing new is accepted, then
/// every open connection is told to finish the request it is serving and
/// close, and this returns once they have or once
/// [`ServeLimits::shutdown_grace`] has passed.
pub async fn serve_listener<F>(
    listener: tokio::net::TcpListener,
    app: Router,
    limits: ServeLimits,
    shutdown: F,
) where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let connections = Arc::new(tokio::sync::Semaphore::new(limits.max_connections.max(1)));
    let peers = PeerSlots::default();
    // Every connection task holds a receiver; `closed()` on the sender resolves
    // once the last of them has gone, which is what "drained" means.
    let (drain, draining) = tokio::sync::watch::channel(false);
    let app = app.layer(axum::Extension(PendingSocketQuota(
        limits.max_pending_sockets_per_peer,
    )));
    let mut shutdown = std::pin::pin!(shutdown);

    loop {
        let permit = tokio::select! {
            () = &mut shutdown => break,
            permit = Arc::clone(&connections).acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => break,
            },
        };
        let (stream, peer) = tokio::select! {
            () = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    // A connection that failed between the kernel accepting it
                    // and us taking it is that peer's problem. Anything else —
                    // out of descriptors, chiefly — would spin this loop, so
                    // back off the way `axum::serve` does, but not past a
                    // shutdown: a SIGTERM during the back-off is answered now.
                    if !is_connection_error(&error) {
                        tokio::select! {
                            () = &mut shutdown => break,
                            () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                        }
                    }
                    continue;
                }
            },
        };
        let Some(peer_permit) = peers.try_acquire(peer.ip(), limits.max_connections_per_peer, None)
        else {
            // Closed without a response: the peer already holds its share, and
            // writing to it would cost more than the connection is worth.
            drop(stream);
            continue;
        };
        let _ = stream.set_nodelay(true);
        let body_read_timeout = limits.body_read_timeout;
        let routes = app.clone();
        let service = hyper_util::service::TowerToHyperService::new(tower::service_fn(
            move |request: axum::http::Request<hyper::body::Incoming>| {
                let routes = routes.clone();
                async move {
                    // The head is complete by the time this runs, so this is
                    // where the body's clock starts.
                    let expired = Arc::new(std::sync::atomic::AtomicBool::new(false));
                    let mut request = request.map(|body| {
                        DeadlineBody::new(body, body_read_timeout, Arc::clone(&expired))
                    });
                    request
                        .extensions_mut()
                        .insert(axum::extract::ConnectInfo(peer));
                    let response = tower::ServiceExt::oneshot(routes, request).await?;
                    // Whatever read the body answered its failure in its own
                    // way — axum's extractors with a plain-text 400 "Failed to
                    // buffer the request body", which reads as a malformed
                    // request. A body that ran out of time is a timeout, and is
                    // answered as one in the API's envelope.
                    if expired.load(std::sync::atomic::Ordering::Acquire) {
                        return Ok(body_deadline_response(body_read_timeout));
                    }
                    Ok::<_, std::convert::Infallible>(response)
                }
            },
        ));
        let mut draining = draining.clone();
        let header_read_timeout = limits.header_read_timeout;
        tokio::spawn(async move {
            let _permit = permit;
            let _peer_permit = peer_permit;
            let mut builder = hyper::server::conn::http1::Builder::new();
            builder
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(header_read_timeout);
            let connection = builder
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                .with_upgrades();
            let mut connection = std::pin::pin!(connection);
            tokio::select! {
                // A connection error is the peer's: a reset, a malformed head,
                // or the header deadline. There is nobody to report it to.
                _ = connection.as_mut() => return,
                _ = draining.wait_for(|stop| *stop) => {}
            }
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        });
    }

    // Stop accepting before waiting for anything, so a client retrying during
    // the drain is refused by the kernel rather than queued behind it.
    drop(listener);
    let _ = drain.send(true);
    drop(draining);
    let _ = tokio::time::timeout(limits.shutdown_grace, drain.closed()).await;
}

/// Whether an accept error belongs to one connection rather than the listener.
fn is_connection_error(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
    )
}

/// A request body that fails once its deadline has passed.
///
/// A deadline on the whole body rather than on each frame, so a peer trickling
/// one byte just inside a per-frame timeout still runs out of time. The error
/// reaches whatever is reading the body, and hyper closes a connection whose
/// request body was not read to its end.
///
/// `expired` is set when the deadline fails a read, so the listener can answer
/// the request as a timeout whatever the reader made of the error — a `Json`
/// extractor, left alone, answers it as a plain-text 400.
struct DeadlineBody<B> {
    inner: B,
    deadline: std::pin::Pin<Box<tokio::time::Sleep>>,
    expired: Arc<std::sync::atomic::AtomicBool>,
}

impl<B> DeadlineBody<B> {
    fn new(
        inner: B,
        within: std::time::Duration,
        expired: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            inner,
            deadline: Box::pin(tokio::time::sleep(within)),
            expired,
        }
    }
}

/// The answer to a request whose body did not arrive within `within` of its
/// head: 408, in the envelope the API's other refusals use.
///
/// hyper closes the connection afterwards, because the body was not read to
/// its end.
fn body_deadline_response(within: std::time::Duration) -> Response {
    (
        StatusCode::REQUEST_TIMEOUT,
        Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": false,
            "code": "timeout",
            "error": format!(
                "the request body did not arrive within the listener's body deadline \
                 ({within:?} from the end of the request head)"
            ),
        })),
    )
        .into_response()
}

/// The error a [`DeadlineBody`] reads as once its time is up.
#[derive(Debug, thiserror::Error)]
#[error("the request body did not arrive within the listener's body deadline")]
struct BodyDeadlineElapsed;

impl<B> hyper::body::Body for DeadlineBody<B>
where
    B: hyper::body::Body + Unpin,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Data = B::Data;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        // The body first, so data that is already here is never refused for
        // arriving at the deadline.
        if let std::task::Poll::Ready(frame) = std::pin::Pin::new(&mut this.inner).poll_frame(cx) {
            return std::task::Poll::Ready(frame.map(|frame| frame.map_err(Into::into)));
        }
        match std::future::Future::poll(this.deadline.as_mut(), cx) {
            std::task::Poll::Ready(()) => {
                this.expired
                    .store(true, std::sync::atomic::Ordering::Release);
                std::task::Poll::Ready(Some(Err(Box::new(BodyDeadlineElapsed))))
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

/// The per-peer pre-authentication quota, carried to the event route.
///
/// An extension rather than a field on [`Api`] because the router is built
/// before the listener's limits are known, and `router` is public API that
/// takes no limits.
#[derive(Debug, Clone, Copy)]
struct PendingSocketQuota(usize);

/// What a peer's per-peer quotas are counted under.
///
/// A loopback peer — 127.0.0.0/8, `::1`, or either mapped into IPv6 — is
/// [`PeerKey::Loopback`], one key for all of them: behind `tailscale serve` or
/// any local proxy every client arrives from loopback, so a per-address share
/// there would be one share for the whole tailnet. What a loopback peer is held
/// to is the caller's choice (see [`PeerSlots::try_acquire`]).
///
/// An IPv6 peer is otherwise counted by its /64 when it is global unicast,
/// because such a host is normally handed a whole /64 and can pick a fresh
/// address in it for every connection. A unique-local (`fc00::/7`) or
/// link-local (`fe80::/10`) peer is counted by its full address: every tailnet
/// node's address sits in Tailscale's one ULA /64 (`fd7a:115c:a1e0::/48`), and
/// every host on a LAN shares its link's /64, so a /64 key there gave one
/// token-less node the whole tailnet's share.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum PeerKey {
    /// Every loopback peer, together.
    Loopback,
    /// One address, or one global unicast /64.
    Address(std::net::IpAddr),
}

/// The [`PeerKey`] a peer address is counted under.
fn peer_key(peer: std::net::IpAddr) -> PeerKey {
    match peer {
        std::net::IpAddr::V4(v4) if v4.is_loopback() => PeerKey::Loopback,
        std::net::IpAddr::V4(v4) => PeerKey::Address(std::net::IpAddr::V4(v4)),
        std::net::IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return peer_key(std::net::IpAddr::V4(v4));
            }
            if v6.is_loopback() {
                return PeerKey::Loopback;
            }
            let [a, b, c, d, ..] = v6.segments();
            // fc00::/7 unique-local and fe80::/10 link-local: one address is
            // one host, and the /64 is shared by many.
            if a & 0xfe00 == 0xfc00 || a & 0xffc0 == 0xfe80 {
                return PeerKey::Address(std::net::IpAddr::V6(v6));
            }
            PeerKey::Address(std::net::IpAddr::V6(std::net::Ipv6Addr::new(
                a, b, c, d, 0, 0, 0, 0,
            )))
        }
    }
}

/// Counts what each peer currently holds, against a per-peer quota.
///
/// A mutex over a map rather than anything cleverer: it is taken once per
/// accepted connection or pending socket, never across an await, and an entry
/// is removed as soon as its count returns to zero, so the map holds only the
/// peers that are connected right now. Keyed by [`peer_key`].
#[derive(Debug, Clone, Default)]
struct PeerSlots(Arc<std::sync::Mutex<std::collections::HashMap<PeerKey, usize>>>);

impl PeerSlots {
    /// Takes one of `peer`'s places, or `None` if it already holds its quota.
    ///
    /// A peer with an address key may hold `limit`. Loopback peers are held
    /// together to `loopback_limit`, or, when that is `None`, always admitted
    /// with a permit that counts nothing — the connection cap's choice, since
    /// behind `tailscale serve` loopback is every client and only the global
    /// cap means anything there.
    fn try_acquire(
        &self,
        peer: std::net::IpAddr,
        limit: usize,
        loopback_limit: Option<usize>,
    ) -> Option<PeerPermit> {
        let key = peer_key(peer);
        let limit = match (key, loopback_limit) {
            (PeerKey::Loopback, None) => {
                return Some(PeerPermit {
                    slots: self.clone(),
                    key: None,
                });
            }
            (PeerKey::Loopback, Some(loopback_limit)) => loopback_limit,
            (PeerKey::Address(_), _) => limit,
        };
        let mut held = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let count = held.entry(key).or_insert(0);
        if *count >= limit {
            if *count == 0 {
                held.remove(&key);
            }
            return None;
        }
        *count += 1;
        Some(PeerPermit {
            slots: self.clone(),
            key: Some(key),
        })
    }

    /// How many places `peer`'s key holds.
    #[cfg(test)]
    fn held(&self, peer: std::net::IpAddr) -> usize {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&peer_key(peer))
            .copied()
            .unwrap_or(0)
    }
}

/// One peer's place, given back when dropped.
#[derive(Debug)]
struct PeerPermit {
    slots: PeerSlots,
    key: Option<PeerKey>,
}

impl Drop for PeerPermit {
    fn drop(&mut self) {
        let Some(key) = self.key else {
            return;
        };
        let mut held = self
            .slots
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = held.get_mut(&key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                held.remove(&key);
            }
        }
    }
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
        assert!(!secrets_match("hunter22", "hunter2"));
        assert!(!secrets_match("hunter2\0", "hunter2"));
        assert!(!secrets_match("", "hunter2"));
        assert!(!secrets_match("hunter2", ""));
        // Not a match, and this is the whole of `router` takes a token by
        // value and cannot refuse an empty one on a caller's behalf, so an
        // empty expectation used to let an empty header through with a full
        // grant.
        assert!(!secrets_match("", ""));
    }

    fn assert_unknown_field_is_rejected<T>(mut value: serde_json::Value)
    where
        T: serde::de::DeserializeOwned,
    {
        let serde_json::Value::Object(object) = &mut value else {
            panic!("test request must be an object");
        };
        object.insert(
            "unexpected_safety_field".to_owned(),
            serde_json::Value::Bool(true),
        );
        assert!(
            serde_json::from_value::<T>(value).is_err(),
            "unknown field was accepted"
        );
    }

    #[test]
    fn mutating_request_bodies_reject_unknown_fields() {
        assert_unknown_field_is_rejected::<RunBody>(serde_json::json!({
            "hosts": "@all",
            "command": ["true"]
        }));
        assert_unknown_field_is_rejected::<CancelBody>(serde_json::json!({}));
        assert_unknown_field_is_rejected::<SubmitBody>(serde_json::json!({
            "manifest": "manifest",
            "idempotency_token": "token"
        }));
        assert_unknown_field_is_rejected::<ResumeBody>(serde_json::json!({
            "manifest_id": "manifest"
        }));
        let run_id = "a".repeat(64);
        let selected = serde_json::from_value::<ResumeBody>(serde_json::json!({
            "manifest_id": "manifest",
            "run_id": run_id
        }))
        .expect("resume accepts an optional run selector");
        assert_eq!(selected.run_id.as_deref(), Some(run_id.as_str()));
        let submit_run_id = "b".repeat(64);
        let submit = serde_json::from_value::<SubmitBody>(serde_json::json!({
            "manifest": "[manifest]\\nname = 'sweep'\\n",
            "idempotency_token": "retry-token",
            "run_id": submit_run_id,
            "plan_token": "approval"
        }))
        .expect("submit confirmation accepts its planned run identity");
        assert_eq!(submit.run_id.as_deref(), Some(submit_run_id.as_str()));
        assert_unknown_field_is_rejected::<SyncBody>(serde_json::json!({
            "profile": "profile"
        }));
        assert_unknown_field_is_rejected::<WatchControlBody>(serde_json::json!({
            "control_id": "control"
        }));
        assert_unknown_field_is_rejected::<CopyBody>(serde_json::json!({
            "hosts": "@all",
            "sources": ["source"],
            "destination": "destination"
        }));
        let legacy = serde_json::from_value::<CopyBody>(serde_json::json!({
            "hosts": "@all",
            "sources": ["source"],
            "destination": "destination"
        }))
        .unwrap();
        assert!(!legacy.mkpath, "omitted mkpath keeps the old wire default");
        let enabled = serde_json::from_value::<CopyBody>(serde_json::json!({
            "hosts": "@all",
            "sources": ["source"],
            "destination": "destination",
            "mkpath": true
        }))
        .unwrap();
        assert!(enabled.mkpath);
        assert_unknown_field_is_rejected::<FetchBody>(serde_json::json!({
            "hosts": "@all",
            "remote": "remote",
            "into": "{host}"
        }));
        assert_unknown_field_is_rejected::<WakeBody>(serde_json::json!({
            "hosts": "@all"
        }));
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
                spacedeck_test_support::scratch_root()
                    .join(format!("spacedeck-serve-test-{}", std::process::id())),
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

    #[test]
    fn a_token_the_first_frame_cannot_carry_is_refused_before_binding() {
        let options = |token: String, readonly_token: Option<String>| ServeOptions {
            addr: "127.0.0.1:0".parse().unwrap(),
            token,
            readonly_token,
            allow_public_bind: false,
            cockpit_dir: None,
        };
        let longest = "t".repeat(MAX_CLIENT_FRAME_BYTES);
        check_servable(&options(longest.clone(), Some(longest.clone()))).unwrap();

        let error = check_servable(&options(format!("{longest}t"), None)).unwrap_err();
        assert_eq!(
            error,
            ServeError::TokenTooLong {
                which: "bearer token",
                length: MAX_CLIENT_FRAME_BYTES + 1,
                max: MAX_CLIENT_FRAME_BYTES,
            }
        );
        let error =
            check_servable(&options("t".to_owned(), Some(format!("{longest}r")))).unwrap_err();
        assert!(
            matches!(
                error,
                ServeError::TokenTooLong {
                    which: "read-only token",
                    ..
                }
            ),
            "{error}"
        );
    }

    #[test]
    fn a_peer_quota_is_per_address_and_given_back() {
        let slots = PeerSlots::default();
        let one: std::net::IpAddr = "100.64.0.1".parse().unwrap();
        let two: std::net::IpAddr = "100.64.0.2".parse().unwrap();

        let held: Vec<_> = (0..4)
            .map(|_| slots.try_acquire(one, 4, None).unwrap())
            .collect();
        assert!(slots.try_acquire(one, 4, None).is_none(), "past the quota");
        // Another address is untouched by the first one's use of its share.
        let other = slots.try_acquire(two, 4, None).expect("a different peer");
        assert_eq!(slots.held(one), 4);
        assert_eq!(slots.held(two), 1);

        drop(held);
        drop(other);
        assert_eq!(slots.held(one), 0);
        assert!(
            slots.0.lock().unwrap().is_empty(),
            "no entry outlives its peer"
        );
        // A zero quota refuses without leaving an entry behind.
        assert!(slots.try_acquire(one, 0, None).is_none());
        assert!(slots.0.lock().unwrap().is_empty());
    }

    #[test]
    fn every_loopback_peer_shares_one_key() {
        // Behind `tailscale serve` every client arrives from loopback, so a
        // per-address share there was one share for the whole tailnet.
        for text in [
            "127.0.0.1",
            "127.0.0.2",
            "127.255.255.254",
            "::1",
            "::ffff:127.0.0.1",
        ] {
            let peer: std::net::IpAddr = text.parse().unwrap();
            assert_eq!(peer_key(peer), PeerKey::Loopback, "{text}");
        }
        for text in ["100.64.0.1", "192.168.1.5", "8.8.8.8"] {
            let peer: std::net::IpAddr = text.parse().unwrap();
            assert_eq!(peer_key(peer), PeerKey::Address(peer), "{text}");
        }
        // A v4 peer through a dual-stack socket is still that v4 peer.
        let mapped: std::net::IpAddr = "::ffff:100.64.0.1".parse().unwrap();
        assert_eq!(
            peer_key(mapped),
            PeerKey::Address("100.64.0.1".parse().unwrap())
        );
    }

    #[test]
    fn a_global_unicast_ipv6_peer_is_counted_by_its_slash_64() {
        let one: std::net::IpAddr = "2001:db8:a1e0:ab12:4843:cd96:6258:b240".parse().unwrap();
        let same_64: std::net::IpAddr = "2001:db8:a1e0:ab12::1".parse().unwrap();
        let other_64: std::net::IpAddr = "2001:db8:a1e0:ab13::1".parse().unwrap();
        assert_eq!(
            peer_key(one),
            PeerKey::Address("2001:db8:a1e0:ab12::".parse().unwrap())
        );
        assert_eq!(peer_key(one), peer_key(same_64));
        assert_ne!(peer_key(one), peer_key(other_64));

        // A host rotating through its own /64 shares one quota.
        let slots = PeerSlots::default();
        let first = slots.try_acquire(one, 2, None).unwrap();
        let second = slots.try_acquire(same_64, 2, None).unwrap();
        assert!(
            slots.try_acquire(one, 2, None).is_none(),
            "the /64's quota is spent"
        );
        let other = slots
            .try_acquire(other_64, 2, None)
            .expect("a different /64");
        drop((first, second, other));
        assert!(slots.0.lock().unwrap().is_empty());
    }

    #[test]
    fn a_unique_local_or_link_local_ipv6_peer_is_counted_by_its_full_address() {
        // Every tailnet node's address sits in Tailscale's one ULA /64, and
        // every LAN host shares its link's /64, so keying these by /64 gave the
        // whole tailnet one peer's share.
        for (one, other) in [
            ("fd00:aa55::1", "fd00:aa55::2"),
            ("fc00::1", "fc00::2"),
            ("fe80::1", "fe80::2"),
            ("febf:ffff::1", "febf:ffff::2"),
        ] {
            let one: std::net::IpAddr = one.parse().unwrap();
            let other: std::net::IpAddr = other.parse().unwrap();
            assert_eq!(peer_key(one), PeerKey::Address(one), "{one}");
            assert_ne!(peer_key(one), peer_key(other), "{one} and {other}");
        }
        // Global unicast is still counted by its /64.
        let global: std::net::IpAddr = "2001:db8:1:2:3:4:5:6".parse().unwrap();
        assert_eq!(
            peer_key(global),
            PeerKey::Address("2001:db8:1:2::".parse().unwrap())
        );
        // Just outside fe80::/10 and fc00::/7 is not local.
        let outside: std::net::IpAddr = "fec0::1:2:3:4".parse().unwrap();
        assert_eq!(
            peer_key(outside),
            PeerKey::Address("fec0::".parse().unwrap())
        );

        let slots = PeerSlots::default();
        let one: std::net::IpAddr = "fd00:aa55::1".parse().unwrap();
        let two: std::net::IpAddr = "fd00:aa55::2".parse().unwrap();
        let held = slots.try_acquire(one, 1, None).unwrap();
        assert!(slots.try_acquire(one, 1, None).is_none());
        let other = slots
            .try_acquire(two, 1, None)
            .expect("another tailnet node has its own share");
        drop((held, other));
    }

    #[test]
    fn a_loopback_peer_is_never_refused_a_per_peer_place_and_counts_nothing() {
        let slots = PeerSlots::default();
        let loopback: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let held: Vec<_> = (0..8)
            .map(|_| {
                slots
                    .try_acquire(loopback, 2, None)
                    .expect("loopback has no quota")
            })
            .collect();
        // Even a zero quota admits it: without a loopback limit, only the
        // global connection cap bounds loopback.
        let zero = slots
            .try_acquire(loopback, 0, None)
            .expect("loopback has no quota");
        assert!(slots.0.lock().unwrap().is_empty(), "loopback was counted");
        drop(held);
        drop(zero);
        assert!(slots.0.lock().unwrap().is_empty());
    }

    #[test]
    fn loopback_peers_share_one_counted_bucket_when_given_a_limit() {
        let slots = PeerSlots::default();
        let v4: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let other_v4: std::net::IpAddr = "127.0.0.2".parse().unwrap();
        let v6: std::net::IpAddr = "::1".parse().unwrap();
        // Three addresses, one bucket: a local account cannot multiply its
        // share by switching loopback address.
        let held = vec![
            slots.try_acquire(v4, 1, Some(3)).unwrap(),
            slots.try_acquire(other_v4, 1, Some(3)).unwrap(),
            slots.try_acquire(v6, 1, Some(3)).unwrap(),
        ];
        assert_eq!(slots.held(v4), 3);
        assert!(slots.try_acquire(v6, 99, Some(3)).is_none(), "bucket full");
        // The per-address quota is not what loopback is held to.
        assert!(slots.try_acquire(v4, 99, Some(3)).is_none());
        // Uncounted admission, the connection cap's, is untouched by it.
        let uncounted = slots.try_acquire(v4, 1, None).expect("no loopback limit");
        assert_eq!(slots.held(v4), 3);
        drop(uncounted);
        drop(held);
        assert!(slots.0.lock().unwrap().is_empty());
    }

    #[test]
    fn a_full_loopback_bucket_leaves_pending_places_for_other_peers() {
        let peers = PeerSlots::default();
        let global = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let loopback: std::net::IpAddr = "127.0.0.1".parse().unwrap();

        let held: Vec<_> = (0..MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS)
            .map(|_| {
                admit_pending_socket(&peers, &global, Some((loopback, 4)))
                    .expect("within the loopback bucket")
            })
            .collect();
        let refusal = admit_pending_socket(&peers, &global, Some((loopback, 4)))
            .err()
            .expect("past the loopback bucket");
        assert!(refusal.contains("loopback"), "{refusal}");
        // The refused socket took no global place.
        assert_eq!(
            global.load(std::sync::atomic::Ordering::Acquire),
            MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS
        );

        // Directly bound peers still get every remaining place, each within
        // its own share.
        let remaining = MAX_UNAUTHENTICATED_SOCKETS - MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS;
        assert!(remaining > 0);
        let tailnet: Vec<_> = (0..remaining)
            .map(|index| {
                let peer = std::net::IpAddr::V4(std::net::Ipv4Addr::new(
                    100,
                    64,
                    0,
                    u8::try_from(index + 1).unwrap(),
                ));
                admit_pending_socket(&peers, &global, Some((peer, 1)))
                    .expect("a tailnet peer is admitted beside a full loopback bucket")
            })
            .collect();
        // The global ceiling still holds over all of them.
        let peer: std::net::IpAddr = "100.64.1.1".parse().unwrap();
        let refusal = admit_pending_socket(&peers, &global, Some((peer, 1)))
            .err()
            .expect("past the global ceiling");
        assert!(refusal.contains("the limit is 16"), "{refusal}");

        drop(held);
        drop(tailnet);
        assert_eq!(global.load(std::sync::atomic::Ordering::Acquire), 0);
        assert!(peers.0.lock().unwrap().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn the_descriptor_targets_fall_back_under_macos_open_max() {
        // An unlimited hard limit: 65536 first, then macOS's OPEN_MAX, which
        // is what a Mac accepts after refusing the first.
        assert_eq!(descriptor_targets(256, None), vec![65_536, 10_240]);
        // A hard limit between the two: itself, then the fallback.
        assert_eq!(descriptor_targets(256, Some(20_000)), vec![20_000, 10_240]);
        // A hard limit below the fallback is asked for once.
        assert_eq!(descriptor_targets(256, Some(4_096)), vec![4_096]);
        // A soft limit already at or above the fallback only tries to go
        // higher.
        assert_eq!(descriptor_targets(10_240, None), vec![65_536]);
        assert_eq!(descriptor_targets(65_536, None), Vec::<u64>::new());
        // Never lower.
        assert_eq!(
            descriptor_targets(100_000, Some(1_000_000)),
            Vec::<u64>::new()
        );
    }

    #[test]
    fn the_connection_cap_leaves_a_quarter_of_the_descriptors() {
        let limits = ServeLimits::default();
        assert_eq!(limits.max_connections, 1024);
        // Unknown or unlimited changes nothing.
        assert_eq!(limits.fitted_to_descriptors(None).max_connections, 1024);
        // systemd's usual soft limit: a full listener used to leave no
        // descriptor for the SSH dial the request was made for.
        assert_eq!(
            limits.fitted_to_descriptors(Some(1024)).max_connections,
            768
        );
        // A raised limit leaves the configured cap as it was.
        assert_eq!(
            limits.fitted_to_descriptors(Some(65_536)).max_connections,
            1024
        );
        assert_eq!(limits.fitted_to_descriptors(Some(4)).max_connections, 3);
        // Never zero: a listener that accepts nothing is not a listener.
        assert_eq!(limits.fitted_to_descriptors(Some(0)).max_connections, 1);
        // Only the cap moves.
        let fitted = limits.fitted_to_descriptors(Some(1024));
        assert_eq!(
            ServeLimits {
                max_connections: limits.max_connections,
                ..fitted
            },
            limits
        );
    }

    #[cfg(unix)]
    #[test]
    fn raising_the_descriptor_limit_never_lowers_it() {
        let before = rustix::process::getrlimit(rustix::process::Resource::Nofile).current;
        let after = raise_descriptor_limit();
        match (before, after) {
            (Some(before), Some(after)) => assert!(after >= before, "{before} -> {after}"),
            (None, None) => {}
            other => panic!("the limit changed kind: {other:?}"),
        }
    }

    struct NeverReadySink;

    impl futures::Sink<axum::extract::ws::Message> for NeverReadySink {
        type Error = std::convert::Infallible;

        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }

        fn start_send(
            self: std::pin::Pin<&mut Self>,
            _item: axum::extract::ws::Message,
        ) -> Result<(), Self::Error> {
            Ok(())
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }

        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }
    }

    #[tokio::test]
    async fn a_slow_event_reader_hits_the_send_deadline() {
        let mut sink = NeverReadySink;
        assert!(matches!(
            send_event(&mut sink, "{}".to_owned()).await,
            SendResult::TimedOut
        ));
    }
}
