//! A [`FleetOps`] that talks to a `spacedeck serve` over HTTP.
//!
//! This is what the web cockpit uses, and it is not only scaffolding for that:
//! natively it means `spacedeck tui --remote <url>` drives a fleet the local
//! machine has no SSH reach into — a laptop on the wrong network, a phone, a
//! second operator who has the token but not the keys.
//!
//! One implementation serves both, which is the point. The alternative — a
//! browser-only client written against `web-sys` — is a second codebase that
//! nobody exercises on the way to work every day, and it would rot.

use std::collections::BTreeMap;

use crate::ops::{
    CancelAnswer, CancelRequest, Cancelled, CapacityRow, CheckRow, Counted, FleetOps,
    GangWatchSnapshot, Gated, HistoryRow, JobDetail, JobListing, JobRow, LedgerRow, Listing,
    LogChunk, ManifestInput, OpsError, OpsFuture, Plan, PlanRow, ResumeAnswer, ResumeRequest,
    RunAnswer, RunRow, SessionRow, SubmitAnswer, SubmitRequest, SyncAnswer, SyncRequest, SyncRow,
    Trends, WakeAnswer, WakeRequest, WatchControlRequest, WatchEvent, WatchHeartbeat, WatchKind,
    WatchLifecycle, WatchPolicy, WatchStartAnswer, WatchStartRequest, WatchStarted, WatchStatus,
    WatchStopped, Woken,
};
use spacedeck::job::JobStatus;
use spacedeck::recovery::CapacityPolicy;
use spacedeck::telemetry::HostSample;

/// A cockpit data source backed by the REST API.
pub struct HttpOps {
    base: String,
    token: String,
    client: reqwest::Client,
    /// Reapplied at every request so WASM bounds fetch and response-body reads.
    request_timeout: std::time::Duration,
    /// Profiles are configuration, not fleet state, so they are fetched once at
    /// construction rather than on every frame.
    profiles: Vec<SyncRow>,
    /// The `trends` the last fleet answer carried, served to
    /// [`FleetOps::trends`] without a second round trip.
    trends: std::sync::Mutex<Trends>,
    /// Safety/version negotiation, fetched before the first mutation.
    capabilities: std::sync::Mutex<Option<Capabilities>>,
    /// The hosts of the last run that did not run, for
    /// [`FleetOps::take_run_outcomes`].
    run_outcomes: std::sync::Mutex<Vec<spacedeck::contract::HostResult>>,
    /// The largest response body read before the answer is refused;
    /// [`RESPONSE_CEILING_BYTES`] unless the caller lowered it.
    response_ceiling: usize,
}

/// JSON's worst-case expansion of one output byte: a control byte such as
/// `0x01` is written `\u0001`.
const JSON_ESCAPE_FACTOR: usize = 6;

/// What the response ceiling allows each host for the envelope and its own
/// metadata (status, exit, duration, error text, retry flag).
const HOST_METADATA_BYTES: usize = 1024;

/// The hosts whose metadata [`RESPONSE_CEILING_BYTES`] covers: 16 MiB at
/// [`HOST_METADATA_BYTES`] each.
const RESPONSE_CEILING_HOSTS: usize = 16_384;

/// The response bound for a route whose answer carries `output_bytes` of
/// retained output across `hosts` hosts: every output byte escaped at JSON's
/// worst case, plus 1 KiB per host for the envelope and its metadata.
#[must_use]
pub const fn response_ceiling(output_bytes: usize, hosts: usize) -> usize {
    JSON_ESCAPE_FACTOR * output_bytes + HOST_METADATA_BYTES * hosts
}

/// The largest response body any route's contract admits, 400 MiB.
///
/// `/api/v1/run` is the largest: its retained output is at most
/// [`spacedeck::contract::AGGREGATE_OUTPUT_CEILING_BYTES`] (64 MiB) across all
/// hosts, JSON escaping turns one byte into at most six, and 16 MiB covers the
/// envelope and per-host metadata for 16,384 hosts:
/// 6 × 64 MiB + 16 MiB. Sync and fetch output sit under the same ceiling.
/// Listings and session peeks have no count cap of their own, so every route
/// takes this bound rather than a smaller guess; a listing larger than it is
/// refused, not read. [`HttpOps::with_response_ceiling`] lowers it for one
/// client.
pub const RESPONSE_CEILING_BYTES: usize = response_ceiling(
    spacedeck::contract::AGGREGATE_OUTPUT_CEILING_BYTES,
    RESPONSE_CEILING_HOSTS,
);

/// Reads a response body as JSON, refusing it as soon as it passes `ceiling`.
///
/// The one reader every route goes through, on native and in the browser.
/// The body is consumed chunk by chunk and each chunk is checked
/// before it is kept, so an oversized answer is refused while it is still
/// arriving, whatever its `Content-Length` says and whether or not it sent
/// one; a declared length above the bound is refused before any of the body
/// is read. Dropping the stream closes the connection.
///
/// A body that ends early or is not JSON reads as `Null`, as it always has, so
/// [`interpret`] answers with the status's own error.
async fn read_json(
    response: reqwest::Response,
    ceiling: usize,
) -> Result<serde_json::Value, OpsError> {
    use futures::StreamExt as _;

    let limit = u64::try_from(ceiling).unwrap_or(u64::MAX);
    if let Some(declared) = response.content_length()
        && declared > limit
    {
        return Err(oversized_response(ceiling, declared));
    }
    let mut body = Vec::new();
    let mut chunks = response.bytes_stream();
    while let Some(chunk) = chunks.next().await {
        let Ok(chunk) = chunk else {
            return Ok(serde_json::Value::Null);
        };
        if chunk.len() > ceiling - body.len() {
            let read = body.len().saturating_add(chunk.len());
            return Err(oversized_response(
                ceiling,
                u64::try_from(read).unwrap_or(u64::MAX),
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null))
}

/// The refusal of a response larger than any route's contract admits. Not
/// retryable: the same request would get the same answer.
fn oversized_response(ceiling: usize, read: u64) -> OpsError {
    OpsError::transport(
        format!(
            "the server's response is larger than the {ceiling}-byte bound (at least {read} \
             bytes); refused before reading the rest"
        ),
        false,
    )
}

/// Server safety/version advertisement required by mutating requests.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
struct Capabilities {
    schema: String,
    api_version: String,
    approval_version: String,
    features: CapabilityFeatures,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
// These are independent wire capabilities advertised by the server. Keeping
// them as separate flags preserves forward-compatible additive negotiation.
#[allow(clippy::struct_excessive_bools)]
struct CapabilityFeatures {
    plan_only: bool,
    narrowed_sync: bool,
    safe_plan_summaries: bool,
    typed_mutations: bool,
    #[serde(default)]
    interactive_watches: bool,
    /// Manifest submissions and resumes use the durable run coordinator.
    #[serde(default)]
    coordinated_runs: bool,
}

/// How long a connection attempt to the server may take.
///
/// Native only, and gated to say so: a browser `fetch` is bounded by the
/// browser, `reqwest`'s builder has no such knob there, and a constant nothing
/// can read is a warning in the WASM build rather than documentation.
#[cfg(not(target_arch = "wasm32"))]
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// How long any one request may take, connection included.
const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);

/// Current Unix seconds for displaying the remaining lifetime of a server
/// plan. Kept here because the browser build does not include the native plan
/// store module.
#[cfg(not(target_arch = "wasm32"))]
fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

/// The browser's wall clock. `SystemTime::now` panics on wasm32, and a panic
/// inside a request future is a request that never finishes: the browser
/// cockpit's Config tab stayed busy for as long as the page was open.
#[cfg(target_arch = "wasm32")]
fn now_secs() -> u64 {
    let millis = js_sys::Date::now();
    if millis.is_finite() && millis >= 0.0 {
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let secs = (millis / 1_000.0) as u64;
        secs
    } else {
        0
    }
}

/// Client defaults. Native requests also use their per-request timeout below;
/// the WASM client has no builder-level timeout, so each request carries it.
#[cfg(not(target_arch = "wasm32"))]
fn build_client(request_timeout: std::time::Duration) -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(request_timeout)
        .build()
        .map_err(|e| format!("could not build an HTTP client: {e}"))
}

// The `Result` is the shape of the other build's signature, which is the only
// reason this one has it: a browser's client cannot fail to be constructed.
#[cfg(target_arch = "wasm32")]
#[allow(clippy::unnecessary_wraps)]
fn build_client(_request_timeout: std::time::Duration) -> Result<reqwest::Client, String> {
    Ok(reqwest::Client::new())
}

/// The whole of what went wrong, not only its first line.
///
/// `reqwest::Error`'s `Display` is "error sending request for url (…)" for a
/// timeout, a refused connection and a failed name lookup alike; the reason is
/// in the source chain. An operator whose cockpit says only that the request
/// failed cannot tell a wrong port from a dead server.
fn describe(error: &reqwest::Error) -> String {
    let mut text = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        let line = cause.to_string();
        if !text.contains(&line) {
            text.push_str(": ");
            text.push_str(&line);
        }
        source = cause.source();
    }
    text
}

/// A request that never became a response, classified.
///
/// Retryable only when the connection was never established, which is the same
/// line [`spacedeck::transport::TransportError::is_retryable`] draws over SSH
/// and for the same reason: a request that timed out may be running on the
/// server right now, and asking again would be asking twice.
fn unanswered(error: &reqwest::Error, base: &str) -> OpsError {
    // A browser build cannot tell the two apart: `fetch` reports one opaque
    // failure and reqwest's wasm client has no `is_connect`. Failing closed
    // costs a retry that would have worked; failing open costs a command that
    // ran twice, which is the trade the SSH side makes as well.
    #[cfg(target_arch = "wasm32")]
    let retryable = false;
    #[cfg(not(target_arch = "wasm32"))]
    let retryable = error.is_connect();
    // The browser's error carries no URL, so the server is named from the
    // base this client was pointed at. A native error already names its URL.
    #[cfg(target_arch = "wasm32")]
    let message = browser_unanswered(
        Some(error.url().map_or(base, reqwest::Url::as_str)),
        &describe(error),
    );
    #[cfg(not(target_arch = "wasm32"))]
    let message = {
        let _ = base;
        describe(error)
    };
    OpsError::transport(message, retryable)
}

/// A run's per-host results as rows, and the hosts among them that did not run.
///
/// Folded within one outcome at a time, as the live Run view folds: the core
/// fold compares output and exit only, so a host never reached and a host that
/// ran and printed nothing shared a row — both have no output, and one of them
/// has no exit either. A host "did not run" on the rule the live view uses:
/// unreachable, cancelled, or failed without an exit code.
fn fold_run_results(
    results: &[spacedeck::contract::HostResult],
) -> (RunAnswer, Vec<spacedeck::contract::HostResult>) {
    use spacedeck::contract::HostStatus;
    /// A group's key: the class and reason of hosts that did not run.
    type Outcome = Option<(HostStatus, Option<String>)>;
    let did_not_run = |result: &spacedeck::contract::HostResult| {
        matches!(
            result.status,
            HostStatus::Unreachable | HostStatus::Cancelled
        ) || (result.status == HostStatus::Failed && result.exit.is_none())
    };
    let mut groups: Vec<(Outcome, Vec<spacedeck::contract::HostResult>)> = Vec::new();
    let mut outcomes = Vec::new();
    for result in results {
        let key = did_not_run(result).then(|| (result.status, result.error.clone()));
        if key.is_some() {
            let mut outcome = result.clone();
            outcome.stdout.clear();
            outcome.stderr.clear();
            outcomes.push(outcome);
        }
        match groups.iter_mut().find(|(group, _)| *group == key) {
            Some((_, members)) => members.push(result.clone()),
            None => groups.push((key, vec![result.clone()])),
        }
    }
    let rows = groups
        .iter()
        .flat_map(|(_, members)| spacedeck::contract::fold_results(members))
        .map(|fold| RunRow {
            hosts: fold.label(),
            exit: fold.exit,
            output: fold.output.clone(),
        })
        .collect();
    (RunAnswer::Rows(rows), outcomes)
}

/// A failed browser `fetch`, said in the cockpit's words.
///
/// reqwest's wasm client wraps the browser's exception in its debug form, so a
/// server that had gone away reached the status line as `error sending
/// request: JsValue(TypeError: NetworkError when attempting to fetch
/// resource.)`. The browser does not say more than "the fetch failed", so this
/// says which server could not be reached and keeps the browser's own reason
/// without the wrapper.
#[cfg(any(target_arch = "wasm32", test))]
fn browser_unanswered(url: Option<&str>, detail: &str) -> String {
    let server = url.map_or_else(String::new, |url| {
        let after_scheme = url.find("://").map_or(0, |at| at + 3);
        let end = url[after_scheme..]
            .find(['/', '?', '#'])
            .map_or(url.len(), |at| after_scheme + at);
        format!(" at {}", &url[..end])
    });
    let mut reason = detail;
    if let Some(start) = reason.find("JsValue(") {
        reason = &reason[start + "JsValue(".len()..];
        reason = reason.strip_suffix(')').unwrap_or(reason);
    }
    let reason = reason.trim();
    if reason.is_empty() {
        format!("cannot reach the spacedeck server{server}")
    } else {
        format!("cannot reach the spacedeck server{server}: {reason}")
    }
}

fn required_coordinated_run_id(
    value: Option<&str>,
    requested: Option<&str>,
    operation: &str,
) -> Result<String, OpsError> {
    let value = value.ok_or_else(|| {
        OpsError::transport(
            format!("invalid {operation} response: coordinated run ID is missing"),
            false,
        )
    })?;
    let parsed = spacedeck::run::RunId::parse(value.to_owned()).map_err(|error| {
        OpsError::transport(format!("invalid {operation} run ID: {error}"), false)
    })?;
    if requested.is_some_and(|requested| requested != parsed.as_str()) {
        return Err(OpsError::transport(
            format!("invalid {operation} response: selected run ID changed"),
            false,
        ));
    }
    Ok(parsed.as_str().to_owned())
}

fn require_coordinated_run_id(
    value: Option<&str>,
    requested: Option<&str>,
    operation: &str,
) -> Result<(), OpsError> {
    required_coordinated_run_id(value, requested, operation).map(|_| ())
}

/// What a 401 says.
///
/// One sentence on both builds. The browser cockpit recognises it by
/// [`HttpOps::TOKEN_REFUSED`] and replaces it with advice that depends on which
/// token was refused — a pasted one shadowing a good saved token must not be
/// answered with "forget the token".
const TOKEN_REFUSED: &str = "the server refused the token";

impl HttpOps {
    /// The message every 401 answer carries, so a face can tell a refused
    /// token from any other refusal without parsing prose.
    pub const TOKEN_REFUSED: &'static str = TOKEN_REFUSED;

    /// Sends native run context after resolving names in this client process.
    async fn request_run(
        &self,
        host_set: &str,
        command: &[String],
        cwd: Option<&str>,
        env: &[String],
        plan_token: Option<&str>,
    ) -> Result<RunAnswer, OpsError> {
        let carried = spacedeck::env::carried(env).map_err(|missing| {
            OpsError::refused(format!(
                "environment names are unavailable in this client: {}",
                missing.join(", ")
            ))
        })?;
        let environment = spacedeck::env::SecretEnvironment::new(carried)
            .map_err(|error| OpsError::refused(error.to_string()))?;
        self.request_run_with_environment(host_set, command, cwd, environment, plan_token)
            .await
    }

    /// Sends browser-supplied values without consulting this process's
    /// environment. The typed field remains private until the server receives
    /// it; public plan projections contain names only.
    async fn request_run_with_explicit_environment(
        &self,
        host_set: &str,
        command: &[String],
        cwd: Option<&str>,
        environment: &spacedeck::env::SecretEnvironment,
        plan_token: Option<&str>,
    ) -> Result<RunAnswer, OpsError> {
        self.request_run_with_environment(host_set, command, cwd, environment.clone(), plan_token)
            .await
    }

    async fn request_run_with_environment(
        &self,
        host_set: &str,
        command: &[String],
        cwd: Option<&str>,
        environment: spacedeck::env::SecretEnvironment,
        plan_token: Option<&str>,
    ) -> Result<RunAnswer, OpsError> {
        self.ensure_capabilities().await?;
        let response = self
            .client
            .post(self.url("/api/v1/run"))
            .bearer_auth(&self.token)
            .json(&serde_json::json!({
                "hosts": host_set,
                "command": command,
                "cwd": cwd,
                "env": environment,
                "plan_token": plan_token,
            }))
            .timeout(self.request_timeout)
            .send()
            .await
            .map_err(|error| unanswered(&error, &self.base))?;
        let (answer, outcomes) = Self::answer(response, self.response_ceiling).await?;
        if let Ok(mut kept) = self.run_outcomes.lock() {
            *kept = outcomes;
        }
        Ok(answer)
    }

    /// Reads a `/api/v1/run` response, plan gate included.
    ///
    /// A 202 is the server's gate holding the call: it carries the summary and
    /// the token that authorises exactly this call, once. Answering with them
    /// rather than with a refusal is what makes a wide run possible from a
    /// browser at all — the message used to end at "confirm from a shell", on
    /// the one face that has no shell.
    async fn answer(
        response: reqwest::Response,
        ceiling: usize,
    ) -> Result<(RunAnswer, Vec<spacedeck::contract::HostResult>), OpsError> {
        let status = response.status();
        let body = read_json(response, ceiling).await?;
        if status == reqwest::StatusCode::ACCEPTED {
            let plan = Self::plan(body, ())?.ok_or_else(|| {
                OpsError::transport(
                    "invalid run plan response: required fields are missing",
                    false,
                )
            })?;
            if plan.action != "run" {
                return Err(OpsError::transport(
                    format!("invalid run plan response: action {:?}", plan.action),
                    false,
                ));
            }
            return Ok((
                RunAnswer::NeedsConfirmation {
                    token: plan.token,
                    expires_at: plan.expires_at,
                    summary: plan.summary,
                },
                Vec::new(),
            ));
        }
        // Every other status through the same reader the read paths use, so a
        // refusal — a spent token, a host set that names nothing — arrives as
        // the server's sentence rather than as an empty result table.
        let body = interpret(status, body)?;
        let envelope: spacedeck::contract::Envelope = Self::decode(body, "run")?;
        Ok(fold_run_results(&envelope.results))
    }

    /// Bounds how long one request may take, connection included.
    ///
    /// The default is generous because a `run` over a fleet legitimately
    /// takes as long as its slowest host; a caller that only reads may want a
    /// much shorter one.
    ///
    /// # Errors
    ///
    /// When the client cannot be rebuilt, or the browser timer cannot express
    /// the requested bound.
    pub fn with_request_timeout(mut self, timeout: std::time::Duration) -> Result<Self, String> {
        #[cfg(target_arch = "wasm32")]
        if timeout.as_millis() > i32::MAX as u128 {
            return Err(format!(
                "request timeout exceeds the browser limit of {} milliseconds",
                i32::MAX
            ));
        }
        // reqwest 0.13.4 truncates sub-millisecond WASM durations to the
        // browser's zero-millisecond timer. Pass them through unchanged.
        self.client = build_client(timeout)?;
        self.request_timeout = timeout;
        Ok(self)
    }

    /// Lowers the largest response body this client reads, as
    /// [`Self::with_request_timeout`] shortens how long it waits.
    ///
    /// The default, [`RESPONSE_CEILING_BYTES`], admits every answer a route's
    /// contract allows; a lower bound refuses the larger of them.
    #[must_use]
    pub fn with_response_ceiling(mut self, bytes: usize) -> Self {
        self.response_ceiling = bytes;
        self
    }

    /// Points a cockpit at a running `spacedeck serve`.
    ///
    /// # Errors
    ///
    /// When the base URL is unusable.
    pub fn new(base: &str, token: &str) -> Result<Self, String> {
        let base = base.trim_end_matches('/').to_owned();
        if base.is_empty() {
            return Err("a base URL is required, e.g. http://localhost:7878".to_owned());
        }
        // Bounded, both ways. A client built with `Client::new()` waits
        // forever for a server that accepts the connection and never answers,
        // or for a route that swallows the SYN — which is what a laptop on the
        // wrong side of a tailnet sees. The cockpit's fleet sweep then never
        // completes, `busy` never clears, and no refresh ever runs again: a
        // cockpit that looks alive and is not. The connect bound is the tight
        // one; the per-request bound is loose because a `run` over a fleet
        // legitimately takes as long as the slowest host.
        let client = build_client(REQUEST_TIMEOUT)?;
        Ok(Self {
            base,
            token: token.to_owned(),
            client,
            request_timeout: REQUEST_TIMEOUT,
            profiles: Vec::new(),
            trends: std::sync::Mutex::new(BTreeMap::new()),
            capabilities: std::sync::Mutex::new(None),
            run_outcomes: std::sync::Mutex::new(Vec::new()),
            response_ceiling: RESPONSE_CEILING_BYTES,
        })
    }

    /// Supplies the sync profiles directly, for a caller that already has them.
    #[must_use]
    pub fn with_profiles(mut self, profiles: Vec<SyncRow>) -> Self {
        self.profiles = profiles;
        self
    }

    /// Fetches the sync profiles from the server.
    ///
    /// Separate from the [`FleetOps`] trait rather than part of it, because
    /// `sync_profiles` is synchronous — a profile list comes from configuration
    /// and does not change while a server runs, so every other implementation
    /// has it in hand and would pay an async signature for nothing.
    ///
    /// The *server's* configuration is the authoritative one: it is the machine
    /// with the SSH reach, and its profiles name host sets that only mean
    /// something against its inventory. Filling this tab from a local config
    /// showed a laptop its own profiles while it drove a different fleet.
    ///
    /// # Errors
    ///
    /// Whatever the request or the decode did.
    pub async fn fetch_sync_profiles(&self) -> Result<Vec<SyncRow>, OpsError> {
        let body = self.get("/api/v1/sync").await?;
        let results = match body {
            serde_json::Value::Object(mut fields) => {
                fields.remove("results").unwrap_or(serde_json::Value::Null)
            }
            _ => serde_json::Value::Null,
        };
        serde_json::from_value(results).map_err(|e| OpsError::transport(e.to_string(), false))
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    /// Builds a session URL from literal identity components.
    ///
    /// The configured base may carry a path prefix, so append through the URL
    /// path-segment API rather than joining strings. The URL builder encodes
    /// each component exactly once; in particular, a slash or percent sign in
    /// an identity remains data in that component.
    fn session_url(&self, host: &str, session: &str) -> Result<reqwest::Url, OpsError> {
        spacedeck::session::check_name(session).map_err(OpsError::from)?;
        let alias = matches!(host, "." | "..") || matches!(session, "." | "..");
        let mut url = reqwest::Url::parse(&self.base).map_err(|error| {
            OpsError::transport(format!("invalid HTTP base URL: {error}"), false)
        })?;
        {
            let mut segments = url.path_segments_mut().map_err(|()| {
                OpsError::transport("the HTTP base URL cannot carry path segments", false)
            })?;
            segments
                .pop_if_empty()
                .push("api")
                .push("v1")
                .push("sessions");
            if alias {
                segments.push("peek");
            } else {
                segments.push(host).push(session);
            }
        }
        if alias {
            url.query_pairs_mut()
                .append_pair("host", host)
                .append_pair("session", session);
        }
        Ok(url)
    }

    /// A JSON POST, read the same way a GET is.
    async fn post(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, OpsError> {
        let response = self
            .client
            .post(self.url(path))
            .bearer_auth(&self.token)
            .json(body)
            .timeout(self.request_timeout)
            .send()
            .await
            .map_err(|e| unanswered(&e, &self.base))?;
        let status = response.status();
        let body = read_json(response, self.response_ceiling).await?;
        // A plan is 202, which `interpret` reads as a success — which it is:
        // the answer to a mutating call that needs confirming is the plan.
        interpret(status, body)
    }

    async fn get(&self, path: &str) -> Result<serde_json::Value, OpsError> {
        self.get_url(self.url(path)).await
    }

    async fn get_url(&self, url: impl reqwest::IntoUrl) -> Result<serde_json::Value, OpsError> {
        let response = self
            .client
            .get(url)
            .bearer_auth(&self.token)
            .timeout(self.request_timeout)
            .send()
            .await
            .map_err(|e| unanswered(&e, &self.base))?;
        let status = response.status();
        let body = read_json(response, self.response_ceiling).await?;
        interpret(status, body)
    }

    /// Negotiates the versioned safety contract before a mutation.
    ///
    /// An old server may ignore an unknown `plan` or `on` field.  Posting to it
    /// anyway would turn a preview into an execution or a narrowing into a
    /// wider sync, so capability failure is terminal for this operation and the
    /// POST is never attempted.
    async fn ensure_capabilities(&self) -> Result<(), OpsError> {
        if self
            .capabilities
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().cloned())
            .is_some()
        {
            return Ok(());
        }
        let body = self.get("/api/v1/capabilities").await?;
        let capabilities: Capabilities = serde_json::from_value(body).map_err(|error| {
            OpsError::transport(format!("invalid capabilities response: {error}"), false)
        })?;
        if capabilities.schema != spacedeck::contract::SCHEMA
            || capabilities.api_version != "spacedeck/http/v1"
            || capabilities.approval_version != "spacedeck/approval/v2"
        {
            return Err(OpsError::unsupported(
                "the server does not advertise the supported mutation protocol",
            ));
        }
        let features = &capabilities.features;
        if !features.plan_only
            || !features.narrowed_sync
            || !features.safe_plan_summaries
            || !features.typed_mutations
        {
            return Err(OpsError::unsupported(
                "the server does not advertise all required mutation safety features",
            ));
        }
        if let Ok(mut slot) = self.capabilities.lock() {
            *slot = Some(capabilities);
        }
        Ok(())
    }

    /// Negotiates the additional capability required by the watch routes.
    async fn ensure_watch_capabilities(&self) -> Result<(), OpsError> {
        self.ensure_capabilities().await?;
        let supports_watches = self
            .capabilities
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().map(|caps| caps.features.interactive_watches))
            .unwrap_or(false);
        if !supports_watches {
            return Err(OpsError::unsupported(
                "the server does not advertise interactive watch operations",
            ));
        }
        Ok(())
    }

    /// Manifest placement must never be sent to a server that may ignore
    /// coordinated-run identity and fall back to legacy name-only behavior.
    async fn ensure_coordinated_run_capability(&self) -> Result<(), OpsError> {
        self.ensure_capabilities().await?;
        let supports_runs = self
            .capabilities
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().map(|caps| caps.features.coordinated_runs))
            .unwrap_or(false);
        if !supports_runs {
            return Err(OpsError::unsupported(
                "the server does not advertise coordinated manifest run support",
            ));
        }
        Ok(())
    }

    /// Parses the common plan envelope and retains the canonical request.
    fn plan<R>(body: serde_json::Value, request: R) -> Result<Option<Plan<R>>, OpsError> {
        if !body
            .get("confirmation_required")
            .is_some_and(serde_json::Value::is_boolean)
        {
            return Ok(None);
        }
        let envelope: PlanEnvelope = serde_json::from_value(body).map_err(|error| {
            OpsError::transport(format!("invalid mutation plan response: {error}"), false)
        })?;
        if !envelope.confirmation_required
            || envelope.plan_token.is_empty()
            || envelope.expires_at == 0
            || envelope.action.is_empty()
            || envelope.summary.is_empty()
            || envelope.hosts.is_empty()
            || envelope.next_step.is_empty()
        {
            return Err(OpsError::transport(
                "invalid mutation plan response: required fields are missing",
                false,
            ));
        }
        Ok(Some(Plan {
            token: envelope.plan_token,
            expires_at: envelope.expires_at,
            action: envelope.action,
            summary: envelope.summary,
            hosts: envelope.hosts,
            next_step: envelope.next_step,
            jobs: envelope.jobs,
            run_id: envelope.run_id,
            request,
        }))
    }

    /// Parses a required typed success object.
    fn decode<T: serde::de::DeserializeOwned>(
        body: serde_json::Value,
        operation: &str,
    ) -> Result<T, OpsError> {
        serde_json::from_value(body).map_err(|error| {
            OpsError::transport(format!("invalid {operation} response: {error}"), false)
        })
    }

    /// Decodes a submit response after capability negotiation.
    fn submit_answer(
        body: serde_json::Value,
        request: &SubmitRequest,
    ) -> Result<Gated<SubmitAnswer, SubmitRequest>, OpsError> {
        if body
            .get("confirmation_required")
            .is_some_and(serde_json::Value::is_boolean)
        {
            let mut canonical = request.clone();
            if body
                .get("confirmation_required")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                let run_id = required_coordinated_run_id(
                    body.get("run_id").and_then(serde_json::Value::as_str),
                    request.run_id.as_deref(),
                    "submit plan",
                )?;
                canonical.run_id = Some(run_id);
            }
            let plan = Self::plan(body, canonical)?.ok_or_else(|| {
                OpsError::transport(
                    "invalid mutation plan response: required fields are missing",
                    false,
                )
            })?;
            if plan.action != "submit" {
                return Err(OpsError::transport(
                    format!("invalid submit plan response: action {:?}", plan.action),
                    false,
                ));
            }
            require_coordinated_run_id(
                plan.run_id.as_deref(),
                plan.request.run_id.as_deref(),
                "submit plan",
            )?;
            return Ok(Gated::Plan(plan));
        }
        let answer = if body.get("idempotent") == Some(&serde_json::Value::Bool(true)) {
            SubmitAnswer::Already(Self::decode(body, "submit")?)
        } else {
            SubmitAnswer::Placed(Self::decode(body, "submit")?)
        };
        let run_id = match &answer {
            SubmitAnswer::Already(answer) => answer.run_id.as_deref(),
            SubmitAnswer::Placed(answer) => answer.run_id.as_deref(),
        };
        require_coordinated_run_id(run_id, request.run_id.as_deref(), "submit response")?;
        Ok(Gated::Completed(answer))
    }

    /// Decodes a resume response after capability negotiation.
    fn resume_answer(
        body: serde_json::Value,
        request: &ResumeRequest,
    ) -> Result<Gated<ResumeAnswer, ResumeRequest>, OpsError> {
        if body
            .get("confirmation_required")
            .is_some_and(serde_json::Value::is_boolean)
        {
            let mut canonical = request.clone();
            if body
                .get("confirmation_required")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                let run_id = required_coordinated_run_id(
                    body.get("run_id").and_then(serde_json::Value::as_str),
                    request.run_id.as_deref(),
                    "resume plan",
                )?;
                canonical.run_id = Some(run_id);
            }
            let plan = Self::plan(body, canonical)?.ok_or_else(|| {
                OpsError::transport(
                    "invalid mutation plan response: required fields are missing",
                    false,
                )
            })?;
            if plan.action != "resume" {
                return Err(OpsError::transport(
                    format!("invalid resume plan response: action {:?}", plan.action),
                    false,
                ));
            }
            require_coordinated_run_id(
                plan.run_id.as_deref(),
                plan.request.run_id.as_deref(),
                "resume plan",
            )?;
            return Ok(Gated::Plan(plan));
        }
        let answer = if body.get("placed_now").is_some() {
            ResumeAnswer::Preview(Self::decode(body, "resume")?)
        } else {
            ResumeAnswer::Placed(Self::decode(body, "resume")?)
        };
        let run_id = match &answer {
            ResumeAnswer::Preview(answer) => answer.run_id.as_deref(),
            ResumeAnswer::Placed(answer) => answer.run_id.as_deref(),
        };
        require_coordinated_run_id(run_id, request.run_id.as_deref(), "resume response")?;
        Ok(Gated::Completed(answer))
    }

    /// Decodes a sync response after capability negotiation.
    fn sync_answer(
        body: serde_json::Value,
        request: &SyncRequest,
    ) -> Result<Gated<SyncAnswer, SyncRequest>, OpsError> {
        if body
            .get("confirmation_required")
            .is_some_and(serde_json::Value::is_boolean)
        {
            let plan = Self::plan(body, request.clone())?.ok_or_else(|| {
                OpsError::transport(
                    "invalid mutation plan response: required fields are missing",
                    false,
                )
            })?;
            if plan.action != "sync" {
                return Err(OpsError::transport(
                    format!("invalid sync plan response: action {:?}", plan.action),
                    false,
                ));
            }
            return Ok(Gated::Plan(plan));
        }
        Ok(Gated::Completed(Self::decode(body, "sync")?))
    }

    fn canonical_watch_plan_request(
        snapshot: Option<serde_json::Value>,
        request: &WatchStartRequest,
        plan: &Plan<()>,
    ) -> Result<WatchStartRequest, OpsError> {
        let mut planned = request.clone();
        planned.plan_only = false;
        planned.plan_token = Some(plan.token.clone());
        let crate::ops::WatchSpec::Gang(spec) = &mut planned.spec else {
            return Ok(planned);
        };
        let snapshot = snapshot
            .map(serde_json::from_value::<WatchSnapshotEnvelope>)
            .transpose()
            .map_err(|error| {
                OpsError::transport(format!("invalid gang watch plan snapshot: {error}"), false)
            })?
            .and_then(|snapshot| snapshot_from_wire(Some(snapshot)))
            .ok_or_else(|| {
                OpsError::transport(
                    "invalid gang watch plan: membership snapshot is missing",
                    false,
                )
            })?;
        if snapshot.manifest_id != spec.gang_id || snapshot.members.is_empty() {
            return Err(OpsError::transport(
                "invalid gang watch plan: membership snapshot does not match request",
                false,
            ));
        }
        match (plan.run_id.as_deref(), snapshot.run_id.as_ref()) {
            (Some(plan_run_id), Some(snapshot_run_id)) => {
                let run_id = required_coordinated_run_id(
                    Some(plan_run_id),
                    spec.run_id.as_ref().map(spacedeck::run::RunId::as_str),
                    "gang watch plan",
                )?;
                if snapshot_run_id.as_str() != run_id.as_str() {
                    return Err(OpsError::transport(
                        "invalid gang watch plan: snapshot run ID does not match selector",
                        false,
                    ));
                }
                spec.run_id = Some(snapshot_run_id.clone());
            }
            (None, None) if spec.run_id.is_none() => {}
            _ => {
                return Err(OpsError::transport(
                    "invalid gang watch plan: coordinated run selector and snapshot do not match",
                    false,
                ));
            }
        }
        planned.snapshot = Some(snapshot);
        Ok(planned)
    }

    fn validate_started_gang_snapshot(
        request: &WatchStartRequest,
        snapshot: Option<&GangWatchSnapshot>,
    ) -> Result<(), OpsError> {
        let crate::ops::WatchSpec::Gang(spec) = &request.spec else {
            return Ok(());
        };
        let Some(snapshot) = snapshot else {
            return Err(OpsError::transport(
                "invalid gang watch start response: membership snapshot is missing",
                false,
            ));
        };
        if snapshot.manifest_id != spec.gang_id || snapshot.members.is_empty() {
            return Err(OpsError::transport(
                "invalid gang watch start response: membership snapshot does not match request",
                false,
            ));
        }
        if spec
            .run_id
            .as_ref()
            .is_some_and(|requested| Some(requested) != snapshot.run_id.as_ref())
        {
            return Err(OpsError::transport(
                "invalid gang watch start response: selected run ID changed",
                false,
            ));
        }
        Ok(())
    }

    fn watch_start_answer(
        body: serde_json::Value,
        request: &WatchStartRequest,
    ) -> Result<WatchStartAnswer, OpsError> {
        if body
            .get("confirmation_required")
            .is_some_and(serde_json::Value::is_boolean)
        {
            let serde_json::Value::Object(mut fields) = body else {
                return Err(OpsError::transport(
                    "invalid mutation plan response: required fields are missing",
                    false,
                ));
            };
            let snapshot = fields.remove("snapshot");
            let plan = Self::plan(serde_json::Value::Object(fields), ())?.ok_or_else(|| {
                OpsError::transport(
                    "invalid mutation plan response: required fields are missing",
                    false,
                )
            })?;
            if plan.action != "watch" {
                return Err(OpsError::transport(
                    format!("invalid watch plan response: action {:?}", plan.action),
                    false,
                ));
            }
            let planned = Self::canonical_watch_plan_request(snapshot, request, &plan)?;
            return Ok(WatchStartAnswer::Planned {
                plan_token: plan.token,
                expires_at: plan.expires_at,
                summary: plan.summary,
                request: planned,
            });
        }
        let envelope: WatchStartedEnvelope = Self::decode(body, "watch start")?;
        validate_watch_schema(&envelope.schema, "watch start")?;
        let _ = envelope.idempotent;
        if !envelope.ok || envelope.operation_id.is_empty() || envelope.control_id.is_empty() {
            return Err(OpsError::transport(
                "invalid watch start response: required fields are missing",
                false,
            ));
        }
        let snapshot = snapshot_from_wire(envelope.snapshot);
        Self::validate_started_gang_snapshot(request, snapshot.as_ref())?;
        Ok(WatchStartAnswer::Started(WatchStarted {
            operation_id: envelope.operation_id,
            kind: envelope.kind,
            lifecycle: envelope.state,
            summary: envelope.summary,
            snapshot,
            lease_secs: envelope.lease_secs,
        }))
    }

    fn watch_status_answer(body: serde_json::Value) -> Result<WatchStatus, OpsError> {
        let envelope: WatchStatusEnvelope = Self::decode(body, "watch status")?;
        validate_watch_schema(&envelope.schema, "watch status")?;
        if !envelope.ok || envelope.operation_id.is_empty() {
            return Err(OpsError::transport(
                "invalid watch status response: required fields are missing",
                false,
            ));
        }
        // These fields are useful to a richer remote UI. The shared native
        // model carries only the lease remainder, so decode them to enforce
        // their wire presence while intentionally leaving presentation to the
        // view layer.
        let _ = (
            envelope.attached,
            envelope.heartbeat_after_secs,
            envelope.summary,
        );
        Ok(WatchStatus {
            operation_id: envelope.operation_id,
            kind: envelope.kind,
            lifecycle: envelope.state,
            lease_secs: envelope.lease_remaining_secs,
            error: envelope.error,
            snapshot: snapshot_from_wire(envelope.snapshot),
            events: envelope.events,
            // The server deliberately exposes only whether its bounded ring
            // evicted history. Core's count field has no wire equivalent, so
            // retain an explicit marker instead of pretending that no events
            // were lost.
            dropped_events: u64::from(envelope.events_truncated),
        })
    }

    async fn watch_status_body(
        &self,
        request: &WatchControlRequest,
    ) -> Result<serde_json::Value, OpsError> {
        let path = format!(
            "/api/v1/watch/{}?control_id={}&after=0",
            request.operation_id,
            request.control_id.as_str()
        );
        let response = self
            .client
            .get(self.url(&path))
            .bearer_auth(&self.token)
            .timeout(self.request_timeout)
            .send()
            .await
            .map_err(|error| {
                let mut failure = unanswered(&error, &self.base);
                // The control id is a credential, and reqwest may include the
                // full URL in a connection error. Do not echo it in the
                // cockpit's status line.
                failure.message = failure
                    .message
                    .replace(request.control_id.as_str(), "[redacted]");
                failure
            })?;
        let status = response.status();
        let body = read_json(response, self.response_ceiling).await?;
        interpret(status, body)
    }

    fn watch_heartbeat_answer(body: serde_json::Value) -> Result<WatchHeartbeat, OpsError> {
        let status = Self::watch_status_answer(body)?;
        Ok(WatchHeartbeat {
            operation_id: status.operation_id,
            lifecycle: status.lifecycle,
            lease_secs: status.lease_secs.unwrap_or(0),
        })
    }

    fn watch_stop_answer(body: serde_json::Value) -> Result<WatchStopped, OpsError> {
        let status = Self::watch_status_answer(body)?;
        let lifecycle = status.lifecycle;
        let summary = status
            .events
            .last()
            .map(|event| event.text.clone())
            .filter(|text| !text.is_empty())
            .unwrap_or_else(|| "watch stop requested".to_owned());
        let detached = matches!(
            lifecycle,
            WatchLifecycle::Detached | WatchLifecycle::Unsupervised
        );
        Ok(WatchStopped {
            operation_id: status.operation_id,
            lifecycle,
            detached,
            summary,
        })
    }
}

/// Required fields of a server plan envelope.
#[derive(Debug, serde::Deserialize)]
struct PlanEnvelope {
    confirmation_required: bool,
    plan_token: String,
    expires_at: u64,
    action: String,
    summary: String,
    hosts: Vec<String>,
    next_step: String,
    #[serde(default)]
    jobs: Option<Vec<spacedeck::manifest::JobPreview>>,
    #[serde(default)]
    run_id: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
struct RevokeEnvelope {
    note: String,
}

/// The server's watch snapshot is the core operation snapshot on the wire.
/// Keeping the fields typed here makes a renamed field or unknown policy a
/// protocol error at the HTTP boundary instead of silently losing state.
#[derive(Debug, serde::Deserialize)]
struct WatchSnapshotEnvelope {
    manifest_id: String,
    #[serde(default)]
    run_id: Option<spacedeck::run::RunId>,
    found_on: String,
    members: Vec<crate::ops::GangWatchMember>,
    policy: WatchPolicy,
    grace_secs: u32,
}

#[derive(Debug, serde::Deserialize)]
struct WatchStartedEnvelope {
    schema: String,
    ok: bool,
    operation_id: String,
    kind: WatchKind,
    state: WatchLifecycle,
    // Private and intentionally discarded after decoding. It is retained only
    // by the caller's original request for subsequent control calls.
    control_id: String,
    lease_secs: u64,
    summary: String,
    idempotent: bool,
    snapshot: Option<WatchSnapshotEnvelope>,
}

#[derive(Debug, serde::Deserialize)]
struct WatchStatusEnvelope {
    schema: String,
    ok: bool,
    operation_id: String,
    kind: WatchKind,
    state: WatchLifecycle,
    attached: bool,
    lease_remaining_secs: Option<u64>,
    heartbeat_after_secs: Option<u64>,
    events: Vec<WatchEvent>,
    events_truncated: bool,
    summary: String,
    error: Option<String>,
    snapshot: Option<WatchSnapshotEnvelope>,
}

fn watch_snapshot(snapshot: &GangWatchSnapshot) -> serde_json::Value {
    let mut body = serde_json::json!({
        "manifest_id": snapshot.manifest_id,
        "found_on": snapshot.found_on,
        "members": snapshot.members,
        "policy": snapshot.policy,
        "grace_secs": snapshot.grace_secs,
    });
    if let Some(run_id) = &snapshot.run_id {
        body["run_id"] = serde_json::Value::String(run_id.as_str().to_owned());
    }
    body
}

fn watch_request(request: &WatchStartRequest) -> serde_json::Value {
    let (kind, profile, gang_id, hosts, grace_secs, interval_secs, snapshot) = match &request.spec {
        crate::ops::WatchSpec::Sync(spec) => (
            WatchKind::Sync,
            Some(&spec.profile),
            None,
            spec.on.as_deref(),
            None,
            None,
            None,
        ),
        crate::ops::WatchSpec::Gang(spec) => (
            WatchKind::Gang,
            None,
            Some(&spec.gang_id),
            Some(spec.on.as_str()),
            Some(spec.grace_secs),
            Some(spec.interval_secs),
            request.snapshot.as_ref(),
        ),
    };
    let on_worker_exit = snapshot.map(|snapshot| snapshot.policy);
    let mut body = serde_json::json!({
        "control_id": request.control_id.as_str(),
        "kind": kind,
        "profile": profile,
        "gang_id": gang_id,
        "hosts": hosts,
        "grace_secs": grace_secs,
        "interval_secs": interval_secs,
        "on_worker_exit": on_worker_exit,
        "plan": request.plan_only,
        "plan_token": request.plan_token,
        "snapshot": snapshot.map(watch_snapshot),
    });
    if let crate::ops::WatchSpec::Gang(spec) = &request.spec
        && let Some(run_id) = &spec.run_id
    {
        body["run_id"] = serde_json::Value::String(run_id.as_str().to_owned());
    }
    body
}

fn snapshot_from_wire(snapshot: Option<WatchSnapshotEnvelope>) -> Option<GangWatchSnapshot> {
    let snapshot = snapshot?;
    Some(GangWatchSnapshot {
        manifest_id: snapshot.manifest_id,
        run_id: snapshot.run_id,
        found_on: snapshot.found_on,
        members: snapshot.members,
        policy: snapshot.policy,
        grace_secs: snapshot.grace_secs,
    })
}

fn validate_watch_schema(schema: &str, operation: &str) -> Result<(), OpsError> {
    if schema == spacedeck::contract::SCHEMA {
        Ok(())
    } else {
        Err(OpsError::transport(
            format!("invalid {operation} response: unsupported schema {schema:?}"),
            false,
        ))
    }
}

/// Required shape of the jobs route.  A missing list is a protocol failure,
/// never an empty fleet.
#[derive(Debug, serde::Deserialize)]
struct JobsEnvelope {
    results: Vec<JobEnvelopeRow>,
    /// Which hosts `summary.unreachable` counts, each with why.
    /// Additive: a server that predates the array sends only the count.
    #[serde(default)]
    unreachable: Vec<crate::ops::CancelUnreachable>,
    summary: JobsSummary,
}

#[derive(Debug, serde::Deserialize)]
struct JobsSummary {
    unreachable: usize,
    #[serde(default)]
    prune_failed: Vec<String>,
}

#[derive(Debug, serde::Deserialize)]
struct JobEnvelopeRow {
    job_id: String,
    #[serde(default)]
    run_id: Option<String>,
    host: String,
    status: String,
    tag: Option<String>,
    manifest_id: Option<String>,
    #[serde(default)]
    gang_id: Option<String>,
    /// Additive diagnostic; absent on older servers.
    #[serde(default)]
    liveness_error: Option<String>,
}

/// Required shape of one log response.  Unknown additive fields remain
/// tolerated by serde.
#[derive(Debug, serde::Deserialize)]
struct LogEnvelope {
    text: String,
    next_offset: u64,
    generation: u64,
}

#[derive(Debug, serde::Deserialize)]
struct FleetEnvelope {
    results: Vec<HostSample>,
    trends: Trends,
}

#[derive(Debug, serde::Deserialize)]
struct FreeEnvelope {
    candidates: Vec<FreeCandidateEnvelope>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(untagged)]
enum FreeCandidateEnvelope {
    Free(FreeHostEnvelope),
    Unreachable(UnreachableHostEnvelope),
}

#[derive(Debug, serde::Deserialize)]
struct FreeHostEnvelope {
    host: String,
    free: u32,
    #[serde(default)]
    capacity_policy: Option<CapacityPolicy>,
}

#[derive(Debug, serde::Deserialize)]
struct UnreachableHostEnvelope {
    host: String,
    unreachable: String,
}

#[derive(Debug, serde::Deserialize)]
struct PingEnvelope {
    host: String,
    ok: bool,
    elapsed_ms: u128,
}

#[derive(Debug, serde::Deserialize)]
struct HostsEnvelope {
    hosts: Vec<serde_json::Value>,
}

#[derive(Debug, serde::Deserialize)]
struct JobDetailEnvelope {
    job_id: String,
    host: String,
    status: String,
    /// Additive diagnostic; absent on older servers.
    #[serde(default)]
    liveness_error: Option<String>,
    /// Additive historical observations; old servers omit the field.
    #[serde(default)]
    telemetry_context: Option<spacedeck::job_diagnostics::TelemetryContext>,
    /// Additive bounded stderr tail; old servers omit both fields.
    #[serde(default)]
    stderr_tail: Option<String>,
    #[serde(default)]
    stderr_tail_truncated: bool,
    result_line: Option<String>,
    started_at: Option<String>,
    ended_at: Option<String>,
    meta: serde_json::Value,
    // Additive on the wire: an older server answers without them.
    #[serde(default)]
    events: Vec<spacedeck::job::LifecycleEvent>,
    #[serde(default)]
    events_skipped: usize,
}

#[derive(Debug, serde::Deserialize)]
struct SessionsEnvelope {
    sessions: Vec<SessionEnvelopeRow>,
    summary: SessionsSummaryEnvelope,
}

#[derive(Debug, serde::Deserialize)]
struct SessionsSummaryEnvelope {
    unreachable: usize,
}

#[derive(Debug, serde::Deserialize)]
struct SessionEnvelopeRow {
    host: String,
    name: String,
    backend: String,
    exited: bool,
}

/// Names the requested host on a session peek failure that does not name one:
/// the status line says whose pane could not be read, whether the
/// response failed to arrive, to parse, or named another session.
fn peek_failure(error: OpsError, host: &str) -> OpsError {
    if error.host.is_some() {
        error
    } else {
        error.on_host(host)
    }
}

#[derive(Debug, serde::Deserialize)]
struct PeekEnvelope {
    host: String,
    session: String,
    backend: String,
    text: String,
}

#[derive(Debug, serde::Deserialize)]
struct HistoryEnvelope {
    records: Vec<spacedeck::audit::AuditEntry>,
    /// Additive: an older server sends none, which reads as none skipped.
    #[serde(default)]
    skipped_lines: usize,
}

#[derive(Debug, serde::Deserialize)]
struct PlansEnvelope {
    plans: Vec<PlanSummaryEnvelope>,
}

#[derive(Debug, serde::Deserialize)]
struct PlanSummaryEnvelope {
    token: String,
    action: String,
    summary: String,
    expires_at: u64,
}

#[derive(Debug, serde::Deserialize)]
struct IdleEnvelope {
    results: Vec<IdleHostEnvelope>,
}

#[derive(Debug, serde::Deserialize)]
struct IdleHostEnvelope {
    host: String,
    idle: Vec<serde_json::Value>,
}

#[derive(Debug, serde::Deserialize)]
struct LedgerEnvelope {
    totals: Vec<LedgerRowEnvelope>,
    #[serde(default)]
    skipped_lines: usize,
}

#[derive(Debug, serde::Deserialize)]
struct LedgerRowEnvelope {
    key: String,
    jobs: u64,
    slot_hours: f64,
}

#[derive(Debug, serde::Deserialize)]
struct DoctorEnvelope {
    checks: Vec<CheckEnvelope>,
}

#[derive(Debug, serde::Deserialize)]
struct CheckEnvelope {
    name: String,
    verdict: String,
    detail: String,
}

/// Turns one response into a value or a message.
///
/// Only a 401 used to be looked at, so every other failure was handed on as a
/// body and read for fields it does not have. The server answers a refusal with
/// `{"ok": false, "error": …}` and no `results`, and the cockpit then rendered
/// an *empty* jobs table for a 500 and a *blank* log pane for "no job … on any
/// host in that set" — the server's own sentence, thrown away, replaced by the
/// look of a fleet with nothing on it.
fn interpret(
    status: reqwest::StatusCode,
    body: serde_json::Value,
) -> Result<serde_json::Value, OpsError> {
    // A 401 deserves its own message: "expected value at line 1" tells a user
    // nothing about the token they got wrong.
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Err(OpsError::refused(TOKEN_REFUSED));
    }
    if status.is_success() {
        if body.is_null() {
            return Err(OpsError::transport(
                format!("{status}: the server sent no JSON body"),
                false,
            ));
        }
        return Ok(body);
    }
    // The server's own sentence when it sent one — it names the fix, which is
    // the whole reason the error catalogue exists. Newer responses carry the
    // typed cause beside it; older responses fall back to the status rules
    // below so a cockpit can still talk to an older server.
    let code = body
        .get("code")
        .and_then(serde_json::Value::as_str)
        .and_then(|code| code.parse::<spacedeck::contract::ErrorCode>().ok());
    let host = body
        .get("host")
        .and_then(serde_json::Value::as_str)
        .map(ToOwned::to_owned);
    // A 5xx is the server having failed rather than having refused, and a
    // gateway status is one where the fleet was never asked at all — the same
    // distinction the SSH side draws between unreachable and refused.
    let status_retryable = matches!(
        status,
        reqwest::StatusCode::BAD_GATEWAY
            | reqwest::StatusCode::SERVICE_UNAVAILABLE
            | reqwest::StatusCode::GATEWAY_TIMEOUT
    );
    let (kind, retryable) = match code {
        Some(spacedeck::contract::ErrorCode::Internal) => (crate::ops::OpsErrorKind::Other, false),
        Some(spacedeck::contract::ErrorCode::Unreachable) => (
            crate::ops::OpsErrorKind::Transport,
            body.get("retryable")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(status_retryable),
        ),
        Some(spacedeck::contract::ErrorCode::NotFound) => {
            (crate::ops::OpsErrorKind::NotFound, false)
        }
        Some(_) => (crate::ops::OpsErrorKind::Refused, false),
        None => (
            if status.is_server_error() {
                crate::ops::OpsErrorKind::Transport
            } else {
                crate::ops::OpsErrorKind::Refused
            },
            status_retryable,
        ),
    };
    let message = match body.get("error").and_then(serde_json::Value::as_str) {
        Some(message) => message.to_owned(),
        None => format!("the server answered {status}"),
    };
    Err(OpsError {
        host,
        kind,
        retryable,
        message,
    })
}

impl FleetOps for HttpOps {
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
        Box::pin(async move {
            let envelope: FleetEnvelope = Self::decode(self.get("/api/v1/fleet").await?, "fleet")?;
            if let Ok(mut slot) = self.trends.lock() {
                *slot = envelope.trends;
            }
            Ok(envelope.results)
        })
    }

    fn trends(&self) -> OpsFuture<'_, Result<Trends, OpsError>> {
        Box::pin(async move {
            Ok(self
                .trends
                .lock()
                .map(|slot| slot.clone())
                .unwrap_or_default())
        })
    }

    fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
        crate::ops::jobs_without_diagnostics(self, all)
    }

    fn jobs_with_diagnostics(&self, all: bool) -> OpsFuture<'_, Result<JobListing, OpsError>> {
        Box::pin(async move {
            let body = self.get(&format!("/api/v1/jobs?all={all}")).await?;
            let envelope: JobsEnvelope = Self::decode(body, "jobs")?;
            let rows = envelope
                .results
                .into_iter()
                .map(|row| {
                    let status = JobStatus::parse(&row.status).map_err(|error| {
                        OpsError::transport(
                            format!("invalid jobs response: unknown status: {error}"),
                            false,
                        )
                    })?;
                    Ok(JobRow {
                        id: row.job_id,
                        run_id: row.run_id,
                        host: row.host,
                        tag: row.tag,
                        manifest: row.manifest_id,
                        gang: row.gang_id,
                        status,
                        liveness_error: row.liveness_error,
                    })
                })
                .collect::<Result<Vec<_>, OpsError>>()?;
            Ok(JobListing {
                listing: Listing {
                    rows,
                    unreachable: envelope.summary.unreachable,
                },
                unreachable_hosts: envelope.unreachable,
                retention_warnings: envelope.summary.prune_failed,
            })
        })
    }

    fn logs<'a>(
        &'a self,
        job: &'a str,
        offset: u64,
        stderr: bool,
    ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
        Box::pin(async move {
            let body = self
                .get(&format!(
                    "/api/v1/jobs/{job}/logs?offset={offset}&stderr={stderr}"
                ))
                .await?;
            let envelope: LogEnvelope = Self::decode(body, "job logs")?;
            Ok(LogChunk {
                text: envelope.text,
                next_offset: envelope.next_offset,
                generation: envelope.generation,
            })
        })
    }

    // The HTTP backend serves both the browser cockpit and `tui --remote`. A
    // browser cannot open an ssh session at all, and a `--remote` operator is
    // by definition on a machine that reaches the *server* rather than the
    // fleet — it may hold neither the keys nor the ssh_config. Answering
    // `None` makes the cockpit say so rather than launch something that fails.
    fn ssh_target(&self, _host: &str) -> Option<String> {
        None
    }

    fn sync_profiles(&self) -> Vec<SyncRow> {
        self.profiles.clone()
    }

    fn run<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a [String],
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        Box::pin(self.request_run(host_set, command, cwd, env, None))
    }

    fn run_with_explicit_environment<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a spacedeck::env::SecretEnvironment,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        Box::pin(self.request_run_with_explicit_environment(host_set, command, cwd, env, None))
    }

    fn confirm_run<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        plan_token: &'a str,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        Box::pin(self.request_run(host_set, command, None, &[], Some(plan_token)))
    }

    fn take_run_outcomes(&self) -> Vec<spacedeck::contract::HostResult> {
        self.run_outcomes
            .lock()
            .map(|mut kept| std::mem::take(&mut *kept))
            .unwrap_or_default()
    }

    fn confirm_run_with_context<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a [String],
        plan_token: &'a str,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        Box::pin(self.request_run(host_set, command, cwd, env, Some(plan_token)))
    }

    fn confirm_run_with_explicit_environment<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a spacedeck::env::SecretEnvironment,
        plan_token: &'a str,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        Box::pin(self.request_run_with_explicit_environment(
            host_set,
            command,
            cwd,
            env,
            Some(plan_token),
        ))
    }

    fn cancel<'a>(
        &'a self,
        request: &'a CancelRequest,
    ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
        Box::pin(async move {
            self.ensure_capabilities().await?;
            let body = self
                .post(
                    &format!("/api/v1/jobs/{}/cancel", request.job),
                    &serde_json::json!({
                        "plan": request.plan_only,
                        "plan_token": request.plan_token,
                    }),
                )
                .await?;
            if body
                .get("confirmation_required")
                .is_some_and(serde_json::Value::is_boolean)
            {
                let plan = Self::plan(body, request.clone())?.ok_or_else(|| {
                    OpsError::transport(
                        "invalid mutation plan response: required fields are missing",
                        false,
                    )
                })?;
                if plan.action != "job_cancel" {
                    return Err(OpsError::transport(
                        format!("invalid cancel plan response: action {:?}", plan.action),
                        false,
                    ));
                }
                return Ok(Gated::Plan(plan));
            }
            Ok(Gated::Completed(Self::decode::<Cancelled>(body, "cancel")?))
        })
    }

    fn free_slots(&self) -> OpsFuture<'_, Result<BTreeMap<String, CapacityRow>, OpsError>> {
        Box::pin(async move {
            let envelope: FreeEnvelope = Self::decode(self.get("/api/v1/free").await?, "free")?;
            let mut out = BTreeMap::new();
            for candidate in envelope.candidates {
                match candidate {
                    // A host that could not be asked has no free count:
                    // reporting one as free on the strength of not knowing is
                    // how a job gets placed onto a busy card.
                    FreeCandidateEnvelope::Free(candidate) => {
                        out.insert(
                            candidate.host,
                            CapacityRow {
                                free: candidate.free,
                                capacity_policy: candidate.capacity_policy,
                            },
                        );
                    }
                    FreeCandidateEnvelope::Unreachable(candidate) => {
                        let _ = (candidate.host, candidate.unreachable);
                    }
                }
            }
            Ok(out)
        })
    }

    fn ping<'a>(&'a self, host: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        Box::pin(async move {
            let report: PingEnvelope =
                Self::decode(self.get(&format!("/api/v1/ping/{host}")).await?, "ping")?;
            if !report.ok {
                return Err(OpsError::transport(
                    format!("{host}: the server reported an unsuccessful ping"),
                    false,
                ));
            }
            if report.host != host {
                return Err(OpsError::transport(
                    format!("ping response named {:?}, expected {host:?}", report.host),
                    false,
                ));
            }
            Ok(format!(
                "{host}: answered the server in {} ms",
                report.elapsed_ms
            ))
        })
    }

    fn host_detail<'a>(
        &'a self,
        host: &'a str,
    ) -> OpsFuture<'a, Result<Vec<(String, String)>, OpsError>> {
        Box::pin(async move {
            let envelope: HostsEnvelope = Self::decode(
                self.get(&format!("/api/v1/hosts/{host}")).await?,
                "host detail",
            )?;
            let report = envelope.hosts.into_iter().next().ok_or_else(|| {
                OpsError::transport(format!("{host}: the server probed nothing"), false)
            })?;
            let mut facts = Vec::new();
            if let Some(object) = report.as_object() {
                for (key, value) in object {
                    facts.push((
                        key.clone(),
                        value
                            .as_str()
                            .map_or_else(|| value.to_string(), ToOwned::to_owned),
                    ));
                }
            }
            // The capability probe says what the host *can* do; who is on its
            // cards is a telemetry fact, and it comes from the sweep the
            // server is already running. A server too old to send it, or
            // a host with no GPU, simply adds no rows.
            let telemetry: FleetEnvelope = Self::decode(
                self.get(&format!("/api/v1/fleet?hosts={host}")).await?,
                "fleet",
            )?;
            if let Some(sample) = telemetry.results.into_iter().next() {
                facts.extend(crate::ops::gpu_process_rows(&sample));
            }
            Ok(facts)
        })
    }

    fn job_detail<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<JobDetail, OpsError>> {
        Box::pin(async move {
            let report: JobDetailEnvelope = Self::decode(
                self.get(&format!("/api/v1/jobs/{job}")).await?,
                "job detail",
            )?;
            if report.job_id != job {
                return Err(OpsError::transport(
                    format!("job response named {:?}, expected {job:?}", report.job_id),
                    false,
                ));
            }
            let status = JobStatus::parse(&report.status).map_err(|error| {
                OpsError::transport(
                    format!("invalid job detail response: unknown status: {error}"),
                    false,
                )
            })?;
            let mut extra = Vec::new();
            if let Some(meta) = report.meta.as_object() {
                for (key, value) in [
                    ("owner", meta.get("owner")),
                    ("submitted", meta.get("submitted_at")),
                ] {
                    if let Some(text) = value.and_then(serde_json::Value::as_str) {
                        extra.push((key.to_owned(), text.to_owned()));
                    }
                }
            }
            for (key, value) in [
                ("started", report.started_at.as_deref()),
                ("ended", report.ended_at.as_deref()),
            ] {
                if let Some(text) = value {
                    extra.push((key.to_owned(), text.to_owned()));
                }
            }
            Ok(JobDetail {
                id: job.to_owned(),
                run_id: report
                    .meta
                    .get("run_id")
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned),
                host: report.host,
                // `exited(3)` is how a status carrying a code reads, and the
                // number in it is the only place this face can learn one: the
                // route answers the status as text.
                exit: match status {
                    JobStatus::Exited(code) => Some(code),
                    _ => None,
                },
                status: status.to_string(),
                liveness_error: report.liveness_error,
                tag: report
                    .meta
                    .get("tag")
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned),
                manifest: report
                    .meta
                    .get("manifest_id")
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned),
                gang: report
                    .meta
                    .get("gang_id")
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned),
                result_line: report.result_line,
                // Not on the wire and not reconstructable: the payload is
                // delivered base64-encoded and the record keeps identity
                // rather than the script.
                argv: Vec::new(),
                extra,
                events: report.events,
                events_skipped: report.events_skipped,
                telemetry_context: report.telemetry_context,
                stderr_tail: report.stderr_tail,
                stderr_tail_truncated: report.stderr_tail_truncated,
            })
        })
    }

    fn sessions(&self) -> OpsFuture<'_, Result<Listing<SessionRow>, OpsError>> {
        Box::pin(async move {
            let envelope: SessionsEnvelope =
                Self::decode(self.get("/api/v1/sessions").await?, "sessions")?;
            Ok(Listing {
                rows: envelope
                    .sessions
                    .into_iter()
                    .map(|session| SessionRow {
                        host: session.host,
                        name: session.name,
                        backend: session.backend,
                        exited: session.exited,
                    })
                    .collect(),
                unreachable: envelope.summary.unreachable,
            })
        })
    }

    fn peek<'a>(
        &'a self,
        host: &'a str,
        session: &'a str,
    ) -> OpsFuture<'a, Result<String, OpsError>> {
        Box::pin(async move {
            let url = self.session_url(host, session)?;
            let envelope: PeekEnvelope = self
                .get_url(url)
                .await
                .and_then(|value| Self::decode(value, "session peek"))
                .map_err(|error| peek_failure(error, host))?;
            if envelope.host != host || envelope.session != session || envelope.backend.is_empty() {
                return Err(OpsError::transport(
                    format!(
                        "session peek response named {}/{} ({:?}); expected {host}/{session}",
                        envelope.host, envelope.session, envelope.backend
                    ),
                    false,
                )
                .on_host(host));
            }
            Ok(envelope.text)
        })
    }

    fn peek_for_backend<'a>(
        &'a self,
        host: &'a str,
        session: &'a str,
        backend: spacedeck::session::Backend,
    ) -> OpsFuture<'a, Result<String, OpsError>> {
        Box::pin(async move {
            let mut url = self.session_url(host, session)?;
            url.query_pairs_mut()
                .append_pair("backend", backend.as_str());
            let envelope: PeekEnvelope = self
                .get_url(url)
                .await
                .and_then(|value| Self::decode(value, "session peek"))
                .map_err(|error| peek_failure(error, host))?;
            if envelope.host != host
                || envelope.session != session
                || envelope.backend != backend.as_str()
            {
                return Err(OpsError::transport(
                    format!(
                        "session peek response named {}/{} ({:?}); expected {host}/{session} ({})",
                        envelope.host,
                        envelope.session,
                        envelope.backend,
                        backend.as_str()
                    ),
                    false,
                )
                .on_host(host));
            }
            Ok(envelope.text)
        })
    }

    fn history(&self) -> OpsFuture<'_, Result<Counted<HistoryRow>, OpsError>> {
        Box::pin(async move {
            let envelope: HistoryEnvelope =
                Self::decode(self.get("/api/v1/history").await?, "history")?;
            Ok(Counted {
                rows: envelope
                    .records
                    .into_iter()
                    .map(|record| HistoryRow {
                        at: record.at,
                        action: record.action,
                        on: record.on.unwrap_or_default(),
                        argv: record.argv,
                        plan_only: record.plan_only,
                    })
                    .collect(),
                skipped: envelope.skipped_lines,
            })
        })
    }

    fn wake<'a>(&'a self, request: &'a WakeRequest) -> OpsFuture<'a, Result<WakeAnswer, OpsError>> {
        Box::pin(async move {
            self.ensure_capabilities().await?;
            let body = self
                .post(
                    "/api/v1/wake",
                    &serde_json::json!({
                        "hosts": request.host,
                        "plan": request.plan_only,
                        "plan_token": request.plan_token,
                    }),
                )
                .await?;
            if body
                .get("confirmation_required")
                .is_some_and(serde_json::Value::is_boolean)
            {
                let plan = Self::plan(body, request.clone())?.ok_or_else(|| {
                    OpsError::transport(
                        "invalid mutation plan response: required fields are missing",
                        false,
                    )
                })?;
                if plan.action != "wake" {
                    return Err(OpsError::transport(
                        format!("invalid wake plan response: action {:?}", plan.action),
                        false,
                    ));
                }
                return Ok(Gated::Plan(plan));
            }
            // The packet goes from the *server*, which is the machine on the
            // fleet's network — that is the whole reason this is worth having
            // over HTTP, since a phone's broadcast reaches nothing.
            Ok(Gated::Completed(Self::decode::<Woken>(body, "wake")?))
        })
    }

    fn idle_gpus(&self) -> OpsFuture<'_, Result<BTreeMap<String, usize>, OpsError>> {
        Box::pin(async move {
            let envelope: IdleEnvelope =
                Self::decode(self.get("/api/v1/gpus/idle").await?, "idle GPUs")?;
            let mut out = BTreeMap::new();
            for row in envelope.results {
                let idle = row.idle.len();
                if idle > 0 {
                    out.insert(row.host, idle);
                }
            }
            Ok(out)
        })
    }

    fn ledger(&self) -> OpsFuture<'_, Result<Counted<LedgerRow>, OpsError>> {
        Box::pin(async move {
            let envelope: LedgerEnvelope =
                Self::decode(self.get("/api/v1/ledger").await?, "ledger")?;
            Ok(Counted {
                rows: envelope
                    .totals
                    .into_iter()
                    .map(|row| LedgerRow {
                        key: row.key,
                        jobs: row.jobs,
                        slot_hours: row.slot_hours,
                    })
                    .collect(),
                skipped: envelope.skipped_lines,
            })
        })
    }

    fn checks(&self) -> OpsFuture<'_, Result<Vec<CheckRow>, OpsError>> {
        Box::pin(async move {
            // The server's own machine, not the fleet: probing every host is a
            // connection each, and the Config view describes what was
            // configured.
            let envelope: DoctorEnvelope =
                Self::decode(self.get("/api/v1/doctor?probe=false").await?, "doctor")?;
            Ok(envelope
                .checks
                .into_iter()
                .map(|check| CheckRow {
                    name: check.name,
                    verdict: check.verdict,
                    detail: check.detail,
                })
                .collect())
        })
    }

    fn plans(&self) -> OpsFuture<'_, Result<Vec<PlanRow>, OpsError>> {
        Box::pin(async move {
            let envelope: PlansEnvelope = Self::decode(self.get("/api/v1/plans").await?, "plans")?;
            let now = now_secs();
            Ok(envelope
                .plans
                .into_iter()
                .map(|plan| PlanRow {
                    token: plan.token,
                    action: plan.action,
                    summary: plan.summary,
                    expires_in: i64::try_from(plan.expires_at)
                        .unwrap_or(i64::MAX)
                        .saturating_sub(i64::try_from(now).unwrap_or(i64::MAX)),
                })
                .collect())
        })
    }

    fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        Box::pin(async move {
            self.ensure_capabilities().await?;
            let body = self
                .post(
                    &format!("/api/v1/plans/{token}/revoke"),
                    &serde_json::json!({}),
                )
                .await?;
            Ok(Self::decode::<RevokeEnvelope>(body, "plan revoke")?.note)
        })
    }

    fn submit<'a>(
        &'a self,
        request: &'a SubmitRequest,
    ) -> OpsFuture<'a, Result<Gated<SubmitAnswer, SubmitRequest>, OpsError>> {
        Box::pin(async move {
            let ManifestInput::Text(manifest) = &request.manifest else {
                return Err(OpsError::refused(
                    "HTTP submit accepts manifest text, not a server-side file path",
                ));
            };
            if request.plan_only && request.plan_token.is_some() {
                return Err(OpsError::refused(
                    "a plan-only request cannot also consume a plan token",
                ));
            }
            if request.run_id.is_some() && request.plan_token.is_none() {
                return Err(OpsError::refused(
                    "a submit run ID is accepted only while confirming its plan",
                ));
            }
            if request.plan_token.is_some() && request.run_id.is_none() {
                return Err(OpsError::refused(
                    "the coordinated run ID from the submit plan is required for confirmation",
                ));
            }
            if let Some(run_id) = request.run_id.as_deref() {
                spacedeck::run::RunId::parse(run_id.to_owned())
                    .map_err(|error| OpsError::refused(error.to_string()))?;
            }
            self.ensure_coordinated_run_capability().await?;
            let mut payload = serde_json::json!({
                "manifest": manifest,
                "idempotency_token": request.idempotency_token,
                "hosts": request.on,
                "drain": request.drain,
                "plan": request.plan_only,
                "plan_token": request.plan_token,
            });
            if let Some(run_id) = request.run_id.as_deref() {
                payload["run_id"] = serde_json::Value::String(run_id.to_owned());
            }
            let body = self.post("/api/v1/submit", &payload).await?;
            Self::submit_answer(body, request)
        })
    }

    fn resume<'a>(
        &'a self,
        request: &'a ResumeRequest,
    ) -> OpsFuture<'a, Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>> {
        Box::pin(async move {
            if request.plan_only && request.plan_token.is_some() {
                return Err(OpsError::refused(
                    "a plan-only request cannot also consume a plan token",
                ));
            }
            if let Some(run_id) = request.run_id.as_deref() {
                spacedeck::run::RunId::parse(run_id.to_owned())
                    .map_err(|error| OpsError::refused(error.to_string()))?;
            }
            self.ensure_coordinated_run_capability().await?;
            let mut payload = serde_json::json!({
                "manifest_id": request.manifest_id,
                "hosts": request.on,
                "plan": request.plan_only,
                "plan_token": request.plan_token,
            });
            if let Some(run_id) = request.run_id.as_deref() {
                payload["run_id"] = serde_json::Value::String(run_id.to_owned());
            }
            let body = self.post("/api/v1/resume", &payload).await?;
            Self::resume_answer(body, request)
        })
    }

    fn sync<'a>(
        &'a self,
        request: &'a SyncRequest,
    ) -> OpsFuture<'a, Result<Gated<SyncAnswer, SyncRequest>, OpsError>> {
        Box::pin(async move {
            if request.plan_only && request.plan_token.is_some() {
                return Err(OpsError::refused(
                    "a plan-only request cannot also consume a plan token",
                ));
            }
            self.ensure_capabilities().await?;
            let body = self
                .post(
                    "/api/v1/sync",
                    &serde_json::json!({
                        "profile": request.profile,
                        "on": request.on,
                        "plan": request.plan_only,
                        "plan_token": request.plan_token,
                    }),
                )
                .await?;
            Self::sync_answer(body, request)
        })
    }

    fn watch_start<'a>(
        &'a self,
        request: &'a WatchStartRequest,
    ) -> OpsFuture<'a, Result<WatchStartAnswer, OpsError>> {
        Box::pin(async move {
            if request.plan_only && request.plan_token.is_some() {
                return Err(OpsError::refused(
                    "a watch plan request cannot also consume a plan token",
                ));
            }
            self.ensure_watch_capabilities().await?;
            if matches!(&request.spec, crate::ops::WatchSpec::Gang(_)) {
                self.ensure_coordinated_run_capability().await?;
            }
            let body = self.post("/api/v1/watch", &watch_request(request)).await?;
            Self::watch_start_answer(body, request)
        })
    }

    fn watch_heartbeat<'a>(
        &'a self,
        request: &'a WatchControlRequest,
    ) -> OpsFuture<'a, Result<WatchHeartbeat, OpsError>> {
        Box::pin(async move {
            self.ensure_watch_capabilities().await?;
            let body = self
                .post(
                    &format!("/api/v1/watch/{}/heartbeat", request.operation_id),
                    &serde_json::json!({
                        "control_id": request.control_id.as_str(),
                    }),
                )
                .await?;
            Self::watch_heartbeat_answer(body)
        })
    }

    fn watch_status<'a>(
        &'a self,
        request: &'a WatchControlRequest,
    ) -> OpsFuture<'a, Result<WatchStatus, OpsError>> {
        Box::pin(async move {
            let body = self.watch_status_body(request).await?;
            Self::watch_status_answer(body)
        })
    }

    fn watch_stop<'a>(
        &'a self,
        request: &'a WatchControlRequest,
    ) -> OpsFuture<'a, Result<WatchStopped, OpsError>> {
        Box::pin(async move {
            self.ensure_watch_capabilities().await?;
            let body = self
                .post(
                    &format!("/api/v1/watch/{}/stop", request.operation_id),
                    &serde_json::json!({
                        "control_id": request.control_id.as_str(),
                    }),
                )
                .await?;
            Self::watch_stop_answer(body)
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "remote/tests.rs"]
mod tests;
