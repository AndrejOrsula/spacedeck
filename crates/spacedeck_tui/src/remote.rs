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

use crate::ops::OpsFuture;
use spacedeck::job::JobStatus;
use spacedeck::telemetry::HostSample;

use crate::ops::{FleetOps, JobRow, Listing, LogChunk, RunAnswer, RunRow, SyncRow, Trends};

/// A cockpit data source backed by the REST API.
pub struct HttpOps {
    base: String,
    token: String,
    client: reqwest::Client,
    /// Profiles are configuration, not fleet state, so they are fetched once at
    /// construction rather than on every frame.
    profiles: Vec<SyncRow>,
    /// The `trends` the last fleet answer carried, served to
    /// [`FleetOps::trends`] without a second round trip.
    trends: std::sync::Mutex<Trends>,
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

/// A client with both bounds set.
///
/// The browser build has neither knob: a `fetch` is bounded by the browser,
/// not by reqwest, and the builder does not offer the methods there.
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

impl HttpOps {
    /// Reads a `/api/v1/run` response, plan gate included.
    ///
    /// A 202 is the server's gate holding the call: it carries the summary and
    /// the token that authorises exactly this call, once. Answering with them
    /// rather than with a refusal is what makes a wide run possible from a
    /// browser at all — the message used to end at "confirm from a shell", on
    /// the one face that has no shell.
    async fn answer(response: reqwest::Response) -> Result<RunAnswer, String> {
        let status = response.status();
        let body: serde_json::Value = response.json().await.unwrap_or(serde_json::Value::Null);
        if status == reqwest::StatusCode::ACCEPTED {
            return Ok(RunAnswer::NeedsConfirmation {
                token: body["plan_token"].as_str().unwrap_or_default().to_owned(),
                summary: body["summary"]
                    .as_str()
                    .unwrap_or("(no summary)")
                    .to_owned(),
            });
        }
        // Every other status through the same reader the read paths use, so a
        // refusal — a spent token, a host set that names nothing — arrives as
        // the server's sentence rather than as an empty result table.
        let body = interpret(status, body)?;
        let results = body["results"].as_array().cloned().unwrap_or_default();
        Ok(RunAnswer::Rows(
            results
                .iter()
                .map(|row| RunRow {
                    hosts: row["host"].as_str().unwrap_or_default().to_owned(),
                    exit: row["exit"].as_i64().and_then(|e| i32::try_from(e).ok()),
                    output: row["stdout"].as_str().unwrap_or_default().to_owned(),
                })
                .collect(),
        ))
    }

    /// Bounds how long one request may take, connection included.
    ///
    /// The default is generous because a `run` over a fleet legitimately
    /// takes as long as its slowest host; a caller that only reads may want a
    /// much shorter one.
    ///
    /// # Errors
    ///
    /// When the client cannot be rebuilt with the new bound.
    pub fn with_request_timeout(mut self, timeout: std::time::Duration) -> Result<Self, String> {
        self.client = build_client(timeout)?;
        Ok(self)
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
            profiles: Vec::new(),
            trends: std::sync::Mutex::new(BTreeMap::new()),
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
    pub async fn fetch_sync_profiles(&self) -> Result<Vec<SyncRow>, String> {
        let body = self.get("/api/v1/sync").await?;
        serde_json::from_value(body["results"].clone()).map_err(|e| e.to_string())
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    async fn get(&self, path: &str) -> Result<serde_json::Value, String> {
        let response = self
            .client
            .get(self.url(path))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|e| describe(&e))?;
        let status = response.status();
        let body: serde_json::Value = response.json().await.unwrap_or(serde_json::Value::Null);
        interpret(status, body)
    }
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
) -> Result<serde_json::Value, String> {
    // A 401 deserves its own message: "expected value at line 1" tells a user
    // nothing about the token they got wrong.
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Err("the server refused the token".to_owned());
    }
    if status.is_success() {
        if body.is_null() {
            return Err(format!("{status}: the server sent no JSON body"));
        }
        return Ok(body);
    }
    // The server's own sentence when it sent one — it names the fix, which is
    // the whole reason the error catalogue exists.
    match body.get("error").and_then(serde_json::Value::as_str) {
        Some(message) => Err(message.to_owned()),
        None => Err(format!("the server answered {status}")),
    }
}

impl FleetOps for HttpOps {
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, String>> {
        Box::pin(async move {
            let body = self.get("/api/v1/fleet").await?;
            if let Ok(trends) = serde_json::from_value(body["trends"].clone()) {
                if let Ok(mut slot) = self.trends.lock() {
                    *slot = trends;
                }
            }
            serde_json::from_value(body["results"].clone()).map_err(|e| e.to_string())
        })
    }

    fn trends(&self) -> OpsFuture<'_, Result<Trends, String>> {
        Box::pin(async move {
            Ok(self
                .trends
                .lock()
                .map(|slot| slot.clone())
                .unwrap_or_default())
        })
    }

    fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, String>> {
        Box::pin(async move {
            let body = self.get(&format!("/api/v1/jobs?all={all}")).await?;
            let rows = body["results"].as_array().cloned().unwrap_or_default();
            // The server has counted the hosts it could not poll since the
            // fan-out landed there; a client that did not read the count
            // showed a quiet fleet where there was an unreachable one.
            let unreachable = body["summary"]["unreachable"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(0);
            let rows = rows
                .iter()
                .map(|row| JobRow {
                    id: row["job_id"].as_str().unwrap_or_default().to_owned(),
                    host: row["host"].as_str().unwrap_or_default().to_owned(),
                    tag: row["tag"].as_str().map(ToOwned::to_owned),
                    manifest: row["manifest_id"].as_str().map(ToOwned::to_owned),
                    // An unparseable status is `lost` rather than a hard error:
                    // one row the client is too old to understand should not
                    // blank the whole table.
                    status: row["status"]
                        .as_str()
                        .and_then(|s| JobStatus::parse(s).ok())
                        .unwrap_or(JobStatus::Lost),
                })
                .collect();
            Ok(Listing { rows, unreachable })
        })
    }

    fn logs<'a>(
        &'a self,
        job: &'a str,
        offset: u64,
        stderr: bool,
    ) -> OpsFuture<'a, Result<LogChunk, String>> {
        Box::pin(async move {
            let body = self
                .get(&format!(
                    "/api/v1/jobs/{job}/logs?offset={offset}&stderr={stderr}"
                ))
                .await?;
            Ok(LogChunk {
                text: body["text"].as_str().unwrap_or_default().to_owned(),
                // Falling back to the offset we asked for, never to zero: a
                // missing field must not make a follower re-read the whole log
                // on every tick.
                next_offset: body["next_offset"].as_u64().unwrap_or(offset),
                generation: body["generation"].as_u64().unwrap_or(0),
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
    ) -> OpsFuture<'a, Result<RunAnswer, String>> {
        Box::pin(async move {
            // Neither travels over HTTP. A directory could, but an environment
            // name cannot mean anything: the value would be read from the
            // *server's* environment, which is not the machine the operator
            // typed the name on. Refusing both keeps the two fields honest
            // rather than silently running the command without them.
            if cwd.is_some() || !env.is_empty() {
                return Err(
                    "cwd and env are not carried over HTTP; clear both fields, or run this \
                     from the machine holding the keys"
                        .to_owned(),
                );
            }
            let response = self
                .client
                .post(self.url("/api/v1/run"))
                .bearer_auth(&self.token)
                .json(&serde_json::json!({"hosts": host_set, "command": command}))
                .send()
                .await
                .map_err(|e| describe(&e))?;
            Self::answer(response).await
        })
    }

    fn confirm_run<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        plan_token: &'a str,
    ) -> OpsFuture<'a, Result<RunAnswer, String>> {
        Box::pin(async move {
            let response = self
                .client
                .post(self.url("/api/v1/run"))
                .bearer_auth(&self.token)
                .json(&serde_json::json!({
                    "hosts": host_set,
                    "command": command,
                    "plan_token": plan_token,
                }))
                .send()
                .await
                .map_err(|e| describe(&e))?;
            Self::answer(response).await
        })
    }

    fn cancel<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<String, String>> {
        Box::pin(async move {
            // Cancelling over HTTP needs an endpoint that does not exist yet,
            // and a button that silently does nothing is worse than one that
            // says why.
            Err(format!(
                "cancelling {job} is not available over HTTP yet; use the CLI or the MCP face"
            ))
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use reqwest::StatusCode;

    /// A server that accepts the connection and never answers is a failure
    /// the cockpit hears about, not one it waits on forever.
    ///
    /// `Client::new()` has no bound at all. The fleet sweep then never
    /// completes, `busy` never clears, and no refresh runs again — a cockpit
    /// that looks alive and is not, which is exactly the failure a cockpit
    /// exists to show.
    #[cfg(feature = "native")]
    #[tokio::test]
    async fn a_server_that_never_answers_is_a_timeout_not_a_hang() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = listener.local_addr().unwrap();
        // Accept and hold: the socket stays open and nothing is ever written.
        let hold = tokio::spawn(async move {
            let mut kept = Vec::new();
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                kept.push(socket);
            }
        });
        let ops = HttpOps::new(&format!("http://{bound}"), "t")
            .unwrap()
            .with_request_timeout(std::time::Duration::from_millis(300))
            .unwrap();
        let started = std::time::Instant::now();
        let error = ops.fleet().await.unwrap_err();
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "{error}"
        );
        assert!(
            error.contains("timed out") || error.contains("timeout"),
            "{error}"
        );
        hold.abort();
    }

    /// The count of hosts the server could not poll reaches the listing.
    #[cfg(feature = "native")]
    #[tokio::test]
    async fn the_servers_unreachable_count_reaches_the_listing() {
        use axum::routing::get;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = listener.local_addr().unwrap();
        let router = axum::Router::new().route(
            "/api/v1/jobs",
            get(|| async {
                axum::Json(serde_json::json!({
                    "ok": true,
                    "results": [{"job_id": "sd-1", "host": "edge", "status": "running"}],
                    "summary": {"total": 1, "hosts": 3, "unreachable": 2},
                }))
            }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let ops = HttpOps::new(&format!("http://{bound}"), "t").unwrap();
        let listing = ops.jobs(false).await.unwrap();
        assert_eq!(listing.rows.len(), 1);
        assert_eq!(listing.unreachable, 2);
        server.abort();
    }

    #[test]
    fn a_refusal_becomes_the_message_the_server_sent() {
        // 400 with the server's own sentence. This used to be handed on as a
        // body, and `logs` then read `text` out of it — absent — so the pane
        // was blank and said nothing, for a job that does not exist.
        let body = serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": false,
            "error": "no job sd-01M0 on any host in that set",
        });
        assert_eq!(
            interpret(StatusCode::BAD_REQUEST, body),
            Err("no job sd-01M0 on any host in that set".to_owned())
        );
    }

    #[test]
    fn a_failure_with_no_body_still_says_something() {
        // A 404 from the router carries no JSON at all, and "expected value at
        // line 1" is not an answer to what went wrong.
        let error = interpret(StatusCode::NOT_FOUND, serde_json::Value::Null).unwrap_err();
        assert!(error.contains("404"), "{error}");
    }

    #[test]
    fn a_server_error_is_not_an_empty_fleet() {
        // The shape that mattered: 500 used to arrive as a body with no
        // `results`, which `jobs` read as an empty array — a broken server and
        // an idle fleet looking identical.
        let error = interpret(
            StatusCode::INTERNAL_SERVER_ERROR,
            serde_json::json!({"ok": false, "error": "the inventory could not be read"}),
        )
        .unwrap_err();
        assert_eq!(error, "the inventory could not be read");
    }

    #[test]
    fn the_token_refusal_keeps_its_own_words() {
        assert_eq!(
            interpret(StatusCode::UNAUTHORIZED, serde_json::Value::Null),
            Err("the server refused the token".to_owned())
        );
    }

    #[test]
    fn a_success_is_passed_through_whole() {
        let body = serde_json::json!({"ok": true, "results": [1, 2, 3]});
        assert_eq!(interpret(StatusCode::OK, body.clone()), Ok(body));
    }
}
