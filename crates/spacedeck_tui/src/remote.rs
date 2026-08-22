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

use crate::ops::OpsFuture;
use spacedeck::job::JobStatus;
use spacedeck::telemetry::HostSample;

use crate::ops::{FleetOps, JobRow, LogChunk, RunRow, SyncRow};

/// A cockpit data source backed by the REST API.
pub struct HttpOps {
    base: String,
    token: String,
    client: reqwest::Client,
    /// Profiles are configuration, not fleet state, so they are fetched once at
    /// construction rather than on every frame.
    profiles: Vec<SyncRow>,
}

impl HttpOps {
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
        Ok(Self {
            base,
            token: token.to_owned(),
            client: reqwest::Client::new(),
            profiles: Vec::new(),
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
            .map_err(|e| e.to_string())?;
        // A 401 deserves its own message: "expected value at line 1" tells a
        // user nothing about the token they got wrong.
        if response.status() == reqwest::StatusCode::UNAUTHORIZED {
            return Err("the server refused the token".to_owned());
        }
        response.json().await.map_err(|e| e.to_string())
    }
}

impl FleetOps for HttpOps {
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, String>> {
        Box::pin(async move {
            let body = self.get("/api/v1/fleet").await?;
            serde_json::from_value(body["results"].clone()).map_err(|e| e.to_string())
        })
    }

    fn jobs(&self) -> OpsFuture<'_, Result<Vec<JobRow>, String>> {
        Box::pin(async move {
            let body = self.get("/api/v1/jobs").await?;
            let rows = body["results"].as_array().cloned().unwrap_or_default();
            Ok(rows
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
                .collect())
        })
    }

    fn logs<'a>(&'a self, job: &'a str, offset: u64) -> OpsFuture<'a, Result<LogChunk, String>> {
        Box::pin(async move {
            let body = self
                .get(&format!("/api/v1/jobs/{job}/logs?offset={offset}"))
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

    fn sync_profiles(&self) -> Vec<SyncRow> {
        self.profiles.clone()
    }

    fn run<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
    ) -> OpsFuture<'a, Result<Vec<RunRow>, String>> {
        Box::pin(async move {
            let response = self
                .client
                .post(self.url("/api/v1/run"))
                .bearer_auth(&self.token)
                .json(&serde_json::json!({"hosts": host_set, "command": command}))
                .send()
                .await
                .map_err(|e| e.to_string())?;
            let accepted = response.status() == reqwest::StatusCode::ACCEPTED;
            let body: serde_json::Value = response.json().await.map_err(|e| e.to_string())?;
            if accepted {
                // The plan gate. Surfacing the summary rather than swallowing
                // it is the whole point of the round trip.
                return Err(format!(
                    "confirmation required: {}",
                    body["summary"].as_str().unwrap_or("(no summary)")
                ));
            }
            let results = body["results"].as_array().cloned().unwrap_or_default();
            Ok(results
                .iter()
                .map(|row| RunRow {
                    hosts: row["host"].as_str().unwrap_or_default().to_owned(),
                    exit: row["exit"].as_i64().and_then(|e| i32::try_from(e).ok()),
                    output: row["stdout"].as_str().unwrap_or_default().to_owned(),
                })
                .collect())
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
