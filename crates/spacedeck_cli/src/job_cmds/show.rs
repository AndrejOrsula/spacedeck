//! `spacedeck job`: one job's detail, lifecycle journal and telemetry context.

use super::JobArgs;
use crate::error::CliError;
use spacedeck::Host;
use spacedeck::contract::ExitCode;
use spacedeck::job::{JobId, JobStatus};
use spacedeck::jobs::{JobClient, JobClientError};

/// `spacedeck job <id>`.
///
/// # Errors
///
/// When the job cannot be found on any host in the set.
pub async fn show(
    cli: &crate::Cli,
    args: &JobArgs,
    hosts: &[Host],
    bounds: spacedeck::ops::ReadBounds,
    ring: Option<spacedeck::ring::Ring>,
) -> Result<ExitCode, CliError> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let id = super::lookup::resolve_job_id(cli, &client, hosts, &args.id, &args.on, bounds)
        .await
        .map_err(super::classify::classify_fleet)?;

    let (host, status, liveness_error) =
        match super::lookup::locate(&client, hosts, &id, bounds).await {
            spacedeck::ops::JobLookup::Found { location, .. } => {
                (location.host, location.status, location.liveness_error)
            }
            spacedeck::ops::JobLookup::NotFound { .. } => {
                return Err(CliError::not_found(format!(
                    "no job {id} on any host matching {}",
                    args.on
                )));
            }
            spacedeck::ops::JobLookup::Unavailable { evidence } => {
                return Ok(super::lookup::lookup_unavailable(cli, &id, &evidence));
            }
        };
    // The record and the result line share the lookup's deadline: a
    // host that answered the poll and then stalled is reported unreachable
    // rather than holding the command. Within the deadline a record that
    // cannot be read stays absent and a missing outcome stays empty.
    let reads = async {
        let meta = client.meta(host, &id).await.ok();
        // Everything the supervisor wrote at exit. The architecture says the result line is
        // surfaced here; it was written on the target and read by nobody. The
        // lifecycle journal rides on the same exec, so the found host
        // pays one round trip for all of it and the others pay nothing more.
        let outcome = client.outcome(host, &id).await.unwrap_or_default();
        Ok::<_, JobClientError>((meta, outcome))
    };
    let (meta, outcome) = spacedeck::transport::within(&host.name, bounds.deadline, reads).await?;
    // Historical context is a local read of the answering face's selected
    // ring. Keep it behind the same bounded blocking admission as sampler
    // writes; a diagnostic read must never occupy an async runtime worker or
    // turn a ring failure into a changed job state.
    let telemetry_context = read_telemetry_context(
        ring,
        &host.name,
        outcome.started_at.as_deref(),
        outcome.ended_at.as_deref(),
    )
    .await;

    let detail = JobDetailView {
        id: &id,
        host: &host.name,
        status: &status,
        liveness_error: liveness_error.as_deref(),
        outcome: &outcome,
        meta: meta.as_ref(),
        telemetry_context: Some(&telemetry_context),
    };
    if cli.json {
        println!("{}", detail.json());
    } else {
        for line in detail.text_lines() {
            println!("{line}");
        }
    }
    Ok(ExitCode::Success)
}

/// The tail of the lifecycle journal a `job` answer shows: the end of a job
/// is what a post-mortem asks about, so the order of `cancel_requested`,
/// `term_sent`, `kill_sent`, `killed` is what survives the cut. The same
/// bound the cockpit uses, so the two faces agree on what "the tail" is.
const LIFECYCLE_ROWS: usize = 12;

/// Everything `spacedeck job <id>` has to say about one job, from one host.
///
/// Separate from the printing so a test can pin the answer without a
/// terminal: the JSON body and the text lines are built from the same facts
/// and differ only in shape.
struct JobDetailView<'a> {
    id: &'a JobId,
    host: &'a str,
    status: &'a JobStatus,
    liveness_error: Option<&'a str>,
    outcome: &'a spacedeck::launch::JobOutcomeRecord,
    meta: Option<&'a spacedeck::job::JobMeta>,
    telemetry_context: Option<&'a spacedeck::job_diagnostics::TelemetryContext>,
}

impl JobDetailView<'_> {
    /// The `--json` answer.
    ///
    /// `events` and `events_skipped` are additive and absent when
    /// there is nothing to say, so a job from before the journal existed
    /// serialises exactly as it always did. The names are the server's, so
    /// one reader serves both faces.
    fn json(&self) -> serde_json::Value {
        let mut body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "job",
            "job_id": self.id,
            "host": self.host,
            "status": self.status.to_string(),
            "result_line": self.outcome.result_line,
            "started_at": self.outcome.started_at,
            "ended_at": self.outcome.ended_at,
            "meta": self.meta,
        });
        if let Some(error) = self.liveness_error {
            body["liveness_error"] = serde_json::json!(error);
        }
        let journal = &self.outcome.events;
        if !journal.events.is_empty() {
            body["events"] = serde_json::json!(journal.events);
        }
        if journal.skipped > 0 {
            body["events_skipped"] = serde_json::json!(journal.skipped);
        }
        if let Some(context) = self.telemetry_context {
            body["telemetry_context"] = serde_json::json!(context);
        }
        if let Some(tail) = &self.outcome.stderr_tail {
            body["stderr_tail"] = serde_json::json!(tail);
        }
        if self.outcome.stderr_tail_truncated {
            body["stderr_tail_truncated"] = serde_json::json!(true);
        }
        body
    }

    /// The human answer, one line per fact, the journal last.
    fn text_lines(&self) -> Vec<String> {
        let mut lines = vec![
            format!("job    {}", self.id),
            format!("host   {}", self.host),
            format!("status {}", self.status),
        ];
        if let Some(error) = self.liveness_error {
            lines.push(format!("liveness unknown: {error}"));
        }
        if let Some(started) = &self.outcome.started_at {
            lines.push(format!("began  {started}"));
        }
        if let Some(ended) = &self.outcome.ended_at {
            lines.push(format!("ended  {ended}"));
        }
        if let Some(line) = &self.outcome.result_line {
            // The convention, never the contents: spacedeck does not parse it.
            lines.push(format!("result {line}"));
        }
        if let Some(meta) = self.meta {
            if let Some(tag) = &meta.tag {
                lines.push(format!("tag    {tag}"));
            }
            if let Some(manifest) = &meta.manifest_id {
                lines.push(format!("from   {manifest}"));
            }
            if !meta.axes.is_empty() {
                let axes = meta
                    .axes
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join(" ");
                lines.push(format!("axes   {axes}"));
            }
            lines.push(format!("since  {}", meta.submitted_at));
        }
        lines.extend(lifecycle_lines(&self.outcome.events));
        if let Some(context) = self.telemetry_context {
            lines.extend(context.text_lines());
        }
        if let Some(tail) = &self.outcome.stderr_tail {
            lines.push("stderr tail".to_owned());
            if tail.is_empty() {
                lines.push("  (empty)".to_owned());
            } else {
                lines.extend(tail.lines().map(|line| format!("  {line}")));
            }
            if self.outcome.stderr_tail_truncated {
                lines.push("stderr tail truncated".to_owned());
            }
        }
        lines
    }
}

/// Reads the CLI's selected ring without probing a target for fresh data.
async fn read_telemetry_context(
    ring: Option<spacedeck::ring::Ring>,
    host: &str,
    started_at: Option<&str>,
    ended_at: Option<&str>,
) -> spacedeck::job_diagnostics::TelemetryContext {
    let host = host.to_owned();
    let started_at = started_at.map(str::to_owned);
    let ended_at = ended_at.map(str::to_owned);
    let now_ms = spacedeck::ring::now_unix_ms();
    crate::blocking_reads()
        .run(move || {
            spacedeck::job_diagnostics::from_ring(
                ring.as_ref(),
                &host,
                started_at.as_deref(),
                ended_at.as_deref(),
                now_ms,
                "cli",
            )
        })
        .await
        .unwrap_or_else(|error| {
            spacedeck::job_diagnostics::TelemetryContext::unavailable("cli", error)
        })
}

/// The `events` section of a job detail: a header saying how much
/// there is, then the last [`LIFECYCLE_ROWS`] entries in file order.
///
/// Nothing when the target wrote nothing, so a job from before the journal
/// existed looks as it always did. A schema the writer spelled differently
/// from the one this build knows is shown beside the event rather than hidden.
fn lifecycle_lines(journal: &spacedeck::job::LifecycleJournal) -> Vec<String> {
    use std::fmt::Write as _;

    if journal.events.is_empty() && journal.skipped == 0 {
        return Vec::new();
    }
    let mut lines = Vec::with_capacity(LIFECYCLE_ROWS + 1);
    let mut header = format!("events      {} recorded", journal.events.len());
    if journal.skipped > 0 {
        let _ = write!(header, ", {} unreadable", journal.skipped);
    }
    let hidden = journal.events.len().saturating_sub(LIFECYCLE_ROWS);
    if hidden > 0 {
        let _ = write!(header, ", last {LIFECYCLE_ROWS} shown");
    }
    lines.push(header);
    for event in journal.events.iter().skip(hidden) {
        if event.schema == spacedeck::job::LIFECYCLE_EVENT_SCHEMA {
            lines.push(format!("  {}", event.event));
        } else {
            lines.push(format!("  {} ({})", event.event, event.schema));
        }
    }
    lines
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
