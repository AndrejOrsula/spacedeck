//! `spacedeck logs` and `tail`: reading and following a job's log.

use super::LogArgs;
use super::classify::classify_fleet;
use super::lookup::{locate, lookup_unavailable, resolve_job_id};
use crate::error::CliError;
use spacedeck::Host;
use spacedeck::contract::{ExitCode, Stream, Summary};
use spacedeck::job::{JobId, JobStatus};
use spacedeck::jobs::{JobClient, JobClientError, LogFollowEnd, LogFollowRecord, LogFollowReport};

/// How much of a log one call reads.
const LOG_CHUNK_BYTES: u64 = spacedeck::jobs::LOG_FOLLOW_CHUNK_BYTES;

/// `spacedeck logs` and `spacedeck tail`.
///
/// # Errors
///
/// Whether a following reader needs to ask the target how the job is doing.
///
/// `--follow` used to issue two execs a tick: one for the log and one for the
/// status, twice a second, per follower. A job that is producing output is a
/// job that is running — the bytes are the evidence — so the status is worth a
/// round trip only once the log has gone quiet, which is also the moment it
/// decides whether to stop. The architecture is a single
/// long-lived channel where supported; this bounds the cost of its polling
/// fallback without interpreting an idle stream as proof of completion.
fn status_worth_reading(progressed: bool) -> bool {
    !progressed
}

/// Build the status fields a log close record needs.
///
/// A log read is a successful query even when the job itself exited non-zero;
/// `tail` and `logs` keep exit 0 for that case. The job state is carried in
/// `status` and `termination`, while the nested summary describes the query's
/// one host. This keeps the long-standing distinction between a failed job and
/// a failed CLI read observable to machines.
fn log_status(
    status: &JobStatus,
    query_ok: bool,
    termination: Option<&str>,
) -> crate::output::JobStatusForOutput {
    let summary = match (query_ok, termination) {
        (true, _) => Summary {
            total: 1,
            ok: 1,
            ..Summary::default()
        },
        (false, Some("cancelled")) => Summary {
            total: 1,
            cancelled: 1,
            ..Summary::default()
        },
        (false, _) => Summary {
            total: 1,
            failed: 1,
            ..Summary::default()
        },
    };
    crate::output::JobStatusForOutput {
        value: status.to_string(),
        terminal: status.is_terminal(),
        summary,
    }
}

/// The output boundary used by log readers.
///
/// Keeping terminal I/O behind this tiny adapter lets the follow state machine
/// be exercised with the same typed records it emits in production. The CLI
/// still owns the default terminal sink; tests can retain every record and
/// assert the reconnect contract without scraping process output.
trait LogSink: Send + Sync {
    fn event(&self, event: &crate::output::LogEvent);
    fn line(&self, text: &str);
    fn diagnostic(&self, text: &str);
}

struct TerminalLogSink;

impl LogSink for TerminalLogSink {
    fn event(&self, event: &crate::output::LogEvent) {
        crate::output::log_event(event);
    }

    fn line(&self, text: &str) {
        print!("{text}");
        let _ = std::io::Write::flush(&mut std::io::stdout());
    }

    fn diagnostic(&self, text: &str) {
        eprintln!("spacedeck: {text}");
    }
}

static TERMINAL_LOG_SINK: TerminalLogSink = TerminalLogSink;

/// The immutable presentation context shared by every log read path.
struct LogView<'a> {
    cli: &'a crate::Cli,
    id: &'a JobId,
    host: &'a Host,
    stream: Stream,
    stderr: bool,
    sink: &'a dyn LogSink,
    /// The single-read deadline each finite log or status read runs
    /// under; zero, the default, is unbounded. The long-lived follow channel
    /// is not a single read and is not covered by it.
    read_deadline: std::time::Duration,
}

impl<'a> LogView<'a> {
    fn new(cli: &'a crate::Cli, id: &'a JobId, host: &'a Host, stderr: bool) -> Self {
        Self::with_sink(cli, id, host, stderr, &TERMINAL_LOG_SINK)
    }

    fn with_sink(
        cli: &'a crate::Cli,
        id: &'a JobId,
        host: &'a Host,
        stderr: bool,
        sink: &'a dyn LogSink,
    ) -> Self {
        Self {
            cli,
            id,
            host,
            stream: if stderr {
                Stream::Stderr
            } else {
                Stream::Stdout
            },
            stderr,
            sink,
            read_deadline: std::time::Duration::ZERO,
        }
    }

    /// The same view with every finite read bounded by `deadline`.
    fn bounded(mut self, deadline: std::time::Duration) -> Self {
        self.read_deadline = deadline;
        self
    }

    /// One log slice from `offset`, under the view's read deadline.
    async fn read_slice(
        &self,
        client: &JobClient<'_>,
        offset: u64,
    ) -> Result<spacedeck::job::LogSlice, JobClientError> {
        let read = client.log(self.host, self.id, self.stderr, offset, LOG_CHUNK_BYTES);
        spacedeck::transport::within(&self.host.name, self.read_deadline, read).await
    }

    /// The job's status, under the view's read deadline.
    async fn read_status(&self, client: &JobClient<'_>) -> Result<JobStatus, JobClientError> {
        let read = client.status(self.host, self.id);
        spacedeck::transport::within(&self.host.name, self.read_deadline, read).await
    }

    /// Emit one closing record. Every JSON read path calls this exactly once.
    fn close(
        &self,
        status: &JobStatus,
        cursor: &LogCursor,
        eof: bool,
        termination: Option<String>,
        error: Option<&CliError>,
    ) {
        if !self.cli.json {
            return;
        }
        let query_ok = error.is_none() && termination.as_deref() != Some("cancelled");
        let status = log_status(status, query_ok, termination.as_deref());
        let mut event = crate::output::LogEvent::summary(
            &self.id.to_string(),
            &self.host.name,
            self.stream,
            query_ok,
            eof,
            &status,
            cursor.offset,
            cursor.generation.unwrap_or_default(),
            termination,
            error.map(|error| error.message.clone()),
        );
        // The class travels with the sentence: the row already names
        // the host, so `code` and `retryable` are what the summary adds.
        if let Some(error) = error {
            event = event.with_class(error);
        }
        self.sink.event(&event);
    }

    /// Tell a machine-readable follower which read path is active.
    fn mode(&self, mode: &str, reason: Option<&str>) {
        if self.cli.json {
            let event =
                crate::output::LogEvent::mode(&self.id.to_string(), &self.host.name, mode, reason);
            self.sink.event(&event);
        } else if let Some(reason) = reason {
            self.sink
                .diagnostic(&format!("log follow mode: {mode} ({reason})"));
        } else {
            self.sink.diagnostic(&format!("log follow mode: {mode}"));
        }
    }

    fn rotated(&self, generation: u64) {
        if self.cli.json {
            let event =
                crate::output::LogEvent::rotated(&self.id.to_string(), &self.host.name, generation);
            self.sink.event(&event);
        } else {
            self.sink
                .diagnostic("the log was trimmed; restarting from the beginning");
        }
    }

    fn line(&self, slice: &spacedeck::job::LogSlice) {
        if self.cli.json {
            let event = crate::output::LogEvent::line(
                &self.id.to_string(),
                &self.host.name,
                self.stream,
                slice.text().into_owned(),
                slice.next_offset,
                slice.generation,
            );
            self.sink.event(&event);
        } else {
            self.sink.line(&slice.text());
        }
    }
}

/// Mutable cursor shared by stream and bounded polling reads.
#[derive(Debug, Clone, Default)]
struct LogCursor {
    offset: u64,
    generation: Option<u64>,
    emitted: bool,
    reached_end: bool,
}

impl LogCursor {
    fn new(offset: u64, json: bool) -> Self {
        Self {
            offset,
            emitted: json,
            ..Self::default()
        }
    }
}

/// Render one record from a long-lived follow stream.
fn render_follow_record(view: &LogView<'_>, record: LogFollowRecord, cursor: &mut LogCursor) {
    let slice = record.slice;
    if cursor.generation.is_some_and(|old| old != slice.generation) {
        view.rotated(slice.generation);
        cursor.emitted = true;
        cursor.offset = 0;
    }
    cursor.generation = Some(slice.generation);
    if !slice.data.is_empty() {
        view.line(&slice);
        cursor.emitted = true;
    }
    cursor.offset = slice.next_offset;
    cursor.reached_end |= record.status.is_terminal() && slice.next_offset >= slice.size;
}

#[derive(Debug, Clone, Copy)]
enum PolledSlice {
    Rotated,
    Stable {
        progressed: bool,
        behind: bool,
        at_end: bool,
    },
}

impl PolledSlice {
    fn rotated(self) -> bool {
        matches!(self, Self::Rotated)
    }

    fn progressed(self) -> bool {
        match self {
            Self::Rotated => false,
            Self::Stable { progressed, .. } => progressed,
        }
    }

    fn behind(self) -> bool {
        match self {
            Self::Rotated => false,
            Self::Stable { behind, .. } => behind,
        }
    }

    fn at_end(self) -> bool {
        match self {
            Self::Rotated => false,
            Self::Stable { at_end, .. } => at_end,
        }
    }
}

/// Render one bounded read, discarding its bytes when a rotation is detected.
fn render_polled_slice(
    view: &LogView<'_>,
    slice: &spacedeck::job::LogSlice,
    cursor: &mut LogCursor,
) -> PolledSlice {
    if cursor.generation.is_some_and(|old| old != slice.generation) {
        view.rotated(slice.generation);
        cursor.emitted = true;
        cursor.offset = 0;
        cursor.generation = Some(slice.generation);
        return PolledSlice::Rotated;
    }
    cursor.generation = Some(slice.generation);
    let progressed = slice.next_offset > cursor.offset;
    if !slice.data.is_empty() {
        view.line(slice);
        cursor.emitted = true;
    }
    cursor.offset = slice.next_offset;
    PolledSlice::Stable {
        progressed,
        behind: progressed && cursor.offset < slice.size,
        at_end: cursor.offset >= slice.size,
    }
}

/// Polling follow used after a long-lived channel is unavailable or lost.
///
/// The cursor and generation come from the stream parser, so a reconnect reads
/// each acknowledged byte at most once and starts from byte zero after a
/// rotation. The status read remains conditional on a quiet slice, preserving
/// the bounded one-log-exec tick cost of the existing fallback.
async fn follow_logs_polling(
    view: &LogView<'_>,
    client: &JobClient<'_>,
    mut status: JobStatus,
    mut cursor: LogCursor,
) -> Result<ExitCode, CliError> {
    // The mode record has already started the JSON stream, even if no log byte
    // has arrived yet. A later read failure therefore closes with a summary.
    loop {
        let slice = match view.read_slice(client, cursor.offset).await {
            Ok(slice) => slice,
            Err(error) => {
                if cursor.emitted {
                    view.close(
                        &status,
                        &cursor,
                        false,
                        Some("error".to_owned()),
                        Some(&CliError::from(error)),
                    );
                    return Ok(ExitCode::TotalFailure);
                }
                return Err(error.into());
            }
        };

        let polled = render_polled_slice(view, &slice, &mut cursor);
        if polled.rotated() {
            continue;
        }

        if status.is_terminal() && !polled.progressed() {
            view.close(
                &status,
                &cursor,
                polled.at_end(),
                Some(status.to_string()),
                None,
            );
            return Ok(ExitCode::Success);
        }
        if polled.behind() {
            continue;
        }
        tokio::select! {
            () = tokio::time::sleep(std::time::Duration::from_millis(500)) => {}
            _ = tokio::signal::ctrl_c() => {
                view.close(&status, &cursor, false, Some("cancelled".to_owned()), None);
                return Ok(ExitCode::Cancelled);
            }
        }
        if status_worth_reading(polled.progressed()) {
            status = view
                .read_status(client)
                .await
                .unwrap_or_else(|_| status.clone());
        }
    }
}

/// Consume a long-lived channel until it ends or the user cancels it.
async fn consume_log_stream(
    view: &LogView<'_>,
    client: &JobClient<'_>,
    status: &mut JobStatus,
    cursor: &mut LogCursor,
) -> Result<Option<LogFollowReport>, JobClientError> {
    let (records, mut incoming) = tokio::sync::mpsc::channel(32);
    let follow = client.log_follow(
        view.host,
        view.id,
        view.stderr,
        cursor.offset,
        LOG_CHUNK_BYTES,
        records,
    );
    tokio::pin!(follow);
    let report = loop {
        tokio::select! {
            result = &mut follow => {
                // The core future drains its transport queue before returning;
                // drain the consumer queue too, so the last frame is rendered
                // before interpreting the channel disposition.
                while let Ok(record) = incoming.try_recv() {
                    *status = record.status.clone();
                    render_follow_record(view, record, cursor);
                }
                break result;
            }
            record = incoming.recv() => {
                let Some(record) = record else {
                    break follow.await;
                };
                *status = record.status.clone();
                render_follow_record(view, record, cursor);
            }
            _ = tokio::signal::ctrl_c() => {
                view.close(status, cursor, false, Some("cancelled".to_owned()), None);
                return Ok(None);
            }
        }
    };
    report.map(Some)
}

/// Prefer the long-lived channel, then resume by offset through polling when
/// the channel is unsupported or disconnected.
async fn follow_logs_stream(
    view: &LogView<'_>,
    client: &JobClient<'_>,
    mut status: JobStatus,
    mut cursor: LogCursor,
) -> Result<ExitCode, CliError> {
    // The mode record itself is part of the stream and keeps all later errors
    // inside the single NDJSON protocol.
    view.mode("streaming", None);
    let report = match consume_log_stream(view, client, &mut status, &mut cursor).await {
        Ok(Some(report)) => report,
        Ok(None) => return Ok(ExitCode::Cancelled),
        Err(error) => {
            if cursor.emitted {
                view.close(
                    &status,
                    &cursor,
                    false,
                    Some("error".to_owned()),
                    Some(&CliError::from(error)),
                );
                return Ok(ExitCode::TotalFailure);
            }
            return Err(error.into());
        }
    };

    match report {
        LogFollowReport {
            end: LogFollowEnd::Terminal(final_status),
            next_offset,
            generation: final_generation,
        } => {
            status = final_status;
            cursor.offset = next_offset;
            cursor.generation = Some(final_generation);
            view.close(
                &status,
                &cursor,
                cursor.reached_end,
                Some(status.to_string()),
                None,
            );
            Ok(ExitCode::Success)
        }
        LogFollowReport {
            end: LogFollowEnd::Disconnected { reason },
            next_offset,
            generation: final_generation,
        } => {
            cursor.offset = next_offset;
            cursor.generation = (final_generation != 0).then_some(final_generation);
            view.mode("polling_fallback", Some(&reason));
            follow_logs_polling(view, client, status, cursor).await
        }
        LogFollowReport {
            end: LogFollowEnd::ConsumerClosed,
            ..
        } => {
            // The receiver is already closed, so no summary can reach the
            // consumer. The core has stopped the transport; reconnecting
            // would only create work nobody can observe.
            Ok(ExitCode::Success)
        }
    }
}

/// Read a finite log, draining the human view and returning one JSON slice.
async fn read_logs(
    view: &LogView<'_>,
    client: &JobClient<'_>,
    status: JobStatus,
    mut cursor: LogCursor,
) -> Result<ExitCode, CliError> {
    loop {
        let slice = match view.read_slice(client, cursor.offset).await {
            Ok(slice) => slice,
            Err(error) => {
                if cursor.emitted {
                    view.close(
                        &status,
                        &cursor,
                        false,
                        Some("error".to_owned()),
                        Some(&CliError::from(error)),
                    );
                    return Ok(ExitCode::TotalFailure);
                }
                return Err(error.into());
            }
        };

        let polled = render_polled_slice(view, &slice, &mut cursor);
        if polled.rotated() {
            continue;
        }
        // JSON keeps the existing one-slice-per-call contract. Humans get the
        // entire finite log, reading another bounded slice only while bytes
        // remain behind the cursor.
        if view.cli.json || !polled.behind() {
            view.close(&status, &cursor, !polled.behind(), None, None);
            break;
        }
    }
    Ok(ExitCode::Success)
}

/// When the job cannot be found, or a read fails.
pub async fn logs(
    cli: &crate::Cli,
    args: &LogArgs,
    hosts: &[Host],
    bounds: spacedeck::ops::ReadBounds,
) -> Result<ExitCode, CliError> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let id = resolve_job_id(cli, &client, hosts, &args.id, &args.on, bounds)
        .await
        .map_err(classify_fleet)?;

    let (host, status) = match locate(&client, hosts, &id, bounds).await {
        spacedeck::ops::JobLookup::Found { location, .. } => (location.host, location.status),
        spacedeck::ops::JobLookup::NotFound { .. } => {
            return Err(CliError::not_found(format!(
                "no job {id} on any host matching {}",
                args.on
            )));
        }
        spacedeck::ops::JobLookup::Unavailable { evidence } => {
            return Ok(lookup_unavailable(cli, &id, &evidence));
        }
    };

    let view = LogView::new(cli, &id, host, args.stderr).bounded(bounds.deadline);
    if args.follow {
        let cursor = LogCursor::new(args.offset, cli.json);
        return follow_logs_stream(&view, &client, status, cursor).await;
    }
    read_logs(&view, &client, status, LogCursor::new(args.offset, false)).await
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
