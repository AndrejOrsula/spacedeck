//! `spacedeck logs` and `tail`: reading and following a job's log.

use super::LogArgs;
use crate::error::CliError;
use crate::output;
use crate::output::{JobStatusForOutput, LogEvent};
use crate::stdio;
use spacedeck::contract::{ExitCode, Stream, Summary};
use spacedeck::job::{JobId, JobStatus, LogSlice};
use spacedeck::jobs::{JobClient, JobClientError, LogFollowEnd, LogFollowRecord, LogFollowReport};
use spacedeck::ops::ReadBounds;
use spacedeck::{Host, jobs, transport};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::{signal, time};

/// How much of a log one call reads.
const LOG_CHUNK_BYTES: u64 = jobs::LOG_FOLLOW_CHUNK_BYTES;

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
fn log_status(status: &JobStatus, query_ok: bool, termination: Option<&str>) -> JobStatusForOutput {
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
    JobStatusForOutput {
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
    fn event(&self, event: &LogEvent);
    fn line(&self, text: &str);
    fn diagnostic(&self, text: &str);
}

struct TerminalLogSink;

impl LogSink for TerminalLogSink {
    fn event(&self, event: &LogEvent) {
        output::log_event(event);
    }

    fn line(&self, text: &str) {
        stdio::write_stdout_flushed(format_args!("{text}"));
    }

    fn diagnostic(&self, text: &str) {
        errln!("spacedeck: {text}");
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
    read_deadline: Duration,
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
            read_deadline: Duration::ZERO,
        }
    }

    /// The same view with every finite read bounded by `deadline`.
    fn bounded(mut self, deadline: Duration) -> Self {
        self.read_deadline = deadline;
        self
    }

    /// One log slice from `offset`, under the view's read deadline.
    async fn read_slice(
        &self,
        client: &JobClient<'_>,
        offset: u64,
    ) -> Result<LogSlice, JobClientError> {
        let read = client.log(self.host, self.id, self.stderr, offset, LOG_CHUNK_BYTES);
        transport::within(&self.host.name, self.read_deadline, read).await
    }

    /// The job's status, under the view's read deadline.
    async fn read_status(&self, client: &JobClient<'_>) -> Result<JobStatus, JobClientError> {
        let read = client.status(self.host, self.id);
        transport::within(&self.host.name, self.read_deadline, read).await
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
        let mut event = LogEvent::summary(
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
            let event = LogEvent::mode(&self.id.to_string(), &self.host.name, mode, reason);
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
            let event = LogEvent::rotated(&self.id.to_string(), &self.host.name, generation);
            self.sink.event(&event);
        } else {
            self.sink
                .diagnostic("the log was trimmed; restarting from the beginning");
        }
    }

    fn line(&self, slice: &LogSlice) {
        if self.cli.json {
            let event = LogEvent::line(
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
    slice: &LogSlice,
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
            Err(error) => return polling_read_failed(view, &status, &cursor, error),
        };

        let polled = render_polled_slice(view, &slice, &mut cursor);
        if stdio::stdout_stopped() {
            return Ok(ExitCode::Success);
        }
        if polled.rotated() {
            continue;
        }

        if let Some(code) = close_if_finished(view, &status, &cursor, polled) {
            return Ok(code);
        }
        if polled.behind() {
            continue;
        }
        if let Some(code) = pause_or_cancel(view, &status, &cursor).await {
            return Ok(code);
        }
        if status_worth_reading(polled.progressed()) {
            status = view
                .read_status(client)
                .await
                .unwrap_or_else(|_| status.clone());
        }
    }
}

/// A polling read that failed: an error before any log byte was emitted, and
/// a closed stream after.
fn polling_read_failed(
    view: &LogView<'_>,
    status: &JobStatus,
    cursor: &LogCursor,
    error: JobClientError,
) -> Result<ExitCode, CliError> {
    if cursor.emitted {
        view.close(
            status,
            cursor,
            false,
            Some("error".to_owned()),
            Some(&CliError::from(error)),
        );
        return Ok(ExitCode::TotalFailure);
    }
    Err(error.into())
}

/// Closes the follow once the job has ended and its log has nothing more.
fn close_if_finished(
    view: &LogView<'_>,
    status: &JobStatus,
    cursor: &LogCursor,
    polled: PolledSlice,
) -> Option<ExitCode> {
    if status.is_terminal() && !polled.progressed() {
        view.close(
            status,
            cursor,
            polled.at_end(),
            Some(status.to_string()),
            None,
        );
        return Some(ExitCode::Success);
    }
    None
}

/// Waits before the next poll, closing the follow when the user cancels it.
async fn pause_or_cancel(
    view: &LogView<'_>,
    status: &JobStatus,
    cursor: &LogCursor,
) -> Option<ExitCode> {
    tokio::select! {
        () = time::sleep(Duration::from_millis(500)) => None,
        _ = signal::ctrl_c() => {
            view.close(status, cursor, false, Some("cancelled".to_owned()), None);
            Some(ExitCode::Cancelled)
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
    let (records, mut incoming) = mpsc::channel(32);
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
                    if stdio::stdout_stopped() {
                        return Ok(Some(LogFollowReport {
                            end: LogFollowEnd::ConsumerClosed,
                            next_offset: cursor.offset,
                            generation: cursor.generation.unwrap_or(0),
                        }));
                    }
                }
                break result;
            }
            record = incoming.recv() => {
                let Some(record) = record else {
                    break follow.await;
                };
                *status = record.status.clone();
                render_follow_record(view, record, cursor);
                if stdio::stdout_stopped() {
                    return Ok(Some(LogFollowReport {
                        end: LogFollowEnd::ConsumerClosed,
                        next_offset: cursor.offset,
                        generation: cursor.generation.unwrap_or(0),
                    }));
                }
            }
            _ = signal::ctrl_c() => {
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
    if stdio::stdout_stopped() {
        return Ok(ExitCode::Success);
    }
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
            if stdio::stdout_stopped() {
                return Ok(ExitCode::Success);
            }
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
        if stdio::stdout_stopped() {
            break;
        }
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
    bounds: ReadBounds,
) -> Result<ExitCode, CliError> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let id = super::lookup::resolve_job_id(cli, &client, hosts, &args.id, &args.on, bounds)
        .await
        .map_err(super::classify::classify_fleet)?;

    let (host, status) = match super::lookup::locate(&client, hosts, &id, bounds).await {
        spacedeck::ops::JobLookup::Found { location, .. } => (location.host, location.status),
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
