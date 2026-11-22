//! Fan-out execution: one command, many hosts, bounded concurrency.
//!
//! Partial failure is normal here rather than exceptional. Every host produces
//! a [`HostResult`] whatever happens to it, the operation as a whole does not
//! abort because one machine is down, and the process exit code classifies the
//! fan-out rather than any single payload.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::stream::{FuturesUnordered, StreamExt as _};
use tokio::sync::mpsc;

use crate::contract::{HostResult, HostStatus, Stream, StreamEvent, Summary};
use crate::inventory::{Defaults, Host};
use crate::render::{RenderError, Script, WireCommand};
use crate::transport::{Chunk, ExecOutcome, OUTPUT_CEILING_BYTES, Transport, TransportError};
use crate::{contract, render, transport};
use futures::future;
use sha2::Sha256;
use std::{mem, slice};
use tokio::time;
use ulid::Ulid;

/// Knobs for one fan-out.
#[derive(Debug, Clone)]
pub struct RunOptions {
    /// Most hosts operated on at once.
    pub max_concurrent: usize,
    /// How long one host's command may take; zero means unlimited.
    ///
    /// On first contact the host's capability probe runs inside this bound
    /// too, and the command gets what the probe left of it.
    pub timeout: Duration,
    /// How many times to retry a *retryable* transport failure.
    ///
    /// An authentication failure is never retried, however high this is.
    pub retries: u32,
    /// How long to wait before the first retry; doubled each attempt.
    pub retry_backoff: Duration,
    /// The token that makes this fan-out's payloads killable.
    ///
    /// `Some` — which is what [`Default`] gives — renders every payload under
    /// [`Script::supervised`], so a `--timeout` or a Ctrl-C can stop the remote
    /// process instead of merely stopping the client from listening to it.
    /// Dropping an SSH channel does not signal anything, and for a long time
    /// this fan-out reported `cancelled` over commands that ran to completion.
    ///
    /// `None` renders exactly as before. It is for a caller that has a reason
    /// to leave the payload as the shell's own process — the wrapper costs one
    /// extra `sh` per host, and a caller measuring that is entitled to it.
    pub supervision: Option<String>,
    /// Maximum output retained across all hosts in the returned response.
    ///
    /// Per-stream transport retention and streamed line fragments have their
    /// own bounds. This budget prevents a large fan-out from multiplying those
    /// limits without end; allocation follows the canonical host order.
    pub aggregate_output_bytes: usize,
}

impl RunOptions {
    /// The options a face uses when nothing overrode them.
    ///
    /// Every face built this by hand from the same two configuration fields,
    /// which is three chances to read a different one — and one of them did:
    /// `wake`'s relay hop wants the *connect* timeout, because it is waiting
    /// for a machine that is by definition not up yet, while a command wants
    /// the command timeout. Naming both here makes the choice visible instead
    /// of leaving it to whichever line was copied.
    #[must_use]
    pub fn for_commands(defaults: &Defaults) -> Self {
        Self {
            max_concurrent: defaults.max_concurrent,
            timeout: defaults.command_timeout,
            ..Self::default()
        }
    }

    /// The options for a fan-out that is waiting for a host to come up, rather
    /// than waiting for it to finish something.
    #[must_use]
    pub fn for_contact(defaults: &Defaults) -> Self {
        Self {
            max_concurrent: defaults.max_concurrent,
            timeout: defaults.connect_timeout,
            ..Self::default()
        }
    }
}

/// A fresh supervision token.
///
/// A ULID rather than a counter: two clients of one account on one host share
/// that account's supervision directory and must not pick the same marker
/// path, and the token is what keeps them apart. It is not a secret — it
/// travels in the target's argv — and other accounts are kept out by the
/// per-account directory, not by the token. Its alphabet is Crockford
/// base32, which is inside what [`crate::render::supervision_path`] accepts.
#[must_use]
pub fn mint_supervision_token() -> String {
    Ulid::generate().to_string()
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            max_concurrent: 16,
            timeout: Duration::ZERO,
            retries: 0,
            retry_backoff: Duration::from_millis(250),
            supervision: Some(mint_supervision_token()),
            aggregate_output_bytes: DEFAULT_AGGREGATE_OUTPUT_BYTES,
        }
    }
}

/// Errors that stop a fan-out before it starts.
///
/// Anything that happens *per host* is a [`HostResult`], not an error — that
/// asymmetry is deliberate, and it is what makes partial failure first class.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ExecError {
    /// The command could not be rendered.
    #[error(transparent)]
    Render(#[from] RenderError),
    /// The host set resolved to no hosts.
    ///
    /// Nothing was executed; this is a usage error rather than a quiet success.
    #[error("no hosts matched")]
    NoHosts,
    /// The host set is larger than the configured blast-radius cap.
    #[error(
        "{count} hosts exceeds the configured limit of {cap}; lower the host set or raise limits.max_hosts_per_op"
    )]
    TooManyHosts {
        /// How many hosts the expression resolved to.
        count: usize,
        /// The configured cap.
        cap: usize,
    },
}

/// Delivery facts for a streamed run.
///
/// A caller that drops or stops draining its event receiver does not cancel the
/// remote command. The command remains under the supervision policy, while
/// this value records that its observation channel could not carry everything.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamStats {
    /// Whether the event receiver was closed or its bounded queue filled.
    pub observer_lost: bool,
    /// Events rejected after the observer became unable to keep up.
    pub events_dropped: usize,
    /// Whether the aggregate result budget shortened one or more host results.
    pub output_truncated: bool,
}

#[derive(Clone)]
struct EventSink {
    sender: mpsc::Sender<StreamEvent>,
    send_lock: Arc<Mutex<()>>,
    observer_lost: Arc<AtomicBool>,
    events_dropped: Arc<AtomicUsize>,
}

impl EventSink {
    fn new(sender: mpsc::Sender<StreamEvent>) -> Self {
        Self {
            sender,
            send_lock: Arc::new(Mutex::new(())),
            observer_lost: Arc::new(AtomicBool::new(false)),
            events_dropped: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn dropped(&self) {
        self.observer_lost.store(true, Ordering::Release);
        self.events_dropped.fetch_add(1, Ordering::Relaxed);
    }

    /// Queues a non-terminal event while leaving one slot for the summary.
    fn send(&self, event: StreamEvent) {
        let Ok(_guard) = self.send_lock.lock() else {
            self.dropped();
            return;
        };
        if self.observer_lost.load(Ordering::Acquire) {
            self.events_dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        // A terminal summary must remain deliverable even when the caller only
        // gave us a one-element queue. Reserve one slot for it instead of
        // allowing a line or HostDone event to occupy the whole queue.
        if self.sender.capacity() <= 1 {
            self.dropped();
            return;
        }
        match self.sender.try_send(event) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_) | mpsc::error::TrySendError::Closed(_)) => {
                self.dropped();
            }
        }
    }

    /// Queues the terminal summary without applying the reserved-slot rule.
    fn send_terminal(&self, event: StreamEvent) {
        let Ok(_guard) = self.send_lock.lock() else {
            self.dropped();
            return;
        };
        match self.sender.try_send(event) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_) | mpsc::error::TrySendError::Closed(_)) => {
                self.dropped();
            }
        }
    }

    fn stats(&self) -> StreamStats {
        StreamStats {
            observer_lost: self.observer_lost.load(Ordering::Acquire),
            events_dropped: self.events_dropped.load(Ordering::Relaxed),
            output_truncated: false,
        }
    }
}

/// How long a signalled payload has to exit before it is killed outright.
///
/// The same grace the job engine gives a cancel, for the same reason: a
/// payload that installed a handler should get to use it, and a caller who has
/// already stopped waiting should not wait much longer.
pub const DEFAULT_KILL_GRACE: Duration = Duration::from_secs(3);

/// Default aggregate output budget for one fan-out response.
pub const DEFAULT_AGGREGATE_OUTPUT_BYTES: usize = contract::AGGREGATE_OUTPUT_CEILING_BYTES;

const HOST_OUTPUT_CEILING_BYTES: usize = OUTPUT_CEILING_BYTES.saturating_mul(2);

/// Admission state for output retained by one fan-out.
///
/// `remaining` includes both unassigned budget and the unused part of active
/// host reservations. A completed result consumes its actual retained bytes;
/// only that result's unused reservation returns to the pool. This makes the
/// sum of completed output and every active reader's allowance a hard bound.
struct OutputBudget {
    state: Mutex<OutputBudgetState>,
}

struct OutputBudgetState {
    remaining: usize,
    /// Finished reservations waiting for earlier hosts to finish. Releasing
    /// in this order makes a later host's allowance independent of completion
    /// timing while still admitting work incrementally.
    pending: BTreeMap<usize, (usize, usize)>,
    frontier: usize,
}

impl OutputBudget {
    fn new(max_bytes: usize) -> Self {
        Self {
            state: Mutex::new(OutputBudgetState {
                remaining: max_bytes,
                pending: BTreeMap::new(),
                frontier: 0,
            }),
        }
    }

    fn reserve(self: &Arc<Self>, index: usize) -> OutputLease {
        let reserved = match self.state.lock() {
            Ok(mut state) => {
                let reserved = state.remaining.min(HOST_OUTPUT_CEILING_BYTES);
                state.remaining -= reserved;
                reserved
            }
            Err(_) => 0,
        };
        OutputLease {
            budget: Arc::clone(self),
            index,
            reserved,
            finished: false,
        }
    }

    fn complete(&self, index: usize, reserved: usize, retained: usize) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state
            .pending
            .insert(index, (reserved, retained.min(reserved)));
        loop {
            let frontier = state.frontier;
            let Some((reserved, retained)) = state.pending.remove(&frontier) else {
                break;
            };
            let unused = reserved.saturating_sub(retained);
            state.remaining = state.remaining.saturating_add(unused);
            state.frontier = frontier + 1;
        }
    }

    fn has_remaining(&self) -> bool {
        self.state.lock().is_ok_and(|state| state.remaining > 0)
    }
}

struct OutputLease {
    budget: Arc<OutputBudget>,
    index: usize,
    reserved: usize,
    finished: bool,
}

impl OutputLease {
    fn finish(mut self, retained: usize) {
        self.budget.complete(self.index, self.reserved, retained);
        self.finished = true;
    }
}

impl Drop for OutputLease {
    fn drop(&mut self) {
        if !self.finished {
            self.budget.complete(self.index, self.reserved, 0);
        }
    }
}

struct HostRun {
    result: HostResult,
    output_truncated: bool,
    /// The supervision wrapper refused before the payload started, so
    /// its stdout was the refusal line and not the payload's output.
    supervision_refused: bool,
}

/// The script as it will actually be sent: wrapped so it can be stopped, when
/// the caller asked for that.
///
/// A copy rather than a mutation, because the caller's `Script` is theirs and
/// is often reused across fan-outs.
fn supervised(script: &Script, options: &RunOptions) -> Script {
    match &options.supervision {
        Some(token) => script.clone().supervised(token.clone()),
        None => script.clone(),
    }
}

/// Keeps aliases of one physical target from sharing controller state.
fn host_supervision_token(token: &str, host: &Host) -> String {
    use sha2::Digest as _;
    use std::fmt::Write as _;

    let mut digest = Sha256::new();
    digest.update(b"spacedeck-run-alias-v1\0");
    digest.update(token.as_bytes());
    digest.update([0]);
    digest.update(host.name.as_bytes());
    let mut scoped = String::with_capacity(64);
    for byte in digest.finalize() {
        let _ = write!(scoped, "{byte:02x}");
    }
    scoped
}

fn supervised_for_host(script: &Script, options: &RunOptions, host: &Host) -> Script {
    match row_supervision_token(options, host) {
        Some(token) => script.clone().supervised(token),
        None => script.clone(),
    }
}

/// The token one host's supervised launch runs under, or `None` unsupervised.
///
/// The same token the wrapper prints in its refusal line, which is how a row
/// tells its own wrapper's refusal from a payload's output.
fn row_supervision_token(options: &RunOptions, host: &Host) -> Option<String> {
    match &options.supervision {
        Some(token) if render::supervision_path(token).is_some() => {
            Some(host_supervision_token(token, host))
        }
        // Hashing must not turn a malformed caller token into an accepted request.
        Some(token) => Some(token.clone()),
        None => None,
    }
}

/// Stops whatever this fan-out started on these hosts.
///
/// The counterpart to [`RunOptions::supervision`]: the operation token and
/// host alias identify each launch-owned controller. Best effort per host;
/// missing confirmation does not prove that an unreachable payload stopped.
///
/// Returns the hosts where something was actually killed, which is what lets
/// the caller say "signalled" instead of guessing.
///
/// The kill runs on its own short deadline, which covers a cold host's
/// capability probe as well as the kill itself. The reason the caller is here
/// at all is that something is not answering in time, and a cancel that waits
/// for the same silent host is a cancel nobody sees.
pub async fn cancel_supervised(
    transport: &dyn Transport,
    hosts: &[Host],
    token: &str,
    grace: Duration,
) -> Vec<String> {
    /// Long enough for a reachable host to kill a process group and answer;
    /// short enough that a fleet of dead hosts does not hold the terminal.
    const KILL_TIMEOUT: Duration = Duration::from_secs(10);

    cancel_supervised_within(transport, hosts, token, grace, KILL_TIMEOUT).await
}

/// [`cancel_supervised`] with its per-host deadline supplied, so a test can
/// hold a host past it without waiting the real ten seconds.
async fn cancel_supervised_within(
    transport: &dyn Transport,
    hosts: &[Host],
    token: &str,
    grace: Duration,
    kill_timeout: Duration,
) -> Vec<String> {
    if render::supervision_path(token).is_none() {
        return Vec::new();
    }
    let grace_secs = u32::try_from(grace.as_secs()).unwrap_or(u32::MAX).max(1);
    let fallback = WireCommand::default();
    let killed = future::join_all(hosts.iter().map(|host| {
        let fallback = &fallback;
        async move {
            let token = host_supervision_token(token, host);
            let script = Script::from_body(render::kill_script(&token, grace_secs)?);
            // One deadline over the capability lookup and the kill together,
            // as `run_one_for_host` shares one between probe and command. On
            // first contact the lookup is a probe exec with no bound of its
            // own, and it used to run before the kill's deadline started: a
            // host that accepted SSH and never finished it held the cancel
            // forever. Running out of time is the unanswered outcome, `None`,
            // which the caller reports as not confirmed stopped — never as
            // stopped.
            let attempt = async {
                let wire = transport.wire_command_for(host, fallback).await.ok()?;
                let command = wire.render_script(&script).ok()?;
                transport.exec(host, &command, None).await.ok()
            };
            match time::timeout(kill_timeout.saturating_add(grace), attempt).await {
                Ok(Some(out)) if out.stdout.contains("killed=yes") => Some(host.name.clone()),
                _ => None,
            }
        }
    }))
    .await;
    killed.into_iter().flatten().collect()
}

/// Runs a command on every host, returning results in host order.
///
/// Results come back in the order the hosts were given rather than the order
/// they finished, because placement and folding both depend on that order being
/// the one the user wrote.
///
/// # Errors
///
/// Returns [`ExecError`] only for problems that prevent the fan-out entirely.
/// A host that is down produces an `unreachable` result, not an error.
pub async fn run(
    transport: &dyn Transport,
    hosts: &[Host],
    script: &Script,
    wire: &WireCommand,
    options: &RunOptions,
) -> Result<Vec<HostResult>, ExecError> {
    if hosts.is_empty() {
        return Err(ExecError::NoHosts);
    }
    let prepared = Arc::new(supervised(script, options));
    // Render once with the caller's decoder so a malformed script still fails
    // before any capability probes or host work. Each host then gets its own
    // checked decoder through `Transport::wire_command_for`.
    wire.render_script(&supervised_for_host(&prepared, options, &hosts[0]))?;
    // The channel-data half of values the script must not carry in its
    // own text, because the text becomes the target's `/proc/<pid>/cmdline`.
    let stdin = script.stdin_payload()?;
    let budget = Arc::new(OutputBudget::new(options.aggregate_output_bytes));
    let concurrency = options.max_concurrent.max(1);
    let mut running = FuturesUnordered::new();
    let mut next = 0usize;
    let mut results: Vec<Option<HostResult>> = (0..hosts.len()).map(|_| None).collect();

    let start = |index: usize, running: &mut FuturesUnordered<_>, budget: &Arc<OutputBudget>| {
        let host = &hosts[index];
        let lease = budget.reserve(index);
        let prepared = Arc::clone(&prepared);
        let wire = wire.clone();
        let stdin = stdin.clone();
        running.push(async move {
            let prepared = supervised_for_host(&prepared, options, host);
            let limit = lease.reserved;
            let host_run = run_one_for_host(
                transport,
                host,
                &prepared,
                &wire,
                options,
                None,
                stdin.as_deref(),
                limit,
            )
            .await;
            let retained = host_run.result.stdout.len() + host_run.result.stderr.len();
            lease.finish(retained);
            (index, host_run)
        });
    };

    while next < hosts.len()
        && running.len() < concurrency
        && (budget.has_remaining() || running.is_empty() || options.aggregate_output_bytes == 0)
    {
        start(next, &mut running, &budget);
        next += 1;
    }
    while let Some((index, host_run)) = running.next().await {
        results[index] = Some(host_run.result);
        while next < hosts.len()
            && running.len() < concurrency
            && (budget.has_remaining() || running.is_empty() || options.aggregate_output_bytes == 0)
        {
            start(next, &mut running, &budget);
            next += 1;
        }
    }

    debug_assert_eq!(
        results.iter().filter(|result| result.is_some()).count(),
        hosts.len()
    );
    Ok(results.into_iter().flatten().collect::<Vec<_>>())
}

/// Runs a command on every host, emitting NDJSON-shaped events as they happen.
///
/// The receiver is closed after a final [`StreamEvent::Summary`], so a consumer
/// can drain until the channel ends and know it has the whole story.
///
/// # Errors
///
/// As [`run`].
pub async fn run_streamed(
    transport: &dyn Transport,
    hosts: &[Host],
    script: &Script,
    wire: &WireCommand,
    options: &RunOptions,
    events: mpsc::Sender<StreamEvent>,
) -> Result<Vec<HostResult>, ExecError> {
    run_streamed_with_stats(transport, hosts, script, wire, options, events)
        .await
        .map(|(results, _)| results)
}

/// Runs a streamed fan-out and returns observer/backpressure facts alongside
/// the host results.
///
/// This is the explicit outcome path for adapters that need to distinguish a
/// user's cancellation from a reader that disappeared. The legacy
/// [`run_streamed`] wrapper keeps its original return type for existing faces.
///
/// # Errors
///
/// As [`run`].
pub async fn run_streamed_with_stats(
    transport: &dyn Transport,
    hosts: &[Host],
    script: &Script,
    wire: &WireCommand,
    options: &RunOptions,
    events: mpsc::Sender<StreamEvent>,
) -> Result<(Vec<HostResult>, StreamStats), ExecError> {
    if hosts.is_empty() {
        return Err(ExecError::NoHosts);
    }
    let prepared = Arc::new(supervised(script, options));
    // As in `run`, validate the caller-provided rendering before starting the
    // fan-out; actual hosts still resolve their own decoder below.
    wire.render_script(&supervised_for_host(&prepared, options, &hosts[0]))?;
    let stdin = script.stdin_payload()?;
    let event_sink = EventSink::new(events);
    let budget = Arc::new(OutputBudget::new(options.aggregate_output_bytes));
    let concurrency = options.max_concurrent.max(1);
    let mut running = FuturesUnordered::new();
    let mut next = 0usize;
    let mut results: Vec<Option<HostResult>> = (0..hosts.len()).map(|_| None).collect();
    let mut output_truncated = false;

    let start = |index: usize, running: &mut FuturesUnordered<_>, budget: &Arc<OutputBudget>| {
        let host = &hosts[index];
        let lease = budget.reserve(index);
        running.push(run_streamed_host(
            transport,
            host,
            index,
            lease,
            Arc::clone(&prepared),
            wire.clone(),
            stdin.clone(),
            event_sink.clone(),
            options,
        ));
    };

    while can_start_next(
        next,
        hosts.len(),
        running.len(),
        concurrency,
        &budget,
        options,
    ) {
        start(next, &mut running, &budget);
        next += 1;
    }
    while let Some((index, host_run, truncated)) = running.next().await {
        results[index] = Some(host_run.result);
        output_truncated |= truncated;
        while can_start_next(
            next,
            hosts.len(),
            running.len(),
            concurrency,
            &budget,
            options,
        ) {
            start(next, &mut running, &budget);
            next += 1;
        }
    }
    debug_assert_eq!(
        results.iter().filter(|result| result.is_some()).count(),
        hosts.len()
    );
    let results: Vec<_> = results.into_iter().flatten().collect();
    let stats = finish_stream(&event_sink, &results, output_truncated);
    Ok((results, stats))
}

/// Whether a streamed fan-out may start its next host now.
fn can_start_next(
    next: usize,
    host_count: usize,
    running: usize,
    concurrency: usize,
    budget: &OutputBudget,
    options: &RunOptions,
) -> bool {
    next < host_count
        && running < concurrency
        && (budget.has_remaining() || running == 0 || options.aggregate_output_bytes == 0)
}

/// Sends the terminal summary of a streamed fan-out and returns its stats.
fn finish_stream(
    event_sink: &EventSink,
    results: &[HostResult],
    output_truncated: bool,
) -> StreamStats {
    let mut stats = event_sink.stats();
    stats.output_truncated = output_truncated;
    event_sink.send_terminal(StreamEvent::summary_with_details(
        Summary::of(results),
        stats.output_truncated,
        stats.observer_lost,
        stats.events_dropped,
    ));
    stats = event_sink.stats();
    stats.output_truncated = output_truncated;
    stats
}

/// Runs one host of a streamed fan-out, turning its output into line events
/// while it runs.
#[allow(clippy::too_many_arguments)]
async fn run_streamed_host(
    transport: &dyn Transport,
    host: &Host,
    index: usize,
    lease: OutputLease,
    prepared: Arc<Script>,
    wire: WireCommand,
    stdin: Option<Vec<u8>>,
    events: EventSink,
    options: &RunOptions,
) -> (usize, HostRun, bool) {
    let prepared = supervised_for_host(&prepared, options, host);
    // Output is turned into line events *while* the command runs, by a
    // pump reading whatever the transport hands over. This used to
    // split a finished command's collected output instead, so
    // `--stream` produced nothing for an hour and then an hour of lines
    // at once — a rendering of a buffered result rather than a stream.
    //
    // A supervised row's stdout passes through `forward_chunks`, which
    // holds it back only while it could still be the wrapper's refusal
    // line, so a launch that was refused does not show that line
    // to a stream reader as output from a command that never ran.
    let (chunks, raw) = mpsc::channel(64);
    let (forward, sink) = mpsc::channel(64);
    let pump = pump_lines_with_sink(sink, &host.name, events.clone());
    let limit = lease.reserved;
    let run_and_forward = async {
        let (host_run, (held, forward)) = tokio::join!(
            run_one_for_host(
                transport,
                host,
                &prepared,
                &wire,
                options,
                Some(chunks),
                stdin.as_deref(),
                limit,
            ),
            forward_chunks(raw, forward, row_supervision_token(options, host))
        );
        if !host_run.supervision_refused {
            for chunk in held {
                let _ = forward.send(chunk).await;
            }
        }
        drop(forward);
        host_run
    };
    let (host_run, ()) = tokio::join!(run_and_forward, pump);
    events.send(StreamEvent::host_done(&host_run.result));
    let retained = host_run.result.stdout.len() + host_run.result.stderr.len();
    let output_truncated = host_run.output_truncated;
    lease.finish(retained);
    (index, host_run, output_truncated)
}

/// Turns chunks into line events until the command is done.
///
/// A chunk ends where the network split it, which is routinely mid-line, so
/// each stream keeps its own remainder. The remainder is flushed as a final
/// line when the channel closes: a command whose last write had no newline
/// still said something, and dropping it would lose the answer of every program
/// that prints a bare prompt or a progress bar.
#[cfg(test)]
async fn pump_lines(sink: mpsc::Receiver<Chunk>, host: &str, events: mpsc::Sender<StreamEvent>) {
    pump_lines_with_sink(sink, host, EventSink::new(events)).await;
}

struct LineRemainder {
    text: String,
    continuation: bool,
}

impl LineRemainder {
    fn new() -> Self {
        Self {
            text: String::new(),
            continuation: false,
        }
    }
}

/// Turns chunks into line events without allowing a single unterminated line
/// to grow without bound.
async fn pump_lines_with_sink(mut sink: mpsc::Receiver<Chunk>, host: &str, events: EventSink) {
    let mut rest = [LineRemainder::new(), LineRemainder::new()];
    let index = |stream: Stream| usize::from(stream == Stream::Stderr);

    while let Some(chunk) = sink.recv().await {
        consume_chunk(
            &mut rest[index(chunk.stream)],
            chunk.stream,
            host,
            &chunk.text,
            &events,
        );
    }

    let [stdout, stderr] = &mut rest;
    for (stream, buffer) in [(Stream::Stdout, stdout), (Stream::Stderr, stderr)] {
        if !buffer.text.is_empty() {
            let text = mem::take(&mut buffer.text);
            events.send(StreamEvent::line_fragment(
                host,
                stream,
                text,
                buffer.continuation,
                buffer.continuation,
                true,
            ));
        }
    }
}

/// Adds one transport chunk in bounded UTF-8 pieces and emits complete or
/// bounded-fragment lines.
fn consume_chunk(
    buffer: &mut LineRemainder,
    stream: Stream,
    host: &str,
    text: &str,
    events: &EventSink,
) {
    let mut pending = text;
    while !pending.is_empty() {
        if buffer.text.len() >= transport::LINE_REMAINDER_CEILING_BYTES {
            if pending.starts_with('\n') {
                // The line ended exactly at the ceiling. Keep the newline long
                // enough to establish that the retained prefix was complete.
                buffer.text.push('\n');
                pending = &pending['\n'.len_utf8()..];
                emit_complete_line(buffer, stream, host, events);
            } else {
                emit_fragment(buffer, stream, host, events);
            }
            continue;
        }

        let room = transport::LINE_REMAINDER_CEILING_BYTES - buffer.text.len();
        let count = contract::utf8_prefix_len(pending, room);
        if count == 0 {
            // `room` can be smaller than the next scalar value. Flush the
            // bounded prefix and retry the same scalar on the next iteration.
            emit_fragment(buffer, stream, host, events);
            continue;
        }
        buffer.text.push_str(&pending[..count]);
        pending = &pending[count..];

        while let Some(end) = buffer.text.find('\n') {
            let line = buffer.text[..=end]
                .trim_end_matches(['\n', '\r'])
                .to_owned();
            buffer.text.drain(..=end);
            events.send(StreamEvent::line_fragment(
                host,
                stream,
                line,
                buffer.continuation,
                false,
                false,
            ));
            buffer.continuation = false;
        }
    }
}

fn emit_fragment(buffer: &mut LineRemainder, stream: Stream, host: &str, events: &EventSink) {
    let count = contract::utf8_prefix_len(&buffer.text, transport::LINE_REMAINDER_CEILING_BYTES);
    if count == 0 {
        return;
    }
    let fragment = buffer.text[..count].to_owned();
    buffer.text.drain(..count);
    events.send(StreamEvent::line_fragment(
        host,
        stream,
        fragment,
        buffer.continuation,
        true,
        false,
    ));
    buffer.continuation = true;
}

fn emit_complete_line(buffer: &mut LineRemainder, stream: Stream, host: &str, events: &EventSink) {
    let Some(end) = buffer.text.find('\n') else {
        return;
    };
    let line = buffer.text[..=end]
        .trim_end_matches(['\n', '\r'])
        .to_owned();
    buffer.text.drain(..=end);
    events.send(StreamEvent::line_fragment(
        host,
        stream,
        line,
        buffer.continuation,
        false,
        false,
    ));
    buffer.continuation = false;
}

/// Resolves a host's decoder, renders its command, and runs it.
///
/// Direct fan-out callers do not have a capability record to pass alongside
/// the command. The transport owns that lookup so native SSH can probe once
/// and cache by resolved target, while test transports keep the supplied wire
/// command through the trait's compatibility default.
///
/// `RunOptions::timeout` is one deadline for the lookup and the first attempt
/// together. On first contact the lookup is a capability probe — an exec with
/// no bound of its own — so a host that accepted SSH and never finished it
/// held the row past the timeout the caller set, forever if it never spoke.
/// The probe now runs under the whole timeout and the command gets what is
/// left of it. A probe that does not finish in time is `unreachable`, as the
/// command timeout is, but retryable: no command was started, so a
/// second try cannot run anything twice. It is not retried here,
/// because the deadline it would be retried under has already gone. An
/// `Unreachable` retry of the command itself keeps its own full timeout, as
/// before.
#[allow(clippy::too_many_arguments)]
async fn run_one_for_host(
    transport: &dyn Transport,
    host: &Host,
    script: &Script,
    wire: &WireCommand,
    options: &RunOptions,
    chunks: Option<mpsc::Sender<Chunk>>,
    stdin: Option<&[u8]>,
    output_limit: usize,
) -> HostRun {
    let started = Instant::now();
    let (looked_up, first_limit) =
        lookup_wire_command(transport, host, wire, options, started).await;
    let wire = match looked_up {
        Ok(wire) => wire,
        Err(error) => {
            return HostRun {
                result: transport_error_result(host, &error, started),
                output_truncated: false,
                supervision_refused: false,
            };
        }
    };
    let command = match wire.render_script(script) {
        Ok(command) => command,
        Err(error) => {
            let mut result =
                HostResult::unreachable(&host.name, error.to_string(), elapsed_ms(started));
            result.status = HostStatus::Failed;
            return HostRun {
                result,
                output_truncated: false,
                supervision_refused: false,
            };
        }
    };
    run_one(
        transport,
        host,
        &command,
        options,
        first_limit,
        chunks,
        stdin,
        started,
        output_limit,
    )
    .await
}

/// Resolves the host's wire command under the run timeout and returns it
/// with what the first attempt may still spend.
async fn lookup_wire_command(
    transport: &dyn Transport,
    host: &Host,
    wire: &WireCommand,
    options: &RunOptions,
    started: Instant,
) -> (Result<WireCommand, TransportError>, Duration) {
    let probe_timed_out = || TransportError::Unreachable {
        host: host.name.clone(),
        message: format!(
            "the capability probe did not finish within the {} ms run timeout; \
             the command was not started",
            options.timeout.as_millis()
        ),
    };
    let lookup = transport.wire_command_for(host, wire);
    let looked_up = if options.timeout.is_zero() {
        lookup.await
    } else {
        time::timeout(options.timeout, lookup)
            .await
            .unwrap_or_else(|_| Err(probe_timed_out()))
    };
    // What the first attempt may still spend. Zero would read as "no bound"
    // to `attempt_once`, so a probe that used the whole timeout without
    // tripping it is reported as the probe timing out: the command was not
    // started either way.
    let first_limit = if options.timeout.is_zero() {
        Duration::ZERO
    } else {
        options.timeout.saturating_sub(started.elapsed())
    };
    let looked_up = match looked_up {
        Ok(_) if !options.timeout.is_zero() && first_limit.is_zero() => Err(probe_timed_out()),
        other => other,
    };
    (looked_up, first_limit)
}

fn transport_error_result(host: &Host, error: &TransportError, started: Instant) -> HostResult {
    let mut result = HostResult::unreachable(&host.name, error.to_string(), elapsed_ms(started));
    // The row carries the transport's own verdict on a retry, so every
    // face reads the same answer for the same host.
    result.retryable = Some(error.is_retryable());
    if matches!(
        error,
        &TransportError::ExecFailed { .. } | &TransportError::PostSpawnFailed { .. }
    ) {
        result.status = HostStatus::Failed;
    }
    result
}

/// Runs one host's command, applying the timeout and the retry policy.
///
/// `chunks`, when given, receives output as it arrives rather than at the end.
/// A retry cannot replay what a reader already saw: the only retryable error is
/// `Unreachable`, which is raised before the remote command starts.
///
/// `first_limit` is what the first attempt may spend: the share of
/// `options.timeout` the capability lookup left (`run_one_for_host`). Zero
/// means no bound, and is passed only when `options.timeout` is zero.
#[allow(clippy::too_many_arguments)]
async fn run_one(
    transport: &dyn Transport,
    host: &Host,
    command: &str,
    options: &RunOptions,
    first_limit: Duration,
    chunks: Option<mpsc::Sender<Chunk>>,
    stdin: Option<&[u8]>,
    started: Instant,
    output_limit: usize,
) -> HostRun {
    let mut backoff = options.retry_backoff;
    let mut attempt = 0;

    loop {
        let outcome = attempt_once(
            transport,
            host,
            command,
            options.timeout,
            if attempt == 0 {
                first_limit
            } else {
                options.timeout
            },
            chunks.as_ref(),
            stdin,
            output_limit / 2,
        )
        .await;
        match outcome {
            Ok(out) => return completed_host_run(out, host, options, started, output_limit),
            Err(err) => {
                if err.is_retryable() && attempt < options.retries {
                    attempt += 1;
                    time::sleep(backoff).await;
                    backoff = backoff.saturating_mul(2);
                    continue;
                }
                return failed_host_run(transport, host, options, &err, started).await;
            }
        }
    }
}

/// Builds the row of a command that ran to an outcome.
fn completed_host_run(
    mut out: ExecOutcome,
    host: &Host,
    options: &RunOptions,
    started: Instant,
    output_limit: usize,
) -> HostRun {
    // Find the wrapper's refusal before any cap below can
    // cut the last line off. A refusal is removed from stdout here,
    // so whatever preceded it (a login banner, a `cd` echo) stays
    // in the row as the output it is.
    let refusal = find_supervision_refusal(options, host, &out);
    if let Some((start, _)) = &refusal {
        out.stdout.truncate(*start);
    }
    // The transport normally enforces this while reading. Keep a
    // second boundary here for custom implementations and for old
    // backends that still return an oversized outcome.
    let output_truncated = out.cap_output(output_limit / 2);
    let mut result = HostResult::ok(
        &host.name,
        out.exit.unwrap_or(-1),
        out.stdout,
        elapsed_ms(started),
    );
    result.stderr = out.stderr;
    let mut truncation_error = None;
    if out.truncated || output_truncated {
        truncation_error = append_truncation_marker(&mut result, output_limit);
    }
    let host_truncated = cap_host_output(&mut result, output_limit);
    if out.exit.is_none() {
        mark_missing_status(&mut result, truncation_error.take());
    }
    let mut supervision_refused = false;
    if let Some((_, reason)) = refusal {
        mark_supervision_refused(&mut result, host, &reason, truncation_error);
        supervision_refused = true;
    }
    HostRun {
        result,
        output_truncated: out.truncated || output_truncated || host_truncated,
        supervision_refused,
    }
}

/// The wrapper's refusal line in a supervised row's stdout, with its start
/// offset and reason.
fn find_supervision_refusal(
    options: &RunOptions,
    host: &Host,
    out: &ExecOutcome,
) -> Option<(usize, String)> {
    match row_supervision_token(options, host) {
        Some(token) if out.exit == Some(125) => supervision_refusal(&out.stdout, &token)
            .map(|(start, reason)| (start, reason.to_owned())),
        _ => None,
    }
}

/// Appends the truncation marker to stderr, or returns it as the row's
/// error note when the share is too small to carry it.
fn append_truncation_marker(result: &mut HostResult, output_limit: usize) -> Option<String> {
    // Said in the stream a person reads, not only in a flag a
    // caller may not look at. Output that stops at a round
    // number with nothing said reads as a command that stopped.
    let marker = format!(
        "{}{} bytes and was truncated",
        contract::OUTPUT_TRUNCATION_MARKER,
        output_limit / 2
    );
    // The marker is part of the retained output, so reserve
    // its bytes before appending. Otherwise a full stderr
    // prefix would quietly exceed the transport ceiling just
    // because it was made human-readable.
    if output_limit < marker.len().saturating_add(1) {
        // A tiny share cannot carry the full explanatory
        // marker without evicting the command's useful prefix.
        // Keep the prefix and put the typed explanation in the
        // result metadata; envelopes recognize this note too.
        let truncation_error = Some(marker.clone());
        result.error.clone_from(&truncation_error);
        return truncation_error;
    }
    let reserve = marker
        .len()
        .saturating_add(1)
        .saturating_add(usize::from(!result.stderr.is_empty()));
    let allowed = output_limit.saturating_sub(reserve);
    contract::truncate_utf8(&mut result.stderr, allowed);
    if !result.stderr.is_empty() && !result.stderr.ends_with('\n') {
        result.stderr.push('\n');
    }
    result.stderr.push_str(&marker);
    result.stderr.push('\n');
    None
}

/// Cuts the row's combined output to the host allowance; true when it did.
fn cap_host_output(result: &mut HostResult, output_limit: usize) -> bool {
    let host_truncated = result.stdout.len() + result.stderr.len() > output_limit;
    if host_truncated {
        // A very small aggregate share cannot carry the normal
        // explanatory marker. The scheduler still records the
        // typed truncation in its stream summary, while this
        // bounded result keeps its declared host allowance.
        contract::truncate_utf8(&mut result.stdout, output_limit);
        let remaining = output_limit.saturating_sub(result.stdout.len());
        contract::truncate_utf8(&mut result.stderr, remaining);
    }
    host_truncated
}

/// Marks a row whose command exited without a status.
fn mark_missing_status(result: &mut HostResult, truncation_error: Option<String>) {
    // No status usually means the process was signalled. Say so
    // rather than inventing a code.
    result.status = HostStatus::Failed;
    result.exit = None;
    let status_error = "remote command exited without a status";
    result.error = match truncation_error {
        Some(marker) => Some(format!("{marker}; {status_error}")),
        None => Some(status_error.to_owned()),
    };
}

/// Marks a row whose supervision wrapper refused to start the payload.
fn mark_supervision_refused(
    result: &mut HostResult,
    host: &Host,
    reason: &str,
    truncation_error: Option<String>,
) {
    // The wrapper refused before the payload started,
    // so this is a command that was not started —
    // `failed` with no exit and no retry, the same row
    // `ExecFailed` produces — and not a payload that exited
    // 125. The refusal line was taken out of stdout above; it
    // is restated in `error`, where every face shows it.
    let refused = format!(
        "supervision refused on {} (reason={reason}): {}; the command was not started",
        host.name,
        refusal_explanation(reason)
    );
    result.error = Some(match truncation_error {
        Some(marker) => format!("{marker}; {refused}"),
        None => refused,
    });
    result.status = HostStatus::Failed;
    result.exit = None;
    result.retryable = Some(false);
}

/// Builds the row of a command whose last attempt failed in the transport.
async fn failed_host_run(
    transport: &dyn Transport,
    host: &Host,
    options: &RunOptions,
    err: &TransportError,
    started: Instant,
) -> HostRun {
    // A timeout used to end here and nowhere else: the future was
    // dropped, the channel closed, and the remote process carried
    // on to completion while this said the host had timed out.
    // Dropping a channel signals nothing.
    let note = timeout_kill_note(transport, host, options, err).await;
    let mut result = HostResult::unreachable(
        &host.name,
        format!("{err}{}", note.unwrap_or_default()),
        elapsed_ms(started),
    );
    // Retryability is data on the row, from the transport.
    result.retryable = Some(err.is_retryable());
    if matches!(
        err,
        TransportError::ExecFailed { .. } | TransportError::PostSpawnFailed { .. }
    ) {
        // The host answered; the command is what failed to start,
        // or it started and the transport failed after —
        // reported as `failed`, never replayed.
        result.status = HostStatus::Failed;
    }
    HostRun {
        result,
        output_truncated: false,
        supervision_refused: false,
    }
}

/// Kills a timed-out supervised command's process group and says whether
/// that was confirmed.
async fn timeout_kill_note(
    transport: &dyn Transport,
    host: &Host,
    options: &RunOptions,
    err: &TransportError,
) -> Option<&'static str> {
    if matches!(err, TransportError::TimedOut { .. })
        && let Some(token) = &options.supervision
    {
        let killed =
            cancel_supervised(transport, slice::from_ref(host), token, DEFAULT_KILL_GRACE).await;
        return Some(if killed.is_empty() {
            // Said, rather than assumed either way. The payload
            // may have finished in the meantime, or the host may
            // be too far gone to answer a second connection.
            "; the remote process could not be confirmed killed"
        } else {
            "; the remote process group was killed"
        });
    }
    None
}

/// One exec under `limit`, reported as having exceeded `timeout`.
///
/// The two differ only for a first attempt that shares the run timeout with
/// a capability probe: it is abandoned when the remainder runs out, and the
/// row names the timeout the caller set, which is the one that was exceeded.
#[allow(clippy::too_many_arguments)]
async fn attempt_once(
    transport: &dyn Transport,
    host: &Host,
    command: &str,
    timeout: Duration,
    limit: Duration,
    chunks: Option<&mpsc::Sender<Chunk>>,
    stdin: Option<&[u8]>,
    output_limit: usize,
) -> Result<ExecOutcome, TransportError> {
    let attempt = async {
        match chunks {
            Some(sink) => {
                transport
                    .exec_streaming_with_limit(host, command, stdin, sink.clone(), output_limit)
                    .await
            }
            None => {
                transport
                    .exec_with_limit(host, command, stdin, output_limit)
                    .await
            }
        }
    };
    if limit.is_zero() {
        return attempt.await;
    }
    match time::timeout(limit, attempt).await {
        Ok(result) => result,
        Err(_) => Err(TransportError::TimedOut {
            host: host.name.clone(),
            timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
        }),
    }
}

/// The start of the supervision wrapper's refusal line for one row.
///
/// The wrapper prints `control=unsupported token=<token> reason=<why>`, with
/// the row's own per-host token. The token is not a secret — it is in the
/// script and in the target's argv — but a payload does not print it by
/// accident, so the line tells this row's wrapper apart from a payload that
/// printed refusal-shaped text and exited 125.
fn refusal_prefix(token: &str) -> String {
    format!("control=unsupported token={token} reason=")
}

/// The longest refusal line, newline included, that is recognised or held back.
///
/// A refusal line is the prefix, a reason word and at most one path, so a
/// `PATH_MAX` path fits with room to spare; past this, a line is a payload's
/// output, and delaying it further would be withholding it. The same bound
/// applies to recognition in [`supervision_refusal`] and to the hold-back in
/// [`forward_chunks`], so a line is never held back and then delivered as a
/// refusal's leftovers, nor recognised after it was already streamed.
const REFUSAL_HOLD_BYTES: usize = 8 * 1024;

/// The byte offset where the last line of `stdout` starts: the whole text
/// after the last newline that is not its final character.
fn last_line_start(stdout: &str) -> usize {
    let body = stdout.strip_suffix('\n').unwrap_or(stdout);
    body.rfind('\n').map_or(0, |at| at + 1)
}

/// Whether `line`, one line of stdout with at most a trailing newline, could
/// still turn out to be the row's refusal line once more output arrives.
fn could_still_be_refusal(line: &str, prefix: &str) -> bool {
    if line.len() > REFUSAL_HOLD_BYTES {
        return false;
    }
    if prefix.starts_with(line) {
        return true;
    }
    line.strip_prefix(prefix)
        .is_some_and(|rest| rest.find('\n').is_none_or(|end| end + 1 == rest.len()))
}

/// Forwards a row's chunks to its line pump, holding back the last stdout
/// line while it could still be the row's refusal line.
///
/// The wrapper's refusal is the last thing it prints, and a login banner or a
/// `cd` echo may come before it, so the hold is on the trailing line rather
/// than on the start of stdout: everything before the last line is forwarded
/// at once, and the last line is held only while it matches the refusal's own
/// words with this row's token. A line that stops matching, or is followed by
/// more output, is forwarded in order. Stderr is never held: the two streams
/// have separate remainders anyway. What is still held when the transport
/// closes is returned with the sender, for the caller to deliver unless the
/// row turned out to be a refusal — in which case the held text is exactly
/// the refusal line, because recognition uses the same line and bound.
async fn forward_chunks(
    mut raw: mpsc::Receiver<Chunk>,
    forward: mpsc::Sender<Chunk>,
    token: Option<String>,
) -> (Vec<Chunk>, mpsc::Sender<Chunk>) {
    let Some(prefix) = token.as_deref().map(refusal_prefix) else {
        while let Some(chunk) = raw.recv().await {
            let _ = forward.send(chunk).await;
        }
        return (Vec::new(), forward);
    };
    let mut held = String::new();
    while let Some(chunk) = raw.recv().await {
        if chunk.stream != Stream::Stdout {
            let _ = forward.send(chunk).await;
            continue;
        }
        held.push_str(&chunk.text);
        let start = last_line_start(&held);
        let keep_from = if could_still_be_refusal(&held[start..], &prefix) {
            start
        } else {
            held.len()
        };
        if keep_from > 0 {
            let rest = held.split_off(keep_from);
            let text = mem::replace(&mut held, rest);
            let _ = forward
                .send(Chunk {
                    stream: Stream::Stdout,
                    text,
                })
                .await;
        }
    }
    let held = if held.is_empty() {
        Vec::new()
    } else {
        vec![Chunk {
            stream: Stream::Stdout,
            text: held,
        }]
    };
    (held, forward)
}

/// Where the row's refusal line starts in `stdout`, and its reason, when the
/// last line of `stdout` is the wrapper's refusal line carrying `token`.
///
/// The wrapper prints the line and exits 125 before the payload starts, so it
/// is the last stdout of a refused row; what comes before it is not the
/// wrapper's (a login-shell banner, a `cd` echoing a `CDPATH` match) and stays
/// the row's output. The caller also requires exit 125. A payload that prints
/// refusal-shaped text without this row's token is a payload that ran.
fn supervision_refusal<'a>(stdout: &'a str, token: &str) -> Option<(usize, &'a str)> {
    if !stdout.ends_with('\n') {
        return None;
    }
    let start = last_line_start(stdout);
    let line = &stdout[start..];
    if line.len() > REFUSAL_HOLD_BYTES {
        return None;
    }
    line.strip_suffix('\n')?
        .strip_prefix(&refusal_prefix(token))
        .filter(|reason| !reason.is_empty())
        .map(|reason| (start, reason))
}

/// What a refusal reason means, for the person reading the row.
fn refusal_explanation(reason: &str) -> &'static str {
    match reason.split(' ').next().unwrap_or_default() {
        "no_setsid" => "the target has no `setsid`, which a supervised run needs",
        "no_uid" => "`id -u` on the target did not print a numeric uid",
        "unsafe_parent" => {
            "the target's temporary directory is other-writable and not sticky, so no supervision directory in it can be kept private"
        }
        "account_directory" => {
            "no private per-account supervision directory could be created or proved on the target"
        }
        "marker_exists" => "a supervision marker for this run's token already exists on the target",
        _ => "the target refused supervision",
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::contract;
    use crate::contract::ExitCode;
    use crate::transport::{BoxFuture, Chunk, ExecOutcome, LocalTransport};
    use std::fs::Permissions;
    use std::sync::atomic;
    use std::time::SystemTime;
    use std::{fs, future, process, thread, time as std_time};
    use tokio::sync::oneshot;
    use tokio::{sync, time};

    #[test]
    fn poisoned_event_sink_reports_observer_loss_without_sending() {
        let (sender, mut receiver) = mpsc::channel(4);
        let sink = EventSink::new(sender);
        let lock = Arc::clone(&sink.send_lock);
        let poisoned = thread::spawn(move || {
            let _guard = lock.lock().expect("fresh event lock");
            panic!("poison event lock");
        })
        .join();
        assert!(poisoned.is_err());

        let summary = StreamEvent::summary(Summary::default());
        sink.send(summary.clone());
        sink.send_terminal(summary);

        assert!(receiver.try_recv().is_err());
        let stats = sink.stats();
        assert!(stats.observer_lost);
        assert_eq!(stats.events_dropped, 2);
    }

    #[test]
    fn poisoned_output_budget_grants_no_capacity_and_lease_cleanup_is_safe() {
        let budget = Arc::new(OutputBudget::new(32));
        let lock_budget = Arc::clone(&budget);
        let poisoned = thread::spawn(move || {
            let _guard = lock_budget.state.lock().expect("fresh budget lock");
            panic!("poison output budget");
        })
        .join();
        assert!(poisoned.is_err());

        let lease = budget.reserve(0);
        assert_eq!(lease.reserved, 0);
        assert!(!budget.has_remaining());
        lease.finish(32);
        drop(budget.reserve(1));
        assert!(!budget.has_remaining());
    }

    #[test]
    fn dropping_reserved_lease_after_poison_does_not_restore_guessed_capacity() {
        let budget = Arc::new(OutputBudget::new(32));
        let lease = budget.reserve(0);
        assert_eq!(lease.reserved, 32);
        let lock_budget = Arc::clone(&budget);
        let poisoned = thread::spawn(move || {
            let _guard = lock_budget.state.lock().expect("fresh budget lock");
            panic!("poison output budget");
        })
        .join();
        assert!(poisoned.is_err());

        drop(lease);
        assert_eq!(budget.reserve(1).reserved, 0);
        assert!(!budget.has_remaining());
    }

    fn hosts(names: &[&str]) -> Vec<Host> {
        names
            .iter()
            .map(|n| Host {
                name: (*n).to_owned(),
                addr: (*n).to_owned(),
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 1,
                slots_explicit: false,
                strict_gpu: false,
                strict_runner: false,
                path: None,
                state_root: None,
                mac: None,
                reserve: None,
                window: None,
                identity: None,
            })
            .collect()
    }

    /// A transport that emits one line, then waits to be let go.
    ///
    /// The point of the wait is that the test can check what a reader has seen
    /// *while the command is still running* — which is the whole claim
    /// `--stream` makes and the one the old implementation could not keep,
    /// because it split a finished command's collected output.
    struct Trickle {
        release: sync::Mutex<Option<oneshot::Receiver<()>>>,
    }

    impl Transport for Trickle {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async {
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "first\nsecond\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }

        fn exec_streaming<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
            chunks: mpsc::Sender<Chunk>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                let _ = chunks
                    .send(Chunk {
                        stream: Stream::Stdout,
                        text: "first\n".to_owned(),
                    })
                    .await;
                if let Some(release) = self.release.lock().await.take() {
                    let _ = release.await;
                }
                let _ = chunks
                    .send(Chunk {
                        stream: Stream::Stdout,
                        text: "second\n".to_owned(),
                    })
                    .await;
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "first\nsecond\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn a_stream_delivers_lines_before_the_command_finishes() {
        let (release, wait) = oneshot::channel();
        let transport = Trickle {
            release: sync::Mutex::new(Some(wait)),
        };
        let hs = hosts(&["here"]);
        let (events, mut sink) = mpsc::channel(16);

        let script = Script::new(["true"]);
        let wire = WireCommand::default();
        let options = RunOptions::default();
        let mut run = std::pin::pin!(run_streamed(
            &transport, &hs, &script, &wire, &options, events,
        ));

        // The first line has to be readable while the command is still going.
        // Driving both here rather than awaiting the run: if it finished first
        // this test would be asserting nothing, so that outcome is the failure.
        let first = tokio::select! {
            event = sink.recv() => event.expect("the event channel must stay open"),
            _ = &mut run => panic!("the command finished before a single line arrived"),
        };
        match first {
            StreamEvent::Line { text, .. } => assert_eq!(text, "first"),
            other => panic!("expected a line, got {other:?}"),
        }

        let _ = release.send(());
        let results = run.await.unwrap();
        assert_eq!(results.len(), 1);
    }

    /// Drives the pump with a fixed chunk list and collects the lines it made.
    async fn pumped(chunks: &[(Stream, &str)]) -> Vec<(Stream, String)> {
        let (tx, rx) = mpsc::channel(16);
        let (events, mut sink) = mpsc::channel(16);
        for (stream, text) in chunks {
            tx.send(Chunk {
                stream: *stream,
                text: (*text).to_owned(),
            })
            .await
            .unwrap();
        }
        drop(tx);
        pump_lines(rx, "here", events).await;

        let mut out = Vec::new();
        while let Ok(event) = sink.try_recv() {
            if let StreamEvent::Line { stream, text, .. } = event {
                out.push((stream, text));
            }
        }
        out
    }

    #[tokio::test]
    async fn a_line_split_across_chunks_arrives_as_one_line() {
        // A chunk ends where the network split it, which is routinely mid-line.
        let lines = pumped(&[(Stream::Stdout, "epoch "), (Stream::Stdout, "3\nepoch 4\n")]).await;
        assert_eq!(
            lines,
            vec![
                (Stream::Stdout, "epoch 3".to_owned()),
                (Stream::Stdout, "epoch 4".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn a_last_line_without_a_newline_is_still_said() {
        // Every program that prints a prompt or a progress bar ends this way,
        // and dropping the remainder would lose its whole answer.
        let lines = pumped(&[(Stream::Stdout, "done: 41%")]).await;
        assert_eq!(lines, vec![(Stream::Stdout, "done: 41%".to_owned())]);
    }

    #[tokio::test]
    async fn the_two_streams_do_not_share_a_remainder() {
        // Interleaved chunks with one buffer produced `outwarning` — two
        // programs' words spliced into a line neither of them printed.
        let lines = pumped(&[
            (Stream::Stdout, "out"),
            (Stream::Stderr, "warning"),
            (Stream::Stdout, "put\n"),
            (Stream::Stderr, "!\n"),
        ])
        .await;
        assert_eq!(
            lines,
            vec![
                (Stream::Stdout, "output".to_owned()),
                (Stream::Stderr, "warning!".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn every_host_produces_a_result_in_host_order() {
        let t = LocalTransport::new();
        let hs = hosts(&["a", "b", "c"]);
        let results = run(
            &t,
            &hs,
            &Script::new(["printf", "%s", "same"]),
            &WireCommand::default(),
            &RunOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            results.iter().map(|r| r.host.as_str()).collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
    }

    #[tokio::test]
    async fn a_timeout_kills_the_remote_process_instead_of_only_giving_up_on_it() {
        // The defect this closes, in one test. `--timeout` dropped the client's
        // future, which closes the SSH channel and signals nothing: the payload
        // ran to completion while the fan-out reported a timeout. Here the
        // payload writes a file *after* the timeout has passed, and the
        // assertion is that the file never appears.
        let marker = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-timeout-marker-{}", process::id()));
        let _ = fs::remove_file(&marker);

        let t = LocalTransport::new();
        let hs = hosts(&["a"]);
        let options = RunOptions {
            timeout: Duration::from_millis(300),
            ..RunOptions::default()
        };
        let results = run(
            &t,
            &hs,
            &Script::new(["sh", "-c", &format!("sleep 4; : > {}", marker.display())]),
            &WireCommand::default(),
            &options,
        )
        .await
        .unwrap();

        assert_eq!(results[0].status, HostStatus::Unreachable);
        let error = results[0].error.clone().unwrap_or_default();
        assert!(error.contains("killed"), "{error}");

        // Past the payload's own sleep: if the kill had not landed, the marker
        // would be here by now.
        time::sleep(Duration::from_secs(6)).await;
        assert!(
            !marker.exists(),
            "the payload outlived the timeout that claimed to have stopped it"
        );
    }

    /// A transport whose capability lookup takes `probe` (forever when
    /// `None`), and whose command then takes `command` and succeeds: native
    /// SSH on first contact with a host that accepted the connection.
    struct SlowProbe {
        probe: Option<Duration>,
        command: Duration,
    }

    impl Transport for SlowProbe {
        fn wire_command_for<'a>(
            &'a self,
            _host: &'a Host,
            wire: &'a WireCommand,
        ) -> BoxFuture<'a, Result<WireCommand, TransportError>> {
            Box::pin(async move {
                match self.probe {
                    Some(probe) => time::sleep(probe).await,
                    None => future::pending::<()>().await,
                }
                Ok(wire.clone())
            })
        }

        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                time::sleep(self.command).await;
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "ran".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    async fn run_bounded(transport: &SlowProbe, timeout: Duration) -> HostResult {
        let options = RunOptions {
            timeout,
            supervision: None,
            ..RunOptions::default()
        };
        let results = time::timeout(
            Duration::from_secs(5),
            run(
                transport,
                &hosts(&["cold"]),
                &Script::new(["true"]),
                &WireCommand::default(),
                &options,
            ),
        )
        .await
        .expect("the run timeout must bound the capability probe too")
        .unwrap();
        results.into_iter().next().unwrap()
    }

    #[tokio::test]
    async fn a_capability_probe_that_never_finishes_is_bounded_by_the_run_timeout() {
        // First contact probes the host before the command, and that probe
        // ran outside `RunOptions::timeout`: a host that accepted SSH and
        // never finished it held the run forever, whatever the timeout said.
        let transport = SlowProbe {
            probe: None,
            command: Duration::ZERO,
        };
        let row = run_bounded(&transport, Duration::from_millis(100)).await;
        assert_eq!(row.status, HostStatus::Unreachable, "{row:?}");
        // No command started, so a retry cannot run anything twice.
        assert_eq!(row.retryable, Some(true), "{row:?}");
        let error = row.error.unwrap_or_default();
        assert!(error.contains("capability probe"), "{error}");
        assert!(error.contains("100 ms"), "{error}");
        assert!(error.contains("not started"), "{error}");
    }

    #[tokio::test]
    async fn the_probe_and_the_command_share_one_run_timeout() {
        // Each alone fits in 400 ms, together they do not. The command gets
        // what the probe left, so the row is the command timeout's: not
        // retryable, because the command may be running, and naming
        // the timeout the caller set rather than the remainder.
        let transport = SlowProbe {
            probe: Some(Duration::from_millis(250)),
            command: Duration::from_millis(250),
        };
        let row = run_bounded(&transport, Duration::from_millis(400)).await;
        assert_eq!(row.status, HostStatus::Unreachable, "{row:?}");
        assert_eq!(row.retryable, Some(false), "{row:?}");
        let error = row.error.unwrap_or_default();
        assert!(error.contains("exceeded its 400 ms timeout"), "{error}");

        // And with room for both, the command runs as it always did.
        let row = run_bounded(&transport, Duration::from_secs(3)).await;
        assert_eq!(row.status, HostStatus::Ok, "{row:?}");
        assert_eq!(row.stdout, "ran");
    }

    #[tokio::test]
    async fn a_cancel_whose_capability_probe_never_finishes_is_bounded_and_unconfirmed() {
        // The cancel awaited the probe before its own kill deadline started,
        // so a host that accepted SSH and never finished the probe held the
        // cancellation forever: the one path meant for a host that is not
        // answering waited on that host without a bound.
        let transport = SlowProbe {
            probe: None,
            command: Duration::ZERO,
        };
        let killed = time::timeout(
            Duration::from_secs(5),
            cancel_supervised_within(
                &transport,
                &hosts(&["cold"]),
                "cancel-probe-token",
                Duration::ZERO,
                Duration::from_millis(100),
            ),
        )
        .await
        .expect("the kill deadline must bound the capability probe too");
        // Unanswered is not stopped: the caller reports it as unconfirmed.
        assert!(killed.is_empty(), "{killed:?}");
    }

    #[tokio::test]
    async fn an_unsupervised_run_renders_exactly_what_it_used_to() {
        // The wrapper is opt-out, and opting out has to leave the wire alone:
        // this is what a caller measuring the extra `sh` per host relies on.
        let script = Script::new(["echo", "hello"]);
        let bare = RunOptions {
            supervision: None,
            ..RunOptions::default()
        };
        assert_eq!(
            supervised(&script, &bare).render().unwrap(),
            script.render().unwrap()
        );
        let watched = RunOptions::default();
        assert!(
            supervised(&script, &watched)
                .render()
                .unwrap()
                .contains("setsid")
        );
    }

    #[tokio::test]
    async fn a_long_valid_operation_token_keeps_target_paths_bounded() {
        let options = RunOptions {
            supervision: Some("x".repeat(200)),
            timeout: Duration::from_secs(3),
            ..RunOptions::default()
        };
        let results = run(
            &LocalTransport::new(),
            &hosts(&["long-token"]),
            &Script::new(["printf", "%s", "ok"]),
            &WireCommand::default(),
            &options,
        )
        .await
        .unwrap();
        assert_eq!(results[0].status, HostStatus::Ok, "{results:?}");
        assert_eq!(results[0].stdout, "ok");
    }

    #[tokio::test]
    async fn one_unreachable_host_does_not_abort_the_others() {
        let t = LocalTransport::new().with_unreachable("b");
        let hs = hosts(&["a", "b", "c"]);
        let results = run(
            &t,
            &hs,
            &Script::new(["printf", "%s", "ok"]),
            &WireCommand::default(),
            &RunOptions::default(),
        )
        .await
        .unwrap();
        let summary = Summary::of(&results);
        assert_eq!(summary.ok, 2, "{results:?}");
        assert_eq!(summary.unreachable, 1);
        assert_eq!(summary.exit_code(), ExitCode::PartialFailure);
        assert_eq!(results[1].status, HostStatus::Unreachable);
    }

    /// A streaming face learns *why* a host failed from its
    /// `host_done` event, not only that it did. Without the reason the
    /// cockpit drew an unreachable host as a finished run that printed
    /// nothing.
    #[tokio::test]
    async fn a_streamed_host_done_carries_the_reason_a_host_failed() {
        let t = LocalTransport::new().with_unreachable("b");
        let (tx, mut rx) = mpsc::channel(64);
        run_streamed(
            &t,
            &hosts(&["a", "b"]),
            &Script::new(["printf", "%s", "ok"]),
            &WireCommand::default(),
            &RunOptions::default(),
            tx,
        )
        .await
        .unwrap();
        let mut done = BTreeMap::new();
        while let Some(event) = rx.recv().await {
            if let StreamEvent::HostDone {
                host,
                status,
                error,
                ..
            } = event
            {
                done.insert(host, (status, error));
            }
        }
        let (status, error) = done.get("b").cloned().unwrap();
        assert_eq!(status, HostStatus::Unreachable);
        assert!(error.is_some_and(|text| !text.is_empty()), "{done:?}");
        assert_eq!(done.get("a").cloned().unwrap(), (HostStatus::Ok, None));
    }

    /// A transport that fails with a fixed error after the command was
    /// started, and counts how many times it was asked.
    struct PostSpawnFailing(atomic::AtomicUsize);

    impl Transport for PostSpawnFailing {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            self.0.fetch_add(1, atomic::Ordering::SeqCst);
            Box::pin(async move {
                Err(TransportError::PostSpawnFailed {
                    host: host.name.clone(),
                    message: "wait failed".to_owned(),
                })
            })
        }
    }

    /// A failure after the child exists is `failed`, not `unreachable`,
    /// and `--retries` never replays it — the command may still be running.
    #[tokio::test]
    async fn a_post_spawn_failure_is_failed_and_never_retried() {
        let t = PostSpawnFailing(atomic::AtomicUsize::new(0));
        let hs = hosts(&["a"]);
        let results = run(
            &t,
            &hs,
            &Script::new(["true"]),
            &WireCommand::default(),
            &RunOptions {
                retries: 3,
                retry_backoff: Duration::from_millis(1),
                ..RunOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(results[0].status, HostStatus::Failed, "{results:?}");
        assert_eq!(results[0].exit, None);
        assert!(
            results[0]
                .error
                .as_deref()
                .is_some_and(|e| e.contains("command started but the transport failed afterwards")),
            "{results:?}"
        );
        assert_eq!(
            t.0.load(atomic::Ordering::SeqCst),
            1,
            "a post-spawn failure must not be retried"
        );
    }

    /// A transport whose command never starts: `ExecFailed`, which the
    /// transport itself classifies as not worth a retry.
    struct ExecFailing;

    impl Transport for ExecFailing {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                Err(TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "spawn failed".to_owned(),
                })
            })
        }
    }

    /// A row that did not run carries the transport's own verdict on a
    /// retry; a row that ran carries none, because its exit code is the answer.
    #[tokio::test]
    async fn rows_that_did_not_run_carry_the_transports_retry_verdict() {
        let script = Script::new(["true"]);
        let wire = WireCommand::default();
        let options = RunOptions::default();

        let t = LocalTransport::new().with_unreachable("down");
        let results = run(&t, &hosts(&["up", "down"]), &script, &wire, &options)
            .await
            .unwrap();
        assert_eq!(results[0].status, HostStatus::Ok, "{results:?}");
        assert_eq!(results[0].retryable, None, "{results:?}");
        assert_eq!(results[1].status, HostStatus::Unreachable, "{results:?}");
        assert_eq!(results[1].retryable, Some(true), "{results:?}");
        let json = serde_json::to_value(&results).unwrap();
        assert!(json[0].get("retryable").is_none(), "{json}");
        assert_eq!(json[1]["retryable"], true, "{json}");

        let t = PostSpawnFailing(atomic::AtomicUsize::new(0));
        let results = run(&t, &hosts(&["a"]), &script, &wire, &options)
            .await
            .unwrap();
        assert_eq!(results[0].status, HostStatus::Failed, "{results:?}");
        assert_eq!(results[0].retryable, Some(false), "{results:?}");

        let results = run(&ExecFailing, &hosts(&["a"]), &script, &wire, &options)
            .await
            .unwrap();
        assert_eq!(results[0].status, HostStatus::Failed, "{results:?}");
        assert_eq!(results[0].retryable, Some(false), "{results:?}");
    }

    #[tokio::test]
    async fn identical_answers_fold_to_one_row_per_distinct_output() {
        let t = LocalTransport::new();
        let hs = hosts(&["queue1", "queue2", "queue3"]);
        let results = run(
            &t,
            &hs,
            &Script::new(["uname", "-s"]),
            &WireCommand::default(),
            &RunOptions::default(),
        )
        .await
        .unwrap();
        let folds = contract::fold_results(&results);
        assert_eq!(folds.len(), 1, "{results:?}");
        assert_eq!(folds[0].label(), "queue[1-3]");
    }

    #[tokio::test]
    async fn a_refused_supervision_is_a_stated_error_and_not_a_payload_exit() {
        // A launch that refuses supervision exits 125 before the
        // payload starts. Reported as a bare remote exit 125 with no error,
        // that was indistinguishable from a payload that exited 125.
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-exec-refusal-{}-{}",
            process::id(),
            SystemTime::now()
                .duration_since(std_time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&tmp).unwrap();
        // Other-writable without the sticky bit: no directory under it can be
        // kept private, so the launch refuses.
        fs::set_permissions(&tmp, Permissions::from_mode(0o777)).unwrap();
        let ran = tmp.join("ran");
        let transport = LocalTransport::new().with_tmpdir(&tmp);
        let script = Script::new(["touch", ran.to_str().unwrap()]);
        let results = run(
            &transport,
            &hosts(&["shared"]),
            &script,
            &WireCommand::default(),
            &RunOptions::default(),
        )
        .await
        .unwrap();
        let ran_exists = ran.exists();
        let _ = fs::set_permissions(&tmp, Permissions::from_mode(0o700));
        let _ = fs::remove_dir_all(&tmp);

        assert!(!ran_exists, "the payload ran");
        let row = &results[0];
        assert_eq!(row.status, HostStatus::Failed, "{row:?}");
        assert_eq!(
            row.exit, None,
            "no payload ran, so there is no exit: {row:?}"
        );
        assert_eq!(row.retryable, Some(false), "{row:?}");
        assert!(row.stdout.is_empty(), "{row:?}");
        let error = row.error.as_deref().expect("the refusal is stated");
        assert!(error.contains("supervision refused on shared"), "{error}");
        assert!(error.contains("reason=unsafe_parent"), "{error}");
        assert!(error.contains("was not started"), "{error}");

        // Only the wrapper's refusal is read that way. A payload of an
        // unsupervised run that prints the same line and exits 125 is data.
        let results = run(
            &LocalTransport::new(),
            &hosts(&["plain"]),
            &Script::new([
                "sh",
                "-c",
                "echo control=unsupported reason=unsafe_parent; exit 125",
            ]),
            &WireCommand::default(),
            &RunOptions {
                supervision: None,
                ..RunOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(results[0].exit, Some(125), "{results:?}");
        assert_eq!(results[0].error, None, "{results:?}");
    }

    /// A transport that streams a fixed list of chunks and then reports a
    /// fixed exit, for asserting what a stream reader was shown.
    struct Canned {
        chunks: Vec<(Stream, &'static str)>,
        exit: Option<i32>,
    }

    impl Canned {
        fn outcome(&self) -> ExecOutcome {
            let join = |wanted: Stream| {
                self.chunks
                    .iter()
                    .filter(|(stream, _)| *stream == wanted)
                    .map(|(_, text)| *text)
                    .collect::<String>()
            };
            ExecOutcome {
                exit: self.exit,
                stdout: join(Stream::Stdout),
                stderr: join(Stream::Stderr),
                truncated: false,
            }
        }
    }

    impl Transport for Canned {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async { Ok(self.outcome()) })
        }

        fn exec_streaming<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
            chunks: mpsc::Sender<Chunk>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                for (stream, text) in &self.chunks {
                    let _ = chunks
                        .send(Chunk {
                            stream: *stream,
                            text: (*text).to_owned(),
                        })
                        .await;
                }
                Ok(self.outcome())
            })
        }
    }

    /// Runs `transport` streamed and supervised, returning the lines a reader
    /// saw and the rows.
    async fn streamed_lines(transport: &dyn Transport) -> (Vec<(Stream, String)>, Vec<HostResult>) {
        let (events, mut sink) = mpsc::channel(64);
        let results = run_streamed(
            transport,
            &hosts(&["here"]),
            &Script::new(["true"]),
            &WireCommand::default(),
            &canned_options(),
            events,
        )
        .await
        .unwrap();
        let mut lines = Vec::new();
        while let Ok(event) = sink.try_recv() {
            if let StreamEvent::Line { stream, text, .. } = event {
                lines.push((stream, text));
            }
        }
        (lines, results)
    }

    /// The fixed operation token the canned transports' rows run under.
    const CANNED_TOKEN: &str = "01JCANNEDTOKENCANNEDTOKEN0";

    fn canned_options() -> RunOptions {
        RunOptions {
            supervision: Some(CANNED_TOKEN.to_owned()),
            ..RunOptions::default()
        }
    }

    /// The refusal line the wrapper prints on the canned host `here`, whose
    /// per-host token is derived from [`CANNED_TOKEN`].
    fn canned_refusal(reason: &str) -> String {
        let token = host_supervision_token(CANNED_TOKEN, &hosts(&["here"])[0]);
        format!("control=unsupported token={token} reason={reason}\n")
    }

    fn leak(text: String) -> &'static str {
        Box::leak(text.into_boxed_str())
    }

    #[tokio::test]
    async fn a_refusal_after_a_login_banner_is_recognised_and_the_banner_kept() {
        // A login-shell banner or a `cd` that echoes a CDPATH match writes to
        // stdout before the wrapper runs. Recognising a refusal only when it
        // was the whole of stdout turned such a refusal into a bare exit 125.
        let refusal = canned_refusal("no_setsid");
        let (head, tail) = refusal.split_at(30);
        let chunks = vec![
            (Stream::Stdout, "Welcome to here\n/wo"),
            (Stream::Stdout, "rk\n"),
            (Stream::Stdout, leak(head.to_owned())),
            (Stream::Stdout, leak(tail.to_owned())),
        ];
        let transport = Canned {
            chunks: chunks.clone(),
            exit: Some(125),
        };
        let (lines, results) = streamed_lines(&transport).await;
        assert_eq!(
            lines,
            vec![
                (Stream::Stdout, "Welcome to here".to_owned()),
                (Stream::Stdout, "/work".to_owned()),
            ],
            "{results:?}"
        );
        for row in [
            &results[0],
            &run(
                &Canned {
                    chunks,
                    exit: Some(125),
                },
                &hosts(&["here"]),
                &Script::new(["true"]),
                &WireCommand::default(),
                &canned_options(),
            )
            .await
            .unwrap()[0],
        ] {
            assert_eq!(row.exit, None, "{row:?}");
            assert_eq!(row.status, HostStatus::Failed, "{row:?}");
            assert_eq!(row.stdout, "Welcome to here\n/work\n", "{row:?}");
            assert!(
                row.error
                    .as_deref()
                    .is_some_and(|error| error.contains("reason=no_setsid")),
                "{row:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_refusal_shaped_line_without_the_rows_token_is_a_plain_exit() {
        // A supervised payload that prints a refusal-shaped line and exits 125
        // ran; only the wrapper knows this row's token.
        let other = "control=unsupported token=someone-else reason=no_setsid\n";
        for line in ["control=unsupported reason=no_setsid\n", other] {
            let chunks = vec![(Stream::Stdout, line)];
            let transport = Canned {
                chunks: chunks.clone(),
                exit: Some(125),
            };
            let (lines, results) = streamed_lines(&transport).await;
            assert_eq!(
                lines,
                vec![(Stream::Stdout, line.trim_end().to_owned())],
                "{results:?}"
            );
            let rows = run(
                &Canned {
                    chunks,
                    exit: Some(125),
                },
                &hosts(&["here"]),
                &Script::new(["true"]),
                &WireCommand::default(),
                &canned_options(),
            )
            .await
            .unwrap();
            for row in [&results[0], &rows[0]] {
                assert_eq!(row.exit, Some(125), "{row:?}");
                assert_eq!(row.error, None, "{row:?}");
                assert_eq!(row.stdout, line, "{row:?}");
            }
        }
    }

    #[test]
    fn refusal_recognition_and_hold_back_share_one_line_bound() {
        // The bound is on the refusal line, not on all of stdout: a banner of
        // any size before it does not hide it, and a line past the bound is
        // neither held back nor recognised, so the two never disagree.
        let token = "tok";
        let line = format!("{}no_setsid\n", refusal_prefix(token));
        let stdout = format!("{}\n{line}", "b".repeat(REFUSAL_HOLD_BYTES * 2));
        assert_eq!(
            supervision_refusal(&stdout, token),
            Some((stdout.len() - line.len(), "no_setsid"))
        );
        assert!(could_still_be_refusal(&line, &refusal_prefix(token)));

        let long = format!(
            "{}{}\n",
            refusal_prefix(token),
            "x".repeat(REFUSAL_HOLD_BYTES)
        );
        assert_eq!(supervision_refusal(&long, token), None);
        assert!(!could_still_be_refusal(&long, &refusal_prefix(token)));
        // A missing final newline is not the wrapper's `printf`.
        assert_eq!(supervision_refusal(line.trim_end(), token), None);
    }

    #[tokio::test]
    async fn a_streamed_refusal_is_not_shown_as_payload_output() {
        // The refusal line used to reach the stream as a stdout line from the
        // payload, before the row was reclassified as a command that was not
        // started — so a stream reader saw output from a command that never
        // ran. The network may split the line anywhere.
        let refusal = canned_refusal("no_setsid");
        let (head, tail) = refusal.split_at(13);
        let transport = Canned {
            chunks: vec![
                (Stream::Stderr, "prologue note\n"),
                (Stream::Stdout, leak(head.to_owned())),
                (Stream::Stdout, leak(tail.to_owned())),
            ],
            exit: Some(125),
        };
        let (lines, results) = streamed_lines(&transport).await;
        assert_eq!(
            lines,
            vec![(Stream::Stderr, "prologue note".to_owned())],
            "{results:?}"
        );
        assert_eq!(results[0].exit, None, "{results:?}");
        assert!(
            results[0]
                .error
                .as_deref()
                .is_some_and(|error| error.contains("reason=no_setsid"))
        );
    }

    #[tokio::test]
    async fn held_back_stdout_that_is_not_a_refusal_is_still_streamed() {
        // Holding back is only for output that could still be the refusal.
        // Anything that turns out not to be one is delivered, in order.
        for (chunks, exit) in [
            // Refusal-shaped but the command exited 0: the payload's own words.
            (
                vec![(Stream::Stdout, leak(canned_refusal("no_setsid")))],
                Some(0),
            ),
            // Refusal-shaped, then more: a payload that ran.
            (
                vec![
                    (Stream::Stdout, leak(canned_refusal("x"))),
                    (Stream::Stdout, "more\n"),
                ],
                Some(125),
            ),
            // Refusal-shaped after a banner, then a partial line.
            (
                vec![
                    (Stream::Stdout, "banner\n"),
                    (Stream::Stdout, leak(canned_refusal("x"))),
                    (Stream::Stdout, "control="),
                ],
                Some(125),
            ),
            // A strict prefix, then the command ended.
            (vec![(Stream::Stdout, "control=")], Some(125)),
            // Diverges from the prefix.
            (
                vec![(Stream::Stdout, "contr"), (Stream::Stdout, "ol-plane up\n")],
                Some(0),
            ),
        ] {
            let expected: String = chunks.iter().map(|(_, text)| *text).collect();
            let transport = Canned { chunks, exit };
            let (lines, results) = streamed_lines(&transport).await;
            let seen = lines
                .iter()
                .map(|(_, text)| text.as_str())
                .collect::<Vec<_>>()
                .join("\n");
            assert_eq!(seen, expected.trim_end_matches('\n'), "{results:?}");
        }
    }

    #[tokio::test]
    async fn a_remote_exit_code_is_reported_per_host_and_not_as_our_own() {
        let t = LocalTransport::new();
        let hs = hosts(&["a"]);
        let results = run(
            &t,
            &hs,
            &Script::new(["sh", "-c", "exit 42"]),
            &WireCommand::default(),
            &RunOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(results[0].exit, Some(42));
        assert_eq!(results[0].status, HostStatus::Failed);
    }

    #[tokio::test]
    async fn a_command_that_overruns_its_timeout_is_abandoned() {
        let t = LocalTransport::new();
        let hs = hosts(&["a"]);
        let options = RunOptions {
            timeout: Duration::from_millis(150),
            ..RunOptions::default()
        };
        let results = run(
            &t,
            &hs,
            &Script::new(["sleep", "5"]),
            &WireCommand::default(),
            &options,
        )
        .await
        .unwrap();
        assert_eq!(results[0].status, HostStatus::Unreachable);
        assert!(results[0].error.as_deref().unwrap().contains("timeout"));
    }

    #[tokio::test]
    async fn an_empty_host_set_is_refused_before_anything_runs() {
        let t = LocalTransport::new();
        let err = run(
            &t,
            &[],
            &Script::new(["true"]),
            &WireCommand::default(),
            &RunOptions::default(),
        )
        .await
        .unwrap_err();
        assert_eq!(err, ExecError::NoHosts);
    }

    #[tokio::test]
    async fn concurrency_is_bounded_by_the_configured_limit() {
        // Ten hosts sleeping 200 ms each, two at a time, cannot finish in less
        // than five rounds.
        let t = LocalTransport::new();
        let names: Vec<String> = (1..=10).map(|n| format!("h{n}")).collect();
        let hs = hosts(&names.iter().map(String::as_str).collect::<Vec<_>>());
        let options = RunOptions {
            max_concurrent: 2,
            ..RunOptions::default()
        };
        let started = Instant::now();
        run(
            &t,
            &hs,
            &Script::new(["sleep", "0.2"]),
            &WireCommand::default(),
            &options,
        )
        .await
        .unwrap();
        assert!(
            started.elapsed() >= Duration::from_millis(900),
            "ten 200 ms commands two at a time finished in {:?}, so the limit was not applied",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn the_stream_shape_ends_with_exactly_one_summary() {
        let t = LocalTransport::new();
        let hs = hosts(&["a", "b"]);
        let (tx, mut rx) = mpsc::channel(64);
        let results = run_streamed(
            &t,
            &hs,
            &Script::new(["printf", "%s\\n", "hello"]),
            &WireCommand::default(),
            &RunOptions::default(),
            tx,
        )
        .await
        .unwrap();
        assert_eq!(results.len(), 2);

        let mut events = Vec::new();
        while let Some(e) = rx.recv().await {
            events.push(e);
        }
        let summaries = events
            .iter()
            .filter(|e| matches!(e, StreamEvent::Summary { .. }))
            .count();
        assert_eq!(summaries, 1);
        assert!(matches!(
            events.last().unwrap(),
            StreamEvent::Summary { .. }
        ));
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, StreamEvent::HostDone { .. }))
                .count(),
            2
        );
        assert!(
            events
                .iter()
                .any(|e| matches!(e, StreamEvent::Line { text, .. } if text == "hello"))
        );
    }

    /// A transport that reports output it had to cut short.
    struct Overflowing;

    impl Transport for Overflowing {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async {
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "x".repeat(16),
                    stderr: String::new(),
                    truncated: true,
                })
            })
        }
    }

    #[tokio::test]
    async fn truncated_output_says_so_where_a_person_reads() {
        // Output that stops at a ceiling with nothing said is indistinguishable
        // from a command that stopped there, which is the reason the flag is
        // not enough on its own.
        let results = run(
            &Overflowing,
            &hosts(&["one"]),
            &Script::new(["echo"]),
            &WireCommand::default(),
            &RunOptions::default(),
        )
        .await
        .unwrap();

        assert_eq!(results.len(), 1);
        assert!(
            results[0].stderr.contains("was truncated"),
            "{}",
            results[0].stderr
        );
        assert_eq!(results[0].exit, Some(0));
    }

    /// An old backend that ignores the output limit it is handed and returns
    /// a fixed outcome after `delay`, counting how many commands overlap.
    struct Unbounded {
        outcome: ExecOutcome,
        delay: Duration,
        running: AtomicUsize,
        peak: AtomicUsize,
    }

    impl Unbounded {
        fn new(stdout: &str, stderr: &str, truncated: bool) -> Self {
            Self {
                outcome: ExecOutcome {
                    exit: Some(0),
                    stdout: stdout.to_owned(),
                    stderr: stderr.to_owned(),
                    truncated,
                },
                delay: Duration::ZERO,
                running: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
            }
        }

        fn delayed(mut self, delay: Duration) -> Self {
            self.delay = delay;
            self
        }

        fn peak(&self) -> usize {
            self.peak.load(Ordering::SeqCst)
        }
    }

    impl Transport for Unbounded {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(now, Ordering::SeqCst);
                time::sleep(self.delay).await;
                self.running.fetch_sub(1, Ordering::SeqCst);
                Ok(self.outcome.clone())
            })
        }

        fn exec_with_limit<'a>(
            &'a self,
            host: &'a Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
            _max_bytes: usize,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            self.exec(host, command, stdin)
        }

        fn exec_streaming_with_limit<'a>(
            &'a self,
            host: &'a Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
            _chunks: mpsc::Sender<Chunk>,
            _max_bytes: usize,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            self.exec(host, command, stdin)
        }
    }

    fn bounded_options(aggregate: usize, concurrency: usize) -> RunOptions {
        RunOptions {
            aggregate_output_bytes: aggregate,
            max_concurrent: concurrency,
            supervision: None,
            ..RunOptions::default()
        }
    }

    /// Runs `transport` on one host under an aggregate allowance of `limit`.
    async fn unbounded_row(transport: &Unbounded, limit: usize) -> HostResult {
        let results = run(
            transport,
            &hosts(&["one"]),
            &Script::new(["true"]),
            &WireCommand::default(),
            &bounded_options(limit, 1),
        )
        .await
        .unwrap();
        results.into_iter().next().unwrap()
    }

    /// Streams `transport` on `count` hosts and returns the rows and stats.
    async fn unbounded_stream(
        transport: &Unbounded,
        count: usize,
        options: &RunOptions,
    ) -> (Vec<HostResult>, StreamStats) {
        let names: Vec<String> = (0..count).map(|n| format!("h{n}")).collect();
        let hs = hosts(&names.iter().map(String::as_str).collect::<Vec<_>>());
        let (events, mut sink) = mpsc::channel(256);
        let outcome = run_streamed_with_stats(
            transport,
            &hs,
            &Script::new(["true"]),
            &WireCommand::default(),
            options,
            events,
        )
        .await
        .unwrap();
        while sink.try_recv().is_ok() {}
        outcome
    }

    /// The marker a row whose host allowance is `limit` carries.
    fn truncation_marker(limit: usize) -> String {
        format!(
            "{}{} bytes and was truncated",
            contract::OUTPUT_TRUNCATION_MARKER,
            limit / 2
        )
    }

    #[tokio::test]
    async fn a_streamed_fan_out_runs_no_more_hosts_at_once_than_its_limit() {
        let transport = Unbounded::new("x", "", false).delayed(Duration::from_millis(30));
        let (rows, _) = unbounded_stream(
            &transport,
            3,
            &bounded_options(DEFAULT_AGGREGATE_OUTPUT_BYTES, 1),
        )
        .await;
        assert_eq!(rows.len(), 3);
        assert_eq!(transport.peak(), 1, "one host at a time was configured");
    }

    #[tokio::test]
    async fn a_streamed_fan_out_fills_its_concurrency_limit_while_budget_remains() {
        let transport = Unbounded::new("x", "", false).delayed(Duration::from_millis(100));
        let (rows, _) = unbounded_stream(
            &transport,
            3,
            &bounded_options(DEFAULT_AGGREGATE_OUTPUT_BYTES, 3),
        )
        .await;
        assert_eq!(rows.len(), 3);
        assert_eq!(transport.peak(), 3, "three hosts may run at once");
    }

    #[tokio::test]
    async fn a_streamed_host_waits_until_the_output_budget_has_room_again() {
        // The first host's reservation takes the whole 16-byte budget, so the
        // second may start only once the first is done, and must still run.
        let transport = Unbounded::new(&"x".repeat(8), &"y".repeat(8), false)
            .delayed(Duration::from_millis(30));
        let (rows, _) = unbounded_stream(&transport, 2, &bounded_options(16, 2)).await;
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(rows[0].stdout, "x".repeat(8), "{rows:?}");
        assert_eq!(
            transport.peak(),
            1,
            "the exhausted budget admits no second host"
        );
    }

    #[tokio::test]
    async fn a_streamed_host_leaves_its_unused_allowance_to_the_next() {
        // Host 0 keeps 8 of its 16 bytes, so host 1 is allowed exactly the
        // 8 left: 4 per stream.
        let transport = Unbounded::new(&"x".repeat(8), "", false);
        let (rows, _) = unbounded_stream(&transport, 2, &bounded_options(16, 1)).await;
        assert_eq!(rows[0].stdout, "x".repeat(8), "{rows:?}");
        assert_eq!(rows[1].stdout, "x".repeat(4), "{rows:?}");
    }

    /// A transport whose capability lookup blocks past the run timeout and
    /// still answers, and which counts the commands it is asked to run.
    struct OverlongProbe {
        probe: Duration,
        execs: AtomicUsize,
    }

    impl Transport for OverlongProbe {
        fn wire_command_for<'a>(
            &'a self,
            _host: &'a Host,
            wire: &'a WireCommand,
        ) -> BoxFuture<'a, Result<WireCommand, TransportError>> {
            Box::pin(async move {
                // Blocking, so the timeout around it cannot fire first.
                thread::sleep(self.probe);
                Ok(wire.clone())
            })
        }

        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            self.execs.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "ran".to_owned(),
                    ..ExecOutcome::default()
                })
            })
        }
    }

    #[tokio::test]
    async fn a_probe_that_answers_after_the_whole_timeout_does_not_start_the_command() {
        let transport = OverlongProbe {
            probe: Duration::from_millis(60),
            execs: AtomicUsize::new(0),
        };
        let options = RunOptions {
            timeout: Duration::from_millis(20),
            supervision: None,
            ..RunOptions::default()
        };
        let results = run(
            &transport,
            &hosts(&["cold"]),
            &Script::new(["true"]),
            &WireCommand::default(),
            &options,
        )
        .await
        .unwrap();
        let row = &results[0];
        assert_eq!(row.status, HostStatus::Unreachable, "{row:?}");
        let error = row.error.clone().unwrap_or_default();
        assert!(error.contains("capability probe"), "{error}");
        assert!(error.contains("not started"), "{error}");
        assert_eq!(transport.execs.load(Ordering::SeqCst), 0, "{row:?}");
    }

    #[tokio::test]
    async fn an_oversized_outcome_is_cut_to_half_the_allowance_per_stream() {
        let row = unbounded_row(&Unbounded::new(&"x".repeat(300), "", false), 400).await;
        assert_eq!(row.stdout, "x".repeat(200), "{row:?}");
        assert_eq!(
            row.stderr,
            format!("{}\n", truncation_marker(400)),
            "{row:?}"
        );
    }

    #[tokio::test]
    async fn the_truncation_marker_starts_its_own_line_and_fits_the_allowance() {
        let big = "x".repeat(300);
        // (stdout, stderr, transport-truncated, allowance, expected stderr)
        let cases = [
            (
                big.as_str(),
                "",
                false,
                400,
                format!("{}\n", truncation_marker(400)),
            ),
            (
                big.as_str(),
                "warn",
                false,
                400,
                format!("warn\n{}\n", truncation_marker(400)),
            ),
            (
                big.as_str(),
                "warn\n",
                false,
                400,
                format!("warn\n{}\n", truncation_marker(400)),
            ),
            // The marker (51 bytes) and its newlines take what the 100-byte
            // allowance leaves stderr: 47 bytes, its newline, then the marker.
            (
                "",
                &"y".repeat(100),
                true,
                100,
                format!("{}\n{}\n", "y".repeat(47), truncation_marker(100)),
            ),
            // 52 bytes carry the 51-byte marker and its newline exactly.
            ("", "", true, 52, format!("{}\n", truncation_marker(52))),
        ];
        for (stdout, stderr, truncated, limit, expected) in cases {
            let row = unbounded_row(&Unbounded::new(stdout, stderr, truncated), limit).await;
            assert_eq!(row.stderr, expected, "{limit}: {row:?}");
            assert_eq!(row.error, None, "{limit}: {row:?}");
            assert!(row.stdout.len() + row.stderr.len() <= limit, "{row:?}");
        }
    }

    #[tokio::test]
    async fn a_row_never_retains_more_than_its_allowance() {
        // stdout keeps its byte; stderr's marker brings the row to 101 of 100.
        let row = unbounded_row(&Unbounded::new("x", &"y".repeat(200), true), 100).await;
        assert_eq!(row.stdout, "x", "{row:?}");
        assert_eq!(row.stdout.len() + row.stderr.len(), 100, "{row:?}");
        assert!(row.stderr.contains(&truncation_marker(100)), "{row:?}");
    }

    #[tokio::test]
    async fn a_row_that_exactly_fills_its_allowance_is_not_reported_truncated() {
        let transport = Unbounded::new(&"x".repeat(50), &"y".repeat(50), false);
        let (rows, stats) = unbounded_stream(&transport, 1, &bounded_options(100, 1)).await;
        assert_eq!(rows[0].stdout.len() + rows[0].stderr.len(), 100, "{rows:?}");
        assert!(!stats.output_truncated, "{stats:?}");
    }

    #[tokio::test]
    async fn a_command_without_an_exit_status_is_a_failure_with_a_reason() {
        let mut transport = Unbounded::new("partial", "", false);
        transport.outcome.exit = None;
        let row = unbounded_row(&transport, DEFAULT_AGGREGATE_OUTPUT_BYTES).await;
        assert_eq!(row.status, HostStatus::Failed, "{row:?}");
        assert_eq!(row.exit, None, "{row:?}");
        assert_eq!(
            row.error.as_deref(),
            Some("remote command exited without a status"),
            "{row:?}"
        );
        assert_eq!(row.stdout, "partial");
    }
}
