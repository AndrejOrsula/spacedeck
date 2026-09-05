//! Fan-out execution: one command, many hosts, bounded concurrency.
//!
//! Partial failure is normal here rather than exceptional. Every host produces
//! a [`HostResult`] whatever happens to it, the operation as a whole does not
//! abort because one machine is down, and the process exit code classifies the
//! fan-out rather than any single payload.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, Semaphore};

use crate::contract::{HostResult, HostStatus, Stream, StreamEvent, Summary};
use crate::inventory::Host;
use crate::render::{RenderError, Script, WireCommand};
use crate::transport::{Transport, TransportError};

/// Knobs for one fan-out.
#[derive(Debug, Clone)]
pub struct RunOptions {
    /// Most hosts operated on at once.
    pub max_concurrent: usize,
    /// How long one host's command may take; zero means unlimited.
    pub timeout: Duration,
    /// How many times to retry a *retryable* transport failure.
    ///
    /// An authentication failure is never retried, however high this is.
    pub retries: u32,
    /// How long to wait before the first retry; doubled each attempt.
    pub retry_backoff: Duration,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            max_concurrent: 16,
            timeout: Duration::ZERO,
            retries: 0,
            retry_backoff: Duration::from_millis(250),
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
    #[error("{count} hosts exceeds the configured limit of {cap}; lower the host set or raise limits.max_hosts_per_op")]
    TooManyHosts {
        /// How many hosts the expression resolved to.
        count: usize,
        /// The configured cap.
        cap: usize,
    },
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
    let command = wire.render_script(script)?;
    // The channel-data half of values the script must not carry in its
    // own text, because the text becomes the target's `/proc/<pid>/cmdline`.
    let stdin = script.stdin_payload()?;
    let permits = Arc::new(Semaphore::new(options.max_concurrent.max(1)));

    let mut tasks = Vec::with_capacity(hosts.len());
    for host in hosts {
        let permits = Arc::clone(&permits);
        let command = command.clone();
        let stdin = stdin.clone();
        tasks.push(async move {
            let _permit = permits.acquire().await;
            run_one(transport, host, &command, options, None, stdin.as_deref()).await
        });
    }

    Ok(futures::future::join_all(tasks).await)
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
    if hosts.is_empty() {
        return Err(ExecError::NoHosts);
    }
    let command = wire.render_script(script)?;
    let stdin = script.stdin_payload()?;
    let permits = Arc::new(Semaphore::new(options.max_concurrent.max(1)));

    let mut tasks = Vec::with_capacity(hosts.len());
    for host in hosts {
        let permits = Arc::clone(&permits);
        let command = command.clone();
        let stdin = stdin.clone();
        let events = events.clone();
        tasks.push(async move {
            let _permit = permits.acquire().await;
            // Output is turned into line events *while* the command runs, by a
            // pump reading whatever the transport hands over. This used to
            // split a finished command's collected output instead, so
            // `--stream` produced nothing for an hour and then an hour of lines
            // at once — a rendering of a buffered result rather than a stream.
            let (chunks, sink) = mpsc::channel(64);
            let pump = pump_lines(sink, &host.name, events.clone());
            let (result, ()) = tokio::join!(
                run_one(
                    transport,
                    host,
                    &command,
                    options,
                    Some(chunks),
                    stdin.as_deref()
                ),
                pump
            );
            let _ = events.send(StreamEvent::host_done(&result)).await;
            result
        });
    }

    let results = futures::future::join_all(tasks).await;
    let _ = events
        .send(StreamEvent::summary(Summary::of(&results)))
        .await;
    Ok(results)
}

/// Turns chunks into line events until the command is done.
///
/// A chunk ends where the network split it, which is routinely mid-line, so
/// each stream keeps its own remainder. The remainder is flushed as a final
/// line when the channel closes: a command whose last write had no newline
/// still said something, and dropping it would lose the answer of every program
/// that prints a bare prompt or a progress bar.
async fn pump_lines(
    mut sink: mpsc::Receiver<crate::transport::Chunk>,
    host: &str,
    events: mpsc::Sender<StreamEvent>,
) {
    let mut rest = [String::new(), String::new()];
    let index = |stream: Stream| usize::from(stream == Stream::Stderr);

    while let Some(chunk) = sink.recv().await {
        let buffer = &mut rest[index(chunk.stream)];
        buffer.push_str(&chunk.text);
        while let Some(end) = buffer.find('\n') {
            let line: String = buffer.drain(..=end).collect();
            let _ = events
                .send(StreamEvent::line(
                    host,
                    chunk.stream,
                    line.trim_end_matches(['\n', '\r']),
                ))
                .await;
        }
    }

    for (stream, buffer) in [(Stream::Stdout, &rest[0]), (Stream::Stderr, &rest[1])] {
        if !buffer.is_empty() {
            let _ = events.send(StreamEvent::line(host, stream, buffer)).await;
        }
    }
}

/// Runs one host's command, applying the timeout and the retry policy.
///
/// `chunks`, when given, receives output as it arrives rather than at the end.
/// A retry cannot replay what a reader already saw: the only retryable error is
/// `Unreachable`, which is raised before the remote command starts.
async fn run_one(
    transport: &dyn Transport,
    host: &Host,
    command: &str,
    options: &RunOptions,
    chunks: Option<mpsc::Sender<crate::transport::Chunk>>,
    stdin: Option<&[u8]>,
) -> HostResult {
    let started = Instant::now();
    let mut backoff = options.retry_backoff;
    let mut attempt = 0;

    loop {
        let outcome = attempt_once(
            transport,
            host,
            command,
            options.timeout,
            chunks.as_ref(),
            stdin,
        )
        .await;
        match outcome {
            Ok(out) => {
                let mut result = HostResult::ok(
                    &host.name,
                    out.exit.unwrap_or(-1),
                    out.stdout,
                    elapsed_ms(started),
                );
                result.stderr = out.stderr;
                if out.exit.is_none() {
                    // No status usually means the process was signalled. Say so
                    // rather than inventing a code.
                    result.status = HostStatus::Failed;
                    result.exit = None;
                    result.error = Some("remote command exited without a status".to_owned());
                }
                return result;
            }
            Err(err) => {
                if err.is_retryable() && attempt < options.retries {
                    attempt += 1;
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.saturating_mul(2);
                    continue;
                }
                let mut result =
                    HostResult::unreachable(&host.name, err.to_string(), elapsed_ms(started));
                if matches!(err, TransportError::ExecFailed { .. }) {
                    // The host answered; the command is what failed to start.
                    result.status = HostStatus::Failed;
                }
                return result;
            }
        }
    }
}

async fn attempt_once(
    transport: &dyn Transport,
    host: &Host,
    command: &str,
    timeout: Duration,
    chunks: Option<&mpsc::Sender<crate::transport::Chunk>>,
    stdin: Option<&[u8]>,
) -> Result<crate::transport::ExecOutcome, TransportError> {
    let attempt = async {
        match chunks {
            Some(sink) => {
                transport
                    .exec_streaming(host, command, stdin, sink.clone())
                    .await
            }
            None => transport.exec(host, command, stdin).await,
        }
    };
    if timeout.is_zero() {
        return attempt.await;
    }
    match tokio::time::timeout(timeout, attempt).await {
        Ok(result) => result,
        Err(_) => Err(TransportError::TimedOut {
            host: host.name.clone(),
            timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
        }),
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::contract::{fold_results, ExitCode};
    use crate::transport::LocalTransport;

    fn hosts(names: &[&str]) -> Vec<Host> {
        names
            .iter()
            .map(|n| Host {
                name: (*n).to_owned(),
                addr: (*n).to_owned(),
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 1,
                strict_gpu: false,
                path: None,
                state_root: None,
                mac: None,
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
        release: tokio::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }

    impl Transport for Trickle {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            Box::pin(async {
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: "first\nsecond\n".to_owned(),
                    stderr: String::new(),
                })
            })
        }

        fn exec_streaming<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
            chunks: mpsc::Sender<crate::transport::Chunk>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            Box::pin(async move {
                let _ = chunks
                    .send(crate::transport::Chunk {
                        stream: Stream::Stdout,
                        text: "first\n".to_owned(),
                    })
                    .await;
                if let Some(release) = self.release.lock().await.take() {
                    let _ = release.await;
                }
                let _ = chunks
                    .send(crate::transport::Chunk {
                        stream: Stream::Stdout,
                        text: "second\n".to_owned(),
                    })
                    .await;
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: "first\nsecond\n".to_owned(),
                    stderr: String::new(),
                })
            })
        }
    }

    #[tokio::test]
    async fn a_stream_delivers_lines_before_the_command_finishes() {
        let (release, wait) = tokio::sync::oneshot::channel();
        let transport = Trickle {
            release: tokio::sync::Mutex::new(Some(wait)),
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
            tx.send(crate::transport::Chunk {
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
        assert_eq!(summary.ok, 2);
        assert_eq!(summary.unreachable, 1);
        assert_eq!(summary.exit_code(), ExitCode::PartialFailure);
        assert_eq!(results[1].status, HostStatus::Unreachable);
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
        let folds = fold_results(&results);
        assert_eq!(folds.len(), 1);
        assert_eq!(folds[0].label(), "queue[1-3]");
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
        assert!(events
            .iter()
            .any(|e| matches!(e, StreamEvent::Line { text, .. } if text == "hello")));
    }
}
