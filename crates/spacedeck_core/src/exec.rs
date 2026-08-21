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
    let permits = Arc::new(Semaphore::new(options.max_concurrent.max(1)));

    let mut tasks = Vec::with_capacity(hosts.len());
    for host in hosts {
        let permits = Arc::clone(&permits);
        let command = command.clone();
        tasks.push(async move {
            let _permit = permits.acquire().await;
            run_one(transport, host, &command, options).await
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
    let permits = Arc::new(Semaphore::new(options.max_concurrent.max(1)));

    let mut tasks = Vec::with_capacity(hosts.len());
    for host in hosts {
        let permits = Arc::clone(&permits);
        let command = command.clone();
        let events = events.clone();
        tasks.push(async move {
            let _permit = permits.acquire().await;
            let result = run_one(transport, host, &command, options).await;
            for (stream, text) in [
                (Stream::Stdout, &result.stdout),
                (Stream::Stderr, &result.stderr),
            ] {
                for line in text.lines() {
                    let _ = events
                        .send(StreamEvent::line(&result.host, stream, line))
                        .await;
                }
            }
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

/// Runs one host's command, applying the timeout and the retry policy.
async fn run_one(
    transport: &dyn Transport,
    host: &Host,
    command: &str,
    options: &RunOptions,
) -> HostResult {
    let started = Instant::now();
    let mut backoff = options.retry_backoff;
    let mut attempt = 0;

    loop {
        let outcome = attempt_once(transport, host, command, options.timeout).await;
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
) -> Result<crate::transport::ExecOutcome, TransportError> {
    if timeout.is_zero() {
        return transport.exec(host, command, None).await;
    }
    match tokio::time::timeout(timeout, transport.exec(host, command, None)).await {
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
            })
            .collect()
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
