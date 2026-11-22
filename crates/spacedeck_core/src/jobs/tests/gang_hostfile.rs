//! A gang whose hostfile publication fails in transport reports whether the
//! file may have been published, and starts no rank.

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::inventory::Host;
use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};

use super::super::{GangLaunchOptions, JobClient, JobClientError};
use super::follow_probe;
use super::gang_validation::{admission, hosts, plan};

/// Builds the transport failure for the named host.
type Failure = fn(String) -> TransportError;

/// Answers every capability probe and fails each exec that carries stdin:
/// the first is rank 0's hostfile publication, and no rank launch may follow.
struct HostfileFails {
    failure: Failure,
    with_stdin: AtomicUsize,
}

impl Transport for HostfileFails {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let failure = stdin.map(|_| {
            self.with_stdin.fetch_add(1, Ordering::SeqCst);
            (self.failure)(host.name.clone())
        });
        Box::pin(async move { failure.map_or_else(|| Ok(follow_probe()), Err) })
    }
}

/// Launches a valid two-rank gang whose hostfile exec fails with `failure`,
/// asserting that nothing after the publication was attempted.
async fn hostfile_failure(failure: Failure) -> JobClientError {
    let transport = HostfileFails {
        failure,
        with_stdin: AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let (plan, hosts) = (plan(), hosts());
    let admission = admission(&plan);
    let error = client
        .launch_gang_with_submission_id(
            &hosts,
            &plan,
            &admission,
            "gang",
            "submission",
            &GangLaunchOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        transport.with_stdin.load(Ordering::SeqCst),
        1,
        "a rank launch followed the failed hostfile publication: {error:?}"
    );
    error
}

fn timed_out(host: String) -> TransportError {
    TransportError::TimedOut {
        host,
        timeout_ms: 5,
    }
}

fn post_spawn(host: String) -> TransportError {
    TransportError::PostSpawnFailed {
        host,
        message: "channel closed".to_owned(),
    }
}

fn unreachable(host: String) -> TransportError {
    TransportError::Unreachable {
        host,
        message: "no route".to_owned(),
    }
}

/// A timeout or a failure after the command started may have published the
/// hostfile, so the launch is indeterminate on rank 0's host, not failed.
#[tokio::test]
async fn a_hostfile_publication_that_may_have_run_is_indeterminate() {
    let cases: [(Failure, &str); 2] = [
        (timed_out, "hostfile publication timed out: "),
        (post_spawn, "hostfile publication was not confirmed: "),
    ];
    for (failure, expected) in cases {
        let error = hostfile_failure(failure).await;
        let JobClientError::LaunchIndeterminate { id, host, reason } = error else {
            panic!("expected an indeterminate launch, got {error:?}");
        };
        assert_eq!((id.as_str(), host.as_str()), ("submission", "alpha"));
        assert!(reason.starts_with(expected), "{reason}");
    }
}

/// A publication that never reached the target is the transport's own
/// failure, kept intact.
#[tokio::test]
async fn a_hostfile_publication_that_never_connected_is_a_transport_failure() {
    let error = hostfile_failure(unreachable).await;
    assert!(
        matches!(
            &error,
            JobClientError::Transport(TransportError::Unreachable { host, message })
                if host == "alpha" && message == "no route"
        ),
        "{error:?}"
    );
}

/// Answers every capability probe and finishes each exec that carries stdin
/// (the hostfile publication) with `exit` and a diagnostic on stderr.
struct HostfileExits {
    exit: i32,
}

impl Transport for HostfileExits {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let outcome = stdin.map_or_else(follow_probe, |_| ExecOutcome {
            exit: Some(self.exit),
            stdout: String::new(),
            stderr: " disk full \n".to_owned(),
            truncated: false,
        });
        Box::pin(async move { Ok(outcome) })
    }
}

/// A publication that ran and exited non-zero is refused: status 3 means the
/// target already holds a different immutable hostfile, any other status is
/// the remote command's own failure with its status and stderr.
#[tokio::test]
async fn a_hostfile_publication_that_exited_non_zero_is_refused_by_its_status() {
    let (plan, hosts) = (plan(), hosts());
    let admission = admission(&plan);
    for exit in [3, 1] {
        let transport = HostfileExits { exit };
        let error = JobClient::new(&transport)
            .launch_gang_with_submission_id(
                &hosts,
                &plan,
                &admission,
                "gang",
                "submission",
                &GangLaunchOptions::default(),
            )
            .await
            .unwrap_err();
        match (exit, &error) {
            (3, JobClientError::IdempotencyConflict { id, host, reason }) => {
                assert_eq!((id.as_str(), host.as_str()), ("submission", "alpha"));
                assert!(reason.contains("different immutable hostfile"), "{reason}");
            }
            (
                1,
                JobClientError::RemoteFailed {
                    operation,
                    host,
                    exit,
                    stderr,
                },
            ) => {
                assert_eq!(
                    (operation.as_str(), host.as_str(), *exit, stderr.as_str()),
                    ("gang hostfile", "alpha", 1, "disk full")
                );
            }
            _ => panic!("exit {exit}: unexpected refusal {error:?}"),
        }
    }
}
