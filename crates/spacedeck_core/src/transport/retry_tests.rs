use super::TransportError;
use std::future;
use std::time::Duration;

#[test]
fn only_an_unestablished_connection_is_retried() {
    // The rule is not "could this succeed next time" but "could this have
    // already run". A host that was never reached demonstrably did not run
    // the command; every other failure might have.
    assert!(
        TransportError::Unreachable {
            host: "h".to_owned(),
            message: "no route".to_owned(),
        }
        .is_retryable()
    );

    // A timeout wraps connection *and* execution, so the command may be
    // running right now. `--retries 3` on a `git pull` that took a moment
    // too long used to mean three of them.
    assert!(
        !TransportError::TimedOut {
            host: "h".to_owned(),
            timeout_ms: 30_000,
        }
        .is_retryable()
    );

    // Repeating an auth failure achieves nothing, and on a host with a
    // lockout policy achieves something worse.
    assert!(
        !TransportError::AuthFailed {
            host: "h".to_owned(),
            message: "denied".to_owned(),
        }
        .is_retryable()
    );

    // A channel that could not be opened means no exec request was written,
    // so the transport's own one-retry on a fresh session is safe. It is
    // still not *fan-out* retryable: the transport has already tried twice
    // by the time this reaches the executor.
    assert!(
        !TransportError::ChannelOpenFailed {
            host: "nova".to_owned(),
            message: "channel open failed".to_owned(),
        }
        .is_retryable()
    );
    assert_eq!(
        TransportError::ChannelOpenFailed {
            host: "nova".to_owned(),
            message: "channel open failed".to_owned(),
        }
        .host(),
        "nova"
    );

    // The command was rejected before it started, but this variant is also
    // what a chained-ProxyJump refusal uses — retrying either is pointless.
    assert!(
        !TransportError::ExecFailed {
            host: "h".to_owned(),
            message: "no channel".to_owned(),
        }
        .is_retryable()
    );
}

/// A read deadline is not a command timeout. `within` bounds only
/// idempotent reads — listings and pane dumps — so asking again cannot
/// repeat anything, and the timeout it reports is offered as a retry. The
/// command timeout above it stays refused: that command may be running.
#[tokio::test]
async fn a_read_deadline_is_retryable_where_a_command_timeout_is_not() {
    let error = super::within(
        "wedged",
        Duration::from_millis(20),
        future::pending::<Result<(), TransportError>>(),
    )
    .await
    .unwrap_err();
    assert!(error.is_retryable(), "{error:?}");
    assert_eq!(error.host(), "wedged");
    assert!(error.to_string().contains("20 ms"), "{error}");

    // Zero is no bound, and an operation's own failure passes through
    // with its own verdict.
    let passed = super::within("h", Duration::ZERO, async {
        Err::<(), _>(TransportError::TimedOut {
            host: "h".to_owned(),
            timeout_ms: 5,
        })
    })
    .await
    .unwrap_err();
    assert!(!passed.is_retryable(), "{passed:?}");
}

/// A failure after the child exists says so, names its host and is
/// never retried, because the command may be running right now.
#[test]
fn a_post_spawn_failure_is_named_and_never_retried() {
    let error = TransportError::PostSpawnFailed {
        host: "nova".to_owned(),
        message: "local stdout pipe was not available".to_owned(),
    };
    assert!(!error.is_retryable());
    assert_eq!(error.host(), "nova");
    assert_eq!(
        error.to_string(),
        "nova: command started but the transport failed afterwards: local stdout pipe was not available"
    );
}
