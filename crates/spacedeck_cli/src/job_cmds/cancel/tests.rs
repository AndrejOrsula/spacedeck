//! Tests for `cancel`.

use super::*;
use crate::job_cmds::test_support::{FOLLOW_JOB_ID, RefusingTransport, test_host};

#[test]
fn an_indeterminate_cancel_is_reported_as_unconfirmed() {
    let (word, detail) = super::describe(CancelOutcome::Indeterminate);
    assert_eq!(word, "indeterminate");
    assert!(detail.contains("did not confirm cancellation"));
}

#[test]
fn ambiguous_cancel_errors_are_explicitly_classified() {
    let timeout = spacedeck::jobs::JobClientError::Transport(
        spacedeck::transport::TransportError::TimedOut {
            host: "edge".to_owned(),
            timeout_ms: 1_000,
        },
    );
    assert!(super::cancel_error_is_indeterminate(&timeout));
    assert!(!super::cancel_error_is_indeterminate(
        &spacedeck::jobs::JobClientError::Transport(
            spacedeck::transport::TransportError::AuthFailed {
                host: "edge".to_owned(),
                message: "no key".to_owned(),
            }
        )
    ));
}

#[test]
fn a_selector_reads_as_a_sentence_whichever_form_it_took() {
    let base = || CancelArgs {
        id: None,
        manifest: None,
        gang: None,
        all_mine: false,
        on: "@all".to_owned(),
        grace: 10,
        plan: false,
    };
    for (args, expected) in [
        (
            CancelArgs {
                manifest: Some("sweep".to_owned()),
                ..base()
            },
            r#"manifest "sweep""#,
        ),
        (
            CancelArgs {
                all_mine: true,
                ..base()
            },
            "--all-mine",
        ),
    ] {
        let sentence = format!(
            "nothing to cancel: {} matched no running job on {}",
            selector_description(&args, None),
            args.on
        );
        assert!(sentence.contains(expected), "{sentence}");
        assert!(
            !sentence.contains("job of yours matched no running job"),
            "{sentence}"
        );
    }

    // A prefix reads back as the job it named. The operator typed six
    // characters; what would stop is a whole job, and that is what the
    // sentence they confirm has to say.
    let typed = CancelArgs {
        id: Some("01M1EGR1".to_owned()),
        ..base()
    };
    let resolved = spacedeck::job::JobId::parse("sd-01M1EGR1YHKYJP90VW9KK3DS2K").unwrap();
    assert_eq!(
        selector_description(&typed, Some(&resolved)),
        "job sd-01M1EGR1YHKYJP90VW9KK3DS2K"
    );
    // And with nothing resolved it still says what was asked for.
    assert_eq!(selector_description(&typed, None), "job 01M1EGR1");
}

#[tokio::test]
async fn a_cancel_that_cannot_reach_its_host_names_it_and_never_exits_two() {
    let transport = RefusingTransport;
    let client = JobClient::new(&transport);
    let host = test_host("edge");
    let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");

    let results = cancel_targets(&client, &[(&host, id)], 5, 4)
        .await
        .expect("a failed target is a row, not the end of the loop");
    assert_eq!(results.len(), 1);
    assert!(results[0].unanswered());
    let error = results[0]
        .error
        .as_ref()
        .expect("an unreachable host cannot confirm a cancel");

    assert_eq!(error.exit, ExitCode::TotalFailure);
    assert_eq!(error.code, Some(ErrorCode::Unreachable));
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert_eq!(error.retryable, Some(true));
    assert!(error.message.contains("connection refused"), "{error}");
    assert_eq!(cancel_exit_code(&results, 0), ExitCode::TotalFailure);
}

/// Answers `up` like an idle target whose job directory is gone, and
/// refuses every call for `down`. With `meet`, each cancel waits there
/// until as many hosts have reached their own.
struct SplitCancelTransport {
    calls: std::sync::Mutex<std::collections::HashMap<String, usize>>,
    meet: Option<tokio::sync::Barrier>,
}

impl spacedeck::transport::Transport for SplitCancelTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> spacedeck::transport::BoxFuture<
        'a,
        Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
    > {
        let call = {
            let mut calls = self.calls.lock().expect("split transport lock");
            let count = calls.entry(host.name.clone()).or_default();
            *count += 1;
            *count
        };
        Box::pin(async move {
            if host.name == "down" {
                return Err(spacedeck::transport::TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "connection refused".to_owned(),
                });
            }
            // Probe, then `meta.json` (absent, as the read script reports
            // it: exit 72 with its marker on stderr), then the identity
            // probe, then the cancel itself.
            if call == 2 {
                return Ok(spacedeck::transport::ExecOutcome {
                    exit: Some(72),
                    stdout: String::new(),
                    stderr: "spacedeck-meta=absent\n".to_owned(),
                    truncated: false,
                });
            }
            if call == 4
                && let Some(meet) = &self.meet
            {
                meet.wait().await;
            }
            let stdout = match call {
                1 => format!(
                    "uname=Linux x86_64\nhost={0}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={0}\nboot_id=boot-{0}\nhome=/tmp\n",
                    host.name
                ),
                3 => "result=absent\n".to_owned(),
                _ => "result=already_gone\n".to_owned(),
            };
            Ok(spacedeck::transport::ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn a_cancel_that_fails_on_its_second_target_keeps_the_first_row_and_is_partial() {
    let transport = SplitCancelTransport {
        calls: std::sync::Mutex::new(std::collections::HashMap::new()),
        meet: None,
    };
    let client = JobClient::new(&transport);
    let up = test_host("up");
    let down = test_host("down");
    let first = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
    let second = JobId::mint();

    let results = cancel_targets(&client, &[(&up, first), (&down, second)], 5, 4)
        .await
        .expect("every target is asked and answered as a row");

    assert_eq!(results.len(), 2, "both rows are kept");
    assert_eq!(results[0].host, "up");
    assert!(results[0].stopped(), "{:?}", results[0].outcome);
    assert!(results[0].error.is_none());
    assert_eq!(results[1].host, "down");
    assert!(results[1].unanswered());
    let error = results[1]
        .error
        .as_ref()
        .expect("the refused target's error");
    assert_eq!(error.code, Some(ErrorCode::Unreachable));
    assert_eq!(error.host.as_deref(), Some("down"));
    assert_eq!(results[1].describe().0, "failed");
    assert_eq!(cancel_exit_code(&results, 0), ExitCode::PartialFailure);
}

// A cancel waits out its grace on the target, so a series over the fleet
// took the sum of every wait. Each host's cancel here waits until the
// other's has arrived too, which a serial loop never lets happen: it
// would hang, and the timeout turns that into a failure.
#[tokio::test]
async fn a_multi_host_cancel_asks_the_hosts_at_once_and_keeps_the_rows_in_order() {
    let transport = SplitCancelTransport {
        calls: std::sync::Mutex::new(std::collections::HashMap::new()),
        meet: Some(tokio::sync::Barrier::new(2)),
    };
    let client = JobClient::new(&transport);
    let first = test_host("first");
    let second = test_host("second");
    let a = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
    let b = JobId::mint();

    let results = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        cancel_targets(&client, &[(&first, a.clone()), (&second, b.clone())], 5, 4),
    )
    .await
    .expect("both hosts were asked at once")
    .expect("every target is answered as a row");

    let rows: Vec<_> = results.iter().map(|r| (r.host.as_str(), &r.id)).collect();
    assert_eq!(rows, vec![("first", &a), ("second", &b)]);
    let outcomes: Vec<_> = results.iter().map(|r| &r.outcome).collect();
    assert!(results.iter().all(CancelResult::stopped), "{outcomes:?}");
}

#[tokio::test]
async fn a_cancel_that_stopped_every_reached_job_is_partial_while_a_host_went_unasked() {
    // Every target stopping is exit 4 only when every host was
    // asked. A host whose poll failed may run jobs the selector names, so
    // the cancel is partial and the host gets its own `unreachable` row.
    let transport = SplitCancelTransport {
        calls: std::sync::Mutex::new(std::collections::HashMap::new()),
        meet: None,
    };
    let client = JobClient::new(&transport);
    let up = test_host("up");
    let down = test_host("down");
    let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");

    let results = cancel_targets(&client, &[(&up, id)], 5, 4)
        .await
        .expect("the reached target answers");
    assert!(results[0].stopped(), "{:?}", results[0].outcome);
    assert_eq!(cancel_exit_code(&results, 0), ExitCode::Cancelled);

    let unanswered = vec![UnansweredHost::new(
        &down,
        spacedeck::jobs::JobClientError::Transport(
            spacedeck::transport::TransportError::Unreachable {
                host: "down".to_owned(),
                message: "connection refused".to_owned(),
            },
        ),
    )];
    assert_eq!(
        cancel_exit_code(&results, unanswered.len()),
        ExitCode::PartialFailure
    );

    let row = unanswered_cancel_row(&unanswered[0]);
    assert_eq!(row["ok"], false, "{row}");
    assert_eq!(row["command"], "cancel", "{row}");
    assert_eq!(row["host"], "down", "{row}");
    assert!(row["job_id"].is_null(), "{row}");
    assert_eq!(row["result"], "unreachable", "{row}");
    assert_eq!(row["code"], "unreachable", "{row}");
    assert_eq!(row["retryable"], true, "{row}");
    assert_eq!(row["indeterminate"], false, "{row}");
    assert!(
        row["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("connection refused"),
        "{row}"
    );

    // Nothing reached at all: the refusal is `unreachable`, never
    // `not_found`, and names its one host.
    let refusal = unreachable_cancel_error("manifest \"sweep\"", &unanswered);
    assert_eq!(refusal.exit, ExitCode::TotalFailure);
    assert_eq!(refusal.code, Some(ErrorCode::Unreachable));
    assert_eq!(refusal.host.as_deref(), Some("down"));
    assert_eq!(refusal.retryable, Some(true));
    assert!(refusal.message.contains("down"), "{refusal}");
}

/// A row's `ok` and the exit code are one verdict: `stale-boot` and
/// `no-process-group` rows used to print `ok: true` while making the exit
/// 1, so a reader of the rows and a reader of the exit code disagreed.
#[test]
fn every_cancel_row_is_ok_exactly_when_the_exit_code_counts_it_stopped() {
    let all = [
        CancelOutcome::Terminated,
        CancelOutcome::Killed,
        CancelOutcome::Unkillable,
        CancelOutcome::AlreadyGone,
        CancelOutcome::StaleBoot,
        CancelOutcome::NoProcessGroup,
        CancelOutcome::NoSuchJob,
        CancelOutcome::Indeterminate,
    ];
    let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
    for outcome in all {
        let results = [CancelResult {
            host: "up".to_owned(),
            id: id.clone(),
            outcome: Some(outcome),
            error: None,
        }];
        let row = cancel_result_row(&results[0]);
        let clean = cancel_exit_code(&results, 0) == ExitCode::Cancelled;
        assert_eq!(row["ok"], clean, "{outcome:?}: {row}");
    }
    let unanswered = CancelResult {
        host: "down".to_owned(),
        id,
        outcome: None,
        error: None,
    };
    assert_eq!(cancel_result_row(&unanswered)["ok"], false);
}

/// Retryable only when every unanswered host's failure is, and always a
/// bool — the rule the server faces already used.
#[test]
fn unanswered_hosts_are_retryable_only_when_every_one_is() {
    let refused = |name: &str| {
        UnansweredHost::new(
            &test_host(name),
            spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::Unreachable {
                    host: name.to_owned(),
                    message: "connection refused".to_owned(),
                },
            ),
        )
    };
    let denied = |name: &str| {
        UnansweredHost::new(
            &test_host(name),
            spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::AuthFailed {
                    host: name.to_owned(),
                    message: "permission denied".to_owned(),
                },
            ),
        )
    };

    // The first host (by name) is retryable and the second is not: the
    // first host's flag alone said "retry".
    let mixed = vec![refused("a-down"), denied("b-locked")];
    let error = unreachable_cancel_error("manifest \"sweep\"", &mixed);
    assert_eq!(error.retryable, Some(false));
    assert_eq!(error.host, None);
    assert_eq!(unanswered_plan_row(&mixed[0])["retryable"], true);
    assert_eq!(unanswered_plan_row(&mixed[1])["retryable"], false);

    let every = vec![refused("a-down"), refused("b-down")];
    let error = unreachable_cancel_error("manifest \"sweep\"", &every);
    assert_eq!(error.retryable, Some(true));

    // A failure whose retryability is unknown is not retryable, and the
    // plan row still says so as a bool rather than null.
    let unknown = UnansweredHost::new(
        &test_host("odd"),
        spacedeck::jobs::JobClientError::NoSuchJob {
            id: FOLLOW_JOB_ID.to_owned(),
            host: "odd".to_owned(),
            message: "no job directory on this host".to_owned(),
        },
    );
    let row = unanswered_plan_row(&unknown);
    assert_eq!(row["retryable"], false, "{row}");
    let error = unreachable_cancel_error("manifest \"sweep\"", &[refused("a"), unknown]);
    assert_eq!(error.retryable, Some(false));
}
