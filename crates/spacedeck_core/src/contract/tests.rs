use super::{
    Envelope, ErrorCode, ExitCode, Fold, HostResult, HostStatus, SCHEMA, Stream, StreamEvent,
    StreamRefusal, Summary,
};
use crate::hostset;
#[cfg(feature = "system")]
use crate::job::JobId;
#[cfg(feature = "system")]
use crate::jobs::GangRankAcknowledgement;
#[cfg(feature = "system")]
use crate::jobs::JobClientError;
#[cfg(feature = "system")]
use crate::jobs::SubmitOrigin;
#[cfg(feature = "system")]
use crate::run::RunId;
#[cfg(feature = "system")]
use crate::schedule::SubmitError;
use crate::telemetry::HostSample;
#[cfg(feature = "system")]
use crate::transport::TransportError;

fn results() -> Vec<HostResult> {
    vec![
        HostResult::ok("queue1", 0, "aarch64\n".to_owned(), 100),
        HostResult::ok("queue2", 0, "aarch64\n".to_owned(), 110),
        HostResult::ok("queue3", 0, "aarch64\n".to_owned(), 120),
        HostResult::ok("edge", 0, "x86_64\n".to_owned(), 90),
    ]
}

#[test]
fn identical_output_folds_into_one_row_per_distinct_answer() {
    let folds = super::fold_results(&results());
    assert_eq!(folds.len(), 2);
    assert_eq!(folds[0].label(), "queue[1-3]");
    assert_eq!(folds[0].output, "aarch64\n");
    assert_eq!(folds[1].label(), "edge");
}

#[test]
fn hosts_that_failed_differently_do_not_fold_into_one_answer() {
    // Both wrote nothing to stdout and exited 127, which is all the fold
    // key used to look at — so these arrived as one row with nothing after
    // the colon, and the reason was visible only through `--json`.
    let mut a = HostResult::ok("edge", 127, String::new(), 10);
    a.status = HostStatus::Failed;
    a.stderr = "sh: nvidia-smi: not found\n".to_owned();
    let mut b = HostResult::ok("relay01", 127, String::new(), 10);
    b.status = HostStatus::Failed;
    b.stderr = "sh: rocm-smi: not found\n".to_owned();

    let folds = super::fold_results(&[a, b]);
    assert_eq!(folds.len(), 2, "{folds:#?}");
    assert_eq!(folds[0].stderr, "sh: nvidia-smi: not found\n");
    assert_eq!(folds[1].stderr, "sh: rocm-smi: not found\n");
}

#[test]
fn hosts_with_different_outcomes_do_not_fold_into_one_answer() {
    // No output and no exit code on any of them, which is all the fold key
    // used to compare: a command that never started, a cancelled one, and
    // two unreachable hosts of which only one is worth asking again read as
    // one answer, and `run --diff` called them unanimous.
    let quiet = |host: &str, status, retryable| {
        let mut result = HostResult::ok(host, 0, String::new(), 10);
        result.status = status;
        result.exit = None;
        result.retryable = retryable;
        result
    };
    let results = [
        quiet("queue1", HostStatus::Failed, Some(false)),
        quiet("queue2", HostStatus::Cancelled, None),
        quiet("queue3", HostStatus::Unreachable, Some(true)),
        quiet("queue4", HostStatus::Unreachable, Some(false)),
        quiet("queue5", HostStatus::Cancelled, None),
    ];

    let labels: Vec<String> = super::fold_results(&results)
        .iter()
        .map(Fold::label)
        .collect();
    assert_eq!(labels, ["queue1", "queue[2,5]", "queue3", "queue4"]);
}

#[test]
fn folding_host_names_produces_rangeset_notation() {
    let hosts: Vec<String> = ["queue1", "queue2", "queue3", "queue6"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert_eq!(super::fold_hosts(&hosts), "queue[1-3,6]");
}

#[test]
fn folding_keeps_padded_and_unpadded_names_apart() {
    let hosts: Vec<String> = ["node08", "node09", "node8"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert_eq!(super::fold_hosts(&hosts), "node[08-09],node8");
}

#[test]
fn folding_leaves_a_name_without_digits_alone() {
    let hosts: Vec<String> = ["edge", "relay01"].into_iter().map(str::to_owned).collect();
    assert_eq!(super::fold_hosts(&hosts), "edge,relay01");
}

#[test]
fn a_repeated_name_folds_to_one_entry() {
    let hosts = vec!["edge".to_owned(), "edge".to_owned(), "relay01".to_owned()];
    assert_eq!(super::fold_hosts(&hosts), "edge,relay01");
}

#[test]
fn a_single_host_does_not_grow_brackets() {
    assert_eq!(super::fold_hosts(&["queue1".to_owned()]), "queue1");
}

#[test]
fn folding_round_trips_through_expansion() {
    let hosts: Vec<String> = (1..=10).map(|n| format!("queue{n}")).collect();
    let folded = super::fold_hosts(&hosts);
    assert_eq!(folded, "queue[1-10]");
    assert_eq!(hostset::expand_rangeset(&folded).unwrap(), hosts);
}

#[test]
fn the_exit_code_classifies_the_fan_out_not_the_payload() {
    let all_ok = Summary::of(&results());
    assert_eq!(all_ok.exit_code(), ExitCode::Success);

    let mixed = Summary::of(&[
        HostResult::ok("a", 0, String::new(), 1),
        HostResult::ok("b", 42, String::new(), 1),
    ]);
    assert_eq!(mixed.exit_code(), ExitCode::PartialFailure);

    let all_bad = Summary::of(&[HostResult::ok("a", 1, String::new(), 1)]);
    assert_eq!(all_bad.exit_code(), ExitCode::TotalFailure);
}

#[test]
fn unreachable_hosts_are_their_own_class() {
    let all_unreachable = Summary::of(&[
        HostResult::unreachable("a", "timed out", 1),
        HostResult::unreachable("b", "timed out", 1),
    ]);
    assert_eq!(all_unreachable.unreachable, 2);
    assert_eq!(all_unreachable.exit_code(), ExitCode::TotalFailure);

    let some_unreachable = Summary::of(&[
        HostResult::ok("a", 0, String::new(), 1),
        HostResult::unreachable("b", "timed out", 1),
    ]);
    assert_eq!(some_unreachable.exit_code(), ExitCode::PartialFailure);
}

#[test]
fn an_expression_matching_no_hosts_is_a_usage_error_rather_than_a_success() {
    assert_eq!(Summary::default().exit_code(), ExitCode::Usage);
}

// ---- documented reference shapes ----------------------------------------------

#[test]
fn the_result_envelope_matches_its_documented_shape() {
    let envelope = Envelope::new(
        "run",
        vec![HostResult::ok("queue1", 0, "aarch64\n".to_owned(), 412)],
    );
    let json = serde_json::to_value(&envelope).unwrap();
    let expected = serde_json::json!({
        "schema": "spacedeck/v1",
        "ok": true,
        "command": "run",
        "results": [{
            "host": "queue1",
            "status": "ok",
            "exit": 0,
            "stdout": "aarch64\n",
            "duration_ms": 412
        }],
        "summary": { "total": 1, "ok": 1, "failed": 0, "unreachable": 0 }
    });
    assert_eq!(json, expected);
}

#[test]
fn the_stream_events_match_their_documented_shapes() {
    let line = StreamEvent::line("queue1", Stream::Stdout, "epoch 3");
    assert_eq!(
        serde_json::to_value(&line).unwrap(),
        serde_json::json!({
            "schema": "spacedeck/v1",
            "type": "line",
            "host": "queue1",
            "stream": "stdout",
            "text": "epoch 3"
        })
    );

    let done = StreamEvent::host_done(&HostResult::ok("queue1", 0, String::new(), 412));
    assert_eq!(
        serde_json::to_value(&done).unwrap(),
        serde_json::json!({
            "schema": "spacedeck/v1",
            "type": "host_done",
            "host": "queue1",
            "exit": 0,
            "status": "ok",
            "duration_ms": 412
        })
    );

    // A host that never ran says why, in the same words as the envelope.
    let mut down = HostResult::ok("queue2", 0, String::new(), 30_000);
    down.status = HostStatus::Unreachable;
    down.exit = None;
    down.error = Some("could not reach queue2".to_owned());
    down.retryable = Some(true);
    assert_eq!(
        serde_json::to_value(StreamEvent::host_done(&down)).unwrap(),
        serde_json::json!({
            "schema": "spacedeck/v1",
            "type": "host_done",
            "host": "queue2",
            "status": "unreachable",
            "duration_ms": 30_000,
            "error": "could not reach queue2",
            "retryable": true
        })
    );

    let summary = StreamEvent::summary(Summary {
        total: 8,
        ok: 8,
        ..Summary::default()
    });
    assert_eq!(
        serde_json::to_value(&summary).unwrap(),
        serde_json::json!({
            "schema": "spacedeck/v1",
            "type": "summary",
            "ok": true,
            "summary": { "total": 8, "ok": 8, "failed": 0, "unreachable": 0 }
        })
    );

    // A stream refused after it began closes with the refusal's class,
    // as the verb's error envelope would carry it.
    let refused = StreamEvent::refused_summary(
        Summary {
            total: 1,
            ..Summary::default()
        },
        StreamRefusal {
            error: "the rendered script is too large".to_owned(),
            code: Some(ErrorCode::InvalidArguments),
            host: None,
            retryable: Some(false),
        },
    );
    assert_eq!(
        serde_json::to_value(&refused).unwrap(),
        serde_json::json!({
            "schema": "spacedeck/v1",
            "type": "summary",
            "ok": false,
            "summary": { "total": 1, "ok": 0, "failed": 0, "unreachable": 0 },
            "error": "the rendered script is too large",
            "code": "invalid_arguments",
            "retryable": false
        })
    );
}

/// A closing `summary` written before the refusal fields existed still
/// parses, and reads as no refusal.
#[test]
fn an_old_summary_line_without_a_refusal_still_parses() {
    let line = r#"{"schema":"spacedeck/v1","type":"summary","ok":false,"summary":{"total":1,"ok":0,"failed":1,"unreachable":0}}"#;
    let event: StreamEvent = serde_json::from_str(line).unwrap();
    let StreamEvent::Summary {
        error,
        code,
        host,
        retryable,
        ..
    } = event
    else {
        panic!("not a summary: {event:?}");
    };
    assert_eq!((error, code, host, retryable), (None, None, None, None));
}

/// A `host_done` written before `error` existed still parses:
/// the field is additive, so an old stream reads as it always did.
#[test]
fn an_old_host_done_line_without_error_still_parses() {
    let line = r#"{"schema":"spacedeck/v1","type":"host_done","host":"queue1","exit":0,"status":"ok","duration_ms":412}"#;
    let event: StreamEvent = serde_json::from_str(line).unwrap();
    let StreamEvent::HostDone { error, status, .. } = event else {
        panic!("not a host_done: {event:?}");
    };
    assert_eq!(error, None);
    assert_eq!(status, HostStatus::Ok);
}

#[test]
fn every_object_in_both_shapes_carries_the_schema_key() {
    let envelope = serde_json::to_value(Envelope::new("run", results())).unwrap();
    assert_eq!(envelope["schema"], SCHEMA);
    for event in [
        StreamEvent::line("a", Stream::Stderr, "x"),
        StreamEvent::host_done(&HostResult::ok("a", 0, String::new(), 1)),
        StreamEvent::sample(HostSample::default()),
        StreamEvent::summary(Summary::default()),
    ] {
        assert_eq!(serde_json::to_value(&event).unwrap()["schema"], SCHEMA);
    }
}

#[test]
fn the_envelope_survives_a_round_trip_through_json() {
    let envelope = Envelope::new("run", results());
    let text = serde_json::to_string(&envelope).unwrap();
    let back: Envelope = serde_json::from_str(&text).unwrap();
    assert_eq!(back, envelope);
}

/// The wire form and the accessor are the same string, for every code.
///
/// The generated page computes `snake_case(ident)`, serde renames by the
/// same rule, and `as_str` is written out by hand; this is what stops the
/// three from drifting apart, which would leave the documented code and
/// the sent code different words for the same refusal.
#[test]
fn every_refusal_code_serialises_as_the_string_it_reports() {
    use ErrorCode::{
        Internal, InvalidArguments, InvalidHostSet, InvalidManifest, MatchedNothing, NoExec,
        NotFound, PlanRefused, PlanRequired, TooManyHosts, UnknownGroup, UnknownHost, Unreachable,
    };

    // Every variant, listed so that adding one without a thought here does
    // not compile.
    let all = [
        UnknownHost,
        UnknownGroup,
        MatchedNothing,
        TooManyHosts,
        NoExec,
        InvalidHostSet,
        InvalidManifest,
        InvalidArguments,
        PlanRequired,
        PlanRefused,
        NotFound,
        Unreachable,
        Internal,
    ];
    for code in all {
        let wire = serde_json::to_string(&code).unwrap();
        assert_eq!(
            wire,
            format!("\"{}\"", code.as_str()),
            "{code:?} serialises as {wire} but reports {}",
            code.as_str()
        );
        assert_eq!(code.to_string(), code.as_str());
    }
}

/// The mapping that matters most: four different things to do about a host
/// set, and they used to differ only in prose.
#[test]
fn a_host_set_refusal_carries_which_kind_it_was() {
    use crate::hostset::HostSetError as E;

    let cases = [
        (
            E::UnknownHost {
                host: "qeuue1".to_owned(),
                hint: String::new(),
            },
            ErrorCode::UnknownHost,
        ),
        (
            E::MatchedNothing {
                expression: "%gpu".to_owned(),
            },
            ErrorCode::MatchedNothing,
        ),
        (
            E::TooManyHosts { count: 9, cap: 4 },
            ErrorCode::TooManyHosts,
        ),
        (
            E::NoExec {
                refusal: "login is tagged no-exec".to_owned(),
            },
            ErrorCode::NoExec,
        ),
        (E::Empty, ErrorCode::InvalidHostSet),
    ];
    for (error, expected) in cases {
        assert_eq!(ErrorCode::from(&error), expected, "{error}");
    }
}

#[cfg(feature = "system")]
#[test]
fn coordinated_run_selection_errors_keep_existing_error_codes() {
    use crate::schedule::{ResumeError as R, SubmitError};

    let run_id = RunId::parse("a".repeat(64)).unwrap();
    let cases = [
        (
            R::AmbiguousRuns {
                name: "sweep".to_owned(),
                run_ids: vec![run_id.clone()],
            },
            ErrorCode::InvalidArguments,
        ),
        (
            R::UnknownRun {
                name: "sweep".to_owned(),
                run_id: run_id.clone(),
            },
            ErrorCode::NotFound,
        ),
        (
            R::LegacyPlacementRefused {
                name: "sweep".to_owned(),
            },
            ErrorCode::InvalidArguments,
        ),
        (
            R::RunCapIncrease {
                run_id: run_id.clone(),
                persisted: 2,
                requested: 3,
            },
            ErrorCode::InvalidArguments,
        ),
    ];
    for (error, expected) in cases {
        assert_eq!(ErrorCode::from(&error), expected, "{error}");
    }

    let submit = SubmitError::RunSelection(Box::new(R::UnknownRun {
        name: "sweep".to_owned(),
        run_id,
    }));
    assert_eq!(ErrorCode::from(&submit), ErrorCode::NotFound);
}

#[cfg(feature = "system")]
#[test]
fn acknowledged_run_progress_preserves_its_source_error_code() {
    let error = JobClientError::AcknowledgedRunProgress {
        run_id: RunId::parse("a".repeat(64)).expect("valid run ID"),
        member_id: "member-1".to_owned(),
        job_id: "job-1".to_owned(),
        host: "target".to_owned(),
        source: Box::new(JobClientError::Transport(TransportError::Unreachable {
            host: "authority".to_owned(),
            message: "connection refused".to_owned(),
        })),
    };

    assert_eq!(ErrorCode::from(&error), ErrorCode::Unreachable);
}

#[cfg(feature = "system")]
#[test]
fn partial_gang_launch_preserves_its_source_error_code() {
    let error = JobClientError::PartialGangLaunch {
        submission_id: "sweep-1".to_owned(),
        acknowledged: vec![GangRankAcknowledgement {
            rank: 0,
            host: "rank-host".to_owned(),
            job_id: JobId::parse("sd-00000000000000000000000000").expect("valid job ID"),
            origin: SubmitOrigin::Created,
        }],
        source: Box::new(JobClientError::Transport(TransportError::Unreachable {
            host: "failure-host".to_owned(),
            message: "connection refused".to_owned(),
        })),
    };

    assert_eq!(ErrorCode::from(&error), ErrorCode::Unreachable);
}

#[cfg(feature = "system")]
#[test]
fn a_launch_the_caller_shaped_wrong_is_invalid_arguments() {
    use crate::jobs::JobClientError as E;
    use crate::launch::LaunchError as L;

    for refusal in [L::ContainsNul, L::EmptyCommand] {
        assert_eq!(
            ErrorCode::from(&E::Launch(refusal)),
            ErrorCode::InvalidArguments
        );
    }
    let metadata = E::Launch(L::Metadata {
        message: "x".to_owned(),
    });
    assert_eq!(ErrorCode::from(&metadata), ErrorCode::Internal);
    // A gang that fitted but lost its reservations is not the caller's.
    assert_eq!(
        ErrorCode::from(&SubmitError::GangReservationRefused),
        ErrorCode::Internal
    );
}

/// The codes survive the HTTP face's text crossing.
#[test]
fn the_reservation_and_identity_codes_read_back_from_their_wire_form() {
    for (code, wire) in [
        (ErrorCode::NoEligibleHost, "no_eligible_host"),
        (ErrorCode::IdentityMismatch, "identity_mismatch"),
    ] {
        assert_eq!(code.as_str(), wire);
        assert_eq!(wire.parse::<ErrorCode>(), Ok(code));
        assert_eq!(serde_json::to_value(code).unwrap(), wire);
    }
}

#[cfg(feature = "system")]
#[test]
fn partial_gang_cleanup_keeps_the_existing_internal_classification() {
    use crate::jobs::JobClientError as E;

    let error = E::PartialGangLaunch {
        submission_id: "sweep-1".to_owned(),
        acknowledged: vec![GangRankAcknowledgement {
            rank: 0,
            host: "rank-host".to_owned(),
            job_id: JobId::parse("sd-00000000000000000000000000").expect("valid job ID"),
            origin: SubmitOrigin::Created,
        }],
        source: Box::new(E::GangCleanupUnresolved {
            submission_id: "sweep-1".to_owned(),
            source: Box::new(E::Transport(TransportError::Unreachable {
                host: "failure-host".to_owned(),
                message: "connection refused".to_owned(),
            })),
            unresolved: 1,
            first_job_id: "rank-0-job".to_owned(),
            reason: "cancel was not confirmed".to_owned(),
        }),
    };

    assert_eq!(error.host(), Some("failure-host"));
    assert_eq!(ErrorCode::from(&error), ErrorCode::Internal);
    assert!(matches!(
        &error,
        E::PartialGangLaunch { source, .. }
            if matches!(
                source.as_ref(),
                E::GangCleanupUnresolved { source, .. }
                    if matches!(source.as_ref(), E::Transport(_))
            )
    ));
}

#[cfg(feature = "system")]
#[test]
fn peek_wrapped_session_errors_keep_their_error_code_classification() {
    use crate::jobs::JobClientError;
    use crate::session::SessionError;

    let cases = [
        (
            SessionError::MalformedTarget {
                text: "edge".to_owned(),
            },
            ErrorCode::InvalidArguments,
        ),
        (
            SessionError::MalformedName {
                name: "bad\nname".to_owned(),
            },
            ErrorCode::InvalidArguments,
        ),
        (
            SessionError::NoSuchSession {
                name: "missing".to_owned(),
                host: "edge".to_owned(),
            },
            ErrorCode::NotFound,
        ),
        (
            SessionError::MalformedPeek {
                host: "edge".to_owned(),
                reason: "invalid base64".to_owned(),
            },
            ErrorCode::Internal,
        ),
    ];

    for (session, expected) in cases {
        let wrapped = JobClientError::Session(session);
        assert_eq!(
            ErrorCode::from(&wrapped),
            expected,
            "wrapped session error was classified incorrectly"
        );
    }

    let transport = JobClientError::Session(SessionError::Transport {
        host: "edge".to_owned(),
        name: "pane".to_owned(),
        source: TransportError::Unreachable {
            host: "edge".to_owned(),
            message: "offline".to_owned(),
        },
    });
    assert_eq!(ErrorCode::from(&transport), ErrorCode::Unreachable);
}
