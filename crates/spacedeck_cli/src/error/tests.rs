use super::{
    CliError, ErrorCode, ExitCode, HostSetError, JobClientError, SessionError, TransportError,
    WorkflowError,
};
use spacedeck::job::JobId;
use spacedeck::jobs::{GangRankAcknowledgement, SubmitOrigin};

#[test]
fn a_workflow_refusal_is_internal_only_when_the_target_reports_its_own_fault() {
    let refused = |code: &str| {
        CliError::from(WorkflowError::Refused {
            code: code.to_owned(),
            message: "m".to_owned(),
        })
    };
    let busy = refused("busy");
    assert_eq!(busy.exit, ExitCode::TotalFailure);
    assert_eq!(busy.code, Some(ErrorCode::InvalidArguments));
    let unknown = refused("a_code_from_the_future");
    assert_eq!(unknown.code, Some(ErrorCode::InvalidArguments));
    for code in [
        "corrupt_state",
        "state_io",
        "unsupported_platform",
        "uncertain",
    ] {
        let fault = refused(code);
        assert_eq!(fault.exit, ExitCode::TotalFailure, "{code}");
        assert_eq!(fault.code, Some(ErrorCode::Internal), "{code}");
        assert!(fault.to_string().contains(code), "{code}");
    }
}

#[test]
fn a_plain_message_is_a_usage_error_with_no_classification() {
    let e = CliError::from("bad flag".to_owned());
    assert_eq!(e.exit, ExitCode::Usage);
    assert_eq!(e.code, None);
    assert_eq!(e.to_string(), "bad flag");
}

#[test]
fn a_transport_failure_never_claims_nothing_was_executed() {
    let e = CliError::from(TransportError::Unreachable {
        host: "edge".into(),
        message: "connection refused".into(),
    });
    assert_eq!(e.exit, ExitCode::TotalFailure);
    assert_eq!(e.code, Some(ErrorCode::Unreachable));
    assert_eq!(e.host.as_deref(), Some("edge"));
    assert_eq!(e.retryable, Some(true));
}

#[test]
fn a_job_client_failure_exits_by_its_code() {
    let e = CliError::from(JobClientError::NoSuchJob {
        host: "edge".into(),
        id: "j-nosuch".into(),
        message: "no such job".into(),
    });
    assert_eq!(
        e.exit,
        ExitCode::Usage,
        "a job that is not there is the caller's error"
    );
    assert_eq!(e.code, Some(ErrorCode::NotFound));
    assert_eq!(e.host, None);
    assert_eq!(e.retryable, None);

    let e = CliError::from(JobClientError::Transport(TransportError::TimedOut {
        host: "edge".into(),
        timeout_ms: 1000,
    }));
    assert_eq!(e.exit, ExitCode::TotalFailure);
    assert_eq!(e.code, Some(ErrorCode::Unreachable));
    assert_eq!(e.host.as_deref(), Some("edge"));
    assert_eq!(e.retryable, Some(false));
}

#[test]
fn partial_gang_launch_preserves_source_class_and_failure_host_without_retry() {
    let error = JobClientError::PartialGangLaunch {
        submission_id: "submission-a".to_owned(),
        acknowledged: vec![GangRankAcknowledgement {
            rank: 0,
            host: "alpha".to_owned(),
            job_id: JobId::mint(),
            origin: SubmitOrigin::Created,
        }],
        source: Box::new(JobClientError::RemoteFailed {
            operation: "launch gang rank".to_owned(),
            host: "beta".to_owned(),
            exit: 23,
            stderr: "rank launch refused".to_owned(),
        }),
    };

    let classified = CliError::from(error);
    assert_eq!(classified.exit, ExitCode::TotalFailure);
    assert_eq!(classified.code, Some(ErrorCode::Internal));
    assert_eq!(classified.host.as_deref(), Some("beta"));
    assert_eq!(classified.retryable, Some(false));
    assert!(classified.message.contains("submission-a"));
    assert!(classified.message.contains("rank launch refused"));
}

#[test]
fn a_host_set_mistake_is_exit_two_with_its_code() {
    let e = CliError::from(HostSetError::Empty);
    assert_eq!(e.exit, ExitCode::Usage);
    assert_eq!(e.code, Some(ErrorCode::InvalidHostSet));
}

/// Every code, so moving one between the classes fails here: the exit
/// status is part of the CLI contract agents branch on.
#[test]
fn usage_codes_exit_two_and_the_rest_exit_three() {
    let usage = [
        ErrorCode::InvalidArguments,
        ErrorCode::InvalidManifest,
        ErrorCode::InvalidHostSet,
        ErrorCode::UnknownHost,
        ErrorCode::UnknownGroup,
        ErrorCode::MatchedNothing,
        ErrorCode::TooManyHosts,
        ErrorCode::NoExec,
        ErrorCode::NoEligibleHost,
        ErrorCode::IdentityMismatch,
        ErrorCode::PlanRequired,
        ErrorCode::PlanRefused,
        ErrorCode::NotFound,
    ];
    for code in usage {
        assert_eq!(super::exit_for(code), ExitCode::Usage, "{code:?}");
    }
    for code in [ErrorCode::Unreachable, ErrorCode::Internal] {
        assert_eq!(super::exit_for(code), ExitCode::TotalFailure, "{code:?}");
    }
}

#[test]
fn not_found_is_the_callers_error_and_says_so() {
    // As amended: what is not there was never run, so exit 2, and
    // the code tells an agent it was the name and not the fleet.
    let e = CliError::not_found("no such thing".to_owned());
    assert_eq!(e.exit, ExitCode::Usage);
    assert_eq!(e.code, Some(ErrorCode::NotFound));
    assert_eq!(
        CliError::classified("gone".to_owned(), ErrorCode::NotFound).exit,
        ExitCode::Usage
    );

    let e = CliError::from(SessionError::NoSuchSession {
        name: "train".into(),
        host: "edge".into(),
    });
    assert_eq!(e.exit, ExitCode::Usage);
    assert_eq!(e.code, Some(ErrorCode::NotFound));
    assert_eq!(e.host.as_deref(), Some("edge"));
}

fn assert_session_error_class(
    error: SessionError,
    code: ErrorCode,
    exit: ExitCode,
    host: Option<&str>,
    retryable: Option<bool>,
) {
    let direct = CliError::from(error.clone());
    let wrapped = CliError::from(JobClientError::Session(error));
    for classified in [&direct, &wrapped] {
        assert_eq!(classified.code, Some(code));
        assert_eq!(classified.exit, exit);
        assert_eq!(classified.host.as_deref(), host);
        assert_eq!(classified.retryable, retryable);
    }
    assert_eq!(direct.code, wrapped.code);
    assert_eq!(direct.exit, wrapped.exit);
    assert_eq!(direct.host, wrapped.host);
    assert_eq!(direct.retryable, wrapped.retryable);
}

#[test]
fn direct_and_job_client_peek_errors_preserve_the_session_cause() {
    assert_session_error_class(
        SessionError::MalformedPeek {
            host: "local".to_owned(),
            reason: "invalid base64".to_owned(),
        },
        ErrorCode::Internal,
        ExitCode::TotalFailure,
        Some("local"),
        Some(false),
    );

    assert_session_error_class(
        SessionError::NoSuchSession {
            name: "missing".to_owned(),
            host: "local".to_owned(),
        },
        ErrorCode::NotFound,
        ExitCode::Usage,
        Some("local"),
        None,
    );

    assert_session_error_class(
        SessionError::MalformedName {
            name: "bad\nname".to_owned(),
        },
        ErrorCode::InvalidArguments,
        ExitCode::Usage,
        None,
        None,
    );
}

#[test]
fn session_peek_transport_keeps_the_source_host_and_retryability_when_wrapped() {
    assert_session_error_class(
        SessionError::Transport {
            host: "alias".to_owned(),
            name: "peek-session".to_owned(),
            source: TransportError::TimedOut {
                host: "sourcehost".to_owned(),
                timeout_ms: 1000,
            },
        },
        ErrorCode::Unreachable,
        ExitCode::TotalFailure,
        Some("sourcehost"),
        Some(false),
    );
}

#[test]
fn an_identity_mismatch_names_its_host_and_is_never_retryable() {
    // Asking again reaches the same machine.
    let error = CliError::from(JobClientError::IdentityMismatch {
        host: "queue3".to_owned(),
        field: "machine_id",
        expected: "a".to_owned(),
        probed: "b".to_owned(),
    });
    assert_eq!(error.code, Some(ErrorCode::IdentityMismatch));
    assert_eq!(error.exit, ExitCode::Usage);
    assert_eq!(error.host.as_deref(), Some("queue3"));
    assert_eq!(error.retryable, Some(false));
}

#[test]
fn peek_remote_failure_retains_its_host_in_the_cli_error() {
    let error = CliError::from(JobClientError::RemoteFailed {
        operation: "peek".to_owned(),
        host: "local".to_owned(),
        exit: 70,
        stderr: "dump failed".to_owned(),
    });
    assert_eq!(error.code, Some(ErrorCode::Internal));
    assert_eq!(error.exit, ExitCode::TotalFailure);
    assert_eq!(error.host.as_deref(), Some("local"));
    assert_eq!(error.retryable, Some(false));
}

/// A legacy scan refused over its declaration ran nothing (exit 2); one that
/// reached an authority and could not read it names that authority (exit 3).
#[test]
fn a_legacy_scan_failure_is_classed_by_whether_an_authority_was_contacted() {
    use spacedeck::token_migration::LegacyScanError;

    let unavailable = CliError::from(LegacyScanError::AuthorityUnavailable {
        authority: "old_a".to_owned(),
        message: "connection refused".to_owned(),
    });
    assert_eq!(unavailable.exit, ExitCode::TotalFailure);
    assert_eq!(unavailable.code, Some(ErrorCode::Unreachable));
    assert_eq!(unavailable.host.as_deref(), Some("old_a"));
    assert_eq!(unavailable.retryable, Some(true));
    assert!(
        unavailable.message.contains("connection refused"),
        "{unavailable}"
    );

    for unread in [
        LegacyScanError::ReadFailed {
            authority: "old_b".to_owned(),
            exit: Some(1),
            message: "denied".to_owned(),
        },
        LegacyScanError::OutputTruncated {
            authority: "old_b".to_owned(),
        },
        LegacyScanError::MissingTokenRoot {
            authority: "old_b".to_owned(),
        },
    ] {
        let error = CliError::from(unread);
        assert_eq!(error.exit, ExitCode::TotalFailure, "{error}");
        assert_eq!(error.code, Some(ErrorCode::Unreachable), "{error}");
        assert_eq!(error.host.as_deref(), Some("old_b"), "{error}");
        assert_eq!(error.retryable, None, "{error}");
    }

    let declared = CliError::from(LegacyScanError::DuplicateAuthority {
        authority: "old_a".to_owned(),
    });
    assert_eq!(declared.exit, ExitCode::Usage);
    assert_eq!(declared.code, Some(ErrorCode::InvalidArguments));
    assert_eq!(declared.host, None);
}
