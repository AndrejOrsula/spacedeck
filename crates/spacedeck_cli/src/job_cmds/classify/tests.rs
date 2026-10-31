//! Tests for failure classification.

use crate::error::CliError;
use crate::job_cmds::test_support::FOLLOW_JOB_ID;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::jobs::JobClientError;

#[test]
fn coordinated_resume_selector_failures_keep_typed_cli_classes() {
    let id = spacedeck::run::RunId::parse("a".repeat(64)).expect("canonical run id");
    let ambiguous = super::classify_resume(
        spacedeck::schedule::ResumeError::AmbiguousRuns {
            name: "sweep".to_owned(),
            run_ids: vec![
                id.clone(),
                spacedeck::run::RunId::parse("b".repeat(64)).expect("second run id"),
            ],
        },
        "@all",
    );
    assert_eq!(ambiguous.exit, spacedeck::contract::ExitCode::Usage);
    assert_eq!(
        ambiguous.code,
        Some(spacedeck::contract::ErrorCode::InvalidArguments)
    );
    assert!(ambiguous.message.contains("--run-id"));

    let unknown = super::classify_resume(
        spacedeck::schedule::ResumeError::UnknownRun {
            name: "sweep".to_owned(),
            run_id: id,
        },
        "@all",
    );
    assert_eq!(unknown.exit, spacedeck::contract::ExitCode::Usage);
    assert_eq!(unknown.code, Some(spacedeck::contract::ErrorCode::NotFound));

    let legacy = super::classify_resume(
        spacedeck::schedule::ResumeError::LegacyPlacementRefused {
            name: "sweep".to_owned(),
        },
        "@all",
    );
    assert_eq!(legacy.exit, spacedeck::contract::ExitCode::Usage);
    assert_eq!(
        legacy.code,
        Some(spacedeck::contract::ErrorCode::InvalidArguments)
    );
}

#[test]
fn submit_run_selection_errors_use_core_error_codes() {
    let error = super::classify_submit(&spacedeck::schedule::SubmitError::RunSelection(Box::new(
        spacedeck::schedule::ResumeError::UnknownRun {
            name: "sweep".to_owned(),
            run_id: spacedeck::run::RunId::parse("a".repeat(64)).expect("canonical run id"),
        },
    )));
    assert_eq!(error.exit, spacedeck::contract::ExitCode::Usage);
    assert_eq!(error.code, Some(spacedeck::contract::ErrorCode::NotFound));
}

/// A token owned by a different submission carries the shared code the
/// served faces send; one another client is claiming stays retryable.
#[test]
fn submit_token_errors_carry_the_shared_classification() {
    let conflict = super::classify_submit(&spacedeck::schedule::SubmitError::TokenConflict {
        token: "t".to_owned(),
        owner: "o".to_owned(),
    });
    assert_eq!(conflict.exit, spacedeck::contract::ExitCode::Usage);
    assert_eq!(
        conflict.code,
        Some(spacedeck::contract::ErrorCode::InvalidArguments)
    );

    let pending = super::classify_submit(&spacedeck::schedule::SubmitError::TokenPending {
        token: "t".to_owned(),
    });
    assert_eq!(pending.exit, spacedeck::contract::ExitCode::Usage);
    assert_eq!(pending.retryable, Some(true));
}

fn unreachable_edge() -> JobClientError {
    JobClientError::Transport(spacedeck::transport::TransportError::Unreachable {
        host: "edge".to_owned(),
        message: "connection refused".to_owned(),
    })
}

#[test]
fn a_failure_summary_carries_the_error_class_when_it_is_known() {
    // The closing `summary` of a drain that failed says what the error
    // envelope of a non-streaming verb would: code, host, retryability.
    let body = super::failure_summary("submit", &CliError::from(unreachable_edge()), false, false);
    assert_eq!(body["type"], "summary");
    assert_eq!(body["ok"], false);
    assert_eq!(body["command"], "submit");
    assert_eq!(body["code"], "unreachable");
    assert_eq!(body["host"], "edge");
    assert_eq!(body["retryable"], true);
    assert_eq!(body["placed_before_failure"], false);

    // Unknown is absent, never null.
    let plain = super::failure_summary("resume", &CliError::usage("no class"), true, false);
    assert!(plain.get("code").is_none(), "{plain}");
    assert!(plain.get("host").is_none(), "{plain}");
    assert!(plain.get("retryable").is_none(), "{plain}");
    assert_eq!(plain["placed_before_failure"], true);
}

#[test]
fn a_gang_host_closed_before_the_first_rank_names_that_host() {
    // The served faces keep the closed host; `submit --json` must too.
    // Whether a retry succeeds depends on the host's window, so
    // retryability stays unknown.
    let error = spacedeck::schedule::SubmitError::Client(JobClientError::GangHostClosed {
        rank: 1,
        host: "queue3".to_owned(),
        reason: "outside its window".to_owned(),
    });
    let body = super::failure_summary("submit", &super::classify_submit(&error), false, false);
    assert_eq!(body["code"], "no_eligible_host");
    assert_eq!(body["host"], "queue3");
    assert!(body.get("retryable").is_none(), "{body}");
}

#[test]
fn ambiguous_submit_errors_never_use_the_nothing_executed_code() {
    let launch = spacedeck::jobs::JobClientError::LaunchIndeterminate {
        id: "sd-01M0Q9KG24AKFRJAP7M14T8P3F".to_owned(),
        host: "edge".to_owned(),
        reason: "ack lost".to_owned(),
    };
    assert!(super::submission_error_is_indeterminate(&launch));
    let cleanup = spacedeck::jobs::JobClientError::GangCleanupUnresolved {
        submission_id: "submission-a".to_owned(),
        source: Box::new(spacedeck::jobs::JobClientError::NoCapacity {
            host: "edge".to_owned(),
            wanted: 1,
        }),
        unresolved: 1,
        first_job_id: "sd-01M0Q9KG24AKFRJAP7M14T8P3F".to_owned(),
        reason: "cancellation returned Unkillable".to_owned(),
    };
    assert!(super::submission_error_is_indeterminate(&cleanup));
    for progress in [
        spacedeck::jobs::JobClientError::SubmissionRecordUnavailable {
            host: "authority".to_owned(),
            message: "progress acknowledgement lost".to_owned(),
        },
        spacedeck::jobs::JobClientError::SubmissionRecordConflict {
            host: "authority".to_owned(),
            expected: "before".to_owned(),
            actual: "after".to_owned(),
        },
    ] {
        assert!(super::submission_error_is_indeterminate(&progress));
    }
    assert!(!super::submission_error_is_indeterminate(
        &spacedeck::jobs::JobClientError::NoCapacity {
            host: "edge".to_owned(),
            wanted: 1,
        }
    ));
}

#[test]
fn acknowledged_run_progress_loss_is_indeterminate_before_observer_placement() {
    let run_id = spacedeck::run::RunId::parse("c".repeat(64)).expect("canonical run id");
    let job_id = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
    let error = spacedeck::jobs::JobClientError::AcknowledgedRunProgress {
        run_id: run_id.clone(),
        member_id: "member-7".to_owned(),
        job_id: job_id.to_owned(),
        host: "acknowledged-target".to_owned(),
        source: Box::new(spacedeck::jobs::JobClientError::RunSidecarUnavailable {
            host: "authority-store".to_owned(),
            message: "write acknowledgement was lost".to_owned(),
        }),
    };

    assert_eq!(error.host(), Some("authority-store"));

    let classified = super::CliError::from(error.clone());
    assert_eq!(classified.exit, spacedeck::contract::ExitCode::TotalFailure);
    assert_eq!(
        classified.code,
        Some(spacedeck::contract::ErrorCode::Internal)
    );
    assert_eq!(classified.host.as_deref(), Some("authority-store"));
    assert_eq!(classified.retryable, Some(false));
    for context in [run_id.as_str(), "member-7", job_id, "acknowledged-target"] {
        assert!(
            classified.message.contains(context),
            "classified error lost context {context:?}: {}",
            classified.message
        );
    }
    let indeterminate = super::submission_error_is_indeterminate(&error);
    assert!(
        indeterminate,
        "acknowledged target work makes progress loss indeterminate"
    );
    let summary = super::failure_summary("submit", &classified, false, indeterminate);
    assert_eq!(summary["indeterminate"], true);
    assert_eq!(summary["placed_before_failure"], false);
    assert_eq!(summary["host"], "authority-store");
    assert_eq!(summary["retryable"], false);
    assert_eq!(summary["error"], classified.message);
}

#[test]
fn a_job_that_is_not_there_is_not_found_with_its_code() {
    let missing = JobClientError::NoSuchJob {
        id: FOLLOW_JOB_ID.to_owned(),
        host: "edge".to_owned(),
        message: "no job directory on this host".to_owned(),
    };

    // The seam `watch` reads its snapshot through, and the same
    // `From<JobClientError>` every reader and the cancel loop use.
    let error = super::classify_gang_watch(spacedeck::ops::GangWatchError::Polling(missing));

    // Amended a job that is not there is the caller's error, exit 2
    // with the `not_found` code that says why.
    assert_eq!(error.exit, ExitCode::Usage);
    assert_eq!(error.code, Some(ErrorCode::NotFound));
    assert_eq!(error.host, None);
    assert_eq!(error.retryable, None);
}

#[test]
fn an_incomplete_prefix_scan_is_a_fleet_failure_with_its_host_and_never_exits_two() {
    let error = super::classify_fleet(
        spacedeck::ops::FleetError::transport("cannot safely resolve job prefix", true)
            .on_host("down"),
    );
    assert_eq!(error.exit, ExitCode::TotalFailure);
    assert_eq!(error.code, Some(ErrorCode::Unreachable));
    assert_eq!(error.host.as_deref(), Some("down"));
    assert_eq!(error.retryable, Some(true));

    let refused = super::classify_fleet(spacedeck::ops::FleetError::refused("ambiguous"));
    assert_eq!(refused.exit, ExitCode::Usage);
    // Every refusal carries a code, and malformed input is this one.
    assert_eq!(refused.code, Some(ErrorCode::InvalidArguments));

    let missing = super::classify_fleet(spacedeck::ops::FleetError::not_found("no job"));
    assert_eq!(missing.exit, ExitCode::Usage);
    assert_eq!(missing.code, Some(ErrorCode::NotFound));
}

#[test]
fn a_manifest_that_cannot_be_prepared_is_a_usage_error_with_its_code() {
    let path = std::path::Path::new("train.toml");
    let parse = super::classify_prepare(
        path,
        &spacedeck::schedule::PrepareError::Parse("bad toml".to_owned()),
    );
    assert_eq!(parse.exit, ExitCode::Usage);
    assert_eq!(parse.code, Some(ErrorCode::InvalidManifest));
    assert_eq!(
        parse.message,
        super::prepare_message(
            path,
            &spacedeck::schedule::PrepareError::Parse("bad toml".to_owned())
        )
    );

    let hosts = super::classify_prepare(
        path,
        &spacedeck::schedule::PrepareError::Hosts("unknown host".to_owned()),
    );
    assert_eq!(hosts.exit, ExitCode::Usage);
    assert_eq!(hosts.code, Some(ErrorCode::InvalidHostSet));
}
