//! Tests for failure classification.

use crate::Cli;
use crate::error::CliError;
use crate::job_cmds::Printer;
use crate::job_cmds::test_support::FOLLOW_JOB_ID;
use clap::Parser as _;
use spacedeck::contract;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::job::JobId;
use spacedeck::jobs::JobClientError;
use spacedeck::manifest::Manifest;
use spacedeck::ops::{FleetError, GangWatchError};
use spacedeck::run::RunId;
use spacedeck::schedule::{CoordinatedResumeError, PrepareError, ResumeError, SubmitError};
use spacedeck::transport::TransportError;
use std::path::Path;
use std::sync::atomic::AtomicUsize;

#[test]
fn coordinated_resume_selector_failures_keep_typed_cli_classes() {
    let id = RunId::parse("a".repeat(64)).expect("canonical run id");
    let ambiguous = super::classify_resume(
        ResumeError::AmbiguousRuns {
            name: "sweep".to_owned(),
            run_ids: vec![
                id.clone(),
                RunId::parse("b".repeat(64)).expect("second run id"),
            ],
        },
        "@all",
    );
    assert_eq!(ambiguous.exit, contract::ExitCode::Usage);
    assert_eq!(ambiguous.code, Some(ErrorCode::InvalidArguments));
    assert!(ambiguous.message.contains("--run-id"));

    let unknown = super::classify_resume(
        ResumeError::UnknownRun {
            name: "sweep".to_owned(),
            run_id: id,
        },
        "@all",
    );
    assert_eq!(unknown.exit, contract::ExitCode::Usage);
    assert_eq!(unknown.code, Some(ErrorCode::NotFound));

    let legacy = super::classify_resume(
        ResumeError::LegacyPlacementRefused {
            name: "sweep".to_owned(),
        },
        "@all",
    );
    assert_eq!(legacy.exit, contract::ExitCode::Usage);
    assert_eq!(legacy.code, Some(ErrorCode::InvalidArguments));
}

#[test]
fn submit_run_selection_errors_use_core_error_codes() {
    let error = super::classify_submit(&SubmitError::RunSelection(Box::new(
        ResumeError::UnknownRun {
            name: "sweep".to_owned(),
            run_id: RunId::parse("a".repeat(64)).expect("canonical run id"),
        },
    )));
    assert_eq!(error.exit, contract::ExitCode::Usage);
    assert_eq!(error.code, Some(ErrorCode::NotFound));
}

/// A token owned by a different submission carries the shared code the
/// served faces send; one another client is claiming stays retryable.
#[test]
fn submit_token_errors_carry_the_shared_classification() {
    let conflict = super::classify_submit(&SubmitError::TokenConflict {
        token: "t".to_owned(),
        owner: "o".to_owned(),
    });
    assert_eq!(conflict.exit, contract::ExitCode::Usage);
    assert_eq!(conflict.code, Some(ErrorCode::InvalidArguments));

    let pending = super::classify_submit(&SubmitError::TokenPending {
        token: "t".to_owned(),
    });
    assert_eq!(pending.exit, contract::ExitCode::Usage);
    assert_eq!(pending.retryable, Some(true));
}

fn unreachable_edge() -> JobClientError {
    JobClientError::Transport(TransportError::Unreachable {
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
    let plain = super::failure_summary(
        "resume",
        &CliError::usage("no class".to_owned()),
        true,
        false,
    );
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
    let error = SubmitError::Client(JobClientError::GangHostClosed {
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
    let launch = JobClientError::LaunchIndeterminate {
        id: "sd-01M0Q9KG24AKFRJAP7M14T8P3F".to_owned(),
        host: "edge".to_owned(),
        reason: "ack lost".to_owned(),
    };
    assert!(super::submission_error_is_indeterminate(&launch));
    let cleanup = JobClientError::GangCleanupUnresolved {
        submission_id: "submission-a".to_owned(),
        source: Box::new(JobClientError::NoCapacity {
            host: "edge".to_owned(),
            wanted: 1,
        }),
        unresolved: 1,
        first_job_id: "sd-01M0Q9KG24AKFRJAP7M14T8P3F".to_owned(),
        reason: "cancellation returned Unkillable".to_owned(),
    };
    assert!(super::submission_error_is_indeterminate(&cleanup));
    for progress in [
        JobClientError::SubmissionRecordUnavailable {
            host: "authority".to_owned(),
            message: "progress acknowledgement lost".to_owned(),
        },
        JobClientError::SubmissionRecordConflict {
            host: "authority".to_owned(),
            expected: "before".to_owned(),
            actual: "after".to_owned(),
        },
    ] {
        assert!(super::submission_error_is_indeterminate(&progress));
    }
    assert!(!super::submission_error_is_indeterminate(
        &JobClientError::NoCapacity {
            host: "edge".to_owned(),
            wanted: 1,
        }
    ));
}

#[test]
fn acknowledged_run_progress_loss_is_indeterminate_before_observer_placement() {
    let run_id = RunId::parse("c".repeat(64)).expect("canonical run id");
    let job_id = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
    let error = JobClientError::AcknowledgedRunProgress {
        run_id: run_id.clone(),
        member_id: "member-7".to_owned(),
        job_id: job_id.to_owned(),
        host: "acknowledged-target".to_owned(),
        source: Box::new(JobClientError::RunSidecarUnavailable {
            host: "authority-store".to_owned(),
            message: "write acknowledgement was lost".to_owned(),
        }),
    };

    assert_eq!(error.host(), Some("authority-store"));

    let classified = super::CliError::from(error.clone());
    assert_eq!(classified.exit, contract::ExitCode::TotalFailure);
    assert_eq!(classified.code, Some(ErrorCode::Internal));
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
    let error = super::classify_gang_watch(GangWatchError::Polling(missing));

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
        FleetError::transport("cannot safely resolve job prefix", true).on_host("down"),
    );
    assert_eq!(error.exit, ExitCode::TotalFailure);
    assert_eq!(error.code, Some(ErrorCode::Unreachable));
    assert_eq!(error.host.as_deref(), Some("down"));
    assert_eq!(error.retryable, Some(true));

    let refused = super::classify_fleet(FleetError::refused("ambiguous"));
    assert_eq!(refused.exit, ExitCode::Usage);
    // Every refusal carries a code, and malformed input is this one.
    assert_eq!(refused.code, Some(ErrorCode::InvalidArguments));

    let missing = super::classify_fleet(FleetError::not_found("no job"));
    assert_eq!(missing.exit, ExitCode::Usage);
    assert_eq!(missing.code, Some(ErrorCode::NotFound));
}

#[test]
fn a_manifest_that_cannot_be_prepared_is_a_usage_error_with_its_code() {
    let path = Path::new("train.toml");
    let parse = super::classify_prepare(path, &PrepareError::Parse("bad toml".to_owned()));
    assert_eq!(parse.exit, ExitCode::Usage);
    assert_eq!(parse.code, Some(ErrorCode::InvalidManifest));
    assert_eq!(
        parse.message,
        super::prepare_message(path, &PrepareError::Parse("bad toml".to_owned()))
    );

    let hosts = super::classify_prepare(path, &PrepareError::Hosts("unknown host".to_owned()));
    assert_eq!(hosts.exit, ExitCode::Usage);
    assert_eq!(hosts.code, Some(ErrorCode::InvalidHostSet));
}

/// Asserts one classified failure's exit, code, host and retryability.
fn assert_class(
    error: &CliError,
    exit: ExitCode,
    code: ErrorCode,
    host: Option<&str>,
    retryable: Option<bool>,
) {
    assert_eq!(error.exit, exit, "{}", error.message);
    assert_eq!(error.code, Some(code), "{}", error.message);
    assert_eq!(error.host.as_deref(), host, "{}", error.message);
    assert_eq!(error.retryable, retryable, "{}", error.message);
}

#[test]
fn resume_refusals_over_stored_state_keep_their_classes() {
    let name = || "sweep".to_owned();
    let run_id = RunId::parse("d".repeat(64)).expect("canonical run id");
    let cap = super::classify_resume(
        ResumeError::RunCapIncrease {
            run_id,
            persisted: 2,
            requested: 4,
        },
        "@all",
    );
    assert_class(
        &cap,
        ExitCode::Usage,
        ErrorCode::InvalidArguments,
        None,
        None,
    );
    assert!(
        cap.message
            .contains("immutable max_parallel 2; requested 4")
    );

    let missing = super::classify_resume(ResumeError::NotStored { name: name() }, "%gpu");
    assert_class(&missing, ExitCode::Usage, ErrorCode::NotFound, None, None);
    assert!(
        missing.message.contains("on any host matching %gpu"),
        "{}",
        missing.message
    );

    let stored = super::classify_resume(
        ResumeError::Stored {
            host: "edge".to_owned(),
            detail: "bad".to_owned(),
        },
        "@all",
    );
    assert_class(
        &stored,
        ExitCode::Usage,
        ErrorCode::InvalidManifest,
        None,
        None,
    );
    let hosts = super::classify_resume(ResumeError::Hosts("no such group".to_owned()), "@all");
    assert_class(
        &hosts,
        ExitCode::Usage,
        ErrorCode::InvalidHostSet,
        None,
        None,
    );
    assert_eq!(hosts.message, "no such group");
    let narrowed = super::classify_resume(
        ResumeError::NarrowedAway {
            name: name(),
            on: "@a".to_owned(),
            narrowing: "@b".to_owned(),
        },
        "@b",
    );
    assert_class(
        &narrowed,
        ExitCode::Usage,
        ErrorCode::MatchedNothing,
        None,
        None,
    );
    let client = super::classify_resume(ResumeError::Client(unreachable_edge()), "@all");
    assert_eq!(client.exit, ExitCode::TotalFailure);
    assert_eq!(client.host.as_deref(), Some("edge"));
}

#[test]
fn resume_refusals_over_an_unread_fleet_are_fleet_failures() {
    let unreachable = super::classify_resume(
        ResumeError::Unreachable {
            name: "sweep".to_owned(),
            hosts: vec!["edge".to_owned()],
            source: unreachable_edge(),
            retryable: Some(true),
        },
        "@all",
    );
    let (exit, code) = (ExitCode::TotalFailure, ErrorCode::Unreachable);
    assert_class(&unreachable, exit, code, Some("edge"), Some(true));
    let several = super::classify_resume(
        ResumeError::Unreachable {
            name: "sweep".to_owned(),
            hosts: vec!["a".to_owned(), "b".to_owned()],
            source: unreachable_edge(),
            retryable: None,
        },
        "@all",
    );
    assert_class(&several, exit, code, None, Some(false));

    let unreadable = super::classify_resume(
        ResumeError::UnreadableRecord {
            name: "sweep".to_owned(),
            host: "edge".to_owned(),
            job_id: JobId::parse(FOLLOW_JOB_ID).expect("test job id"),
            path: "/state/jobs/x".to_owned(),
            detail: "truncated".to_owned(),
            records: Vec::new(),
        },
        "@all",
    );
    assert_class(&unreadable, exit, ErrorCode::Internal, None, Some(false));
    assert!(
        unreadable.message.contains("/state/jobs/x"),
        "{}",
        unreadable.message
    );
}

#[test]
fn coordinated_resume_refusals_keep_their_classes() {
    let run_id = || RunId::parse("e".repeat(64)).expect("canonical run id");
    let identity = super::classify_coordinated_resume(CoordinatedResumeError::Identity {
        manifest_id: "sweep".to_owned(),
        run_id: run_id(),
        detail: "snapshot differs".to_owned(),
    });
    assert_class(
        &identity,
        ExitCode::Usage,
        ErrorCode::InvalidManifest,
        None,
        None,
    );
    assert!(identity.message.contains("snapshot differs"));
    let cap = super::classify_coordinated_resume(CoordinatedResumeError::CapIncrease {
        run_id: run_id(),
        persisted: 1,
        requested: 3,
    });
    assert_class(
        &cap,
        ExitCode::Usage,
        ErrorCode::InvalidArguments,
        None,
        None,
    );
    let client =
        super::classify_coordinated_resume(CoordinatedResumeError::Client(unreachable_edge()));
    assert_eq!(client.exit, ExitCode::TotalFailure);
    assert_eq!(client.host.as_deref(), Some("edge"));
}

#[test]
fn gang_watch_refusals_keep_their_classes() {
    let gang = || "trainer".to_owned();
    let usage = ExitCode::Usage;
    let none = super::classify_gang_watch(GangWatchError::NoCoordinatedRun { gang_id: gang() });
    assert_class(&none, usage, ErrorCode::InvalidManifest, None, None);
    assert!(none.message.contains("legacy state is inspection-only"));
    let ambiguous = super::classify_gang_watch(GangWatchError::AmbiguousRuns {
        gang_id: gang(),
        run_ids: vec![RunId::parse("a".repeat(64)).expect("canonical run id")],
    });
    assert_class(&ambiguous, usage, ErrorCode::InvalidArguments, None, None);
    assert!(ambiguous.message.contains(&"a".repeat(64)));
    for missing in [
        GangWatchError::NotFound { gang_id: gang() },
        GangWatchError::EmptyMembership { gang_id: gang() },
    ] {
        let missing = super::classify_gang_watch(missing);
        assert_class(&missing, usage, ErrorCode::NotFound, None, None);
    }
    let manifest = Manifest::from_toml("[manifest").expect_err("not TOML");
    let manifest = super::classify_gang_watch(GangWatchError::Manifest(manifest));
    assert_class(&manifest, usage, ErrorCode::InvalidManifest, None, None);
    let uncertain = super::classify_gang_watch(GangWatchError::MembershipUncertain {
        gang_id: gang(),
        reason: "world size unproven".to_owned(),
    });
    let total = ExitCode::TotalFailure;
    assert_class(&uncertain, total, ErrorCode::Unreachable, None, None);
    let observer = super::classify_gang_watch(GangWatchError::Observer("closed".to_owned()));
    assert_eq!(observer.exit, total);
    let polling = super::classify_gang_watch(GangWatchError::Polling(unreachable_edge()));
    assert_eq!(polling.exit, total);
    assert_eq!(polling.host.as_deref(), Some("edge"));
}

#[test]
fn a_drain_failure_exits_by_what_had_already_happened() {
    let refusal = CliError::usage("refused".to_owned()).with_code(ErrorCode::InvalidArguments);
    for json in [false, true] {
        let cli = if json {
            Cli::parse_from(["spacedeck", "--json", "status"])
        } else {
            Cli::parse_from(["spacedeck", "status"])
        };
        let printer = |placed: usize| Printer {
            json,
            run_id: Some("f".repeat(64)),
            placed: AtomicUsize::new(placed),
        };
        let code = |placed, indeterminate, claimed| {
            super::drain_failure_classified(
                &cli,
                "submit",
                &printer(placed),
                &refusal,
                "refused",
                indeterminate,
                claimed,
            )
        };
        assert_eq!(code(0, false, false), ExitCode::Usage);
        assert_eq!(code(0, false, true), ExitCode::TotalFailure);
        assert_eq!(code(0, true, false), ExitCode::TotalFailure);
        assert_eq!(code(2, false, false), ExitCode::PartialFailure);
        assert_eq!(code(2, true, true), ExitCode::TotalFailure);
    }
}
