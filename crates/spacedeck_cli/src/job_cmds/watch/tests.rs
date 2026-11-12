//! Tests for `watch` and its gang events.

use super::{GangWatchEvent, GangWatchSummary, WatchEnd};
use crate::error::CliError;
use clap::Parser as _;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::gang::OnWorkerExit;

#[test]
fn watch_run_id_is_optional_and_uses_the_same_canonical_selector() {
    let omitted = crate::Cli::try_parse_from(["spacedeck", "watch", "gang"])
        .expect("watch without a selector remains valid");
    let Some(crate::Command::Watch(args)) = omitted.command else {
        panic!("expected watch command");
    };
    assert_eq!(args.coordinated_run_id().unwrap(), None);

    let malformed =
        crate::Cli::try_parse_from(["spacedeck", "watch", "gang", "--run-id", &"A".repeat(64)])
            .expect("clap preserves selector for typed validation");
    let Some(crate::Command::Watch(args)) = malformed.command else {
        panic!("expected watch command");
    };
    let error = args
        .coordinated_run_id()
        .expect_err("uppercase is noncanonical");
    assert_eq!(
        error.code,
        Some(spacedeck::contract::ErrorCode::InvalidArguments)
    );
}

#[test]
fn gang_watch_typed_records_preserve_the_existing_json_fields() {
    let worker = GangWatchEvent::WorkerExited {
        schema: spacedeck::contract::SCHEMA.to_owned(),
        gang_id: "gang".to_owned(),
        job_id: "worker".to_owned(),
        host: "node".to_owned(),
        rank: Some("0".to_owned()),
        status: "finished(0)".to_owned(),
        policy: "Kill".to_owned(),
    };
    assert_eq!(
        serde_json::to_value(worker).unwrap(),
        serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "type": "worker_exited", "gang_id": "gang", "job_id": "worker",
            "host": "node", "rank": "0", "status": "finished(0)", "policy": "Kill"
        })
    );
    let summary = GangWatchEvent::Summary {
        schema: spacedeck::contract::SCHEMA.to_owned(),
        ok: false,
        gang_id: "gang".to_owned(),
        outcome: "cancelled".to_owned(),
        summary: GangWatchSummary { total: 2 },
        error: None,
        code: None,
        host: None,
        retryable: None,
        detail: None,
    };
    assert_eq!(
        serde_json::to_value(summary).unwrap(),
        serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "type": "summary", "ok": false, "gang_id": "gang",
            "outcome": "cancelled", "summary": { "total": 2 }
        })
    );
}

/// A watch whose polling failed closed with `outcome: polling_failed` and
/// nothing else: the sentence went to stderr and the class nowhere. The
/// summary now carries both as the error envelope would, and a
/// close without a failure is the record it always was.
#[test]
fn a_failed_gang_watch_closes_with_its_class() {
    let failure = CliError::total_failure("gang watch polling failed: node: connection refused")
        .with_code(ErrorCode::Unreachable)
        .with_host("node")
        .with_retryable(true);
    assert_eq!(
        super::gang_summary_body(
            "gang",
            2,
            "polling_failed",
            false,
            Some("r1"),
            Some(&failure),
            None
        ),
        serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "type": "summary", "ok": false, "gang_id": "gang",
            "outcome": "polling_failed", "summary": { "total": 2 },
            "error": "gang watch polling failed: node: connection refused",
            "code": "unreachable", "host": "node", "retryable": true,
            "run_id": "r1"
        })
    );
    assert_eq!(
        super::gang_summary_body("gang", 2, "complete", true, None, None, None),
        serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "type": "summary", "ok": true, "gang_id": "gang",
            "outcome": "complete", "summary": { "total": 2 }
        })
    );
}

// A gang where every rank exited zero used to announce "killing the gang"
// once per rank, and then say it was complete.
#[test]
fn a_gang_with_nobody_left_to_kill_does_not_announce_a_kill() {
    assert_eq!(super::death_event(OnWorkerExit::Kill, 0), "worker_exited");
}

#[test]
fn a_worker_dying_while_others_run_still_announces_the_kill() {
    assert_eq!(
        super::death_event(OnWorkerExit::Kill, 1),
        "worker_exited (killing the gang)"
    );
}

#[test]
fn the_other_policies_say_what_they_do() {
    assert_eq!(
        super::death_event(OnWorkerExit::Notify, 2),
        "worker_exited (survivors left running)"
    );
    assert_eq!(
        super::death_event(OnWorkerExit::Ignore, 2),
        "worker_exited (ignored)"
    );
}

#[test]
fn only_a_settled_watch_end_allows_sync_after() {
    use spacedeck::ops::WatchLifecycle;

    let cases = [
        (
            Some(WatchLifecycle::Completed),
            false,
            false,
            "complete",
            ExitCode::Success,
            true,
        ),
        (
            Some(WatchLifecycle::Detached),
            false,
            false,
            "cancelled",
            ExitCode::Cancelled,
            false,
        ),
        (
            Some(WatchLifecycle::Cancelled),
            true,
            true,
            "cancelled",
            ExitCode::Cancelled,
            false,
        ),
        (
            Some(WatchLifecycle::Failed),
            true,
            true,
            "cancellation_incomplete",
            ExitCode::PartialFailure,
            false,
        ),
        (
            Some(WatchLifecycle::Failed),
            false,
            true,
            "cancellation_completed",
            ExitCode::PartialFailure,
            true,
        ),
        (
            Some(WatchLifecycle::Failed),
            false,
            false,
            "finished_with_failures",
            ExitCode::PartialFailure,
            true,
        ),
        (
            None,
            false,
            false,
            "polling_failed",
            ExitCode::PartialFailure,
            false,
        ),
        (
            None,
            true,
            true,
            "polling_failed",
            ExitCode::PartialFailure,
            false,
        ),
    ];
    for (lifecycle, uncertain, requested, outcome, exit, settled) in cases {
        assert_eq!(
            super::watch_end(lifecycle, uncertain, requested),
            WatchEnd {
                outcome,
                exit,
                settled
            },
            "{lifecycle:?} uncertain={uncertain} requested={requested}"
        );
    }
}

/// Policy may act on a partial membership poll, and core's closing
/// sentence then names each host that went unread. Under `--json` that
/// sentence was dropped with the other human events, so the stream's
/// `summary` did not say which host was unavailable.
#[test]
fn a_gang_summary_carries_the_sentence_that_names_unread_hosts() {
    let sentence = "gang g failed; 1 observed survivor(s) cancellation requested; \
                    membership poll incomplete: node2 did not answer within 5s";
    assert_eq!(
        super::gang_summary_body(
            "g",
            2,
            "finished_with_failures",
            false,
            Some("r1"),
            None,
            Some(sentence)
        ),
        serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "type": "summary", "ok": false, "gang_id": "g",
            "outcome": "finished_with_failures", "summary": { "total": 2 },
            "detail": sentence, "run_id": "r1"
        })
    );
}
