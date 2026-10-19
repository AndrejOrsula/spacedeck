//! Tests for `watch` and its gang events.

use super::*;
use clap::Parser as _;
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
    let worker = super::GangWatchEvent::WorkerExited {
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
    let summary = super::GangWatchEvent::Summary {
        schema: spacedeck::contract::SCHEMA.to_owned(),
        ok: false,
        gang_id: "gang".to_owned(),
        outcome: "cancelled".to_owned(),
        summary: super::GangWatchSummary { total: 2 },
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

// A gang where every rank exited zero used to announce "killing the gang"
// once per rank, and then say it was complete.
#[test]
fn a_gang_with_nobody_left_to_kill_does_not_announce_a_kill() {
    assert_eq!(death_event(OnWorkerExit::Kill, 0), "worker_exited");
}

#[test]
fn a_worker_dying_while_others_run_still_announces_the_kill() {
    assert_eq!(
        death_event(OnWorkerExit::Kill, 1),
        "worker_exited (killing the gang)"
    );
}

#[test]
fn the_other_policies_say_what_they_do() {
    assert_eq!(
        death_event(OnWorkerExit::Notify, 2),
        "worker_exited (survivors left running)"
    );
    assert_eq!(
        death_event(OnWorkerExit::Ignore, 2),
        "worker_exited (ignored)"
    );
}
