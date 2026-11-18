//! Tests for the `job` detail view.

use super::{JobDetailView, LIFECYCLE_ROWS};
use crate::job_cmds::test_support;
use crate::job_cmds::test_support::FOLLOW_JOB_ID;
use spacedeck::job;
use spacedeck::job::{JobId, JobStatus, LifecycleEvent, LifecycleJournal};
use spacedeck::job_diagnostics::TelemetryContext;
use spacedeck::jobs::JobClient;
use spacedeck::launch::JobOutcomeRecord;
#[cfg(unix)]
use spacedeck::transport::LocalTransport;
#[cfg(unix)]
use std::fs;
#[cfg(unix)]
use std::path::PathBuf;
#[cfg(unix)]
use std::process;

/// A job directory on a local state root holding `events.jsonl`, read
/// back through the same `outcome` call `job <id>` makes.
///
/// Returns the record and the root to remove afterwards.
#[cfg(unix)]
async fn stored_job_outcome(
    label: &str,
    journal: Option<&str>,
) -> (JobOutcomeRecord, JobId, PathBuf) {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-cli-job-events-{label}-{}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).expect("test root");
    let mut host = test_support::test_host("local");
    host.state_root = Some(root.join("state").to_string_lossy().into_owned());
    let id = JobId::parse(FOLLOW_JOB_ID).expect("fixture id");

    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let context = client.context(&host).await.expect("local context");
    let dir = PathBuf::from(context.state_root.job_dir(&id));
    fs::create_dir_all(&dir).expect("job dir");
    fs::write(dir.join("status"), "exited:0\n").expect("status");
    fs::write(dir.join("result_line"), "loss=0.5\n").expect("result");
    if let Some(text) = journal {
        fs::write(dir.join("events.jsonl"), text).expect("journal");
    }
    let outcome = client.outcome(&host, &id).await.expect("outcome");
    (outcome, id, root)
}

fn journal_fixture() -> String {
    let foreign = "sd-01M0Q9KG24AKFRJAP7M14T8P3E";
    [
        format!(
            r#"{{"schema":"spacedeck/lifecycle-v1","event":"supervisor_started","job_id":"{FOLLOW_JOB_ID}"}}"#
        ),
        "this is not json".to_owned(),
        format!(
            r#"{{"schema":"spacedeck/lifecycle-v1","event":"payload_started","job_id":"{FOLLOW_JOB_ID}"}}"#
        ),
        format!(
            r#"{{"schema":"spacedeck/lifecycle-v1","event":"killed","job_id":"{foreign}"}}"#
        ),
        format!(
            r#"{{"schema":"spacedeck/lifecycle-v1","event":"payload_exited","job_id":"{FOLLOW_JOB_ID}"}}"#
        ),
    ]
    .join("\n")
        + "\n"
}

/// Part 2: `job <id>` carries the journal the outcome read, in
/// order, with the unreadable count beside it, under the server's names.
#[cfg(unix)]
#[tokio::test]
async fn job_answer_carries_the_lifecycle_journal_in_order() {
    let (outcome, id, root) = stored_job_outcome("journal", Some(&journal_fixture())).await;
    let status = JobStatus::Exited(0);
    let view = JobDetailView {
        id: &id,
        host: "local",
        status: &status,
        liveness_error: None,
        outcome: &outcome,
        meta: None,
        telemetry_context: None,
    };

    let body = view.json();
    assert_eq!(body["status"], "exited:0");
    assert_eq!(body["result_line"], "loss=0.5");
    let events = body["events"].as_array().expect("events array");
    assert_eq!(
        events
            .iter()
            .map(|e| e["event"].as_str().unwrap_or_default())
            .collect::<Vec<_>>(),
        ["supervisor_started", "payload_started", "payload_exited"]
    );
    assert!(
        events
            .iter()
            .all(|e| e["schema"] == job::LIFECYCLE_EVENT_SCHEMA),
        "every line carries its schema: {events:?}"
    );
    assert_eq!(body["events_skipped"], 2);

    let text = view.text_lines();
    assert_eq!(text[0], format!("job    {FOLLOW_JOB_ID}"));
    assert_eq!(text[2], "status exited:0");
    assert_eq!(text[3], "result loss=0.5");
    assert_eq!(
        &text[4..],
        [
            "events      3 recorded, 2 unreadable",
            "  supervisor_started",
            "  payload_started",
            "  payload_exited",
        ]
    );

    let _ = fs::remove_dir_all(root);
}

/// A job from before the journal existed answers exactly as it always
/// did: no `events` key, no `events` line.
#[cfg(unix)]
#[tokio::test]
async fn job_answer_says_nothing_about_an_empty_journal() {
    let (outcome, id, root) = stored_job_outcome("empty", None).await;
    let status = JobStatus::Exited(0);
    let view = JobDetailView {
        id: &id,
        host: "local",
        status: &status,
        liveness_error: None,
        outcome: &outcome,
        meta: None,
        telemetry_context: None,
    };

    let body = view.json();
    assert!(body.get("events").is_none(), "{body}");
    assert!(body.get("events_skipped").is_none(), "{body}");
    let text = view.text_lines();
    assert!(
        text.iter().all(|line| !line.starts_with("events")),
        "{text:?}"
    );
    assert_eq!(text.last().map(String::as_str), Some("result loss=0.5"));

    let _ = fs::remove_dir_all(root);
}

#[test]
fn job_detail_carries_liveness_unknown_without_rewriting_status() {
    let id = JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
    let status = JobStatus::Running;
    let outcome = JobOutcomeRecord::default();
    let view = JobDetailView {
        id: &id,
        host: "local",
        status: &status,
        liveness_error: Some("missing_process_group_id"),
        outcome: &outcome,
        meta: None,
        telemetry_context: None,
    };

    let body = view.json();
    assert_eq!(body["status"], "running");
    assert_eq!(body["liveness_error"], "missing_process_group_id");
    let lines = view.text_lines();
    assert!(
        lines
            .iter()
            .any(|line| line == "liveness unknown: missing_process_group_id"),
        "{lines:?}"
    );
}

#[test]
fn job_detail_adds_diagnostic_context_and_bounded_stderr_without_changing_status() {
    let id = JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
    let status = JobStatus::Exited(17);
    let context = TelemetryContext::unavailable("cli", "ring unavailable");
    let outcome = JobOutcomeRecord {
        stderr_tail: Some("first\nsecond\n".to_owned()),
        stderr_tail_truncated: true,
        ..JobOutcomeRecord::default()
    };
    let view = JobDetailView {
        id: &id,
        host: "local",
        status: &status,
        liveness_error: None,
        outcome: &outcome,
        meta: None,
        telemetry_context: Some(&context),
    };

    let body = view.json();
    assert_eq!(body["status"], "exited:17");
    assert_eq!(
        body["telemetry_context"],
        serde_json::to_value(&context).expect("context serialises")
    );
    assert_eq!(body["stderr_tail"], "first\nsecond\n");
    assert_eq!(body["stderr_tail_truncated"], true);

    let lines = view.text_lines();
    assert!(lines.iter().any(|line| line.contains("ring unavailable")));
    assert!(lines.iter().any(|line| line == "stderr tail"));
    assert!(lines.iter().any(|line| line == "  first"));
    assert!(lines.iter().any(|line| line == "stderr tail truncated"));
}

/// The tail is bounded the way the cockpit bounds it: the header says how
/// many are hidden and the last twelve keep their order.
#[test]
fn a_long_journal_shows_its_last_twelve_events() {
    let journal = LifecycleJournal {
        events: (0..LIFECYCLE_ROWS + 3)
            .map(|n| LifecycleEvent {
                event: format!("event_{n}"),
                schema: job::LIFECYCLE_EVENT_SCHEMA.to_owned(),
            })
            .collect(),
        skipped: 0,
    };
    let lines = super::lifecycle_lines(&journal);
    assert_eq!(
        lines[0],
        format!(
            "events      {} recorded, last {LIFECYCLE_ROWS} shown",
            LIFECYCLE_ROWS + 3
        )
    );
    assert_eq!(lines.len() - 1, LIFECYCLE_ROWS);
    assert_eq!(lines[1], "  event_3");
    assert_eq!(
        lines[LIFECYCLE_ROWS],
        format!("  event_{}", LIFECYCLE_ROWS + 2)
    );

    let foreign = LifecycleJournal {
        events: vec![LifecycleEvent {
            event: "killed".to_owned(),
            schema: "spacedeck/lifecycle-v9".to_owned(),
        }],
        skipped: 0,
    };
    assert_eq!(
        super::lifecycle_lines(&foreign),
        [
            "events      1 recorded",
            "  killed (spacedeck/lifecycle-v9)"
        ]
    );
}
