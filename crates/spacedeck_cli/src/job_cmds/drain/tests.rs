//! Tests for drain exit codes and closing summaries.

use spacedeck::contract::ExitCode;
use spacedeck::schedule;

fn empty_report() -> schedule::DrainReport {
    schedule::DrainReport {
        finished: Vec::new(),
        running: Vec::new(),
        unplaced: Vec::new(),
    }
}

fn report(
    succeeded: usize,
    failed: usize,
    running: usize,
    unplaced: usize,
) -> schedule::DrainReport {
    let outcome = |status: spacedeck::job::JobStatus| spacedeck::schedule::JobOutcome {
        index: 0,
        id: spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap(),
        host: "here".to_owned(),
        tag: None,
        status,
        slots: 1,
        placed_at_unix_ms: 0,
    };
    let mut finished = Vec::new();
    for _ in 0..succeeded {
        finished.push(outcome(spacedeck::job::JobStatus::Exited(0)));
    }
    for _ in 0..failed {
        finished.push(outcome(spacedeck::job::JobStatus::Exited(1)));
    }
    schedule::DrainReport {
        finished,
        running: (0..running)
            .map(|_| outcome(spacedeck::job::JobStatus::Running))
            .collect(),
        unplaced: (0..unplaced)
            .map(|i| (i, "no candidate host".to_owned()))
            .collect(),
    }
}

#[test]
fn a_drain_where_everything_failed_is_a_total_failure() {
    // The CLI spec's table: 1 is "some hosts or jobs failed", 3 is "every target
    // failed". A drain answered 1 whatever happened, so a submit whose
    // every job failed — or whose every job went unplaced because the fleet
    // was unreachable — told an agent that something had worked.
    assert_eq!(
        super::drain_exit_code(&report(0, 3, 0, 0)),
        ExitCode::TotalFailure
    );
    assert_eq!(
        super::drain_exit_code(&report(0, 0, 0, 3)),
        ExitCode::TotalFailure
    );
    assert_eq!(
        super::drain_exit_code(&report(1, 2, 0, 0)),
        ExitCode::PartialFailure
    );
    assert_eq!(
        super::drain_exit_code(&report(3, 0, 0, 0)),
        ExitCode::Success
    );
}

#[test]
fn a_job_still_running_is_not_a_failure() {
    // `submit` without `--drain` returns with the queue live, and that is
    // its success case rather than a fleet that ate the work.
    assert_eq!(
        super::drain_exit_code(&report(0, 0, 3, 0)),
        ExitCode::Success
    );
    assert_eq!(
        super::drain_exit_code(&report(0, 1, 2, 0)),
        ExitCode::PartialFailure
    );
}

#[test]
fn a_drain_closes_under_the_verb_that_ran_it() {
    // The closer hardcoded "submit" whatever had called it, so `resume`
    // finished by filing its own result under a different command.
    let run_id = "d".repeat(64);
    let resume = super::summary_body("resume", &empty_report(), 0, &[], Some(&run_id));
    assert_eq!(resume["command"], "resume");
    assert_eq!(resume["run_id"], run_id);
    assert_eq!(
        super::summary_body("submit", &empty_report(), 0, &[], None)["command"],
        "submit"
    );
}

#[test]
fn a_drain_closes_with_a_typed_summary() {
    // The spec says a stream is "one object per line, each with a `type`, closed by a
    // final `summary`". The placement events had a type and the closing
    // line did not, so the one line a reader waits for was the one that did
    // not answer to the rule.
    assert_eq!(
        super::summary_body("submit", &empty_report(), 0, &[], None)["type"],
        "summary"
    );
}
