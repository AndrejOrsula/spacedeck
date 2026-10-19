//! Tests for the matrix resume rule, kept beside the fixtures they need.

// Moved into core with the design; the tests that pin the rule stay here, where the
// fixtures they need already live.
use spacedeck::schedule::{axes_key, remaining_after};

use std::collections::BTreeMap;

fn axes(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn planned(index: usize, pairs: &[(&str, &str)]) -> spacedeck::PlannedJob {
    spacedeck::PlannedJob {
        index,
        axes: axes(pairs),
        slots: 1,
        require: Vec::new(),
        on: "@all".to_owned(),
    }
}

fn launched(
    pairs: &[(&str, &str)],
    status: spacedeck::job::JobStatus,
) -> (String, spacedeck::JobMeta, spacedeck::job::JobStatus) {
    let meta = spacedeck::JobMeta {
        schema: "spacedeck.job/1".to_owned(),
        run_id: None,
        job_id: spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap(),
        manifest_id: Some("sweep".to_owned()),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
        gang_id: None,
        rank: None,
        tag: None,
        host: "edge".to_owned(),
        owner: "alice".to_owned(),
        submitted_at: "2026-08-31T00:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 1 << 20,
        axes: axes(pairs),
    };
    ("edge".to_owned(), meta, status)
}

/// The points, spelled the way a manifest author would recognise them —
/// asserting on `axes_key`'s own output would only restate its format.
fn keys(jobs: &[spacedeck::PlannedJob]) -> Vec<String> {
    jobs.iter()
        .map(|j| {
            j.axes
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect()
}

#[test]
fn a_resume_places_only_the_points_that_were_never_launched() {
    let plan = [
        planned(0, &[("seed", "1")]),
        planned(1, &[("seed", "2")]),
        planned(2, &[("seed", "3")]),
    ];
    let existing = [launched(
        &[("seed", "2")],
        spacedeck::job::JobStatus::Exited(0),
    )];

    let remaining = remaining_after(&plan, &existing);

    assert_eq!(keys(&remaining), vec!["seed=1", "seed=3"]);
}

#[test]
fn a_lost_job_is_not_quietly_started_again_beside_itself() {
    // The case this rule exists for: the host rebooted mid-run, so the job
    // is `lost` rather than failed. Something ran, and it may have written
    // half a checkpoint. Re-running that point is a decision a person makes
    // with `submit`, not one a resume makes silently.
    let plan = [planned(0, &[("seed", "1")]), planned(1, &[("seed", "2")])];
    let existing = [launched(&[("seed", "1")], spacedeck::job::JobStatus::Lost)];

    let remaining = remaining_after(&plan, &existing);

    assert_eq!(keys(&remaining), vec!["seed=2"], "a lost point is launched");
}

#[test]
fn a_running_job_is_not_duplicated_by_a_second_resume() {
    // Two resumes of the same manifest — an impatient second invocation, or
    // a cron that overlaps itself — must not double the fleet's work.
    let plan = [planned(0, &[("seed", "1")]), planned(1, &[("seed", "2")])];
    let existing = [
        launched(&[("seed", "1")], spacedeck::job::JobStatus::Running),
        launched(&[("seed", "2")], spacedeck::job::JobStatus::Running),
    ];

    assert!(remaining_after(&plan, &existing).is_empty());
}

#[test]
fn a_nonzero_exit_is_left_alone_rather_than_retried() {
    // Resume fills gaps; it is not a retry. A failure that resume re-ran
    // would loop forever on a command that cannot succeed.
    let plan = [planned(0, &[("seed", "1")])];
    let existing = [launched(
        &[("seed", "1")],
        spacedeck::job::JobStatus::Exited(1),
    )];

    assert!(remaining_after(&plan, &existing).is_empty());
}

#[test]
fn a_point_matches_by_axis_values_and_not_by_index() {
    // The index is a position in an expansion, and an expansion reorders
    // whenever the manifest's axis lists are edited. Matching on it would
    // make an edited manifest resume the wrong points. Same axes, different
    // index, is still the same point.
    let plan = [planned(7, &[("lr", "0.1"), ("seed", "1")])];
    let existing = [launched(
        &[("seed", "1"), ("lr", "0.1")],
        spacedeck::job::JobStatus::Exited(0),
    )];

    assert!(
        remaining_after(&plan, &existing).is_empty(),
        "axis order and index are not part of a point's identity"
    );
}

#[test]
fn a_manifest_with_no_axes_has_exactly_one_point() {
    // A single-job manifest expands to one point whose axes are empty, so
    // the empty key has to compare equal to itself — otherwise a resume of
    // a plain `submit` would launch it a second time.
    let plan = [planned(0, &[])];
    let existing = [launched(&[], spacedeck::job::JobStatus::Exited(0))];

    assert!(remaining_after(&plan, &existing).is_empty());
}

#[test]
fn an_axis_value_containing_the_separator_cannot_forge_another_point() {
    // `axes_key` joins with US (U+001F) precisely because a value may
    // contain anything a manifest author typed. Two different points must
    // not collide into one key, which would drop a job from the plan.
    let a = planned(0, &[("a", "x\u{1f}b=y"), ("b", "z")]);
    let b = planned(1, &[("a", "x"), ("b", "y\u{1f}b=z")]);
    assert_ne!(axes_key(&a.axes), axes_key(&b.axes));

    let remaining = remaining_after(
        &[a, b.clone()],
        &[launched(
            &[("a", "x\u{1f}b=y"), ("b", "z")],
            spacedeck::job::JobStatus::Exited(0),
        )],
    );
    assert_eq!(keys(&remaining), keys(&[b]));
}
