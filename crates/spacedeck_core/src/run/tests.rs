use std::fmt::Debug;
use std::str::FromStr;

use crate::job::{JobObservation, JobStatus};
use crate::manifest::ManifestKind;
use crate::token::{
    MAX_SUBMISSION_HOSTS, SubmissionCandidateHost, SubmissionMember, SubmissionOptions,
};

use super::{
    MAX_RUN_RECORD_BYTES, RunAuthorityPin, RunBackend, RunId, RunPermit, RunPermitState, RunRecord,
    RunReleaseEvidence, RunReserveResult,
};
use crate::job::JobId;
use crate::token;

fn job_id(ordinal: u32) -> String {
    format!("sd-01J{ordinal:023}")
}

fn observation(run: &RunRecord, job_id: &str, status: JobStatus) -> JobObservation {
    JobObservation {
        id: JobId::parse(job_id).unwrap(),
        status,
        pgid: None,
        group_alive: false,
        supervisor_alive: false,
        start_key: None,
        run_id: Some(run.run_id.clone()),
        run_id_error: None,
        tag: None,
        manifest: Some(run.manifest_id.clone()),
        gang: None,
        tenant: false,
        liveness_error: None,
    }
}

fn record(cap: usize) -> RunRecord {
    let candidates = vec![
        SubmissionCandidateHost::try_new("host-a", "a.example:22", "machine-a", "/state/a")
            .unwrap(),
        SubmissionCandidateHost::try_new("host-b", "b.example:22", "machine-b", "/state/b")
            .unwrap(),
    ];
    let authority = RunAuthorityPin {
        namespace: "fleet".to_owned(),
        locator: "authority".to_owned(),
        endpoint: "authority.example:22".to_owned(),
        backend: RunBackend::Ssh,
        machine_id: "authority-machine".to_owned(),
        physical_state_root: "/var/lib/spacedeck".to_owned(),
        execution_uid: 1000,
        transport_identity_digest: "a".repeat(64),
    };
    let options = SubmissionOptions {
        allow_degraded: false,
        drain_to_completion: true,
        max_parallel: cap,
        max_tenants: None,
        retention_days: 7,
        log_cap_bytes: 4096,
        env_passthrough: Vec::new(),
    };
    RunRecord::try_new(
        RunId::parse("b".repeat(64)).unwrap(),
        "sweep",
        ManifestKind::Matrix,
        "c".repeat(64),
        1,
        options,
        "d".repeat(64),
        authority,
        candidates,
        vec![
            SubmissionMember::new("member-0", 0),
            SubmissionMember::new("member-1", 1),
        ],
        None,
    )
    .unwrap()
}

#[test]
fn run_ids_reject_uppercase_and_malformed_wire_values() {
    assert!(RunId::parse("a".repeat(64)).is_ok());
    assert!(RunId::from_str(&"a".repeat(64)).is_ok());
    assert!(RunId::from_str(&"A".repeat(64)).is_err());
    assert!(RunId::parse("0".repeat(63)).is_err());
    assert!(serde_json::from_str::<RunId>(&format!("\"{}\"", "A".repeat(64))).is_err());
}

#[test]
fn independent_members_share_the_persisted_cap() {
    let mut run = record(1);
    let job0 = job_id(0);
    let job1 = job_id(1);
    assert!(matches!(
        run.reserve_member("member-0", &job0, "host-a", 1).unwrap(),
        RunReserveResult::Acquired { .. }
    ));
    assert_eq!(run.held_permits(), 1);
    assert_eq!(
        run.reserve_member("member-1", &job1, "host-b", 1).unwrap(),
        RunReserveResult::Full { cap: 1 }
    );
}

#[test]
fn retries_converge_on_the_winning_host_and_job_identity() {
    let mut run = record(2);
    let job0 = job_id(0);
    let other_job = job_id(9);
    let first = run.reserve_member("member-0", &job0, "host-a", 2).unwrap();
    let RunReserveResult::Acquired { permit } = first else {
        panic!("first reservation must acquire");
    };
    assert_eq!(permit.host, "host-a");
    assert_eq!(
        run.reserve_member("member-0", &job0, "host-b", 2).unwrap(),
        RunReserveResult::ExistingIdentical { permit }
    );
    assert_eq!(
        run.reserve_member("member-0", &other_job, "host-b", 2)
            .unwrap(),
        RunReserveResult::Conflict
    );
    assert_eq!(run.revision, 1);
}

#[test]
fn permit_transitions_are_monotonic_and_release_keeps_a_tombstone() {
    let mut run = record(1);
    let job0 = job_id(0);
    run.reserve_member("member-0", &job0, "host-a", 1).unwrap();
    let reserved = run.clone();
    run.mark_submitted("member-0", &job0).unwrap();
    assert_eq!(run.revision, 2);
    assert!(run.validate_update_from(&reserved).is_ok());
    let evidence = RunReleaseEvidence::from_observation(
        &run,
        "member-0",
        "host-a",
        "boot-id",
        &observation(&run, &job0, JobStatus::Exited(0)),
    )
    .unwrap();
    run.release_member(evidence.clone()).unwrap();
    assert_eq!(run.held_permits(), 0);
    assert_eq!(run.revision, 3);
    run.release_member(evidence).unwrap();
    assert_eq!(run.revision, 3);
    assert!(matches!(
        run.reserve_member("member-0", &job0, "host-b", 1).unwrap(),
        RunReserveResult::ExistingIdentical {
            permit: RunPermit {
                state: RunPermitState::Released,
                ..
            }
        }
    ));
    assert!(run.mark_submitted("member-0", &job0).is_err());
}

#[test]
fn update_validation_rejects_cap_increase_and_pin_replacement() {
    let prior = record(2);
    let mut changed_cap = prior.clone();
    changed_cap.revision += 1;
    changed_cap.options.max_parallel = 3;
    assert!(changed_cap.validate_update_from(&prior).is_err());

    let mut changed_pin = prior.clone();
    changed_pin.revision += 1;
    changed_pin.authority.machine_id = "replacement".to_owned();
    assert!(changed_pin.validate_update_from(&prior).is_err());
}

#[test]
fn validation_rejects_duplicate_members_and_invalid_pins() {
    let mut duplicate = record(2);
    duplicate.members[1].id = duplicate.members[0].id.clone();
    assert!(duplicate.validate().is_err());

    let mut invalid_pin = record(2);
    invalid_pin.authority.physical_state_root = "relative".to_owned();
    assert!(invalid_pin.validate().is_err());
    invalid_pin.authority.physical_state_root = "/state".to_owned();
    invalid_pin.authority.transport_identity_digest = "A".repeat(64);
    assert!(invalid_pin.validate().is_err());
}

#[test]
fn release_evidence_rejects_uncertain_or_mismatched_observations() {
    let mut run = record(1);
    let job0 = job_id(0);
    run.reserve_member("member-0", &job0, "host-a", 1).unwrap();

    let mismatched_host = observation(&run, &job0, JobStatus::Exited(0));
    assert!(
        RunReleaseEvidence::from_observation(
            &run,
            "member-0",
            "host-b",
            "boot-id",
            &mismatched_host,
        )
        .is_err()
    );

    let mut diagnostic = observation(&run, &job0, JobStatus::Exited(0));
    diagnostic.liveness_error = Some("probe failed".to_owned());
    assert!(
        RunReleaseEvidence::from_observation(&run, "member-0", "host-a", "boot-id", &diagnostic,)
            .is_err()
    );

    let unkillable = observation(&run, &job0, JobStatus::Unkillable);
    assert!(
        RunReleaseEvidence::from_observation(&run, "member-0", "host-a", "boot-id", &unkillable,)
            .is_err()
    );

    let wrong_job = observation(&run, &job_id(1), JobStatus::Exited(0));
    assert!(
        RunReleaseEvidence::from_observation(&run, "member-0", "host-a", "boot-id", &wrong_job,)
            .is_err()
    );
}

#[test]
fn exact_quiescent_observation_releases_a_reserved_permit() {
    let mut run = record(1);
    let job0 = job_id(0);
    run.reserve_member("member-0", &job0, "host-a", 1).unwrap();
    let observation = observation(&run, &job0, JobStatus::Exited(0));
    let evidence =
        RunReleaseEvidence::from_observation(&run, "member-0", "host-a", "boot-id", &observation)
            .unwrap();
    run.release_member(evidence).unwrap();
    assert_eq!(run.held_permits(), 0);
    assert_eq!(run.permits[0].state, RunPermitState::Released);
    assert_eq!(run.members[0].host.as_deref(), Some("host-a"));
}

#[test]
fn validation_and_updates_reject_held_permits_over_the_persisted_cap() {
    let mut prior = record(1);
    let job0 = job_id(0);
    let job1 = job_id(1);
    prior
        .reserve_member("member-0", &job0, "host-a", 1)
        .unwrap();
    let mut over_cap = prior.clone();
    over_cap.revision += 1;
    over_cap.members[1].host = Some("host-b".to_owned());
    over_cap.permits.push(RunPermit {
        member_id: "member-1".to_owned(),
        job_id: job1,
        host: "host-b".to_owned(),
        state: RunPermitState::Reserved,
    });
    assert!(over_cap.validate().is_err());
    assert!(over_cap.validate_update_from(&prior).is_err());
}

#[test]
fn run_sidecar_encoding_and_decoding_enforce_byte_ceilings() {
    let run = record(2);
    let encoded = run.encode().unwrap();
    assert_eq!(RunRecord::decode(&encoded).unwrap(), run);
    let too_large = vec![b' '; MAX_RUN_RECORD_BYTES + 1];
    assert!(RunRecord::decode(&too_large).is_err());

    let mut large = record(2);
    large.candidates.clear();
    let address = "a".repeat(token::MAX_AUTHORITY_COMPONENT_BYTES * 4);
    let machine = "m".repeat(token::MAX_AUTHORITY_COMPONENT_BYTES);
    let root = format!("/{}", "s".repeat(1000));
    for index in 0..MAX_SUBMISSION_HOSTS {
        large.candidates.push(
            SubmissionCandidateHost::try_new(
                format!("host-{index}"),
                address.clone(),
                machine.clone(),
                root.clone(),
            )
            .unwrap(),
        );
    }
    assert!(large.encode().is_err());
}

fn invalid_reason(result: Result<impl Debug, super::RunError>) -> &'static str {
    match result {
        Err(super::RunError::Invalid { reason }) => reason,
        other => panic!("expected an invalid run, got {other:?}"),
    }
}

#[test]
fn validation_rejects_a_malformed_header() {
    let mut version = record(2);
    version.schema = "spacedeck.run.v0".to_owned();
    assert_eq!(
        invalid_reason(version.validate()),
        "unsupported run record version"
    );
    let mut created = record(2);
    created.created_at_ms = 0;
    assert_eq!(
        invalid_reason(created.validate()),
        "creation timestamp is outside the supported range"
    );
}

#[test]
fn validation_rejects_a_member_pinned_outside_the_candidates() {
    let mut pinned = record(2);
    pinned.members[0].host = Some("host-z".to_owned());
    assert_eq!(
        invalid_reason(pinned.validate()),
        "member host is invalid or outside the candidates"
    );
    pinned.members[0].host = Some("host-b".to_owned());
    assert!(pinned.validate().is_ok());
}

#[test]
fn validation_rejects_a_permit_off_its_member_pin_or_for_no_member() {
    let mut run = record(2);
    run.reserve_member("member-0", &job_id(0), "host-a", 2)
        .unwrap();
    let mut moved = run.clone();
    moved.permits[0].host = "host-b".to_owned();
    assert_eq!(
        invalid_reason(moved.validate()),
        "permit identity, host pin, or uniqueness is invalid"
    );
    let mut orphan = run;
    orphan.permits[0].member_id = "member-9".to_owned();
    assert_eq!(
        invalid_reason(orphan.validate()),
        "permit references an unknown member"
    );
}

#[test]
fn a_reservation_request_is_checked_before_it_is_admitted() {
    let mut run = record(1);
    let job0 = job_id(0);
    assert!(matches!(
        run.reserve_member("member-0", &job0, "host-a", 2),
        Err(super::RunError::CapIncrease {
            requested: 2,
            persisted: 1
        })
    ));
    assert_eq!(
        invalid_reason(run.reserve_member("member-0", &job0, "host-a", 0)),
        "caller cap must be positive"
    );
    assert_eq!(
        invalid_reason(run.reserve_member("member-0", "not-a-job", "host-a", 1)),
        "job id is malformed"
    );
    assert!(run.permits.is_empty());
    assert_eq!(run.revision, 0);
}
