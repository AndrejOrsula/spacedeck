//! Isolated compatibility checks for local submission snapshots.

use spacedeck_core::inventory::LocalIdentity;
use spacedeck_core::manifest::ManifestKind;
use spacedeck_core::token::{
    SubmissionCandidateHost, SubmissionMember, SubmissionOptions, SubmissionRecord,
};

fn options() -> SubmissionOptions {
    SubmissionOptions {
        allow_degraded: false,
        drain_to_completion: false,
        max_parallel: 1,
        max_tenants: None,
        retention_days: 7,
        log_cap_bytes: 1024,
        env_passthrough: Vec::new(),
    }
}

#[allow(clippy::unwrap_used)] // Fixed valid fixture fields; construction failure fails the test.
fn candidate(local_identity: Option<LocalIdentity>) -> SubmissionCandidateHost {
    let candidate = SubmissionCandidateHost::try_new(
        "edge",
        "edge.example.test",
        "machine-edge",
        "/home/user/.local/state/spacedeck/machine-edge",
    )
    .unwrap();
    match local_identity {
        Some(identity) => candidate.with_local_identity(identity).unwrap(),
        None => candidate,
    }
}

#[allow(clippy::unwrap_used)] // Fixed valid fixture fields; construction failure fails the test.
fn record(candidate: SubmissionCandidateHost) -> SubmissionRecord {
    SubmissionRecord::try_new_with_candidates_and_identities(
        "a".repeat(64),
        "snapshot",
        ManifestKind::Matrix,
        "b".repeat(64),
        1_725_000_000_123,
        options(),
        vec!["edge".to_owned()],
        vec![candidate],
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap()
}

#[test]
fn ssh_snapshot_omits_local_identity_and_old_json_still_decodes() {
    let candidate = candidate(None);
    let json = serde_json::to_value(&candidate).unwrap();
    assert!(json.get("local_identity").is_none());

    let old = serde_json::from_value::<SubmissionCandidateHost>(serde_json::json!({
        "name": "edge",
        "addr": "edge.example.test",
        "machine_id": "machine-edge",
        "state_root": "/home/user/.local/state/spacedeck/machine-edge"
    }))
    .unwrap();
    assert_eq!(old.local_identity, None);
    assert_eq!(old, candidate);
    record(old).validate().unwrap();
}

#[test]
fn local_snapshot_binds_uid_and_kernel_hostname() {
    let identity = LocalIdentity {
        uid: 1000,
        hostname: "edge-kernel".to_owned(),
    };
    let candidate = candidate(Some(identity.clone()));
    let json = serde_json::to_value(&candidate).unwrap();
    assert_eq!(json["local_identity"]["uid"], 1000);
    assert_eq!(json["local_identity"]["hostname"], "edge-kernel");
    assert_eq!(candidate.local_identity, Some(identity));
    record(candidate).validate().unwrap();
}

#[test]
fn backend_switches_are_visible_in_the_snapshot_bytes() {
    let ssh = serde_json::to_vec(&candidate(None)).unwrap();
    let local = serde_json::to_vec(&candidate(Some(LocalIdentity {
        uid: 1000,
        hostname: "edge-kernel".to_owned(),
    })))
    .unwrap();
    assert_ne!(ssh, local);
}
