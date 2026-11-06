#![allow(missing_docs)]

use spacedeck_core::inventory::Host;
use spacedeck_core::manifest::Manifest;
#[cfg(feature = "system")]
use spacedeck_core::schedule::{PreparedSubmission, prepare_submission};
use spacedeck_core::token::{
    AuthorityClaim, AuthorityError, LegacyClaim, LegacyScan, MigrationError, SubmissionAdmission,
    SubmissionHookPhase, SubmissionLaunchPhase, SubmissionMember, SubmissionOptions,
    SubmissionRecord, TokenAuthority, TokenOwner, frame_owner, plan_legacy_migration,
    plan_legacy_migration_from_scan, unframe_owner,
};

fn host(name: &str) -> Host {
    Host {
        name: name.to_owned(),
        addr: format!("{name}.example.test"),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

fn authority() -> TokenAuthority {
    TokenAuthority {
        locator: "authority".to_owned(),
        machine_id: "machine-a".to_owned(),
        namespace: "fleet-v1".to_owned(),
    }
}

#[test]
fn authority_locator_is_independent_of_candidate_order_and_placement_changes() {
    let authority = authority();
    let original = vec![host("worker-a"), host("authority"), host("worker-b")];
    let reordered_and_grown = vec![host("worker-c"), host("worker-b"), host("authority")];
    let shrunk = vec![host("authority")];

    assert_eq!(authority.host(&original).unwrap().name, "authority");
    assert_eq!(
        authority.host(&reordered_and_grown).unwrap().name,
        "authority"
    );
    assert_eq!(authority.host(&shrunk).unwrap().name, "authority");
}

#[test]
fn unknown_or_duplicate_authority_is_refused() {
    let authority = authority();
    assert!(matches!(
        authority.host(&[host("worker")]),
        Err(AuthorityError::UnknownLocator { .. })
    ));
    assert!(matches!(
        authority.host(&[host("authority"), host("authority")]),
        Err(AuthorityError::DuplicateLocator { .. })
    ));
}

#[test]
fn replacement_machine_at_the_same_locator_is_refused() {
    let authority = authority();
    authority.verify_machine_id("machine-a").unwrap();
    assert!(matches!(
        authority.verify_machine_id("machine-b"),
        Err(AuthorityError::MachineIdMismatch { .. })
    ));
}

#[test]
fn authority_wire_shape_rejects_unknown_fields() {
    let error = serde_json::from_str::<TokenAuthority>(
        r#"{"locator":"authority","machine_id":"machine-a","namespace":"fleet-v1","fallback":"worker"}"#,
    )
    .unwrap_err();
    assert!(error.to_string().contains("unknown field"), "{error}");
}

#[test]
fn namespace_is_part_of_the_token_identity() {
    let first = authority().token("same-token").unwrap();
    let second = TokenAuthority::new("authority", "machine-a", "fleet-v2")
        .unwrap()
        .token("same-token")
        .unwrap();

    assert_ne!(first.digest, second.digest);
    first.validate().unwrap();
    assert_ne!(first.namespace, second.namespace);
}

#[test]
fn owner_frame_roundtrips_untrusted_names_without_path_or_line_delimiters() {
    for owner in ["worker/name", "..", "line\nowner", "żółć/星"] {
        let frame = frame_owner(owner).unwrap();
        assert!(!frame.contains('/'));
        assert!(!frame.contains('\n'));
        assert_eq!(unframe_owner(&frame).unwrap(), owner);
        assert_eq!(
            TokenOwner::from_frame(&frame, None)
                .unwrap()
                .decode_owner()
                .unwrap(),
            owner
        );
    }

    for malformed in [
        "worker/name",
        "owner-v1.3.a",
        "owner-v1.x.YQ",
        "owner-v1.1.YQ==",
        // `YR` decodes to the same byte as canonical `YQ`, but its unused
        // base64 bits are non-zero and must not be accepted as a second frame.
        "owner-v1.1.YR",
    ] {
        assert!(unframe_owner(malformed).is_err(), "accepted {malformed:?}");
    }
}

#[test]
fn replay_with_changed_fingerprint_is_a_conflict() {
    let existing = TokenOwner::new("client", Some(&"a".repeat(64))).unwrap();
    let same = AuthorityClaim::for_existing(existing.clone(), &"a".repeat(64));
    assert!(matches!(same, AuthorityClaim::Existing(_)));

    let changed = AuthorityClaim::for_existing(existing, &"b".repeat(64));
    assert!(matches!(changed, AuthorityClaim::Conflict { .. }));

    let legacy = TokenOwner::new("client", None).unwrap();
    assert!(matches!(
        AuthorityClaim::for_existing(legacy, &"a".repeat(64)),
        AuthorityClaim::Conflict { .. }
    ));
}

#[test]
fn stable_submission_and_member_ids_survive_retries_without_colliding() {
    let first =
        spacedeck_core::token::stable_submission_id("run", "matrix", "token-a", &"a".repeat(64));
    let retry =
        spacedeck_core::token::stable_submission_id("run", "matrix", "token-a", &"a".repeat(64));
    let other_token =
        spacedeck_core::token::stable_submission_id("run", "matrix", "token-b", &"a".repeat(64));
    assert_eq!(first, retry);
    assert_ne!(first, other_token);
}

#[test]
fn stable_member_ids_are_valid_job_ids_and_rank_specific() {
    let submission =
        spacedeck_core::token::stable_submission_id("gang", "gang", "token-a", &"a".repeat(64));
    let created_at_ms = 1_725_000_000_123;
    let rank_zero = spacedeck_core::token::stable_job_id(&submission, "gang-rank:0", created_at_ms);
    let rank_one = spacedeck_core::token::stable_job_id(&submission, "gang-rank:1", created_at_ms);
    assert_ne!(rank_zero, rank_one);
    assert_eq!(
        spacedeck_core::JobId::parse(rank_zero.as_str()).unwrap(),
        rank_zero
    );
    assert_eq!(rank_zero.submitted_at_ms(), Some(created_at_ms));
    assert_eq!(
        rank_zero,
        spacedeck_core::token::stable_job_id(&submission, "gang-rank:0", created_at_ms)
    );
    assert_ne!(
        rank_zero,
        spacedeck_core::token::stable_job_id(&submission, "gang-rank:0", created_at_ms + 1)
    );
}

fn submission_options() -> SubmissionOptions {
    SubmissionOptions {
        allow_degraded: false,
        drain_to_completion: true,
        max_parallel: 2,
        max_tenants: Some(4),
        retention_days: 7,
        log_cap_bytes: 4096,
        env_passthrough: vec!["CUDA_VISIBLE_DEVICES".to_owned()],
    }
}

#[test]
fn durable_submission_record_keeps_phase_and_member_progress_across_retries() {
    let submission_id =
        spacedeck_core::token::stable_submission_id("gang", "gang", "token", &"a".repeat(64));
    let members = vec![
        SubmissionMember::new("rank-0", 0),
        SubmissionMember::new("rank-1", 1),
    ];
    let mut record = SubmissionRecord::new(
        submission_id,
        "gang",
        spacedeck_core::manifest::ManifestKind::Gang,
        "a".repeat(64),
        1_725_000_000_123,
        submission_options(),
        members,
    )
    .unwrap();
    assert!(record.is_coordinated());
    record.validate_coordinated().unwrap();
    assert!(record.hook_may_start());
    assert_eq!(record.progress.hook, SubmissionHookPhase::Pending);
    assert_eq!(record.progress.launch, SubmissionLaunchPhase::Pending);

    record.mark_hook_running().unwrap();
    assert!(!record.hook_may_start());
    assert!(record.mark_hook_running().is_err());
    record.mark_hook_completed().unwrap();

    let admission = SubmissionAdmission::new(
        vec!["worker-a".to_owned(), "worker-b".to_owned()],
        vec![
            SubmissionMember::on_host("rank-0", 0, "worker-a"),
            SubmissionMember::on_host("rank-1", 1, "worker-b"),
        ],
        "b".repeat(64),
    )
    .unwrap();
    record.mark_launch_ready(admission).unwrap();
    assert_eq!(record.progress.launch, SubmissionLaunchPhase::Ready);
    record.mark_member_launched("rank-0").unwrap();
    assert!(!record.is_completed());

    // A lost acknowledgement is retried as an observation of the same
    // member. It does not reset progress or mint a second identity.
    record.mark_member_launched("rank-0").unwrap();
    let bytes = record.encode().unwrap();
    let mut recovered = SubmissionRecord::decode(&bytes).unwrap();
    assert_eq!(recovered.key(), record.key());
    assert!(!recovered.is_completed());
    recovered.mark_member_launched("rank-1").unwrap();
    assert_eq!(recovered.progress.launch, SubmissionLaunchPhase::Completed);
    assert!(recovered.is_completed());
    assert_eq!(
        SubmissionRecord::decode(&recovered.encode().unwrap())
            .unwrap()
            .progress,
        recovered.progress
    );
}

#[test]
fn legacy_submission_v3_remains_readable_without_authorizing_new_coordination() {
    use spacedeck_core::token::{
        LEGACY_SUBMISSION_RECORD_VERSION, SubmissionRecordVersion, stable_submission_id,
    };

    let fingerprint = "a".repeat(64);
    let submission_id =
        stable_submission_id("legacy-manifest", "matrix", "legacy-token", &fingerprint);
    let mut value = serde_json::to_value(
        SubmissionRecord::new(
            submission_id,
            "legacy-manifest",
            spacedeck_core::manifest::ManifestKind::Matrix,
            fingerprint,
            1_725_000_000_123,
            submission_options(),
            vec![SubmissionMember::new("matrix:0", 0)],
        )
        .unwrap(),
    )
    .unwrap();
    value["schema"] = serde_json::Value::String(LEGACY_SUBMISSION_RECORD_VERSION.to_owned());
    let legacy_bytes = serde_json::to_vec(&value).unwrap();

    let decoded = SubmissionRecord::decode(&legacy_bytes).unwrap();
    assert_eq!(
        decoded.version_classification(),
        Some(SubmissionRecordVersion::LegacyV3)
    );
    assert_eq!(decoded.schema, LEGACY_SUBMISSION_RECORD_VERSION);
    assert!(
        decoded.validate().is_ok(),
        "legacy inspection must remain readable"
    );
    assert!(decoded.validate_coordinated().is_err());

    let round_trip = SubmissionRecord::decode(&decoded.encode().unwrap()).unwrap();
    assert_eq!(round_trip, decoded);
    assert_eq!(round_trip.schema, LEGACY_SUBMISSION_RECORD_VERSION);
}

#[test]
fn durable_submission_record_rejects_changed_admission_and_unknown_members() {
    let submission_id =
        spacedeck_core::token::stable_submission_id("matrix", "matrix", "token", &"a".repeat(64));
    let mut record = SubmissionRecord::new(
        submission_id,
        "matrix",
        spacedeck_core::manifest::ManifestKind::Matrix,
        "a".repeat(64),
        1_725_000_000_123,
        submission_options(),
        vec![SubmissionMember::new("point-0", 0)],
    )
    .unwrap();
    record.mark_hook_running().unwrap();
    record.mark_hook_completed().unwrap();
    let admission = SubmissionAdmission::new(
        vec!["worker-a".to_owned()],
        vec![SubmissionMember::on_host("point-0", 0, "worker-a")],
        "b".repeat(64),
    )
    .unwrap();
    record.mark_launch_ready(admission.clone()).unwrap();
    assert!(record.mark_member_launched("point-unknown").is_err());
    assert!(
        record
            .mark_launch_ready(
                SubmissionAdmission::new(
                    vec!["worker-b".to_owned()],
                    vec![SubmissionMember::on_host("point-0", 0, "worker-b")],
                    "b".repeat(64),
                )
                .unwrap()
            )
            .is_err()
    );
}

#[test]
fn durable_submission_record_never_serializes_secret_environment_values() {
    let options = SubmissionOptions {
        env_passthrough: vec!["SECRET_TOKEN".to_owned()],
        ..submission_options()
    };
    let submission_id =
        spacedeck_core::token::stable_submission_id("run", "matrix", "token", &"a".repeat(64));
    let record = SubmissionRecord::new(
        submission_id,
        "run",
        spacedeck_core::manifest::ManifestKind::Matrix,
        "a".repeat(64),
        1_725_000_000_123,
        options,
        vec![SubmissionMember::new("point-0", 0)],
    )
    .unwrap();
    let encoded = String::from_utf8(record.encode().unwrap()).unwrap();
    assert!(encoded.contains("SECRET_TOKEN"));
    assert!(!encoded.contains("secret-value"));
    let mut object: serde_json::Value = serde_json::from_str(&encoded).unwrap();
    object["extra"] = serde_json::Value::Bool(true);
    assert!(serde_json::from_value::<SubmissionRecord>(object).is_err());
}

#[test]
fn token_owner_rejects_timestamp_outside_ulid_range() {
    let error = TokenOwner::new_at(
        "client",
        Some(&"a".repeat(64)),
        Some(spacedeck_core::token::MAX_ULID_TIMESTAMP_MS + 1),
    )
    .expect_err("timestamp must fit the ULID time prefix");
    assert!(matches!(
        error,
        spacedeck_core::token::AuthorityError::InvalidCreatedAt
    ));
    assert!(TokenOwner::new_at("client", None, Some(0)).is_err());
}

#[test]
fn effective_manifest_fingerprint_changes_with_submission_content() {
    let first = Manifest::from_toml(
        r#"
[manifest]
name = "run"
on = "@all"
[job]
command = ["echo", "one"]
"#,
    )
    .unwrap();
    let second = Manifest::from_toml(
        r#"
[manifest]
name = "run"
on = "@all"
[job]
command = ["echo", "two"]
"#,
    )
    .unwrap();

    assert_ne!(
        first.effective_fingerprint().unwrap(),
        second.effective_fingerprint().unwrap()
    );
}

#[cfg(feature = "system")]
#[test]
fn shared_preparation_dispatches_matrix_and_gang_by_manifest_kind() {
    let hosts = vec![host("authority"), host("worker")];
    let limits = spacedeck_core::inventory::Limits::default();
    let resolve = |_: &str| Ok(hosts.clone());
    let matrix = r#"
[manifest]
name = "matrix"
on = "@all"
[matrix]
seed = ["one", "two"]
[job]
command = ["echo", "{seed}"]
"#;
    let gang = r#"
[manifest]
name = "gang"
kind = "gang"
on = "@all"
workers = 2
min_workers = 2
[job]
command = ["echo", "{rank}"]
"#;

    let prepared = prepare_submission(matrix, None, None, &limits, &resolve).unwrap();
    let PreparedSubmission::Matrix(prepared) = prepared else {
        panic!("matrix manifest was not prepared as a matrix");
    };
    assert_eq!(prepared.planned.len(), 2);

    let prepared = prepare_submission(gang, None, None, &limits, &resolve).unwrap();
    let PreparedSubmission::Gang(prepared) = prepared else {
        panic!("gang manifest was sent through matrix preparation");
    };
    assert_eq!(prepared.plan.workers, 2);
    assert_eq!(prepared.host_sets["@all"].len(), 2);
}

fn claim(authority: &str, digest: &str, owner: &str, fingerprint: Option<String>) -> LegacyClaim {
    LegacyClaim {
        authority: authority.to_owned(),
        namespace: "fleet-v1".to_owned(),
        digest: digest.to_owned(),
        owner: owner.to_owned(),
        fingerprint,
    }
}

#[test]
fn migration_requires_fencing_complete_evidence_and_same_namespace() {
    let target = authority();
    let owners = claim("old-a", "token-a", "client", Some("a".repeat(64)));
    let declared = vec!["old-a".to_owned(), "old-b".to_owned()];

    assert!(matches!(
        plan_legacy_migration(
            target.clone(),
            &declared,
            std::slice::from_ref(&owners),
            false,
            true
        ),
        Err(MigrationError::WritersNotFenced)
    ));
    assert!(matches!(
        plan_legacy_migration(target.clone(), &declared, &[owners], true, false),
        Err(MigrationError::IncompleteScan { .. })
    ));
    assert!(matches!(
        plan_legacy_migration(
            TokenAuthority::new("authority", "machine-a", "fresh").unwrap(),
            &["old-a".to_owned()],
            &[claim("old-a", "token-a", "client", None)],
            true,
            true
        ),
        Err(MigrationError::NamespaceReset { .. })
    ));
}

#[test]
fn migration_merges_identical_owners_and_preserves_conflicts() {
    let target = authority();
    let declared = vec!["old-a".to_owned(), "old-b".to_owned()];
    let claims = vec![
        claim("old-a", "same", "client", Some("a".repeat(64))),
        claim("old-b", "same", "client", Some("a".repeat(64))),
        claim("old-a", "different", "client-a", Some("a".repeat(64))),
        claim("old-b", "different", "client-b", Some("b".repeat(64))),
    ];

    let plan = plan_legacy_migration(target, &declared, &claims, true, true).unwrap();
    assert_eq!(plan.claims.len(), 1);
    assert_eq!(plan.conflicts.len(), 1);
    assert!(!plan.ready_to_cutover);
    assert_eq!(plan.conflicts[0].owners.len(), 2);
}

#[test]
fn migration_accepts_a_complete_scan_with_an_empty_authority() {
    let plan = plan_legacy_migration(
        authority(),
        &["old-a".to_owned(), "old-b".to_owned()],
        &[],
        true,
        true,
    )
    .unwrap();
    assert!(plan.ready_to_cutover);
    assert!(plan.claims.is_empty());
    assert!(plan.conflicts.is_empty());
}

#[test]
fn migration_refuses_malformed_owner_instead_of_synthesizing_one() {
    let result = plan_legacy_migration(
        authority(),
        &["old-a".to_owned()],
        &[claim("old-a", "token-a", "owner-v1.3.a", None)],
        true,
        true,
    );
    assert!(matches!(result, Err(MigrationError::MalformedOwner { .. })));
}

#[test]
fn migration_requires_scanner_evidence_for_each_declared_authority() {
    let declared = vec!["old-a".to_owned(), "old-b".to_owned()];
    let incomplete = LegacyScan::new(["old-a".to_owned()], Vec::new());
    assert!(matches!(
        plan_legacy_migration_from_scan(authority(), &declared, &incomplete, true),
        Err(MigrationError::ScanSetMismatch { .. })
    ));

    let complete = LegacyScan::new(declared.clone(), Vec::new());
    let plan = plan_legacy_migration_from_scan(authority(), &declared, &complete, true).unwrap();
    assert!(plan.ready_to_cutover);
}

#[cfg(all(feature = "system", target_os = "linux"))]
mod authority_required {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use spacedeck_core::inventory::{Host, Limits};
    use spacedeck_core::jobs::JobClient;
    use spacedeck_core::schedule::{
        SubmitError, SubmitOptions, claim_store_and_prune, prepare_submit,
    };
    use spacedeck_core::transport::{BoxFuture, ExecOutcome, Transport, TransportError};

    /// Counts every transport call and fails any that arrives.
    struct Counting(AtomicUsize);

    impl Transport for Counting {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Err(TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "no transport call is allowed".to_owned(),
                })
            })
        }
    }

    #[tokio::test]
    async fn tokened_claim_without_a_pinned_authority_is_refused_before_any_transport_call() {
        let hosts = vec![super::host("authority"), super::host("worker-a")];
        let manifest_text = r#"
[manifest]
name = "no-authority"
on = "@all"

[job]
command = ["true"]

[matrix]
seed = ["one"]
"#;
        let prepared = prepare_submit(manifest_text, None, None, &Limits::default(), &|_| {
            Ok(hosts.clone())
        })
        .expect("prepared submission");
        let transport = Counting(AtomicUsize::new(0));
        let client = JobClient::new(&transport);
        let options = SubmitOptions {
            token: Some("t".to_owned()),
            ..SubmitOptions::default()
        };

        let error = claim_store_and_prune(&client, &prepared, &options)
            .await
            .expect_err("a tokened claim needs the authority");

        assert!(
            matches!(error, SubmitError::RunCoordinationRequired),
            "{error}"
        );
        assert_eq!(
            transport.0.load(Ordering::SeqCst),
            0,
            "transport was called"
        );
    }
}
