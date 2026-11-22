use super::{
    LEGACY_SUBMISSION_RECORD_VERSION, LegacyClaim, SUBMISSION_RECORD_VERSION, SubmissionAdmission,
    SubmissionCandidateHost, SubmissionHookPhase, SubmissionLaunchPhase, SubmissionMember,
    SubmissionOptions, SubmissionRecord, SubmissionRecordVersion, TokenAuthority, TokenOwner,
};
use crate::inventory::Host;
use crate::manifest::ManifestKind;
use std::collections::BTreeSet;

fn host(name: &str) -> Host {
    Host {
        name: name.to_owned(),
        addr: name.to_owned(),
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

#[test]
fn a_legacy_owner_that_merely_starts_with_the_frame_version_is_a_raw_owner() {
    // A frame is `owner-v1.<len>.<payload>`; a legacy display name such as
    // `owner-v1legacy` shares the version's letters but not its delimiter
    // and must migrate as a raw owner rather than fail as a broken frame.
    let authority = TokenAuthority {
        locator: "authority".to_owned(),
        machine_id: "machine-a".to_owned(),
        namespace: "fleet-v1".to_owned(),
    };
    let claim = |digest: &str, owner: String| LegacyClaim {
        authority: "old-a".to_owned(),
        namespace: "fleet-v1".to_owned(),
        digest: digest.to_owned(),
        owner,
        fingerprint: None,
    };
    let claims = [
        claim("legacy", "owner-v1legacy".to_owned()),
        claim("framed", super::frame_owner("client").unwrap()),
    ];
    let plan = super::plan_legacy_migration(authority, &["old-a".to_owned()], &claims, true, true)
        .expect("a raw legacy owner must migrate");
    assert_eq!(
        plan.claims["legacy"],
        TokenOwner::try_new("owner-v1legacy", None).unwrap()
    );
    assert_eq!(
        plan.claims["framed"],
        TokenOwner::try_new("client", None).unwrap()
    );
}

#[test]
fn the_hash_is_fixed_rather_than_whatever_the_toolchain_provides() {
    // Pinned values. If these change, every live token relocates and the
    // mechanism silently stops preventing duplicates.
    assert_eq!(super::hash(""), 0xcbf2_9ce4_8422_2325);
    assert_eq!(super::hash("a"), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(super::digest("sweep-2026-08-21").len(), 16);
}

#[test]
fn a_token_lands_on_the_same_host_however_the_inventory_is_ordered() {
    // The retry that this mechanism exists for often runs on a different
    // machine, whose configuration file may list the same hosts in a
    // different order.
    let forward = vec![host("a"), host("b"), host("c"), host("d")];
    let backward = vec![host("d"), host("c"), host("b"), host("a")];
    for token in ["one", "two", "three", "a-longer-token-value"] {
        assert_eq!(
            super::home(token, &forward).unwrap().name,
            super::home(token, &backward).unwrap().name,
            "{token}"
        );
    }
}

#[test]
fn adding_a_host_moves_almost_no_tokens() {
    // The property the whole function exists for. A token's home is the
    // only place a retry knows to look, so a home that moves when the
    // inventory changes hands the retry a host that has never heard of the
    // token — which answers "won", and the duplicate launches.
    //
    // `hash(token) % len` moves nearly every token when `len` changes by
    // one. Rendezvous hashing moves only those the new host now scores
    // highest for.
    let before: Vec<Host> = (1..=10).map(|i| host(&format!("h{i}"))).collect();
    let mut after = before.clone();
    after.push(host("h11"));

    let tokens: Vec<String> = (0..400).map(|i| format!("token-{i}")).collect();
    let moved = tokens
        .iter()
        .filter(|t| {
            super::home(t, &before).map(|h| &h.name) != super::home(t, &after).map(|h| &h.name)
        })
        .count();

    // One in eleven is the expectation; the bound is loose enough not to be
    // flaky and tight enough that `% len` — which moves roughly nine in ten
    // — could never pass it.
    assert!(
        moved < tokens.len() / 4,
        "{moved} of {} tokens changed home when one host was added",
        tokens.len()
    );

    // And every token that did *not* move must still resolve to a host that
    // exists, which is what makes the survivors safe rather than merely
    // unchanged.
    for token in &tokens {
        assert!(super::home(token, &after).is_some());
    }
}

#[test]
fn removing_a_host_moves_only_what_it_held() {
    // The other direction, and the one the fleet sweep already covers: a
    // token homed on a host that is gone has to move, and nothing else
    // should.
    let before: Vec<Host> = (1..=8).map(|i| host(&format!("h{i}"))).collect();
    let after: Vec<Host> = before.iter().filter(|h| h.name != "h3").cloned().collect();

    for i in 0..300 {
        let token = format!("t-{i}");
        let was = super::home(&token, &before).map(|h| h.name.clone());
        let now = super::home(&token, &after).map(|h| h.name.clone());
        if was.as_deref() != Some("h3") {
            assert_eq!(was, now, "token {token} moved although its home remained");
        }
    }
}

#[test]
fn different_tokens_spread_over_the_fleet() {
    // Not a uniformity guarantee, just a check that the hash is doing
    // something: all tokens landing on one host would work but would make
    // that host a single point of failure for every submit.
    let hosts: Vec<Host> = ["a", "b", "c", "d", "e", "f", "g", "h"]
        .into_iter()
        .map(host)
        .collect();
    let mut seen = BTreeSet::new();
    for i in 0..64 {
        seen.insert(
            super::home(&format!("token-{i}"), &hosts)
                .unwrap()
                .name
                .clone(),
        );
    }
    assert!(seen.len() > 1, "every token landed on {seen:?}");
}

#[test]
fn an_empty_fleet_has_no_home() {
    assert!(super::home("x", &[]).is_none());
}

#[test]
fn one_host_is_always_the_home() {
    let hosts = vec![host("only")];
    assert_eq!(super::home("anything", &hosts).unwrap().name, "only");
}

fn pending_submission_record() -> SubmissionRecord {
    SubmissionRecord::try_new(
        "a".repeat(64),
        "manifest",
        ManifestKind::Matrix,
        "b".repeat(64),
        1,
        SubmissionOptions {
            allow_degraded: false,
            drain_to_completion: false,
            max_parallel: 1,
            max_tenants: None,
            retention_days: 1,
            log_cap_bytes: 1,
            env_passthrough: Vec::new(),
        },
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap()
}

#[test]
fn new_submission_records_use_the_coordinated_version() {
    let record = pending_submission_record();

    assert_eq!(record.schema, SUBMISSION_RECORD_VERSION);
    assert_eq!(
        record.version_classification(),
        Some(SubmissionRecordVersion::CoordinatedV4)
    );
    assert!(record.is_coordinated());
    record.validate().unwrap();
    record.validate_coordinated().unwrap();
}

#[test]
fn legacy_submission_records_decode_and_round_trip_without_upgrade() {
    let mut value = serde_json::to_value(pending_submission_record()).unwrap();
    value["schema"] = serde_json::Value::String(LEGACY_SUBMISSION_RECORD_VERSION.to_owned());
    let encoded = serde_json::to_vec(&value).unwrap();

    let record = SubmissionRecord::decode(&encoded).unwrap();
    assert_eq!(
        record.version_classification(),
        Some(SubmissionRecordVersion::LegacyV3)
    );
    assert!(!record.is_coordinated());
    assert_eq!(record.schema, LEGACY_SUBMISSION_RECORD_VERSION);
    assert!(record.validate_coordinated().is_err());

    let round_tripped = SubmissionRecord::decode(&record.encode().unwrap()).unwrap();
    assert_eq!(round_tripped, record);
    assert_eq!(round_tripped.schema, LEGACY_SUBMISSION_RECORD_VERSION);
}

#[test]
fn unknown_submission_record_version_is_not_classified_or_validated() {
    let mut record = pending_submission_record();
    record.schema = "spacedeck/submission-v5".to_owned();

    assert_eq!(record.version_classification(), None);
    assert!(!record.is_coordinated());
    assert!(record.validate().is_err());
}

/// The reason an owner frame was refused, or `None` when it decoded.
fn owner_refusal(frame: &str) -> Option<&'static str> {
    match super::unframe_owner(frame) {
        Ok(_) => None,
        Err(super::AuthorityError::InvalidOwner { reason }) => Some(reason),
        Err(other) => panic!("{frame:?}: unexpected {other:?}"),
    }
}

#[test]
fn an_owner_frame_decodes_only_in_its_exact_canonical_form() {
    let framed = super::frame_owner("alice").unwrap();
    assert_eq!(super::unframe_owner(&framed).unwrap(), "alice");
    let too_long = format!("owner-v1.{}.YQ", super::MAX_OWNER_BYTES + 1);
    let cases = [
        ("owner-v1", "owner frame has no byte length"),
        ("owner-v1.5", "owner frame has no payload"),
        (
            "owner-v2.5.YWxpY2U",
            "owner frame has an unsupported version or extra fields",
        ),
        (
            "owner-v1.5.YWxpY2U.x",
            "owner frame has an unsupported version or extra fields",
        ),
        (
            "owner-v1.five.YWxpY2U",
            "owner frame length is not a number",
        ),
        (
            "owner-v1.0.YQ",
            "owner frame length is outside the size limit",
        ),
        (
            too_long.as_str(),
            "owner frame length is outside the size limit",
        ),
        (
            "owner-v1.3.@@@@",
            "owner frame payload is not URL-safe base64",
        ),
        (
            "owner-v1.4.YWxpY2U",
            "owner frame length does not match its payload",
        ),
        ("owner-v1.1._w", "owner frame payload is not UTF-8"),
    ];
    for (frame, expected) in cases {
        assert_eq!(owner_refusal(frame), Some(expected), "{frame:?}");
    }
}

#[test]
fn a_token_identity_must_carry_this_protocol_and_a_hex_digest() {
    let authority = TokenAuthority::try_new("authority", "machine-a", "fleet-v1").unwrap();
    let identity = authority.token("token").unwrap();
    identity.validate().unwrap();

    let mut protocol = identity.clone();
    protocol.protocol = "spacedeck/token-v2".to_owned();
    assert!(matches!(
        protocol.validate(),
        Err(super::AuthorityError::UnsupportedProtocol { .. })
    ));
    let mut digest_version = identity.clone();
    digest_version.digest_version = "md5".to_owned();
    assert!(matches!(
        digest_version.validate(),
        Err(super::AuthorityError::UnsupportedDigest { .. })
    ));
    let mut namespace = identity.clone();
    namespace.namespace = "../fleet".to_owned();
    assert!(namespace.validate().is_err());
    for digest in ["abc".to_owned(), "g".repeat(64)] {
        let mut malformed = identity.clone();
        malformed.digest = digest;
        assert!(matches!(
            malformed.validate(),
            Err(super::AuthorityError::InvalidDigest { .. })
        ));
    }
}

fn record_refusal(result: Result<(), super::AuthorityError>) -> Option<&'static str> {
    match result {
        Ok(()) => None,
        Err(super::AuthorityError::InvalidSubmissionRecord { reason }) => Some(reason),
        Err(other) => panic!("unexpected {other:?}"),
    }
}

#[test]
fn submission_options_refuse_zero_limits_and_unusable_environment_names() {
    let valid = SubmissionOptions {
        allow_degraded: false,
        drain_to_completion: false,
        max_parallel: 2,
        max_tenants: Some(1),
        retention_days: 1,
        log_cap_bytes: 1,
        env_passthrough: vec!["HOME".to_owned(), "CUDA_VISIBLE_2".to_owned()],
    };
    assert_eq!(record_refusal(valid.validate()), None);
    let with = |change: &dyn Fn(&mut SubmissionOptions)| {
        let mut options = valid.clone();
        change(&mut options);
        record_refusal(options.validate())
    };
    let names =
        |names: &[&str]| -> Vec<String> { names.iter().map(|name| (*name).to_owned()).collect() };
    assert_eq!(
        with(&|o| o.max_parallel = 0),
        Some("max_parallel must be positive")
    );
    assert_eq!(
        with(&|o| o.max_tenants = Some(0)),
        Some("max_tenants must be positive when set")
    );
    assert_eq!(
        with(&|o| o.log_cap_bytes = 0),
        Some("log_cap_bytes must be positive")
    );
    for bad in [
        names(&["2FAST"]),
        names(&["__sd_secret"]),
        names(&["A", "A"]),
    ] {
        assert_eq!(
            with(&|o| o.env_passthrough.clone_from(&bad)),
            Some("env_passthrough has an invalid or duplicate name"),
            "{bad:?}"
        );
    }
}

/// A member pinned to `host`.
fn on(id: &str, ordinal: u32, host: &str) -> SubmissionMember {
    SubmissionMember::on_host(id, ordinal, host)
}

#[test]
fn an_admission_needs_unique_members_pinned_inside_its_hosts() {
    let fingerprint = "c".repeat(64);
    let admit = |members: Vec<SubmissionMember>| {
        record_refusal(
            super::SubmissionAdmission::try_new(
                vec!["a".to_owned(), "b".to_owned()],
                members,
                fingerprint.clone(),
            )
            .map(|_| ()),
        )
    };
    assert_eq!(admit(vec![on("m0", 0, "a"), on("m1", 1, "b")]), None);
    assert_eq!(
        admit(Vec::new()),
        Some("admission member list is empty or oversized")
    );
    assert_eq!(
        admit(vec![on("m0", 0, "a"), on("m0", 1, "b")]),
        Some("admission member identity is duplicated")
    );
    assert_eq!(
        admit(vec![on("m0", 0, "a"), on("m1", 0, "b")]),
        Some("admission member identity is duplicated")
    );
    assert_eq!(
        admit(vec![SubmissionMember::new("m0", 0)]),
        Some("admitted member has no pinned host")
    );
    assert_eq!(
        admit(vec![on("m0", 0, "elsewhere")]),
        Some("member host is outside the admission host list")
    );
    assert!(
        super::SubmissionAdmission::try_new(
            vec!["a".to_owned()],
            vec![on("", 0, "a")],
            fingerprint.clone()
        )
        .is_err()
    );
}

/// A pending record with two members, admitted as `members` on host `a` and
/// ready to launch.
fn admitted_record(members: Vec<SubmissionMember>) -> SubmissionRecord {
    let mut record = pending_submission_record();
    record.member_ids = vec![
        SubmissionMember::new("m0", 0),
        SubmissionMember::new("m1", 1),
    ];
    record.admission = Some(SubmissionAdmission {
        hosts: vec!["a".to_owned()],
        world_size: u32::try_from(members.len()).unwrap(),
        members,
        fingerprint: "c".repeat(64),
        coord_addr: String::new(),
        coord_port: 0,
        peers: Vec::new(),
    });
    record.progress.launch = SubmissionLaunchPhase::Ready;
    record
}

/// Each immutable part of a submission record refuses its own malformation:
/// the digest-shaped id, the candidate hosts, their captured identities, and
/// the admission's members, which must name an immutable member exactly.
#[test]
fn a_submission_record_refuses_each_malformed_immutable_part() {
    let refusal = |record: SubmissionRecord| record_refusal(record.validate());
    let changed = |change: &dyn Fn(&mut SubmissionRecord)| {
        let mut record = pending_submission_record();
        change(&mut record);
        refusal(record)
    };
    assert_eq!(changed(&|_| {}), None);
    assert_eq!(
        changed(&|record| record.submission_id = "g".repeat(64)),
        Some("submission id is not a 64-character digest")
    );
    assert_eq!(
        changed(&|record| record.candidate_hosts = vec!["a".to_owned(), "a".to_owned()]),
        Some("submission candidate host list contains a duplicate")
    );
    assert_eq!(
        changed(&|record| {
            record.candidate_hosts = vec!["a".to_owned(), "b".to_owned()];
            record.candidate_host_identities = vec![
                SubmissionCandidateHost::try_new("a", "a:22", "machine-a", "/state/a").unwrap(),
            ];
        }),
        Some("candidate host identities do not cover the candidate snapshot")
    );
    assert_eq!(
        refusal(admitted_record(vec![SubmissionMember::on_host(
            "m0", 0, "a"
        )])),
        None
    );
    assert_eq!(
        refusal(admitted_record(vec![SubmissionMember::on_host(
            "m0", 5, "a"
        )])),
        Some("admission contains an unknown immutable member")
    );
}

/// A member launch is recorded only for a known member of a ready, pinned
/// admission; once the launch is complete only an already observed member is
/// accepted, and that changes nothing.
#[test]
fn a_member_launch_is_recorded_only_where_it_may_happen() {
    let launch = |mut record: SubmissionRecord, member: &str| {
        let outcome = record.mark_member_launched(member);
        (record_refusal(outcome), record.progress.launched_members)
    };
    let ready = admitted_record(vec![SubmissionMember::on_host("m0", 0, "a")]);
    assert_eq!(
        launch(ready.clone(), "ghost"),
        (Some("launched member is not in the submission"), Vec::new())
    );
    assert_eq!(
        launch(ready.clone(), "m1"),
        (Some("member launch has no pinned admission"), Vec::new())
    );
    let mut pending = ready.clone();
    pending.admission = None;
    pending.progress.launch = SubmissionLaunchPhase::Pending;
    assert_eq!(
        launch(pending, "m0"),
        (Some("member launch is not ready"), Vec::new())
    );
    // A gang completes once its admitted members launched, below full
    // strength too.
    let mut completed = ready;
    completed.kind = ManifestKind::Gang;
    completed.progress.hook = SubmissionHookPhase::Completed;
    completed.mark_member_launched("m0").unwrap();
    assert_eq!(completed.progress.launch, SubmissionLaunchPhase::Completed);
    assert_eq!(
        launch(completed.clone(), "m0"),
        (None, vec!["m0".to_owned()])
    );
    assert_eq!(
        launch(completed, "m1"),
        (
            Some("completed launch is missing the observed member"),
            vec!["m0".to_owned()]
        )
    );
}
