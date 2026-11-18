use super::{
    LEGACY_SUBMISSION_RECORD_VERSION, LegacyClaim, SUBMISSION_RECORD_VERSION, SubmissionMember,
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
