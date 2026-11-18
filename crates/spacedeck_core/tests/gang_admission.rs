//! Deterministic gang admission and rendezvous contract coverage.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use base64::Engine as _;
use base64::engine::general_purpose;
use spacedeck_core::gang::{AdmissionFailure, GangPlan};
use spacedeck_core::inventory::{Host, Limits};
use spacedeck_core::launch;
use spacedeck_core::manifest::Manifest;
use std::str;

fn host(name: &str, tags: &[&str], peer_addr: &str, slots: u32) -> Host {
    Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        local: false,
        peer_addr: Some(peer_addr.to_owned()),
        tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
        gpus: slots,
        slots,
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

fn plan(text: &str) -> GangPlan {
    GangPlan::from_manifest(&Manifest::from_toml(text).expect("valid manifest")).expect("gang")
}

fn always(_: &str, _: &Host) -> bool {
    true
}

fn limits() -> Limits {
    Limits {
        max_hosts_per_op: 64,
        max_jobs_per_manifest: 256,
        max_running_per_manifest: 256,
        max_tenants: 4,
        autoconfirm_max_hosts: 2,
        ..Limits::default()
    }
}

fn exhaustive_max(
    plan: &GangPlan,
    candidates: &[(Host, u32)],
    rank_index: usize,
    free: &mut [u32],
) -> usize {
    if rank_index == plan.ranks.len() {
        return 0;
    }
    let rank = &plan.ranks[rank_index];
    let mut best = if rank.rank == 0 {
        usize::MIN
    } else {
        exhaustive_max(plan, candidates, rank_index + 1, free)
    };
    for (host_index, (host, _)) in candidates.iter().enumerate() {
        if rank
            .require
            .iter()
            .any(|tag| !host.tags.iter().any(|host_tag| host_tag == tag))
            || free[host_index] < rank.slots
        {
            continue;
        }
        free[host_index] -= rank.slots;
        let score = 1 + exhaustive_max(plan, candidates, rank_index + 1, free);
        free[host_index] += rank.slots;
        best = best.max(score);
    }
    best
}

#[test]
fn backtracking_keeps_a_narrow_rank_on_its_only_host() {
    let counterexample_plan = plan(
        r#"
[manifest]
name = "counterexample"
kind = "gang"
on = "@all"
workers = 2

[job]
command = ["run"]
slots_per_job = 1

[rank.1]
require = ["taghost"]
"#,
    );
    let candidates = vec![
        (host("tag", &["taghost"], "10.254.0.2", 1), 1),
        (host("plain", &[], "10.254.0.3", 1), 1),
    ];

    let admission = counterexample_plan
        .admit(&candidates, &always)
        .expect("feasible");
    assert_eq!(
        admission
            .assignments
            .iter()
            .find(|assignment| assignment.rank == 1)
            .map(|assignment| assignment.host.as_str()),
        Some("tag")
    );
    assert_eq!(
        admission
            .assignments
            .iter()
            .find(|assignment| assignment.rank == 0)
            .map(|assignment| assignment.host.as_str()),
        Some("plain")
    );
}

#[test]
fn repeated_admission_is_deterministic() {
    let stable_plan = plan(
        r#"
[manifest]
name = "stable"
kind = "gang"
on = "@all"
workers = 3
placement = "spread"

[job]
command = ["run"]
slots_per_job = 1
"#,
    );
    let candidates = vec![
        (host("a", &[], "10.254.0.2", 2), 2),
        (host("b", &[], "10.254.0.3", 2), 2),
        (host("c", &[], "10.254.0.4", 2), 2),
    ];
    let expected = stable_plan.admit(&candidates, &always).expect("feasible");
    for _ in 0..16 {
        assert_eq!(
            stable_plan.admit(&candidates, &always).expect("feasible"),
            expected
        );
    }
}

#[test]
fn planner_matches_a_tiny_exhaustive_cardinality_oracle() {
    let oracle_plan = plan(
        r#"
[manifest]
name = "oracle"
kind = "gang"
on = "@all"
workers = 4
min_workers = 1

[job]
command = ["run"]
slots_per_job = 1

[rank.1]
slots_per_job = 2

[rank.2]
require = ["special"]
"#,
    );
    let candidates = vec![
        (host("special", &["special"], "10.254.0.2", 2), 2),
        (host("plain", &[], "10.254.0.3", 1), 1),
    ];
    let expected = exhaustive_max(&oracle_plan, &candidates, 0, &mut [2, 1]);
    let admission = oracle_plan
        .admit(&candidates, &always)
        .expect("rank 0 fits");
    assert_eq!(admission.world_size as usize, expected);
}

#[test]
fn quorum_allows_a_declared_cap_to_reduce_world_size() {
    let quorum_plan = plan(
        r#"
[manifest]
name = "quorum"
kind = "gang"
on = "@all"
workers = 4
min_workers = 2

[job]
command = ["run"]
slots_per_job = 1

[rank.0]
slots_per_job = 0
"#,
    );
    let candidates = vec![
        (host("a", &[], "10.254.0.2", 2), 2),
        (host("b", &[], "10.254.0.3", 2), 2),
    ];
    let mut configured = limits();
    configured.max_running_per_manifest = 2;
    configured.max_tenants = 1;

    let admission = quorum_plan
        .admit_with_limits(&candidates, &always, &configured, Some(4))
        .expect("declared quorum permits two ranks");
    assert_eq!(admission.world_size, 2);

    let full = plan(
        r#"
[manifest]
name = "full"
kind = "gang"
on = "@all"
workers = 4

[job]
command = ["run"]
"#,
    );
    let error = full
        .admit_with_limits(&candidates, &always, &configured, Some(4))
        .expect_err("a full gang cannot be silently shrunk");
    assert!(
        matches!(error, AdmissionFailure::LimitExceeded { .. }),
        "{error}"
    );
}

#[test]
fn manifest_expansion_and_running_caps_are_both_hard() {
    let base_plan = plan(
        r#"
[manifest]
name = "cap-seams"
kind = "gang"
on = "@all"
workers = 3
min_workers = 2

[job]
command = ["run"]
slots_per_job = 1
"#,
    );
    let candidates = vec![
        (host("a", &[], "10.254.0.2", 3), 3),
        (host("b", &[], "10.254.0.3", 3), 3),
    ];

    let mut configured = limits();
    configured.max_jobs_per_manifest = 2;
    let error = base_plan
        .admit_with_limits(&candidates, &always, &configured, None)
        .expect_err("manifest expansion cap");
    assert!(
        matches!(
            error,
            AdmissionFailure::LimitExceeded {
                limit: "max_jobs_per_manifest",
                ..
            }
        ),
        "{error}"
    );

    let mut configured = limits();
    configured.max_running_per_manifest = 2;
    let admission = base_plan
        .admit_with_limits(&candidates, &always, &configured, None)
        .expect("quorum permits the running cap");
    assert_eq!(admission.world_size, 2);

    let manifest_cap = plan(
        r#"
[manifest]
name = "manifest-cap"
kind = "gang"
on = "@all"
workers = 3
min_workers = 2
max_parallel = 2

[job]
command = ["run"]
slots_per_job = 1
"#,
    );
    let configured = limits();
    let admission = manifest_cap
        .admit_with_limits(&candidates, &always, &configured, None)
        .expect("manifest cap");
    assert_eq!(admission.world_size, 2);
}

#[test]
fn host_and_tenant_caps_are_checked_before_placement() {
    let cap_plan = plan(
        r#"
[manifest]
name = "caps"
kind = "gang"
on = "@all"
workers = 2

[job]
command = ["run"]
slots_per_job = 1
"#,
    );
    let candidates = vec![
        (host("a", &[], "10.254.0.2", 1), 1),
        (host("b", &[], "10.254.0.3", 1), 1),
    ];
    let mut configured = limits();
    configured.max_hosts_per_op = 1;
    let error = cap_plan
        .admit_with_limits(&candidates, &always, &configured, None)
        .expect_err("host cap");
    assert!(
        matches!(error, AdmissionFailure::LimitExceeded { .. }),
        "{error}"
    );

    let tenant_plan = plan(
        r#"
[manifest]
name = "tenant-cap"
kind = "gang"
on = "@all"
workers = 1

[job]
command = ["run"]
slots_per_job = 0
"#,
    );
    let mut configured = limits();
    configured.max_tenants = 0;
    let error = tenant_plan
        .admit_with_limits(
            &[(host("a", &[], "10.254.0.2", 1), 1)],
            &always,
            &configured,
            None,
        )
        .expect_err("tenant cap");
    assert!(
        matches!(error, AdmissionFailure::LimitExceeded { .. }),
        "{error}"
    );
}

#[test]
fn exhausted_search_is_distinct_from_infeasibility() {
    let plan = plan(
        r#"
[manifest]
name = "bounded"
kind = "gang"
on = "@all"
workers = 3
min_workers = 1

[job]
command = ["run"]
"#,
    );
    let candidates = vec![
        (host("a", &[], "10.254.0.2", 1), 1),
        (host("b", &[], "10.254.0.3", 1), 1),
    ];
    let error = plan
        .admit_with_limits_and_budget(&candidates, &always, &limits(), None, 0)
        .expect_err("zero search budget is indeterminate");
    assert!(
        matches!(error, AdmissionFailure::SearchExhausted { .. }),
        "{error}"
    );
}

#[test]
fn ipv6_endpoints_and_hostfile_keep_the_address_boundary() {
    let plan = plan(
        r#"
[manifest]
name = "ipv6"
kind = "gang"
on = "@all"
workers = 2

[job]
command = ["run"]
"#,
    );
    let candidates = vec![
        (host("a", &[], "2001:db8::1", 1), 1),
        (host("b", &[], "2001:db8::2", 1), 1),
    ];
    let admission = plan.admit(&candidates, &always).expect("feasible");
    let rank_zero = admission.rendezvous("g", 0, None);
    assert_eq!(rank_zero["coord"], "[2001:db8::1]:5555");
    assert!(
        admission
            .peers
            .iter()
            .all(|peer| peer.starts_with('[') && peer.contains("]:5555"))
    );
    assert!(admission.hostfile().contains("2001:db8::1 slots=1"));
    assert!(admission.hostfile().contains("2001:db8::2 slots=1"));
}

#[test]
fn a_zoned_ipv6_peer_survives_into_the_launched_rendezvous_env() {
    // A link-local lab fleet. The zone must reach the worker
    // unambiguously — bracketed, with the port outside the brackets — through
    // the exact bytes the launch script decodes from stdin, and the hostfile
    // must carry the address back out with its zone intact.
    let plan = plan(
        r#"
[manifest]
name = "zoned"
kind = "gang"
on = "@all"
workers = 2

[job]
command = ["run"]
"#,
    );
    let candidates = vec![
        (host("a", &[], "fe80::1%eth0", 1), 1),
        (host("b", &[], "[fe80::2%eth0]", 1), 1),
    ];
    let admission = plan.admit(&candidates, &always).expect("feasible");
    let env = admission.environment("g", 1, Some(6000), None);
    assert_eq!(env["SPACEDECK_COORD"], "[fe80::1%eth0]:5555");
    assert_eq!(env["SPACEDECK_COORD_ADDR"], "fe80::1%eth0");
    assert_eq!(
        env["SPACEDECK_PEERS"],
        "[fe80::1%eth0]:5555,[fe80::2%eth0]:5555"
    );

    let payload = launch::env_payload(&env).expect("portable env");
    let decoded: Vec<(String, String)> = payload
        .split(|byte| *byte == 0)
        .filter(|record| !record.is_empty())
        .map(|record| {
            let text = str::from_utf8(record).expect("utf8 record");
            let (name, value) = text.split_once('=').expect("name=value");
            let bytes = general_purpose::STANDARD
                .decode(value)
                .expect("base64 value");
            (
                name.to_owned(),
                String::from_utf8(bytes).expect("utf8 value"),
            )
        })
        .collect();
    assert!(decoded.contains(&(
        "SPACEDECK_COORD".to_owned(),
        "[fe80::1%eth0]:5555".to_owned()
    )));
    assert!(decoded.contains(&(
        "SPACEDECK_PEERS".to_owned(),
        "[fe80::1%eth0]:5555,[fe80::2%eth0]:5555".to_owned()
    )));

    let hostfile = admission.hostfile();
    assert_eq!(hostfile, "fe80::1%eth0 slots=1\nfe80::2%eth0 slots=1\n");
}
