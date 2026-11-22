//! A gang launch refuses an invalid identity, host set, plan or assignment
//! before it touches any target.

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::gang::{Admission, GangPlan, Role};
use crate::inventory::Host;
use crate::manifest::Manifest;
use crate::token;
use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};

use super::super::{GangLaunchOptions, JobClient, JobClientError};
use super::follow_host;

/// Counts requests and answers none: validation must refuse first.
#[derive(Default)]
struct Untouched {
    calls: AtomicUsize,
}

impl Transport for Untouched {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let host = host.name.clone();
        Box::pin(async move {
            Err(TransportError::Unreachable {
                host,
                message: "validation should have refused first".to_owned(),
            })
        })
    }
}

fn gang_host(name: &str, addr: &str) -> Host {
    Host {
        name: name.to_owned(),
        addr: addr.to_owned(),
        slots: 4,
        ..follow_host()
    }
}

pub(super) fn hosts() -> Vec<Host> {
    vec![
        gang_host("alpha", "10.254.0.2"),
        gang_host("beta", "10.254.0.3"),
    ]
}

pub(super) fn plan() -> GangPlan {
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "validated-gang"
kind = "gang"
on = "@all"
workers = 2

[job]
command = ["true"]
slots_per_job = 0
"#,
    )
    .unwrap();
    GangPlan::from_manifest(&manifest).unwrap()
}

pub(super) fn admission(plan: &GangPlan) -> Admission {
    let candidates: Vec<_> = hosts().into_iter().map(|host| (host, 0)).collect();
    plan.admit(&candidates, &|_, _| true).unwrap()
}

/// Launches and returns the refusal's reason, asserting no target was asked.
async fn refusal(hosts: &[Host], plan: &GangPlan, admission: &Admission, id: &str) -> String {
    let transport = Untouched::default();
    let client = JobClient::new(&transport);
    let error = client
        .launch_gang_with_submission_id(
            hosts,
            plan,
            admission,
            "gang",
            id,
            &GangLaunchOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(transport.calls.load(Ordering::SeqCst), 0, "{error}");
    let JobClientError::GangLaunchInvalid { reason, .. } = error else {
        panic!("expected an invalid gang launch, got {error:?}");
    };
    reason
}

#[tokio::test]
async fn a_gang_submission_identity_must_be_one_safe_path_component() {
    let (plan, hosts) = (plan(), hosts());
    let admission = admission(&plan);
    let long = "a".repeat(token::MAX_AUTHORITY_COMPONENT_BYTES + 1);
    for (id, expected) in [
        ("", "is empty"),
        (long.as_str(), "byte limit"),
        ("..", "path dot component"),
        ("a/b", "only ASCII letters"),
    ] {
        let reason = refusal(&hosts, &plan, &admission, id).await;
        assert!(reason.contains(expected), "{id:?}: {reason}");
    }
}

#[tokio::test]
async fn a_gang_host_set_must_be_nonempty_with_distinct_clean_names() {
    let plan = plan();
    let admission = admission(&plan);
    let mut spaced = hosts();
    spaced[1].name = "be ta".to_owned();
    let mut twice = hosts();
    twice[1].name = "alpha".to_owned();
    for (hosts, expected) in [
        (Vec::new(), "host set is empty"),
        (spaced, "contains whitespace or control"),
        (twice, "occurs more than once"),
    ] {
        let reason = refusal(&hosts, &plan, &admission, "submission").await;
        assert!(reason.contains(expected), "{reason}");
    }
}

#[tokio::test]
async fn a_gang_plan_must_be_named_sized_and_complete() {
    let hosts = hosts();
    let good = plan();
    let admission = admission(&good);
    let mut zero = good.clone();
    zero.workers = 0;
    let mut unnamed = good.clone();
    unnamed.name = String::new();
    let mut short = good.clone();
    short.ranks.pop();
    for (plan, expected) in [
        (zero, "zero workers"),
        (unnamed, "plan name is empty"),
        (short, "1 rank requirements for 2 workers"),
    ] {
        let reason = refusal(&hosts, &plan, &admission, "submission").await;
        assert!(reason.contains(expected), "{reason}");
    }
}

#[tokio::test]
async fn a_gang_assignment_must_fit_a_known_routable_host_and_its_plan() {
    let hosts = hosts();
    let plan = plan();
    let good = admission(&plan);
    let mut unknown = good.clone();
    unknown.assignments[0].host = "ghost".to_owned();
    let mut slots = good.clone();
    slots.assignments[0].slots = 1;
    let mut far = good.clone();
    far.assignments[0].local_rank = u32::MAX;
    let mut wide = good.clone();
    wide.assignments[0].local_rank = 1;
    let mut ported = plan.clone();
    ported.worker_port_base = Some(u16::MAX);
    for (plan, admission, expected) in [
        (&plan, &unknown, "names unknown host \"ghost\""),
        (&plan, &slots, "requests 1 slot(s), but its plan requires 0"),
        (&ported, &far, "worker port outside u32"),
        (&ported, &wide, "outside 0..65535"),
    ] {
        let reason = refusal(&hosts, plan, admission, "submission").await;
        assert!(reason.contains(expected), "{reason}");
    }

    let mut heavy_plan = plan.clone();
    heavy_plan.ranks[0].slots = 5;
    let mut heavy = good.clone();
    heavy.assignments[0].slots = 5;
    let reason = refusal(&hosts, &heavy_plan, &heavy, "submission").await;
    assert!(reason.contains("with capacity 4"), "{reason}");

    let unroutable = vec![gang_host("alpha", "alpha"), gang_host("beta", "beta")];
    let reason = refusal(&unroutable, &plan, &good, "submission").await;
    assert!(
        reason.contains("no target-routable peer address"),
        "{reason}"
    );
}

/// Each plan and admission check refuses with its own reason before any
/// target is asked, so no later check stands in for a skipped one.
#[tokio::test]
async fn each_gang_admission_check_refuses_with_its_own_reason() {
    let hosts = hosts();
    let plan = plan();
    let good = admission(&plan);
    let mut capped = plan.clone();
    capped.max_parallel = Some(1);
    let mut two_coordinators = plan.clone();
    two_coordinators.ranks[1].role = Role::Coordinator;
    let mut peerless = good.clone();
    peerless.peers.pop();
    let mut empty_coord = good.clone();
    empty_coord.coord_addr = String::new();
    let mut control_coord = good.clone();
    control_coord.coord_addr = "10.254.0.2\u{1}".to_owned();
    let mut spaced_peer = good.clone();
    spaced_peer.peers[1] = "10.254.0.3 :29500".to_owned();
    let mut moved_coord = good.clone();
    moved_coord.coord_addr = "10.254.0.6".to_owned();
    let mut stacked = good.clone();
    stacked.assignments[1].host = "alpha".to_owned();
    let mut gapped = good.clone();
    gapped.assignments[1].local_rank = 1;
    for (plan, admission, expected) in [
        (&capped, &good, "2 ranks, above plan max_parallel 1"),
        (
            &two_coordinators,
            &good,
            "plan rank 1 has role coordinator, expected worker",
        ),
        (&plan, &peerless, "admission has 1 peers for 2 assignments"),
        (
            &plan,
            &empty_coord,
            "coordinator address is empty or unsafe",
        ),
        (
            &plan,
            &control_coord,
            "coordinator address is empty or unsafe",
        ),
        (
            &plan,
            &spaced_peer,
            "contains an empty or unsafe peer endpoint",
        ),
        (
            &plan,
            &moved_coord,
            "coordinator address does not match rank 0's host",
        ),
        (&plan, &stacked, "host \"alpha\" has duplicate local rank 0"),
        (
            &plan,
            &gapped,
            "host \"beta\" has non-contiguous local ranks",
        ),
    ] {
        let reason = refusal(&hosts, plan, admission, "submission").await;
        assert!(reason.contains(expected), "{expected}: {reason}");
    }
}
