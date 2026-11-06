use super::{
    AdmissionFailure, BTreeMap, GangError, GangPlan, Host, Manifest, Role, endpoint,
    endpoint_address, peer_address, valid_peer_address,
};
use crate::manifest::RenderedCommand;

fn host(name: &str, tags: &[&str], peer: Option<&str>) -> Host {
    Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        peer_addr: peer.map(ToOwned::to_owned),
        tags: tags.iter().map(|t| (*t).to_owned()).collect(),
        gpus: 1,
        slots: 1,
        slots_explicit: false,
        local: false,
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

/// The flagship shape from the use cases: rank 0 runs a different command
/// at zero slots, ranks 1.. run trials at one slot each.
const ACTOR_LEARNER: &str = r#"
[manifest]
name = "rl"
kind = "gang"
on = "edge,@queues"
workers = 4
coord_port = 5555
placement = "spread"
on_worker_exit = "kill"

[job]
command = ["python", "main.py", "--role", "{role}", "--rank", "{rank}"]
slots_per_job = 1

[job.env]
MASTER_ADDR = "{coord_addr}"
MASTER_PORT = "{coord_port}"

[rank.0]
slots_per_job = 0
command = ["python", "learner.py"]
"#;

fn plan() -> GangPlan {
    GangPlan::from_manifest(&Manifest::from_toml(ACTOR_LEARNER).unwrap()).unwrap()
}

fn always(_: &str, _: &Host) -> bool {
    true
}

#[test]
fn a_rank_override_changes_the_command_and_the_cost() {
    // The case that makes gangs worth having: not N identical workers.
    let plan = plan();
    assert_eq!(plan.ranks[0].slots, 0);
    assert_eq!(plan.ranks[1].slots, 1);
    assert_eq!(plan.ranks[0].role, Role::Coordinator);
    assert_eq!(plan.ranks[3].role, Role::Worker);
    let crate::manifest::Command::Argv(argv) = plan.ranks[0].job.command.clone().unwrap() else {
        panic!("expected argv")
    };
    assert_eq!(argv, vec!["python", "learner.py"]);
}

#[test]
fn command_previews_merge_rank_overrides_and_keep_admission_facts_symbolic() {
    let text = r#"
[manifest]
name = "preview-gang"
kind = "gang"
on = "@all"
workers = 2
require = ["gpu"]

[job]
command = ["train", "--rank", "{rank}", "--role", "{role}", "--world", "{world_size}", "--local", "{local_rank}", "--host", "{host}", "--id", "{job_id}", "--coord", "{coord_addr}"]
env = { SECRET = "never in preview" }
slots_per_job = 2

[rank.0]
slots_per_job = 0
command = ["learner", "--rank", "{rank}", "--role", "{role}", "{{.ID}}"]
"#;
    let plan = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap();
    let previews = plan.command_previews().unwrap();
    assert_eq!(previews.len(), 2);
    assert_eq!(previews[0].rank, Some(0));
    assert_eq!(previews[0].slots, 0);
    assert_eq!(previews[0].require, vec!["gpu"]);
    assert!(previews[0].brace_escapes);
    assert_eq!(previews[1].rank, Some(1));
    assert_eq!(previews[1].slots, 2);
    assert!(!previews[1].brace_escapes);

    let RenderedCommand::Argv(rank0) = &previews[0].command else {
        panic!("expected rank 0 argv preview");
    };
    assert_eq!(
        rank0,
        &["learner", "--rank", "0", "--role", "coordinator", "{.ID}"]
    );

    let RenderedCommand::Argv(rank1) = &previews[1].command else {
        panic!("expected rank 1 argv preview");
    };
    assert_eq!(rank1[0], "train");
    assert_eq!(rank1[2], "1");
    assert_eq!(rank1[4], "worker");
    assert_eq!(rank1[6], "{world_size}");
    assert_eq!(rank1[8], "{local_rank}");
    assert_eq!(rank1[10], "{host}");
    assert_eq!(rank1[12], "{job_id}");
    assert_eq!(rank1[14], "{coord_addr}");

    let json = serde_json::to_value(&previews[1]).unwrap();
    assert!(json.get("env").is_none());
    assert!(!json.to_string().contains("never in preview"));
    assert!(json["rank"].is_number());
}

#[test]
fn rank_private_env_is_omitted_from_previews_and_redacted_at_render() {
    let text = r#"
[manifest]
name = "private-rank-env"
kind = "gang"
on = "@all"
workers = 1

[job]
command = ["run"]

[rank.0]
env = { TOKEN = "super-secret{" }
"#;
    let plan = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap();
    assert_eq!(plan.command_previews().unwrap().len(), 1);

    let error =
        crate::manifest::render_job(&plan.ranks[0].job, &plan.name, BTreeMap::new()).unwrap_err();
    let message = error.to_string();
    assert!(matches!(
        error,
        crate::manifest::ManifestError::UnbalancedBrace { .. }
    ));
    assert!(message.contains("env.TOKEN"), "{message}");
    assert!(!message.contains("super-secret"), "{message}");
}

#[test]
fn rank_private_unknown_placeholder_is_redacted_at_render() {
    let text = r#"
[manifest]
name = "private-rank-env"
kind = "gang"
on = "@all"
workers = 1

[job]
command = ["run"]

[rank.0]
env = { TOKEN = "{super-secret-placeholder}" }
"#;
    let plan = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap();
    let error =
        crate::manifest::render_job(&plan.ranks[0].job, &plan.name, BTreeMap::new()).unwrap_err();
    let message = error.to_string();
    assert!(matches!(
        error,
        crate::manifest::ManifestError::UnknownVariable { .. }
    ));
    assert!(message.contains("env.TOKEN"), "{message}");
    assert!(!message.contains("super-secret-placeholder"), "{message}");
}

#[test]
fn a_zoned_ipv6_peer_round_trips_through_the_endpoint_helpers() {
    // A link-local peer keeps its zone, is bracketed exactly once
    // with the port, and the address comes back out whole.
    for input in ["fe80::1%eth0", "[fe80::1%eth0]"] {
        let rendered = endpoint(input, 5555);
        assert_eq!(rendered, "[fe80::1%eth0]:5555", "{input}");
        assert_eq!(endpoint_address(&rendered), "fe80::1%eth0", "{input}");
        assert!(valid_peer_address(input), "{input}");
    }
    assert_eq!(endpoint_address("fe80::1%eth0"), "fe80::1%eth0");
    assert_eq!(endpoint_address("10.254.0.2:5555"), "10.254.0.2");
}

#[test]
fn an_override_inherits_the_keys_it_does_not_set() {
    // Rank 0 sets no env, so it must still get the base block's.
    let plan = plan();
    assert_eq!(plan.ranks[0].job.env["MASTER_ADDR"], "{coord_addr}");
}

#[test]
fn quorum_counts_ranks_and_not_slots() {
    // Four ranks costing three slots. The naive "find slots for at least
    // min_workers" reading is satisfied by three runners and no
    // coordinator, which is not this gang.
    let plan = plan();
    let total: u32 = plan.ranks.iter().map(|r| r.slots).sum();
    assert_eq!(plan.workers, 4);
    assert_eq!(total, 3);

    let candidates = vec![
        (host("edge", &[], Some("10.254.0.2")), 1),
        (host("queue1", &[], Some("192.0.2.1")), 1),
        (host("queue2", &[], Some("192.0.2.2")), 1),
    ];
    let admission = plan.admit(&candidates, &always).unwrap();
    assert_eq!(admission.world_size, 4);
}

#[test]
fn spread_puts_one_rank_per_host_while_hosts_remain() {
    let plan = plan();
    let candidates = vec![
        (host("a", &[], Some("10.254.0.2")), 4),
        (host("b", &[], Some("10.254.0.3")), 4),
        (host("c", &[], Some("10.254.0.4")), 4),
    ];
    let admission = plan.admit(&candidates, &always).unwrap();
    let hosts: Vec<&str> = admission
        .assignments
        .iter()
        .map(|a| a.host.as_str())
        .collect();
    // Four ranks over three hosts: one each, then the fourth doubles up.
    assert_eq!(
        hosts
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3
    );
}

#[test]
fn pack_fills_a_host_before_touching_the_next() {
    let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"");
    let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    let candidates = vec![
        (host("a", &[], Some("10.254.0.2")), 4),
        (host("b", &[], Some("10.254.0.3")), 4),
    ];
    let admission = plan.admit(&candidates, &always).unwrap();
    let on_a = admission
        .assignments
        .iter()
        .filter(|x| x.host == "a")
        .count();
    assert!(on_a >= 3, "pack scattered: {:?}", admission.assignments);
}

#[test]
fn a_gang_that_cannot_reach_quorum_waits_whole() {
    // No partial gangs: a fragment sits forever on a world_size that will
    // never arrive.
    let plan = plan();
    let candidates = vec![(host("only", &[], Some("10.254.0.2")), 1)];
    let error = plan.admit(&candidates, &always).unwrap_err();
    assert!(
        matches!(error, AdmissionFailure::BelowQuorum { .. }),
        "{error}"
    );
}

#[test]
fn a_gang_whose_coordinator_does_not_fit_is_refused_rather_than_launched() {
    // Quorum counts ranks, and the ranks are not interchangeable. When the
    // coordinator is the *large* rank — the ordinary shape, since it is
    // usually the one holding the model — it is the first to fail to find
    // room. The workers then all fit, quorum passes, and every one of them
    // is told to rendezvous with `{coord}`, which resolved to the lowest
    // admitted rank: another worker, running worker code.
    //
    // `min_workers` below `workers` is the ordinary tolerant setting —
    // losing one worker out of four is survivable. Losing rank 0 is not,
    // and a count of admitted ranks cannot tell the two cases apart.
    let text = ACTOR_LEARNER
        .replace("workers = 4", "workers = 4\nmin_workers = 3")
        .replace("[rank.0]\nslots_per_job = 0", "[rank.0]\nslots_per_job = 8");
    let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    assert_eq!(plan.ranks[0].slots, 8);
    assert_eq!(plan.min_workers, 3);

    // Room for every worker, and for no coordinator.
    let candidates = vec![
        (host("a", &[], Some("10.254.0.2")), 2),
        (host("b", &[], Some("10.254.0.3")), 2),
    ];
    let error = plan.admit(&candidates, &always).unwrap_err();
    assert!(
        matches!(error, AdmissionFailure::NoCoordinator { .. }),
        "{error}"
    );
}

#[test]
fn the_coordinator_address_is_rank_zero_and_not_merely_the_first() {
    let plan = plan();
    let candidates = vec![
        (host("a", &[], Some("10.254.0.2")), 4),
        (host("b", &[], Some("10.254.0.3")), 4),
    ];
    let admission = plan.admit(&candidates, &always).unwrap();
    let rank0 = admission
        .assignments
        .iter()
        .find(|a| a.rank == 0)
        .expect("rank 0 is admitted");
    let expected = if rank0.host == "a" {
        "10.254.0.2"
    } else {
        "10.254.0.3"
    };
    assert_eq!(admission.coord_addr, expected);
    // And every rank is pointed at it, which is the property that matters.
    for assignment in &admission.assignments {
        let vars = admission.rendezvous("g", assignment.rank, None);
        assert_eq!(vars.get("coord_addr").map(String::as_str), Some(expected));
    }
}

#[test]
fn a_hard_rank_constraint_fails_the_gang_rather_than_degrading() {
    // `[rank.0] on = "edge"` that quietly becomes "anywhere" strands the
    // learner on a Queue while the big GPU idles.
    let text = format!("{ACTOR_LEARNER}on = \"edge\"\n");
    let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    assert_eq!(plan.ranks[0].on.as_deref(), Some("edge"));
    let candidates = vec![
        (host("queue1", &[], Some("192.0.2.1")), 4),
        (host("queue2", &[], Some("192.0.2.2")), 4),
    ];
    let only_edge = |expression: &str, host: &Host| host.name == expression;
    let error = plan.admit(&candidates, &only_edge).unwrap_err();
    assert!(
        matches!(error, AdmissionFailure::RankUnplaceable { rank: 0, .. }),
        "{error}"
    );
}

#[test]
fn a_host_with_no_usable_peer_address_is_refused() {
    // Launching anyway produces a gang that hangs at rendezvous forever,
    // and the design guarantees spacedeck cannot see why.
    let plan = plan();
    let candidates = vec![
        (host("edge", &[], None), 4),
        (host("queue1", &[], Some("192.0.2.1")), 4),
    ];
    let error = plan.admit(&candidates, &always).unwrap_err();
    assert!(
        matches!(error, AdmissionFailure::NoPeerAddress { .. }),
        "{error}"
    );
}

#[test]
fn a_dotted_address_counts_as_routable_and_a_bare_label_does_not() {
    assert_eq!(
        peer_address(&host("x", &[], None)).as_deref(),
        None,
        "a bare label is as likely to be an ssh alias as a hostname"
    );
    let mut dotted = host("x", &[], None);
    dotted.addr = "queue1.tailnet.ts.net".to_owned();
    assert_eq!(
        peer_address(&dotted).as_deref(),
        Some("queue1.tailnet.ts.net")
    );
    assert_eq!(
        peer_address(&host("x", &[], Some("192.0.2.1"))).as_deref(),
        Some("192.0.2.1")
    );
}

#[test]
fn a_local_host_never_infers_a_gang_peer_from_its_addr_placeholder() {
    let mut local = host("local", &[], None);
    local.local = true;
    local.addr = "127.0.0.1".to_owned();
    assert_eq!(peer_address(&local), None);

    local.addr = "local-placeholder".to_owned();
    assert_eq!(peer_address(&local), None);
}

#[test]
fn a_local_host_accepts_only_an_explicit_valid_gang_peer() {
    let local = host("local", &[], Some("192.0.2.10"));
    let mut local = local;
    local.local = true;
    assert_eq!(peer_address(&local).as_deref(), Some("192.0.2.10"));

    local.peer_addr = Some("bad peer".to_owned());
    assert_eq!(peer_address(&local), None);
}

#[test]
fn peer_addresses_reject_malformed_endpoints_before_admission() {
    for peer in [
        "[::1]:22",
        "[[::1]]",
        "::1]",
        "[queue.example]",
        "queue.example:22",
        "user@queue.example",
        "queue..example",
        "-queue.example",
        "queue/.example",
        "999.1.1.1",
        "fe80::1%",
        "fe80::1%eth0%other",
        " fe80::1",
        "",
    ] {
        let mut candidate = host("candidate", &[], Some(peer));
        // An explicit invalid value must not silently fall back to addr.
        candidate.addr = "valid.example".to_owned();
        assert!(
            peer_address(&candidate).is_none(),
            "accepted invalid peer {peer:?}"
        );
        candidate.slots = 4;
        assert!(
            matches!(
                plan().admit(&[(candidate, 4)], &always),
                Err(AdmissionFailure::NoPeerAddress { .. })
            ),
            "invalid peer {peer:?} was not refused by admission"
        );
    }
    for peer in [
        "queue",
        "queue.example.",
        "127.0.0.1",
        "::1",
        "[::1]",
        "fe80::1%eth0",
        "[fe80::1%eth0]",
    ] {
        assert_eq!(
            peer_address(&host("candidate", &[], Some(peer))).as_deref(),
            Some(peer)
        );
    }
}

#[test]
fn every_environment_variable_has_a_template_twin() {
    // Symmetry is the contract: nothing reachable one way only.
    let plan = plan();
    let candidates = vec![
        (host("a", &[], Some("10.254.0.2")), 4),
        (host("b", &[], Some("10.254.0.3")), 4),
    ];
    let admission = plan.admit(&candidates, &always).unwrap();
    let vars = admission.rendezvous("g-1", 1, Some(5600));
    let env = admission.environment("g-1", 1, Some(5600), None);
    for key in vars.keys() {
        let twin = format!("SPACEDECK_{}", key.to_uppercase());
        assert!(env.contains_key(&twin), "{key} has no {twin}");
    }
    assert_eq!(vars["coord"], format!("{}:5555", admission.coord_addr));
    assert_eq!(vars["role"], "worker");
    assert_eq!(admission.rendezvous("g-1", 0, None)["role"], "coordinator");
}

#[test]
fn a_worker_port_past_the_range_is_refused_rather_than_handed_out() {
    // `worker_port_base + local_rank` is computed in `u32`, so it does not
    // overflow — it produces a number no socket can bind and no peer can
    // dial, and hands it out in the peer list as `10.254.0.2:65600`. `pack`
    // is what makes it reachable, by putting many ranks on one host.
    let text = ACTOR_LEARNER
        .replace("placement = \"spread\"", "placement = \"pack\"")
        .replace(
            "coord_port = 5555",
            "coord_port = 5555\nworker_port_base = 65534",
        );
    let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    assert_eq!(plan.worker_port_base, Some(65534));

    // One host with room for the whole gang, so `pack` stacks all four
    // ranks on it and local_rank reaches 3.
    let candidates = vec![(host("a", &[], Some("10.254.0.2")), 8)];
    let error = plan.admit(&candidates, &always).unwrap_err();
    assert!(
        matches!(error, AdmissionFailure::WorkerPortOutOfRange { .. }),
        "{error}"
    );

    // A base that leaves room is untouched.
    let text = ACTOR_LEARNER
        .replace("placement = \"spread\"", "placement = \"pack\"")
        .replace(
            "coord_port = 5555",
            "coord_port = 5555\nworker_port_base = 6000",
        );
    let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    assert!(plan.admit(&candidates, &always).is_ok());
}

#[test]
fn the_coordinator_port_is_never_offset_per_rank() {
    // A per-rank coordinator port gives every worker a different rendezvous
    // target, and nothing ever connects.
    let plan = plan();
    let candidates = vec![(host("a", &[], Some("10.254.0.2")), 8)];
    let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"");
    let packed = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    let admission = packed.admit(&candidates, &always).unwrap();
    let ports: std::collections::BTreeSet<String> = (0..4)
        .map(|rank| admission.rendezvous("g", rank, None)["coord_port"].clone())
        .collect();
    assert_eq!(ports.len(), 1, "the coordinator port varied by rank");
    drop(plan);
}

#[test]
fn a_worker_port_base_gives_each_local_rank_its_own_port() {
    let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"").replace(
        "coord_port = 5555",
        "coord_port = 5555\nworker_port_base = 5600",
    );
    let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    let candidates = vec![(host("a", &[], Some("10.254.0.2")), 8)];
    let admission = plan.admit(&candidates, &always).unwrap();
    let ports: Vec<String> = (0..4)
        .map(|rank| admission.rendezvous("g", rank, plan.worker_port_base)["bind_port"].clone())
        .collect();
    assert_eq!(ports, vec!["5600", "5601", "5602", "5603"]);
}

#[test]
fn a_template_only_a_rank_override_uses_is_checked_at_validation() {
    for (command, needle) in [
        (
            r#"["python", "learner.py", "{bind_port}"]"#,
            "needs worker_port_base",
        ),
        (r#"["python", "learner.py", "{nope}"]"#, "rank.0.command[2]"),
        ("[]", "empty"),
    ] {
        let text = ACTOR_LEARNER.replace(r#"["python", "learner.py"]"#, command);
        assert_ne!(text, ACTOR_LEARNER);
        let message = Manifest::from_toml(&text)
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
        assert!(message.contains(needle), "{command}: {message}");
    }
    let env = format!("{ACTOR_LEARNER}\n[rank.0.env]\nSEED = \"{{nope}}\"\n");
    assert!(Manifest::from_toml(&env).unwrap().validate().is_err());
    Manifest::from_toml(ACTOR_LEARNER)
        .unwrap()
        .validate()
        .unwrap();
}

#[test]
fn bind_port_without_a_worker_port_base_is_refused_when_validated() {
    let text = ACTOR_LEARNER.replace(
        r#""--rank", "{rank}"]"#,
        r#""--rank", "{rank}", "--port", "{bind_port}"]"#,
    );
    assert_ne!(text, ACTOR_LEARNER);
    let message = Manifest::from_toml(&text)
        .unwrap()
        .validate()
        .unwrap_err()
        .to_string();
    assert!(message.contains("needs worker_port_base"), "{message}");
    let based = text.replace(
        "coord_port = 5555",
        "coord_port = 5555\nworker_port_base = 5600",
    );
    Manifest::from_toml(&based).unwrap().validate().unwrap();
}

#[test]
fn packed_peers_are_distinguishable_when_workers_have_their_own_ports() {
    // Under `pack` every rank shares a host, so a peer list built from the
    // coordinator's port alone is the same address repeated — a peer list
    // in shape only.
    let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"").replace(
        "coord_port = 5555",
        "coord_port = 5555\nworker_port_base = 5600",
    );
    let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    let candidates = vec![(host("a", &[], Some("10.254.0.2")), 8)];
    let admission = plan.admit(&candidates, &always).unwrap();
    let unique: std::collections::BTreeSet<&String> = admission.peers.iter().collect();
    assert_eq!(unique.len(), admission.peers.len(), "{:?}", admission.peers);
    // The rendezvous target is still the one coordinator port.
    assert!(admission.rendezvous("g", 1, plan.worker_port_base)["coord"].ends_with(":5555"));
}

#[test]
fn only_rank_zero_is_told_where_the_hostfile_is() {
    let plan = plan();
    let candidates = vec![
        (host("a", &[], Some("10.254.0.2")), 4),
        (host("b", &[], Some("10.254.0.3")), 4),
    ];
    let admission = plan.admit(&candidates, &always).unwrap();
    assert!(
        admission
            .environment("g", 0, None, Some("/state/hostfile"))
            .contains_key("SPACEDECK_HOSTFILE")
    );
    assert!(
        !admission
            .environment("g", 1, None, Some("/state/hostfile"))
            .contains_key("SPACEDECK_HOSTFILE")
    );
}

#[test]
fn the_hostfile_counts_processes_per_host() {
    // `slots=` here is MPI's meaning, not spacedeck's capacity meaning.
    let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"");
    let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    let candidates = vec![
        (host("a", &[], Some("10.254.0.2")), 3),
        (host("b", &[], Some("10.254.0.3")), 3),
    ];
    let admission = plan.admit(&candidates, &always).unwrap();
    let hostfile = admission.hostfile();
    let total: u32 = hostfile
        .lines()
        .filter_map(|l| {
            l.rsplit_once("slots=")
                .and_then(|(_, n)| n.parse::<u32>().ok())
        })
        .sum();
    assert_eq!(total, admission.world_size);
}

#[test]
fn the_hostfile_carries_addresses_other_machines_can_use() {
    // `mpirun` reads this file on the target and dials each host from
    // there. It used to carry inventory names, which `addr` is allowed to
    // be an `~/.ssh/config` alias for — meaningless anywhere but the
    // client. That is the failure exactly, in the one artifact that
    // leaves the client to be read by another program.
    let text = ACTOR_LEARNER.replace("\"spread\"", "\"pack\"");
    let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    let candidates = vec![
        (host("a", &[], Some("10.254.0.2")), 3),
        (host("b", &[], Some("10.254.0.3")), 3),
    ];
    let admission = plan.admit(&candidates, &always).unwrap();
    let hostfile = admission.hostfile();

    assert!(hostfile.contains("10.254.0.2 slots="), "{hostfile}");
    for name in ["a slots=", "b slots="] {
        assert!(
            !hostfile.contains(name),
            "an inventory name reached the hostfile: {hostfile}"
        );
    }
    // Rank order, because mpirun maps processes to hosts in file order and
    // rank 0 has to be where the file says it is.
    let first = hostfile.lines().next().unwrap();
    let coordinator = admission.peers[0]
        .rsplit_once(':')
        .map_or(admission.peers[0].as_str(), |(a, _)| a);
    assert!(
        first.starts_with(coordinator),
        "rank 0's host must come first: {hostfile}"
    );
}

#[test]
fn rank_ranges_are_accepted_and_the_narrower_block_wins() {
    let text = r#"
[manifest]
name = "ranged"
kind = "gang"
on = "@all"
workers = 6

[job]
command = ["run"]
slots_per_job = 1

[rank."1.."]
slots_per_job = 2

[rank.3]
slots_per_job = 4
"#;
    let plan = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap();
    let slots: Vec<u32> = plan.ranks.iter().map(|r| r.slots).collect();
    // Rank 0 keeps the base, 1.. takes 2, and the exact block for 3 beats
    // the open range whatever order the file listed them in.
    assert_eq!(slots, vec![1, 2, 2, 4, 2, 2]);
}

#[test]
fn a_rank_key_that_is_not_a_rank_is_refused() {
    let text = r#"
[manifest]
name = "bad"
kind = "gang"
on = "@all"
workers = 2
[job]
command = ["run"]
[rank.workers]
slots_per_job = 1
"#;
    let error = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap_err();
    assert!(matches!(error, GangError::BadRankKey { .. }), "{error}");
}

#[test]
fn a_quorum_larger_than_the_gang_is_refused() {
    let text = r#"
[manifest]
name = "impossible"
kind = "gang"
on = "@all"
workers = 2
min_workers = 5
[job]
command = ["run"]
"#;
    let error = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap_err();
    assert!(matches!(error, GangError::QuorumTooLarge { .. }), "{error}");
}

#[test]
fn a_partial_admission_reports_the_count_it_actually_placed() {
    // World size is a placement-time truth: admitted below strength means
    // world_size is the admitted number, and nobody is topped up later.
    let text = ACTOR_LEARNER.replace("workers = 4", "workers = 4\nmin_workers = 2");
    let plan = GangPlan::from_manifest(&Manifest::from_toml(&text).unwrap()).unwrap();
    let candidates = vec![(host("a", &[], Some("10.254.0.2")), 1)];
    let admission = plan.admit(&candidates, &always).unwrap();
    assert!(admission.world_size >= 2 && admission.world_size < 4);
    assert_eq!(
        admission.rendezvous("g", 0, None)["world_size"],
        admission.world_size.to_string()
    );
    assert_eq!(admission.peers.len(), admission.world_size as usize);
}

#[test]
fn a_matrix_manifest_is_not_a_gang() {
    let text = r#"
[manifest]
name = "m"
on = "edge"
[job]
command = ["run"]
"#;
    let error = GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap_err();
    assert!(matches!(error, GangError::NotAGang { .. }), "{error}");
}
