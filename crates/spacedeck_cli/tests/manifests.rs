//! Planning fixtures use a synthetic inventory and never contact targets.
//! Matrix and gang plans verify manifest behavior without transport I/O.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn fixture_dir(kind: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "spacedeck-manifests-{kind}-{}-{}",
        std::process::id(),
        FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
    ))
}

fn fixture_path() -> std::ffi::OsString {
    let mut paths = vec![PathBuf::from("/tmp/spacedeck-features-btnzcb8y/bin")];
    if let Some(path) = std::env::var_os("PATH") {
        paths.extend(std::env::split_paths(&path));
    }
    std::env::join_paths(paths).expect("fixture PATH")
}

/// A fleet with the three shapes the manifests ask for: a GPU workstation, four
/// aarch64 accelerators, and three archive machines with no GPU anywhere near
/// them.
///
/// Addresses are `.example`, which is reserved and resolves nowhere, and are
/// dotted so that `peer_address` accepts them — a bare `edge` is refused as a
/// rendezvous address because it is as likely to be an `~/.ssh/config` alias as
/// a hostname.
const CONFIG: &str = r#"
[defaults]
max_concurrent = 4

[limits]
max_hosts_per_op = 20

[hosts.edge]
addr = "edge.example"
tags = ["gpu", "work"]
gpus = 2

[hosts."queue[1-4]"]
addr = "queue[1-4].example"
tags = ["gpu", "aarch64"]
gpus = 1

[hosts."archive[1-3]"]
addr = "archive[1-3].example"
tags = ["archive"]
slots = 1

[sync.push-code]
direction = "push"
sources = ["~/src/example-project"]
to = "@all:~/src/example-project"
mkpath = true

[sync.pull-logs]
direction = "pull"
from = "@all:~/runs"
into = "~/fleet/logs/{host}"

[sync.plan-private]
direction = "push"
sources = ["/etc/hostname"]
to = "@all:~/private-target"
rsync_args = ["--rsh", "PRIVATE_OPTION_VALUE"]

[sync.plan-mkpath]
direction = "push"
sources = ["/etc/hostname"]
to = "@all:~/nested-target"
mkpath = true
"#;

fn config_path() -> &'static PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("spacedeck-manifests-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, CONFIG).unwrap();
        path
    })
}

/// The repository's own `docs/manifests/`, whatever directory the tests run in.
fn manifest(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("docs/manifests")
        .join(name)
}

/// Plans a manifest with `--json`, against the fixture fleet and a disposable
/// state directory.
fn plan(name: &str, extra: &[&str]) -> serde_json::Value {
    let dir = fixture_dir("state");
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["home", "config", "cache", "tmp", "state"] {
        std::fs::create_dir_all(dir.join(name)).unwrap();
    }
    let state = dir.join("state");
    let path = manifest(name);
    let mut args = vec!["--json", "submit", "--plan", path.to_str().unwrap()];
    args.extend_from_slice(extra);
    let out: Output = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config_path())
        .env("HOME", dir.join("home"))
        .env("XDG_STATE_HOME", &state)
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .env("XDG_CACHE_HOME", dir.join("cache"))
        .env("TMPDIR", dir.join("tmp"))
        .env("PATH", fixture_path())
        .args(&args)
        .output()
        .expect("failed to run the spacedeck binary");
    assert_eq!(
        out.status.code(),
        Some(0),
        "planning {name} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body = serde_json::from_slice(&out.stdout).expect("the plan is not JSON");
    let _ = std::fs::remove_dir_all(&dir);
    body
}

fn transfer_plan(args: &[&str], paths: &[String]) -> serde_json::Value {
    let dir = fixture_dir("transfer");
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["home", "config", "cache", "tmp", "state"] {
        std::fs::create_dir_all(dir.join(name)).unwrap();
    }
    let state = dir.join("state");
    let config = config_path();
    let out: Output = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config)
        .env("HOME", dir.join("home"))
        .env("XDG_STATE_HOME", &state)
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .env("XDG_CACHE_HOME", dir.join("cache"))
        .env("TMPDIR", dir.join("tmp"))
        .env("PATH", fixture_path())
        .args(args)
        .args(paths)
        .output()
        .expect("failed to run the spacedeck binary");
    assert_eq!(
        out.status.code(),
        Some(0),
        "transfer planning failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body = serde_json::from_slice(&out.stdout).expect("the transfer plan is not JSON");
    let _ = std::fs::remove_dir_all(&dir);
    body
}

fn candidates(plan: &serde_json::Value) -> Vec<String> {
    plan["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h.as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn the_seed_sweep_plans_five_seeds_by_three_algorithms_onto_the_gpu_hosts() {
    let plan = plan("seed-sweep.toml", &[]);
    let jobs = plan["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 15, "five seeds by three algorithms");
    // The cartesian product, not fifteen copies of one point: every job differs
    // from every other, which is the property a hand-edited sweep loses first.
    let mut points: Vec<String> = jobs.iter().map(|j| j["axes"].to_string()).collect();
    points.sort();
    points.dedup();
    assert_eq!(points.len(), 15);
    // One slot each: the GPU suites these trainers ship own the device.
    assert!(jobs.iter().all(|j| j["slots"] == 1));
    assert_eq!(
        candidates(&plan),
        ["edge", "queue1", "queue2", "queue3", "queue4"]
    );
    assert_eq!(plan["sync_after"], serde_json::json!(["pull-logs"]));
    assert_eq!(plan["unknown_sync_profiles"], serde_json::json!([]));

    let command = jobs
        .iter()
        .find(|job| job["axes"]["seed"] == "0" && job["axes"]["algo"] == "ppo")
        .expect("seed 0 ppo point");
    assert_eq!(
        command["command"],
        serde_json::json!([
            "./train",
            "run",
            "--config",
            "configs/ppo.toml",
            "--seed",
            "0",
            "--run-dir",
            "~/runs/seed-sweep/{job_id}"
        ])
    );
    assert!(
        command.get("cwd").is_none(),
        "cwd is private projection data"
    );
    assert!(
        command.get("env").is_none(),
        "env is private projection data"
    );
}

#[test]
fn copy_mkpath_and_named_profile_plans_expose_the_effective_boolean() {
    let source = fixture_dir("transfer-source");
    std::fs::write(&source, "payload").unwrap();
    let one_off = transfer_plan(
        &["--json", "copy", "--plan", "--mkpath"],
        &[
            "edge".to_owned(),
            source.to_string_lossy().into_owned(),
            "~/nested/destination".to_owned(),
        ],
    );
    assert!(one_off["mkpath"].as_bool().is_some_and(|value| value));
    assert!(
        one_off["transfers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|transfer| transfer["mkpath"].as_bool().is_some_and(|value| value))
    );

    let named = transfer_plan(&["--json", "sync", "push-code", "--plan"], &[]);
    assert!(named["mkpath"].as_bool().is_some_and(|value| value));

    let private = transfer_plan(&["--json", "sync", "plan-private", "--plan"], &[]);
    let private_transfer = &private["transfers"][0];
    assert_eq!(private_transfer["argv_redacted"], serde_json::json!(true));
    assert!(
        !private_transfer["argv"]
            .to_string()
            .contains("PRIVATE_OPTION_VALUE")
    );

    let mkpath = transfer_plan(&["--json", "sync", "plan-mkpath", "--plan"], &[]);
    assert!(
        !mkpath["transfers"][0]["argv"]
            .to_string()
            .contains("--rsync-path")
    );

    let fetch = transfer_plan(
        &["--json", "fetch", "--plan"],
        &[
            "edge".to_owned(),
            "~/remote/payload".to_owned(),
            "./local".to_owned(),
        ],
    );
    assert!(!fetch["mkpath"].as_bool().unwrap_or(true));
    let _ = std::fs::remove_file(source);
}

#[test]
fn the_cross_arch_lane_plans_one_job_per_repository_and_only_onto_arm64() {
    let plan = plan("cross-arch-lane.toml", &[]);
    assert_eq!(plan["jobs"].as_array().unwrap().len(), 5);
    // The whole point of the lane: the x86_64 workstation is the emptiest host
    // on this fleet and is still not a candidate, because its answer would be a
    // different architecture's answer.
    assert_eq!(candidates(&plan), ["queue1", "queue2", "queue3", "queue4"]);
    assert_eq!(plan["sync_before"], serde_json::json!(["push-code"]));
}

#[test]
fn the_release_gate_plans_both_suites_between_a_push_and_a_pull() {
    let plan = plan("release-gate.toml", &[]);
    assert_eq!(plan["jobs"].as_array().unwrap().len(), 2);
    assert_eq!(plan["sync_before"], serde_json::json!(["push-code"]));
    assert_eq!(plan["sync_after"], serde_json::json!(["pull-logs"]));
    // A gate that names a profile this configuration does not define would stop
    // to say.
    assert_eq!(plan["unknown_sync_profiles"], serde_json::json!([]));
}

#[test]
fn the_backup_matrix_plans_three_trees_onto_hosts_with_no_gpu_in_sight() {
    let plan = plan("backup-matrix.toml", &[]);
    let jobs = plan["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 3);
    assert!(jobs.iter().all(|j| j["slots"] == 1));
    assert_eq!(candidates(&plan), ["archive1", "archive2", "archive3"]);
    assert!(jobs.iter().all(|j| j["require"] == serde_json::json!([])));
}

#[test]
fn the_hpo_gang_places_the_tuner_on_one_host_and_a_trial_worker_on_each_other() {
    let text = std::fs::read_to_string(manifest("rank-rendezvous.toml")).unwrap();
    let parsed = spacedeck::manifest::Manifest::from_toml(&text).unwrap();
    let gang = spacedeck::gang::GangPlan::from_manifest(&parsed).unwrap();
    assert_eq!(gang.workers, 5);
    assert_eq!(gang.min_workers, 3);
    // Rank 0 is the tuner and takes no slot: it is CPU-pure, so it must not
    // consume a GPU a trial could have used.
    assert_eq!(gang.ranks[0].slots, 0);
    assert!(gang.ranks[1..].iter().all(|r| r.slots == 1));

    let (config, inventory) = spacedeck::inventory::Inventory::from_toml(CONFIG).unwrap();
    let hosts = spacedeck::hostset::resolve_hosts(
        "%gpu",
        &inventory,
        spacedeck::hostset::Allowlist::Enforced,
        &config.limits,
        spacedeck::hostset::Usage::Exec,
    )
    .unwrap();
    // quiet fleet would produce.
    let candidates: Vec<_> = hosts.iter().map(|h| (h.clone(), h.slots)).collect();
    let admission = gang.admit(&candidates, &|_, _| true).unwrap();

    assert_eq!(admission.world_size, 5);
    let placed: Vec<(u32, &str)> = admission
        .assignments
        .iter()
        .map(|a| (a.rank, a.host.as_str()))
        .collect();
    // `spread`: the tuner lands first, and each trial worker then takes the
    // emptiest machine left rather than doubling up beside it.
    assert_eq!(
        placed,
        [
            (0, "edge"),
            (1, "queue1"),
            (2, "queue2"),
            (3, "queue3"),
            (4, "queue4")
        ]
    );
    // The address the workers dial is rank 0's, and it is a peer address —
    // how the other targets reach it, not how this client does.
    assert_eq!(admission.coord_addr, "edge.example");
}

#[test]
fn every_documented_manifest_parses_and_expands() {
    // `distributed-service.toml` used `{IMAGE}` from `env` in its command, which
    // is not a template variable, and was refused before any inventory
    // lookup: the flagship example did not parse. Every file is planned here,
    // occupancy, and these `.example` hosts answer nothing, so a gang is
    let dir =
        std::env::temp_dir().join(format!("spacedeck-manifests-state-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/manifests");
    let mut checked = 0;
    for entry in std::fs::read_dir(docs).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "toml") {
            continue;
        }
        let out: Output = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
            .env("SPACEDECK_CONFIG", config_path())
            .env("XDG_STATE_HOME", &dir)
            .args([
                "--json",
                "submit",
                "--plan",
                path.to_str().unwrap(),
                "--on",
                "edge,queue[1-4],archive[1-3]",
            ])
            .output()
            .expect("failed to run the spacedeck binary");
        let body: serde_json::Value = serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|e| panic!("{}: not JSON ({e}): {out:?}", path.display()));
        match out.status.code() {
            Some(0) => {}
            Some(3) => assert_eq!(body["code"], "unreachable", "{}: {body}", path.display()),
            other => panic!("{}: exit {other:?}: {body}", path.display()),
        }
        checked += 1;
    }
    assert!(checked >= 6, "only {checked} manifests found");
}
