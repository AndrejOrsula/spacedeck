//! Opt-in Ray/vLLM integration test for a user-controlled cluster.
//! Keep `SPACEDECK_LIVE_GANG` unset in routine test runs. To opt in, configure
//! a compatible pinned vLLM image, MODEL, and reachable interface in the
//! distributed-service manifest, then name only hosts you control.
//! The test checks rank placement, GET /v1/models, cancellation, and cleanup.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::process::Command;

fn manifest() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .unwrap()
        .join("docs/manifests/distributed-service.toml")
}

fn spacedeck(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .args(args)
        .output()
        .unwrap()
}

#[test]
#[ignore = "needs two joined Queues; set SPACEDECK_LIVE_GANG"]
fn the_recipe_plans_two_ranks_on_distinct_queues_and_serves_a_model() {
    let Ok(set) = std::env::var("SPACEDECK_LIVE_GANG") else {
        eprintln!("skipping: SPACEDECK_LIVE_GANG is not set");
        return;
    };
    let path = manifest();
    let plan = spacedeck(&[
        "--json",
        "submit",
        "--plan",
        "--on",
        &set,
        path.to_str().unwrap(),
    ]);
    assert_eq!(
        plan.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&plan.stderr)
    );
    let body: serde_json::Value = serde_json::from_slice(&plan.stdout).unwrap();
    let ranks = body["ranks"].as_array().cloned().unwrap_or_default();
    assert!(ranks.len() >= 2, "{body}");
    let hosts: std::collections::BTreeSet<&str> =
        ranks.iter().filter_map(|r| r["host"].as_str()).collect();
    assert_eq!(hosts.len(), ranks.len(), "one rank per Queue: {body}");
    let coord = ranks[0]["coord"].as_str().unwrap_or_default();
    assert!(coord.ends_with(":6379"), "{body}");

    // For real: place, wait for the model server, cancel.
    let submitted = spacedeck(&["--json", "submit", "--on", &set, path.to_str().unwrap()]);
    assert_eq!(submitted.status.code(), Some(0));
    let text = String::from_utf8_lossy(&submitted.stdout);
    let gang = text
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .find_map(|v| v["gang_id"].as_str().map(str::to_owned))
        .expect("a gang id in the stream");
    let head = ranks[0]["peer_addr"].as_str().unwrap().to_owned();
    let url = format!("http://{head}:8000/v1/models");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
    let mut answered = false;
    while std::time::Instant::now() < deadline {
        let probe = Command::new("curl").args(["-fsS", &url]).output().unwrap();
        if probe.status.success() {
            answered = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_secs(10));
    }
    let cancelled = spacedeck(&["cancel", "--on", &set, &gang]);
    assert_eq!(cancelled.status.code(), Some(0));
    assert!(answered, "rank 0 never answered {url}");
}
