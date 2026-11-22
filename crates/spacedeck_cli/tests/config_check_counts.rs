//! `config check --no-probe` inventory counts and its `peer_addr` note,
//! through the real binary and a private inventory.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use serde_json::Value;
use spacedeck_test_support::PrivateEnv;
use std::fs;
use std::process::Command;

/// The `config check --json --no-probe` envelope for `inventory`.
fn check(label: &str, inventory: &str) -> Value {
    let env = PrivateEnv::new(label);
    let config = env.root().join("config.toml");
    fs::write(&config, inventory).expect("write private inventory");
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    env.apply(&mut command);
    let out = command
        .env("SPACEDECK_CONFIG", &config)
        .args(["--json", "config", "check", "--no-probe"])
        .output()
        .expect("run spacedeck config check");
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    serde_json::from_slice(&out.stdout).expect("config check JSON")
}

/// The detail of the `peer_addr` finding, when there is one.
fn peer_note(body: &Value) -> Option<String> {
    body["checks"]
        .as_array()
        .expect("checks array")
        .iter()
        .find(|check| check["name"] == "peer_addr")
        .map(|check| check["detail"].as_str().expect("detail text").to_owned())
}

#[test]
fn config_check_counts_gpu_hosts_and_peer_routes_by_kind() {
    let body = check(
        "config-check-counts",
        "[hosts.remote_gpu]\naddr = \"gpu.invalid\"\ngpus = 2\n\
         [hosts.local_cpu]\nlocal = true\n\
         [hosts.local_routed]\nlocal = true\npeer_addr = \"192.0.2.1\"\n\
         [hosts.no_exec]\naddr = \"bmc.invalid\"\ntags = [\"no-exec\"]\n\
         [hosts.local_no_exec]\nlocal = true\ntags = [\"no-exec\"]\n\
         [hosts.routed]\naddr = \"routed.invalid\"\ngpus = 1\npeer_addr = \"10.254.0.5\"\n",
    );
    let inventory = &body["inventory"];
    assert_eq!(inventory["hosts"], 6, "{body}");
    assert_eq!(inventory["gpu_hosts"], 2, "{body}");
    assert_eq!(inventory["no_exec_hosts"], 2, "{body}");
    let names = |key: &str| -> Vec<String> {
        let mut names: Vec<String> = inventory[key]
            .as_array()
            .unwrap_or_else(|| panic!("{key} array: {body}"))
            .iter()
            .map(|name| name.as_str().expect("host name").to_owned())
            .collect();
        names.sort();
        names
    };
    assert_eq!(
        names("hosts_without_peer_addr"),
        ["local_cpu", "remote_gpu"],
        "{body}"
    );
    assert_eq!(
        names("local_hosts_without_peer_addr"),
        ["local_cpu"],
        "{body}"
    );
    assert_eq!(
        names("remote_hosts_without_peer_addr"),
        ["remote_gpu"],
        "{body}"
    );
}

#[test]
fn the_peer_addr_note_names_local_remote_and_mixed_routes() {
    let mixed = check(
        "config-check-peer-mixed",
        "[hosts.remote]\naddr = \"remote.invalid\"\n[hosts.local]\nlocal = true\n",
    );
    assert_eq!(
        peer_note(&mixed).as_deref(),
        Some("1 SSH host(s) fall back to addr; 1 local host(s) require an explicit peer_addr"),
        "{mixed}"
    );

    let local = check("config-check-peer-local", "[hosts.local]\nlocal = true\n");
    assert_eq!(
        peer_note(&local).as_deref(),
        Some("1 local host(s) have no peer_addr; local gang peers require an explicit peer_addr"),
        "{local}"
    );

    let remote = check(
        "config-check-peer-remote",
        "[hosts.remote]\naddr = \"remote.invalid\"\n",
    );
    assert_eq!(
        peer_note(&remote).as_deref(),
        Some("1 SSH host(s) have no peer_addr; gang rendezvous falls back to addr"),
        "{remote}"
    );

    let routed = check(
        "config-check-peer-routed",
        "[hosts.remote]\naddr = \"remote.invalid\"\npeer_addr = \"10.254.0.5\"\n",
    );
    assert_eq!(peer_note(&routed), None, "{routed}");
}
