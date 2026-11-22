//! `history` filters and `history --prune` windows through the real binary.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck::audit::{AuditEntry, Face};
use spacedeck_test_support::PrivateEnv;
use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::process::{Command, Output};

fn history(env: &PrivateEnv, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    env.apply(&mut command);
    command.args(args).output().expect("run spacedeck history")
}

#[test]
fn history_applies_plan_action_and_host_filters_together() {
    let env = PrivateEnv::new("dispatch-history-env");
    let state = env.state_home().join("spacedeck");
    fs::create_dir_all(&state).expect("create private state directory");
    let log_path = state.join("audit.jsonl");
    let mut rows = Vec::new();
    for (action, host, plan_only) in [
        ("run", "node-a", false),
        ("run", "node-b", false),
        ("wake", "node-a", false),
        ("run", "node-a", true),
    ] {
        let mut entry = AuditEntry::new(Face::Cli, action);
        entry.id = format!("test-{action}-{host}-{plan_only}");
        entry.actor = "fixture-actor".to_owned();
        entry.hosts = vec![host.to_owned()];
        entry.plan_only = plan_only;
        rows.push(serde_json::to_vec(&entry).expect("serialize fixture record"));
    }
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .expect("open private audit log");
    for row in rows {
        file.write_all(&row).expect("write fixture record");
        file.write_all(b"\n").expect("terminate fixture record");
    }

    let out = history(
        &env,
        &[
            "--json",
            "history",
            "--all-actors",
            "--action",
            "run",
            "--host",
            "node-a",
        ],
    );
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let body: serde_json::Value = serde_json::from_slice(&out.stdout).expect("history JSON");
    let records = body["records"].as_array().expect("records array");
    assert_eq!(records.len(), 1, "{body}");
    assert_eq!(records[0]["id"], "test-run-node-a-false");

    let planned = history(
        &env,
        &[
            "--json",
            "history",
            "--all-actors",
            "--plans",
            "--action",
            "run",
            "--host",
            "node-a",
        ],
    );
    let body: serde_json::Value = serde_json::from_slice(&planned.stdout).expect("history JSON");
    let records = body["records"].as_array().expect("records array");
    assert_eq!(records.len(), 2, "{body}");
    assert!(records.iter().any(|row| row["plan_only"] == true), "{body}");
    assert!(
        records.iter().all(|row| row["hosts"][0] == "node-a"),
        "{body}"
    );
}

#[test]
fn history_prune_uses_a_calendar_date_for_usage_rows() {
    let env = PrivateEnv::new("dispatch-history-prune-env");
    let state = env.state_home().join("spacedeck");
    fs::create_dir_all(&state).expect("create private state directory");
    let usage = state.join("usage.tsv");
    fs::write(
        &usage,
        "2000-01-01\tcli\told verb\n2999-01-01\tcli\tfuture verb\n",
    )
    .expect("write usage fixture");

    let out = history(
        &env,
        &[
            "--json",
            "history",
            "--prune",
            "--older-than",
            "90d",
            "--yes",
        ],
    );
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let body: serde_json::Value = serde_json::from_slice(&out.stdout).expect("prune JSON");
    assert_eq!(body["command"], "history");
    let after = fs::read_to_string(usage).expect("read pruned usage file");
    assert!(!after.contains("old verb"), "{after}");
    assert!(after.contains("future verb"), "{after}");
}
