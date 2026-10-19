//! Persisted-data failures stay visible at the binary boundary.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::process::{Command, Output};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-read-diagnostics-{}-{name}",
            std::process::id()
        ));
        std::fs::create_dir(&dir).unwrap();
        std::fs::create_dir(dir.join("spacedeck")).unwrap();
        std::fs::write(
            dir.join("config.toml"),
            "[hosts.node]\naddr = \"node.invalid\"\n",
        )
        .unwrap();
        Self(dir)
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_spacedeck"))
            .env("SPACEDECK_CONFIG", self.0.join("config.toml"))
            .env("XDG_STATE_HOME", &self.0)
            .env("HOME", &self.0)
            .arg("--json")
            .args(args)
            .output()
            .unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn malformed_history_and_ledger_records_are_counted_in_json() {
    let scratch = Scratch::new("malformed");
    for (file, verb) in [("audit.jsonl", "history"), ("ledger.jsonl", "ledger")] {
        std::fs::write(scratch.0.join("spacedeck").join(file), "not-json\n").unwrap();
        let out = scratch.run(&[verb]);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(value["skipped"], 1, "{value}");
    }
}

#[test]
fn a_damaged_summary_is_an_error_while_a_missing_summary_is_empty() {
    let scratch = Scratch::new("summary");
    let missing = scratch.run(&["status", "--last"]);
    assert!(
        missing.status.success(),
        "{}",
        String::from_utf8_lossy(&missing.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&missing.stdout).unwrap();
    assert!(value["last"].is_null());
    std::fs::write(
        scratch.0.join("spacedeck/telemetry/summary.json"),
        "not-json",
    )
    .unwrap();
    let damaged = scratch.run(&["status", "--last"]);
    assert!(!damaged.status.success());
    let error: serde_json::Value = serde_json::from_slice(&damaged.stdout).unwrap();
    assert_eq!(error["ok"], false);
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("telemetry summary")
    );
}

#[test]
fn an_unreadable_history_is_not_an_empty_success() {
    let scratch = Scratch::new("io");
    std::fs::create_dir(scratch.0.join("spacedeck/audit.jsonl")).unwrap();
    let out = scratch.run(&["history"]);
    assert!(!out.status.success());
    let error: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(error["ok"], false);
    assert!(error["error"].as_str().unwrap().contains("could not read"));
}

#[test]
fn unavailable_job_lookup_is_not_reported_as_a_missing_job() {
    let scratch = Scratch::new("lookup-unavailable");
    std::fs::write(
        scratch.0.join("config.toml"),
        "[defaults]\nconnect_timeout = \"100ms\"\n[hosts.node]\naddr = \"job-lookup.invalid\"\n",
    )
    .unwrap();
    for verb in ["job", "logs"] {
        let out = scratch.run(&[verb, "sd-01M0Q9KG24AKFRJAP7M14T8P3F"]);
        assert_eq!(out.status.code(), Some(3), "{verb}");
        let error: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(error["code"], "unreachable");
        assert_eq!(error["kind"], "transport");
        assert_eq!(error["host"], "node");
        assert_eq!(error["lookup"]["failed"], 1);
        assert_eq!(error["lookup"]["answered"], 0);
    }
}
