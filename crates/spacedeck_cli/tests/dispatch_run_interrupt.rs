//! A `run` interrupted by Ctrl-C reports and records every host as cancelled.

#![cfg(all(unix, target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck_test_support::PrivateEnv;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;
use std::{fs, thread};

fn fixture(label: &str) -> (PrivateEnv, PathBuf) {
    let env = PrivateEnv::new(label);
    let config = env.root().join("config.toml");
    fs::write(&config, "[hosts.local]\nlocal = true\nslots = 1\n")
        .expect("write private inventory");
    (env, config)
}

fn interrupt(child: &Child) {
    let status = Command::new("/usr/bin/kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .expect("send Ctrl-C to run");
    assert_eq!(status.code(), Some(0), "kill -INT failed");
}

fn spawn_run(env: &PrivateEnv, config: &Path, streamed: bool) -> Child {
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    env.apply(&mut command);
    let mut args = vec!["--json", "run", "--on", "local"];
    if streamed {
        args.push("--stream");
    }
    args.extend(["--", "sh", "-c", "sleep 60"]);
    command
        .env("SPACEDECK_CONFIG", config)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start local run")
}

fn interrupt_run(label: &str, streamed: bool) -> (PrivateEnv, Output) {
    let (env, config) = fixture(label);
    let child = spawn_run(&env, &config, streamed);
    thread::sleep(Duration::from_millis(500));
    interrupt(&child);
    let output = child.wait_with_output().expect("finish interrupted run");
    assert_eq!(output.status.code(), Some(4), "{output:?}");
    (env, output)
}

#[test]
fn streamed_run_closes_with_a_cancelled_host_count() {
    let (env, output) = interrupt_run("dispatch-stream-cancel-env", true);
    let lines: Vec<serde_json::Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).expect("stream JSON"))
        .collect();
    let summary = lines
        .iter()
        .find(|line| line["type"] == "summary")
        .expect("closing summary");
    assert_eq!(summary["summary"]["total"], 1, "{summary}");
    assert_eq!(summary["summary"]["cancelled"], 1, "{summary}");
    assert!(env.state_home().join("spacedeck/audit.jsonl").exists());
}

#[test]
fn collected_run_records_total_hosts_when_cancelled() {
    let (env, _) = interrupt_run("dispatch-collected-cancel-env", false);
    let trail = fs::read_to_string(env.state_home().join("spacedeck/audit.jsonl"))
        .expect("read private audit trail");
    let record: serde_json::Value =
        serde_json::from_str(trail.lines().last().unwrap()).expect("cancelled run record");
    assert_eq!(record["summary"]["total"], 1, "{record}");
    assert_eq!(record["summary"]["cancelled"], 1, "{record}");
}
