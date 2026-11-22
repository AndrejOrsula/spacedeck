//! `status` and `gpus` filters, freshness and watch ticks through the real binary.

#![cfg(all(unix, target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck_test_support::PrivateEnv;
use std::fs::Permissions;
use std::io::{BufRead as _, BufReader};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{fs, thread};

/// A private inventory with one local host whose `nvidia-smi` lists no cards,
/// so the host's GPU evidence is "none" whatever this machine has.
fn cardless_local(env: &PrivateEnv, name: &str) -> PathBuf {
    let bin = env.root().join("bin");
    fs::create_dir(&bin).expect("create private tool directory");
    let tool = bin.join("nvidia-smi");
    fs::write(&tool, "#!/bin/sh\nexit 0\n").expect("write cardless nvidia-smi");
    fs::set_permissions(&tool, Permissions::from_mode(0o700)).expect("make the tool executable");
    let config = env.root().join("config.toml");
    fs::write(
        &config,
        format!(
            "[hosts.{name}]\nlocal = true\nslots = 1\npath = {:?}\n",
            format!("{}:/usr/bin:/bin", bin.display())
        ),
    )
    .expect("write private inventory");
    config
}

fn command(env: &PrivateEnv, config: Option<&Path>, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    env.apply(&mut command);
    if let Some(config) = config {
        command.env("SPACEDECK_CONFIG", config);
    }
    command.args(args).output().expect("run spacedeck status")
}

#[test]
fn gpus_drops_reachable_hosts_without_cards_while_status_keeps_them() {
    let env = PrivateEnv::new("dispatch-gpu-filter-env");
    let config = cardless_local(&env, "cpu");
    let gpus = command(&env, Some(&config), &["--json", "gpus", "--on", "cpu"]);
    assert_eq!(gpus.status.code(), Some(0), "{gpus:?}");
    let gpus: serde_json::Value = serde_json::from_slice(&gpus.stdout).expect("gpus JSON");
    assert_eq!(gpus["summary"]["total"], 1, "{gpus}");
    assert_eq!(gpus["summary"]["shown"], 0, "{gpus}");
    assert_eq!(gpus["hosts"], serde_json::json!([]), "{gpus}");

    let status = command(&env, Some(&config), &["--json", "status", "--on", "cpu"]);
    assert_eq!(status.status.code(), Some(0), "{status:?}");
    let status: serde_json::Value = serde_json::from_slice(&status.stdout).expect("status JSON");
    assert_eq!(
        status["hosts"].as_array().map(Vec::len),
        Some(1),
        "{status}"
    );
}

#[test]
fn status_last_accepts_a_summary_two_minutes_old() {
    let env = PrivateEnv::new("dispatch-status-last-fresh-env");
    let telemetry = env.state_home().join("spacedeck/telemetry");
    fs::create_dir_all(&telemetry).expect("create private ring directory");
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time after epoch")
        .as_millis();
    let now = u64::try_from(now).unwrap_or(u64::MAX);
    fs::write(
        telemetry.join("summary.json"),
        serde_json::json!({
            "at": now.saturating_sub(120_000),
            "total": 1,
            "reachable": 1,
            "unreachable": 0,
            "gpus": 0,
            "gpus_busy": 0,
        })
        .to_string(),
    )
    .expect("write private summary");

    let config = env.root().join("config.toml");
    fs::write(&config, "[hosts.local]\nlocal = true\n").expect("write private inventory");
    let out = command(&env, Some(&config), &["--json", "status", "--last"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let body: serde_json::Value = serde_json::from_slice(&out.stdout).expect("status JSON");
    assert_eq!(body["last"]["total"], 1, "{body}");
}

fn interrupt(child: &Child) {
    let status = Command::new("/usr/bin/kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .expect("send Ctrl-C to local watch");
    assert_eq!(status.code(), Some(0), "kill -INT failed");
}

/// Streams a running watch's stdout lines, so a test waits for the event it
/// needs rather than for a fixed time.
fn watch_lines(child: &mut Child) -> Receiver<String> {
    let stdout = child.stdout.take().expect("piped watch stdout");
    let (sender, receiver) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if sender.send(line).is_err() {
                break;
            }
        }
    });
    receiver
}

/// Where the busy fixture's `nvidia-smi` records each call's first argument.
fn calls_log(env: &PrivateEnv) -> PathBuf {
    env.root().join("nvidia-smi.calls")
}

/// Waits until telemetry has queried the fixture for cards `ticks` times: the
/// second query starts only after the first tick, filter included, is done.
fn wait_for_gpu_queries(env: &PrivateEnv, ticks: usize) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        let calls = fs::read_to_string(calls_log(env)).unwrap_or_default();
        if calls
            .lines()
            .filter(|call| call.starts_with("--query-gpu=index,name,"))
            .count()
            >= ticks
        {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("the watch did not query the fixture {ticks} times within 30 s");
}

/// A private inventory with one local host whose only card is held by a
/// compute process, so `--free` never shows it whatever this machine runs.
fn busy_local(env: &PrivateEnv) -> PathBuf {
    let bin = env.root().join("bin");
    fs::create_dir(&bin).expect("create private tool directory");
    let tool = bin.join("nvidia-smi");
    fs::write(
        &tool,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$1\" >> '{}'\ncase \"$1\" in\n\
         --query-gpu=*) echo '0, Fixture GPU, 24564, 739, 0, 35, GPU-fixture' ;;\n\
         --query-compute-apps=*) echo 'GPU-fixture, 4242, 618, /usr/bin/python3' ;;\n\
         esac\n",
            calls_log(env).display()
        ),
    )
    .expect("write busy nvidia-smi");
    fs::set_permissions(&tool, Permissions::from_mode(0o700)).expect("make the tool executable");
    let config = env.root().join("config.toml");
    fs::write(
        &config,
        format!(
            "[hosts.busy]\nlocal = true\nslots = 1\ngpus = 1\npath = {:?}\n",
            format!("{}:/usr/bin:/bin", bin.display())
        ),
    )
    .expect("write private inventory");
    config
}

/// Under `--free` a sample is shown only once the placement filter has seen
/// the whole sweep, so a host that cannot take work is never streamed.
#[test]
fn free_watch_streams_no_sample_for_a_host_that_cannot_take_work() {
    let env = PrivateEnv::new("dispatch-free-watch-env");
    let config = busy_local(&env);
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    env.apply(&mut command);
    let child = command
        .env("SPACEDECK_CONFIG", &config)
        .args(["status", "--watch", "--free", "--interval", "200ms"])
        .args(["--on", "busy"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start local status watch");
    wait_for_gpu_queries(&env, 2);
    interrupt(&child);
    let output = child.wait_with_output().expect("finish interrupted watch");
    assert_eq!(output.status.code(), Some(4), "{output:?}");
    let events: Vec<serde_json::Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).expect("watch JSON"))
        .collect();
    let summary = events.last().expect("closing summary");
    assert_eq!(summary["type"], "summary", "{events:?}");
    assert_eq!(
        summary["summary"]["total"], 1,
        "no tick finished: {events:?}"
    );
    assert!(
        events.iter().all(|event| event["type"] != "sample"),
        "a host that cannot take work was streamed: {events:?}"
    );
}

#[test]
fn gpus_watch_keeps_unreachable_samples_without_gpu_evidence() {
    let env = PrivateEnv::new("dispatch-gpu-watch-unreachable-env");
    let config = env.root().join("config.toml");
    fs::write(
        &config,
        "[defaults]\ntelemetry_timeout = \"300ms\"\n\
         [hosts.ghost]\naddr = \"ghost.invalid\"\n",
    )
    .expect("write private inventory");
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    env.apply(&mut command);
    let mut child = command
        .env("SPACEDECK_CONFIG", &config)
        .args(["gpus", "--watch", "--interval", "100ms", "--on", "ghost"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start unreachable gpus watch");
    let lines = watch_lines(&mut child);
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut events = Vec::new();
    let seen = loop {
        let Ok(line) = lines.recv_timeout(deadline.saturating_duration_since(Instant::now()))
        else {
            break false;
        };
        let event: serde_json::Value = serde_json::from_str(&line).expect("watch JSON");
        let ghost_sample = event["type"] == "sample" && event["sample"]["host"] == "ghost";
        events.push(event);
        if ghost_sample {
            break true;
        }
    };
    interrupt(&child);
    let status = child.wait().expect("finish gpus watch");
    assert_eq!(status.code(), Some(4), "{events:?}");
    assert!(seen, "unreachable host should remain visible: {events:?}");
}
