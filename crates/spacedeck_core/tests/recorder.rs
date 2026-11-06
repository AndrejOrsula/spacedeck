//! Recorder integration checks.
//!
//! The ambient-state regression runs the real local drain in a child process.
//! That keeps its XDG variables private to the child and avoids racing the
//! other tests in this crate.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use spacedeck_core::inventory::Host;
use spacedeck_core::jobs::JobClient;
use spacedeck_core::manifest::Manifest;
use spacedeck_core::schedule::{DrainObserver, DrainOptions, JobOutcome, Recorder, drain};
use spacedeck_core::transport::LocalTransport;

struct CountingObserver(AtomicUsize);

impl DrainObserver for CountingObserver {
    fn finished(&self, _outcome: &JobOutcome) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn recorder_default_drain_does_not_discover_xdg_ledger() {
    if std::env::var_os("SPACEDECK_RECORDER_REGRESSION_CHILD").is_some() {
        run_real_drain().await;
        return;
    }

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-recorder-regression-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let state = root.join("state");
    let home = root.join("home");
    let config = root.join("config");
    let cache = root.join("cache");
    let tmp = root.join("tmp");
    for path in [&state, &home, &config, &cache, &tmp] {
        std::fs::create_dir_all(path).unwrap();
        restrict_tree(&root, path);
    }

    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "recorder_default_drain_does_not_discover_xdg_ledger",
            "--nocapture",
        ])
        .env("SPACEDECK_RECORDER_REGRESSION_CHILD", "1")
        .env("HOME", &home)
        .env("XDG_STATE_HOME", &state)
        .env("XDG_CONFIG_HOME", &config)
        .env("XDG_CACHE_HOME", &cache)
        .env("TMPDIR", &tmp)
        .env(
            "SPACEDECK_RECORDER_CHILD_MARKER",
            root.join("child-completed"),
        )
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "child drain failed: status={:?}\nstdout={}\nstderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        std::fs::read(root.join("child-completed")).unwrap(),
        b"recorder-drain-assertions-passed\n",
        "child recorder assertions did not run"
    );
    let leftovers = tree_entries(&state);
    assert!(
        leftovers.is_empty(),
        "a default recorder wrote ambient XDG state: {leftovers:?}"
    );
    std::fs::remove_dir_all(&root).unwrap();
}

async fn run_real_drain() {
    let target_root = PathBuf::from(std::env::var_os("TMPDIR").unwrap()).join("target-state");
    let _ = std::fs::remove_dir_all(&target_root);
    std::fs::create_dir_all(&target_root).unwrap();
    restrict_tree(&target_root, &target_root);
    let host = Host {
        name: "sandbox".to_owned(),
        addr: "sandbox".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: Some(target_root.to_string_lossy().into_owned()),
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    };
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "recorder-regression"
on = "sandbox"

[job]
command = ["true"]
"#,
    )
    .unwrap();
    let planned = manifest.expand(16).unwrap();
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let face = CountingObserver(AtomicUsize::new(0));
    let recorder = Recorder::for_manifest("recorder-regression").with_inner(&face);
    let options = DrainOptions {
        max_parallel: 1,
        log_cap_bytes: 0,
        poll_interval: Duration::from_millis(20),
        ..DrainOptions::default()
    };
    let report = tokio::time::timeout(
        Duration::from_secs(15),
        drain(&client, &[host], &manifest, &planned, &options, &recorder),
    )
    .await
    .expect("real recorder drain exceeded 15 seconds")
    .unwrap();
    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert_eq!(report.succeeded(), 1, "{report:?}");
    assert!(report.running.is_empty(), "{report:?}");
    assert!(report.unplaced.is_empty(), "{report:?}");
    assert_eq!(face.0.load(Ordering::Relaxed), 1);
    std::fs::write(
        std::env::var_os("SPACEDECK_RECORDER_CHILD_MARKER").unwrap(),
        b"recorder-drain-assertions-passed\n",
    )
    .unwrap();
    std::fs::remove_dir_all(target_root).unwrap();
}

fn tree_entries(root: &Path) -> Vec<PathBuf> {
    let mut entries = Vec::new();
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let read_dir = std::fs::read_dir(&path)
            .unwrap_or_else(|error| panic!("could not read {}: {error}", path.display()));
        for entry in read_dir {
            let entry = entry.unwrap_or_else(|error| {
                panic!("could not read an entry in {}: {error}", path.display())
            });
            let path = entry.path();
            if path.is_dir() {
                pending.push(path.clone());
            }
            entries.push(path);
        }
    }
    entries
}

#[test]
fn recorder_explicit_ledger_wraps_inner_observer() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-recorder-explicit-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let path = root.join("ledger.jsonl");
    let face = CountingObserver(AtomicUsize::new(0));
    let recorder = Recorder::for_manifest("sweep")
        .with_ledger(Some(spacedeck_core::ledger::Ledger::at(&path)))
        .with_inner(&face);
    let outcome = JobOutcome {
        index: 0,
        id: spacedeck_core::job::JobId::mint(),
        host: "edge".to_owned(),
        tag: Some("seed=1".to_owned()),
        status: spacedeck_core::job::JobStatus::Exited(0),
        slots: 1,
        placed_at_unix_ms: 1,
    };
    recorder.finished(&outcome);
    let written = std::fs::read_to_string(&path).unwrap();
    assert!(written.contains("edge"), "{written}");
    assert!(written.contains("sweep"), "{written}");
    assert_eq!(face.0.load(Ordering::Relaxed), 1);
    std::fs::remove_dir_all(root).unwrap();
}

/// Restricts every directory from `leaf` up to `root` to 0700, so the fixture
/// does not depend on the process umask: target state refuses group-writable
/// path components.
fn restrict_tree(root: &std::path::Path, leaf: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt as _;
    for dir in leaf.ancestors().take_while(|dir| dir.starts_with(root)) {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
}
