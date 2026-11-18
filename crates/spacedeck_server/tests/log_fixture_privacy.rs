//! Log-bound fixtures stay private even when the suite inherits umask 022.
#![cfg(unix)]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

#[path = "support/log_bounds.rs"]
mod log_bounds;

use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::Command;
use std::{env, fs};

fn assert_private_tree(path: &Path) {
    let metadata = fs::symlink_metadata(path).unwrap();
    assert_eq!(
        metadata.permissions().mode() & 0o077,
        0,
        "fixture path exposes group/other permissions: {}",
        path.display()
    );
    if metadata.is_dir() {
        for entry in fs::read_dir(path).unwrap() {
            assert_private_tree(&entry.unwrap().path());
        }
    }
}

#[test]
fn log_fixture_is_private_under_permissive_umask() {
    if env::var_os("SPACEDECK_LOG_PRIVACY_WORKER").is_some() {
        let fixture = log_bounds::stored_log_job("privacy");
        assert_private_tree(&fixture.root);
        let root = fixture.root.clone();
        fixture.cleanup();
        assert!(!root.exists());
        println!("LOG_FIXTURE_PRIVACY_ASSERTIONS_PASSED");
        return;
    }
    // A subprocess owns its umask; no process-global changes race other tests.
    let output = Command::new("/bin/sh")
        .args(["-c", "umask 022; exec \"$@\"", "log-privacy-worker"])
        .arg(env::current_exe().unwrap())
        .args([
            "--exact",
            "log_fixture_is_private_under_permissive_umask",
            "--nocapture",
        ])
        .env("SPACEDECK_LOG_PRIVACY_WORKER", "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "privacy child failed: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        stdout
            .matches("LOG_FIXTURE_PRIVACY_ASSERTIONS_PASSED")
            .count(),
        1,
        "child must execute permission and cleanup assertions: {stdout}"
    );
}
