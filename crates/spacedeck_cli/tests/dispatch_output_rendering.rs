//! Human `run` rendering through the real binary on a local host.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck_test_support::PrivateEnv;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn fixture() -> (PrivateEnv, PathBuf) {
    let env = PrivateEnv::new("dispatch-output-env");
    let config = env.root().join("config.toml");
    fs::write(
        &config,
        "[limits]\nmax_hosts_per_op = 4\n\
         [hosts.local]\nlocal = true\nslots = 1\n\
         [hosts.ghost]\naddr = \"ghost.invalid\"\n",
    )
    .expect("write private inventory");
    (env, config)
}

fn run(env: &PrivateEnv, config: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    env.apply(&mut command);
    command
        .env("SPACEDECK_CONFIG", config)
        .args(args)
        .output()
        .expect("run spacedeck")
}

#[test]
fn a_fold_keeps_stdout_and_stderr_empty_cases_separate() {
    let (env, config) = fixture();
    let out = run(
        &env,
        &config,
        &[
            "run",
            "--on",
            "local",
            "--",
            "sh",
            "-c",
            "printf warning >&2",
        ],
    );
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(out.stdout.is_empty(), "{out:?}");
    assert_eq!(
        String::from_utf8_lossy(&out.stderr).lines().next(),
        Some("local: warning")
    );

    let out = run(
        &env,
        &config,
        &["run", "--on", "local", "--", "printf", "visible"],
    );
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stdout), "local: visible\n");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!stderr.contains("local:"), "{stderr}");
}

#[test]
fn run_names_an_unreachable_hosts_reason_on_stderr() {
    let (env, config) = fixture();
    let out = run(
        &env,
        &config,
        &["run", "--on", "ghost", "--timeout", "1s", "--", "true"],
    );
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("ghost: could not reach"), "{stderr}");
}
