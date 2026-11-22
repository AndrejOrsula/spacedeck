//! Text output regressions for a matrix plan's command previews.

#![allow(clippy::expect_used, clippy::panic)]

use spacedeck_test_support::PrivateEnv;
use std::fs;
use std::process::Command;

#[test]
fn matrix_plan_text_includes_the_previewed_command() {
    let env = PrivateEnv::new("plan-output-env");
    let config = env.root().join("config.toml");
    fs::write(&config, "[hosts.local]\nlocal = true\n").expect("write private inventory");
    let manifest = env.root().join("preview.toml");
    fs::write(
        &manifest,
        "[manifest]\nname = \"preview\"\non = \"local\"\n\
         [matrix]\nseed = [1, 2]\n\
         [job]\ncommand = [\"echo\", \"preview-token\"]\n",
    )
    .expect("write private manifest");

    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    env.apply(&mut command);
    let out = command
        .env("SPACEDECK_CONFIG", &config)
        .args(["submit", "--plan"])
        .arg(&manifest)
        .output()
        .expect("run spacedeck submit --plan");
    let text = String::from_utf8_lossy(&out.stdout);

    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(text.contains("  commands:\n"), "{text}");
    assert!(text.contains("echo preview-token"), "{text}");
}
