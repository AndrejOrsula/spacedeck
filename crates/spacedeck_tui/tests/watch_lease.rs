//! A native watch whose worker has ended keeps a lease nobody can renew.
//!
//! The scenario runs in a child with a private account-shaped environment, so
//! the audit and plan stores the native source discovers are the child's own.

#![cfg(all(feature = "native", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck::Inventory;
use spacedeck::ops::WatchLifecycle;
use spacedeck::ssh::SshTransport;
use spacedeck_test_support::PrivateEnv;
use spacedeck_tui::NativeOps;
use spacedeck_tui::ops::{
    FleetOps, SyncWatchSpec, WatchControlId, WatchControlRequest, WatchSpec, WatchStartAnswer,
    WatchStartRequest,
};
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};
use std::{env, fs};
use tokio::time;

/// A sync watch on a source that cannot be watched fails at once; its lease
/// is then over, and a heartbeat is refused rather than renewing it.
#[tokio::test]
async fn a_failed_watch_cannot_have_its_lease_renewed() {
    if env::var_os("SPACEDECK_TUI_WATCH_LEASE_CHILD").is_none() {
        let private = PrivateEnv::new("tui-watch-lease-child");
        let mut command = Command::new(env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "a_failed_watch_cannot_have_its_lease_renewed",
                "--nocapture",
            ])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("USER", "spacedeck-fixture")
            .env("LANG", "C.UTF-8")
            .envs(spacedeck_test_support::coverage_profile());
        private.apply(&mut command);
        command.env("SPACEDECK_TUI_WATCH_LEASE_CHILD", "1");
        let output = command.output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        fs::remove_dir_all(private.root()).unwrap();
        assert!(
            stdout.contains("watch lease child checked"),
            "{stdout}\n{stderr}"
        );
        assert!(stdout.contains("1 passed"), "{stdout}\n{stderr}");
        return;
    }

    let missing = PathBuf::from(env::var_os("TMPDIR").unwrap()).join("no-such-source");
    let text = format!(
        "[hosts.edge]\n\n[sync.push]\ndirection = \"push\"\nsources = [\"{}/\"]\nto = \"edge:/srv/never/\"\n",
        missing.display()
    );
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    let ops = NativeOps::try_new_with_ledger(
        config,
        inventory,
        SshTransport::from_user_config("nobody".to_owned()),
        None,
    )
    .unwrap();
    let control_id = WatchControlId::try_new("watch-lease-child").unwrap();
    let request = WatchStartRequest {
        control_id: control_id.clone(),
        spec: WatchSpec::Sync(SyncWatchSpec {
            profile: "push".to_owned(),
            on: None,
        }),
        plan_only: false,
        plan_token: None,
        snapshot: None,
    };
    let WatchStartAnswer::Started(started) = ops.watch_start(&request).await.unwrap() else {
        panic!("the sync watch asked for a plan");
    };
    let control = WatchControlRequest::new(started.operation_id, control_id).unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    let lifecycle = loop {
        let status = ops.watch_status(&control).await.unwrap();
        if status.lifecycle.is_terminal() || Instant::now() > deadline {
            break status.lifecycle;
        }
        time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(lifecycle, WatchLifecycle::Failed);

    let refused = ops.watch_heartbeat(&control).await.unwrap_err();
    assert_eq!(
        refused.message,
        "watch lease is no longer active and cannot be revived"
    );
    println!("watch lease child checked");
}
