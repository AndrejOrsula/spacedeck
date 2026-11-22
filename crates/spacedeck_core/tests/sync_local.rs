//! Local-inventory sync routing through a real local rsync.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::path::PathBuf;

use spacedeck_core::inventory::{Host, Inventory};
use spacedeck_core::sync::{SyncError, SyncProfile, Transfer};
use spacedeck_core::transport::LocalTransport;
use spacedeck_core::workflow::Acquire;
use spacedeck_core::{sync, workflow};
use std::os::unix;
use std::sync::atomic;
use std::sync::atomic::AtomicUsize;
use std::time::SystemTime;
use std::{env, fs, process, time};

struct Scratch {
    root: PathBuf,
}

impl Scratch {
    fn new() -> Self {
        // Unique by construction: tests run in parallel and each one's drop
        // removes its root, so two started in one clock tick must not share
        // it. A shared root losing its source mid-copy is the likely cause of
        // an rsync exit 23 seen once in CI.
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let sequence = NEXT.fetch_add(1, atomic::Ordering::Relaxed);
        let nonce = SystemTime::now()
            .duration_since(time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-sync-local-{}-{sequence}-{nonce}",
            process::id()
        ));
        fs::create_dir(&root).unwrap();
        Self { root }
    }

    fn source(&self, name: &str) -> PathBuf {
        let path = self.root.join(name);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&path, b"local sync fixture\n").unwrap();
        path
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn local_host() -> Host {
    let (_, inventory) = Inventory::from_toml("[hosts.local]\nlocal = true\n").unwrap();
    inventory.get("local").unwrap().clone()
}

fn workflow_host(scratch: &Scratch) -> Host {
    let text = format!(
        "[hosts.local]\nlocal = true\nstate_root = {:?}\n",
        scratch.root.join("workflow-state").display().to_string()
    );
    let (_, inventory) = Inventory::from_toml(&text).unwrap();
    inventory.get("local").unwrap().clone()
}

/// Runs a transfer that must succeed, printing rsync's output when it does not.
async fn assert_transferred(transfer: &Transfer) {
    let outcome = sync::execute(transfer, &[]).await.unwrap();
    assert_eq!(
        outcome.exit, 0,
        "rsync stdout: {}\nrsync stderr: {}",
        outcome.stdout, outcome.stderr
    );
}

fn run_local(profile: &SyncProfile, host: &Host, dry_run: bool) -> Transfer {
    let mut transfer = profile.transfer_for_host("local", host, dry_run).unwrap();
    "/usr/bin/rsync".clone_into(&mut transfer.argv[0]);
    transfer
}

#[tokio::test]
async fn local_push_default_keeps_missing_parent_refusal() {
    let scratch = Scratch::new();
    let source = scratch.source("source.txt");
    let destination = scratch.root.join("missing").join("target.txt");
    let profile = SyncProfile::copy(
        "local",
        vec![source.display().to_string()],
        &destination.display().to_string(),
    );
    let transfer = run_local(&profile, &local_host(), false);
    assert!(!transfer.destination_is_remote);
    assert!(transfer.local.is_some());
    assert_eq!(
        transfer.argv.last().unwrap(),
        &destination.display().to_string()
    );
    assert!(
        !transfer
            .argv
            .iter()
            .any(|argument| argument.contains("local:"))
    );

    let outcome = sync::execute(&transfer, &[]).await.unwrap();
    assert_ne!(outcome.exit, 0);
    assert!(!destination.parent().unwrap().exists());
}

#[tokio::test]
async fn local_push_mkpath_creates_only_the_parent_and_preserves_spaces() {
    let scratch = Scratch::new();
    let source = scratch.source("source file.txt");
    let destination = scratch.root.join("nested path").join("target file.txt");
    let mut profile = SyncProfile::copy(
        "local",
        vec![source.display().to_string()],
        &destination.display().to_string(),
    );
    profile.mkpath = true;
    let transfer = run_local(&profile, &local_host(), false);
    assert!(transfer.local.is_some());
    assert_transferred(&transfer).await;
    assert!(destination.parent().unwrap().is_dir());
    assert_eq!(
        fs::read_to_string(destination).unwrap(),
        "local sync fixture\n"
    );
}

#[tokio::test]
async fn local_rsync_accepts_dollar_and_quote_paths_after_structural_validation() {
    let scratch = Scratch::new();
    let source = scratch.source("source $'quoted.txt");
    let destination = scratch.root.join("nested $'quoted").join("target.txt");
    let mut profile = SyncProfile::copy(
        "local",
        vec![source.display().to_string()],
        &destination.display().to_string(),
    );
    profile.mkpath = true;

    // The profile has not selected a backend yet. These characters are valid
    // local argv data and must survive into a real local rsync invocation.
    profile.validate("local").unwrap();
    let transfer = run_local(&profile, &local_host(), false);
    assert_transferred(&transfer).await;
    assert_eq!(
        fs::read_to_string(destination).unwrap(),
        "local sync fixture\n"
    );
}

#[test]
fn mixed_local_and_ssh_selection_preflights_the_ssh_path_before_execution() {
    let (_, inventory) = Inventory::from_toml(
        r#"
[hosts.local]
local = true

[hosts.remote]
addr = "remote.example"
"#,
    )
    .unwrap();
    let hosts = [
        inventory.get("local").unwrap().clone(),
        inventory.get("remote").unwrap().clone(),
    ];
    let profile = SyncProfile::copy("@all", vec!["/tmp/source".to_owned()], "/tmp/a$b");

    profile.validate("mixed").unwrap();
    let transfers: Result<Vec<_>, _> = hosts
        .iter()
        .map(|host| profile.transfer_for_host("mixed", host, false))
        .collect();
    assert!(matches!(
        transfers,
        Err(SyncError::UnsafeRemotePath { character: '$', .. })
    ));
}

#[tokio::test]
async fn guarded_local_workflow_copy_owns_nested_parent_and_stale_copy_is_inert() {
    let scratch = Scratch::new();
    let source = scratch.source("workflow/source.txt");
    let host = workflow_host(&scratch);
    let transport = LocalTransport::default().with_tmpdir(scratch.root.join("tmp"));
    let absent = workflow::query(&transport, &host).await.unwrap();
    let acquired = workflow::acquire(
        &transport,
        &host,
        &Acquire {
            machine_id: absent.machine_id,
            boot_id: absent.boot_id,
            owner: "sync-local-workflow".into(),
            operation_id: "sync-local-workflow-operation".into(),
            attempt_id: "sync-local-workflow-attempt".into(),
            source_digest: "1".repeat(64),
            parameters_digest: "2".repeat(64),
            token_digest: "3".repeat(64),
            ttl_seconds: 300,
        },
    )
    .await
    .unwrap();
    let context = acquired.lease.unwrap().context;
    let destination = scratch.root.join("workflow/nested/target.txt");
    let mut profile = SyncProfile::copy(
        "local",
        vec![source.display().to_string()],
        &destination.display().to_string(),
    );
    profile.mkpath = true;
    let mut transfer = profile
        .transfer_for_host("workflow-copy", &host, false)
        .unwrap();
    transfer.argv[0] = "/usr/bin/rsync".to_owned();
    transfer.argv = workflow::guarded_argv_for_directory(
        &context,
        "workflow-copy",
        &transfer.destination,
        &transfer.argv,
    )
    .unwrap();
    transfer.mark_local_parent_guarded();
    assert_transferred(&transfer).await;
    assert_eq!(
        fs::read_to_string(&destination).unwrap(),
        "local sync fixture\n"
    );

    workflow::release(&transport, &host, &context)
        .await
        .unwrap();
    let stale = scratch.root.join("stale/nested/target.txt");
    let mut transfer = profile
        .transfer_for_host("stale-copy", &host, false)
        .unwrap();
    transfer.argv[0] = "/usr/bin/rsync".to_owned();
    transfer.argv = workflow::guarded_argv_for_directory(
        &context,
        "stale-copy",
        &transfer.destination,
        &transfer.argv,
    )
    .unwrap();
    transfer.mark_local_parent_guarded();
    assert_ne!(sync::execute(&transfer, &[]).await.unwrap().exit, 0);
    assert!(!stale.parent().unwrap().exists());
}

#[tokio::test]
async fn local_pull_keeps_automatic_parent_creation() {
    let scratch = Scratch::new();
    let source = scratch.source("remote source.txt");
    let destination = scratch.root.join("pull").join("nested");
    let profile = SyncProfile::fetch(
        "local",
        &source.display().to_string(),
        &destination.display().to_string(),
    );
    let transfer = run_local(&profile, &local_host(), false);
    assert_transferred(&transfer).await;
    assert_eq!(
        fs::read_to_string(destination.join("remote source.txt")).unwrap(),
        "local sync fixture\n"
    );
}

#[tokio::test]
async fn local_dry_run_flags_never_create_a_destination() {
    let scratch = Scratch::new();
    let source = scratch.source("source.txt");
    for flag in ["--dry-run", "--dry", "--dry-r", "-n", "-an"] {
        let destination = scratch
            .root
            .join(flag.trim_start_matches('-'))
            .join("target");
        let mut profile = SyncProfile::copy(
            "local",
            vec![source.display().to_string()],
            &destination.display().to_string(),
        );
        profile.mkpath = true;
        profile.rsync_args = vec![flag.to_owned()];
        let transfer = run_local(&profile, &local_host(), false);
        assert!(
            !transfer
                .argv
                .iter()
                .any(|argument| argument.starts_with("--rsync-path="))
        );
        let outcome = sync::execute(&transfer, &[]).await.unwrap();
        assert_ne!(outcome.exit, 0);
        assert!(!destination.parent().unwrap().exists());
    }
}

#[test]
fn local_paths_expand_home_and_refuse_named_user_and_relative_colon() {
    let host = local_host();
    let source = "/tmp/spacedeck-local-source";
    let mut tilde = SyncProfile::copy("local", vec![source.to_owned()], "~/nested-target");
    tilde.mkpath = true;
    let transfer = tilde.transfer_for_host("local", &host, false).unwrap();
    let home = env::var("HOME").unwrap();
    assert_eq!(transfer.destination, format!("{home}/nested-target"));

    let cwd = env::current_dir().unwrap();
    let relative = SyncProfile::copy(
        "local",
        vec!["relative/source".to_owned()],
        "relative/target",
    );
    let transfer = relative.transfer_for_host("local", &host, false).unwrap();
    assert_eq!(
        transfer.argv[transfer.argv.len() - 2],
        cwd.join("relative/source").display().to_string()
    );
    assert_eq!(
        transfer.destination,
        cwd.join("relative/target").display().to_string()
    );

    let named = SyncProfile::copy("local", vec![source.to_owned()], "~other/target");
    assert!(matches!(
        named.transfer_for_host("local", &host, false),
        Err(SyncError::LocalPathInvalid { .. })
    ));

    let colon = SyncProfile::copy("local", vec![source.to_owned()], "relative:target");
    assert!(matches!(
        colon.transfer_for_host("local", &host, false),
        Err(SyncError::LocalPathInvalid { .. })
    ));
}

#[test]
fn local_delete_refuses_lexical_and_symlink_alias_overlaps() {
    let scratch = Scratch::new();
    let source = scratch.source("tree/source.txt");
    let nested = scratch.root.join("tree").join("nested").join("target");
    let mut lexical = SyncProfile::copy(
        "local",
        vec![source.parent().unwrap().display().to_string()],
        &nested.display().to_string(),
    );
    lexical.delete = true;
    assert!(matches!(
        lexical.transfer_for_host("local", &local_host(), false),
        Err(SyncError::LocalPathOverlap { .. })
    ));

    let missing_parent = scratch
        .root
        .join("tree")
        .join("missing")
        .join("..")
        .join("target");
    let mut dotdot = SyncProfile::copy(
        "local",
        vec![source.parent().unwrap().display().to_string()],
        &missing_parent.display().to_string(),
    );
    dotdot.delete = true;
    assert!(matches!(
        dotdot.transfer_for_host("local", &local_host(), false),
        Err(SyncError::LocalPathOverlap { .. })
    ));

    for flag in ["--delete", "--delete-b", "--del"] {
        let mut args = lexical.clone();
        args.delete = false;
        args.rsync_args = vec![flag.to_owned()];
        assert!(matches!(
            args.transfer_for_host("local", &local_host(), false),
            Err(SyncError::LocalPathOverlap { .. })
        ));
    }

    let actual = scratch.root.join("actual");
    fs::create_dir_all(actual.join("tree")).unwrap();
    let alias = scratch.root.join("alias");
    unix::fs::symlink(&actual, &alias).unwrap();
    let source = actual.join("tree");
    let destination = alias.join("tree").join("target");
    let mut symlink = SyncProfile::copy(
        "local",
        vec![source.display().to_string()],
        &destination.display().to_string(),
    );
    symlink.delete = true;
    assert!(matches!(
        symlink.transfer_for_host("local", &local_host(), false),
        Err(SyncError::LocalPathOverlap { .. })
    ));
}

#[test]
fn local_delete_refuses_unresolvable_symlink_with_typed_error() {
    let scratch = Scratch::new();
    let dangling = scratch.root.join("dangling");
    unix::fs::symlink(scratch.root.join("missing"), &dangling).unwrap();
    let destination = scratch.root.join("destination");
    let mut profile = SyncProfile::copy(
        "local",
        vec![dangling.join("source").display().to_string()],
        &destination.display().to_string(),
    );
    profile.delete = true;
    assert!(matches!(
        profile.transfer_for_host("local", &local_host(), false),
        Err(SyncError::LocalPathResolution { .. })
    ));
}

#[test]
fn local_delete_refuses_a_path_through_a_file_with_the_lookup_reason() {
    let scratch = Scratch::new();
    let file = scratch.source("plain.txt");
    let through = file.join("below").join("source");
    let destination = scratch.root.join("destination");
    let mut profile = SyncProfile::copy(
        "local",
        vec![through.display().to_string()],
        &destination.display().to_string(),
    );
    profile.delete = true;
    let Err(SyncError::LocalPathResolution { path, reason, .. }) =
        profile.transfer_for_host("local", &local_host(), false)
    else {
        panic!("a path below a regular file must not resolve");
    };
    assert_eq!(path, through.display().to_string());
    assert!(reason.contains("Not a directory"), "{reason}");
}

#[tokio::test]
async fn local_delete_rechecks_overlap_before_execution_effects() {
    let scratch = Scratch::new();
    let source = scratch.source("source.txt");
    let destination = scratch.root.join("destination");
    let mut profile = SyncProfile::copy(
        "local",
        vec![source.display().to_string()],
        &destination.display().to_string(),
    );
    profile.delete = true;
    let transfer = run_local(&profile, &local_host(), false);
    unix::fs::symlink(&source, &destination).unwrap();
    let error = sync::execute(&transfer, &[]).await.unwrap_err();
    assert!(matches!(error, SyncError::LocalPathOverlap { .. }));
    assert!(source.exists());
}
