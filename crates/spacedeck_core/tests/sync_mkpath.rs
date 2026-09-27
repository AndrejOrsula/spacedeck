//! Opt-in remote destination-parent creation through a real local rsync.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use spacedeck_core::sync::{execute, SyncError, SyncProfile};

struct Scratch {
    root: PathBuf,
    ssh: PathBuf,
    target_home: PathBuf,
}

impl Scratch {
    fn new() -> Self {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "spacedeck-sync-mkpath-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let target_home = root.join("target-home");
        std::fs::create_dir(&target_home).unwrap();
        let ssh = root.join("fake-ssh");
        let log = root.join("ssh-argv.log");
        let script = format!(
            r#"#!/usr/bin/python3
import os
import subprocess
import sys

with open({log:?}, "a", encoding="utf-8") as stream:
    stream.write(repr(sys.argv[1:]) + "\n")

args = sys.argv[1:]
while args and args[0].startswith("-"):
    args.pop(0)
if not args:
    raise SystemExit("fake ssh received no host")
args.pop(0)
if not args:
    raise SystemExit("fake ssh received no remote command")
command = " ".join(args)
environment = os.environ.copy()
environment["HOME"] = {home:?}
environment["XDG_STATE_HOME"] = os.path.join(environment["HOME"], "state")
environment["XDG_CONFIG_HOME"] = os.path.join(environment["HOME"], "config")
environment["XDG_CACHE_HOME"] = os.path.join(environment["HOME"], "cache")
environment["TMPDIR"] = os.path.join(environment["HOME"], "tmp")
for path in (environment["XDG_STATE_HOME"], environment["XDG_CONFIG_HOME"], environment["XDG_CACHE_HOME"], environment["TMPDIR"]):
    os.makedirs(path, exist_ok=True)
environment["PATH"] = "/usr/bin:/bin"
raise SystemExit(subprocess.run(["/bin/sh", "-c", command], env=environment).returncode)
"#,
            log = log.display().to_string(),
            home = target_home.display().to_string(),
        );
        std::fs::write(&ssh, script).unwrap();
        std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o700)).unwrap();
        Self {
            root,
            ssh,
            target_home,
        }
    }

    fn source(&self, name: &str) -> PathBuf {
        let source = self.root.join(name);
        std::fs::write(&source, b"mkpath fixture\n").unwrap();
        source
    }

    fn transfer(
        &self,
        source: &Path,
        destination: &str,
        mkpath: bool,
        dry_run: bool,
    ) -> spacedeck_core::sync::Transfer {
        let mut profile =
            SyncProfile::copy("fixture", vec![source.display().to_string()], destination);
        profile.mkpath = mkpath;
        profile.rsync_args = vec!["-e".to_owned(), self.ssh.display().to_string()];
        let mut transfer = profile
            .transfer("mkpath", "fixture", "fixture", dry_run)
            .unwrap();
        // Exercise the real rsync binary rather than a PATH-provided stand-in.
        "/usr/bin/rsync".clone_into(&mut transfer.argv[0]);
        transfer
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[tokio::test]
async fn default_remote_push_keeps_the_old_missing_parent_refusal() {
    let scratch = Scratch::new();
    let source = scratch.source("source.txt");
    let destination = "~/missing/default/target.txt";
    let transfer = scratch.transfer(&source, destination, false, false);
    let outcome = execute(&transfer, &[]).await.unwrap();
    assert_ne!(
        outcome.exit, 0,
        "default push must still require its parent"
    );
    assert!(!scratch.target_home.join("missing").exists());
}

#[tokio::test]
async fn mkpath_push_creates_only_the_remote_parent_with_spaces() {
    let scratch = Scratch::new();
    let source = scratch.source("source file.txt");
    let destination = "~/nested path/target file.txt";
    let transfer = scratch.transfer(&source, destination, true, false);
    assert!(transfer.mkpath);
    let wrapper = transfer
        .argv
        .iter()
        .find(|argument| argument.starts_with("--rsync-path="))
        .expect("mkpath wrapper");
    assert!(wrapper.starts_with("--rsync-path=sh -c "));
    assert!(!wrapper.contains("target file.txt"));

    let outcome = execute(&transfer, &[]).await.unwrap();
    assert_eq!(outcome.exit, 0, "{}", outcome.stderr);
    assert!(scratch.target_home.join("nested path").is_dir());
    assert_eq!(
        std::fs::read_to_string(scratch.target_home.join("nested path/target file.txt")).unwrap(),
        "mkpath fixture\n"
    );
}

#[tokio::test]
async fn mkpath_dry_run_has_no_creation_wrapper_or_remote_side_effect() {
    let scratch = Scratch::new();
    let source = scratch.source("source.txt");
    let transfer = scratch.transfer(&source, "~/dry-run/nested/target.txt", true, true);
    assert!(transfer.mkpath);
    assert!(!transfer
        .argv
        .iter()
        .any(|argument| argument.starts_with("--rsync-path=")));

    let outcome = execute(&transfer, &[]).await.unwrap();
    // Without the opt-in wrapper, rsync itself still refuses a missing remote
    // parent in dry-run mode. The contract is that planning never creates it.
    assert_ne!(outcome.exit, 0);
    assert!(!scratch.target_home.join("dry-run").exists());
}

#[tokio::test]
async fn mkpath_dry_run_flags_in_profile_args_never_create_remote_parents() {
    let scratch = Scratch::new();
    let source = scratch.source("source.txt");
    for flag in ["--dry-run", "--dry", "--dry-r", "-n", "-an"] {
        let mut profile = SyncProfile::copy(
            "fixture",
            vec![source.display().to_string()],
            "~/args-dry-run/nested/target.txt",
        );
        profile.mkpath = true;
        profile.rsync_args = vec![
            "-e".to_owned(),
            scratch.ssh.display().to_string(),
            flag.into(),
        ];
        let mut transfer = profile
            .transfer("mkpath", "fixture", "fixture", false)
            .unwrap();
        transfer.argv[0] = "/usr/bin/rsync".to_owned();
        assert!(!transfer
            .argv
            .iter()
            .any(|argument| argument.starts_with("--rsync-path=")));
        let outcome = execute(&transfer, &[]).await.unwrap();
        assert_ne!(outcome.exit, 0);
        assert!(!scratch.target_home.join("args-dry-run").exists());
    }
}

#[test]
fn mkpath_preserves_bare_home_and_rejects_named_user_tilde() {
    let scratch = Scratch::new();
    let source = scratch.source("source.txt");
    for destination in ["~", "~/", "~/nested/target"] {
        let transfer = scratch.transfer(&source, destination, true, false);
        assert!(transfer
            .argv
            .iter()
            .any(|argument| argument.starts_with("--rsync-path=")));
    }

    let mut profile = SyncProfile::copy(
        "fixture",
        vec![source.display().to_string()],
        "~other/target",
    );
    profile.mkpath = true;
    assert!(matches!(
        profile.transfer("mkpath", "fixture", "fixture", false),
        Err(SyncError::MkpathNamedUserTilde { .. })
    ));
}

#[test]
fn mkpath_refuses_all_rsync_path_override_spellings() {
    let scratch = Scratch::new();
    let source = scratch.source("source.txt");
    for args in [
        vec!["--rsync-path".to_owned(), "evil".to_owned()],
        vec!["--rsync-path=evil".to_owned()],
        vec!["--rsync-pa".to_owned(), "evil".to_owned()],
    ] {
        let mut profile = SyncProfile::copy(
            "fixture",
            vec![source.display().to_string()],
            "~/nested/target",
        );
        profile.mkpath = true;
        profile.rsync_args = args;
        assert!(matches!(
            profile.transfer("mkpath", "fixture", "fixture", false),
            Err(SyncError::MkpathRsyncPathOverride { .. })
        ));
    }
}

#[test]
fn mkpath_refuses_a_user_option_terminator_before_building_the_wrapper() {
    let scratch = Scratch::new();
    let source = scratch.source("source.txt");
    let mut profile = SyncProfile::copy(
        "fixture",
        vec![source.display().to_string()],
        "~/nested/target",
    );
    profile.mkpath = true;
    profile.rsync_args = vec!["--".to_owned(), "--rsh".to_owned(), "evil".to_owned()];

    let error = profile
        .transfer("mkpath", "fixture", "fixture", false)
        .unwrap_err();
    assert!(matches!(
        error,
        SyncError::RsyncArgsOptionTerminator { ref name } if name == "mkpath"
    ));
    assert_eq!(
        error.to_string(),
        "sync profile \"mkpath\": rsync_args cannot contain the standalone option terminator --"
    );
}
