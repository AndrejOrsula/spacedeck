//! Opt-in remote destination-parent creation through a real local rsync.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::io;
use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

use spacedeck_core::sync::{SyncError, SyncProfile, execute};

const SCRATCH_ATTEMPTS: usize = 128;

fn create_scratch_root(candidate: &Path) -> io::Result<PathBuf> {
    for attempt in 0..SCRATCH_ATTEMPTS {
        let mut name = candidate.as_os_str().to_owned();
        if attempt != 0 {
            name.push(format!("-{attempt}"));
        }
        let root = PathBuf::from(name);
        match std::fs::DirBuilder::new().mode(0o700).create(&root) {
            Ok(()) => return Ok(root),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("all {SCRATCH_ATTEMPTS} scratch directory candidates are occupied"),
    ))
}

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
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-sync-mkpath-{}-{nonce}",
            std::process::id()
        ));
        Self::from_candidate(&root)
    }

    fn from_candidate(candidate: &Path) -> Self {
        let root = create_scratch_root(candidate).unwrap();
        // Own the exclusively created root before setup can fail, so unwinding
        // cleans up only this fixture's directory.
        let scratch = Self {
            ssh: root.join("fake-ssh"),
            target_home: root.join("target-home"),
            root,
        };
        std::fs::create_dir(&scratch.target_home).unwrap();
        let log = scratch.root.join("ssh-argv.log");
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
            home = scratch.target_home.display().to_string(),
        );
        install_executable(&scratch.ssh, script);
        scratch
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

#[test]
fn colliding_scratch_candidates_keep_independent_ownership() {
    let first = Scratch::new();
    let first_root = first.root.clone();
    let marker = first.source("ownership.txt");
    let second = Scratch::from_candidate(&first_root);
    let second_root = second.root.clone();
    assert_ne!(first_root, second_root);
    drop(second);
    assert!(!second_root.exists());
    assert_eq!(std::fs::read(&marker).unwrap(), b"mkpath fixture\n");
    drop(first);
    assert!(!first_root.exists());
}

#[test]
fn simultaneous_scratch_candidates_are_private_and_independently_removed() {
    let parent = Scratch::new();
    let candidate = parent.root.join("shared-candidate");
    let barrier = std::sync::Barrier::new(8);
    let mut fixtures = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    let scratch = Scratch::from_candidate(&candidate);
                    scratch.source("ownership.txt");
                    scratch
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>()
    });
    let roots: std::collections::HashSet<_> = fixtures.iter().map(|s| &s.root).collect();
    assert_eq!(roots.len(), 8);
    for scratch in &fixtures {
        assert_eq!(
            std::fs::metadata(&scratch.root)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }
    while let Some(scratch) = fixtures.pop() {
        let root = scratch.root.clone();
        drop(scratch);
        assert!(!root.exists());
        for remaining in &fixtures {
            assert_eq!(
                std::fs::read(remaining.root.join("ownership.txt")).unwrap(),
                b"mkpath fixture\n"
            );
        }
    }
}

#[test]
fn occupied_files_and_symlinks_are_never_owned_or_followed() {
    let parent = Scratch::new();
    let file = parent.source("occupied");
    let link = parent.root.join("symlink");
    std::os::unix::fs::symlink(&parent.target_home, &link).unwrap();
    for candidate in [&file, &link] {
        let scratch = Scratch::from_candidate(candidate);
        assert_ne!(&scratch.root, candidate);
        let root = scratch.root.clone();
        drop(scratch);
        assert!(!root.exists());
    }
    assert_eq!(std::fs::read(file).unwrap(), b"mkpath fixture\n");
    assert_eq!(std::fs::read_link(link).unwrap(), parent.target_home);
    assert!(
        std::fs::read_dir(&parent.target_home)
            .unwrap()
            .next()
            .is_none()
    );
}

#[test]
fn scratch_allocation_propagates_non_collision_errors() {
    let parent = Scratch::new();
    let absent_parent = parent.root.join("absent");
    let error = create_scratch_root(&absent_parent.join("scratch")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert!(!absent_parent.exists());
    let file = parent.source("file");
    let error = create_scratch_root(&file.join("scratch")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotADirectory);
    assert_eq!(std::fs::read(file).unwrap(), b"mkpath fixture\n");
}

#[test]
fn scratch_allocation_stops_after_bounded_collisions() {
    let parent = Scratch::new();
    let candidate = parent.root.join("occupied");
    let mut fixtures = Vec::new();
    for _ in 0..SCRATCH_ATTEMPTS {
        fixtures.push(Scratch::from_candidate(&candidate));
    }
    let error = create_scratch_root(&candidate).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    for scratch in &fixtures {
        assert!(scratch.ssh.is_file());
        assert!(scratch.target_home.is_dir());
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
    assert!(
        !transfer
            .argv
            .iter()
            .any(|argument| argument.starts_with("--rsync-path="))
    );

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
        assert!(
            !transfer
                .argv
                .iter()
                .any(|argument| argument.starts_with("--rsync-path="))
        );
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
        assert!(
            transfer
                .argv
                .iter()
                .any(|argument| argument.starts_with("--rsync-path="))
        );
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

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn install_executable(path: impl AsRef<std::path::Path>, text: impl AsRef<[u8]>) {
    let path = path.as_ref();
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = std::path::PathBuf::from(staging);
    std::fs::write(&staging, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = std::process::Command::new("/usr/bin/install")
        .args(["-m", "700"])
        .arg(&staging)
        .arg(path)
        .output()
        .unwrap_or_else(|error| panic!("install {}: {error}", path.display()));
    assert!(
        installed.status.success(),
        "install {}: {}",
        path.display(),
        String::from_utf8_lossy(&installed.stderr)
    );
    std::fs::remove_file(&staging)
        .unwrap_or_else(|error| panic!("remove {}: {error}", staging.display()));
}
