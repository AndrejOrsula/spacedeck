#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use crate::statedir;
use spacedeck_test_support::ScratchDir;
use std::fs;
#[cfg(unix)]
use std::io::ErrorKind;

/// A directory of this test's own, removed when the test passes.
fn scratch(name: &str) -> ScratchDir {
    ScratchDir::new(&format!("statedir-{name}"))
}

#[cfg(unix)]
#[test]
fn a_created_directory_is_owner_only() {
    use std::os::unix::fs::PermissionsExt as _;

    let root = scratch("dir");
    let dir = root.join("nested").join("deeper");
    statedir::create_private_dir(&dir).unwrap();
    let mode = fs::metadata(&dir).unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0, "state directory is readable by others");
}

#[cfg(unix)]
#[test]
fn a_created_file_is_owner_only() {
    use std::io::Write as _;
    use std::os::unix::fs::PermissionsExt as _;

    let dir = scratch("file");
    statedir::create_private_dir(&dir).unwrap();
    let path = dir.join("record");
    let mut file = statedir::open_private(&path, true).unwrap();
    file.write_all(b"x\n").unwrap();
    let mode = fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0, "state file is readable by others");
}

#[test]
fn an_atomic_replacement_leaves_no_temporary_behind_and_keeps_the_mode() {
    let dir = scratch("atomic");
    statedir::create_private_dir(&dir).unwrap();
    let path = dir.join("ring.jsonl");
    statedir::replace_private(&path, b"one\n").unwrap();
    statedir::replace_atomically(&path, b"two\n", None).unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "two\n");
    // `None` keeps what the file had, which the first call made 0600.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "the replacement widened the file");
    }
    // Nothing but the file itself: a temporary left in the directory would
    // be read as a host's ring by anything that globs.
    let names: Vec<String> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, vec!["ring.jsonl".to_owned()], "{names:?}");
}

#[test]
fn an_atomic_replacement_of_a_missing_file_creates_it_owner_only() {
    let dir = scratch("atomic-new");
    statedir::create_private_dir(&dir).unwrap();
    let path = dir.join("summary.json");
    statedir::replace_atomically(&path, b"{}", None).unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "{}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "a new state file is readable by others");
    }
}

#[cfg(unix)]
#[test]
fn a_failed_atomic_rename_keeps_the_destination_and_cleans_our_temp() {
    let dir = scratch("atomic-rename-failure");
    statedir::create_private_dir(&dir).unwrap();
    let path = dir.join("destination");
    fs::create_dir(&path).unwrap();

    let error = statedir::replace_atomically(&path, b"replacement", None).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::IsADirectory);
    assert!(path.is_dir(), "failed publication removed the destination");
    let leftovers: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "owned temporary leaked: {leftovers:?}"
    );
}

#[test]
fn replacing_truncates_and_appending_does_not() {
    use std::io::Write as _;

    let dir = scratch("modes");
    statedir::create_private_dir(&dir).unwrap();
    let path = dir.join("record");
    statedir::open_private(&path, true)
        .unwrap()
        .write_all(b"one")
        .unwrap();
    statedir::open_private(&path, true)
        .unwrap()
        .write_all(b"two")
        .unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "onetwo");
    statedir::open_private(&path, false)
        .unwrap()
        .write_all(b"three")
        .unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), "three");
}

#[cfg(unix)]
#[test]
fn a_lock_path_that_is_a_symlink_is_refused_without_following_it() {
    use std::os::unix::fs as unix_fs;

    let dir = scratch("lock-symlink");
    statedir::create_private_dir(&dir).unwrap();
    let data = dir.join("audit.jsonl");
    let target = dir.join("elsewhere");
    unix_fs::symlink(&target, statedir::lock_path(&data)).unwrap();

    let error = statedir::StateLock::acquire(&data).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert!(
        error.to_string().ends_with("audit.jsonl.lock is a symlink"),
        "{error}"
    );
    assert!(!target.exists(), "the lock followed its symlink");
}

#[cfg(unix)]
#[test]
fn a_lock_path_that_is_not_a_regular_file_is_refused_by_kind() {
    use std::os::unix::net::UnixListener;

    let dir = scratch("lock-kind");
    statedir::create_private_dir(&dir).unwrap();
    let directory = dir.join("ring.jsonl");
    fs::create_dir(statedir::lock_path(&directory)).unwrap();
    let error = statedir::StateLock::acquire(&directory).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::IsADirectory);
    assert!(
        error
            .to_string()
            .ends_with("ring.jsonl.lock is not a regular file"),
        "{error}"
    );

    let socket = dir.join("ledger.jsonl");
    let _listener = UnixListener::bind(statedir::lock_path(&socket)).unwrap();
    let error = statedir::StateLock::acquire(&socket).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert!(
        error
            .to_string()
            .ends_with("ledger.jsonl.lock is not a regular file"),
        "{error}"
    );

    let fresh = dir.join("fresh.jsonl");
    let lock = statedir::StateLock::acquire(&fresh).unwrap();
    assert_eq!(lock.path(), statedir::lock_path(&fresh));
    assert!(lock.path().is_file());
}

#[test]
fn pruning_a_file_that_does_not_exist_is_an_empty_report() {
    let dir = scratch("prune-missing");
    let path = dir.join("absent.jsonl");
    for dry_run in [true, false] {
        let report = statedir::prune_lines(&path, &|_| Some(false), dry_run).unwrap();
        assert_eq!(report, statedir::PruneReport::default(), "{dry_run}");
    }
    assert!(!path.exists());
}
