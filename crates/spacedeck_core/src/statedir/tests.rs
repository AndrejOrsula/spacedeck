#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use crate::statedir::{create_private_dir, open_private, replace_atomically, replace_private};

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-statedir-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[cfg(unix)]
#[test]
fn a_created_directory_is_owner_only() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = scratch("dir").join("nested").join("deeper");
    create_private_dir(&dir).unwrap();
    let mode = std::fs::metadata(&dir).unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0, "state directory is readable by others");
}

#[cfg(unix)]
#[test]
fn a_created_file_is_owner_only() {
    use std::io::Write as _;
    use std::os::unix::fs::PermissionsExt as _;

    let dir = scratch("file");
    create_private_dir(&dir).unwrap();
    let path = dir.join("record");
    let mut file = open_private(&path, true).unwrap();
    file.write_all(b"x\n").unwrap();
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0, "state file is readable by others");
}

#[test]
fn an_atomic_replacement_leaves_no_temporary_behind_and_keeps_the_mode() {
    let dir = scratch("atomic");
    create_private_dir(&dir).unwrap();
    let path = dir.join("ring.jsonl");
    replace_private(&path, b"one\n").unwrap();
    replace_atomically(&path, b"two\n", None).unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "two\n");
    // `None` keeps what the file had, which the first call made 0600.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "the replacement widened the file");
    }
    // Nothing but the file itself: a temporary left in the directory would
    // be read as a host's ring by anything that globs.
    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, vec!["ring.jsonl".to_owned()], "{names:?}");
}

#[test]
fn an_atomic_replacement_of_a_missing_file_creates_it_owner_only() {
    let dir = scratch("atomic-new");
    create_private_dir(&dir).unwrap();
    let path = dir.join("summary.json");
    replace_atomically(&path, b"{}", None).unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "{}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "a new state file is readable by others");
    }
}

#[cfg(unix)]
#[test]
fn a_failed_atomic_rename_keeps_the_destination_and_cleans_our_temp() {
    let dir = scratch("atomic-rename-failure");
    create_private_dir(&dir).unwrap();
    let path = dir.join("destination");
    std::fs::create_dir(&path).unwrap();

    let error = replace_atomically(&path, b"replacement", None).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::IsADirectory);
    assert!(path.is_dir(), "failed publication removed the destination");
    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "owned temporary leaked: {leftovers:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn replacing_truncates_and_appending_does_not() {
    use std::io::Write as _;

    let dir = scratch("modes");
    create_private_dir(&dir).unwrap();
    let path = dir.join("record");
    open_private(&path, true)
        .unwrap()
        .write_all(b"one")
        .unwrap();
    open_private(&path, true)
        .unwrap()
        .write_all(b"two")
        .unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "onetwo");
    open_private(&path, false)
        .unwrap()
        .write_all(b"three")
        .unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "three");
}
