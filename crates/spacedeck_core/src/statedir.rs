//! Creating the client's own state files as privately as the target's.
//!
//! The target-side recipe sets `umask 077` before it writes anything, because a
//! job's environment holds secrets and its logs hold whatever the payload
//! printed. The client writes two things of the same character — the
//! audit log, which records every command run against the fleet, and the plan
//! store, which holds the payload of a mutating call that has not happened yet —
//! and for a long time it wrote both at the ambient umask, which is `0644` on
//! every distribution this runs on.
//!
//! That asymmetry matters precisely where the fleet does. The reference
//! inventory includes shared university login nodes, and the probe has a
//! `home_dev` field because a shared `$HOME` is a case this project already
//! knows it has. On such a machine every other account could read the operator's
//! command history and pending plans.
//!
//! The mode is applied on creation rather than afterwards, so there is no window
//! in which the file exists and is readable.

/// Creates `dir` and every missing parent, owner-only where the platform has
/// the concept.
///
/// # Errors
///
/// Whatever `create_dir_all` returned.
pub fn create_private_dir(dir: &std::path::Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;

        // `recursive` applies the mode to every component this call creates and
        // leaves an existing one alone, which is the behaviour wanted: an
        // operator who deliberately widened a parent keeps their choice.
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(dir)
    }
}

/// Opens `path` for writing, owner-only, creating it if it is not there.
///
/// `append` selects between appending to a log and replacing a record.
///
/// # Errors
///
/// Whatever `OpenOptions::open` returned.
pub fn open_private(path: &std::path::Path, append: bool) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.create(true);
    if append {
        options.append(true);
    } else {
        options.write(true).truncate(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;

        // `mode` applies only when this call creates the file. A file that
        // already exists keeps whatever it had, which is again the operator's
        // choice to have made.
        options.mode(0o600);
    }
    options.open(path)
}

/// Replaces `path`'s whole contents through a temporary file and a rename.
///
/// The direct form — open with `O_TRUNC`, write — has a window in which the
/// file exists and is empty, and a crash, a full disk or a killed process
/// inside that window leaves it that way. For the files this project keeps
/// that is not a small loss: the telemetry ring compacts by rewriting, and
/// `config.toml` *is* the allowlist. A rename within one directory is atomic
/// on every platform this runs on, so a reader sees either the old contents or
/// the new ones and never the gap between them.
///
/// The temporary file is created beside the target, because a rename across
/// filesystems is not a rename; it carries the process id and a counter so two
/// writers do not choose the same name, and it is removed if anything fails.
///
/// `mode` is the permission bits for the new file. `None` means: keep what the
/// existing file had, and fall back to owner-only when there is none — a
/// replacement must not quietly widen a file the operator narrowed, nor narrow
/// one they widened on purpose.
///
/// # Errors
///
/// Whatever the create, write, sync or rename returned.
// Off unix — the browser build is the one that matters here — the permission
// closure is a constant and `File` has no `Drop`, so two lints fire on code
// that is correct on the target it was written for. Neither call is removable:
// the closure carries the unix branch, and the explicit `drop` is what puts the
// close before the rename.
#[cfg_attr(
    not(unix),
    allow(clippy::unnecessary_lazy_evaluations, clippy::drop_non_drop)
)]
pub fn replace_atomically(
    path: &std::path::Path,
    contents: &[u8],
    mode: Option<u32>,
) -> std::io::Result<()> {
    use std::io::Write as _;

    /// So two writers in one process cannot pick the same temporary name.
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    let dir = path.parent().unwrap_or_else(|| std::path::Path::new("."));
    let stem = path.file_name().map_or_else(
        || std::ffi::OsString::from("state"),
        std::ffi::OsStr::to_os_string,
    );
    let unique = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut temp_name = stem;
    temp_name.push(format!(".{}.{unique}.tmp", std::process::id()));
    let temp = dir.join(temp_name);

    #[cfg_attr(not(unix), allow(unused_variables))]
    let bits = mode.unwrap_or_else(|| {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;

            std::fs::metadata(path).map_or(0o600, |m| m.permissions().mode() & 0o777)
        }
        #[cfg(not(unix))]
        {
            0o600
        }
    });

    let result = (|| -> std::io::Result<()> {
        let mut options = std::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;

            options.mode(bits);
        }
        let mut file = options.open(&temp)?;
        file.write_all(contents)?;
        // Before the rename, not after: a rename that lands while the data is
        // still in the page cache can survive a power loss with the name in
        // place and the bytes missing.
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temp, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

/// [`replace_atomically`] with owner-only permissions, for the client's own
/// state files.
///
/// # Errors
///
/// As [`replace_atomically`].
pub fn replace_private(path: &std::path::Path, contents: &[u8]) -> std::io::Result<()> {
    replace_atomically(path, contents, Some(0o600))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("spacedeck-statedir-{}-{name}", std::process::id()));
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
}
