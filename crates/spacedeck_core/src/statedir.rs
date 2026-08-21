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
