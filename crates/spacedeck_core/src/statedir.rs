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
    if dir.as_os_str().is_empty() {
        return Ok(());
    }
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

/// How long a caller waits for another spacedeck process to release a state
/// lock before the operation fails with [`std::io::ErrorKind::WouldBlock`].
///
/// State access is synchronous and sits on command paths. An unbounded wait
/// would make a dead process, a suspended terminal or a stale network mount
/// indistinguishable from a command that is still working.
pub const LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Maximum bytes retained by one local state read.
///
/// State files are operator-owned inputs. A file can therefore be much larger
/// than the size produced by the current writer, and a full-file read must not
/// turn that input into an unbounded allocation. Readers return a typed budget
/// error at this boundary instead of silently dropping old records or
/// shortening a caller's requested result.
pub const MAX_STATE_READ_BYTES: u64 = 8 * 1024 * 1024;

/// The delay between nonblocking lock attempts.
const LOCK_RETRY: std::time::Duration = std::time::Duration::from_millis(10);

/// The stable sibling used to coordinate access to `path`.
///
/// The lock has its own inode and is never renamed or removed as part of a
/// data-file replacement. Callers therefore keep locking the same object even
/// after [`replace_atomically`] publishes a new data inode.
#[must_use]
pub fn lock_path(path: &std::path::Path) -> std::path::PathBuf {
    let mut name = path.file_name().map_or_else(
        || std::ffi::OsString::from("state"),
        std::ffi::OsStr::to_os_string,
    );
    name.push(".lock");
    path.with_file_name(name)
}

/// An advisory lock for one state file.
///
/// All cooperating readers and writers use the same sibling lock. The lock
/// file is opened with owner-only permissions and remains in place for the
/// lifetime of the state directory. Acquisition is bounded and nonblocking so
/// a caller cannot wait forever for an unavailable process or filesystem.
#[derive(Debug)]
pub struct StateLock {
    path: std::path::PathBuf,
    file: std::fs::File,
    released: bool,
}

impl StateLock {
    /// Acquires the stable sibling lock for `path`.
    ///
    /// The parent directory is created before the lock file is opened. The
    /// data file itself is deliberately not opened here: callers acquire this
    /// lock first, then open or replace the data file while holding it.
    ///
    /// # Errors
    ///
    /// [`std::io::ErrorKind::WouldBlock`] when the lock remains held after
    /// [`LOCK_TIMEOUT`], or the underlying filesystem error.
    pub fn acquire(path: &std::path::Path) -> std::io::Result<Self> {
        let sibling = lock_path(path);
        if let Some(parent) = sibling.parent() {
            create_private_dir(parent)?;
        }
        match std::fs::symlink_metadata(&sibling) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("state lock {} is a symlink", sibling.display()),
                ));
            }
            Ok(metadata) if !metadata.is_file() => {
                let kind = if metadata.is_dir() {
                    std::io::ErrorKind::IsADirectory
                } else {
                    std::io::ErrorKind::InvalidInput
                };
                return Err(std::io::Error::new(
                    kind,
                    format!("state lock {} is not a regular file", sibling.display()),
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let mut options = std::fs::OpenOptions::new();
        options.create(true).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;

            options.mode(0o600);
        }
        let file = options.open(&sibling)?;
        let started = std::time::Instant::now();
        loop {
            match file.try_lock() {
                Ok(()) => {
                    return Ok(Self {
                        path: sibling,
                        file,
                        released: false,
                    });
                }
                Err(std::fs::TryLockError::WouldBlock) if started.elapsed() < LOCK_TIMEOUT => {
                    std::thread::sleep(LOCK_RETRY);
                }
                Err(std::fs::TryLockError::WouldBlock) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        format!(
                            "state lock {} remained held for {LOCK_TIMEOUT:?}",
                            sibling.display()
                        ),
                    ));
                }
                Err(std::fs::TryLockError::Error(error)) => return Err(error),
            }
        }
    }

    /// The sibling lock path.
    #[must_use]
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// Releases this lock and reports an unlock failure.
    ///
    /// Most callers can rely on `Drop`; this method is available to callers
    /// that need to make release failure part of their operation's result.
    /// Calling it more than once is harmless.
    ///
    /// # Errors
    ///
    /// The underlying filesystem unlock operation failed.
    pub fn release(mut self) -> std::io::Result<()> {
        if self.released {
            return Ok(());
        }
        let result = self.file.unlock();
        self.released = true;
        result
    }
}

impl Drop for StateLock {
    fn drop(&mut self) {
        if !self.released {
            // Drop cannot return an error. The explicit `release` method lets
            // durability-sensitive callers report one; this fallback still
            // guarantees every ordinary early-return path unlocks promptly.
            let _ = self.file.unlock();
            self.released = true;
        }
    }
}

/// Flushes a parent directory where the platform exposes directory sync.
///
/// File contents are synced before publication. Unix directory sync is then
/// required for the name change to survive a crash. Other platforms do not
/// expose a portable directory handle through `std`; the file sync remains in
/// force there and this function is the documented platform boundary.
pub(crate) fn sync_parent_dir(dir: &std::path::Path) -> std::io::Result<()> {
    let dir = if dir.as_os_str().is_empty() {
        std::path::Path::new(".")
    } else {
        dir
    };
    #[cfg(unix)]
    {
        std::fs::File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// A state file exceeded the input budget for one read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateReadBudgetExceeded {
    path: std::path::PathBuf,
    limit: u64,
    observed: u64,
}

impl StateReadBudgetExceeded {
    /// The file that exceeded the budget.
    #[must_use]
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// The maximum bytes the read was allowed to retain.
    #[must_use]
    pub const fn limit(&self) -> u64 {
        self.limit
    }

    /// Bytes observed before the read was refused.
    #[must_use]
    pub const fn observed(&self) -> u64 {
        self.observed
    }
}

impl std::fmt::Display for StateReadBudgetExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "state file {} exceeds the {} byte read budget (observed at least {})",
            self.path.display(),
            self.limit,
            self.observed
        )
    }
}

impl std::error::Error for StateReadBudgetExceeded {}

/// Whether an I/O result failed because a state-read budget was exceeded.
#[must_use]
pub fn is_read_budget_error(error: &std::io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(<dyn std::error::Error + Send + Sync + 'static>::is::<StateReadBudgetExceeded>)
}

fn read_budget_error(path: &std::path::Path, limit: u64, observed: u64) -> std::io::Error {
    std::io::Error::other(StateReadBudgetExceeded {
        path: path.to_path_buf(),
        limit,
        observed,
    })
}

/// Reads state bytes with an explicit retained-byte budget.
///
/// The metadata check rejects non-regular files and an already oversized
/// regular file without opening it. The bounded byte read closes the race
/// where an uncooperating writer grows the file after that check. Callers must
/// acquire their state lock before invoking this helper when the read
/// participates in a state transaction.
///
/// # Errors
///
/// The underlying metadata/open/read error, or [`StateReadBudgetExceeded`]
/// when `max_bytes` is exceeded.
pub fn read_bytes_bounded(path: &std::path::Path, max_bytes: u64) -> std::io::Result<Vec<u8>> {
    use std::io::Read as _;

    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.file_type().is_file() {
        let kind = if metadata.is_dir() {
            std::io::ErrorKind::IsADirectory
        } else {
            std::io::ErrorKind::InvalidInput
        };
        return Err(std::io::Error::new(
            kind,
            format!("state path {} is not a regular file", path.display()),
        ));
    }
    if metadata.len() > max_bytes {
        return Err(read_budget_error(path, max_bytes, metadata.len()));
    }
    let file = std::fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max_bytes {
        return Err(read_budget_error(path, max_bytes, bytes.len() as u64));
    }
    Ok(bytes)
}

/// Reads UTF-8 state contents with an explicit retained-byte budget.
///
/// Invalid UTF-8 remains an ordinary `InvalidData` error, while an oversized
/// file is distinguishable through [`is_read_budget_error`].
///
/// # Errors
///
/// The underlying metadata/open/read error, invalid UTF-8, or
/// [`StateReadBudgetExceeded`] when `max_bytes` is exceeded.
pub fn read_to_string_bounded(path: &std::path::Path, max_bytes: u64) -> std::io::Result<String> {
    String::from_utf8(read_bytes_bounded(path, max_bytes)?)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
}

/// Opens `path` for writing, owner-only, creating it if it is not there.
///
/// `append` selects between appending to a log and replacing a record.
///
/// # Errors
///
/// A non-regular existing state path, or whatever `OpenOptions::open` returned.
pub fn open_private(path: &std::path::Path, append: bool) -> std::io::Result<std::fs::File> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("state path {} is a symlink", path.display()),
            ));
        }
        Ok(metadata) if !metadata.is_file() => {
            let kind = if metadata.is_dir() {
                std::io::ErrorKind::IsADirectory
            } else {
                std::io::ErrorKind::InvalidInput
            };
            return Err(std::io::Error::new(
                kind,
                format!("state path {} is not a regular file", path.display()),
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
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

/// What a prune did, or would do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PruneReport {
    /// Lines that were removed, or would be.
    pub removed: usize,
    /// Lines that stay.
    pub kept: usize,
    /// Lines nothing could read, which are kept.
    ///
    /// A line this process cannot parse may be a record a newer release
    /// writes, and deleting it because it was unreadable *here* is the one
    /// outcome a trail must never have.
    pub unreadable: usize,
    /// The file's size before, in bytes.
    pub bytes_before: u64,
}

impl PruneReport {
    /// Whether anything would change.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.removed == 0
    }
}

/// Rewrites a line-oriented state file without the lines `keep` rejects.
///
/// The kept lines are copied **byte for byte** rather than re-serialised: a
/// prune is a deletion of old records, not a rewrite of the ones that stay,
/// and a record whose bytes changed is a record whose signature — or whose
/// reader on a newer release — no longer sees what was written.
///
/// `dry_run` reads and counts and writes nothing, which is what a verb that
/// deletes a trail owes its operator before it does it.
///
/// # Errors
///
/// The read or the replacement. A file that does not exist is an empty
/// report rather than an error: nothing to prune is not a failure.
pub fn prune_lines(
    path: &std::path::Path,
    keep: &dyn Fn(&str) -> Option<bool>,
    dry_run: bool,
) -> std::io::Result<PruneReport> {
    // The callback is caller-supplied, so it runs outside every lock. A
    // bounded snapshot/recheck closes the gap this creates: if a cooperating
    // writer appended between the read and the publish lock, retry against
    // the newer bytes instead of replacing them with the stale kept set.
    const MAX_RETRIES: usize = 4;
    for _ in 0..MAX_RETRIES {
        let text = {
            let _lock = StateLock::acquire(path)?;
            match read_to_string_bounded(path, MAX_STATE_READ_BYTES) {
                Ok(text) => text,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(PruneReport::default());
                }
                Err(e) => return Err(e),
            }
        };
        let (report, kept) = classify_lines(&text, keep);
        if dry_run || report.removed == 0 {
            return Ok(report);
        }

        let _lock = StateLock::acquire(path)?;
        let current = match read_to_string_bounded(path, MAX_STATE_READ_BYTES) {
            Ok(current) => current,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        if current != text {
            continue;
        }
        replace_atomically(path, kept.as_bytes(), None)?;
        return Ok(report);
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::WouldBlock,
        format!(
            "state file {} changed repeatedly during prune",
            path.display()
        ),
    ))
}

fn classify_lines(text: &str, keep: &dyn Fn(&str) -> Option<bool>) -> (PruneReport, String) {
    let mut report = PruneReport {
        bytes_before: text.len() as u64,
        ..PruneReport::default()
    };
    let mut kept = String::with_capacity(text.len());
    for segment in text.split_inclusive('\n') {
        let without_newline = segment.strip_suffix('\n').unwrap_or(segment);
        let line = without_newline
            .strip_suffix('\r')
            .unwrap_or(without_newline);
        if line.trim().is_empty() {
            continue;
        }
        match keep(line) {
            Some(true) => report.kept += 1,
            Some(false) => {
                report.removed += 1;
                continue;
            }
            None => {
                report.unreadable += 1;
                report.kept += 1;
            }
        }
        kept.push_str(segment);
    }
    (report, kept)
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
/// Callers must hold [`StateLock::acquire`] for `path` before invoking this
/// low-level helper. It deliberately does not acquire the lock itself: locking
/// here would deadlock a read/modify/write caller that already holds it, and a
/// lock on the data inode would be replaced along with the data.
///
/// `mode` is the permission bits for the new file. `None` means: keep what the
/// existing file had, and fall back to owner-only when there is none — a
/// replacement must not quietly widen a file the operator narrowed, nor narrow
/// one they widened on purpose.
///
/// # Errors
///
/// Whatever the create, write, sync or rename returned. A directory-sync error
/// is returned after publication; the caller must treat the result as
/// indeterminate and reconcile the file on the next read.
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

    let dir = path.parent().unwrap_or_else(|| std::path::Path::new("."));
    let temp = temporary_path(path);

    #[cfg_attr(not(unix), allow(unused_variables))]
    let bits = match mode {
        Some(bits) => bits,
        None => existing_mode(path)?,
    };

    let mut owns_temp = false;
    let result = (|| -> std::io::Result<()> {
        let mut options = std::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;

            options.mode(bits);
        }
        let mut file = options.open(&temp)?;
        owns_temp = true;
        file.write_all(contents)?;
        // Before the rename, not after: a rename that lands while the data is
        // still in the page cache can survive a power loss with the name in
        // place and the bytes missing.
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temp, path)?;
        // And the directory after it. `sync_all` above makes the *bytes*
        // durable; the rename that gives them their name is a directory
        // modification, and until the directory entry is flushed a crash can
        // leave neither the old name nor the new one. Propagate the error on
        // platforms where directory sync is available instead of claiming a
        // durability guarantee this call did not establish.
        sync_parent_dir(dir)?;
        Ok(())
    })();
    if result.is_err() && owns_temp {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

/// [`replace_atomically`] with owner-only permissions, for the client's own
/// state files.
/// Callers must hold [`StateLock::acquire`] for `path`; this is the low-level
/// publication half of a locked read/modify/write transaction.
///
/// # Errors
///
/// As [`replace_atomically`].
pub fn replace_private(path: &std::path::Path, contents: &[u8]) -> std::io::Result<()> {
    replace_atomically(path, contents, Some(0o600))
}

/// Publishes a new private file without replacing an existing one.
///
/// The contents are written and synced to a unique sibling temporary first.
/// A hard link installs that completed inode at `path` with no-clobber
/// semantics: if another creator won the race, the operation returns
/// [`std::io::ErrorKind::AlreadyExists`] and leaves the winner untouched. The
/// temporary is removed after a successful link. Callers must hold
/// [`StateLock::acquire`] for `path` when this is part of a larger state
/// transaction.
///
/// # Errors
///
/// The underlying create, write, file sync, hard-link, cleanup or directory
/// sync error.
pub fn publish_private_noclobber(path: &std::path::Path, contents: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;

    let dir = path.parent().unwrap_or_else(|| std::path::Path::new("."));
    create_private_dir(dir)?;
    let temp = temporary_path(path);
    let mut owns_temp = false;
    let result = (|| -> std::io::Result<()> {
        let mut options = std::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;

            options.mode(0o600);
        }
        let mut file = options.open(&temp)?;
        owns_temp = true;
        file.write_all(contents)?;
        file.sync_all()?;
        drop(file);
        std::fs::hard_link(&temp, path)?;
        std::fs::remove_file(&temp)?;
        sync_parent_dir(dir)
    })();
    if result.is_err() && owns_temp {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

fn existing_mode(path: &std::path::Path) -> std::io::Result<u32> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        match std::fs::metadata(path) {
            Ok(metadata) => Ok(metadata.permissions().mode() & 0o777),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0o600),
            Err(error) => Err(error),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(0o600)
    }
}

fn temporary_path(path: &std::path::Path) -> std::path::PathBuf {
    /// So two writers in one process cannot pick the same temporary name.
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    let stem = path.file_name().map_or_else(
        || std::ffi::OsString::from("state"),
        std::ffi::OsStr::to_os_string,
    );
    let unique = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut temp_name = stem;
    temp_name.push(format!(".{}.{unique}.tmp", std::process::id()));
    path.parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(temp_name)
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
}
