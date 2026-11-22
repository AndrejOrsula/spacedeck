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

use sha2::Sha256;
use std::ffi::{OsStr, OsString};
use std::fmt::{Display, Formatter};
#[cfg(unix)]
use std::fs::DirBuilder;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{BufReader, BufWriter, ErrorKind, Read, Take};
use std::path::{Path, PathBuf};
use std::sync::atomic;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};
use std::{error, fmt, fs, io, process, str, thread};

/// Creates `dir` and every missing parent, owner-only where the platform has
/// the concept.
///
/// # Errors
///
/// Whatever `create_dir_all` returned.
pub fn create_private_dir(dir: &Path) -> io::Result<()> {
    if dir.as_os_str().is_empty() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;

        // `recursive` applies the mode to every component this call creates and
        // leaves an existing one alone, which is the behaviour wanted: an
        // operator who deliberately widened a parent keeps their choice.
        DirBuilder::new().recursive(true).mode(0o700).create(dir)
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
pub const LOCK_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum bytes retained by one local state read.
///
/// State files are operator-owned inputs. A file can therefore be much larger
/// than the size produced by the current writer, and a full-file read must not
/// turn that input into an unbounded allocation. Readers return a typed budget
/// error at this boundary instead of silently dropping old records or
/// shortening a caller's requested result.
pub const MAX_STATE_READ_BYTES: u64 = 8 * 1024 * 1024;

/// The delay between nonblocking lock attempts.
const LOCK_RETRY: Duration = Duration::from_millis(10);

/// The stable sibling used to coordinate access to `path`.
///
/// The lock has its own inode and is never renamed or removed as part of a
/// data-file replacement. Callers therefore keep locking the same object even
/// after [`replace_atomically`] publishes a new data inode.
#[must_use]
pub fn lock_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map_or_else(|| OsString::from("state"), OsStr::to_os_string);
    name.push(".lock");
    path.with_file_name(name)
}

/// Refuses a lock path that is a symlink or not a regular file.
fn refuse_unusable_lock(sibling: &Path) -> io::Result<()> {
    match fs::symlink_metadata(sibling) {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("state lock {} is a symlink", sibling.display()),
        )),
        Ok(metadata) if !metadata.is_file() => {
            let kind = if metadata.is_dir() {
                ErrorKind::IsADirectory
            } else {
                ErrorKind::InvalidInput
            };
            Err(io::Error::new(
                kind,
                format!("state lock {} is not a regular file", sibling.display()),
            ))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Opens or creates the lock file, owner-only where the platform has modes.
fn open_lock_file(sibling: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create(true).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;

        options.mode(0o600);
    }
    options.open(sibling)
}

/// Takes the advisory lock, retrying until [`LOCK_TIMEOUT`] has passed.
fn lock_within_timeout(file: &File, sibling: &Path) -> io::Result<()> {
    let started = Instant::now();
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(TryLockError::WouldBlock) if started.elapsed() < LOCK_TIMEOUT => {
                thread::sleep(LOCK_RETRY);
            }
            Err(TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    ErrorKind::WouldBlock,
                    format!(
                        "state lock {} remained held for {LOCK_TIMEOUT:?}",
                        sibling.display()
                    ),
                ));
            }
            Err(TryLockError::Error(error)) => return Err(error),
        }
    }
}

/// An advisory lock for one state file.
///
/// All cooperating readers and writers use the same sibling lock. The lock
/// file is opened with owner-only permissions and remains in place for the
/// lifetime of the state directory. Acquisition is bounded and nonblocking so
/// a caller cannot wait forever for an unavailable process or filesystem.
#[derive(Debug)]
pub struct StateLock {
    path: PathBuf,
    file: File,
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
    pub fn acquire(path: &Path) -> io::Result<Self> {
        let sibling = lock_path(path);
        if let Some(parent) = sibling.parent() {
            create_private_dir(parent)?;
        }
        refuse_unusable_lock(&sibling)?;
        let file = open_lock_file(&sibling)?;
        lock_within_timeout(&file, &sibling)?;
        Ok(Self {
            path: sibling,
            file,
            released: false,
        })
    }

    /// The sibling lock path.
    #[must_use]
    pub fn path(&self) -> &Path {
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
    pub fn release(mut self) -> io::Result<()> {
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
pub(crate) fn sync_parent_dir(dir: &Path) -> io::Result<()> {
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()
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
    path: PathBuf,
    limit: u64,
    observed: u64,
}

impl StateReadBudgetExceeded {
    /// The file that exceeded the budget.
    #[must_use]
    pub fn path(&self) -> &Path {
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

impl Display for StateReadBudgetExceeded {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "state file {} exceeds the {} byte read budget (observed at least {})",
            self.path.display(),
            self.limit,
            self.observed
        )
    }
}

impl error::Error for StateReadBudgetExceeded {}

/// Whether an I/O result failed because a state-read budget was exceeded.
#[must_use]
pub fn is_read_budget_error(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(<dyn error::Error + Send + Sync + 'static>::is::<StateReadBudgetExceeded>)
}

fn read_budget_error(path: &Path, limit: u64, observed: u64) -> io::Error {
    io::Error::other(StateReadBudgetExceeded {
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
pub fn read_bytes_bounded(path: &Path, max_bytes: u64) -> io::Result<Vec<u8>> {
    use std::io::Read as _;

    let metadata = fs::symlink_metadata(path)?;
    if !metadata.file_type().is_file() {
        let kind = if metadata.is_dir() {
            ErrorKind::IsADirectory
        } else {
            ErrorKind::InvalidInput
        };
        return Err(io::Error::new(
            kind,
            format!("state path {} is not a regular file", path.display()),
        ));
    }
    if metadata.len() > max_bytes {
        return Err(read_budget_error(path, max_bytes, metadata.len()));
    }
    let file = File::open(path)?;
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
pub fn read_to_string_bounded(path: &Path, max_bytes: u64) -> io::Result<String> {
    String::from_utf8(read_bytes_bounded(path, max_bytes)?)
        .map_err(|error| io::Error::new(ErrorKind::InvalidData, error))
}

/// Opens `path` for writing, owner-only, creating it if it is not there.
///
/// `append` selects between appending to a log and replacing a record.
///
/// # Errors
///
/// A non-regular existing state path, or whatever `OpenOptions::open` returned.
pub fn open_private(path: &Path, append: bool) -> io::Result<File> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("state path {} is a symlink", path.display()),
            ));
        }
        Ok(metadata) if !metadata.is_file() => {
            let kind = if metadata.is_dir() {
                ErrorKind::IsADirectory
            } else {
                ErrorKind::InvalidInput
            };
            return Err(io::Error::new(
                kind,
                format!("state path {} is not a regular file", path.display()),
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut options = OpenOptions::new();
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
/// The file is streamed rather than read whole, so a prune is not bound by
/// [`MAX_STATE_READ_BYTES`]: it is the documented way back for a trail that
/// grew past the read budget, and refusing it at that budget left an operator
/// with nothing but a hand edit. Kept lines are staged in a private sibling
/// file and published by rename; only one line is held at a time, and a line
/// longer than the read budget is refused.
///
/// `dry_run` reads and counts and writes nothing, which is what a verb that
/// deletes a trail owes its operator before it does it.
///
/// # Errors
///
/// The read or the replacement, invalid UTF-8, or an over-long line. A file
/// that does not exist is an empty report rather than an error: nothing to
/// prune is not a failure.
pub fn prune_lines(
    path: &Path,
    keep: &dyn Fn(&str) -> Option<bool>,
    dry_run: bool,
) -> io::Result<PruneReport> {
    // The callback is caller-supplied, so it runs outside every lock. A
    // snapshot/recheck closes the gap this creates: the bytes classified are
    // the snapshot's, and if a cooperating writer appended, or another prune
    // replaced the file, before the publish lock, the prune retries against
    // the newer bytes instead of replacing them with the stale kept set.
    const MAX_RETRIES: usize = 4;
    for _ in 0..MAX_RETRIES {
        if let Some(report) = prune_attempt(path, keep, dry_run)? {
            return Ok(report);
        }
    }
    Err(io::Error::new(
        ErrorKind::WouldBlock,
        format!(
            "state file {} changed repeatedly during prune",
            path.display()
        ),
    ))
}

/// One snapshot, classify and publish pass of [`prune_lines`]; `None` when
/// the file changed underneath it and the prune must retry.
fn prune_attempt(
    path: &Path,
    keep: &dyn Fn(&str) -> Option<bool>,
    dry_run: bool,
) -> io::Result<Option<PruneReport>> {
    let Some(before) = locked_snapshot(path)? else {
        return Ok(Some(PruneReport::default()));
    };
    let mut staged = if dry_run {
        None
    } else {
        Some(StagedReplacement::beside(path)?)
    };
    let Some((report, digest)) = classify_stream(path, &before, keep, staged.as_mut())? else {
        return Ok(None);
    };
    let Some(staged) = staged else {
        return Ok(Some(report));
    };
    if report.removed == 0 {
        return Ok(Some(report));
    }
    if publish_if_unchanged(path, &before, digest, staged)? {
        return Ok(Some(report));
    }
    Ok(None)
}

/// The state file's identity read under its lock, or `None` when there is
/// no file.
fn locked_snapshot(path: &Path) -> io::Result<Option<SnapshotIdentity>> {
    let _lock = StateLock::acquire(path)?;
    existing_snapshot(path)
}

/// [`snapshot_identity`], with a missing file as `None`.
fn existing_snapshot(path: &Path) -> io::Result<Option<SnapshotIdentity>> {
    match snapshot_identity(path) {
        Ok(identity) => Ok(Some(identity)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Publishes the staged kept lines under the lock if the file still holds
/// the classified snapshot; `false` when it changed and the prune must retry.
fn publish_if_unchanged(
    path: &Path,
    before: &SnapshotIdentity,
    digest: [u8; 32],
    staged: StagedReplacement,
) -> io::Result<bool> {
    let _lock = StateLock::acquire(path)?;
    let Some(now) = existing_snapshot(path)? else {
        return Ok(false);
    };
    if now != *before || digest_prefix(path, before)? != Some(digest) {
        return Ok(false);
    }
    staged.publish(path)?;
    Ok(true)
}

/// Which file a prune read, and how much of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SnapshotIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    len: u64,
}

impl SnapshotIdentity {
    fn of(metadata: &fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt as _;

        Self {
            #[cfg(unix)]
            dev: metadata.dev(),
            #[cfg(unix)]
            ino: metadata.ino(),
            len: metadata.len(),
        }
    }
}

fn snapshot_identity(path: &Path) -> io::Result<SnapshotIdentity> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.file_type().is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("state path {} is not a regular file", path.display()),
        ));
    }
    Ok(SnapshotIdentity::of(&metadata))
}

/// Opens the snapshot's file, or `None` when the name now holds another one.
fn open_snapshot(path: &Path, snapshot: &SnapshotIdentity) -> io::Result<Option<Take<File>>> {
    use std::io::Read as _;

    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let metadata = file.metadata()?;
    let mut opened = SnapshotIdentity::of(&metadata);
    // Appends only lengthen the file; the snapshot's bytes are its prefix.
    if opened.len < snapshot.len {
        return Ok(None);
    }
    opened.len = snapshot.len;
    if opened != *snapshot {
        return Ok(None);
    }
    Ok(Some(file.take(snapshot.len)))
}

/// Classifies the snapshot's lines, staging the kept ones when asked.
///
/// `None` when the file was replaced or shortened since the snapshot.
fn classify_stream(
    path: &Path,
    snapshot: &SnapshotIdentity,
    keep: &dyn Fn(&str) -> Option<bool>,
    mut staged: Option<&mut StagedReplacement>,
) -> io::Result<Option<(PruneReport, [u8; 32])>> {
    use sha2::Digest as _;
    use std::io::BufRead as _;

    let Some(file) = open_snapshot(path, snapshot)? else {
        return Ok(None);
    };
    let mut reader = BufReader::new(file);
    let mut report = PruneReport {
        bytes_before: snapshot.len,
        ..PruneReport::default()
    };
    let mut digest = sha2::Sha256::new();
    let mut segment = Vec::new();
    loop {
        segment.clear();
        let read = Read::take(&mut reader, MAX_STATE_READ_BYTES.saturating_add(1))
            .read_until(b'\n', &mut segment)?;
        if read == 0 {
            break;
        }
        if segment.len() as u64 > MAX_STATE_READ_BYTES {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "state file {} has a line longer than the {MAX_STATE_READ_BYTES} byte read \
                     budget",
                    path.display()
                ),
            ));
        }
        digest.update(&segment);
        let text = str::from_utf8(&segment)
            .map_err(|error| io::Error::new(ErrorKind::InvalidData, error))?;
        let without_newline = text.strip_suffix('\n').unwrap_or(text);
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
        if let Some(staged) = staged.as_mut() {
            staged.write(&segment)?;
        }
    }
    Ok(Some((report, digest.finalize().into())))
}

/// The digest of the snapshot's bytes as the file holds them now.
fn digest_prefix(path: &Path, snapshot: &SnapshotIdentity) -> io::Result<Option<[u8; 32]>> {
    use sha2::Digest as _;
    use std::io::Read as _;

    let Some(mut file) = open_snapshot(path, snapshot)? else {
        return Ok(None);
    };
    let mut digest = Sha256::new();
    let mut buffer = vec![0_u8; 64 << 10];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(Some(digest.finalize().into()))
}

/// A private sibling that becomes `path` only when published.
///
/// Dropped unpublished, it removes itself: a prune that retried or failed
/// leaves no temporary behind.
struct StagedReplacement {
    temp: PathBuf,
    file: BufWriter<File>,
}

impl StagedReplacement {
    fn beside(path: &Path) -> io::Result<Self> {
        let temp = temporary_path(path);
        #[cfg_attr(not(unix), allow(unused_variables))]
        let bits = existing_mode(path)?;
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;

            options.mode(bits);
        }
        let file = options.open(&temp)?;
        Ok(Self {
            temp,
            file: BufWriter::new(file),
        })
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        use std::io::Write as _;

        self.file.write_all(bytes)
    }

    /// Syncs the staged bytes and renames them over `path`.
    ///
    /// The caller holds `path`'s [`StateLock`], as [`replace_atomically`]'s
    /// callers do; the durability order is the same.
    fn publish(mut self, path: &Path) -> io::Result<()> {
        use std::io::Write as _;

        self.file.flush()?;
        self.file.get_ref().sync_all()?;
        fs::rename(&self.temp, path)?;
        // Renamed: nothing left for `Drop` to remove.
        self.temp = PathBuf::new();
        sync_parent_dir(path.parent().unwrap_or_else(|| Path::new(".")))
    }
}

impl Drop for StagedReplacement {
    fn drop(&mut self) {
        if !self.temp.as_os_str().is_empty() {
            let _ = fs::remove_file(&self.temp);
        }
    }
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
pub fn replace_atomically(path: &Path, contents: &[u8], mode: Option<u32>) -> io::Result<()> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let temp = temporary_path(path);

    #[cfg_attr(not(unix), allow(unused_variables))]
    let bits = match mode {
        Some(bits) => bits,
        None => existing_mode(path)?,
    };

    let mut owns_temp = false;
    let result = write_temp_and_rename(path, dir, &temp, contents, bits, &mut owns_temp);
    if result.is_err() && owns_temp {
        let _ = fs::remove_file(&temp);
    }
    result
}

/// Writes and syncs `contents` to `temp`, renames it over `path` and syncs
/// `dir`; sets `owns_temp` once this call created the temporary.
#[cfg_attr(not(unix), allow(unused_variables, clippy::drop_non_drop))]
fn write_temp_and_rename(
    path: &Path,
    dir: &Path,
    temp: &Path,
    contents: &[u8],
    bits: u32,
    owns_temp: &mut bool,
) -> io::Result<()> {
    use std::io::Write as _;

    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;

        options.mode(bits);
    }
    let mut file = options.open(temp)?;
    *owns_temp = true;
    file.write_all(contents)?;
    // Before the rename, not after: a rename that lands while the data is
    // still in the page cache can survive a power loss with the name in
    // place and the bytes missing.
    file.sync_all()?;
    drop(file);
    fs::rename(temp, path)?;
    // And the directory after it. `sync_all` above makes the *bytes*
    // durable; the rename that gives them their name is a directory
    // modification, and until the directory entry is flushed a crash can
    // leave neither the old name nor the new one. Propagate the error on
    // platforms where directory sync is available instead of claiming a
    // durability guarantee this call did not establish.
    sync_parent_dir(dir)?;
    Ok(())
}

/// [`replace_atomically`] with owner-only permissions, for the client's own
/// state files.
/// Callers must hold [`StateLock::acquire`] for `path`; this is the low-level
/// publication half of a locked read/modify/write transaction.
///
/// # Errors
///
/// As [`replace_atomically`].
pub fn replace_private(path: &Path, contents: &[u8]) -> io::Result<()> {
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
pub fn publish_private_noclobber(path: &Path, contents: &[u8]) -> io::Result<()> {
    use std::io::Write as _;

    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    create_private_dir(dir)?;
    let temp = temporary_path(path);
    let mut owns_temp = false;
    let result = (|| -> io::Result<()> {
        let mut options = OpenOptions::new();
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
        fs::hard_link(&temp, path)?;
        fs::remove_file(&temp)?;
        sync_parent_dir(dir)
    })();
    if result.is_err() && owns_temp {
        let _ = fs::remove_file(&temp);
    }
    result
}

fn existing_mode(path: &Path) -> io::Result<u32> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        match fs::metadata(path) {
            Ok(metadata) => Ok(metadata.permissions().mode() & 0o777),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(0o600),
            Err(error) => Err(error),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(0o600)
    }
}

fn temporary_path(path: &Path) -> PathBuf {
    /// So two writers in one process cannot pick the same temporary name.
    static COUNTER: AtomicU64 = AtomicU64::new(0);

    let stem = path
        .file_name()
        .map_or_else(|| OsString::from("state"), OsStr::to_os_string);
    let unique = COUNTER.fetch_add(1, atomic::Ordering::Relaxed);
    let mut temp_name = stem;
    temp_name.push(format!(".{}.{unique}.tmp", process::id()));
    path.parent()
        .unwrap_or_else(|| Path::new("."))
        .join(temp_name)
}

#[cfg(test)]
mod tests;
