//! Fixtures shared by every spacedeck test suite.
//!
//! Four things the suites used to rebuild by hand, each slightly differently:
//!
//! - [`scratch_root`] and [`scratch`]: where test scratch lives. The root is
//!   the process's temporary directory, refused when it is relative or inside
//!   the repository's tracked tree: a `TMPDIR` pointing into a crate once
//!   committed 27 scratch roots, one carrying the operator's real audit
//!   identity.
//! - [`PrivateEnv`]: a child environment in which `HOME`, `TMPDIR` and every
//!   XDG directory is a private mode-0700 directory, so a code path that
//!   consults an inherited root cannot reach the operator's.
//! - [`Sentinels`]: byte snapshots of the state files a refused or read-only
//!   operation must leave alone, and [`assert_audited`], the
//!   proof that a redirected run wrote its state where it was sent.
//! - [`process_gone`] and [`ProcStat`]: one reading of a `/proc` scan. Three
//!   suites each parsed `stat` themselves, and each failed on a process
//!   that went away or was being reaped mid-scan.
//!
//! Test code: a failure here is a broken fixture, and panicking with the
//! reason is how a fixture reports it.

#![allow(clippy::panic, clippy::expect_used)]

use std::ffi::{OsStr, OsString};
#[cfg(unix)]
use std::fs::Permissions;
use std::io::ErrorKind;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{env, fs, io, process, str, thread};

/// The state files spacedeck writes under `$XDG_STATE_HOME/spacedeck`: the
/// audit log, the read-path counter and the ledger.
pub const STATE_FILES: [&str; 3] = ["audit.jsonl", "usage.tsv", "ledger.jsonl"];

/// Each variable [`PrivateEnv`] sets, with the subdirectory of its root that
/// the variable names.
pub const PRIVATE_VARS: [(&str, &str); 9] = [
    ("HOME", "home"),
    ("TMPDIR", "tmp"),
    ("XDG_CONFIG_HOME", "config"),
    ("XDG_CONFIG_DIRS", "config-dirs"),
    ("XDG_CACHE_HOME", "cache"),
    ("XDG_DATA_HOME", "data"),
    ("XDG_DATA_DIRS", "data-dirs"),
    ("XDG_STATE_HOME", "state"),
    ("XDG_RUNTIME_DIR", "runtime"),
];

static SCRATCH_NEXT: AtomicU64 = AtomicU64::new(0);

/// The repository this crate was built in: two levels above its manifest.
fn workspace_root() -> PathBuf {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest
        .ancestors()
        .nth(2)
        .map_or_else(|| manifest.to_path_buf(), Path::to_path_buf)
}

/// Whether `root` may hold test scratch: absolute, and outside `workspace`
/// unless under its ignored `target/` directory.
fn check_root(root: &Path, workspace: &Path) -> Result<(), String> {
    if !root.is_absolute() {
        return Err(format!(
            "the temporary directory {} is relative; set TMPDIR to an absolute \
             directory outside the repository",
            root.display()
        ));
    }
    let resolve = |path: &Path| path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let (root, workspace) = (resolve(root), resolve(workspace));
    if root.starts_with(&workspace) && !root.starts_with(workspace.join("target")) {
        return Err(format!(
            "the temporary directory {} is inside the repository {}; test scratch \
             would land in the tracked tree. Set TMPDIR outside it",
            root.display(),
            workspace.display()
        ));
    }
    Ok(())
}

/// The directory every test scratch path lives under: the process's
/// temporary directory, checked once.
///
/// A drop-in for `std::env::temp_dir()` in tests.
///
/// # Panics
///
/// When the temporary directory is relative, or inside the repository other
/// than under `target/`.
#[must_use]
pub fn scratch_root() -> PathBuf {
    static ROOT: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    match ROOT.get_or_init(|| {
        let root = env::temp_dir();
        check_root(&root, &workspace_root()).map(|()| root)
    }) {
        Ok(root) => root.clone(),
        Err(reason) => panic!("{reason}"),
    }
}

/// Creates `dir` and its parents, and makes `dir` private to its owner.
fn create_private(dir: &Path) {
    fs::create_dir_all(dir)
        .unwrap_or_else(|error| panic!("cannot create {}: {error}", dir.display()));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, Permissions::from_mode(0o700))
            .unwrap_or_else(|error| panic!("cannot restrict {}: {error}", dir.display()));
    }
}

/// A fresh, empty, owner-only directory under [`scratch_root`], named
/// `spacedeck-<label>-<pid>-<n>` with `n` counting calls in this process, so
/// concurrent tests never share one.
///
/// The caller removes it; a failing test may leave it for inspection.
///
/// # Panics
///
/// When `label` is empty, `.` or `..`, contains a path separator, [`scratch_root`]
/// refuses the temporary directory, or a stale directory cannot be removed or
/// the new directory cannot be created.
#[must_use]
pub fn scratch(label: &str) -> PathBuf {
    assert!(
        !label.is_empty()
            && label != "."
            && label != ".."
            && !label.bytes().any(|byte| matches!(byte, b'/' | b'\\')),
        "scratch label must be a non-empty path component: {label:?}"
    );

    let n = SCRATCH_NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = scratch_root().join(format!("spacedeck-{label}-{}-{n}", process::id()));
    match fs::remove_dir_all(&dir) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => panic!(
            "cannot clear stale scratch directory {}: {error}",
            dir.display()
        ),
    }
    create_private(&dir);
    dir
}

/// The exit status of a [`sh_wait_for`] loop whose owner died.
pub const OWNER_GONE_EXIT: i32 = 97;

/// A POSIX shell loop that waits for `quoted_path` to exist, and exits
/// [`OWNER_GONE_EXIT`] once process `owner` is gone.
///
/// A fixture shell that waits on a marker file is released by the test that
/// spawned it. Without the fence, a test process that is killed first (a
/// timeout, an aborted run) leaves the shell polling forever. `quoted_path`
/// must already be quoted for the shell; `owner` is usually
/// [`std::process::id`].
#[must_use]
pub fn sh_wait_for(quoted_path: &str, owner: u32) -> String {
    format!(
        "while [ ! -e {quoted_path} ]; do kill -0 {owner} 2>/dev/null || exit {OWNER_GONE_EXIT}; sleep 0.01; done"
    )
}

/// The coverage profile path of this test process, for a child whose
/// environment is cleared: `.env_clear().envs(coverage_profile())`.
///
/// Under `cargo llvm-cov` the child is instrumented too. Without
/// `LLVM_PROFILE_FILE` it writes `default_*.profraw` into its working
/// directory, the crate, and its coverage is lost. Empty otherwise.
#[must_use]
pub fn coverage_profile() -> Option<(&'static str, OsString)> {
    env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile))
}

/// A [`scratch`] directory that is removed when its test succeeds.
///
/// Dropped while the test is panicking, it stays for inspection, as
/// [`scratch`] documents. Dropped otherwise, it is removed, and a removal
/// that fails panics: a fixture that cannot clean up is a failure to report,
/// not a tree to leave behind quietly.
#[derive(Debug)]
pub struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
    /// A fresh directory, as [`scratch`] makes it.
    ///
    /// # Panics
    ///
    /// When [`scratch`] does.
    #[must_use]
    pub fn new(label: &str) -> Self {
        Self {
            path: scratch(label),
        }
    }

    /// The directory.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Deref for ScratchDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<Path> for ScratchDir {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<OsStr> for ScratchDir {
    fn as_ref(&self) -> &OsStr {
        self.path.as_os_str()
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        if thread::panicking() {
            return;
        }
        match fs::remove_dir_all(&self.path) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => panic!(
                "cannot remove scratch directory {}: {error}",
                self.path.display()
            ),
        }
        assert!(
            !self.path.exists(),
            "scratch directory {} survived its removal",
            self.path.display()
        );
    }
}

/// A private environment for a child process, rooted in one [`scratch`]
/// directory with one owner-only subdirectory per [`PRIVATE_VARS`] entry.
#[derive(Debug)]
pub struct PrivateEnv {
    root: PathBuf,
}

impl PrivateEnv {
    /// Creates the root and every subdirectory.
    ///
    /// # Panics
    ///
    /// When [`scratch`] does.
    #[must_use]
    pub fn new(label: &str) -> Self {
        let root = scratch(label);
        for (_, sub) in PRIVATE_VARS {
            create_private(&root.join(sub));
        }
        Self { root }
    }

    /// The directory holding every private root.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The private value of `var`, one of [`PRIVATE_VARS`].
    ///
    /// # Panics
    ///
    /// When `var` is not one of them.
    #[must_use]
    pub fn path(&self, var: &str) -> PathBuf {
        let Some((_, sub)) = PRIVATE_VARS.iter().find(|(name, _)| *name == var) else {
            panic!("{var} is not a private variable");
        };
        self.root.join(sub)
    }

    /// `$HOME`.
    #[must_use]
    pub fn home(&self) -> PathBuf {
        self.path("HOME")
    }

    /// `$TMPDIR`.
    #[must_use]
    pub fn tmp(&self) -> PathBuf {
        self.path("TMPDIR")
    }

    /// `$XDG_CONFIG_HOME`.
    #[must_use]
    pub fn config_home(&self) -> PathBuf {
        self.path("XDG_CONFIG_HOME")
    }

    /// `$XDG_STATE_HOME`, where spacedeck's audit log, counter, ledger and
    /// plan store live.
    #[must_use]
    pub fn state_home(&self) -> PathBuf {
        self.path("XDG_STATE_HOME")
    }

    /// Every private variable with its value, in [`PRIVATE_VARS`] order.
    pub fn vars(&self) -> impl Iterator<Item = (&'static str, PathBuf)> + '_ {
        PRIVATE_VARS
            .iter()
            .map(|(name, sub)| (*name, self.root.join(sub)))
    }

    /// Sets every private variable on `command` and removes
    /// `SPACEDECK_CONFIG`, so nothing inherited names a configuration; a
    /// test that wants one sets it afterwards.
    pub fn apply<'c>(&self, command: &'c mut Command) -> &'c mut Command {
        for (name, value) in self.vars() {
            command.env(name, value);
        }
        command.env_remove("SPACEDECK_CONFIG")
    }

    /// A snapshot of the spacedeck state files under this environment's
    /// state home.
    #[must_use]
    pub fn sentinels(&self) -> Sentinels {
        Sentinels::capture(&self.state_home())
    }
}

/// Byte snapshots of spacedeck's [`STATE_FILES`] (and whether each existed)
/// under one or more state homes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sentinels {
    files: Vec<(PathBuf, Option<Vec<u8>>)>,
}

impl Sentinels {
    /// Snapshots the state files under `state_home/spacedeck`.
    ///
    /// # Panics
    ///
    /// When a file exists but cannot be read.
    #[must_use]
    pub fn capture(state_home: &Path) -> Self {
        Self::capture_all(&[state_home.to_path_buf()])
    }

    /// Snapshots the running account's real state, under `$XDG_STATE_HOME`
    /// and `$HOME/.local/state`. Only for opt-in live checks: anyone using
    /// the CLI on the same account changes these files.
    ///
    /// # Panics
    ///
    /// When a file exists but cannot be read.
    #[must_use]
    pub fn capture_operator() -> Self {
        let mut bases = Vec::new();
        if let Some(path) = env::var_os("XDG_STATE_HOME") {
            bases.push(PathBuf::from(path));
        }
        if let Some(home) = env::var_os("HOME") {
            bases.push(PathBuf::from(home).join(".local/state"));
        }
        bases.sort();
        bases.dedup();
        Self::capture_all(&bases)
    }

    fn capture_all(bases: &[PathBuf]) -> Self {
        let files = STATE_FILES
            .iter()
            .flat_map(|name| {
                bases
                    .iter()
                    .map(move |base| base.join("spacedeck").join(name))
            })
            .map(|path| {
                let bytes = read(&path);
                (path, bytes)
            })
            .collect();
        Self { files }
    }

    /// The files whose bytes changed, or that appeared or vanished, since
    /// the snapshot.
    ///
    /// # Panics
    ///
    /// When a file exists but cannot be read.
    #[must_use]
    pub fn changed(&self) -> Vec<PathBuf> {
        self.files
            .iter()
            .filter(|(path, before)| read(path) != *before)
            .map(|(path, _)| path.clone())
            .collect()
    }

    /// The files that vanished or whose earlier bytes changed since the
    /// snapshot. A file that only grew, or that did not exist and now does,
    /// is not listed: that is another session on the account appending its
    /// own records.
    ///
    /// # Panics
    ///
    /// When a file exists but cannot be read.
    #[must_use]
    pub fn rewritten(&self) -> Vec<PathBuf> {
        self.files
            .iter()
            .filter(|(path, before)| match (before, read(path)) {
                (None, _) => false,
                (Some(_), None) => true,
                (Some(before), Some(now)) => !now.starts_with(before),
            })
            .map(|(path, _)| path.clone())
            .collect()
    }

    /// Asserts that every snapshotted file still begins with the bytes it
    /// had. For the account's live state, where [`Self::assert_unchanged`]
    /// fails whenever anyone else uses the CLI meanwhile.
    ///
    /// # Panics
    ///
    /// Naming every file that vanished or was rewritten.
    pub fn assert_only_appended(&self) {
        let rewritten = self.rewritten();
        assert!(
            rewritten.is_empty(),
            "state files rewritten or removed: {}",
            rewritten
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }

    /// Asserts that no snapshotted file changed.
    ///
    /// # Panics
    ///
    /// Naming every file that changed.
    pub fn assert_unchanged(&self) {
        let changed = self.changed();
        assert!(
            changed.is_empty(),
            "state files changed: {}",
            changed
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
}

/// Asserts that spacedeck wrote at least one audit record under
/// `state_home/spacedeck`.
///
/// The positive half of a redirection check: [`Sentinels`] watching
/// the private `HOME`'s default state location proves nothing landed there,
/// and a record here proves the binary resolved its state root from the
/// private `XDG_STATE_HOME` rather than writing nowhere.
///
/// # Panics
///
/// Naming the path, when the audit log is absent, unreadable or holds no
/// non-empty line.
pub fn assert_audited(state_home: &Path) {
    let path = state_home.join("spacedeck").join("audit.jsonl");
    let Some(log) = read(&path) else {
        panic!("no audit log at {}", path.display());
    };
    assert!(
        log.split(|byte| *byte == b'\n')
            .any(|line| !line.trim_ascii().is_empty()),
        "audit log {} holds no record",
        path.display()
    );
}

/// Whether a `/proc/<pid>` read failed because the process went away. One
/// that exits between the open and the read fails with `ESRCH`, which is not
/// `NotFound`; a scan over every process on a busy machine meets that often
/// enough to fail a quiescence check that has just passed.
#[must_use]
pub fn process_gone(error: &io::Error) -> bool {
    const ESRCH: i32 = 3;
    error.kind() == ErrorKind::NotFound || error.raw_os_error() == Some(ESRCH)
}

/// A process's run state and process group, from its `/proc/<pid>/stat`
/// line: the one parser every `/proc` scan in the suites shares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcStat {
    /// The one-letter run state: `R`, `S`, `Z` (zombie), `X` (dead) and so on.
    pub state: u8,
    /// The process group, or `None` once the process has none. The kernel's
    /// field is a signed `pid_t`, and a process past its signal teardown
    /// (state `X`, being reaped) reports -1: three scans that parsed a `u32`
    /// took that line for a malformed one and failed when they met a process
    /// at the moment it was reaped.
    pub process_group: Option<u32>,
}

impl ProcStat {
    /// Parses one `stat` line, or `None` when it is not one: the state, the
    /// parent and the process group follow the command name.
    #[must_use]
    pub fn parse(stat: &[u8]) -> Option<Self> {
        let mut fields = fields_after_command(stat)?;
        let [state] = fields.next()? else {
            return None;
        };
        let _parent = fields.next()?;
        Some(Self {
            state: *state,
            process_group: u32::try_from(pid_field(fields.next()?)?).ok(),
        })
    }
}

/// The fields of a `stat` line after `comm`, which is parenthesized but may
/// itself hold `)` or non-UTF-8 bytes, so the line splits at its last `)`.
fn fields_after_command(stat: &[u8]) -> Option<impl Iterator<Item = &[u8]>> {
    let command_end = stat.iter().rposition(|byte| *byte == b')')?;
    let fields = stat.get(command_end + 1..)?;
    if fields.first() != Some(&b' ') {
        return None;
    }
    Some(
        fields
            .split(u8::is_ascii_whitespace)
            .filter(|field| !field.is_empty()),
    )
}

/// A `stat` field that holds a `pid_t`, which is signed.
fn pid_field(field: &[u8]) -> Option<i32> {
    str::from_utf8(field).ok()?.parse().ok()
}

fn read(path: &Path) -> Option<Vec<u8>> {
    match fs::read(path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => panic!("cannot read state sentinel {}: {error}", path.display()),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use std::fs::File;
    #[cfg(unix)]
    use std::fs::Permissions;
    #[cfg(target_os = "linux")]
    use std::io;
    #[cfg(target_os = "linux")]
    use std::io::ErrorKind;
    use std::panic::UnwindSafe;
    #[cfg(unix)]
    use std::process::Child;
    #[cfg(unix)]
    use std::time::Duration;
    use std::{env, fs, panic, process, thread};

    #[cfg(unix)]
    #[test]
    fn a_shell_wait_ends_when_its_file_appears_or_its_owner_dies() {
        let dir = ScratchDir::new("sh-wait");
        let marker = dir.join("marker");
        let quoted = format!("'{}'", marker.display());
        let run = |owner: u32| {
            Command::new("sh")
                .args(["-c", &format!("{}\nexit 0\n", sh_wait_for(&quoted, owner))])
                .spawn()
                .unwrap()
        };
        let finish = |mut child: Child| {
            for _ in 0..500 {
                if let Some(status) = child.try_wait().unwrap() {
                    return status.code();
                }
                thread::sleep(Duration::from_millis(10));
            }
            let _ = child.kill();
            let _ = child.wait();
            panic!("the wait outlived its bound");
        };

        // An owner that has exited and been reaped: nobody will ever write
        // the marker, so the loop gives up instead of polling forever.
        let mut gone = Command::new("true").spawn().unwrap();
        let owner = gone.id();
        gone.wait().unwrap();
        assert_eq!(finish(run(owner)), Some(OWNER_GONE_EXIT));

        // A living owner: the loop waits, and ends when the marker appears.
        let mut waiting = run(process::id());
        thread::sleep(Duration::from_millis(50));
        assert!(waiting.try_wait().unwrap().is_none(), "it waits");
        fs::write(&marker, b"").unwrap();
        assert_eq!(finish(waiting), Some(0));
    }

    #[test]
    fn a_scratch_dir_goes_with_a_passing_test_and_stays_after_a_failing_one() {
        let passed = ScratchDir::new("guard-pass");
        let path = passed.path().to_path_buf();
        fs::create_dir(passed.join("nested")).unwrap();
        fs::write(passed.join("nested").join("file"), b"x").unwrap();
        drop(passed);
        assert!(!path.exists(), "{}", path.display());

        // Removed by the test itself already: nothing left to do.
        let gone = ScratchDir::new("guard-gone");
        fs::remove_dir_all(gone.path()).unwrap();
        drop(gone);

        let kept = thread::spawn(|| {
            let failed = ScratchDir::new("guard-fail");
            let path = failed.path().to_path_buf();
            fs::write(failed.join("evidence"), b"x").unwrap();
            panic::resume_unwind(Box::new(path));
        })
        .join()
        .expect_err("the fixture's test failed");
        let kept = kept.downcast::<PathBuf>().unwrap();
        assert!(kept.join("evidence").is_file(), "{}", kept.display());
        fs::remove_dir_all(&*kept).unwrap();
    }

    /// The race a `/proc` scan meets: the stat file opened while the process
    /// lived, then read after it was reaped.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_stat_read_of_a_reaped_process_is_gone() {
        use std::io::Read;

        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let mut stat = File::open(format!("/proc/{}/stat", child.id())).unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
        let error = stat.read_to_end(&mut Vec::new()).unwrap_err();
        assert_ne!(error.kind(), ErrorKind::NotFound, "{error}");
        assert!(process_gone(&error), "{error}");
        assert!(process_gone(&io::Error::from(ErrorKind::NotFound)));
        assert!(!process_gone(&io::Error::from(ErrorKind::PermissionDenied)));
    }

    #[test]
    fn a_stat_line_gives_its_state_and_process_group() {
        let stat = b"41 (name ) with non-utf8 \xff ) S 17 41 17 0 0 0";
        assert_eq!(
            ProcStat::parse(stat),
            Some(ProcStat {
                state: b'S',
                process_group: Some(41),
            })
        );
        // Read from a runner container (queue7, 2026-10-31): a process being
        // reaped reports parent 0 and process group -1.
        let dead = b"12727 (zellij) X 0 -1 -1 0 -1 4227084 75 197 0 0 0 0 0 0 20 0 0 0 1024439382 0 0 0 0 0 0 0 0 0 0 0 0 1 0 0 17 1 0 0 0 0 0 0 0 0 0 0 0 0 0\n";
        assert_eq!(
            ProcStat::parse(dead),
            Some(ProcStat {
                state: b'X',
                process_group: None,
            })
        );
        // A group outside the reader's PID namespace is 0, still a group.
        assert_eq!(
            ProcStat::parse(b"7 (sh) S 0 0 0").map(|stat| stat.process_group),
            Some(Some(0))
        );
    }

    #[test]
    fn a_line_that_is_not_a_stat_line_is_refused() {
        for line in [
            &b""[..],
            b"41 (unfinished\xff)",
            b"41 (sh)S 1 41",
            b"41 (sh) SS 1 41",
            b"41 (sh) S 1",
            b"41 (sh) S 1 group",
        ] {
            assert_eq!(
                ProcStat::parse(line),
                None,
                "{}",
                String::from_utf8_lossy(line)
            );
        }
    }

    #[test]
    fn a_relative_or_in_tree_temporary_directory_is_refused() {
        let workspace = workspace_root();
        assert!(check_root(Path::new("relative/tmp"), &workspace).is_err());
        assert!(check_root(&workspace.join("crates/spacedeck_core"), &workspace).is_err());
        assert!(check_root(&workspace, &workspace).is_err());
        assert!(check_root(&workspace.join("target/tmp"), &workspace).is_ok());
        assert!(check_root(Path::new("/tmp"), &workspace).is_ok());
    }

    #[test]
    fn the_scratch_root_is_outside_the_tracked_tree() {
        let root = scratch_root();
        assert!(check_root(&root, &workspace_root()).is_ok());
    }

    #[test]
    fn scratch_directories_are_fresh_private_and_distinct() {
        let (a, b) = (scratch("support-test"), scratch("support-test"));
        assert_ne!(a, b);
        assert!(a.starts_with(scratch_root()));
        assert!(fs::read_dir(&a).unwrap().next().is_none());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&a).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700);
        }
        let _ = fs::remove_dir_all(a);
        let _ = fs::remove_dir_all(b);
    }

    #[test]
    fn scratch_rejects_path_labels_before_cleanup() {
        if env::var_os("SPACEDECK_SCRATCH_LABEL_CHILD").is_some() {
            // The first malicious label resolves to this sentinel inside the
            // child process's private TMPDIR. It is outside the intended
            // `spacedeck-target` subdirectory, but cannot escape the fixture.
            fs::create_dir(scratch_root().join("spacedeck-target")).unwrap();
            let sentinel = scratch_root().join(format!("sentinel-{}-0", process::id()));
            fs::create_dir(&sentinel).unwrap();
            fs::write(sentinel.join("keep"), b"private fixture sentinel").unwrap();

            #[expect(
                clippy::disallowed_methods,
                reason = "the test asserts that this call panics"
            )]
            let rejected = panic::catch_unwind(|| scratch("target/../sentinel"));
            assert!(rejected.is_err(), "path traversal label must be rejected");
            assert_eq!(
                fs::read(sentinel.join("keep")).unwrap(),
                b"private fixture sentinel",
                "validation must happen before cleanup"
            );

            for label in ["nested/label", "..", "/absolute/path"] {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the test asserts that this call panics"
                )]
                let rejected = panic::catch_unwind(|| scratch(label));
                assert!(rejected.is_err(), "path label {label:?} must be rejected");
            }

            let ordinary = scratch("ordinary-label");
            assert!(ordinary.starts_with(scratch_root()));
            assert!(
                ordinary
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("spacedeck-ordinary-label-")
            );
            let _ = fs::remove_dir_all(ordinary);
            fs::write(scratch_root().join("child-completed"), b"completed").unwrap();
            return;
        }

        let fixture = scratch("scratch-label-validation");
        let status = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::scratch_rejects_path_labels_before_cleanup",
                "--nocapture",
            ])
            .env("SPACEDECK_SCRATCH_LABEL_CHILD", "1")
            .env("TMP", &fixture)
            .env("TEMP", &fixture)
            .env("TMPDIR", &fixture)
            .status()
            .unwrap();
        let completion = fs::read(fixture.join("child-completed")).ok();
        let _ = fs::remove_dir_all(&fixture);
        assert_eq!(completion.as_deref(), Some(&b"completed"[..]));
        assert!(status.success(), "isolated scratch label check failed");
    }

    #[cfg(unix)]
    #[test]
    fn scratch_fails_closed_when_stale_contents_cannot_be_removed() {
        use std::os::unix::fs::PermissionsExt;

        if env::var_os("SPACEDECK_SCRATCH_CLEANUP_CHILD").is_some() {
            let root = scratch_root();

            // Confirm this process cannot remove a directory without search
            // permission. Root and privileged containers can, so that case is
            // reported as an explicit skip rather than a false regression pass.
            let probe = root.join("cleanup-permission-probe");
            let probe_child = probe.join("locked");
            fs::create_dir_all(&probe_child).unwrap();
            fs::set_permissions(&probe_child, Permissions::from_mode(0o0)).unwrap();
            let blocked = fs::remove_dir_all(&probe).is_err();
            if blocked {
                fs::set_permissions(&probe_child, Permissions::from_mode(0o700)).unwrap();
                fs::remove_dir_all(&probe).expect("permission probe cleanup must succeed");
            }
            if !blocked {
                eprintln!(
                    "skipping mode-000 cleanup regression: process can remove protected directory"
                );
                assert!(
                    !probe.exists(),
                    "privileged process must have removed the permission probe"
                );
                fs::write(root.join("cleanup-result"), b"skipped-root").unwrap();
                return;
            }

            let stale = root.join(format!("spacedeck-cleanup-stale-{}-0", process::id()));
            let locked = stale.join("locked");
            fs::create_dir_all(&locked).unwrap();
            fs::write(locked.join("keep"), b"stale contents").unwrap();
            fs::set_permissions(&locked, Permissions::from_mode(0o0)).unwrap();

            #[expect(
                clippy::disallowed_methods,
                reason = "the fixture must clean up even when the checked code panics"
            )]
            let result = panic::catch_unwind(|| scratch("cleanup-stale"));
            fs::set_permissions(&locked, Permissions::from_mode(0o700)).unwrap();
            assert!(
                result.is_err(),
                "scratch must reject failed stale-directory cleanup"
            );
            assert_eq!(
                fs::read(locked.join("keep")).unwrap(),
                b"stale contents",
                "failed cleanup must not return a path that reuses stale contents"
            );
            fs::remove_dir_all(&stale).expect("stale fixture cleanup must succeed");
            fs::write(root.join("cleanup-result"), b"verified").unwrap();
            eprintln!("verified stale scratch cleanup rejection marker");
            return;
        }

        let fixture = scratch("scratch-cleanup-regression");
        let status = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::scratch_fails_closed_when_stale_contents_cannot_be_removed",
                "--nocapture",
            ])
            .env("SPACEDECK_SCRATCH_CLEANUP_CHILD", "1")
            .env("TMP", &fixture)
            .env("TEMP", &fixture)
            .env("TMPDIR", &fixture)
            .status()
            .unwrap();
        let result = fs::read(fixture.join("cleanup-result")).ok();
        fs::remove_dir_all(&fixture).expect("scratch cleanup fixture removal must succeed");
        assert!(status.success(), "isolated scratch cleanup check failed");
        assert!(
            result.as_deref() == Some(&b"verified"[..])
                || result.as_deref() == Some(&b"skipped-root"[..]),
            "child must verify cleanup failure or report the privileged-process skip"
        );
    }

    #[test]
    fn a_private_environment_sets_every_root_and_drops_an_inherited_configuration() {
        let env = PrivateEnv::new("support-env");
        let mut command = Command::new("true");
        command.env("SPACEDECK_CONFIG", "/operator/config.toml");
        env.apply(&mut command);
        let set: Vec<_> = command.get_envs().collect();
        for (name, sub) in PRIVATE_VARS {
            let value = set
                .iter()
                .find(|(key, _)| *key == name)
                .and_then(|(_, value)| *value)
                .unwrap_or_else(|| panic!("{name} not set"));
            assert_eq!(Path::new(value), env.root().join(sub));
            assert!(env.root().join(sub).is_dir(), "{name}");
        }
        assert!(
            set.iter()
                .any(|(key, value)| *key == "SPACEDECK_CONFIG" && value.is_none()),
            "SPACEDECK_CONFIG must be removed"
        );
        let _ = fs::remove_dir_all(env.root());
    }

    fn panic_message(check: impl FnOnce() + UnwindSafe) -> Option<String> {
        #[expect(
            clippy::disallowed_methods,
            reason = "the test asserts that this call panics"
        )]
        let payload = panic::catch_unwind(check).err()?;
        payload.downcast_ref::<String>().cloned().or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
        })
    }

    #[test]
    fn an_absent_audit_log_is_not_evidence() {
        let env = PrivateEnv::new("support-audited");
        let state_home = env.state_home();
        let message =
            panic_message(|| assert_audited(&state_home)).expect("an absent audit log must panic");
        let path = state_home.join("spacedeck/audit.jsonl");
        assert!(message.contains(&path.display().to_string()), "{message}");
        let _ = fs::remove_dir_all(env.root());
    }

    #[test]
    fn an_empty_audit_log_is_not_evidence() {
        let env = PrivateEnv::new("support-audited");
        let state_home = env.state_home();
        let path = state_home.join("spacedeck/audit.jsonl");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        for contents in ["", "\n\n"] {
            fs::write(&path, contents).unwrap();
            let message = panic_message(|| assert_audited(&state_home))
                .unwrap_or_else(|| panic!("audit log {contents:?} must panic"));
            assert!(message.contains(&path.display().to_string()), "{message}");
        }
        let _ = fs::remove_dir_all(env.root());
    }

    #[test]
    fn one_audit_record_is_evidence() {
        let env = PrivateEnv::new("support-audited");
        let state = env.state_home().join("spacedeck");
        fs::create_dir_all(&state).unwrap();
        fs::write(state.join("audit.jsonl"), "{\"action\":\"run\"}\n").unwrap();
        assert_audited(&env.state_home());
        let _ = fs::remove_dir_all(env.root());
    }

    #[test]
    fn sentinels_name_written_created_and_removed_files() {
        let env = PrivateEnv::new("support-sentinels");
        let state = env.state_home().join("spacedeck");
        fs::create_dir_all(&state).unwrap();
        fs::write(state.join("audit.jsonl"), "one\n").unwrap();
        fs::write(state.join("ledger.jsonl"), "kept\n").unwrap();
        let sentinels = env.sentinels();
        sentinels.assert_unchanged();

        fs::write(state.join("audit.jsonl"), "one\ntwo\n").unwrap();
        fs::write(state.join("usage.tsv"), "new\n").unwrap();
        fs::remove_file(state.join("ledger.jsonl")).unwrap();
        assert_eq!(
            sentinels.changed(),
            ["audit.jsonl", "usage.tsv", "ledger.jsonl"].map(|name| state.join(name))
        );
        let _ = fs::remove_dir_all(env.root());
    }

    /// Another session on the account appends records; nothing but an
    /// append, or a file that did not exist yet, is taken for that.
    #[test]
    fn sentinels_tell_an_append_from_a_rewrite() {
        let env = PrivateEnv::new("support-sentinels-append");
        let state = env.state_home().join("spacedeck");
        fs::create_dir_all(&state).unwrap();
        fs::write(state.join("audit.jsonl"), "one\n").unwrap();
        fs::write(state.join("ledger.jsonl"), "kept\n").unwrap();
        let sentinels = env.sentinels();

        fs::write(state.join("audit.jsonl"), "one\ntwo\n").unwrap();
        fs::write(state.join("usage.tsv"), "new\n").unwrap();
        assert_eq!(sentinels.rewritten(), Vec::<PathBuf>::new());
        sentinels.assert_only_appended();

        fs::write(state.join("audit.jsonl"), "ONE\ntwo\n").unwrap();
        assert_eq!(sentinels.rewritten(), [state.join("audit.jsonl")]);
        fs::write(state.join("audit.jsonl"), "on").unwrap();
        assert_eq!(sentinels.rewritten(), [state.join("audit.jsonl")]);
        fs::write(state.join("audit.jsonl"), "one\n").unwrap();
        fs::remove_file(state.join("ledger.jsonl")).unwrap();
        assert_eq!(sentinels.rewritten(), [state.join("ledger.jsonl")]);
        #[expect(
            clippy::disallowed_methods,
            reason = "the test asserts that this call panics"
        )]
        let rejected = panic::catch_unwind(|| sentinels.assert_only_appended());
        assert!(rejected.is_err());
        let _ = fs::remove_dir_all(env.root());
    }
}
