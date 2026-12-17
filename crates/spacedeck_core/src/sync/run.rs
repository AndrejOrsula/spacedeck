use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use futures::stream::StreamExt as _;

use super::{SyncCancellation, SyncError, Transfer};
use crate::{contract, transport};
use futures::stream;
use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::{fs, io};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio::time;
use tokio::time::error::Elapsed;

/// Maximum output retained for either stream of one local process.
pub const OUTPUT_CEILING_BYTES: usize = transport::OUTPUT_CEILING_BYTES;

const OUTPUT_STREAMS_PER_TRANSFER: usize = 2;
const OUTPUT_STREAMS_PER_TRANSFER_WITH_VERIFY: usize = 4;

/// How often a running child is checked between cancellation notifications.
const CHILD_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// How long a reader is allowed to drain after the owned child has exited.
///
/// A direct child can inherit the output descriptors through an ssh or
/// rsync descendant. Such a descriptor may stay open after the direct
/// child is reaped; bounded waiting keeps cancellation from becoming a
/// second unbounded lifetime while still giving ordinary readers time to
/// reach EOF.
const OUTPUT_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

/// How long cancellation waits for the owned child to be reaped.
///
/// A failed kill must not turn cancellation into an unbounded wait. A
/// caller can still observe the typed process error and decide whether a
/// remote reconciliation is needed.
const CHILD_REAP_TIMEOUT: Duration = Duration::from_secs(1);

/// What one transfer did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferOutcome {
    /// Inventory name of the host.
    pub host: String,
    /// `rsync`'s exit code.
    pub exit: i32,
    /// Its stdout, which carries the `--stats` block.
    pub stdout: String,
    /// Its stderr.
    pub stderr: String,
    /// The verify hook's exit code, when the profile has one.
    pub verify_exit: Option<i32>,
    /// Whether either process output or the aggregate result was shortened.
    pub truncated: bool,
}

/// Whether every transfer of a fan-out failed only for a missing source.
#[must_use]
pub fn every_source_absent(outcomes: &[TransferOutcome]) -> bool {
    !outcomes.is_empty() && outcomes.iter().all(TransferOutcome::source_absent)
}

fn has_auth_or_host_key_failure(stderr: &str) -> bool {
    stderr.lines().map(str::trim_start).any(|line| {
        line.contains("Permission denied")
            || line.contains("Host key verification failed")
            || line.contains("REMOTE HOST IDENTIFICATION HAS CHANGED")
            || line.contains("Authentication failed")
            || line.contains("Too many authentication failures")
            || line.contains("No more authentication methods to try")
            || line.contains("Unable to negotiate with ")
            || line.contains("no matching host key type found")
    })
}

fn ssh_unreachable_line(stderr: &str) -> Option<&str> {
    stderr.lines().map(str::trim_start).find(|line| {
        (line.starts_with("ssh:")
            && (line.contains("No route to host")
                || line.contains("Network is unreachable")
                || line.contains("Host is unreachable")
                || line.contains("Host is down")
                || line.contains("Network is down")
                || line.contains("Connection timed out")
                || line.contains("Operation timed out")
                || line.contains("Connection refused")
                || line.contains("Name or service not known")
                || line.contains("Temporary failure in name resolution")
                || line.contains("No address associated with hostname")
                || line.contains("Could not resolve hostname")))
            || line.starts_with("channel 0: open failed: connect failed:")
            || (line.starts_with("kex_exchange_identification:")
                && (line.contains("Connection closed by remote host")
                    || line.contains("Connection reset by peer")
                    || line.contains("Broken pipe")
                    || line.contains("Connection timed out")))
            || (line.starts_with("banner exchange: Connection to ")
                && (line.contains("Broken pipe")
                    || line.contains("Connection reset by peer")
                    || line.contains("Connection timed out")))
            || line.starts_with("Connection closed by UNKNOWN port ")
    })
}

impl TransferOutcome {
    /// Whether the transfer and its verification both succeeded.
    #[must_use]
    pub fn ok(&self) -> bool {
        self.exit == 0 && self.verify_exit.is_none_or(|code| code == 0)
    }

    /// Whether retained output does not contain the complete process
    /// output.
    #[must_use]
    pub fn output_truncated(&self) -> bool {
        self.truncated
    }

    /// Whether the transfer failed only because its source is not there.
    ///
    /// This is the ordinary state of a fleet-wide pull, not a fault: a
    /// profile names `~/ws/project/logs` on six machines and two of them
    /// have not run the workload yet. rsync exits 23 and says so on
    /// stderr, which is indistinguishable at a glance from a real partial
    /// failure — so a person who pulls every day learns that `sync` always
    /// prints an error and stops reading them, which is the failure mode
    /// worth avoiding.
    ///
    /// Deliberately narrow: exit 23 alone is not enough, because 23 also
    /// covers a transfer that genuinely lost files, and neither is the
    /// missing-source message, because one run can report it beside a
    /// real failure. Every rsync diagnostic has to be the missing source
    /// or the exit-23 summary (`only_missing_source_diagnostics`), and
    /// anything else stays a failure. That judgement needs every line, so
    /// output cut at the retention cap is never classified absent: the
    /// line it lost may be the real failure.
    #[must_use]
    pub fn source_absent(&self) -> bool {
        self.exit == 23 && !self.truncated && super::only_missing_source_diagnostics(&self.stderr)
    }

    /// Whether this transfer counts against the fan-out it belongs to.
    ///
    /// A missing source is an idle host unless every host reports it
    /// ([`every_source_absent`]), which is what a mistyped path in the
    /// profile looks like. Every face scores `sync`, `copy` and `fetch`
    /// this way; the host's own row still says nothing was transferred.
    #[must_use]
    pub fn fails_fan_out(&self, every_source_absent: bool) -> bool {
        !self.ok() && (every_source_absent || !self.source_absent())
    }

    /// Whether the transfer failed because the host could not be reached.
    ///
    /// rsync tunnels over ssh and reports the failure as its own: exit 255
    /// and three lines of stack, the first of which is ssh's. Printed raw,
    /// a fleet-wide sync with sixteen machines down says forty-eight lines
    /// about a fact `run` states in one — and the lines that matter, from
    /// the hosts that did answer, scroll away above them.
    ///
    /// Narrow on purpose, like [`source_absent`](Self::source_absent):
    /// exit 255 is rsync's "protocol/other error" and covers more than an
    /// unreachable host, so ssh's own diagnostic has to be present too.
    #[must_use]
    pub fn unreachable(&self) -> bool {
        self.exit == 255
            && !self.truncated
            && !has_auth_or_host_key_failure(&self.stderr)
            && ssh_unreachable_line(&self.stderr).is_some()
    }

    /// The alias OpenSSH could not turn into an address, when that is why
    /// this transfer failed.
    ///
    /// Worth separating from the other unreachable causes because it is the
    /// one that means *the two host tables disagree* rather than *the
    /// machine is off*. `sync` is the only verb that goes through the
    /// system `ssh` (the stated exception), and OpenSSH roots
    /// `~/.ssh/config` at the passwd home while spacedeck roots it at
    /// `$HOME`. Where those differ, a host every other verb reaches is one
    /// `sync` cannot, and ssh's own message names neither cause.
    #[must_use]
    pub fn alias_unresolved(&self) -> Option<&str> {
        const MARK: &str = "Could not resolve hostname ";
        self.stderr
            .lines()
            .map(str::trim_start)
            .filter(|line| line.starts_with("ssh:"))
            .find_map(|line| line.split_once(MARK))
            .map(|(_, rest)| rest.split(':').next().unwrap_or(rest).trim())
            .filter(|alias| !alias.is_empty())
    }

    /// The one-line reason a host was unreachable, without rsync's stack.
    ///
    /// Falls back to the whole of stderr rather than inventing a summary:
    /// an unrecognised failure is better shown in full than paraphrased.
    #[must_use]
    pub fn unreachable_reason(&self) -> String {
        self.stderr
            .lines()
            .map(str::trim_start)
            .find(|line| line.starts_with("ssh:"))
            .or_else(|| ssh_unreachable_line(&self.stderr))
            .map_or_else(
                || self.stderr.trim().to_owned(),
                |line| line.trim_start_matches("ssh:").trim().to_owned(),
            )
    }

    /// The `Number of ... files transferred` line, when `--stats` produced
    /// one.
    ///
    /// Parsed rather than the whole block because the block is twenty lines
    /// and a fleet-wide sync would bury the outcome in them.
    #[must_use]
    pub fn files_transferred(&self) -> Option<u64> {
        self.stdout
            .lines()
            .find(|l| l.starts_with("Number of regular files transferred:"))
            .and_then(|l| l.rsplit(':').next())
            .and_then(|n| n.trim().replace(',', "").parse().ok())
    }
}

/// What one host's dry run says a sync would delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletionPreview {
    /// The paths of rsync's `*deleting` lines, in its order and spelling,
    /// relative to the transfer root. A directory ends in `/`.
    pub deletions: Vec<String>,
    /// Whether the list is known to be complete: rsync exited 0, its output
    /// was not shortened, and its own `Number of deleted files` equals the
    /// number of paths listed. A list that is not exact must not be read as
    /// everything the sync would remove.
    pub exact: bool,
}

/// The prefix of a deletion in `%i %n%L`: `%i` is `*deleting` padded to
/// eleven columns, then the format's own space.
const DELETING_PREFIX: &str = "*deleting   ";

impl TransferOutcome {
    /// Reads the deletions out of a preview transfer's output.
    ///
    /// Meaningful only for a transfer built by
    /// [`super::SyncProfile::preview_for_host`], whose list format this
    /// parses.
    #[must_use]
    pub fn deletion_preview(&self) -> DeletionPreview {
        let deletions: Vec<String> = self
            .stdout
            .lines()
            .filter_map(|line| line.strip_prefix(DELETING_PREFIX))
            .map(str::to_owned)
            .collect();
        // Fail closed: a profile option that hides the list (`--quiet`), an
        // rsync that prints no such line, or a count that does not parse all
        // leave nothing to check the list against.
        let counted = self
            .stdout
            .lines()
            .find_map(|line| line.strip_prefix("Number of deleted files:"))
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|count| count.replace(',', "").parse::<usize>().ok());
        let exact = self.exit == 0 && !self.truncated && counted == Some(deletions.len());
        DeletionPreview { deletions, exact }
    }
}

/// Whether these transfers can safely run at the same time.
///
/// They can when no two of them write to the same place. A push is naturally
/// distinct — each host is its own destination — but a *pull* is only
/// distinct if the profile's `into` carries `{host}`, and nothing requires
/// it to. Without it, ten machines pull into one directory: run serially
/// that is "the last one home wins", which is merely wrong, and run
/// concurrently it is several rsyncs interleaving into the same tree, which
/// is worse. So the profile decides the concurrency rather than a flag.
#[must_use]
pub fn can_run_concurrently(transfers: &[Transfer]) -> bool {
    let mut seen = BTreeSet::new();
    transfers.iter().all(|t| {
        // A remote destination is a path *on that host*, and a push names
        // the same path on every one of them — `to = "@queues:~/ws"` is one
        // string and ten directories. Keying on the path alone called every
        // push a collision and serialised exactly the case this is for.
        let owner = t.destination_is_remote.then_some(t.host.as_str());
        seen.insert((owner, t.destination.as_str()))
    })
}

struct ProcessOutput {
    status: ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    truncated: bool,
}

/// A pull destination and the directories this operation created while
/// preparing it.
///
/// `create_dir_all` does not say which path components it created. That
/// makes a later cleanup either leave parents behind or guess at
/// ownership. Creating one component at a time gives this operation an
/// exact rollback set. A successful `create_dir` is the ownership proof;
/// an `AlreadyExists` result is never added to that set.
struct DestinationGuard {
    created: Vec<CreatedDirectory>,
}

struct CreatedDirectory {
    path: PathBuf,
    #[cfg(unix)]
    identity: DirectoryIdentity,
}

#[cfg(unix)]
#[derive(Clone, Copy, PartialEq, Eq)]
struct DirectoryIdentity {
    device: u64,
    inode: u64,
}

#[cfg(unix)]
fn directory_identity(path: &Path) -> Result<DirectoryIdentity, io::Error> {
    use std::os::unix::fs::MetadataExt as _;

    let metadata = fs::symlink_metadata(path)?;
    Ok(DirectoryIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

impl DestinationGuard {
    fn prepare(path: &Path) -> Result<Self, io::Error> {
        let mut current = PathBuf::new();
        let mut guard = Self {
            created: Vec::new(),
        };
        for component in path.components() {
            current.push(component.as_os_str());
            match fs::create_dir(&current) {
                Ok(()) => {
                    #[cfg(unix)]
                    let identity = directory_identity(&current)?;
                    guard.created.push(CreatedDirectory {
                        path: current.clone(),
                        #[cfg(unix)]
                        identity,
                    });
                }
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                    // `create_dir` is the ownership decision. This check
                    // only validates that a pre-existing component is a
                    // directory; it never turns it into an owned path.
                    if !fs::metadata(&current)?.is_dir() {
                        return Err(io::Error::new(
                            ErrorKind::NotADirectory,
                            format!("{} is not a directory", current.display()),
                        ));
                    }
                }
                Err(error) => return Err(error),
            }
        }
        Ok(guard)
    }

    fn commit(&mut self) {
        self.created.clear();
    }

    fn cleanup(&mut self) {
        for created in self.created.iter().rev() {
            #[cfg(unix)]
            if directory_identity(&created.path).ok() != Some(created.identity) {
                continue;
            }
            // Empty-only removal preserves partial transfers and a path
            // that another operation populated after this one created it.
            let _ = fs::remove_dir(&created.path);
        }
        self.created.clear();
    }
}

impl Drop for DestinationGuard {
    fn drop(&mut self) {
        self.cleanup();
    }
}

/// Starts one local process with pipes owned by this operation.
fn spawn_process(
    argv: &[String],
    cwd: Option<&Path>,
    command: &'static str,
) -> Result<Child, SyncError> {
    let Some(program) = argv.first() else {
        return Err(SyncError::EmptyCommand { command });
    };
    let mut command_line = Command::new(program);
    command_line
        .args(&argv[1..])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // This is only the fallback for an externally aborted future. The
        // cooperative cancellation path below still kills and waits
        // explicitly, because Tokio can only best-effort reap in Drop.
        .kill_on_drop(true);
    if let Some(cwd) = cwd {
        command_line.current_dir(cwd);
    }
    command_line
        .spawn()
        .map_err(|error| SyncError::NotRunnable {
            message: format!("{command}: {error}"),
        })
}

/// Joins bounded stream readers, aborting them if an inherited descriptor
/// stays open after the direct child is gone.
async fn drain_readers(
    stdout: &mut JoinHandle<Result<(Vec<u8>, bool), io::Error>>,
    stderr: &mut JoinHandle<Result<(Vec<u8>, bool), io::Error>>,
    command: &'static str,
) -> Result<(Vec<u8>, Vec<u8>, bool), SyncError> {
    let joined = time::timeout(OUTPUT_DRAIN_TIMEOUT, async {
        tokio::join!((&mut *stdout), (&mut *stderr))
    })
    .await;
    let Ok(joined) = joined else {
        stdout.abort();
        stderr.abort();
        let _ = stdout.await;
        let _ = stderr.await;
        return Ok((Vec::new(), Vec::new(), true));
    };
    let (stdout, stderr) = joined;
    let stdout = stdout.map_err(|error| SyncError::NotRunnable {
        message: format!("{command} stdout reader failed: {error}"),
    })?;
    let stderr = stderr.map_err(|error| SyncError::NotRunnable {
        message: format!("{command} stderr reader failed: {error}"),
    })?;
    let stdout = stdout.map_err(|error| SyncError::NotRunnable {
        message: format!("could not read {command} stdout: {error}"),
    })?;
    let stderr = stderr.map_err(|error| SyncError::NotRunnable {
        message: format!("could not read {command} stderr: {error}"),
    })?;
    Ok((stdout.0, stderr.0, stdout.1 || stderr.1))
}

/// Runs a process while retaining bounded output and owning cancellation.
async fn run_process(
    argv: &[String],
    cwd: Option<&Path>,
    cancellation: &SyncCancellation,
    remote_state_unknown: bool,
    command: &'static str,
    output_ceiling: usize,
) -> Result<ProcessOutput, SyncError> {
    if cancellation.is_cancelled() {
        return Err(SyncError::Cancelled {
            remote_state_unknown: false,
        });
    }
    let mut child = spawn_process(argv, cwd, command)?;
    let stdout = child.stdout.take().ok_or_else(|| SyncError::NotRunnable {
        message: format!("{command} stdout pipe was not available"),
    })?;
    let stderr = child.stderr.take().ok_or_else(|| SyncError::NotRunnable {
        message: format!("{command} stderr pipe was not available"),
    })?;
    // Both streams are consumed independently. Reading one to EOF first
    // can deadlock a child that fills the other pipe, while `output()` also
    // retained both streams without a bound.
    let mut stdout_reader = tokio::spawn(transport::read_bounded(stdout, output_ceiling));
    let mut stderr_reader = tokio::spawn(transport::read_bounded(stderr, output_ceiling));

    let status = wait_for_exit(
        &mut child,
        &mut stdout_reader,
        &mut stderr_reader,
        cancellation,
        remote_state_unknown,
        command,
    )
    .await?;

    let (stdout, stderr, truncated) =
        drain_readers(&mut stdout_reader, &mut stderr_reader, command).await?;
    // Once `try_wait` observed a terminal status, completion owns this
    // transfer. Cancellation can race the reader drain, but it cannot turn
    // a process that already exited into a cancellation after the fact.
    // Cancellation observed before that status takes the branch above.
    Ok(ProcessOutput {
        status,
        stdout,
        stderr,
        truncated,
    })
}

/// Polls the owned child until it exits, or kills and reaps it when
/// cancellation arrives or polling fails.
async fn wait_for_exit(
    child: &mut Child,
    stdout_reader: &mut JoinHandle<Result<(Vec<u8>, bool), io::Error>>,
    stderr_reader: &mut JoinHandle<Result<(Vec<u8>, bool), io::Error>>,
    cancellation: &SyncCancellation,
    remote_state_unknown: bool,
    command: &'static str,
) -> Result<ExitStatus, SyncError> {
    loop {
        if cancellation.is_cancelled() {
            return Err(cancel_child(
                child,
                stdout_reader,
                stderr_reader,
                remote_state_unknown,
                command,
            )
            .await);
        }
        match child.try_wait() {
            Ok(Some(status)) => return Ok(status),
            Ok(None) => {
                tokio::select! {
                    () = cancellation.cancelled() => {}
                    () = time::sleep(CHILD_POLL_INTERVAL) => {}
                }
            }
            Err(error) => {
                let _ = child.start_kill();
                let _ = time::timeout(CHILD_REAP_TIMEOUT, child.wait()).await;
                let _ = drain_readers(stdout_reader, stderr_reader, command).await;
                return Err(SyncError::NotRunnable {
                    message: format!("could not poll {command}: {error}"),
                });
            }
        }
    }
}

/// Kills, reaps and drains a cancelled child, returning the error that
/// cancellation reports.
async fn cancel_child(
    child: &mut Child,
    stdout_reader: &mut JoinHandle<Result<(Vec<u8>, bool), io::Error>>,
    stderr_reader: &mut JoinHandle<Result<(Vec<u8>, bool), io::Error>>,
    remote_state_unknown: bool,
    command: &'static str,
) -> SyncError {
    // `start_kill` is synchronous; the bounded wait below keeps
    // this path finite even when a kill races with natural exit
    // or the operating system refuses the signal.
    let kill_error = child.start_kill().err();
    let wait = time::timeout(CHILD_REAP_TIMEOUT, child.wait()).await;
    let drained = drain_readers(stdout_reader, stderr_reader, command).await;
    if let Some(message) = reap_failure(wait, kill_error, command) {
        return SyncError::NotRunnable { message };
    }
    if let Err(error) = drained {
        return error;
    }
    SyncError::Cancelled {
        remote_state_unknown,
    }
}

/// Why a cancelled child could not be reaped, with any kill failure; `None`
/// when it was.
fn reap_failure(
    wait: Result<io::Result<ExitStatus>, Elapsed>,
    kill_error: Option<io::Error>,
    command: &'static str,
) -> Option<String> {
    let message = match wait {
        Ok(Ok(_)) => return None,
        Ok(Err(error)) => format!("could not reap cancelled {command}: {error}"),
        Err(_) => format!(
            "could not reap cancelled {command} within {} second(s)",
            CHILD_REAP_TIMEOUT.as_secs()
        ),
    };
    Some(match kill_error {
        Some(error) => format!("{message}; could not request kill: {error}"),
        None => message,
    })
}

fn truncate_to(text: &mut String, max_bytes: usize) -> bool {
    let length = contract::utf8_prefix_len(text, max_bytes);
    let truncated = length < text.len();
    text.truncate(length);
    truncated
}

/// Applies the remaining aggregate response budget to one outcome.
fn cap_one_output(outcome: &mut TransferOutcome, remaining: &mut usize) {
    outcome.truncated |= truncate_to(&mut outcome.stdout, *remaining);
    *remaining = remaining.saturating_sub(outcome.stdout.len());
    outcome.truncated |= truncate_to(&mut outcome.stderr, *remaining);
    *remaining = remaining.saturating_sub(outcome.stderr.len());
}

fn decode_output(bytes: Vec<u8>) -> String {
    match String::from_utf8(bytes) {
        Ok(text) => text,
        Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
    }
}

/// Per-stream ceiling used by a bounded fan-out.
///
/// At most four process streams can be live for one transfer: rsync's
/// stdout/stderr and, while verification runs, the verifier's
/// stdout/stderr. `decode_output` moves valid bytes into the outcome
/// without a second allocation, so giving each transfer an equal share
/// bounds completed outcomes plus active readers by the aggregate ceiling,
/// regardless of completion order or configured concurrency.
fn aggregate_stream_ceiling(transfer_count: usize, verify: bool) -> usize {
    let count = transfer_count.max(1);
    let streams = if verify {
        OUTPUT_STREAMS_PER_TRANSFER_WITH_VERIFY
    } else {
        OUTPUT_STREAMS_PER_TRANSFER
    };
    (contract::AGGREGATE_OUTPUT_CEILING_BYTES / count / streams).min(OUTPUT_CEILING_BYTES)
}

/// Runs every transfer, concurrently when that is safe.
///
/// Serially, a fleet-wide sync paid each unreachable host's ssh timeout
/// before starting the next: `sync push-dotfiles --plan` across five hosts,
/// three of them off, took 33.7s to move nothing. Outcomes keep the order
/// of `transfers` either way, so no caller's output changes.
///
/// # Errors
///
/// The first [`SyncError`] any transfer returns.
pub async fn execute_all(
    transfers: &[Transfer],
    verify: &[String],
    concurrency: usize,
) -> Result<Vec<TransferOutcome>, SyncError> {
    let cancellation = SyncCancellation::new();
    execute_all_with_cancel(transfers, verify, concurrency, &cancellation).await
}

/// Runs every transfer with cooperative cancellation.
///
/// # Errors
///
/// Returns the first transfer's [`SyncError`], including cancellation,
/// process-start, output-reader, and local-destination failures.
pub async fn execute_all_with_cancel(
    transfers: &[Transfer],
    verify: &[String],
    concurrency: usize,
    cancellation: &SyncCancellation,
) -> Result<Vec<TransferOutcome>, SyncError> {
    if cancellation.is_cancelled() {
        return Err(SyncError::Cancelled {
            remote_state_unknown: false,
        });
    }
    if !can_run_concurrently(transfers) {
        return execute_serially(transfers, verify, cancellation).await;
    }
    execute_buffered(transfers, verify, concurrency, cancellation).await
}

/// Runs transfers one after another, stopping at the first error.
async fn execute_serially(
    transfers: &[Transfer],
    verify: &[String],
    cancellation: &SyncCancellation,
) -> Result<Vec<TransferOutcome>, SyncError> {
    let mut outcomes = Vec::with_capacity(transfers.len());
    let mut remaining = contract::AGGREGATE_OUTPUT_CEILING_BYTES;
    let output_ceiling = aggregate_stream_ceiling(transfers.len(), !verify.is_empty());
    for transfer in transfers {
        let mut outcome =
            execute_with_cancel_limited(transfer, verify, cancellation, output_ceiling).await?;
        cap_one_output(&mut outcome, &mut remaining);
        outcomes.push(outcome);
    }
    Ok(outcomes)
}

/// Runs transfers concurrently, bounded by `concurrency`, in transfer order.
async fn execute_buffered(
    transfers: &[Transfer],
    verify: &[String],
    concurrency: usize,
    cancellation: &SyncCancellation,
) -> Result<Vec<TransferOutcome>, SyncError> {
    // `buffered` starts at most `concurrency` processes and yields in
    // transfer order. Consuming it incrementally applies the aggregate
    // budget before the next result is retained, instead of collecting an
    // unbounded number of per-host outputs and trimming them afterwards.
    let output_ceiling = aggregate_stream_ceiling(transfers.len(), !verify.is_empty());
    let mut pending = Vec::with_capacity(transfers.len());
    for transfer in transfers {
        pending.push(execute_with_cancel_limited(
            transfer,
            verify,
            cancellation,
            output_ceiling,
        ));
    }
    let mut stream = stream::iter(pending).buffered(concurrency.max(1));
    let mut outcomes = Vec::with_capacity(transfers.len());
    let mut remaining = contract::AGGREGATE_OUTPUT_CEILING_BYTES;
    let mut first_error = None;
    while let Some(result) = stream.next().await {
        match result {
            Ok(mut outcome) => {
                cap_one_output(&mut outcome, &mut remaining);
                outcomes.push(outcome);
            }
            Err(error) => {
                // `buffered` owns other active transfer futures. Request
                // their explicit cleanup, then keep polling the stream so
                // each child is killed, reaped, and drained before this
                // batch returns the first failure.
                if first_error.is_none() {
                    first_error = Some(error);
                    cancellation.cancel();
                }
            }
        }
    }
    first_error.map_or(Ok(outcomes), Err)
}

/// Runs one transfer, and its verify hook if it has one.
///
/// # Errors
///
/// [`SyncError::NotRunnable`] when `rsync` is not on this machine — which is
/// worth naming, because the alternative is a fleet-wide sync that reports
/// every host as failed. [`SyncError::DestinationCreate`] when a local pull
/// destination cannot be prepared before the process starts.
pub async fn execute(transfer: &Transfer, verify: &[String]) -> Result<TransferOutcome, SyncError> {
    let cancellation = SyncCancellation::new();
    execute_with_cancel(transfer, verify, &cancellation).await
}

/// Runs one transfer and its verify hook with cooperative cancellation.
///
/// # Errors
///
/// Returns [`SyncError::Cancelled`] when cancellation is requested, or a
/// process, output-reader, or local-destination error from the transfer.
pub async fn execute_with_cancel(
    transfer: &Transfer,
    verify: &[String],
    cancellation: &SyncCancellation,
) -> Result<TransferOutcome, SyncError> {
    execute_with_cancel_limited(transfer, verify, cancellation, OUTPUT_CEILING_BYTES).await
}

fn prepare_local_destination(
    transfer: &Transfer,
    dry_run: bool,
    local_push: bool,
) -> Result<Option<DestinationGuard>, SyncError> {
    // rsync creates the last component of a destination but not its
    // parents, so a pull into `~/fleet/logs/{host}` fails with a bare
    // "No such file or directory" the first time each host is seen — which
    // is every host, on the first run. `--mkpath` would fix it, but only on
    // rsync 3.2.3 and later; creating the directory here works everywhere
    // and needs no version test. A push's remote root is the operator's own
    // declared destination and is left alone.
    if let Some(local) = &transfer.local {
        super::validate_local_transfer(
            &local.profile,
            &local.sources,
            &transfer.destination,
            local.delete,
        )?;
    }
    if needs_local_destination(transfer, dry_run, local_push) {
        // `std::fs` rather than `tokio::fs`: one `mkdir -p` before spawning a
        // process is not worth a filesystem feature on the tokio dependency.
        let destination_path = if local_push {
            super::local_destination_parent(&transfer.destination)
        } else {
            Path::new(&transfer.destination).to_path_buf()
        };
        return Ok(Some(DestinationGuard::prepare(&destination_path).map_err(
            |error| SyncError::DestinationCreate {
                path: transfer.destination.clone(),
                message: error.to_string(),
            },
        )?));
    }
    Ok(None)
}

/// Whether this transfer's local destination must be created before rsync
/// starts.
fn needs_local_destination(transfer: &Transfer, dry_run: bool, local_push: bool) -> bool {
    let local_parent_guarded = transfer
        .local
        .as_ref()
        .is_some_and(|local| local.parent_guarded);
    !dry_run
        && !transfer.destination_is_remote
        && !transfer.destination.is_empty()
        && (!local_push || transfer.mkpath)
        && !local_parent_guarded
}

async fn execute_with_cancel_limited(
    transfer: &Transfer,
    verify: &[String],
    cancellation: &SyncCancellation,
    output_ceiling: usize,
) -> Result<TransferOutcome, SyncError> {
    if cancellation.is_cancelled() {
        return Err(SyncError::Cancelled {
            remote_state_unknown: false,
        });
    }
    let dry_run = super::is_dry_run(&transfer.argv);
    let local_push = transfer
        .local
        .as_ref()
        .is_some_and(|local| local.direction == super::Direction::Push);
    let mut destination = prepare_local_destination(transfer, dry_run, local_push)?;
    let ProcessOutput {
        status,
        stdout,
        stderr,
        truncated,
    } = run_process(
        &transfer.argv,
        None,
        cancellation,
        true,
        "rsync",
        output_ceiling,
    )
    .await?;

    let mut outcome = TransferOutcome {
        host: transfer.host.clone(),
        exit: status.code().unwrap_or(-1),
        stdout: decode_output(stdout),
        stderr: decode_output(stderr),
        verify_exit: None,
        truncated,
    };

    // A verify hook on a failed transfer would check a tree that is
    // knowingly incomplete, and report a second failure for the same cause.
    if should_verify(transfer, verify, &outcome, dry_run, local_push) {
        run_verify_hook(transfer, verify, cancellation, output_ceiling, &mut outcome).await?;
    }
    if outcome.ok()
        && let Some(destination) = destination.as_mut()
    {
        destination.commit();
    }
    Ok(outcome)
}

/// Whether the verify hook runs after this transfer.
fn should_verify(
    transfer: &Transfer,
    verify: &[String],
    outcome: &TransferOutcome,
    dry_run: bool,
    local_push: bool,
) -> bool {
    !dry_run
        && !verify.is_empty()
        && outcome.exit == 0
        && !transfer.destination_is_remote
        && !local_push
}

/// Runs the verify hook in a pulled destination and records its exit code.
async fn run_verify_hook(
    transfer: &Transfer,
    verify: &[String],
    cancellation: &SyncCancellation,
    output_ceiling: usize,
    outcome: &mut TransferOutcome,
) -> Result<(), SyncError> {
    if cancellation.is_cancelled() {
        return Err(SyncError::Cancelled {
            remote_state_unknown: false,
        });
    }
    match run_process(
        verify,
        Some(Path::new(&transfer.destination)),
        cancellation,
        false,
        "verify",
        output_ceiling,
    )
    .await
    {
        Ok(verified) => {
            outcome.verify_exit = Some(verified.status.code().unwrap_or(-1));
            outcome.truncated |= verified.truncated;
        }
        Err(SyncError::Cancelled {
            remote_state_unknown,
        }) => {
            return Err(SyncError::Cancelled {
                remote_state_unknown,
            });
        }
        Err(_) => outcome.verify_exit = Some(-1),
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
