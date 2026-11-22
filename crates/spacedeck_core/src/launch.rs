//! The target-side scripts that start, observe and stop a job.
//!
//! Everything here is string generation. No host is contacted, nothing is
//! spawned, and the whole module is testable by reading what it produced — which
//! matters, because these few hundred lines of `sh` are where the job engine's
//! correctness actually lives. Every non-obvious line below was a defect first.
//!
//! # The recipe, in one paragraph
//!
//! A launch writes a job directory, an *env payload read from stdin*, and two
//! generated scripts; then it starts the **supervisor** under `setsid` with its
//! standard descriptors detached and returns immediately. The supervisor puts
//! itself in its own session, starts the **payload** in a *second* session, and
//! waits. When the payload ends, the supervisor — which is not in the payload's
//! process group and therefore survives its destruction — writes the terminal
//! status, extracts the result line, and releases the slot leases.
//!
//! # Why two sessions
//!
//! The obvious single-session recipe is wrong. Cancellation escalates to
//! `kill -KILL -<pgid>`, `SIGKILL` cannot be trapped, and a status writer inside
//! that group dies with the payload it was meant to report on. Every escalated
//! cancel and every OOM group-kill would leave the job pinned `running` forever.
//! Splitting the sessions is what makes cancellation survivable by its own
//! bookkeeping.
//!
//! # Why the scripts are files rather than nested `sh -c`
//!
//! The alternative is three levels of quoting inside one command string, where
//! the innermost level carries user-supplied argv. Writing the scripts to the
//! job directory instead means each level is plain text, the payload is
//! inspectable on the target after the fact, and the only quoting that happens
//! is [`crate::render::sh_quote`] over argv elements — solved once, in one
//! place.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use base64::Engine as _;

use crate::job::{JobId, JobMeta, LifecycleJournal, StateRoot};
use crate::manifest::RenderedCommand;
use crate::render::{RenderError, Script};
use crate::run::RunId;
use crate::token::TokenClaim;
use crate::{contract, job, render};
use base64::engine::general_purpose;
use std::collections::BTreeSet;
use std::fmt;
use std::fmt::{Debug, Formatter};

/// The workflow guard is normally an argv wrapper. Launch payloads are
/// persisted as shell scripts, though, so quoting this source inline would
/// expand every single quote in the helper and exceed the command wire
/// ceiling. Store the helper once beside the payload and invoke that file.
const WORKFLOW_TARGET_SOURCE: &str = include_str!("workflow_target.py");
const WORKFLOW_TARGET_RECORD: &str = "<spacedeck-workflow-target.py>";
const WORKFLOW_TARGET_FRAME: &str = "SPACEDECK_WORKFLOW_TARGET_V1";
const WORKFLOW_TARGET_FRAME_END: &str = "SPACEDECK_WORKFLOW_TARGET_END";

/// Default cap on one job's log file, in bytes.
///
/// Unbounded logs fill `$HOME`, which kills the payload *and* the status write
/// *and* every later job on that host — one runaway `print` in a training loop
/// takes down the machine for everyone.
pub const DEFAULT_LOG_CAP_BYTES: u64 = 256 * 1024 * 1024;

/// How much of the log tail is read to find the result line.
const RESULT_TAIL_BYTES: u64 = 64 * 1024;

/// Maximum source bytes read for the diagnostic stderr tail.
const STDERR_TAIL_SOURCE_BYTES: usize = 4097;

/// Maximum UTF-8 bytes retained in the diagnostic stderr tail.
const STDERR_TAIL_OUTPUT_BYTES: usize = 4096;

/// Maximum logical lines retained in the diagnostic stderr tail.
const STDERR_TAIL_MAX_LINES: usize = 20;

/// Base64 output for the bounded stderr source read cannot exceed this size.
const STDERR_TAIL_MAX_ENCODED_BYTES: usize = STDERR_TAIL_SOURCE_BYTES.div_ceil(3) * 4;

/// Maximum candidate records returned by one target-side retention scan.
pub(crate) const MAX_PRUNE_CANDIDATES: usize = 16_384;

/// Maximum selected jobs removed by one target-side retention transaction.
#[cfg(any(feature = "system", test))]
pub(crate) const MAX_PRUNE_BATCH: usize = 128;

/// Retention identity proven by the target-side job record.
#[cfg(any(feature = "system", test))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PruneIdentity {
    /// Exact legacy metadata schema with no run identity.
    Legacy,
    /// Exact coordinated run identity.
    Coordinated(RunId),
    /// Missing, malformed, or contradictory identity evidence.
    Unknown,
}

/// One old, inactive, ended target job considered for retention.
#[cfg(any(feature = "system", test))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PruneCandidate {
    pub(crate) job_id: JobId,
    pub(crate) identity: PruneIdentity,
}

/// How often the supervisor checks log size, in seconds.
const LOG_CHECK_INTERVAL_SECS: u32 = 30;

/// How long `cancel` waits after `SIGTERM` before escalating, in seconds.
pub const DEFAULT_KILL_GRACE_SECS: u32 = 10;

/// Maximum manifest size accepted by the target-side stdin framing protocol.
///
/// This is a protocol bound, not an allocation hint: the client already owns
/// the manifest bytes, and the target refuses a frame whose declared length is
/// larger before creating a replacement file.
pub const MANIFEST_FRAME_CEILING: usize = 16 * 1024 * 1024;

/// Everything needed to render one job's launch.
#[derive(Clone)]
pub struct LaunchSpec {
    /// Where the target keeps its state.
    pub state_root: StateRoot,
    /// The job being launched.
    pub job_id: JobId,
    /// What to run, with every template already resolved.
    pub command: RenderedCommand,
    /// Directory to enter first, if any.
    pub cwd: Option<String>,
    /// The job's environment. Values travel on stdin, never in argv.
    pub env: BTreeMap<String, String>,
    /// The `meta.json` content.
    pub meta: JobMeta,
    /// Whether this host's `setsid` supports `--wait`.
    ///
    /// False selects a different, weaker recipe rather than pretending. A
    /// forking `setsid` makes the supervisor's `wait` return at once, and the
    /// first draft that ignored this recorded `exited:0` milliseconds into
    /// every job — releasing the slot under a live GPU process.
    pub setsid_wait: bool,
    /// The flag this host's `base64` decodes with.
    pub base64_decode_flag: String,
    /// Log size cap in bytes; zero disables the check.
    pub log_cap_bytes: u64,
    /// Optional payload memory limit in bytes.
    pub memory_max_bytes: Option<u64>,
    /// `PATH` the payload runs under, when the inventory sets one.
    ///
    /// Jobs run under `sh -c`, which sources no rc file, so a payload inherits
    /// whatever `PATH` sshd handed the login shell — typically not the one a
    /// person gets interactively. The inventory's `path` key exists for exactly
    /// that and was read by nothing, so a host whose tools live in
    /// `~/.cargo/bin` ran jobs that could not find them.
    pub path: Option<String>,
}

/// Prints the environment's names only: its values take stdin because they
/// may be secrets, and a `{:?}` must not undo that.
impl Debug for LaunchSpec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("LaunchSpec")
            .field("state_root", &self.state_root)
            .field("job_id", &self.job_id)
            .field("command", &self.command)
            .field("cwd", &self.cwd)
            .field("env", &self.env.keys().collect::<Vec<_>>())
            .field("meta", &self.meta)
            .field("setsid_wait", &self.setsid_wait)
            .field("base64_decode_flag", &self.base64_decode_flag)
            .field("log_cap_bytes", &self.log_cap_bytes)
            .field("memory_max_bytes", &self.memory_max_bytes)
            .field("path", &self.path)
            .finish()
    }
}

impl LaunchSpec {
    /// A launch with the defaults, for a host that supports the full recipe.
    #[must_use]
    pub fn new(
        state_root: StateRoot,
        job_id: JobId,
        command: RenderedCommand,
        meta: JobMeta,
    ) -> Self {
        Self {
            state_root,
            job_id,
            command,
            cwd: None,
            env: BTreeMap::new(),
            meta,
            setsid_wait: true,
            base64_decode_flag: "-d".to_owned(),
            log_cap_bytes: DEFAULT_LOG_CAP_BYTES,
            memory_max_bytes: None,
            path: None,
        }
    }

    /// Marks this launch as belonging to a coordinated manifest run.
    #[must_use]
    pub fn with_run_id(mut self, run_id: RunId) -> Self {
        self.meta.set_run_id(run_id);
        self
    }
}

/// A rendered launch: the script to exec, and the bytes to write to its stdin.
#[derive(Clone, PartialEq, Eq)]
pub struct Launch {
    /// The `sh` script. Hand this to [`crate::render::WireCommand`].
    pub script: String,
    /// The environment payload.
    ///
    /// Written to the remote command's standard input and then EOF'd. This is
    /// the channel secrets take: a command string becomes a world-readable
    /// `/proc/<pid>/cmdline` (mode 0444, against 0400 for `environ`), so on a
    /// shared lab host every other user can read it.
    pub stdin: Vec<u8>,
}

/// Prints the stdin payload's length, not its bytes, which carry secrets.
impl Debug for Launch {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Launch")
            .field("script", &self.script)
            .field("stdin_bytes", &self.stdin.len())
            .finish()
    }
}

/// Errors produced while rendering the target-side scripts.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LaunchError {
    /// The command was empty.
    #[error("cannot launch an empty command")]
    EmptyCommand,
    /// The rendered script does not fit in one command-line argument.
    #[error(
        "the rendered launch script encodes to {bytes} bytes and the most one command-line \
         argument carries is {ceiling}; move the payload with a `sync` profile and run it from \
         where it lands"
    )]
    ScriptTooLarge {
        /// How long the base64 encoding of the rendered script is.
        bytes: usize,
        /// The ceiling it passed.
        ceiling: usize,
    },
    /// An environment variable name cannot be exported.
    #[error("environment variable name {name:?} is not a portable POSIX name")]
    InvalidEnvName {
        /// The offending name.
        name: String,
    },
    /// An environment value cannot be represented by the target process.
    #[error("environment variable {name:?} contains NUL and cannot be exported")]
    InvalidEnvValue {
        /// The offending variable name. The value is never included in errors.
        name: String,
    },
    /// The command or its working directory contains a NUL byte.
    ///
    /// The target decodes the launch script in a command substitution, which
    /// drops NUL, so the job would run different text than it was given.
    #[error("the command contains a NUL byte, which the target shell would silently drop")]
    ContainsNul,
    /// The job's own metadata could not be serialised.
    #[error("cannot serialise job metadata: {message}")]
    Metadata {
        /// The serialiser's message.
        message: String,
    },
    /// A generated script would have contained its own here-document
    /// terminator.
    ///
    /// Only reachable from the shell command form, where the user supplies raw
    /// text. Refused rather than escaped: a here-document has no escaping, so
    /// the alternative is a script that silently ends early.
    #[error("the command contains the generated here-document terminator {terminator:?}")]
    TerminatorCollision {
        /// The terminator that appeared in user text.
        terminator: String,
    },
}

impl From<RenderError> for LaunchError {
    fn from(error: RenderError) -> Self {
        match error {
            RenderError::EmptyArgv => Self::EmptyCommand,
            RenderError::InvalidEnvName { name } => Self::InvalidEnvName { name },
            RenderError::InvalidEnvValue { name } => Self::InvalidEnvValue { name },
            RenderError::ContainsNul => Self::ContainsNul,
            RenderError::ScriptTooLarge { bytes, ceiling } => {
                Self::ScriptTooLarge { bytes, ceiling }
            }
        }
    }
}

/// Encodes a job environment as the stdin payload.
///
/// Records are NUL-delimited `NAME=<base64 value>`. The value is encoded
/// because an environment value may legitimately contain newlines — a PEM key
/// is the obvious case, and secrets are exactly what this channel exists for —
/// and the target-side reader is a POSIX `while read` loop, which is
/// line-oriented. Encoding the value makes the two facts compatible without
/// requiring `read -d`, which is a bashism.
///
/// # Errors
///
/// [`LaunchError::InvalidEnvName`] for a name that could not be `export`ed, or
/// [`LaunchError::InvalidEnvValue`] when a value contains NUL.
pub fn env_payload(env: &BTreeMap<String, String>) -> Result<Vec<u8>, LaunchError> {
    let mut out = Vec::new();
    for (name, value) in env {
        if !is_portable_env_name(name) {
            return Err(LaunchError::InvalidEnvName { name: name.clone() });
        }
        if value.contains('\0') {
            return Err(LaunchError::InvalidEnvValue { name: name.clone() });
        }
        out.extend_from_slice(name.as_bytes());
        out.push(b'=');
        out.extend_from_slice(
            general_purpose::STANDARD
                .encode(value.as_bytes())
                .as_bytes(),
        );
        out.push(0);
    }
    Ok(out)
}

fn is_portable_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Renders the launch script and its stdin payload.
///
/// # Errors
///
/// Any [`LaunchError`].
// This function emits one ordered target-side transaction. Its length follows
// the lifecycle stages, so the line-count lint has no useful split here.
#[allow(clippy::too_many_lines)]
pub fn launch(spec: &LaunchSpec) -> Result<Launch, LaunchError> {
    let dir = spec.state_root.job_dir(&spec.job_id);
    let terminator = format!("SPACEDECK_EOF_{}", &spec.job_id.as_str()[3..]);
    let workflow_guard = workflow_guard_args(&spec.command).is_some();
    let env_len = env_payload(&spec.env)?.len();

    let run_identity = run_identity(spec)?;

    let payload = payload_script(spec)?;
    let supervisor = supervisor_script(spec);
    check_heredoc_bodies(&terminator, &payload, &supervisor)?;

    let (meta, cmd_json) = job_records(spec)?;

    let mut s = String::new();
    let _ = writeln!(s, "set -e");
    // Everything a job writes is private by default: the env file holds
    // secrets, and the logs hold whatever the payload printed.
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_STATE={}", render::sh_quote(spec.state_root.path()));
    let _ = writeln!(s, "SD_JOB={}", render::sh_quote(spec.job_id.as_str()));
    let _ = writeln!(s, "SD_DIR={}", render::sh_quote(&dir));
    if spec.memory_max_bytes.is_some() {
        append_memory_limit_probe(&mut s, spec);
    }
    let _ = writeln!(
        s,
        "mkdir -p \"$SD_STATE/jobs\" \"$SD_STATE/{}\"",
        job::ACTIVE_DIR
    );
    // `mkdir -p "$SD_DIR"` after a separate existence check let two
    // concurrent retries both populate the same job record. The directory is
    // the launch claim, so create it atomically and classify a failure only
    // after the failed create has established that another launch owns it.
    let _ = writeln!(s, "if ! mkdir \"$SD_DIR\" 2>/dev/null; then");
    let _ = writeln!(
        s,
        "  if [ -e \"$SD_DIR\" ] || [ -L \"$SD_DIR\" ]; then printf 'result=already_exists\\n'; else printf 'result=launch_failed\\n'; fi"
    );
    let _ = writeln!(s, "  exit 125");
    let _ = writeln!(s, "fi");
    // Until the supervisor has been handed the complete skeleton, a failing
    // write must leave an observable terminal record and return this launch's
    // leases. Once the supervisor is spawned, the launcher no longer owns
    // cleanup: it cannot infer from a readiness timeout that the supervisor
    // did not start a payload a moment later.
    let _ = writeln!(s, "SD_HANDOFF=no");
    let _ = writeln!(s, "SD_CLEANUP_DONE=no");
    let _ = writeln!(s, "sd_prelaunch_cleanup() {{");
    let _ = writeln!(s, "  [ \"$SD_HANDOFF\" = no ] || return 0");
    let _ = writeln!(s, "  [ \"$SD_CLEANUP_DONE\" = no ] || return 0");
    let _ = writeln!(s, "  SD_CLEANUP_DONE=yes");
    let _ = writeln!(s, "  if [ -d \"$SD_DIR\" ]; then");
    let _ = writeln!(
        s,
        "    printf 'lost\\n' >\"$SD_DIR/status.failed.$$\" 2>/dev/null && mv \"$SD_DIR/status.failed.$$\" \"$SD_DIR/status\" 2>/dev/null || :"
    );
    let _ = writeln!(s, "    : >\"$SD_DIR/ended\" 2>/dev/null || :");
    let _ = writeln!(
        s,
        "    date -u +%Y-%m-%dT%H:%M:%SZ >\"$SD_DIR/ended_at\" 2>/dev/null || :"
    );
    append_lifecycle_event(&mut s, "launch_failed");
    let _ = writeln!(s, "    if [ -f \"$SD_DIR/slots\" ]; then");
    let _ = writeln!(s, "      while IFS= read -r SD_SLOT; do");
    let _ = writeln!(s, "        [ -n \"$SD_SLOT\" ] || continue");
    let _ = writeln!(s, "        rmdir \"$SD_SLOT/$SD_JOB\" 2>/dev/null || :");
    let _ = writeln!(s, "        rmdir \"$SD_SLOT\" 2>/dev/null || :");
    let _ = writeln!(s, "      done <\"$SD_DIR/slots\"");
    let _ = writeln!(s, "    fi");
    let _ = writeln!(
        s,
        "    rm -f \"$SD_STATE/{}/$SD_JOB\" 2>/dev/null || :",
        job::ACTIVE_DIR
    );
    // A failed pre-handoff launch owns the per-id claim as well as the slot
    // children. Remove that claim only after the terminal failure record has
    // been published so a retry can claim the id again safely.
    let _ = writeln!(s, "    rmdir \"$SD_STATE/claims/$SD_JOB\" 2>/dev/null || :");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "}}");
    let _ = writeln!(
        s,
        "trap 'SD_LAUNCH_RC=$?; sd_prelaunch_cleanup; trap - 0; exit \"$SD_LAUNCH_RC\"' 0"
    );
    let _ = writeln!(
        s,
        "chmod 700 \"$SD_DIR\" \"$SD_STATE\" \"$SD_STATE/{0}\"",
        job::ACTIVE_DIR
    );
    // Read the env payload before anything else. The channel is drained even
    // when it is empty, which is what lets the client always send EOF and never
    // have to decide whether this command reads stdin.
    append_stdin_reads(&mut s, workflow_guard, env_len);
    let _ = writeln!(s, "chmod 600 \"$SD_DIR/env\" 2>/dev/null || true");
    write_heredoc(&mut s, "$SD_DIR/payload.sh", &terminator, &payload);
    write_heredoc(&mut s, "$SD_DIR/supervisor.sh", &terminator, &supervisor);
    let _ = writeln!(
        s,
        "chmod 700 \"$SD_DIR/payload.sh\" \"$SD_DIR/supervisor.sh\""
    );
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/lifecycle_version\"",
        render::sh_quote(job::LIFECYCLE_PROTOCOL)
    );
    let _ = writeln!(s, ": >\"$SD_DIR/events.jsonl\"");
    let _ = writeln!(
        s,
        "chmod 600 \"$SD_DIR/lifecycle_version\" \"$SD_DIR/events.jsonl\""
    );
    let _ = writeln!(
        s,
        "rm -f \"$SD_DIR/control\" \"$SD_DIR/control_ack\" \"$SD_DIR/controller_pgid\" \"$SD_DIR/controller_ready\" \"$SD_DIR/controller_state\" \"$SD_DIR/payload_done\" 2>/dev/null || true"
    );
    // Through a temporary and a rename, like every other file in this directory
    // whose absence or truncation means something: a reader that catches
    // `meta.json` half-written gets a parse error, and `JobClient::meta` reports
    // a parse error as `NoSuchJob` — so a partial write made a live job vanish
    // and said the wrong thing about why.
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/meta.json.tmp\" && mv \"$SD_DIR/meta.json.tmp\" \"$SD_DIR/meta.json\"",
        render::sh_quote(&meta)
    );
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/run_identity.tmp\" && mv \"$SD_DIR/run_identity.tmp\" \"$SD_DIR/run_identity\"",
        render::sh_quote(&run_identity)
    );
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/cmd\"",
        render::sh_quote(&cmd_json)
    );
    let slots = spec.meta.slots.join("\n");
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/slots\"",
        render::sh_quote(&slots)
    );
    // The label gets its own file so a poll can report it without reading
    // `meta.json`. Reading the metadata is one round trip *per job*, which is
    // exactly the cost the single-poll design exists to avoid, and `jobs`
    // was paying it for every row it printed.
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/tag\"",
        render::sh_quote(spec.meta.tag.as_deref().unwrap_or(""))
    );
    // The manifest and the gang, for the same reason as the label: `cancel
    // --manifest` and `cancel --gang` have to know which jobs belong to what,
    // and reading `meta.json` per job to find out is one round trip each —
    // fifty for a fifty-point sweep, on top of one per host.
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/manifest\"",
        render::sh_quote(spec.meta.manifest_id.as_deref().unwrap_or(""))
    );
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/gang\"",
        render::sh_quote(spec.meta.gang_id.as_deref().unwrap_or(""))
    );
    let _ = writeln!(s, "printf '0\\n' >\"$SD_DIR/log_generation\"");
    let _ = writeln!(s, "printf 'launching\\n' >\"$SD_DIR/status\"");
    let _ = writeln!(s, ": >>\"$SD_DIR/stdout.log\"");
    let _ = writeln!(s, ": >>\"$SD_DIR/stderr.log\"");
    let _ = writeln!(s, ": >\"$SD_STATE/{}/$SD_JOB\"", job::ACTIVE_DIR);
    // The three redirections are not decoration. The supervisor inherits the
    // SSH channel's descriptors, and sshd holds the channel open until they
    // reach EOF — so a supervisor that redirects nothing makes every `submit`
    // block for the payload's entire lifetime. Measured against a real sshd:
    // 5.2 s for a five-second job, against 0.18 s with them. Detachment is the
    // whole point of a detached job.
    let _ = writeln!(
        s,
        "setsid sh \"$SD_DIR/supervisor.sh\" \"$SD_DIR\" \"$SD_STATE\" \"$SD_JOB\" \
         </dev/null >/dev/null 2>&1 &"
    );
    let _ = writeln!(s, "SD_SUPERVISOR_PID=$!");
    let _ = writeln!(s, "SD_HANDOFF=yes");
    let _ = writeln!(s, "trap - 0");
    // The readiness markers are created by the launch-owned controller. A
    // bounded wait makes the returned id mean the new protocol is observable
    // even when a loaded target delays shell scheduling; a timeout with a
    // process-group marker leaves the active record and leases in place for
    // reconciliation. Only a supervisor that is provably gone before
    // publishing either process marker is a failed handoff.
    //
    // The bound is about five seconds: one second of 10 ms polls for the
    // ordinary case, then 100 ms polls. A one-second bound was routinely
    // missed on a busy target (a training host with every core taken), and
    // each miss is an indeterminate launch the operator must reconcile by
    // hand for a job that started a moment later. The markers are read with
    // the `read` builtin rather than `$(cat …)`: two forks per poll were most
    // of the cost of a poll, and forks are exactly what a loaded host is slow
    // at.
    let _ = writeln!(s, "SD_READY_I=0");
    let _ = writeln!(s, "SD_READY_VALUE=");
    let _ = writeln!(s, "SD_CONTROLLER_VALUE=");
    let _ = writeln!(
        s,
        "while [ \"$SD_READY_I\" -lt 140 ]; do\n  SD_READY_VALUE=\n  SD_CONTROLLER_VALUE=\n  {{ IFS= read -r SD_READY_VALUE <\"$SD_DIR/controller_ready\"; }} 2>/dev/null || :\n  {{ IFS= read -r SD_CONTROLLER_VALUE <\"$SD_DIR/controller_pgid\"; }} 2>/dev/null || :\n  case \"$SD_READY_VALUE:$SD_CONTROLLER_VALUE\" in\n    ready:[0-9]*) break ;;\n  esac\n  SD_READY_I=$((SD_READY_I + 1))\n  if [ \"$SD_READY_I\" -lt 100 ]; then sleep 0.01; else sleep 0.1; fi\ndone"
    );
    let _ = writeln!(s, "case \"$SD_READY_VALUE:$SD_CONTROLLER_VALUE\" in");
    let _ = writeln!(s, "  ready:[0-9]*) : ;; ");
    let _ = writeln!(s, "  *)");
    // No process group marker after the bounded handoff remains unknown while
    // the supervisor is alive. A dead supervisor with neither its own marker
    // nor a payload marker is the only proof that no payload was started.
    let _ = writeln!(s, "    SD_SUPERVISOR_ALIVE=no");
    let _ = writeln!(s, "    SD_SUPERVISOR_STATUS=");
    // `setsid` may fork before it runs the supervisor. In that case the
    // launch shell's `$!` is the short-lived intermediary, not the supervisor
    // whose marker is still pending. A dead `$!` therefore proves nothing
    // unless its own command returned a failure status. Reap it once so a
    // failing stand-in is recoverable, while a successful fork remains
    // indeterminate until the target-side markers settle.
    let _ = writeln!(s, "    case \"$SD_SUPERVISOR_PID\" in");
    let _ = writeln!(s, "      ''|*[!0-9]*) : ;;");
    let _ = writeln!(s, "      *)");
    let _ = writeln!(
        s,
        "        if kill -0 \"$SD_SUPERVISOR_PID\" 2>/dev/null; then"
    );
    let _ = writeln!(s, "          SD_SUPERVISOR_ALIVE=yes");
    let _ = writeln!(s, "        else");
    let _ = writeln!(s, "          SD_SUPERVISOR_STATUS=0");
    let _ = writeln!(
        s,
        "          wait \"$SD_SUPERVISOR_PID\" 2>/dev/null || SD_SUPERVISOR_STATUS=$?"
    );
    let _ = writeln!(s, "        fi");
    let _ = writeln!(s, "        ;;");
    let _ = writeln!(s, "    esac");
    let _ = writeln!(
        s,
        "    if [ ! -s \"$SD_DIR/pgid\" ] && [ ! -s \"$SD_DIR/supervisor_pgid\" ] && [ \"$SD_SUPERVISOR_ALIVE\" = no ] && [ -n \"$SD_SUPERVISOR_STATUS\" ] && [ \"$SD_SUPERVISOR_STATUS\" -ne 0 ]; then"
    );
    let _ = writeln!(
        s,
        "      printf 'lost\\n' >\"$SD_DIR/status.failed.$$\" 2>/dev/null && mv \"$SD_DIR/status.failed.$$\" \"$SD_DIR/status\" 2>/dev/null || :"
    );
    let _ = writeln!(s, "      : >\"$SD_DIR/ended\" 2>/dev/null || :");
    let _ = writeln!(
        s,
        "      date -u +%Y-%m-%dT%H:%M:%SZ >\"$SD_DIR/ended_at\" 2>/dev/null || :"
    );
    append_lifecycle_event(&mut s, "launch_failed");
    let _ = writeln!(s, "      if [ -f \"$SD_DIR/slots\" ]; then");
    let _ = writeln!(s, "        while IFS= read -r SD_SLOT; do");
    let _ = writeln!(s, "          [ -n \"$SD_SLOT\" ] || continue");
    let _ = writeln!(s, "          rmdir \"$SD_SLOT/$SD_JOB\" 2>/dev/null || :");
    let _ = writeln!(s, "          rmdir \"$SD_SLOT\" 2>/dev/null || :");
    let _ = writeln!(s, "        done <\"$SD_DIR/slots\"");
    let _ = writeln!(s, "      fi");
    let _ = writeln!(
        s,
        "      rm -f \"$SD_STATE/{}/$SD_JOB\" 2>/dev/null || :",
        job::ACTIVE_DIR
    );
    let _ = writeln!(
        s,
        "      rmdir \"$SD_STATE/claims/$SD_JOB\" 2>/dev/null || :"
    );
    let _ = writeln!(s, "      printf 'launch=indeterminate\\n'");
    let _ = writeln!(s, "      exit 0");
    let _ = writeln!(s, "    fi");
    let _ = writeln!(s, "    printf 'launch=indeterminate\\n'");
    let _ = writeln!(s, "    exit 0");
    let _ = writeln!(s, "    ;;");
    let _ = writeln!(s, "esac");
    let _ = writeln!(s, "printf 'job_id=%s\\n' \"$SD_JOB\"");

    check_wire_size(&s)?;

    Ok(Launch {
        script: s,
        stdin: launch_stdin(spec)?,
    })
}

/// The `run_identity` record for the job's metadata version.
fn run_identity(spec: &LaunchSpec) -> Result<String, LaunchError> {
    if !spec.meta.is_supported_version() {
        return Err(LaunchError::Metadata {
            message: "unsupported metadata schema/run_id pairing".to_owned(),
        });
    }
    match (spec.meta.schema.as_str(), spec.meta.run_id.as_ref()) {
        (contract::SCHEMA, None) => Ok("legacy".to_owned()),
        (job::JOB_META_V2_SCHEMA, Some(run_id)) => Ok(format!("v2:{}", run_id.as_str())),
        _ => Err(LaunchError::Metadata {
            message: "unsupported metadata schema/run_id pairing".to_owned(),
        }),
    }
}

/// The job's `meta.json` and `cmd` records.
fn job_records(spec: &LaunchSpec) -> Result<(String, String), LaunchError> {
    let meta = serde_json::to_string(&spec.meta).map_err(|e| LaunchError::Metadata {
        message: e.to_string(),
    })?;
    let cmd_json = command_record(&spec.command).map_err(|e| LaunchError::Metadata {
        message: e.to_string(),
    })?;
    Ok((meta, cmd_json))
}

/// Refuses a heredoc body that contains its terminator line or a NUL.
fn check_heredoc_bodies(
    terminator: &str,
    payload: &str,
    supervisor: &str,
) -> Result<(), LaunchError> {
    for text in [payload, supervisor, WORKFLOW_TARGET_SOURCE] {
        if text.lines().any(|line| line == terminator) {
            return Err(LaunchError::TerminatorCollision {
                terminator: terminator.to_owned(),
            });
        }
        if text.contains('\0') {
            return Err(LaunchError::ContainsNul);
        }
    }
    Ok(())
}

/// Appends the synchronous refusal of a memory bound no tool can enforce.
fn append_memory_limit_probe(s: &mut String, spec: &LaunchSpec) {
    // Refuse synchronously, before creating the job directory or handing
    // the process to the detached supervisor, so the caller can release
    // its slot lease on a definite prelaunch failure. The tools are looked
    // up on the inventory PATH, which is where the payload looks for them
    // too (`memory_backend_selection`).
    let path = spec.path.as_deref().map_or_else(String::new, |path| {
        format!("export PATH={}; ", render::sh_quote(path))
    });
    let _ = writeln!(
        s,
        "if ({path}{SYSTEMD_SCOPE_PROBE} || command -v prlimit >/dev/null 2>&1); then :; else {MEMORY_LIMIT_REFUSAL}; fi"
    );
}

/// Appends the reads of the env frame and, for a workflow job, the framed
/// target helper from stdin.
fn append_stdin_reads(s: &mut String, workflow_guard: bool, env_len: usize) {
    if workflow_guard {
        let source_len = WORKFLOW_TARGET_SOURCE.len();
        if env_len == 0 {
            let _ = writeln!(s, ": >\"$SD_DIR/env\"");
        } else {
            let _ = writeln!(
                s,
                "dd bs=1 count={env_len} 2>/dev/null >\"$SD_DIR/env\" || exit 1"
            );
            let _ = writeln!(
                s,
                "[ \"$(wc -c <\"$SD_DIR/env\" | tr -d '[:space:]')\" = {} ] || exit 1",
                render::sh_quote(&env_len.to_string())
            );
        }
        let _ = writeln!(s, "IFS= read -r SD_WORKFLOW_HEADER || exit 1");
        let _ = writeln!(
            s,
            "[ \"$SD_WORKFLOW_HEADER\" = '{WORKFLOW_TARGET_FRAME} {source_len}' ] || exit 1"
        );
        let _ = writeln!(
            s,
            "dd bs=1 count={source_len} 2>/dev/null >\"$SD_DIR/workflow_target.py.tmp\" || exit 1"
        );
        let _ = writeln!(
            s,
            "[ \"$(wc -c <\"$SD_DIR/workflow_target.py.tmp\" | tr -d '[:space:]')\" = {} ] || exit 1",
            render::sh_quote(&source_len.to_string())
        );
        let _ = writeln!(s, "IFS= read -r SD_WORKFLOW_END || exit 1");
        let _ = writeln!(
            s,
            "[ \"$SD_WORKFLOW_END\" = '{WORKFLOW_TARGET_FRAME_END} {source_len}' ] || exit 1"
        );
        let _ = writeln!(
            s,
            "chmod 700 \"$SD_DIR/workflow_target.py.tmp\" && mv \"$SD_DIR/workflow_target.py.tmp\" \"$SD_DIR/workflow_target.py\""
        );
    } else {
        let _ = writeln!(s, "cat >\"$SD_DIR/env\"");
    }
}

// A script within `SCRIPT_CEILING` always base64-encodes within
// `WIRE_ARG_CEILING`, so `check_wire_size` needs only the first bound.
const _: () = assert!(render::SCRIPT_CEILING.div_ceil(3) * 4 <= render::WIRE_ARG_CEILING);

/// Refuses a launch script too large for the wire.
fn check_wire_size(s: &str) -> Result<(), LaunchError> {
    let wire_script = Script::from_body(s.to_owned()).render()?;
    if wire_script.len() > render::SCRIPT_CEILING {
        return Err(LaunchError::ScriptTooLarge {
            bytes: wire_script.len(),
            ceiling: render::SCRIPT_CEILING,
        });
    }
    Ok(())
}

/// Builds launch stdin. Ordinary jobs carry only the environment frame;
/// workflow jobs append a length-delimited copy of the static target helper.
/// Keeping the helper in channel data avoids quoting its Python source into
/// the command wire and preserves the same exact-byte transport used for env.
fn launch_stdin(spec: &LaunchSpec) -> Result<Vec<u8>, LaunchError> {
    let mut stdin = env_payload(&spec.env)?;
    if workflow_guard_args(&spec.command).is_none() {
        return Ok(stdin);
    }
    let source = WORKFLOW_TARGET_SOURCE.as_bytes();
    stdin.extend_from_slice(format!("{WORKFLOW_TARGET_FRAME} {}\n", source.len()).as_bytes());
    stdin.extend_from_slice(source);
    stdin.extend_from_slice(format!("{WORKFLOW_TARGET_FRAME_END} {}\n", source.len()).as_bytes());
    Ok(stdin)
}

/// Returns the argv after the implementation-owned workflow helper.
///
/// The exact source match keeps ordinary user commands that happen to use
/// `python3 -c` untouched. Only workflow guard output takes this compact
/// target-file path.
fn workflow_guard_args(command: &RenderedCommand) -> Option<&[String]> {
    let RenderedCommand::Argv(argv) = command else {
        return None;
    };
    if argv.len() < 6
        || argv[0] != "python3"
        || argv[1] != "-c"
        || argv[2] != WORKFLOW_TARGET_SOURCE
        || argv[3] != "guard"
        || argv[5] != "--"
    {
        return None;
    }
    Some(&argv[3..])
}

/// Serializes the command identity written to the target's `cmd` file.
///
/// The static workflow helper is stored separately by [`launch`], so retaining
/// its source in this diagnostic/reconciliation record would recreate the wire
/// blow-up that the separate file avoids. The marker is stable and includes
/// every effective guard and payload argument.
///
/// # Errors
///
/// Returns [`serde_json::Error`] when the command cannot be serialized.
pub fn command_record(command: &RenderedCommand) -> Result<String, serde_json::Error> {
    match command {
        RenderedCommand::Argv(argv) => {
            if let Some(args) = workflow_guard_args(command) {
                let mut compact = Vec::with_capacity(args.len() + 1);
                compact.push("python3".to_owned());
                compact.push(WORKFLOW_TARGET_RECORD.to_owned());
                compact.extend_from_slice(args);
                serde_json::to_string(&compact)
            } else {
                serde_json::to_string(argv)
            }
        }
        RenderedCommand::Shell(text) => serde_json::to_string(text),
    }
}

/// Writes a `cat > file <<'TERM'` block with a *quoted* terminator.
///
/// Quoting the terminator is what stops the shell expanding the script's own
/// `$` and `` ` `` at write time — the generated scripts are full of both, and
/// an unquoted here-document would evaluate them in the wrong process at the
/// wrong moment.
fn write_heredoc(out: &mut String, path: &str, terminator: &str, body: &str) {
    let _ = writeln!(out, "cat >\"{path}\" <<'{terminator}'");
    out.push_str(body);
    if !body.ends_with('\n') {
        out.push('\n');
    }
    let _ = writeln!(out, "{terminator}");
}

/// Appends one fixed lifecycle event and keeps the journal bounded.
fn append_lifecycle_event(s: &mut String, event: &str) {
    let schema = job::LIFECYCLE_EVENT_SCHEMA;
    let _ = writeln!(
        s,
        "printf '{{\"schema\":\"{schema}\",\"event\":\"{event}\",\"job_id\":\"%s\"}}\\n' \"$SD_JOB\" >>\"$SD_DIR/events.jsonl\" 2>/dev/null || true"
    );
    let _ = writeln!(s, "chmod 600 \"$SD_DIR/events.jsonl\" 2>/dev/null || true");
    let _ = writeln!(
        s,
        "SD_EVENT_SIZE=$(wc -c <\"$SD_DIR/events.jsonl\" 2>/dev/null || echo 0)"
    );
    let _ = writeln!(
        s,
        "if [ \"$SD_EVENT_SIZE\" -gt {} ] 2>/dev/null; then",
        job::LIFECYCLE_EVENT_CAP_BYTES
    );
    let _ = writeln!(
        s,
        "  tail -n 256 \"$SD_DIR/events.jsonl\" >\"$SD_DIR/events.jsonl.tmp.$$\" 2>/dev/null && chmod 600 \"$SD_DIR/events.jsonl.tmp.$$\" 2>/dev/null && mv \"$SD_DIR/events.jsonl.tmp.$$\" \"$SD_DIR/events.jsonl\" 2>/dev/null || rm -f \"$SD_DIR/events.jsonl.tmp.$$\" 2>/dev/null || true"
    );
    let _ = writeln!(s, "fi");
}

/// The payload script: session two, and the process group everything else
/// targets.
// The generated shell is intentionally kept in lifecycle order for review and
// failure injection; splitting it would hide the target-side transaction.
#[allow(clippy::too_many_lines)]
fn payload_script(spec: &LaunchSpec) -> Result<String, LaunchError> {
    let mut s = String::new();
    let _ = writeln!(s, "# spacedeck payload. Runs in its own session.");
    let _ = writeln!(s, "SD_DIR=\"$1\"");
    let _ = writeln!(s, "SD_JOB=\"$2\"");
    // This shell is the session leader created by the supervisor's `setsid`, so
    // its pid is the process-group id that `cancel` and every liveness check
    // use. Written by rename so a reader never sees half a number.
    let _ = writeln!(
        s,
        "printf '%s\\n' \"$$\" >\"$SD_DIR/pgid.tmp\" && mv \"$SD_DIR/pgid.tmp\" \"$SD_DIR/pgid\""
    );
    let _ = writeln!(
        s,
        "SD_BOOT=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || echo unknown)"
    );
    // /proc/<pid>/stat is parsed from the LAST ')', never by field position:
    // `comm` may contain spaces and parentheses, and prctl(PR_SET_NAME) moves
    // the boundary at runtime. Ray, torchelastic and gunicorn all rename
    // themselves, and a positional parse would declare their jobs lost.
    let _ = writeln!(
        s,
        "SD_TICKS=$(sed 's/.*) //' \"/proc/$$/stat\" 2>/dev/null | cut -d' ' -f20)"
    );
    let _ = writeln!(s, "[ -n \"$SD_TICKS\" ] || SD_TICKS=0");
    let _ = writeln!(
        s,
        "printf '%s %s\\n' \"$SD_BOOT\" \"$SD_TICKS\" >\"$SD_DIR/start_key.tmp\" \
         && mv \"$SD_DIR/start_key.tmp\" \"$SD_DIR/start_key\""
    );
    let _ = writeln!(
        s,
        "date -u +%Y-%m-%dT%H:%M:%SZ >\"$SD_DIR/started_at\" 2>/dev/null || true"
    );
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/lifecycle_version.tmp\" && chmod 600 \"$SD_DIR/lifecycle_version.tmp\" 2>/dev/null && mv \"$SD_DIR/lifecycle_version.tmp\" \"$SD_DIR/lifecycle_version\" 2>/dev/null || true",
        render::sh_quote(job::LIFECYCLE_PROTOCOL)
    );
    let _ = writeln!(s, "SD_CONTROL=\"$SD_DIR/control\"");
    let _ = writeln!(s, "SD_CONTROLLER=\"$SD_DIR/controller_pgid\"");
    let _ = writeln!(s, "SD_READY=\"$SD_DIR/controller_ready\"");
    let _ = writeln!(s, "SD_ACK=\"$SD_DIR/control_ack\"");
    let _ = writeln!(s, "SD_DONE=\"$SD_DIR/payload_done\"");
    let _ = writeln!(s, "SD_STATE=\"$SD_DIR/controller_state\"");
    let _ = writeln!(s, "SD_EVENTS=\"$SD_DIR/events.jsonl\"");
    let _ = writeln!(
        s,
        "rm -f \"$SD_CONTROLLER\" \"$SD_READY\" \"$SD_ACK\" \"$SD_DONE\" \"$SD_STATE\" 2>/dev/null || true"
    );
    // The payload shell remains the session leader while it waits for the
    // foreground command. Passing its pid lets the controller exclude this
    // bookkeeping process from group liveness while still seeing every
    // background descendant. Keeping the shell alive also gives the supervisor
    // positive natural-completion evidence before a possible group KILL.
    let _ = writeln!(
        s,
        "sh -c {} spacedeck-controller \"$SD_CONTROL\" \"$SD_JOB\" \"$SD_READY\" \"$SD_CONTROLLER\" \"$SD_ACK\" \"$SD_DONE\" \"$SD_STATE\" \"$SD_EVENTS\" \"$SD_JOB\" \"$$\" >/dev/null 2>&1 &",
        render::sh_quote(&render::controller_script())
    );
    append_lifecycle_event(&mut s, "payload_started");
    // The env file is data, never code. `export \"$k=$v\"` does not re-scan the
    // value, so a `$(...)` inside one cannot execute; sourcing the file would
    // have executed it, re-opening the injection hole the argv rule closes.
    // The inventory's `path`, set *before* the env file is read, so a job that
    // sets `PATH` in its own environment simply overwrites it on the next line
    // — the inventory says what a host's tools need, and a manifest saying
    // otherwise is the narrower statement.
    //
    // Jobs run under `sh -c`, which sources no rc file, so without this a
    // payload inherits whatever `PATH` sshd handed the login shell. On a host
    // whose tools live in `~/.cargo/bin` that is the difference between a job
    // running and a job reporting `command not found`. The key was in the
    // inventory schema from the start and read by nothing.
    if let Some(path) = &spec.path {
        let _ = writeln!(s, "export PATH={}", render::sh_quote(path));
    }
    if spec.memory_max_bytes.is_some() {
        // Choose the bound before the job's environment can change PATH, so
        // the payload uses the tool the launch-time probe found, by path.
        let _ = writeln!(s, "{}", memory_backend_selection());
    }
    let _ = writeln!(s, "if [ -s \"$SD_DIR/env\" ]; then");
    // Read the whole record and split it here, rather than letting `read` do it
    // with `IFS='='`. Field splitting drops a single trailing delimiter, and a
    // base64 value ends in `=` whenever its input length is not a multiple of
    // three — so `IFS='='` silently ate the padding of most values. GNU
    // `base64 -d` happens to emit the decoded bytes anyway before complaining,
    // which is why this survived a passing test suite; a decoder that buffers
    // and fails cleanly would have turned every such value into the empty
    // string, secrets included. `IFS=` leaves the line exactly as it was.
    let _ = writeln!(s, "  while IFS= read -r SD_REC; do");
    let _ = writeln!(s, "    case \"$SD_REC\" in *=*) : ;; *) continue ;; esac");
    let _ = writeln!(s, "    SD_K=\"${{SD_REC%%=*}}\"");
    let _ = writeln!(s, "    SD_V=\"${{SD_REC#*=}}\"");
    let _ = writeln!(s, "    [ -n \"$SD_K\" ] || continue");
    // The trailing `printf X` and the `%X` strip preserve a value's own
    // trailing newlines, which command substitution would otherwise eat — and a
    // PEM key that lost its final newline stops being a PEM key.
    let _ = writeln!(
        s,
        "    SD_D=$(printf %s \"$SD_V\" | base64 {} 2>/dev/null; printf X)",
        spec.base64_decode_flag
    );
    let _ = writeln!(s, "    export \"$SD_K=${{SD_D%X}}\"");
    let _ = writeln!(s, "  done <<SD_ENV_EOF");
    let _ = writeln!(s, "$(tr '\\0' '\\n' <\"$SD_DIR/env\")");
    let _ = writeln!(s, "SD_ENV_EOF");
    let _ = writeln!(s, "fi");
    // Cancellation can arrive while the payload is still decoding its env or
    // changing directory. Preserve a concurrent `killing` transition instead
    // of unconditionally publishing `running` over it.
    let _ = writeln!(
        s,
        "SD_CURRENT=$(cat \"$SD_DIR/status\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(s, "if [ \"$SD_CURRENT\" = launching ]; then");
    let _ = writeln!(
        s,
        "  printf 'running\\n' >\"$SD_DIR/status.tmp\" && mv \"$SD_DIR/status.tmp\" \"$SD_DIR/status\""
    );
    let _ = writeln!(s, "fi");
    if let Some(cwd) = &spec.cwd {
        // Failing loudly here beats running in the wrong directory: a training
        // script that cannot find its data usually fails much later and much
        // more confusingly.
        let _ = writeln!(
            s,
            "cd -- {} || {{ echo 'spacedeck: cwd does not exist' >&2; exit 127; }}",
            cd_target(cwd)
        );
    }
    // Backgrounding a command in a POSIX shell sets SIGINT and SIGQUIT to
    // ignore, and an ignored disposition survives `exec` — so without this the
    // payload would inherit a permanently deaf Ctrl-C. The same reasoning
    // covers HUP, which reload-on-HUP servers rely on.
    let _ = writeln!(s, "trap - HUP INT QUIT");

    let command = payload_command(spec)?;

    let command = render_payload_command(spec.memory_max_bytes, &command);

    append_payload_run(&mut s, spec, &command);
    Ok(s)
}

/// The payload's command line, refusing an empty one.
fn payload_command(spec: &LaunchSpec) -> Result<String, LaunchError> {
    Ok(match &spec.command {
        RenderedCommand::Argv(argv) => {
            if argv.is_empty() {
                return Err(LaunchError::EmptyCommand);
            }
            if let Some(args) = workflow_guard_args(&spec.command) {
                let mut rendered = String::from("python3 \"$SD_DIR/workflow_target.py\"");
                for arg in args {
                    let _ = write!(rendered, " {}", render::sh_quote(arg));
                }
                rendered
            } else {
                render::render_argv(argv)
            }
        }
        RenderedCommand::Shell(text) => {
            if text.trim().is_empty() {
                return Err(LaunchError::EmptyCommand);
            }
            text.clone()
        }
    })
}

/// Appends the subshell that runs `command` and records how it ended.
fn append_payload_run(s: &mut String, spec: &LaunchSpec, command: &str) {
    if spec.setsid_wait {
        match &spec.command {
            // Keep the session leader alive through the command so its marker
            // distinguishes natural completion from a controller KILL.
            // A shell fragment may be a pipeline or a list, which `exec`
            // cannot take. The script's exit status is the fragment's, which
            // is what the supervisor reads.
            RenderedCommand::Argv(_) | RenderedCommand::Shell(_) => {
                let _ = writeln!(s, "(");
                let _ = writeln!(s, "  {command}");
                let _ = writeln!(s, ")");
            }
        }
        let _ = writeln!(s, "SD_CODE=$?");
        let _ = writeln!(
            s,
            "printf '%s\\n' \"$SD_CODE\" >\"$SD_DIR/payload_done.tmp.$$\" && chmod 600 \"$SD_DIR/payload_done.tmp.$$\" 2>/dev/null && mv \"$SD_DIR/payload_done.tmp.$$\" \"$SD_DONE\""
        );
        let _ = writeln!(s, "exit \"$SD_CODE\"");
    } else {
        // Degraded host: `setsid` cannot wait, so the supervisor polls the
        // process group and cannot learn an exit code from `wait`. The payload
        // therefore records its own — and, crucially, records it only on a
        // normal exit. A killed payload never reaches this line, so the absence
        // of the file is itself the signal that the job did not end on its own.
        let _ = writeln!(s, "(");
        let _ = writeln!(s, "  {command}");
        let _ = writeln!(s, ")");
        let _ = writeln!(s, "SD_CODE=$?");
        let _ = writeln!(
            s,
            "printf '%s\\n' \"$SD_CODE\" >\"$SD_DIR/payload_done.tmp.$$\" && chmod 600 \"$SD_DIR/payload_done.tmp.$$\" 2>/dev/null && mv \"$SD_DIR/payload_done.tmp.$$\" \"$SD_DONE\""
        );
        let _ = writeln!(
            s,
            "printf '%s\\n' \"$SD_CODE\" >\"$SD_DIR/payload_exit.tmp\" \
             && mv \"$SD_DIR/payload_exit.tmp\" \"$SD_DIR/payload_exit\""
        );
        let _ = writeln!(s, "exit \"$SD_CODE\"");
    }
}

/// A job's `cwd` as a `cd` operand on the target.
///
/// A leading `~` or `~/` means the target account's home, as every shipped
/// manifest writes it (`cwd = "~/projects/trainer"`). Quoting the whole path would
/// hand `cd` a directory literally named `~`, so the home part is left to the
/// target shell's `$HOME` and only the rest is quoted. Any other path, `~user`
/// included, is passed literally.
fn cd_target(cwd: &str) -> String {
    if cwd == "~" {
        "\"$HOME\"".to_owned()
    } else if let Some(rest) = cwd.strip_prefix("~/") {
        format!("\"$HOME\"/{}", render::sh_quote(rest))
    } else {
        render::sh_quote(cwd)
    }
}

/// Preserves the original command byte-for-byte when no limit was requested.
fn render_payload_command(memory_max_bytes: Option<u64>, command: &str) -> String {
    memory_max_bytes.map_or_else(
        || command.to_owned(),
        |bytes| memory_limited_command(bytes, command),
    )
}

/// Exit status of a launch or payload script that cannot apply `memory_max`
/// (`EX_UNAVAILABLE`). With [`MEMORY_LIMIT_UNAVAILABLE_MARKER`] on stderr the
/// client reports [`crate::jobs::JobClientError::MemoryLimitUnavailable`].
pub const MEMORY_LIMIT_UNAVAILABLE_EXIT: i32 = 69;

/// The stderr text that goes with [`MEMORY_LIMIT_UNAVAILABLE_EXIT`].
pub const MEMORY_LIMIT_UNAVAILABLE_MARKER: &str = "spacedeck: memory_max unavailable";

/// True when a transient systemd scope can carry `MemoryMax`: the tool exists
/// and a user manager answers over this session.
const SYSTEMD_SCOPE_PROBE: &str =
    "command -v systemd-run >/dev/null 2>&1 && systemctl --user show-environment >/dev/null 2>&1";

/// The refusal both scripts print when neither bound is available.
const MEMORY_LIMIT_REFUSAL: &str = "echo 'spacedeck: memory_max unavailable (need a responding systemd user manager or prlimit)' >&2; exit 69";

/// Picks the payload's memory bound on the PATH in force where it runs, the
/// inventory PATH, before the job's own environment is applied: the same
/// lookup as the launch-time probe, so a job that sets `PATH` cannot make the
/// payload disagree with it. The chosen tool is kept by absolute path; one
/// found through a relative `PATH` entry is anchored to the directory the
/// lookup ran in, since the payload changes to the job's `cwd` before it runs.
fn memory_backend_selection() -> String {
    format!(
        "SD_MEM_SYSTEMD=; SD_MEM_PRLIMIT=\nif {SYSTEMD_SCOPE_PROBE}; then\n  SD_MEM_SYSTEMD=$(command -v systemd-run)\nelif command -v prlimit >/dev/null 2>&1; then\n  SD_MEM_PRLIMIT=$(command -v prlimit)\nfi\ncase $SD_MEM_SYSTEMD in ''|/*) ;; *) SD_MEM_SYSTEMD=$PWD/$SD_MEM_SYSTEMD ;; esac\ncase $SD_MEM_PRLIMIT in ''|/*) ;; *) SD_MEM_PRLIMIT=$PWD/$SD_MEM_PRLIMIT ;; esac"
    )
}

/// Adds a target-side process limit while preserving the shell fragment as one
/// argument. The fragment then runs in its own `sh -c`, which sees the job's
/// exported environment. Runs the tool [`memory_backend_selection`] chose.
fn memory_limited_command(bytes: u64, command: &str) -> String {
    let command = render::sh_quote(command);
    format!(
        "if [ -n \"$SD_MEM_SYSTEMD\" ]; then\n  \"$SD_MEM_SYSTEMD\" --user --scope -p MemoryMax={bytes} -- sh -c {command}\nelif [ -n \"$SD_MEM_PRLIMIT\" ]; then\n  \"$SD_MEM_PRLIMIT\" --as={bytes} -- sh -c {command}\nelse\n  {MEMORY_LIMIT_REFUSAL}\nfi"
    )
}

/// The supervisor script: session one, outlives the payload, writes the truth.
fn supervisor_script(spec: &LaunchSpec) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "# spacedeck supervisor. Outlives the payload's process group by living \
         in a different session, which is what lets it record an outcome for a \
         job that was SIGKILLed."
    );
    let _ = writeln!(s, "SD_DIR=\"$1\"");
    let _ = writeln!(s, "SD_STATE=\"$2\"");
    let _ = writeln!(s, "SD_JOB=\"$3\"");
    let _ = writeln!(s, "umask 077");
    append_lifecycle_event(&mut s, "supervisor_started");
    // Recording the supervisor's own pid is what lets a poller tell "the
    // payload just exited and the supervisor is mid-write" from "nobody is left
    // to write anything". Without it, a poll landing in that millisecond-wide
    // window reports a healthy job as lost and throws away its exit code.
    let _ = writeln!(
        s,
        "printf '%s\\n' \"$$\" >\"$SD_DIR/supervisor_pgid.tmp\" \
         && mv \"$SD_DIR/supervisor_pgid.tmp\" \"$SD_DIR/supervisor_pgid\""
    );

    if spec.log_cap_bytes > 0 {
        write_log_watcher(&mut s, spec.log_cap_bytes);
    }

    if spec.setsid_wait {
        // `setsid --wait` returns the payload's exit status. Do not
        // "defensively" add --fork: a forking setsid makes the wait return
        // immediately, the supervisor records exited:0 milliseconds in, and the
        // slot is released under a live job.
        let _ = writeln!(
            s,
            "setsid --wait sh \"$SD_DIR/payload.sh\" \"$SD_DIR\" \"$SD_JOB\" \
             </dev/null >>\"$SD_DIR/stdout.log\" 2>>\"$SD_DIR/stderr.log\""
        );
        let _ = writeln!(s, "SD_CODE=$?");
        // `wait` returning is not the job ending. It reports on the *leader*,
        // and a payload ending in `tensorboard --logdir . &` outlives its
        // leader by design. The design says a job is alive while any process carries
        // its pgid, so recording a terminal status here — and releasing the
        // slot — would free a card that is still busy and, worse, make the
        // survivor uncancellable, because a terminal job is nobody's to signal.
        let _ = writeln!(s, "SD_PG=$(cat \"$SD_DIR/pgid\" 2>/dev/null || echo '')");
        write_supervisor_drain(&mut s, spec.log_cap_bytes > 0);
    } else {
        let _ = writeln!(
            s,
            "setsid sh \"$SD_DIR/payload.sh\" \"$SD_DIR\" \"$SD_JOB\" \
             </dev/null >>\"$SD_DIR/stdout.log\" 2>>\"$SD_DIR/stderr.log\" &"
        );
        // `$!` is useless here — it names the setsid wrapper, which exits at
        // once — so the payload's own pgid file is the rendezvous.
        let _ = writeln!(s, "SD_I=0");
        // The rendezvous, too, must notice a job directory removed under it;
        // otherwise it spins for its full 300 s before the drain can look.
        let _ = writeln!(
            s,
            "while [ -d \"$SD_DIR\" ] && [ ! -s \"$SD_DIR/pgid\" ] && [ \"$SD_I\" -lt 300 ]; do \
             SD_I=$((SD_I + 1)); sleep 1; done"
        );
        write_dir_vanished_exit(&mut s, spec.log_cap_bytes > 0, "");
        let _ = writeln!(s, "SD_PG=$(cat \"$SD_DIR/pgid\" 2>/dev/null || echo '')");
        write_supervisor_drain(&mut s, spec.log_cap_bytes > 0);
        // The controller may publish `drained` between the payload shell's
        // `payload_done` and `payload_exit` writes: it excludes that shell from
        // its scan, so the shell need not have exited. The exit code follows
        // within microseconds; give it a bounded moment rather than reading
        // `''` and calling a clean exit `lost`.
        let _ = writeln!(s, "SD_I=0");
        let _ = writeln!(
            s,
            "while [ -f \"$SD_DIR/payload_done\" ] && [ ! -f \"$SD_DIR/payload_exit\" ] && [ \"$SD_I\" -lt 10 ]; do \
             SD_I=$((SD_I + 1)); sleep 1; done"
        );
        // Present only when the payload ended on its own; a killed payload
        // never wrote it, so `''` here means "did not exit normally".
        let _ = writeln!(
            s,
            "SD_CODE=$(cat \"$SD_DIR/payload_exit\" 2>/dev/null || echo '')"
        );
    }

    write_supervisor_epilogue(&mut s, spec.log_cap_bytes > 0);
    s
}

/// The drain wait: the supervisor stays put until the job's group is proved
/// empty. Expects `SD_PG` and `SD_DIR` to be set.
///
/// Emptiness is proved by the launch-owned controller, which lives inside the
/// group and publishes `drained`, `terminated` or `killed` only after it has
/// found no other member; it exits last, so its terminal state means
/// the group holds at most the controller itself. The numeric probe is
/// consulted as well, but only its positive `absent` ends the wait: a pgid
/// cannot be recycled while its group is non-empty, so `absent` is true of
/// this job whoever held the number in between. `alive` is not proof of
/// anything once the controller is gone — a same-boot stranger in a recycled
/// group satisfies it — and `unknown` is no evidence at all; both keep the
/// job `running` and its leases held. Legacy records with no controller can
/// only ever end on `absent`.
///
/// The old `while kill -0 -"$SD_PG"` loop is exactly what the design forbids: it
/// waited on the stranger and released on `EPERM`.
///
/// A removed job directory ends the wait without a verdict: there is nothing
/// left to write into, and a supervisor that stayed would be one orphan per
/// pruned-under-it job. The log watcher, if any, is taken along.
fn write_supervisor_drain(s: &mut String, has_watcher: bool) {
    // `0` is the caller's own group to `killpg`; the same guard the poll uses
    // keeps the probe from ever answering for the supervisor itself.
    let _ = writeln!(s, "case \"$SD_PG\" in");
    let _ = writeln!(s, "  ''|0*|*[!0-9]*) : ;;");
    let _ = writeln!(s, "  *)");
    let _ = writeln!(s, "    while :; do");
    write_dir_vanished_exit(s, has_watcher, "      ");
    let _ = writeln!(
        s,
        "      SD_DRAIN_STATE=$(cat \"$SD_DIR/controller_state\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "      case \"$SD_DRAIN_STATE\" in drained|terminated|killed) break ;; esac"
    );
    render::append_process_group_probe(s, "SD_DRAIN_PROBE", "SD_PG", "      ");
    let _ = writeln!(s, "      [ \"$SD_DRAIN_PROBE\" = absent ] && break");
    let _ = writeln!(s, "      sleep 1");
    let _ = writeln!(s, "    done ;;");
    let _ = writeln!(s, "esac");
}

/// Leaves the supervisor without a verdict when its job directory is gone.
///
/// Nothing can be written into a removed directory and nothing can be read
/// from it; the log watcher, if any, would otherwise poll for an `ended`
/// marker that can never appear.
fn write_dir_vanished_exit(s: &mut String, has_watcher: bool, indent: &str) {
    if has_watcher {
        let _ = writeln!(s, "{indent}if [ ! -d \"$SD_DIR\" ]; then");
        let inner = format!("{indent}  ");
        write_stop_log_watcher(s, &inner);
        let _ = writeln!(s, "{inner}exit 0");
        let _ = writeln!(s, "{indent}fi");
    } else {
        let _ = writeln!(s, "{indent}[ -d \"$SD_DIR\" ] || exit 0");
    }
}

/// Everything the supervisor does once the job's process group is empty:
/// record the outcome, release the leases, and leave the index.
fn write_supervisor_epilogue(s: &mut String, has_watcher: bool) {
    // A removed directory can also erase `pgid` before the drain starts,
    // bypassing its loop. Do not let a failed special-builtin redirection
    // terminate the shell before it stops the watcher.
    write_dir_vanished_exit(s, has_watcher, "");
    let _ = writeln!(s, "printf '' >\"$SD_DIR/ended\" 2>/dev/null || true");
    if has_watcher {
        write_stop_log_watcher(s, "");
    }
    write_dir_vanished_exit(s, false, "");
    let _ = writeln!(
        s,
        "date -u +%Y-%m-%dT%H:%M:%SZ >\"$SD_DIR/ended_at\" 2>/dev/null || true"
    );

    // The result line is extracted here, after exit, from a bounded tail —
    // never by wrapping the payload in a pipeline. A pipeline makes `$?` the
    // filter's status, `/bin/sh` is dash on Debian and Ubuntu, dash has no
    // `pipefail`, and the consequence is that every job records exited:0
    // whatever it did. Reading the tail afterwards is also cheap on a
    // multi-gigabyte log and still works for a cancelled job.
    let _ = writeln!(
        s,
        "tail -c {RESULT_TAIL_BYTES} \"$SD_DIR/stdout.log\" 2>/dev/null \
         | sed -e 's/[[:space:]]*$//' -e '/^$/d' | tail -n 1 \
         >\"$SD_DIR/result_line.tmp\" 2>/dev/null || true"
    );
    let _ = writeln!(
        s,
        "mv \"$SD_DIR/result_line.tmp\" \"$SD_DIR/result_line\" 2>/dev/null || true"
    );

    let _ = writeln!(s, "SD_CUR=$(cat \"$SD_DIR/status\" 2>/dev/null || echo '')");
    let _ = writeln!(
        s,
        "SD_CONTROLLER_STATE=$(cat \"$SD_DIR/controller_state\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(s, "SD_NATURAL=no");
    let _ = writeln!(s, "[ -f \"$SD_DIR/payload_done\" ] && SD_NATURAL=yes");
    let _ = writeln!(s, "SD_CANCEL_ACCEPTED=no");
    let _ = writeln!(
        s,
        "case \"$SD_CONTROLLER_STATE\" in term_sent|terminated|kill_sent|killed) SD_CANCEL_ACCEPTED=yes ;; esac"
    );
    let _ = writeln!(s, "case \"$SD_CUR\" in");
    // Older clients published `killing` before the controller read their
    // frame. Keep that record readable, but let the accepted controller state
    // classify new requests independently of a client-owned status write.
    // Natural completion has its own marker and always wins when it is present.
    // A terminal status already present belongs to an earlier publication and
    // is preserved verbatim.
    let _ = writeln!(s, "  exited:*|killed) SD_ST=\"$SD_CUR\" ;;");
    let _ = writeln!(s, "  killing)");
    // A `payload_done` marker without a readable code (the degraded path can
    // lose `payload_exit`) must not become a bare `exited:`; fall through to
    // the controller's own classification instead.
    let _ = writeln!(
        s,
        "    if [ \"$SD_NATURAL\" = yes ] && [ -n \"$SD_CODE\" ]; then SD_ST=\"exited:$SD_CODE\""
    );
    let _ = writeln!(s, "    else");
    let _ = writeln!(
        s,
        "      case \"$SD_CONTROLLER_STATE\" in term_sent|terminated|kill_sent|killed) SD_ST=killed ;; *) SD_ST=lost ;; esac"
    );
    let _ = writeln!(s, "    fi ;;");
    let _ = writeln!(s, "  unkillable) SD_ST=unkillable ;;");
    // The launcher can publish `lost` when no payload process group appeared
    // during handoff. That is already terminal; a late supervisor must not
    // reinterpret its own missing-code observation as a clean exit.
    let _ = writeln!(s, "  lost) SD_ST=lost ;;");
    let _ = writeln!(s, "  *)");
    let _ = writeln!(
        s,
        "    if [ \"$SD_NATURAL\" = yes ] && [ -n \"$SD_CODE\" ]; then SD_ST=\"exited:$SD_CODE\""
    );
    let _ = writeln!(
        s,
        "    elif [ \"$SD_CANCEL_ACCEPTED\" = yes ]; then SD_ST=killed"
    );
    // No status and no code: the payload did not end on its own and nobody
    // asked it to. That is exactly what `lost` means.
    let _ = writeln!(s, "    else SD_ST=lost; fi ;;");
    let _ = writeln!(s, "esac");
    // Everything below announces a final status. When it could not be
    // published — a full disk, a quota — the job keeps its leases, its index
    // entry and its claim: the record still reads non-terminal, the supervisor
    // is about to be gone, so reconcile reports `lost` and the lost-job reclaim
    // returns the slots after re-checking the group itself. Releasing
    // here would drop the job from the active index with a status that never
    // ends and a `status_written` event for a write that failed.
    let _ = writeln!(
        s,
        "if ! {{ printf '%s\\n' \"$SD_ST\" >\"$SD_DIR/status.tmp\" \
         && mv \"$SD_DIR/status.tmp\" \"$SD_DIR/status\"; }} 2>/dev/null; then"
    );
    let _ = writeln!(s, "  rm -f \"$SD_DIR/status.tmp\" 2>/dev/null || true");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "fi");
    append_lifecycle_event(s, "status_written");

    // Release is the supervisor's job, not the client's. The supervisor
    // outlives the client by construction, and a client being Ctrl-C'd after a
    // job completed normally is the single commonest failure — a release rule
    // naming the client as actor leaks capacity permanently on the most
    // ordinary event.
    let _ = writeln!(s, "if [ -f \"$SD_DIR/slots\" ]; then");
    let _ = writeln!(s, "  while IFS= read -r SD_SLOT; do");
    let _ = writeln!(s, "    [ -n \"$SD_SLOT\" ] || continue");
    // The owner record is a *directory* — it is created with `mkdir`, which is
    // what makes the claim atomic — so it is removed with `rmdir`. The first
    // draft used `rm -f` here, which cannot remove a directory, so the slot
    // stayed non-empty, the `rmdir` below failed, and every finished job leaked
    // its lease permanently. The lifecycle test is what found it.
    let _ = writeln!(s, "    rmdir \"$SD_SLOT/$SD_JOB\" 2>/dev/null || true");
    // Never `rm -rf` on the slot directory itself. Between reading a lease's
    // owner and deleting it, that owner may have released and a new job
    // claimed the slot; `rmdir` fails on the non-empty result and the live
    // lease survives, where `rm -rf` would have destroyed it.
    let _ = writeln!(s, "    rmdir \"$SD_SLOT\" 2>/dev/null || true");
    let _ = writeln!(s, "  done <\"$SD_DIR/slots\"");
    let _ = writeln!(s, "fi");
    // Last, and only after the status is final: a poller that listed the index
    // before this line still reads a terminal status from the job directory.
    let _ = writeln!(
        s,
        "rm -f \"$SD_STATE/{}/$SD_JOB\" 2>/dev/null || true",
        job::ACTIVE_DIR
    );
    // Hold the claim through the job lifecycle. A retained job directory can
    // still reconcile retries; after retention removes it, this lets the id be
    // used again.
    let _ = writeln!(s, "rmdir \"$SD_STATE/claims/$SD_JOB\" 2>/dev/null || true");
}

/// Stops the watcher and its helpers in the supervisor's own process group.
///
/// The supervisor remains alive throughout, so group zero names its continuously
/// owned group, never a recorded numeric identity. The payload is in its own
/// session. Ignore our TERM while the watcher stops its children, then reap it
/// before the supervisor writes terminal state or leaves a vanished directory.
fn write_stop_log_watcher(s: &mut String, indent: &str) {
    let _ = writeln!(s, "{indent}trap '' TERM");
    let _ = writeln!(s, "{indent}kill -TERM 0 2>/dev/null || true");
    let _ = writeln!(s, "{indent}wait \"$SD_WATCH\" 2>/dev/null || true");
    let _ = writeln!(s, "{indent}trap - TERM");
}

/// The log-size watcher, as a background subshell inside the supervisor.
///
/// Enforcement is agentless and therefore coarse: nothing on the target can
/// intercept the payload's writes, so the size is sampled on a timer and the
/// file is trimmed when it is already over. Precise head+tail retention
/// in-stream is not attempted — the in-house `run_capped` prior art is a local
/// Rust drain and does not transfer to a process spacedeck never sees.
fn write_log_watcher(s: &mut String, cap_bytes: u64) {
    let _ = writeln!(s, "SD_CAP={cap_bytes}");
    let _ = writeln!(s, "(");
    // Waiting for an asynchronous timer lets the TERM trap run immediately.
    // Signal our own group again to cover a timer fork concurrent with the
    // supervisor's first signal; no new child is started after entering the
    // trap. The supervisor ignores TERM until it has joined this watcher.
    let _ = writeln!(
        s,
        "  trap 'trap \"\" TERM; kill -TERM 0 2>/dev/null || true; wait 2>/dev/null || true; rm -f \"$SD_DIR/log_trimming\"; exit 0' TERM"
    );
    let _ = writeln!(
        s,
        "  while [ -d \"$SD_DIR\" ] && [ ! -f \"$SD_DIR/ended\" ]; do"
    );
    let _ = writeln!(
        s,
        "    for SD_F in \"$SD_DIR/stdout.log\" \"$SD_DIR/stderr.log\"; do"
    );
    let _ = writeln!(s, "      SD_SZ=$(wc -c <\"$SD_F\" 2>/dev/null || echo 0)");
    let _ = writeln!(s, "      [ \"$SD_SZ\" -gt \"$SD_CAP\" ] || continue");
    // The generation is bumped *before* the truncation, not after. A follower
    // reads it to learn that its byte offset is stale instead of reading
    // garbage from the middle of a line — and while the bump came last,
    // there was a window in which the file had already been rewritten and the
    // generation still said what it said before: a reader landing there got new
    // bytes at an old offset with nothing to tell it so, which is the exact
    // failure the log generation exists to prevent. Bumping first leaves the opposite window,
    // a generation ahead of a file not yet trimmed, and a reader that took the
    // old head there would label it with the new generation and then resume
    // inside the trimmed file. `log_trimming` covers that window: it exists
    // from before the bump until the bytes are in place, readers wait it out,
    // and a reader whose generation moved during its read discards the read.
    // The kept tail is copied out before the marker, so the marked window is
    // the bump and the in-place rewrite only, short however large the log;
    // readers bound their wait, and a read during the rewrite sees a prefix
    // of the trimmed file, which the new generation describes correctly.
    //
    // Truncation is in place, with `cat >`, and never a rename: the payload
    // holds an append descriptor on this inode, and moving the file aside would
    // leave it writing to an unlinked one — the log would appear to stop dead
    // while the disk kept filling. What that costs is bounded and worth stating:
    // whatever the payload writes between `tail -c` and `cat >` is lost, which
    // is at most one trim's worth of a log already past its cap. Reordering the
    // generation does not fix that half and is not meant to.
    let _ = writeln!(
        s,
        "      tail -c \"$((SD_CAP / 2))\" \"$SD_F\" >\"$SD_F.trim\" 2>/dev/null \\"
    );
    let _ = writeln!(s, "        || {{ rm -f \"$SD_F.trim\"; continue; }}");
    let _ = writeln!(s, "      : >\"$SD_DIR/log_trimming\"");
    let _ = writeln!(
        s,
        "      SD_G=$(cat \"$SD_DIR/log_generation\" 2>/dev/null || echo 0)"
    );
    let _ = writeln!(
        s,
        "      printf '%s\\n' \"$((SD_G + 1))\" >\"$SD_DIR/log_generation.tmp\" \\"
    );
    let _ = writeln!(
        s,
        "        && mv \"$SD_DIR/log_generation.tmp\" \"$SD_DIR/log_generation\""
    );
    let _ = writeln!(
        s,
        "      cat \"$SD_F.trim\" >\"$SD_F\" && rm -f \"$SD_F.trim\""
    );
    let _ = writeln!(s, "      rm -f \"$SD_DIR/log_trimming\"");
    let _ = writeln!(s, "    done");
    let _ = writeln!(s, "    sleep {LOG_CHECK_INTERVAL_SECS} &");
    let _ = writeln!(s, "    wait \"$!\"");
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, ") &");
    let _ = writeln!(s, "SD_WATCH=$!");
}

/// Which jobs a poll should report on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PollScope {
    /// Only jobs in the active index — one cheap read per host.
    #[default]
    Active,
    /// Every retained job directory, including finished ones.
    All,
}

/// The poll script: one round trip per host, whatever the job count.
///
/// Reads the active index rather than globbing `jobs/`, because job directories
/// are retained after exit for their logs and a host with thousands of them
/// must not cost thousands of reads per tick. Cost is O(hosts), not O(jobs).
///
/// `extra` names jobs to report on even though they have left the index — how a
/// client learns the final status of a job that finished between two ticks.
///
/// [`PollScope::All`] walks the retained job directories instead of the index.
/// That is O(jobs) on a host that has run thousands, which is exactly why it is
/// not what the drain loop or `jobs` use by default.
#[must_use]
#[allow(
    clippy::too_many_lines,
    reason = "the generated poll transaction keeps liveness, status and wire output in order"
)]
pub fn poll_script(state_root: &StateRoot, extra: &[JobId], scope: PollScope) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "SD_STATE={}", render::sh_quote(state_root.path()));
    let _ = writeln!(
        s,
        "SD_BOOT=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || echo unknown)"
    );
    let _ = writeln!(s, "printf 'boot_id\\t%s\\n' \"$SD_BOOT\"");
    let _ = writeln!(s, "SD_ANY_UNKNOWN=no");
    let _ = writeln!(s, "SD_COUNT=0");
    let _ = writeln!(s, "sd_report() {{");
    let _ = writeln!(s, "  SD_JOB=\"$1\"");
    let _ = writeln!(s, "  SD_D=\"$SD_STATE/jobs/$SD_JOB\"");
    let _ = writeln!(s, "  [ -d \"$SD_D\" ] || return 0");
    // The one-job identity mirror avoids reopening/parsing meta.json for every
    // normal listing. Older directories have no mirror, so derive the same
    // sentinel from their recorded schema and run_id; absent or damaged schema
    // is `invalid`, never an implicit legacy record.
    let _ = writeln!(
        s,
        "  if [ -e \"$SD_D/run_identity\" ] || [ -L \"$SD_D/run_identity\" ]; then"
    );
    let _ = writeln!(
        s,
        "    if [ -f \"$SD_D/run_identity\" ] && [ ! -L \"$SD_D/run_identity\" ]; then"
    );
    let _ = writeln!(
        s,
        "      SD_RUN_IDENTITY=$(cat \"$SD_D/run_identity\" 2>/dev/null || echo invalid)"
    );
    let _ = writeln!(s, "    else");
    let _ = writeln!(s, "      SD_RUN_IDENTITY=invalid");
    let _ = writeln!(s, "    fi");
    let _ = writeln!(s, "  else");
    let _ = writeln!(
        s,
        "    SD_META_SCHEMA=$(sed -n '1s/.*\"schema\"[[:space:]]*:[[:space:]]*\"\\([^\"]*\\)\".*/\\1/p' \"$SD_D/meta.json\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "    SD_META_RUN_ID=$(sed -n '1s/.*\"run_id\"[[:space:]]*:[[:space:]]*\"\\([^\"]*\\)\".*/\\1/p' \"$SD_D/meta.json\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "    SD_META_RUN_ID_FIELD=$(sed -n '1s/.*\"run_id\"[[:space:]]*:.*/present/p' \"$SD_D/meta.json\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(s, "    SD_RUN_IDENTITY=invalid");
    let _ = writeln!(s, "    case \"$SD_META_SCHEMA\" in");
    let _ = writeln!(
        s,
        "      {}) [ -z \"$SD_META_RUN_ID_FIELD\" ] && SD_RUN_IDENTITY=legacy ;;",
        render::sh_quote(contract::SCHEMA)
    );
    let _ = writeln!(
        s,
        "      {}) if [ -z \"$SD_META_RUN_ID\" ]; then SD_RUN_IDENTITY=v2:; else SD_RUN_IDENTITY=v2:$SD_META_RUN_ID; fi ;;",
        render::sh_quote(job::JOB_META_V2_SCHEMA)
    );
    let _ = writeln!(s, "      *) : ;;");
    let _ = writeln!(s, "    esac");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  case \"$SD_RUN_IDENTITY\" in");
    let _ = writeln!(s, "    legacy|v2:) : ;;");
    let _ = writeln!(s, "    v2:*)");
    let _ = writeln!(s, "      SD_RUN_ID_RAW=${{SD_RUN_IDENTITY#v2:}}");
    let _ = writeln!(s, "      case \"$SD_RUN_ID_RAW\" in");
    let _ = writeln!(s, "        ''|*[!0-9a-f]*) SD_RUN_IDENTITY=invalid ;;");
    let _ = writeln!(
        s,
        "        *) [ \"${{#SD_RUN_ID_RAW}}\" -eq 64 ] || SD_RUN_IDENTITY=invalid ;;"
    );
    let _ = writeln!(s, "      esac ;;");
    let _ = writeln!(s, "    *) SD_RUN_IDENTITY=invalid ;;");
    let _ = writeln!(s, "  esac");
    // Marker contents are untrusted target data. Keep raw values for
    // classification, but only validated values reach the tab-delimited wire.
    let _ = writeln!(
        s,
        "  SD_PG_RAW=$(cat \"$SD_D/pgid\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "  SD_SP_RAW=$(cat \"$SD_D/supervisor_pgid\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "  SD_CS=$(cat \"$SD_D/controller_state\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "  SD_KEY_RAW=$(cat \"$SD_D/start_key\" 2>/dev/null || echo '')"
    );
    // Liveness is a property of the *group*, not of the leader. A
    // `train.sh` ending in `tensorboard --logdir . &` outlives its leader, and
    // the leader-keyed check freed the slot while the GPU was busy and then
    // refused to signal the survivor, making it uncancellable.
    // Keep the probe result separate from the wire booleans. The old shell
    // check made every malformed marker and every EPERM look like `no`, which
    // let reconcile call a live job lost and let the scheduler reclaim it.
    // Both markers are validated here and probed together below: one
    // interpreter start per row rather than two, which a poll over every
    // retained job (`PollScope::All`) pays once per directory.
    let _ = writeln!(s, "  SD_PG=");
    let _ = writeln!(s, "  SD_PG_VALID=no");
    let _ = writeln!(s, "  SD_GROUP_RESULT=missing");
    let _ = writeln!(s, "  case \"$SD_PG_RAW\" in");
    let _ = writeln!(s, "    '') SD_GROUP_RESULT=missing ;;");
    let _ = writeln!(s, "    0*|*[!0-9]*) SD_GROUP_RESULT=malformed ;;");
    let _ = writeln!(s, "    *)");
    let _ = writeln!(s, "      case \"${{#SD_PG_RAW}}\" in");
    let _ = writeln!(s, "        1|2|3|4|5|6|7|8|9) SD_PG_VALID=yes ;;");
    let _ = writeln!(
        s,
        "        10) [ \"$SD_PG_RAW\" -le 4294967295 ] 2>/dev/null && SD_PG_VALID=yes ;;"
    );
    let _ = writeln!(s, "        *) : ;;");
    let _ = writeln!(s, "      esac");
    let _ = writeln!(
        s,
        "      if [ \"$SD_PG_VALID\" = yes ]; then SD_PG=\"$SD_PG_RAW\"; else SD_GROUP_RESULT=malformed; fi"
    );
    let _ = writeln!(s, "      ;;");
    let _ = writeln!(s, "  esac");
    let _ = writeln!(s, "  SD_SP=");
    let _ = writeln!(s, "  SD_SP_VALID=no");
    let _ = writeln!(s, "  SD_SUPERVISOR_RESULT=missing");
    let _ = writeln!(s, "  case \"$SD_SP_RAW\" in");
    let _ = writeln!(s, "    '') SD_SUPERVISOR_RESULT=missing ;;");
    let _ = writeln!(s, "    0*|*[!0-9]*) SD_SUPERVISOR_RESULT=malformed ;;");
    let _ = writeln!(s, "    *)");
    let _ = writeln!(s, "      case \"${{#SD_SP_RAW}}\" in");
    let _ = writeln!(s, "        1|2|3|4|5|6|7|8|9) SD_SP_VALID=yes ;;");
    let _ = writeln!(
        s,
        "        10) [ \"$SD_SP_RAW\" -le 4294967295 ] 2>/dev/null && SD_SP_VALID=yes ;;"
    );
    let _ = writeln!(s, "        *) : ;;");
    let _ = writeln!(s, "      esac");
    let _ = writeln!(
        s,
        "      if [ \"$SD_SP_VALID\" = yes ]; then SD_SP=\"$SD_SP_RAW\"; else SD_SUPERVISOR_RESULT=malformed; fi"
    );
    let _ = writeln!(s, "      ;;");
    let _ = writeln!(s, "  esac");
    render::append_process_group_pair_probe(
        &mut s,
        ("SD_GROUP_RESULT", "SD_PG", "SD_PG_VALID"),
        ("SD_SUPERVISOR_RESULT", "SD_SP", "SD_SP_VALID"),
        "  ",
    );
    // The status is read *last*, and the order is the whole point.
    //
    // Reading it first meant the two halves of the answer came from different
    // moments. Under load — a loaded host, a slow link, a busy poller — the
    // status could be read as `running`, the job could then finish, and the
    // liveness checks a moment later would find the group gone and the
    // supervisor gone. That triple is precisely the definition of `lost`, so a
    // job that had exited cleanly was reported as vanished. `lost` is terminal,
    // so a client believed it and stopped looking: the exit code was thrown
    // away and the drain loop counted a success as a disappearance.
    //
    // Last is safe in a way first is not, because a status only moves forwards.
    // A status read *after* the liveness checks may be newer than they are, and
    // a newer status is either the same or terminal — and a terminal status is
    // authoritative, which is the first thing `reconcile` checks. There is no
    // ordering in which reading it later gives a worse answer.
    let _ = writeln!(
        s,
        "  SD_ST=$(cat \"$SD_D/status\" 2>/dev/null || echo launching)"
    );
    // A terminal status is authoritative even if an old or damaged record no
    // longer has liveness markers. `launching` without a payload group is the
    // expected pre-publication window. Unknown liveness is retained on this
    // job only; the row still goes to stdout and the footer still counts it.
    let _ = writeln!(s, "  SD_A=no");
    let _ = writeln!(s, "  SD_B=no");
    let _ = writeln!(s, "  SD_ERROR=");
    let _ = writeln!(s, "  SD_LIVENESS=liveness=ok");
    let _ = writeln!(s, "  SD_OLD_BOOT=no");
    let _ = writeln!(s, "  SD_KEY=");
    let _ = writeln!(s, "  SD_KEY_VALID=no");
    let _ = writeln!(s, "  SD_TICKS_VALID=no");
    let _ = writeln!(s, "  SD_KEY_BOOT=${{SD_KEY_RAW%% *}}");
    let _ = writeln!(s, "  SD_KEY_TICKS=${{SD_KEY_RAW#* }}");
    // Only a complete start key can prove that a record belongs to a prior
    // boot. A damaged value such as `garbage` must leave a missing PGID
    // unavailable; otherwise the prefix before the absent space looks like a
    // boot mismatch and turns uncertainty into positive absence.
    let _ = writeln!(
        s,
        "  case \"$SD_KEY_TICKS\" in \
         ''|*[!0-9]*) : ;; \
         0) SD_TICKS_VALID=yes ;; \
         [1-9]*) case \"${{#SD_KEY_TICKS}}\" in \
           1|2|3|4|5|6|7|8|9|10|11|12|13|14|15|16|17|18|19) SD_TICKS_VALID=yes ;; \
           20) SD_TICKS_OK=$(python3 -c 'import sys; print(\"yes\" if int(sys.argv[1]) <= 18446744073709551615 else \"no\")' \"$SD_KEY_TICKS\" 2>/dev/null || echo no); [ \"$SD_TICKS_OK\" = yes ] && SD_TICKS_VALID=yes ;; \
           *) : ;; \
         esac ;; \
       esac"
    );
    // A start key is two fields, even when the first field happens to be
    // numeric. Without this explicit boundary check, raw `123` would make
    // both `${raw%% *}` and `${raw#* }` equal `123`, pass the numeric tick
    // check, and reach the wire as an invalid key.
    let _ = writeln!(s, "  case \"$SD_KEY_RAW\" in");
    let _ = writeln!(s, "    *\" \"*)");
    let _ = writeln!(s, "      case \"$SD_KEY_BOOT\" in");
    let _ = writeln!(s, "        ''|*[![:print:]]*) : ;;");
    let _ = writeln!(
        s,
        "        *) [ \"$SD_TICKS_VALID\" = yes ] && SD_KEY_VALID=yes && SD_KEY=\"$SD_KEY_RAW\" ;;"
    );
    let _ = writeln!(s, "      esac ;;");
    let _ = writeln!(s, "    *) : ;;");
    let _ = writeln!(s, "  esac");
    let _ = writeln!(
        s,
        "  if [ \"$SD_KEY_VALID\" = yes ] && [ -n \"$SD_BOOT\" ] && [ \"$SD_KEY_BOOT\" != unknown ] && [ \"$SD_BOOT\" != unknown ] && [ \"$SD_KEY_BOOT\" != \"$SD_BOOT\" ]; then SD_OLD_BOOT=yes; fi"
    );
    let _ = writeln!(s, "  case \"$SD_GROUP_RESULT\" in alive) SD_A=yes ;; esac");
    let _ = writeln!(
        s,
        "  case \"$SD_SUPERVISOR_RESULT\" in alive) SD_B=yes ;; esac"
    );
    let _ = writeln!(s, "  case \"$SD_ST\" in");
    let _ = writeln!(s, "    launching)");
    // Keep successful probes visible during the handoff. In particular, a
    // payload may already have published its PGID while its status is still
    // `launching`; clearing `SD_A` here makes reconcile call that live group
    // lost when the supervisor has not yet reached `running`.
    let _ = writeln!(
        s,
        "      if [ -n \"$SD_KEY_RAW\" ] && [ \"$SD_KEY_VALID\" != yes ]; then SD_ERROR=malformed_start_key; fi"
    );
    let _ = writeln!(s, "      case \"$SD_GROUP_RESULT\" in");
    let _ = writeln!(s, "        alive|absent|missing) : ;;");
    let _ = writeln!(
        s,
        "        malformed) [ -n \"$SD_ERROR\" ] || SD_ERROR=malformed_process_group_id ;;"
    );
    let _ = writeln!(
        s,
        "        *) [ -n \"$SD_ERROR\" ] || SD_ERROR=process_group_liveness_unknown ;;"
    );
    let _ = writeln!(s, "      esac");
    let _ = writeln!(s, "      case \"$SD_SUPERVISOR_RESULT\" in");
    let _ = writeln!(s, "        alive|absent) : ;;");
    let _ = writeln!(
        s,
        "        missing) if [ \"$SD_GROUP_RESULT\" != missing ] && [ -z \"$SD_ERROR\" ]; then SD_ERROR=missing_supervisor_process_group_id; fi ;;"
    );
    let _ = writeln!(
        s,
        "        malformed) [ -n \"$SD_ERROR\" ] || SD_ERROR=malformed_supervisor_process_group_id ;;"
    );
    let _ = writeln!(
        s,
        "        *) [ -n \"$SD_ERROR\" ] || SD_ERROR=supervisor_liveness_unknown ;;"
    );
    let _ = writeln!(s, "      esac ;;");
    let _ = writeln!(s, "    exited:*|killed|unkillable|lost)");
    let _ = writeln!(s, "      : ;;");
    let _ = writeln!(s, "    *)");
    let _ = writeln!(
        s,
        "      if [ -n \"$SD_KEY_RAW\" ] && [ \"$SD_KEY_VALID\" != yes ]; then SD_ERROR=malformed_start_key; fi"
    );
    let _ = writeln!(s, "      if [ \"$SD_OLD_BOOT\" = yes ]; then");
    let _ = writeln!(s, "        SD_A=no; SD_B=no");
    let _ = writeln!(s, "      else");
    let _ = writeln!(s, "        case \"$SD_GROUP_RESULT\" in");
    let _ = writeln!(s, "          alive|absent) : ;;");
    let _ = writeln!(
        s,
        "          missing) [ -n \"$SD_ERROR\" ] || SD_ERROR=missing_process_group_id ;;"
    );
    let _ = writeln!(
        s,
        "          malformed) [ -n \"$SD_ERROR\" ] || SD_ERROR=malformed_process_group_id ;;"
    );
    let _ = writeln!(
        s,
        "          *) [ -n \"$SD_ERROR\" ] || SD_ERROR=process_group_liveness_unknown ;;"
    );
    let _ = writeln!(s, "        esac");
    let _ = writeln!(s, "        case \"$SD_SUPERVISOR_RESULT\" in");
    let _ = writeln!(s, "          alive|absent) : ;;");
    let _ = writeln!(
        s,
        "          missing) [ -n \"$SD_ERROR\" ] || SD_ERROR=missing_supervisor_process_group_id ;;"
    );
    let _ = writeln!(
        s,
        "          malformed) [ -n \"$SD_ERROR\" ] || SD_ERROR=malformed_supervisor_process_group_id ;;"
    );
    let _ = writeln!(
        s,
        "          *) [ -n \"$SD_ERROR\" ] || SD_ERROR=supervisor_liveness_unknown ;;"
    );
    let _ = writeln!(s, "        esac");
    // A running job must have published its identity key. Keep this as a
    // fallback after the group probes so a record missing both markers gets
    // the more direct missing-process-group diagnostic; a nonempty malformed
    // key was already diagnosed above and keeps its existing precedence.
    let _ = writeln!(
        s,
        "      if [ -z \"$SD_KEY_RAW\" ] && [ \"$SD_KEY_VALID\" != yes ] && [ -z \"$SD_ERROR\" ]; then SD_ERROR=malformed_start_key; fi"
    );
    let _ = writeln!(s, "      fi ;;");
    let _ = writeln!(s, "  esac");
    let _ = writeln!(s, "  if [ -n \"$SD_ERROR\" ]; then");
    let _ = writeln!(
        s,
        "    SD_A=yes; SD_B=yes; SD_LIVENESS=liveness=unknown:$SD_ERROR; SD_ANY_UNKNOWN=yes"
    );
    let _ = writeln!(s, "  fi");
    // The label is stripped of anything that would forge a field boundary. A
    // tag is user-authored, and one containing a tab would otherwise turn one
    // line into two fields the parser reads as something else.
    let _ = writeln!(
        s,
        "  SD_MF=$(tr -d '\\t\\r\\n' <\"$SD_D/manifest\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "  SD_GG=$(tr -d '\\t\\r\\n' <\"$SD_D/gang\" 2>/dev/null || echo '')"
    );
    // Whether this job holds any capacity at all. A zero-slot job takes no
    // lease, so the slot mutex cannot see it and `limits.max_tenants` is the
    // only thing that can — which needs the poll to say which jobs are
    // tenants, or counting them costs a `meta.json` read each.
    // `grep -q .` rather than `[ -s ]`: the file is written with `printf
    // '%s\\n'`, so a job holding no slots still has a one-byte file containing
    // a newline, and `-s` calls that non-empty. The first draft did, and
    // reported every tenant as a slot-holder — so the cap counted nothing.
    let _ = writeln!(
        s,
        "  if grep -q . \"$SD_D/slots\" 2>/dev/null; then SD_TN=no; else SD_TN=yes; fi"
    );
    let _ = writeln!(
        s,
        "  SD_TAG=$(tr -d '\\t\\r\\n' <\"$SD_D/tag\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(s, "  SD_COUNT=$((SD_COUNT + 1))");
    let _ = writeln!(
        s,
        "  printf 'job\\t%s\\t%s\\t%s\\t%s,%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n' \
         \"$SD_JOB\" \"$SD_ST\" \"$SD_PG\" \"$SD_A\" \"$SD_B\" \"$SD_KEY\" \
         \"$SD_MF\" \"$SD_GG\" \"$SD_TN\" \"$SD_TAG\" \"$SD_LIVENESS\" \"$SD_RUN_IDENTITY\""
    );
    let _ = writeln!(s, "}}");
    // The index for the cheap case, the retained job directories for the
    // exhaustive one. Listing `jobs/` is O(jobs) on a host that has run
    // thousands, which is exactly why it is not the default.
    let listing = match scope {
        PollScope::Active => job::ACTIVE_DIR,
        PollScope::All => "jobs",
    };
    let _ = writeln!(s, "if [ -d \"$SD_STATE/{listing}\" ]; then");
    let _ = writeln!(s, "  for SD_F in \"$SD_STATE/{listing}/\"*; do");
    let _ = writeln!(s, "    [ -e \"$SD_F\" ] || continue");
    let _ = writeln!(s, "    sd_report \"${{SD_F##*/}}\"");
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "fi");
    for id in extra {
        // Reported unconditionally: the caller asked about a specific job, and
        // a duplicate line costs a client nothing while a missing one costs it
        // the exit code.
        let _ = writeln!(s, "sd_report {}", render::sh_quote(id.as_str()));
    }
    // The footer proves that every requested row was emitted. The transport
    // uses exit 75 only when at least one complete row carries uncertainty.
    let _ = writeln!(s, "printf 'poll_complete\\t%s\\n' \"$SD_COUNT\"");
    let _ = writeln!(s, "if [ \"$SD_ANY_UNKNOWN\" = yes ]; then exit 75; fi");
    s
}

/// Claims `count` slots on a host, reporting which indices were won.
///
/// Occupancy is a target-side fact. Counting "jobs this client knows about"
/// double-books the moment a second client exists, and the documented topology
/// *has* several: an always-on drain client, a laptop, a phone, an MCP agent.
/// `mkdir` is atomic on POSIX, which makes it a real mutex with no daemon and
/// no lock server.
///
/// Two `mkdir`s rather than one plus a file write: the winner records ownership
/// by creating a uniquely-named child, so a loser can never observe a claimed
/// but empty directory and conclude the slot is free.
#[must_use]
pub fn claim_slots_script(state_root: &StateRoot, id: &JobId, count: u32, capacity: u32) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "SD_STATE={}", render::sh_quote(state_root.path()));
    let _ = writeln!(s, "SD_JOB={}", render::sh_quote(id.as_str()));
    // The absent-job probe and this claim are separate client calls. Claim an
    // id before scanning slots so concurrent retries cannot each reserve a
    // different GPU while racing to create the same job directory later.
    let _ = writeln!(s, "SD_CLAIM=\"$SD_STATE/claims/$SD_JOB\"");
    let _ = writeln!(s, "if ! mkdir -p \"$SD_STATE/claims\" 2>/dev/null; then");
    let _ = writeln!(s, "  printf 'result=indeterminate\\n'");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "if mkdir \"$SD_CLAIM\" 2>/dev/null; then :");
    let _ = writeln!(
        s,
        "elif [ -L \"$SD_CLAIM\" ] || [ ! -d \"$SD_CLAIM\" ]; then"
    );
    let _ = writeln!(s, "  printf 'result=indeterminate\\n'");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "else");
    let _ = writeln!(s, "  printf 'result=existing\\n'");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "if ! mkdir -p \"$SD_STATE/slots\" 2>/dev/null; then");
    let _ = writeln!(s, "  rmdir \"$SD_CLAIM\" 2>/dev/null || true");
    let _ = writeln!(s, "  printf 'result=indeterminate\\n'");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "SD_WANT={count}");
    let _ = writeln!(s, "SD_GOT=0");
    let _ = writeln!(s, "SD_LIST=''");
    let _ = writeln!(s, "SD_N=0");
    let _ = writeln!(
        s,
        "while [ \"$SD_GOT\" -lt \"$SD_WANT\" ] && [ \"$SD_N\" -lt {capacity} ]; do"
    );
    let _ = writeln!(s, "  SD_S=\"$SD_STATE/slots/$SD_N\"");
    let _ = writeln!(s, "  if mkdir \"$SD_S\" 2>/dev/null; then");
    // Count a slot only after its owner directory exists. A failed child
    // mkdir must give the freshly-created slot back; otherwise the claim
    // response says it owns capacity that no reclaimer or supervisor can
    // identify as this job.
    let _ = writeln!(s, "    if mkdir \"$SD_S/$SD_JOB\" 2>/dev/null; then");
    let _ = writeln!(s, "      SD_GOT=$((SD_GOT + 1))");
    let _ = writeln!(s, "      SD_LIST=\"$SD_LIST$SD_S\\n\"");
    let _ = writeln!(s, "    else");
    let _ = writeln!(s, "      rmdir \"$SD_S\" 2>/dev/null || true");
    let _ = writeln!(s, "    fi");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  SD_N=$((SD_N + 1))");
    let _ = writeln!(s, "done");
    // All or nothing. A job holding two of the three slots it needs is a
    // deadlock waiting for a second such job, and releasing on the spot is far
    // simpler than any ordering rule.
    let _ = writeln!(s, "if [ \"$SD_GOT\" -lt \"$SD_WANT\" ]; then");
    let _ = writeln!(
        s,
        "  printf '%b' \"$SD_LIST\" | while IFS= read -r SD_S; do"
    );
    let _ = writeln!(s, "    [ -n \"$SD_S\" ] || continue");
    let _ = writeln!(s, "    rmdir \"$SD_S/$SD_JOB\" 2>/dev/null || true");
    let _ = writeln!(s, "    rmdir \"$SD_S\" 2>/dev/null || true");
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "  rmdir \"$SD_CLAIM\" 2>/dev/null || true");
    let _ = writeln!(s, "  printf 'result=insufficient\\n'");
    let _ = writeln!(s, "  printf 'held=%s\\n' \"$SD_GOT\"");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "printf 'result=claimed\\n'");
    let _ = writeln!(s, "printf '%b' \"$SD_LIST\" | while IFS= read -r SD_S; do");
    let _ = writeln!(s, "  [ -n \"$SD_S\" ] || continue");
    let _ = writeln!(s, "  printf 'slot=%s\\n' \"$SD_S\"");
    let _ = writeln!(s, "done");
    s
}

/// Claims an idempotency token, or reports who already holds it.
///
/// Two `mkdir`s rather than a `mkdir` and a file write. The first settles who
/// won — it is atomic on POSIX — and the second records *which* job the winner
/// launched, as a uniquely-named child directory. A file write into a directory
/// that must first exist empty gives a loser a window in which it reads nothing
/// and concludes the token is free.
#[must_use]
pub fn claim_token_script(state_root: &StateRoot, digest: &str, owner: &str) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "SD_T={}",
        render::sh_quote(&state_root.token_dir(digest))
    );
    let _ = writeln!(s, "SD_OWNER={}", render::sh_quote(owner));
    let _ = writeln!(s, "mkdir -p \"${{SD_T%/*}}\" 2>/dev/null || true");
    let _ = writeln!(s, "if mkdir \"$SD_T\" 2>/dev/null; then");
    let _ = writeln!(s, "  mkdir \"$SD_T/$SD_OWNER\" 2>/dev/null || true");
    let _ = writeln!(s, "  printf 'result=won\\n'");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "fi");
    // Someone else won. Their record is a child directory; if it is not there
    // yet they are mid-claim, and `pending` tells the caller to retry rather
    // than to report an unusable "already submitted, id unknown".
    let _ = writeln!(s, "for SD_C in \"$SD_T/\"*; do");
    let _ = writeln!(s, "  [ -e \"$SD_C\" ] || continue");
    let _ = writeln!(s, "  printf 'result=lost\\nowner=%s\\n' \"${{SD_C##*/}}\"");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "printf 'result=pending\\n'");
    s
}

/// Parses [`claim_token_script`] output.
#[must_use]
pub fn parse_token_claim(stdout: &str) -> TokenClaim {
    use crate::token::TokenClaim;

    let mut owner = None;
    let mut result = "";
    for line in stdout.lines() {
        let line = line.trim();
        if let Some(v) = line.strip_prefix("owner=") {
            owner = Some(v.to_owned());
        } else if let Some(v) = line.strip_prefix("result=") {
            result = claim_result(v);
        }
    }
    match (result, owner) {
        ("won", _) => TokenClaim::Won,
        ("lost", Some(owner)) => TokenClaim::Lost { owner },
        _ => TokenClaim::Pending,
    }
}

/// A claim script's `result=` value, with anything unknown read as pending.
fn claim_result(value: &str) -> &'static str {
    match value {
        "won" => "won",
        "lost" => "lost",
        _ => "pending",
    }
}

/// Reports whether a token is already claimed here, without claiming it.
///
/// The fleet sweep uses this when a token's home host is unreachable: absence
/// on one machine is not evidence of absence, and assuming it is would launch
/// the duplicate the token exists to prevent.
#[must_use]
pub fn token_lookup_script(state_root: &StateRoot, digest: &str) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "SD_T={}",
        render::sh_quote(&state_root.token_dir(digest))
    );
    let _ = writeln!(
        s,
        "[ -d \"$SD_T\" ] || {{ printf 'result=absent\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "for SD_C in \"$SD_T/\"*; do");
    let _ = writeln!(s, "  [ -e \"$SD_C\" ] || continue");
    let _ = writeln!(s, "  printf 'result=lost\\nowner=%s\\n' \"${{SD_C##*/}}\"");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "printf 'result=pending\\n'");
    s
}

/// Reclaims a lease whose owner is gone.
///
/// Not a `rm -rf`. Between reading a lease's owner and deleting it, that owner
/// may have released and a *new* job claimed the slot — and `rm -rf` would then
/// destroy a live lease. Reclaim atomically renames only the owner's child
/// into a tomb, after which the reclaimer can remove that child. An empty
/// parent is removed with `rmdir`, preserving shared tenant reservations and
/// any new owner that replaced an ordinary slot during the ownership check.
///
/// The liveness re-check and the rename are in the same exec, for the same
/// reason a cancel's are: split across two round trips, the window in which the
/// owner could come back to life widens to a full RTT for no benefit.
#[must_use]
pub fn reclaim_slot_script(
    state_root: &StateRoot,
    slot: &str,
    owner: &JobId,
    tomb_name: &str,
) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "SD_S={}", render::sh_quote(slot));
    let _ = writeln!(s, "SD_STATE={}", render::sh_quote(state_root.path()));
    let _ = writeln!(s, "SD_JOB={}", render::sh_quote(owner.as_str()));
    let _ = writeln!(s, "SD_TOMB={}", render::sh_quote(&state_root.tomb_dir()));
    let _ = writeln!(s, "SD_NAME={}", render::sh_quote(tomb_name));
    let _ = writeln!(
        s,
        "[ -d \"$SD_S\" ] || {{ printf 'result=absent\\n'; exit 0; }}"
    );
    // Someone else's lease. Leaving it alone is the whole point of checking.
    let _ = writeln!(
        s,
        "[ -d \"$SD_S/$SD_JOB\" ] || {{ printf 'result=not_owner\\n'; exit 0; }}"
    );
    // A caller may be behind the target by several round trips, and the
    // public method is also callable directly. A fresh `launching` record has
    // no published process group yet and must retain its lease. `running` and
    // `killing` are allowed through to the positive liveness proof because a
    // reboot or a dead supervisor leaves the target status behind while the
    // reader's reconcile result is already `lost`.
    let _ = writeln!(
        s,
        "SD_STATUS=$(cat \"$SD_STATE/jobs/$SD_JOB/status\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "case \"$SD_STATUS\" in lost|running|killing) : ;; *) printf 'result=not_lost\\n'; exit 0 ;; esac"
    );
    // Re-check the owner here rather than trusting the caller's reconcile: the
    // client decided this job was lost some round trips ago.
    let _ = writeln!(
        s,
        "SD_PG=$(cat \"$SD_STATE/jobs/$SD_JOB/pgid\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "SD_NOW=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "SD_KEY=$(cat \"$SD_STATE/jobs/$SD_JOB/start_key\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(s, "SD_KEY_BOOT=${{SD_KEY%% *}}");
    let _ = writeln!(s, "SD_KEY_TICKS=${{SD_KEY#* }}");
    let _ = writeln!(s, "SD_KEY_VALID=no");
    // A boot mismatch is positive absence only when the recorded identity is
    // complete. For example, `garbage` must not become an old boot merely
    // because `${{SD_KEY%% *}}` returns the whole malformed value; with a
    // missing PGID that would otherwise free a live owner's lease.
    let _ = writeln!(s, "case \"$SD_KEY\" in");
    let _ = writeln!(s, "  *\" \"*)");
    let _ = writeln!(s, "    case \"$SD_KEY_BOOT\" in");
    let _ = writeln!(s, "      ''|*[![:print:]]*) : ;; ");
    let _ = writeln!(
        s,
        "      *) case \"$SD_KEY_TICKS\" in ''|*[!0-9]*) : ;; *) SD_KEY_VALID=yes ;; esac ;;"
    );
    let _ = writeln!(s, "    esac ;; ");
    let _ = writeln!(s, "esac");
    let _ = writeln!(s, "SD_ABSENT=no");
    // A recorded job from another boot cannot still own a process on this
    // boot. This is positive absence even when the old PGID marker was lost.
    let _ = writeln!(
        s,
        "if [ \"$SD_KEY_VALID\" = yes ] && [ -n \"$SD_NOW\" ] && [ \"$SD_KEY_BOOT\" != unknown ] && [ \"$SD_NOW\" != unknown ] && [ \"$SD_KEY_BOOT\" != \"$SD_NOW\" ]; then SD_ABSENT=yes; fi"
    );
    let _ = writeln!(s, "SD_GROUP_RESULT=missing");
    let _ = writeln!(s, "if [ \"$SD_ABSENT\" != yes ]; then");
    let _ = writeln!(s, "  case \"$SD_PG\" in");
    let _ = writeln!(s, "    '') SD_GROUP_RESULT=missing ;;");
    let _ = writeln!(s, "    0*|*[!0-9]*) SD_GROUP_RESULT=malformed ;;");
    let _ = writeln!(s, "    *)");
    render::append_process_group_probe(&mut s, "SD_GROUP_RESULT", "SD_PG", "      ");
    let _ = writeln!(s, "      ;;");
    let _ = writeln!(s, "  esac");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "case \"$SD_ABSENT:$SD_GROUP_RESULT\" in");
    let _ = writeln!(s, "  yes:*) : ;;");
    let _ = writeln!(s, "  no:absent) : ;;");
    let _ = writeln!(s, "  no:alive) printf 'result=owner_alive\\n'; exit 0 ;;");
    let _ = writeln!(s, "  *) printf 'result=owner_unknown\\n'; exit 0 ;;");
    let _ = writeln!(s, "esac");
    let _ = writeln!(s, "mkdir -p \"$SD_TOMB\" 2>/dev/null || true");
    let _ = writeln!(
        s,
        "if mv \"$SD_S/$SD_JOB\" \"$SD_TOMB/$SD_NAME\" 2>/dev/null; then"
    );
    // Only now, holding the only reference, is destruction safe.
    let _ = writeln!(s, "  rm -rf \"$SD_TOMB/$SD_NAME\" 2>/dev/null || true");
    let _ = writeln!(s, "  rmdir \"$SD_S\" 2>/dev/null || true");
    let _ = writeln!(s, "  printf 'result=reclaimed\\n'");
    let _ = writeln!(s, "else");
    let _ = writeln!(s, "  printf 'result=raced\\n'");
    let _ = writeln!(s, "fi");
    s
}

/// What a reclaim attempt did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reclaim {
    /// The lease was moved aside and dropped.
    Reclaimed,
    /// The lease was already gone.
    Absent,
    /// A different job holds it now; nothing was touched.
    NotOwner,
    /// The owner's process group is alive after all; nothing was touched.
    OwnerAlive,
    /// The target could not establish that the owner is absent; nothing was
    /// touched and the lease must remain held.
    OwnerUnknown,
    /// The target record is not in `lost` state; nothing was touched.
    NotLost,
    /// Another reclaimer won the rename.
    Raced,
}

/// Parses [`reclaim_slot_script`] output.
#[must_use]
pub fn parse_reclaim(stdout: &str) -> Reclaim {
    for line in stdout.lines() {
        if let Some(value) = line.trim().strip_prefix("result=") {
            return match value {
                "reclaimed" => Reclaim::Reclaimed,
                "absent" => Reclaim::Absent,
                "not_owner" => Reclaim::NotOwner,
                "owner_alive" => Reclaim::OwnerAlive,
                "owner_unknown" => Reclaim::OwnerUnknown,
                "not_lost" => Reclaim::NotLost,
                _ => Reclaim::Raced,
            };
        }
    }
    Reclaim::Raced
}

/// Lists jobs belonging to *other* UNIX users on a host.
///
/// The state root is per user, so the slot lease excludes this user's other
/// clients and nobody else's. On a lab machine shared under separate accounts
/// two people can hold a lease on the same physical GPU and both be right —
/// the actual remedy for that is `strict_gpu`, the foreign-process check, not
/// this listing. What this gives is the human answer to "who else is on this
/// box", which is usually enough to go and ask them.
///
/// Home directories that cannot be read are counted rather than skipped
/// silently: on most systems most of them will be unreadable, and a listing
/// that says "nobody" when it means "I could not look" is worse than useless.
#[must_use]
pub fn foreign_jobs_script(own_home: &str) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "SD_MINE={}",
        render::sh_quote(own_home.trim_end_matches('/'))
    );
    let _ = writeln!(s, "SD_DENIED=0");
    let _ = writeln!(s, "for SD_H in /home/*/ /Users/*/; do");
    let _ = writeln!(s, "  [ -d \"$SD_H\" ] || continue");
    let _ = writeln!(s, "  SD_H=${{SD_H%/}}");
    let _ = writeln!(s, "  [ \"$SD_H\" != \"$SD_MINE\" ] || continue");
    let _ = writeln!(s, "  SD_R=\"$SD_H/.local/state/spacedeck\"");
    let _ = writeln!(s, "  if [ -d \"$SD_R\" ] && [ ! -r \"$SD_R\" ]; then");
    let _ = writeln!(s, "    SD_DENIED=$((SD_DENIED + 1)); continue");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  [ -d \"$SD_R\" ] || continue");
    let _ = writeln!(s, "  for SD_M in \"$SD_R\"/*; do");
    let _ = writeln!(s, "    [ -d \"$SD_M/active\" ] || continue");
    let _ = writeln!(s, "    for SD_F in \"$SD_M/active/\"*; do");
    let _ = writeln!(s, "      [ -e \"$SD_F\" ] || continue");
    let _ = writeln!(s, "      SD_J=${{SD_F##*/}}");
    let _ = writeln!(
        s,
        "      SD_ST=$(cat \"$SD_M/jobs/$SD_J/status\" 2>/dev/null || echo unknown)"
    );
    let _ = writeln!(
        s,
        "      printf 'foreign\\t%s\\t%s\\t%s\\n' \"${{SD_H##*/}}\" \"$SD_J\" \"$SD_ST\""
    );
    let _ = writeln!(s, "    done");
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "printf 'denied\\t%s\\n' \"$SD_DENIED\"");
    s
}

/// One other user's job, as [`foreign_jobs_script`] reported it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignJob {
    /// The UNIX user whose home it was found under.
    pub owner: String,
    /// The job id.
    pub job_id: String,
    /// Its recorded status, unreconciled — this client cannot verify another
    /// user's process group.
    pub status: String,
}

/// Foreign-user jobs found on a host and the count of unreadable home
/// directories.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ForeignJobsRead {
    /// Jobs reported under other users' homes.
    pub jobs: Vec<ForeignJob>,
    /// Number of home directories that refused a read.
    pub denied: u32,
}

/// Parses [`foreign_jobs_script`] output: the jobs, and how many homes were
/// unreadable.
#[must_use]
pub fn parse_foreign_jobs(stdout: &str) -> ForeignJobsRead {
    let mut jobs = Vec::new();
    let mut denied = 0;
    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("denied\t") {
            denied = rest.trim().parse().unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("foreign\t") {
            let fields: Vec<&str> = rest.split('\t').collect();
            if fields.len() >= 3 {
                jobs.push(ForeignJob {
                    owner: fields[0].to_owned(),
                    job_id: fields[1].to_owned(),
                    status: fields[2].trim().to_owned(),
                });
            }
        }
    }
    ForeignJobsRead { jobs, denied }
}

/// Builds the complete stdin frame for manifest persistence.
///
/// The frame keeps the command string free of manifest bytes. A target reads
/// the declared number of bytes, verifies the matching trailer and verifies
/// EOF before publishing the replacement. Raw bytes remain exact, including
/// a final newline or non-ASCII text.
#[must_use]
pub fn manifest_stdin_payload(toml: &str) -> Vec<u8> {
    let bytes = toml.as_bytes();
    let mut payload = format!("SPACEDECK_MANIFEST_V1 {}\n", bytes.len()).into_bytes();
    payload.extend_from_slice(bytes);
    payload.extend_from_slice(format!("SPACEDECK_MANIFEST_END {}\n", bytes.len()).as_bytes());
    payload
}

/// Stores a manifest's own text on a target, so `resume` works from anywhere.
///
/// The record lives on a *target* rather than in the client's state directory
/// for the same reason a job's does: the machine that submits a manifest
/// is often not the machine that picks it back up. A laptop starts a sweep, the
/// laptop closes, and the drain resumes from the always-on host — which has
/// never seen the manifest file.
///
/// Complete bytes arrive on stdin through [`manifest_stdin_payload`], never in
/// the command string. The target verifies an exact length, trailer and EOF
/// before atomically replacing the old complete record.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn store_manifest_script(
    state_root: &StateRoot,
    manifest_id: &str,
    toml: &str,
    decode_flag: &str,
) -> String {
    let expected = toml.len();
    let manifest_dir = state_root.manifest_dir(manifest_id);
    let mut s = String::new();
    let _ = writeln!(s, "set -e");
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_M={}", render::sh_quote(&manifest_dir));
    let _ = writeln!(s, "SD_FILE=\"$SD_M/manifest.toml\"");
    let _ = writeln!(s, "SD_LEN={expected}");
    let _ = writeln!(s, "SD_MAX={MANIFEST_FRAME_CEILING}");
    // Kept as a capability comment for callers that still pass the probed
    // spelling. Manifest bytes are raw stdin data now; no base64 decoder is
    // involved in this write path.
    let _ = writeln!(
        s,
        "# manifest decoder base64 {decode_flag} (unused for framed stdin)"
    );
    let _ = writeln!(s, "SD_TMP=''");
    let _ = writeln!(s, "SD_FRAME=''");
    let _ = writeln!(
        s,
        "sd_fail() {{ [ -z \"$SD_TMP\" ] || rm -f \"$SD_TMP\" 2>/dev/null || :; [ -z \"$SD_FRAME\" ] || rm -f \"$SD_FRAME\" 2>/dev/null || :; printf 'result=failed\\n'; exit 1; }}"
    );
    // `stat` has two supported format spellings: GNU/BSD userlands disagree
    // on the option, while both expose the numeric owner with `%u`. Refuse
    // when neither spelling is available rather than treating an unreadable
    // owner as a match. The check runs before chmod and again before mv.
    let _ = writeln!(s, "SD_UID=$(id -u 2>/dev/null) || sd_fail");
    let _ = writeln!(s, "case \"$SD_UID\" in ''|*[!0-9]*) sd_fail ;; esac");
    let _ = writeln!(s, "sd_owner_uid() {{");
    let _ = writeln!(
        s,
        "  SD_OWNER=$(stat -c %u \"$1\" 2>/dev/null) || SD_OWNER=''"
    );
    let _ = writeln!(s, "  case \"$SD_OWNER\" in");
    let _ = writeln!(
        s,
        "    ''|*[!0-9]*) SD_OWNER=$(stat -f %u \"$1\" 2>/dev/null) || return 1 ;;"
    );
    let _ = writeln!(s, "  esac");
    let _ = writeln!(s, "  case \"$SD_OWNER\" in ''|*[!0-9]*) return 1 ;; esac");
    let _ = writeln!(s, "  printf '%s\\n' \"$SD_OWNER\"");
    let _ = writeln!(s, "}}");
    let _ = writeln!(s, "sd_require_owner() {{");
    let _ = writeln!(s, "  SD_OWNER=$(sd_owner_uid \"$1\") || return 1");
    let _ = writeln!(s, "  [ \"$SD_OWNER\" = \"$SD_UID\" ]");
    let _ = writeln!(s, "}}");
    let _ = writeln!(s, "sd_check_dir() {{");
    let _ = writeln!(s, "  [ -L \"$1\" ] && return 1");
    let _ = writeln!(s, "  [ -e \"$1\" ] || return 0");
    let _ = writeln!(s, "  [ -d \"$1\" ] || return 1");
    let _ = writeln!(s, "  sd_require_owner \"$1\"");
    let _ = writeln!(s, "}}");
    let _ = writeln!(s, "sd_check_file() {{");
    let _ = writeln!(s, "  [ -L \"$1\" ] && return 1");
    let _ = writeln!(s, "  [ -e \"$1\" ] || return 0");
    let _ = writeln!(s, "  [ -f \"$1\" ] || return 1");
    let _ = writeln!(s, "  sd_require_owner \"$1\"");
    let _ = writeln!(s, "}}");
    let _ = writeln!(
        s,
        "case \"$SD_LEN\" in ''|*[!0-9]*) SD_TMP=''; sd_fail ;; esac"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_LEN\" -le \"$SD_MAX\" ] 2>/dev/null || {{ SD_TMP=''; sd_fail; }}"
    );
    // Repair ordinary pre-existing paths to the private modes required by the
    // protocol, while refusing symlink, type and ownership anomalies.
    let _ = writeln!(s, "sd_check_dir \"$SD_M\" || {{ SD_TMP=''; sd_fail; }}");
    let _ = writeln!(
        s,
        "mkdir -p \"$SD_M\" 2>/dev/null || {{ SD_TMP=''; sd_fail; }}"
    );
    let _ = writeln!(s, "sd_check_dir \"$SD_M\" || {{ SD_TMP=''; sd_fail; }}");
    let _ = writeln!(
        s,
        "chmod 700 \"$SD_M\" 2>/dev/null || {{ SD_TMP=''; sd_fail; }}"
    );
    let _ = writeln!(s, "sd_check_file \"$SD_FILE\" || {{ SD_TMP=''; sd_fail; }}");
    let _ = writeln!(
        s,
        "[ -e \"$SD_FILE\" ] && {{ [ -f \"$SD_FILE\" ] || {{ SD_TMP=''; sd_fail; }}; chmod 600 \"$SD_FILE\" 2>/dev/null || {{ SD_TMP=''; sd_fail; }}; }} || :"
    );
    // The frame boundaries are fixed by the already-bound length. Read those
    // exact byte counts into a private temporary and only then use `read` on
    // the known ASCII line. The byte-count check after removing NULs prevents
    // shells that silently discard NUL from accepting a changed boundary.
    let _ = writeln!(s, "SD_HEADER_EXPECTED=\"SPACEDECK_MANIFEST_V1 $SD_LEN\"");
    let _ = writeln!(
        s,
        "SD_HEADER_LEN=$(printf '%s\\n' \"$SD_HEADER_EXPECTED\" | wc -c | tr -d '[:space:]') || sd_fail"
    );
    let _ = writeln!(s, "SD_FRAME_PATH=\"$SD_M/.manifest.toml.frame.$$\"");
    let _ = writeln!(
        s,
        "if (set -C; : >\"$SD_FRAME_PATH\") 2>/dev/null; then SD_FRAME=\"$SD_FRAME_PATH\"; else SD_FRAME_PATH=''; sd_fail; fi"
    );
    let _ = writeln!(
        s,
        "dd bs=1 count=\"$SD_HEADER_LEN\" 2>/dev/null >\"$SD_FRAME\" || sd_fail"
    );
    let _ = writeln!(
        s,
        "SD_GOT=$(wc -c <\"$SD_FRAME\" | tr -d '[:space:]') || sd_fail"
    );
    let _ = writeln!(s, "[ \"$SD_GOT\" = \"$SD_HEADER_LEN\" ] || sd_fail");
    let _ = writeln!(
        s,
        "SD_NO_NUL=$(tr -d '\\000' <\"$SD_FRAME\" | wc -c | tr -d '[:space:]') || sd_fail"
    );
    let _ = writeln!(s, "[ \"$SD_NO_NUL\" = \"$SD_GOT\" ] || sd_fail");
    let _ = writeln!(s, "IFS= read -r SD_HEADER <\"$SD_FRAME\" || sd_fail");
    let _ = writeln!(s, "[ \"$SD_HEADER\" = \"$SD_HEADER_EXPECTED\" ] || sd_fail");

    // Exclusive creation makes concurrent writers fail rather than sharing a
    // temporary file. Keep SD_TMP empty until creation succeeds so a failed
    // collision cannot remove another writer's file. dd consumes exactly the
    // declared byte count; wc catches a short read that dd reports with exit
    // zero.
    let _ = writeln!(s, "SD_TMP_PATH=\"$SD_M/.manifest.toml.tmp.$$\"");
    let _ = writeln!(
        s,
        "if (set -C; : >\"$SD_TMP_PATH\") 2>/dev/null; then SD_TMP=\"$SD_TMP_PATH\"; else SD_TMP_PATH=''; sd_fail; fi"
    );
    let _ = writeln!(
        s,
        "dd bs=1 count=\"$SD_LEN\" 2>/dev/null >\"$SD_TMP\" || sd_fail"
    );
    let _ = writeln!(
        s,
        "SD_GOT=$(wc -c <\"$SD_TMP\" | tr -d '[:space:]') || sd_fail"
    );
    let _ = writeln!(s, "[ \"$SD_GOT\" = \"$SD_LEN\" ] || sd_fail");
    let _ = writeln!(s, "SD_TRAILER_EXPECTED=\"SPACEDECK_MANIFEST_END $SD_LEN\"");
    let _ = writeln!(
        s,
        "SD_TRAILER_LEN=$(printf '%s\\n' \"$SD_TRAILER_EXPECTED\" | wc -c | tr -d '[:space:]') || sd_fail"
    );
    let _ = writeln!(
        s,
        "dd bs=1 count=\"$SD_TRAILER_LEN\" 2>/dev/null >\"$SD_FRAME\" || sd_fail"
    );
    let _ = writeln!(
        s,
        "SD_GOT=$(wc -c <\"$SD_FRAME\" | tr -d '[:space:]') || sd_fail"
    );
    let _ = writeln!(s, "[ \"$SD_GOT\" = \"$SD_TRAILER_LEN\" ] || sd_fail");
    let _ = writeln!(
        s,
        "SD_NO_NUL=$(tr -d '\\000' <\"$SD_FRAME\" | wc -c | tr -d '[:space:]') || sd_fail"
    );
    let _ = writeln!(s, "[ \"$SD_NO_NUL\" = \"$SD_GOT\" ] || sd_fail");
    let _ = writeln!(s, "IFS= read -r SD_END <\"$SD_FRAME\" || sd_fail");
    let _ = writeln!(s, "[ \"$SD_END\" = \"$SD_TRAILER_EXPECTED\" ] || sd_fail");
    // Reading one byte into the framing temp makes EOF byte-exact, including a
    // NUL that a shell `read` would silently discard.
    let _ = writeln!(s, "dd bs=1 count=1 2>/dev/null >\"$SD_FRAME\" || sd_fail");
    let _ = writeln!(
        s,
        "SD_EXTRA=$(wc -c <\"$SD_FRAME\" | tr -d '[:space:]') || sd_fail"
    );
    let _ = writeln!(s, "[ \"$SD_EXTRA\" = 0 ] || sd_fail");
    let _ = writeln!(s, "rm -f \"$SD_FRAME\" 2>/dev/null || sd_fail");
    let _ = writeln!(s, "SD_FRAME=''");
    let _ = writeln!(s, "chmod 600 \"$SD_TMP\" 2>/dev/null || sd_fail");
    let _ = writeln!(s, "sd_check_dir \"$SD_M\" || sd_fail");
    let _ = writeln!(s, "sd_check_file \"$SD_FILE\" || sd_fail");
    let _ = writeln!(s, "mv \"$SD_TMP\" \"$SD_FILE\" 2>/dev/null || sd_fail");
    let _ = writeln!(s, "SD_TMP=''");
    let _ = writeln!(s, "if printf '%s\\n' result=stored >/dev/null 2>&1; then");
    let _ = writeln!(s, "  printf 'result=stored\\n'");
    let _ = writeln!(s, "fi");
    s
}

/// Reads back a stored manifest, base64-encoded so its bytes survive.
#[must_use]
pub fn read_manifest_script(state_root: &StateRoot, manifest_id: &str) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "SD_M={}",
        render::sh_quote(&state_root.manifest_dir(manifest_id))
    );
    let _ = writeln!(
        s,
        "[ -f \"$SD_M/manifest.toml\" ] || {{ printf 'result=absent\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "printf 'result=found\\n'");
    let _ = writeln!(s, "printf 'data='");
    let _ = writeln!(s, "base64 <\"$SD_M/manifest.toml\" | tr -d '\\n'");
    let _ = writeln!(s, "printf '\\n'");
    s
}

/// Parses [`read_manifest_script`] output into the manifest's text.
///
/// `Ok(None)` only for the script's own `result=absent`; any other answer
/// that is not a decodable `result=found` copy is an error naming what was
/// wrong, because a reply that did not say "absent" is not an absence.
///
/// # Errors
///
/// A sentence for a missing `result` line, more than one of them (the script
/// prints exactly one, so several are a malformed reply), a `found` answer
/// without data, or data that is not base64 of UTF-8 text.
pub fn parse_stored_manifest(stdout: &str) -> Result<Option<String>, String> {
    let mut lines = stdout.lines().map(str::trim);
    let mut results = lines.clone().filter_map(|l| l.strip_prefix("result="));
    let result = results.next();
    if results.next().is_some() {
        return Err("more than one result line".to_owned());
    }
    match result {
        Some("absent") => return Ok(None),
        Some("found") => {}
        Some(other) => return Err(format!("unknown result {other:?}")),
        None => return Err("no result line".to_owned()),
    }
    let encoded = lines
        .find_map(|l| l.strip_prefix("data="))
        .ok_or_else(|| "a found manifest without data".to_owned())?;
    let bytes = general_purpose::STANDARD
        .decode(encoded)
        .map_err(|e| format!("manifest data is not base64: {e}"))?;
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| "manifest data is not UTF-8".to_owned())
}

/// Lists the slot indices currently leased on a host.
///
/// Occupancy is read from the target rather than remembered by the client,
/// because the documented topology has several clients — an always-on drain
/// client, a laptop, a phone, an MCP agent — and client-local counting
/// double-books the moment the second one exists.
#[must_use]
pub fn occupancy_script(state_root: &StateRoot) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "SD_STATE={}", render::sh_quote(state_root.path()));
    let _ = writeln!(s, "if [ -d \"$SD_STATE/slots\" ]; then");
    let _ = writeln!(s, "  for SD_S in \"$SD_STATE/slots/\"*; do");
    let _ = writeln!(s, "    [ -d \"$SD_S\" ] || continue");
    let _ = writeln!(s, "    printf 'slot=%s\\n' \"${{SD_S##*/}}\"");
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "fi");
    s
}

/// Removes finished job directories older than `days`.
///
/// The architecture says "job dirs older than a retention window are garbage-collected on
/// next contact", and nothing collected anything. Two consequences, and the
/// second is the one that matters: a host accumulates every job directory it
/// has ever run, each holding logs capped at 256 MiB — and each holding the
/// mode-0600 `env` file, so a forwarded `WANDB_API_KEY` sits at rest on every
/// target indefinitely. The architecture's own caveat bounds that exposure by "the retention
/// window", which did not exist.
///
/// Three guards, because this deletes things:
///
/// * **Only directories the supervisor marked `ended`.** That file is written
///   in the epilogue, after the payload's process group has drained, so its
///   presence means the job is over — not merely that its status looks
///   terminal to a reader.
/// * **Never anything in the active index.** A belt-and-braces second check:
///   an active entry and a missing `ended` should coincide, and if they ever
///   disagree the safe reading is "still running".
/// * **Age from `find -mtime`, in whole days.** `-mtime` is POSIX; `-mmin` is
///   not, and `stat`'s format flags differ between GNU and BSD — this module
///   avoids both elsewhere and avoids them here.
#[must_use]
pub fn prune_script(state_root: &StateRoot, days: u32) -> String {
    let mut s = String::new();
    let active_dir = job::ACTIVE_DIR;
    let _ = writeln!(s, "SD_STATE={}", render::sh_quote(state_root.path()));
    let _ = writeln!(s, "SD_N=0");
    let _ = writeln!(s, "SD_SEEN=0");
    append_legacy_prune_identity_check(&mut s);
    let _ = writeln!(s, "if [ -d \"$SD_STATE/jobs\" ]; then");
    let _ = writeln!(s, "  for SD_D in \"$SD_STATE/jobs/\"*; do");
    let _ = writeln!(s, "    [ -d \"$SD_D\" ] && [ ! -L \"$SD_D\" ] || continue");
    let _ = writeln!(s, "    SD_J=${{SD_D##*/}}");
    let _ = writeln!(s, "    [ -e \"$SD_STATE/{active_dir}/$SD_J\" ] && continue");
    let _ = writeln!(
        s,
        "    [ -f \"$SD_D/ended\" ] && [ ! -L \"$SD_D/ended\" ] || continue"
    );
    let _ = writeln!(
        s,
        "    [ -n \"$(find \"$SD_D/ended\" -mtime +{days} 2>/dev/null)\" ] || continue"
    );
    let _ = writeln!(
        s,
        "    SD_SEEN=$((SD_SEEN + 1)); [ \"$SD_SEEN\" -le {MAX_PRUNE_CANDIDATES} ] || exit 73"
    );
    let _ = writeln!(
        s,
        "    sd_legacy \"$SD_D\" || {{ printf '%s\\n' 'eligible job identity is not verified legacy' >&2; exit 74; }}"
    );
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "  SD_SEEN=0");
    let _ = writeln!(s, "  for SD_D in \"$SD_STATE/jobs/\"*; do");
    let _ = writeln!(s, "    [ -d \"$SD_D\" ] && [ ! -L \"$SD_D\" ] || continue");
    let _ = writeln!(s, "    SD_J=${{SD_D##*/}}");
    // Still indexed as active: leave it alone whatever its age.
    let _ = writeln!(s, "    [ -e \"$SD_STATE/{active_dir}/$SD_J\" ] && continue");
    // No `ended` file: the supervisor never finished, so this is either a live
    // job or one whose outcome is still worth reading.
    let _ = writeln!(
        s,
        "    [ -f \"$SD_D/ended\" ] && [ ! -L \"$SD_D/ended\" ] || continue"
    );
    let _ = writeln!(
        s,
        "    [ -n \"$(find \"$SD_D/ended\" -mtime +{days} 2>/dev/null)\" ] || continue"
    );
    let _ = writeln!(
        s,
        "    SD_SEEN=$((SD_SEEN + 1)); [ \"$SD_SEEN\" -le {MAX_PRUNE_CANDIDATES} ] || exit 73"
    );
    let _ = writeln!(
        s,
        "    sd_legacy \"$SD_D\" || {{ printf '%s\\n' 'eligible job identity is not verified legacy' >&2; exit 74; }}"
    );
    let _ = writeln!(
        s,
        "    rm -rf \"$SD_D\" 2>/dev/null && [ ! -e \"$SD_D\" ] && SD_N=$((SD_N + 1)) || exit 78"
    );
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "printf 'pruned=%s\\n' \"$SD_N\"");
    s
}

fn append_legacy_prune_identity_check(s: &mut String) {
    let _ = writeln!(s, "sd_legacy() {{");
    let _ = writeln!(s, "  SD_D=$1");
    let _ = writeln!(
        s,
        "  [ -d \"$SD_D\" ] && [ ! -L \"$SD_D\" ] && [ -f \"$SD_D/meta.json\" ] && [ ! -L \"$SD_D/meta.json\" ] || return 1"
    );
    let _ = writeln!(
        s,
        "  SD_SCHEMA=$(sed -n '1s/.*\\\"schema\\\"[[:space:]]*:[[:space:]]*\\\"\\([^\\\"]*\\)\\\".*/\\1/p' \"$SD_D/meta.json\" 2>/dev/null)"
    );
    let _ = writeln!(
        s,
        "  SD_META_JOB=$(sed -n '1s/.*\\\"job_id\\\"[[:space:]]*:[[:space:]]*\\\"\\([^\\\"]*\\)\\\".*/\\1/p' \"$SD_D/meta.json\" 2>/dev/null); [ \"$SD_META_JOB\" = \"${{SD_D##*/}}\" ] || return 1"
    );
    let _ = writeln!(
        s,
        "  SD_HAS_RUN=$(sed -n '1s/.*\\\"run_id\\\"[[:space:]]*:.*/yes/p' \"$SD_D/meta.json\" 2>/dev/null)"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_SCHEMA\" = {} ] && [ -z \"$SD_HAS_RUN\" ] || return 1",
        render::sh_quote(contract::SCHEMA)
    );
    let _ = writeln!(
        s,
        "  if [ -e \"$SD_D/run_identity\" ] || [ -L \"$SD_D/run_identity\" ]; then"
    );
    let _ = writeln!(
        s,
        "    [ -f \"$SD_D/run_identity\" ] && [ ! -L \"$SD_D/run_identity\" ] || return 1"
    );
    let _ = writeln!(
        s,
        "    [ \"$(cat \"$SD_D/run_identity\" 2>/dev/null)\" = legacy ] || return 1"
    );
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  return 0; }}");
}

/// Parses [`prune_script`] output.
#[must_use]
pub fn parse_prune(stdout: &str) -> usize {
    stdout
        .lines()
        .find_map(|l| l.trim().strip_prefix("pruned="))
        .and_then(|n| n.trim().parse().ok())
        .unwrap_or(0)
}

/// Lists bounded target-side retention candidates with exact run identity.
#[cfg(any(feature = "system", test))]
#[must_use]
pub(crate) fn prune_candidates_script(state_root: &StateRoot, days: u32) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "SD_STATE={}", render::sh_quote(state_root.path()));
    let _ = writeln!(s, "SD_N=0");
    let _ = writeln!(s, "printf 'prune-candidates-v1\\n'");
    let _ = writeln!(s, "sd_identity() {{");
    let _ = writeln!(s, "  SD_D=$1; SD_ID=unknown");
    let _ = writeln!(
        s,
        "  [ -d \"$SD_D\" ] && [ ! -L \"$SD_D\" ] || {{ printf '%s\\n' unknown; return; }}"
    );
    let _ = writeln!(
        s,
        "  [ -f \"$SD_D/meta.json\" ] && [ ! -L \"$SD_D/meta.json\" ] || {{ printf '%s\\n' unknown; return; }}"
    );
    let _ = writeln!(
        s,
        "  SD_SCHEMA=$(sed -n '1s/.*\\\"schema\\\"[[:space:]]*:[[:space:]]*\\\"\\([^\\\"]*\\)\\\".*/\\1/p' \"$SD_D/meta.json\" 2>/dev/null)"
    );
    let _ = writeln!(
        s,
        "  SD_META_JOB=$(sed -n '1s/.*\\\"job_id\\\"[[:space:]]*:[[:space:]]*\\\"\\([^\\\"]*\\)\\\".*/\\1/p' \"$SD_D/meta.json\" 2>/dev/null); [ \"$SD_META_JOB\" = \"${{SD_D##*/}}\" ] || {{ printf '%s\\n' unknown; return; }}"
    );
    let _ = writeln!(
        s,
        "  SD_RUN=$(sed -n '1s/.*\\\"run_id\\\"[[:space:]]*:[[:space:]]*\\\"\\([^\\\"]*\\)\\\".*/\\1/p' \"$SD_D/meta.json\" 2>/dev/null)"
    );
    let _ = writeln!(
        s,
        "  SD_HAS_RUN=$(sed -n '1s/.*\\\"run_id\\\"[[:space:]]*:.*/yes/p' \"$SD_D/meta.json\" 2>/dev/null)"
    );
    let _ = writeln!(
        s,
        "  if [ -e \"$SD_D/run_identity\" ] || [ -L \"$SD_D/run_identity\" ]; then"
    );
    let _ = writeln!(
        s,
        "    [ -f \"$SD_D/run_identity\" ] && [ ! -L \"$SD_D/run_identity\" ] || {{ printf '%s\\n' unknown; return; }}"
    );
    let _ = writeln!(s, "    SD_MARK=$(cat \"$SD_D/run_identity\" 2>/dev/null)");
    let _ = writeln!(s, "    case \"$SD_MARK\" in");
    let _ = writeln!(
        s,
        "      legacy) [ \"$SD_SCHEMA\" = {} ] && [ -z \"$SD_HAS_RUN\" ] && SD_ID=legacy ;;",
        render::sh_quote(contract::SCHEMA)
    );
    let _ = writeln!(
        s,
        "      v2:*) SD_RAW=${{SD_MARK#v2:}}; case \"$SD_RAW\" in ''|*[!0-9a-f]*) : ;; *) [ \"${{#SD_RAW}}\" -eq 64 ] && [ \"$SD_SCHEMA\" = {} ] && [ \"$SD_RUN\" = \"$SD_RAW\" ] && SD_ID=coordinated:$SD_RAW ;; esac ;;",
        render::sh_quote(job::JOB_META_V2_SCHEMA)
    );
    let _ = writeln!(s, "      *) : ;; esac");
    let _ = writeln!(s, "  else");
    let _ = writeln!(
        s,
        "    if [ \"$SD_SCHEMA\" = {} ] && [ -z \"$SD_HAS_RUN\" ]; then SD_ID=legacy; fi",
        render::sh_quote(contract::SCHEMA)
    );
    let _ = writeln!(
        s,
        "    if [ \"$SD_SCHEMA\" = {} ] && [ -n \"$SD_RUN\" ]; then SD_RAW=$SD_RUN; case \"$SD_RAW\" in ''|*[!0-9a-f]*) : ;; *) [ \"${{#SD_RAW}}\" -eq 64 ] && SD_ID=coordinated:$SD_RAW ;; esac; fi",
        render::sh_quote(job::JOB_META_V2_SCHEMA)
    );
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  printf '%s\\n' \"$SD_ID\"");
    let _ = writeln!(s, "}}");
    let _ = writeln!(
        s,
        "if [ -d \"$SD_STATE/jobs\" ] && [ ! -L \"$SD_STATE/jobs\" ]; then"
    );
    let _ = writeln!(s, "  for SD_D in \"$SD_STATE/jobs/\"*; do");
    let _ = writeln!(s, "    [ -d \"$SD_D\" ] && [ ! -L \"$SD_D\" ] || continue");
    let _ = writeln!(s, "    SD_J=${{SD_D##*/}}");
    let active_dir = job::ACTIVE_DIR;
    let _ = writeln!(s, "    [ -e \"$SD_STATE/{active_dir}/$SD_J\" ] && continue");
    let _ = writeln!(
        s,
        "    [ -f \"$SD_D/ended\" ] && [ ! -L \"$SD_D/ended\" ] || continue"
    );
    let _ = writeln!(
        s,
        "    [ -n \"$(find \"$SD_D/ended\" -mtime +{days} 2>/dev/null)\" ] || continue"
    );
    let _ = writeln!(
        s,
        "    SD_N=$((SD_N + 1)); [ \"$SD_N\" -le {MAX_PRUNE_CANDIDATES} ] || exit 73"
    );
    let _ = writeln!(s, "    SD_ID=$(sd_identity \"$SD_D\")");
    let _ = writeln!(
        s,
        "    printf 'candidate\\t%s\\t%s\\n' \"$SD_J\" \"$SD_ID\""
    );
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "printf 'count\\t%s\\ncomplete\\n' \"$SD_N\"");
    s
}

/// Removes at most one bounded batch after repeating every deletion guard.
#[cfg(any(feature = "system", test))]
#[must_use]
pub(crate) fn prune_selected_script(
    state_root: &StateRoot,
    days: u32,
    candidates: &[PruneCandidate],
) -> Option<String> {
    if candidates.is_empty() || candidates.len() > MAX_PRUNE_BATCH {
        return None;
    }
    if candidates.iter().enumerate().any(|(index, candidate)| {
        candidates[..index]
            .iter()
            .any(|previous| previous.job_id == candidate.job_id)
    }) {
        return None;
    }
    let mut s = String::new();
    let _ = writeln!(s, "SD_STATE={}", render::sh_quote(state_root.path()));
    let _ = writeln!(s, "SD_N=0");
    let _ = writeln!(
        s,
        "[ -d \"$SD_STATE/jobs\" ] && [ ! -L \"$SD_STATE/jobs\" ] || exit 75"
    );
    let active_dir = job::ACTIVE_DIR;
    let _ = writeln!(s, "sd_identity() {{");
    let _ = writeln!(s, "  SD_D=$1; SD_ID=unknown");
    let _ = writeln!(
        s,
        "  [ -f \"$SD_D/meta.json\" ] && [ ! -L \"$SD_D/meta.json\" ] || {{ printf '%s\\n' unknown; return; }}"
    );
    let _ = writeln!(
        s,
        "  SD_SCHEMA=$(sed -n '1s/.*\\\"schema\\\"[[:space:]]*:[[:space:]]*\\\"\\([^\\\"]*\\)\\\".*/\\1/p' \"$SD_D/meta.json\" 2>/dev/null)"
    );
    let _ = writeln!(
        s,
        "  SD_META_JOB=$(sed -n '1s/.*\\\"job_id\\\"[[:space:]]*:[[:space:]]*\\\"\\([^\\\"]*\\)\\\".*/\\1/p' \"$SD_D/meta.json\" 2>/dev/null); [ \"$SD_META_JOB\" = \"${{SD_D##*/}}\" ] || {{ printf '%s\\n' unknown; return; }}"
    );
    let _ = writeln!(
        s,
        "  SD_RUN=$(sed -n '1s/.*\\\"run_id\\\"[[:space:]]*:[[:space:]]*\\\"\\([^\\\"]*\\)\\\".*/\\1/p' \"$SD_D/meta.json\" 2>/dev/null)"
    );
    let _ = writeln!(
        s,
        "  SD_HAS_RUN=$(sed -n '1s/.*\\\"run_id\\\"[[:space:]]*:.*/yes/p' \"$SD_D/meta.json\" 2>/dev/null)"
    );
    let _ = writeln!(
        s,
        "  if [ -e \"$SD_D/run_identity\" ] || [ -L \"$SD_D/run_identity\" ]; then"
    );
    let _ = writeln!(
        s,
        "    [ -f \"$SD_D/run_identity\" ] && [ ! -L \"$SD_D/run_identity\" ] || {{ printf '%s\\n' unknown; return; }}"
    );
    let _ = writeln!(
        s,
        "    SD_MARK=$(cat \"$SD_D/run_identity\" 2>/dev/null); case \"$SD_MARK\" in legacy) [ \"$SD_SCHEMA\" = {} ] && [ -z \"$SD_HAS_RUN\" ] && SD_ID=legacy ;; v2:*) SD_RAW=${{SD_MARK#v2:}}; case \"$SD_RAW\" in ''|*[!0-9a-f]*) : ;; *) [ \"${{#SD_RAW}}\" -eq 64 ] && [ \"$SD_SCHEMA\" = {} ] && [ \"$SD_RUN\" = \"$SD_RAW\" ] && SD_ID=coordinated:$SD_RAW ;; esac ;; esac",
        render::sh_quote(contract::SCHEMA),
        render::sh_quote(job::JOB_META_V2_SCHEMA)
    );
    let _ = writeln!(s, "  else");
    let _ = writeln!(
        s,
        "    [ \"$SD_SCHEMA\" = {} ] && [ -z \"$SD_HAS_RUN\" ] && SD_ID=legacy; if [ \"$SD_SCHEMA\" = {} ] && [ -n \"$SD_RUN\" ]; then SD_RAW=$SD_RUN; case \"$SD_RAW\" in ''|*[!0-9a-f]*) : ;; *) [ \"${{#SD_RAW}}\" -eq 64 ] && SD_ID=coordinated:$SD_RAW ;; esac; fi",
        render::sh_quote(contract::SCHEMA),
        render::sh_quote(job::JOB_META_V2_SCHEMA)
    );
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  printf '%s\\n' \"$SD_ID\"; }}");
    for candidate in candidates {
        let expected = match &candidate.identity {
            PruneIdentity::Legacy => "legacy".to_owned(),
            PruneIdentity::Coordinated(run_id) => {
                let run_id = run_id.as_str();
                format!("coordinated:{run_id}")
            }
            PruneIdentity::Unknown => return None,
        };
        let _ = writeln!(
            s,
            "SD_J={}; SD_EXPECTED={}; SD_D=\"$SD_STATE/jobs/$SD_J\"",
            render::sh_quote(candidate.job_id.as_str()),
            render::sh_quote(&expected)
        );
        let _ = writeln!(
            s,
            "[ -d \"$SD_D\" ] && [ ! -L \"$SD_D\" ] && [ ! -e \"$SD_STATE/{active_dir}/$SD_J\" ] && [ -f \"$SD_D/ended\" ] && [ ! -L \"$SD_D/ended\" ] || exit 75"
        );
        let _ = writeln!(
            s,
            "[ -n \"$(find \"$SD_D/ended\" -mtime +{days} 2>/dev/null)\" ] || exit 76"
        );
        let _ = writeln!(
            s,
            "[ \"$(sd_identity \"$SD_D\")\" = \"$SD_EXPECTED\" ] || exit 77"
        );
        let _ = writeln!(
            s,
            "rm -rf \"$SD_D\" 2>/dev/null || exit 78; [ ! -e \"$SD_D\" ] || exit 79; SD_N=$((SD_N + 1))"
        );
    }
    let _ = writeln!(s, "printf 'pruned-v1\\t%s\\ncomplete\\n' \"$SD_N\"");
    Some(s)
}

/// Parses the bounded, complete candidate frame.
#[cfg(any(feature = "system", test))]
pub(crate) fn parse_prune_candidates(stdout: &str) -> Result<Vec<PruneCandidate>, String> {
    let mut lines = stdout.lines();
    if lines.next() != Some("prune-candidates-v1") {
        return Err("missing prune candidate protocol version".to_owned());
    }
    let mut candidates = Vec::new();
    let mut expected_count = None;
    let mut complete = false;
    for line in lines {
        if let Some(count) = line.strip_prefix("count\t") {
            if expected_count.is_some() || complete {
                return Err("duplicate prune candidate count".to_owned());
            }
            let count = count
                .parse::<usize>()
                .map_err(|_| "invalid prune candidate count".to_owned())?;
            if count > MAX_PRUNE_CANDIDATES {
                return Err("prune candidate count exceeds the protocol bound".to_owned());
            }
            expected_count = Some(count);
        } else if line == "complete" {
            if complete || expected_count.is_none() {
                return Err("duplicate prune completion frame".to_owned());
            }
            complete = true;
        } else {
            if expected_count.is_some() || complete {
                return Err("candidate appeared after the count frame".to_owned());
            }
            let mut fields = line.split('\t');
            if fields.next() != Some("candidate") {
                return Err("invalid prune candidate record".to_owned());
            }
            let id = fields
                .next()
                .ok_or_else(|| "candidate omitted job id".to_owned())?;
            let identity = fields
                .next()
                .ok_or_else(|| "candidate omitted identity".to_owned())?;
            if fields.next().is_some() {
                return Err("candidate had extra fields".to_owned());
            }
            let job_id =
                JobId::parse(id).map_err(|_| "candidate had an invalid job id".to_owned())?;
            let identity = match identity {
                "legacy" => PruneIdentity::Legacy,
                "unknown" => PruneIdentity::Unknown,
                value if value.starts_with("coordinated:") => {
                    let run_id = RunId::parse(value[12..].to_owned())
                        .map_err(|_| "candidate had an invalid coordinated run id".to_owned())?;
                    PruneIdentity::Coordinated(run_id)
                }
                _ => return Err("candidate had an unsupported identity".to_owned()),
            };
            if candidates
                .iter()
                .any(|candidate: &PruneCandidate| candidate.job_id == job_id)
            {
                return Err("duplicate prune candidate job id".to_owned());
            }
            if candidates.len() == MAX_PRUNE_CANDIDATES {
                return Err("prune candidate count exceeds the protocol bound".to_owned());
            }
            candidates.push(PruneCandidate { job_id, identity });
        }
    }
    if !complete || expected_count != Some(candidates.len()) {
        return Err("incomplete or inconsistent prune candidate frame".to_owned());
    }
    Ok(candidates)
}

/// Parses the bounded selected-deletion completion frame.
#[cfg(any(feature = "system", test))]
pub(crate) fn parse_prune_selected(stdout: &str, expected: usize) -> Result<usize, String> {
    let mut lines = stdout.lines();
    let count = lines
        .next()
        .and_then(|line| line.strip_prefix("pruned-v1\t"))
        .and_then(|count| count.parse::<usize>().ok())
        .ok_or_else(|| "missing prune deletion count".to_owned())?;
    if count != expected || lines.next() != Some("complete") || lines.next().is_some() {
        return Err("incomplete or inconsistent prune deletion frame".to_owned());
    }
    Ok(count)
}

/// Lists the process of each GitHub Actions job running on the host.
///
/// `Runner.Listener` waits for work on an idle runner; `Runner.Worker` exists
/// only while a job runs, so it needs no GitHub credential and answers at the
/// moment of placement. Containers' processes are visible from the host. `pgrep`
/// exits 1 when it matches nothing, which is an answer; anything above that, a
/// missing `pgrep` included, fails the section.
pub const BUSY_RUNNER_SCRIPT: &str = "pgrep -x Runner.Worker\ntest \"$?\" -le 1";

/// Lists GPU compute processes and this user's job process groups, together.
///
/// `strict_gpu = true` is Q-CLI reference's settled answer: refuse a slot when a foreign
/// GPU process is present, rather than only warning. The key was in the
/// inventory schema and read by nothing, so a host that opted in got exactly
/// the same treatment as one that had not.
///
/// "Foreign" is decided by process *group*, not by pid. A job's GPU work is
/// usually a child of the payload — a python process, a CUDA worker — and a
/// child inherits its parent's process group, so every process spacedeck is
/// responsible for carries a pgid the job directory knows about. Anything on
/// the card whose pgid is not one of those belongs to somebody else.
///
/// Both halves come from one exec on purpose. Asked separately, a job could
/// start or end between them and its GPU process would look foreign.
#[must_use]
pub fn foreign_gpu_script(state_root: &StateRoot) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "SD_STATE={}", render::sh_quote(state_root.path()));
    // This user's active jobs, by process group.
    let _ = writeln!(s, "if [ -d \"$SD_STATE/{}\" ]; then", job::ACTIVE_DIR);
    let _ = writeln!(s, "  for SD_F in \"$SD_STATE/{}/\"*; do", job::ACTIVE_DIR);
    let _ = writeln!(s, "    [ -e \"$SD_F\" ] || continue");
    let _ = writeln!(
        s,
        "    SD_P=$(cat \"$SD_STATE/jobs/${{SD_F##*/}}/pgid\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "    if [ -n \"$SD_P\" ]; then printf 'mine\\t%s\\n' \"$SD_P\"; fi"
    );
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "fi");
    // Every process with work on a card, and the group it belongs to. A host
    // with no nvidia-smi simply reports none, which is the same answer a host
    // with an idle card gives. One whose nvidia-smi fails has not said that
    // its cards are idle, so the probe fails rather than reporting none.
    let _ = writeln!(s, "if command -v nvidia-smi >/dev/null 2>&1; then");
    let _ = writeln!(
        s,
        "  if ! SD_PIDS=$(nvidia-smi --query-compute-apps=pid --format=csv,noheader 2>/dev/null); then"
    );
    let _ = writeln!(
        s,
        "    printf 'nvidia-smi could not list GPU compute processes\\n' >&2"
    );
    let _ = writeln!(s, "    exit 3");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  for SD_PID in $SD_PIDS; do");
    let _ = writeln!(s, "    case \"$SD_PID\" in ''|*[!0-9]*) continue ;; esac");
    // `/proc/<pid>/stat` parsed from the LAST ')': `comm` may contain spaces
    // and parentheses, and a process that renamed itself moves the boundary.
    // Field 5 after that boundary is the process group id.
    let _ = writeln!(
        s,
        "    SD_G=$(sed 's/.*) //' \"/proc/$SD_PID/stat\" 2>/dev/null | cut -d' ' -f3)"
    );
    // An `if`, not `[ … ] &&`: a process that ended after the listing leaves
    // an empty group, and as the loop's last command a failed test would
    // become the script's exit status.
    let _ = writeln!(
        s,
        "    if [ -n \"$SD_G\" ]; then printf 'gpu\\t%s\\n' \"$SD_G\"; fi"
    );
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "fi");
    s
}

/// Counts the GPU process groups that are not this user's jobs.
#[must_use]
pub fn parse_foreign_gpu(stdout: &str) -> usize {
    let mut mine = BTreeSet::new();
    let mut on_card = Vec::new();
    for line in stdout.lines() {
        let line = line.trim();
        if let Some(pgid) = line.strip_prefix("mine\t") {
            mine.insert(pgid.trim().to_owned());
        } else if let Some(pgid) = line.strip_prefix("gpu\t") {
            on_card.push(pgid.trim().to_owned());
        }
    }
    // Distinct groups, not processes: eight workers of one foreign job are one
    // neighbour, and reporting eight would make the message read like a fleet
    // full of strangers.
    on_card
        .into_iter()
        .filter(|pgid| !mine.contains(pgid))
        .collect::<BTreeSet<_>>()
        .len()
}

/// Reads a job's timing and result line — everything the supervisor wrote at
/// exit that is not in `meta.json`.
///
/// The result line is the last non-empty line of stdout, extracted by the
/// supervisor after the payload exits. The architecture says it is "surfaced as
/// `result_line` in `job --json` and in the MCP `job_status` return", and it
/// was surfaced in neither: the supervisor wrote the file and no client ever
/// opened it. That is the documented integration point for the ecosystem
/// convention of putting an objective value on the last line — optimizer reads one,
/// trainer writes `checkpoint: <path>` — so a value captured and discarded is the
/// whole feature missing.
///
/// One exec for all of them, because they live in separate files and a round
/// trip each is a round trip per file for one screen of output.  The
/// lifecycle journal (`events.jsonl`) rides along on the same exec for
/// the same reason: the per-job call count is what every face pays.
#[must_use]
pub fn outcome_script(state_root: &StateRoot, id: &JobId) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "SD_D={}", render::sh_quote(&state_root.job_dir(id)));
    // Each value is base64-encoded: a result line is whatever the payload
    // printed, which is arbitrary bytes and routinely contains the delimiters
    // any plainer encoding would use.
    for (key, file) in [
        ("result_line", "result_line"),
        ("started_at", "started_at"),
        ("ended_at", "ended_at"),
    ] {
        let _ = writeln!(s, "printf '{key}='");
        let _ = writeln!(
            s,
            "base64 <\"$SD_D/{file}\" 2>/dev/null | tr -d '\\n' || true"
        );
        let _ = writeln!(s, "printf '\\n'");
    }
    // The journal is read as a tail, like `stderr.log`: its writer
    // caps it at `LIFECYCLE_EVENT_CAP_BYTES`, so only a damaged or raced file
    // is longer, and shipping all of it would make every outcome read pay for
    // the damage. A file longer than the cap loses its first line, which the
    // cut may have split; a file within it is read whole, still through `tail`
    // so one that grows between the size check and the read stays bounded.
    let cap = job::LIFECYCLE_EVENT_CAP_BYTES;
    let _ = writeln!(s, "printf 'events='");
    let _ = writeln!(
        s,
        "SD_EZ=$(wc -c <\"$SD_D/events.jsonl\" 2>/dev/null | tr -d '[:space:]')"
    );
    let _ = writeln!(s, "if [ \"${{SD_EZ:-0}}\" -gt {cap} ] 2>/dev/null; then");
    let _ = writeln!(
        s,
        "  tail -c {cap} \"$SD_D/events.jsonl\" 2>/dev/null | sed '1d' | base64 2>/dev/null | tr -d '\\n' || true"
    );
    let _ = writeln!(s, "else");
    let _ = writeln!(
        s,
        "  tail -c {cap} \"$SD_D/events.jsonl\" 2>/dev/null | base64 2>/dev/null | tr -d '\\n' || true"
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "printf '\\n'");
    // Keep the diagnostic read optional: an old job may have no stderr.log,
    // and a read failure must not turn an otherwise valid outcome into one.
    // A fresh private directory keeps the read path outside the job tree. The
    // shell never writes to a guessed target path, even if an old job contains
    // a planted symlink. The temporary files let it observe tail/base64
    // failures without putting arbitrary log bytes in a shell variable.
    let _ = writeln!(
        s,
        "SD_ET=$(umask 077 && mktemp -d \"${{TMPDIR:-/tmp}}/spacedeck-outcome.XXXXXXXX\" 2>/dev/null) || SD_ET=''"
    );
    let _ = writeln!(s, "if [ -n \"$SD_ET\" ] && [ -d \"$SD_ET\" ]; then");
    let _ = writeln!(s, "  SD_ER=\"$SD_ET/raw\"");
    let _ = writeln!(s, "  SD_EB=\"$SD_ET/tail.b64\"");
    let _ = writeln!(
        s,
        "  trap 'rm -f \"$SD_ER\" \"$SD_EB\" 2>/dev/null || true; rmdir \"$SD_ET\" 2>/dev/null || true' 0"
    );
    let _ = writeln!(s, "  trap 'exit 143' 1 2 3 15");
    let _ = writeln!(
        s,
        "  if [ -f \"$SD_D/stderr.log\" ] && [ -r \"$SD_D/stderr.log\" ] && tail -c {STDERR_TAIL_SOURCE_BYTES} \"$SD_D/stderr.log\" >\"$SD_ER\" 2>/dev/null && base64 <\"$SD_ER\" >\"$SD_EB\" 2>/dev/null; then"
    );
    let _ = writeln!(
        s,
        "    SD_EN=$(wc -c <\"$SD_ER\" 2>/dev/null | tr -d '[:space:]')"
    );
    // A full 4097-byte read is conservatively treated as having an omitted
    // prefix. This avoids treating a raced rotation or truncation as a known
    // complete line, and leaves the parser one byte of source beyond its
    // 4096-byte output budget.
    let _ = writeln!(s, "    SD_ETR=0");
    let _ = writeln!(
        s,
        "    [ \"$SD_EN\" = {STDERR_TAIL_SOURCE_BYTES} ] && SD_ETR=1"
    );
    let _ = writeln!(s, "    printf 'stderr_tail='");
    let _ = writeln!(s, "    tr -d '\\n' <\"$SD_EB\"");
    let _ = writeln!(s, "    printf '\\n'");
    let _ = writeln!(s, "    printf 'stderr_tail_truncated=%s\\n' \"$SD_ETR\"");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "fi");
    s
}

/// What the supervisor recorded when a job ended.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobOutcomeRecord {
    /// The last non-empty line of stdout, as the supervisor extracted it.
    pub result_line: Option<String>,
    /// When the payload started, in RFC 3339, as the *target* saw it.
    pub started_at: Option<String>,
    /// When it ended.
    pub ended_at: Option<String>,
    /// The lifecycle journal, as far as it could be read.
    ///
    /// Empty when the target wrote none; never a reason to distrust the
    /// fields above.
    pub events: LifecycleJournal,
    /// The bounded trailing stderr diagnostic, when the target could read it.
    pub stderr_tail: Option<String>,
    /// Whether source bytes, lines, or output bytes were omitted from the tail.
    pub stderr_tail_truncated: bool,
}

/// Parses the optional bounded stderr diagnostic from an outcome response.
fn parse_stderr_tail(stdout: &str) -> (Option<String>, bool) {
    use base64::Engine as _;

    let encoded = stdout
        .lines()
        .find_map(|line| line.trim().strip_prefix("stderr_tail="));
    let Some(encoded) = encoded else {
        return (None, false);
    };
    let encoded = encoded.trim();
    if encoded.len() > STDERR_TAIL_MAX_ENCODED_BYTES {
        return (None, false);
    }
    let mut bytes = [0_u8; STDERR_TAIL_SOURCE_BYTES];
    let Ok(length) = general_purpose::STANDARD.decode_slice(encoded.as_bytes(), &mut bytes) else {
        return (None, false);
    };
    let source_truncated = stdout.lines().find_map(|line| {
        line.trim()
            .strip_prefix("stderr_tail_truncated=")
            .map(|value| matches!(value.trim(), "1" | "true" | "yes"))
    }) == Some(true)
        || length == STDERR_TAIL_SOURCE_BYTES;
    let (tail, locally_truncated) = retain_stderr_tail(&bytes[..length], source_truncated);
    (Some(tail), source_truncated || locally_truncated)
}

/// Retains a bounded suffix of complete, lossily decoded UTF-8 lines.
fn retain_stderr_tail(source: &[u8], source_truncated: bool) -> (String, bool) {
    let mut truncated = false;
    let source = if source_truncated {
        truncated = true;
        match source.iter().position(|byte| *byte == b'\n') {
            Some(index) => &source[index + 1..],
            None => &[],
        }
    } else {
        source
    };

    let mut lines = Vec::new();
    let mut start = 0;
    for (index, byte) in source.iter().enumerate() {
        if *byte == b'\n' {
            lines.push(String::from_utf8_lossy(&source[start..=index]).into_owned());
            start = index + 1;
        }
    }
    if start < source.len() {
        lines.push(String::from_utf8_lossy(&source[start..]).into_owned());
    }

    if lines.len() > STDERR_TAIL_MAX_LINES {
        truncated = true;
        let first = lines.len() - STDERR_TAIL_MAX_LINES;
        lines.drain(..first);
    }

    let mut retained = Vec::new();
    let mut bytes_left = STDERR_TAIL_OUTPUT_BYTES;
    for line in lines.iter().rev() {
        if retained.len() == STDERR_TAIL_MAX_LINES {
            truncated = true;
            break;
        }
        if line.len() > bytes_left {
            truncated = true;
            break;
        }
        bytes_left -= line.len();
        retained.push(line);
    }
    retained.reverse();

    let mut output = String::new();
    for line in retained {
        output.push_str(line);
    }
    (output, truncated)
}

/// Parses [`outcome_script`] output for job `id`.
///
/// The id is what the journal is filtered by: a line another job wrote into
/// this directory is counted, not shown.
#[must_use]
pub fn parse_outcome(stdout: &str, id: &JobId) -> JobOutcomeRecord {
    use base64::Engine as _;

    let read = |key: &str| -> Option<String> {
        let encoded = stdout
            .lines()
            .find_map(|l| l.trim().strip_prefix(&format!("{key}=")))?;
        let bytes = general_purpose::STANDARD.decode(encoded.trim()).ok()?;
        let text = String::from_utf8_lossy(&bytes).trim_end().to_owned();
        (!text.is_empty()).then_some(text)
    };
    let (stderr_tail, stderr_tail_truncated) = parse_stderr_tail(stdout);
    JobOutcomeRecord {
        result_line: read("result_line"),
        started_at: read("started_at"),
        ended_at: read("ended_at"),
        events: read("events")
            .map(|text| LifecycleJournal::parse(&text, id))
            .unwrap_or_default(),
        stderr_tail,
        stderr_tail_truncated,
    }
}

/// Reads a slice of one job's log, starting at `offset`.
///
/// The bytes come back base64-encoded because a log is arbitrary bytes and the
/// transport hands back text: a progress bar full of `\r`, or a stray binary
/// blob from a library that writes to stdout, must survive the round trip
/// rather than be lossily rewritten on the way.
#[must_use]
pub fn log_script(
    state_root: &StateRoot,
    id: &JobId,
    stderr: bool,
    offset: u64,
    max_bytes: u64,
) -> String {
    let file = if stderr { "stderr.log" } else { "stdout.log" };
    // Shell arithmetic is signed; no face asks for more than the follow chunk.
    let max_bytes = max_bytes.min(i64::MAX.unsigned_abs());
    let mut s = String::new();
    let _ = writeln!(s, "SD_D={}", render::sh_quote(&state_root.job_dir(id)));
    let _ = writeln!(s, "SD_F=\"$SD_D/{file}\"");
    let _ = writeln!(s, "SD_O={offset}");
    let _ = writeln!(s, "SD_WAIT=0");
    // The same trim protocol as the follow script: wait out `log_trimming`
    // (bounded, so a marker a killed watcher left only slows the read), and
    // read again when the generation moved during the read. The slice is
    // printed once, after a read the generation brackets; the caller's limit
    // is at most the follow chunk, so holding it encoded is cheap.
    let _ = writeln!(s, "while :; do");
    let _ = writeln!(
        s,
        "  SD_G=$(cat \"$SD_D/log_generation\" 2>/dev/null || echo 0)"
    );
    let _ = writeln!(
        s,
        "  if [ -e \"$SD_D/log_trimming\" ] && [ \"$SD_WAIT\" -lt 20 ]; then SD_WAIT=$((SD_WAIT + 1)); sleep 0.1; continue; fi"
    );
    let _ = writeln!(
        s,
        "  SD_S=$(wc -c <\"$SD_F\" 2>/dev/null | tr -d '[:space:]' || echo 0)"
    );
    let _ = writeln!(s, "  case \"$SD_S\" in *[!0-9]*|'') SD_S=0;; esac");
    // The read stops at the size just reported. A running job appends between
    // the two, and bytes past `size` made the slice malformed, so a reader
    // polling a busy log failed intermittently. The offset is compared as a
    // decimal string first, as the follow script does, because a
    // caller-supplied u64 can overflow shell arithmetic.
    let _ = writeln!(
        s,
        "  if [ \"${{#SD_O}}\" -gt \"${{#SD_S}}\" ] || {{ [ \"${{#SD_O}}\" -eq \"${{#SD_S}}\" ] && [ \"$(printf '%s\\n%s\\n' \"$SD_O\" \"$SD_S\" | LC_ALL=C sort | tail -n 1)\" = \"$SD_O\" ]; }}; then SD_R=0; else SD_R=$((SD_S - SD_O)); fi"
    );
    let _ = writeln!(s, "  [ \"$SD_R\" -gt {max_bytes} ] && SD_R={max_bytes}");
    let _ = writeln!(s, "  SD_DATA=");
    // `tail -c +N` counts from byte N, one-based, so an offset of zero is `+1`.
    //
    // Saturating, because the offset is a number a caller supplies — every
    // face takes it from a query string, a flag or a tool argument — and
    // `u64::MAX + 1` wraps to zero in a release build, which turns "give me
    // what is past the end" into "give me the whole log from the beginning".
    // A saturated offset asks `tail` for a byte beyond any file, which is the
    // empty answer the caller should get.
    let _ = writeln!(
        s,
        "  [ \"$SD_R\" -gt 0 ] && SD_DATA=$(tail -c +{} \"$SD_F\" 2>/dev/null | head -c \"$SD_R\" | base64 | tr -d '\\n')",
        offset.saturating_add(1)
    );
    let _ = writeln!(
        s,
        "  [ \"$(cat \"$SD_D/log_generation\" 2>/dev/null || echo 0)\" = \"$SD_G\" ] && break"
    );
    let _ = writeln!(s, "  [ \"$SD_WAIT\" -ge 20 ] && break");
    let _ = writeln!(s, "  SD_WAIT=$((SD_WAIT + 1))");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "printf 'generation=%s\\n' \"$SD_G\"");
    let _ = writeln!(s, "printf 'size=%s\\n' \"$SD_S\"");
    let _ = writeln!(s, "printf 'data=%s\\n' \"$SD_DATA\"");
    s
}

/// Parses the `key=value` output of [`claim_slots_script`].
///
/// Returns the claimed slot paths, or `None` when the host could not supply
/// enough.
#[must_use]
pub fn parse_claim(stdout: &str) -> Option<Vec<String>> {
    let mut slots = Vec::new();
    let mut claimed = false;
    for line in stdout.lines() {
        if let Some(rest) = line.trim().strip_prefix("slot=") {
            slots.push(rest.to_owned());
        } else if line.trim() == "result=claimed" {
            claimed = true;
        }
    }
    if claimed { Some(slots) } else { None }
}

#[cfg(test)]
#[path = "launch/tests.rs"]
mod tests;
