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

use crate::job::{JobId, JobMeta, StateRoot};
use crate::manifest::RenderedCommand;
use crate::render::{
    RenderError, Script, append_process_group_pair_probe, append_process_group_probe, sh_quote,
};
use crate::run::RunId;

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
impl std::fmt::Debug for LaunchSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
impl std::fmt::Debug for Launch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
            base64::engine::general_purpose::STANDARD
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

    if !spec.meta.is_supported_version() {
        return Err(LaunchError::Metadata {
            message: "unsupported metadata schema/run_id pairing".to_owned(),
        });
    }
    let run_identity = match (spec.meta.schema.as_str(), spec.meta.run_id.as_ref()) {
        (crate::contract::SCHEMA, None) => "legacy".to_owned(),
        (crate::job::JOB_META_V2_SCHEMA, Some(run_id)) => {
            format!("v2:{}", run_id.as_str())
        }
        _ => {
            return Err(LaunchError::Metadata {
                message: "unsupported metadata schema/run_id pairing".to_owned(),
            });
        }
    };

    let payload = payload_script(spec)?;
    let supervisor = supervisor_script(spec);
    for text in [
        payload.as_str(),
        supervisor.as_str(),
        WORKFLOW_TARGET_SOURCE,
    ] {
        if text.lines().any(|line| line == terminator) {
            return Err(LaunchError::TerminatorCollision { terminator });
        }
        if text.contains('\0') {
            return Err(LaunchError::ContainsNul);
        }
    }

    let meta = serde_json::to_string(&spec.meta).map_err(|e| LaunchError::Metadata {
        message: e.to_string(),
    })?;
    let cmd_json = command_record(&spec.command).map_err(|e| LaunchError::Metadata {
        message: e.to_string(),
    })?;

    let mut s = String::new();
    let _ = writeln!(s, "set -e");
    // Everything a job writes is private by default: the env file holds
    // secrets, and the logs hold whatever the payload printed.
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_STATE={}", sh_quote(spec.state_root.path()));
    let _ = writeln!(s, "SD_JOB={}", sh_quote(spec.job_id.as_str()));
    let _ = writeln!(s, "SD_DIR={}", sh_quote(&dir));
    if spec.memory_max_bytes.is_some() {
        // Refuse synchronously, before creating the job directory or handing
        // the process to the detached supervisor, so the caller can release
        // its slot lease on a definite prelaunch failure. The tools are looked
        // up on the inventory PATH, which is where the payload looks for them
        // too (`memory_backend_selection`).
        let path = spec.path.as_deref().map_or_else(String::new, |path| {
            format!("export PATH={}; ", sh_quote(path))
        });
        let _ = writeln!(
            s,
            "if ({path}{SYSTEMD_SCOPE_PROBE} || command -v prlimit >/dev/null 2>&1); then :; else {MEMORY_LIMIT_REFUSAL}; fi"
        );
    }
    let _ = writeln!(
        s,
        "mkdir -p \"$SD_STATE/jobs\" \"$SD_STATE/{}\"",
        crate::job::ACTIVE_DIR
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
        crate::job::ACTIVE_DIR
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
        crate::job::ACTIVE_DIR
    );
    // Read the env payload before anything else. The channel is drained even
    // when it is empty, which is what lets the client always send EOF and never
    // have to decide whether this command reads stdin.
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
                sh_quote(&env_len.to_string())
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
            sh_quote(&source_len.to_string())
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
        sh_quote(crate::job::LIFECYCLE_PROTOCOL)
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
        sh_quote(&meta)
    );
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/run_identity.tmp\" && mv \"$SD_DIR/run_identity.tmp\" \"$SD_DIR/run_identity\"",
        sh_quote(&run_identity)
    );
    let _ = writeln!(s, "printf '%s\\n' {} >\"$SD_DIR/cmd\"", sh_quote(&cmd_json));
    let slots = spec.meta.slots.join("\n");
    let _ = writeln!(s, "printf '%s\\n' {} >\"$SD_DIR/slots\"", sh_quote(&slots));
    // The label gets its own file so a poll can report it without reading
    // `meta.json`. Reading the metadata is one round trip *per job*, which is
    // exactly the cost the single-poll design exists to avoid, and `jobs`
    // was paying it for every row it printed.
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/tag\"",
        sh_quote(spec.meta.tag.as_deref().unwrap_or(""))
    );
    // The manifest and the gang, for the same reason as the label: `cancel
    // --manifest` and `cancel --gang` have to know which jobs belong to what,
    // and reading `meta.json` per job to find out is one round trip each —
    // fifty for a fifty-point sweep, on top of one per host.
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/manifest\"",
        sh_quote(spec.meta.manifest_id.as_deref().unwrap_or(""))
    );
    let _ = writeln!(
        s,
        "printf '%s\\n' {} >\"$SD_DIR/gang\"",
        sh_quote(spec.meta.gang_id.as_deref().unwrap_or(""))
    );
    let _ = writeln!(s, "printf '0\\n' >\"$SD_DIR/log_generation\"");
    let _ = writeln!(s, "printf 'launching\\n' >\"$SD_DIR/status\"");
    let _ = writeln!(s, ": >>\"$SD_DIR/stdout.log\"");
    let _ = writeln!(s, ": >>\"$SD_DIR/stderr.log\"");
    let _ = writeln!(s, ": >\"$SD_STATE/{}/$SD_JOB\"", crate::job::ACTIVE_DIR);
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
        crate::job::ACTIVE_DIR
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

    let wire_script = Script::from_body(s.clone()).render()?;
    let encoded_len = wire_script.len().div_ceil(3) * 4;
    if wire_script.len() > crate::render::SCRIPT_CEILING {
        return Err(LaunchError::ScriptTooLarge {
            bytes: wire_script.len(),
            ceiling: crate::render::SCRIPT_CEILING,
        });
    }
    if encoded_len > crate::render::WIRE_ARG_CEILING {
        return Err(LaunchError::ScriptTooLarge {
            bytes: encoded_len,
            ceiling: crate::render::WIRE_ARG_CEILING,
        });
    }

    Ok(Launch {
        script: s,
        stdin: launch_stdin(spec)?,
    })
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
    let schema = crate::job::LIFECYCLE_EVENT_SCHEMA;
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
        crate::job::LIFECYCLE_EVENT_CAP_BYTES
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
        sh_quote(crate::job::LIFECYCLE_PROTOCOL)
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
        sh_quote(&crate::render::controller_script())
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
        let _ = writeln!(s, "export PATH={}", sh_quote(path));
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

    let command = match &spec.command {
        RenderedCommand::Argv(argv) => {
            if argv.is_empty() {
                return Err(LaunchError::EmptyCommand);
            }
            if let Some(args) = workflow_guard_args(&spec.command) {
                let mut rendered = String::from("python3 \"$SD_DIR/workflow_target.py\"");
                for arg in args {
                    let _ = write!(rendered, " {}", sh_quote(arg));
                }
                rendered
            } else {
                crate::render::render_argv(argv)
            }
        }
        RenderedCommand::Shell(text) => {
            if text.trim().is_empty() {
                return Err(LaunchError::EmptyCommand);
            }
            text.clone()
        }
    };

    let command = render_payload_command(spec.memory_max_bytes, &command);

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
    Ok(s)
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
        format!("\"$HOME\"/{}", sh_quote(rest))
    } else {
        sh_quote(cwd)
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
    let command = sh_quote(command);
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
    append_process_group_probe(s, "SD_DRAIN_PROBE", "SD_PG", "      ");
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
        crate::job::ACTIVE_DIR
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
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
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
        sh_quote(crate::contract::SCHEMA)
    );
    let _ = writeln!(
        s,
        "      {}) if [ -z \"$SD_META_RUN_ID\" ]; then SD_RUN_IDENTITY=v2:; else SD_RUN_IDENTITY=v2:$SD_META_RUN_ID; fi ;;",
        sh_quote(crate::job::JOB_META_V2_SCHEMA)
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
    append_process_group_pair_probe(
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
        PollScope::Active => crate::job::ACTIVE_DIR,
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
        let _ = writeln!(s, "sd_report {}", sh_quote(id.as_str()));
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
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
    let _ = writeln!(s, "SD_JOB={}", sh_quote(id.as_str()));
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
    let _ = writeln!(s, "SD_T={}", sh_quote(&state_root.token_dir(digest)));
    let _ = writeln!(s, "SD_OWNER={}", sh_quote(owner));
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
pub fn parse_token_claim(stdout: &str) -> crate::token::TokenClaim {
    use crate::token::TokenClaim;

    let mut owner = None;
    let mut result = "";
    for line in stdout.lines() {
        let line = line.trim();
        if let Some(v) = line.strip_prefix("owner=") {
            owner = Some(v.to_owned());
        } else if let Some(v) = line.strip_prefix("result=") {
            result = match v {
                "won" => "won",
                "lost" => "lost",
                _ => "pending",
            };
        }
    }
    match (result, owner) {
        ("won", _) => TokenClaim::Won,
        ("lost", Some(owner)) => TokenClaim::Lost { owner },
        _ => TokenClaim::Pending,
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
    let _ = writeln!(s, "SD_T={}", sh_quote(&state_root.token_dir(digest)));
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
    let _ = writeln!(s, "SD_S={}", sh_quote(slot));
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
    let _ = writeln!(s, "SD_JOB={}", sh_quote(owner.as_str()));
    let _ = writeln!(s, "SD_TOMB={}", sh_quote(&state_root.tomb_dir()));
    let _ = writeln!(s, "SD_NAME={}", sh_quote(tomb_name));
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
    append_process_group_probe(&mut s, "SD_GROUP_RESULT", "SD_PG", "      ");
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
    let _ = writeln!(s, "SD_MINE={}", sh_quote(own_home.trim_end_matches('/')));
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

/// Parses [`foreign_jobs_script`] output: the jobs, and how many homes were
/// unreadable.
#[must_use]
pub fn parse_foreign_jobs(stdout: &str) -> (Vec<ForeignJob>, u32) {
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
    (jobs, denied)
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
    let _ = writeln!(s, "SD_M={}", sh_quote(&manifest_dir));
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
        sh_quote(&state_root.manifest_dir(manifest_id))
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
#[must_use]
pub fn parse_stored_manifest(stdout: &str) -> Option<String> {
    let encoded = stdout
        .lines()
        .find_map(|l| l.trim().strip_prefix("data="))?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded.trim())
        .ok()?;
    String::from_utf8(bytes).ok()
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
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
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
    let active_dir = crate::job::ACTIVE_DIR;
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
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
        sh_quote(crate::contract::SCHEMA)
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
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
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
        sh_quote(crate::contract::SCHEMA)
    );
    let _ = writeln!(
        s,
        "      v2:*) SD_RAW=${{SD_MARK#v2:}}; case \"$SD_RAW\" in ''|*[!0-9a-f]*) : ;; *) [ \"${{#SD_RAW}}\" -eq 64 ] && [ \"$SD_SCHEMA\" = {} ] && [ \"$SD_RUN\" = \"$SD_RAW\" ] && SD_ID=coordinated:$SD_RAW ;; esac ;;",
        sh_quote(crate::job::JOB_META_V2_SCHEMA)
    );
    let _ = writeln!(s, "      *) : ;; esac");
    let _ = writeln!(s, "  else");
    let _ = writeln!(
        s,
        "    if [ \"$SD_SCHEMA\" = {} ] && [ -z \"$SD_HAS_RUN\" ]; then SD_ID=legacy; fi",
        sh_quote(crate::contract::SCHEMA)
    );
    let _ = writeln!(
        s,
        "    if [ \"$SD_SCHEMA\" = {} ] && [ -n \"$SD_RUN\" ]; then SD_RAW=$SD_RUN; case \"$SD_RAW\" in ''|*[!0-9a-f]*) : ;; *) [ \"${{#SD_RAW}}\" -eq 64 ] && SD_ID=coordinated:$SD_RAW ;; esac; fi",
        sh_quote(crate::job::JOB_META_V2_SCHEMA)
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
    let active_dir = crate::job::ACTIVE_DIR;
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
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
    let _ = writeln!(s, "SD_N=0");
    let _ = writeln!(
        s,
        "[ -d \"$SD_STATE/jobs\" ] && [ ! -L \"$SD_STATE/jobs\" ] || exit 75"
    );
    let active_dir = crate::job::ACTIVE_DIR;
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
        sh_quote(crate::contract::SCHEMA),
        sh_quote(crate::job::JOB_META_V2_SCHEMA)
    );
    let _ = writeln!(s, "  else");
    let _ = writeln!(
        s,
        "    [ \"$SD_SCHEMA\" = {} ] && [ -z \"$SD_HAS_RUN\" ] && SD_ID=legacy; if [ \"$SD_SCHEMA\" = {} ] && [ -n \"$SD_RUN\" ]; then SD_RAW=$SD_RUN; case \"$SD_RAW\" in ''|*[!0-9a-f]*) : ;; *) [ \"${{#SD_RAW}}\" -eq 64 ] && SD_ID=coordinated:$SD_RAW ;; esac; fi",
        sh_quote(crate::contract::SCHEMA),
        sh_quote(crate::job::JOB_META_V2_SCHEMA)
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
            sh_quote(candidate.job_id.as_str()),
            sh_quote(&expected)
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
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
    // This user's active jobs, by process group.
    let _ = writeln!(
        s,
        "if [ -d \"$SD_STATE/{}\" ]; then",
        crate::job::ACTIVE_DIR
    );
    let _ = writeln!(
        s,
        "  for SD_F in \"$SD_STATE/{}/\"*; do",
        crate::job::ACTIVE_DIR
    );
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
    let mut mine = std::collections::BTreeSet::new();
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
        .collect::<std::collections::BTreeSet<_>>()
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
    let _ = writeln!(s, "SD_D={}", sh_quote(&state_root.job_dir(id)));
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
    let cap = crate::job::LIFECYCLE_EVENT_CAP_BYTES;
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
    pub events: crate::job::LifecycleJournal,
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
    let Ok(length) =
        base64::engine::general_purpose::STANDARD.decode_slice(encoded.as_bytes(), &mut bytes)
    else {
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
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded.trim())
            .ok()?;
        let text = String::from_utf8_lossy(&bytes).trim_end().to_owned();
        (!text.is_empty()).then_some(text)
    };
    let (stderr_tail, stderr_tail_truncated) = parse_stderr_tail(stdout);
    JobOutcomeRecord {
        result_line: read("result_line"),
        started_at: read("started_at"),
        ended_at: read("ended_at"),
        events: read("events")
            .map(|text| crate::job::LifecycleJournal::parse(&text, id))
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
    let _ = writeln!(s, "SD_D={}", sh_quote(&state_root.job_dir(id)));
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
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::collections::BTreeMap;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt as _;
    use std::process::Command;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn prune_candidate_protocol_requires_complete_exact_bounded_frame() {
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let run = "a".repeat(64);
        let frame = format!(
            "prune-candidates-v1\ncandidate\t{id}\tlegacy\ncandidate\t{id}-x\tcoordinated:{run}\ncount\t2\ncomplete\n"
        );
        // Invalid job identifiers must fail the whole frame rather than
        // returning a partial success.
        assert!(parse_prune_candidates(&frame).is_err());

        let valid = format!(
            "prune-candidates-v1\ncandidate\t{id}\tcoordinated:{run}\ncount\t1\ncomplete\n"
        );
        let parsed = parse_prune_candidates(&valid).unwrap();
        assert_eq!(parsed.len(), 1);
        assert_eq!(
            parsed[0].identity,
            PruneIdentity::Coordinated(RunId::parse(run).unwrap())
        );
        assert!(parse_prune_candidates(&valid.replace("complete\n", "")).is_err());
        assert!(parse_prune_candidates(&valid.replace("count\t1", "count\t16385")).is_err());
    }

    #[test]
    fn prune_selected_protocol_requires_exact_deletion_count_and_end_frame() {
        assert_eq!(parse_prune_selected("pruned-v1\t2\ncomplete\n", 2), Ok(2));
        assert!(parse_prune_selected("pruned-v1\t1\ncomplete\n", 2).is_err());
        assert!(parse_prune_selected("pruned-v1\t2\n", 2).is_err());
        assert!(parse_prune_selected("pruned-v1\t2\ncomplete\nextra\n", 2).is_err());
    }

    #[test]
    fn prune_scripts_keep_identity_and_liveness_guards() {
        let root = StateRoot::under("/state", "machine-a");
        let id = job_id();
        let candidate = PruneCandidate {
            job_id: id.clone(),
            identity: PruneIdentity::Legacy,
        };
        let scan = prune_candidates_script(&root, 7);
        assert!(scan.contains("prune-candidates-v1"));
        assert!(scan.contains("run_identity"));
        assert!(scan.contains("job_id"));
        assert!(scan.contains("-mtime +7"));
        assert!(scan.contains("active/"));

        let selected = prune_selected_script(&root, 7, &[candidate]).unwrap();
        assert!(selected.contains(&format!("SD_J='{}'", id.as_str())));
        assert!(selected.contains("[ ! -L \"$SD_D\" ]"));
        assert!(selected.contains("[ ! -e \"$SD_D\" ]"));
        assert!(selected.contains("[ ! -L \"$SD_STATE/jobs\" ]"));
        assert!(selected.contains("[ \"$(sd_identity \"$SD_D\")\" = \"$SD_EXPECTED\" ]"));
        assert!(prune_selected_script(&root, 7, &[]).is_none());
        assert!(
            prune_selected_script(
                &root,
                7,
                &vec![
                    PruneCandidate {
                        job_id: id,
                        identity: PruneIdentity::Legacy,
                    };
                    MAX_PRUNE_BATCH + 1
                ]
            )
            .is_none()
        );
    }

    #[cfg(unix)]
    #[derive(Clone, Copy)]
    enum InvalidRunMarker {
        DanglingSymlink,
        Directory,
    }

    #[cfg(unix)]
    impl InvalidRunMarker {
        fn label(self) -> &'static str {
            match self {
                Self::DanglingSymlink => "dangling-symlink",
                Self::Directory => "directory",
            }
        }

        fn install(self, path: &std::path::Path) -> std::io::Result<()> {
            match self {
                Self::DanglingSymlink => std::os::unix::fs::symlink("missing-marker", path),
                Self::Directory => std::fs::create_dir(path),
            }
        }
    }

    #[cfg(unix)]
    struct PruneMarkerFixture {
        base: std::path::PathBuf,
        private_dirs: BTreeMap<&'static str, std::path::PathBuf>,
        root: StateRoot,
        job_id: JobId,
        job_dir: std::path::PathBuf,
    }

    #[cfg(unix)]
    impl PruneMarkerFixture {
        fn new(marker_kind: InvalidRunMarker) -> Self {
            let base = private_prune_fixture_root(marker_kind);
            let private_dirs = private_prune_environment(&base);
            let root = StateRoot::under(
                private_dirs["SPACEDECK_TARGET_STATE"].to_str().unwrap(),
                "machine-a",
            );
            let job_id = job_id();
            let job_dir = std::path::PathBuf::from(root.job_dir(&job_id));
            std::fs::create_dir_all(&job_dir).unwrap();
            std::fs::write(
                job_dir.join("meta.json"),
                serde_json::to_vec(&meta()).unwrap(),
            )
            .unwrap();
            let ended = job_dir.join("ended");
            std::fs::write(&ended, "ended\n").unwrap();
            run_fixture_touch(&private_dirs, &ended);
            marker_kind.install(&job_dir.join("run_identity")).unwrap();
            Self {
                base,
                private_dirs,
                root,
                job_id,
                job_dir,
            }
        }

        fn configure_child(&self, command: &mut Command) {
            command
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("LC_ALL", "C")
                .env("TZ", "UTC");
            for (name, path) in &self.private_dirs {
                command.env(name, path);
            }
        }

        fn cleanup(self) {
            std::fs::remove_dir_all(&self.base).expect("remove exclusively owned prune fixture");
            assert!(!self.base.exists(), "owned prune fixture root remains");
        }
    }

    #[cfg(unix)]
    fn private_prune_fixture_root(marker_kind: InvalidRunMarker) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let temp_root = spacedeck_test_support::scratch_root()
            .canonicalize()
            .expect("temporary directory must resolve without symlinks");
        let base = temp_root.join(format!(
            "spacedeck-prune-marker-{}-{nonce}-{}",
            std::process::id(),
            marker_kind.label(),
        ));
        std::fs::create_dir(&base).expect("exclusive private prune fixture root");
        std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700))
            .expect("protect prune fixture root");
        base
    }

    #[cfg(unix)]
    fn private_prune_environment(
        base: &std::path::Path,
    ) -> BTreeMap<&'static str, std::path::PathBuf> {
        let mut private_dirs = BTreeMap::new();
        for (name, relative) in [
            ("HOME", "home"),
            ("XDG_CONFIG_HOME", "xdg-config"),
            ("XDG_CACHE_HOME", "xdg-cache"),
            ("XDG_DATA_HOME", "xdg-data"),
            ("XDG_STATE_HOME", "xdg-state"),
            ("XDG_RUNTIME_DIR", "xdg-runtime"),
            ("XDG_CONFIG_DIRS", "xdg-config-dirs"),
            ("XDG_DATA_DIRS", "xdg-data-dirs"),
            ("TMPDIR", "tmp"),
            ("SPACEDECK_TARGET_STATE", "target-state"),
        ] {
            let path = base.join(relative);
            std::fs::create_dir(&path).expect("create private child environment root");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
                .expect("protect private child environment root");
            private_dirs.insert(name, path);
        }
        private_dirs
    }

    #[cfg(unix)]
    fn run_fixture_touch(
        private_dirs: &BTreeMap<&'static str, std::path::PathBuf>,
        ended: &std::path::Path,
    ) {
        let mut touch = Command::new("/usr/bin/touch");
        touch
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("LC_ALL", "C")
            .env("TZ", "UTC");
        for (name, path) in private_dirs {
            touch.env(name, path);
        }
        assert!(
            touch
                .args(["-t", "200001010000"])
                .arg(ended)
                .status()
                .unwrap()
                .success()
        );
    }

    #[cfg(unix)]
    #[test]
    fn prune_scripts_refuse_invalid_present_run_identity_markers() {
        for marker_kind in [
            InvalidRunMarker::DanglingSymlink,
            InvalidRunMarker::Directory,
        ] {
            let fixture = PruneMarkerFixture::new(marker_kind);
            assert_marker_scan_is_unknown(&fixture, marker_kind);
            assert_marker_deletions_are_refused(&fixture, marker_kind);
            fixture.cleanup();
        }
    }

    #[cfg(unix)]
    fn assert_marker_scan_is_unknown(fixture: &PruneMarkerFixture, marker_kind: InvalidRunMarker) {
        let mut command = Command::new("/bin/sh");
        fixture.configure_child(&mut command);
        let output = command
            .arg("-c")
            .arg(prune_candidates_script(&fixture.root, 7))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}: {output:?}",
            marker_kind.label()
        );
        let candidates =
            parse_prune_candidates(std::str::from_utf8(&output.stdout).unwrap()).unwrap();
        assert_eq!(candidates.len(), 1, "{}", marker_kind.label());
        assert_eq!(
            candidates[0].identity,
            PruneIdentity::Unknown,
            "{}",
            marker_kind.label()
        );
    }

    #[cfg(unix)]
    fn assert_marker_deletions_are_refused(
        fixture: &PruneMarkerFixture,
        marker_kind: InvalidRunMarker,
    ) {
        let selected = prune_selected_script(
            &fixture.root,
            7,
            &[PruneCandidate {
                job_id: fixture.job_id.clone(),
                identity: PruneIdentity::Legacy,
            }],
        )
        .unwrap();
        assert_marker_script_refuses(fixture, marker_kind, selected, "selected");
        assert!(
            fixture.job_dir.exists(),
            "selected deletion removed {}",
            marker_kind.label()
        );
        assert_marker_script_refuses(
            fixture,
            marker_kind,
            prune_script(&fixture.root, 7),
            "compatibility",
        );
        assert!(
            fixture.job_dir.exists(),
            "compatibility prune removed {}",
            marker_kind.label()
        );
    }

    #[cfg(unix)]
    fn assert_marker_script_refuses(
        fixture: &PruneMarkerFixture,
        marker_kind: InvalidRunMarker,
        script: String,
        action: &str,
    ) {
        let mut command = Command::new("/bin/sh");
        fixture.configure_child(&mut command);
        let status = command.arg("-c").arg(script).status().unwrap();
        assert!(!status.success(), "{} {action}", marker_kind.label());
    }
    use crate::job::JobId;

    static DEAD_PGID_MARKER: AtomicUsize = AtomicUsize::new(0);

    fn job_id() -> JobId {
        JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap()
    }

    /// A job that appends between the script's size sample and its read must
    /// not put bytes past the reported size into the slice, which the parser
    /// rightly refuses: a reader polling a busy log failed intermittently.
    #[cfg(unix)]
    #[test]
    fn a_log_read_stops_at_the_size_it_reports() {
        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-log-read-grows-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
        let directory = std::path::PathBuf::from(root.job_dir(&job_id()));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("stdout.log"), b"hello").unwrap();
        let bin = base.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        crate::test_exec::install_wc_that_grows(&bin, &directory.join("stdout.log"), "EXTRA");

        let script = log_script(&root, &job_id(), false, 0, 4096);
        let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        let output = Command::new("sh")
            .arg("-c")
            .arg(&script)
            .env("PATH", path)
            .output()
            .unwrap();
        let grew = std::fs::read(directory.join("stdout.log")).unwrap();
        let _ = std::fs::remove_dir_all(&base);

        assert_eq!(grew, b"helloEXTRA", "the shim must have appended");
        let slice = crate::job::LogSlice::parse(std::str::from_utf8(&output.stdout).unwrap(), 0)
            .expect("a slice of a growing log is well formed");
        assert_eq!(slice.size, 5);
        assert_eq!(slice.data, b"hello");
        assert_eq!(slice.next_offset, 5);
    }

    /// The watcher bumps the generation before it trims. A read in between
    /// took the old head under the new generation, and the caller then resumed
    /// at that length inside the trimmed file, skipping its start.
    #[cfg(unix)]
    #[test]
    fn a_log_read_waits_out_a_trim_in_progress() {
        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-log-read-trim-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
        let directory = std::path::PathBuf::from(root.job_dir(&job_id()));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("stdout.log"), b"old-head|kept").unwrap();
        std::fs::write(directory.join("log_generation"), b"1\n").unwrap();
        std::fs::write(directory.join("log_trimming"), b"").unwrap();
        // The watcher finishes while the reader waits: on the reader's first
        // `sleep`, which it reaches only by seeing the marker.
        let bin = base.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        crate::test_exec::install_then_once(
            &bin,
            "sleep",
            &format!(
                "printf kept >{}; rm -f {}",
                crate::render::sh_quote(&directory.join("stdout.log").to_string_lossy()),
                crate::render::sh_quote(&directory.join("log_trimming").to_string_lossy()),
            ),
        );

        let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        let output = Command::new("sh")
            .arg("-c")
            .arg(log_script(&root, &job_id(), false, 0, 4096))
            .env("PATH", path)
            .output()
            .unwrap();
        let _ = std::fs::remove_dir_all(&base);

        let text = std::str::from_utf8(&output.stdout).unwrap();
        assert!(text.starts_with("generation=1\n"), "{text}");
        let slice = crate::job::LogSlice::parse(text, 0).unwrap();
        assert_eq!(slice.data, b"kept", "{text}");
    }

    /// A trim that starts after the read's marker check moves the generation
    /// first; the read sees that and reads again rather than labelling what it
    /// took with the generation it started under.
    #[cfg(unix)]
    #[test]
    fn a_log_read_the_generation_moved_under_is_read_again() {
        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-log-read-moved-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
        let directory = std::path::PathBuf::from(root.job_dir(&job_id()));
        std::fs::create_dir_all(&directory).unwrap();
        let log = directory.join("stdout.log");
        let generation = directory.join("log_generation");
        std::fs::write(&log, b"old-head|kept").unwrap();
        std::fs::write(&generation, b"1\n").unwrap();
        let bin = base.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        crate::test_exec::install_then_once(
            &bin,
            "wc",
            &format!(
                "printf 2 >{}; printf kept >{}",
                crate::render::sh_quote(&generation.to_string_lossy()),
                crate::render::sh_quote(&log.to_string_lossy()),
            ),
        );

        let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        let output = Command::new("sh")
            .arg("-c")
            .arg(log_script(&root, &job_id(), false, 0, 4096))
            .env("PATH", path)
            .output()
            .unwrap();
        let _ = std::fs::remove_dir_all(&base);

        let text = std::str::from_utf8(&output.stdout).unwrap();
        assert!(text.starts_with("generation=2\n"), "{text}");
        let slice = crate::job::LogSlice::parse(text, 0).unwrap();
        assert_eq!(slice.size, 4, "{text}");
        assert_eq!(slice.data, b"kept", "{text}");
    }

    #[test]
    fn a_log_read_at_the_top_of_the_offset_range_asks_for_the_end_and_not_the_start() {
        // `tail -c +N` is one-based, so the script adds one to the offset. In a
        // release build `u64::MAX + 1` is zero, and `tail -c +0` is the whole
        // file — the request for "anything after the end" would have returned
        // the log from the beginning, on every face that takes an offset.
        let root = StateRoot::new("/home/a", "machine");
        let script = log_script(&root, &job_id(), false, u64::MAX, 4096);
        assert!(
            script.contains(&format!("tail -c +{}", u64::MAX)),
            "{script}"
        );
        assert!(!script.contains("tail -c +0"), "{script}");
    }

    fn meta() -> JobMeta {
        JobMeta {
            schema: crate::contract::SCHEMA.to_owned(),
            run_id: None,
            job_id: job_id(),
            manifest_id: None,
            gang_id: None,
            rank: None,
            tag: None,
            host: "edge".to_owned(),
            owner: "alice".to_owned(),
            submitted_at: "2026-08-19T10:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: DEFAULT_LOG_CAP_BYTES,
            axes: BTreeMap::new(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        }
    }

    #[test]
    fn a_tilde_cwd_resolves_against_the_target_home() {
        let home = spacedeck_test_support::scratch("cwd-home");
        std::fs::create_dir_all(home.join("ws rs/it's")).unwrap();
        let odd = "$HOME `false` \n $(false)";
        std::fs::create_dir_all(home.join(odd)).unwrap();
        let resolve = |cwd: &str| {
            let output = Command::new("/bin/dash")
                .arg("-c")
                .arg(format!("cd -- {} && pwd -P", cd_target(cwd)))
                .env("HOME", &home)
                .current_dir(&home)
                .output()
                .unwrap();
            (
                output.status.success(),
                String::from_utf8(output.stdout).unwrap().trim().to_owned(),
            )
        };
        let real = home.canonicalize().unwrap();
        assert_eq!(resolve("~"), (true, real.display().to_string()));
        assert_eq!(resolve("~/"), (true, real.display().to_string()));
        // Expansions, substitutions and newlines after `~/` stay data.
        assert_eq!(
            resolve(&format!("~/{odd}")),
            (true, real.join(odd).display().to_string())
        );
        assert_eq!(
            resolve("~/ws rs/it's"),
            (true, real.join("ws rs/it's").display().to_string())
        );
        assert_eq!(
            resolve(&home.join("ws rs").display().to_string()),
            (true, real.join("ws rs").display().to_string())
        );
        // `~user` and a tilde that is not leading stay literal.
        assert!(!resolve("~nobody-spacedeck").0);
        assert!(!resolve("ws rs/~").0);
        std::fs::remove_dir_all(&home).unwrap();
    }

    fn spec() -> LaunchSpec {
        LaunchSpec::new(
            StateRoot::new("/home/user", "m1"),
            job_id(),
            RenderedCommand::Argv(vec!["sleep".to_owned(), "1".to_owned()]),
            meta(),
        )
    }

    /// Writes an executable fake tool `name` into `dir`.
    fn install_fake(dir: &std::path::Path, name: &str, body: &str) {
        use std::os::unix::fs::PermissionsExt as _;

        let file = dir.join(name);
        std::fs::write(&file, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    /// The payload's own order: select on the inventory PATH, then let the
    /// job's environment replace PATH and enter the job's cwd, then run the
    /// bounded command.
    fn memory_payload(job_path: Option<&std::path::Path>) -> String {
        let job_path = job_path.map_or_else(String::new, |path| {
            format!("export PATH={}\n", sh_quote(path.to_str().unwrap()))
        });
        format!(
            "{}\n{job_path}cd /\n{}",
            memory_backend_selection(),
            render_payload_command(Some(1024 * 1024), "printf payload")
        )
    }

    /// Fake tool directories under `root`: `systemd` (a user manager and
    /// `systemd-run`), `fallback` (no user manager, `prlimit`) and `neither`.
    /// The chosen fake records its arguments in `$PATH_MARKER` and runs the
    /// wrapped `sh -c` with `/bin/sh` itself: the PATH it inherits holds only
    /// the fakes.
    fn memory_backends(root: &std::path::Path) -> [std::path::PathBuf; 3] {
        let dirs = ["systemd", "fallback", "neither"].map(|name| root.join(name));
        for dir in &dirs {
            std::fs::create_dir(dir).unwrap();
        }
        let [systemd, fallback, _] = &dirs;
        install_fake(systemd, "systemctl", "exit 0");
        install_fake(
            systemd,
            "systemd-run",
            "printf '%s\n' \"$*\" >\"$PATH_MARKER\"; shift 6; exec /bin/sh \"$@\"",
        );
        install_fake(systemd, "prlimit", "echo unexpected-prlimit >&2; exit 98");
        install_fake(fallback, "systemctl", "exit 1");
        install_fake(
            fallback,
            "systemd-run",
            "echo unexpected-systemd >&2; exit 98",
        );
        install_fake(
            fallback,
            "prlimit",
            "printf '%s\n' \"$*\" >\"$PATH_MARKER\"; shift 3; exec /bin/sh \"$@\"",
        );
        dirs
    }

    /// Runs `script` under dash with `path` as PATH from `cwd`; returns the
    /// output and the arguments the chosen fake recorded.
    fn run_memory_payload(
        script: &str,
        path: &std::ffi::OsStr,
        cwd: &std::path::Path,
        marker: &std::path::Path,
    ) -> (std::process::Output, String) {
        let _ = std::fs::remove_file(marker);
        let output = Command::new("/bin/dash")
            .arg("-c")
            .arg(script)
            .current_dir(cwd)
            .env("PATH", path)
            .env("PATH_MARKER", marker)
            .output()
            .unwrap();
        let recorded = std::fs::read_to_string(marker).unwrap_or_default();
        (output, recorded)
    }

    #[test]
    fn memory_limit_launch_renders_both_backends_and_refuses_without_either() {
        let root = spacedeck_test_support::scratch("memory-max-launch");
        let [_, _, neither] = memory_backends(&root);
        let mut launch_spec = spec();
        launch_spec.state_root = StateRoot::under(root.to_str().unwrap(), "memory-test");
        launch_spec.memory_max_bytes = Some(1024 * 1024);
        let rendered = launch(&launch_spec).unwrap();
        for expected in [
            "systemctl --user show-environment",
            "\"$SD_MEM_SYSTEMD\" --user --scope -p MemoryMax=1048576 --",
            "\"$SD_MEM_PRLIMIT\" --as=1048576 --",
            "exit 69",
        ] {
            assert!(rendered.script.contains(expected), "missing {expected}");
        }

        let marker = root.join("called");
        let (refused, _) =
            run_memory_payload(&rendered.script, neither.as_os_str(), &root, &marker);
        assert!(MEMORY_LIMIT_REFUSAL.contains(MEMORY_LIMIT_UNAVAILABLE_MARKER));
        assert!(MEMORY_LIMIT_REFUSAL.ends_with(&format!("exit {MEMORY_LIMIT_UNAVAILABLE_EXIT}")));
        assert_eq!(
            refused.status.code(),
            Some(MEMORY_LIMIT_UNAVAILABLE_EXIT),
            "{refused:?}"
        );
        assert!(
            String::from_utf8_lossy(&refused.stderr).contains("spacedeck: memory_max unavailable")
        );
        assert!(!root.join("memory-test/jobs").exists());

        let (payload_refused, _) =
            run_memory_payload(&memory_payload(None), neither.as_os_str(), &root, &marker);
        assert_eq!(
            payload_refused.status.code(),
            Some(69),
            "{payload_refused:?}"
        );
        assert_eq!(
            render_payload_command(None, "echo original"),
            "echo original"
        );
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn memory_limit_payload_prefers_systemd_and_falls_back_to_prlimit() {
        let root = spacedeck_test_support::scratch("memory-max-backends");
        let [systemd, fallback, _] = memory_backends(&root);
        let marker = root.join("called");
        for (path, expected) in [(&systemd, "MemoryMax=1048576"), (&fallback, "--as=1048576")] {
            let (output, recorded) =
                run_memory_payload(&memory_payload(None), path.as_os_str(), &root, &marker);
            assert!(output.status.success(), "{output:?}");
            assert_eq!(output.stdout, b"payload");
            assert!(recorded.contains(expected), "{recorded}");
        }
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn memory_limit_payload_keeps_the_tool_chosen_on_the_inventory_path() {
        let root = spacedeck_test_support::scratch("memory-max-path");
        let [_, fallback, _] = memory_backends(&root);
        let marker = root.join("called");
        let bare = root.join("bare");
        std::fs::create_dir(&bare).unwrap();
        std::os::unix::fs::symlink("/bin/sh", bare.join("sh")).unwrap();
        for (script, path) in [
            // A job that replaces PATH keeps the bound chosen on the inventory
            // PATH: the payload runs the chosen tool by absolute path rather
            // than looking again where only `sh` exists.
            (memory_payload(Some(&bare)), fallback.as_os_str()),
            // A tool found through a relative PATH entry still runs after the
            // payload has left the directory the lookup ran in.
            (memory_payload(None), std::ffi::OsStr::new("fallback")),
        ] {
            let (output, recorded) = run_memory_payload(&script, path, &root, &marker);
            assert!(output.status.success(), "{output:?}");
            assert_eq!(output.stdout, b"payload");
            assert!(recorded.contains("--as=1048576"), "{recorded}");
        }
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn launch_spec_run_id_builder_sets_the_metadata_version_fence() {
        let run_id =
            RunId::parse("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
                .unwrap();
        let spec = spec().with_run_id(run_id.clone());
        assert_eq!(spec.meta.schema, crate::job::JOB_META_V2_SCHEMA);
        assert_eq!(spec.meta.run_id.as_ref(), Some(&run_id));
        assert!(spec.meta.is_supported_version());
        let rendered = launch(&spec).unwrap();
        assert!(rendered.script.contains("run_identity"));
        assert!(rendered.script.contains(&format!("v2:{}", run_id.as_str())));
    }

    /// Creates and then drains a real process group, returning its now-absent
    /// id. A made-up large number can fail with `EINVAL`/`EOVERFLOW` rather
    /// than the positive `ESRCH` proof the reclaim protocol requires.
    fn dead_process_group() -> u32 {
        let marker = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-dead-pgid-{}-{}-{}",
            std::process::id(),
            job_id().as_str(),
            DEAD_PGID_MARKER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_file(&marker);
        let marker_text = sh_quote(marker.to_str().unwrap());
        let mut child = Command::new("setsid")
            .args([
                "sh",
                "-c",
                &format!("printf '%s\\n' \"$$\" >{marker_text}; sleep 30"),
            ])
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while !marker.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let pgid = std::fs::read_to_string(&marker)
            .unwrap()
            .trim()
            .parse::<u32>()
            .unwrap();
        let _ = Command::new("sh")
            .arg("-c")
            .arg(format!("kill -KILL -{pgid}"))
            .status();
        let _ = child.wait();
        std::fs::remove_file(marker).unwrap();
        pgid
    }

    /// Runs a generated script through `sh -n`, which parses without executing.
    ///
    /// Cheap, and it catches the whole class of defect that matters most here:
    /// a script that is generated wrong is a job that fails on a remote host,
    /// where the diagnosis costs a round trip and a puzzled human.
    fn parses(script: &str) -> bool {
        let mut child = Command::new("sh")
            .arg("-n")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        {
            use std::io::Write as _;
            child
                .stdin
                .as_mut()
                .unwrap()
                .write_all(script.as_bytes())
                .unwrap();
        }
        let out = child.wait_with_output().unwrap();
        if !out.status.success() {
            eprintln!("{}", String::from_utf8_lossy(&out.stderr));
            eprintln!("--- script ---\n{script}");
        }
        out.status.success()
    }

    #[test]
    fn the_poll_reads_a_job_s_status_after_its_liveness_and_not_before() {
        // The two halves of a poll's answer have to come from the same moment,
        // or at least from moments ordered the safe way round.
        //
        // Reading the status first meant they were not. A status read as
        // `running`, a job finishing, and liveness checks a moment later
        // finding the group gone and the supervisor gone is exactly the triple
        // that defines `lost` — so a job that exited cleanly was reported as
        // vanished, its exit code discarded, and because `lost` is terminal the
        // client believed it and stopped looking. It showed up as an
        // intermittent `Lost` where `Exited(7)` belonged, under parallel load.
        //
        // Last is safe in a way first is not: a status only moves forwards, so
        // one read after the liveness checks is either the same or terminal,
        // and a terminal status is what `reconcile` trusts first.
        let script = poll_script(&StateRoot::new("/h", "m"), &[], PollScope::Active);

        let status_read = script.find("SD_ST=$(cat").expect("the poll reads a status");
        // One interpreter probes the group and then the supervisor, and the
        // halves of its answer are assigned before the status is read.
        let probe = script
            .find("SD_PAIR=$(python3 -c")
            .expect("the poll probes the group and the supervisor");
        assert!(
            script[probe..].contains("\"$SD_PG\" \"$SD_SP\""),
            "the group is probed before the supervisor:\n{script}"
        );
        let group_check = script
            .find("SD_GROUP_RESULT=${SD_PAIR%%,*}")
            .expect("the poll checks the process group");
        let supervisor_check = script
            .find("SD_SUPERVISOR_RESULT=${SD_PAIR#*,}")
            .expect("the poll checks the supervisor");
        assert!(probe < group_check && probe < supervisor_check, "{script}");

        assert!(
            group_check < status_read,
            "the status is read before the group check, so it can be stale by \
             the time the job is declared dead:\n{script}"
        );
        assert!(
            supervisor_check < status_read,
            "the status is read before the supervisor check:\n{script}"
        );
    }

    #[test]
    fn a_gpu_process_of_ours_is_not_a_foreign_one() {
        // "Foreign" is decided by process group, not by pid: a job's GPU work
        // is usually a *child* of the payload — a python process, a CUDA worker
        // — and a child inherits its parent's group. Comparing pids would call
        // every one of our own workers a stranger and refuse the whole host.
        let mine_and_theirs = "mine\t100\nmine\t200\ngpu\t100\ngpu\t100\ngpu\t999\n";
        assert_eq!(
            parse_foreign_gpu(mine_and_theirs),
            1,
            "distinct groups, not processes: two workers of one neighbour are \
             one neighbour"
        );

        // Every card busy with our own work is not a reason to refuse a host.
        assert_eq!(parse_foreign_gpu("mine\t100\ngpu\t100\n"), 0);
        // A host with no GPUs, or an idle one, answers the same way.
        assert_eq!(parse_foreign_gpu("mine\t100\n"), 0);
        assert_eq!(parse_foreign_gpu(""), 0);
        // And a card busy with nothing of ours is entirely foreign.
        assert_eq!(parse_foreign_gpu("gpu\t7\ngpu\t8\n"), 2);
    }

    #[test]
    fn the_foreign_gpu_probe_fails_when_nvidia_smi_does() {
        // A failing nvidia-smi used to read as an idle card, so a strict host
        // was scheduled onto blind. A listed process that ended before its
        // group was read is simply gone, though, and must not fail the probe
        // by being the loop's last test.
        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-gpu-probe-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(base.to_str().unwrap(), "machine");
        let probe = |name: &str, nvidia_smi: &str| {
            let bin = base.join(name);
            std::fs::create_dir_all(&bin).unwrap();
            crate::test_exec::install_executable(bin.join("nvidia-smi"), nvidia_smi);
            Command::new("sh")
                .arg("-c")
                .arg(foreign_gpu_script(&root))
                .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
                .output()
                .unwrap()
        };

        let failed = probe("failing", "#!/bin/sh\nexit 9\n");
        assert_eq!(
            failed.status.code(),
            Some(3),
            "{}",
            String::from_utf8_lossy(&failed.stderr)
        );
        assert!(
            String::from_utf8_lossy(&failed.stderr).contains("could not list GPU compute"),
            "{}",
            String::from_utf8_lossy(&failed.stderr)
        );

        let vanished = probe("vanished", "#!/bin/sh\necho 4194304999\n");
        assert!(
            vanished.status.success(),
            "{}",
            String::from_utf8_lossy(&vanished.stderr)
        );
        assert_eq!(
            parse_foreign_gpu(&String::from_utf8_lossy(&vanished.stdout)),
            0
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn the_outcome_read_decodes_what_the_payload_printed() {
        use base64::Engine as _;

        // A result line is whatever the payload put on its last non-empty line,
        // which is arbitrary bytes and routinely contains the delimiters a
        // plainer encoding would use — `checkpoint: /path/with=signs`.
        let line = "result: 0.42\tcheckpoint=/tmp/a=b";
        let encoded = base64::engine::general_purpose::STANDARD.encode(line);
        let id = job_id();
        let schema = crate::job::LIFECYCLE_EVENT_SCHEMA;
        let journal = format!(
            "{{\"schema\":\"{schema}\",\"event\":\"supervisor_started\",\"job_id\":\"{id}\"}}\n\
             garbage\n"
        );
        let parsed = parse_outcome(
            &format!(
                "result_line={encoded}\nstarted_at=\nended_at={}\nevents={}\n",
                base64::engine::general_purpose::STANDARD.encode("2026-08-22T10:00:00Z"),
                base64::engine::general_purpose::STANDARD.encode(journal),
            ),
            &id,
        );
        assert_eq!(parsed.result_line.as_deref(), Some(line));
        // An empty file is an absent value rather than an empty string: a job
        // that printed nothing has no result line, and `Some("")` would read
        // like one that printed a blank.
        assert_eq!(parsed.started_at, None);
        assert_eq!(parsed.ended_at.as_deref(), Some("2026-08-22T10:00:00Z"));
        // The journal rides on the same exec: read, filtered, counted.
        assert_eq!(parsed.events.events.len(), 1);
        assert_eq!(parsed.events.events[0].event, "supervisor_started");
        assert_eq!(parsed.events.skipped, 1);
        let empty = parse_outcome("", &id);
        assert_eq!(empty.result_line, None);
        assert_eq!(empty.events, crate::job::LifecycleJournal::default());
        assert_eq!(empty.stderr_tail, None);
        assert!(!empty.stderr_tail_truncated);
    }

    #[test]
    fn the_stderr_tail_parser_keeps_complete_bounded_lines() {
        use base64::Engine as _;

        let id = job_id();
        let response = |bytes: &[u8], source_truncated: bool| {
            format!(
                "stderr_tail={}\nstderr_tail_truncated={}\n",
                base64::engine::general_purpose::STANDARD.encode(bytes),
                usize::from(source_truncated)
            )
        };

        let old = parse_outcome("started_at=\n", &id);
        assert_eq!(old.stderr_tail, None);
        assert!(!old.stderr_tail_truncated);

        let empty = parse_outcome(&response(b"", false), &id);
        assert_eq!(empty.stderr_tail.as_deref(), Some(""));
        assert!(!empty.stderr_tail_truncated);

        let source: String = (0..21).fold(String::new(), |mut text, index| {
            writeln!(text, "diagnostic-{index}").unwrap();
            text
        });
        let parsed = parse_outcome(&response(source.as_bytes(), false), &id);
        let expected: String = (1..21).fold(String::new(), |mut text, index| {
            writeln!(text, "diagnostic-{index}").unwrap();
            text
        });
        assert_eq!(parsed.stderr_tail.as_deref(), Some(expected.as_str()));
        assert!(parsed.stderr_tail_truncated);

        let exact = vec![b'x'; STDERR_TAIL_OUTPUT_BYTES];
        let parsed = parse_outcome(&response(&exact, false), &id);
        let expected_exact = "x".repeat(STDERR_TAIL_OUTPUT_BYTES);
        assert_eq!(parsed.stderr_tail.as_deref(), Some(expected_exact.as_str()));
        assert!(!parsed.stderr_tail_truncated);

        let over = vec![b'x'; STDERR_TAIL_SOURCE_BYTES];
        let parsed = parse_outcome(&response(&over, false), &id);
        assert_eq!(parsed.stderr_tail.as_deref(), Some(""));
        assert!(parsed.stderr_tail_truncated);

        let mut invalid = vec![0xff; 1400];
        invalid.extend_from_slice(b"\nlast\n");
        let parsed = parse_outcome(&response(&invalid, false), &id);
        assert_eq!(parsed.stderr_tail.as_deref(), Some("last\n"));
        assert!(parsed.stderr_tail_truncated);
        assert!(
            parsed
                .stderr_tail
                .as_ref()
                .is_some_and(|tail| tail.len() <= STDERR_TAIL_OUTPUT_BYTES)
        );

        let parsed = parse_outcome(&response(b"partial-leading\nknown\n", true), &id);
        assert_eq!(parsed.stderr_tail.as_deref(), Some("known\n"));
        assert!(parsed.stderr_tail_truncated);

        let oversized = format!(
            "stderr_tail={}\nstderr_tail_truncated=0\n",
            "A".repeat(STDERR_TAIL_MAX_ENCODED_BYTES + 1)
        );
        let parsed = parse_outcome(&oversized, &id);
        assert_eq!(parsed.stderr_tail, None);
        assert!(!parsed.stderr_tail_truncated);
    }

    /// The journal is read as a bounded tail. A journal longer than its
    /// writer's cap loses the first line the cut may have split, so no
    /// partial line reaches the parser as a skipped one; a journal within the
    /// cap is read whole.
    #[cfg(unix)]
    #[test]
    fn the_outcome_script_reads_the_journal_as_a_bounded_tail() {
        use crate::render::WireCommand;
        use std::path::PathBuf;

        let base = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-outcome-events-tail-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::new(base.to_str().unwrap(), "machine");
        let id = job_id();
        let directory = PathBuf::from(root.job_dir(&id));
        std::fs::create_dir_all(&directory).unwrap();
        let tmp = base.join("tmp");
        std::fs::create_dir_all(&tmp).unwrap();
        let line = |event: &str| {
            format!(
                "{{\"schema\":\"{}\",\"event\":\"{event}\",\"job_id\":\"{id}\"}}\n",
                crate::job::LIFECYCLE_EVENT_SCHEMA
            )
        };
        let read = || {
            let wire = WireCommand::default().render(&outcome_script(&root, &id));
            let output = Command::new("sh")
                .arg("-c")
                .arg(wire)
                .env("TMPDIR", &tmp)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            parse_outcome(&String::from_utf8(output.stdout).unwrap(), &id).events
        };
        let cap = usize::try_from(crate::job::LIFECYCLE_EVENT_CAP_BYTES).unwrap();

        // One damaged line far longer than the cap, then a good one.
        let mut damaged = vec![b'x'; 2 * cap];
        damaged.push(b'\n');
        damaged.extend_from_slice(line("supervisor_started").as_bytes());
        std::fs::write(directory.join("events.jsonl"), damaged).unwrap();
        let journal = read();
        let names: Vec<&str> = journal.events.iter().map(|e| e.event.as_str()).collect();
        assert_eq!(names, ["supervisor_started"]);
        assert_eq!(journal.skipped, 0, "the cut line must not reach the parser");

        let whole = format!("{}{}", line("supervisor_started"), line("payload_started"));
        std::fs::write(directory.join("events.jsonl"), whole).unwrap();
        let journal = read();
        assert_eq!(journal.events.len(), 2);
        assert_eq!(journal.skipped, 0);

        std::fs::remove_file(directory.join("events.jsonl")).unwrap();
        let journal = read();
        assert!(journal.events.is_empty() && journal.skipped == 0);

        let _ = std::fs::remove_dir_all(base);
    }

    #[cfg(unix)]
    #[test]
    fn the_isolated_outcome_script_reads_a_bounded_stderr_tail() {
        use crate::render::WireCommand;
        use std::os::unix::fs::PermissionsExt;
        use std::path::PathBuf;

        let base = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-outcome-stderr-tail-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::new(base.to_str().unwrap(), "machine");
        let id = job_id();
        let directory = PathBuf::from(root.job_dir(&id));
        std::fs::create_dir_all(&directory).unwrap();
        let tmp = base.join("tmp");
        std::fs::create_dir_all(&tmp).unwrap();
        let source: String = (0..25).fold(String::new(), |mut text, index| {
            writeln!(text, "diagnostic-{index}").unwrap();
            text
        });
        std::fs::write(directory.join("stderr.log"), source).unwrap();
        let sentinel = base.join("sentinel");
        std::fs::write(&sentinel, b"untouched").unwrap();
        let planted = directory.join(format!(
            ".spacedeck-outcome-stderr-tail.{}",
            std::process::id()
        ));
        std::os::unix::fs::symlink(&sentinel, &planted).unwrap();
        std::fs::set_permissions(&directory, PermissionsExt::from_mode(0o555)).unwrap();

        let run = || {
            let wire = WireCommand::default().render(&outcome_script(&root, &id));
            let output = Command::new("sh")
                .arg("-c")
                .arg(wire)
                .env("TMPDIR", &tmp)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap()
        };
        let stdout = run();
        let parsed = parse_outcome(&stdout, &id);
        let expected: String = (5..25).fold(String::new(), |mut text, index| {
            writeln!(text, "diagnostic-{index}").unwrap();
            text
        });
        assert_eq!(parsed.stderr_tail.as_deref(), Some(expected.as_str()));
        assert!(parsed.stderr_tail_truncated);
        assert_eq!(std::fs::read(&sentinel).unwrap(), b"untouched");
        assert!(planted.exists());
        std::fs::set_permissions(&directory, PermissionsExt::from_mode(0o755)).unwrap();

        std::fs::remove_file(directory.join("stderr.log")).unwrap();
        let missing = parse_outcome(&run(), &id);
        assert_eq!(missing.stderr_tail, None);
        assert!(!missing.stderr_tail_truncated);

        std::fs::write(directory.join("stderr.log"), b"").unwrap();
        let empty = parse_outcome(&run(), &id);
        assert_eq!(empty.stderr_tail.as_deref(), Some(""));
        assert!(!empty.stderr_tail_truncated);
        assert!(std::fs::read_dir(&tmp).unwrap().next().is_none());

        let _ = std::fs::remove_dir_all(base);
    }

    #[test]
    fn every_generated_script_parses_as_posix_sh() {
        let mut spec = spec();
        let root = spec.state_root.clone();
        assert!(parses(&launch(&spec).unwrap().script));
        spec.setsid_wait = false;
        assert!(parses(&launch(&spec).unwrap().script));
        spec.log_cap_bytes = 0;
        assert!(parses(&launch(&spec).unwrap().script));
        assert!(parses(&poll_script(&root, &[job_id()], PollScope::Active)));
        assert!(parses(&poll_script(&root, &[], PollScope::All)));
        assert!(parses(&claim_slots_script(&root, &job_id(), 2, 8)));
        assert!(parses(&foreign_gpu_script(&root)));
        assert!(parses(&outcome_script(&root, &job_id())));
    }

    #[test]
    fn the_generated_payload_and_supervisor_parse_on_their_own() {
        // They are written to files and run by a fresh `sh`, so a syntax error
        // in one of them would not be caught by parsing the launcher.
        let spec = spec();
        assert!(parses(&payload_script(&spec).unwrap()));
        assert!(parses(&supervisor_script(&spec)));
        let mut degraded = spec.clone();
        degraded.setsid_wait = false;
        assert!(parses(&payload_script(&degraded).unwrap()));
        assert!(parses(&supervisor_script(&degraded)));
    }

    #[test]
    fn a_failed_supervisor_handoff_records_lost_and_returns_its_lease() {
        // A failed `setsid` used to leave an active `launching` record and its
        // slot forever. Exercise the target script with a failing stand-in so
        // the recovery path is checked against a real shell and filesystem.
        use std::path::PathBuf;

        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-launch-failure-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let root = StateRoot::under(base.to_str().unwrap(), "machine");
        let id = job_id();
        let claim = Command::new("sh")
            .arg("-c")
            .arg(claim_slots_script(&root, &id, 1, 1))
            .output()
            .unwrap();
        assert!(
            claim.status.success(),
            "{}",
            String::from_utf8_lossy(&claim.stderr)
        );
        let slots = parse_claim(&String::from_utf8_lossy(&claim.stdout)).unwrap();
        let mut launch_spec = LaunchSpec::new(
            root.clone(),
            id.clone(),
            RenderedCommand::Argv(vec!["true".to_owned()]),
            JobMeta { slots, ..meta() },
        );
        launch_spec.log_cap_bytes = 0;

        let fake_bin = base.join("bin");
        std::fs::create_dir_all(&fake_bin).unwrap();
        let fake_setsid = fake_bin.join("setsid");
        crate::test_exec::install_executable(&fake_setsid, "#!/bin/sh\nexit 1\n");
        let path = format!("{}:/usr/bin:/bin", fake_bin.display());
        let out = Command::new("sh")
            .arg("-c")
            .arg(launch(&launch_spec).unwrap().script)
            .env("PATH", path)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("launch=indeterminate"),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
        assert_eq!(
            std::fs::read_to_string(PathBuf::from(root.job_dir(&id)).join("status")).unwrap(),
            "lost\n"
        );
        assert!(!PathBuf::from(root.active_entry(&id)).exists());
        assert!(
            !PathBuf::from(&launch_spec.meta.slots[0])
                .join(id.as_str())
                .exists()
        );
        assert!(
            !PathBuf::from(root.path())
                .join("claims")
                .join(id.as_str())
                .exists()
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn concurrent_same_id_gpu_claims_leave_one_lease_during_delayed_publication() {
        // The absent-job probe happens before the target claim. Without a
        // target-side id gate, two callers can each reserve a different GPU,
        // then one loses the atomic job-directory mkdir while its child lease
        // remains stranded until a later cleanup path runs.
        use std::io::Write as _;
        use std::path::PathBuf;
        use std::time::{Duration, Instant};

        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-same-id-gpu-race-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(base.to_str().unwrap(), "machine");
        let id = job_id();
        let claim = claim_slots_script(&root, &id, 1, 2);

        let mut claimers = Vec::new();
        for _ in 0..2 {
            claimers.push(
                Command::new("sh")
                    .arg("-c")
                    .arg(&claim)
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                    .unwrap(),
            );
        }
        let outputs: Vec<_> = claimers
            .into_iter()
            .map(|child| child.wait_with_output().unwrap())
            .collect();
        let claimed = outputs
            .iter()
            .filter(|output| String::from_utf8_lossy(&output.stdout).contains("result=claimed"))
            .count();
        let existing = outputs
            .iter()
            .filter(|output| String::from_utf8_lossy(&output.stdout).contains("result=existing"))
            .count();
        assert_eq!(claimed, 1, "claim outputs: {outputs:?}");
        assert_eq!(existing, 1, "claim outputs: {outputs:?}");

        let slots = outputs
            .iter()
            .find_map(|output| parse_claim(&String::from_utf8_lossy(&output.stdout)))
            .expect("the winning claim did not report its slot");
        assert_eq!(slots.len(), 1);

        let mut spec = LaunchSpec::new(
            root.clone(),
            id.clone(),
            RenderedCommand::Argv(vec!["sleep".to_owned(), "1".to_owned()]),
            JobMeta {
                slots: slots.clone(),
                ..meta()
            },
        );
        spec.log_cap_bytes = 0;
        let rendered = launch(&spec).unwrap();
        // Keep the winner between its atomic job-directory claim and metadata
        // publication. The losing claim must still observe the id gate and
        // must not acquire a second GPU child lease in this interval.
        let marker = rendered.script.find("meta.json.tmp").unwrap();
        let line_start = rendered.script[..marker].rfind('\n').unwrap() + 1;
        let mut delayed_script = rendered.script;
        delayed_script.insert_str(line_start, "sleep 1\n");

        let mut winner = Command::new("sh")
            .arg("-c")
            .arg(delayed_script)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        winner.stdin.take().unwrap().write_all(&[]).unwrap();

        let job_dir = PathBuf::from(root.job_dir(&id));
        let deadline = Instant::now() + Duration::from_secs(3);
        while !job_dir.is_dir() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(job_dir.is_dir(), "winner never claimed its job directory");
        assert!(
            !job_dir.join("meta.json").exists(),
            "winner published metadata before the delayed window was checked"
        );

        let loser = Command::new("sh").arg("-c").arg(&claim).output().unwrap();
        assert!(loser.status.success(), "{loser:?}");
        assert_eq!(
            String::from_utf8_lossy(&loser.stdout).trim(),
            "result=existing"
        );
        let held_children = std::fs::read_dir(root.path().to_owned() + "/slots")
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|slot| std::fs::read_dir(slot.path()).ok())
            .flat_map(|children| children.filter_map(Result::ok))
            .filter(|child| child.file_name() == id.as_str())
            .count();
        assert_eq!(held_children, 1, "the loser acquired a second GPU lease");
        assert!(
            PathBuf::from(root.path())
                .join("claims")
                .join(id.as_str())
                .is_dir(),
            "the winner's id claim was lost during delayed publication"
        );

        let winner_output = winner.wait_with_output().unwrap();
        assert!(winner_output.status.success(), "{winner_output:?}");
        let release_deadline = Instant::now() + Duration::from_secs(8);
        while slots[0].is_empty() && Instant::now() < release_deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        while PathBuf::from(&slots[0]).exists() && Instant::now() < release_deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !PathBuf::from(&slots[0]).exists(),
            "winner lease was not released after terminal completion"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn the_supervisor_detaches_its_standard_descriptors() {
        // Without this, sshd holds the channel open until the payload's fds
        // reach EOF and every submit blocks for the job's lifetime — 5.2 s
        // against 0.18 s, measured. Detachment is the entire point.
        let script = launch(&spec()).unwrap().script;
        assert!(script.contains("</dev/null >/dev/null 2>&1 &"), "{script}");
    }

    #[test]
    fn the_payload_runs_in_a_second_session() {
        // Cancellation kills the payload's group. A supervisor sharing that
        // group would be killed by the cancel it is meant to record.
        let supervisor = supervisor_script(&spec());
        assert!(supervisor.contains("setsid --wait sh \"$SD_DIR/payload.sh\""));
    }

    #[test]
    fn a_killing_record_without_a_code_never_writes_a_bare_exited() {
        // `payload_done` can exist while `SD_CODE` is empty (the degraded path
        // reads the code from a second marker). The `killing` arm used to
        // write `exited:` with nothing after the colon; it must demand a code,
        // exactly as the default arm does, and otherwise let the controller
        // state classify the outcome.
        for supervisor in [supervisor_script(&spec()), {
            let mut degraded = spec();
            degraded.setsid_wait = false;
            supervisor_script(&degraded)
        }] {
            assert!(
                supervisor.contains(
                    "if [ \"$SD_NATURAL\" = yes ] && [ -n \"$SD_CODE\" ]; then SD_ST=\"exited:$SD_CODE\""
                ),
                "{supervisor}"
            );
            assert!(
                !supervisor.contains("if [ \"$SD_NATURAL\" = yes ]; then"),
                "{supervisor}"
            );
        }
    }

    #[test]
    fn the_drain_never_probes_group_zero_and_leaves_with_its_directory() {
        // `killpg(0, 0)` asks about the supervisor's own group, which is
        // always alive; the poll's guard rejects a leading zero and so must
        // the drain. And a job directory removed under the supervisor leaves
        // nothing to write into, so the loop exits rather than waiting on a
        // controller state it can never read.
        let mut uncapped = spec();
        uncapped.log_cap_bytes = 0;
        let supervisor = supervisor_script(&uncapped);
        assert!(
            supervisor.contains("  ''|0*|*[!0-9]*) : ;;\n  *)\n    while :; do\n      [ -d \"$SD_DIR\" ] || exit 0\n"),
            "{supervisor}"
        );
        let mut capped = spec();
        capped.log_cap_bytes = 4096;
        let capped = supervisor_script(&capped);
        assert!(
            capped.contains("if [ ! -d \"$SD_DIR\" ]; then\n        trap '' TERM\n        kill -TERM 0 2>/dev/null || true\n        wait \"$SD_WATCH\" 2>/dev/null || true\n        trap - TERM\n        exit 0\n      fi"),
            "{capped}"
        );
    }

    #[test]
    fn the_supervisor_never_asks_setsid_to_fork() {
        // `--fork` makes `wait` return immediately, so the supervisor records
        // exited:0 while the payload runs on and the slot is released under a
        // live GPU job.
        let supervisor = supervisor_script(&spec());
        assert!(!supervisor.contains("--fork"), "{supervisor}");
    }

    #[test]
    fn the_payload_is_never_a_pipeline() {
        // `$?` would become the filter's status. /bin/sh is dash on Debian and
        // Ubuntu, dash has no pipefail, and every job would record exited:0.
        let payload = payload_script(&spec()).unwrap();
        assert!(
            payload.lines().any(|line| line.trim() == "'sleep' '1'"),
            "{payload}"
        );
        assert!(payload.contains("payload_done.tmp"), "{payload}");
    }

    #[test]
    fn the_payload_resets_the_signal_dispositions_it_inherited() {
        // Backgrounding sets SIGINT and SIGQUIT to ignore in a POSIX shell, and
        // an ignored disposition survives exec — the payload would inherit a
        // permanently deaf Ctrl-C.
        let payload = payload_script(&spec()).unwrap();
        assert!(payload.contains("trap - HUP INT QUIT"), "{payload}");
    }

    #[test]
    fn secrets_never_appear_in_the_command_string() {
        // The command string becomes /proc/<pid>/cmdline, mode 0444, readable
        // by every other user on a shared lab host.
        let mut spec = spec();
        spec.env
            .insert("WANDB_API_KEY".to_owned(), "s3cret-value".to_owned());
        let launch = launch(&spec).unwrap();
        assert!(!launch.script.contains("s3cret-value"), "{}", launch.script);
        assert!(
            !launch.script.contains("WANDB_API_KEY"),
            "{}",
            launch.script
        );
        let payload = String::from_utf8(launch.stdin.clone()).unwrap();
        assert!(payload.starts_with("WANDB_API_KEY="));
        assert!(payload.ends_with('\0'));
        assert!(!payload.contains("s3cret-value"), "the value is encoded");
    }

    #[test]
    fn reclaim_parser_preserves_unknown_liveness_and_prepublication_results() {
        assert_eq!(
            parse_reclaim("result=owner_unknown\n"),
            Reclaim::OwnerUnknown
        );
        assert_eq!(parse_reclaim("result=not_lost\n"), Reclaim::NotLost);
        assert!(
            reclaim_slot_script(&StateRoot::new("/h", "m"), "/h/slot", &job_id(), "tomb")
                .contains("os.killpg")
        );
    }

    #[test]
    fn reclaiming_a_lost_tenant_preserves_live_sibling_reservations() {
        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-reclaim-tenant-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(base.to_str().unwrap(), "machine");
        let tenants = std::path::Path::new(root.path()).join("tenants");
        let owner = job_id();
        std::fs::create_dir_all(tenants.join(owner.as_str())).unwrap();
        std::fs::create_dir_all(tenants.join("live-sibling")).unwrap();
        let job_dir_path = root.job_dir(&owner);
        let job_dir = std::path::Path::new(&job_dir_path);
        std::fs::create_dir_all(job_dir).unwrap();
        std::fs::write(job_dir.join("status"), "lost\n").unwrap();
        std::fs::write(job_dir.join("pgid"), format!("{}\n", dead_process_group())).unwrap();
        let script = reclaim_slot_script(&root, tenants.to_str().unwrap(), &owner, "tenant-tomb");
        let out = Command::new("sh").arg("-c").arg(script).output().unwrap();
        assert!(out.status.success(), "{out:?}");
        assert_eq!(
            parse_reclaim(&String::from_utf8_lossy(&out.stdout)),
            Reclaim::Reclaimed
        );
        assert!(!tenants.join(owner.as_str()).exists());
        assert!(
            tenants.join("live-sibling").is_dir(),
            "reclaim removed a live tenant's reservation"
        );
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn reclaim_cannot_remove_a_new_owner_after_the_slot_parent_is_replaced() {
        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-reclaim-replaced-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(base.to_str().unwrap(), "machine");
        let slot = std::path::Path::new(root.path()).join("slots/0");
        let owner = job_id();
        std::fs::create_dir_all(slot.join(owner.as_str())).unwrap();
        let job_dir_path = root.job_dir(&owner);
        let job_dir = std::path::Path::new(&job_dir_path);
        std::fs::create_dir_all(job_dir).unwrap();
        std::fs::write(job_dir.join("status"), "lost\n").unwrap();
        std::fs::write(job_dir.join("pgid"), format!("{}\n", dead_process_group())).unwrap();
        // Interpose exactly at the namespace mutation, after the generated
        // ownership check: normal cleanup releases the old slot and a new job
        // claims the same parent before this reclaimer resumes.
        let intercept = format!(
            "mv() {{ rmdir {old}; rmdir {slot}; mkdir -p {new}; command mv \"$@\"; }}\n",
            old = sh_quote(slot.join(owner.as_str()).to_str().unwrap()),
            slot = sh_quote(slot.to_str().unwrap()),
            new = sh_quote(slot.join("new-owner").to_str().unwrap()),
        );
        let script = reclaim_slot_script(&root, slot.to_str().unwrap(), &owner, "replaced-tomb");
        let out = Command::new("sh")
            .arg("-c")
            .arg(format!("{intercept}{script}"))
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        assert_eq!(
            parse_reclaim(&String::from_utf8_lossy(&out.stdout)),
            Reclaim::Raced
        );
        assert!(
            slot.join("new-owner").is_dir(),
            "reclaim removed the replacement owner's reservation"
        );
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn an_environment_value_round_trips_through_the_payload_and_the_shell() {
        // The end-to-end property: whatever goes into `env`, the payload's
        // process sees the same bytes. Newlines and `$(...)` included — the
        // latter must arrive as text, not as an executed command.
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-env-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut env = BTreeMap::new();
        env.insert("PLAIN".to_owned(), "hello world".to_owned());
        env.insert("MULTI".to_owned(), "line1\nline2\n".to_owned());
        env.insert(
            "TRICKY".to_owned(),
            "$(touch /tmp/pwned) 'q' \"d\"".to_owned(),
        );
        let payload = env_payload(&env).unwrap();
        std::fs::write(dir.join("env"), &payload).unwrap();

        // The reader, lifted verbatim out of the generated payload script.
        let generated = payload_script(&spec()).unwrap();
        let reader_start = generated.find("if [ -s").unwrap();
        // Stop before the lifecycle status guard; ending at its `printf`
        // would include the newly added `if` without its closing `fi`.
        let reader_end = generated.find("SD_CURRENT=").unwrap();
        let reader = &generated[reader_start..reader_end];
        let script = format!(
            "SD_DIR={}\n{reader}\nprintf '%s|%s|%s' \"$PLAIN\" \"$MULTI\" \"$TRICKY\"\n",
            sh_quote(dir.to_str().unwrap())
        );
        let out = Command::new("sh").arg("-c").arg(&script).output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            "hello world|line1\nline2\n|$(touch /tmp/pwned) 'q' \"d\""
        );
        assert!(
            !std::path::Path::new("/tmp/pwned").exists(),
            "the value was executed rather than assigned"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_hostile_argv_element_cannot_become_a_second_command() {
        let mut spec = spec();
        spec.command = RenderedCommand::Argv(vec![
            "echo".to_owned(),
            "; rm -rf ~; echo".to_owned(),
            "$(whoami)".to_owned(),
        ]);
        let payload = payload_script(&spec).unwrap();
        assert!(
            payload
                .lines()
                .any(|line| line.trim() == r"'echo' '; rm -rf ~; echo' '$(whoami)'"),
            "{payload}"
        );
    }

    #[test]
    fn the_shell_form_is_emitted_without_exec_so_a_pipeline_still_works() {
        let mut spec = spec();
        spec.command = RenderedCommand::Shell("ls | wc -l".to_owned());
        let payload = payload_script(&spec).unwrap();
        assert!(payload.lines().any(|line| line.trim() == "ls | wc -l"));
        assert!(parses(&payload));
    }

    #[test]
    fn a_command_carrying_nul_is_refused_rather_than_dropped_on_the_target() {
        let mut spec = spec();
        spec.command = RenderedCommand::Argv(vec!["printf".to_owned(), "a\0b".to_owned()]);
        assert!(matches!(launch(&spec), Err(LaunchError::ContainsNul)));
        spec.command = RenderedCommand::Shell("printf 'a\0b'".to_owned());
        assert!(matches!(launch(&spec), Err(LaunchError::ContainsNul)));
    }

    #[test]
    fn a_command_carrying_the_here_document_terminator_is_refused() {
        let mut spec = spec();
        spec.command = RenderedCommand::Shell(format!(
            "echo one\nSPACEDECK_EOF_{}\necho two",
            &job_id().as_str()[3..]
        ));
        assert!(matches!(
            launch(&spec),
            Err(LaunchError::TerminatorCollision { .. })
        ));
    }

    #[test]
    fn the_here_document_terminators_are_quoted() {
        // An unquoted terminator would expand the generated scripts' own `$`
        // and backticks at write time, in the wrong process at the wrong
        // moment.
        let script = launch(&spec()).unwrap().script;
        assert!(script.contains("<<'SPACEDECK_EOF_"), "{script}");
    }

    #[test]
    fn the_supervisor_waits_for_the_group_and_not_only_for_the_leader() {
        // `train.sh` ending in `tensorboard --logdir . &` outlives its leader.
        // Releasing the slot when `wait` returns frees a busy card, and marking
        // the job terminal makes the survivor uncancellable.
        let supervisor = supervisor_script(&spec());
        let wait = supervisor.find("SD_CODE=$?").unwrap();
        let drain = supervisor.find("SD_DRAIN_STATE=").unwrap();
        let release = supervisor.find("rmdir \"$SD_SLOT\"").unwrap();
        assert!(wait < drain && drain < release, "{supervisor}");
    }

    #[test]
    fn the_supervisor_releases_slots_without_rm_rf() {
        // Between reading a lease's owner and deleting it, that owner may have
        // released and a new job claimed the slot; `rm -rf` would then destroy
        // a live lease.
        let supervisor = supervisor_script(&spec());
        assert!(supervisor.contains("rmdir \"$SD_SLOT\""), "{supervisor}");
        assert!(!supervisor.contains("rm -rf"), "{supervisor}");
    }

    #[test]
    fn the_supervisor_leaves_the_active_index_after_writing_the_status() {
        let supervisor = supervisor_script(&spec());
        let status = supervisor.find("mv \"$SD_DIR/status.tmp\"").unwrap();
        let index = supervisor.find("rm -f \"$SD_STATE/active").unwrap();
        assert!(
            status < index,
            "the index entry must outlive the status write"
        );
    }

    #[test]
    fn a_status_that_cannot_be_published_keeps_the_leases_and_the_index() {
        // A failed status write used to announce `status_written`, release the
        // slots and leave the active index anyway, so a job vanished from the
        // cheap poll with a status that never became terminal. Run the
        // epilogue against a real shell and filesystem, first with the write
        // failing and then with it succeeding.
        use std::path::PathBuf;

        let base = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-status-unpublished-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(base.to_str().unwrap(), "machine");
        let id = job_id();
        let dir = PathBuf::from(root.job_dir(&id));
        let slot = PathBuf::from(root.path()).join("slots").join("0");
        let owner = slot.join(id.as_str());
        let active = PathBuf::from(root.active_entry(&id));
        let claim = PathBuf::from(root.path()).join("claims").join(id.as_str());
        std::fs::create_dir_all(&owner).unwrap();
        std::fs::create_dir_all(&claim).unwrap();
        std::fs::create_dir_all(active.parent().unwrap()).unwrap();
        std::fs::write(&active, "").unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("status"), "running\n").unwrap();
        std::fs::write(dir.join("slots"), format!("{}\n", slot.display())).unwrap();
        std::fs::write(dir.join("payload_done"), "").unwrap();
        // A directory where the temporary status goes fails the write the way
        // a full disk does.
        std::fs::create_dir(dir.join("status.tmp")).unwrap();

        let mut script = "SD_DIR=\"$1\"\nSD_STATE=\"$2\"\nSD_JOB=\"$3\"\nSD_CODE=0\n".to_owned();
        write_supervisor_epilogue(&mut script, false);
        let run = || {
            let out = Command::new("sh")
                .arg("-c")
                .arg(&script)
                .arg("sh")
                .arg(&dir)
                .arg(root.path())
                .arg(id.as_str())
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        let events = || std::fs::read_to_string(dir.join("events.jsonl")).unwrap_or_default();

        run();
        assert_eq!(
            std::fs::read_to_string(dir.join("status")).unwrap(),
            "running\n"
        );
        assert!(owner.exists(), "the lease was released");
        assert!(active.exists(), "the job left the active index");
        assert!(claim.exists(), "the claim was released");
        assert!(!events().contains("status_written"), "{}", events());

        std::fs::remove_dir(dir.join("status.tmp")).unwrap();
        run();
        assert_eq!(
            std::fs::read_to_string(dir.join("status")).unwrap(),
            "exited:0\n"
        );
        assert!(!owner.exists() && !slot.exists());
        assert!(!active.exists());
        assert!(!claim.exists());
        assert!(events().contains("status_written"), "{}", events());
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn the_supervisor_drains_on_the_controller_and_never_on_a_bare_probe() {
        // Both branches end the wait on the controller's terminal
        // state or on a positive `absent`; neither branch asks `kill -0`.
        let mut spec = spec();
        for setsid_wait in [true, false] {
            spec.setsid_wait = setsid_wait;
            let supervisor = supervisor_script(&spec);
            assert!(
                !supervisor.contains("kill -0 -\"$SD_PG\""),
                "setsid_wait={setsid_wait}: {supervisor}"
            );
            assert!(
                supervisor.contains("drained|terminated|killed) break"),
                "setsid_wait={setsid_wait}: {supervisor}"
            );
            assert!(
                supervisor.contains("[ \"$SD_DRAIN_PROBE\" = absent ] && break"),
                "setsid_wait={setsid_wait}: {supervisor}"
            );
            let drain = supervisor.find("SD_DRAIN_STATE=").unwrap();
            let code = supervisor.find("SD_CODE=").unwrap();
            let status = supervisor.find("mv \"$SD_DIR/status.tmp\"").unwrap();
            assert!(drain < status, "the drain must precede the status write");
            if setsid_wait {
                assert!(code < drain, "the exit code is captured before draining");
            } else {
                assert!(drain < code, "the exit code is read after draining");
            }
        }
    }

    // A poll over every retained job (`PollScope::All`) runs the row body once
    // per directory, so each interpreter start in it is paid per job: the
    // group and supervisor probes used to start two.
    #[test]
    fn the_poll_script_starts_one_interpreter_per_row() {
        let script = poll_script(&StateRoot::new("/h", "m"), &[], PollScope::All);
        let starts = script.matches("python3 -c").count();
        // The row's pair probe, plus the start-key bound check, which only
        // runs for a 20-digit key.
        assert_eq!(starts, 2, "{script}");
        assert_eq!(
            script.matches("SD_PAIR=$(python3 -c").count(),
            1,
            "{script}"
        );
    }

    #[test]
    fn the_poll_script_checks_the_group_and_not_the_leader() {
        let script = poll_script(&StateRoot::new("/h", "m"), &[], PollScope::Active);
        assert!(
            script.contains("SD_GROUP_RESULT=${SD_PAIR%%,*}")
                && script.contains("os.killpg(int(arg), 0)"),
            "{script}"
        );
        assert!(script.contains("SD_D/run_identity"), "{script}");
        assert!(script.contains("SD_META_SCHEMA"), "{script}");
        assert!(script.contains("SD_RUN_IDENTITY=invalid"), "{script}");
        assert!(
            script.contains("$SD_LIVENESS\" \"$SD_RUN_IDENTITY\""),
            "{script}"
        );
    }

    #[test]
    fn the_token_and_foreign_scripts_parse_as_posix_sh() {
        let root = StateRoot::new("/h", "m");
        assert!(parses(&claim_token_script(&root, "abc123", "sd-x")));
        assert!(parses(&token_lookup_script(&root, "abc123")));
        assert!(parses(&foreign_jobs_script("/home/user")));
        assert!(parses(&store_manifest_script(
            &root,
            "sweep",
            "[manifest]\nname = \"x\"\n",
            "-d"
        )));
        assert!(parses(&store_manifest_script(
            &root,
            "sweep",
            "[manifest]\nname = \"x\"\n",
            "-D"
        )));
        assert!(parses(&read_manifest_script(&root, "sweep")));
    }

    #[test]
    fn a_token_claim_parses_all_three_outcomes() {
        use crate::token::TokenClaim;

        assert_eq!(parse_token_claim("result=won\n"), TokenClaim::Won);
        assert_eq!(
            parse_token_claim("result=lost\nowner=sweep-a\n"),
            TokenClaim::Lost {
                owner: "sweep-a".to_owned()
            }
        );
        // A claim with no owner recorded yet is pending, never lost: the caller
        // must retry rather than report "already submitted, id unknown".
        assert_eq!(parse_token_claim("result=lost\n"), TokenClaim::Pending);
        assert_eq!(parse_token_claim("result=pending\n"), TokenClaim::Pending);
        assert_eq!(parse_token_claim(""), TokenClaim::Pending);
    }

    #[test]
    fn a_stored_manifest_round_trips_through_its_encoding() {
        let root = StateRoot::new("/h", "m");
        let text = "[manifest]\nname = \"x\"\non = \"edge\"\n";
        let script = store_manifest_script(&root, "x", text, "-d");
        // The text is encoded, never inlined: a manifest is user-authored and
        // could contain any here-document terminator this code might invent.
        assert!(!script.contains("[manifest]"), "{script}");
        let encoded = base64::engine::general_purpose::STANDARD.encode(text.as_bytes());
        assert_eq!(
            parse_stored_manifest(&format!("result=found\ndata={encoded}\n")).as_deref(),
            Some(text)
        );
        assert!(parse_stored_manifest("result=absent\n").is_none());
    }

    #[test]
    fn storing_a_manifest_uses_the_probed_decoder_and_admits_failure() {
        // Two defects in one line, both of them only visible off Linux. The
        // decoder was hard-coded to `-d` while the probe already knew some
        // hosts spell it `-D`, and `result=stored` was printed unconditionally
        // — so on macOS the store failed and reported success, and `resume`
        // went looking for a manifest that had never been written.
        let root = StateRoot::new("/h", "m");
        let bsd = store_manifest_script(&root, "x", "[manifest]\n", "-D");
        assert!(bsd.contains("base64 -D"), "{bsd}");
        assert!(!bsd.contains("base64 -d"), "{bsd}");

        let gnu = store_manifest_script(&root, "x", "[manifest]\n", "-d");
        assert!(gnu.contains("base64 -d"), "{gnu}");

        for script in [&gnu, &bsd] {
            // The announcement is inside the success branch, and there is a
            // branch to be inside.
            assert!(script.contains("result=failed"), "{script}");
            let stored = script.find("result=stored").unwrap();
            let opens = script.find("if printf").unwrap();
            let closes = script.rfind("\nfi").unwrap();
            assert!(opens < stored && stored < closes, "{script}");
        }
    }

    #[test]
    fn a_manifest_store_actually_writes_what_it_was_given() {
        // `sh -n` proves the script parses; this proves it does the thing.
        use std::io::Write as _;

        let home = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-store-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        let root = StateRoot::new(home.to_str().unwrap(), "m");
        let text = "[manifest]\nname = \"x\"\non = \"edge\"\n";

        let mut child = Command::new("sh")
            .arg("-c")
            .arg(store_manifest_script(&root, "sweep", text, "-d"))
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(&manifest_stdin_payload(text))
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(String::from_utf8_lossy(&out.stdout).contains("result=stored"));
        assert_eq!(
            std::fs::read_to_string(
                std::path::Path::new(&root.manifest_dir("sweep")).join("manifest.toml")
            )
            .unwrap(),
            text
        );

        // A malformed frame fails, and says so rather than leaving a truncated
        // file behind under a success report.
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(store_manifest_script(&root, "broken", text, "-d"))
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"not-a-manifest-frame\n")
            .unwrap();
        let out = child.wait_with_output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(stdout.contains("result=failed"), "{stdout}");
        assert!(
            !std::path::Path::new(&root.manifest_dir("broken"))
                .join("manifest.toml")
                .exists()
        );

        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn a_manifest_store_refuses_nuls_in_frame_boundaries() {
        use std::io::Write as _;

        let home = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-manifest-nul-boundaries-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        let root = StateRoot::new(home.to_str().unwrap(), "m");
        let old_text = "[manifest]\nname = \"old α\"\n# old line\n";
        let new_text = "[manifest]\nname = \"new β\"\n# new line\n";
        let manifest = std::path::Path::new(&root.manifest_dir("sweep")).join("manifest.toml");

        let store = |manifest_id: &str, script_text: &str, frame: &[u8], prefix: &str| {
            let mut child = Command::new("sh")
                .arg("-c")
                .arg(format!(
                    "{prefix}{}",
                    store_manifest_script(&root, manifest_id, script_text, "-d")
                ))
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            child.stdin.take().unwrap().write_all(frame).unwrap();
            child.wait_with_output().unwrap()
        };

        let initial = store("sweep", old_text, &manifest_stdin_payload(old_text), "");
        assert!(
            initial.status.success(),
            "{}",
            String::from_utf8_lossy(&initial.stdout)
        );
        assert_eq!(std::fs::read(&manifest).unwrap(), old_text.as_bytes());

        let mut header_nul = manifest_stdin_payload(new_text);
        header_nul.insert("SPACEDECK_MANIFEST_V1 ".len(), 0);
        let mut trailer_nul = manifest_stdin_payload(new_text);
        trailer_nul.insert(trailer_nul.len() - 1, 0);
        let mut tail_nul = manifest_stdin_payload(new_text);
        tail_nul.push(0);

        for (label, frame) in [
            ("header-nul", header_nul),
            ("trailer-nul", trailer_nul),
            ("tail-nul", tail_nul),
        ] {
            let out = store("sweep", new_text, &frame, "");
            assert!(!out.status.success(), "{label}: NUL frame was accepted");
            assert_eq!(
                String::from_utf8_lossy(&out.stdout),
                "result=failed\n",
                "{label}: unexpected output"
            );
            assert_eq!(
                std::fs::read(&manifest).unwrap(),
                old_text.as_bytes(),
                "{label}"
            );
            assert!(
                std::fs::read_dir(manifest.parent().unwrap())
                    .unwrap()
                    .all(|entry| entry.unwrap().file_name() == "manifest.toml"),
                "{label}: temporary frame remained"
            );
        }

        let replacement = store("sweep", new_text, &manifest_stdin_payload(new_text), "");
        assert!(
            replacement.status.success(),
            "{}",
            String::from_utf8_lossy(&replacement.stdout)
        );
        assert_eq!(std::fs::read(&manifest).unwrap(), new_text.as_bytes());

        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn a_manifest_store_refuses_colliding_frame_and_body_temps() {
        use std::io::Write as _;

        let home = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-manifest-temp-collision-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        let root = StateRoot::new(home.to_str().unwrap(), "m");
        let old_text = "[manifest]\nname = \"old γ\"\n# old line\n";
        let new_text = "[manifest]\nname = \"new δ\"\n# new line\n";
        let store = |manifest_id: &str, script_text: &str, frame: &[u8], prefix: &str| {
            let mut child = Command::new("sh")
                .arg("-c")
                .arg(format!(
                    "{prefix}{}",
                    store_manifest_script(&root, manifest_id, script_text, "-d")
                ))
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            child.stdin.take().unwrap().write_all(frame).unwrap();
            child.wait_with_output().unwrap()
        };

        let cases = [
            ("frame", "collision-frame", b"frame-sentinel\n".as_slice()),
            ("tmp", "collision-tmp", b"tmp-sentinel\n".as_slice()),
        ];

        for (kind, manifest_id, sentinel) in cases {
            let manifest_dir_value = root.manifest_dir(manifest_id);
            let manifest_dir = std::path::Path::new(&manifest_dir_value);
            let manifest = manifest_dir.join("manifest.toml");
            let initial = store(manifest_id, old_text, &manifest_stdin_payload(old_text), "");
            assert!(initial.status.success());
            assert_eq!(std::fs::read(&manifest).unwrap(), old_text.as_bytes());

            let quoted_dir = sh_quote(&manifest_dir_value);
            let prefix = if kind == "frame" {
                format!("printf 'frame-sentinel\\n' > {quoted_dir}/.manifest.toml.frame.$$ && ")
            } else {
                format!("printf 'tmp-sentinel\\n' > {quoted_dir}/.manifest.toml.tmp.$$ && ")
            };
            let out = store(
                manifest_id,
                new_text,
                &manifest_stdin_payload(new_text),
                &prefix,
            );
            assert!(!out.status.success(), "{kind}: collision was accepted");
            assert_eq!(
                String::from_utf8_lossy(&out.stdout),
                "result=failed\n",
                "{kind}: unexpected output"
            );
            assert_eq!(
                std::fs::read(&manifest).unwrap(),
                old_text.as_bytes(),
                "{kind}: old manifest changed"
            );

            let mut sentinel_path = None;
            let mut entries = 0;
            for entry in std::fs::read_dir(manifest_dir).unwrap() {
                let path = entry.unwrap().path();
                entries += 1;
                if path.file_name().unwrap() != "manifest.toml" {
                    sentinel_path = Some(path);
                }
            }
            assert_eq!(entries, 2, "{kind}: created temporary was not cleaned");
            let sentinel_path = sentinel_path.unwrap();
            let name = sentinel_path.file_name().unwrap().to_str().unwrap();
            assert!(
                name.starts_with(&format!(".manifest.toml.{kind}.")),
                "{kind}: unexpected retained path {name:?}"
            );
            assert_eq!(std::fs::read(&sentinel_path).unwrap(), sentinel, "{kind}");

            let replacement = store(manifest_id, new_text, &manifest_stdin_payload(new_text), "");
            assert!(
                replacement.status.success(),
                "{kind}: valid replacement failed"
            );
            assert_eq!(
                std::fs::read(&manifest).unwrap(),
                new_text.as_bytes(),
                "{kind}"
            );
            assert_eq!(std::fs::read(&sentinel_path).unwrap(), sentinel, "{kind}");
            assert_eq!(
                std::fs::read_dir(manifest_dir).unwrap().count(),
                2,
                "{kind}"
            );
        }

        let _ = std::fs::remove_dir_all(&home);
    }

    #[cfg(unix)]
    #[test]
    fn a_manifest_store_refuses_an_owner_mismatch_before_chmod_or_replace() {
        use std::io::Write as _;
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

        let home = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-manifest-owner-mismatch-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&home);
        let root = StateRoot::new(home.to_str().unwrap(), "m");
        let manifest_dir_path = root.manifest_dir("sweep");
        let manifest_dir = std::path::Path::new(&manifest_dir_path);
        std::fs::create_dir_all(manifest_dir).unwrap();
        let manifest = manifest_dir.join("manifest.toml");
        let old = b"old complete manifest\n";
        std::fs::write(&manifest, old).unwrap();
        std::fs::set_permissions(&manifest, std::fs::Permissions::from_mode(0o640)).unwrap();
        let old_mode = std::fs::metadata(&manifest).unwrap().mode() & 0o777;
        let old_dir_mode = std::fs::metadata(manifest_dir).unwrap().mode() & 0o777;

        let bin = home.join("fake-bin");
        std::fs::create_dir_all(&bin).unwrap();
        let id = bin.join("id");
        crate::test_exec::install_executable(&id, "#!/bin/sh\nprintf '1001\\n'\n");
        let stat = bin.join("stat");
        crate::test_exec::install_executable(&stat, "#!/bin/sh\nprintf '2002\\n'\n");

        let text = "[manifest]\nname = \"new\"\n";
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(store_manifest_script(&root, "sweep", text, "-d"))
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let write_result = child
            .stdin
            .take()
            .unwrap()
            .write_all(&manifest_stdin_payload(text));
        let out = child.wait_with_output().unwrap();
        if let Err(error) = write_result {
            assert_eq!(
                error.kind(),
                std::io::ErrorKind::BrokenPipe,
                "writing the valid manifest frame failed unexpectedly"
            );
        }
        assert!(!out.status.success(), "owner mismatch was accepted");
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("result=failed"),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
        assert_eq!(std::fs::read(&manifest).unwrap(), old);
        assert_eq!(
            std::fs::metadata(&manifest).unwrap().mode() & 0o777,
            old_mode,
            "owner refusal changed the existing file mode"
        );
        assert_eq!(
            std::fs::metadata(manifest_dir).unwrap().mode() & 0o777,
            old_dir_mode,
            "owner refusal changed the existing directory mode"
        );
        let entries: Vec<_> = std::fs::read_dir(manifest_dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            entries,
            vec![std::ffi::OsString::from("manifest.toml")],
            "owner refusal changed the manifest directory contents"
        );
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn foreign_jobs_report_the_homes_they_could_not_read() {
        // "No other users" and "I could not look" are the same output without
        // this count, and they mean opposite things on a shared lab host.
        let (jobs, denied) = parse_foreign_jobs(
            "foreign\talice\tsd-01\trunning\nforeign\tbob\tsd-02\tlaunching\ndenied\t3\n",
        );
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[0].owner, "alice");
        assert_eq!(jobs[1].status, "launching");
        assert_eq!(denied, 3);
    }

    #[test]
    fn the_foreign_listing_never_reports_this_users_own_home() {
        let script = foreign_jobs_script("/home/user");
        assert!(script.contains("SD_MINE='/home/user'"), "{script}");
        assert!(script.contains("[ \"$SD_H\" != \"$SD_MINE\" ] || continue"));
    }

    #[test]
    fn a_claim_parses_into_its_slot_paths() {
        let out = "result=claimed\nslot=/h/slots/0\nslot=/h/slots/3\n";
        assert_eq!(
            parse_claim(out),
            Some(vec!["/h/slots/0".to_owned(), "/h/slots/3".to_owned()])
        );
        assert_eq!(parse_claim("result=insufficient\nheld=1\n"), None);
    }

    #[test]
    fn an_unexportable_env_name_is_refused_before_anything_is_sent() {
        let mut spec = spec();
        spec.env.insert("2BAD".to_owned(), "x".to_owned());
        assert!(matches!(
            launch(&spec),
            Err(LaunchError::InvalidEnvName { .. })
        ));
    }

    #[test]
    fn the_log_watcher_moves_the_generation_before_it_moves_the_bytes() {
        // A follower reads `log_generation` to learn its offset is stale. While
        // the bump came after the truncation there was a window where the file
        // had been rewritten and the generation had not moved: a reader landing
        // there took new bytes at an old offset and had nothing to tell it so,
        // which is precisely what the log generation exists to prevent. The other
        // order leaves a generation ahead of the file, which `log_trimming`
        // covers; this test pins both.
        let script = supervisor_script(&spec());
        let bump = script
            .find("log_generation.tmp")
            .expect("the watcher bumps the generation");
        let rewrite = script
            .find("cat \"$SD_F.trim\" >\"$SD_F\"")
            .expect("the watcher rewrites the log");
        assert!(
            bump < rewrite,
            "the generation is bumped after the truncation:\n{script}"
        );
        // Readers wait while `log_trimming` exists, so it has to span both,
        // and only both: copying the kept tail can take long on a large log,
        // and a reader's wait is bounded.
        let copied = script
            .find("tail -c \"$((SD_CAP / 2))\"")
            .expect("the watcher copies the kept tail");
        let marked = script
            .find(": >\"$SD_DIR/log_trimming\"")
            .expect("the watcher marks the trim");
        let cleared = script
            .rfind("rm -f \"$SD_DIR/log_trimming\"")
            .expect("the watcher clears the mark");
        assert!(
            copied < marked && marked < bump && rewrite < cleared,
            "{script}"
        );
    }
}
