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
use crate::render::{sh_quote, RenderError};

/// Default cap on one job's log file, in bytes.
///
/// Unbounded logs fill `$HOME`, which kills the payload *and* the status write
/// *and* every later job on that host — one runaway `print` in a training loop
/// takes down the machine for everyone.
pub const DEFAULT_LOG_CAP_BYTES: u64 = 256 * 1024 * 1024;

/// How much of the log tail is read to find the result line.
const RESULT_TAIL_BYTES: u64 = 64 * 1024;

/// How often the supervisor checks log size, in seconds.
const LOG_CHECK_INTERVAL_SECS: u32 = 30;

/// How long `cancel` waits after `SIGTERM` before escalating, in seconds.
pub const DEFAULT_KILL_GRACE_SECS: u32 = 10;

/// Everything needed to render one job's launch.
#[derive(Debug, Clone)]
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
    /// `PATH` the payload runs under, when the inventory sets one.
    ///
    /// Jobs run under `sh -c`, which sources no rc file, so a payload inherits
    /// whatever `PATH` sshd handed the login shell — typically not the one a
    /// person gets interactively. The inventory's `path` key exists for exactly
    /// that and was read by nothing, so a host whose tools live in
    /// `~/.cargo/bin` ran jobs that could not find them.
    pub path: Option<String>,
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
            path: None,
        }
    }
}

/// A rendered launch: the script to exec, and the bytes to write to its stdin.
#[derive(Debug, Clone, PartialEq, Eq)]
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

/// Errors produced while rendering the target-side scripts.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LaunchError {
    /// The command was empty.
    #[error("cannot launch an empty command")]
    EmptyCommand,
    /// The rendered script does not fit in one command-line argument.
    #[error(
        "the rendered launch script encodes to {bytes} bytes and the most one command-line          argument carries is {ceiling}; move the payload with a `sync` profile and run it from          where it lands"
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
/// [`LaunchError::InvalidEnvName`] for a name that could not be `export`ed.
pub fn env_payload(env: &BTreeMap<String, String>) -> Result<Vec<u8>, LaunchError> {
    let mut out = Vec::new();
    for (name, value) in env {
        if !is_portable_env_name(name) {
            return Err(LaunchError::InvalidEnvName { name: name.clone() });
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
pub fn launch(spec: &LaunchSpec) -> Result<Launch, LaunchError> {
    let dir = spec.state_root.job_dir(&spec.job_id);
    let terminator = format!("SPACEDECK_EOF_{}", &spec.job_id.as_str()[3..]);

    let payload = payload_script(spec)?;
    let supervisor = supervisor_script(spec);
    for text in [&payload, &supervisor] {
        if text.lines().any(|line| line == terminator) {
            return Err(LaunchError::TerminatorCollision { terminator });
        }
    }

    let meta = serde_json::to_string(&spec.meta).map_err(|e| LaunchError::Metadata {
        message: e.to_string(),
    })?;
    let cmd_json = match &spec.command {
        RenderedCommand::Argv(argv) => {
            serde_json::to_string(argv).map_err(|e| LaunchError::Metadata {
                message: e.to_string(),
            })?
        }
        RenderedCommand::Shell(text) => {
            serde_json::to_string(text).map_err(|e| LaunchError::Metadata {
                message: e.to_string(),
            })?
        }
    };

    let mut s = String::new();
    let _ = writeln!(s, "set -e");
    // Everything a job writes is private by default: the env file holds
    // secrets, and the logs hold whatever the payload printed.
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_STATE={}", sh_quote(spec.state_root.path()));
    let _ = writeln!(s, "SD_JOB={}", sh_quote(spec.job_id.as_str()));
    let _ = writeln!(s, "SD_DIR={}", sh_quote(&dir));
    let _ = writeln!(
        s,
        "mkdir -p \"$SD_DIR\" \"$SD_STATE/{}\"",
        crate::job::ACTIVE_DIR
    );
    // Read the env payload before anything else. The channel is drained even
    // when it is empty, which is what lets the client always send EOF and never
    // have to decide whether this command reads stdin.
    let _ = writeln!(s, "cat >\"$SD_DIR/env\"");
    let _ = writeln!(s, "chmod 600 \"$SD_DIR/env\" 2>/dev/null || true");
    write_heredoc(&mut s, "$SD_DIR/payload.sh", &terminator, &payload);
    write_heredoc(&mut s, "$SD_DIR/supervisor.sh", &terminator, &supervisor);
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
    let _ = writeln!(s, "printf 'job_id=%s\\n' \"$SD_JOB\"");

    Ok(Launch {
        script: s,
        stdin: env_payload(&spec.env)?,
    })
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

/// The payload script: session two, and the process group everything else
/// targets.
fn payload_script(spec: &LaunchSpec) -> Result<String, LaunchError> {
    let mut s = String::new();
    let _ = writeln!(s, "# spacedeck payload. Runs in its own session.");
    let _ = writeln!(s, "SD_DIR=\"$1\"");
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
    let _ = writeln!(
        s,
        "printf 'running\\n' >\"$SD_DIR/status.tmp\" && mv \"$SD_DIR/status.tmp\" \"$SD_DIR/status\""
    );
    if let Some(cwd) = &spec.cwd {
        // Failing loudly here beats running in the wrong directory: a training
        // script that cannot find its data usually fails much later and much
        // more confusingly.
        let _ = writeln!(
            s,
            "cd -- {} || {{ echo 'spacedeck: cwd does not exist' >&2; exit 127; }}",
            sh_quote(cwd)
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
            crate::render::render_argv(argv)
        }
        RenderedCommand::Shell(text) => {
            if text.trim().is_empty() {
                return Err(LaunchError::EmptyCommand);
            }
            text.clone()
        }
    };

    if spec.setsid_wait {
        match &spec.command {
            // `exec` makes the real command the group leader, which is one
            // process fewer and one indirection fewer in every `ps` a human
            // reads while debugging.
            RenderedCommand::Argv(_) => {
                let _ = writeln!(s, "exec {command}");
            }
            // A shell fragment may be a pipeline or a list, which `exec`
            // cannot take. The script's exit status is the fragment's, which
            // is what the supervisor reads.
            RenderedCommand::Shell(_) => {
                let _ = writeln!(s, "{command}");
            }
        }
    } else {
        // Degraded host: `setsid` cannot wait, so the supervisor polls the
        // process group and cannot learn an exit code from `wait`. The payload
        // therefore records its own — and, crucially, records it only on a
        // normal exit. A killed payload never reaches this line, so the absence
        // of the file is itself the signal that the job did not end on its own.
        let _ = writeln!(s, "{command}");
        let _ = writeln!(s, "SD_CODE=$?");
        let _ = writeln!(
            s,
            "printf '%s\\n' \"$SD_CODE\" >\"$SD_DIR/payload_exit.tmp\" \
             && mv \"$SD_DIR/payload_exit.tmp\" \"$SD_DIR/payload_exit\""
        );
        let _ = writeln!(s, "exit \"$SD_CODE\"");
    }
    Ok(s)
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
            "setsid --wait sh \"$SD_DIR/payload.sh\" \"$SD_DIR\" \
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
        let _ = writeln!(s, "case \"$SD_PG\" in");
        let _ = writeln!(s, "  ''|*[!0-9]*) : ;;");
        let _ = writeln!(
            s,
            "  *) while kill -0 -\"$SD_PG\" 2>/dev/null; do sleep 1; done ;;"
        );
        let _ = writeln!(s, "esac");
    } else {
        let _ = writeln!(
            s,
            "setsid sh \"$SD_DIR/payload.sh\" \"$SD_DIR\" \
             </dev/null >>\"$SD_DIR/stdout.log\" 2>>\"$SD_DIR/stderr.log\" &"
        );
        // `$!` is useless here — it names the setsid wrapper, which exits at
        // once — so the payload's own pgid file is the rendezvous.
        let _ = writeln!(s, "SD_I=0");
        let _ = writeln!(
            s,
            "while [ ! -s \"$SD_DIR/pgid\" ] && [ \"$SD_I\" -lt 300 ]; do \
             SD_I=$((SD_I + 1)); sleep 1; done"
        );
        let _ = writeln!(s, "SD_PG=$(cat \"$SD_DIR/pgid\" 2>/dev/null || echo '')");
        let _ = writeln!(s, "if [ -n \"$SD_PG\" ]; then");
        let _ = writeln!(
            s,
            "  while kill -0 -\"$SD_PG\" 2>/dev/null; do sleep 1; done"
        );
        let _ = writeln!(s, "fi");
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

/// Everything the supervisor does once the job's process group is empty:
/// record the outcome, release the leases, and leave the index.
fn write_supervisor_epilogue(s: &mut String, has_watcher: bool) {
    let _ = writeln!(s, ": >\"$SD_DIR/ended\"");
    if has_watcher {
        let _ = writeln!(s, "kill \"$SD_WATCH\" 2>/dev/null || true");
    }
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
    let _ = writeln!(s, "case \"$SD_CUR\" in");
    // A cancel in flight wrote `killing`; the payload dying is then the
    // completion of that cancel, not an ordinary exit.
    let _ = writeln!(s, "  killing) SD_ST=killed ;;");
    let _ = writeln!(s, "  unkillable) SD_ST=unkillable ;;");
    let _ = writeln!(s, "  *)");
    let _ = writeln!(
        s,
        "    if [ -n \"$SD_CODE\" ]; then SD_ST=\"exited:$SD_CODE\""
    );
    // No status and no code: the payload did not end on its own and nobody
    // asked it to. That is exactly what `lost` means.
    let _ = writeln!(s, "    else SD_ST=lost; fi ;;");
    let _ = writeln!(s, "esac");
    let _ = writeln!(
        s,
        "printf '%s\\n' \"$SD_ST\" >\"$SD_DIR/status.tmp\" \
         && mv \"$SD_DIR/status.tmp\" \"$SD_DIR/status\""
    );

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
    let _ = writeln!(s, "  while [ ! -f \"$SD_DIR/ended\" ]; do");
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
    // failure the log generation exists to prevent. Bumping first turns that window into the
    // harmless one: a generation that has moved ahead of a file that has not
    // costs the follower one re-read.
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
    let _ = writeln!(
        s,
        "        && cat \"$SD_F.trim\" >\"$SD_F\" && rm -f \"$SD_F.trim\""
    );
    let _ = writeln!(s, "    done");
    let _ = writeln!(s, "    sleep {LOG_CHECK_INTERVAL_SECS}");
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
pub fn poll_script(state_root: &StateRoot, extra: &[JobId], scope: PollScope) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
    let _ = writeln!(
        s,
        "SD_BOOT=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || echo unknown)"
    );
    let _ = writeln!(s, "printf 'boot_id\\t%s\\n' \"$SD_BOOT\"");
    let _ = writeln!(s, "sd_report() {{");
    let _ = writeln!(s, "  SD_JOB=\"$1\"");
    let _ = writeln!(s, "  SD_D=\"$SD_STATE/jobs/$SD_JOB\"");
    let _ = writeln!(s, "  [ -d \"$SD_D\" ] || return 0");
    let _ = writeln!(s, "  SD_PG=$(cat \"$SD_D/pgid\" 2>/dev/null || echo '')");
    let _ = writeln!(
        s,
        "  SD_SP=$(cat \"$SD_D/supervisor_pgid\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "  SD_KEY=$(cat \"$SD_D/start_key\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(s, "  SD_A=no");
    // Liveness is a property of the *group*, not of the leader. A
    // `train.sh` ending in `tensorboard --logdir . &` outlives its leader, and
    // the leader-keyed check freed the slot while the GPU was busy and then
    // refused to signal the survivor, making it uncancellable.
    let _ = writeln!(
        s,
        "  case \"$SD_PG\" in ''|*[!0-9]*) : ;; *) kill -0 -\"$SD_PG\" 2>/dev/null && SD_A=yes ;; esac"
    );
    let _ = writeln!(s, "  SD_B=no");
    let _ = writeln!(
        s,
        "  case \"$SD_SP\" in ''|*[!0-9]*) : ;; *) kill -0 \"$SD_SP\" 2>/dev/null && SD_B=yes ;; esac"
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
    let _ = writeln!(
        s,
        "  printf 'job\\t%s\\t%s\\t%s\\t%s,%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n' \
         \"$SD_JOB\" \"$SD_ST\" \"$SD_PG\" \"$SD_A\" \"$SD_B\" \"$SD_KEY\" \
         \"$SD_MF\" \"$SD_GG\" \"$SD_TN\" \"$SD_TAG\""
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
    s
}

/// The cancel script: verify identity, terminate, escalate, confirm.
///
/// The check and the kill are in one remote exec on purpose. Split across two
/// round trips, the window in which the recorded pgid could stop meaning this
/// job widens to a full RTT, for no benefit.
#[must_use]
pub fn cancel_script(state_root: &StateRoot, id: &JobId, grace_secs: u32) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
    let _ = writeln!(s, "SD_JOB={}", sh_quote(id.as_str()));
    let _ = writeln!(s, "SD_D=\"$SD_STATE/jobs/$SD_JOB\"");
    let _ = writeln!(
        s,
        "[ -d \"$SD_D\" ] || {{ printf 'result=no_such_job\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "SD_PG=$(cat \"$SD_D/pgid\" 2>/dev/null || echo '')");
    let _ = writeln!(
        s,
        "case \"$SD_PG\" in ''|*[!0-9]*) printf 'result=no_pgid\\n'; exit 0 ;; esac"
    );
    // Never signal across a boot-id mismatch. A pgid is recycled after a
    // reboot, so without this the next morning's cancel sends SIGKILL to
    // whatever now owns that number — someone's zellij tree, or another user's
    // work. This is a safety check, not a tidiness one.
    let _ = writeln!(
        s,
        "SD_NOW=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || echo unknown)"
    );
    let _ = writeln!(
        s,
        "SD_WAS=$(cut -d' ' -f1 \"$SD_D/start_key\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_WAS\" = \"$SD_NOW\" ] || {{ printf 'result=stale_boot\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "kill -0 -\"$SD_PG\" 2>/dev/null || {{ printf 'result=already_gone\\n'; exit 0; }}"
    );
    // Recorded before the signal, so the supervisor can tell a cancellation
    // from an ordinary exit however fast the payload dies.
    let _ = writeln!(
        s,
        "printf 'killing\\n' >\"$SD_D/status.tmp\" && mv \"$SD_D/status.tmp\" \"$SD_D/status\""
    );
    let _ = writeln!(s, "kill -TERM -\"$SD_PG\" 2>/dev/null || true");
    let _ = writeln!(s, "SD_I=0");
    let _ = writeln!(s, "while [ \"$SD_I\" -lt {grace_secs} ]; do");
    let _ = writeln!(
        s,
        "  kill -0 -\"$SD_PG\" 2>/dev/null || {{ printf 'result=terminated\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "  sleep 1");
    let _ = writeln!(s, "  SD_I=$((SD_I + 1))");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "kill -KILL -\"$SD_PG\" 2>/dev/null || true");
    let _ = writeln!(s, "sleep 1");
    let _ = writeln!(s, "if kill -0 -\"$SD_PG\" 2>/dev/null; then");
    // A group that survives SIGKILL is in D state — typical of a wedged NVIDIA
    // context. Saying `unkillable` and keeping the slot held is the honest
    // answer: the work is still on the card whatever the kernel thinks of the
    // process.
    let _ = writeln!(
        s,
        "  printf 'unkillable\\n' >\"$SD_D/status.tmp\" && mv \"$SD_D/status.tmp\" \"$SD_D/status\""
    );
    let _ = writeln!(s, "  printf 'result=unkillable\\n'");
    let _ = writeln!(s, "else");
    let _ = writeln!(s, "  printf 'result=killed\\n'");
    let _ = writeln!(s, "fi");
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
    let _ = writeln!(s, "mkdir -p \"$SD_STATE/slots\" 2>/dev/null || true");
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
    let _ = writeln!(s, "    mkdir \"$SD_S/$SD_JOB\" 2>/dev/null || true");
    let _ = writeln!(s, "    SD_GOT=$((SD_GOT + 1))");
    let _ = writeln!(s, "    SD_LIST=\"$SD_LIST$SD_S\\n\"");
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
/// destroy a live lease. Reclaim is one atomic rename into a tomb, after which
/// the reclaimer holds the only reference and can take its time.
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
    // Re-check the owner here rather than trusting the caller's reconcile: the
    // client decided this job was lost some round trips ago.
    let _ = writeln!(
        s,
        "SD_PG=$(cat \"{}/jobs/$SD_JOB/pgid\" 2>/dev/null || echo '')",
        state_root.path()
    );
    let _ = writeln!(s, "case \"$SD_PG\" in");
    let _ = writeln!(s, "  ''|*[!0-9]*) : ;;");
    let _ = writeln!(
        s,
        "  *) kill -0 -\"$SD_PG\" 2>/dev/null &&          {{ printf 'result=owner_alive\\n'; exit 0; }} ;;"
    );
    let _ = writeln!(s, "esac");
    let _ = writeln!(s, "mkdir -p \"$SD_TOMB\" 2>/dev/null || true");
    let _ = writeln!(s, "if mv \"$SD_S\" \"$SD_TOMB/$SD_NAME\" 2>/dev/null; then");
    // Only now, holding the only reference, is destruction safe.
    let _ = writeln!(s, "  rm -rf \"$SD_TOMB/$SD_NAME\" 2>/dev/null || true");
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

/// Stores a manifest's own text on a target, so `resume` works from anywhere.
///
/// The record lives on a *target* rather than in the client's state directory
/// for the same reason a job's does: the machine that submits a manifest
/// is often not the machine that picks it back up. A laptop starts a sweep, the
/// laptop closes, and the drain resumes from the always-on host — which has
/// never seen the manifest file.
///
/// The text arrives base64-encoded in the script rather than through a
/// here-document, because a manifest is user-authored and could contain any
/// terminator this code might invent.
///
/// `decode_flag` is the spelling this host's `base64` decodes with, as the
/// capability probe settled it. It is a parameter rather than a constant
/// because it is `-D` on macOS and the older BSDs, and hard-coding `-d` here
/// made `resume` fail on exactly those hosts — silently, because the old
/// version announced `result=stored` whether or not anything had been.
#[must_use]
pub fn store_manifest_script(
    state_root: &StateRoot,
    manifest_id: &str,
    toml: &str,
    decode_flag: &str,
) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(toml.as_bytes());
    let mut s = String::new();
    let _ = writeln!(
        s,
        "SD_M={}",
        sh_quote(&state_root.manifest_dir(manifest_id))
    );
    let _ = writeln!(s, "mkdir -p \"$SD_M\"");
    // The announcement is inside the success branch. A store that reports
    // itself stored when the decode failed leaves `resume` looking for a
    // manifest nobody wrote, on a host that said it had one.
    let _ = writeln!(
        s,
        "if printf %s {} | base64 {decode_flag} >\"$SD_M/manifest.toml.tmp\" 2>/dev/null \
         && mv \"$SD_M/manifest.toml.tmp\" \"$SD_M/manifest.toml\"; then",
        sh_quote(&encoded)
    );
    let _ = writeln!(s, "  printf 'result=stored\\n'");
    let _ = writeln!(s, "else");
    let _ = writeln!(s, "  rm -f \"$SD_M/manifest.toml.tmp\" 2>/dev/null || true");
    let _ = writeln!(s, "  printf 'result=failed\\n'");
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
    let _ = writeln!(s, "SD_STATE={}", sh_quote(state_root.path()));
    let _ = writeln!(s, "SD_N=0");
    let _ = writeln!(s, "if [ -d \"$SD_STATE/jobs\" ]; then");
    let _ = writeln!(s, "  for SD_D in \"$SD_STATE/jobs/\"*; do");
    let _ = writeln!(s, "    [ -d \"$SD_D\" ] || continue");
    let _ = writeln!(s, "    SD_J=${{SD_D##*/}}");
    // Still indexed as active: leave it alone whatever its age.
    let _ = writeln!(
        s,
        "    [ -e \"$SD_STATE/{}/$SD_J\" ] && continue",
        crate::job::ACTIVE_DIR
    );
    // No `ended` file: the supervisor never finished, so this is either a live
    // job or one whose outcome is still worth reading.
    let _ = writeln!(s, "    [ -f \"$SD_D/ended\" ] || continue");
    let _ = writeln!(
        s,
        "    [ -n \"$(find \"$SD_D/ended\" -mtime +{days} 2>/dev/null)\" ] || continue"
    );
    let _ = writeln!(s, "    rm -rf \"$SD_D\" 2>/dev/null && SD_N=$((SD_N + 1))");
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "printf 'pruned=%s\\n' \"$SD_N\"");
    s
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
    let _ = writeln!(s, "    [ -n \"$SD_P\" ] && printf 'mine\\t%s\\n' \"$SD_P\"");
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "fi");
    // Every process with work on a card, and the group it belongs to. A host
    // with no nvidia-smi simply reports none, which is the same answer a host
    // with an idle card gives.
    let _ = writeln!(s, "if command -v nvidia-smi >/dev/null 2>&1; then");
    let _ = writeln!(
        s,
        "  for SD_PID in $(nvidia-smi --query-compute-apps=pid --format=csv,noheader 2>/dev/null); do"
    );
    let _ = writeln!(s, "    case \"$SD_PID\" in ''|*[!0-9]*) continue ;; esac");
    // `/proc/<pid>/stat` parsed from the LAST ')': `comm` may contain spaces
    // and parentheses, and a process that renamed itself moves the boundary.
    // Field 5 after that boundary is the process group id.
    let _ = writeln!(
        s,
        "    SD_G=$(sed 's/.*) //' \"/proc/$SD_PID/stat\" 2>/dev/null | cut -d' ' -f3)"
    );
    let _ = writeln!(s, "    [ -n \"$SD_G\" ] && printf 'gpu\\t%s\\n' \"$SD_G\"");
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
/// One exec for all three, because they live in three files and a round trip
/// each is three round trips for one screen of output.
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
}

/// Parses [`outcome_script`] output.
#[must_use]
pub fn parse_outcome(stdout: &str) -> JobOutcomeRecord {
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
    JobOutcomeRecord {
        result_line: read("result_line"),
        started_at: read("started_at"),
        ended_at: read("ended_at"),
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
    let mut s = String::new();
    let _ = writeln!(s, "SD_D={}", sh_quote(&state_root.job_dir(id)));
    let _ = writeln!(s, "SD_F=\"$SD_D/{file}\"");
    let _ = writeln!(
        s,
        "printf 'generation=%s\\n' \"$(cat \"$SD_D/log_generation\" 2>/dev/null || echo 0)\""
    );
    let _ = writeln!(
        s,
        "printf 'size=%s\\n' \"$(wc -c <\"$SD_F\" 2>/dev/null || echo 0)\""
    );
    let _ = writeln!(s, "printf 'data='");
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
        "tail -c +{} \"$SD_F\" 2>/dev/null | head -c {max_bytes} | base64 | tr -d '\\n'",
        offset.saturating_add(1)
    );
    let _ = writeln!(s, "printf '\\n'");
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
    if claimed {
        Some(slots)
    } else {
        None
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::collections::BTreeMap;
    use std::process::Command;

    use super::*;
    use crate::job::JobId;

    fn job_id() -> JobId {
        JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap()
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
        }
    }

    fn spec() -> LaunchSpec {
        LaunchSpec::new(
            StateRoot::new("/home/user", "m1"),
            job_id(),
            RenderedCommand::Argv(vec!["sleep".to_owned(), "1".to_owned()]),
            meta(),
        )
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
        let group_check = script
            .find("kill -0 -\"$SD_PG\"")
            .expect("the poll checks the process group");
        let supervisor_check = script
            .find("kill -0 \"$SD_SP\"")
            .expect("the poll checks the supervisor");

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
    fn the_outcome_read_decodes_what_the_payload_printed() {
        use base64::Engine as _;

        // A result line is whatever the payload put on its last non-empty line,
        // which is arbitrary bytes and routinely contains the delimiters a
        // plainer encoding would use — `checkpoint: /path/with=signs`.
        let line = "result: 0.42\tcheckpoint=/tmp/a=b";
        let encoded = base64::engine::general_purpose::STANDARD.encode(line);
        let parsed = parse_outcome(&format!(
            "result_line={encoded}\nstarted_at=\nended_at={}\n",
            base64::engine::general_purpose::STANDARD.encode("2026-08-22T10:00:00Z")
        ));
        assert_eq!(parsed.result_line.as_deref(), Some(line));
        // An empty file is an absent value rather than an empty string: a job
        // that printed nothing has no result line, and `Some("")` would read
        // like one that printed a blank.
        assert_eq!(parsed.started_at, None);
        assert_eq!(parsed.ended_at.as_deref(), Some("2026-08-22T10:00:00Z"));
        assert_eq!(parse_outcome("").result_line, None);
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
        assert!(parses(&cancel_script(&root, &job_id(), 10)));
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
        let last = payload.lines().last().unwrap();
        assert_eq!(last, "exec 'sleep' '1'", "{payload}");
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
    fn an_environment_value_round_trips_through_the_payload_and_the_shell() {
        // The end-to-end property: whatever goes into `env`, the payload's
        // process sees the same bytes. Newlines and `$(...)` included — the
        // latter must arrive as text, not as an executed command.
        let dir = std::env::temp_dir().join(format!("spacedeck-env-test-{}", std::process::id()));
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
        let reader_end = generated.find("printf 'running").unwrap();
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
        let last = payload.lines().last().unwrap();
        assert_eq!(last, r"exec 'echo' '; rm -rf ~; echo' '$(whoami)'");
    }

    #[test]
    fn the_shell_form_is_emitted_without_exec_so_a_pipeline_still_works() {
        let mut spec = spec();
        spec.command = RenderedCommand::Shell("ls | wc -l".to_owned());
        let payload = payload_script(&spec).unwrap();
        assert_eq!(payload.lines().last().unwrap(), "ls | wc -l");
        assert!(parses(&payload));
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
        let drain = supervisor.find("while kill -0 -\"$SD_PG\"").unwrap();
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
    fn the_cancel_script_refuses_to_signal_across_a_reboot() {
        let script = cancel_script(&StateRoot::new("/h", "m"), &job_id(), 10);
        let guard = script.find("stale_boot").unwrap();
        let kill = script.find("kill -TERM").unwrap();
        assert!(guard < kill, "the boot-id check must precede the signal");
    }

    #[test]
    fn the_cancel_script_records_killing_before_it_signals() {
        let script = cancel_script(&StateRoot::new("/h", "m"), &job_id(), 10);
        let record = script.find("printf 'killing").unwrap();
        let kill = script.find("kill -TERM").unwrap();
        assert!(
            record < kill,
            "otherwise a fast death looks like a normal exit"
        );
    }

    #[test]
    fn the_poll_script_checks_the_group_and_not_the_leader() {
        let script = poll_script(&StateRoot::new("/h", "m"), &[], PollScope::Active);
        assert!(script.contains("kill -0 -\"$SD_PG\""), "{script}");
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
        let home = std::env::temp_dir().join(format!("spacedeck-store-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        let root = StateRoot::new(home.to_str().unwrap(), "m");
        let text = "[manifest]\nname = \"x\"\non = \"edge\"\n";

        let out = Command::new("sh")
            .arg("-c")
            .arg(store_manifest_script(&root, "sweep", text, "-d"))
            .output()
            .unwrap();
        assert!(String::from_utf8_lossy(&out.stdout).contains("result=stored"));
        assert_eq!(
            std::fs::read_to_string(
                std::path::Path::new(&root.manifest_dir("sweep")).join("manifest.toml")
            )
            .unwrap(),
            text
        );

        // A decoder spelling this host does not have fails, and says so rather
        // than leaving a truncated file behind under a success report.
        let out = Command::new("sh")
            .arg("-c")
            .arg(store_manifest_script(&root, "broken", text, "--not-a-flag"))
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(stdout.contains("result=failed"), "{stdout}");
        assert!(!std::path::Path::new(&root.manifest_dir("broken"))
            .join("manifest.toml")
            .exists());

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
        // ordering is harmless — a generation ahead of the file costs one
        // re-read — so the order is the fix and this test is what pins it.
        let script = supervisor_script(&spec());
        let bump = script
            .find("log_generation.tmp")
            .expect("the watcher bumps the generation");
        let trim = script
            .find("tail -c \"$((SD_CAP / 2))\"")
            .expect("the watcher trims the log");
        assert!(
            bump < trim,
            "the generation is bumped after the truncation:\n{script}"
        );
    }
}
