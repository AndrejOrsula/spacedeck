//! Turning an argv array into something a remote shell will execute intact.
//!
//! This module is the foundation everything else stands on,
//! and it exists because two separate parsers sit between a spacedeck command
//! and the process that finally runs it.
//!
//! The inner parser is the `sh` that executes the rendered script. It is
//! handled by [`sh_quote`], which wraps every argv element in single quotes so
//! that a parameter value containing spaces, `$`, backticks or a semicolon is
//! data rather than syntax.
//!
//! The outer parser is the login shell, and it is the one that is easy to
//! forget. SSH's `exec` request is defined as running `$SHELL -c '<string>'`,
//! so the target's login shell always parses the command string first. That
//! shell is frequently not POSIX: measured against a real fish login shell, a
//! command containing `\\` came back with the pair silently halved, which
//! corrupts any regex, Windows path or JSON argument. tcsh — a BSD default —
//! has no `'\''` idiom at all, so every command containing a quote is a hard
//! parse error.
//!
//! The fix is not more escaping. It is to make the command string contain
//! nothing any shell disagrees about: the script travels base64-encoded, so the
//! variable part of the wire command uses only `A-Za-z0-9+/=`, and the fixed
//! part contains no single quote, no backslash, no backtick and no `!` — the
//! four things whose meaning differs between sh, bash, zsh, fish and tcsh.
//! See [`WireCommand`].

use std::fmt::Write as _;

use crate::job;
use base64::Engine as _;
use base64::engine::general_purpose;
use std::fmt;
use std::fmt::{Debug, Formatter};

/// Name of the environment variable carrying the encoded script to the target.
pub const SCRIPT_ENV_VAR: &str = "SPACEDECK_SCRIPT_B64";

/// Prefix reserved for the script's internal environment variables.
pub const RESERVED_INTERNAL_ENV_PREFIX: &str = "__sd_";

/// The largest script body a face sends, in bytes.
///
/// The wire carries the whole rendered script base64-encoded inside one
/// argument of the remote command line, and Linux caps a single argument at
/// 128 KiB (`MAX_ARG_STRLEN`). Half of that, before encoding, leaves room for
/// the prologue and the encoding's own third.
pub const SCRIPT_CEILING: usize = 64 * 1024;

/// How long the encoded script may be, as one command-line argument.
///
/// Linux's `MAX_ARG_STRLEN` is 128 KiB for a single argument, and the encoded
/// script is one argument of the remote command line. The margin below it is
/// for the rest of that line — `env`, the variable's name, `sh -c` and the
/// decode fragment — none of which is long, and all of which counts.
pub const WIRE_ARG_CEILING: usize = 112 * 1024;

/// Maximum size of one private cancellation frame.
///
/// Control is deliberately a tiny regular-file protocol.  A bounded frame
/// means a broken or hostile writer cannot make the launch-owned controller
/// retain an unbounded request before it decides whether to signal its group.
pub const CONTROL_FRAME_CEILING: usize = 512;

/// Version marker for the private control frame.
pub const CONTROL_FRAME_VERSION: &str = "SPACDECK_CONTROL_V2";

/// Why a script body cannot be sent, or `None` when it can.
///
/// One answer for every face, so `run --script`, the MCP tool and the HTTP
/// endpoint refuse the same bodies for the same reasons.
#[must_use]
pub fn body_refusal(body: &str) -> Option<String> {
    if body.trim().is_empty() {
        return Some("the script is empty; there is nothing to run".to_owned());
    }
    if body.len() > SCRIPT_CEILING {
        return Some(format!(
            "the script is {} bytes and the most a script payload carries is {SCRIPT_CEILING} \
             — the wire carries the whole script inside one argument. Move it with a `sync` \
             profile and `run` it from where it lands.",
            body.len()
        ));
    }
    None
}

/// The fixed shell fragment that decodes and runs the script.
///
/// Every character here is deliberate. It is wrapped in single quotes by
/// [`WireCommand::render`], and it contains no single quote of its own, so
/// every shell that exists passes it through untouched. It also contains no
/// `!`, which csh and tcsh would otherwise treat as history expansion *inside*
/// single quotes.
const DECODE_AND_RUN: &str = r#"eval "$(printf %s "$SPACEDECK_SCRIPT_B64" | base64 -d)""#;

/// Quotes one argv element for POSIX `sh`.
///
/// The result is always a single shell word. Single quotes make every byte
/// literal except the single quote itself, which is emitted by closing the
/// quoted run, adding an escaped quote, and reopening — the standard `'\''`
/// idiom.
///
/// An empty argument renders as `''` rather than as nothing, which is the
/// difference between passing an empty argument and passing no argument.
#[must_use]
pub fn sh_quote(arg: &str) -> String {
    let mut out = String::with_capacity(arg.len() + 2);
    out.push('\'');
    for ch in arg.chars() {
        if ch == '\'' {
            out.push_str(r"'\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

/// Renders an argv array into one `sh` command line.
///
/// Every element is quoted, so no element can be re-split and no element can
/// introduce syntax. This is what makes a matrix axis value safe even when it
/// originates from an agent.
pub fn render_argv<S: AsRef<str>>(argv: &[S]) -> String {
    argv.iter()
        .map(|a| sh_quote(a.as_ref()))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Renders an argv array for a person to read, quoting only what needs it.
///
/// A plan line is presented as the command that will run, and somebody
/// debugging a transfer will paste it into a shell. Joining the elements with
/// spaces made that paste a *different* command whenever an element held a
/// space or a glob: `/media/alice/Backup Disk/logs` became two arguments, and
/// `--include=*/` was expanded against whatever directory they happened to be
/// standing in.
///
/// Quoting everything would be faithful too and much harder to read, so an
/// element is left bare when every byte of it is one a shell treats literally.
#[must_use]
pub fn sh_display<S: AsRef<str>>(argv: &[S]) -> String {
    argv.iter()
        .map(|a| {
            let arg = a.as_ref();
            if is_bare_word(arg) {
                arg.to_owned()
            } else {
                sh_quote(arg)
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Whether every byte of `arg` is one a shell passes through untouched.
///
/// Deliberately a short allowlist. A character absent from it is quoted, which
/// is at worst noisy; a character wrongly present is a rendered command that
/// does something other than what ran.
fn is_bare_word(arg: &str) -> bool {
    !arg.is_empty()
        && arg
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_@%+=:,./-".contains(c))
}

/// Secret names cannot collide with the stdin decoder's temporary variables.
fn is_secret_env_name(name: &str) -> bool {
    is_portable_env_name(name) && !name.starts_with(RESERVED_INTERNAL_ENV_PREFIX)
}

/// A command to run on a target, before it is encoded for the wire.
///
/// Rendering produces a `sh` script rather than a bare command line because the
/// working directory and the environment have to be established first, and
/// because `set -e` should abort before the payload runs if any of that fails.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Script {
    /// Directory to enter before running the command.
    ///
    /// Rendered as a quoted `cd`, so a path containing spaces is fine. A
    /// leading `~` is *not* expanded — quoting defeats tilde expansion, which
    /// is the intended trade: an unexpanded tilde fails loudly, whereas an
    /// unquoted path containing a space fails silently and strangely. Callers
    /// wanting a home-relative path should resolve it against the probed home
    /// directory first.
    pub cwd: Option<String>,
    /// Environment assignments applied before the command runs.
    ///
    /// These are *not* for secrets. An SSH exec's command string becomes the
    /// remote process's `/proc/<pid>/cmdline`, which is world-readable (mode
    /// 0444, against 0400 for `environ`), so on a shared host every other user
    /// can read it. Secret values travel as channel data on stdin instead,
    /// which the encoding in [`WireCommand`] deliberately leaves free.
    pub env: Vec<(String, String)>,
    /// Environment values delivered on stdin rather than inside the script.
    ///
    /// This is the path for anything that must not be readable by another user
    /// on the target. [`Self::env`] is rendered into the script, the
    /// script is base64-encoded into the SSH exec command string, and that
    /// string is the remote process's `/proc/<pid>/cmdline` — mode 0444. These
    /// values travel as channel data instead, are read by a prologue the script
    /// carries, and never appear in any argv on either machine.
    ///
    /// The cost, stated because it is a real one: the command's own stdin is
    /// consumed up to the terminator, so a payload that reads from stdin gets
    /// what is left, which is nothing. Every value is base64-encoded on the
    /// wire, so a value may hold any UTF-8 bytes, including trailing newlines.
    /// NUL is refused because POSIX process environments cannot represent it.
    pub secret_env: Vec<(String, String)>,
    /// The command to run, as an argv array. Element zero is the program.
    pub argv: Vec<String>,
    /// A script body to run in place of `argv`.
    ///
    /// Rendered verbatim after the prologue, in the same `sh` and under the
    /// same `set -e`, so it exits at its first failing command and its exit
    /// status is the job's. It is a body and not a file: nothing is copied to
    /// the target, and the text travels the way an `argv` does. That puts a
    /// ceiling on it — the wire carries the whole rendered script inside one
    /// argument, and Linux caps one at 128 KiB — which the caller enforces,
    /// because the caller is the one who can say what to do instead.
    pub body: Option<String>,
    /// A token that makes the payload killable from a second connection.
    ///
    /// `None` renders exactly as before: the payload replaces the shell with
    /// `exec`, and the only way to stop it is to close the channel — which
    /// stops nothing, because a process whose SSH channel goes away keeps
    /// running. That is what made `run --timeout` report `cancelled` over a
    /// job that ran to completion.
    ///
    /// `Some(token)` runs the payload in its own session where the target has
    /// `setsid`, writes the leader's pid to a file derived from the token, and
    /// waits — so the exit status is still the payload's, and a second
    /// connection can find the group and kill it. The token is the client's;
    /// it is checked for a safe alphabet by [`supervision_path`].
    pub supervise: Option<String>,
}

/// Names the secret variables and never prints their values, so a `{:?}` in
/// a log or a panic message cannot carry what the design keeps off every argv.
impl Debug for Script {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Script")
            .field("cwd", &self.cwd)
            .field("env", &self.env)
            .field("secret_env", &redacted_names(&self.secret_env))
            .field("argv", &self.argv)
            .field("body", &self.body)
            .field("supervise", &self.supervise)
            .finish()
    }
}

fn redacted_names(pairs: &[(String, String)]) -> Vec<String> {
    pairs
        .iter()
        .map(|(name, _)| format!("{name}=<redacted>"))
        .collect()
}

/// The line that ends the stdin environment block.
///
/// Deliberately not a byte count: a length prefix has to agree with what the
/// far side counts, and a terminator only has to be unambiguous. Base64 has no
/// underscores, so no encoded value can contain this line.
const STDIN_ENV_END: &str = "__spacedeck_env_end__";

impl Script {
    /// Creates a script that runs `argv` with no directory or environment
    /// changes.
    pub fn new<S: Into<String>, I: IntoIterator<Item = S>>(argv: I) -> Self {
        Self {
            cwd: None,
            env: Vec::new(),
            secret_env: Vec::new(),
            argv: argv.into_iter().map(Into::into).collect(),
            body: None,
            supervise: None,
        }
    }

    /// A script whose payload is `body`, a shell script, rather than an argv.
    #[must_use]
    pub fn from_body<S: Into<String>>(body: S) -> Self {
        Self {
            body: Some(body.into()),
            ..Self::default()
        }
    }

    /// Sets the working directory.
    #[must_use]
    pub fn with_cwd<S: Into<String>>(mut self, cwd: S) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    /// Adds one environment assignment.
    #[must_use]
    pub fn with_env<K: Into<String>, V: Into<String>>(mut self, key: K, value: V) -> Self {
        self.env.push((key.into(), value.into()));
        self
    }

    /// Makes the payload killable from a second connection.
    ///
    /// The token names a file on the target holding the payload's process
    /// group; [`kill_script`] takes the same token and kills what it names.
    #[must_use]
    pub fn supervised<S: Into<String>>(mut self, token: S) -> Self {
        self.supervise = Some(token.into());
        self
    }

    /// Adds one environment assignment delivered on stdin.
    #[must_use]
    pub fn with_secret_env<K: Into<String>, V: Into<String>>(mut self, key: K, value: V) -> Self {
        self.secret_env.push((key.into(), value.into()));
        self
    }

    /// The bytes to write to the remote command's stdin, if any.
    ///
    /// One `NAME base64value` line per assignment, then a terminator. Empty
    /// when nothing is delivered this way, so the ordinary path still leaves
    /// stdin untouched.
    ///
    /// # Errors
    ///
    /// [`RenderError::InvalidEnvName`] for a name `export` could not accept, or
    /// [`RenderError::InvalidEnvValue`] for a value that cannot become an
    /// environment entry.
    pub fn stdin_payload(&self) -> Result<Option<Vec<u8>>, RenderError> {
        if self.secret_env.is_empty() {
            return Ok(None);
        }
        let mut out = String::new();
        for (key, value) in &self.secret_env {
            if !is_secret_env_name(key) {
                return Err(RenderError::InvalidEnvName { name: key.clone() });
            }
            if value.contains('\0') {
                return Err(RenderError::InvalidEnvValue { name: key.clone() });
            }
            let encoded = general_purpose::STANDARD.encode(value.as_bytes());
            let _ = writeln!(out, "{key} {encoded}");
        }
        out.push_str(STDIN_ENV_END);
        out.push('\n');
        Ok(Some(out.into_bytes()))
    }

    /// Renders the script as POSIX `sh` source.
    ///
    /// # Errors
    ///
    /// Returns [`RenderError::EmptyArgv`] when there is no command to run,
    /// [`RenderError::InvalidEnvName`] when an environment variable name is not
    /// a portable name — a name containing `=` or a shell metacharacter would
    /// otherwise turn an assignment into a second command — or
    /// [`RenderError::InvalidEnvValue`] when a secret value contains NUL.
    pub fn render(&self) -> Result<String, RenderError> {
        self.render_with(&WireCommand::default().decoder)
    }

    /// The same, with the decoder spelling the target actually has.
    ///
    /// Only matters when [`Self::secret_env`] is in use: the prologue decodes
    /// each value on the target, and `base64 -d` is `-D` on older BSD
    /// userlands, which is a capability the probe settles.
    ///
    /// # Errors
    ///
    /// As [`Self::render`].
    pub fn render_with(&self, decoder: &[String]) -> Result<String, RenderError> {
        if self.argv.is_empty() && self.body.is_none() {
            return Err(RenderError::EmptyArgv);
        }
        for (key, value) in &self.secret_env {
            if !is_secret_env_name(key) {
                return Err(RenderError::InvalidEnvName { name: key.clone() });
            }
            if value.contains('\0') {
                return Err(RenderError::InvalidEnvValue { name: key.clone() });
            }
        }
        let mut out = String::new();
        out.push_str("set -e\n");
        if !self.secret_env.is_empty() {
            // Read before `cd`, so a failure to enter the directory does not
            // leave the values sitting unread in the channel.
            //
            // `while read` rather than a count: the loop stops at a terminator
            // it cannot be fooled about, and POSIX `read` on a pipe does not
            // consume past the newline, so whatever follows still belongs to
            // the payload. The names are checked here as well as when the
            // payload is built, because this script runs against whatever
            // arrives — a name is the one part of a stdin line that becomes
            // shell syntax.
            let decoder = decoder.join(" ");
            let _ = writeln!(
                out,
                "__sd_env_end=\nwhile IFS=' ' read -r __sd_name __sd_value; do\n                   [ \"$__sd_name\" = {} ] && {{ __sd_env_end=yes; break; }}\n                   case \"$__sd_name\" in [!A-Za-z_]*|*[!A-Za-z0-9_]*) \
                 echo \"spacedeck: refusing environment name $__sd_name\" >&2; exit 1 ;; esac\n                   __sd_env_value=$(printf %s \"$__sd_value\" | {decoder} && printf x) || {{ echo \"spacedeck: could not decode environment value for $__sd_name\" >&2; exit 1; }}\n                   case \"$__sd_env_value\" in *x) __sd_env_value=${{__sd_env_value%x}} ;; *) echo \"spacedeck: could not delimit environment value for $__sd_name\" >&2; exit 1 ;; esac\n                   export \"$__sd_name=$__sd_env_value\"\n                 done\n[ \"$__sd_env_end\" = yes ] || {{ echo \"spacedeck: the environment block ended before its terminator\" >&2; exit 1; }}\nunset __sd_name __sd_value __sd_env_value __sd_env_end",
                sh_quote(STDIN_ENV_END)
            );
        }
        if let Some(cwd) = &self.cwd {
            let _ = writeln!(out, "cd -- {}", sh_quote(cwd));
        }
        for (key, value) in &self.env {
            if !is_portable_env_name(key) {
                return Err(RenderError::InvalidEnvName { name: key.clone() });
            }
            if value.contains('\0') {
                return Err(RenderError::InvalidEnvValue { name: key.clone() });
            }
            let _ = writeln!(out, "export {}={}", key, sh_quote(value));
        }
        let payload = if let Some(body) = &self.body {
            // The body runs in this shell rather than being `exec`ed: it is
            // a script, and `set -e` above is what makes its first failure
            // its exit status.
            body.clone()
        } else {
            let command = render_argv(&self.argv);
            // A supervised launch needs post-command bookkeeping: the
            // in-group controller must learn that the foreground payload
            // ended before it can leave the group. Keep the ordinary
            // path's `exec` optimization unchanged.
            if self.supervise.is_some() {
                command
            } else {
                format!("exec {command}")
            }
        };
        // A shell started in the background may inherit ignored dispositions.
        // Reset TERM as well as the interactive signals before a payload is
        // handed to `exec`; otherwise cancellation can be silently ignored.
        out.push_str("trap - TERM HUP INT QUIT\n");
        match &self.supervise {
            None => {
                out.push_str(&payload);
                if !payload.ends_with('\n') {
                    out.push('\n');
                }
            }
            Some(token) => {
                let Some(wrapper) = supervision_wrapper(token, &payload) else {
                    return Err(RenderError::InvalidEnvName {
                        name: token.clone(),
                    });
                };
                out.push_str(&wrapper);
            }
        }
        // The target decodes the script inside a command substitution, and
        // every shell drops NUL there: dash silently, bash with a warning. An
        // argument `a<NUL>b` would run as `ab`.
        if out.contains('\0') {
            return Err(RenderError::ContainsNul);
        }
        Ok(out)
    }
}

/// The per-account directory every supervised-run marker lives in, as a shell
/// expression the target expands.
///
/// `${TMPDIR:-/tmp}` rather than a literal `/tmp`, because Termux — the
/// tier 1 — has no `/tmp` and sets `TMPDIR`. `$(id -u)` rather than a uid the
/// client guesses, because the account is the target's: the same rendered
/// script is right for every login and every host.
///
/// The shared temporary directory is where any account may create files, so
/// no marker lives there directly. The directory one level down is the
/// security boundary: the launch creates it under `umask 077` and proves it
/// is a real directory owned by the effective uid and not group- or
/// other-writable before it writes a marker (see
/// [`SUPERVISION_DIRECTORY_PROOF`]).
///
/// This is the *canonical* location, and the one the public marker-path
/// functions name. Because another account can create `spacedeck-<uid>` in a
/// sticky `/tmp` before this account ever does, and nobody but that account
/// can then remove it, a launch whose canonical directory fails the proof
/// supervises from a fresh `mktemp -d` sibling `spacedeck-<uid>.XXXXXXXX`
/// instead, and [`kill_script`] searches both.
const SUPERVISION_DIR: &str = "${TMPDIR:-/tmp}/spacedeck-$(id -u)";

/// Shell that sets `__sd_dir` (and `__sd_canonical`) to the canonical
/// per-account supervision directory, `__sd_parent` to the temporary directory
/// it lives in, and defines two tests. `__sd_prove_dir` succeeds only when
/// whatever `__sd_dir` currently names is a real directory (not a symlink),
/// owned by the effective uid, and not group- or other-writable; callers point
/// `__sd_dir` at a fallback candidate and prove it the same way.
/// `__sd_parent_unsafe` succeeds when the parent is other-writable without the
/// sticky bit.
///
/// The parent matters because the proof is only as durable as the name: in a
/// sticky directory nobody else can rename or delete a directory this account
/// owns, but in a directory another account can write without the sticky bit
/// that account can move a proven directory aside and put their own under the
/// same name between the proof and the next marker write. No child of such a
/// parent, canonical or `mktemp`, can be trusted, so the launch refuses there.
/// A group-writable parent without the sticky bit is accepted on purpose: with
/// user private groups (Debian, Ubuntu, Fedora) a `TMPDIR` made under
/// `umask 002` is mode 0775 and its group is the account alone, and refusing it
/// would refuse every `run` for that person, while mode bits cannot tell a
/// private group from a shared one. The residual is a group member renaming a
/// proved directory between the proof and a marker write; the controller's
/// owner check on the control file still refuses a frame that member forges. The
/// parent is listed as `"$__sd_parent/."` so a symlinked `/tmp` (macOS's
/// `/tmp -> private/tmp`) reports the directory's mode and not the link's; a
/// parent `ls` cannot list is left to the directory proof, which fails on it.
///
/// The uid is evaluated once, into a variable, so every marker a script
/// derives from `__sd_dir` names the same directory; a host whose `id` is
/// missing or prints something other than a number leaves `__sd_uid` empty
/// and the caller refuses. `[ -O ]` is not POSIX but dash, bash, `BusyBox` ash
/// (Termux, Alpine) and the BSD/macOS `sh` all implement it; a shell that does
/// not fails the test and therefore refuses, never accepts.
///
/// The mode check parses `ls -ldn`, whose leading mode string POSIX specifies,
/// rather than `find -perm`: `-maxdepth` is not POSIX, `-perm /mode` is
/// GNU-only, and a minimal target is likelier to lack `find` than `ls`. The
/// fifth character after `d` is the group write bit and the eighth is other's;
/// `-n` avoids name-service lookups. Mode bits are the whole check: an ACL
/// granting another account write access is not detected. A loose directory
/// is refused rather than repaired with `chmod 700`: while it was loose another
/// account may already have placed entries in it, and `chmod` removes none of
/// them.
const SUPERVISION_DIRECTORY_PROOF: &str = r#"__sd_uid=$(id -u 2>/dev/null) || __sd_uid=
case "$__sd_uid" in ''|*[!0-9]*) __sd_uid= ;; esac
__sd_parent="${TMPDIR:-/tmp}"
__sd_canonical="$__sd_parent/spacedeck-$__sd_uid"
__sd_dir="$__sd_canonical"
__sd_prove_dir() {
  [ -n "$__sd_uid" ] || return 1
  [ -d "$__sd_dir" ] && [ ! -L "$__sd_dir" ] && [ -O "$__sd_dir" ] || return 1
  __sd_dir_mode=$(ls -ldn "$__sd_dir" 2>/dev/null) || return 1
  case "$__sd_dir_mode" in
    d????w*|d???????w*) return 1 ;;
    d*) return 0 ;;
    *) return 1 ;;
  esac
}
__sd_parent_unsafe() {
  __sd_parent_mode=$(ls -ldn "$__sd_parent/." 2>/dev/null) || return 1
  case "$__sd_parent_mode" in
    ?????????[tT]*) return 1 ;;
    ????????w*) return 0 ;;
    *) return 1 ;;
  esac
}
"#;

/// A bounded, best-effort sweep for fallback directories whose outer shell
/// died after the broker published a terminal result.
///
/// The returned shell defines `__sd_collect_fallbacks`; callers decide when to
/// invoke it. It deliberately has no age or recursive cleanup path. A
/// candidate must be an exact eight-character `mktemp` sibling, pass the same
/// directory proof as a launch, expose the required regular owned markers
/// (validating transient control and acknowledgement markers when present),
/// including the launch shell's owned PID marker, and prove terminal state,
/// numeric exit, and absence of every process that could still own the run.
/// Parent and candidate-entry scans inspect at most 64 entries each; Python
/// failure is uncertainty and retains the directory for a later contact.
const FALLBACK_CANDIDATE_SCAN_SOURCE: &str = r#"import os
import sys

parent, uid = sys.argv[1:3]
prefix = "spacedeck-" + uid + "."
try:
    with os.scandir(parent) as entries:
        for index, entry in enumerate(entries):
            if index >= 64:
                break
            name = entry.name
            if len(name) != len(prefix) + 8 or not name.startswith(prefix):
                continue
            suffix = name[len(prefix):]
            if any(char not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789" for char in suffix):
                continue
            print(name)
except (OSError, UnicodeError):
    sys.exit(1)
"#;

const FALLBACK_STATE_SCAN_SOURCE: &str = r#"import os
import sys

directory = sys.argv[1]
state_name = None
try:
    with os.scandir(directory) as entries:
        for index, entry in enumerate(entries):
            if index >= 64:
                print("unknown")
                break
            name = entry.name
            if not name.startswith("spacedeck-run-") or not name.endswith(".state"):
                continue
            if state_name is not None or entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                print("unknown")
                break
            state_name = name
        else:
            print(state_name if state_name is not None else "none")
except (OSError, UnicodeError):
    print("unknown")
"#;

const FALLBACK_ENTRY_SCAN_SOURCE: &str = r#"import os
import sys

directory, prefix = sys.argv[1:3]
known = {
    prefix + "." + suffix
    for suffix in ("pg", "control", "controller", "ready", "ack", "done", "runner_exit", "state", "exit", "events", "broker", "outer")
}
try:
    with os.scandir(directory) as entries:
        for index, entry in enumerate(entries):
            if index >= 64 or entry.name not in known:
                print("unknown")
                break
        else:
            print("ok")
except (OSError, UnicodeError):
    print("unknown")
"#;

#[allow(clippy::too_many_lines)]
fn supervision_fallback_collector() -> String {
    let mut s = String::new();
    s.push_str(
        r#"__sd_collect_decimal() {
  __sd_decimal=$(head -c 35 "$1" 2>/dev/null) || return 1
  __sd_decimal_bytes=$(head -c 35 "$1" 2>/dev/null | wc -c | tr -d ' ') || return 1
  case "$__sd_decimal_bytes" in ''|*[!0-9]*) return 1 ;; esac
  [ "$__sd_decimal_bytes" -lt 35 ] || return 1
  [ "$__sd_decimal_bytes" -eq $(( ${#__sd_decimal} + 1 )) ] || return 1
  case "$__sd_decimal" in ''|*[!0-9]*) return 1 ;; esac
}

__sd_probe_process() {
"#,
    );
    append_process_probe(&mut s, "__sd_process_probe", "1", "  ");
    s.push_str(
        r"}

__sd_collect_one_fallback() {
  __sd_collect_dir=$1
",
    );
    let _ = writeln!(
        s,
        "  __sd_state_name=$(python3 -c {} \"$__sd_collect_dir\" 2>/dev/null) || return 0",
        sh_quote(FALLBACK_STATE_SCAN_SOURCE)
    );
    s.push_str(
        r#"  case "$__sd_state_name" in none|unknown|'') return 0 ;; spacedeck-run-*.state) ;; *) return 0 ;; esac
  __sd_state_path="$__sd_collect_dir/$__sd_state_name"
  __sd_collect_token=${__sd_state_name#spacedeck-run-}
  __sd_collect_token=${__sd_collect_token%.state}
  case "$__sd_collect_token" in ''|*[!A-Za-z0-9_-]*) return 0 ;; esac
  __sd_collect_prefix=spacedeck-run-$__sd_collect_token

  # Validate every marker before removing any of them. In particular, a
  # symlink or a foreign-owned regular file is evidence to retain, never a
  # reason to follow or repair it.
  for __sd_collect_suffix in pg controller ready done runner_exit state exit events broker outer; do
    __sd_collect_mark="$__sd_collect_dir/$__sd_collect_prefix.$__sd_collect_suffix"
    if [ ! -f "$__sd_collect_mark" ] || [ -L "$__sd_collect_mark" ] || [ ! -O "$__sd_collect_mark" ]; then
      return 0
    fi
  done
  for __sd_collect_suffix in control ack; do
    __sd_collect_mark="$__sd_collect_dir/$__sd_collect_prefix.$__sd_collect_suffix"
    if [ -e "$__sd_collect_mark" ] || [ -L "$__sd_collect_mark" ]; then
      if [ ! -f "$__sd_collect_mark" ] || [ -L "$__sd_collect_mark" ] || [ ! -O "$__sd_collect_mark" ]; then
        return 0
      fi
    fi
  done
"#,
    );
    let _ = writeln!(
        s,
        "  __sd_collect_entries=$(python3 -c {} \"$__sd_collect_dir\" \"$__sd_collect_prefix\" 2>/dev/null) || return 0\n  [ \"$__sd_collect_entries\" = ok ] || return 0",
        sh_quote(FALLBACK_ENTRY_SCAN_SOURCE)
    );
    s.push_str(
        r#"
  __sd_state_value=$(head -c 16 "$__sd_state_path" 2>/dev/null) || return 0
  __sd_state_bytes=$(head -c 16 "$__sd_state_path" 2>/dev/null | wc -c | tr -d ' ') || return 0
  case "$__sd_state_value" in
    drained) __sd_state_expected=8 ;;
    terminated) __sd_state_expected=11 ;;
    killed) __sd_state_expected=7 ;;
    *) return 0 ;;
  esac
  [ "$__sd_state_bytes" = "$__sd_state_expected" ] || return 0

  __sd_exit_path="$__sd_collect_dir/$__sd_collect_prefix.exit"
  __sd_exit_value=$(head -c 35 "$__sd_exit_path" 2>/dev/null) || return 0
  __sd_exit_bytes=$(head -c 35 "$__sd_exit_path" 2>/dev/null | wc -c | tr -d ' ') || return 0
  case "$__sd_exit_value" in ''|*[!0-9]*) return 0 ;; esac
  [ "$__sd_exit_bytes" -lt 35 ] || return 0
  [ "$__sd_exit_bytes" -eq $(( ${#__sd_exit_value} + 1 )) ] || return 0

  __sd_broker_path="$__sd_collect_dir/$__sd_collect_prefix.broker"
  __sd_controller_path="$__sd_collect_dir/$__sd_collect_prefix.controller"
  __sd_pg_path="$__sd_collect_dir/$__sd_collect_prefix.pg"
  __sd_outer_path="$__sd_collect_dir/$__sd_collect_prefix.outer"
  __sd_collect_decimal "$__sd_broker_path" || return 0
  __sd_broker_pid=$__sd_decimal
  case "$__sd_broker_pid" in 0) return 0 ;; esac
  __sd_collect_decimal "$__sd_controller_path" || return 0
  __sd_controller_pid=$__sd_decimal
  case "$__sd_controller_pid" in 0) return 0 ;; esac
  __sd_collect_decimal "$__sd_pg_path" || return 0
  __sd_group_id=$__sd_decimal
  case "$__sd_group_id" in 0) return 0 ;; esac
  __sd_collect_decimal "$__sd_outer_path" || return 0
  __sd_outer_pid=$__sd_decimal
  case "$__sd_outer_pid" in 0) return 0 ;; esac

  __sd_probe_process "$__sd_broker_pid"
  [ "$__sd_process_probe" = absent ] || return 0
  __sd_probe_process "$__sd_controller_pid"
  [ "$__sd_process_probe" = absent ] || return 0
  __sd_probe_process "$__sd_outer_pid"
  [ "$__sd_process_probe" = absent ] || return 0
  __sd_group_probe=unknown
"#,
    );
    append_process_group_probe(&mut s, "__sd_group_probe", "__sd_group_id", "  ");
    s.push_str(
        r#"  [ "$__sd_group_probe" = absent ] || return 0

  # Remove only the marker names this protocol owns. An unexpected entry makes
  # rmdir fail, so collection remains nonrecursive and leaves that evidence.
  for __sd_collect_suffix in pg control controller ready ack done runner_exit state exit events broker outer; do
    rm -f "$__sd_collect_dir/$__sd_collect_prefix.$__sd_collect_suffix" 2>/dev/null || :
  done
  rmdir "$__sd_collect_dir" 2>/dev/null || :
}

__sd_collect_fallbacks() {
  [ -n "$__sd_uid" ] || return 0
  if __sd_parent_unsafe; then return 0; fi
"#,
    );
    let _ = writeln!(
        s,
        "  __sd_collect_candidates=$(python3 -c {} \"$__sd_parent\" \"$__sd_uid\" 2>/dev/null) || return 0",
        sh_quote(FALLBACK_CANDIDATE_SCAN_SOURCE)
    );
    s.push_str(
        r#"  __sd_collect_count=0
  while IFS= read -r __sd_collect_name; do
    [ -n "$__sd_collect_name" ] || continue
    [ "$__sd_collect_count" -lt 64 ] || break
    __sd_collect_count=$((__sd_collect_count + 1))
    __sd_collect_candidate="$__sd_parent/$__sd_collect_name"
    [ -d "$__sd_collect_candidate" ] && [ ! -L "$__sd_collect_candidate" ] || continue
    __sd_collect_name=${__sd_collect_candidate##*/}
    __sd_collect_suffix=${__sd_collect_name#spacedeck-$__sd_uid.}
    case "$__sd_collect_suffix" in ????????) ;; *) continue ;; esac
    case "$__sd_collect_suffix" in *[!A-Za-z0-9]*) continue ;; esac
    __sd_dir="$__sd_collect_candidate"
    __sd_prove_dir || continue
    __sd_collect_one_fallback "$__sd_collect_candidate"
  done <<EOF
$__sd_collect_candidates
EOF
  # The launch directory selector follows this collector.
  __sd_dir="$__sd_canonical"
  return 0
}
"#,
    );
    s
}

/// Shell, run after [`SUPERVISION_DIRECTORY_PROOF`], that leaves `__sd_dir`
/// naming a proved directory for this launch's markers or refuses.
///
/// The `umask` is confined to a subshell so the payload keeps the caller's.
/// `mkdir` failing because the directory already exists is expected; the
/// proof decides whether what exists is usable.
///
/// Every refusal prints one `control=unsupported token=<token> reason=<why>`
/// line and exits 125 before anything is started. `__sd_token` is set by the
/// wrapper to this launch's token. The prologue reports on stderr, but a login
/// shell's banner or a `cd` echoing a `CDPATH` match can reach stdout first,
/// so `exec::run` recognises a refusal as the *last* stdout line carrying the
/// row's own token with exit 125 — which tells it from a payload that printed
/// refusal-shaped text and happened to exit 125 — and reports the row as a
/// command that was not started. The token is not a secret. The
/// reasons: `no_uid` (no numeric `id -u`, so no directory to
/// name; refused before `mkdir` so no `spacedeck-` directory appears),
/// `unsafe_parent path=<dir>` (see [`SUPERVISION_DIRECTORY_PROOF`]),
/// `no_setsid`, `account_directory path=<dir>` (neither the canonical
/// directory nor a `mktemp` sibling could be created and proved), and
/// `marker_exists` (the wrapper's own check further down). `no_setsid` is
/// checked before any directory is made, so a host without it is left as it
/// was found.
///
/// A canonical directory that fails the proof is never written into and never
/// repaired: another account may have created it, and this one cannot remove
/// it from a sticky `/tmp`. The run uses a fresh `mktemp -d` sibling instead —
/// created exclusively with a random name, so nobody can have planted it —
/// proves that too, and the wrapper removes it with `rmdir` once its markers
/// are gone (`__sd_own_dir` records that it is this run's). `rmdir` removes
/// only an empty directory, so markers a lost broker left behind keep it, as
/// they keep themselves. `mktemp -d` is not POSIX but GNU, BSD/macOS and
/// `BusyBox` all have it; a host without it refuses only when the canonical
/// directory is unusable.
const SUPERVISION_LAUNCH_DIRECTORY: &str = r#"__sd_own_dir=
__sd_refuse() {
  if [ -n "$__sd_own_dir" ]; then rmdir "$__sd_dir" 2>/dev/null || :; fi
  printf 'control=unsupported token=%s reason=%s\n' "$__sd_token" "$*"
  exit 125
}
if [ -z "$__sd_uid" ]; then __sd_refuse no_uid; fi
if __sd_parent_unsafe; then __sd_refuse unsafe_parent "path=$__sd_parent"; fi
if ! command -v setsid >/dev/null 2>&1; then __sd_refuse no_setsid; fi
(umask 077 && mkdir "$__sd_dir") 2>/dev/null || :
if ! __sd_prove_dir; then
  __sd_dir=$(umask 077 && mktemp -d "$__sd_parent/spacedeck-$__sd_uid.XXXXXXXX" 2>/dev/null) || __sd_dir=
  if [ -z "$__sd_dir" ]; then __sd_dir="$__sd_canonical"; __sd_refuse account_directory "path=$__sd_canonical"; fi
  __sd_own_dir=yes
  if ! __sd_prove_dir; then __sd_refuse account_directory "path=$__sd_dir"; fi
fi
"#;

/// The file name of one supervised-run marker inside [`SUPERVISION_DIR`].
///
/// `None` for a token that is not `[A-Za-z0-9_-]+`: the token becomes part of
/// a path inside the script, and a token nobody checked is a token that can
/// end a quote.
fn supervision_marker_name(token: &str, suffix: &str) -> Option<String> {
    if token.is_empty()
        || !token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return None;
    }
    Some(format!("spacedeck-run-{token}.{suffix}"))
}

/// One marker's full path as a target-side shell expression.
fn supervision_marker(token: &str, suffix: &str) -> Option<String> {
    let name = supervision_marker_name(token, suffix)?;
    Some(format!("{SUPERVISION_DIR}/{name}"))
}

/// Where a supervised payload records its process group, given the client's
/// token.
///
/// The path is inside the per-account directory described at
/// `SUPERVISION_DIR` and is only meaningful expanded on the target, inside
/// double quotes, by an account whose directory the launch has proved.
///
/// `None` for a token that is not `[A-Za-z0-9_-]+`: the token becomes part of
/// a path inside the script, and a token nobody checked is a token that can
/// end a quote.
#[must_use]
pub fn supervision_path(token: &str) -> Option<String> {
    supervision_marker(token, "pg")
}

/// The control path a cancellation request is written to.
///
/// The frame carries a nonce that equals the token. It is not a secret: the
/// token travels in the target's argv, where any account can read it from
/// `ps`. What keeps another account from writing a frame is the directory:
/// the launch proved it is owned by this account and not writable by
/// anyone else, and the controller accepts only a regular, non-symlink file
/// owned by its own uid. The `.pg` file remains a diagnostic marker for old
/// readers; no caller ever signals the number found in it.
#[must_use]
pub fn supervision_control_path(token: &str) -> Option<String> {
    supervision_marker(token, "control")
}

/// Marker paths used by the launch-owned controller.
#[must_use]
pub fn supervision_controller_path(token: &str) -> Option<String> {
    supervision_marker(token, "controller")
}

/// The controller readiness marker.
#[must_use]
pub fn supervision_ready_path(token: &str) -> Option<String> {
    supervision_marker(token, "ready")
}

/// The acknowledgement path for one cancellation request.
#[must_use]
pub fn supervision_ack_path(token: &str) -> Option<String> {
    supervision_marker(token, "ack")
}

/// The marker written when the payload leader has finished.
#[must_use]
pub fn supervision_done_path(token: &str) -> Option<String> {
    supervision_marker(token, "done")
}

/// The controller's current lifecycle state.
#[must_use]
pub fn supervision_state_path(token: &str) -> Option<String> {
    supervision_marker(token, "state")
}

/// The ordinary supervised-run exit status marker.
#[must_use]
pub fn supervision_exit_path(token: &str) -> Option<String> {
    supervision_marker(token, "exit")
}

/// The bounded ordinary supervised-run event journal.
#[must_use]
pub fn supervision_events_path(token: &str) -> Option<String> {
    supervision_marker(token, "events")
}

/// The broker's liveness marker. It is observational only; its numeric value
/// is never used as a signal target.
#[must_use]
pub fn supervision_broker_path(token: &str) -> Option<String> {
    supervision_marker(token, "broker")
}

/// Probe one process group without collapsing `EPERM` into absence.
///
/// The shell's `kill -0` only exposes a boolean exit status. `os.killpg` lets
/// the target distinguish `ESRCH` (positive absence) from a permission or
/// other kernel error, which must remain uncertain. The source is quoted into
/// the generated script, so it never travels in an unencoded outer command.
const PROCESS_GROUP_PROBE_SOURCE: &str = r#"import os
import sys

try:
    os.killpg(int(sys.argv[1]), 0)
except ProcessLookupError:
    print("absent")
except PermissionError:
    print("unknown")
except (OSError, OverflowError, ValueError):
    print("unknown")
else:
    print("alive")
"#;

/// Probe one process without collapsing `EPERM` into absence.
///
/// Fallback collection needs positive absence for the broker and controller as
/// well as for their payload group. A missing Python interpreter, a permission
/// error, and any other probe failure are all deliberately `unknown`.
const PROCESS_PROBE_SOURCE: &str = r#"import os
import sys

try:
    os.kill(int(sys.argv[1]), 0)
except ProcessLookupError:
    print("absent")
except PermissionError:
    print("unknown")
except (OSError, OverflowError, ValueError):
    print("unknown")
else:
    print("alive")
"#;

/// Appends a target-side process-group probe to a generated shell script.
///
/// `result_var` ends up holding exactly one of `alive`, `absent` or
/// `unknown`. Every drain and liveness decision in the generated scripts reads
/// that vocabulary: only `absent` is positive evidence of an empty
/// group, `alive` may be a same-boot stranger in a recycled group, and
/// `unknown` is no evidence at all.
pub(crate) fn append_process_group_probe(
    script: &mut String,
    result_var: &str,
    pgid_var: &str,
    indent: &str,
) {
    let _ = writeln!(
        script,
        "{indent}{result_var}=$(python3 -c {} \"${pgid_var}\" 2>/dev/null) || {result_var}=unknown",
        sh_quote(PROCESS_GROUP_PROBE_SOURCE)
    );
    // A successful helper that emits anything outside the closed vocabulary
    // is as inconclusive as a missing helper. Never let the parser turn it
    // into the old false/no value.
    let _ = writeln!(
        script,
        "{indent}case \"${result_var}\" in alive|absent) : ;; *) {result_var}=unknown ;; esac"
    );
}

/// Probe two process groups, in order, in one interpreter.
///
/// The same per-group answer as [`PROCESS_GROUP_PROBE_SOURCE`], for the first
/// and then the second argument, printed as one `first,second` line. An empty
/// argument is not probed and answers `-`.
const PROCESS_GROUP_PAIR_PROBE_SOURCE: &str = r#"import os
import sys


def probe(arg):
    if not arg:
        return "-"
    try:
        os.killpg(int(arg), 0)
    except ProcessLookupError:
        return "absent"
    except PermissionError:
        return "unknown"
    except (OSError, OverflowError, ValueError):
        return "unknown"
    return "alive"


print(probe(sys.argv[1]) + "," + probe(sys.argv[2]))
"#;

/// Appends one target-side probe of two process groups to a generated script.
///
/// Each of `first` and `second` is `(result_var, pgid_var, valid_var)`. The
/// groups are probed in that order, and only those whose `valid_var` is `yes`
/// have their `result_var` set — to exactly one of `alive`, `absent` or
/// `unknown`, the vocabulary of [`append_process_group_probe`]. An
/// invalid one keeps whatever the caller had already set. A missing
/// interpreter, a failed probe, or an answer that is not exactly one
/// `first,second` pair makes both probed results `unknown`.
pub(crate) fn append_process_group_pair_probe(
    script: &mut String,
    first: (&str, &str, &str),
    second: (&str, &str, &str),
    indent: &str,
) {
    let (first_result, first_id, first_valid) = first;
    let (second_result, second_id, second_valid) = second;
    let _ = writeln!(
        script,
        "{indent}if [ \"${first_valid}\" = yes ] || [ \"${second_valid}\" = yes ]; then"
    );
    let _ = writeln!(
        script,
        "{indent}  SD_PAIR=$(python3 -c {} \"${first_id}\" \"${second_id}\" 2>/dev/null) || SD_PAIR=unknown,unknown",
        sh_quote(PROCESS_GROUP_PAIR_PROBE_SOURCE)
    );
    let _ = writeln!(
        script,
        "{indent}  case \"$SD_PAIR\" in *,*,*|*[!a-z,-]*) SD_PAIR=unknown,unknown ;; *,*) : ;; *) SD_PAIR=unknown,unknown ;; esac"
    );
    for (result, valid, half) in [
        (first_result, first_valid, "${SD_PAIR%%,*}"),
        (second_result, second_valid, "${SD_PAIR#*,}"),
    ] {
        let _ = writeln!(
            script,
            "{indent}  if [ \"${valid}\" = yes ]; then {result}={half}; case \"${result}\" in alive|absent) : ;; *) {result}=unknown ;; esac; fi"
        );
    }
    let _ = writeln!(script, "{indent}fi");
}

/// Appends a target-side process probe to a generated shell script.
pub(crate) fn append_process_probe(
    script: &mut String,
    result_var: &str,
    pid_var: &str,
    indent: &str,
) {
    let _ = writeln!(
        script,
        "{indent}{result_var}=$(python3 -c {} \"${pid_var}\" 2>/dev/null) || {result_var}=unknown",
        sh_quote(PROCESS_PROBE_SOURCE)
    );
    let _ = writeln!(
        script,
        "{indent}case \"${result_var}\" in alive|absent) : ;; *) {result_var}=unknown ;; esac"
    );
}

/// Marker substituted by [`controller_script`] with the shared lifecycle
/// event schema. Keeping the script as a readable shell literal preserves its
/// generated bytes while the schema remains owned by [`crate::job`].
const LIFECYCLE_EVENT_SCHEMA_MARKER: &str = "__spacedeck_lifecycle_event_schema__";

/// The launch-owned controller body.
///
/// The controller is started inside the payload session. Its signal syscall
/// resolves the sender's current process group at the syscall, instead of
/// trusting a process-group number read from a file earlier. The supervisor
/// stays outside that session and remains the terminal-status writer.
///
/// Arguments: control path, nonce, readiness path, controller pid path, ack
/// path, payload-done path, state path, event path, safe job id, broker pid.
///
/// The controller's own process group is read from `/proc`, else from `ps`.
/// When neither answers, it exits before publishing readiness rather than
/// assume its pid names the group: it is a background child of the session
/// leader, so its pid never does, and a group probe against the wrong number
/// would find the group "empty" while the payload ran. The launch then stays
/// indeterminate, which keeps the job and its leases.
///
/// `sd_has_payload` skips a `/proc` entry whose `stat` it cannot read: that
/// is a process that exited mid-scan, or one this user may not inspect. Under
/// a `hidepid` mount the second includes a group member that changed
/// credentials, so the group can look empty while it runs. Counting such
/// entries as members would block every completion on those hosts, where
/// other users' processes are never readable; the limit is disclosed in the
/// architecture instead.
#[allow(clippy::too_many_lines)]
pub(crate) fn controller_script() -> String {
    r#"set -u
trap '' TERM HUP INT QUIT
SD_CONTROL=$1
SD_NONCE=$2
SD_READY=$3
SD_CONTROLLER=$4
SD_ACK=$5
SD_DONE=$6
SD_STATE=$7
SD_EVENTS=$8
SD_JOB=$9
SD_BROKER=${10}
SD_GROUP=$(sed 's/.*) //' "/proc/$$/stat" 2>/dev/null | cut -d' ' -f3)
case "$SD_GROUP" in
  ''|*[!0-9]*)
    SD_GROUP=$(ps -o pgid= -p "$$" 2>/dev/null | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
    case "$SD_GROUP" in ''|*[!0-9]*) exit 1 ;; esac
    ;;
esac
SD_MAX=512

sd_publish() {
  SD_TARGET=$1
  SD_VALUE=$2
  SD_TMP="$SD_TARGET.tmp.$$"
  (set -C; : >"$SD_TMP") 2>/dev/null || return 1
  printf '%s\n' "$SD_VALUE" >"$SD_TMP" 2>/dev/null || {
    rm -f "$SD_TMP" 2>/dev/null || :
    return 1
  }
  chmod 600 "$SD_TMP" 2>/dev/null || {
    rm -f "$SD_TMP" 2>/dev/null || :
    return 1
  }
  mv "$SD_TMP" "$SD_TARGET" 2>/dev/null || {
    rm -f "$SD_TMP" 2>/dev/null || :
    return 1
  }
}

sd_event() {
  case "$1" in
    controller_ready|cancel_requested|term_sent|kill_sent|payload_drained|control_blocked) ;;
    *) return 0 ;;
  esac
  printf '{"schema":"__spacedeck_lifecycle_event_schema__","event":"%s","job_id":"%s"}\n' \
    "$1" "$SD_JOB" >>"$SD_EVENTS" 2>/dev/null || return 0
  chmod 600 "$SD_EVENTS" 2>/dev/null || return 0
  SD_SIZE=$(wc -c <"$SD_EVENTS" 2>/dev/null || echo 0)
  case "$SD_SIZE" in ''|*[!0-9]*) return 0 ;; esac
  if [ "$SD_SIZE" -gt 65536 ]; then
    SD_TRIM="$SD_EVENTS.trim.$$"
    tail -n 256 "$SD_EVENTS" >"$SD_TRIM" 2>/dev/null &&
      chmod 600 "$SD_TRIM" 2>/dev/null &&
      mv "$SD_TRIM" "$SD_EVENTS" 2>/dev/null ||
      rm -f "$SD_TRIM" 2>/dev/null || :
  fi
}

sd_has_payload() {
  SD_FOUND=no
  if [ -d /proc ]; then
    for SD_PROC in /proc/[0-9]*; do
      [ -r "$SD_PROC/stat" ] || continue
      SD_PID=${SD_PROC##*/}
      [ "$SD_PID" = "$$" ] && continue
      [ -n "$SD_BROKER" ] && [ "$SD_PID" = "$SD_BROKER" ] && continue
      SD_STAT=''
      IFS= read -r SD_STAT <"$SD_PROC/stat" || :
      SD_REST=${SD_STAT##*) }
      SD_REST=${SD_REST#* }
      SD_REST=${SD_REST#* }
      SD_PG=${SD_REST%% *}
      [ "$SD_PG" = "$SD_GROUP" ] || continue
      SD_FOUND=yes
      break
    done
  elif command -v ps >/dev/null 2>&1; then
    # Do not use command substitution here. The subshell that captures its
    # output remains in this process group while `ps` runs and would look like
    # a live payload. Write the snapshot first, then scan it after the helper
    # has exited; only this controller remains in the group at that point.
    SD_PS_FILE="$SD_EVENTS.ps.$$"
    (set -C; : >"$SD_PS_FILE") 2>/dev/null || return 1
    if ! setsid ps -eo pid=,pgid= >"$SD_PS_FILE" 2>/dev/null; then
      ps -eo pid=,pgid= >"$SD_PS_FILE" 2>/dev/null || :
    fi
    while IFS=' ' read -r SD_PID SD_PG; do
      case "$SD_PID" in ''|*[!0-9]*) continue ;; esac
      [ "$SD_PID" = "$$" ] && continue
      [ -n "$SD_BROKER" ] && [ "$SD_PID" = "$SD_BROKER" ] && continue
      [ "$SD_PG" = "$SD_GROUP" ] || continue
      SD_FOUND=yes
      break
    done <"$SD_PS_FILE"
    rm -f "$SD_PS_FILE" 2>/dev/null || :
  fi
  [ "$SD_FOUND" = yes ]
}

sd_ack() {
  SD_REQUEST=$1
  SD_RESULT=$2
  sd_publish "$SD_ACK" "SPACDECK_CONTROL_V2 request=$SD_REQUEST nonce=$SD_NONCE result=$SD_RESULT" || :
}

# Whether the leader that would write `done` is gone for good. $SD_BROKER is
# the session leader of this controller's own session, so the kernel keeps
# that pid reserved for as long as this controller lives: it cannot have been
# recycled by a stranger, and its absence is positive evidence. A leader the
# parent has not reaped yet is a zombie; it will never write `done` either.
sd_leader_gone() {
  case "$SD_BROKER" in ''|*[!0-9]*) return 1 ;; esac
  if [ -d /proc ]; then
    [ -d "/proc/$SD_BROKER" ] || return 0
    SD_LEADER_STAT=''
    { IFS= read -r SD_LEADER_STAT <"/proc/$SD_BROKER/stat"; } 2>/dev/null || return 0
    SD_LEADER_STATE=${SD_LEADER_STAT##*) }
    SD_LEADER_STATE=${SD_LEADER_STATE%% *}
    [ "$SD_LEADER_STATE" = Z ]
  else
    # Without /proc the signal probe is the only evidence. It cannot see a
    # zombie, so an unreaped leader delays this exit until it is reaped.
    ! kill -0 "$SD_BROKER" 2>/dev/null
  fi
}

umask 077
sd_publish "$SD_READY" ready || exit 125
sd_publish "$SD_CONTROLLER" "$$" || exit 125
sd_event controller_ready

while :; do
  #  a frame is accepted only from a regular, non-symlink file this uid
  # owns. The directory proof keeps other accounts out; this keeps a link or a
  # foreign file that somehow got there from being read as a request. Such an
  # entry is removed (the link itself, never its target) and reported as
  # blocked each time one is removed; the loop then falls through to its
  # ordinary checks and sleep.
  if [ -L "$SD_CONTROL" ] || { [ -e "$SD_CONTROL" ] && { [ ! -f "$SD_CONTROL" ] || [ ! -O "$SD_CONTROL" ]; }; }; then
    if rm -f "$SD_CONTROL" 2>/dev/null && [ ! -e "$SD_CONTROL" ] && [ ! -L "$SD_CONTROL" ]; then
      sd_publish "$SD_STATE" controlblocked || :
      sd_event control_blocked
    fi
  elif [ -f "$SD_CONTROL" ] && [ -O "$SD_CONTROL" ]; then
    SD_BYTES=$(wc -c <"$SD_CONTROL" 2>/dev/null || echo 0)
    SD_FRAME=$(cat "$SD_CONTROL" 2>/dev/null || :)
    rm -f "$SD_CONTROL" 2>/dev/null || :
    case "$SD_BYTES" in ''|*[!0-9]*) SD_BYTES=0 ;; esac
    if [ "$SD_BYTES" -gt "$SD_MAX" ]; then
      sd_publish "$SD_STATE" controlblocked || :
      sd_event control_blocked
      continue
    fi
    SD_HEADER=$(printf '%s\n' "$SD_FRAME" | sed -n '1p')
    SD_FRAME_NONCE=$(printf '%s\n' "$SD_FRAME" | sed -n '2p' | sed 's/^nonce=//')
    SD_REQUEST=$(printf '%s\n' "$SD_FRAME" | sed -n '3p' | sed 's/^request=//')
    SD_OP=$(printf '%s\n' "$SD_FRAME" | sed -n '4p' | sed 's/^op=//')
    SD_GRACE=$(printf '%s\n' "$SD_FRAME" | sed -n '5p' | sed 's/^grace=//')
    SD_LINES=$(printf '%s\n' "$SD_FRAME" | wc -l)
    if [ "$SD_HEADER" != SPACDECK_CONTROL_V2 ] ||
       [ "$SD_FRAME_NONCE" != "$SD_NONCE" ] ||
       [ "$SD_LINES" -ne 5 ]; then
      sd_publish "$SD_STATE" controlblocked || :
      sd_event control_blocked
      continue
    fi
    case "$SD_REQUEST" in ''|*[!0-9]*) sd_publish "$SD_STATE" controlblocked || :; sd_event control_blocked; continue ;; esac
    [ "$SD_OP" = cancel ] || {
      sd_ack "$SD_REQUEST" rejected
      sd_publish "$SD_STATE" controlblocked || :
      sd_event control_blocked
      continue
    }
    case "$SD_GRACE" in ''|*[!0-9]*) sd_ack "$SD_REQUEST" rejected; continue ;; esac
    [ "$SD_GRACE" -le 3600 ] 2>/dev/null || SD_GRACE=3600
    # `done` records only the foreground leader. A background descendant may
    # still carry this group, so it remains cancellable until the group is
    # actually empty. Saying already_done here would strand that survivor.
    if [ -f "$SD_DONE" ] && ! sd_has_payload; then
      sd_ack "$SD_REQUEST" already_done
    else
      sd_ack "$SD_REQUEST" accepted
      sd_publish "$SD_STATE" term_sent || :
      sd_event cancel_requested
      sd_event term_sent
      kill -TERM 0 2>/dev/null || :
      SD_I=0
      while [ "$SD_I" -lt "$SD_GRACE" ] && sd_has_payload; do
        sleep 1
        SD_I=$((SD_I + 1))
      done
      if sd_has_payload; then
        sd_publish "$SD_STATE" kill_sent || :
        sd_event kill_sent
        # KILL destroys this controller with the rest of its session. The
        # surviving supervisor/broker publishes `killed` only after its runner
        # has also died with SIGKILL and the group is gone. An acknowledgement
        # here would only prove that this controller intended to signal.
        kill -KILL 0 2>/dev/null || :
        exit 137
      fi
      sd_ack "$SD_REQUEST" terminated
      sd_publish "$SD_STATE" terminated || :
      exit 0
    fi
  fi
  if [ -f "$SD_DONE" ] && ! sd_has_payload; then
    sd_publish "$SD_STATE" drained || :
    sd_event payload_drained
    exit 0
  fi
  # The job directory is the only channel to the supervisor and the client.
  # Once it is gone nothing can be published or read, and staying would only
  # keep the group non-empty for a job nobody can observe any more.
  if [ ! -d "${SD_DONE%/*}" ]; then
    if ! sd_has_payload; then
      sd_publish "$SD_STATE" drained || :
      sd_event payload_drained
    fi
    exit 0
  fi
  # No `done` and no leader: it was killed or crashed before it could record
  # the foreground result. Once the rest of the group has drained as well,
  # nobody is left to write the marker; waiting for it would keep this
  # controller in the group and the job `running` forever.
  if [ ! -f "$SD_DONE" ] && sd_leader_gone && ! sd_has_payload; then
    sd_publish "$SD_STATE" drained || :
    sd_event payload_drained
    exit 0
  fi
  sleep 1
done
"#
    .replace(
        LIFECYCLE_EVENT_SCHEMA_MARKER,
        job::LIFECYCLE_EVENT_SCHEMA,
    )
}

/// Builds the payload session for a supervised run.
///
/// The runner is the session leader whose group the controller owns. It writes
/// `done` after reaping the foreground payload, then exits; the controller can
/// continue watching background descendants and the broker can wait for the
/// whole group without putting the terminal writer in that group.
fn supervision_runner_script(controller: &str, payload: &str) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "set +e");
    let _ = writeln!(s, "trap ':' TERM HUP INT QUIT");
    let _ = writeln!(s, "__sd_control=$1");
    let _ = writeln!(s, "__sd_pg=$2");
    let _ = writeln!(s, "__sd_controller_path=$3");
    let _ = writeln!(s, "__sd_ready=$4");
    let _ = writeln!(s, "__sd_ack=$5");
    let _ = writeln!(s, "__sd_done=$6");
    let _ = writeln!(s, "__sd_state=$7");
    let _ = writeln!(s, "__sd_events=$8");
    let _ = writeln!(s, "__sd_nonce=${{9}}");
    let _ = writeln!(s, "__sd_job=${{10}}");
    let _ = writeln!(s, "__sd_runner_exit=${{11}}");
    // The controller excludes this runner from its group liveness scan. It is
    // still in the group, but it is the process that records `done` and may
    // have already exited by the time background descendants drain.
    let _ = writeln!(s, "__sd_runner=$$");
    let _ = writeln!(s, "printf '%s\\n' \"$$\" >\"$__sd_pg\" 2>/dev/null || :");
    let _ = writeln!(
        s,
        "sh -c {} spacedeck-controller \"$__sd_control\" \"$__sd_nonce\" \"$__sd_ready\" \"$__sd_controller_path\" \"$__sd_ack\" \"$__sd_done\" \"$__sd_state\" \"$__sd_events\" \"$__sd_job\" \"$__sd_runner\" >/dev/null 2>&1 &",
        sh_quote(controller)
    );
    let _ = writeln!(s, "__sd_controller=$!");
    let _ = writeln!(s, "sh -c {} spacedeck-payload &", sh_quote(payload));
    let _ = writeln!(s, "__sd_payload=$!");
    let _ = writeln!(s, "__sd_status=0");
    // A caught TERM may interrupt wait. Re-enter it while the child remains
    // alive, so a graceful cancellation cannot become a false completion.
    let _ = writeln!(s, "while :; do");
    let _ = writeln!(s, "  __sd_wait=0");
    let _ = writeln!(s, "  wait \"$__sd_payload\" 2>/dev/null || __sd_wait=$?");
    let _ = writeln!(
        s,
        "  if kill -0 \"$__sd_payload\" 2>/dev/null; then continue; fi"
    );
    let _ = writeln!(s, "  __sd_status=$__sd_wait");
    let _ = writeln!(s, "  break");
    let _ = writeln!(s, "done");
    let _ = writeln!(
        s,
        "printf '%s\\n' \"$__sd_status\" >\"$__sd_done.tmp.$$\" 2>/dev/null && chmod 600 \"$__sd_done.tmp.$$\" 2>/dev/null && mv \"$__sd_done.tmp.$$\" \"$__sd_done\" 2>/dev/null || :"
    );
    // Keep the runner in the payload group until the controller exits. This
    // gives the outside broker owned evidence that a controller KILL reached
    // the group: a runner that survives the request exits normally, while a
    // runner killed by `kill -KILL 0` returns 137 to the broker. The controller
    // excludes this runner from its payload scan, so leaderless descendants
    // still drain normally.
    let _ = writeln!(s, "__sd_controller_status=0");
    let _ = writeln!(s, "while :; do");
    let _ = writeln!(s, "  __sd_controller_wait=0");
    let _ = writeln!(
        s,
        "  wait \"$__sd_controller\" 2>/dev/null || __sd_controller_wait=$?"
    );
    let _ = writeln!(
        s,
        "  if kill -0 \"$__sd_controller\" 2>/dev/null; then continue; fi"
    );
    let _ = writeln!(s, "  __sd_controller_status=$__sd_controller_wait");
    let _ = writeln!(s, "  break");
    let _ = writeln!(s, "done");
    let _ = writeln!(
        s,
        "printf '%s\\n' \"$__sd_status\" >\"$__sd_runner_exit.tmp.$$\" 2>/dev/null && chmod 600 \"$__sd_runner_exit.tmp.$$\" 2>/dev/null && mv \"$__sd_runner_exit.tmp.$$\" \"$__sd_runner_exit\" 2>/dev/null || :"
    );
    let _ = writeln!(s, "exit \"$__sd_status\"");
    s
}

/// Builds the terminal writer in a session outside the payload group.
///
/// A controller escalation kills its own session, including the runner. This
/// broker survives that KILL, observes `kill_sent`, publishes `killed`, and
/// only then writes `exit`. The outer wrapper cleans markers only when that
/// terminal publication exists, so a broker or controller death leaves enough
/// evidence for an honest indeterminate result.
// The generated shell follows the lifecycle stages in one reviewable order;
// splitting each write would obscure the protocol it emits.
#[allow(clippy::too_many_lines)]
fn supervision_broker_script() -> String {
    let mut s = String::new();
    let _ = writeln!(s, "set +e");
    let _ = writeln!(s, "trap ':' TERM HUP INT QUIT");
    let _ = writeln!(s, "__sd_control=$1");
    let _ = writeln!(s, "__sd_pg=$2");
    let _ = writeln!(s, "__sd_controller_path=$3");
    let _ = writeln!(s, "__sd_ready=$4");
    let _ = writeln!(s, "__sd_ack=$5");
    let _ = writeln!(s, "__sd_done=$6");
    let _ = writeln!(s, "__sd_state=$7");
    let _ = writeln!(s, "__sd_exit=$8");
    let _ = writeln!(s, "__sd_events=$9");
    let _ = writeln!(s, "__sd_nonce=${{10}}");
    let _ = writeln!(s, "__sd_job=${{11}}");
    let _ = writeln!(s, "__sd_broker_path=${{12}}");
    let _ = writeln!(s, "__sd_runner_exit=${{13}}");
    let _ = writeln!(s, "__sd_runner_body=${{14}}");
    let _ = writeln!(s, "__sd_status=0");
    let _ = writeln!(
        s,
        "printf '%s\\n' \"$$\" >\"$__sd_broker_path.tmp.$$\" 2>/dev/null && chmod 600 \"$__sd_broker_path.tmp.$$\" 2>/dev/null && mv \"$__sd_broker_path.tmp.$$\" \"$__sd_broker_path\" 2>/dev/null || exit 125"
    );
    let _ = writeln!(s, "if setsid --wait true >/dev/null 2>&1; then");
    let _ = writeln!(
        s,
        "  setsid --wait sh -c \"$__sd_runner_body\" spacedeck-runner \"$__sd_control\" \"$__sd_pg\" \"$__sd_controller_path\" \"$__sd_ready\" \"$__sd_ack\" \"$__sd_done\" \"$__sd_state\" \"$__sd_events\" \"$__sd_nonce\" \"$__sd_job\" \"$__sd_runner_exit\" &"
    );
    let _ = writeln!(s, "else");
    let _ = writeln!(
        s,
        "  setsid sh -c \"$__sd_runner_body\" spacedeck-runner \"$__sd_control\" \"$__sd_pg\" \"$__sd_controller_path\" \"$__sd_ready\" \"$__sd_ack\" \"$__sd_done\" \"$__sd_state\" \"$__sd_events\" \"$__sd_nonce\" \"$__sd_job\" \"$__sd_runner_exit\" &"
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "__sd_child=$!");
    let _ = writeln!(s, "wait \"$__sd_child\" 2>/dev/null || __sd_status=$?");
    let _ = writeln!(s, "__sd_boot_i=0");
    let _ = writeln!(
        s,
        "while [ ! -s \"$__sd_pg\" ] && [ \"$__sd_boot_i\" -lt 30 ]; do sleep 1; __sd_boot_i=$((__sd_boot_i + 1)); done"
    );
    let _ = writeln!(s, "__sd_i=0");
    // The runner can exit before the controller has drained descendants. The
    // broker stays outside the group and waits for that group to be proved
    // empty: by the in-group controller's terminal state, or by the
    // probe's positive `absent`. `alive` alone is not proof — a same-boot
    // stranger in a recycled group satisfies it — and `unknown` proves
    // nothing; both keep waiting, bounded by the controller-loss check below
    // and this loop's ceiling, and neither ever writes a terminal marker.
    // The markers here are flat files in the per-account supervision
    // directory, which outlives every run, not a per-job directory, so there
    // is no "directory vanished" exit to mirror from the launch supervisor: the
    // ceiling above and the controller-loss check below are the bounds.
    let _ = writeln!(s, "while [ \"$__sd_i\" -lt 3600 ]; do");
    let _ = writeln!(
        s,
        "  __sd_live_state=$(cat \"$__sd_state\" 2>/dev/null || echo)"
    );
    let _ = writeln!(
        s,
        "  case \"$__sd_live_state\" in drained|terminated|killed) break ;; esac"
    );
    let _ = writeln!(s, "  __sd_group_probe=missing");
    let _ = writeln!(s, "  __sd_group_id=$(cat \"$__sd_pg\" 2>/dev/null || echo)");
    let _ = writeln!(s, "  case \"$__sd_group_id\" in");
    let _ = writeln!(s, "    ''|*[!0-9]*) : ;;");
    let _ = writeln!(s, "    *)");
    append_process_group_probe(&mut s, "__sd_group_probe", "__sd_group_id", "      ");
    let _ = writeln!(s, "      ;;");
    let _ = writeln!(s, "  esac");
    let _ = writeln!(
        s,
        "  case \"$__sd_group_probe\" in missing|absent) break ;; esac"
    );
    // A controller that disappeared while the payload group remains cannot be
    // replaced safely: the recorded PGID may become another job after an empty
    // interval. Leave markers and let the caller report indeterminate.
    let _ = writeln!(s, "  if [ -f \"$__sd_ready\" ]; then");
    let _ = writeln!(
        s,
        "    __sd_controller=$(cat \"$__sd_controller_path\" 2>/dev/null || echo)"
    );
    let _ = writeln!(
        s,
        "    case \"$__sd_controller\" in ''|*[!0-9]*) : ;; *) kill -0 \"$__sd_controller\" 2>/dev/null || {{ printf '%s\\n' controller_lost >\"$__sd_state\" 2>/dev/null || :; exit 125; }} ;; esac"
    );
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  sleep 1");
    let _ = writeln!(s, "  __sd_i=$((__sd_i + 1))");
    let _ = writeln!(s, "done");
    let _ = writeln!(
        s,
        "__sd_state_value=$(cat \"$__sd_state\" 2>/dev/null || echo)"
    );
    let _ = writeln!(
        s,
        "__sd_runner_status=$(cat \"$__sd_runner_exit\" 2>/dev/null || echo)"
    );
    // KILL destroys the runner and controller before either can acknowledge
    // completion. The broker is the only surviving writer for this transition.
    let _ = writeln!(s, "if [ \"$__sd_state_value\" = kill_sent ]; then");
    // A controller can die after publishing its intent and before the signal
    // syscall. In that case the runner exits normally (or with the payload's
    // status), so a drained group alone is not proof that KILL was delivered.
    // The runner remains in the group until the controller exits; SIGKILL
    // therefore gives the broker the only positive delivery evidence.
    let _ = writeln!(
        s,
        "  case \"$__sd_runner_status\" in ''|*[!0-9]*) case \"$__sd_status\" in 137) : ;; *) printf '%s\\n' controller_lost >\"$__sd_state\" 2>/dev/null || :; exit 125 ;; esac ;; *) printf '%s\\n' controller_lost >\"$__sd_state\" 2>/dev/null || :; exit 125 ;; esac"
    );
    let _ = writeln!(
        s,
        "  printf '%s\\n' killed >\"$__sd_state.tmp.$$\" 2>/dev/null && chmod 600 \"$__sd_state.tmp.$$\" 2>/dev/null && mv \"$__sd_state.tmp.$$\" \"$__sd_state\" 2>/dev/null || exit 125"
    );
    // Keep the local snapshot in step with the durable publication. The final
    // validation below must accept this terminal transition; retaining the
    // old `kill_sent` value would classify a successful KILL as controller loss
    // and leave the outer wrapper without an exit marker.
    let _ = writeln!(s, "  __sd_state_value=killed");
    let schema = job::LIFECYCLE_EVENT_SCHEMA;
    let _ = writeln!(
        s,
        "  printf '{{\"schema\":\"{schema}\",\"event\":\"killed\",\"job_id\":\"%s\"}}\\n' \"$__sd_job\" >>\"$__sd_events\" 2>/dev/null || :"
    );
    let _ = writeln!(s, "  chmod 600 \"$__sd_events\" 2>/dev/null || :");
    let _ = writeln!(
        s,
        "  __sd_event_size=$(wc -c <\"$__sd_events\" 2>/dev/null || echo 0)"
    );
    let _ = writeln!(s, "  case \"$__sd_event_size\" in ''|*[!0-9]*) : ;; *)");
    let _ = writeln!(s, "    if [ \"$__sd_event_size\" -gt 65536 ]; then");
    let _ = writeln!(
        s,
        "      tail -n 256 \"$__sd_events\" >\"$__sd_events.trim.$$\" 2>/dev/null && chmod 600 \"$__sd_events.trim.$$\" 2>/dev/null && mv \"$__sd_events.trim.$$\" \"$__sd_events\" 2>/dev/null || rm -f \"$__sd_events.trim.$$\" 2>/dev/null || :"
    );
    let _ = writeln!(s, "    fi");
    let _ = writeln!(s, "    ;; esac");
    // Give the cancellation client a chance to consume the terminal state
    // before the outer wrapper removes all markers. A disconnected client is
    // bounded by this wait and does not pin the broker forever.
    let _ = writeln!(s, "  __sd_ack_i=0");
    let _ = writeln!(
        s,
        "  while [ -e \"$__sd_ack\" ] && [ \"$__sd_ack_i\" -lt 15 ]; do sleep 1; __sd_ack_i=$((__sd_ack_i + 1)); done"
    );
    let _ = writeln!(s, "fi");
    // A graceful cancellation publishes `terminated` before the broker sees
    // the empty group. Keep its terminal acknowledgement available long
    // enough for a second connection to observe it; otherwise the outer
    // wrapper can remove every marker between two polling iterations.
    let _ = writeln!(s, "if [ \"$__sd_state_value\" = terminated ]; then");
    let _ = writeln!(s, "  __sd_ack_i=0");
    let _ = writeln!(
        s,
        "  while [ -e \"$__sd_ack\" ] && [ \"$__sd_ack_i\" -lt 15 ]; do sleep 1; __sd_ack_i=$((__sd_ack_i + 1)); done"
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "if [ \"$__sd_state_value\" = term_sent ]; then");
    let _ = writeln!(
        s,
        "  __sd_ack_value=$(cat \"$__sd_ack\" 2>/dev/null || echo)"
    );
    // `term_sent` records intent, not delivery. The controller writes the
    // terminated acknowledgement only after TERM reached the group and the
    // payload drained. If it died before that publication, a drained group is
    // not enough evidence to report a successful cancellation.
    let _ = writeln!(
        s,
        "  case \"$__sd_ack_value\" in \"SPACDECK_CONTROL_V2 request=\"*\" nonce=$__sd_nonce result=terminated\") : ;; *) printf '%s\\n' controller_lost >\"$__sd_state\" 2>/dev/null || :; exit 125 ;; esac"
    );
    let _ = writeln!(
        s,
        "  printf '%s\\n' terminated >\"$__sd_state.tmp.$$\" 2>/dev/null && chmod 600 \"$__sd_state.tmp.$$\" 2>/dev/null && mv \"$__sd_state.tmp.$$\" \"$__sd_state\" 2>/dev/null || exit 125"
    );
    let _ = writeln!(s, "  __sd_state_value=terminated");
    let _ = writeln!(s, "  __sd_ack_i=0");
    let _ = writeln!(
        s,
        "  while [ -e \"$__sd_ack\" ] && [ \"$__sd_ack_i\" -lt 15 ]; do sleep 1; __sd_ack_i=$((__sd_ack_i + 1)); done"
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(
        s,
        "case \"$__sd_state_value\" in drained|terminated|killed) : ;; *) printf '%s\\n' controller_lost >\"$__sd_state\" 2>/dev/null || :; exit 125 ;; esac"
    );
    let _ = writeln!(s, "if [ \"$__sd_state_value\" = killed ]; then");
    // A killed group may still have a natural foreground result: the leader can
    // finish while a background descendant keeps the group alive. Preserve
    // that result when it exists; otherwise the runner was killed before it
    // could publish one and 137 is the broker's delivery result.
    let _ = writeln!(
        s,
        "  case \"$(cat \"$__sd_done\" 2>/dev/null || echo)\" in ''|*[!0-9]*) __sd_status=137 ;; *) __sd_status=$(cat \"$__sd_done\") ;; esac"
    );
    let _ = writeln!(s, "else");
    let _ = writeln!(
        s,
        "  case \"$__sd_runner_status\" in ''|*[!0-9]*) printf '%s\\n' controller_lost >\"$__sd_state\" 2>/dev/null || :; exit 125 ;; *) __sd_status=\"$__sd_runner_status\" ;; esac"
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(
        s,
        "printf '%s\\n' \"$__sd_status\" >\"$__sd_exit.tmp.$$\" 2>/dev/null && chmod 600 \"$__sd_exit.tmp.$$\" 2>/dev/null && mv \"$__sd_exit.tmp.$$\" \"$__sd_exit\" 2>/dev/null || exit 125"
    );
    let _ = writeln!(s, "exit \"$__sd_status\"");
    s
}

/// Wraps a payload in a broker session and a separate payload session.
fn supervision_wrapper(token: &str, payload: &str) -> Option<String> {
    let controller = controller_script();
    supervision_wrapper_with_controller(token, payload, &controller)
}

/// Wraps a supervised payload with a supplied controller body.
///
/// The production path uses [`controller_script`]. Keeping the seam private
/// lets lifecycle tests inject a controller failure between `kill_sent` and
/// the KILL syscall without weakening the public rendering API.
#[allow(clippy::too_many_lines)]
fn supervision_wrapper_with_controller(
    token: &str,
    payload: &str,
    controller_body: &str,
) -> Option<String> {
    let name = |suffix: &str| supervision_marker_name(token, suffix);
    let control = name("control")?;
    let controller = name("controller")?;
    let ready = name("ready")?;
    let ack = name("ack")?;
    let done = name("done")?;
    // The runner's exit status marker. The broker cannot rely on the status
    // returned by a bare `setsid`: when the caller is already a process-group
    // leader, `setsid` forks and its parent exits before the runner does. The
    // runner publishes its own status outside the payload group so the broker
    // can distinguish natural drain from a controller KILL on hosts without
    // `setsid --wait` as well.
    let runner_exit = name("runner_exit")?;
    let state = name("state")?;
    let exit = name("exit")?;
    let events = name("events")?;
    let broker_path = name("broker")?;
    let outer_path = name("outer")?;
    let pg = name("pg")?;
    let runner_payload = format!("set -e\ntrap - TERM HUP INT QUIT\n{payload}");
    let runner = supervision_runner_script(controller_body, &runner_payload);
    let broker = supervision_broker_script();
    let mut outer = String::new();
    // Choose and prove the directory before any marker exists; see
    // [`SUPERVISION_LAUNCH_DIRECTORY`].
    outer.push_str(SUPERVISION_DIRECTORY_PROOF);
    // A prior outer shell may have died after its broker completed. Sweep only
    // proved, terminal fallback siblings before selecting this run's directory.
    let collector = supervision_fallback_collector();
    outer.push_str(&collector);
    outer.push_str("__sd_collect_fallbacks\n");
    // The token is `[A-Za-z0-9_-]+` (checked by `supervision_marker_name`
    // above), so it needs no quoting; the refusal line carries it.
    let _ = writeln!(outer, "__sd_token={token}");
    outer.push_str(SUPERVISION_LAUNCH_DIRECTORY);
    let _ = writeln!(outer, "__sd_control=\"$__sd_dir/{control}\"");
    let _ = writeln!(outer, "__sd_pg=\"$__sd_dir/{pg}\"");
    let _ = writeln!(outer, "__sd_controller_path=\"$__sd_dir/{controller}\"");
    let _ = writeln!(outer, "__sd_ready=\"$__sd_dir/{ready}\"");
    let _ = writeln!(outer, "__sd_ack=\"$__sd_dir/{ack}\"");
    let _ = writeln!(outer, "__sd_done=\"$__sd_dir/{done}\"");
    let _ = writeln!(outer, "__sd_runner_exit=\"$__sd_dir/{runner_exit}\"");
    let _ = writeln!(outer, "__sd_state=\"$__sd_dir/{state}\"");
    let _ = writeln!(outer, "__sd_exit=\"$__sd_dir/{exit}\"");
    let _ = writeln!(outer, "__sd_events=\"$__sd_dir/{events}\"");
    let _ = writeln!(outer, "__sd_broker_path=\"$__sd_dir/{broker_path}\"");
    let _ = writeln!(outer, "__sd_outer_path=\"$__sd_dir/{outer_path}\"");
    let _ = writeln!(
        outer,
        "if [ -e \"$__sd_control\" ] || [ -L \"$__sd_control\" ]; then __sd_refuse marker_exists; fi"
    );
    let _ = writeln!(
        outer,
        "for __sd_mark in \"$__sd_pg\" \"$__sd_controller_path\" \"$__sd_ready\" \"$__sd_ack\" \"$__sd_done\" \"$__sd_runner_exit\" \"$__sd_state\" \"$__sd_exit\" \"$__sd_events\" \"$__sd_broker_path\" \"$__sd_outer_path\"; do if [ -e \"$__sd_mark\" ] || [ -L \"$__sd_mark\" ]; then __sd_refuse marker_exists; fi; done"
    );
    let _ = writeln!(
        outer,
        "if ! printf '%s\\n' \"$$\" >\"$__sd_outer_path.tmp.$$\" 2>/dev/null || ! chmod 600 \"$__sd_outer_path.tmp.$$\" 2>/dev/null || ! mv \"$__sd_outer_path.tmp.$$\" \"$__sd_outer_path\" 2>/dev/null; then rm -f \"$__sd_outer_path.tmp.$$\" 2>/dev/null || :; __sd_refuse account_directory \"path=$__sd_dir\"; fi"
    );
    let _ = writeln!(outer, "if command -v setsid >/dev/null 2>&1; then");
    let _ = writeln!(outer, "  if setsid --wait true >/dev/null 2>&1; then");
    let _ = writeln!(
        outer,
        "    setsid --wait sh -c {} spacedeck-broker \"$__sd_control\" \"$__sd_pg\" \"$__sd_controller_path\" \"$__sd_ready\" \"$__sd_ack\" \"$__sd_done\" \"$__sd_state\" \"$__sd_exit\" \"$__sd_events\" \"{token}\" \"{token}\" \"$__sd_broker_path\" \"$__sd_runner_exit\" {} &",
        sh_quote(&broker),
        sh_quote(&runner)
    );
    let _ = writeln!(outer, "  else");
    let _ = writeln!(
        outer,
        "    setsid sh -c {} spacedeck-broker \"$__sd_control\" \"$__sd_pg\" \"$__sd_controller_path\" \"$__sd_ready\" \"$__sd_ack\" \"$__sd_done\" \"$__sd_state\" \"$__sd_exit\" \"$__sd_events\" \"{token}\" \"{token}\" \"$__sd_broker_path\" \"$__sd_runner_exit\" {} &",
        sh_quote(&broker),
        sh_quote(&runner)
    );
    let _ = writeln!(outer, "  fi");
    // Unreachable after the early check, kept so a `setsid` that vanished
    // between the two says why rather than running unsupervised.
    let _ = writeln!(outer, "else");
    let _ = writeln!(outer, "  __sd_refuse no_setsid");
    let _ = writeln!(outer, "fi");
    let _ = writeln!(outer, "__sd_child=$!");
    let _ = writeln!(outer, "__sd_status=0");
    let _ = writeln!(outer, "wait \"$__sd_child\" 2>/dev/null || __sd_status=$?");
    let _ = writeln!(outer, "__sd_poll_i=0");
    let _ = writeln!(outer, "while [ ! -f \"$__sd_exit\" ]; do");
    let _ = writeln!(outer, "  if [ -s \"$__sd_broker_path\" ]; then");
    let _ = writeln!(
        outer,
        "    __sd_broker=$(cat \"$__sd_broker_path\" 2>/dev/null || echo)"
    );
    let _ = writeln!(
        outer,
        "    case \"$__sd_broker\" in ''|*[!0-9]*) : ;; *) kill -0 \"$__sd_broker\" 2>/dev/null || break ;; esac"
    );
    let _ = writeln!(outer, "  elif [ \"$__sd_poll_i\" -ge 30 ]; then");
    let _ = writeln!(outer, "    break");
    let _ = writeln!(outer, "  fi");
    let _ = writeln!(outer, "  sleep 1");
    let _ = writeln!(outer, "  __sd_poll_i=$((__sd_poll_i + 1))");
    let _ = writeln!(outer, "done");
    // A broker that died before publishing exit leaves all markers in place;
    // removing them would turn a recoverable unknown into silent loss. The
    // two markers read here are checked to be this account's regular files
    // first: the directory proof already keeps other accounts out, and this
    // costs two tests to not depend on it alone.
    let _ = writeln!(
        outer,
        "if [ -f \"$__sd_exit\" ] && [ ! -L \"$__sd_exit\" ] && [ -O \"$__sd_exit\" ] && [ -f \"$__sd_state\" ] && [ ! -L \"$__sd_state\" ] && [ -O \"$__sd_state\" ]; then"
    );
    let _ = writeln!(
        outer,
        "  __sd_status=$(cat \"$__sd_exit\" 2>/dev/null || printf '%s' \"$__sd_status\")"
    );
    let _ = writeln!(
        outer,
        "  rm -f \"$__sd_pg\" \"$__sd_control\" \"$__sd_controller_path\" \"$__sd_ready\" \"$__sd_ack\" \"$__sd_done\" \"$__sd_runner_exit\" \"$__sd_state\" \"$__sd_exit\" \"$__sd_events\" \"$__sd_broker_path\" \"$__sd_outer_path\" 2>/dev/null || :"
    );
    let _ = writeln!(
        outer,
        "  if [ -n \"$__sd_own_dir\" ]; then rmdir \"$__sd_dir\" 2>/dev/null || :; fi"
    );
    let _ = writeln!(outer, "fi");
    let _ = writeln!(outer, "exit \"$__sd_status\"");
    Some(outer)
}
/// The script that stops a supervised payload, given the same token.
///
/// The group first and the process second, because the group is what a
/// payload's own children are in and killing only the leader leaves them. TERM
/// before KILL, with a grace, so a payload that installed a handler gets to
/// use it — and KILL unconditionally afterwards, because the entire point is
/// that the caller has stopped waiting.
///
/// The script never signals anything itself: it writes a cancel frame for the
/// launch-owned controller. It runs as a separate exec, so it cannot know
/// whether the launch used the canonical per-account directory or a `mktemp`
/// sibling. It searches the canonical directory and then its
/// `spacedeck-<uid>.*` siblings, skips each candidate that fails the same proof
/// the launch applies, and uses the first that holds this token's `ready`
/// marker. A planted candidate — a symlink, a loose directory, one another
/// account owns — therefore fails the proof and is never written into, even
/// when it holds a convincing `ready`. Candidates are searched again on every
/// iteration of the wait for readiness, because a launch that has not become
/// ready yet may not have created its directory yet either. When the
/// wait ends with this token's `ready` found only in candidates that failed the
/// proof, or on a host without a usable `id`, the answer is
/// `control=unsupported`; when it is found nowhere, `control=indeterminate`.
///
/// Prints `killed=yes` or `killed=no`, so the client can say which happened
/// rather than assuming.
#[must_use]
pub fn kill_script(token: &str, grace_secs: u32) -> Option<String> {
    let name = |suffix: &str| supervision_marker_name(token, suffix);
    let control = name("control")?;
    let ready = name("ready")?;
    let controller = name("controller")?;
    let ack = name("ack")?;
    let state = name("state")?;
    let grace = grace_secs.min(3600);
    let collector = supervision_fallback_collector();
    Some(format!(
        "{SUPERVISION_DIRECTORY_PROOF}{collector}\
         __sd_collect_fallbacks\n\
         __sd_unsupported() {{ echo killed=no; echo control=unsupported; exit 0; }}\n\
         [ -n \"$__sd_uid\" ] || __sd_unsupported\n\
         __sd_unproven=\n\
         __sd_find() {{\n\
           for __sd_cand in \"$__sd_canonical\" \"$__sd_canonical\".*; do\n\
             [ -f \"$__sd_cand/{ready}\" ] || continue\n\
             __sd_dir=\"$__sd_cand\"\n\
             if __sd_prove_dir; then return 0; fi\n\
             __sd_unproven=yes\n\
           done\n\
           __sd_dir=\n\
           return 1\n\
         }}\n\
         __sd_ready_i=0\n\
         until __sd_find; do\n\
           if [ \"$__sd_ready_i\" -ge 15 ]; then\n\
             if [ -n \"$__sd_unproven\" ]; then __sd_unsupported; fi\n\
             echo killed=no; echo control=indeterminate; exit 0\n\
           fi\n\
           sleep 1\n\
           __sd_ready_i=$((__sd_ready_i + 1))\n\
         done\n\
         __sd_control=\"$__sd_dir/{control}\"\n\
         __sd_ready=\"$__sd_dir/{ready}\"\n\
         __sd_controller=\"$__sd_dir/{controller}\"\n\
         __sd_ack=\"$__sd_dir/{ack}\"\n\
         __sd_state=\"$__sd_dir/{state}\"\n\
         __sd_req=$$\n\
         for __sd_mark in \"$__sd_control\" \"$__sd_ready\" \"$__sd_controller\" \"$__sd_ack\" \"$__sd_state\"; do\n\
           if [ -L \"$__sd_mark\" ]; then __sd_unsupported; fi\n\
         done\n\
         if [ ! -f \"$__sd_ready\" ] || [ \"$(cat \"$__sd_ready\" 2>/dev/null || echo)\" != ready ]; then echo killed=no; echo control=indeterminate; exit 0; fi\n\
         __sd_prove_dir || __sd_unsupported\n\
         rm -f \"$__sd_ack\" 2>/dev/null || :\n\
         __sd_tmp=\"$__sd_control.tmp.$$\"\n\
         (set -C; printf 'SPACDECK_CONTROL_V2\\nnonce={token}\\nrequest=%s\\nop=cancel\\ngrace={grace}\\n' \"$__sd_req\" >\"$__sd_tmp\") 2>/dev/null || {{ echo killed=no; echo control=indeterminate; exit 0; }}\n\
         chmod 600 \"$__sd_tmp\" 2>/dev/null || {{ rm -f \"$__sd_tmp\"; echo killed=no; echo control=indeterminate; exit 0; }}\n\
         mv \"$__sd_tmp\" \"$__sd_control\" 2>/dev/null || {{ rm -f \"$__sd_tmp\"; echo killed=no; echo control=indeterminate; exit 0; }}\n\
         __sd_i=0\n\
         #  collector runs after a confirmed terminal cancellation.\n\
         while [ \"$__sd_i\" -lt {wait_secs} ]; do\n\
           __sd_reply=$(cat \"$__sd_ack\" 2>/dev/null || echo)\n\
           case \"$__sd_reply\" in\n\
             \"SPACDECK_CONTROL_V2 request=$__sd_req nonce={token} result=accepted\") : ;;\n\
             \"SPACDECK_CONTROL_V2 request=$__sd_req nonce={token} result=terminated\") rm -f \"$__sd_ack\" 2>/dev/null || :; __sd_collect_fallbacks; echo killed=yes; exit 0 ;;\n\
             \"SPACDECK_CONTROL_V2 request=$__sd_req nonce={token} result=already_done\") echo killed=no; echo control=already_done; exit 0 ;;\n\
             \"SPACDECK_CONTROL_V2 request=$__sd_req nonce={token} result=rejected\") echo killed=no; echo control=rejected; exit 0 ;;\n\
           esac\n\
           __sd_status=$(cat \"$__sd_state\" 2>/dev/null || echo)\n\
           case \"$__sd_status\" in\n\
             killed|terminated) rm -f \"$__sd_ack\" 2>/dev/null || :; __sd_collect_fallbacks; echo killed=yes; exit 0 ;;\n\
             unkillable) echo killed=no; echo control=unkillable; exit 0 ;;\n\
             controlblocked) echo killed=no; echo control=indeterminate; exit 0 ;;\n\
           esac\n\
           sleep 1\n\
           __sd_i=$((__sd_i + 1))\n\
         done\n\
         echo killed=no\n\
         echo control=indeterminate\n",
        collector = collector,
        wait_secs = grace.saturating_add(15).min(3615),
    ))
}

/// Returns whether `name` is a portable environment variable name.
///
/// Portable means what POSIX calls a name: an initial letter or underscore
/// followed by letters, digits and underscores. Anything else is rejected
/// rather than escaped, because there is no correct way to `export` it.
pub(crate) fn is_portable_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Errors produced while rendering a script.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RenderError {
    /// The argv array was empty, so there is no command to run.
    ///
    /// The caller passed no command. Nothing was sent to any host.
    #[error("cannot render a script with an empty argv array")]
    EmptyArgv,
    /// An environment variable name is not a portable POSIX name.
    ///
    /// Fix the manifest or the `--env` flag; the name cannot be escaped into
    /// something `export` accepts.
    #[error("environment variable name {name:?} is not a portable POSIX name")]
    InvalidEnvName {
        /// The offending name.
        name: String,
    },
    /// An environment value contains a NUL byte.
    ///
    /// Process environments use NUL as the entry terminator, so there is no
    /// representation that preserves this value after decoding on the target.
    #[error("environment variable {name:?} contains NUL and cannot be exported")]
    InvalidEnvValue {
        /// The offending variable name. The value is never included in errors.
        name: String,
    },
    /// An argument, the script body or the working directory contains a NUL
    /// byte.
    ///
    /// The target decodes the script in a command substitution, which drops
    /// NUL, so the command would run with different text than it was given.
    #[error("the command contains a NUL byte, which the target shell would silently drop")]
    ContainsNul,
    /// The rendered script does not fit in one command-line argument.
    ///
    /// [`body_refusal`] measures the body, which is what a caller writes; this
    /// measures what is actually sent, which is the body plus the prologue, the
    /// working directory, the environment and the argv. A body just under the
    /// ceiling with a large `--env` beside it used to pass that check and then
    /// fail on the target as an opaque `E2BIG` from the operating system.
    #[error(
        "the rendered script encodes to {bytes} bytes and the most one command-line argument \
         carries is {ceiling} — the wire carries the whole script inside one. Move it with a \
         `sync` profile and `run` it from where it lands"
    )]
    ScriptTooLarge {
        /// How long the base64 encoding of the rendered script is.
        bytes: usize,
        /// The ceiling it passed.
        ceiling: usize,
    },
}

/// How a rendered script is packaged for the SSH `exec` request.
///
/// The resulting command string is what the *login shell* on the target parses,
/// so it is built to be parsed identically by every shell rather than to be
/// correct under POSIX rules that fish and tcsh do not follow.
///
/// The delivery deliberately does not use `… | sh`. That form would hand the
/// script to the shell on file descriptor 0, and fd 0 is spoken for: it is the
/// SSH channel, which carries the environment payload including any secrets.
/// Passing the encoded script through the environment instead leaves
/// stdin free for its real job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireCommand {
    /// The command that decodes base64 on the target, as an argv array.
    ///
    /// Defaults to `base64 -d`. It is configurable because the spelling is not
    /// universal — capability probing is what settles it per host, the
    /// same way it settles `sha256sum` against `shasum -a 256`.
    pub decoder: Vec<String>,
}

impl Default for WireCommand {
    fn default() -> Self {
        Self {
            decoder: vec!["base64".to_owned(), "-d".to_owned()],
        }
    }
}

impl WireCommand {
    /// Encodes a rendered script into the string to hand to SSH `exec`.
    #[must_use]
    pub fn render(&self, script: &str) -> String {
        let encoded = general_purpose::STANDARD.encode(script.as_bytes());
        // Checked before it is spliced, because the result is wrapped in single
        // quotes and a decoder containing one would close them — the exact
        // failure this module exists to make impossible, in the one place where
        // this module still assembles a command line itself. The decoder comes
        // from the capability probe (`base64 -d`, or `-D` on an older BSD
        // userland), so a value that is not a bare word means the probe's
        // answer was corrupted in transit; falling back to the portable
        // spelling then fails on the target with a plain message from `base64`
        // rather than running something nobody wrote.
        let usable = !self.decoder.is_empty() && self.decoder.iter().all(|word| is_bare_word(word));
        let decoder = if usable {
            self.decoder.join(" ")
        } else {
            Self::default().decoder.join(" ")
        };
        let run = DECODE_AND_RUN.replace("base64 -d", &decoder);
        format!("env {SCRIPT_ENV_VAR}={encoded} sh -c '{run}'")
    }

    /// Encodes a [`Script`] in one step.
    ///
    /// # Errors
    ///
    /// Propagates any [`RenderError`] from [`Script::render`].
    pub fn render_script(&self, script: &Script) -> Result<String, RenderError> {
        let source = script.render_with(&self.decoder)?;
        // Measured after rendering, because the ceiling is a property of what
        // the wire carries and not of what the caller wrote. Encoded length is
        // exact rather than estimated: base64 is four characters per three
        // bytes, padded up.
        let encoded_len = source.len().div_ceil(3) * 4;
        if encoded_len > WIRE_ARG_CEILING {
            return Err(RenderError::ScriptTooLarge {
                bytes: encoded_len,
                ceiling: WIRE_ARG_CEILING,
            });
        }
        Ok(self.render(&source))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "render_tests.rs"]
mod tests;
