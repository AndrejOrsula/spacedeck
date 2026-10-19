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

use base64::Engine as _;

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
impl std::fmt::Debug for Script {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
            let encoded = base64::engine::general_purpose::STANDARD.encode(value.as_bytes());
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
        crate::job::LIFECYCLE_EVENT_SCHEMA,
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
    let schema = crate::job::LIFECYCLE_EVENT_SCHEMA;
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
        let encoded = base64::engine::general_purpose::STANDARD.encode(script.as_bytes());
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
mod tests {
    use std::process::Command;

    use super::*;

    /// A `{:?}` in a log or a panic message must not carry what the design keeps
    /// off every argv: secret values, the launch's stdin, a job's environment.
    #[test]
    fn debug_forms_name_secrets_without_their_values() {
        const SECRET: &str = "hunter2-do-not-print";
        let script = Script {
            secret_env: vec![("TOKEN".to_owned(), SECRET.to_owned())],
            argv: vec!["true".to_owned()],
            ..Script::default()
        };
        let launch = crate::launch::Launch {
            script: "true".to_owned(),
            stdin: SECRET.as_bytes().to_vec(),
        };
        let job = crate::manifest::RenderedJob {
            cwd: None,
            command: crate::manifest::RenderedCommand::Argv(vec!["true".to_owned()]),
            env: [("TOKEN".to_owned(), SECRET.to_owned())].into(),
            tag: None,
        };
        for shown in [
            format!("{script:?}"),
            format!("{launch:?}"),
            format!("{job:?}"),
        ] {
            assert!(!shown.contains(SECRET), "{shown}");
            assert!(!shown.contains("hunter2"), "{shown}");
        }
        assert!(format!("{script:?}").contains("TOKEN=<redacted>"));
        assert!(format!("{launch:?}").contains(&format!("stdin_bytes: {}", SECRET.len())));
        assert!(format!("{job:?}").contains("TOKEN"));
    }

    #[test]
    fn a_script_that_would_not_fit_in_one_argument_is_refused_by_name() {
        // `body_refusal` measures the body, which is what a caller writes. What
        // the wire carries is the body plus the prologue, the working directory
        // and every environment assignment — so a body just under the body's
        // ceiling with a large `--env` beside it passed that check and then
        // failed on the target as an opaque `E2BIG`.
        let big = "x".repeat(90 * 1024);
        let script = Script::from_body("true").with_env("BIG", &big);
        let refusal = WireCommand::default().render_script(&script);
        assert!(
            matches!(refusal, Err(RenderError::ScriptTooLarge { .. })),
            "{refusal:?}"
        );

        // A body the caller could have written still renders.
        let ordinary = Script::from_body("true").with_env("SMALL", "x");
        assert!(WireCommand::default().render_script(&ordinary).is_ok());
    }

    #[test]
    fn a_decoder_that_could_close_the_quote_is_not_spliced() {
        // The decoder is the probe's answer, and the probe's answer arrives
        // over the wire. Everything else in this module is quoted or encoded;
        // this was the one string still concatenated into a command line.
        let hostile = WireCommand {
            decoder: vec!["base64".to_owned(), "-d'; id #".to_owned()],
        };
        let command = hostile.render("true");
        assert!(!command.contains("id #"), "{command}");
        // Falls back to the portable spelling rather than to nothing: the
        // target then fails to decode and says so, which is a message about the
        // real problem.
        assert!(command.contains("base64 -d"), "{command}");

        // The spelling an older BSD userland needs is a bare word and survives.
        let bsd = WireCommand {
            decoder: vec!["base64".to_owned(), "-D".to_owned()],
        };
        assert!(bsd.render("true").contains("base64 -D"));
    }

    /// A `secret_env` value reaches the process and appears in no command line.
    ///
    /// The claim, made checkable. `Script::env` is rendered into the script,
    /// the script is base64-encoded into the SSH exec command string, and that
    /// string is the remote process's `/proc/<pid>/cmdline` at mode 0444 — so on
    /// a shared host every other user can read it. These values travel as
    /// channel data instead. The assertion that matters is the second one:
    /// the value is nowhere in the wire command.
    #[test]
    fn a_supervised_payload_keeps_its_own_exit_status_and_its_own_output() {
        // The wrapper must be invisible: same stdout, same stderr, same code.
        // A supervision layer that changed any of the three would have to be
        // opt-in per command, and then the primary verb would still lie by
        // default.
        let tmp = private_tmp("status");
        let token = format!("test{}", std::process::id());
        let script = Script::new(["sh", "-c", "printf out; printf err >&2; exit 7"])
            .supervised(token.clone());
        let source = script.render().unwrap();
        let out = Command::new("sh")
            .arg("-c")
            .arg(&source)
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout), "out", "{out:?}");
        assert_eq!(String::from_utf8_lossy(&out.stderr), "err", "{out:?}");
        assert_eq!(out.status.code(), Some(7));

        // And the file it recorded the group in is gone afterwards: it lives in
        // a temporary directory, one per run, and a fleet that leaves them
        // behind fills `/tmp` a byte at a time.
        let resolved = marker(&tmp, &token, "pg");
        assert!(!resolved.exists(), "{}", resolved.display());
    }

    #[test]
    fn a_supervised_body_keeps_set_e_and_reports_the_body_failure() {
        let tmp = private_tmp("body");
        let token = format!("body{}", std::process::id());
        let script =
            Script::from_body("printf before\nfalse\necho after").supervised(token.clone());
        let source = script.render().unwrap();
        let out = Command::new("sh")
            .arg("-c")
            .arg(&source)
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout), "before", "{out:?}");
        assert_eq!(out.status.code(), Some(1), "{out:?}");
    }

    #[test]
    fn a_supervised_payload_records_events_at_their_named_path() {
        let token = format!(
            "journal{}{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let tmp = private_tmp("journal");
        let events = marker(&tmp, &token, "events");
        let events = sh_quote(events.to_str().unwrap());
        let body = format!(
            "__sd_i=0\nwhile [ ! -s {events} ] && [ \"$__sd_i\" -lt 100 ]; do sleep 0.01; __sd_i=$((__sd_i + 1)); done\ncat {events}"
        );
        let script = Script::from_body(body).supervised(token.clone());
        let out = Command::new("sh")
            .arg("-c")
            .arg(script.render().unwrap())
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains(&format!(
                "\"schema\":\"{}\"",
                crate::job::LIFECYCLE_EVENT_SCHEMA
            )),
            "{stdout}"
        );
        assert!(
            stdout.contains("\"event\":\"controller_ready\""),
            "{stdout}"
        );
        assert!(
            stdout.contains(&format!("\"job_id\":\"{token}\"")),
            "{stdout}"
        );
        assert!(!marker(&tmp, &token, "events").exists());
    }

    #[test]
    fn the_controller_uses_ps_for_group_identity_without_proc() {
        if !Command::new("setsid")
            .arg("--wait")
            .arg("true")
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
        {
            eprintln!("skipping: setsid is not installed");
            return;
        }
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-controller-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let control = root.join("control");
        let ready = root.join("ready");
        let controller = root.join("controller");
        let ack = root.join("ack");
        let done = root.join("done");
        let state = root.join("state");
        let events = root.join("events");
        let marker = root.join("child-finished");
        let quote = |path: &std::path::Path| sh_quote(path.to_str().unwrap());
        let body = controller_script()
            .replace(
                "SD_GROUP=$(sed 's/.*) //' \"/proc/$$/stat\" 2>/dev/null | cut -d' ' -f3)",
                "SD_GROUP=''",
            )
            .replace("if [ -d /proc ]; then", "if false; then");
        let body = format!(
            ": > {}\n(sleep 1; : > {}) &\n{}",
            quote(&done),
            quote(&marker),
            body
        );
        let mut command = Command::new("setsid");
        command
            .args(["sh", "-c", &body, "spacedeck-controller"])
            .args([
                control.to_str().unwrap(),
                "fallback-nonce",
                ready.to_str().unwrap(),
                controller.to_str().unwrap(),
                ack.to_str().unwrap(),
                done.to_str().unwrap(),
                state.to_str().unwrap(),
                events.to_str().unwrap(),
                "fallback-job",
                "0",
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        let status = command.status().unwrap();
        assert!(status.success(), "{status:?}");
        assert!(marker.exists(), "controller left its process group early");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn the_kill_script_stops_a_supervised_payload_and_says_so() {
        // The whole of in one test: start something that would outlive
        // the client, then kill it the way a cancel does — through the token,
        // over a second connection, with nothing but the file to go on.
        let tmp = private_tmp("kill");
        let token = format!("kill{}", std::process::id());
        let script = Script::new(["sh", "-c", "trap ':' TERM; sleep 30"]).supervised(token.clone());
        let source = script.render().unwrap();
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(&source)
            .env("TMPDIR", &tmp)
            .spawn()
            .unwrap();

        // Wait for the payload to record its group. It is a file write inside
        // a shell start-up, so it is quick, but not instant.
        let resolved = marker(&tmp, &token, "pg");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !resolved.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "the supervised payload never recorded its process group"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }

        let kill = kill_script(&token, 1).unwrap();
        let killed = Command::new("sh")
            .arg("-c")
            .arg(&kill)
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert!(
            String::from_utf8_lossy(&killed.stdout).contains("killed=yes"),
            "{killed:?}"
        );

        // The payload is gone, and the wrapper returned rather than hanging:
        // this is the assertion the old behaviour could not make, because the
        // process outlived every client that thought it had cancelled it.
        let status = child.wait().unwrap();
        assert!(!status.success(), "{status:?}");
        assert!(!resolved.exists(), "{}", resolved.display());
    }

    #[test]
    fn a_controller_failure_before_kill_stays_indeterminate() {
        if !Command::new("setsid")
            .arg("--wait")
            .arg("true")
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
        {
            eprintln!("skipping: setsid is not installed");
            return;
        }
        let token = format!("failure{}", std::process::id());
        let root = private_tmp("failure");

        // Stop the controller after it publishes kill_sent, before its KILL
        // syscall. The broker must not turn the resulting natural drain into a
        // false `killed` state.
        let injected = controller_script().replacen(
            "kill -KILL 0 2>/dev/null || :",
            "exit 125\n        kill -KILL 0 2>/dev/null || :",
            1,
        );
        assert_ne!(injected, controller_script());
        let wrapper = supervision_wrapper_with_controller(
            &token,
            "trap 'sleep 2; exit 0' TERM\nsleep 30",
            &injected,
        )
        .unwrap();
        let source = format!("set -e\ntrap - TERM HUP INT QUIT\n{wrapper}");
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(&source)
            .env("TMPDIR", &root)
            .spawn()
            .unwrap();

        let path = |suffix: &str| marker(&root, &token, suffix);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !path("ready").exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "the injected controller never became ready"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let control = path("control");
        let temporary = marker(&root, &token, "control.tmp");
        std::fs::write(
            &temporary,
            format!("SPACDECK_CONTROL_V2\nnonce={token}\nrequest=1\nop=cancel\ngrace=0\n"),
        )
        .unwrap();
        std::fs::rename(&temporary, &control).unwrap();

        while std::fs::read_to_string(path("state"))
            .map_or(true, |state| state != "controller_lost\n")
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the broker confirmed or failed to classify the injected controller loss"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let status = child.wait().unwrap();
        assert_eq!(status.code(), Some(125), "{status:?}");
        assert_eq!(
            std::fs::read_to_string(path("state")).unwrap(),
            "controller_lost\n"
        );
        assert!(
            !std::fs::read_to_string(path("events"))
                .unwrap_or_default()
                .contains("\"event\":\"killed\"")
        );
    }

    #[test]
    fn cancellation_still_reaches_a_descendant_after_the_leader_exits() {
        let tmp = private_tmp("leaderless");
        let token = format!("leaderless{}", std::process::id());
        let script = Script::new(["sh", "-c", "sleep 30 & exit 0"]).supervised(token.clone());
        let source = script.render().unwrap();
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(&source)
            .env("TMPDIR", &tmp)
            .spawn()
            .unwrap();

        let resolved = marker(&tmp, &token, "pg");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !resolved.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "the supervised payload never recorded its process group"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let pgid = std::fs::read_to_string(&resolved).unwrap();
        let pgid = pgid.trim().parse::<u32>().unwrap();
        let done = marker(&tmp, &token, "done");
        while !done.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "the foreground leader never finished"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }

        let kill = kill_script(&token, 1).unwrap();
        let killed = Command::new("sh")
            .arg("-c")
            .arg(&kill)
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert!(
            String::from_utf8_lossy(&killed.stdout).contains("killed=yes"),
            "{killed:?}"
        );
        assert!(child.wait().unwrap().success());
        let group = Command::new("sh")
            .arg("-c")
            .arg(format!("kill -0 -{pgid}"))
            .status()
            .unwrap();
        assert!(!group.success(), "the descendant process group survived");
        assert!(!resolved.exists(), "{}", resolved.display());
    }

    #[test]
    fn the_broker_accepts_its_killed_publication_as_terminal() {
        let source = supervision_wrapper("broker-killed-test", "true").unwrap();
        let snapshot = source
            .find("__sd_state_value=killed")
            .expect("the broker advances its local state snapshot");
        let validation = source
            .find("case \"$__sd_state_value\" in drained|terminated|killed)")
            .expect("the broker validates a terminal state");
        assert!(snapshot < validation, "{source}");
    }

    #[test]
    fn a_token_that_could_end_a_quote_is_refused() {
        assert!(supervision_path("../../etc/passwd").is_none());
        assert!(supervision_path("a\"; rm -rf /; #").is_none());
        assert!(supervision_path("").is_none());
        assert!(supervision_path("abc-123_XYZ").is_some());
    }

    #[test]
    fn the_public_marker_paths_expand_into_the_account_directory() {
        let tmp = private_tmp("expand");
        let token = "expand-token";
        for (path, suffix) in [
            (supervision_path(token), "pg"),
            (supervision_control_path(token), "control"),
            (supervision_controller_path(token), "controller"),
            (supervision_ready_path(token), "ready"),
            (supervision_ack_path(token), "ack"),
            (supervision_done_path(token), "done"),
            (supervision_state_path(token), "state"),
            (supervision_exit_path(token), "exit"),
            (supervision_events_path(token), "events"),
            (supervision_broker_path(token), "broker"),
        ] {
            let out = Command::new("sh")
                .arg("-c")
                .arg(format!("printf %s \"{}\"", path.unwrap()))
                .env("TMPDIR", &tmp)
                .output()
                .unwrap();
            assert_eq!(
                String::from_utf8_lossy(&out.stdout),
                marker(&tmp, token, suffix).to_string_lossy()
            );
        }
    }

    /// A fresh directory for one test to use as `TMPDIR`, removed on drop.
    ///
    /// Every script-running test points `TMPDIR` here so markers never land
    /// in the operator's real temporary directory, and so a refusal test can
    /// shape the per-account directory without racing another test. Removal
    /// lives in `Drop` rather than at the end of each test, so a failing
    /// assertion does not leave a `spacedeck-render-*` directory behind.
    struct PrivateTmp(std::path::PathBuf);

    impl std::ops::Deref for PrivateTmp {
        type Target = std::path::Path;

        fn deref(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl AsRef<std::ffi::OsStr> for PrivateTmp {
        fn as_ref(&self) -> &std::ffi::OsStr {
            self.0.as_os_str()
        }
    }

    impl Drop for PrivateTmp {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt as _;

            // A test may have made the directory unusual on purpose; give it
            // back an ordinary mode so removal is not refused.
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn private_tmp(label: &str) -> PrivateTmp {
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-render-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        // Explicitly private: under the common `umask 002` the directory would
        // be group-writable, which the launch rightly refuses as a parent.
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        PrivateTmp(root)
    }

    /// The effective uid, as the target's `id -u` reports it.
    fn effective_uid() -> String {
        let out = Command::new("id").arg("-u").output().unwrap();
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }

    /// The per-account supervision directory under a test's `TMPDIR`.
    fn account_dir(tmp: &std::path::Path) -> std::path::PathBuf {
        tmp.join(format!("spacedeck-{}", effective_uid()))
    }

    /// Where one supervised-run marker lives under a test's `TMPDIR`.
    fn marker(tmp: &std::path::Path, token: &str, suffix: &str) -> std::path::PathBuf {
        account_dir(tmp).join(format!("spacedeck-run-{token}.{suffix}"))
    }

    fn entries(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .map(|read| {
                read.map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names
    }

    /// The `mktemp` siblings of the canonical account directory under `tmp`.
    fn fallback_dirs(tmp: &std::path::Path) -> Vec<String> {
        let prefix = format!("spacedeck-{}.", effective_uid());
        entries(tmp)
            .into_iter()
            .filter(|name| name.starts_with(&prefix))
            .collect()
    }

    const FALLBACK_MARKERS: [&str; 12] = [
        "pg",
        "control",
        "controller",
        "ready",
        "ack",
        "done",
        "runner_exit",
        "state",
        "exit",
        "events",
        "broker",
        "outer",
    ];

    fn fallback_dir(tmp: &std::path::Path, suffix: &str) -> std::path::PathBuf {
        tmp.join(format!("spacedeck-{}.{}", effective_uid(), suffix))
    }

    fn dead_pid() -> String {
        let mut child = Command::new("sh").args(["-c", "exit 0"]).spawn().unwrap();
        let pid = child.id();
        assert!(child.wait().unwrap().success());
        pid.to_string()
    }

    fn process_alive(pid: &str) -> bool {
        Command::new("sh")
            .arg("-c")
            .arg(format!("kill -0 {pid}"))
            .status()
            .is_ok_and(|status| status.success())
    }

    fn write_terminal_fallback(
        tmp: &std::path::Path,
        suffix: &str,
        token: &str,
        state: &str,
    ) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = fallback_dir(tmp, suffix);
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        for marker_suffix in FALLBACK_MARKERS {
            let value = match marker_suffix {
                "pg" | "broker" | "controller" | "outer" => format!("{}\n", dead_pid()),
                "ready" => "ready\n".to_owned(),
                "state" => format!("{state}\n"),
                "exit" => "0\n".to_owned(),
                _ => String::new(),
            };
            std::fs::write(
                dir.join(format!("spacedeck-run-{token}.{marker_suffix}")),
                value,
            )
            .unwrap();
        }
        dir
    }

    fn run_fallback_collector(tmp: &std::path::Path) -> std::process::Output {
        let source = format!(
            "set -e\n{SUPERVISION_DIRECTORY_PROOF}{}__sd_collect_fallbacks\n",
            supervision_fallback_collector()
        );
        Command::new("sh")
            .arg("-c")
            .arg(source)
            .env("TMPDIR", tmp)
            .output()
            .unwrap()
    }

    #[test]
    fn supervised_markers_live_in_a_private_per_account_directory() {
        // The shared temporary directory is where another account can
        // create files. Every marker belongs one level down, in a directory
        // only this account can write.
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = private_tmp("layout");
        let token = "layout-token";
        // The controller publishes `ready` in the background while the payload
        // starts, so the payload waits for it (bounded) before listing, or the
        // listing races the controller under a loaded test run.
        let script = Script::from_body(format!(
            "i=0; while [ ! -f \"$TMPDIR/spacedeck-$(id -u)/spacedeck-run-{token}.ready\" ] && [ \"$i\" -lt 200 ]; do sleep 0.05; i=$((i + 1)); done\n\
             ls -a \"$TMPDIR\"\necho ---\nls -a \"$TMPDIR/spacedeck-$(id -u)\""
        ))
        .supervised(token);
        let out = Command::new("sh")
            .arg("-c")
            .arg(script.render().unwrap())
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let (shared, private) = stdout.split_once("---\n").unwrap();
        assert!(!shared.contains("spacedeck-run-"), "{stdout}");
        assert!(
            private.contains(&format!("spacedeck-run-{token}.pg")),
            "{stdout}"
        );
        assert!(
            private.contains(&format!("spacedeck-run-{token}.ready")),
            "{stdout}"
        );

        let dir = account_dir(&tmp);
        let metadata = std::fs::symlink_metadata(&dir).unwrap();
        assert!(metadata.is_dir(), "{metadata:?}");
        assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
        // The run cleaned up its own markers and left the reusable directory.
        assert!(entries(&dir).is_empty(), "{:?}", entries(&dir));
        assert!(
            entries(&tmp)
                .iter()
                .all(|name| !name.starts_with("spacedeck-run-")),
            "{:?}",
            entries(&tmp)
        );
        // A usable canonical directory never costs a `mktemp` sibling.
        assert!(fallback_dirs(&tmp).is_empty(), "{:?}", entries(&tmp));
    }

    /// Runs a supervised script that would create `ran` under `tmp` and print
    /// the directory its markers live in, returning its output.
    fn run_supervised_marker_payload(tmp: &std::path::Path, token: &str) -> std::process::Output {
        let ran = sh_quote(tmp.join("ran").to_str().unwrap());
        let script = Script::from_body(format!(
            ": > {ran}\ndirname \"$(ls -d \"$TMPDIR\"/spacedeck-$(id -u)*/spacedeck-run-{token}.pg)\""
        ))
        .supervised(token);
        Command::new("sh")
            .arg("-c")
            .arg(script.render().unwrap())
            .env("TMPDIR", tmp)
            .output()
            .unwrap()
    }

    fn assert_supervision_refused(
        tmp: &std::path::Path,
        out: &std::process::Output,
        token: &str,
        reason: &str,
    ) {
        assert_eq!(out.status.code(), Some(125), "{out:?}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            format!("control=unsupported token={token} reason={reason}\n"),
            "{out:?}"
        );
        assert!(!tmp.join("ran").exists(), "the payload ran unsupervised");
    }

    /// Asserts that a supervised run went ahead in a fresh `mktemp` sibling of
    /// an unusable canonical directory, and that the sibling is gone again.
    fn assert_supervised_in_a_fallback_directory(
        tmp: &std::path::Path,
        out: &std::process::Output,
    ) {
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        assert!(tmp.join("ran").exists(), "the payload never ran");
        let used = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        let prefix = format!("{}.", account_dir(tmp).display());
        assert!(
            used.starts_with(&prefix) && used.len() == prefix.len() + 8,
            "the markers were not in a mktemp sibling: {out:?}"
        );
        assert!(fallback_dirs(tmp).is_empty(), "{:?}", entries(tmp));
    }

    #[test]
    fn a_symlinked_account_directory_is_bypassed_not_written_into() {
        // Another account can create `spacedeck-<uid>` in a sticky
        // `/tmp`, and the victim cannot remove it. Refusing there used to
        // stop every supervised run the victim started; now the launch never
        // writes into it and supervises from a private `mktemp` sibling.
        let tmp = private_tmp("symlinked");
        let elsewhere = tmp.join("elsewhere");
        std::fs::create_dir(&elsewhere).unwrap();
        std::os::unix::fs::symlink(&elsewhere, account_dir(&tmp)).unwrap();

        let out = run_supervised_marker_payload(&tmp, "symlinked-token");
        assert_supervised_in_a_fallback_directory(&tmp, &out);
        assert!(entries(&elsewhere).is_empty(), "{:?}", entries(&elsewhere));
        assert!(
            std::fs::symlink_metadata(account_dir(&tmp))
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[test]
    fn a_group_or_other_writable_account_directory_is_bypassed_not_repaired() {
        // Bypassed rather than repaired: a loose directory may already hold
        // entries someone else placed, and `chmod` cannot remove those.
        use std::os::unix::fs::PermissionsExt as _;

        for mode in [0o720, 0o702, 0o777] {
            let tmp = private_tmp("loose");
            let dir = account_dir(&tmp);
            std::fs::create_dir(&dir).unwrap();
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode)).unwrap();

            let out = run_supervised_marker_payload(&tmp, "loose-token");
            assert_supervised_in_a_fallback_directory(&tmp, &out);
            assert!(entries(&dir).is_empty(), "{mode:o}: {:?}", entries(&dir));
            let kept = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
            assert_eq!(kept, mode, "the launch changed the directory mode");
        }
    }

    #[test]
    fn a_world_writable_parent_without_the_sticky_bit_refuses_supervision() {
        // Anyone may rename or replace entries in such a directory, so no
        // child of it — canonical or `mktemp` — can be proved to stay private.
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = private_tmp("unsafe-parent");
        std::fs::set_permissions(&*tmp, std::fs::Permissions::from_mode(0o777)).unwrap();
        let out = run_supervised_marker_payload(&tmp, "unsafe-parent-token");
        assert_supervision_refused(
            &tmp,
            &out,
            "unsafe-parent-token",
            &format!("unsafe_parent path={}", tmp.display()),
        );
        assert!(
            entries(&tmp)
                .iter()
                .all(|name| !name.starts_with("spacedeck-")),
            "{:?}",
            entries(&tmp)
        );

        // The sticky bit is what makes the shared `/tmp` usable at all.
        std::fs::set_permissions(&*tmp, std::fs::Permissions::from_mode(0o1777)).unwrap();
        let out = run_supervised_marker_payload(&tmp, "sticky-parent-token");
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            account_dir(&tmp).display().to_string()
        );
    }

    #[test]
    fn a_group_writable_parent_without_the_sticky_bit_is_accepted() {
        // User private groups make a `TMPDIR` created under `umask 002` mode
        // 0775 with the account as its group's only member; refusing it would
        // refuse every run for that account. Other-writable without the
        // sticky bit stays refused.
        use std::os::unix::fs::PermissionsExt as _;

        for mode in [0o707, 0o777] {
            let tmp = private_tmp(&format!("group-parent-{mode:o}"));
            std::fs::set_permissions(&*tmp, std::fs::Permissions::from_mode(mode)).unwrap();
            let out = run_supervised_marker_payload(&tmp, "group-parent-token");
            assert_supervision_refused(
                &tmp,
                &out,
                "group-parent-token",
                &format!("unsafe_parent path={}", tmp.display()),
            );
            assert!(
                entries(&tmp)
                    .iter()
                    .all(|name| !name.starts_with("spacedeck-")),
                "mode {mode:o}: {:?}",
                entries(&tmp)
            );
        }

        // Sticky, group-writable only, or private: accepted.
        for mode in [0o1777, 0o1775, 0o770, 0o775, 0o700] {
            let tmp = private_tmp(&format!("safe-parent-{mode:o}"));
            std::fs::set_permissions(&*tmp, std::fs::Permissions::from_mode(mode)).unwrap();
            let out = run_supervised_marker_payload(&tmp, "safe-parent-token");
            assert_eq!(out.status.code(), Some(0), "mode {mode:o}: {out:?}");
            assert_eq!(
                String::from_utf8_lossy(&out.stdout).trim(),
                account_dir(&tmp).display().to_string(),
                "mode {mode:o}"
            );
        }
    }

    #[test]
    fn a_pre_existing_marker_refuses_with_a_reason() {
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = private_tmp("marker-exists");
        let token = "marker-exists-token";
        let dir = account_dir(&tmp);
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(marker(&tmp, token, "events"), "").unwrap();

        let out = run_supervised_marker_payload(&tmp, token);
        assert_supervision_refused(&tmp, &out, token, "marker_exists");
        assert_eq!(entries(&dir), vec![format!("spacedeck-run-{token}.events")]);
    }

    #[test]
    fn a_host_without_setsid_refuses_with_a_reason_before_any_directory() {
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = private_tmp("no-setsid");
        let bin = tmp.join("bin");
        std::fs::create_dir(&bin).unwrap();
        // Only what runs before the `setsid` check; `sh` is started by path.
        for tool in ["id", "ls"] {
            let found = Command::new("sh")
                .args(["-c", &format!("command -v {tool}")])
                .output()
                .unwrap();
            let found = String::from_utf8(found.stdout).unwrap();
            std::os::unix::fs::symlink(found.trim(), bin.join(tool)).unwrap();
        }
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        let ran = sh_quote(tmp.join("ran").to_str().unwrap());
        let script = Script::from_body(format!(": > {ran}")).supervised("no-setsid-token");
        let out = Command::new("/bin/sh")
            .arg("-c")
            .arg(script.render().unwrap())
            .env("TMPDIR", &tmp)
            .env("PATH", &bin)
            .output()
            .unwrap();
        assert_supervision_refused(&tmp, &out, "no-setsid-token", "no_setsid");
        assert!(
            entries(&tmp)
                .iter()
                .all(|name| !name.starts_with("spacedeck-")),
            "{:?}",
            entries(&tmp)
        );
    }

    #[test]
    fn a_host_without_a_usable_id_refuses_supervision() {
        let tmp = private_tmp("no-id");
        let bin = tmp.join("bin");
        std::fs::create_dir(&bin).unwrap();
        let id = bin.join("id");
        crate::test_exec::install_executable(&id, "#!/bin/sh\nexit 1\n");
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let ran = sh_quote(tmp.join("ran").to_str().unwrap());
        let script = Script::from_body(format!(": > {ran}")).supervised("no-id-token");
        let out = Command::new("sh")
            .arg("-c")
            .arg(script.render().unwrap())
            .env("TMPDIR", &tmp)
            .env("PATH", path)
            .output()
            .unwrap();
        assert_supervision_refused(&tmp, &out, "no-id-token", "no_uid");
        assert!(
            entries(&tmp)
                .iter()
                .all(|name| !name.starts_with("spacedeck-")),
            "{:?}",
            entries(&tmp)
        );
    }

    #[test]
    fn a_symlinked_control_file_is_blocked_and_the_run_completes() {
        let tmp = private_tmp("control-link");
        let token = "control-link-token";
        let target = tmp.join("target");
        std::fs::write(
            &target,
            format!("SPACDECK_CONTROL_V2\nnonce={token}\nrequest=1\nop=cancel\ngrace=0\n"),
        )
        .unwrap();
        let target_word = sh_quote(target.to_str().unwrap());
        let body = format!(
            "__sd_d=\"$TMPDIR/spacedeck-$(id -u)\"\n\
             ln -s {target_word} \"$__sd_d/spacedeck-run-{token}.control\"\n\
             __sd_i=0\n\
             while ! grep -q control_blocked \"$__sd_d/spacedeck-run-{token}.events\" 2>/dev/null && [ \"$__sd_i\" -lt 500 ]; do sleep 0.02; __sd_i=$((__sd_i + 1)); done\n\
             grep -c control_blocked \"$__sd_d/spacedeck-run-{token}.events\"\n\
             [ -L \"$__sd_d/spacedeck-run-{token}.control\" ] && echo link-kept || echo link-removed\n\
             echo finished"
        );
        let script = Script::from_body(body).supervised(token);
        let out = Command::new("sh")
            .arg("-c")
            .arg(script.render().unwrap())
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(stdout.starts_with("1\n"), "{stdout}");
        assert!(stdout.contains("link-removed\n"), "{stdout}");
        assert!(stdout.ends_with("finished\n"), "{stdout}");
        // The frame behind the link was neither acted on nor removed.
        assert!(target.exists());
    }

    /// Plants, under `tmp`, the directories another account could create for
    /// `token`: a canonical directory that is a symlink, and `mktemp`-shaped
    /// siblings — one a symlink, one mode 0777 — each holding a ready marker.
    ///
    /// Returns the directories a cancel frame must never be written into.
    fn plant_hostile_candidates(tmp: &std::path::Path, token: &str) -> Vec<std::path::PathBuf> {
        use std::os::unix::fs::PermissionsExt as _;

        let ready = format!("spacedeck-run-{token}.ready");
        let linked = tmp.join("elsewhere");
        std::fs::create_dir(&linked).unwrap();
        std::fs::write(linked.join(&ready), "ready\n").unwrap();
        std::os::unix::fs::symlink(&linked, account_dir(tmp)).unwrap();
        let evil_link = tmp.join(format!("spacedeck-{}.evil", effective_uid()));
        std::os::unix::fs::symlink(&linked, &evil_link).unwrap();
        let loose = tmp.join(format!("spacedeck-{}.loose", effective_uid()));
        std::fs::create_dir(&loose).unwrap();
        std::fs::write(loose.join(&ready), "ready\n").unwrap();
        std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o777)).unwrap();
        vec![linked, loose]
    }

    #[test]
    fn the_kill_script_never_writes_into_a_directory_that_fails_the_proof() {
        let tmp = private_tmp("kill-link");
        let token = "kill-link-token";
        let planted = plant_hostile_candidates(&tmp, token);

        let kill = kill_script(token, 1).unwrap();
        let out = Command::new("sh")
            .arg("-c")
            .arg(&kill)
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        // Markers for this token exist only where the proof fails, so the
        // answer is the refusal — after the ordinary wait for a real run.
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            "killed=no\ncontrol=unsupported\n",
            "{out:?}"
        );
        for dir in planted {
            assert_eq!(
                entries(&dir),
                vec![format!("spacedeck-run-{token}.ready")],
                "{}",
                dir.display()
            );
        }
    }

    #[test]
    fn the_kill_script_cancels_a_run_that_used_the_fallback_directory() {
        let tmp = private_tmp("kill-fallback");
        let token = format!("killfallback{}", std::process::id());
        let planted = plant_hostile_candidates(&tmp, &token);
        let script = Script::new(["sh", "-c", "trap ':' TERM; sleep 30"]).supervised(token.clone());
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(script.render().unwrap())
            .env("TMPDIR", &tmp)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();

        let prefix = format!("spacedeck-{}.", effective_uid());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let fallback = loop {
            let found = entries(&tmp).into_iter().find(|name| {
                name.starts_with(&prefix)
                    && name.len() == prefix.len() + 8
                    && tmp
                        .join(name)
                        .join(format!("spacedeck-run-{token}.ready"))
                        .exists()
            });
            if let Some(name) = found {
                break tmp.join(name);
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the supervised payload never became ready in a fallback directory: {:?}",
                entries(&tmp)
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        };

        let kill = kill_script(&token, 1).unwrap();
        let killed = Command::new("sh")
            .arg("-c")
            .arg(&kill)
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&killed.stdout),
            "killed=yes\n",
            "{killed:?}"
        );
        let status = child.wait().unwrap();
        assert!(!status.success(), "{status:?}");
        assert!(!fallback.exists(), "the fallback directory was left behind");
        for dir in planted {
            assert_eq!(
                entries(&dir),
                vec![format!("spacedeck-run-{token}.ready")],
                "{}",
                dir.display()
            );
        }
    }

    #[test]
    fn later_supervised_contact_collects_a_fallback_after_outer_shell_death() {
        let tmp = private_tmp("fallback-later-contact");
        let elsewhere = tmp.join("canonical-target");
        std::fs::create_dir(&elsewhere).unwrap();
        std::os::unix::fs::symlink(&elsewhere, account_dir(&tmp)).unwrap();

        let token = format!("orphan{}", std::process::id());
        let source = Script::new(["sh", "-c", "sleep 1"]) // broker remains after this shell dies
            .supervised(token.clone())
            .render()
            .unwrap();
        let mut outer = Command::new("sh")
            .arg("-c")
            .arg(source)
            .env("TMPDIR", &tmp)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();

        let prefix = format!("spacedeck-{}.", effective_uid());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let fallback = loop {
            let found = entries(&tmp).into_iter().find(|name| {
                name.starts_with(&prefix)
                    && name.len() == prefix.len() + 8
                    && tmp
                        .join(name)
                        .join(format!("spacedeck-run-{token}.ready"))
                        .exists()
            });
            if let Some(name) = found {
                break tmp.join(name);
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the supervised payload never became ready in a fallback directory: {:?}",
                entries(&tmp)
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        };

        // This is the launch shell itself. Its broker and payload sessions are
        // separate setsid children and must finish without its wait loop.
        let _ = outer.kill();
        let _ = outer.wait();

        let broker_path = fallback.join(format!("spacedeck-run-{token}.broker"));
        while !fallback
            .join(format!("spacedeck-run-{token}.exit"))
            .exists()
            || std::fs::read_to_string(&broker_path)
                .ok()
                .is_some_and(|pid| process_alive(pid.trim()))
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the detached broker did not publish finite terminal evidence: {:?}",
                entries(&fallback)
            );
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        assert!(
            fallback.exists(),
            "the dead outer shell cleaned the fallback"
        );

        let later = Script::new(["true"])
            .supervised(format!("later{}", std::process::id()))
            .render()
            .unwrap();
        let contacted = Command::new("sh")
            .arg("-c")
            .arg(later)
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert!(
            contacted.status.success(),
            "{}",
            String::from_utf8_lossy(&contacted.stderr)
        );
        assert!(
            !fallback.exists(),
            "later contact retained a completed fallback: {:?}",
            entries(&fallback)
        );
        assert!(
            std::fs::symlink_metadata(account_dir(&tmp))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(fallback_dirs(&tmp).is_empty(), "{:?}", entries(&tmp));
    }

    #[test]
    fn fallback_collection_retains_a_concurrent_live_sibling() {
        let tmp = private_tmp("fallback-live");
        let elsewhere = tmp.join("canonical-target");
        std::fs::create_dir(&elsewhere).unwrap();
        std::os::unix::fs::symlink(&elsewhere, account_dir(&tmp)).unwrap();

        let token = format!("live{}", std::process::id());
        let source = Script::new(["sh", "-c", "sleep 30"])
            .supervised(token.clone())
            .render()
            .unwrap();
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(source)
            .env("TMPDIR", &tmp)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let prefix = format!("spacedeck-{}.", effective_uid());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let fallback = loop {
            let found = entries(&tmp).into_iter().find(|name| {
                name.starts_with(&prefix)
                    && name.len() == prefix.len() + 8
                    && tmp
                        .join(name)
                        .join(format!("spacedeck-run-{token}.ready"))
                        .exists()
            });
            if let Some(name) = found {
                break tmp.join(name);
            }
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(std::time::Duration::from_millis(20));
        };

        let collected = run_fallback_collector(&tmp);
        assert!(collected.status.success(), "{collected:?}");
        assert!(fallback.exists(), "collector removed a live sibling");

        let kill = Command::new("sh")
            .arg("-c")
            .arg(kill_script(&token, 1).unwrap())
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert!(
            String::from_utf8_lossy(&kill.stdout).contains("killed=yes"),
            "{kill:?}"
        );
        assert!(!child.wait().unwrap().success());
        assert!(!fallback.exists());
    }

    #[test]
    fn fallback_collection_retains_malformed_symlink_loose_and_foreign_candidates() {
        use std::io::Write as _;
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = private_tmp("fallback-hostile");
        let malformed = write_terminal_fallback(&tmp, "11111111", "malformed", "drained\njunk");

        // Fallbacks produced before the outer-PID marker was introduced have
        // no positive proof that their original wrapper is gone.
        let legacy = write_terminal_fallback(&tmp, "00000000", "legacy", "drained");
        std::fs::remove_file(legacy.join("spacedeck-run-legacy.outer")).unwrap();

        let trailing = write_terminal_fallback(&tmp, "99999999", "trailing", "drained");
        let broker = trailing.join("spacedeck-run-trailing.broker");
        std::fs::OpenOptions::new()
            .append(true)
            .open(broker)
            .unwrap()
            .write_all(b"trailing")
            .unwrap();

        let full_buffer = write_terminal_fallback(&tmp, "88888888", "full-buffer", "drained");
        std::fs::write(
            full_buffer.join("spacedeck-run-full-buffer.broker"),
            format!("{}\n", "7".repeat(34)),
        )
        .unwrap();
        std::fs::write(
            full_buffer.join("spacedeck-run-full-buffer.exit"),
            format!("{}\n", "8".repeat(34)),
        )
        .unwrap();

        let symlinked = write_terminal_fallback(&tmp, "22222222", "symlinked", "drained");
        let state_target = tmp.join("state-target");
        std::fs::write(&state_target, "drained\n").unwrap();
        std::fs::remove_file(symlinked.join("spacedeck-run-symlinked.state")).unwrap();
        std::os::unix::fs::symlink(
            &state_target,
            symlinked.join("spacedeck-run-symlinked.state"),
        )
        .unwrap();

        let loose = write_terminal_fallback(&tmp, "33333333", "loose", "drained");
        std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o777)).unwrap();

        let foreign = write_terminal_fallback(&tmp, "44444444", "foreign", "drained");
        let nobody = Command::new("id")
            .args(["-u", "nobody"])
            .output()
            .ok()
            .filter(|output| output.status.success())
            .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned());
        let foreign_owned = nobody
            .as_deref()
            .filter(|uid| *uid != effective_uid())
            .is_some_and(|uid| {
                Command::new("chown")
                    .args([uid, foreign.to_str().unwrap()])
                    .status()
                    .is_ok_and(|status| status.success())
            });

        let collected = run_fallback_collector(&tmp);
        assert!(collected.status.success(), "{collected:?}");
        assert!(malformed.exists());
        assert!(legacy.exists());
        assert!(trailing.exists());
        assert!(full_buffer.exists());
        assert!(symlinked.exists());
        assert!(loose.exists());
        assert!(!foreign_owned || foreign.exists());
    }

    /// Runs the pair probe over `(first_id, first_ok, second_id, second_ok)`
    /// and returns `first second`; an invalid side keeps `kept`.
    fn pair_probe(args: [&str; 4], path: Option<&std::path::Path>) -> String {
        let mut source = String::from(
            "A=kept; A_ID=$1; A_OK=$2; B=kept; B_ID=$3; B_OK=$4\n\
             case \"$A_ID\" in self) A_ID=$(ps -o pgid= -p $$ | tr -d ' ') ;; gone) true & A_ID=$!; wait ;; esac\n\
             case \"$B_ID\" in self) B_ID=$(ps -o pgid= -p $$ | tr -d ' ') ;; gone) true & B_ID=$!; wait ;; esac\n",
        );
        append_process_group_pair_probe(
            &mut source,
            ("A", "A_ID", "A_OK"),
            ("B", "B_ID", "B_OK"),
            "",
        );
        source.push_str("printf '%s %s\\n' \"$A\" \"$B\"\n");
        let mut command = Command::new("sh");
        command.arg("-c").arg(source).arg("sh").args(args);
        if let Some(bin) = path {
            command.env(
                "PATH",
                format!(
                    "{}:{}",
                    bin.display(),
                    std::env::var("PATH").unwrap_or_default()
                ),
            );
        }
        let out = command.output().unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }

    // The poll probes a job's group and its supervisor in one interpreter.
    // Each valid side gets the single-probe vocabulary, in order; an invalid
    // side keeps what validation said; and an answer that is not exactly one
    // pair is no evidence for either side.
    #[test]
    fn the_pair_probe_answers_each_valid_group_and_only_those() {
        assert_eq!(
            pair_probe(["self", "yes", "gone", "yes"], None),
            "alive absent"
        );
        assert_eq!(
            pair_probe(["gone", "yes", "self", "yes"], None),
            "absent alive"
        );
        assert_eq!(pair_probe(["self", "yes", "", "no"], None), "alive kept");
        assert_eq!(pair_probe(["", "no", "gone", "yes"], None), "kept absent");
        assert_eq!(pair_probe(["", "no", "", "no"], None), "kept kept");

        let tmp = private_tmp("pair-probe-answers");
        let bin = tmp.join("bin");
        std::fs::create_dir(&bin).unwrap();
        let python = bin.join("python3");
        for (answer, expected) in [
            ("exit 127", "unknown unknown"),
            ("echo alive", "unknown unknown"),
            ("echo alive,alive,alive", "unknown unknown"),
            ("echo 'alive,alive x'", "unknown unknown"),
            ("echo alive,dead", "alive unknown"),
            ("echo -,absent", "unknown absent"),
        ] {
            crate::test_exec::install_executable(&python, format!("#!/bin/sh\n{answer}\n"));
            assert_eq!(
                pair_probe(["1", "yes", "2", "yes"], Some(&bin)),
                expected,
                "python3 answering {answer:?}"
            );
        }
        // A stub answering for a side that was not asked about changes nothing.
        crate::test_exec::install_executable(&python, "#!/bin/sh\necho alive,alive\n");
        assert_eq!(pair_probe(["1", "yes", "", "no"], Some(&bin)), "alive kept");
    }

    #[test]
    fn fallback_collection_retains_when_python_is_unavailable() {
        let tmp = private_tmp("fallback-no-python");
        let fallback = write_terminal_fallback(&tmp, "55555555", "no-python", "drained");
        let bin = tmp.join("bin");
        std::fs::create_dir(&bin).unwrap();
        let python = bin.join("python3");
        crate::test_exec::install_executable(&python, "#!/bin/sh\nexit 127\n");
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let source = format!(
            "set -e\n{SUPERVISION_DIRECTORY_PROOF}{}__sd_collect_fallbacks\n",
            supervision_fallback_collector()
        );
        let collected = Command::new("sh")
            .arg("-c")
            .arg(source)
            .env("TMPDIR", &tmp)
            .env("PATH", path)
            .output()
            .unwrap();
        assert!(collected.status.success(), "{collected:?}");
        assert!(fallback.exists(), "missing python was treated as absence");
    }

    #[test]
    fn a_stdin_environment_value_arrives_and_is_in_no_command_line() {
        use std::io::Write as _;

        const SECRET: &str = "hunter2 with a space and a 'quote'";
        let script =
            Script::new(["sh", "-c", "printf %s \"$TOKEN\""]).with_secret_env("TOKEN", SECRET);

        let wire = WireCommand::default();
        let command = wire.render_script(&script).unwrap();
        assert!(
            !command.contains("hunter2"),
            "the value must not be in the exec command string: {command}"
        );
        // Split on the variable's own name rather than on the first `=`: base64
        // padding is `=`, so the naive split cut the encoding in half as soon
        // as the script's length made it pad.
        let encoded = command
            .split_once(&format!("{SCRIPT_ENV_VAR}="))
            .expect("the command carries the encoded script")
            .1
            .split(' ')
            .next()
            .unwrap();
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .unwrap();
        let source = String::from_utf8(decoded).unwrap();
        assert!(
            !source.contains("hunter2"),
            "nor in the script it decodes to: {source}"
        );

        let payload = script.stdin_payload().unwrap().expect("there is a payload");
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(&source)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(&payload).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout), SECRET);
    }

    #[test]
    fn a_stdin_environment_value_preserves_trailing_newlines() {
        use std::io::Write as _;

        const SECRET: &str = "first line\nsecond line\n\n";
        let script =
            Script::new(["sh", "-c", "printf %s \"$TOKEN\""]).with_secret_env("TOKEN", SECRET);
        let source = script.render().unwrap();
        let payload = script.stdin_payload().unwrap().unwrap();
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(&source)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(&payload).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout), SECRET);
    }

    #[test]
    fn a_nul_secret_value_is_refused_before_render_or_transport() {
        let script = Script::new(["true"]).with_secret_env("TOKEN", "before\0after");
        assert!(matches!(
            script.render(),
            Err(RenderError::InvalidEnvValue { ref name }) if name == "TOKEN"
        ));
        assert!(matches!(
            script.stdin_payload(),
            Err(RenderError::InvalidEnvValue { ref name }) if name == "TOKEN"
        ));
    }

    #[test]
    fn a_nul_in_the_command_is_refused_rather_than_dropped_on_the_target() {
        // The target decodes the script in a command substitution, and dash
        // drops NUL there without a word: `a<NUL>b` ran as `ab`.
        assert_eq!(
            Script::new(["printf", "a\0b"]).render(),
            Err(RenderError::ContainsNul)
        );
        assert_eq!(
            Script::from_body("printf 'a\0b'").render(),
            Err(RenderError::ContainsNul)
        );
        assert!(matches!(
            Script::new(["true"]).with_env("PLAIN", "a\0b").render(),
            Err(RenderError::InvalidEnvValue { ref name }) if name == "PLAIN"
        ));
        assert!(Script::new(["printf", "a b"]).render().is_ok());
    }

    /// A truncated environment block stops the payload instead of running it.
    #[test]
    fn a_payload_whose_environment_block_ends_early_does_not_run() {
        // The write that carries this block used to have its error discarded
        // client-side, so a partial send reached the target as a clean EOF: the
        // read loop ended, the payload ran with some or none of its secrets,
        // and the exit status said everything was fine. Failing closed here is
        // the other half of that repair — the target refuses whatever the wire
        // did.
        use std::io::Write as _;

        let script = Script::new(["sh", "-c", "printf ran"]).with_secret_env("TOKEN", "hunter2");
        let source = Script::render(&script).unwrap();

        let mut child = Command::new("sh")
            .arg("-c")
            .arg(&source)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        // The first line of the block and then EOF: no terminator.
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"TOKEN aHVudGVyMg==\n")
            .unwrap();
        let out = child.wait_with_output().unwrap();

        assert!(!out.status.success(), "the payload ran without its secrets");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("ended before its terminator"),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            !String::from_utf8_lossy(&out.stdout).contains("ran"),
            "the payload ran anyway"
        );
    }

    /// An ordinary script still leaves stdin alone.
    #[test]
    fn a_script_with_no_stdin_environment_has_no_payload_and_no_prologue() {
        let script = Script::new(["true"]);
        assert_eq!(script.stdin_payload().unwrap(), None);
        assert!(!script.render().unwrap().contains("__sd_name"));
    }

    /// A name that is not a POSIX name is refused rather than escaped.
    #[test]
    fn a_stdin_environment_name_that_is_not_a_name_is_refused() {
        let script = Script::new(["true"]).with_secret_env("NOT A NAME", "x");
        assert!(matches!(
            script.stdin_payload(),
            Err(RenderError::InvalidEnvName { .. })
        ));
    }

    #[test]
    fn a_secret_environment_name_reserved_for_the_prologue_is_refused() {
        let script = Script::new(["true"]).with_secret_env("__sd_name", "x");
        assert!(matches!(
            script.render(),
            Err(RenderError::InvalidEnvName { ref name }) if name == "__sd_name"
        ));
        assert!(matches!(
            script.stdin_payload(),
            Err(RenderError::InvalidEnvName { ref name }) if name == "__sd_name"
        ));
    }

    #[test]
    fn quoting_wraps_an_ordinary_word_in_single_quotes() {
        assert_eq!(sh_quote("hello"), "'hello'");
    }

    #[test]
    fn quoting_an_empty_argument_yields_an_empty_word_rather_than_nothing() {
        assert_eq!(sh_quote(""), "''");
    }

    #[test]
    fn quoting_closes_and_reopens_around_an_embedded_single_quote() {
        assert_eq!(sh_quote("it's"), r"'it'\''s'");
    }

    #[test]
    fn a_plan_line_can_be_pasted_into_a_shell_and_mean_the_same_thing() {
        // Joining on spaces made `/media/Backup Disk/logs` two arguments and let
        // the shell expand `--include=*/` against the reader's own directory.
        let argv = vec![
            "rsync".to_owned(),
            "-a".to_owned(),
            "--include=*/".to_owned(),
            "host:~/logs".to_owned(),
            "/media/Backup Disk/logs".to_owned(),
        ];
        assert_eq!(
            sh_display(&argv),
            "rsync -a '--include=*/' 'host:~/logs' '/media/Backup Disk/logs'"
        );
    }

    #[test]
    fn quoting_leaves_a_backslash_alone_because_single_quotes_are_literal() {
        assert_eq!(sh_quote(r"a\b"), r"'a\b'");
    }

    /// The rendered script is only half the job; these run the real thing.
    fn run_sh(script: &str) -> String {
        let out = Command::new("/bin/sh")
            .arg("-c")
            .arg(script)
            .output()
            .expect("failed to spawn /bin/sh");
        assert!(
            out.status.success(),
            "script failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    #[test]
    fn a_hostile_argument_survives_the_round_trip_through_a_real_shell() {
        // Each of these breaks at least one naive escaping scheme.
        let hostile = [
            "plain",
            "with space",
            "it's",
            r"back\slash",
            r"double\\slash",
            "$(id -un)",
            "`id -un`",
            "semi;colon",
            "pipe|char",
            "new\nline",
            "star*glob",
            "quote\"dquote",
            "tilde~home",
            "!bang",
            "unicode-ü-λ",
            "",
        ];
        for arg in hostile {
            let script = Script::new(["printf", "%s", arg]).render().unwrap();
            let got = run_sh(&script);
            assert_eq!(got, arg, "argument {arg:?} did not survive rendering");
        }
    }

    #[test]
    fn an_argument_cannot_inject_a_second_command() {
        let script = Script::new(["printf", "%s", "; echo INJECTED"])
            .render()
            .unwrap();
        let got = run_sh(&script);
        assert_eq!(got, "; echo INJECTED");
        assert!(!got.contains("INJECTED\n"));
    }

    #[test]
    fn rendering_rejects_an_empty_argv_array() {
        let empty: Vec<String> = Vec::new();
        assert_eq!(Script::new(empty).render(), Err(RenderError::EmptyArgv));
    }

    #[test]
    fn rendering_rejects_an_environment_name_that_would_become_a_second_command() {
        let script = Script::new(["true"]).with_env("BAD;echo hi", "1");
        assert!(matches!(
            script.render(),
            Err(RenderError::InvalidEnvName { .. })
        ));
    }

    #[test]
    fn the_environment_reaches_the_command_intact() {
        let script = Script::new(["sh", "-c", "printf %s \"$GREETING\""])
            .with_env("GREETING", "hello 'world'")
            .render()
            .unwrap();
        assert_eq!(run_sh(&script), "hello 'world'");
    }

    #[test]
    fn the_working_directory_is_applied_before_the_command_runs() {
        let script = Script::new(["pwd"]).with_cwd("/tmp").render().unwrap();
        assert_eq!(run_sh(&script).trim(), "/tmp");
    }

    // ---- the wire encoding ----------------------------------------

    /// The characters whose meaning differs between sh, bash, zsh, fish and
    /// tcsh. If none of them appears, no shell can disagree about the string.
    const SHELL_HOSTILE: [char; 4] = ['\\', '`', '!', '$'];

    #[test]
    fn the_encoded_payload_uses_only_the_base64_alphabet() {
        let script = Script::new(["echo", r#"\\ ` ! $ ' " ;"#]).render().unwrap();
        let wire = WireCommand::default().render(&script);
        let payload = wire
            .split_once(&format!("{SCRIPT_ENV_VAR}="))
            .unwrap()
            .1
            .split_once(' ')
            .unwrap()
            .0;
        assert!(
            payload
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '/' || c == '='),
            "payload left the base64 alphabet: {payload}"
        );
    }

    #[test]
    fn the_fixed_prefix_contains_nothing_shells_disagree_about() {
        // The single-quoted fragment is what every shell must pass through
        // untouched, so it may not contain a single quote of its own, and it
        // may not contain csh history expansion or backslash escapes.
        assert!(!DECODE_AND_RUN.contains('\''));
        for hostile in ['\\', '`', '!'] {
            assert!(
                !DECODE_AND_RUN.contains(hostile),
                "fixed prefix contains {hostile:?}, which not every shell treats literally"
            );
        }
        // `$` is present and intended: it is inside single quotes, where every
        // shell leaves it alone, and it is the target `sh` that expands it.
        assert!(DECODE_AND_RUN.contains('$'));
        assert!(SHELL_HOSTILE.contains(&'$'));
    }

    #[test]
    fn environment_values_are_recoverable_from_the_remote_command_line() {
        // This is a boundary stated in executable form, not a bug enshrined.
        //
        // The wire command becomes the remote process's /proc/<pid>/cmdline,
        // which is mode 0444 — world-readable — and base64 is encoding, not
        // secrecy. So anything placed in `Script::env` can be read by every
        // other user on that host after a single `base64 -d`.
        //
        // That is precisely why routes secret values over stdin instead,
        // and why this field is for PATH and similar. The stdin path arrives
        // with the job engine in Until then, this test exists so the hazard
        // is rediscovered here rather than on a shared lab machine.
        let script = Script::new(["true"]).with_env("EXAMPLE_TOKEN", "hunter2");
        let wire = WireCommand::default().render_script(&script).unwrap();
        let payload = wire
            .split_once(&format!("{SCRIPT_ENV_VAR}="))
            .unwrap()
            .1
            .split_once(' ')
            .unwrap()
            .0;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(payload)
            .unwrap();
        let decoded = String::from_utf8(decoded).unwrap();
        assert!(
            decoded.contains("hunter2"),
            "if this no longer holds, the secret path changed and the \
             stdin mechanism may now be in use: update the docs on Script::env"
        );
    }

    #[test]
    fn the_wire_command_does_not_occupy_standard_input() {
        // `… | sh` would put the script on fd 0, which belongs to the env
        // payload. The encoding must not introduce such a pipe into
        // the launched shell.
        let wire = WireCommand::default().render("true\n");
        assert!(!wire.contains("| sh"));
        assert!(wire.contains("sh -c"));
    }

    /// Runs a wire command through a named login shell, skipping when that
    /// shell is not installed.
    fn run_through_login_shell(shell: &str, wire: &str) -> Option<String> {
        let out = Command::new(shell).arg("-c").arg(wire).output().ok()?;
        assert!(
            out.status.success(),
            "{shell} failed on the wire command: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        Some(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    #[test]
    fn a_hostile_argument_survives_a_posix_login_shell() {
        let arg = r"a\\b 'c' $(id) `id` ;|&!";
        let script = Script::new(["printf", "%s", arg]).render().unwrap();
        let wire = WireCommand::default().render(&script);
        let got = run_through_login_shell("/bin/sh", &wire).expect("/bin/sh must exist");
        assert_eq!(got, arg);
    }

    #[test]
    fn a_hostile_argument_survives_a_fish_login_shell() {
        // This is the measurement rests on. fish halves `\\` in a bare
        // command string; going through the encoding it must not.
        let arg = r"a\\b 'c' $(id) `id` ;|&!";
        let script = Script::new(["printf", "%s", arg]).render().unwrap();
        let wire = WireCommand::default().render(&script);
        let Some(got) = run_through_login_shell("fish", &wire) else {
            eprintln!("skipping: fish is not installed");
            return;
        };
        assert_eq!(got, arg, "fish mangled the command string");
    }

    #[test]
    fn a_hostile_argument_survives_a_tcsh_login_shell() {
        let arg = r"a\\b 'c' $(id) `id` ;|&";
        let script = Script::new(["printf", "%s", arg]).render().unwrap();
        let wire = WireCommand::default().render(&script);
        let Some(got) = run_through_login_shell("tcsh", &wire) else {
            eprintln!("skipping: tcsh is not installed");
            return;
        };
        assert_eq!(got, arg, "tcsh mangled the command string");
    }

    #[test]
    fn the_naive_unencoded_form_is_the_thing_that_actually_breaks() {
        // Guards the reasoning rather than the code: if a future change makes
        // the plain rendered script survive fish, the encoding could be
        // reconsidered. Today it does not, and this test says so out loud.
        let arg = r"a\\b";
        let script = Script::new(["printf", "%s", arg]).render().unwrap();
        let Some(got) = run_through_login_shell("fish", &script) else {
            eprintln!("skipping: fish is not installed");
            return;
        };
        assert_ne!(
            got, arg,
            "fish no longer mangles unencoded POSIX escaping; revisit this behavior"
        );
    }
    #[test]
    fn a_body_runs_after_the_prologue_under_set_e_and_its_failure_is_the_exit_status() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-body-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script =
            Script::from_body("printf '%s %s\n' \"$PWD\" \"$GREETING\"\nfalse\necho not reached")
                .with_cwd(dir.to_str().unwrap())
                .with_env("GREETING", "hi there");
        let source = script.render().unwrap();
        assert!(source.starts_with("set -e\n"), "{source}");
        assert!(!source.contains("exec "), "a body is not exec'd: {source}");
        assert!(source.ends_with("echo not reached\n"), "{source}");

        let out = Command::new("sh").arg("-c").arg(&source).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(1),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(
            stdout.trim_end(),
            format!("{} hi there", dir.display()),
            "{stdout}"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn an_empty_body_and_one_past_the_ceiling_are_refused_by_name() {
        assert!(body_refusal("uptime\n").is_none());
        let empty = body_refusal("  \n\t").unwrap();
        assert!(empty.contains("nothing to run"), "{empty}");
        let long = "x".repeat(SCRIPT_CEILING + 1);
        let refused = body_refusal(&long).unwrap();
        assert!(
            refused.contains(&(SCRIPT_CEILING + 1).to_string()),
            "{refused}"
        );
        assert!(refused.contains("`sync`"), "{refused}");
    }

    #[test]
    fn a_body_with_no_argv_is_not_an_empty_script() {
        assert!(Script::from_body("true").render().is_ok());
        assert_eq!(
            Script::new(Vec::<String>::new()).render(),
            Err(RenderError::EmptyArgv)
        );
    }
}
