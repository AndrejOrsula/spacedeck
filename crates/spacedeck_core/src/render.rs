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

/// A command to run on a target, before it is encoded for the wire.
///
/// Rendering produces a `sh` script rather than a bare command line because the
/// working directory and the environment have to be established first, and
/// because `set -e` should abort before the payload runs if any of that fails.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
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
    /// wire, so a value may hold any bytes except that trailing newlines are
    /// lost to command substitution.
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
    /// [`RenderError::InvalidEnvName`] for a name `export` could not accept.
    pub fn stdin_payload(&self) -> Result<Option<Vec<u8>>, RenderError> {
        if self.secret_env.is_empty() {
            return Ok(None);
        }
        let mut out = String::new();
        for (key, value) in &self.secret_env {
            if !is_portable_env_name(key) {
                return Err(RenderError::InvalidEnvName { name: key.clone() });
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
    /// Returns [`RenderError::EmptyArgv`] when there is no command to run, and
    /// [`RenderError::InvalidEnvName`] when an environment variable name is not
    /// a portable name — a name containing `=` or a shell metacharacter would
    /// otherwise turn an assignment into a second command.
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
                 echo \"spacedeck: refusing environment name $__sd_name\" >&2; exit 1 ;; esac\n                   export \"$__sd_name=$(printf %s \"$__sd_value\" | {decoder})\"\n                 done\n[ \"$__sd_env_end\" = yes ] || {{ echo \"spacedeck: the environment block ended before its terminator\" >&2; exit 1; }}\nunset __sd_name __sd_value __sd_env_end",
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
            let _ = writeln!(out, "export {}={}", key, sh_quote(value));
        }
        let payload = match &self.body {
            // The body runs in this shell rather than being `exec`ed: it is
            // a script, and `set -e` above is what makes its first failure
            // its exit status.
            Some(body) => body.clone(),
            None => format!("exec {}", render_argv(&self.argv)),
        };
        match &self.supervise {
            None => {
                out.push_str(&payload);
                if !payload.ends_with('\n') {
                    out.push('\n');
                }
            }
            Some(token) => {
                let path = supervision_path(token).ok_or_else(|| RenderError::InvalidEnvName {
                    name: token.clone(),
                })?;
                out.push_str(&supervision_wrapper(&path, &payload));
            }
        }
        Ok(out)
    }
}

/// Where a supervised payload records its process group, given the client's
/// token.
///
/// `${TMPDIR:-/tmp}` rather than a literal `/tmp`, because Termux — the
/// tier 1 — has no `/tmp` and sets `TMPDIR`. The expansion happens on the
/// target, so the same rendered script is right on both.
///
/// `None` for a token that is not `[A-Za-z0-9_-]+`: the token becomes part of
/// a path inside the script, and a token nobody checked is a token that can
/// end a quote.
#[must_use]
pub fn supervision_path(token: &str) -> Option<String> {
    if token.is_empty()
        || !token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return None;
    }
    Some(format!("${{TMPDIR:-/tmp}}/spacedeck-run-{token}.pg"))
}

/// The tail of a supervised script: run the payload in its own group, record
/// the group, wait for it, and exit with its status.
///
/// Why `setsid` and not job control. `set -m` would also give the payload its
/// own process group, and dash and bash both implement it — but bash then
/// reports job state on stderr, which is the payload's stderr, and the fleet
/// runs whatever `$SHELL` each host has. `setsid` changes nothing about the
/// output; where it is absent the payload still runs and the recorded pid is
/// the payload's own, so a cancel kills the process rather than the group and
/// says so.
///
/// `wait` has its own stderr redirected, and only its own: a shell reports
/// "Terminated" for a job that died on a signal, which on a cancel would be
/// the one line of stderr the payload never wrote. The payload's own stderr is
/// its inherited fd 2 and is untouched by this.
///
/// `$!` *is* the new session leader: `setsid` only forks when it is already a
/// process group leader, and a shell's background child is not one. This is
/// the same property relies on for jobs.
fn supervision_wrapper(path: &str, payload: &str) -> String {
    let quoted_payload = sh_quote(payload);
    format!(
        "__sd_pg=\"{path}\"\n\
         if command -v setsid >/dev/null 2>&1; then\n\
         \x20 setsid sh -c {quoted_payload} &\n\
         else\n\
         \x20 sh -c {quoted_payload} &\n\
         fi\n\
         __sd_child=$!\n\
         echo \"$__sd_child\" >\"$__sd_pg\" 2>/dev/null || :\n\
         __sd_status=0\n\
         wait \"$__sd_child\" 2>/dev/null || __sd_status=$?\n\
         rm -f \"$__sd_pg\" 2>/dev/null || :\n\
         exit \"$__sd_status\"\n"
    )
}

/// The script that stops a supervised payload, given the same token.
///
/// The group first and the process second, because the group is what a
/// payload's own children are in and killing only the leader leaves them. TERM
/// before KILL, with a grace, so a payload that installed a handler gets to
/// use it — and KILL unconditionally afterwards, because the entire point is
/// that the caller has stopped waiting.
///
/// Prints `killed=yes` or `killed=no`, so the client can say which happened
/// rather than assuming.
#[must_use]
pub fn kill_script(token: &str, grace_secs: u32) -> Option<String> {
    let path = supervision_path(token)?;
    Some(format!(
        "__sd_pg=\"{path}\"\n\
         __sd_p=$(cat \"$__sd_pg\" 2>/dev/null || echo)\n\
         rm -f \"$__sd_pg\" 2>/dev/null || :\n\
         if [ -z \"$__sd_p\" ]; then echo killed=no; exit 0; fi\n\
         kill -TERM -\"$__sd_p\" 2>/dev/null || kill -TERM \"$__sd_p\" 2>/dev/null || :\n\
         sleep {grace_secs}\n\
         kill -KILL -\"$__sd_p\" 2>/dev/null || kill -KILL \"$__sd_p\" 2>/dev/null || :\n\
         echo killed=yes\n"
    ))
}

/// Returns whether `name` is a portable environment variable name.
///
/// Portable means what POSIX calls a name: an initial letter or underscore
/// followed by letters, digits and underscores. Anything else is rejected
/// rather than escaped, because there is no correct way to `export` it.
fn is_portable_env_name(name: &str) -> bool {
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
    /// The rendered script does not fit in one command-line argument.
    ///
    /// [`body_refusal`] measures the body, which is what a caller writes; this
    /// measures what is actually sent, which is the body plus the prologue, the
    /// working directory, the environment and the argv. A body just under the
    /// ceiling with a large `--env` beside it used to pass that check and then
    /// fail on the target as an opaque `E2BIG` from the operating system.
    #[error(
        "the rendered script encodes to {bytes} bytes and the most one command-line argument          carries is {ceiling} — the wire carries the whole script inside one. Move it with a          `sync` profile and `run` it from where it lands"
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
        let token = format!("test{}", std::process::id());
        let script = Script::new(["sh", "-c", "printf out; printf err >&2; exit 7"])
            .supervised(token.clone());
        let source = script.render().unwrap();
        let out = Command::new("sh").arg("-c").arg(&source).output().unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout), "out", "{out:?}");
        assert_eq!(String::from_utf8_lossy(&out.stderr), "err", "{out:?}");
        assert_eq!(out.status.code(), Some(7));

        // And the file it recorded the group in is gone afterwards: it lives in
        // a shared temporary directory, one per run, and a fleet that leaves
        // them behind fills `/tmp` a byte at a time.
        let path = supervision_path(&token).unwrap();
        let resolved = path.replace("${TMPDIR:-/tmp}", &std::env::temp_dir().to_string_lossy());
        assert!(!std::path::Path::new(&resolved).exists(), "{resolved}");
    }

    #[test]
    fn the_kill_script_stops_a_supervised_payload_and_says_so() {
        // The whole of in one test: start something that would outlive
        // the client, then kill it the way a cancel does — through the token,
        // over a second connection, with nothing but the file to go on.
        let token = format!("kill{}", std::process::id());
        let script = Script::new(["sh", "-c", "sleep 30"]).supervised(token.clone());
        let source = script.render().unwrap();
        let mut child = Command::new("sh").arg("-c").arg(&source).spawn().unwrap();

        // Wait for the payload to record its group. It is a file write inside
        // a shell start-up, so it is quick, but not instant.
        let path = supervision_path(&token).unwrap();
        let resolved = path.replace("${TMPDIR:-/tmp}", &std::env::temp_dir().to_string_lossy());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !std::path::Path::new(&resolved).exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "the supervised payload never recorded its process group"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }

        let kill = kill_script(&token, 1).unwrap();
        let killed = Command::new("sh").arg("-c").arg(&kill).output().unwrap();
        assert!(
            String::from_utf8_lossy(&killed.stdout).contains("killed=yes"),
            "{killed:?}"
        );

        // The payload is gone, and the wrapper returned rather than hanging:
        // this is the assertion the old behaviour could not make, because the
        // process outlived every client that thought it had cancelled it.
        let status = child.wait().unwrap();
        assert!(!status.success(), "{status:?}");
        assert!(!std::path::Path::new(&resolved).exists(), "{resolved}");
    }

    #[test]
    fn a_token_that_could_end_a_quote_is_refused() {
        assert!(supervision_path("../../etc/passwd").is_none());
        assert!(supervision_path("a\"; rm -rf /; #").is_none());
        assert!(supervision_path("").is_none());
        assert!(supervision_path("abc-123_XYZ").is_some());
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
        let dir = std::env::temp_dir().join(format!("spacedeck-body-{}", std::process::id()));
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
