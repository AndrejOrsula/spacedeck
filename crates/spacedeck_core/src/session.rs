//! The session layer: listing and reading terminal multiplexer sessions.
//!
//! A spacedeck *job* is detached, tracked work with a paper trail. A *session*
//! is a person's interactive presence on a machine. They are different things
//! and this module never confuses them: nothing here starts, kills or reshapes
//! a session, and every operation is read-only.
//!
//! # The adapter, and why it is not notional
//!
//! The design put the session verbs behind an adapter from day one, on the grounds
//! that the reference deployment is zellij-native while the wider audience is
//! tmux-majority. An adapter with one implementation is a claim rather than a
//! fact, so both are here: a host is asked what it has, and it answers for
//! everything it has. The reference host runs zellij *and* several tmux
//! sessions at once, which is the case a single-backend design gets wrong.
//!
//! No verb, no error message and no output field names a multiplexer except as
//! data. `sessions` lists sessions; the `backend` column says where each came
//! from.
//!
//! # What the design said needed 0.44, and does not
//!
//! Older notes recorded `dump-screen` as a zellij 0.44 feature, which is why the session layer
//! sat unbuilt behind a version upgrade. Measured against the 0.42.1 that was
//! installed at the time: `zellij list-sessions --no-formatting` and
//! `zellij --session <name> action dump-screen <file>` both work, the second
//! against a session that is not the current one. The upgrade is still worth
//! doing for `attach` over HTTPS; it was never needed for this.
//!
//! # Two spellings of `dump-screen`
//!
//! 0.45 moved the destination from a positional argument to `--path` and made
//! STDOUT the default. The two spellings are mutually exclusive — 0.42 rejects
//! `--path` as an unknown argument, 0.45 rejects the positional as an
//! `unexpected argument` — so [`peek_script`] tries the newer one first and
//! falls back. Measured against 0.45.1 and 0.42.1 on 2026-08-31.
//!
//! # One honest limitation
//!
//! zellij's `dump-screen` dumps the *focused pane* of a session, not the whole
//! layout. 0.45 added `--pane-id` and tmux has always had `-t`, but 0.42 has
//! no such flag, and inventing one by sending focus commands would make a
//! read-only verb change what the person at the keyboard is looking at. A peek
//! is therefore "what that session is showing", which is the question an agent
//! is usually asking anyway; naming a pane waits until 0.42 is gone. On 0.42.1,
//! a session with no attached screen client can accept `dump-screen` without
//! producing a file; [`peek_script`] reports that as a failed read.

use std::fmt::Write as _;

#[cfg(feature = "system")]
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::render::sh_quote;

/// Which multiplexer a session belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Backend {
    /// zellij.
    Zellij,
    /// tmux.
    Tmux,
}

impl Backend {
    /// The adapter's own spelling, as it appears in output and in arguments.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Zellij => "zellij",
            Self::Tmux => "tmux",
        }
    }

    /// Parses the spelling back.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "zellij" => Some(Self::Zellij),
            "tmux" => Some(Self::Tmux),
            _ => None,
        }
    }
}

impl std::fmt::Display for Backend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One multiplexer session on one host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Session {
    /// Which multiplexer it belongs to.
    pub backend: Backend,
    /// Its name, as the multiplexer reports it.
    pub name: String,
    /// When it was created, in Unix seconds, where that can be determined.
    ///
    /// tmux reports a timestamp. zellij reports an age, which is turned into a
    /// timestamp using the target's own clock — taken from the same round trip,
    /// so a client whose clock is wrong does not corrupt the answer.
    pub created_unix: Option<u64>,
    /// Whether a client is attached to it right now.
    pub attached: bool,
    /// How many windows or tabs it holds, where the backend says.
    pub windows: Option<u32>,
    /// Whether the session has exited and is only resurrectable.
    ///
    /// zellij keeps exited sessions listed so they can be brought back. They
    /// are not somewhere work is running, and saying so is the difference
    /// between a fleet that looks busy and one that is.
    pub exited: bool,
}

/// Errors from the session layer.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SessionError {
    /// A `<host>/<session>` argument had no slash.
    #[error("{text:?} is not <host>/<session>; peek and watch-session need both halves")]
    MalformedTarget {
        /// What was given.
        text: String,
    },
    /// A session name could not be used.
    ///
    /// Names reach this layer from agents and HTTP requests, and they become
    /// arguments to a command on a target. They are quoted rather than
    /// interpolated, so this refuses only what a multiplexer could not
    /// have produced in the first place.
    #[error("session name {name:?} contains a control character, which no multiplexer produces")]
    MalformedName {
        /// The offending name.
        name: String,
    },
    /// A zellij session whose name begins with `-` was asked to attach.
    ///
    /// `zellij attach` reads such a name as an option, and its `--` starts an
    /// initial command rather than ending options, so no spelling attaches it.
    /// Listing and peeking still work: they pass `--session=NAME`.
    #[error(
        "zellij cannot attach session {name:?} by name: a name that begins with `-` is read as \
         an option; rename the session from inside zellij to attach it"
    )]
    ZellijOptionLikeName {
        /// The name that zellij would interpret as an option.
        name: String,
    },
    /// The named session is not on that host.
    #[error("no session {name:?} on {host}; `spacedeck sessions --on {host}` lists what is there")]
    NoSuchSession {
        /// The name asked for.
        name: String,
        /// The host asked.
        host: String,
    },
    /// A direct multiplexer attach was requested for an SSH host.
    #[cfg(feature = "system")]
    #[error("{host} is an SSH host; direct session attach requires `local = true`")]
    NotLocal {
        /// The host whose backend was requested.
        host: String,
    },
    /// A local tmux-name lookup could not be completed.
    #[cfg(feature = "system")]
    #[error("could not resolve local session {name:?} on {host}: {source}")]
    Transport {
        /// The host whose multiplexer was queried.
        host: String,
        /// The literal name being resolved.
        name: String,
        /// The transport failure.
        #[source]
        source: crate::transport::TransportError,
    },
    /// The peek produced something that was not the expected shape.
    #[error("cannot read the pane dump from {host}: {reason}")]
    MalformedPeek {
        /// The host.
        host: String,
        /// What was wrong.
        reason: String,
    },
}

/// Splits a `<host>/<session>` argument.
///
/// The split is on the *first* slash: a host name cannot contain one, and a
/// session name conceivably can.
///
/// # Errors
///
/// [`SessionError::MalformedTarget`] when there is no slash.
pub fn split_target(text: &str) -> Result<(&str, &str), SessionError> {
    text.split_once('/')
        .filter(|(host, session)| !host.is_empty() && !session.is_empty())
        .ok_or_else(|| SessionError::MalformedTarget {
            text: text.to_owned(),
        })
}

/// Checks a session name before it becomes an argument.
///
/// # Errors
///
/// [`SessionError::MalformedName`] for a name containing a control character.
pub fn check_name(name: &str) -> Result<(), SessionError> {
    if name.is_empty() || name.chars().any(char::is_control) {
        return Err(SessionError::MalformedName {
            name: name.to_owned(),
        });
    }
    Ok(())
}

/// Refuses names zellij would parse as attach options; other operations may use them.
///
/// # Errors
///
/// Returns [`SessionError::MalformedName`] for control characters, or
/// [`SessionError::ZellijOptionLikeName`] for a leading-dash zellij name.
pub fn check_attach_name(backend: Backend, name: &str) -> Result<(), SessionError> {
    check_name(name)?;
    if backend == Backend::Zellij && name.starts_with('-') {
        return Err(SessionError::ZellijOptionLikeName {
            name: name.to_owned(),
        });
    }
    Ok(())
}

/// The script that lists every session on a host, from every backend it has.
///
/// One exec, whatever is installed. A host with neither multiplexer answers
/// with its clock and nothing else, which is a complete answer rather than an
/// error — "no sessions" and "no zellij" are the same thing to a caller asking
/// what is running.
///
/// tmux's fields are emitted structured, because `-F` already gives a Unix
/// timestamp and there is nothing to guess. zellij's line is passed through
/// verbatim for [`parse_list`] to read, because its human age format is exactly
/// the sort of thing that should be parsed somewhere testable rather than in
/// `sed`.
///
/// The session *name* is last on every line. A name containing a tab would
/// otherwise shift every field after it; last, it can only be itself.
#[must_use]
pub fn list_script() -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "printf 'now\\t%s\\n' \"$(date +%s 2>/dev/null || echo 0)\""
    );
    // tmux exits non-zero when there is no server, which is the ordinary state
    // of a machine nobody is sitting at — not a failure to report.
    let _ = writeln!(s, "if command -v tmux >/dev/null 2>&1; then");
    let _ = writeln!(
        s,
        "  tmux -u list-sessions -F 'tmux\t#{{session_created}}\t#{{session_attached}}\t\
         #{{session_windows}}\t#{{session_name}}' 2>/dev/null || true"
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "if command -v zellij >/dev/null 2>&1; then");
    let _ = writeln!(
        s,
        "  zellij list-sessions --no-formatting 2>/dev/null | sed 's/^/zellij\t/' || true"
    );
    // Who is actually attached. `list-sessions` cannot say — its `(current)`
    // marks the session the command is running *inside*, which over SSH is
    // never any of them, so every zellij session used to be reported as
    // unattended. `action list-clients` answers it per session on 0.42.1, and
    // that is the question `list_sessions` exists to answer.
    //
    // The loop is inside the one script rather than a call per session from
    // here: one poll per host, whatever it has to ask locally.
    let _ = writeln!(
        s,
        "  zellij list-sessions --no-formatting 2>/dev/null | while IFS= read -r SD_S; do"
    );
    let _ = writeln!(s, "    case \"$SD_S\" in *EXITED*) continue;; esac");
    let _ = writeln!(
        s,
        "    SD_N=$(printf '%s\\n' \"$SD_S\" | sed 's/ \\[Created .*//')"
    );
    let _ = writeln!(s, "    [ -n \"$SD_N\" ] || continue");
    // Only an answer is a count: a zellij that lacks or refuses the action
    // prints nothing, and counting that as zero clients overrode the
    // listing's own attachment signal. `wc -l` rather than `grep -c`, which
    // exits non-zero on a count of zero — the ordinary answer here, and one
    // `set -e` would turn into a dead script.
    let _ = writeln!(
        s,
        "    if SD_CL=$(zellij --session=\"$SD_N\" action list-clients 2>/dev/null); then"
    );
    let _ = writeln!(
        s,
        "      SD_C=$(printf '%s\\n' \"$SD_CL\" | tail -n +2 | wc -l)"
    );
    let _ = writeln!(
        s,
        "      printf 'zellij-clients\\t%s\\t%s\\n' \"$SD_C\" \"$SD_N\""
    );
    let _ = writeln!(s, "    fi");
    let _ = writeln!(s, "  done");
    let _ = writeln!(s, "fi");
    s
}

/// Parses [`list_script`] output.
///
/// `fallback_now` is used only when the target could not report its own clock,
/// which is why it is a parameter rather than a call to the local one: a
/// zellij age is relative to the *target's* present, and mixing in the client's
/// clock is how a session acquires a creation time in the future.
#[must_use]
pub fn parse_list(stdout: &str, fallback_now: u64) -> Vec<Session> {
    let mut now = fallback_now;
    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("now\t")
            && let Ok(parsed) = rest.trim().parse::<u64>()
            && parsed > 0
        {
            now = parsed;
        }
    }

    // Client counts arrive on their own lines, keyed by session name, because
    // the listing they belong to cannot carry them. Collected first so the
    // order of the two blocks in the script does not matter.
    let mut clients: std::collections::BTreeMap<&str, u32> = std::collections::BTreeMap::new();
    for line in stdout.lines() {
        if let Some(rest) = line
            .trim_end_matches(['\r', '\n'])
            .strip_prefix("zellij-clients\t")
        {
            let mut fields = rest.splitn(2, '\t');
            let (Some(count), Some(name)) = (fields.next(), fields.next()) else {
                continue;
            };
            if let Ok(count) = count.trim().parse::<u32>() {
                clients.insert(name, count);
            }
        }
    }

    let mut out = Vec::new();
    for line in stdout.lines() {
        let line = line.trim_end_matches(['\r', '\n']);
        if let Some(rest) = line.strip_prefix("tmux\t") {
            if let Some(session) = parse_tmux_line(rest) {
                out.push(session);
            }
        } else if let Some(rest) = line.strip_prefix("zellij\t")
            && let Some(mut session) = parse_zellij_line(rest, now)
        {
            if let Some(count) = clients.get(session.name.as_str()) {
                session.attached = *count > 0;
            }
            out.push(session);
        }
    }
    out.sort_by(|a, b| (a.backend, &a.name).cmp(&(b.backend, &b.name)));
    out
}

/// `<created>\t<attached>\t<windows>\t<name…>`.
fn parse_tmux_line(rest: &str) -> Option<Session> {
    let mut fields = rest.splitn(4, '\t');
    let created = fields.next()?.trim().parse::<u64>().ok();
    let attached = fields.next()?.trim() != "0";
    let windows = fields.next()?.trim().parse::<u32>().ok();
    // Whatever is left, tabs included. A name is the last field precisely so
    // that it cannot be mistaken for the start of another one.
    let name = fields.next()?.to_owned();
    if name.is_empty() {
        return None;
    }
    Some(Session {
        backend: Backend::Tmux,
        name,
        created_unix: created,
        attached,
        windows,
        exited: false,
    })
}

/// `name [Created 27days 20h 47m 3s ago] (current)`, and its variants.
fn parse_zellij_line(rest: &str, now: u64) -> Option<Session> {
    let rest = rest.trim_end();
    let open = rest.find(" [Created ")?;
    let name = rest[..open].trim().to_owned();
    if name.is_empty() {
        return None;
    }
    let after = &rest[open + " [Created ".len()..];
    let close = after.find(" ago]")?;
    let age = parse_age(&after[..close]);
    let suffix = &after[close + " ago]".len()..];

    Some(Session {
        backend: Backend::Zellij,
        name,
        created_unix: age.map(|secs| now.saturating_sub(secs)),
        // zellij's `(current)` marks the session this very command is running
        // inside, which is a stronger statement than "someone is attached".
        // It is the only signal *this line* carries, and over SSH it is never
        // set, so `parse_list` overrides this from the client count the script
        // collects separately. Kept as the floor: a session the command is
        // running inside certainly has a client on it.
        attached: suffix.contains("(current)"),
        windows: None,
        // An exited session is listed so it can be resurrected. It is not
        // somewhere work is running, and a fleet view that cannot tell the
        // difference reports idle machines as busy.
        exited: suffix.contains("EXITED"),
    })
}

/// Reads zellij's human age — `27days 20h 47m 3s` — as seconds.
///
/// Written out because the format is a sequence of number-and-unit pairs with
/// no separator convention worth trusting, and because getting it wrong shows
/// up as a session created in the future rather than as an error.
fn parse_age(text: &str) -> Option<u64> {
    let mut total: u64 = 0;
    let mut digits = String::new();
    let mut unit = String::new();
    let mut saw_any = false;

    let flush = |digits: &mut String, unit: &mut String, total: &mut u64| -> bool {
        if digits.is_empty() {
            unit.clear();
            return false;
        }
        let value: u64 = digits.parse().unwrap_or(0);
        let multiplier = match unit.trim_end_matches('s') {
            "day" | "d" => 86_400,
            "h" | "hour" => 3_600,
            "m" | "min" | "minute" => 60,
            "" | "sec" | "second" => 1,
            _ => 0,
        };
        *total = total.saturating_add(value.saturating_mul(multiplier));
        digits.clear();
        unit.clear();
        true
    };

    for ch in text.chars() {
        if ch.is_ascii_digit() {
            if !unit.is_empty() {
                saw_any |= flush(&mut digits, &mut unit, &mut total);
            }
            digits.push(ch);
        } else if ch.is_ascii_alphabetic() {
            unit.push(ch);
        } else {
            saw_any |= flush(&mut digits, &mut unit, &mut total);
        }
    }
    saw_any |= flush(&mut digits, &mut unit, &mut total);
    saw_any.then_some(total)
}

/// Whether a tmux session name is also the spelling of a numeric session ID.
///
/// tmux tries `$<n>` as an ID before it tries an exact name, even when the
/// target starts with `=`. Such a name therefore needs one extra lookup before
/// it can be handed back to tmux as the ID of the session whose *name* matched.
fn is_numeric_tmux_name(name: &str) -> bool {
    name.strip_prefix('$').is_some_and(|digits| {
        !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
    })
}

/// Resolves a numeric-looking tmux name to the ID of the session with that
/// exact name.
///
/// The delimiter is safe for this helper because [`is_numeric_tmux_name`]
/// admits only `$` and ASCII digits. An absent name produces no ID; callers
/// check that before handing the result to tmux, so an arbitrary session whose
/// name happens to resemble a sentinel cannot become a fallback target. The
/// name is an `awk -v` value, never source, so even the shell-significant
/// dollar remains literal all the way through the lookup.
fn tmux_numeric_name_id(name: &str) -> String {
    let name = login_shell_word(name);
    format!(
        "tmux list-sessions -F '#{{session_id}}|#{{session_name}}' | awk -F '|' -v name={name} '$2 == name {{ print $1; exit }}'"
    )
}

/// The script that reads a session's visible pane, without attaching to it.
///
/// Read-only in both backends, and deliberately so: a verb an agent can call
/// must not be able to move the focus of whoever is sitting at that machine.
///
/// The bytes come back base64-encoded for the same reason a job's log does — a
/// pane is full of escape sequences and box-drawing characters, and the
/// transport hands back text.
#[must_use]
pub fn peek_script(backend: Backend, name: &str, lines: u32) -> String {
    let quoted = sh_quote(name);
    let mut s = String::new();
    match backend {
        Backend::Tmux => {
            // `-p` prints to stdout; nothing is attached and no state changes.
            //
            // The target is `=<name>:`, quoted as one sh word (this script runs
            // under the wire's `sh`, not the login shell, so `sh_quote` is the
            // right quoting). A bare name is a prefix match, so `my` would read
            // `mysession`'s pane — the same trap `attach_command` avoids with
            // `=`. `capture-pane` takes a *pane* target, though, and tmux does
            // not accept a bare `=<name>` there (`can't find pane`); the
            // trailing `:` makes it a session with its current window and
            // active pane. tmux does not allow `:` or `.` in a session name, so
            // the separator cannot collide with one.
            if is_numeric_tmux_name(name) {
                let lookup = tmux_numeric_name_id(name);
                let missing = login_shell_word(&format!("no tmux session named {name}"));
                let _ = writeln!(s, "SD_TMUX_SESSION_ID=$({lookup})");
                let _ = writeln!(
                    s,
                    "test -n \"$SD_TMUX_SESSION_ID\" || printf '%s\\n' {missing} >&2"
                );
                let _ = writeln!(s, "test -n \"$SD_TMUX_SESSION_ID\" || exit 1");
                tmux_capture_script(&mut s, name, "\"=$SD_TMUX_SESSION_ID:\"", lines);
            } else {
                tmux_capture_script(&mut s, name, &sh_quote(&format!("={name}:")), lines);
            }
        }
        Backend::Zellij => zellij_peek_script(&mut s, &quoted, lines),
    }
    s
}

/// Appends the failure-aware tmux pane read for one already-quoted target.
///
/// A failed read must not look like an empty pane. The obvious
/// `capture-pane | tail | base64 | tr` reports only `tr`'s status, and `sh` has
/// no `pipefail`, so a session that vanished between the listing and the read
/// used to arrive as `data=` with nothing after it — a valid, empty pane. Each
/// stage therefore runs as its own command substitution, whose status is that
/// stage's own, and the `data=` record is printed only after all of them have
/// succeeded.
///
/// A missing session or a failed capture exits 1 with tmux's own diagnostic on
/// stderr, which the client already reports as a failed remote read with its
/// host; an encoding stage that fails exits 70, as the zellij recipe does.
///
/// Command substitution strips trailing newlines, and blank lines at the bottom
/// of a pane are part of what `tail` selects, so each captured value carries an
/// `x` sentinel that is removed afterwards. The base64 stages need no sentinel:
/// their newlines are line wrapping, not data, and `tr` removes them anyway.
/// Shell variables cannot hold NUL bytes, which `capture-pane -p` does not
/// emit.
fn tmux_capture_script(s: &mut String, name: &str, target: &str, lines: u32) {
    let failed = sh_quote(&format!("tmux could not read the pane of session {name}"));
    let _ = writeln!(s, "tmux has-session -t {target} || exit 1");
    let _ = writeln!(
        s,
        "SD_P=$(tmux capture-pane -p -t {target} && printf x) || {{ printf '%s\\n' {failed} >&2; exit 1; }}"
    );
    let _ = writeln!(s, "SD_P=${{SD_P%x}}");
    let _ = writeln!(
        s,
        "SD_T=$(printf '%s' \"$SD_P\" | tail -n {lines} && printf x) || exit 70"
    );
    let _ = writeln!(s, "SD_T=${{SD_T%x}}");
    let _ = writeln!(s, "SD_B=$(printf '%s' \"$SD_T\" | base64) || exit 70");
    let _ = writeln!(s, "SD_B=$(printf '%s' \"$SD_B\" | tr -d '\\n') || exit 70");
    let _ = writeln!(s, "printf 'data=%s\\n' \"$SD_B\"");
}

/// Appends the private, failure-aware zellij pane-read recipe.
fn zellij_peek_script(s: &mut String, quoted: &str, lines: u32) {
    // zellij dumps to a file rather than to stdout. Keep the directory private
    // and own it exclusively so an absent dump cannot be confused with a
    // produced empty one. Intermediates use umask 077; the backend-created
    // dump is normalized to mode 0600. Files are removed individually, so
    // cleanup cannot recurse outside this read.
    let _ = writeln!(s, "umask 077 || exit 70");
    let _ = writeln!(s, "SD_D=");
    let _ = writeln!(s, "SD_T=");
    let _ = writeln!(s, "SD_R=");
    let _ = writeln!(s, "SD_E=");
    let _ = writeln!(s, "SD_B=");
    let _ = writeln!(s, "SD_DATA=");
    let _ = writeln!(s, "sd_cleanup() {{");
    let _ = writeln!(s, "  SD_CLEAN_RC=0");
    let _ = writeln!(
        s,
        "  if [ -n \"$SD_T\" ]; then rm -f \"$SD_T\" 2>/dev/null && SD_T= || SD_CLEAN_RC=70; fi"
    );
    let _ = writeln!(
        s,
        "  if [ -n \"$SD_R\" ]; then rm -f \"$SD_R\" 2>/dev/null && SD_R= || SD_CLEAN_RC=70; fi"
    );
    let _ = writeln!(
        s,
        "  if [ -n \"$SD_E\" ]; then rm -f \"$SD_E\" 2>/dev/null && SD_E= || SD_CLEAN_RC=70; fi"
    );
    let _ = writeln!(
        s,
        "  if [ -n \"$SD_B\" ]; then rm -f \"$SD_B\" 2>/dev/null && SD_B= || SD_CLEAN_RC=70; fi"
    );
    let _ = writeln!(
        s,
        "  if [ -n \"$SD_D\" ]; then rmdir \"$SD_D\" 2>/dev/null && SD_D= || SD_CLEAN_RC=70; fi"
    );
    let _ = writeln!(s, "  return \"$SD_CLEAN_RC\"");
    let _ = writeln!(s, "}}");
    let _ = writeln!(s, "sd_exit() {{");
    let _ = writeln!(s, "  SD_EXIT_RC=$?");
    let _ = writeln!(s, "  sd_cleanup || SD_EXIT_RC=70");
    let _ = writeln!(s, "  trap - 0 1 2 15");
    let _ = writeln!(s, "  exit \"$SD_EXIT_RC\"");
    let _ = writeln!(s, "}}");
    let _ = writeln!(s, "trap sd_exit 0");
    let _ = writeln!(s, "trap 'exit 129' 1");
    let _ = writeln!(s, "trap 'exit 130' 2");
    let _ = writeln!(s, "trap 'exit 143' 15");
    let _ = writeln!(s, "SD_P=\"${{TMPDIR:-/tmp}}\"");
    let _ = writeln!(
        s,
        "if command -v mktemp >/dev/null 2>&1; then SD_D=$(mktemp -d \"$SD_P/spacedeck-peek.XXXXXXXX\" 2>/dev/null) || SD_D=; fi"
    );
    let _ = writeln!(s, "if [ -z \"$SD_D\" ] || [ ! -d \"$SD_D\" ]; then");
    let _ = writeln!(s, "  SD_C=\"$SD_P/spacedeck-peek.$$\"");
    let _ = writeln!(s, "  (umask 077 && mkdir \"$SD_C\") 2>/dev/null || exit 70");
    let _ = writeln!(s, "  SD_D=\"$SD_C\"");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "chmod 700 \"$SD_D\" 2>/dev/null || exit 70");
    let _ = writeln!(s, "SD_T=\"$SD_D/dump\"");
    let _ = writeln!(s, "SD_R=\"$SD_D/read\"");
    let _ = writeln!(s, "SD_E=\"$SD_D/encoded\"");
    let _ = writeln!(s, "SD_B=\"$SD_D/base64\"");
    let _ = writeln!(s, "[ ! -e \"$SD_T\" ] && [ ! -L \"$SD_T\" ] || exit 70");
    // 0.45 renamed the destination to `--path` and made STDOUT the default;
    // 0.42 takes it positionally and refuses to run without it. Neither
    // spelling is accepted by the other version, and a fleet has both, so both
    // are tried in that order — newest first, because the older form is the
    // one that will disappear.
    let _ = writeln!(
        s,
        "if zellij --session={quoted} action dump-screen --path \"$SD_T\" >/dev/null 2>&1; then :; else"
    );
    let _ = writeln!(s, "  rm -f \"$SD_T\" 2>/dev/null || exit 70");
    let _ = writeln!(
        s,
        "  zellij --session={quoted} action dump-screen \"$SD_T\" >/dev/null 2>&1 || exit 70"
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "if [ ! -f \"$SD_T\" ] || [ -L \"$SD_T\" ]; then");
    let _ = writeln!(
        s,
        "  printf '%s\\n' 'session backend produced no pane dump' >&2"
    );
    let _ = writeln!(s, "  exit 70");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "chmod 600 \"$SD_T\" 2>/dev/null || exit 70");
    let _ = writeln!(
        s,
        "tail -n {lines} \"$SD_T\" >\"$SD_R\" 2>/dev/null || exit 70"
    );
    let _ = writeln!(s, "base64 <\"$SD_R\" >\"$SD_E\" 2>/dev/null || exit 70");
    let _ = writeln!(
        s,
        "tr -d '\\n' <\"$SD_E\" >\"$SD_B\" 2>/dev/null || exit 70"
    );
    let _ = writeln!(s, "SD_DATA=$(cat \"$SD_B\" 2>/dev/null) || exit 70");
    let _ = writeln!(s, "sd_cleanup || exit 70");
    let _ = writeln!(s, "printf 'data=%s\\n' \"$SD_DATA\"");
}

/// Parses [`peek_script`] output into the pane's bytes.
///
/// # Errors
///
/// [`SessionError::MalformedPeek`] when the response carries no `data=` line or
/// its payload is not base64.
pub fn parse_peek(stdout: &str, host: &str) -> Result<Vec<u8>, SessionError> {
    use base64::Engine as _;

    let encoded = stdout
        .lines()
        .find_map(|l| l.trim().strip_prefix("data="))
        .ok_or_else(|| SessionError::MalformedPeek {
            host: host.to_owned(),
            reason: "the response carried no pane data".to_owned(),
        })?;
    base64::engine::general_purpose::STANDARD
        .decode(encoded.trim())
        .map_err(|e| SessionError::MalformedPeek {
            host: host.to_owned(),
            reason: e.to_string(),
        })
}

/// Quotes one word so that every shell a fleet account is likely to log in
/// with reads it back as exactly that word.
///
/// ssh does not pass argv to the target. It joins every word after the
/// address with spaces and hands the string to the account's login shell as
/// `$SHELL -c <string>`, so what arrives is re-parsed by whatever that
/// shell is — sh, bash, dash, zsh, or fish on a surprising number of personal
/// accounts. [`crate::render::sh_quote`] is right for `sh` and is what the
/// generated job scripts use, because those are always run by `sh`. It is not
/// right here: fish honours `\\` and `\'` *inside* single quotes, so
/// `'a\\b'` is `a\b` in fish and a name ending in a backslash would escape the
/// closing quote and leave the string unterminated.
///
/// The rule used instead is the intersection of the two grammars. Every byte
/// other than `'` and `\` is emitted inside a single-quoted run, where sh,
/// bash, dash, zsh and fish all take it literally — spaces, `;`, `$`, `"`,
/// backquotes, globs, braces, `~` and `%` included. A `'` or a `\` is emitted
/// *outside* any quoted run as `\'` or `\\`, which every one of those shells
/// reads as that single literal character. Runs are never left empty, so no
/// two quotes are ever adjacent and zsh's `RC_QUOTES` (where `''` inside a
/// quoted run means a quote) cannot apply. tcsh and csh read the same result
/// the same way when non-interactive, which is how ssh runs them.
///
/// Shells whose single quotes are not literal strings at all — nushell,
/// elvish, `PowerShell`, `cmd.exe` — are not covered; no single encoding
/// satisfies them and POSIX shells together, and ssh gives the client no way
/// to learn which one the target account uses.
///
/// Control characters need no special case: inside a single-quoted run a
/// newline or a tab is literal in every shell above, and [`check_name`]
/// refuses them before a caller-typed name gets this far anyway.
#[must_use]
fn login_shell_word(word: &str) -> String {
    let mut out = String::with_capacity(word.len() + 2);
    let mut quoted = false;
    for ch in word.chars() {
        if ch == '\'' || ch == '\\' {
            if quoted {
                out.push('\'');
                quoted = false;
            }
            out.push('\\');
            out.push(ch);
        } else {
            if !quoted {
                out.push('\'');
                quoted = true;
            }
            out.push(ch);
        }
    }
    if quoted {
        out.push('\'');
    }
    if out.is_empty() {
        // An empty name is still an argument, not the absence of one.
        out.push_str("''");
    }
    out
}

/// The command a person would run to attach, printed rather than performed.
///
/// Attaching hands a terminal to an interactive client, which is the one thing
/// spacedeck does not own end to end. Printing the exact line is the
/// honest form: it works whether or not this process has a terminal, it can be
/// copied, and it does not pretend that a fleet tool can multiplex a TTY it was
/// never given.
/// `user` states the login name when `ssh` would not pick the same one on its
/// own. spacedeck connects as `defaults.user` when `~/.ssh/config` names none,
/// and a printed `ssh -t <addr>` would then log in as whoever is running the
/// command — a different account, whose `$HOME` holds none of the sessions that
/// were just listed. The line is meant to be pasted, so it has to reach the
/// same machine as the same person.
///
/// Everything after the address is **one** argv element holding the whole
/// multiplexer command, with the session name quoted by the login-shell rule
/// described on `login_shell_word`. ssh joins the words after the
/// address with spaces and the target's login shell splits them again, so
/// passing the name as its own raw element attached `my run` to `my` and ran
/// the second half of `x;echo INJECTED` as a command. The element is exactly
/// what `ssh` should receive when spawned without a local shell (`attach
/// --exec`, the cockpit); a line printed for pasting additionally goes through
/// [`attach_display`].
///
/// # Errors
///
/// Returns [`SessionError::MalformedName`] for control characters or
/// [`SessionError::ZellijOptionLikeName`] when a zellij name begins with `-`.
#[must_use = "the constructed command must be used"]
pub fn attach_command(
    backend: Backend,
    addr: &str,
    session: &str,
    user: Option<&str>,
) -> Result<Vec<String>, SessionError> {
    check_attach_name(backend, session)?;
    let mut argv = vec!["ssh".to_owned(), "-t".to_owned()];
    if let Some(user) = user {
        argv.push("-l".to_owned());
        argv.push(user.to_owned());
    }
    // `--` before the address: everything after it is a host and a command,
    // never an option. The inventory refuses an `addr` that begins with a dash
    // (`InventoryError::OptionLikeAddress`), and this is the second half of the
    // same rule — the line is printed to be pasted, so it has to be safe in a
    // shell that never consulted the inventory.
    argv.push("--".to_owned());
    argv.push(addr.to_owned());
    argv.push(match backend {
        // tmux spells the target with `-t`, and a bare target is a search, not
        // a name: `-t my` attaches to `mysession` when that is the only prefix
        // match, `-t 'fo*'` is an fnmatch pattern, and a session literally
        // named `=foo` is read as the exact-match request for `foo`. A leading
        // `=` asks for an exact session name (tmux 2.1 and later), and tmux
        // strips exactly one, so `==foo` names `=foo`. The `=` goes inside the
        // quoted word so a login shell never sees it bare (zsh expands `=cmd`).
        //
        // tmux 3.2a resolves a target of the form `$<n>` as a session ID before
        // any name lookup, with or without `=`, so a session named `$0` would
        // otherwise attach to the session whose ID is `$0`. Resolve that exact
        // name first and hand tmux the resulting ID; ordinary names keep the
        // simple exact-target form above.
        Backend::Tmux if is_numeric_tmux_name(session) => {
            let lookup = tmux_numeric_name_id(session);
            let missing = login_shell_word(&format!("no tmux session named {session}"));
            let script = format!(
                "SD_TMUX_SESSION_ID=$({lookup}); \
                 test -n \"$SD_TMUX_SESSION_ID\" || printf '%s\\n' {missing} >&2; \
                 test -n \"$SD_TMUX_SESSION_ID\" || exit 1; \
                 exec tmux attach -t \"=$SD_TMUX_SESSION_ID\""
            );
            format!("sh -c {}", login_shell_word(&script))
        }
        Backend::Tmux => format!(
            "tmux attach -t {}",
            login_shell_word(&format!("={session}"))
        ),
        // zellij takes the name positionally. Its `--` starts an initial
        // command rather than ending options, so a name that begins with `-`
        // cannot be attached by name at all; `check_attach_name` refused it
        // above rather than letting zellij read it as an option.
        Backend::Zellij => format!("zellij attach {}", login_shell_word(session)),
    });
    Ok(argv)
}

/// Builds the argv for handing a local terminal to a multiplexer.
///
/// A local host must be handed `tmux` or `zellij` directly: constructing an
/// `ssh` command for it would route an inventory alias back through the network
/// and could attach a different account's session. Ordinary tmux names use the
/// exact-name target form. A tmux name shaped like `$<n>` needs one bounded
/// lookup through [`crate::transport::Transport`] first, because tmux treats
/// that spelling as a numeric session ID even when it is prefixed with `=`.
/// zellij takes the literal name as its positional argument and needs no
/// lookup.
///
/// Numeric-name lookup has a fixed ten-second deadline. The lookup is
/// deliberately done through the transport rather than by
/// spawning a local command here. This keeps local and SSH session listings on
/// the same target and leaves connection, timeout and failure classification at
/// the transport seam. The returned vector is suitable for a direct
/// `Command::exec`/`Command::status` handoff; it contains no shell wrapper.
///
/// # Errors
///
/// Returns [`SessionError::NotLocal`] for an SSH host, [`SessionError::MalformedName`]
/// for a name no multiplexer could have produced, [`SessionError::NoSuchSession`]
/// when a numeric-looking name is absent, or [`SessionError::Transport`] when
/// the lookup could not be completed.
#[cfg(feature = "system")]
pub async fn local_attach_argv(
    transport: &dyn crate::transport::Transport,
    host: &crate::Host,
    backend: Backend,
    session: &str,
) -> Result<Vec<String>, SessionError> {
    local_attach_argv_with_timeout(
        transport,
        host,
        backend,
        session,
        LOCAL_ATTACH_LOOKUP_TIMEOUT,
    )
    .await
}

#[cfg(feature = "system")]
const LOCAL_ATTACH_LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);

#[cfg(feature = "system")]
async fn local_attach_argv_with_timeout(
    transport: &dyn crate::transport::Transport,
    host: &crate::Host,
    backend: Backend,
    session: &str,
    lookup_timeout: Duration,
) -> Result<Vec<String>, SessionError> {
    check_attach_name(backend, session)?;
    if !host.local {
        return Err(SessionError::NotLocal {
            host: host.name.clone(),
        });
    }

    match backend {
        Backend::Zellij => Ok(vec![
            "zellij".to_owned(),
            "attach".to_owned(),
            session.to_owned(),
        ]),
        Backend::Tmux => {
            let target = if is_numeric_tmux_name(session) {
                let lookup = tmux_numeric_name_id(session);
                let outcome = tokio::time::timeout(
                    lookup_timeout,
                    transport.exec_with_limit(host, &lookup, None, 4096),
                )
                .await
                .map_err(|_| SessionError::Transport {
                    host: host.name.clone(),
                    name: session.to_owned(),
                    source: crate::transport::TransportError::TimedOut {
                        host: host.name.clone(),
                        timeout_ms: u64::try_from(lookup_timeout.as_millis()).unwrap_or(u64::MAX),
                    },
                })?
                .map_err(|source| SessionError::Transport {
                    host: host.name.clone(),
                    name: session.to_owned(),
                    source,
                })?;
                if outcome.truncated {
                    return Err(SessionError::Transport {
                        host: host.name.clone(),
                        name: session.to_owned(),
                        source: crate::transport::TransportError::PostSpawnFailed {
                            host: host.name.clone(),
                            message: "tmux session-name lookup exceeded its output limit"
                                .to_owned(),
                        },
                    });
                }
                let id = outcome.stdout.trim();
                // The lookup prints one tmux session ID (`$<n>`). Requiring
                // that shape prevents a target-side command or a malformed
                // custom transport from turning arbitrary output into an argv
                // element.
                if outcome.exit != Some(0)
                    || !is_numeric_tmux_name(id)
                    || id.contains(char::is_whitespace)
                {
                    return Err(SessionError::NoSuchSession {
                        name: session.to_owned(),
                        host: host.name.clone(),
                    });
                }
                format!("={id}")
            } else {
                format!("={session}")
            };
            Ok(vec![
                "tmux".to_owned(),
                "attach".to_owned(),
                "-t".to_owned(),
                target,
            ])
        }
    }
}

/// Renders an attach argv as one line a person can paste into their own shell.
///
/// [`crate::render::sh_display`] is the plan-line renderer and assumes `sh`.
/// An attach line is pasted into whatever interactive shell the person uses,
/// and the remote command element of [`attach_command`] contains quotes and,
/// for some names, backslashes — exactly the bytes where fish and sh disagree.
/// So each element that is not a plain word is quoted with the same
/// login-shell rule the remote element itself uses, and the line reproduces
/// the argv in sh, bash, dash, zsh and fish alike.
#[must_use]
pub fn attach_display<S: AsRef<str>>(argv: &[S]) -> String {
    argv.iter()
        .map(|word| {
            let word = word.as_ref();
            // The same short allowlist the plan renderer uses: absent bytes
            // are quoted, which is at worst noisy. A leading `=` is quoted
            // too, because zsh expands `=name` to the path of `name`.
            let bare = !word.is_empty()
                && !word.starts_with('=')
                && word
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "_@%+=:,./-".contains(c));
            if bare {
                word.to_owned()
            } else {
                login_shell_word(word)
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    /// Synthetic `tmux` and `zellij` listings exercise both parser formats.
    const REAL_LISTING: &str = "now\t1700000000\ntmux\t1699999900\t0\t1\tsample-tmux-one\ntmux\t1699999800\t1\t3\tsample-tmux-two\nzellij\tsample-zellij-active [Created 27days 20h 48m 49s ago] (current)\nzellij\tsample-zellij-idle [Created 2s ago] \n";

    #[test]
    fn a_synthetic_listing_from_both_backends_parses() {
        let sessions = parse_list(REAL_LISTING, 0);
        assert_eq!(sessions.len(), 4);

        // Sorted by backend then name, so two runs of `sessions` on an
        // unchanged host print the same thing in the same order.
        assert_eq!(sessions[0].backend, Backend::Zellij);
        assert_eq!(sessions[0].name, "sample-zellij-active");
        assert!(sessions[0].attached, "(current) is an attachment");
        assert!(!sessions[0].exited);
        // Synthetic relative age exercises every Zellij duration unit.
        let age = 27 * 86_400 + 20 * 3_600 + 48 * 60 + 49;
        assert_eq!(sessions[0].created_unix, Some(1_700_000_000 - age));

        assert_eq!(sessions[1].name, "sample-zellij-idle");
        assert_eq!(sessions[1].created_unix, Some(1_700_000_000 - 2));
        assert!(!sessions[1].attached);

        assert_eq!(sessions[2].backend, Backend::Tmux);
        assert_eq!(sessions[2].name, "sample-tmux-one");
        assert_eq!(sessions[2].created_unix, Some(1_699_999_900));
        assert!(!sessions[2].attached);
        assert_eq!(sessions[2].windows, Some(1));

        assert!(sessions[3].attached, "session_attached=1 is attached");
        assert_eq!(sessions[3].windows, Some(3));
    }

    #[test]
    fn a_zellij_session_is_attached_when_a_client_is_on_it() {
        // `list-sessions` cannot answer this: its `(current)` marks the session
        // the command is running inside, which over SSH is none of them. Every
        // zellij session therefore reported `attached: false` — the wrong
        // answer in the one direction that matters, since the question
        // `list_sessions` exists for is "is somebody already on that machine".
        let stdout = "now\t100\n\
                      zellij\tbusy [Created 5s ago]\n\
                      zellij\tidle [Created 6s ago]\n\
                      zellij-clients\t1\tbusy\n\
                      zellij-clients\t0\tidle\n";
        let sessions = parse_list(stdout, 0);
        let busy = sessions.iter().find(|s| s.name == "busy").unwrap();
        let idle = sessions.iter().find(|s| s.name == "idle").unwrap();
        assert!(busy.attached, "one client is an attachment");
        assert!(!idle.attached);
    }

    #[test]
    fn a_session_with_no_client_line_keeps_what_the_listing_said() {
        // An older target, or one where `action list-clients` failed. The
        // listing's own signal is the floor rather than a reason to invent a
        // count nobody produced.
        let stdout = "now\t100\nzellij\there [Created 5s ago] (current)\n";
        let sessions = parse_list(stdout, 0);
        assert!(sessions[0].attached);
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_client_query_keeps_what_the_zellij_listing_said() {
        // A zellij without `action list-clients`, or one that refused it,
        // printed nothing; `wc -l` still counted that as zero clients, which
        // overrode the listing's `(current)` and reported the session detached.
        let bin = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-zellij-clients-fail-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&bin).unwrap();
        crate::test_exec::install_executable(bin.join("tmux"), "#!/bin/sh\nexit 0\n");
        crate::test_exec::install_executable(
            bin.join("zellij"),
            "#!/bin/sh\n\
             if [ \"$1\" = list-sessions ]; then\n\
               printf '%s\\n' 'here [Created 5s ago] (current)'\n\
               exit 0\n\
             fi\n\
             exit 1\n",
        );
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let out = std::process::Command::new("sh")
            .args(["-c", &list_script()])
            .env("PATH", path)
            .output()
            .unwrap();
        std::fs::remove_dir_all(&bin).unwrap();
        let stdout = String::from_utf8(out.stdout).unwrap();
        assert!(out.status.success(), "listing: {stdout:?}");
        let sessions = parse_list(&stdout, 0);
        assert_eq!(sessions.len(), 1, "listing: {stdout:?}");
        assert!(sessions[0].attached, "listing: {stdout:?}");
    }

    #[test]
    fn an_exited_zellij_session_is_not_a_running_one() {
        // zellij keeps exited sessions listed so they can be resurrected. A
        // fleet view that cannot tell the difference reports idle machines as
        // busy, which is the opposite of what a scheduler wants to hear.
        let sessions = parse_list(
            "now\t100\nzellij\told [Created 5s ago] (EXITED - attach to resurrect)\n",
            0,
        );
        assert_eq!(sessions.len(), 1);
        assert!(sessions[0].exited);
        assert!(!sessions[0].attached);
    }

    #[test]
    fn a_host_with_no_multiplexer_answers_rather_than_failing() {
        // "No sessions" and "no zellij installed" are the same answer to the
        // question being asked, and neither is an error.
        assert!(parse_list("now\t100\n", 0).is_empty());
        assert!(parse_list("", 0).is_empty());
    }

    #[test]
    fn the_targets_clock_is_used_and_never_this_machines() {
        // A zellij age is relative to the target's present. Mixing in the
        // client's clock gives sessions creation times in the future, which is
        // the sort of wrong that looks like a bug in the multiplexer.
        let sessions = parse_list("now\t5000\nzellij\ta [Created 1000s ago] \n", 99);
        assert_eq!(sessions[0].created_unix, Some(4_000));
        // Only with no answer from the target does the fallback apply.
        let sessions = parse_list("zellij\ta [Created 10s ago] \n", 99);
        assert_eq!(sessions[0].created_unix, Some(89));
    }

    #[test]
    fn a_session_name_containing_a_tab_cannot_shift_the_other_fields() {
        // Which is why the name is last. It is a hostile case rather than a
        // likely one, but the cost of being right about it is field ordering.
        let sessions = parse_list("now\t100\ntmux\t50\t0\t2\tone\ttwo\n", 0);
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].name, "one\ttwo");
        assert_eq!(sessions[0].created_unix, Some(50));
        assert_eq!(sessions[0].windows, Some(2));
    }

    #[test]
    fn ages_parse_in_every_shape_zellij_writes_them() {
        assert_eq!(parse_age("2s"), Some(2));
        assert_eq!(parse_age("47m 3s"), Some(47 * 60 + 3));
        assert_eq!(parse_age("20h 47m 3s"), Some(20 * 3_600 + 47 * 60 + 3));
        assert_eq!(parse_age("1day 1h"), Some(86_400 + 3_600));
        assert_eq!(parse_age("27days 20h"), Some(27 * 86_400 + 20 * 3_600));
        // Nothing numeric is not an age of zero; it is not an age.
        assert_eq!(parse_age(""), None);
        assert_eq!(parse_age("just now"), None);
    }

    #[test]
    fn a_peek_never_attaches_and_never_moves_anybody_s_focus() {
        // The whole reason this verb is safe for an agent to call. `-p` prints;
        // `dump-screen` writes a file. Neither joins the session, and neither
        // sends it a key.
        let tmux = peek_script(Backend::Tmux, "work", 50);
        assert!(tmux.contains("capture-pane -p"), "{tmux}");
        assert!(!tmux.contains("attach"), "{tmux}");
        assert!(!tmux.contains("send-keys"), "{tmux}");

        let zellij = peek_script(Backend::Zellij, "work", 50);
        assert!(zellij.contains("action dump-screen"), "{zellij}");
        assert!(!zellij.contains("attach"), "{zellij}");
        assert!(!zellij.contains("write-chars"), "{zellij}");
        // The private scratch files hold whatever the person was looking at.
        assert!(zellij.contains("umask 077"), "{zellij}");
        assert!(zellij.contains("rm -f"), "{zellij}");
        assert!(zellij.contains("rmdir"), "{zellij}");
    }

    #[test]
    fn a_peek_speaks_both_zellij_spellings_of_dump_screen() {
        // 0.45 takes `--path`, 0.42 takes the positional, and each rejects the
        // other's. A fleet has both versions on it, so the script carries both
        // and lets the older one answer only when the newer one is not there.
        let zellij = peek_script(Backend::Zellij, "work", 50);
        assert!(zellij.contains("dump-screen --path \"$SD_T\""), "{zellij}");
        assert!(zellij.contains("dump-screen \"$SD_T\""), "{zellij}");
        // Newest first: the positional is the spelling on its way out.
        let new = zellij.find("--path \"$SD_T\"").expect("the 0.45 spelling");
        let old = zellij
            .find("dump-screen \"$SD_T\"")
            .expect("the 0.42 spelling");
        assert!(new < old, "the 0.45 spelling is tried first:\n{zellij}");
    }

    #[test]
    fn a_dash_led_zellij_name_is_bound_to_its_option_in_a_peek() {
        // Attach refuses such a name, since zellij reads a bare `-work` as an
        // option. A peek can still read the session, because every use of the
        // name is joined to `--session=` and so can only be that option's value.
        let script = peek_script(Backend::Zellij, "-work", 10);
        let uses = script.matches("'-work'").count();
        assert!(uses > 0, "{script}");
        assert_eq!(
            script.matches("--session='-work'").count(),
            uses,
            "{script}"
        );
    }

    #[test]
    fn a_session_name_is_quoted_and_never_interpolated() {
        // Names reach here from agents and from HTTP requests.
        let script = peek_script(Backend::Tmux, "work; rm -rf ~", 10);
        assert!(script.contains(r"-t '=work; rm -rf ~:'"), "{script}");
        let script = peek_script(Backend::Zellij, "it's", 10);
        assert!(script.contains(r"'it'\''s'"), "{script}");
    }

    #[test]
    fn every_generated_script_parses_as_posix_sh() {
        use std::io::Write as _;
        use std::process::{Command, Stdio};

        let parses = |script: &str| {
            let mut child = Command::new("sh")
                .arg("-n")
                .stdin(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            child
                .stdin
                .as_mut()
                .unwrap()
                .write_all(script.as_bytes())
                .unwrap();
            let out = child.wait_with_output().unwrap();
            if !out.status.success() {
                eprintln!(
                    "{}\n--- script ---\n{script}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
            out.status.success()
        };
        assert!(parses(&list_script()));
        assert!(parses(&peek_script(Backend::Tmux, "a", 10)));
        assert!(parses(&peek_script(Backend::Tmux, "$0", 10)));
        assert!(parses(&peek_script(Backend::Zellij, "a", 10)));
    }

    #[test]
    fn a_target_needs_both_halves() {
        assert_eq!(split_target("edge/work").unwrap(), ("edge", "work"));
        // First slash: a host name has none, a session name might.
        assert_eq!(split_target("edge/a/b").unwrap(), ("edge", "a/b"));
        assert!(split_target("edge").is_err());
        assert!(split_target("/work").is_err());
        assert!(split_target("edge/").is_err());
    }

    #[test]
    fn the_attach_line_is_the_one_a_person_would_have_typed() {
        // The remote command is one argv element: ssh joins every word after
        // the address with spaces and the login shell splits them again, so
        // only a single pre-quoted word says exactly what was meant.
        assert_eq!(
            attach_command(Backend::Zellij, "edge", "work", None).unwrap(),
            vec!["ssh", "-t", "--", "edge", "zellij attach 'work'"]
        );
        // tmux spells its target with a flag; getting this wrong prints a line
        // that looks right and does not work. The `=` asks tmux for an exact
        // session name rather than a prefix or a pattern.
        assert_eq!(
            attach_command(Backend::Tmux, "queue1", "run", None).unwrap(),
            vec!["ssh", "-t", "--", "queue1", "tmux attach -t '=run'"]
        );
    }

    #[test]
    fn a_login_name_reaches_the_printed_command() {
        // spacedeck connects as `defaults.user` when ssh_config names none. A
        // printed `ssh -t <addr>` logs in as whoever runs it, which on a fleet
        // where those differ is a different account — and the sessions just
        // listed live in the first one's $HOME.
        assert_eq!(
            attach_command(Backend::Tmux, "queue1", "run", Some("alice")).unwrap(),
            vec![
                "ssh",
                "-t",
                "-l",
                "alice",
                "--",
                "queue1",
                "tmux attach -t '=run'"
            ]
        );
    }

    /// Session names that each break a naive join in at least one shell.
    ///
    /// The first six are the cases. The backslash variants are the ones
    /// that separate fish from POSIX: fish honours `\\` and `\'` inside single
    /// quotes, so `'a\\b'` is `a\b` there and a trailing backslash would
    /// escape the closing quote.
    const HOSTILE_NAMES: &[&str] = &[
        "plain",
        "my run",
        "x;echo INJECTED",
        "a'b",
        "$HOME",
        r"back\slash",
        r"trail\",
        r"a\\b",
        r"a\'b",
        "'",
        "q\"uote",
        "$(echo INJECTED)",
        "`echo INJECTED`",
        "~root",
        "*",
        "{a,b}",
        "x|echo INJECTED&",
        "%self",
        "!!",
        "-c",
        "--help",
        "=ls",
    ];

    /// Shells present on this machine that an attach line must survive, each
    /// with the flags that make it run one string without reading rc files.
    fn shells_under_test() -> Vec<(&'static str, &'static [&'static str])> {
        let candidates: &[(&str, &[&str])] = &[
            ("sh", &["-c"]),
            ("dash", &["-c"]),
            ("bash", &["--norc", "--noprofile", "-c"]),
            ("zsh", &["-f", "-c"]),
            ("fish", &["--no-config", "-c"]),
        ];
        let found: Vec<_> = candidates
            .iter()
            .copied()
            .filter(|(shell, _)| {
                std::process::Command::new("sh")
                    .args(["-c", &format!("command -v {shell}")])
                    .output()
                    .is_ok_and(|out| out.status.success())
            })
            .collect();
        assert!(
            found.iter().any(|(shell, _)| *shell == "sh"),
            "sh is required to test the attach line"
        );
        eprintln!(
            "attach quoting verified under: {:?}",
            found.iter().map(|(shell, _)| *shell).collect::<Vec<_>>()
        );
        found
    }

    /// A private directory holding stub `tmux`, `zellij` and `ssh` programs
    /// that print their argv NUL-separated and nothing else.
    fn stub_bin() -> std::path::PathBuf {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-attach-stub-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir(&dir).unwrap();
        for program in ["tmux", "zellij", "ssh"] {
            let path = dir.join(program);
            crate::test_exec::install_executable(&path, "#!/bin/sh\nprintf '%s\\0' \"$@\"\n");
        }
        dir
    }

    /// Runs `line` the way `shell -c` would and returns the stub's stdout.
    fn run_through(shell: &str, flags: &[&str], line: &str, bin: &std::path::Path) -> Vec<u8> {
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let out = std::process::Command::new(shell)
            .args(flags)
            .arg(line)
            .env("PATH", path)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{shell} failed on {line:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        out.stdout
    }

    fn nul_joined<S: AsRef<str>>(words: &[S]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for word in words {
            bytes.extend_from_slice(word.as_ref().as_bytes());
            bytes.push(0);
        }
        bytes
    }

    /// A private tmux server and all of the state directories its process can
    /// consult. Dropping it kills the scratch server before removing its root,
    /// including when an assertion aborts the test early.
    struct TmuxScratch {
        dir: std::path::PathBuf,
        home: std::path::PathBuf,
        xdg_config: std::path::PathBuf,
        xdg_cache: std::path::PathBuf,
        xdg_state: std::path::PathBuf,
        tmp: std::path::PathBuf,
        socket: std::path::PathBuf,
        tmux: String,
    }

    impl TmuxScratch {
        fn new(tmux: &str) -> Self {
            use std::os::unix::fs::PermissionsExt as _;
            use std::sync::atomic::{AtomicUsize, Ordering};

            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let dir = spacedeck_test_support::scratch_root().join(format!(
                "spacedeck-session-tmux-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&dir).unwrap();
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            let home = dir.join("home");
            let xdg_config = dir.join("xdg-config");
            let xdg_cache = dir.join("xdg-cache");
            let xdg_state = dir.join("xdg-state");
            let tmp = dir.join("tmp");
            for path in [&home, &xdg_config, &xdg_cache, &xdg_state, &tmp] {
                std::fs::create_dir(path).unwrap();
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
            Self {
                socket: dir.join("sock"),
                dir,
                home,
                xdg_config,
                xdg_cache,
                xdg_state,
                tmp,
                tmux: tmux.to_owned(),
            }
        }

        fn command(&self) -> std::process::Command {
            let mut command = std::process::Command::new(&self.tmux);
            command
                .arg("-f")
                .arg("/dev/null")
                .arg("-S")
                .arg(&self.socket)
                .env_remove("TMUX")
                .env("HOME", &self.home)
                .env("XDG_CONFIG_HOME", &self.xdg_config)
                .env("XDG_CACHE_HOME", &self.xdg_cache)
                .env("XDG_STATE_HOME", &self.xdg_state)
                .env("TMPDIR", &self.tmp);
            command
        }

        fn private_env(&self, command: &mut std::process::Command) {
            command
                .env("HOME", &self.home)
                .env("XDG_CONFIG_HOME", &self.xdg_config)
                .env("XDG_CACHE_HOME", &self.xdg_cache)
                .env("XDG_STATE_HOME", &self.xdg_state)
                .env("TMPDIR", &self.tmp)
                .env_remove("TMUX");
        }

        fn run(&self, args: &[&str]) -> std::process::Output {
            self.command().args(args).output().unwrap()
        }
    }

    impl Drop for TmuxScratch {
        fn drop(&mut self) {
            let _ = self.command().arg("kill-server").output();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[test]
    fn the_remote_multiplexer_receives_the_session_name_and_nothing_else() {
        // What ssh does with the words after the address: join them with
        // spaces and hand the string to the login shell's `-c`.
        let bin = stub_bin();
        for (shell, flags) in shells_under_test() {
            for &name in HOSTILE_NAMES {
                for backend in [Backend::Tmux, Backend::Zellij] {
                    if backend == Backend::Zellij && name.starts_with('-') {
                        continue;
                    }
                    let argv = attach_command(backend, "edge", name, Some("alice")).unwrap();
                    let address = argv.iter().position(|word| word == "--").unwrap() + 1;
                    assert_eq!(argv[address], "edge");
                    let remote = argv[address + 1..].join(" ");
                    let target = format!("={name}");
                    let expected: Vec<&str> = match backend {
                        Backend::Tmux => vec!["attach", "-t", &target],
                        Backend::Zellij => vec!["attach", name],
                    };
                    assert_eq!(
                        run_through(shell, flags, &remote, &bin),
                        nul_joined(&expected),
                        "{shell} -c {remote:?} did not attach to exactly {name:?}"
                    );
                }
            }
        }
        let _ = std::fs::remove_dir_all(&bin);
    }

    #[test]
    fn a_numeric_tmux_name_lookup_survives_supported_shells() {
        // The lookup is itself part of the remote command, so it must survive
        // the same login-shell reparse as an ordinary quoted name. The stub
        // gives `$0` the unrelated ID `$9`; the command must hand that ID to
        // tmux after matching the literal name.
        let bin = stub_bin();
        let tmux = bin.join("tmux");
        crate::test_exec::install_executable(
            &tmux,
            "#!/bin/sh\nif [ \"$1\" = list-sessions ]; then printf '%s\\n' '$9|$0'; exit 0; fi\nif [ \"$1\" = attach ]; then printf '%s\\0' \"$@\"; exit 0; fi\nexit 97\n",
        );

        for (shell, flags) in shells_under_test() {
            let argv = attach_command(Backend::Tmux, "edge", "$0", Some("alice")).unwrap();
            let address = argv.iter().position(|word| word == "--").unwrap() + 1;
            let remote = argv[address + 1..].join(" ");
            assert_eq!(
                run_through(shell, flags, &remote, &bin),
                nul_joined(&["attach", "-t", "=$9"]),
                "{shell} -c {remote:?} did not resolve the literal $0 name"
            );
            let line = attach_display(&argv);
            assert_eq!(
                run_through(shell, flags, &line, &bin),
                nul_joined(&argv[1..]),
                "{shell} -c {line:?} did not preserve the dynamic remote command"
            );
        }
        let _ = std::fs::remove_dir_all(&bin);
    }

    #[test]
    fn a_numeric_tmux_attach_uses_one_lookup_before_handoff() {
        // A rename between two independent lookups must not turn the final
        // target into an empty or current-session target. The stub exposes the
        // literal name once, then exposes no sessions; one captured ID still
        // reaches attach exactly.
        use std::os::unix::fs::PermissionsExt as _;

        let bin = stub_bin();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o700)).unwrap();
        let state = bin.join("lookup-used");
        let tmux = bin.join("tmux");
        let state = crate::render::sh_quote(&state.display().to_string());
        crate::test_exec::install_executable(
            &tmux,
            format!(
                "#!/bin/sh\nif [ \"$1\" = list-sessions ]; then if [ -e {state} ]; then exit 0; fi; : > {state}; printf '%s\\n' '$9|$0'; exit 0; fi\nif [ \"$1\" = attach ]; then printf '%s\\0' \"$@\"; exit 0; fi\nexit 97\n"
            ),
        );

        let argv = attach_command(Backend::Tmux, "edge", "$0", None).unwrap();
        let address = argv.iter().position(|word| word == "--").unwrap() + 1;
        let remote = argv[address + 1..].join(" ");
        assert_eq!(
            run_through("sh", &["-c"], &remote, &bin),
            nul_joined(&["attach", "-t", "=$9"])
        );
        let _ = std::fs::remove_dir_all(&bin);
    }

    #[test]
    fn the_printed_attach_line_pastes_as_the_same_argv() {
        // The text face prints the argv for a person to paste into whatever
        // shell they are sitting in, which is not necessarily sh.
        let bin = stub_bin();
        for (shell, flags) in shells_under_test() {
            for &name in HOSTILE_NAMES {
                let argv = attach_command(Backend::Tmux, "edge", name, Some("alice")).unwrap();
                let line = attach_display(&argv);
                assert_eq!(
                    run_through(shell, flags, &line, &bin),
                    nul_joined(&argv[1..]),
                    "{shell} -c {line:?} did not reproduce {argv:?}"
                );
            }
        }
        let _ = std::fs::remove_dir_all(&bin);
    }

    #[test]
    fn a_tmux_attach_target_names_exactly_one_session() {
        // A bare `-t my` is a prefix match in tmux, `-t =foo` strips the `=`
        // and asks for `foo`, and a pattern character is a pattern: the target
        // the attach line hands tmux has to be the exact-match form. Checked
        // against the real tmux on this machine, on a private socket in a
        // scratch directory so no server the operator runs is ever touched.
        let Ok(found) = std::process::Command::new("sh")
            .args(["-c", "command -v tmux"])
            .output()
        else {
            return;
        };
        let tmux = String::from_utf8_lossy(&found.stdout).trim().to_owned();
        if !found.status.success() || tmux.is_empty() {
            eprintln!("tmux is not installed; exact-target check skipped");
            return;
        }
        let scratch = TmuxScratch::new(&tmux);
        let socket = &scratch.socket;
        let server = |args: &[&str]| scratch.run(args);
        // `mysession` is the prefix trap; `=foo` is the name tmux would read
        // as an exact match for `foo`; `fo*` would be a pattern for `foo`.
        // The literal `$0` is created after the first session, so it cannot be
        // the server's `$0` session id. `$999` is absent but must not fall
        // back to the session whose id is `$0`.
        for name in ["mysession", "=foo", "foo", "a run", "$0"] {
            let made = server(&["new-session", "-d", "-s", name]);
            assert!(
                made.status.success(),
                "tmux new-session {name:?}: {}",
                String::from_utf8_lossy(&made.stderr)
            );
        }

        // A stub `tmux` that turns `attach -t <target>` into a read of which
        // session that target resolves to, on the private socket only.
        let bin = scratch.dir.join("bin");
        std::fs::create_dir(&bin).unwrap();
        let stub = bin.join("tmux");
        crate::test_exec::install_executable(
            &stub,
            format!(
                "#!/bin/sh\nif [ \"$1\" = attach ]; then shift; exec {} -S {} list-windows \"$@\" -F '#{{session_name}}'; fi\nexec {} -S {} \"$@\"\n",
                crate::render::sh_quote(&tmux),
                crate::render::sh_quote(&socket.display().to_string()),
                crate::render::sh_quote(&tmux),
                crate::render::sh_quote(&socket.display().to_string()),
            ),
        );
        let resolve = |name: &str| {
            let argv = attach_command(Backend::Tmux, "edge", name, None).unwrap();
            let path = format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            );
            let mut command = std::process::Command::new("sh");
            command.args(["-c", argv.last().unwrap()]).env("PATH", path);
            scratch.private_env(&mut command);
            let out = command.output().unwrap();
            if name == "$999" {
                assert!(!out.status.success());
                assert!(
                    String::from_utf8_lossy(&out.stderr).contains(name),
                    "missing attach target error omitted {name:?}: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
            out.status
                .success()
                .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
        };

        let outcomes = [
            ("my", resolve("my")),
            ("mysession", resolve("mysession")),
            ("=foo", resolve("=foo")),
            ("foo", resolve("foo")),
            ("fo*", resolve("fo*")),
            ("a run", resolve("a run")),
            ("$0", resolve("$0")),
            ("$999", resolve("$999")),
        ];
        assert_eq!(
            outcomes,
            [
                ("my", None),
                ("mysession", Some("mysession".to_owned())),
                ("=foo", Some("=foo".to_owned())),
                ("foo", Some("foo".to_owned())),
                ("fo*", None),
                ("a run", Some("a run".to_owned())),
                ("$0", Some("$0".to_owned())),
                ("$999", None),
            ]
        );
    }

    #[test]
    fn a_tmux_peek_reads_exactly_the_named_session() {
        // `capture-pane -t my` is a prefix match that reads `mysession`'s
        // pane, and a bare `=name` is not accepted as a pane target at all
        // (`can't find pane`) — only `=name:` asks for exactly that session's
        // active pane. Checked against the real tmux on a private socket in a
        // scratch directory, with no config file, so no server or setting the
        // operator has is touched.
        let Ok(found) = std::process::Command::new("sh")
            .args(["-c", "command -v tmux && command -v base64"])
            .output()
        else {
            return;
        };
        let tmux = String::from_utf8_lossy(&found.stdout)
            .lines()
            .next()
            .unwrap_or_default()
            .trim()
            .to_owned();
        if !found.status.success() || tmux.is_empty() {
            eprintln!("tmux or base64 is not installed; exact peek target check skipped");
            return;
        }
        let scratch = TmuxScratch::new(&tmux);
        let socket = &scratch.socket;
        let server = |args: &[&str]| {
            let mut command = scratch.command();
            command.env("SHELL", "/bin/sh");
            command.args(args).output().unwrap()
        };
        // `mysession` is the prefix trap for `my`, and `other` has a window
        // named `my` for a target that falls back to window names.
        for (name, window, mark) in [
            ("mysession", "w", "MYSESSION"),
            ("other", "my", "OTHERWINDOW"),
            ("=foo", "w", "EQFOO"),
            ("foo", "w", "FOO"),
            ("a run", "w", "ARUN"),
            ("$0", "w", "DOLLAR0"),
        ] {
            let command = format!("printf {mark}; exec sleep 600");
            let made = server(&["new-session", "-d", "-s", name, "-n", window, &command]);
            assert!(
                made.status.success(),
                "tmux new-session {name:?}: {}",
                String::from_utf8_lossy(&made.stderr)
            );
        }

        let bin = scratch.dir.join("bin");
        std::fs::create_dir(&bin).unwrap();
        let stub = bin.join("tmux");
        crate::test_exec::install_executable(
            &stub,
            format!(
                "#!/bin/sh\nexec {} -f /dev/null -S {} \"$@\"\n",
                crate::render::sh_quote(&tmux),
                crate::render::sh_quote(&socket.display().to_string()),
            ),
        );
        let peek = |name: &str| {
            let path = format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            );
            let mut command = std::process::Command::new("sh");
            command
                .args(["-c", &peek_script(Backend::Tmux, name, 1000)])
                .env("PATH", path);
            scratch.private_env(&mut command);
            let out = command.output().unwrap();
            if !out.status.success() {
                if name == "$999" || name == "my" {
                    assert!(
                        String::from_utf8_lossy(&out.stderr).contains(name),
                        "missing peek target error omitted {name:?}: {}",
                        String::from_utf8_lossy(&out.stderr)
                    );
                }
                return None;
            }
            let pane = parse_peek(&String::from_utf8_lossy(&out.stdout), "here").unwrap();
            Some(String::from_utf8_lossy(&pane).trim().to_owned())
        };
        // The panes print asynchronously; wait until the last one has.
        for _ in 0..50 {
            if peek("a run") == Some("ARUN".to_owned()) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        let outcomes = ["my", "mysession", "=foo", "foo", "a run", "$0", "$999"]
            .map(|name| (name, peek(name)));
        assert_eq!(
            outcomes,
            [
                // No session is named exactly `my`. The read fails rather than
                // passing off a failed capture as an empty pane.
                ("my", None),
                ("mysession", Some("MYSESSION".to_owned())),
                ("=foo", Some("EQFOO".to_owned())),
                ("foo", Some("FOO".to_owned())),
                ("a run", Some("ARUN".to_owned())),
                ("$0", Some("DOLLAR0".to_owned())),
                ("$999", None),
            ]
        );
    }

    #[test]
    fn a_tmux_listing_preserves_fields_under_a_non_utf8_locale() {
        let found = std::process::Command::new("sh")
            .args(["-c", "command -v tmux"])
            .output()
            .expect("spawn shell for tmux locale listing check");
        let tmux = String::from_utf8_lossy(&found.stdout).trim().to_owned();
        if !found.status.success() || tmux.is_empty() {
            eprintln!("tmux is not installed; locale listing check skipped");
            return;
        }
        let scratch = TmuxScratch::new(&tmux);
        for name in ["ascii-session", "literal = café"] {
            let made = scratch.run(&["new-session", "-d", "-s", name]);
            assert!(
                made.status.success(),
                "tmux new-session {name:?}: {}",
                String::from_utf8_lossy(&made.stderr)
            );
        }

        // Run the actual generated listing through a private tmux socket. The
        // zellij stub keeps another installed backend from adding unrelated
        // rows to this tmux-only regression.
        let bin = scratch.dir.join("bin");
        std::fs::create_dir(&bin).unwrap();
        let tmux_stub = bin.join("tmux");
        crate::test_exec::install_executable(
            &tmux_stub,
            format!(
                "#!/bin/sh\nexec {} -f /dev/null -S {} \"$@\"\n",
                crate::render::sh_quote(&tmux),
                crate::render::sh_quote(&scratch.socket.display().to_string()),
            ),
        );
        let zellij_stub = bin.join("zellij");
        crate::test_exec::install_executable(&zellij_stub, "#!/bin/sh\nexit 127\n");

        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let mut command = std::process::Command::new("sh");
        command
            .args(["-c", &list_script()])
            .env("PATH", path)
            .env("LC_ALL", "C")
            .env("LANG", "C");
        scratch.private_env(&mut command);
        let out = command.output().unwrap();
        assert!(
            out.status.success(),
            "list script failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );

        let stdout = String::from_utf8(out.stdout).unwrap();
        let sessions = parse_list(&stdout, 0);
        let names: Vec<_> = sessions
            .iter()
            .map(|session| session.name.as_str())
            .collect();
        assert_eq!(
            names,
            ["ascii-session", "literal = café"],
            "listing: {stdout:?}"
        );
        assert!(sessions.iter().all(|session| {
            session.backend == Backend::Tmux
                && session.created_unix.is_some()
                && session.windows == Some(1)
                && !session.attached
        }));
    }

    #[test]
    fn a_name_with_a_control_character_is_refused() {
        assert!(check_name("work").is_ok());
        assert!(check_name("").is_err());
        assert!(check_name("a\nb").is_err());
    }

    #[test]
    fn zellij_attach_refuses_option_like_names_but_tmux_accepts_them() {
        for name in ["-c", "--help"] {
            assert!(matches!(
                attach_command(Backend::Zellij, "edge", name, None),
                Err(SessionError::ZellijOptionLikeName { name: found }) if found == name
            ));
            assert!(attach_command(Backend::Tmux, "edge", name, None).is_ok());
        }
        assert!(check_name("-c").is_ok());
    }

    #[test]
    fn a_pane_survives_the_round_trip_as_bytes() {
        use base64::Engine as _;

        // A pane is escape sequences and box drawing, not text.
        let pane = b"\x1b[1mheader\x1b[0m\n\xe2\x94\x82 body \xe2\x94\x82\n";
        let encoded = base64::engine::general_purpose::STANDARD.encode(pane);
        assert_eq!(
            parse_peek(&format!("data={encoded}\n"), "edge").unwrap(),
            pane
        );
        assert!(parse_peek("nothing here\n", "edge").is_err());
    }
}

#[cfg(all(test, feature = "system"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod local_attach_tests {
    use super::*;
    use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
    use std::sync::{Arc, Mutex};

    fn host(local: bool) -> crate::Host {
        crate::Host {
            name: "workstation".to_owned(),
            addr: "workstation".to_owned(),
            local,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        }
    }

    #[derive(Clone, Default)]
    struct LookupTransport {
        commands: Arc<Mutex<Vec<String>>>,
    }

    impl Transport for LookupTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a crate::Host,
            command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            let commands = Arc::clone(&self.commands);
            let command = command.to_owned();
            Box::pin(async move {
                commands.lock().unwrap().push(command);
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "$7\n".to_owned(),
                    ..ExecOutcome::default()
                })
            })
        }
    }

    #[derive(Clone)]
    enum Reply {
        Outcome(ExecOutcome),
        Error(TransportError),
        Pending,
    }

    #[derive(Clone)]
    struct ReplyTransport {
        reply: Reply,
    }

    impl ReplyTransport {
        fn outcome(outcome: ExecOutcome) -> Self {
            Self {
                reply: Reply::Outcome(outcome),
            }
        }

        fn error(error: TransportError) -> Self {
            Self {
                reply: Reply::Error(error),
            }
        }

        fn pending() -> Self {
            Self {
                reply: Reply::Pending,
            }
        }
    }

    impl Transport for ReplyTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a crate::Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            match self.reply.clone() {
                Reply::Outcome(outcome) => Box::pin(async move { Ok(outcome) }),
                Reply::Error(error) => Box::pin(async move { Err(error) }),
                Reply::Pending => Box::pin(std::future::pending()),
            }
        }
    }

    #[tokio::test]
    async fn local_zellij_attach_is_literal_direct_argv() {
        let transport = LookupTransport::default();
        let argv = local_attach_argv(&transport, &host(true), Backend::Zellij, "work run")
            .await
            .unwrap();
        assert_eq!(argv, ["zellij", "attach", "work run"]);
        assert!(transport.commands.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn local_tmux_numeric_name_is_resolved_once_through_transport() {
        let transport = LookupTransport::default();
        let argv = local_attach_argv(&transport, &host(true), Backend::Tmux, "$0")
            .await
            .unwrap();
        assert_eq!(argv, ["tmux", "attach", "-t", "=$7"]);
        let commands = transport.commands.lock().unwrap();
        assert_eq!(commands.len(), 1);
        assert!(commands[0].contains("list-sessions"));
        assert!(commands[0].contains("name='$0'"), "{}", commands[0]);
    }

    #[tokio::test]
    async fn local_tmux_lookup_failure_is_typed() {
        let transport = ReplyTransport::error(TransportError::Unreachable {
            host: "workstation".to_owned(),
            message: "test failure".to_owned(),
        });
        let error = local_attach_argv(&transport, &host(true), Backend::Tmux, "$0")
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            SessionError::Transport {
                source: TransportError::Unreachable { ref host, .. },
                ..
            } if host == "workstation"
        ));
    }

    #[tokio::test]
    async fn local_tmux_lookup_truncation_is_typed() {
        let transport = ReplyTransport::outcome(ExecOutcome {
            exit: Some(0),
            stdout: "$7\n".to_owned(),
            truncated: true,
            ..ExecOutcome::default()
        });
        let error = local_attach_argv(&transport, &host(true), Backend::Tmux, "$0")
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            SessionError::Transport {
                source: TransportError::PostSpawnFailed { ref message, .. },
                ..
            } if message.contains("output limit")
        ));
    }

    #[tokio::test]
    async fn local_tmux_lookup_timeout_is_typed() {
        let transport = ReplyTransport::pending();
        let error = local_attach_argv_with_timeout(
            &transport,
            &host(true),
            Backend::Tmux,
            "$0",
            Duration::from_millis(1),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            SessionError::Transport {
                source: TransportError::TimedOut { ref host, timeout_ms: 1 },
                ..
            } if host == "workstation"
        ));
    }

    #[tokio::test]
    async fn local_attach_refuses_ssh_hosts_before_lookup() {
        let transport = LookupTransport::default();
        let error = local_attach_argv(&transport, &host(false), Backend::Tmux, "work")
            .await
            .unwrap_err();
        assert!(matches!(error, SessionError::NotLocal { ref host } if host == "workstation"));
        assert!(transport.commands.lock().unwrap().is_empty());
    }
}
