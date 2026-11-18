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

use std::collections::BTreeMap;
use std::fmt::Write as _;

#[cfg(feature = "system")]
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::render;
#[cfg(feature = "system")]
use crate::transport;
#[cfg(feature = "system")]
use crate::transport::Transport;
#[cfg(feature = "system")]
use crate::transport::TransportError;
use base64::engine::general_purpose;
use std::fmt;
use std::fmt::{Display, Formatter};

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

impl Display for Backend {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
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
    /// A session name was empty.
    #[error("session name must not be empty")]
    EmptyName,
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
        source: TransportError,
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
/// [`SessionError::EmptyName`] for an empty name, or
/// [`SessionError::MalformedName`] for a name containing a control character.
pub fn check_name(name: &str) -> Result<(), SessionError> {
    if name.is_empty() {
        return Err(SessionError::EmptyName);
    }
    if name.chars().any(char::is_control) {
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
    let now = target_clock(stdout).unwrap_or(fallback_now);
    let clients = zellij_client_counts(stdout);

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

/// The target's own clock from the listing's `now` line, if it reported one.
///
/// Zero is what the script prints when `date +%s` fails, so it is no clock.
fn target_clock(stdout: &str) -> Option<u64> {
    let mut now = None;
    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("now\t")
            && let Ok(parsed) = rest.trim().parse::<u64>()
            && parsed > 0
        {
            now = Some(parsed);
        }
    }
    now
}

/// Attached-client counts by zellij session name.
///
/// They arrive on their own lines, keyed by session name, because the listing
/// they belong to cannot carry them. Collected before the listing is read so
/// the order of the two blocks in the script does not matter.
fn zellij_client_counts(stdout: &str) -> BTreeMap<&str, u32> {
    let mut clients = BTreeMap::new();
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
    clients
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

    let flush = |digits: &mut String, unit: &mut String, total: &mut u64| -> Option<bool> {
        if digits.is_empty() {
            unit.clear();
            return Some(false);
        }
        let value: u64 = digits.parse().ok()?;
        let seconds = unit_seconds(unit)?;
        *total = total.saturating_add(value.saturating_mul(seconds));
        digits.clear();
        unit.clear();
        Some(true)
    };

    for ch in text.chars() {
        if ch.is_ascii_digit() {
            if !unit.is_empty() {
                // Not counted toward `saw_any`: the digit just read starts a
                // term that a later flush reports.
                let _ = flush(&mut digits, &mut unit, &mut total)?;
            }
            digits.push(ch);
        } else if ch.is_ascii_alphabetic() {
            unit.push(ch);
        } else {
            saw_any |= flush(&mut digits, &mut unit, &mut total)?;
        }
    }
    saw_any |= flush(&mut digits, &mut unit, &mut total)?;
    saw_any.then_some(total)
}

/// Seconds in one supported age unit, singular or plural.
///
/// zellij formats with `humantime::format_duration`, whose year is 365.25 days
/// and whose month is 30.44.
fn unit_seconds(unit: &str) -> Option<u64> {
    match unit {
        "year" | "years" => Some(31_557_600),
        "month" | "months" => Some(2_630_016),
        "day" | "days" | "d" => Some(86_400),
        "h" | "hour" | "hours" => Some(3_600),
        "m" | "min" | "mins" | "minute" | "minutes" => Some(60),
        "" | "s" | "sec" | "secs" | "second" | "seconds" => Some(1),
        _ => None,
    }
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
    let quoted = render::sh_quote(name);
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
                tmux_capture_script(&mut s, name, &render::sh_quote(&format!("={name}:")), lines);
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
    let failed = render::sh_quote(&format!("tmux could not read the pane of session {name}"));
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
    general_purpose::STANDARD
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
/// Numeric-name lookup has a fixed ten-second deadline; the lookup is a
/// read-only `tmux list-sessions`, so an elapsed deadline is the retryable
/// [`crate::transport::TransportError::ReadTimedOut`]. The lookup is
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
    transport: &dyn Transport,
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
    transport: &dyn Transport,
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
                let id = numeric_tmux_session_id(transport, host, session, lookup_timeout).await?;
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

/// Resolves a numeric-looking tmux session name to its session ID (`$<n>`)
/// through `transport`, within `lookup_timeout`.
#[cfg(feature = "system")]
async fn numeric_tmux_session_id(
    transport: &dyn Transport,
    host: &crate::Host,
    session: &str,
    lookup_timeout: Duration,
) -> Result<String, SessionError> {
    let lookup = tmux_numeric_name_id(session);
    // The lookup only lists sessions, so its deadline is a
    // retryable read deadline, not a command timeout.
    let outcome = transport::within(
        &host.name,
        lookup_timeout,
        transport.exec_with_limit(host, &lookup, None, 4096),
    )
    .await
    .map_err(|source| SessionError::Transport {
        host: host.name.clone(),
        name: session.to_owned(),
        source,
    })?;
    if outcome.truncated {
        return Err(SessionError::Transport {
            host: host.name.clone(),
            name: session.to_owned(),
            source: TransportError::PostSpawnFailed {
                host: host.name.clone(),
                message: "tmux session-name lookup exceeded its output limit".to_owned(),
            },
        });
    }
    let id = outcome.stdout.trim();
    // The lookup prints one tmux session ID (`$<n>`). Requiring
    // that shape prevents a target-side command or a malformed
    // custom transport from turning arbitrary output into an argv
    // element.
    if outcome.exit != Some(0) || !is_numeric_tmux_name(id) || id.contains(char::is_whitespace) {
        return Err(SessionError::NoSuchSession {
            name: session.to_owned(),
            host: host.name.clone(),
        });
    }
    Ok(id.to_owned())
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
#[path = "session/tests.rs"]
mod tests;

#[cfg(all(test, feature = "system"))]
#[path = "session/local_attach_tests.rs"]
mod local_attach_tests;
