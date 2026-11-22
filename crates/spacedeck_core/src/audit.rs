//! The audit trail (03, security model).
//!
//! Every mutating action appends one line to
//! `~/.local/state/spacedeck/audit.jsonl`: who, through which face, what,
//! where, when, and how it turned out. The file is append-only NDJSON so it can
//! be tailed, rotated by ordinary tools, and read by something that was written
//! before the field it does not recognise existed.
//!
//! Secret values never appear here. Job environment values travel on stdin and
//! are written to a mode-0600 file on the target; the audit record
//! names the variables at most, never their contents.

use std::fmt::Write as _;
#[cfg(feature = "system")]
use std::io::Write as _;
#[cfg(feature = "system")]
use std::path::Path;
#[cfg(feature = "system")]
use std::path::PathBuf;
#[cfg(feature = "system")]
use std::time::SystemTime;
#[cfg(feature = "system")]
use std::time::UNIX_EPOCH;

use serde::{Deserialize, Serialize};

#[cfg(feature = "system")]
use crate::contract;
use crate::contract::Summary;
#[cfg(feature = "system")]
use crate::paths;
#[cfg(feature = "system")]
use crate::statedir;
#[cfg(feature = "system")]
use crate::statedir::PruneReport;
#[cfg(feature = "system")]
use crate::statedir::StateLock;
#[cfg(feature = "system")]
use std::collections::VecDeque;
#[cfg(feature = "system")]
use std::env;
#[cfg(feature = "system")]
use std::fs;
#[cfg(feature = "system")]
use std::io;
#[cfg(feature = "system")]
use std::io::ErrorKind;
use std::path;
#[cfg(feature = "system")]
use std::process;

/// Which interface performed the action.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Face {
    /// The command-line interface.
    Cli,
    /// The MCP server.
    Mcp,
    /// The terminal cockpit.
    Tui,
    /// The HTTP surface.
    Server,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// What an MCP client said about itself when it connected.
///
/// Recorded on every action the client takes, because "does the user's
/// client support tasks" should be a line in `spacedeck history --json` and
/// not a question about a vendor's blog post. The
/// extensions are the identifiers the client declared under
/// `capabilities.extensions`; the protocol is the version the two sides
/// settled on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientRecord {
    /// The client's name, as it introduced itself.
    pub name: String,
    /// Its version.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub version: String,
    /// The protocol version negotiated with it.
    pub protocol: String,
    /// The extension identifiers it declared, sorted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extensions: Vec<String>,
    /// The capabilities it declared, sorted, dotted for the ones with a
    /// shape beneath them: `elicitation`, `elicitation.form`,
    /// `elicitation.url`, `roots`, `sampling`.
    ///
    /// A capability is not an extension — it is negotiated at `initialize`
    /// rather than named in a list — but a reader of the trail wants the same
    /// question answered of both: what could this client have been asked to
    /// do? Absent when the client declared none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// One audit record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuditEntry {
    /// Schema identifier, matching the rest of the machine-readable surface.
    pub schema: String,
    /// The record's own name, for `history --replay <id>`.
    ///
    /// The instant in hex and a short tail that separates two records the
    /// same process wrote in the same millisecond. Absent on records written
    /// before it existed, which a replay refuses by name rather than guessing
    /// at.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    /// Milliseconds since the Unix epoch.
    pub at_unix_ms: u64,
    /// The same instant as an RFC 3339 timestamp in UTC, for humans.
    pub at: String,
    /// Which face issued it.
    pub face: Face,
    /// The local user.
    pub actor: String,
    /// The machine the command was issued *from*.
    ///
    /// "Who" is the user and "where" is the hosts a command reached; neither
    /// says which machine typed it. That is ordinarily obvious and on one fleet
    /// it is not: shared home directories can contain entries from several
    /// machines. Job state is keyed by machine id, but this file is not — so
    /// five machines
    /// append to one log and, without this, nothing distinguishes their
    /// entries.
    ///
    /// It is the local hostname, not a machine id: a person reading a log wants
    /// the name they would type.
    pub from: String,
    /// The verb.
    pub action: String,
    /// The host set as written, before expansion.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on: Option<String>,
    /// The hosts it actually reached.
    pub hosts: Vec<String>,
    /// The argv, element by element.
    ///
    /// Recorded as an array rather than a joined string, because the array is
    /// what was executed; joining it would record something that never ran.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub argv: Vec<String>,
    /// Counts, when the action produced any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<Summary>,
    /// Whether the action was only planned.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub plan_only: bool,
    /// Which of the listener's two tokens authorised it.
    ///
    /// `"full"` or `"readonly"`, and never the token itself — this file is
    /// read back by people and by `history`, and a secret in it would be a
    /// secret in every backup of it. Absent for a face that has no
    /// token at all, which is every local one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// The MCP client that issued it, when the face was MCP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<ClientRecord>,
    /// The directory `run` entered on the target, when one was asked for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// The environment variables `run --env` carried, by name and never by
    /// value.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<String>,
    /// The local path of a `run --script`, when the script came from a file.
    ///
    /// Never the body: the MCP and HTTP faces record `--script inline` in
    /// `argv` and nothing else, and a replay refuses those by name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<String>,
    /// A digest of the manifest a `submit` read, so a replay can refuse a file
    /// that has changed since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    /// The record this one re-ran, when it was a replay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_of: Option<String>,
    /// Whether `run --pick` chose `hosts` from `on`, so a replay runs
    /// on the host it chose rather than on everything `on` reaches.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub picked: bool,
}

/// Everything a `run` has to record for `history --replay` to be lossless.
///
/// Borrowed rather than owned because every face is holding these as slices of
/// its own arguments at the moment it records them.
#[derive(Debug, Clone, Copy)]
pub struct RunRecord<'a> {
    /// Which face ran it.
    pub face: Face,
    /// The host-set expression as written.
    pub on: &'a str,
    /// The hosts it resolved to.
    pub hosts: &'a [String],
    /// The command, as it would be typed again.
    pub argv: &'a [String],
    /// The directory the command entered on the target, if any.
    pub cwd: Option<&'a str>,
    /// The names of the environment variables forwarded — never their values,
    /// which are secrets and never enter this file.
    pub env: &'a [String],
    /// The local path of the script that was sent, when one was.
    pub script: Option<&'a str>,
    /// The record this one re-ran, when it was itself a replay.
    pub replay_of: Option<&'a str>,
}

impl AuditEntry {
    /// Builds a record stamped with the current time and user.
    ///
    /// Behind `system`: it reads the clock, which panics on
    /// `wasm32-unknown-unknown`, and the environment, which a browser does not
    /// have. A browser face *reads* the trail and never writes one.
    #[cfg(feature = "system")]
    #[must_use]
    pub fn new(face: Face, action: impl Into<String>) -> Self {
        let at_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        Self {
            schema: contract::SCHEMA.to_owned(),
            id: record_id(at_unix_ms),
            at_unix_ms,
            at: rfc3339_utc(at_unix_ms / 1000),
            face,
            actor: current_actor(),
            from: local_hostname(),
            action: action.into(),
            on: None,
            hosts: Vec::new(),
            argv: Vec::new(),
            summary: None,
            plan_only: false,
            token: None,
            client: None,
            cwd: None,
            env: Vec::new(),
            script: None,
            digest: None,
            replay_of: None,
            picked: false,
        }
    }

    /// Marks a `run` whose one host `--pick` chose.
    #[must_use]
    pub fn picked(mut self, picked: bool) -> Self {
        self.picked = picked;
        self
    }

    /// Builds the record a `run` leaves, with every field a replay needs.
    ///
    /// A struct rather than five builder calls because the builders are what
    /// drifted: the command line recorded `cwd`, the environment names it
    /// forwarded and the script it read, and the other two faces recorded none
    /// of them — so `history --replay` of a run typed into the cockpit or
    /// asked for by an agent silently re-ran it in the wrong directory,
    /// without its credentials, and without its payload. Naming every field
    /// here means a face has to say `None` on purpose.
    #[cfg(feature = "system")]
    #[must_use]
    pub fn for_run(record: RunRecord<'_>) -> Self {
        Self::new(record.face, "run")
            .on(record.on)
            .hosts(record.hosts.iter().map(String::as_str))
            .argv(record.argv.iter().map(String::as_str))
            .cwd(record.cwd.map(str::to_owned))
            .env(record.env.iter().map(String::as_str))
            .script(record.script.map(str::to_owned))
            .replay_of(record.replay_of.map(str::to_owned))
    }

    /// Records the directory the command entered on the target.
    #[must_use]
    pub fn cwd(mut self, cwd: Option<String>) -> Self {
        self.cwd = cwd;
        self
    }

    /// Records the names of the environment variables carried.
    #[must_use]
    pub fn env<S: Into<String>, I: IntoIterator<Item = S>>(mut self, names: I) -> Self {
        self.env = names.into_iter().map(Into::into).collect();
        self
    }

    /// Records the local path a script was read from.
    #[must_use]
    pub fn script(mut self, path: Option<String>) -> Self {
        self.script = path;
        self
    }

    /// Records a digest of the manifest that was read.
    #[must_use]
    pub fn digest(mut self, digest: Option<String>) -> Self {
        self.digest = digest;
        self
    }

    /// Names the record this one re-ran.
    #[must_use]
    pub fn replay_of(mut self, id: Option<String>) -> Self {
        self.replay_of = id;
        self
    }

    /// Records the host-set expression as the user wrote it.
    #[must_use]
    pub fn on(mut self, expression: impl Into<String>) -> Self {
        self.on = Some(expression.into());
        self
    }

    /// Records the hosts reached.
    #[must_use]
    pub fn hosts<S: Into<String>, I: IntoIterator<Item = S>>(mut self, hosts: I) -> Self {
        self.hosts = hosts.into_iter().map(Into::into).collect();
        self
    }

    /// Records the argv.
    #[must_use]
    pub fn argv<S: Into<String>, I: IntoIterator<Item = S>>(mut self, argv: I) -> Self {
        self.argv = argv.into_iter().map(Into::into).collect();
        self
    }

    /// Records the outcome counts.
    #[must_use]
    pub fn summary(mut self, summary: Summary) -> Self {
        self.summary = Some(summary);
        self
    }

    /// Marks the record as a plan that executed nothing.
    #[must_use]
    pub fn plan_only(mut self) -> Self {
        self.plan_only = true;
        self
    }

    /// Names the MCP client that issued the action.
    #[must_use]
    pub fn client(mut self, client: ClientRecord) -> Self {
        self.client = Some(client);
        self
    }

    /// Names which of a listener's tokens authorised this action.
    ///
    /// The name of the token, never the token: `"full"` or `"readonly"`.
    #[must_use]
    pub fn token(mut self, name: impl Into<String>) -> Self {
        self.token = Some(name.into());
        self
    }
}

/// A record id: the instant in hex, then four hex digits from a per-process
/// counter, so two records this process writes in one millisecond differ.
#[cfg(feature = "system")]
fn record_id(at_unix_ms: u64) -> String {
    use std::sync::atomic::{AtomicU16, Ordering};
    static TAIL: AtomicU16 = AtomicU16::new(0);
    let salt = u16::try_from(process::id() & 0xffff).unwrap_or(0);
    let tail = TAIL.fetch_add(1, Ordering::Relaxed) ^ salt;
    format!("{at_unix_ms:x}-{tail:04x}")
}

/// An append-only audit file.
///
/// Behind `system`: it is a file, and the build that has no filesystem reads
/// the trail over HTTP instead.
#[cfg(feature = "system")]
#[derive(Debug, Clone)]
pub struct AuditLog {
    path: PathBuf,
}

/// What one audit read found.
#[cfg(feature = "system")]
#[derive(Debug, Clone, Default)]
pub struct AuditRead {
    /// Records that parsed and matched the caller's filter, newest first.
    pub entries: Vec<AuditEntry>,
    /// Non-empty lines that were malformed or used an unsupported schema.
    pub skipped: usize,
}

/// Counts every valid record in one bounded audit snapshot.
#[cfg(feature = "system")]
#[derive(Debug, Clone, Copy, Default)]
pub struct AuditCount {
    /// Records accepted by the caller's filter.
    pub records: usize,
    /// Non-empty lines that were malformed or used an unsupported schema.
    pub skipped: usize,
}

/// Maximum records retained by one history result.
///
/// Callers may ask for a smaller page; this hard ceiling keeps compatibility
/// helpers that historically passed `usize::MAX` from turning the append-only
/// trail into an unbounded response.
#[cfg(feature = "system")]
pub const MAX_AUDIT_RESULTS: usize = 256;

#[cfg(feature = "system")]
impl AuditLog {
    /// Opens the log at an explicit path.
    #[must_use]
    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// The conventional location, `~/.local/state/spacedeck/audit.jsonl`.
    #[must_use]
    pub fn default_path() -> Option<PathBuf> {
        let base = paths::state_home()?;
        Some(base.join("spacedeck").join("audit.jsonl"))
    }

    /// Opens the conventional log, if a home directory can be determined.
    #[must_use]
    pub fn discover() -> Option<Self> {
        Self::default_path().map(Self::at)
    }

    /// Where this log writes.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Reads records back, newest first.
    ///
    /// The audit log is a security record of mutating actions, and it is also —
    /// for free, with no second state file — the answer to "what did I run on
    /// that host yesterday". Nothing else in the tree keeps command history,
    /// and the design guarantees no secret is in this file, so reading it is the
    /// honest way to offer recall rather than starting a parallel store that
    /// would drift from it.
    ///
    /// `filter` decides which records are wanted; `limit` bounds the answer.
    /// A bounded snapshot is taken before parsing, and only the newest
    /// matching records are retained. An oversized trail returns a typed I/O
    /// budget error instead of silently shortening history.
    ///
    /// A malformed line is skipped rather than fatal. A truncated final write,
    /// or a record from a future schema, must not make history unreadable — the
    /// file is append-only from several processes and the point of reading it
    /// is to answer a question, not to validate it.
    ///
    /// # Errors
    ///
    /// Returns the underlying I/O error. A missing file is not one: a fleet
    /// nobody has mutated yet has no history, which is an empty answer rather
    /// than a failure.
    pub fn read(
        &self,
        limit: usize,
        filter: &dyn Fn(&AuditEntry) -> bool,
    ) -> io::Result<Vec<AuditEntry>> {
        self.read_counted(limit, filter).map(|read| read.entries)
    }

    /// Reads records and counts malformed or unsupported lines.
    ///
    /// A missing file is an empty trail. Other I/O failures are returned so a
    /// diagnostic cannot call a denied or unreadable trail healthy. A
    /// malformed line remains in place; this method only observes it.
    ///
    /// # Errors
    ///
    /// The underlying lock or read error.
    pub fn read_counted(
        &self,
        limit: usize,
        filter: &dyn Fn(&AuditEntry) -> bool,
    ) -> io::Result<AuditRead> {
        if limit > MAX_AUDIT_RESULTS {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "history requests {limit} records, but the maximum retained result is \
                     {MAX_AUDIT_RESULTS}"
                ),
            ));
        }
        let Some(text) = self.snapshot()? else {
            return Ok(AuditRead::default());
        };
        let mut entries = VecDeque::new();
        let retained_limit = limit;
        let mut skipped = 0usize;
        for line in text.lines().rev() {
            if line.trim().is_empty() {
                continue;
            }
            let Ok(entry) = serde_json::from_str::<AuditEntry>(line) else {
                skipped = skipped.saturating_add(1);
                continue;
            };
            if entry.schema != contract::SCHEMA {
                skipped = skipped.saturating_add(1);
                continue;
            }
            if retained_limit == 0 || !filter(&entry) {
                continue;
            }
            if entries.len() < retained_limit {
                entries.push_back(entry);
            }
        }
        Ok(AuditRead {
            entries: entries.into_iter().collect(),
            skipped,
        })
    }

    /// Counts valid records without retaining them.
    ///
    /// This is for diagnostics that need the true record count while result
    /// reads retain only their explicit bounded page. The snapshot and scan
    /// remain bounded by [`crate::statedir::MAX_STATE_READ_BYTES`].
    ///
    /// # Errors
    ///
    /// The underlying lock, read or state-read budget error.
    pub fn count(&self, filter: &dyn Fn(&AuditEntry) -> bool) -> io::Result<AuditCount> {
        let Some(text) = self.snapshot()? else {
            return Ok(AuditCount::default());
        };
        let mut count = AuditCount::default();
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let Ok(entry) = serde_json::from_str::<AuditEntry>(line) else {
                count.skipped = count.skipped.saturating_add(1);
                continue;
            };
            if entry.schema != contract::SCHEMA {
                count.skipped = count.skipped.saturating_add(1);
                continue;
            }
            if filter(&entry) {
                count.records = count.records.saturating_add(1);
            }
        }
        Ok(count)
    }

    /// Takes a bounded, lock-consistent snapshot of the trail.
    #[cfg(feature = "system")]
    fn snapshot(&self) -> io::Result<Option<String>> {
        let _lock = StateLock::acquire(&self.path)?;
        match statedir::read_to_string_bounded(&self.path, statedir::MAX_STATE_READ_BYTES) {
            Ok(text) => Ok(Some(text)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Removes records older than `older_than_ms` before `now_unix_ms`.
    ///
    /// The trail is a record and not a control, so nothing here happens
    /// unasked: this is what `history --prune` calls once an operator has
    /// typed it. Records that stay are copied byte for byte, so a kept id is
    /// still the id `--replay` finds, and a line this release cannot parse is
    /// kept and counted rather than deleted for being unreadable.
    ///
    /// # Errors
    ///
    /// The read or the replacement.
    pub fn prune(
        &self,
        older_than_ms: u64,
        now_unix_ms: u64,
        dry_run: bool,
    ) -> io::Result<PruneReport> {
        let floor = now_unix_ms.saturating_sub(older_than_ms);
        statedir::prune_lines(
            &self.path,
            &|line| {
                serde_json::from_str::<AuditEntry>(line)
                    .ok()
                    .filter(|entry| entry.schema == contract::SCHEMA)
                    .map(|entry| entry.at_unix_ms >= floor)
            },
            dry_run,
        )
    }

    /// Appends one record.
    ///
    /// # Errors
    ///
    /// Returns the underlying I/O error. Callers should treat a failure to
    /// audit as worth reporting but not worth aborting a completed action over:
    /// the action already happened, and swallowing the error silently is what
    /// makes an audit trail untrustworthy.
    pub fn append(&self, entry: &AuditEntry) -> io::Result<()> {
        // Attribution is stamped here, at the one place a record is written,
        // rather than by each face before it calls. It used to live in the
        // server's own `record`, which is the only face that had it: a `run`
        // recorded by the cockpit or the CLI carried no client and no token
        // name, and "what does an audit line contain" had a different answer
        // depending on who asked. The trail is the security record; the one
        // thing it must not be is inconsistent about what it says.
        //
        // Behind the feature because the task-locals it reads are tokio's, and
        // a browser build has neither a runtime nor a listener to be
        // authorised by — it reads the trail rather than writing one.
        #[cfg(feature = "system")]
        let entry = &stamped(entry);
        if let Some(parent) = self.path.parent() {
            statedir::create_private_dir(parent)?;
        }
        let line = encoded_line(entry)?;
        let _lock = StateLock::acquire(&self.path)?;
        append_synced(&self.path, &line)?;
        if let Some(parent) = self.path.parent() {
            statedir::sync_parent_dir(parent)?;
        }
        Ok(())
    }
}

/// One audit record as a JSON line.
#[cfg(feature = "system")]
fn encoded_line(entry: &AuditEntry) -> io::Result<String> {
    let mut line =
        serde_json::to_string(entry).map_err(|e| io::Error::new(ErrorKind::InvalidData, e))?;
    line.push('\n');
    Ok(line)
}

/// Appends one line to the trail and syncs the file before returning.
#[cfg(feature = "system")]
fn append_synced(path: &Path, line: &str) -> io::Result<()> {
    // One write of one line, opened O_APPEND, so concurrent clients
    // interleave records rather than corrupting each other's. Owner-only,
    // for the same reason the target-side recipe sets `umask 077`: this
    // file is a record of every command run against the fleet, and a
    // shared `$HOME` is a case the inventory already contains.
    let mut file = statedir::open_private(path, true)?;
    file.write_all(line.as_bytes())?;
    // Audit records are the security trail, so an acknowledged append is
    // synchronously durable on the local filesystem. Telemetry accepts a
    // crash-loss window; this record does not.
    file.sync_all()?;
    drop(file);
    Ok(())
}

#[cfg(feature = "system")]
tokio::task_local! {
    /// The client behind the action being recorded, when a face knows it.
    ///
    /// Set by the MCP face around every tool call. Absent everywhere else,
    /// which is what "nobody declared themselves" means: a person at a
    /// terminal is the operator, and inventing a client record for them would
    /// put a fact in the trail that nothing established.
    pub static ACTOR: Option<ClientRecord>;

    /// Which of a listener's tokens authorised the action, by name.
    ///
    /// The *name* — `full` or `readonly` — and never the secret. Set by the
    /// HTTP face around every handler, including the one that carries MCP.
    pub static AUTHORISED_BY: Option<String>;
}

/// The entry as it should be written: what the caller built, plus who did it.
///
/// A face that already named the client or the token keeps what it said; the
/// task-locals fill only what is missing, so a record can still be constructed
/// complete by a caller that knows better.
#[cfg(feature = "system")]
#[must_use]
pub fn stamped(entry: &AuditEntry) -> AuditEntry {
    let mut stamped = entry.clone();
    if stamped.client.is_none()
        && let Ok(Some(client)) = ACTOR.try_with(Clone::clone)
    {
        stamped = stamped.client(client);
    }
    if stamped.token.is_none()
        && let Ok(Some(name)) = AUTHORISED_BY.try_with(Clone::clone)
    {
        stamped = stamped.token(name);
    }
    stamped
}

/// Who is acting, as the `actor` field records it: `$USER`, else `$LOGNAME`,
/// else `unknown`.
///
/// The one answer for both sides of the comparison. The writer stamps records
/// with it and every face's own-actor filter (`history`, `history --replay`)
/// compares against it. Each filter used to read `$USER` alone with an empty
/// fallback, and an empty actor means "every actor" — so a service, cron job
/// or container without `USER` showed other people's records by default and
/// never matched its own, which were written as `LOGNAME` or `unknown`.
/// Never empty, so it cannot switch a filter off by accident.
#[cfg(feature = "system")]
#[must_use]
pub fn current_actor() -> String {
    // Literal names, so the generated environment reference can name both.
    actor_from([env::var("USER").ok(), env::var("LOGNAME").ok()])
}

/// [`current_actor`] over an injected `[$USER, $LOGNAME]`, so the fallback
/// order is testable without mutating the process's own environment. An
/// empty value counts as unset: it names nobody, and as a filter it would
/// match everybody.
#[cfg(feature = "system")]
fn actor_from(candidates: [Option<String>; 2]) -> String {
    candidates
        .into_iter()
        .flatten()
        .find(|value| !value.is_empty())
        .unwrap_or_else(|| "unknown".to_owned())
}

/// This machine's name, for the `from` field.
///
/// Read from the kernel rather than from `$HOSTNAME`, which a shell may not
/// export and which anything can set. `unknown` rather than a guess when it
/// cannot be read: a wrong name in an audit log is worse than an absent one.
#[cfg(feature = "system")]
pub(crate) fn local_hostname() -> String {
    for path in ["/proc/sys/kernel/hostname", "/etc/hostname"] {
        if let Ok(name) = fs::read_to_string(path) {
            let name = name.trim();
            if !name.is_empty() {
                return name.to_owned();
            }
        }
    }
    "unknown".to_owned()
}

/// Formats Unix seconds as an RFC 3339 UTC timestamp.
///
/// Written out rather than pulled in: a date dependency for one line of output
/// is not a trade worth making, and the civil-from-days conversion is a settled
/// algorithm.
#[must_use]
pub fn rfc3339_utc(unix_seconds: u64) -> String {
    let days = unix_seconds / 86_400;
    let secs_of_day = unix_seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    let mut out = String::with_capacity(20);
    let _ = write!(
        out,
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        secs_of_day / 3600,
        (secs_of_day % 3600) / 60,
        secs_of_day % 60
    );
    out
}

/// Howard Hinnant's `civil_from_days`, for days since the Unix epoch.
#[allow(
    clippy::similar_names,
    reason = "doe/doy/yoe are the published algorithm's names"
)]
fn civil_from_days(days_since_epoch: u64) -> (u64, u64, u64) {
    let z = days_since_epoch + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// What a record asks to be re-run as.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Replay {
    /// A `run`, with everything the record carried.
    Run {
        /// The host-set expression the record named.
        on: String,
        /// The command, empty when the record carried a script path.
        argv: Vec<String>,
        /// The working directory it ran in, when it named one.
        cwd: Option<String>,
        /// The names of the environment variables it was given, never their values.
        env: Vec<String>,
        /// The script it ran, by path.
        script: Option<path::PathBuf>,
    },
    /// A `submit` of the manifest at this path, whose digest must still match.
    Submit {
        /// The host-set override the record carried, when it carried one.
        on: Option<String>,
        /// The manifest's path, as the record named it.
        manifest: path::PathBuf,
        /// The digest it had then: a file that has changed is a different
        /// submission, not a replay of this one.
        digest: String,
    },
}

/// Why an audit record prefix could not be resolved for replay.
#[cfg(feature = "system")]
#[derive(Debug, thiserror::Error)]
pub enum AuditLookupError {
    /// No record matched the requested id prefix.
    #[error("no record with id {id} in {path}")]
    NotFound {
        /// The id or prefix the caller supplied.
        id: String,
        /// The audit log that was searched.
        path: PathBuf,
    },
    /// More than one record matched the requested id prefix.
    #[error("{id} names {count} records; give more of the id: {ids}")]
    Ambiguous {
        /// The id or prefix the caller supplied.
        id: String,
        /// The total number of matching records.
        count: usize,
        /// The first few matching ids, joined for the human diagnostic.
        ids: String,
    },
    /// The audit log could not be read.
    #[error("could not read {path}: {source}")]
    Read {
        /// The audit log that could not be read.
        path: PathBuf,
        /// The underlying read failure.
        #[source]
        source: io::Error,
    },
}

/// Reads a record back into the call that produced it, or says why it cannot.
///
/// Pure, so the refusals can be tested without a log: a record with no id, a
/// script that came in as a body, a `submit` from before the digest was kept,
/// and every verb that is not `run` or `submit`.
///
/// # Errors
///
/// A record that cannot be replayed, saying which of those it is.
pub fn replay_of(entry: &AuditEntry) -> Result<Replay, String> {
    if entry.id.is_empty() {
        return Err("this record predates record ids and cannot be replayed by name".to_owned());
    }
    match entry.action.as_str() {
        "run" => replay_of_run(entry),
        "submit" => replay_of_submit(entry),
        other => Err(format!(
            "record {} is a `{other}`; only `run` and `submit` records replay",
            entry.id
        )),
    }
}

/// The face's name as a refusal message says it.
fn face_name(face: Face) -> &'static str {
    match face {
        Face::Mcp => "MCP",
        Face::Server => "HTTP",
        Face::Cli => "CLI",
        Face::Tui => "cockpit",
    }
}

/// Reads a `run` record back into its call.
fn replay_of_run(entry: &AuditEntry) -> Result<Replay, String> {
    if entry.argv.len() == 2 && entry.argv[0] == "--script" && entry.argv[1] == "inline" {
        return Err(format!(
            "record {} ran a script that arrived as a body over the {} face; the body was \
             never recorded, so there is nothing to replay",
            entry.id,
            face_name(entry.face)
        ));
    }
    let on = replay_target(entry)?;
    let script = entry.script.clone().map(path::PathBuf::from);
    let argv = if script.is_some() {
        Vec::new()
    } else {
        entry.argv.clone()
    };
    if script.is_none() && argv.is_empty() {
        return Err(format!("record {} carries no command", entry.id));
    }
    Ok(Replay::Run {
        on,
        argv,
        cwd: entry.cwd.clone(),
        env: entry.env.clone(),
        script,
    })
}

/// The host set a `run` replay targets.
fn replay_target(entry: &AuditEntry) -> Result<String, String> {
    if entry.picked {
        // The one host `--pick` chose, by name, and not the set it
        // chose from: a replay re-runs what ran.
        match entry.hosts.as_slice() {
            [host] => Ok(host.clone()),
            _ => Err(format!(
                "record {} was picked but names {} hosts, so which one ran is unknown",
                entry.id,
                entry.hosts.len()
            )),
        }
    } else {
        entry
            .on
            .clone()
            .ok_or_else(|| format!("record {} names no host set", entry.id))
    }
}

/// Reads a `submit` record back into its call.
fn replay_of_submit(entry: &AuditEntry) -> Result<Replay, String> {
    let Some(path) = entry.argv.first() else {
        return Err(format!("record {} names no manifest", entry.id));
    };
    let Some(digest) = entry.digest.clone() else {
        return Err(format!(
            "record {} predates the manifest digest, so a replay could not tell whether \
             {path} is still the file it submitted",
            entry.id
        ));
    };
    Ok(Replay::Submit {
        on: entry.on.clone(),
        manifest: path::PathBuf::from(path),
        digest,
    })
}

/// Finding a record by the start of its id, for a replay.
///
/// # Errors
///
/// Returns [`AuditLookupError::NotFound`] when no record has that id prefix,
/// [`AuditLookupError::Ambiguous`] when more than one record matches, or
/// [`AuditLookupError::Read`] when the audit log cannot be read. An ambiguous
/// result says how many records matched and shows the first few, because the
/// answer is to give more of the id rather than to guess.
#[cfg(feature = "system")]
pub fn find_record(log: &AuditLog, id: &str, actor: &str) -> Result<AuditEntry, AuditLookupError> {
    let text = log
        .snapshot()
        .map_err(|source| AuditLookupError::Read {
            path: log.path().to_owned(),
            source,
        })?
        .unwrap_or_default();
    let mut matches = Vec::new();
    let mut count = 0usize;
    for line in text.lines() {
        let Some(entry) = matching_record(line, id, actor) else {
            continue;
        };
        count = count.saturating_add(1);
        if matches.len() < 5 {
            matches.push(entry);
        }
    }
    match count {
        0 => Err(AuditLookupError::NotFound {
            id: id.to_owned(),
            path: log.path().to_owned(),
        }),
        1 => Ok(matches.remove(0)),
        count => {
            let ids: Vec<&str> = matches.iter().map(|e| e.id.as_str()).collect();
            Err(AuditLookupError::Ambiguous {
                id: id.to_owned(),
                count,
                ids: ids.join(", "),
            })
        }
    }
}

/// The line's record when it is current and matches the id prefix and actor.
#[cfg(feature = "system")]
fn matching_record(line: &str, id: &str, actor: &str) -> Option<AuditEntry> {
    let entry = serde_json::from_str::<AuditEntry>(line).ok()?;
    let matches = entry.schema == contract::SCHEMA
        && (actor.is_empty() || entry.actor == actor)
        && !entry.id.is_empty()
        && entry.id.starts_with(id);
    matches.then_some(entry)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "audit/from_tests.rs"]
mod from_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "audit/tests.rs"]
mod tests;
