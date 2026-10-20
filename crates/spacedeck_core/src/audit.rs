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
use std::path::{Path, PathBuf};
#[cfg(feature = "system")]
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::contract::Summary;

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
            schema: crate::contract::SCHEMA.to_owned(),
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
    let salt = u16::try_from(std::process::id() & 0xffff).unwrap_or(0);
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
        let base = crate::paths::state_home()?;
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
    ) -> std::io::Result<Vec<AuditEntry>> {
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
    ) -> std::io::Result<AuditRead> {
        if limit > MAX_AUDIT_RESULTS {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "history requests {limit} records, but the maximum retained result is \
                     {MAX_AUDIT_RESULTS}"
                ),
            ));
        }
        let Some(text) = self.snapshot()? else {
            return Ok(AuditRead::default());
        };
        let mut entries = std::collections::VecDeque::new();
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
            if entry.schema != crate::contract::SCHEMA {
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
    pub fn count(&self, filter: &dyn Fn(&AuditEntry) -> bool) -> std::io::Result<AuditCount> {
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
            if entry.schema != crate::contract::SCHEMA {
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
    fn snapshot(&self) -> std::io::Result<Option<String>> {
        let _lock = crate::statedir::StateLock::acquire(&self.path)?;
        match crate::statedir::read_to_string_bounded(
            &self.path,
            crate::statedir::MAX_STATE_READ_BYTES,
        ) {
            Ok(text) => Ok(Some(text)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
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
    ) -> std::io::Result<crate::statedir::PruneReport> {
        let floor = now_unix_ms.saturating_sub(older_than_ms);
        crate::statedir::prune_lines(
            &self.path,
            &|line| {
                serde_json::from_str::<AuditEntry>(line)
                    .ok()
                    .filter(|entry| entry.schema == crate::contract::SCHEMA)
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
    pub fn append(&self, entry: &AuditEntry) -> std::io::Result<()> {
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
            crate::statedir::create_private_dir(parent)?;
        }
        let mut line = serde_json::to_string(entry)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        line.push('\n');
        let _lock = crate::statedir::StateLock::acquire(&self.path)?;
        // One write of one line, opened O_APPEND, so concurrent clients
        // interleave records rather than corrupting each other's. Owner-only,
        // for the same reason the target-side recipe sets `umask 077`: this
        // file is a record of every command run against the fleet, and a
        // shared `$HOME` is a case the inventory already contains.
        let mut file = crate::statedir::open_private(&self.path, true)?;
        file.write_all(line.as_bytes())?;
        // Audit records are the security trail, so an acknowledged append is
        // synchronously durable on the local filesystem. Telemetry accepts a
        // crash-loss window; this record does not.
        file.sync_all()?;
        drop(file);
        if let Some(parent) = self.path.parent() {
            crate::statedir::sync_parent_dir(parent)?;
        }
        Ok(())
    }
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
    actor_from([std::env::var("USER").ok(), std::env::var("LOGNAME").ok()])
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
        if let Ok(name) = std::fs::read_to_string(path) {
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
        /// The environment it was given, as `KEY=value`.
        env: Vec<String>,
        /// The script it ran, by path.
        script: Option<std::path::PathBuf>,
    },
    /// A `submit` of the manifest at this path, whose digest must still match.
    Submit {
        /// The host-set override the record carried, when it carried one.
        on: Option<String>,
        /// The manifest's path, as the record named it.
        manifest: std::path::PathBuf,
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
        source: std::io::Error,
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
        "run" => {
            if entry.argv.len() == 2 && entry.argv[0] == "--script" && entry.argv[1] == "inline" {
                return Err(format!(
                    "record {} ran a script that arrived as a body over the {} face; the body was \
                     never recorded, so there is nothing to replay",
                    entry.id,
                    match entry.face {
                        Face::Mcp => "MCP",
                        Face::Server => "HTTP",
                        Face::Cli => "CLI",
                        Face::Tui => "cockpit",
                    }
                ));
            }
            let on = if entry.picked {
                // The one host `--pick` chose, by name, and not the set it
                // chose from: a replay re-runs what ran.
                match entry.hosts.as_slice() {
                    [host] => host.clone(),
                    _ => {
                        return Err(format!(
                            "record {} was picked but names {} hosts, so which one ran is unknown",
                            entry.id,
                            entry.hosts.len()
                        ));
                    }
                }
            } else {
                entry
                    .on
                    .clone()
                    .ok_or_else(|| format!("record {} names no host set", entry.id))?
            };
            let script = entry.script.clone().map(std::path::PathBuf::from);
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
        "submit" => {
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
                manifest: std::path::PathBuf::from(path),
                digest,
            })
        }
        other => Err(format!(
            "record {} is a `{other}`; only `run` and `submit` records replay",
            entry.id
        )),
    }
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
        let Ok(entry) = serde_json::from_str::<AuditEntry>(line) else {
            continue;
        };
        if entry.schema != crate::contract::SCHEMA {
            continue;
        }
        if (actor.is_empty() || entry.actor == actor)
            && !entry.id.is_empty()
            && entry.id.starts_with(id)
        {
            count = count.saturating_add(1);
            if matches.len() < 5 {
                matches.push(entry);
            }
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

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod from_tests {
    use super::*;

    #[cfg(feature = "system")]
    #[test]
    fn an_entry_records_the_machine_it_was_issued_from() {
        // Keys job state on machine id because `lab[01-05]` share a
        // `$HOME` over NFS. This file is not keyed that way and cannot be —
        // it is one append-only log — so the machine goes in the record
        // instead. Without it five hosts write indistinguishable entries.
        let entry = AuditEntry::new(Face::Cli, "run");
        assert!(!entry.from.is_empty());
        assert_eq!(entry.from, local_hostname());
    }

    #[cfg(feature = "system")]
    #[test]
    fn the_hostname_is_read_from_the_kernel_and_never_guessed() {
        let name = local_hostname();
        // `unknown` rather than a guess is the failure mode: a wrong name in an
        // audit log is worse than an absent one.
        assert!(name == "unknown" || !name.contains(char::is_whitespace));
    }

    #[cfg(feature = "system")]
    #[test]
    fn the_actor_falls_back_from_user_to_logname_to_unknown_and_is_never_empty() {
        // The writer and every own-actor filter share this one answer. When
        // they differed — the writer fell back to `LOGNAME`, the filters to
        // an empty string that disables filtering — a service without `USER`
        // showed every actor's records and never matched its own.
        let some = |value: &str| Some(value.to_owned());
        assert_eq!(actor_from([some("ana"), some("bo")]), "ana");
        assert_eq!(actor_from([None, some("bo")]), "bo");
        assert_eq!(actor_from([some(""), some("bo")]), "bo");
        assert_eq!(actor_from([None, None]), "unknown");
        assert_eq!(actor_from([some(""), some("")]), "unknown");
        assert!(!current_actor().is_empty());
        assert_eq!(AuditEntry::new(Face::Cli, "run").actor, current_actor());
    }

    #[test]
    fn the_field_survives_the_round_trip_through_json() {
        let entry = super::tests::model_entry(Face::Mcp, "submit");
        let text = serde_json::to_string(&entry).unwrap();
        let back: AuditEntry = serde_json::from_str(&text).unwrap();
        assert_eq!(back.from, entry.from);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {

    pub(super) fn model_entry(face: Face, action: &str) -> AuditEntry {
        serde_json::from_value(serde_json::json!({
            "schema": "spacedeck/v1",
            "id": "fixture-record",
            "at_unix_ms": 0,
            "at": "1970-01-01T00:00:00Z",
            "face": face,
            "actor": "fixture-user",
            "from": "fixture-host",
            "action": action,
            "hosts": [],
        }))
        .unwrap()
    }

    /// A prune keeps what it keeps exactly as it was.
    #[cfg(feature = "system")]
    #[test]
    fn pruning_a_trail_keeps_every_newer_record_byte_for_byte() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-prune-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("audit.jsonl");
        let log = AuditLog::at(path.clone());

        let now = 1_800_000_000_000_u64;
        let day = 86_400_000_u64;
        let mut old = AuditEntry::new(Face::Cli, "run").on("@work").argv(["true"]);
        old.at_unix_ms = now - 100 * day;
        let mut recent = AuditEntry::new(Face::Cli, "run")
            .on("@work")
            .argv(["false"]);
        recent.at_unix_ms = now - day;
        log.append(&old).unwrap();
        log.append(&recent).unwrap();
        // A line from a release this one does not know.
        std::fs::write(
            &path,
            format!(
                "{}{{\"schema\":\"spacedeck/v2\",\"something\":true}}\n",
                std::fs::read_to_string(&path).unwrap()
            ),
        )
        .unwrap();
        let before = std::fs::read_to_string(&path).unwrap();
        let kept_line = before
            .lines()
            .find(|line| line.contains("false"))
            .unwrap()
            .to_owned();

        // Without `--yes`: counted, and the file untouched.
        let would = log.prune(90 * day, now, true).unwrap();
        assert_eq!(would.removed, 1, "{would:?}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);

        let report = log.prune(90 * day, now, false).unwrap();
        assert_eq!(report.removed, 1, "{report:?}");
        // The unreadable line is kept and counted rather than deleted for
        // being unreadable, which is the one outcome a trail must not have.
        assert_eq!(report.unreadable, 1, "{report:?}");
        let after = std::fs::read_to_string(&path).unwrap();
        assert!(after.contains(&kept_line), "{after}");
        assert!(!after.contains("true\""), "{after}");
        assert!(after.contains("spacedeck/v2"), "{after}");

        // And the kept record still answers to its id.
        let found = find_record(&log, &recent.id, &recent.actor).unwrap();
        assert_eq!(found.id, recent.id);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    #[test]
    fn finding_a_missing_record_keeps_the_not_found_text_and_type() {
        let log = temp_log();
        let error = find_record(&log, "missing", "fixture-user").unwrap_err();
        assert!(matches!(
            &error,
            AuditLookupError::NotFound { id, path }
                if id == "missing" && path == log.path()
        ));
        assert_eq!(
            error.to_string(),
            format!("no record with id missing in {}", log.path().display())
        );
        let _ = std::fs::remove_dir_all(log.path().parent().unwrap());
    }

    #[cfg(feature = "system")]
    #[test]
    fn finding_an_ambiguous_record_keeps_the_ids_and_type() {
        let log = temp_log();
        let mut first = model_entry(Face::Cli, "run");
        first.id = "prefix-one".to_owned();
        let mut second = model_entry(Face::Cli, "run");
        second.id = "prefix-two".to_owned();
        log.append(&first).unwrap();
        log.append(&second).unwrap();

        let error = find_record(&log, "prefix", "fixture-user").unwrap_err();
        assert!(matches!(
            &error,
            AuditLookupError::Ambiguous { id, count, ids }
                if id == "prefix" && *count == 2 && ids == "prefix-one, prefix-two"
        ));
        assert_eq!(
            error.to_string(),
            "prefix names 2 records; give more of the id: prefix-one, prefix-two"
        );
        let _ = std::fs::remove_dir_all(log.path().parent().unwrap());
    }

    #[cfg(feature = "system")]
    #[test]
    fn an_unreadable_audit_log_keeps_the_read_error_type_and_text() {
        let log = temp_log();
        std::fs::create_dir_all(log.path().parent().unwrap()).unwrap();
        std::fs::create_dir(log.path()).unwrap();

        let error = find_record(&log, "anything", "fixture-user").unwrap_err();
        let AuditLookupError::Read { path, source } = &error else {
            panic!("expected a typed read error, got {error:?}");
        };
        assert_eq!(path, log.path());
        assert_eq!(source.kind(), std::io::ErrorKind::IsADirectory);
        assert_eq!(
            error.to_string(),
            format!("could not read {}: {source}", log.path().display())
        );
        let _ = std::fs::remove_dir_all(log.path().parent().unwrap());
    }

    // Replaying a record, moved here with `replay_of` from the command
    // line, where it lived while the CLI was the only face that could replay.

    #[test]
    fn a_run_record_replays_with_everything_it_carried() {
        let entry = model_entry(Face::Cli, "run")
            .on("@work")
            .argv(["uname", "-m"])
            .cwd(Some("/tmp".to_owned()))
            .env(["TOKEN"]);
        assert_eq!(
            replay_of(&entry).unwrap(),
            Replay::Run {
                on: "@work".to_owned(),
                argv: vec!["uname".to_owned(), "-m".to_owned()],
                cwd: Some("/tmp".to_owned()),
                env: vec!["TOKEN".to_owned()],
                script: None,
            }
        );
    }

    /// A picked run replays on the one host it chose, by name, and never on
    /// everything its set reaches; the flag is absent otherwise.
    #[test]
    fn a_picked_run_replays_on_the_host_it_chose() {
        let entry = model_entry(Face::Cli, "run")
            .on("@queues")
            .hosts(["queue7"])
            .argv(["uname", "-m"])
            .picked(true);
        let Replay::Run { on, .. } = replay_of(&entry).unwrap() else {
            panic!("a run replays as a run");
        };
        assert_eq!(on, "queue7");
        let json = serde_json::to_value(&entry).unwrap();
        assert_eq!(json["picked"], true);
        assert_eq!(json["on"], "@queues");

        let wide = entry.clone().hosts(["queue6", "queue7"]);
        assert!(replay_of(&wide).unwrap_err().contains("names 2 hosts"));

        let unpicked = entry.picked(false);
        let Replay::Run { on, .. } = replay_of(&unpicked).unwrap() else {
            panic!("a run replays as a run");
        };
        assert_eq!(on, "@queues");
        assert!(
            serde_json::to_value(&unpicked)
                .unwrap()
                .get("picked")
                .is_none()
        );
    }

    /// The cockpit's `run` recorded only the expression, the hosts and the
    /// argv, so replaying one from `history` re-ran it in the wrong directory
    /// and without the credentials it was given. `AuditEntry::for_run` names
    /// every field a replay needs, so a face has to say `None` on purpose.
    #[cfg(feature = "system")]
    #[test]
    fn a_cockpit_run_replays_with_its_directory_and_its_environment() {
        let hosts = vec!["edge".to_owned()];
        let argv = vec!["python".to_owned(), "train.py".to_owned()];
        let env = vec!["WANDB_API_KEY".to_owned()];
        let entry = AuditEntry::for_run(RunRecord {
            face: Face::Tui,
            on: "@work",
            hosts: &hosts,
            argv: &argv,
            cwd: Some("/srv/work"),
            env: &env,
            script: None,
            replay_of: None,
        });
        assert_eq!(
            replay_of(&entry).unwrap(),
            Replay::Run {
                on: "@work".to_owned(),
                argv,
                cwd: Some("/srv/work".to_owned()),
                env,
                script: None,
            }
        );
        // The names are recorded and the values are not: a secret never enters
        // this file.
        assert!(!serde_json::to_string(&entry).unwrap().contains("secret"));
    }

    #[test]
    fn a_script_from_a_file_replays_by_path_and_a_body_is_refused_by_name() {
        let from_file = model_entry(Face::Cli, "run")
            .on("edge")
            .argv(["--script", "deploy.sh"])
            .script(Some("deploy.sh".to_owned()));
        match replay_of(&from_file).unwrap() {
            Replay::Run { argv, script, .. } => {
                assert!(argv.is_empty());
                assert_eq!(script, Some(std::path::PathBuf::from("deploy.sh")));
            }
            other @ Replay::Submit { .. } => panic!("{other:?}"),
        }
        let inline = model_entry(Face::Mcp, "run")
            .on("edge")
            .argv(["--script", "inline"]);
        let why = replay_of(&inline).unwrap_err();
        assert!(
            why.contains("MCP face") && why.contains("never recorded"),
            "{why}"
        );
    }

    #[test]
    fn a_submit_needs_its_digest_and_other_verbs_do_not_replay() {
        let old = model_entry(Face::Cli, "submit")
            .on("@queues")
            .argv(["sweep.toml"]);
        assert!(
            replay_of(&old)
                .unwrap_err()
                .contains("predates the manifest digest")
        );
        let with = old.clone().digest(Some("abc".to_owned()));
        assert_eq!(
            replay_of(&with).unwrap(),
            Replay::Submit {
                on: Some("@queues".to_owned()),
                manifest: std::path::PathBuf::from("sweep.toml"),
                digest: "abc".to_owned(),
            }
        );
        let cancel = model_entry(Face::Cli, "cancel").argv(["sd-1"]);
        assert!(
            replay_of(&cancel)
                .unwrap_err()
                .contains("only `run` and `submit`")
        );
        let mut unnamed = model_entry(Face::Cli, "run").on("edge").argv(["true"]);
        unnamed.id.clear();
        assert!(
            replay_of(&unnamed)
                .unwrap_err()
                .contains("predates record ids")
        );
    }
    use super::*;

    #[cfg(feature = "system")]
    fn temp_log() -> AuditLog {
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-audit-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        AuditLog::at(dir.join("audit.jsonl"))
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_record_is_one_line_of_json() {
        let log = temp_log();
        let entry = AuditEntry::new(Face::Cli, "run")
            .on("@work")
            .hosts(["edge", "queue1"])
            .argv(["uname", "-m"])
            .summary(Summary {
                total: 2,
                ok: 2,
                ..Summary::default()
            });
        log.append(&entry).unwrap();

        let text = std::fs::read_to_string(log.path()).unwrap();
        assert_eq!(text.lines().count(), 1);
        let parsed: AuditEntry = serde_json::from_str(text.trim()).unwrap();
        assert_eq!(parsed.action, "run");
        assert_eq!(parsed.hosts, ["edge", "queue1"]);
        assert_eq!(parsed.argv, ["uname", "-m"]);
        assert_eq!(parsed.on.as_deref(), Some("@work"));
    }

    #[cfg(feature = "system")]
    #[test]
    fn every_record_has_an_id_and_two_in_one_millisecond_differ() {
        let a = AuditEntry::new(Face::Cli, "run");
        let b = AuditEntry::new(Face::Cli, "run");
        assert!(!a.id.is_empty());
        assert_ne!(a.id, b.id);
        // An old record without the field reads back with an empty id rather
        // than failing to parse.
        let old = r#"{"schema":"spacedeck/v1","at_unix_ms":1,"at":"x","face":"cli","actor":"a","from":"h","action":"run","hosts":[]}"#;
        let parsed: AuditEntry = serde_json::from_str(old).unwrap();
        assert!(parsed.id.is_empty());
        assert!(parsed.cwd.is_none() && parsed.env.is_empty() && parsed.replay_of.is_none());
    }

    #[cfg(feature = "system")]
    #[test]
    fn appending_never_rewrites_what_is_already_there() {
        let log = temp_log();
        for n in 0..5 {
            log.append(&AuditEntry::new(Face::Cli, format!("action{n}")))
                .unwrap();
        }
        let text = std::fs::read_to_string(log.path()).unwrap();
        assert_eq!(text.lines().count(), 5);
        assert!(text.contains("action0"));
        assert!(text.contains("action4"));
    }

    #[cfg(feature = "system")]
    #[test]
    fn the_argv_is_recorded_as_an_array_because_that_is_what_ran() {
        let log = temp_log();
        log.append(&AuditEntry::new(Face::Cli, "run").argv(["echo", "two words", "$(id)"]))
            .unwrap();
        let value: serde_json::Value =
            serde_json::from_str(std::fs::read_to_string(log.path()).unwrap().trim()).unwrap();
        assert_eq!(value["argv"][1], "two words");
        assert_eq!(value["argv"][2], "$(id)");
    }

    #[test]
    fn a_plan_is_recorded_as_having_executed_nothing() {
        let entry = model_entry(Face::Cli, "run").plan_only();
        let value = serde_json::to_value(&entry).unwrap();
        assert_eq!(value["plan_only"], true);
    }

    #[test]
    fn timestamps_convert_to_the_dates_they_are_known_to_mean() {
        assert_eq!(rfc3339_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(rfc3339_utc(1_000_000_000), "2001-09-09T01:46:40Z");
        // A leap day, which is where a naive conversion goes wrong.
        assert_eq!(rfc3339_utc(1_709_164_800), "2024-02-29T00:00:00Z");
        assert_eq!(rfc3339_utc(1_735_689_599), "2024-12-31T23:59:59Z");
    }

    #[cfg(feature = "system")]
    #[test]
    fn every_record_carries_the_schema_key_like_the_rest_of_the_surface() {
        let entry = AuditEntry::new(Face::Mcp, "submit");
        assert_eq!(entry.schema, crate::contract::SCHEMA);
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn the_same_verb_through_three_faces_differs_only_in_the_face() {
        // "What does an audit line contain" had a different answer depending on
        // who wrote it: the server stamped the client and the token, and the
        // CLI and the cockpit — which append to the same file — stamped
        // neither. The stamping is at the one place a record is written now, so
        // a face cannot forget it.
        let client = ClientRecord {
            name: "claude-code".to_owned(),
            version: "1.0".to_owned(),
            protocol: "2026-07-28".to_owned(),
            extensions: Vec::new(),
            capabilities: Vec::new(),
        };

        // Outside any scope: nothing is invented. A person at a terminal is the
        // operator, and a client record for them would be a fact nothing
        // established.
        let bare = stamped(&AuditEntry::new(Face::Cli, "run"));
        assert!(bare.client.is_none() && bare.token.is_none());

        // Inside one: every face that appends gets the same attribution.
        let inside = ACTOR
            .scope(Some(client.clone()), async {
                AUTHORISED_BY
                    .scope(Some("readonly".to_owned()), async {
                        [Face::Cli, Face::Mcp, Face::Server]
                            .map(|face| stamped(&AuditEntry::new(face, "run")))
                    })
                    .await
            })
            .await;
        for entry in &inside {
            assert_eq!(
                entry.client.as_ref().map(|c| c.name.as_str()),
                Some("claude-code")
            );
            assert_eq!(entry.token.as_deref(), Some("readonly"));
            assert_eq!(entry.action, "run");
        }
        assert_eq!(inside[0].face, Face::Cli);
        assert_eq!(inside[2].face, Face::Server);

        // A caller that knows better keeps what it said.
        let named = ACTOR
            .scope(Some(client), async {
                stamped(&AuditEntry::new(Face::Mcp, "run").token("full"))
            })
            .await;
        assert_eq!(named.token.as_deref(), Some("full"));
    }
}
