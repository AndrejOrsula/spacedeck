//! The ledger: slot-hours per job, written on the driver at the moment a
//! client observed the job end.
//!
//! The targets write `started_at` and `ended_at` into every job directory,
//! and those directories are pruned after `job_retention_days`, so a ledger
//! read from the targets would forget every job older than the window. This
//! one is written on the driver, at the terminal transition the drain client
//! observed — the same moment `hooks.job_done` fires — from the driver's own
//! clock. A job nobody watched to its end has no line, which is the
//! honesty applied to accounting: the ledger says what was seen, and nothing
//! it did not see.
//!
//! Hours are slot-hours. On a GPU host a slot is a GPU (the inventory's
//! `slots` defaults to `gpus`), so the figure is GPU-hours where the fleet's
//! slots are GPUs, and it is named for what it counts rather than for what it
//! usually means.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::job::JobStatus;
use crate::schedule::JobOutcome;
use crate::statedir::{PruneReport, StateLock};
use crate::{audit, contract, paths, statedir};
use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::{cmp, io};

/// How many days back a ledger reading covers when nobody says.
pub const DEFAULT_DAYS: u32 = 30;

/// One line of the ledger.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LedgerEntry {
    /// Schema identifier, matching the rest of the machine-readable surface.
    pub schema: String,
    /// When the transition was observed, milliseconds since the Unix epoch.
    pub at_unix_ms: u64,
    /// The same instant, RFC 3339 UTC.
    pub at: String,
    /// The local user who ran the drain.
    pub actor: String,
    /// The machine the drain ran on.
    pub from: String,
    /// The manifest, when the drain had one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest: Option<String>,
    /// The job.
    pub job_id: String,
    /// Where it ran.
    pub host: String,
    /// Its label, when the manifest set one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    /// How it ended.
    pub status: String,
    /// Slots it held.
    pub slots: u32,
    /// Seconds between the driver placing it and the driver seeing it end.
    pub wall_s: u64,
    /// `slots × wall_s / 3600`.
    pub slot_hours: f64,
}

impl LedgerEntry {
    /// The line for one outcome, observed at `now`.
    #[must_use]
    pub fn of(outcome: &JobOutcome, manifest: Option<&str>, now_unix_ms: u64) -> Self {
        let wall_s = now_unix_ms.saturating_sub(outcome.placed_at_unix_ms) / 1000;
        Self {
            schema: contract::SCHEMA.to_owned(),
            at_unix_ms: now_unix_ms,
            at: audit::rfc3339_utc(now_unix_ms / 1000),
            actor: audit::current_actor(),
            from: audit::local_hostname(),
            manifest: manifest.map(ToOwned::to_owned),
            job_id: outcome.id.to_string(),
            host: outcome.host.clone(),
            tag: outcome.tag.clone(),
            status: outcome.status.to_string(),
            slots: outcome.slots,
            wall_s,
            slot_hours: f64::from(outcome.slots)
                * u32::try_from(wall_s).map_or(f64::MAX, f64::from)
                / 3600.0,
        }
    }

    /// Whether the job did its work: exited zero, as opposed to being killed,
    /// lost or failing.
    #[must_use]
    pub fn succeeded(&self) -> bool {
        self.status == JobStatus::Exited(0).to_string()
    }
}

/// What to total the ledger by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum By {
    /// Per manifest name; jobs without one under `-`.
    Manifest,
    /// Per submitting user.
    Actor,
    /// Per target host.
    Host,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// One row of a total.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TallyRow {
    /// The manifest, actor or host.
    pub key: String,
    /// Jobs observed ending.
    pub jobs: usize,
    /// Of which exited zero.
    pub succeeded: usize,
    /// Slot-hours, summed.
    pub slot_hours: f64,
    /// Wall seconds, summed.
    pub wall_s: u64,
}

/// Totals `entries` by `by`, largest first.
#[must_use]
pub fn tally(entries: &[LedgerEntry], by: By) -> Vec<TallyRow> {
    let mut rows: BTreeMap<String, TallyRow> = BTreeMap::new();
    for entry in entries {
        let key = match by {
            By::Manifest => entry.manifest.clone().unwrap_or_else(|| "-".to_owned()),
            By::Actor => entry.actor.clone(),
            By::Host => entry.host.clone(),
        };
        let row = rows.entry(key.clone()).or_insert_with(|| TallyRow {
            key,
            jobs: 0,
            succeeded: 0,
            slot_hours: 0.0,
            wall_s: 0,
        });
        row.jobs += 1;
        row.succeeded += usize::from(entry.succeeded());
        row.slot_hours += entry.slot_hours;
        row.wall_s += entry.wall_s;
    }
    let mut rows: Vec<TallyRow> = rows.into_values().collect();
    rows.sort_by(|a, b| {
        b.slot_hours
            .partial_cmp(&a.slot_hours)
            .unwrap_or(cmp::Ordering::Equal)
            .then_with(|| a.key.cmp(&b.key))
    });
    rows
}

/// The ledger file.
#[derive(Debug, Clone)]
pub struct Ledger {
    path: PathBuf,
}

impl Ledger {
    /// A ledger at an explicit path.
    #[must_use]
    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// The conventional location, `~/.local/state/spacedeck/ledger.jsonl`.
    #[must_use]
    pub fn default_path() -> Option<PathBuf> {
        let base = paths::state_home()?;
        Some(base.join("spacedeck").join("ledger.jsonl"))
    }

    /// The conventional ledger, if a home directory can be determined.
    #[must_use]
    pub fn discover() -> Option<Self> {
        Self::default_path().map(Self::at)
    }

    /// Where this ledger writes.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Appends one line.
    ///
    /// # Errors
    ///
    /// The directory or the file could not be created or written.
    pub fn append(&self, entry: &LedgerEntry) -> io::Result<()> {
        if let Some(parent) = self.path.parent() {
            statedir::create_private_dir(parent)?;
        }
        let mut line = serde_json::to_string(entry).map_err(io::Error::other)?;
        line.push('\n');
        let _lock = StateLock::acquire(&self.path)?;
        self.append_synced(&line)?;
        if let Some(parent) = self.path.parent() {
            statedir::sync_parent_dir(parent)?;
        }
        Ok(())
    }

    /// Appends one line and syncs the file before returning.
    fn append_synced(&self, line: &str) -> io::Result<()> {
        // One `write_all` of one line, as the audit log's append does: with
        // `O_APPEND` a single write is one atomic append, while the two-write
        // form let a second client's record land between this record and its
        // newline and produced a line that parses as neither.
        let mut file = statedir::open_private(&self.path, true)?;
        file.write_all(line.as_bytes())?;
        // Ledger entries feed accounting and are acknowledged only after their
        // bytes reach the local filesystem. Telemetry uses a weaker policy;
        // accounting does not silently accept the same crash-loss window.
        file.sync_all()?;
        drop(file);
        Ok(())
    }

    /// Removes lines older than `older_than_ms` before `now_unix_ms`.
    ///
    /// The same rule the trail is pruned by, for the same reason: this file
    /// grows by a line per observed job and nothing bounded it.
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
                serde_json::from_str::<LedgerEntry>(line)
                    .ok()
                    .filter(|entry| entry.schema == contract::SCHEMA)
                    .map(|entry| entry.at_unix_ms >= floor)
            },
            dry_run,
        )
    }

    /// Every line no older than `days` before `now`, oldest first. A missing
    /// file is an empty ledger; a malformed line is skipped.
    ///
    /// # Errors
    ///
    /// A file that exists and cannot be read.
    pub fn read(&self, now_unix_ms: u64, days: u32) -> io::Result<Vec<LedgerEntry>> {
        self.read_counted(now_unix_ms, days)
            .map(|read| read.entries)
    }

    /// As [`Ledger::read`], and says how many lines it could not parse.
    ///
    /// A skipped line is not nothing: the ledger is what `usage` and the
    /// usage-based priorities are computed from, so silently dropping records makes
    /// every number derived from them quietly smaller. Counting them is what
    /// lets a verb say so.
    ///
    /// # Errors
    ///
    /// A file that exists and cannot be read.
    pub fn read_counted(&self, now_unix_ms: u64, days: u32) -> io::Result<LedgerRead> {
        let _lock = StateLock::acquire(&self.path)?;
        let text =
            match statedir::read_to_string_bounded(&self.path, statedir::MAX_STATE_READ_BYTES) {
                Ok(text) => text,
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(LedgerRead::default()),
                Err(e) => return Err(e),
            };
        let floor = now_unix_ms.saturating_sub(u64::from(days) * 86_400_000);
        Ok(entries_since(&text, floor))
    }
}

/// The ledger text's records at or after `floor`, oldest first, and how many
/// lines did not parse.
fn entries_since(text: &str, floor: u64) -> LedgerRead {
    let mut read = LedgerRead::default();
    for line in text.lines() {
        // A blank line is not a malformed record: a file that ends in a
        // newline has one, and every file this writes does.
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<LedgerEntry>(line)
            .ok()
            .filter(|entry: &LedgerEntry| entry.schema == contract::SCHEMA)
        {
            Some(entry) => {
                if entry.at_unix_ms >= floor {
                    read.entries.push(entry);
                }
            }
            None => read.skipped += 1,
        }
    }
    read.entries.sort_by_key(|entry| entry.at_unix_ms);
    read
}

/// What one read of the ledger found.
#[derive(Debug, Default, Clone)]
pub struct LedgerRead {
    /// The records inside the window, oldest first.
    pub entries: Vec<LedgerEntry>,
    /// Lines that did not parse, whatever their date. A non-zero count is
    /// worth printing: it means the file has been truncated, interleaved or
    /// hand-edited, and every total drawn from it is short by that much.
    pub skipped: usize,
}

#[cfg(test)]
mod tests;
