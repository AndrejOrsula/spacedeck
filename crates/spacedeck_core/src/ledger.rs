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
            schema: crate::contract::SCHEMA.to_owned(),
            at_unix_ms: now_unix_ms,
            at: crate::audit::rfc3339_utc(now_unix_ms / 1000),
            actor: std::env::var("USER")
                .or_else(|_| std::env::var("LOGNAME"))
                .unwrap_or_else(|_| "unknown".to_owned()),
            from: crate::audit::local_hostname(),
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
    let mut rows: std::collections::BTreeMap<String, TallyRow> = std::collections::BTreeMap::new();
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
            .unwrap_or(std::cmp::Ordering::Equal)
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
        let base = std::env::var_os("XDG_STATE_HOME")
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local").join("state"))
            })?;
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
    pub fn append(&self, entry: &LedgerEntry) -> std::io::Result<()> {
        if let Some(parent) = self.path.parent() {
            crate::statedir::create_private_dir(parent)?;
        }
        let line = serde_json::to_string(entry).map_err(std::io::Error::other)?;
        let mut file = crate::statedir::open_private(&self.path, true)?;
        file.write_all(line.as_bytes())?;
        file.write_all(b"\n")
    }

    /// Every line no older than `days` before `now`, oldest first. A missing
    /// file is an empty ledger; a malformed line is skipped.
    ///
    /// # Errors
    ///
    /// A file that exists and cannot be read.
    pub fn read(&self, now_unix_ms: u64, days: u32) -> std::io::Result<Vec<LedgerEntry>> {
        let text = match std::fs::read_to_string(&self.path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let floor = now_unix_ms.saturating_sub(u64::from(days) * 86_400_000);
        Ok(text
            .lines()
            .filter_map(|line| serde_json::from_str::<LedgerEntry>(line).ok())
            .filter(|entry| entry.at_unix_ms >= floor)
            .collect())
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::float_cmp,
    clippy::cast_precision_loss
)]
mod tests {
    use super::*;
    use crate::job::JobId;

    fn outcome(host: &str, slots: u32, status: JobStatus, placed: u64) -> JobOutcome {
        JobOutcome {
            index: 0,
            id: JobId::parse(&format!("sd-01ARZ3NDEKTSV4RRFFQ69G5FA{}", host.len())).unwrap(),
            host: host.to_owned(),
            tag: Some("train".to_owned()),
            status,
            slots,
            placed_at_unix_ms: placed,
        }
    }

    #[test]
    fn a_drained_manifest_yields_one_row_per_job_with_its_slot_hours() {
        // Two GPUs for an hour on queue1, one GPU for half an hour on queue2,
        // one lost job on edge that held its slot for ten minutes.
        let now = 10_000_000;
        let entries = vec![
            LedgerEntry::of(
                &outcome("queue1", 2, JobStatus::Exited(0), now - 3_600_000),
                Some("sweep"),
                now,
            ),
            LedgerEntry::of(
                &outcome("queue2", 1, JobStatus::Exited(0), now - 1_800_000),
                Some("sweep"),
                now,
            ),
            LedgerEntry::of(
                &outcome("edge", 1, JobStatus::Lost, now - 600_000),
                None,
                now,
            ),
        ];
        assert_eq!(entries[0].slot_hours, 2.0);
        assert_eq!(entries[1].slot_hours, 0.5);
        assert!(entries[0].succeeded() && !entries[2].succeeded());

        let by_manifest = tally(&entries, By::Manifest);
        assert_eq!(by_manifest[0].key, "sweep");
        assert_eq!(by_manifest[0].jobs, 2);
        assert_eq!(by_manifest[0].slot_hours, 2.5);
        assert_eq!(by_manifest[1].key, "-");
        let by_host = tally(&entries, By::Host);
        assert_eq!(by_host[0].key, "queue1");
        assert_eq!(by_host.len(), 3);
    }

    #[test]
    fn the_file_round_trips_and_the_window_applies() {
        let dir = std::env::temp_dir().join(format!("spacedeck-ledger-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ledger = Ledger::at(dir.join("ledger.jsonl"));
        let now = 100 * 86_400_000;
        assert!(ledger.read(now, 30).unwrap().is_empty());
        ledger
            .append(&LedgerEntry::of(
                &outcome("a", 1, JobStatus::Exited(0), now - 1000),
                Some("m"),
                now,
            ))
            .unwrap();
        ledger
            .append(&LedgerEntry::of(
                &outcome("b", 1, JobStatus::Exited(1), 0),
                Some("m"),
                now - 40 * 86_400_000,
            ))
            .unwrap();
        let recent = ledger.read(now, 30).unwrap();
        assert_eq!(recent.len(), 1);
        assert_eq!(recent[0].host, "a");
        assert_eq!(ledger.read(now, 365).unwrap().len(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
