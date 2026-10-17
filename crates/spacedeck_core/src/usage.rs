//! The read-path counter.
//!
//! The audit log records every mutating action and nothing else, which is
//! right for a security record and leaves half the surface unmeasured: nothing
//! says whether `status`, `sessions` or the cockpit's Sessions tab are used at
//! all, and two revisions of the  were re-ranked on guesses about that.
//!
//! This is the other half, and it is deliberately not an extension of the
//! audit log. It is **off unless enabled**, **local**, and records **a date, a
//! face and a verb** — no arguments, no hosts, no payloads, no actor — so that
//! turning it on costs nothing in privacy and deleting it costs one `rm`. Its
//! only reader is `spacedeck usage`, whose question is "which verbs did I use
//! last month", and its only purpose is to let real use, rather than another
//! analysis, decide what gets built next.
//!
//! The file is `~/.local/state/spacedeck/usage.tsv`: one line per use, three
//! tab-separated fields, appended with `O_APPEND` so concurrent faces on one
//! machine do not interleave a line. A line the reader does not understand is
//! skipped, never fatal — the file exists to answer a question.

use std::collections::BTreeMap;
#[cfg(feature = "system")]
use std::io::Write as _;
#[cfg(feature = "system")]
use std::path::{Path, PathBuf};
#[cfg(feature = "system")]
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

#[cfg(feature = "system")]
use crate::audit::{Face, rfc3339_utc};

/// The `[usage]` table of `config.toml`.
///
/// Every key has a default, so the whole table may be absent — which it is on
/// every configuration written before it existed.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    /// Count which verbs are used, locally, so `spacedeck usage` can answer.
    ///
    /// Off by default. When on, every CLI verb, MCP tool call and cockpit view
    /// change appends one line — the date, the face and the verb, nothing else
    /// — to `~/.local/state/spacedeck/usage.tsv`. Nothing reads the file but
    /// `spacedeck usage`, and deleting it loses nothing but the counts.
    ///
    /// ```toml
    /// [usage]
    /// enabled = true
    /// ```
    #[serde(default)]
    pub enabled: bool,
}

/// The counter's file.
#[derive(Debug, Clone)]
#[cfg(feature = "system")]
pub struct UsageCounter {
    path: PathBuf,
}

/// The counts for one verb.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct VerbCount {
    /// Every face together.
    pub total: u64,
    /// Broken down by the face that used it, keyed by the face's wire name.
    pub by_face: BTreeMap<String, u64>,
    /// The most recent date it was used, `YYYY-MM-DD`.
    pub last: String,
}

/// What the file says about a window of days.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Tally {
    /// The first day inside the window, `YYYY-MM-DD`.
    pub since: String,
    /// Per verb, most used first is the reader's job; this is alphabetical.
    pub verbs: BTreeMap<String, VerbCount>,
    /// Lines in the window, across every verb.
    pub total: u64,
    /// Lines the reader could not parse, for honesty rather than for action.
    pub skipped: u64,
}

#[cfg(feature = "system")]
impl UsageCounter {
    /// Opens the counter at an explicit path.
    #[must_use]
    pub fn at(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// The conventional location, `~/.local/state/spacedeck/usage.tsv`.
    ///
    /// Beside the audit log on purpose: one directory to point `XDG_STATE_HOME`
    /// at, one to exclude from a sync profile, one to delete.
    #[must_use]
    pub fn default_path() -> Option<PathBuf> {
        let base = std::env::var_os("XDG_STATE_HOME")
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local").join("state"))
            })?;
        Some(base.join("spacedeck").join("usage.tsv"))
    }

    /// The conventional counter, if a home directory can be determined.
    #[must_use]
    pub fn discover() -> Option<Self> {
        Self::default_path().map(Self::at)
    }

    /// The conventional counter, only when the configuration turns it on.
    ///
    /// The one constructor a face should use: it folds the opt-in into the
    /// handle, so a face holds `None` when recording is off and cannot record
    /// by mistake.
    #[must_use]
    pub fn if_enabled(usage: &Usage) -> Option<Self> {
        usage.enabled.then(Self::discover).flatten()
    }

    /// Where this counter writes.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Appends one use of `verb` through `face`, dated today.
    ///
    /// # Errors
    ///
    /// When the state directory or the file cannot be created or written. A
    /// caller should not fail its own work over this — a counter that could
    /// not count is not an event worth reporting to someone using the tool.
    pub fn note(&self, face: Face, verb: &str) -> std::io::Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default();
        self.note_on(&rfc3339_utc(now)[..10], face, verb)
    }

    /// [`Self::note`] with the date supplied, for tests and for replay.
    ///
    /// # Errors
    ///
    /// As [`Self::note`], and [`std::io::ErrorKind::InvalidInput`] before
    /// anything is written for a date that is not a calendar `YYYY-MM-DD`, or a
    /// verb that is empty or holds a control character: either would be a
    /// line the tally skips, or several lines where one use was meant.
    pub fn note_on(&self, date: &str, face: Face, verb: &str) -> std::io::Result<()> {
        if !valid_date(date) || verb.is_empty() || verb.chars().any(char::is_control) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("not a usage line: date {date:?}, verb {verb:?}"),
            ));
        }
        if let Some(dir) = self.path.parent() {
            crate::statedir::create_private_dir(dir)?;
        }
        let _lock = crate::statedir::StateLock::acquire(&self.path)?;
        let mut file = crate::statedir::open_private(&self.path, true)?;
        // One `write_all` of one line: with `O_APPEND` that is one atomic
        // append on every platform this runs on, so two faces writing at once
        // cannot leave half a line each.
        // Usage is advisory measurement rather than an audit or accounting
        // record. It intentionally accepts the crash-loss window of an
        // unsynced append; enabling it must not turn every read-only face into
        // a synchronous filesystem flush.
        file.write_all(format!("{date}\t{}\t{verb}\n", face_name(face)).as_bytes())
    }

    /// Counts the lines dated within the last `days` days, today included.
    ///
    /// A file that does not exist is an empty tally, not an error: a counter
    /// that was never turned on has nothing to say and that is an answer.
    ///
    /// # Errors
    ///
    /// When the file exists and cannot be read.
    pub fn tally(&self, days: u32) -> std::io::Result<Tally> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default();
        self.tally_at_result(now, days)
    }

    /// Removes lines dated before `since`, an RFC 3339 date such as
    /// `2026-06-01`.
    ///
    /// A date rather than a duration, because that is what this file holds:
    /// one line per use, dated to the day and carrying nothing else. Lines
    /// that stay are copied byte for byte and a line that is not three
    /// tab-separated fields is kept and counted, not deleted for being
    /// unreadable.
    ///
    /// # Errors
    ///
    /// The read or the replacement.
    pub fn prune(
        &self,
        since: &str,
        dry_run: bool,
    ) -> std::io::Result<crate::statedir::PruneReport> {
        crate::statedir::prune_lines(
            &self.path,
            &|line| {
                let mut fields = line.splitn(3, '\t');
                let (Some(date), Some(_), Some(verb)) =
                    (fields.next(), fields.next(), fields.next())
                else {
                    return None;
                };
                if !valid_date(date) || verb.is_empty() {
                    return None;
                }
                Some(date >= since)
            },
            dry_run,
        )
    }

    /// [`Self::tally`] as of `now_unix`, for tests.
    #[must_use]
    pub fn tally_at(&self, now_unix: u64, days: u32) -> Tally {
        self.tally_at_result(now_unix, days).unwrap_or_else(|_| {
            let since =
                rfc3339_utc(now_unix.saturating_sub(u64::from(days.saturating_sub(1)) * 86_400))
                    [..10]
                    .to_owned();
            Tally {
                since,
                ..Tally::default()
            }
        })
    }

    /// [`Self::tally_at`] with I/O errors preserved for diagnostics.
    ///
    /// A missing counter is an empty tally. An existing counter that cannot be
    /// read is returned as an error instead of being mistaken for no usage.
    /// Malformed lines remain non-fatal and are counted in [`Tally::skipped`].
    ///
    /// # Errors
    ///
    /// The underlying lock or read error.
    pub fn tally_at_result(&self, now_unix: u64, days: u32) -> std::io::Result<Tally> {
        let _lock = crate::statedir::StateLock::acquire(&self.path)?;
        let text = match crate::statedir::read_to_string_bounded(
            &self.path,
            crate::statedir::MAX_STATE_READ_BYTES,
        ) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(error) => return Err(error),
        };
        let since =
            rfc3339_utc(now_unix.saturating_sub(u64::from(days.saturating_sub(1)) * 86_400))[..10]
                .to_owned();
        Ok(tally_lines(&text, &since))
    }
}

/// The face's wire name, the same spelling the audit log uses.
#[cfg(feature = "system")]
fn face_name(face: Face) -> &'static str {
    match face {
        Face::Cli => "cli",
        Face::Mcp => "mcp",
        Face::Tui => "tui",
        Face::Server => "server",
    }
}

/// Counts every well-formed line dated `since` or later.
///
/// Dates are `YYYY-MM-DD`, so the comparison is on the text; that is the
/// reason the file uses that shape and not a timestamp.
#[cfg(feature = "system")]
fn tally_lines(text: &str, since: &str) -> Tally {
    let mut tally = Tally {
        since: since.to_owned(),
        ..Tally::default()
    };
    for line in text.lines() {
        let mut fields = line.splitn(3, '\t');
        let (Some(date), Some(face), Some(verb)) = (fields.next(), fields.next(), fields.next())
        else {
            tally.skipped += 1;
            continue;
        };
        if !valid_date(date) || verb.is_empty() {
            tally.skipped += 1;
            continue;
        }
        if date < since {
            continue;
        }
        let count = tally.verbs.entry(verb.to_owned()).or_default();
        count.total += 1;
        *count.by_face.entry(face.to_owned()).or_default() += 1;
        if date > count.last.as_str() {
            date.clone_into(&mut count.last);
        }
        tally.total += 1;
    }
    tally
}

/// A calendar date as `YYYY-MM-DD`, Gregorian, so that comparing two of them
/// as strings orders them as days.
#[cfg(feature = "system")]
fn valid_date(date: &str) -> bool {
    let shaped = date.len() == 10
        && date.as_bytes()[4] == b'-'
        && date.as_bytes()[7] == b'-'
        && date
            .bytes()
            .enumerate()
            .all(|(index, byte)| matches!(index, 4 | 7) || byte.is_ascii_digit());
    if !shaped {
        return false;
    }
    let number = |range: std::ops::Range<usize>| date[range].parse::<u32>().unwrap_or(0);
    let (year, month, day) = (number(0..4), number(5..7), number(8..10));
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=days).contains(&day)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn usage_is_disabled_by_default() {
        assert!(!Usage::default().enabled);
    }

    #[cfg(feature = "system")]
    fn scratch(name: &str) -> UsageCounter {
        let dir =
            std::env::temp_dir().join(format!("spacedeck-usage-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        UsageCounter::at(dir.join("usage.tsv"))
    }

    // 2026-09-04T12:00:00Z
    #[cfg(feature = "system")]
    const NOW: u64 = 1_788_523_200;

    #[cfg(feature = "system")]
    #[test]
    fn off_by_default_and_a_missing_file_is_an_empty_tally() {
        assert!(UsageCounter::if_enabled(&Usage::default()).is_none());
        let counter = scratch("missing");
        let tally = counter.tally_at(NOW, 30);
        assert_eq!(tally.total, 0);
        assert!(tally.verbs.is_empty());
        assert_eq!(tally.since, "2026-08-06");
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_line_is_a_date_a_face_and_a_verb_and_nothing_else() {
        let counter = scratch("shape");
        counter
            .note_on("2026-09-04", Face::Cli, "config sets")
            .unwrap();
        counter
            .note_on("2026-09-04", Face::Tui, "view sessions")
            .unwrap();
        let text = std::fs::read_to_string(counter.path()).unwrap();
        assert_eq!(
            text,
            "2026-09-04\tcli\tconfig sets\n2026-09-04\ttui\tview sessions\n"
        );
    }

    #[cfg(feature = "system")]
    #[test]
    fn the_window_counts_today_and_the_days_before_it_and_no_more() {
        let counter = scratch("window");
        counter.note_on("2026-08-05", Face::Cli, "status").unwrap(); // day 31: out
        counter.note_on("2026-08-06", Face::Cli, "status").unwrap(); // day 30: in
        counter.note_on("2026-09-04", Face::Mcp, "status").unwrap();
        counter
            .note_on("2026-09-04", Face::Cli, "sessions")
            .unwrap();
        let tally = counter.tally_at(NOW, 30);
        assert_eq!(tally.total, 3);
        let status = &tally.verbs["status"];
        assert_eq!(status.total, 2);
        assert_eq!(status.by_face["cli"], 1);
        assert_eq!(status.by_face["mcp"], 1);
        assert_eq!(status.last, "2026-09-04");
        assert_eq!(tally.verbs["sessions"].total, 1);
        // One day means today only.
        assert_eq!(counter.tally_at(NOW, 1).total, 2);
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_line_the_reader_does_not_understand_is_counted_as_skipped_not_fatal() {
        let tally = tally_lines(
            "garbage\n2026-09-04\tcli\tstatus\n2026-9-4\tcli\tx\n",
            "2026-01-01",
        );
        assert_eq!(tally.total, 1);
        assert_eq!(tally.skipped, 2);
        // Shaped like dates, and not days: they would sort after every real one.
        let tally = tally_lines(
            "2026-13-01\tcli\tx\n2026-02-30\tcli\tx\n2026-04-31\tcli\tx\n2026-00-10\tcli\tx\n",
            "2026-01-01",
        );
        assert_eq!((tally.total, tally.skipped), (0, 4));
    }

    #[cfg(feature = "system")]
    #[test]
    fn calendar_dates_are_checked_by_month_and_leap_year() {
        for good in ["2024-02-29", "2000-02-29", "2026-12-31", "2026-04-30"] {
            assert!(valid_date(good), "{good}");
        }
        for bad in [
            "2026-02-29",
            "1900-02-29",
            "2026-04-31",
            "2026-13-01",
            "2026-01-00",
        ] {
            assert!(!valid_date(bad), "{bad}");
        }
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_note_that_would_not_be_one_line_is_refused_before_writing() {
        let counter = scratch("refused");
        for (date, verb) in [
            ("2026-02-30", "status"),
            ("2026-09-04", ""),
            ("2026-09-04", "status\n2026-09-04\tcli\tforged"),
            ("2026-09-04", "a\tb"),
        ] {
            let error = counter.note_on(date, Face::Cli, verb).unwrap_err();
            assert_eq!(
                error.kind(),
                std::io::ErrorKind::InvalidInput,
                "{date} {verb:?}"
            );
        }
        assert!(!counter.path().exists());
    }

    #[cfg(unix)]
    #[cfg(feature = "system")]
    #[test]
    fn the_file_is_owner_only() {
        use std::os::unix::fs::PermissionsExt as _;

        let counter = scratch("mode");
        counter.note(Face::Cli, "status").unwrap();
        let mode = std::fs::metadata(counter.path())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o077, 0, "usage file is readable by others");
    }
}
