//! The telemetry ring: the last N samples per host, kept on the client.
//!
//! `status` fetches load, memory and GPU figures and throws them away. This
//! keeps them — a fixed-size ring per host under the state directory, appended
//! by whichever client sampled: a `status` call, the cockpit on its refresh,
//! the drain client when a placement preference asks for a fresh sample. There
//! is no daemon, so the window is only as dense as those; every answer read
//! from the ring says how many samples it was judged from.
//!
//! What falls out: sparklines in the cockpits, where an unreachable host is a
//! gap rather than a zero; `gpus --idle`, the cards whose utilisation stayed
//! under a threshold in every sample of a window; and a one-line sweep summary
//! for a prompt to read.
//!
//! The point type and the arithmetic compile everywhere, because a browser
//! renders a series it received. Only [`Ring`], which reads and writes files,
//! is `system`-gated.

use serde::{Deserialize, Serialize};

use crate::telemetry::HostSample;

/// One GPU at one moment, as much as the ring keeps of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpuPoint {
    /// Index as the driver reports it.
    pub index: u32,
    /// Utilisation percentage.
    pub util: u32,
    /// Temperature in degrees Celsius.
    pub temp: u32,
}

/// One host at one moment, as much as the ring keeps of it.
///
/// Deliberately narrower than [`HostSample`]: a ring is for trends, and the
/// figures a trend is drawn from are the load, the memory in use and the GPUs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Point {
    /// Milliseconds since the Unix epoch, on the sampling client's clock.
    pub at: u64,
    /// Whether the host answered. A point that did not is a gap in a series.
    pub reachable: bool,
    /// One-minute load average.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load: Option<f64>,
    /// Memory in use, as a percentage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_pct: Option<u32>,
    /// The GPUs, in driver order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpus: Vec<GpuPoint>,
    /// GPU compute processes, spacedeck's or not.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub gpu_procs: usize,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(n: &usize) -> bool {
    *n == 0
}

impl Point {
    /// Reduces a sample to a point, stamped `at`.
    #[must_use]
    pub fn of(sample: &HostSample, at: u64) -> Self {
        Self {
            at,
            reachable: sample.reachable,
            load: sample.load.map(|l| l[0]),
            mem_pct: sample.memory_used_pct(),
            gpus: sample
                .gpus
                .iter()
                .map(|g| GpuPoint {
                    index: g.index,
                    util: g.utilization_pct,
                    temp: g.temperature_c,
                })
                .collect(),
            gpu_procs: sample.gpu_processes,
        }
    }

    /// The busiest GPU's utilisation, when there is one.
    #[must_use]
    pub fn gpu_util(&self) -> Option<u64> {
        self.gpus.iter().map(|g| u64::from(g.util)).max()
    }

    /// The figure a fleet table's trend column shows: the busiest GPU's
    /// utilisation on a host that has GPUs, and otherwise the one-minute load
    /// as a percentage of one core, so both kinds of host draw a shape.
    #[must_use]
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    pub fn activity(&self) -> Option<u64> {
        self.gpu_util()
            .or_else(|| self.load.map(|l| (l.max(0.0) * 100.0).round() as u64))
    }
}

/// How many points a trend column shows.
pub const TREND_POINTS: usize = 12;

/// The utilisation a card must have stayed at or under to count as idle.
///
/// Five percent rather than zero: a card with a display attached, or one
/// running the driver's own housekeeping, reads a percent or two while nobody
/// is using it.
pub const DEFAULT_IDLE_THRESHOLD: u32 = 5;

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// A GPU that stayed idle through a window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdleGpu {
    /// Index as the driver reports it.
    pub index: u32,
    /// How many samples the verdict rests on.
    pub samples: usize,
    /// The highest utilisation seen in the window.
    pub max_util: u32,
}

/// The GPUs that stayed at or under `threshold` percent in every reachable
/// sample of `points`.
///
/// A GPU absent from any sample — a card that appeared mid-window, a host
/// that was down for part of it — is judged on the samples that saw it; the
/// count says how many. No sample at all means no verdict, and an empty list.
#[must_use]
pub fn idle_gpus(points: &[Point], threshold: u32) -> Vec<IdleGpu> {
    let mut seen: std::collections::BTreeMap<u32, (usize, u32)> = std::collections::BTreeMap::new();
    for point in points.iter().filter(|p| p.reachable) {
        for gpu in &point.gpus {
            let entry = seen.entry(gpu.index).or_insert((0, 0));
            entry.0 += 1;
            entry.1 = entry.1.max(gpu.util);
        }
    }
    seen.into_iter()
        .filter(|(_, (_, max_util))| *max_util <= threshold)
        .map(|(index, (samples, max_util))| IdleGpu {
            index,
            samples,
            max_util,
        })
        .collect()
}

/// The last `len` values of `pick` over `points`, oldest first, with an
/// unreachable point as `None` — a gap, which is what a sparkline should show
/// for a host that did not answer rather than a zero it never reported.
#[must_use]
pub fn series(
    points: &[Point],
    len: usize,
    pick: impl Fn(&Point) -> Option<u64>,
) -> Vec<Option<u64>> {
    let start = points.len().saturating_sub(len);
    points[start..]
        .iter()
        .map(|p| if p.reachable { pick(p) } else { None })
        .collect()
}

/// A series as a row of block characters, one per point, a space for a gap.
///
/// For a table cell, where a widget cannot go. Values are scaled to the
/// series' own maximum, so the row shows the shape and not the units.
#[must_use]
pub fn sparkline(series: &[Option<u64>]) -> String {
    const BARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
    let max = series.iter().flatten().copied().max().unwrap_or(0);
    series
        .iter()
        .map(|value| match value {
            None => ' ',
            Some(v) => {
                let level = (v * 7)
                    .checked_div(max)
                    .and_then(|l| usize::try_from(l).ok())
                    .unwrap_or(0);
                BARS[level.min(7)]
            }
        })
        .collect()
}

/// What the last sweep found, in one line's worth.
///
/// Written beside the ring after every sweep so a prompt can read `▲16 ●2`
/// without asking the fleet — and only when it is fresh, which is the
/// reader's rule to apply from `at`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweepSummary {
    /// Milliseconds since the Unix epoch, on the sampling client's clock.
    pub at: u64,
    /// Hosts swept.
    pub total: usize,
    /// Hosts that answered.
    pub reachable: usize,
    /// Hosts that did not.
    pub unreachable: usize,
    /// GPUs across the reachable hosts.
    pub gpus: usize,
    /// GPUs carrying at least one compute process, or over 5% utilised.
    pub gpus_busy: usize,
}

impl SweepSummary {
    /// Summarises one sweep.
    #[must_use]
    pub fn of(samples: &[HostSample], at: u64) -> Self {
        let reachable = samples.iter().filter(|s| s.reachable).count();
        let gpus = samples.iter().map(|s| s.gpus.len()).sum();
        let gpus_busy = samples
            .iter()
            .filter(|s| s.reachable)
            .map(|s| {
                if s.gpu_processes > 0 {
                    s.gpus.len().min(s.gpu_processes)
                } else {
                    s.gpus.iter().filter(|g| g.utilization_pct > 5).count()
                }
            })
            .sum();
        Self {
            at,
            total: samples.len(),
            reachable,
            unreachable: samples.len() - reachable,
            gpus,
            gpus_busy,
        }
    }

    /// The prompt form: `▲16 ●2`, hosts up and GPUs busy, with `▼n` for hosts
    /// down when there are any.
    #[must_use]
    pub fn glyphs(&self) -> String {
        use std::fmt::Write as _;

        let mut out = format!("▲{}", self.reachable);
        if self.unreachable > 0 {
            let _ = write!(out, " ▼{}", self.unreachable);
        }
        if self.gpus > 0 {
            let _ = write!(out, " ●{}", self.gpus_busy);
        }
        out
    }
}

/// Milliseconds since the Unix epoch, now.
///
/// Behind `system` because `SystemTime::now` **panics** on
/// `wasm32-unknown-unknown` — there is no system clock to read, and a browser
/// face that wants the moment takes it from `Date.now` and passes it in, the
/// way [`crate::job::JobId::age_seconds`] has always required.
#[cfg(feature = "system")]
#[must_use]
pub fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// One host's idleness over a window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdleHost {
    /// The host the ring was read for.
    pub host: String,
    /// How many of the window's samples reached it, which is what the verdict
    /// rests on: a host the sweep could not reach contributes no evidence.
    pub samples: usize,
    /// The cards that stayed under the threshold for every one of them.
    pub idle: Vec<IdleGpu>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// What the ring says about a set of hosts over a window.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdleReport {
    /// One row per host asked about, in the order they were given.
    pub hosts: Vec<IdleHost>,
    /// Lines nothing could parse, across every file read.
    ///
    /// Idleness is a claim about what the ring saw, and a file that has lost
    /// lines saw less than it says. Carried rather than swallowed so a face
    /// can say which file.
    pub skipped: usize,
}

/// Which cards stayed idle through the last `window_ms` for each of `hosts`.
#[cfg(feature = "system")]
#[must_use]
pub fn idle_over(
    ring: &Ring,
    hosts: &[String],
    window_ms: u64,
    threshold: u32,
    now_unix_ms: u64,
) -> IdleReport {
    let floor = now_unix_ms.saturating_sub(window_ms);
    let mut report = IdleReport::default();
    for host in hosts {
        let (all, skipped) = ring.read_counted(host);
        report.skipped += skipped;
        let points: Vec<Point> = all.into_iter().filter(|p| p.at >= floor).collect();
        report.hosts.push(IdleHost {
            host: host.clone(),
            samples: points.iter().filter(|p| p.reachable).count(),
            idle: idle_gpus(&points, threshold),
        });
    }
    report
}

/// The shortest a serialised [`Point`] line can be, in bytes.
///
/// A point is `{"at":…,"reachable":…}` at its very smallest — the host is the
/// file's name and every other field is optional — which is 26 bytes with a
/// zero stamp, plus the newline. Real stamps are thirteen digits, so real lines
/// are around forty; this is the floor, not the average, because it is used as a
/// lower bound to decide whether a file *could* hold more lines than the cap.
/// How many it does hold is still counted by reading, when it might matter.
#[cfg(feature = "system")]
const MIN_POINT_LINE_BYTES: usize = 24;

/// The ring on disk: one NDJSON file per host, capped at `keep` points.
///
/// Appends are cheap; when a file grows past twice the cap it is rewritten
/// to the last `keep` points, so the file is always between `keep` and
/// `2 * keep` lines and never scanned on the write path more than once per
/// `keep` appends.
#[cfg(feature = "system")]
#[derive(Debug, Clone)]
pub struct Ring {
    dir: std::path::PathBuf,
    keep: usize,
}

#[cfg(feature = "system")]
impl Ring {
    /// A ring under `dir`, keeping `keep` points per host.
    #[must_use]
    pub fn at(dir: impl Into<std::path::PathBuf>, keep: usize) -> Self {
        Self {
            dir: dir.into(),
            keep,
        }
    }

    /// The conventional location, `~/.local/state/spacedeck/telemetry/`.
    #[must_use]
    pub fn default_dir() -> Option<std::path::PathBuf> {
        let base = std::env::var_os("XDG_STATE_HOME")
            .map(std::path::PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME")
                    .map(|h| std::path::PathBuf::from(h).join(".local").join("state"))
            })?;
        Some(base.join("spacedeck").join("telemetry"))
    }

    /// The conventional ring, when a home directory can be determined and
    /// `keep` is not zero — zero is the configuration's way of turning the
    /// ring off.
    #[must_use]
    pub fn discover(keep: u32) -> Option<Self> {
        if keep == 0 {
            return None;
        }
        Self::default_dir().map(|dir| Self::at(dir, keep as usize))
    }

    /// Where this ring keeps its files.
    #[must_use]
    pub fn dir(&self) -> &std::path::Path {
        &self.dir
    }

    /// The file for one host. A name is an inventory name, which the parser
    /// keeps to a safe alphabet; the replacement is for a name that is not.
    fn file(&self, host: &str) -> std::path::PathBuf {
        let safe: String = host
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | '_') {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        self.dir.join(format!("{safe}.jsonl"))
    }

    /// Appends one sample's point, stamped now.
    ///
    /// # Errors
    ///
    /// The file could not be created, written or, when it was time, rewritten.
    pub fn record(&self, sample: &HostSample) -> std::io::Result<()> {
        self.record_at(sample, now_unix_ms())
    }

    /// Appends one sample's point with an explicit stamp.
    ///
    /// # Errors
    ///
    /// As [`Ring::record`].
    pub fn record_at(&self, sample: &HostSample, at: u64) -> std::io::Result<()> {
        use std::io::Write as _;

        crate::statedir::create_private_dir(&self.dir)?;
        let path = self.file(&sample.host);
        let point = Point::of(sample, at);
        let mut line = serde_json::to_string(&point).map_err(std::io::Error::other)?;
        line.push('\n');
        {
            // One `write_all` of one line into an `O_APPEND` file, as the audit
            // log and the usage counter already do: two syscalls let a second
            // writer land its record between the point and its newline, and
            // `serve`, the cockpit and `status --watch` sample the same hosts
            // from three processes.
            let mut file = crate::statedir::open_private(&path, true)?;
            file.write_all(line.as_bytes())?;
        }
        // Compaction, once per `keep` appends on average. It stays here in the
        // append rather than moving into `read`, so that a read-only verb —
        // `status`, `gpus --idle`, every `serve` handler — stays a reader.
        //
        // The size check is what makes "once per `keep` appends" true of the
        // *cost* and not only of the rewrite. The comment above has always said
        // the file is never scanned more than once per `keep` appends; the code
        // read the whole file on every single append to count its lines, on a
        // blocking call inside the async sampler, growing with `keep` forever.
        // A line cannot be shorter than `MIN_POINT_LINE_BYTES`, so a file below
        // `2 * keep` times that cannot hold more than `2 * keep` lines and
        // needs no reading at all.
        if std::fs::metadata(&path)?.len() < (2 * self.keep * MIN_POINT_LINE_BYTES) as u64 {
            return Ok(());
        }
        let text = std::fs::read_to_string(&path)?;
        let lines = text.lines().count();
        if lines > 2 * self.keep {
            let mut kept: String =
                text.lines()
                    .skip(lines - self.keep)
                    .fold(String::new(), |mut acc, l| {
                        acc.push_str(l);
                        acc.push('\n');
                        acc
                    });
            kept.shrink_to_fit();
            // Through a temporary and a rename. The truncate-then-write form
            // this replaces had a window in which the file was empty: a crash
            // inside it lost every point for that host, and a concurrent reader
            // saw a host with no history at all.
            crate::statedir::replace_private(&path, kept.as_bytes())?;
        }
        Ok(())
    }

    /// Every point kept for `host`, oldest first. A host with no file has no
    /// points; a malformed line is skipped, as the audit log's are.
    #[must_use]
    pub fn read(&self, host: &str) -> Vec<Point> {
        self.read_counted(host).0
    }

    /// As [`Ring::read`], and says how many lines did not parse.
    ///
    /// The count is what turns "this host has a short history" into "this
    /// host's history is damaged", which are the same picture on a sparkline
    /// and different facts.
    #[must_use]
    pub fn read_counted(&self, host: &str) -> (Vec<Point>, usize) {
        let Ok(text) = std::fs::read_to_string(self.file(host)) else {
            return (Vec::new(), 0);
        };
        let mut points: Vec<Point> = Vec::new();
        let mut skipped = 0_usize;
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str(line) {
                Ok(point) => points.push(point),
                Err(_) => skipped += 1,
            }
        }
        let start = points.len().saturating_sub(self.keep);
        points.drain(..start);
        (points, skipped)
    }

    /// The points for `host` no older than `window_ms` before `now`.
    #[must_use]
    pub fn since(&self, host: &str, now: u64, window_ms: u64) -> Vec<Point> {
        let floor = now.saturating_sub(window_ms);
        self.read(host)
            .into_iter()
            .filter(|p| p.at >= floor)
            .collect()
    }

    /// Records the sweep summary beside the ring.
    ///
    /// # Errors
    ///
    /// The file could not be written.
    pub fn write_summary(&self, summary: &SweepSummary) -> std::io::Result<()> {
        crate::statedir::create_private_dir(&self.dir)?;
        let mut text = serde_json::to_string(summary).map_err(std::io::Error::other)?;
        text.push('\n');
        // Replaced whole, atomically: a summary half-written by an interrupted
        // sweep is a parse error for every later reader, and the reader's own
        // fallback is "no sweep has ever run".
        crate::statedir::replace_private(&self.dir.join("summary.json"), text.as_bytes())
    }

    /// The last sweep summary, if one was written.
    #[must_use]
    pub fn read_summary(&self) -> Option<SweepSummary> {
        let text = std::fs::read_to_string(self.dir.join("summary.json")).ok()?;
        serde_json::from_str(&text).ok()
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
mod tests {
    use super::*;
    use crate::telemetry::GpuSample;

    fn gpu(index: u32, util: u32) -> GpuSample {
        GpuSample {
            index,
            name: "GB10".to_owned(),
            memory_total_mb: None,
            memory_used_mb: None,
            utilization_pct: util,
            temperature_c: 40,
            uuid: None,
        }
    }

    #[cfg(feature = "system")]
    #[test]
    fn the_shortest_possible_point_is_longer_than_the_bound_that_skips_reading() {
        // The append path skips counting lines when the file is too small to
        // hold more than the cap, and that shortcut is only sound while this
        // holds. The smallest point there is: one-character host, unreachable,
        // no load, no GPUs.
        let smallest = HostSample {
            host: "h".to_owned(),
            reachable: false,
            ..HostSample::default()
        };
        let line = serde_json::to_string(&Point::of(&smallest, 0)).unwrap();
        assert!(
            line.len() + 1 >= MIN_POINT_LINE_BYTES,
            "a point serialises to {} bytes, under the {MIN_POINT_LINE_BYTES}-byte bound: {line}",
            line.len() + 1
        );
    }

    fn sample(host: &str, reachable: bool, load: f64, gpus: Vec<GpuSample>) -> HostSample {
        HostSample {
            host: host.to_owned(),
            reachable,
            load: reachable.then_some([load, load, load]),
            gpus,
            slots: 1,
            ..HostSample::default()
        }
    }

    fn fixture() -> Vec<Point> {
        let mut points = Vec::new();
        for n in 0..10u64 {
            let util1 = if n == 4 { 80 } else { 1 };
            points.push(Point::of(
                &sample("queue1", true, 0.1, vec![gpu(0, 2), gpu(1, util1)]),
                n * 1000,
            ));
        }
        points.push(Point::of(&sample("queue1", false, 0.0, Vec::new()), 10_000));
        points
    }

    #[test]
    fn a_gpu_is_idle_only_when_every_sample_says_so() {
        let idle = idle_gpus(&fixture(), 5);
        assert_eq!(idle.len(), 1, "{idle:?}");
        assert_eq!(idle[0].index, 0);
        // Ten reachable samples saw it; the unreachable one did not.
        assert_eq!(idle[0].samples, 10);
        assert_eq!(idle[0].max_util, 2);
    }

    #[test]
    fn no_samples_is_no_verdict() {
        assert!(idle_gpus(&[], 5).is_empty());
        let down = vec![Point::of(&sample("a", false, 0.0, Vec::new()), 1)];
        assert!(idle_gpus(&down, 5).is_empty());
    }

    #[test]
    fn a_series_has_a_gap_where_the_host_was_down() {
        let points = fixture();
        let load = series(&points, 4, |p| p.load.map(|l| (l * 100.0) as u64));
        assert_eq!(load, vec![Some(10), Some(10), Some(10), None]);
        let util = series(&points, 11, Point::gpu_util);
        assert_eq!(util[4], Some(80));
        assert_eq!(util[10], None);
        assert_eq!(sparkline(&util).chars().nth(10), Some(' '));
        assert_eq!(sparkline(&util).chars().nth(4), Some('█'));
        assert_eq!(sparkline(&[]), "");
    }

    #[test]
    fn the_sweep_summary_counts_hosts_and_busy_cards() {
        let mut busy = sample("queue1", true, 0.5, vec![gpu(0, 90), gpu(1, 0)]);
        busy.gpu_processes = 0;
        let samples = vec![
            busy,
            sample("edge", true, 0.1, Vec::new()),
            sample("relay01", false, 0.0, Vec::new()),
        ];
        let summary = SweepSummary::of(&samples, 5);
        assert_eq!(
            (summary.total, summary.reachable, summary.unreachable),
            (3, 2, 1)
        );
        assert_eq!((summary.gpus, summary.gpus_busy), (2, 1));
        assert_eq!(summary.glyphs(), "▲2 ▼1 ●1");
        let quiet = SweepSummary::of(&samples[1..2], 5);
        assert_eq!(quiet.glyphs(), "▲1");
    }

    #[cfg(feature = "system")]
    #[test]
    fn the_ring_keeps_the_last_n_points_and_compacts_the_file() {
        let dir = std::env::temp_dir().join(format!("spacedeck-ring-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ring = Ring::at(&dir, 5);
        for n in 0..13u64 {
            ring.record_at(&sample("queue1", true, n as f64, Vec::new()), n)
                .unwrap();
        }
        let points = ring.read("queue1");
        assert_eq!(points.len(), 5);
        assert_eq!(points[0].at, 8);
        assert_eq!(points[4].at, 12);
        // Compacted on disk too, not only on read.
        let lines = std::fs::read_to_string(dir.join("queue1.jsonl"))
            .unwrap()
            .lines()
            .count();
        assert!(lines <= 10, "{lines}");
        assert_eq!(ring.since("queue1", 12, 2).len(), 3);
        assert!(ring.read("nobody").is_empty());

        ring.write_summary(&SweepSummary::of(&[], 7)).unwrap();
        assert_eq!(ring.read_summary().unwrap().at, 7);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    #[test]
    fn compaction_leaves_the_old_file_or_the_new_one_and_never_an_empty_one() {
        // The truncate-then-write form this replaces had a window in which the
        // file existed and held nothing. It cannot be crashed inside from a
        // test, so what is asserted is the property that makes the window
        // impossible: the compacting write goes to a temporary and arrives by
        // rename, so at every moment the host's file parses, and afterwards no
        // temporary is left behind for a reader to trip over.
        let dir =
            std::env::temp_dir().join(format!("spacedeck-ring-compact-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ring = Ring::at(&dir, 4);
        for n in 0..40_u64 {
            ring.record_at(&sample("queue1", true, n as f64, Vec::new()), n)
                .unwrap();
            // After every append, including the ones that compacted, the file
            // is whole: as many points as lines, and nothing unparsable.
            let (points, skipped) = ring.read_counted("queue1");
            assert_eq!(skipped, 0, "compaction left a partial line at {n}");
            assert!(!points.is_empty(), "the file was empty after {n}");
        }
        let names: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["queue1.jsonl".to_owned()], "{names:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_damaged_point_is_counted_rather_than_only_dropped() {
        use std::io::Write as _;

        let dir = std::env::temp_dir().join(format!("spacedeck-ring-torn-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ring = Ring::at(&dir, 8);
        ring.record_at(&sample("queue1", true, 1.0, Vec::new()), 1)
            .unwrap();
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.join("queue1.jsonl"))
            .unwrap();
        file.write_all(b"{\"at\":\n").unwrap();
        drop(file);
        let (points, skipped) = ring.read_counted("queue1");
        assert_eq!(points.len(), 1);
        assert_eq!(skipped, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_zero_cap_is_no_ring() {
        assert!(Ring::discover(0).is_none());
    }
}
