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

#[cfg(feature = "system")]
use sha2::Digest as _;
#[cfg(feature = "system")]
use sha2::Sha256;

#[cfg(feature = "system")]
use crate::paths;
#[cfg(feature = "system")]
use crate::statedir;
#[cfg(feature = "system")]
use crate::statedir::StateLock;
use crate::telemetry::{GpuProcess, HostSample};
use serde::Deserializer;
use std::collections::BTreeMap;
#[cfg(feature = "system")]
use std::collections::BTreeSet;
#[cfg(feature = "system")]
use std::collections::HashMap;
#[cfg(feature = "system")]
use std::collections::VecDeque;
#[cfg(feature = "system")]
use std::ffi::OsStr;
#[cfg(feature = "system")]
use std::fs::File;
#[cfg(feature = "system")]
use std::fs::{self, ReadDir};
#[cfg(feature = "system")]
use std::io;
#[cfg(feature = "system")]
use std::io::ErrorKind;
#[cfg(feature = "system")]
use std::io::SeekFrom;
#[cfg(feature = "system")]
use std::path::Path;
#[cfg(feature = "system")]
use std::path::PathBuf;
#[cfg(feature = "system")]
use std::sync::Arc;
#[cfg(feature = "system")]
use std::sync::Mutex;
#[cfg(feature = "system")]
use std::time;
#[cfg(feature = "system")]
use std::time::SystemTime;

/// Maximum process records retained in one new ring point.
pub const MAX_POINT_PROCESSES: usize = 8;
/// Maximum UTF-8 bytes retained for a process command observation.
pub const MAX_PROCESS_COMMAND_BYTES: usize = 256;
/// Maximum UTF-8 bytes retained for a process user observation.
pub const MAX_PROCESS_USER_BYTES: usize = 128;
/// Maximum UTF-8 bytes retained for the sampler writer label.
pub const MAX_SAMPLED_BY_BYTES: usize = 32;

/// One GPU at one moment, as much as the ring keeps of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpuPoint {
    /// Index as the driver reports it.
    pub index: u32,
    /// Utilisation percentage; zero when [`Self::util_unknown`].
    pub util: u32,
    /// Temperature in degrees Celsius; zero when [`Self::temp_unknown`].
    pub temp: u32,
    /// Whether the driver reported no utilisation figure (a MIG card).
    #[serde(default, skip_serializing_if = "is_false")]
    pub util_unknown: bool,
    /// Whether the driver reported no temperature figure.
    #[serde(default, skip_serializing_if = "is_false")]
    pub temp_unknown: bool,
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
    /// Whether the compute-process query failed, so `gpu_procs` is zero for
    /// want of an answer rather than because the cards were idle.
    ///
    /// Additive and optional: rows written before it, and rows whose query
    /// answered, omit it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub gpu_procs_unknown: bool,
    /// The client that wrote this point, when a newer writer supplied one.
    ///
    /// Old rows omit the field and therefore have unknown provenance.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_sampled_by"
    )]
    pub sampled_by: Option<String>,
    /// Bounded process details observed with this point.
    ///
    /// This is deliberately optional so rows written before process detail
    /// existed retain their original meaning.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_processes"
    )]
    pub processes: Option<Vec<GpuProcess>>,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(n: &usize) -> bool {
    *n == 0
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_false(value: &bool) -> bool {
    !*value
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
                    util_unknown: g.utilization_unknown,
                    temp_unknown: g.temperature_unknown,
                })
                .collect(),
            gpu_procs: sample.gpu_processes,
            gpu_procs_unknown: sample.gpu_processes_error.is_some(),
            sampled_by: None,
            processes: (sample.gpu_processes > 0 || !sample.processes.is_empty()).then(|| {
                sample
                    .processes
                    .iter()
                    .take(MAX_POINT_PROCESSES)
                    .map(bounded_process)
                    .collect()
            }),
        }
    }

    /// The busiest GPU's utilisation among the cards that report one, when
    /// there is one. A card whose utilisation is unknown is left out rather
    /// than read as 0 %.
    #[must_use]
    pub fn gpu_util(&self) -> Option<u64> {
        self.gpus
            .iter()
            .filter(|g| !g.util_unknown)
            .map(|g| u64::from(g.util))
            .max()
    }

    /// The figure a fleet table's trend column shows: the busiest GPU's
    /// utilisation on a host that has GPUs, and otherwise the one-minute load
    /// as a percentage of one core, so both kinds of host draw a shape.
    #[must_use]
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    pub fn activity(&self) -> Option<u64> {
        if self.gpus.is_empty() {
            self.load.map(|l| (l.max(0.0) * 100.0).round() as u64)
        } else {
            // A GPU host whose cards all withhold utilisation draws a gap, not
            // its load on a GPU scale.
            self.gpu_util()
        }
    }
}

/// Removes control characters and bounds an observation without splitting a
/// UTF-8 code point. Ring rows are operator-owned input, so this is also
/// applied while reducing a live sample before it reaches the file.
#[must_use]
pub(crate) fn bounded_text(value: &str, max_bytes: usize) -> String {
    let mut out = String::new();
    for character in value.chars().filter(|character| !character.is_control()) {
        let width = character.len_utf8();
        if out.len().saturating_add(width) > max_bytes {
            break;
        }
        out.push(character);
    }
    out
}

fn bounded_process(process: &GpuProcess) -> GpuProcess {
    GpuProcess {
        gpu: process.gpu,
        pid: process.pid,
        user: process
            .user
            .as_deref()
            .map(|value| bounded_text(value, MAX_PROCESS_USER_BYTES)),
        command: bounded_text(&process.command, MAX_PROCESS_COMMAND_BYTES),
        memory_mb: process.memory_mb,
    }
}

fn deserialize_sampled_by<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<String>::deserialize(deserializer)?;
    Ok(value
        .map(|value| bounded_text(&value, MAX_SAMPLED_BY_BYTES))
        .filter(|value| !value.is_empty()))
}

fn deserialize_processes<'de, D>(deserializer: D) -> Result<Option<Vec<GpuProcess>>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Vec<GpuProcess>>::deserialize(deserializer)?;
    Ok(value.map(|processes| {
        processes
            .into_iter()
            .take(MAX_POINT_PROCESSES)
            .map(|process| bounded_process(&process))
            .collect()
    }))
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
/// A GPU whose utilisation went unreported in any sample is not idle: its zero
/// is a placeholder, not a measurement.
#[must_use]
pub fn idle_gpus(points: &[Point], threshold: u32) -> Vec<IdleGpu> {
    let mut seen: BTreeMap<u32, (usize, u32, bool)> = BTreeMap::new();
    for point in points.iter().filter(|p| p.reachable) {
        for gpu in &point.gpus {
            let entry = seen.entry(gpu.index).or_insert((0, 0, false));
            entry.0 += 1;
            entry.1 = entry.1.max(gpu.util);
            entry.2 |= gpu.util_unknown;
        }
    }
    seen.into_iter()
        .filter(|(_, (_, max_util, unknown))| !unknown && *max_util <= threshold)
        .map(|(index, (samples, max_util, _))| IdleGpu {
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
                // In `u128`: `v * 7` overflows `u64` above `u64::MAX / 7`, a
                // value only hostile telemetry sends, but one that panicked in
                // a debug build and wrapped in a release one. A zero
                // maximum still divides to nothing, the lowest bar.
                let level = (u128::from(*v) * 7)
                    .checked_div(u128::from(max))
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
    /// A host whose process query failed counts every card busy, as
    /// `HostSample::looks_free` counts it not free.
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
                if s.gpu_processes_error.is_some() {
                    s.gpus.len()
                } else if s.gpu_processes > 0 {
                    s.gpus.len().min(s.gpu_processes)
                } else {
                    // A card that withholds its utilisation is not shown idle.
                    s.gpus
                        .iter()
                        .filter(|g| g.utilization_unknown || g.utilization_pct > 5)
                        .count()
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
    SystemTime::now()
        .duration_since(time::UNIX_EPOCH)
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
    idle_over_result(ring, hosts, window_ms, threshold, now_unix_ms).unwrap_or_default()
}

/// [`idle_over`] with ring lock, I/O and legacy-state errors preserved.
///
/// The compatibility function retains its historical empty-on-error result;
/// new callers should use this form so an unreadable or unmigrated file cannot
/// be presented as a host with no idle cards.
///
/// # Errors
///
/// The lock or read error for a host's ring file.
#[cfg(feature = "system")]
pub fn idle_over_result(
    ring: &Ring,
    hosts: &[String],
    window_ms: u64,
    threshold: u32,
    now_unix_ms: u64,
) -> io::Result<IdleReport> {
    let floor = now_unix_ms.saturating_sub(window_ms);
    let mut report = IdleReport::default();
    for host in hosts {
        let read = ring.read_report(host)?;
        report.skipped += read.skipped;
        // A point dated after `now` (a clock stepped back) is not inside the
        // window that ends now, however recent its stamp claims to be.
        let points: Vec<Point> = read
            .points
            .into_iter()
            .filter(|p| (floor..=now_unix_ms).contains(&p.at))
            .collect();
        report.hosts.push(IdleHost {
            host: host.clone(),
            samples: points.iter().filter(|p| p.reachable).count(),
            idle: idle_gpus(&points, threshold),
        });
    }
    Ok(report)
}

/// The shortest a serialised [`Point`] line can be, in bytes.
///
/// A point is `{"at":…,"reachable":…}` at its very smallest — the host is the
/// file's name and every other field is optional — which is 26 bytes with a
/// zero stamp, plus the newline. Real stamps are thirteen digits, so real lines
/// are around forty; this is the floor, not the average, because it is used as a
/// lower bound to decide whether a file *could* hold more lines than the cap.
/// How many it does hold is still counted, when it might matter: by reading the
/// file once, then by following each append's new bytes (`LineTally`).
#[cfg(feature = "system")]
const MIN_POINT_LINE_BYTES: usize = 24;

/// Maximum points a read operation retains, regardless of an oversized
/// `ring_samples` setting or an older writer's file.
#[cfg(feature = "system")]
pub const MAX_RING_READ_POINTS: usize = 4096;

/// The ring on disk: one NDJSON file per host, capped at `keep` points.
///
/// Appends are cheap; when a file grows past twice the point cap it is
/// rewritten to the last `keep` rows. A ring and its clones remember, in
/// memory only, how many lines each file held, so an append that is not due
/// for compaction reads only bytes it has not counted yet. The byte ceiling
/// can trigger earlier compaction and retain fewer rows. Telemetry remains best effort: a failed
/// append after successful compaction can leave the retained older suffix.
#[cfg(feature = "system")]
#[derive(Debug, Clone)]
pub struct Ring {
    dir: PathBuf,
    keep: usize,
    sampled_by: Option<String>,
    /// Line counts this ring (and its clones) last observed per host file.
    tallies: Arc<Mutex<LineTallies>>,
}

/// The per-file line counts a [`Ring`] carries between appends.
///
/// Memory only; nothing here is written to disk. A tally is a hint that saves
/// re-reading a file to count its lines, and is trusted only while the file
/// is recognisably the one counted (see [`Ring::tallied_lines`]).
#[cfg(feature = "system")]
#[derive(Debug, Default)]
struct LineTallies {
    files: HashMap<PathBuf, LineTally>,
    /// Appends that had to read a whole host file only to count its lines.
    #[cfg(test)]
    full_counts: usize,
}

/// Bytes of a counted file's end kept to recognise it on the next append.
#[cfg(feature = "system")]
const TALLY_TAIL_BYTES: usize = 64;

/// What one count of a host file found, and how to recognise that file.
///
/// `newlines` and `open_line` reproduce `str::lines().count()` exactly: one
/// line per newline, plus one for unterminated bytes after the last newline.
#[cfg(feature = "system")]
#[derive(Debug, Clone)]
struct LineTally {
    /// Device and inode: an append keeps them, a rename-replacement does not.
    identity: (u64, u64),
    /// The file length this tally describes.
    len: u64,
    newlines: usize,
    open_line: bool,
    /// The last [`TALLY_TAIL_BYTES`] bytes before `len`.
    tail: Vec<u8>,
}

#[cfg(feature = "system")]
impl LineTally {
    fn of(identity: (u64, u64), bytes: &[u8]) -> Self {
        Self {
            identity,
            len: 0,
            newlines: 0,
            open_line: false,
            tail: Vec::new(),
        }
        .extended(bytes)
    }

    /// This tally after `appended` was written at its end.
    fn extended(&self, appended: &[u8]) -> Self {
        let mut tail = Vec::with_capacity(TALLY_TAIL_BYTES);
        let keep_old = TALLY_TAIL_BYTES.saturating_sub(appended.len());
        tail.extend_from_slice(&self.tail[self.tail.len().saturating_sub(keep_old)..]);
        tail.extend_from_slice(&appended[appended.len().saturating_sub(TALLY_TAIL_BYTES)..]);
        Self {
            identity: self.identity,
            len: self.len.saturating_add(appended.len() as u64),
            newlines: self.newlines.saturating_add(
                appended
                    .iter()
                    .fold(0, |count, byte| count + usize::from(*byte == b'\n')),
            ),
            open_line: appended
                .last()
                .map_or(self.open_line, |byte| *byte != b'\n'),
            tail,
        }
    }

    fn lines(&self) -> usize {
        self.newlines.saturating_add(usize::from(self.open_line))
    }
}

/// The device and inode that name one file, where the platform has them.
#[cfg(feature = "system")]
#[cfg_attr(
    unix,
    expect(
        clippy::unnecessary_wraps,
        reason = "only Unix names a file by device and inode"
    )
)]
fn file_identity(metadata: &fs::Metadata) -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        Some((metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        None
    }
}

/// What one ring-file read found.
#[cfg(feature = "system")]
#[derive(Debug, Clone, Default)]
pub struct RingRead {
    /// Points that parsed, oldest first, capped at the ring's configured size.
    pub points: Vec<Point>,
    /// Non-empty lines that were malformed.
    pub skipped: usize,
}

/// What a diagnostic scan found across all ring files.
#[cfg(feature = "system")]
#[derive(Debug, Clone, Default)]
pub struct RingDiagnostics {
    /// Host files whose names use the current versioned format.
    pub files: usize,
    /// Parsed points across those files.
    pub samples: usize,
    /// Malformed point lines, or legacy files whose host identity is ambiguous.
    pub skipped: usize,
}

#[cfg(feature = "system")]
impl Ring {
    /// A ring under `dir`, keeping `keep` points per host.
    #[must_use]
    pub fn at(dir: impl Into<PathBuf>, keep: usize) -> Self {
        Self {
            dir: dir.into(),
            keep,
            sampled_by: None,
            tallies: Arc::default(),
        }
    }

    /// Stamps newly recorded points with the answering sampler identity.
    ///
    /// The label is bounded to [`MAX_SAMPLED_BY_BYTES`] UTF-8 bytes and
    /// control characters are removed. Existing rows remain unchanged, and
    /// an empty label deliberately means unknown provenance.
    #[must_use]
    pub fn with_sampled_by(mut self, sampled_by: &str) -> Self {
        let sampled_by = bounded_text(sampled_by, MAX_SAMPLED_BY_BYTES);
        self.sampled_by = (!sampled_by.is_empty()).then_some(sampled_by);
        self
    }

    /// The conventional location, `~/.local/state/spacedeck/telemetry/`.
    #[must_use]
    pub fn default_dir() -> Option<PathBuf> {
        let base = paths::state_home()?;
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
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn validate_read_limit(&self) -> io::Result<()> {
        if self.keep > MAX_RING_READ_POINTS {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "ring retention requests {} points, but the maximum retained read is {}",
                    self.keep, MAX_RING_READ_POINTS
                ),
            ));
        }
        Ok(())
    }

    /// The bounded current file for one host.
    ///
    /// The filename carries a SHA-256 digest rather than the host bytes. The
    /// exact UTF-8 identity is kept in a private sidecar and checked before
    /// every read or write, so a digest collision or a damaged directory entry
    /// cannot silently merge two histories. The digest also keeps every valid
    /// host name well below common filesystem filename limits.
    fn file(&self, host: &str) -> PathBuf {
        self.dir.join(format!("host-v2~{}.jsonl", digest_hex(host)))
    }

    /// The exact host identity stored beside a v2 ring file.
    fn identity_file(&self, host: &str) -> PathBuf {
        self.dir
            .join(format!("host-v2~{}.identity", digest_hex(host)))
    }

    /// The v1 collision-free path written by the first implementation.
    ///
    /// It remains readable and appendable so an operator can upgrade without
    /// losing samples written before the bounded-name format was introduced.
    fn v1_file(&self, host: &str) -> PathBuf {
        self.dir
            .join(format!("host-v1~{}.jsonl", hex_encode(host.as_bytes())))
    }

    /// The pre-sanitised path, retained only for explicit migration.
    fn legacy_file(&self, host: &str) -> PathBuf {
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

    /// The migration claim beside a legacy file.
    fn legacy_owner_file(&self, host: &str) -> PathBuf {
        let mut path = self.legacy_file(host);
        path.set_extension("jsonl.owner");
        path
    }

    /// Paths whose metadata may be consulted for one host.
    ///
    /// A v1 or legacy name can itself exceed a filesystem's filename limit for
    /// a long host. Such a path cannot exist on that filesystem and must not
    /// prevent the bounded v2 path from being used.
    fn candidate_paths(&self, host: &str) -> Vec<PathBuf> {
        let mut paths = vec![self.file(host), self.identity_file(host)];
        let v1 = self.v1_file(host);
        if path_name_fits(&v1) {
            paths.push(v1);
        }
        let legacy = self.legacy_file(host);
        if path_name_fits(&legacy) {
            paths.push(legacy);
            let owner = self.legacy_owner_file(host);
            if path_name_fits(&owner) {
                paths.push(owner);
            }
        }
        paths
    }

    /// Acquires all state locks used by a host transaction in one order.
    fn acquire_host_locks(&self, host: &str) -> io::Result<Vec<StateLock>> {
        acquire_locks(self.candidate_paths(host))
    }

    /// Selects the destination for an append while all candidate locks are
    /// held. A v2 identity is published before a new data file is opened.
    fn record_path_locked(&self, host: &str) -> io::Result<PathBuf> {
        let current = self.file(host);
        let identity = self.identity_file(host);
        if verified_current_state(&current, &identity, host)?.is_some() {
            return Ok(current);
        }

        if let Some(v1) = self.existing_v1_for_append(host)? {
            return Ok(v1);
        }

        self.refuse_unmigrated_legacy(host)?;

        publish_identity(&identity, host)?;
        Ok(current)
    }

    /// The existing v1 file an append continues, after checking that a
    /// legacy file beside it is owned by this host.
    fn existing_v1_for_append(&self, host: &str) -> io::Result<Option<PathBuf>> {
        let v1 = self.v1_file(host);
        if !(path_name_fits(&v1) && path_exists(&v1)?) {
            return Ok(None);
        }
        if path_name_fits(&self.legacy_file(host)) && path_exists(&self.legacy_file(host))? {
            let legacy = self.legacy_file(host);
            verify_existing_legacy_owner(&self.legacy_owner_file(host), &legacy, host)?;
        }
        Ok(Some(v1))
    }

    /// Refuses a host whose only history is an unmigrated legacy file.
    fn refuse_unmigrated_legacy(&self, host: &str) -> io::Result<()> {
        let legacy = self.legacy_file(host);
        if path_name_fits(&legacy) && path_exists(&legacy)? {
            return Err(legacy_requires_migration(&legacy));
        }
        Ok(())
    }

    /// Selects the source for a read while all candidate locks are held.
    fn read_path_locked(&self, host: &str) -> io::Result<Option<PathBuf>> {
        let current = self.file(host);
        let identity = self.identity_file(host);
        if let Some(current_exists) = verified_current_state(&current, &identity, host)? {
            if !current_exists {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("ring identity for {host:?} has no data file; interrupted publication"),
                ));
            }
            return Ok(Some(current));
        }

        let v1 = self.v1_file(host);
        if path_name_fits(&v1) && path_exists(&v1)? {
            return Ok(Some(v1));
        }

        self.refuse_unmigrated_legacy(host)?;
        Ok(None)
    }

    /// Appends and compacts one selected file. The lock vector is kept alive
    /// by this function for the whole transaction, including replacement.
    fn append_locked(&self, path: &Path, line: &[u8], _locks: Vec<StateLock>) -> io::Result<()> {
        use std::io::Write as _;

        let ceiling = usize::try_from(statedir::MAX_STATE_READ_BYTES).unwrap_or(usize::MAX);
        if line.len() > ceiling {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("ring point is {} bytes; maximum is {ceiling}", line.len()),
            ));
        }

        self.compact_before_append(path, line, ceiling)?;
        {
            // One `write_all` of one line into an `O_APPEND` file, as the audit
            // log and the usage counter already do: two syscalls let a second
            // writer land its record between the point and its newline, and
            // `serve`, the cockpit and `status --watch` sample the same hosts
            // from three processes.
            let mut file = statedir::open_private(path, true)?;
            file.write_all(line)?;
        }
        // Telemetry is a best-effort trend. It accepts a crash-loss window so
        // a high-frequency sampler does not turn every sample into a durable
        // filesystem flush; audit and accounting records use the stronger
        // policy in their append paths.
        self.compact_if_due(path)
    }

    /// Compacts before the append whenever the new complete line would cross
    /// the state-file ceiling.
    fn compact_before_append(&self, path: &Path, line: &[u8], ceiling: usize) -> io::Result<()> {
        // Compact before the append whenever the new complete line would
        // cross the existing 8 MiB state-file ceiling. This preserves a
        // suffix of complete newline-terminated rows and keeps the file
        // within the reader budget at every observable point in the write.
        let existing_len = match fs::metadata(path) {
            Ok(metadata) => usize::try_from(metadata.len()).unwrap_or(usize::MAX),
            Err(error) if error.kind() == ErrorKind::NotFound => 0,
            Err(error) => return Err(error),
        };
        if existing_len > ceiling.saturating_sub(line.len()) {
            let bytes = statedir::read_bytes_bounded(path, statedir::MAX_STATE_READ_BYTES)?;
            let kept = compact_suffix(
                &bytes,
                ceiling.saturating_sub(line.len()),
                self.keep.saturating_sub(1),
            )?;
            statedir::replace_private(path, &kept)?;
        }
        Ok(())
    }

    /// Rewrites the file to its last `keep` lines once it holds more than
    /// twice that many.
    fn compact_if_due(&self, path: &Path) -> io::Result<()> {
        // Compaction, once per `keep` appends on average. It stays here in the
        // append rather than moving into `read`, so that a read-only verb —
        // `status`, `gpus --idle`, every `serve` handler — stays a reader.
        //
        // The size check is what makes "once per `keep` appends" true of the
        // *cost* and not only of the rewrite. A line cannot be shorter than
        // `MIN_POINT_LINE_BYTES`, so a file below `2 * keep` times that cannot
        // hold more than `2 * keep` lines and needs no reading at all.
        let threshold = self
            .keep
            .saturating_mul(2)
            .saturating_mul(MIN_POINT_LINE_BYTES);
        if fs::metadata(path)?.len() < threshold as u64 {
            return Ok(());
        }
        // Real rows are several times that floor, so a file passes the size
        // long before it holds `2 * keep` lines. Past it, the count follows
        // the appends: only bytes this ring has not yet counted are read, and
        // the whole file is read to count it only when no tally applies.
        let due = self.keep.saturating_mul(2);
        let tallied = self.tallied_lines(path)?;
        if tallied.is_some_and(|lines| lines <= due) {
            return Ok(());
        }
        #[cfg(test)]
        if tallied.is_none()
            && let Ok(mut tallies) = self.tallies.lock()
        {
            tallies.full_counts += 1;
        }
        let text = statedir::read_to_string_bounded(path, statedir::MAX_STATE_READ_BYTES)?;
        self.compact_counted(path, &text, due)
    }

    /// Keeps the last `keep` of `text`'s lines when it has more than `due`,
    /// and records the file's new tally either way.
    fn compact_counted(&self, path: &Path, text: &str, due: usize) -> io::Result<()> {
        let lines = text.lines().count();
        if lines > due {
            let mut kept: String =
                text.lines()
                    .skip(lines - self.keep)
                    .fold(String::new(), |mut acc, line| {
                        acc.push_str(line);
                        acc.push('\n');
                        acc
                    });
            kept.shrink_to_fit();
            // Through a temporary and a rename. The truncate-then-write form
            // this replaces had a window in which the file was empty: a crash
            // inside it lost every point for that host, and a concurrent reader
            // saw a host with no history at all.
            statedir::replace_private(path, kept.as_bytes())?;
            self.remember_lines(path, kept.as_bytes())?;
        } else {
            self.remember_lines(path, text.as_bytes())?;
        }
        Ok(())
    }

    /// The line count of `path` from this ring's tally, reading only the
    /// bytes appended since it was taken; `None` when no tally applies.
    ///
    /// Called under the host lock, so every other writer of the file is
    /// either finished appending or has replaced it by rename. A tally
    /// applies while the file has the same device and inode, has not shrunk,
    /// and still holds the bytes the tally ended with; anything else (a
    /// compaction by another process, a hand edit, a reused inode) is
    /// counted in full again. An in-place edit that keeps all three is not
    /// detected, and only shifts when compaction runs: reads still keep the
    /// last `keep` rows, and the byte ceiling still bounds the file.
    fn tallied_lines(&self, path: &Path) -> io::Result<Option<usize>> {
        let tally = match self.tallies.lock() {
            Ok(tallies) => tallies.files.get(path).cloned(),
            Err(_) => return Ok(None),
        };
        let Some(tally) = tally else {
            return Ok(None);
        };
        let Some(bytes) = read_since_tally(path, &tally)? else {
            self.forget_lines(path);
            return Ok(None);
        };
        let next = tally.extended(&bytes[tally.tail.len()..]);
        let lines = next.lines();
        if let Ok(mut tallies) = self.tallies.lock() {
            tallies.files.insert(path.to_path_buf(), next);
        }
        Ok(Some(lines))
    }

    /// Records that `path` now holds exactly `bytes`, for the next append.
    fn remember_lines(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let metadata = fs::metadata(path)?;
        match file_identity(&metadata) {
            Some(identity) if metadata.is_file() && metadata.len() == bytes.len() as u64 => {
                if let Ok(mut tallies) = self.tallies.lock() {
                    tallies
                        .files
                        .insert(path.to_path_buf(), LineTally::of(identity, bytes));
                }
            }
            _ => self.forget_lines(path),
        }
        Ok(())
    }

    fn forget_lines(&self, path: &Path) {
        if let Ok(mut tallies) = self.tallies.lock() {
            tallies.files.remove(path);
        }
    }

    /// Appends one sample's point, stamped now.
    ///
    /// # Errors
    ///
    /// The file could not be created, written or, when it was time, rewritten.
    pub fn record(&self, sample: &HostSample) -> io::Result<()> {
        self.record_at(sample, now_unix_ms())
    }

    /// Appends one sample's point with an explicit stamp.
    ///
    /// # Errors
    ///
    /// As [`Ring::record`].
    pub fn record_at(&self, sample: &HostSample, at: u64) -> io::Result<()> {
        self.validate_read_limit()?;
        let mut point = Point::of(sample, at);
        point.sampled_by.clone_from(&self.sampled_by);
        let mut line = serde_json::to_vec(&point).map_err(io::Error::other)?;
        line.push(b'\n');
        let ceiling = usize::try_from(statedir::MAX_STATE_READ_BYTES).unwrap_or(usize::MAX);
        if line.len() > ceiling {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("ring point is {} bytes; maximum is {ceiling}", line.len()),
            ));
        }
        statedir::create_private_dir(&self.dir)?;
        let locks = self.acquire_host_locks(&sample.host)?;
        let path = self.record_path_locked(&sample.host)?;
        self.append_locked(&path, &line, locks)
    }

    /// Every point kept for `host`, oldest first. A host with no file has no
    /// points; a malformed line is skipped, as the audit log's are.
    #[must_use]
    pub fn read(&self, host: &str) -> Vec<Point> {
        self.read_report(host)
            .map_or_else(|_| Vec::new(), |read| read.points)
    }

    /// As [`Ring::read`], and says how many lines did not parse.
    ///
    /// The count is what turns "this host has a short history" into "this
    /// host's history is damaged", which are the same picture on a sparkline
    /// and different facts.
    #[must_use]
    pub fn read_counted(&self, host: &str) -> RingRead {
        self.read_report(host).unwrap_or_default()
    }

    /// Reads one host file while preserving I/O and identity failures.
    ///
    /// A v2 file must have a matching exact-identity sidecar. Existing v1
    /// files remain readable during migration. A missing current file with
    /// an identity is interrupted publication and returns an error. Without
    /// either file, history is empty unless the old sanitised filename exists. The latter is
    /// refused: without an identity in the old format, a file named
    /// `a_b.jsonl` cannot safely be assigned to either `a_b` or `a/b`. Use
    /// [`Ring::migrate_legacy`] after selecting the owner during a quiet
    /// migration window. Malformed lines are kept in place and counted in the
    /// returned report.
    ///
    /// # Errors
    ///
    /// The lock or read error, or [`std::io::ErrorKind::InvalidData`] for an
    /// identity mismatch, interrupted publication, an unverifiable v2 file, or a legacy file that has
    /// not been explicitly migrated.
    pub fn read_report(&self, host: &str) -> io::Result<RingRead> {
        self.validate_read_limit()?;
        let locks = self.acquire_host_locks(host)?;
        let path = self.read_path_locked(host)?;
        let Some(path) = path else {
            return Ok(RingRead::default());
        };
        let _locks = locks;
        read_points(&path, self.keep)
    }

    /// Moves one explicitly selected legacy file to a verified v2 name.
    ///
    /// The old file is intentionally preserved for review and rollback. The
    /// migration writes an owner marker beside it; a later attempt to assign
    /// the same legacy bytes to a different host returns `InvalidData` instead
    /// of silently sharing history. Because the old format did not store an
    /// identity, choosing the first owner remains an operator action and must
    /// happen while older writers are quiesced. An existing v1 file is kept as
    /// the compatibility destination and receives the legacy bytes.
    ///
    /// # Errors
    ///
    /// I/O, a conflicting owner marker, an unverifiable current file, or
    /// `AlreadyExists` when a new file was created by another migration.
    pub fn migrate_legacy(&self, host: &str) -> io::Result<()> {
        statedir::create_private_dir(&self.dir)?;
        let (legacy, owner) = self.migration_legacy_paths(host)?;
        let mut paths = self.candidate_paths(host);
        paths.push(owner.clone());
        let locks = acquire_locks(paths)?;
        let bytes = match statedir::read_bytes_bounded(&legacy, statedir::MAX_STATE_READ_BYTES) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        verify_or_publish_owner(&owner, &legacy, host)?;

        self.publish_legacy_samples(host, &bytes)?;
        let _locks = locks;
        Ok(())
    }

    /// Resolves legacy migration paths and rejects filenames the filesystem cannot hold.
    fn migration_legacy_paths(&self, host: &str) -> io::Result<(PathBuf, PathBuf)> {
        let legacy = self.legacy_file(host);
        if !path_name_fits(&legacy) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("legacy ring filename for host {host:?} is too long"),
            ));
        }
        let owner = self.legacy_owner_file(host);
        if !path_name_fits(&owner) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("legacy ring owner filename for host {host:?} is too long"),
            ));
        }
        Ok((legacy, owner))
    }

    /// Migrates the samples into the current or compatible v1 destination.
    fn publish_legacy_samples(&self, host: &str, bytes: &[u8]) -> io::Result<()> {
        let current = self.file(host);
        let identity = self.identity_file(host);
        let v1 = self.v1_file(host);
        let current_exists = path_exists(&current)?;
        let identity_exists = path_exists(&identity)?;
        if current_exists || identity_exists {
            return Self::publish_legacy_with_identity(
                &current,
                &identity,
                host,
                current_exists,
                bytes,
            );
        }
        if path_name_fits(&v1) && path_exists(&v1)? {
            Self::append_legacy_to_v1(&v1, bytes)
        } else {
            Self::publish_legacy_as_current(&current, &identity, host, bytes)
        }
    }

    /// Verifies the current ring identity and finishes a pending data publication.
    fn publish_legacy_with_identity(
        current: &Path,
        identity: &Path,
        host: &str,
        current_exists: bool,
        bytes: &[u8],
    ) -> io::Result<()> {
        verify_identity_state(current, identity, host, current_exists)?;
        if !current_exists {
            statedir::publish_private_noclobber(current, bytes)?;
        }
        Ok(())
    }

    /// Retains any existing v1 data and appends legacy samples once.
    fn append_legacy_to_v1(v1: &Path, bytes: &[u8]) -> io::Result<()> {
        // A v1 file may already hold samples written by the previous
        // unreleased format. Keep that file as the active compatibility
        // destination so migration does not hide its history. The owner
        // marker makes the operation repeatable after a crash or an
        // operator retry: the same legacy bytes are not appended twice.
        let existing = statedir::read_bytes_bounded(v1, statedir::MAX_STATE_READ_BYTES)?;
        if !existing.ends_with(bytes) {
            use std::io::Write as _;

            let mut file = statedir::open_private(v1, true)?;
            file.write_all(bytes)?;
            file.sync_all()?;
        }
        Ok(())
    }

    /// Publishes a new current ring, verifying identity if another writer already published it.
    fn publish_legacy_as_current(
        current: &Path,
        identity: &Path,
        host: &str,
        bytes: &[u8],
    ) -> io::Result<()> {
        // Publish the identity first. If the process dies before the data
        // publication, a later writer can safely finish the empty file;
        // data without an identity is never accepted.
        Self::publish_migration_file(identity, host.as_bytes(), identity, host)?;
        Self::publish_migration_file(current, bytes, identity, host)
    }

    /// Publishes without replacing a file, checking the owner if it already exists.
    fn publish_migration_file(
        path: &Path,
        bytes: &[u8],
        identity: &Path,
        host: &str,
    ) -> io::Result<()> {
        match statedir::publish_private_noclobber(path, bytes) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                verify_identity(identity, host)
            }
            Err(error) => Err(error),
        }
    }

    /// Scans ring files for diagnostics without treating a damaged line,
    /// ambiguous legacy file, identity mismatch or unreadable file as an
    /// empty ring.
    ///
    /// # Errors
    ///
    /// The directory, lock or file I/O error.
    pub fn diagnostics(&self) -> io::Result<RingDiagnostics> {
        let entries = match fs::read_dir(&self.dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Ok(RingDiagnostics::default());
            }
            Err(error) => return Err(error),
        };
        let mut diagnostics = RingDiagnostics::default();
        let (data, mut identities) = Self::scan_diagnostic_ring_files(entries, &mut diagnostics)?;
        Self::read_diagnostic_ring_files(data, &mut identities, &mut diagnostics)?;

        // An identity without a data file is an interrupted publication. It
        // is safe to recover on the next write, but diagnostics must expose it
        // instead of presenting a silently empty host history.
        for identity in identities {
            let _locks = acquire_locks(vec![identity])?;
            diagnostics.skipped += 1;
        }
        Ok(diagnostics)
    }

    /// Finds ring files and counts ambiguous legacy data under its file lock.
    fn scan_diagnostic_ring_files(
        entries: ReadDir,
        diagnostics: &mut RingDiagnostics,
    ) -> io::Result<(Vec<PathBuf>, BTreeSet<PathBuf>)> {
        let mut data = Vec::new();
        let mut identities = BTreeSet::new();
        for entry in entries {
            let path = entry?.path();
            let Some(name) = path.file_name().and_then(OsStr::to_str) else {
                continue;
            };
            if is_v2_name(name) || is_v1_name(name) {
                data.push(path);
            } else if is_v2_identity_name(name) {
                identities.insert(path);
            } else if path
                .extension()
                .is_some_and(|extension| extension == "jsonl")
            {
                // The old sanitised name has no host identity. Count the file
                // as damage so doctor cannot report a healthy empty ring while
                // migration evidence is still ambiguous.
                let _locks = acquire_locks(vec![path])?;
                diagnostics.skipped += 1;
            }
        }
        Ok((data, identities))
    }

    /// Locks each data file with its identity and counts valid and damaged samples.
    fn read_diagnostic_ring_files(
        data: Vec<PathBuf>,
        identities: &mut BTreeSet<PathBuf>,
        diagnostics: &mut RingDiagnostics,
    ) -> io::Result<()> {
        for path in data {
            let Some(name) = path.file_name().and_then(OsStr::to_str) else {
                continue;
            };
            diagnostics.files += 1;
            let identity = is_v2_name(name).then(|| path.with_extension("identity"));
            let mut lock_paths = vec![path.clone()];
            if let Some(identity) = &identity {
                lock_paths.push(identity.clone());
            }
            let _locks = acquire_locks(lock_paths)?;
            if let Some(identity) = &identity {
                let valid = diagnostic_ring_identity_matches(identity, name)?;
                identities.remove(identity);
                if !valid {
                    diagnostics.skipped += 1;
                    continue;
                }
            }
            Self::tally_diagnostic_ring(&path, diagnostics)?;
        }

        Ok(())
    }

    /// Tallies parseable and damaged rows in an already locked ring file.
    fn tally_diagnostic_ring(path: &Path, diagnostics: &mut RingDiagnostics) -> io::Result<()> {
        let text = match statedir::read_to_string_bounded(path, statedir::MAX_STATE_READ_BYTES) {
            Ok(text) => text,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str::<Point>(line) {
                Ok(_) => diagnostics.samples += 1,
                Err(_) => diagnostics.skipped += 1,
            }
        }
        Ok(())
    }

    /// The points for `host` no older than `window_ms` before `now`, and none
    /// dated after it.
    #[must_use]
    pub fn since(&self, host: &str, now: u64, window_ms: u64) -> Vec<Point> {
        let floor = now.saturating_sub(window_ms);
        self.read(host)
            .into_iter()
            .filter(|p| (floor..=now).contains(&p.at))
            .collect()
    }

    /// Records the sweep summary beside the ring.
    ///
    /// # Errors
    ///
    /// The file could not be written.
    pub fn write_summary(&self, summary: &SweepSummary) -> io::Result<()> {
        statedir::create_private_dir(&self.dir)?;
        let mut text = serde_json::to_string(summary).map_err(io::Error::other)?;
        text.push('\n');
        let path = self.dir.join("summary.json");
        let _lock = StateLock::acquire(&path)?;
        // Replaced whole, atomically: a summary half-written by an interrupted
        // sweep is a parse error for every later reader, and the reader's own
        // fallback is "no sweep has ever run".
        statedir::replace_private(&path, text.as_bytes())
    }

    /// The last sweep summary, if one was written.
    #[must_use]
    pub fn read_summary(&self) -> Option<SweepSummary> {
        self.read_summary_result().ok().flatten()
    }

    /// Reads the sweep summary while preserving I/O and parse failures.
    ///
    /// # Errors
    ///
    /// The lock or read error, or `InvalidData` when the summary is malformed.
    pub fn read_summary_result(&self) -> io::Result<Option<SweepSummary>> {
        let path = self.dir.join("summary.json");
        let _lock = StateLock::acquire(&path)?;
        let text = match statedir::read_to_string_bounded(&path, statedir::MAX_STATE_READ_BYTES) {
            Ok(text) => text,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        serde_json::from_str(&text)
            .map(Some)
            .map_err(|error| io::Error::new(ErrorKind::InvalidData, error))
    }
}

#[cfg(feature = "system")]
fn path_name_fits(path: &Path) -> bool {
    path.file_name().is_some_and(|name| name.len() <= 255)
        && statedir::lock_path(path)
            .file_name()
            .is_some_and(|name| name.len() <= 255)
}

/// Retains the newest complete rows that fit both byte and point budgets. A
/// final unterminated fragment is retained only when it parses as a complete
/// point, and receives its missing newline during replacement.
/// Rows outside the retained point budget are expired without validation.
#[cfg(feature = "system")]
fn compact_suffix(bytes: &[u8], max_bytes: usize, max_rows: usize) -> io::Result<Vec<u8>> {
    if max_bytes == 0 || max_rows == 0 {
        return Ok(Vec::new());
    }
    let mut selected: Vec<(&[u8], bool)> = Vec::new();
    let mut used = 0usize;
    for row in bytes.split_inclusive(|byte| *byte == b'\n').rev() {
        if selected.len() >= max_rows {
            break;
        }
        let Some(unterminated) = compactable_row(row)? else {
            continue;
        };
        let row_bytes = row.len().saturating_add(usize::from(unterminated));
        if row_bytes > max_bytes.saturating_sub(used) {
            break;
        }
        used = used.saturating_add(row_bytes);
        selected.push((row, unterminated));
    }
    selected.reverse();
    let mut output = Vec::with_capacity(used);
    for (row, unterminated) in selected {
        output.extend_from_slice(row);
        if unterminated {
            output.push(b'\n');
        }
    }
    Ok(output)
}

/// Whether a compaction row is unterminated, `None` for a row compaction
/// skips (blank, or a torn final fragment), or an error for a malformed
/// complete row.
#[cfg(feature = "system")]
fn compactable_row(row: &[u8]) -> io::Result<Option<bool>> {
    if row.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    let unterminated = !row.ends_with(b"\n");
    if serde_json::from_slice::<Point>(row).is_err() {
        if unterminated {
            return Ok(None);
        }
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "ring byte compaction refused: malformed row would hide damaged history",
        ));
    }
    Ok(Some(unterminated))
}

#[cfg(feature = "system")]
fn path_exists(path: &Path) -> io::Result<bool> {
    match fs::metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(feature = "system")]
fn acquire_locks(mut paths: Vec<PathBuf>) -> io::Result<Vec<StateLock>> {
    paths.sort_by_key(|path| statedir::lock_path(path));
    paths.dedup();
    paths
        .into_iter()
        .map(|path| StateLock::acquire(&path))
        .collect()
}

/// Publishes a new v2 identity sidecar, accepting one a concurrent writer
/// published for the same host.
#[cfg(feature = "system")]
fn publish_identity(identity: &Path, host: &str) -> io::Result<()> {
    match statedir::publish_private_noclobber(identity, host.as_bytes()) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => verify_identity(identity, host),
        Err(error) => Err(error),
    }
}

/// Whether the bounded v2 data file exists, once either it or its identity
/// sidecar does and the sidecar names `host`; `None` when neither exists.
#[cfg(feature = "system")]
fn verified_current_state(current: &Path, identity: &Path, host: &str) -> io::Result<Option<bool>> {
    let current_exists = path_exists(current)?;
    let identity_exists = path_exists(identity)?;
    if !(current_exists || identity_exists) {
        return Ok(None);
    }
    if !identity_exists {
        return Err(unverified_file_error(current, host));
    }
    verify_identity(identity, host)?;
    Ok(Some(current_exists))
}

/// Whether an open file is still the one `tally` counted, unshrunk and
/// within the read budget.
#[cfg(feature = "system")]
fn tally_describes(metadata: &fs::Metadata, tally: &LineTally) -> bool {
    let len = metadata.len();
    metadata.is_file()
        && file_identity(metadata) == Some(tally.identity)
        && len >= tally.len
        && len <= statedir::MAX_STATE_READ_BYTES
}

/// The file's bytes from the start of `tally`'s tail, or `None` when the
/// tally no longer describes the file.
#[cfg(feature = "system")]
fn read_since_tally(path: &Path, tally: &LineTally) -> io::Result<Option<Vec<u8>>> {
    use std::io::{Read as _, Seek as _};

    let mut file = File::open(path)?;
    let metadata = file.metadata()?;
    let len = metadata.len();
    if !tally_describes(&metadata, tally) {
        return Ok(None);
    }
    let start = tally.len.saturating_sub(tally.tail.len() as u64);
    file.seek(SeekFrom::Start(start))?;
    let mut bytes = Vec::new();
    file.take(len - start).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != len - start || !bytes.starts_with(&tally.tail) {
        return Ok(None);
    }
    Ok(Some(bytes))
}

#[cfg(feature = "system")]
fn unverified_file_error(path: &Path, host: &str) -> io::Error {
    io::Error::new(
        ErrorKind::InvalidData,
        format!(
            "ring file {} for host {:?} has no verifiable identity sidecar",
            path.display(),
            host
        ),
    )
}

#[cfg(feature = "system")]
fn legacy_requires_migration(path: &Path) -> io::Error {
    io::Error::new(
        ErrorKind::InvalidData,
        format!(
            "legacy ring file {} has no verifiable host identity; migrate it before reading or recording",
            path.display()
        ),
    )
}

#[cfg(feature = "system")]
fn verify_existing_legacy_owner(owner: &Path, legacy: &Path, host: &str) -> io::Result<()> {
    match statedir::read_to_string_bounded(owner, statedir::MAX_STATE_READ_BYTES) {
        Ok(identity) if identity == host => Ok(()),
        Ok(identity) => Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "legacy ring file {} is already assigned to host {:?}, not {:?}",
                legacy.display(),
                identity,
                host
            ),
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Err(legacy_requires_migration(legacy)),
        Err(error) => Err(error),
    }
}

#[cfg(feature = "system")]
fn verify_identity(path: &Path, host: &str) -> io::Result<()> {
    match statedir::read_to_string_bounded(path, statedir::MAX_STATE_READ_BYTES) {
        Ok(identity) if identity == host => Ok(()),
        Ok(identity) => Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "ring identity {} names host {:?}, not {:?}",
                path.display(),
                identity,
                host
            ),
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Err(unverified_file_error(path, host)),
        Err(error) => Err(error),
    }
}

/// Checks the persisted identity for a diagnostic scan without hiding I/O errors.
#[cfg(feature = "system")]
fn diagnostic_ring_identity_matches(identity: &Path, name: &str) -> io::Result<bool> {
    match statedir::read_to_string_bounded(identity, statedir::MAX_STATE_READ_BYTES) {
        Ok(host) => Ok(identity_matches_path(name, &host)),
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::InvalidData) => {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

#[cfg(feature = "system")]
fn verify_identity_state(
    current: &Path,
    identity: &Path,
    host: &str,
    current_exists: bool,
) -> io::Result<()> {
    match statedir::read_to_string_bounded(identity, statedir::MAX_STATE_READ_BYTES) {
        Ok(stored) if stored == host => Ok(()),
        Ok(stored) => Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "ring identity {} names host {:?}, not {:?}",
                identity.display(),
                stored,
                host
            ),
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Err(unverified_file_error(
            if current_exists { current } else { identity },
            host,
        )),
        Err(error) => Err(error),
    }
}

#[cfg(feature = "system")]
fn verify_or_publish_owner(owner: &Path, legacy: &Path, host: &str) -> io::Result<()> {
    match statedir::read_to_string_bounded(owner, statedir::MAX_STATE_READ_BYTES) {
        Ok(identity) if identity == host => Ok(()),
        Ok(identity) => Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "legacy ring file {} is already assigned to host {:?}, not {:?}",
                legacy.display(),
                identity,
                host
            ),
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            match statedir::publish_private_noclobber(owner, host.as_bytes()) {
                Ok(()) => Ok(()),
                Err(publish_error) if publish_error.kind() == ErrorKind::AlreadyExists => {
                    verify_or_publish_owner(owner, legacy, host)
                }
                Err(publish_error) => Err(publish_error),
            }
        }
        Err(error) => Err(error),
    }
}

#[cfg(feature = "system")]
fn read_points(path: &Path, keep: usize) -> io::Result<RingRead> {
    let text = match statedir::read_to_string_bounded(path, statedir::MAX_STATE_READ_BYTES) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Ok(RingRead::default());
        }
        Err(error) => return Err(error),
    };
    Ok(parse_points(&text, keep))
}

/// The last `keep` points of a ring file's text, counting rows that do not
/// parse.
#[cfg(feature = "system")]
fn parse_points(text: &str, keep: usize) -> RingRead {
    let mut read = RingRead::default();
    let mut points = VecDeque::new();
    for text in text.lines() {
        if text.trim().is_empty() {
            continue;
        }
        match serde_json::from_str(text) {
            Ok(point) => {
                if keep > 0 {
                    points.push_back(point);
                    if points.len() > keep {
                        let _ = points.pop_front();
                    }
                }
            }
            Err(_) => read.skipped = read.skipped.saturating_add(1),
        }
    }
    read.points = points.into_iter().collect();
    read
}

#[cfg(feature = "system")]
fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    encoded
}

#[cfg(feature = "system")]
fn digest_hex(host: &str) -> String {
    let digest = Sha256::digest(host.as_bytes());
    hex_encode(&digest)
}

#[cfg(feature = "system")]
fn is_v2_name(name: &str) -> bool {
    let Some(encoded) = name
        .strip_prefix("host-v2~")
        .and_then(|name| name.strip_suffix(".jsonl"))
    else {
        return false;
    };
    encoded.len() == 64
        && encoded
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

#[cfg(feature = "system")]
fn is_v2_identity_name(name: &str) -> bool {
    let Some(encoded) = name
        .strip_prefix("host-v2~")
        .and_then(|name| name.strip_suffix(".identity"))
    else {
        return false;
    };
    encoded.len() == 64
        && encoded
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

#[cfg(feature = "system")]
fn is_v1_name(name: &str) -> bool {
    let Some(encoded) = name
        .strip_prefix("host-v1~")
        .and_then(|name| name.strip_suffix(".jsonl"))
    else {
        return false;
    };
    encoded.len().is_multiple_of(2)
        && encoded
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

#[cfg(feature = "system")]
fn identity_matches_path(name: &str, host: &str) -> bool {
    let Some(encoded) = name
        .strip_prefix("host-v2~")
        .and_then(|name| name.strip_suffix(".jsonl"))
    else {
        return false;
    };
    encoded == digest_hex(host)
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
    #[cfg(feature = "system")]
    use crate::job_diagnostics;
    #[cfg(feature = "system")]
    use crate::statedir;
    use crate::telemetry::GpuSample;
    #[cfg(feature = "system")]
    use spacedeck_test_support::ScratchDir;
    #[cfg(feature = "system")]
    use std::fs;
    #[cfg(feature = "system")]
    use std::fs::OpenOptions;
    #[cfg(feature = "system")]
    use std::io::Write;
    #[cfg(feature = "system")]
    use std::os::unix::fs as unix_fs;
    #[cfg(feature = "system")]
    use std::path::Path;
    #[cfg(feature = "system")]
    use std::process;
    use std::slice;
    #[cfg(feature = "system")]
    use std::sync::Arc;
    #[cfg(feature = "system")]
    use std::thread;

    fn gpu(index: u32, util: u32) -> GpuSample {
        GpuSample {
            index,
            name: "GB10".to_owned(),
            memory_total_mb: None,
            memory_used_mb: None,
            memory: None,
            utilization_pct: util,
            utilization_unknown: false,
            temperature_c: 40,
            temperature_unknown: false,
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

    /// Values near `u64::MAX` scale without overflow; `v = max =
    /// u64::MAX` is the top bar, and zero and gaps are unchanged.
    #[test]
    fn a_sparkline_scales_values_near_u64_max() {
        assert_eq!(sparkline(&[Some(u64::MAX)]), "█");
        assert_eq!(
            sparkline(&[
                Some(u64::MAX),
                Some(u64::MAX - 1),
                Some(u64::MAX / 2),
                Some(0),
                None
            ]),
            "█▇▄▁ "
        );
        assert_eq!(sparkline(&[Some(0), None, Some(0)]), "▁ ▁");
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

    /// History keeps an unanswered process query apart from an idle card;
    /// a row whose query answered is written exactly as before.
    #[test]
    fn a_point_records_an_unanswered_process_query() {
        let mut unknown = sample("queue1", true, 0.1, vec![gpu(0, 0)]);
        unknown.gpu_processes_error = Some("no answer".to_owned());
        let point = Point::of(&unknown, 5);
        assert!(point.gpu_procs_unknown);
        let row = serde_json::to_string(&point).unwrap();
        assert!(row.contains("\"gpu_procs_unknown\":true"), "{row}");
        let back: Point = serde_json::from_str(&row).unwrap();
        assert_eq!(back, point);

        let answered = Point::of(&sample("queue1", true, 0.1, vec![gpu(0, 0)]), 5);
        assert!(!answered.gpu_procs_unknown);
        let row = serde_json::to_string(&answered).unwrap();
        assert!(!row.contains("gpu_procs_unknown"), "{row}");
    }

    /// A card whose processes could not be listed is not counted idle on the
    /// strength of low utilisation.
    #[test]
    fn a_failed_process_query_counts_its_cards_busy() {
        let mut unknown = sample("queue1", true, 0.1, vec![gpu(0, 0), gpu(1, 3)]);
        unknown.gpu_processes = 0;
        unknown.gpu_processes_error = Some("no answer".to_owned());
        let summary = SweepSummary::of(&[unknown], 5);
        assert_eq!((summary.gpus, summary.gpus_busy), (2, 2));
    }

    /// A card that withholds its utilisation is neither idle nor at 0 %.
    #[test]
    fn a_card_without_utilisation_is_busy_and_draws_no_zero() {
        let mut mig = gpu(0, 0);
        mig.utilization_unknown = true;
        let host = sample("queue1", true, 0.5, vec![mig.clone()]);
        assert_eq!(SweepSummary::of(slice::from_ref(&host), 5).gpus_busy, 1);
        let point = Point::of(&host, 5);
        assert_eq!(point.gpu_util(), None);
        assert_eq!(point.activity(), None, "a GPU host fell back to its load");
        let mixed = Point::of(&sample("queue1", true, 0.5, vec![mig, gpu(1, 30)]), 5);
        assert_eq!(mixed.gpu_util(), Some(30));
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_point_stamped_after_now_is_not_evidence_of_the_window() {
        // A clock stepped back leaves points dated after the present. They are
        // not inside the window ending now, and counting them kept an idle
        // reading eligible until the clock caught up with it.
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-future-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let ring = Ring::at(&dir, 16);
        ring.record_at(&sample("queue1", true, 0.1, vec![gpu(0, 0)]), 10_000)
            .unwrap();
        let report = idle_over_result(&ring, &["queue1".to_owned()], 100, 5, 1_000).unwrap();
        assert_eq!(report.hosts[0].samples, 0, "{report:?}");
        assert!(report.hosts[0].idle.is_empty(), "{report:?}");
        assert!(ring.since("queue1", 1_000, 100).is_empty());
        let at_now = idle_over_result(&ring, &["queue1".to_owned()], 100, 5, 10_000).unwrap();
        assert_eq!(at_now.hosts[0].samples, 1, "{at_now:?}");
        fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(feature = "system")]
    #[test]
    fn the_ring_keeps_the_last_n_points_and_compacts_the_file() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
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
        let lines = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
            .map(|path| fs::read_to_string(path).unwrap())
            .unwrap()
            .lines()
            .count();
        assert!(lines <= 10, "{lines}");
        assert_eq!(ring.since("queue1", 12, 2).len(), 3);
        assert!(ring.read("nobody").is_empty());

        ring.write_summary(&SweepSummary::of(&[], 7)).unwrap();
        assert_eq!(ring.read_summary().unwrap().at, 7);
        let _ = fs::remove_dir_all(&dir);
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
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-compact-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let ring = Ring::at(&dir, 4);
        for n in 0..40_u64 {
            ring.record_at(&sample("queue1", true, n as f64, Vec::new()), n)
                .unwrap();
            // After every append, including the ones that compacted, the file
            // is whole: as many points as lines, and nothing unparsable.
            let RingRead { points, skipped } = ring.read_counted("queue1");
            assert_eq!(skipped, 0, "compaction left a partial line at {n}");
            assert!(!points.is_empty(), "the file was empty after {n}");
        }
        let names: Vec<String> = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            names
                .iter()
                .filter(|name| {
                    Path::new(name)
                        .extension()
                        .is_some_and(|extension| extension == "jsonl")
                })
                .count(),
            1,
            "{names:?}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    fn file_lines(ring: &Ring, host: &str) -> usize {
        let path = ring.read_path_locked(host).unwrap().unwrap();
        fs::read_to_string(path).unwrap().lines().count()
    }

    #[cfg(feature = "system")]
    fn full_counts(ring: &Ring) -> usize {
        ring.tallies.lock().map_or(0, |tallies| tallies.full_counts)
    }

    #[cfg(feature = "system")]
    #[test]
    fn appends_between_compactions_do_not_reread_the_whole_file() {
        // Real rows are several times the byte floor, so the file passes the
        // "could hold more than 2 * keep lines" size long before it does.
        // Counting must then follow the appends rather than re-read the file
        // on each one, and the rows kept must be exactly what a full count
        // keeps: grow to 2 * keep, then compact back to the last keep.
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-tally-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let ring = Ring::at(&dir, 4);
        let mut expected = 0;
        for n in 0..60_u64 {
            ring.record_at(&sample("queue1", true, n as f64, vec![gpu(0, 2)]), n)
                .unwrap();
            expected = if expected + 1 > 8 { 4 } else { expected + 1 };
            assert_eq!(file_lines(&ring, "queue1"), expected, "after append {n}");
        }
        assert_eq!(full_counts(&ring), 1, "only the first count reads the file");
        let points = ring.read("queue1");
        assert_eq!(
            points.iter().map(|point| point.at).collect::<Vec<_>>(),
            (56..60).collect::<Vec<_>>()
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    #[test]
    fn poisoned_line_tallies_are_bypassed_during_compaction() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-poison-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let ring = Ring::at(&dir, 2);
        let healthy = Ring::at(&dir, 2);
        ring.record_at(&sample("queue1", true, 0.0, vec![gpu(0, 2)]), 0)
            .unwrap();
        healthy
            .record_at(&sample("queue2", true, 0.0, vec![gpu(0, 2)]), 0)
            .unwrap();

        let tallies = Arc::clone(&ring.tallies);
        let joined = thread::spawn(move || {
            let _guard = tallies.lock().unwrap();
            panic!("poison the optional line-tally cache");
        })
        .join();
        assert!(joined.is_err(), "the cache-poisoning thread must panic");

        for at in 1..12_u64 {
            ring.record_at(&sample("queue1", true, at as f64, vec![gpu(0, 2)]), at)
                .unwrap();
            healthy
                .record_at(&sample("queue2", true, at as f64, vec![gpu(0, 2)]), at)
                .unwrap();
        }

        let report = ring.read_report("queue1").unwrap();
        assert_eq!(report.skipped, 0);
        assert_eq!(
            report
                .points
                .iter()
                .map(|point| point.at)
                .collect::<Vec<_>>(),
            [10, 11]
        );
        let path = ring.read_path_locked("queue1").unwrap().unwrap();
        let healthy_path = healthy.read_path_locked("queue2").unwrap().unwrap();
        let poisoned_text = fs::read_to_string(path).unwrap();
        let healthy_text = fs::read_to_string(healthy_path).unwrap();
        assert_eq!(poisoned_text, healthy_text);
        assert_eq!(
            poisoned_text
                .lines()
                .filter_map(|line| serde_json::from_str::<Point>(line).ok())
                .map(|point| point.at)
                .collect::<Vec<_>>(),
            [9, 10, 11],
            "appends after compaction may grow the physical file past keep"
        );
        assert!(fs::metadata(ring.file("queue1")).unwrap().len() <= statedir::MAX_STATE_READ_BYTES);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    #[test]
    fn line_tallies_follow_other_writers_and_in_place_rewrites() {
        // Two rings with separate tallies share one file, as `serve`, the
        // cockpit and `status --watch` do. Each counts the other's appends
        // from the bytes it has not seen, and still compacts at 2 * keep.
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-tally-writers-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let first = Ring::at(&dir, 4);
        let second = Ring::at(&dir, 4);
        let mut expected = 0;
        for n in 0..60_u64 {
            let ring = if n % 3 == 0 { &second } else { &first };
            ring.record_at(&sample("queue1", true, n as f64, vec![gpu(0, 2)]), n)
                .unwrap();
            expected = if expected + 1 > 8 { 4 } else { expected + 1 };
            assert_eq!(file_lines(&first, "queue1"), expected, "after append {n}");
        }
        // An in-place rewrite to a different file of the same identity is
        // not mistaken for growth: the tally no longer matches, so the next
        // append counts the whole file again.
        let path = first.read_path_locked("queue1").unwrap().unwrap();
        let text = fs::read_to_string(&path).unwrap();
        let mut rows: Vec<&str> = text.lines().rev().collect();
        rows.extend(text.lines());
        let doubled = rows.join("\n") + "\n";
        OpenOptions::new()
            .write(true)
            .open(&path)
            .and_then(|mut file| Write::write_all(&mut file, doubled.as_bytes()))
            .unwrap();
        let before = full_counts(&first);
        first
            .record_at(&sample("queue1", true, 0.0, vec![gpu(0, 2)]), 99)
            .unwrap();
        assert_eq!(full_counts(&first), before + 1);
        let lines = 2 * expected + 1;
        assert_eq!(
            file_lines(&first, "queue1"),
            if lines > 8 { 4 } else { lines }
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_writer_label_and_process_details_are_bounded_and_backward_compatible() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-provenance-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut sample = sample("queue1", true, 1.0, vec![gpu(0, 2)]);
        sample.processes = (0..12)
            .map(|pid| GpuProcess {
                gpu: Some(0),
                pid,
                user: Some("alice\noperator".to_owned()),
                command: "python\tworker".to_owned(),
                memory_mb: Some(1),
            })
            .collect();
        let ring = Ring::at(&dir, 4).with_sampled_by("cli\nunsafe");
        ring.record_at(&sample, 7).unwrap();
        let point = ring.read_report("queue1").unwrap().points.remove(0);
        assert_eq!(point.sampled_by.as_deref(), Some("cliunsafe"));
        assert_eq!(point.processes.as_ref().unwrap().len(), MAX_POINT_PROCESSES);
        assert_eq!(
            point.processes.as_ref().unwrap()[0].user.as_deref(),
            Some("aliceoperator")
        );
        assert_eq!(point.processes.as_ref().unwrap()[0].command, "pythonworker");

        let old: Point =
            serde_json::from_str(r#"{"at":8,"reachable":true,"gpus":[],"gpu_procs":1}"#).unwrap();
        assert!(old.sampled_by.is_none());
        assert!(old.processes.is_none());
        sample.processes.clear();
        sample.gpu_processes = 3;
        let counted = Point::of(&sample, 9);
        assert_eq!(counted.processes.as_deref(), Some([].as_slice()));
        let context =
            job_diagnostics::summarize(&[counted], Some("1970-01-01T00:00:00Z"), None, 9, "server");
        assert_eq!(context.processes_omitted, 3);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    #[test]
    fn byte_compaction_runs_before_append_and_keeps_the_reader_budget() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-byte-budget-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let ring = Ring::at(&dir, 4);
        let sample = sample("queue1", true, 1.0, vec![gpu(0, 2)]);
        ring.record_at(&sample, 0).unwrap();
        let path = ring.file("queue1");
        let old_line = {
            let mut point = Point::of(&sample, 1);
            point.processes = Some(vec![GpuProcess {
                gpu: Some(0),
                pid: 1,
                user: None,
                command: "x".repeat(MAX_PROCESS_COMMAND_BYTES),
                memory_mb: Some(1),
            }]);
            let mut line = serde_json::to_vec(&point).unwrap();
            line.push(b'\n');
            line
        };
        let ceiling = usize::try_from(statedir::MAX_STATE_READ_BYTES).unwrap();
        let mut next_line = serde_json::to_vec(&Point::of(&sample, 2)).unwrap();
        next_line.push(b'\n');
        let mut bytes = Vec::new();
        while bytes
            .len()
            .saturating_add(old_line.len())
            .saturating_add(256)
            <= ceiling
        {
            bytes.extend_from_slice(&old_line);
        }
        // Leave a deliberately incomplete tail so the next append must
        // compact before it writes. The tail is discarded as non-row data.
        let target = ceiling.saturating_sub(next_line.len()).saturating_add(1);
        if bytes.len() < target {
            bytes.resize(target, b' ');
        }
        fs::write(&path, &bytes).unwrap();
        assert!(fs::metadata(&path).unwrap().len() <= ceiling as u64);
        ring.record_at(&sample, 2).unwrap();
        assert!(fs::metadata(&path).unwrap().len() <= ceiling as u64);
        let read = ring.read_report("queue1").unwrap();
        assert_eq!(read.skipped, 0);
        assert!(read.points.len() <= 4);
        assert_eq!(read.points.last().unwrap().at, 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    #[test]
    fn diagnostic_history_refuses_silent_loss_during_interrupted_publication() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-orphan-{}", process::id()));
        let ring = Ring::at(&dir, 4);
        let observed = sample("queue1", true, 1.0, Vec::new());
        ring.record_at(&observed, 1).unwrap();
        fs::remove_file(ring.file("queue1")).unwrap();
        let context = job_diagnostics::from_ring(
            Some(&ring),
            "queue1",
            Some("1970-01-01T00:00:00Z"),
            None,
            5,
            "server",
        );
        assert!(
            context.error.is_some(),
            "orphan identity must not look like empty history"
        );
        ring.record_at(&observed, 2).unwrap();
        assert_eq!(ring.read_report("queue1").unwrap().points.len(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(feature = "system")]
    #[test]
    fn diagnostic_history_refuses_destructive_malformed_row_compaction() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-malformed-budget-{}", process::id()));
        let ring = Ring::at(&dir, 4);
        let observed = sample("queue1", true, 1.0, Vec::new());
        ring.record_at(&observed, 1).unwrap();
        let path = ring.file("queue1");
        let mut before = fs::read(&path).unwrap();
        let ceiling = usize::try_from(statedir::MAX_STATE_READ_BYTES).unwrap();
        before.resize(ceiling - 1, b'x');
        before.push(b'\n');
        fs::write(&path, &before).unwrap();
        assert!(ring.record_at(&observed, 2).is_err());
        assert_eq!(fs::read(&path).unwrap(), before);
        let report = ring.read_report("queue1").unwrap();
        assert_eq!(report.points.len(), 1);
        assert_eq!(report.skipped, 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_damaged_point_is_counted_rather_than_only_dropped() {
        use std::io::Write as _;

        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-ring-torn-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let ring = Ring::at(&dir, 8);
        ring.record_at(&sample("queue1", true, 1.0, Vec::new()), 1)
            .unwrap();
        let mut file = OpenOptions::new()
            .append(true)
            .open(ring.file("queue1"))
            .unwrap();
        file.write_all(b"{\"at\":\n").unwrap();
        drop(file);
        let RingRead { points, skipped } = ring.read_counted("queue1");
        assert_eq!(points.len(), 1);
        assert_eq!(skipped, 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_zero_cap_is_no_ring() {
        assert!(Ring::discover(0).is_none());
    }

    #[cfg(feature = "system")]
    fn diagnostics_of(ring: &Ring) -> (usize, usize, usize) {
        let found = ring.diagnostics().unwrap();
        (found.files, found.samples, found.skipped)
    }

    #[cfg(feature = "system")]
    fn write_legacy_point(dir: &Path, host: &str) {
        let point = Point::of(&sample(host, true, 1.0, Vec::new()), 7);
        fs::write(
            dir.join(format!("{host}.jsonl")),
            format!("{}\n", serde_json::to_string(&point).unwrap()),
        )
        .unwrap();
    }

    #[cfg(feature = "system")]
    #[test]
    fn diagnostics_count_every_sample_and_damaged_line_of_a_healthy_ring() {
        let dir = ScratchDir::new("ring-diagnostics-healthy");
        let ring = Ring::at(dir.path(), 8);
        for at in [1, 2] {
            ring.record_at(&sample("queue1", true, 1.0, Vec::new()), at)
                .unwrap();
        }
        let mut file = OpenOptions::new()
            .append(true)
            .open(ring.file("queue1"))
            .unwrap();
        file.write_all(b"{\"at\":\n").unwrap();
        drop(file);
        assert_eq!(diagnostics_of(&ring), (1, 2, 1));
    }

    #[cfg(feature = "system")]
    #[test]
    fn diagnostics_refuse_a_ring_file_they_cannot_read() {
        let dir = ScratchDir::new("ring-diagnostics-unreadable");
        fs::create_dir_all(dir.path().join("host-v1~68.jsonl")).unwrap();
        let error = Ring::at(dir.path(), 8).diagnostics().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::IsADirectory, "{error}");
    }

    #[cfg(feature = "system")]
    #[test]
    fn diagnostics_refuse_an_identity_sidecar_they_cannot_read() {
        let dir = ScratchDir::new("ring-diagnostics-identity-dir");
        let ring = Ring::at(dir.path(), 8);
        ring.record_at(&sample("queue1", true, 1.0, Vec::new()), 1)
            .unwrap();
        let identity = ring.identity_file("queue1");
        fs::remove_file(&identity).unwrap();
        fs::create_dir(&identity).unwrap();
        let error = ring.diagnostics().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::IsADirectory, "{error}");
    }

    #[cfg(feature = "system")]
    #[test]
    fn diagnostics_count_a_ring_with_a_missing_or_undecodable_identity_as_damage() {
        let dir = ScratchDir::new("ring-diagnostics-identity-gone");
        let ring = Ring::at(dir.path(), 8);
        for host in ["queue1", "queue2"] {
            ring.record_at(&sample(host, true, 1.0, Vec::new()), 1)
                .unwrap();
        }
        fs::remove_file(ring.identity_file("queue1")).unwrap();
        fs::write(ring.identity_file("queue2"), [0xff, 0xfe]).unwrap();
        assert_eq!(diagnostics_of(&ring), (2, 0, 2));
    }

    #[cfg(feature = "system")]
    #[test]
    fn migrating_an_absent_legacy_file_does_nothing() {
        let dir = ScratchDir::new("ring-migrate-absent");
        let ring = Ring::at(dir.path(), 8);
        ring.migrate_legacy("ghost").unwrap();
        assert!(!ring.legacy_owner_file("ghost").exists());
        assert!(!ring.identity_file("ghost").exists());
        assert!(!ring.file("ghost").exists());
    }

    #[cfg(feature = "system")]
    #[test]
    fn migrating_an_unreadable_legacy_file_is_an_error() {
        let dir = ScratchDir::new("ring-migrate-unreadable");
        fs::create_dir_all(dir.path().join("ghost.jsonl")).unwrap();
        let error = Ring::at(dir.path(), 8).migrate_legacy("ghost").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::IsADirectory, "{error}");
    }

    #[cfg(feature = "system")]
    #[test]
    fn migration_refuses_a_current_ring_without_its_identity() {
        let dir = ScratchDir::new("ring-migrate-unverified");
        let ring = Ring::at(dir.path(), 8);
        ring.record_at(&sample("queue1", true, 1.0, Vec::new()), 1)
            .unwrap();
        fs::remove_file(ring.identity_file("queue1")).unwrap();
        write_legacy_point(dir.path(), "queue1");
        let error = ring.migrate_legacy("queue1").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData, "{error}");
        assert!(
            error.to_string().contains("no verifiable identity"),
            "{error}"
        );
        assert!(!ring.identity_file("queue1").exists());
    }

    #[cfg(feature = "system")]
    #[test]
    fn migration_examines_a_planted_identity_instead_of_reporting_a_race() {
        let dir = ScratchDir::new("ring-migrate-planted");
        let ring = Ring::at(dir.path(), 8);
        write_legacy_point(dir.path(), "queue1");
        unix_fs::symlink(dir.path().join("elsewhere"), ring.identity_file("queue1")).unwrap();
        let error = ring.migrate_legacy("queue1").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{error}");
        assert!(!ring.file("queue1").exists());
    }

    #[cfg(feature = "system")]
    #[test]
    fn recording_examines_a_planted_identity_instead_of_reporting_a_race() {
        let dir = ScratchDir::new("ring-record-planted");
        let ring = Ring::at(dir.path(), 8);
        fs::create_dir_all(dir.path()).unwrap();
        unix_fs::symlink(dir.path().join("elsewhere"), ring.identity_file("queue1")).unwrap();
        let error = ring
            .record_at(&sample("queue1", true, 1.0, Vec::new()), 1)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{error}");
        assert!(!ring.file("queue1").exists());
    }
}
