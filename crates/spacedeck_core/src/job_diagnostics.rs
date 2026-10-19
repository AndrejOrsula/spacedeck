//! Bounded historical context for one job detail answer.
//!
//! The ring is a sampler-clock observation. This module keeps that fact
//! visible while reducing a selected interval into small, serialisable model
//! values. It never attributes a host process to the job being displayed.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::ring::{self, Point};

/// Maximum bytes retained for a diagnostic writer or reader label.
pub const MAX_DIAGNOSTIC_LABEL_BYTES: usize = 64;
/// Maximum bytes retained for a diagnostic error message.
pub const MAX_DIAGNOSTIC_ERROR_BYTES: usize = 512;
/// Maximum process snapshots returned in one context.
pub const MAX_PROCESS_SNAPSHOTS: usize = 64;
/// Human and machine-readable explanation of the two clock domains involved.
pub const CLOCK_CAVEAT: &str =
    "ring timestamps use sampler clocks; target job timestamps use the target UTC clock";

/// A finite, physically valid numeric summary.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct NumericStats {
    /// Number of values included in this summary.
    pub count: usize,
    /// Smallest included value.
    pub min: f64,
    /// Median included value.
    pub median: f64,
    /// Largest included value.
    pub max: f64,
}

/// Utilisation observations for one GPU index.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CardUtilization {
    /// Index as the sampler reported it.
    pub index: u32,
    /// Valid utilisation observations for this card.
    pub stats: NumericStats,
}

/// One bounded, unattributed GPU process observation.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProcessSnapshot {
    /// Sampler-clock timestamp of the observation.
    pub at: u64,
    /// Writer provenance, or `None` for an old/unknown row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampled_by: Option<String>,
    /// GPU index, when the sampler matched one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu: Option<u32>,
    /// Process id on the sampled host.
    pub pid: u32,
    /// User observation, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// Bounded process-name observation.
    pub command: String,
    /// GPU memory in mebibytes, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_mb: Option<u64>,
}

/// Historical telemetry selected for one job detail answer.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct TelemetryContext {
    /// Inclusive lower bound parsed from the target UTC start, in epoch milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window_start_ms: Option<u64>,
    /// Inclusive upper bound from target UTC end or caller-clock now, in epoch milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window_end_ms: Option<u64>,
    /// True when `window_end_ms` came from the caller's `now_ms`.
    pub end_is_now: bool,
    /// Face that read the selected ring.
    pub read_by: String,
    /// Explicit clock-domain caveat retained with every context.
    pub clock_caveat: String,
    /// Distinct writer labels observed in the window. `unknown` represents
    /// rows written before provenance was added.
    pub sampled_by: Vec<String>,
    /// Parsed points in the selected window.
    pub sample_count: usize,
    /// Reachable parsed points in the selected window.
    pub reachable_count: usize,
    /// Malformed rows skipped by the ring reader.
    pub skipped_count: usize,
    /// One-minute load summary over reachable points.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub load: Option<NumericStats>,
    /// Host memory-percent summary over reachable points.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_pct: Option<NumericStats>,
    /// Per-card utilisation summaries over reachable points.
    pub cards: Vec<CardUtilization>,
    /// Newest bounded process observations, explicitly unattributed.
    pub processes: Vec<ProcessSnapshot>,
    /// Process observations omitted by point/detail bounds.
    pub processes_omitted: usize,
    /// Read, parse, or window diagnostic. It never changes job state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl Default for TelemetryContext {
    fn default() -> Self {
        Self {
            window_start_ms: None,
            window_end_ms: None,
            end_is_now: false,
            read_by: String::new(),
            clock_caveat: CLOCK_CAVEAT.to_owned(),
            sampled_by: Vec::new(),
            sample_count: 0,
            reachable_count: 0,
            skipped_count: 0,
            load: None,
            memory_pct: None,
            cards: Vec::new(),
            processes: Vec::new(),
            processes_omitted: 0,
            error: None,
        }
    }
}

impl TelemetryContext {
    /// Builds an unavailable diagnostic context after an async admission or
    /// join failure. The answer remains useful and the failure is explicit.
    #[must_use]
    pub fn unavailable(read_by: &str, message: impl Into<String>) -> Self {
        let message = message.into();
        Self {
            read_by: bounded_label(read_by),
            clock_caveat: CLOCK_CAVEAT.to_owned(),
            error: Some(bounded_error(&message)),
            ..Self::default()
        }
    }

    /// Shared human diagnostic lines for CLI and native/browser job detail.
    #[must_use]
    pub fn text_lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if let Some(error) = &self.error {
            lines.push(format!("telemetry unavailable: {}", bounded_error(error)));
        }
        lines.push(format!(
            "telemetry clock: {}",
            bounded_text(&self.clock_caveat, MAX_DIAGNOSTIC_ERROR_BYTES)
        ));
        if let (Some(start), Some(end)) = (self.window_start_ms, self.window_end_ms) {
            let bound = if self.end_is_now {
                " (upper bound is caller now)"
            } else {
                ""
            };
            lines.push(format!("telemetry window: {start}..{end} ms{bound}"));
        }
        lines.push(format!(
            "telemetry samples: {} sample(s), {} reachable, {} skipped; read by {}",
            self.sample_count,
            self.reachable_count,
            self.skipped_count,
            bounded_label(&self.read_by)
        ));
        if !self.sampled_by.is_empty() {
            lines.push(format!(
                "telemetry sampled by: {}",
                self.sampled_by
                    .iter()
                    .take(MAX_PROCESS_SNAPSHOTS)
                    .map(|label| bounded_label(label.as_str()))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if let Some(stats) = self.load {
            lines.push(format_stats("telemetry load", stats));
        }
        if let Some(stats) = self.memory_pct {
            lines.push(format_stats("telemetry memory", stats));
        }
        for card in &self.cards {
            lines.push(format!(
                "telemetry GPU {} utilization: {}",
                card.index,
                stats_text(card.stats)
            ));
        }
        if !self.processes.is_empty() || self.processes_omitted > 0 {
            lines.push(format!(
                "telemetry GPU process snapshots (unattributed): {}, {} omitted",
                self.processes.len(),
                self.processes_omitted
            ));
            for process in self.processes.iter().take(MAX_PROCESS_SNAPSHOTS) {
                let gpu = process
                    .gpu
                    .map_or_else(|| "unknown".to_owned(), |gpu| gpu.to_string());
                let user = process
                    .user
                    .as_deref()
                    .map(|value| bounded_text(value, ring::MAX_PROCESS_USER_BYTES))
                    .filter(|value| !value.is_empty())
                    .unwrap_or_else(|| "unknown".to_owned());
                let sampled_by = process.sampled_by.as_deref().unwrap_or("unknown");
                let sampled_by = bounded_label(sampled_by);
                let memory = process
                    .memory_mb
                    .map_or_else(|| "unknown".to_owned(), |memory| memory.to_string());
                lines.push(format!(
                    "telemetry GPU process (unattributed): at={} gpu={} pid={} user={} command={} memory_mb={} sampled_by={}",
                    process.at,
                    gpu,
                    process.pid,
                    user,
                    bounded_text(&process.command, ring::MAX_PROCESS_COMMAND_BYTES),
                    memory,
                    sampled_by
                ));
            }
        }
        lines
    }
}

/// Reduces already-read ring points into a bounded historical context.
///
/// `started_at` is required. A missing or malformed start, a malformed end,
/// and a reversed interval all produce an invalid context with no statistics.
/// A missing end is the one case where the supplied `now_ms` is used.
#[must_use]
#[allow(
    clippy::too_many_lines,
    reason = "the bounded reduction keeps interval, statistics and omission rules together"
)]
pub fn summarize(
    points: &[Point],
    started_at: Option<&str>,
    ended_at: Option<&str>,
    now_ms: u64,
    read_by: &str,
) -> TelemetryContext {
    let read_by = bounded_label(read_by);
    let Some(start_text) = started_at else {
        return invalid_window(read_by, "target start timestamp is missing");
    };
    let Some(start) = parse_utc_rfc3339_ms(start_text) else {
        return invalid_window(read_by, "target start timestamp is invalid");
    };
    let (end, end_is_now) = match ended_at {
        Some(end_text) => {
            let Some(end) = parse_utc_rfc3339_ms(end_text) else {
                return invalid_window(read_by, "target end timestamp is invalid");
            };
            (end, false)
        }
        None => (now_ms, true),
    };
    if start > end {
        return invalid_window(read_by, "target telemetry window is reversed");
    }

    let selected: Vec<&Point> = points
        .iter()
        .filter(|point| (start..=end).contains(&point.at))
        .collect();
    let mut context = TelemetryContext {
        window_start_ms: Some(start),
        window_end_ms: Some(end),
        end_is_now,
        read_by,
        clock_caveat: CLOCK_CAVEAT.to_owned(),
        sample_count: selected.len(),
        reachable_count: selected.iter().filter(|point| point.reachable).count(),
        ..TelemetryContext::default()
    };

    let mut sampled_by = BTreeSet::new();
    let mut loads = Vec::new();
    let mut memory = Vec::new();
    let mut cards: BTreeMap<u32, Vec<f64>> = BTreeMap::new();
    let mut snapshots = Vec::new();
    let mut snapshot_order = 0usize;
    let mut omitted = 0usize;

    for point in selected {
        sampled_by.insert(point_sampled_by(point));
        if !point.reachable {
            continue;
        }
        if let Some(load) = point
            .load
            .filter(|value| value.is_finite() && *value >= 0.0)
        {
            loads.push(load);
        }
        if let Some(memory_pct) = point
            .mem_pct
            .map(f64::from)
            .filter(|value| value.is_finite() && (0.0..=100.0).contains(value))
        {
            memory.push(memory_pct);
        }
        for gpu in &point.gpus {
            if gpu.util <= 100 {
                cards
                    .entry(gpu.index)
                    .or_default()
                    .push(f64::from(gpu.util));
            }
        }
        if let Some(processes) = &point.processes {
            // New rows retain the observed count even when their process
            // details were clipped before serialization. Old rows without
            // details stay unknown rather than inventing missing snapshots.
            omitted = omitted.saturating_add(
                point
                    .gpu_procs
                    .max(processes.len())
                    .saturating_sub(processes.len().min(ring::MAX_POINT_PROCESSES)),
            );
            for process in processes.iter().take(ring::MAX_POINT_PROCESSES) {
                snapshots.push((
                    point.at,
                    snapshot_order,
                    ProcessSnapshot {
                        at: point.at,
                        sampled_by: point
                            .sampled_by
                            .as_deref()
                            .map(bounded_label)
                            .filter(|value| !value.is_empty()),
                        gpu: process.gpu,
                        pid: process.pid,
                        user: process
                            .user
                            .as_deref()
                            .map(|value| bounded_text(value, ring::MAX_PROCESS_USER_BYTES))
                            .filter(|value| !value.is_empty()),
                        command: bounded_text(&process.command, ring::MAX_PROCESS_COMMAND_BYTES),
                        memory_mb: process.memory_mb,
                    },
                ));
                snapshot_order = snapshot_order.saturating_add(1);
            }
        }
    }

    context.sampled_by = sampled_by.into_iter().collect();
    context.load = numeric_stats(loads);
    context.memory_pct = numeric_stats(memory);
    context.cards = cards
        .into_iter()
        .filter_map(|(index, values)| {
            numeric_stats(values).map(|stats| CardUtilization { index, stats })
        })
        .collect();
    snapshots.sort_by_key(|(at, order, _)| (*at, *order));
    if snapshots.len() > MAX_PROCESS_SNAPSHOTS {
        omitted = omitted.saturating_add(snapshots.len() - MAX_PROCESS_SNAPSHOTS);
        let first = snapshots.len() - MAX_PROCESS_SNAPSHOTS;
        snapshots.drain(..first);
    }
    context.processes = snapshots
        .into_iter()
        .map(|(_, _, snapshot)| snapshot)
        .collect();
    context.processes_omitted = omitted;
    context
}

/// Reads and summarises one selected host ring. This is the only filesystem
/// entry point; the arithmetic remains available to native and WASM callers.
#[cfg(feature = "system")]
#[must_use]
pub fn from_ring(
    ring: Option<&crate::ring::Ring>,
    host: &str,
    started_at: Option<&str>,
    ended_at: Option<&str>,
    now_ms: u64,
    read_by: &str,
) -> TelemetryContext {
    let Some(ring) = ring else {
        return TelemetryContext::unavailable(read_by, "telemetry ring is unavailable");
    };
    match ring.read_report(host) {
        Ok(read) => {
            let mut context = summarize(&read.points, started_at, ended_at, now_ms, read_by);
            context.skipped_count = read.skipped;
            context
        }
        Err(error) => TelemetryContext::unavailable(read_by, error.to_string()),
    }
}

fn invalid_window(read_by: String, message: &str) -> TelemetryContext {
    TelemetryContext {
        read_by,
        error: Some(bounded_error(message)),
        ..TelemetryContext::default()
    }
}

fn point_sampled_by(point: &Point) -> String {
    point
        .sampled_by
        .as_deref()
        .map(bounded_label)
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "unknown".to_owned())
}

fn bounded_label(value: &str) -> String {
    bounded_text(value, MAX_DIAGNOSTIC_LABEL_BYTES)
}

fn bounded_error(value: &str) -> String {
    bounded_text(value, MAX_DIAGNOSTIC_ERROR_BYTES)
}

fn bounded_text(value: &str, max_bytes: usize) -> String {
    ring::bounded_text(value, max_bytes)
}

fn numeric_stats(mut values: Vec<f64>) -> Option<NumericStats> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let count = values.len();
    let median = if count % 2 == 1 {
        values[count / 2]
    } else {
        let left = values[(count / 2) - 1];
        let right = values[count / 2];
        left / 2.0 + right / 2.0
    };
    Some(NumericStats {
        count,
        min: values[0],
        median,
        max: values[count - 1],
    })
}

fn format_stats(label: &str, stats: NumericStats) -> String {
    format!("{label}: {}", stats_text(stats))
}

fn stats_text(stats: NumericStats) -> String {
    format!(
        "n={} min={:.2} median={:.2} max={:.2}",
        stats.count, stats.min, stats.median, stats.max
    )
}

fn parse_utc_rfc3339_ms(value: &str) -> Option<u64> {
    let bytes = value.as_bytes();
    if bytes.len() < 20
        || bytes.get(4) != Some(&b'-')
        || bytes.get(7) != Some(&b'-')
        || bytes.get(10) != Some(&b'T')
        || bytes.get(13) != Some(&b':')
        || bytes.get(16) != Some(&b':')
    {
        return None;
    }
    let year = u32_field(bytes, 0, 4)?;
    let month = u32_field(bytes, 5, 2)?;
    let day = u32_field(bytes, 8, 2)?;
    let hour = u32_field(bytes, 11, 2)?;
    let minute = u32_field(bytes, 14, 2)?;
    let second = u32_field(bytes, 17, 2)?;
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let mut position = 19;
    let mut millis = 0u64;
    if bytes.get(position) == Some(&b'.') {
        position += 1;
        let fraction_start = position;
        while bytes.get(position).is_some_and(u8::is_ascii_digit) {
            position += 1;
        }
        if position == fraction_start {
            return None;
        }
        let fraction = &bytes[fraction_start..position];
        for (index, digit) in fraction.iter().take(3).enumerate() {
            let power = u32::try_from(2usize.saturating_sub(index)).ok()?;
            millis = millis.checked_add(u64::from(digit - b'0') * 10u64.pow(power))?;
        }
    }
    if bytes.get(position) != Some(&b'Z') || position + 1 != bytes.len() {
        return None;
    }
    let days = days_from_civil(year, month, day)?;
    if days < 0 {
        return None;
    }
    u64::try_from(days)
        .ok()?
        .checked_mul(86_400_000)?
        .checked_add(u64::from(hour) * 3_600_000)
        .and_then(|value| value.checked_add(u64::from(minute) * 60_000))
        .and_then(|value| value.checked_add(u64::from(second) * 1_000))
        .and_then(|value| value.checked_add(millis))
}

fn u32_field(bytes: &[u8], start: usize, length: usize) -> Option<u32> {
    let mut value = 0u32;
    for digit in bytes.get(start..start + length)? {
        if !digit.is_ascii_digit() {
            return None;
        }
        value = value
            .checked_mul(10)?
            .checked_add(u32::from(digit - b'0'))?;
    }
    Some(value)
}

fn days_from_civil(year: u32, month: u32, day: u32) -> Option<i64> {
    if !(1..=12).contains(&month) {
        return None;
    }
    let leap = year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let month_days = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if day == 0 || day > month_days {
        return None;
    }
    let year = i64::from(year);
    let adjusted = year - i64::from(month <= 2);
    let era = adjusted.div_euclid(400);
    let year_of_era = adjusted.rem_euclid(400);
    let month_prime = i64::from(month) + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * month_prime + 2) / 5 + i64::from(day) - 1;
    let day_of_era = 365 * year_of_era + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some(era * 146_097 + day_of_era - 719_468)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::GpuProcess;

    fn point(at: u64, reachable: bool, load: Option<f64>, mem: Option<u32>, util: u32) -> Point {
        Point {
            at,
            reachable,
            load,
            mem_pct: mem,
            gpus: vec![crate::ring::GpuPoint {
                index: 0,
                util,
                temp: 40,
                util_unknown: false,
                temp_unknown: false,
            }],
            gpu_procs: 0,
            gpu_procs_unknown: false,
            sampled_by: Some("cli".to_owned()),
            processes: None,
        }
    }

    #[test]
    fn summarizes_even_values_and_excludes_invalid_physical_values() {
        let mut first = point(1_000, true, Some(1.0), Some(20), 10);
        first.sampled_by = Some("native".to_owned());
        let mut second = point(2_000, true, Some(3.0), Some(40), 90);
        second.sampled_by = Some("cli".to_owned());
        let mut third = point(3_000, true, Some(f64::NAN), Some(101), 101);
        third.sampled_by = None;
        let context = summarize(
            &[first, second, third],
            Some("1970-01-01T00:00:01Z"),
            Some("1970-01-01T00:00:03Z"),
            99_000,
            "server",
        );
        assert_eq!(context.sample_count, 3);
        assert_eq!(context.reachable_count, 3);
        assert_eq!(context.sampled_by, vec!["cli", "native", "unknown"]);
        assert!((context.load.unwrap().median - 2.0).abs() < f64::EPSILON);
        assert!((context.memory_pct.unwrap().median - 30.0).abs() < f64::EPSILON);
        assert!((context.cards[0].stats.median - 50.0).abs() < f64::EPSILON);
    }

    #[test]
    fn dates_validate_leaps_boundaries_and_missing_start() {
        assert_eq!(parse_utc_rfc3339_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_utc_rfc3339_ms("2024-02-29T23:59:59.999Z"),
            Some(1_709_251_199_999)
        );
        assert!(parse_utc_rfc3339_ms("2023-02-29T00:00:00Z").is_none());
        assert!(parse_utc_rfc3339_ms("2024-01-01T00:00:00+00:00").is_none());
        let missing = summarize(&[], None, None, 5, "server");
        assert!(missing.error.is_some());
        assert!(missing.load.is_none());
    }

    #[test]
    fn windows_are_inclusive_sparse_and_explicit_about_now() {
        let points = [
            point(999, true, Some(99.0), Some(99), 99),
            point(1_000, true, Some(1.0), Some(20), 10),
            point(2_000, false, Some(99.0), Some(99), 99),
            point(3_000, true, Some(3.0), Some(40), 90),
            point(3_001, true, Some(99.0), Some(99), 99),
        ];
        let context = summarize(&points, Some("1970-01-01T00:00:01Z"), None, 3_000, "cli");
        assert!(context.end_is_now);
        assert_eq!(context.window_end_ms, Some(3_000));
        assert_eq!(context.sample_count, 3);
        assert_eq!(context.reachable_count, 2);
        assert_eq!(context.load.unwrap().count, 2);
        assert!((context.load.unwrap().max - 3.0).abs() < f64::EPSILON);
        assert!(
            context
                .text_lines()
                .iter()
                .any(|line| line.contains("caller now"))
        );

        let empty = summarize(
            &points,
            Some("1970-01-01T00:00:04Z"),
            Some("1970-01-01T00:00:05Z"),
            9_000,
            "native",
        );
        assert_eq!(empty.sample_count, 0);
        assert!(empty.error.is_none());
        assert!(empty.load.is_none() && empty.memory_pct.is_none());
        assert!(empty.cards.is_empty() && empty.processes.is_empty());
        for (start, end) in [
            ("invalid", "1970-01-01T00:00:03Z"),
            ("1970-01-01T00:00:01Z", "invalid"),
            ("1970-01-01T00:00:03Z", "1970-01-01T00:00:01Z"),
        ] {
            let invalid = summarize(&points, Some(start), Some(end), 9_000, "server");
            assert!(invalid.error.is_some());
            assert_eq!(invalid.sample_count, 0);
            assert!(invalid.load.is_none() && invalid.cards.is_empty());
        }
    }

    #[cfg(feature = "system")]
    #[test]
    fn selected_ring_reports_missing_and_unreadable_history() {
        let absent = from_ring(None, "target", None, None, 3_000, "server");
        assert_eq!(absent.read_by, "server");
        assert!(absent.error.as_deref().unwrap().contains("unavailable"));
        let root = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-diagnostics-{}", std::process::id()));
        let ring = crate::ring::Ring::at(&root, 8);
        let empty = from_ring(
            Some(&ring),
            "target",
            Some("1970-01-01T00:00:01Z"),
            None,
            3_000,
            "native",
        );
        assert_eq!(empty.sample_count, 0);
        assert!(empty.error.is_none());
        let _ = std::fs::remove_dir_all(&root);
        std::fs::write(&root, b"not a directory").unwrap();
        let unreadable = from_ring(
            Some(&ring),
            "target",
            Some("1970-01-01T00:00:01Z"),
            None,
            3_000,
            "native",
        );
        assert!(unreadable.error.is_some());
        assert!(unreadable.load.is_none());
        std::fs::remove_file(&root).unwrap();
    }

    #[test]
    fn point_process_omissions_survive_ring_serialization() {
        let sample = Point {
            gpu_procs: 12,
            gpu_procs_unknown: false,
            processes: Some(
                (0..12)
                    .map(|pid| GpuProcess {
                        gpu: Some(0),
                        pid,
                        user: None,
                        command: "worker".to_owned(),
                        memory_mb: None,
                    })
                    .collect(),
            ),
            ..point(1_000, true, None, None, 0)
        };
        let decoded: Point =
            serde_json::from_str(&serde_json::to_string(&sample).unwrap()).unwrap();
        assert_eq!(
            decoded.processes.as_ref().unwrap().len(),
            ring::MAX_POINT_PROCESSES
        );
        let context = summarize(
            &[decoded],
            Some("1970-01-01T00:00:01Z"),
            None,
            1_000,
            "server",
        );
        assert_eq!(context.processes.len(), 8);
        assert_eq!(context.processes_omitted, 4);
    }

    #[test]
    fn process_output_is_bounded_to_newest_snapshots_and_lines_are_safe() {
        let mut points = Vec::new();
        for at in 0..20u64 {
            let processes = (0..8)
                .map(|pid| GpuProcess {
                    gpu: Some(0),
                    pid,
                    user: Some("u\nser".to_owned()),
                    command: "cmd\twith\ncontrols".to_owned(),
                    memory_mb: Some(1),
                })
                .collect();
            let mut sample = point(at, true, None, None, 0);
            sample.processes = Some(processes);
            points.push(sample);
        }
        let context = summarize(
            &points,
            Some("1970-01-01T00:00:00Z"),
            Some("1970-01-01T00:00:19Z"),
            0,
            "server",
        );
        assert_eq!(context.processes.len(), MAX_PROCESS_SNAPSHOTS);
        assert_eq!(context.processes_omitted, 96);
        assert_eq!(context.processes[0].at, 12);
        assert_eq!(context.processes[0].command, "cmdwithcontrols");
        assert_eq!(context.processes[0].user.as_deref(), Some("user"));
        assert!(
            context
                .text_lines()
                .iter()
                .all(|line| { line.chars().all(|character| !character.is_control()) })
        );
    }
}
