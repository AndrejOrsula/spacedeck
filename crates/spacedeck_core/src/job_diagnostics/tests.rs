use super::{MAX_PROCESS_SNAPSHOTS, Point};
use crate::ring;
use crate::telemetry::GpuProcess;

use crate::ring::GpuPoint;
#[cfg(feature = "system")]
use crate::ring::Ring;
#[cfg(feature = "system")]
use std::fs;
#[cfg(feature = "system")]
use std::process;

fn point(at: u64, reachable: bool, load: Option<f64>, mem: Option<u32>, util: u32) -> Point {
    Point {
        at,
        reachable,
        load,
        mem_pct: mem,
        gpus: vec![GpuPoint {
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
    let context = super::summarize(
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
    assert_eq!(super::parse_utc_rfc3339_ms("1970-01-01T00:00:00Z"), Some(0));
    assert_eq!(
        super::parse_utc_rfc3339_ms("2024-02-29T23:59:59.999Z"),
        Some(1_709_251_199_999)
    );
    assert!(super::parse_utc_rfc3339_ms("2023-02-29T00:00:00Z").is_none());
    assert!(super::parse_utc_rfc3339_ms("2024-01-01T00:00:00+00:00").is_none());
    let missing = super::summarize(&[], None, None, 5, "server");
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
    let context = super::summarize(&points, Some("1970-01-01T00:00:01Z"), None, 3_000, "cli");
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

    let empty = super::summarize(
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
        let invalid = super::summarize(&points, Some(start), Some(end), 9_000, "server");
        assert!(invalid.error.is_some());
        assert_eq!(invalid.sample_count, 0);
        assert!(invalid.load.is_none() && invalid.cards.is_empty());
    }
}

#[cfg(feature = "system")]
#[test]
fn selected_ring_reports_missing_and_unreadable_history() {
    let absent = super::from_ring(None, "target", None, None, 3_000, "server");
    assert_eq!(absent.read_by, "server");
    assert!(absent.error.as_deref().unwrap().contains("unavailable"));
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-diagnostics-{}", process::id()));
    let ring = Ring::at(&root, 8);
    let empty = super::from_ring(
        Some(&ring),
        "target",
        Some("1970-01-01T00:00:01Z"),
        None,
        3_000,
        "native",
    );
    assert_eq!(empty.sample_count, 0);
    assert!(empty.error.is_none());
    let _ = fs::remove_dir_all(&root);
    fs::write(&root, b"not a directory").unwrap();
    let unreadable = super::from_ring(
        Some(&ring),
        "target",
        Some("1970-01-01T00:00:01Z"),
        None,
        3_000,
        "native",
    );
    assert!(unreadable.error.is_some());
    assert!(unreadable.load.is_none());
    fs::remove_file(&root).unwrap();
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
    let decoded: Point = serde_json::from_str(&serde_json::to_string(&sample).unwrap()).unwrap();
    assert_eq!(
        decoded.processes.as_ref().unwrap().len(),
        ring::MAX_POINT_PROCESSES
    );
    let context = super::summarize(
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
    let context = super::summarize(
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
