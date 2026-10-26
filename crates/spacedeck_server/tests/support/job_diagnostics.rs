//! Shared deterministic history and stderr evidence for served job detail.

use std::fmt::Write as _;
use std::path::Path;

/// Writes a private outcome and a sparse ring with mixed writer provenance.
pub fn record(root: &Path, job_dir: &Path, host: &spacedeck::Host) -> spacedeck::ring::Ring {
    std::fs::write(job_dir.join("started_at"), "1970-01-01T00:00:01Z\n").unwrap();
    std::fs::write(job_dir.join("ended_at"), "1970-01-01T00:00:03Z\n").unwrap();
    let stderr = diagnostic_lines(0..25);
    std::fs::write(job_dir.join("stderr.log"), stderr).unwrap();
    let ring = spacedeck::ring::Ring::at(root.join("telemetry"), 16).with_sampled_by("cli");
    let first = spacedeck::telemetry::HostSample::parse(
        host,
        "load=1 0 0\nmem_total=100\nmem_avail=80\ngpu=0, fixture, 100, 20, 10, 30, fixture-gpu\ngpu_procs=1\ngpu_proc=fixture-gpu, 123, 20, fixture-process, fixture-user\n",
    );
    let second = spacedeck::telemetry::HostSample::parse(
        host,
        "load=3 0 0\nmem_total=100\nmem_avail=60\ngpu=0, fixture, 100, 40, 90, 40, fixture-gpu\ngpu_procs=0\n",
    );
    ring.record_at(&first, 0).unwrap();
    ring.record_at(&first, 1000).unwrap();
    ring.clone()
        .with_sampled_by("native")
        .record_at(&second, 2000)
        .unwrap();
    let mut unreachable = second.clone();
    unreachable.reachable = false;
    ring.record_at(&unreachable, 3000).unwrap();
    ring.record_at(&second, 4000).unwrap();
    ring
}

/// Checks the same bounded diagnostic projection through HTTP and MCP.
pub fn assert_tail(body: &serde_json::Value) {
    let expected = diagnostic_lines(5..25);
    assert_eq!(body["stderr_tail"], expected, "{body}");
    assert_eq!(body["stderr_tail_truncated"], true, "{body}");
    let context = &body["telemetry_context"];
    assert_eq!(context["window_start_ms"], 1000, "{context}");
    assert_eq!(context["window_end_ms"], 3000, "{context}");
    assert_eq!(context["end_is_now"], false, "{context}");
    assert_eq!(context["read_by"], "server", "{context}");
    assert_eq!(
        context["sampled_by"],
        serde_json::json!(["cli", "native"]),
        "{context}"
    );
    assert!(context["error"].is_null(), "{context}");
    assert_eq!(context["sample_count"], 3, "{context}");
    assert_eq!(context["reachable_count"], 2, "{context}");
    assert_eq!(context["skipped_count"], 0, "{context}");
    assert_eq!(context["load"]["count"], 2, "{context}");
    assert_eq!(context["load"]["median"], 2.0, "{context}");
    assert_eq!(context["memory_pct"]["median"], 30.0, "{context}");
    assert_eq!(context["cards"][0]["index"], 0, "{context}");
    assert_eq!(context["cards"][0]["stats"]["median"], 50.0, "{context}");
    assert_eq!(context["processes"][0]["pid"], 123, "{context}");
    assert_eq!(
        context["processes"][0]["command"], "fixture-process",
        "{context}"
    );
    assert!(
        context["clock_caveat"]
            .as_str()
            .is_some_and(|value| value.contains("clock")),
        "{context}"
    );
}

fn diagnostic_lines(indices: std::ops::Range<u32>) -> String {
    indices.fold(String::new(), |mut text, index| {
        writeln!(text, "diagnostic-{index}").unwrap();
        text
    })
}
