//! What one `PollScope::All` poll costs on a host that
//! retains 1,000 finished jobs, how many processes its rows start, and what a
//! single reader of the same files costs instead.
//!
//! Ignored by default: it is a measurement, not a regression. Every row is a
//! copy of one job the real recipe launched and finished, so the poll reads
//! exactly the files a retained job leaves behind, through the same base64
//! wire form a target receives. The single reader is a lower bound, not a
//! design: it reads the files the row reads and probes the same two groups,
//! without the protocol or the rules. Run with
//! `cargo test -p spacedeck_core --test retained_poll -- --ignored --nocapture`.

#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use spacedeck_core::job::{JobId, JobMeta, JobStatus, PollReport, StateRoot};
use spacedeck_core::launch::{LaunchSpec, PollScope, launch, poll_script};
use spacedeck_core::manifest::RenderedCommand;
use spacedeck_core::render::WireCommand;

const ROWS: usize = 1_000;
const SAMPLES: usize = 5;
const TOOLS: [&str; 5] = ["cat", "sed", "tr", "grep", "python3"];

/// Reads the files a poll row reads, and probes its two groups, for every
/// retained job in one interpreter.
const SINGLE_READER: &str = r#"
import os, sys
jobs = os.path.join(sys.argv[1], "jobs")
names = ("run_identity", "pgid", "supervisor_pgid", "controller_state", "start_key", "status",
         "manifest", "gang", "slots", "tag")
rows = []
for job in sorted(os.listdir(jobs)):
    row = [job]
    for name in names:
        try:
            with open(os.path.join(jobs, job, name)) as f:
                row.append(f.read().strip())
        except OSError:
            row.append("")
    for group in row[2:4]:
        try:
            os.killpg(int(group), 0)
            row.append("alive")
        except (ValueError, OverflowError, OSError):
            row.append("gone")
    rows.append("\t".join(row))
print("\n".join(rows))
"#;

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn job_id(index: usize) -> JobId {
    JobId::parse(&format!("sd-01JTESTTESTT{index:014}")).unwrap()
}

fn meta(id: &JobId) -> JobMeta {
    JobMeta {
        schema: spacedeck_core::contract::SCHEMA.to_owned(),
        run_id: None,
        job_id: id.clone(),
        manifest_id: None,
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
        gang_id: None,
        rank: None,
        tag: None,
        host: "localhost".to_owned(),
        owner: "test".to_owned(),
        submitted_at: "2026-10-19T10:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: spacedeck_core::launch::DEFAULT_LOG_CAP_BYTES,
        axes: BTreeMap::new(),
    }
}

/// Runs a script the way a target would: through the base64 wire form.
fn run_wire(script: &str, stdin: &[u8], path: Option<&str>) -> String {
    let wire = WireCommand::default().render(script);
    let mut command = Command::new("sh");
    command.arg("-c").arg(&wire);
    if let Some(path) = path {
        command.env("PATH", path);
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(stdin).unwrap();
    drop(child.stdin.take());
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn poll(root: &StateRoot, scope: PollScope, extra: &[JobId], path: Option<&str>) -> PollReport {
    PollReport::parse(&run_wire(&poll_script(root, extra, scope), b"", path)).unwrap()
}

/// Median and maximum, in milliseconds.
fn summary(mut samples: Vec<Duration>) -> (u128, u128) {
    samples.sort();
    (
        samples[samples.len() / 2].as_millis(),
        samples[samples.len() - 1].as_millis(),
    )
}

fn loadavg() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .unwrap_or_default()
        .split_whitespace()
        .take(3)
        .collect::<Vec<_>>()
        .join(" ")
}

/// Launches one job through the real recipe and waits until its supervisor
/// has finished with it, so its directory is what retention keeps.
fn finished_job(root: &StateRoot) -> PathBuf {
    let id = job_id(0);
    let spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec!["true".to_owned()]),
        meta(&id),
    );
    let rendered = launch(&spec).unwrap();
    run_wire(&rendered.script, &rendered.stdin, None);
    let dir = PathBuf::from(root.job_dir(&id));
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        let report = poll(root, PollScope::Active, std::slice::from_ref(&id), None);
        let done = report
            .jobs
            .iter()
            .find(|job| job.id == id)
            .is_some_and(|job| job.reconcile(&report.boot_id) == JobStatus::Exited(0));
        if done && dir.join("ended").exists() && !Path::new(&root.active_entry(&id)).exists() {
            return dir;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("the template job did not finish");
}

/// A directory of shims that log each start of `TOOLS` and run the real tool.
fn counting_path(scratch: &Path) -> (String, PathBuf) {
    let bin = scratch.join("bin");
    let counts = scratch.join("counts");
    std::fs::create_dir_all(&bin).unwrap();
    for tool in TOOLS {
        let real = run_wire(&format!("command -v {tool}"), b"", None);
        let shim = bin.join(tool);
        std::fs::write(
            &shim,
            format!(
                "#!/bin/sh\nprintf '%s\\n' {tool} >> '{}'\nexec '{}' \"$@\"\n",
                counts.display(),
                real.trim()
            ),
        )
        .unwrap();
        let mut permissions = std::fs::metadata(&shim).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o700);
        std::fs::set_permissions(&shim, permissions).unwrap();
    }
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    (path, counts)
}

#[test]
#[ignore = "measurement: run with --ignored --nocapture"]
fn a_poll_of_1000_retained_jobs() {
    let scratch = Scratch(
        spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-retained-poll-{}", std::process::id())),
    );
    let _ = std::fs::remove_dir_all(&scratch.0);
    std::fs::create_dir_all(&scratch.0).unwrap();
    let root = StateRoot::new(scratch.0.join("home").to_str().unwrap(), "test-machine");
    let template = finished_job(&root);
    for index in 1..ROWS {
        let status = Command::new("cp")
            .arg("-a")
            .arg(&template)
            .arg(root.job_dir(&job_id(index)))
            .status()
            .unwrap();
        assert!(status.success());
    }

    let load_before = loadavg();
    let mut poll_times = Vec::new();
    for _ in 0..SAMPLES {
        let started = Instant::now();
        let report = poll(&root, PollScope::All, &[], None);
        poll_times.push(started.elapsed());
        assert_eq!(report.jobs.len(), ROWS);
        assert!(
            report
                .jobs
                .iter()
                .all(|job| job.reconcile(&report.boot_id) == JobStatus::Exited(0))
        );
    }
    let mut reader_times = Vec::new();
    for _ in 0..SAMPLES {
        let started = Instant::now();
        let out = Command::new("python3")
            .arg("-c")
            .arg(SINGLE_READER)
            .arg(root.path())
            .output()
            .unwrap();
        reader_times.push(started.elapsed());
        assert!(out.status.success());
        assert_eq!(String::from_utf8(out.stdout).unwrap().lines().count(), ROWS);
    }
    let (path, counts) = counting_path(&scratch.0);
    poll(&root, PollScope::All, &[], Some(&path));
    let mut starts = TOOLS
        .map(|tool| (tool, 0_usize))
        .into_iter()
        .collect::<BTreeMap<_, _>>();
    for line in std::fs::read_to_string(&counts).unwrap().lines() {
        *starts.get_mut(line).unwrap() += 1;
    }
    let load_after = loadavg();

    let (poll_median, poll_max) = summary(poll_times);
    let (reader_median, reader_max) = summary(reader_times);
    let total = starts.values().sum::<usize>();
    assert!(total > 0, "no tool start went through the counting shims");
    println!(
        "rows={ROWS} samples={SAMPLES} poll_all_ms(median={poll_median} max={poll_max}) \
         single_reader_ms(median={reader_median} max={reader_max}) \
         tool_starts={starts:?} total={total} per_row={}.{:03} \
         cpus={} loadavg_before=[{load_before}] loadavg_after=[{load_after}]",
        total / ROWS,
        (total % ROWS) * 1_000 / ROWS,
        std::thread::available_parallelism().map_or(0, usize::from),
    );
}
