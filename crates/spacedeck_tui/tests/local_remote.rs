//! Real local target behind the HTTP TUI adapter.
//!
//! This is the proof: the server and HTTP client use the same real target
//! state and transport as the native path, while every store and temporary
//! directory stays below one test-owned root.

#![cfg(all(feature = "http", feature = "native"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

#[path = "support/success_recording.rs"]
mod success_recording;

use std::fmt::Debug;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::FutureExt;
use serde_json::{Value, json};
use spacedeck::HostTransport;
use spacedeck::Inventory;
use spacedeck::audit::AuditLog;
use spacedeck::capability::{self, JobSupport};
use spacedeck::job::JobStatus;
use spacedeck::plan::PlanStore;
use spacedeck::ring::Ring;
use spacedeck::ssh::{SshConfigFile, SshTransport};
use spacedeck::transport::Transport;
use spacedeck::usage::UsageCounter;
use spacedeck_server::Spacedeck;
use spacedeck_tui::HttpOps;
use spacedeck_tui::ops::{
    CancelRequest, FleetOps, GangWatchSpec, Gated, ResumeAnswer, ResumeRequest, RunAnswer,
    SubmitAnswer, SubmitRequest, SyncRequest, SyncWatchSpec, WatchControlId, WatchControlRequest,
    WatchSpec, WatchStartAnswer, WatchStartRequest,
};

// Upper bounds, not expected durations: a submit took over 20 s on a loaded
// gate host, so they leave the same room as the server's suite.
const OP_TIMEOUT: Duration = Duration::from_secs(60);
const LONG_OP_TIMEOUT: Duration = Duration::from_secs(60);
const HTTP_REQUEST_TIMEOUT: Duration = LONG_OP_TIMEOUT;
const EXERCISE_TIMEOUT: Duration = Duration::from_secs(300);
const CLEANUP_REQUEST_TIMEOUT: Duration = LONG_OP_TIMEOUT;
const CLEANUP_DEADLINE: Duration = Duration::from_secs(180);
// Covers the exercise and its cleanup.
const CHILD_TIMEOUT: Duration = Duration::from_secs(600);
const WATCH_STATUS_TIMEOUT: Duration = Duration::from_secs(5);
const TOKEN: &str = "x2-local-http-token";
fn x4_fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("local_success.json")
}

struct StorePaths {
    root: PathBuf,
    cleanup_verified: bool,
    bin: PathBuf,
    source: PathBuf,
    target_data: PathBuf,
    pull: PathBuf,
    plans: PathBuf,
    audit: PathBuf,
    ledger: PathBuf,
    usage: PathBuf,
    telemetry: PathBuf,
}

impl StorePaths {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-x2-local-remote-{}-{stamp}",
            std::process::id()
        ));
        std::fs::create_dir(&root).expect("create exclusive private fixture root");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
                .expect("restrict fixture root permissions");
        }
        let source = root.join("source");
        let bin = root.join("bin");
        let target_data = root.join("target-data");
        let pull = root.join("pull");
        let plans = root.join("plans");
        let audit = root.join("audit.jsonl");
        let ledger = root.join("ledger.jsonl");
        let usage = root.join("usage.tsv");
        let telemetry = root.join("telemetry");
        for directory in [&source, &target_data, &pull, &bin] {
            std::fs::create_dir_all(directory).expect("create transfer fixture directory");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))
                    .expect("restrict transfer fixture directory");
            }
        }
        for tool in ["nvidia-smi", "rocm-smi", "xpu-smi", "ssh"] {
            write_executable(
                &bin.join(tool),
                "#!/bin/sh\nprintf 'invoked\\n' >> \"$0.invoked\"\nexit 127\n",
            );
        }
        std::fs::write(source.join("payload.txt"), b"remote-sync-payload\n")
            .expect("write remote sync source");
        std::fs::create_dir_all(&plans).expect("create plan store");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&plans, std::fs::Permissions::from_mode(0o700))
                .expect("restrict plan store");
        }
        Self {
            root,
            cleanup_verified: false,
            bin,
            source,
            target_data,
            pull,
            plans,
            audit,
            ledger,
            usage,
            telemetry,
        }
    }

    fn target_state(&self) -> PathBuf {
        self.root.join("target-state")
    }
}

impl Drop for StorePaths {
    fn drop(&mut self) {
        if self.cleanup_verified {
            // A root that cannot be removed is a failure to report, not a
            // tree to leave behind quietly; a test already failing keeps its
            // own panic.
            let removed = std::fs::remove_dir_all(&self.root);
            if !std::thread::panicking() {
                if let Err(error) = &removed {
                    assert!(
                        error.kind() == std::io::ErrorKind::NotFound,
                        "cannot remove fixture root {}: {error}",
                        self.root.display()
                    );
                }
                assert!(
                    !self.root.exists(),
                    "fixture root {} survived its removal",
                    self.root.display()
                );
            }
        } else {
            eprintln!(
                "cleanup unverified; retaining fixture root {}",
                self.root.display()
            );
        }
    }
}

#[test]
fn store_paths_drop_removes_only_verified_fixture_roots() {
    let retained = StorePaths::new();
    let retained_root = retained.root.clone();
    drop(retained);
    assert!(
        retained_root.is_dir(),
        "unverified fixture root was removed before cleanup proof"
    );
    std::fs::remove_dir_all(&retained_root).expect("remove retained regression root");

    let mut removed = StorePaths::new();
    let removed_root = removed.root.clone();
    removed.cleanup_verified = true;
    drop(removed);
    assert!(
        !removed_root.exists(),
        "verified fixture root was not removed after cleanup proof"
    );
}

async fn bounded_with_timeout<F, T>(label: &str, timeout: Duration, future: F) -> T
where
    F: Future<Output = T>,
{
    tokio::time::timeout(timeout, future)
        .await
        .unwrap_or_else(|_| panic!("{label} timed out after {timeout:?}"))
}

async fn bounded<F, T>(label: &str, future: F) -> T
where
    F: Future<Output = T>,
{
    bounded_with_timeout(label, OP_TIMEOUT, future).await
}

fn base_inventory(paths: &StorePaths) -> String {
    format!(
        "[defaults]\nmax_concurrent = 1\njob_retention_days = 0\nring_samples = 4\n\n[hosts.target]\nlocal = true\npeer_addr = \"127.0.0.1\"\npath = {:?}\nslots = 1\nstate_root = \"{}\"\n\n[sync.push-local]\ndirection = \"push\"\nsources = [\"{}/\"]\nto = \"target:{}/pushed/\"\nmkpath = true\n\n[sync.pull-local]\ndirection = \"pull\"\nfrom = \"target:{}/pushed/\"\ninto = \"{}/{{host}}/\"\nverify = [\"/bin/sh\", \"-c\", \"printf remote-sync-verified > remote-sync-verify.txt\"]\n",
        format!("{}:/usr/bin:/bin", paths.bin.display()),
        paths.target_state().display(),
        paths.source.display(),
        paths.target_data.display(),
        paths.target_data.display(),
        paths.pull.display(),
    )
}

async fn cancel_and_verify(ops: &HttpOps, job_id: &str) {
    let answer = bounded_with_timeout(
        "cancel",
        LONG_OP_TIMEOUT,
        ops.cancel(&CancelRequest::new(job_id)),
    )
    .await;
    let Gated::Completed(cancelled) = answer.expect("cancel request") else {
        panic!("cancel unexpectedly returned a plan");
    };
    assert!(cancelled.ok, "cancel did not succeed: {cancelled:?}");
    assert_eq!(cancelled.summary.not_stopped, 0, "cancel left a live job");
    assert!(
        cancelled.cancelled.iter().any(|row| row.job_id == job_id),
        "cancel omitted {job_id}: {cancelled:?}"
    );
}

async fn stop_watch_and_verify(ops: &HttpOps, control: &WatchControlRequest) {
    let stopped = bounded_with_timeout("gang watch stop", LONG_OP_TIMEOUT, ops.watch_stop(control))
        .await
        .expect("stop gang watch");
    assert_eq!(stopped.operation_id, control.operation_id);
    assert!(
        stopped.detached,
        "gang stop did not report detachment: {stopped:?}"
    );

    for _ in 0..40 {
        let status = tokio::time::timeout(WATCH_STATUS_TIMEOUT, ops.watch_status(control)).await;
        if let Ok(Ok(status)) = status
            && status.lifecycle.is_terminal()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("gang watch did not reach a terminal state");
}

async fn wait_sync_watch_event(
    ops: &HttpOps,
    control: &WatchControlRequest,
    expected: &str,
) -> spacedeck_tui::ops::WatchStatus {
    let deadline = Instant::now() + OP_TIMEOUT;
    loop {
        let status = bounded("sync watch status", ops.watch_status(control))
            .await
            .expect("sync watch status");
        if status.events.iter().any(|event| event.kind == expected) {
            return status;
        }
        assert!(
            !status.lifecycle.is_terminal(),
            "sync watch ended before {expected}: {status:?}"
        );
        assert!(
            Instant::now() < deadline,
            "sync watch did not emit {expected}: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_watch_terminal(
    ops: &HttpOps,
    control: &WatchControlRequest,
) -> spacedeck_tui::ops::WatchStatus {
    let deadline = Instant::now() + OP_TIMEOUT;
    loop {
        let status = tokio::time::timeout(WATCH_STATUS_TIMEOUT, ops.watch_status(control)).await;
        if let Ok(Ok(status)) = status
            && status.lifecycle.is_terminal()
        {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "watch did not reach a terminal state"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn cleanup_request<F, T, E>(label: &str, deadline: Instant, future: F) -> Result<T, String>
where
    F: Future<Output = Result<T, E>>,
    E: Debug,
{
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(format!("{label}: cleanup deadline reached"));
    }
    let timeout = remaining.min(CLEANUP_REQUEST_TIMEOUT);
    match tokio::time::timeout(timeout, future).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(format!("{label} failed: {error:?}")),
        Err(error) => Err(format!("{label} timed out after {timeout:?}: {error}")),
    }
}

async fn cleanup_sleep(deadline: Instant) -> bool {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return false;
    }
    tokio::time::sleep(Duration::from_millis(100).min(remaining)).await;
    true
}

#[allow(clippy::too_many_lines)]
async fn cleanup(
    ops: &HttpOps,
    watch: &Arc<Mutex<Option<WatchControlRequest>>>,
) -> Result<(), String> {
    let deadline = Instant::now() + CLEANUP_DEADLINE;
    let mut failures = Vec::new();
    let control = match watch.lock() {
        Ok(slot) => slot.clone(),
        Err(error) => {
            failures.push(format!("watch cleanup state was poisoned: {error}"));
            None
        }
    };

    if let Some(control) = control {
        match cleanup_request("watch stop", deadline, ops.watch_stop(&control)).await {
            Ok(stopped) => {
                if !stopped.detached
                    && !matches!(
                        stopped.lifecycle,
                        spacedeck_tui::ops::WatchLifecycle::Stopping
                            | spacedeck_tui::ops::WatchLifecycle::Cancelled
                    )
                {
                    failures.push(format!("gang watch stop did not detach: {stopped:?}"));
                }
            }
            Err(error) => failures.push(error),
        }

        let mut terminal = false;
        for _ in 0..40 {
            match cleanup_request("watch status", deadline, ops.watch_status(&control)).await {
                Ok(status) if status.lifecycle.is_terminal() => {
                    terminal = true;
                    break;
                }
                Ok(_) => {}
                Err(error) => {
                    failures.push(error);
                    break;
                }
            }
            if !cleanup_sleep(deadline).await {
                break;
            }
        }
        if !terminal {
            failures.push("watch did not reach a terminal state during cleanup".to_owned());
        }
    }

    // The target is private to this test. Repeated bounded reads and cancels
    // cover a panic or timeout in the exercise without leaving payloads behind.
    let mut live_jobs = Vec::new();
    let mut listed_jobs = false;
    let mut all_jobs_terminal = false;
    let mut jobs_unreachable = false;
    for _ in 0..8 {
        let listing = match cleanup_request("jobs cleanup listing", deadline, ops.jobs(false)).await
        {
            Ok(listing) => {
                listed_jobs = true;
                listing
            }
            Err(error) => {
                failures.push(error);
                if !cleanup_sleep(deadline).await {
                    break;
                }
                continue;
            }
        };
        if listing.unreachable != 0 {
            jobs_unreachable = true;
            failures.push(format!(
                "jobs cleanup listing could not ask {} host(s)",
                listing.unreachable
            ));
        }
        live_jobs = listing
            .rows
            .iter()
            .filter(|row| !row.status.is_terminal())
            .map(|row| row.id.clone())
            .collect();
        if live_jobs.is_empty() && listing.unreachable == 0 {
            all_jobs_terminal = true;
            break;
        }

        for job in live_jobs.clone() {
            match cleanup_request(
                &format!("cancel live job {job}"),
                deadline,
                ops.cancel(&CancelRequest::new(&job)),
            )
            .await
            {
                Ok(Gated::Completed(cancelled)) => {
                    if !cancelled.ok || cancelled.summary.not_stopped != 0 {
                        failures.push(format!("cancel live job {job} left work: {cancelled:?}"));
                    }
                }
                Ok(Gated::Plan(plan)) => failures.push(format!(
                    "cancel live job {job} unexpectedly returned plan {}",
                    plan.token
                )),
                Err(error) => failures.push(error),
            }
        }
        if !cleanup_sleep(deadline).await {
            break;
        }
    }

    if !listed_jobs {
        failures.push(
            "cleanup could not obtain a jobs listing; remaining live jobs unknown".to_owned(),
        );
    } else if !all_jobs_terminal && live_jobs.is_empty() {
        failures.push("cleanup could not establish terminal jobs; an unreachable host may still have live work".to_owned());
    } else if !all_jobs_terminal {
        failures.push(format!(
            "cleanup left live jobs before its {CLEANUP_DEADLINE:?} deadline: {live_jobs:?}"
        ));
    }
    if jobs_unreachable && live_jobs.is_empty() {
        failures
            .push("cleanup live-job list is incomplete because a host was unreachable".to_owned());
    }

    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

fn x4_recording_value(
    run: &spacedeck_tui::ops::RunRow,
    jobs: &spacedeck_tui::ops::Listing<spacedeck_tui::ops::JobRow>,
    detail: &spacedeck_tui::ops::JobDetail,
    stdout: &spacedeck_tui::ops::LogChunk,
    stderr: &spacedeck_tui::ops::LogChunk,
    command: &[String],
) -> Value {
    let extra: Vec<Value> = detail
        .extra
        .iter()
        .map(|(label, value)| json!([label, value]))
        .collect();
    let generated_at = SystemTime::now().duration_since(UNIX_EPOCH).map_or_else(
        |_| "unknown".to_owned(),
        |duration| duration.as_secs().to_string(),
    );
    json!({
        "schema_version": 1,
        "provenance": {
            "source": "crates/spacedeck_tui/tests/local_remote.rs",
            "generator": "local_http_remote_tui_covers_successful_operations",
            "transport": "LocalTransport -> axum HTTP -> HttpOps",
            "generated_at": generated_at,
            "command": command.join(" "),
        },
        "run": {
            "host": run.hosts,
            "exit": run.exit,
            "output": run.output,
        },
        "jobs": {
            "unreachable": jobs.unreachable,
            "rows": jobs.rows.iter().map(|row| json!({
                "id": row.id,
                "host": row.host,
                "status": row.status.to_string(),
                "manifest": row.manifest,
                "tag": row.tag,
                "gang": row.gang,
                "liveness_error": row.liveness_error,
            })).collect::<Vec<_>>(),
        },
        "detail": {
            "id": detail.id,
            "host": detail.host,
            "status": detail.status,
            "manifest": detail.manifest,
            "tag": detail.tag,
            "gang": detail.gang,
            "liveness_error": detail.liveness_error,
            "exit": detail.exit,
            "result_line": detail.result_line,
            "argv": detail.argv,
            "extra": extra,
            "events": detail.events,
            "events_skipped": detail.events_skipped,
        },
        "logs": {
            "stdout": {
                "text": stdout.text,
                "next_offset": stdout.next_offset,
                "generation": stdout.generation,
            },
            "stderr": {
                "text": stderr.text,
                "next_offset": stderr.next_offset,
                "generation": stderr.generation,
            },
        },
    })
}

#[allow(clippy::too_many_lines)]
async fn exercise_x4_success(ops: &HttpOps) {
    let command = vec![
        "sh".to_owned(),
        "-c".to_owned(),
        "printf 'x4-success\\nresult: x4-success\\n'; printf 'x4-stderr\\n' >&2".to_owned(),
    ];
    let RunAnswer::Rows(run_rows) =
        bounded("x4 direct run", ops.run("target", &command, None, &[]))
            .await
            .expect("x4 direct run")
    else {
        panic!("x4 direct run unexpectedly returned a confirmation plan");
    };
    assert_eq!(run_rows.len(), 1, "{run_rows:?}");
    assert_eq!(run_rows[0].exit, Some(0), "{run_rows:?}");
    assert!(run_rows[0].output.contains("x4-success"), "{run_rows:?}");

    let manifest = r#"
[manifest]
name = "x4-success"
on = "target"

[job]
command = ["sh", "-c", "printf 'x4-success\nresult: x4-success\n'; printf 'x4-stderr\n' >&2"]
"#;
    let mut submit = SubmitRequest::text(manifest, "x4-success-token");
    submit.on = Some("target".to_owned());
    submit.drain = true;
    let answer = bounded("x4 successful submit", ops.submit(&submit))
        .await
        .expect("x4 successful submit");
    let Gated::Completed(SubmitAnswer::Placed(placed)) = answer else {
        panic!("x4 successful submit did not place jobs: {answer:?}");
    };
    assert!(placed.ok, "x4 successful submit failed: {placed:?}");
    assert_eq!(placed.total, 1);
    assert!(placed.running.is_empty(), "{placed:?}");
    assert!(placed.unplaced.is_empty(), "{placed:?}");
    let job_id = placed
        .finished
        .first()
        .map(|job| job.job_id.clone())
        .expect("x4 finished job id");

    let jobs = bounded("x4 completed jobs", ops.jobs(true))
        .await
        .expect("x4 completed jobs");
    let row = jobs
        .rows
        .iter()
        .find(|row| row.id == job_id)
        .expect("x4 completed jobs row");
    assert_eq!(row.status, JobStatus::Exited(0), "{row:?}");
    let detail = bounded("x4 job detail", ops.job_detail(&job_id))
        .await
        .expect("x4 job detail");
    assert_eq!(detail.id, job_id);
    assert_eq!(detail.exit, Some(0), "{detail:?}");
    assert_eq!(detail.status, "exited:0", "{detail:?}");
    assert_eq!(
        detail.result_line.as_deref(),
        Some("result: x4-success"),
        "{detail:?}"
    );

    let stdout = bounded("x4 stdout log", ops.logs(&job_id, 0, false))
        .await
        .expect("x4 stdout log");
    assert!(stdout.text.contains("x4-success"), "{stdout:?}");
    assert!(stdout.text.contains("result: x4-success"), "{stdout:?}");
    assert_eq!(stdout.next_offset, stdout.text.len() as u64, "{stdout:?}");
    let stderr = bounded("x4 stderr log", ops.logs(&job_id, 0, true))
        .await
        .expect("x4 stderr log");
    assert!(stderr.text.contains("x4-stderr"), "{stderr:?}");
    assert_eq!(stderr.next_offset, stderr.text.len() as u64, "{stderr:?}");

    let value = x4_recording_value(&run_rows[0], &jobs, &detail, &stdout, &stderr, &command);
    let document = serde_json::to_string_pretty(&value).expect("serialize x4 recording");
    if std::env::var_os("SPACEDECK_LOCAL_SUCCESS_UPDATE").is_some() {
        let fixture = x4_fixture_path();
        std::fs::create_dir_all(fixture.parent().expect("fixture parent"))
            .expect("create fixture directory");
        std::fs::write(&fixture, format!("{document}\n")).expect("write x4 fixture");
    } else {
        success_recording::assert_stable_match(&document);
    }

    // include_str! is compile-time so the browser gets one immutable fixture.
    // The writer run validates native rows on the next ordinary fresh run.
    if std::env::var_os("SPACEDECK_LOCAL_SUCCESS_UPDATE").is_none() {
        let rows = success_recording::native_rows();
        assert!(
            rows.jobs.contains("x4-success"),
            "jobs rows:\n{}",
            rows.jobs
        );
        assert!(
            rows.detail.contains("result: x4-success"),
            "detail rows:\n{}",
            rows.detail
        );
        assert!(
            rows.logs.contains("x4-success"),
            "stdout rows:\n{}",
            rows.logs
        );
        assert!(
            rows.stderr.contains("x4-stderr"),
            "stderr rows:\n{}",
            rows.stderr
        );
    }
}

#[allow(clippy::too_many_lines)]
async fn exercise(
    ops: &HttpOps,
    watch: &Arc<Mutex<Option<WatchControlRequest>>>,
    paths: &StorePaths,
) {
    // Fleet/status, ping, free slots, host detail, and doctor all return
    // meaningful rows from the real target.
    let fleet = bounded("fleet", ops.fleet()).await.expect("fleet");
    let target = fleet
        .iter()
        .find(|sample| sample.host == "target")
        .expect("target fleet row");
    assert!(
        target.reachable,
        "target fleet row is unreachable: {target:?}"
    );

    let ping = bounded("ping", ops.ping("target")).await.expect("ping");
    assert!(
        ping.contains("target") && ping.contains("answered"),
        "{ping}"
    );
    let free = bounded("free slots", ops.free_slots())
        .await
        .expect("free slots");
    assert_eq!(free.get("target").map(|row| row.free), Some(1), "{free:?}");
    assert!(
        !bounded("host detail", ops.host_detail("target"))
            .await
            .expect("host detail")
            .is_empty()
    );
    let checks = bounded("doctor", ops.checks()).await.expect("doctor");
    assert!(
        checks
            .iter()
            .any(|check| check.name == "config" && check.verdict == "ok"),
        "doctor did not report a healthy config: {checks:?}"
    );

    // A direct run proves the remote TUI receives an actual folded result.
    let command = ["printf".to_owned(), "run-ok".to_owned()];
    let RunAnswer::Rows(rows) = bounded("run", ops.run("target", &command, None, &[]))
        .await
        .expect("run")
    else {
        panic!("run unexpectedly returned a confirmation plan");
    };
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].exit, Some(0), "{rows:?}");
    assert!(rows[0].output.contains("run-ok"), "{rows:?}");

    // A completed real job supplies detail and enough output for two bounded,
    // offset log reads. The default 64 KiB HTTP slice makes 70 KiB deliberate.
    let success_manifest = r#"
[manifest]
name = "x2-success"
on = "target"

[job]
command = ["python3", "-c", "import sys; sys.stdout.write('x'*70000); sys.stderr.write('success-stderr')"]
"#;
    let mut submit = SubmitRequest::text(success_manifest, "x2-success-token");
    submit.on = Some("target".to_owned());
    submit.drain = true;
    let answer = bounded("successful submit", ops.submit(&submit))
        .await
        .expect("successful submit");
    let Gated::Completed(SubmitAnswer::Placed(submitted)) = answer else {
        panic!("successful submit did not place jobs: {answer:?}");
    };
    assert!(submitted.ok, "successful submit failed: {submitted:?}");
    assert_eq!(submitted.total, 1);
    assert_eq!(submitted.running.len(), 0);
    assert_eq!(submitted.unplaced.len(), 0);
    let success_job = submitted
        .finished
        .first()
        .map(|job| job.job_id.clone())
        .expect("successful job id");

    let jobs = bounded("completed jobs", ops.jobs(true))
        .await
        .expect("jobs");
    let row = jobs
        .rows
        .iter()
        .find(|row| row.id == success_job)
        .expect("completed job row");
    assert_eq!(row.status, JobStatus::Exited(0), "{row:?}");
    let detail = bounded("job detail", ops.job_detail(&success_job))
        .await
        .expect("job detail");
    assert_eq!(detail.id, success_job);
    assert_eq!(detail.exit, Some(0), "{detail:?}");
    assert!(detail.status.contains("exited"), "{detail:?}");

    let first = bounded("first stdout log read", ops.logs(&success_job, 0, false))
        .await
        .expect("first stdout log read");
    assert!(!first.text.is_empty());
    assert!(first.next_offset > 0, "{first:?}");
    let second = bounded(
        "second stdout log read",
        ops.logs(&success_job, first.next_offset, false),
    )
    .await
    .expect("second stdout log read");
    assert!(!second.text.is_empty(), "{second:?}");
    assert!(second.next_offset > first.next_offset, "{second:?}");
    assert!(first.text.bytes().chain(second.text.bytes()).count() >= 70_000);
    let stderr = bounded("stderr log read", ops.logs(&success_job, 0, true))
        .await
        .expect("stderr log read");
    assert!(stderr.text.contains("success-stderr"), "{stderr:?}");

    // HttpOps carries the same exact plan/confirm rail for real rsync
    // profiles. The pull hook runs in the destination directory, so its
    // artifact proves verification ran after bytes arrived.
    let mut push_request = SyncRequest::new("push-local");
    push_request.on = Some("target".to_owned());
    push_request.plan_only = true;
    let Gated::Plan(push_plan) = bounded("HTTP sync push plan", ops.sync(&push_request))
        .await
        .expect("HTTP sync push plan")
    else {
        panic!("HTTP sync push plan did not return a plan");
    };
    assert!(push_plan.summary.contains("mkpath"), "{push_plan:?}");
    let mut push_confirm = push_plan.request;
    push_confirm.plan_only = false;
    push_confirm.plan_token = Some(push_plan.token);
    let Gated::Completed(pushed) = bounded("HTTP sync push", ops.sync(&push_confirm))
        .await
        .expect("HTTP sync push")
    else {
        panic!("HTTP sync push did not complete");
    };
    assert!(pushed.ok, "HTTP sync push failed: {pushed:?}");
    assert!(
        paths.target_data.join("pushed/payload.txt").is_file(),
        "HTTP sync push did not write target payload"
    );

    let mut pull_request = SyncRequest::new("pull-local");
    pull_request.on = Some("target".to_owned());
    pull_request.plan_only = true;
    let Gated::Plan(pull_plan) = bounded("HTTP sync pull plan", ops.sync(&pull_request))
        .await
        .expect("HTTP sync pull plan")
    else {
        panic!("HTTP sync pull plan did not return a plan");
    };
    let mut pull_confirm = pull_plan.request;
    pull_confirm.plan_only = false;
    pull_confirm.plan_token = Some(pull_plan.token);
    let Gated::Completed(pulled) = bounded("HTTP sync pull", ops.sync(&pull_confirm))
        .await
        .expect("HTTP sync pull")
    else {
        panic!("HTTP sync pull did not complete");
    };
    assert!(pulled.ok, "HTTP sync pull failed: {pulled:?}");
    assert_eq!(
        std::fs::read_to_string(paths.pull.join("target/payload.txt"))
            .expect("read HTTP sync pull payload"),
        "remote-sync-payload\n"
    );
    assert_eq!(
        std::fs::read_to_string(paths.pull.join("target/remote-sync-verify.txt"))
            .expect("read HTTP sync verify artifact"),
        "remote-sync-verified"
    );

    // HttpOps also owns the sync watch lifecycle. Keep its control request in
    // the shared cleanup slot until detached, so a panic cannot leave the
    // server-side watcher running before the gang watch starts.
    let sync_control_id = WatchControlId::new("x2-sync-watch-control").expect("sync control id");
    let sync_request = WatchStartRequest {
        control_id: sync_control_id.clone(),
        spec: WatchSpec::Sync(SyncWatchSpec {
            profile: "push-local".to_owned(),
            on: Some("target".to_owned()),
        }),
        plan_only: false,
        plan_token: None,
        snapshot: None,
    };
    let started = bounded("sync watch start", ops.watch_start(&sync_request))
        .await
        .expect("sync watch start");
    let WatchStartAnswer::Started(started) = started else {
        panic!("sync watch unexpectedly returned a plan");
    };
    let sync_control = WatchControlRequest::new(started.operation_id.clone(), sync_control_id)
        .expect("sync watch control request");
    *watch.lock().expect("watch cleanup state") = Some(sync_control.clone());
    assert_eq!(started.kind, spacedeck_tui::ops::WatchKind::Sync);
    assert!(!started.operation_id.is_empty());
    let status = wait_sync_watch_event(ops, &sync_control, "sync_completed").await;
    assert_eq!(status.operation_id, sync_control.operation_id);
    assert_eq!(status.kind, spacedeck_tui::ops::WatchKind::Sync);
    assert!(!status.lifecycle.is_terminal(), "{status:?}");
    let stopped = bounded("sync watch stop", ops.watch_stop(&sync_control))
        .await
        .expect("sync watch stop");
    assert_eq!(stopped.operation_id, sync_control.operation_id);
    assert!(
        stopped.detached
            || matches!(
                stopped.lifecycle,
                spacedeck_tui::ops::WatchLifecycle::Stopping
                    | spacedeck_tui::ops::WatchLifecycle::Cancelled
            ),
        "sync watch stop returned an unexpected lifecycle: {stopped:?}"
    );
    let status = wait_watch_terminal(ops, &sync_control).await;
    assert_eq!(
        status.lifecycle,
        spacedeck_tui::ops::WatchLifecycle::Cancelled
    );
    watch.lock().expect("watch cleanup state").take();

    // The design records one small deterministic success after the existing bounded
    // Payload, then uses the same facts for native rendering.
    exercise_x4_success(ops).await;

    // A real running matrix job occupies the only slot. Cancel it, resume the
    // stored incomplete queue, and cancel the newly placed member as well.
    let queue_manifest = r#"
[manifest]
name = "x2-queue"
on = "target"

[matrix]
item = ["one", "two"]

[job]
command = ["sleep", "8"]
"#;
    let mut queue_submit = SubmitRequest::text(queue_manifest, "x2-queue-token");
    queue_submit.on = Some("target".to_owned());
    let answer = bounded("queue submit", ops.submit(&queue_submit))
        .await
        .expect("queue submit");
    let Gated::Completed(SubmitAnswer::Placed(queued)) = answer else {
        panic!("queue submit did not return placement: {answer:?}");
    };
    assert!(queued.ok, "incomplete queue placement failed: {queued:?}");
    assert_eq!(queued.total, 2);
    assert_eq!(queued.running.len(), 1, "{queued:?}");
    assert!(queued.finished.is_empty(), "{queued:?}");
    assert!(queued.running.len() + queued.finished.len() < queued.total);
    let first_queue_job = queued.running[0].job_id.clone();
    cancel_and_verify(ops, &first_queue_job).await;

    let mut free_after_cancel = false;
    for _ in 0..40 {
        let free = bounded("free slot after cancel", ops.free_slots())
            .await
            .expect("free slot after cancel");
        if free.get("target").is_some_and(|row| row.free == 1) {
            free_after_cancel = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        free_after_cancel,
        "cancelled queue job did not release its slot"
    );

    let resumed = bounded(
        "resume incomplete queue",
        ops.resume(&ResumeRequest::new("x2-queue")),
    )
    .await
    .expect("resume incomplete queue");
    let Gated::Completed(ResumeAnswer::Placed(resumed)) = resumed else {
        panic!("resume did not place the remaining queue: {resumed:?}");
    };
    assert!(resumed.ok, "resume failed: {resumed:?}");
    assert_eq!(resumed.already_placed, 1, "{resumed:?}");
    assert_eq!(resumed.running.len(), 1, "{resumed:?}");
    assert!(resumed.unplaced.is_empty(), "{resumed:?}");
    let resumed_job = resumed.running[0].job_id.clone();
    cancel_and_verify(ops, &resumed_job).await;

    // A gang member is real target state for the watch snapshot. The watch
    // itself is caller-owned: a wrong control identity must fail, while the
    // original identity can read, stop, and observe terminal state.
    let gang_manifest = r#"
[manifest]
name = "x2-gang"
kind = "gang"
on = "target"
workers = 1
coord_port = 29991
on_worker_exit = "notify"

[job]
command = ["sleep", "8"]
"#;
    let mut gang_submit = SubmitRequest::text(gang_manifest, "x2-gang-token");
    gang_submit.on = Some("target".to_owned());
    let answer = bounded("gang submit", ops.submit(&gang_submit))
        .await
        .expect("gang submit");
    let Gated::Completed(SubmitAnswer::Placed(gang)) = answer else {
        panic!("gang submit did not place a gang: {answer:?}");
    };
    assert!(gang.ok, "gang submit failed: {gang:?}");
    assert_eq!(gang.total, 1);
    assert_eq!(gang.running.len(), 1, "{gang:?}");
    let gang_run_id = gang.run_id.clone().expect("coordinated gang run id");
    let gang_run_selector = spacedeck::run::RunId::parse(gang_run_id.clone())
        .expect("canonical coordinated gang run id");
    let gang_job = gang.running[0].job_id.clone();

    let control_id = WatchControlId::new("x2-gang-watch-control").expect("watch control id");
    let request = WatchStartRequest {
        control_id: control_id.clone(),
        spec: WatchSpec::Gang(GangWatchSpec {
            gang_id: "x2-gang".to_owned(),
            run_id: Some(gang_run_selector),
            on: "target".to_owned(),
            interval_secs: 1,
            grace_secs: 1,
        }),
        plan_only: false,
        plan_token: None,
        snapshot: None,
    };
    let started = bounded("gang watch start", ops.watch_start(&request))
        .await
        .expect("gang watch start");
    let WatchStartAnswer::Started(started) = started else {
        panic!("gang watch unexpectedly returned a plan");
    };
    let control = WatchControlRequest::new(started.operation_id.clone(), control_id)
        .expect("watch control request");
    if let Ok(mut slot) = watch.lock() {
        *slot = Some(control.clone());
    }
    assert_eq!(started.kind, spacedeck_tui::ops::WatchKind::Gang);
    assert!(!started.operation_id.is_empty());
    let snapshot = started.snapshot.as_ref().expect("gang watch snapshot");
    assert_eq!(snapshot.manifest_id, "x2-gang");
    assert_eq!(
        snapshot.run_id.as_ref().map(spacedeck::run::RunId::as_str),
        Some(gang_run_id.as_str()),
        "watch snapshot did not preserve the selected coordinated run"
    );
    assert_eq!(snapshot.members.len(), 1);
    assert_eq!(snapshot.members[0].job_id, gang_job);

    let wrong = WatchControlRequest::new(
        started.operation_id.clone(),
        WatchControlId::new("x2-gang-watch-wrong").expect("wrong control id"),
    )
    .expect("wrong control request");
    assert!(
        bounded("wrong watch status", ops.watch_status(&wrong))
            .await
            .is_err(),
        "wrong caller controlled the gang watch"
    );
    assert!(
        bounded("wrong watch stop", ops.watch_stop(&wrong))
            .await
            .is_err(),
        "wrong caller stopped the gang watch"
    );

    let status = bounded("gang watch status", ops.watch_status(&control))
        .await
        .expect("gang watch status");
    assert_eq!(status.operation_id, control.operation_id);
    assert_eq!(status.kind, spacedeck_tui::ops::WatchKind::Gang);
    assert!(!status.lifecycle.is_terminal());
    assert!(status.snapshot.is_some());
    stop_watch_and_verify(ops, &control).await;
    cancel_and_verify(ops, &gang_job).await;

    // Explicit stores are all below the test root and receive real writes.
    assert!(
        paths.bin.join("nvidia-smi.invoked").is_file(),
        "telemetry did not use the private vendor shim"
    );
    assert!(
        !paths.bin.join("ssh.invoked").exists(),
        "local fixture attempted SSH"
    );
    assert!(paths.plans.is_dir());
    assert!(paths.audit.is_file());
    assert!(paths.ledger.is_file());
    assert!(paths.usage.is_file());
    assert!(paths.telemetry.is_dir());
    assert!(
        std::fs::metadata(&paths.audit)
            .expect("audit metadata")
            .len()
            > 0
    );
    assert!(
        std::fs::metadata(&paths.ledger)
            .expect("ledger metadata")
            .len()
            > 0
    );
    assert!(
        std::fs::metadata(&paths.usage)
            .expect("usage metadata")
            .len()
            > 0
    );
    assert!(
        std::fs::read_dir(&paths.telemetry)
            .expect("telemetry directory")
            .next()
            .is_some(),
        "fleet did not write a telemetry ring sample"
    );
    let audit = std::fs::read_to_string(&paths.audit).expect("audit contents");
    for action in ["run", "submit", "job_cancel", "resume", "sync"] {
        assert!(
            audit.contains(&format!("\"action\":\"{action}\"")),
            "audit omitted {action}: {audit}"
        );
    }
}

async fn run_isolated_child() {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-x2-local-remote-env-{}-{stamp}",
        std::process::id()
    ));
    let home = root.join("home");
    let state = root.join("state");
    let config = root.join("config");
    let cache = root.join("cache");
    let tmp = root.join("tmp");
    let child_marker = root.join("child-result");
    for directory in [&home, &state, &config, &cache, &tmp] {
        std::fs::create_dir_all(directory).expect("create isolated child directory");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))
                .expect("restrict isolated child directory");
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("restrict isolated child root");
    }

    let mut command = tokio::process::Command::new(
        std::env::current_exe().expect("local remote TUI test executable"),
    );
    command
        .args([
            "--exact",
            "local_http_remote_tui_covers_successful_operations",
            "--nocapture",
        ])
        .env_clear();
    let path = std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into());
    let command = command
        .env("PATH", path)
        .env("SPACEDECK_LOCAL_REMOTE_CHILD", "1")
        .env("HOME", &home)
        .env("XDG_STATE_HOME", &state)
        .env("XDG_CONFIG_HOME", &config)
        .env("XDG_CACHE_HOME", &cache)
        .env("TMPDIR", &tmp);
    command.env("SPACEDECK_LOCAL_REMOTE_MARKER", &child_marker);
    command.envs(spacedeck_test_support::coverage_profile());
    if let Some(update) = std::env::var_os("SPACEDECK_LOCAL_SUCCESS_UPDATE") {
        command.env("SPACEDECK_LOCAL_SUCCESS_UPDATE", update);
    }
    let mut child = command
        .spawn()
        .expect("spawn isolated local remote TUI test");

    let status = match tokio::time::timeout(CHILD_TIMEOUT, child.wait()).await {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            let _ = child.start_kill();
            let _ = tokio::time::timeout(OP_TIMEOUT, child.wait()).await;
            panic!(
                "isolated local remote TUI child wait failed: {error}; root retained at {}",
                root.display()
            );
        }
        Err(error) => {
            let kill = child.start_kill();
            let reap = tokio::time::timeout(OP_TIMEOUT, child.wait()).await;
            panic!(
                "isolated local remote TUI child timed out after {CHILD_TIMEOUT:?}: {error}; kill={kill:?} reap={reap:?}; root retained at {}",
                root.display()
            );
        }
    };
    assert!(
        status.success(),
        "isolated local remote TUI child failed: status={status:?}; root retained at {}",
        root.display()
    );
    let child_result = std::fs::read_to_string(&child_marker)
        .expect("isolated local remote TUI child result marker");
    assert!(
        child_result == "assertions-passed\n" || child_result.starts_with("capability-skip: "),
        "isolated local remote TUI child reported no exercised result: {child_result:?}"
    );
    std::fs::remove_dir_all(&root).expect("remove isolated child root");
}

fn record_isolated_child_result(result: &str) {
    if let Some(marker) = std::env::var_os("SPACEDECK_LOCAL_REMOTE_MARKER") {
        std::fs::write(marker, result).expect("write isolated local remote TUI result marker");
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn local_http_remote_tui_covers_successful_operations() {
    if std::env::var_os("SPACEDECK_LOCAL_REMOTE_CHILD").is_none() {
        run_isolated_child().await;
        return;
    }

    let mut paths = StorePaths::new();
    let user = std::env::var("USER").unwrap_or_else(|_| "spacedeck-fixture".to_owned());
    let transport = Arc::new(HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        user,
    )));
    let initial_text = base_inventory(&paths);
    let (_, initial_inventory) = Inventory::from_toml(&initial_text).expect("initial inventory");
    let probe_host = initial_inventory
        .get("target")
        .cloned()
        .expect("probe host");
    let capabilities = match tokio::time::timeout(
        OP_TIMEOUT,
        capability::probe(transport.as_ref(), &probe_host),
    )
    .await
    {
        Ok(Ok(capabilities)) => capabilities,
        Ok(Err(error)) => panic!("local remote TUI capability probe failed: {error}"),
        Err(error) => {
            panic!("local remote TUI capability probe timed out after {OP_TIMEOUT:?}: {error}")
        }
    };
    let support = capabilities.job_support();
    if support != JobSupport::Supported {
        let reason = capabilities
            .job_unsupported_reason()
            .map(str::to_owned)
            .or_else(|| capabilities.warnings().into_iter().next())
            .unwrap_or_else(|| format!("job support is {support:?}"));
        eprintln!("skipping local remote TUI: target job capability {support:?}: {reason}");
        record_isolated_child_result("capability-skip: target job support unavailable\n");
        return;
    }
    let Some(machine_id) = capabilities.machine_id.clone() else {
        eprintln!("skipping local remote TUI: target has no machine id");
        record_isolated_child_result("capability-skip: target machine id unavailable\n");
        return;
    };
    if capabilities.boot_id.is_none() {
        eprintln!("skipping local remote TUI: target has no boot id");
        record_isolated_child_result("capability-skip: target boot id unavailable\n");
        return;
    }
    if capabilities.base64_decode_flag.is_none() {
        eprintln!("skipping local remote TUI: target has no base64 decoder");
        record_isolated_child_result("capability-skip: target base64 decoder unavailable\n");
        return;
    }

    let config_text = format!(
        "{initial_text}\n[token_authority]\nlocator = \"target\"\nmachine_id = \"{machine_id}\"\nnamespace = \"x2-local\"\n"
    );
    let (config, inventory) = Inventory::from_toml(&config_text).expect("test inventory");
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::clone(&transport) as Arc<dyn Transport>,
        PlanStore::at(paths.plans.clone()),
        Some(AuditLog::at(paths.audit.clone())),
        Some(UsageCounter::at(paths.usage.clone())),
        Some(Ring::at(paths.telemetry.clone(), 4)),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind local HTTP listener");
    let address = listener.local_addr().expect("local HTTP address");
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let mut server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let ops = HttpOps::new(&format!("http://{address}"), TOKEN)
        .expect("HTTP operations")
        .with_request_timeout(HTTP_REQUEST_TIMEOUT)
        .expect("HTTP request timeout");
    let watch = Arc::new(Mutex::new(None));

    let outcome = tokio::time::timeout(
        EXERCISE_TIMEOUT,
        AssertUnwindSafe(exercise(&ops, &watch, &paths)).catch_unwind(),
    )
    .await;
    let cleanup_result = cleanup(&ops, &watch).await;
    server.abort();
    let server_result = tokio::time::timeout(OP_TIMEOUT, &mut server).await;
    let server_failure = match server_result {
        Ok(Ok(())) => None,
        Ok(Err(error)) if error.is_cancelled() => None,
        Ok(Err(error)) => Some(format!("HTTP listener task failed: {error}")),
        Err(error) => Some(format!("HTTP listener shutdown timed out: {error}")),
    };
    paths.cleanup_verified = cleanup_result.is_ok() && server_failure.is_none();

    match outcome {
        Ok(Ok(())) => {
            if let Err(error) = cleanup_result {
                panic!("local remote TUI cleanup failed: {error}");
            }
            if let Some(error) = server_failure {
                panic!("local remote TUI server cleanup failed: {error}");
            }
            record_isolated_child_result("assertions-passed\n");
        }
        Ok(Err(payload)) => {
            if let Err(error) = cleanup_result {
                eprintln!("local remote TUI cleanup after exercise failure: {error}");
            }
            if let Some(error) = server_failure {
                eprintln!("local remote TUI server cleanup after exercise failure: {error}");
            }
            std::panic::resume_unwind(payload);
        }
        Err(elapsed) => {
            if let Err(error) = cleanup_result {
                eprintln!("local remote TUI cleanup after exercise timeout: {error}");
            }
            if let Some(error) = server_failure {
                eprintln!("local remote TUI server cleanup after exercise timeout: {error}");
            }
            panic!("local remote TUI exercise timed out: {elapsed}");
        }
    }
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn write_executable(path: &std::path::Path, text: &str) {
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = std::path::PathBuf::from(staging);
    std::fs::write(&staging, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = std::process::Command::new("/usr/bin/install")
        .args(["-m", "700"])
        .arg(&staging)
        .arg(path)
        .output()
        .unwrap_or_else(|error| panic!("install {}: {error}", path.display()));
    assert!(
        installed.status.success(),
        "install {}: {}",
        path.display(),
        String::from_utf8_lossy(&installed.stderr)
    );
    std::fs::remove_file(&staging)
        .unwrap_or_else(|error| panic!("remove {}: {error}", staging.display()));
}
