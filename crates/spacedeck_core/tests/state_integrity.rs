//! Cross-process state locking, publication and migration regressions.

#![cfg(feature = "system")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{BufRead as _, BufReader, Write as _};
use std::process::{Command, Stdio};
use std::time::Instant;

#[cfg(target_os = "linux")]
use std::os::unix::process::ExitStatusExt as _;

use spacedeck_core::audit::{AuditEntry, AuditLog, Face, MAX_AUDIT_RESULTS};
use spacedeck_core::ledger::{Ledger, LedgerEntry};
use spacedeck_core::ring::{Point, Ring};
use spacedeck_core::statedir::{MAX_STATE_READ_BYTES, StateLock, StateReadBudgetExceeded};
use spacedeck_core::telemetry::HostSample;
use spacedeck_core::usage::UsageCounter;
use spacedeck_core::{audit, contract, ring, statedir};
use spacedeck_test_support::ScratchDir;
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufWriter, ErrorKind};
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::process::Child;
#[cfg(target_os = "linux")]
use std::process::ExitStatus;
#[cfg(target_os = "linux")]
use std::process::Output;
use std::time::Duration;
use std::{env, fs, io, process, thread};

fn scratch(name: &str) -> PathBuf {
    spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-state-integrity-{name}-{}",
        process::id()
    ))
}

fn clean(path: &Path) {
    let _ = fs::remove_dir_all(path);
}

#[cfg(target_os = "linux")]
fn fault_injection_available() -> bool {
    Command::new("strace")
        .arg("-V")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

#[cfg(target_os = "linux")]
fn python_available() -> bool {
    Command::new("python3")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

/// The syscalls `std::fs::rename` can reach, as an strace injection set.
///
/// glibc's `rename()` issues `rename` on `x86_64` but `renameat` on aarch64,
/// which has no `rename` syscall; strace accepts the name there and never
/// matches it, so an injection on `rename` alone left the worker's rename
/// unfaulted on aarch64. `renameat2` covers a libc that prefers it.
#[cfg(target_os = "linux")]
const RENAME_SYSCALLS: &str = "rename,renameat,renameat2";

#[cfg(target_os = "linux")]
fn run_fault_worker(path: &Path, injection: &str) -> Output {
    Command::new("strace")
        .args([
            "-f",
            "-qq",
            "-o",
            "/dev/null",
            "-e",
            &format!("inject={injection}"),
        ])
        .arg(env::current_exe().unwrap())
        .args(["--exact", "atomic_replace_fault_worker", "--nocapture"])
        .env("SPACEDECK_ATOMIC_REPLACE_FAULT_PATH", path)
        .stderr(Stdio::null())
        .output()
        .unwrap()
}

#[cfg(target_os = "linux")]
fn assert_fault_worker_marker(output: &Output, marker: &str) {
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(marker),
        "fault worker did not report {marker}: stdout={:?}, stderr={:?}",
        output.stdout,
        output.stderr
    );
}

#[cfg(target_os = "linux")]
fn wait_for_file(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "worker did not create {}",
            path.display()
        );
        thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(target_os = "linux")]
struct ProcessGuard {
    child: Child,
}

#[cfg(target_os = "linux")]
impl ProcessGuard {
    fn new(child: Child) -> Self {
        Self { child }
    }

    fn id(&self) -> u32 {
        self.child.id()
    }

    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.child.try_wait()
    }

    fn wait(&mut self) -> io::Result<ExitStatus> {
        self.child.wait()
    }

    fn stop(&mut self) -> io::Result<ExitStatus> {
        if self.child.try_wait()?.is_none() {
            let _ = self.child.kill();
        }
        self.child.wait()
    }
}

#[cfg(target_os = "linux")]
impl Drop for ProcessGuard {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}

#[cfg(target_os = "linux")]
fn spawn_paused_fault_worker(path: &Path) -> (ProcessGuard, PathBuf, PathBuf, PathBuf) {
    let dir = path.parent().unwrap();
    let ready = dir.join("fault-worker.ready");
    let go = dir.join("fault-worker.go");
    let done = dir.join("fault-worker.done");
    let release = dir.join("fault-worker.release");
    let child = Command::new("python3")
        .args([
            "-c",
            "import ctypes, os, sys; libc = ctypes.CDLL(None); rc = libc.prctl(0x59616d61, ctypes.c_ulong(-1).value, 0, 0, 0); assert rc == 0; os.execv(sys.argv[1], [sys.argv[1], '--exact', 'paused_atomic_replace_fault_worker'])",
            env::current_exe().unwrap().to_str().unwrap(),
        ])
        .env("SPACEDECK_ATOMIC_REPLACE_FAULT_PATH", path)
        .env("SPACEDECK_ATOMIC_REPLACE_FAULT_READY", &ready)
        .env("SPACEDECK_ATOMIC_REPLACE_FAULT_GO", &go)
        .env("SPACEDECK_ATOMIC_REPLACE_FAULT_DONE", &done)
        .env("SPACEDECK_ATOMIC_REPLACE_FAULT_RELEASE", &release)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map(ProcessGuard::new)
        .unwrap();
    wait_for_file(&ready);
    (child, go, done, release)
}

#[cfg(target_os = "linux")]
fn attach_write_fault(child: &ProcessGuard, trace: &Path, stderr: &Path) -> ProcessGuard {
    let stderr = File::create(stderr).unwrap();
    Command::new("strace")
        .args([
            "-f",
            "-o",
            trace.to_str().unwrap(),
            "-e",
            "trace=write",
            "-e",
            "inject=write:error=ENOSPC:when=1",
            "-p",
            &child.id().to_string(),
        ])
        .stdout(Stdio::null())
        .stderr(stderr)
        .spawn()
        .map(ProcessGuard::new)
        .unwrap()
}

#[cfg(target_os = "linux")]
fn wait_for_tracer_attach(tracer: &mut ProcessGuard, stderr: &Path) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = tracer.try_wait().unwrap() {
            let message = fs::read_to_string(stderr).unwrap_or_default();
            panic!("strace exited before attaching ({status}); stderr: {message}");
        }
        let message = fs::read_to_string(stderr).unwrap_or_default();
        if message.contains("attached") {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "strace did not report attachment; stderr: {message}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn sample(host: &str) -> HostSample {
    HostSample {
        host: host.to_owned(),
        reachable: true,
        ..HostSample::default()
    }
}

fn ledger_entry(index: usize, at_unix_ms: u64) -> LedgerEntry {
    LedgerEntry {
        schema: contract::SCHEMA.to_owned(),
        at_unix_ms,
        at: audit::rfc3339_utc(at_unix_ms / 1000),
        actor: "state-integrity".to_owned(),
        from: "scratch".to_owned(),
        manifest: None,
        job_id: format!("job-{index}"),
        host: "host1".to_owned(),
        tag: None,
        status: "exited(0)".to_owned(),
        slots: 1,
        wall_s: 1,
        slot_hours: 1.0 / 3600.0,
    }
}

#[test]
fn a_lock_is_a_persistent_sibling_and_a_second_process_gets_a_bounded_error() {
    let dir = scratch("lock");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let data = dir.join("audit.jsonl");
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "lock_holder", "--nocapture"])
        .env("SPACEDECK_STATE_LOCK_HOLDER", &data)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    loop {
        line.clear();
        assert!(output.read_line(&mut line).unwrap() > 0, "lock holder died");
        if line.trim() == "READY" {
            break;
        }
    }

    let started = Instant::now();
    let error = StateLock::acquire(&data).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::WouldBlock);
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(statedir::lock_path(&data), dir.join("audit.jsonl.lock"));
    assert!(statedir::lock_path(&data).is_file());

    let mut input = child.stdin.take().unwrap();
    input.write_all(b"release\n").unwrap();
    drop(input);
    assert!(child.wait().unwrap().success());
    clean(&dir);
}

#[test]
fn append_and_prune_from_two_processes_keep_every_acknowledged_record() {
    let dir = scratch("audit-race");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("audit.jsonl");
    let log = AuditLog::at(&path);
    let now = ring::now_unix_ms();
    for n in 0..256 {
        let mut entry = AuditEntry::new(Face::Cli, "old").argv([n.to_string()]);
        entry.at_unix_ms = 0;
        log.append(&entry).unwrap();
    }

    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "audit_append_worker", "--nocapture"])
        .env("SPACEDECK_AUDIT_APPEND_PATH", &path)
        .env("SPACEDECK_AUDIT_APPEND_COUNT", "128")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    while child.try_wait().unwrap().is_none() {
        match log.prune(86_400_000, now, false) {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                thread::yield_now();
            }
            Err(error) => panic!("unexpected concurrent prune error: {error}"),
        }
    }
    assert!(child.wait().unwrap().success());
    let read = log.read_counted(MAX_AUDIT_RESULTS, &|_| true).unwrap();
    assert_eq!(read.skipped, 0, "a rewrite left a torn audit line");
    assert_eq!(read.entries.len(), 128, "a concurrent append was lost");
    clean(&dir);
}

#[test]
fn ring_host_names_are_reversible_and_never_alias() {
    let dir = scratch("ring-names");
    clean(&dir);
    let ring = Ring::at(&dir, 4);
    let a = HostSample {
        host: "a/b".to_owned(),
        reachable: true,
        ..HostSample::default()
    };
    let b = HostSample {
        host: "a_b".to_owned(),
        reachable: true,
        ..HostSample::default()
    };
    ring.record_at(&a, 1).unwrap();
    ring.record_at(&b, 2).unwrap();
    assert_eq!(ring.read("a/b").len(), 1);
    assert_eq!(ring.read("a_b").len(), 1);
    assert_ne!(ring.read("a/b")[0].at, ring.read("a_b")[0].at);
    let files: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
        .collect();
    assert_eq!(files.len(), 2);
    clean(&dir);
}

#[test]
fn long_unicode_host_uses_a_bounded_name_and_exact_identity_sidecar() {
    let dir = scratch("ring-long-host");
    clean(&dir);
    let ring = Ring::at(&dir, 4);
    let host = format!("{}.example.invalid", "α".repeat(70));
    assert!(host.len() > 119);
    let sample = HostSample {
        host: host.clone(),
        reachable: true,
        ..HostSample::default()
    };

    ring.record_at(&sample, 9).unwrap();
    assert_eq!(ring.read_report(&host).unwrap().points.len(), 1);

    let mut data_files = 0;
    let mut identity_files = 0;
    for entry in fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy();
        if path.extension().is_some_and(|ext| ext == "jsonl") {
            data_files += 1;
            assert!(name.len() <= 255, "ring name exceeds NAME_MAX: {name}");
        } else if path.extension().is_some_and(|ext| ext == "identity") {
            identity_files += 1;
            assert_eq!(fs::read_to_string(path).unwrap(), host);
        }
    }
    assert_eq!(data_files, 1);
    assert_eq!(identity_files, 1);
    clean(&dir);
}

#[test]
fn existing_v1_ring_data_stays_readable_and_appendable() {
    let dir = scratch("ring-v1-compat");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let host = "old-format.example";
    let encoded: String = host
        .as_bytes()
        .iter()
        .flat_map(|byte| {
            [
                b"0123456789abcdef"[usize::from(byte >> 4)],
                b"0123456789abcdef"[usize::from(byte & 0x0f)],
            ]
        })
        .map(char::from)
        .collect();
    let path = dir.join(format!("host-v1~{encoded}.jsonl"));
    let old = Point {
        at: 3,
        reachable: true,
        load: None,
        mem_pct: None,
        gpus: Vec::new(),
        gpu_procs: 0,
        gpu_procs_unknown: false,
        sampled_by: None,
        processes: None,
    };
    fs::write(&path, format!("{}\n", serde_json::to_string(&old).unwrap())).unwrap();

    let ring = Ring::at(&dir, 4);
    assert_eq!(ring.read_report(host).unwrap().points[0].at, 3);
    let sample = HostSample {
        host: host.to_owned(),
        reachable: true,
        ..HostSample::default()
    };
    ring.record_at(&sample, 4).unwrap();
    let points = ring.read_report(host).unwrap().points;
    assert_eq!(points.len(), 2);
    assert!(fs::read_dir(&dir).unwrap().all(|entry| {
        let path = entry.unwrap().path();
        !(path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("host-v2~")
            && (path.extension().is_some_and(|ext| ext == "jsonl")
                || path.extension().is_some_and(|ext| ext == "identity")))
    }));
    clean(&dir);
}

#[test]
fn ring_refuses_a_mismatched_identity_sidecar() {
    let dir = scratch("ring-identity");
    clean(&dir);
    let ring = Ring::at(&dir, 4);
    let host = "identity.example";
    let sample = HostSample {
        host: host.to_owned(),
        reachable: true,
        ..HostSample::default()
    };
    ring.record_at(&sample, 11).unwrap();
    let identity = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "identity"))
        .unwrap();
    fs::write(&identity, b"other.example").unwrap();

    let error = ring.read_report(host).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    let error = ring.record_at(&sample, 12).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(ring.diagnostics().unwrap().skipped, 1);
    clean(&dir);
}

#[test]
fn an_interrupted_ring_publication_is_reported_as_an_orphan_identity() {
    let dir = scratch("ring-orphan");
    clean(&dir);
    let ring = Ring::at(&dir, 4);
    ring.record_at(&sample("orphan.example"), 11).unwrap();
    let current = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
        .unwrap();
    fs::remove_file(current).unwrap();

    let diagnostics = ring.diagnostics().unwrap();
    assert_eq!(diagnostics.files, 0);
    assert_eq!(diagnostics.samples, 0);
    assert_eq!(diagnostics.skipped, 1);
    clean(&dir);
}

#[test]
fn legacy_ring_data_requires_an_explicit_owner_and_keeps_collision_evidence() {
    let dir = scratch("ring-legacy");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let legacy = dir.join("a_b.jsonl");
    let point = Point {
        at: 7,
        reachable: true,
        load: None,
        mem_pct: None,
        gpus: Vec::new(),
        gpu_procs: 0,
        gpu_procs_unknown: false,
        sampled_by: None,
        processes: None,
    };
    fs::write(
        &legacy,
        format!("{}\n", serde_json::to_string(&point).unwrap()),
    )
    .unwrap();
    let ring = Ring::at(&dir, 4);
    assert_eq!(
        ring.read_report("a/b").unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(ring.diagnostics().unwrap().skipped, 1);
    ring.migrate_legacy("a/b").unwrap();
    assert_eq!(ring.read("a/b").len(), 1);
    let conflict = ring.migrate_legacy("a_b").unwrap_err();
    assert_eq!(conflict.kind(), ErrorKind::InvalidData);
    assert!(legacy.is_file(), "migration deleted evidence");
    clean(&dir);
}

#[test]
fn legacy_migration_preserves_a_current_ring_and_rejects_a_changed_identity() {
    let dir = ScratchDir::new("ring-existing-migration");
    let ring = Ring::at(dir.path(), 4);
    let host = "retained";
    let sample = sample(host);
    ring.record_at(&sample, 11).unwrap();
    let legacy = dir.join("retained.jsonl");
    let point = Point::of(&sample, 7);
    fs::write(
        &legacy,
        format!("{}\n", serde_json::to_string(&point).unwrap()),
    )
    .unwrap();
    let identity = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "identity"))
        .unwrap();

    ring.migrate_legacy(host).unwrap();
    let points = ring.read_report(host).unwrap().points;
    assert_eq!(
        points.iter().map(|point| point.at).collect::<Vec<_>>(),
        [11]
    );

    fs::write(&identity, b"some-other-host").unwrap();
    let error = ring.migrate_legacy(host).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert!(
        error
            .to_string()
            .contains("names host \"some-other-host\", not \"retained\"")
    );
    assert_eq!(fs::read(&identity).unwrap(), b"some-other-host");
}

#[test]
fn an_owned_legacy_file_does_not_block_a_v1_writer_after_migration() {
    let dir = scratch("ring-legacy-v1");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let host = "a/b";
    let legacy = dir.join("a_b.jsonl");
    let v1 = dir.join("host-v1~612f62.jsonl");
    let point = Point {
        at: 7,
        reachable: true,
        load: None,
        mem_pct: None,
        gpus: Vec::new(),
        gpu_procs: 0,
        gpu_procs_unknown: false,
        sampled_by: None,
        processes: None,
    };
    let old_v1 = Point {
        at: 6,
        ..point.clone()
    };
    fs::write(
        &legacy,
        format!("{}\n", serde_json::to_string(&point).unwrap()),
    )
    .unwrap();
    fs::write(
        &v1,
        format!("{}\n", serde_json::to_string(&old_v1).unwrap()),
    )
    .unwrap();

    let ring = Ring::at(&dir, 4);
    ring.migrate_legacy(host).unwrap();
    ring.migrate_legacy(host).unwrap();
    ring.record_at(&sample(host), 8).unwrap();
    let points = ring.read_report(host).unwrap().points;
    assert_eq!(
        points.iter().map(|point| point.at).collect::<Vec<_>>(),
        [6, 7, 8]
    );
    clean(&dir);
}

#[test]
fn a_v1_writer_refuses_an_unowned_or_foreign_legacy_file_beside_it() {
    let dir = ScratchDir::new("ring-legacy-v1-owner");
    let host = "a/b";
    let legacy = dir.join("a_b.jsonl");
    let owner = dir.join("a_b.jsonl.owner");
    let v1 = dir.join("host-v1~612f62.jsonl");
    let old_v1 = Point::of(&sample(host), 6);
    let line = format!("{}\n", serde_json::to_string(&old_v1).unwrap());
    fs::write(&legacy, &line).unwrap();
    fs::write(&v1, &line).unwrap();
    let ring = Ring::at(dir.path(), 4);

    let unowned = ring.record_at(&sample(host), 8).unwrap_err();
    assert_eq!(unowned.kind(), ErrorKind::InvalidData);
    assert!(
        unowned.to_string().ends_with(
            "a_b.jsonl has no verifiable host identity; migrate it before reading or recording"
        ),
        "{unowned}"
    );

    fs::write(&owner, b"a_b").unwrap();
    let foreign = ring.record_at(&sample(host), 8).unwrap_err();
    assert_eq!(foreign.kind(), ErrorKind::InvalidData);
    assert!(
        foreign
            .to_string()
            .ends_with("a_b.jsonl is already assigned to host \"a_b\", not \"a/b\""),
        "{foreign}"
    );
    assert_eq!(
        fs::read_to_string(&v1).unwrap(),
        line,
        "a refused append wrote"
    );

    fs::write(&owner, host).unwrap();
    ring.record_at(&sample(host), 8).unwrap();
    let points = ring.read_report(host).unwrap().points;
    assert_eq!(
        points.iter().map(|point| point.at).collect::<Vec<_>>(),
        [6, 8]
    );
}

#[test]
fn private_publication_is_atomic_and_does_not_clobber_a_creator() {
    let dir = scratch("noclobber");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("first.json");
    statedir::publish_private_noclobber(&path, b"winner").unwrap();
    let error = statedir::publish_private_noclobber(&path, b"loser").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::AlreadyExists);
    assert_eq!(fs::read(&path).unwrap(), b"winner");
    let names: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(names.len(), 1, "owned temp file leaked: {names:?}");
    clean(&dir);
}

#[test]
fn private_publication_handles_a_basename_path() {
    let dir = scratch("relative");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "relative_publication_worker", "--nocapture"])
        .env("SPACEDECK_RELATIVE_PUBLICATION", "1")
        .current_dir(&dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert!(child.success());
    assert_eq!(fs::read(dir.join("relative.json")).unwrap(), b"relative");
    clean(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn injected_file_sync_failure_preserves_the_previous_atomic_value() {
    if !fault_injection_available() {
        eprintln!("SKIPPED: strace is unavailable");
        return;
    }
    let dir = scratch("fault-file-sync");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("state");
    statedir::replace_atomically(&path, b"old", None).unwrap();

    let child = run_fault_worker(&path, "fsync:error=EIO:when=1");
    assert!(child.status.success(), "fault worker failed: {child:?}");
    assert_fault_worker_marker(&child, "STATE_FAULT_WORKER_ASSERTIONS_PASSED");
    assert_eq!(fs::read(&path).unwrap(), b"old");
    assert_no_owned_temps(&dir);
    clean(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn injected_directory_sync_failure_reports_indeterminate_publication() {
    if !fault_injection_available() {
        eprintln!("SKIPPED: strace is unavailable");
        return;
    }
    let dir = scratch("fault-directory-sync");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("state");
    statedir::replace_atomically(&path, b"old", None).unwrap();

    let child = run_fault_worker(&path, "fsync:error=EIO:when=2");
    assert!(child.status.success(), "fault worker failed: {child:?}");
    assert_fault_worker_marker(&child, "STATE_FAULT_WORKER_ASSERTIONS_PASSED");
    // The rename happened before the directory sync. The caller receives an
    // error and must reconcile, while the complete new value is visible.
    assert_eq!(fs::read(&path).unwrap(), b"new");
    assert_no_owned_temps(&dir);
    clean(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn injected_rename_crash_keeps_the_previous_value_and_complete_temporary() {
    if !fault_injection_available() {
        eprintln!("SKIPPED: strace is unavailable");
        return;
    }
    let dir = scratch("fault-rename-crash");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("state");
    statedir::replace_atomically(&path, b"old", None).unwrap();

    let child = run_fault_worker(&path, &format!("{RENAME_SYSCALLS}:signal=SIGKILL:when=1"));
    assert_eq!(
        child.status.signal(),
        Some(9),
        "fault worker was not killed"
    );
    assert_fault_worker_marker(&child, "STATE_FAULT_WORKER_READY");
    assert_eq!(fs::read(&path).unwrap(), b"old");
    let leftovers: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|candidate| candidate.extension().is_some_and(|ext| ext == "tmp"))
        .collect();
    assert_eq!(leftovers.len(), 1, "crash lost the recoverable temporary");
    assert_eq!(fs::read(&leftovers[0]).unwrap(), b"new");
    clean(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn injected_post_rename_crash_leaves_the_new_value_without_a_temporary() {
    if !fault_injection_available() {
        eprintln!("SKIPPED: strace is unavailable");
        return;
    }
    let dir = scratch("fault-directory-crash");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("state");
    statedir::replace_atomically(&path, b"old", None).unwrap();

    let child = run_fault_worker(&path, "fsync:signal=SIGKILL:when=2");
    assert_eq!(
        child.status.signal(),
        Some(9),
        "fault worker was not killed"
    );
    assert_fault_worker_marker(&child, "STATE_FAULT_WORKER_READY");
    assert_eq!(fs::read(&path).unwrap(), b"new");
    assert_no_owned_temps(&dir);
    clean(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn injected_rename_failure_preserves_the_previous_atomic_value() {
    if !fault_injection_available() {
        eprintln!("SKIPPED: strace is unavailable");
        return;
    }
    let dir = scratch("fault-rename");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("state");
    statedir::replace_atomically(&path, b"old", None).unwrap();

    let child = run_fault_worker(&path, &format!("{RENAME_SYSCALLS}:error=EXDEV:when=1"));
    assert!(child.status.success(), "fault worker failed: {child:?}");
    assert_fault_worker_marker(&child, "STATE_FAULT_WORKER_ASSERTIONS_PASSED");
    assert_eq!(fs::read(&path).unwrap(), b"old");
    assert_no_owned_temps(&dir);
    clean(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn injected_write_failure_preserves_the_previous_atomic_value() {
    if !fault_injection_available() || !python_available() {
        eprintln!("SKIPPED: strace or python3 is unavailable");
        return;
    }
    let dir = scratch("fault-write");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("state");
    statedir::replace_atomically(&path, b"old", None).unwrap();

    let (mut child, go, done, release) = spawn_paused_fault_worker(&path);
    let trace = dir.join("fault-worker.trace");
    let tracer_stderr = dir.join("fault-worker.strace.stderr");
    let mut tracer = attach_write_fault(&child, &trace, &tracer_stderr);
    wait_for_tracer_attach(&mut tracer, &tracer_stderr);
    fs::write(&go, b"go").unwrap();
    wait_for_file(&done);
    assert_eq!(fs::read(&done).unwrap(), b"err");
    tracer.stop().unwrap();
    fs::write(&release, b"release").unwrap();
    assert!(child.wait().unwrap().success());
    assert!(
        fs::read_to_string(&trace).unwrap().contains("ENOSPC"),
        "strace did not inject the worker write"
    );
    fs::remove_file(trace).unwrap();
    fs::remove_file(tracer_stderr).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"old");
    assert_no_owned_temps(&dir);
    clean(&dir);
}

#[cfg(target_os = "linux")]
fn assert_no_owned_temps(dir: &Path) {
    let leftovers: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "owned temporary leaked: {leftovers:?}"
    );
}

#[test]
fn counted_reads_report_damage_instead_of_empty_success() {
    let dir = scratch("diagnostics");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("audit.jsonl");
    fs::write(&path, b"not-json\n").unwrap();
    let read = AuditLog::at(&path)
        .read_counted(MAX_AUDIT_RESULTS, &|_| true)
        .unwrap();
    assert_eq!(read.entries.len(), 0);
    assert_eq!(read.skipped, 1);
    clean(&dir);
}

#[test]
fn an_audit_page_counts_damage_older_than_the_retained_page() {
    let dir = scratch("diagnostics-page");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("audit.jsonl");
    let old = serde_json::to_string(&AuditEntry::new(Face::Cli, "old")).unwrap();
    let newest = serde_json::to_string(&AuditEntry::new(Face::Cli, "newest")).unwrap();
    fs::write(&path, format!("{old}\nnot-json\n{newest}\n")).unwrap();

    let read = AuditLog::at(&path).read_counted(1, &|_| true).unwrap();
    assert_eq!(read.entries.len(), 1);
    assert_eq!(read.entries[0].action, "newest");
    assert_eq!(read.skipped, 1);
    clean(&dir);
}

#[test]
fn a_writer_acquires_before_opening_the_data_file() {
    let dir = scratch("lock-before-open");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let data = dir.join("audit.jsonl");
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "lock_holder", "--nocapture"])
        .env("SPACEDECK_STATE_LOCK_HOLDER", &data)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    loop {
        line.clear();
        assert!(output.read_line(&mut line).unwrap() > 0, "lock holder died");
        if line.trim() == "READY" {
            break;
        }
    }

    let error = AuditLog::at(&data)
        .append(&AuditEntry::new(Face::Cli, "blocked"))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::WouldBlock);
    assert!(
        !data.exists(),
        "data opened while its sibling lock was held"
    );

    let mut input = child.stdin.take().unwrap();
    input.write_all(b"release\n").unwrap();
    drop(input);
    assert!(child.wait().unwrap().success());
    AuditLog::at(&data)
        .append(&AuditEntry::new(Face::Cli, "released"))
        .unwrap();
    clean(&dir);
}

#[test]
fn append_and_prune_from_two_processes_keep_every_ledger_record() {
    let dir = scratch("ledger-race");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("ledger.jsonl");
    let ledger = Ledger::at(&path);
    let now = ring::now_unix_ms();
    for n in 0..64 {
        ledger.append(&ledger_entry(n, 0)).unwrap();
    }

    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "ledger_append_worker", "--nocapture"])
        .env("SPACEDECK_LEDGER_APPEND_PATH", &path)
        .env("SPACEDECK_LEDGER_APPEND_COUNT", "128")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    while child.try_wait().unwrap().is_none() {
        match ledger.prune(86_400_000, now, false) {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                thread::yield_now();
            }
            Err(error) => panic!("unexpected concurrent prune error: {error}"),
        }
    }
    assert!(child.wait().unwrap().success());
    let read = ledger.read_counted(now, 365).unwrap();
    assert_eq!(read.skipped, 0, "a rewrite left a torn ledger line");
    assert_eq!(
        read.entries.len(),
        128,
        "a concurrent ledger append was lost"
    );
    let ids: BTreeSet<_> = read
        .entries
        .iter()
        .map(|entry| entry.job_id.clone())
        .collect();
    let expected: BTreeSet<_> = (0..128).map(|n| format!("new-job-{n}")).collect();
    assert_eq!(ids, expected);
    clean(&dir);
}

#[test]
fn append_and_compact_from_two_processes_keeps_a_whole_ring() {
    let dir = scratch("ring-race");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let host = "shared-host";
    let ring = Ring::at(&dir, 8);
    for n in 0..24 {
        ring.record_at(&sample(host), n).unwrap();
    }

    let mut children = Vec::new();
    for base in [1_000_u64, 2_000_u64] {
        children.push(
            Command::new(env::current_exe().unwrap())
                .args(["--exact", "ring_append_worker", "--nocapture"])
                .env("SPACEDECK_RING_APPEND_DIR", &dir)
                .env("SPACEDECK_RING_APPEND_HOST", host)
                .env("SPACEDECK_RING_APPEND_BASE", base.to_string())
                .env("SPACEDECK_RING_APPEND_COUNT", "40")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        );
    }
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }

    let read = ring.read_report(host).unwrap();
    assert_eq!(read.skipped, 0, "compaction left a damaged point line");
    assert_eq!(
        read.points.len(),
        8,
        "ring retention changed during the race"
    );
    let stamps: BTreeSet<_> = read.points.iter().map(|point| point.at).collect();
    assert_eq!(
        stamps.len(),
        read.points.len(),
        "a point was duplicated during compaction"
    );
    assert!(
        stamps
            .iter()
            .all(|at| (1_000..1_040).contains(at) || (2_000..2_040).contains(at))
    );
    assert!(fs::read_dir(&dir).unwrap().all(|entry| {
        entry
            .unwrap()
            .path()
            .extension()
            .is_none_or(|ext| ext != "tmp")
    }));
    clean(&dir);
}

#[test]
fn concurrent_no_clobber_creators_leave_one_complete_winner() {
    let dir = scratch("noclobber-race");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("plan.json");
    let mut children = Vec::new();
    for content in ["alpha", "beta"] {
        children.push(
            Command::new(env::current_exe().unwrap())
                .args(["--exact", "noclobber_worker", "--nocapture"])
                .env("SPACEDECK_NOCLOBBER_PATH", &path)
                .env("SPACEDECK_NOCLOBBER_CONTENT", content)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        );
    }
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }
    let winner = fs::read_to_string(&path).unwrap();
    assert!(winner == "alpha" || winner == "beta", "{winner:?}");
    let names: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(names.len(), 1, "a private temp file leaked: {names:?}");
    clean(&dir);
}

#[test]
fn prune_preserves_malformed_and_kept_line_bytes() {
    let dir = scratch("prune-bytes");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("audit.jsonl");
    let mut old = AuditEntry::new(Face::Cli, "old");
    old.at_unix_ms = 0;
    let mut current = AuditEntry::new(Face::Cli, "current");
    current.at_unix_ms = 1_000;
    let old_line = serde_json::to_string(&old).unwrap();
    let current_line = serde_json::to_string(&current).unwrap();
    let before = format!("{old_line}\r\nnot-json\r\n{current_line}");
    fs::write(&path, &before).unwrap();

    let report = AuditLog::at(&path).prune(1, 1_000, false).unwrap();
    assert_eq!(report.removed, 1);
    assert_eq!(report.kept, 2);
    assert_eq!(report.unreadable, 1);
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "not-json\r\n".to_owned() + &current_line
    );
    clean(&dir);
}

/// A trail past the read budget refuses every reader, and `history --prune`
/// is the documented way back: it streams rather than reading the file whole,
/// so it can bring the trail under the budget, keeping the current records
/// byte for byte and leaving no temporary behind. A dry run writes nothing.
#[test]
fn prune_brings_a_trail_over_the_read_budget_back_under_it() {
    use std::io::Write as _;

    let dir = scratch("prune-oversized");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("audit.jsonl");
    let mut old = AuditEntry::new(Face::Cli, "old");
    old.at_unix_ms = 0;
    let old_line = serde_json::to_string(&old).unwrap() + "\n";
    let mut current = AuditEntry::new(Face::Cli, "current");
    current.at_unix_ms = 1_000;
    let current_line = serde_json::to_string(&current).unwrap() + "\n";
    let old_count = usize::try_from(MAX_STATE_READ_BYTES).unwrap() / old_line.len() + 1;
    {
        let mut file = BufWriter::new(File::create(&path).unwrap());
        for _ in 0..old_count {
            file.write_all(old_line.as_bytes()).unwrap();
        }
        file.write_all(b"not-json\n").unwrap();
        file.write_all(current_line.as_bytes()).unwrap();
    }
    let size = fs::metadata(&path).unwrap().len();
    assert!(size > MAX_STATE_READ_BYTES);
    let log = AuditLog::at(&path);
    let error = log.read_counted(MAX_AUDIT_RESULTS, &|_| true).unwrap_err();
    assert!(statedir::is_read_budget_error(&error), "{error}");

    let preview = log.prune(1, 1_000, true).unwrap();
    assert_eq!(preview.removed, old_count);
    assert_eq!(preview.kept, 2);
    assert_eq!(preview.unreadable, 1);
    assert_eq!(preview.bytes_before, size);
    assert_eq!(fs::metadata(&path).unwrap().len(), size, "a dry run wrote");

    let report = log.prune(1, 1_000, false).unwrap();
    assert_eq!(report, preview);
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        "not-json\n".to_owned() + &current_line
    );
    let read = log.read_counted(MAX_AUDIT_RESULTS, &|_| true).unwrap();
    assert_eq!(read.entries.len(), 1);
    assert_eq!(read.skipped, 1);
    let mut names: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(
        names,
        ["audit.jsonl", "audit.jsonl.lock"],
        "a temporary leaked"
    );
    clean(&dir);
}

#[test]
fn missing_io_and_corrupt_state_are_distinct_for_each_local_store() {
    let dir = scratch("diagnostic-classes");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();

    let audit_path = dir.join("audit.jsonl");
    let audit = AuditLog::at(&audit_path);
    assert!(
        audit
            .read_counted(MAX_AUDIT_RESULTS, &|_| true)
            .unwrap()
            .entries
            .is_empty()
    );
    fs::write(&audit_path, b"not-json\n{\"schema\":\"old\"}\n").unwrap();
    assert_eq!(
        audit
            .read_counted(MAX_AUDIT_RESULTS, &|_| true)
            .unwrap()
            .skipped,
        2
    );
    fs::remove_file(&audit_path).unwrap();
    fs::create_dir(&audit_path).unwrap();
    assert_eq!(
        audit
            .read_counted(MAX_AUDIT_RESULTS, &|_| true)
            .unwrap_err()
            .kind(),
        ErrorKind::IsADirectory
    );

    let ledger_path = dir.join("ledger.jsonl");
    let ledger = Ledger::at(&ledger_path);
    assert!(ledger.read_counted(1, 1).unwrap().entries.is_empty());
    fs::write(&ledger_path, b"not-json\n{\"schema\":\"old\"}\n").unwrap();
    assert_eq!(ledger.read_counted(1, 1).unwrap().skipped, 2);
    fs::remove_file(&ledger_path).unwrap();
    fs::create_dir(&ledger_path).unwrap();
    assert_eq!(
        ledger.read_counted(1, 1).unwrap_err().kind(),
        ErrorKind::IsADirectory
    );

    let usage_path = dir.join("usage.tsv");
    let usage = UsageCounter::at(&usage_path);
    assert_eq!(usage.tally_at_result(1, 1).unwrap().total, 0);
    fs::write(&usage_path, b"bad\n1970-01-01\tcli\trun\n").unwrap();
    assert_eq!(usage.tally_at_result(1, 1).unwrap().skipped, 1);
    fs::remove_file(&usage_path).unwrap();
    fs::create_dir(&usage_path).unwrap();
    assert_eq!(
        usage.tally_at_result(1, 1).unwrap_err().kind(),
        ErrorKind::IsADirectory
    );
    clean(&dir);
}

#[test]
fn read_budget_refusal_is_typed_and_invalid_utf8_is_corrupt() {
    let dir = scratch("read-budget");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("state");
    let file = File::create(&path).unwrap();
    file.set_len(MAX_STATE_READ_BYTES + 1).unwrap();
    let error = statedir::read_to_string_bounded(&path, MAX_STATE_READ_BYTES).unwrap_err();
    assert!(statedir::is_read_budget_error(&error));
    let budget = error
        .get_ref()
        .unwrap()
        .downcast_ref::<StateReadBudgetExceeded>()
        .unwrap();
    assert_eq!(budget.path(), path.as_path());
    assert_eq!(budget.limit(), MAX_STATE_READ_BYTES);
    assert_eq!(budget.observed(), MAX_STATE_READ_BYTES + 1);

    fs::write(&path, [0xff]).unwrap();
    let error = statedir::read_to_string_bounded(&path, 3).unwrap_err();
    assert!(!statedir::is_read_budget_error(&error));
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    clean(&dir);
}

#[cfg(unix)]
#[test]
fn bounded_state_reads_refuse_non_regular_files_before_opening_them() {
    let dir = scratch("read-fifo");
    clean(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("state");
    assert!(
        Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    let error = statedir::read_to_string_bounded(&path, MAX_STATE_READ_BYTES).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    let error = AuditLog::at(&path)
        .append(&AuditEntry::new(Face::Cli, "blocked"))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    clean(&dir);
}

#[test]
fn ring_retention_above_the_read_budget_is_refused() {
    let dir = scratch("ring-budget");
    clean(&dir);
    let ring = Ring::at(&dir, ring::MAX_RING_READ_POINTS + 1);
    let error = ring.read_report("too-large").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    let error = ring.record_at(&sample("too-large"), 1).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert!(!dir.exists(), "a refused ring created state");
    clean(&dir);
}

#[test]
fn audit_result_above_the_retained_page_is_refused() {
    let dir = scratch("audit-budget");
    clean(&dir);
    let path = dir.join("audit.jsonl");
    let error = AuditLog::at(&path)
        .read_counted(MAX_AUDIT_RESULTS + 1, &|_| true)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert!(!dir.exists(), "a refused audit read created state");
    clean(&dir);
}

#[test]
fn relative_publication_worker() {
    if env::var_os("SPACEDECK_RELATIVE_PUBLICATION").is_some() {
        statedir::publish_private_noclobber(Path::new("relative.json"), b"relative").unwrap();
    }
}

#[test]
fn lock_holder() {
    let Ok(path) = env::var("SPACEDECK_STATE_LOCK_HOLDER") else {
        return;
    };
    let _lock = StateLock::acquire(Path::new(&path)).unwrap();
    println!("READY");
    io::stdout().flush().unwrap();
    let mut input = String::new();
    io::stdin().read_line(&mut input).unwrap();
}

#[test]
fn audit_append_worker() {
    let Ok(path) = env::var("SPACEDECK_AUDIT_APPEND_PATH") else {
        return;
    };
    let count: usize = env::var("SPACEDECK_AUDIT_APPEND_COUNT")
        .unwrap()
        .parse()
        .unwrap();
    let log = AuditLog::at(path);
    for n in 0..count {
        log.append(&AuditEntry::new(Face::Mcp, format!("new-{n}")))
            .unwrap();
    }
}

#[test]
fn ledger_append_worker() {
    let Ok(path) = env::var("SPACEDECK_LEDGER_APPEND_PATH") else {
        return;
    };
    let count: usize = env::var("SPACEDECK_LEDGER_APPEND_COUNT")
        .unwrap()
        .parse()
        .unwrap();
    let ledger = Ledger::at(path);
    let now = ring::now_unix_ms();
    for n in 0..count {
        let mut entry = ledger_entry(n, now);
        entry.job_id = format!("new-job-{n}");
        ledger.append(&entry).unwrap();
    }
}

#[test]
fn ring_append_worker() {
    let Ok(dir) = env::var("SPACEDECK_RING_APPEND_DIR") else {
        return;
    };
    let host = env::var("SPACEDECK_RING_APPEND_HOST").unwrap();
    let base: u64 = env::var("SPACEDECK_RING_APPEND_BASE")
        .unwrap()
        .parse()
        .unwrap();
    let count: u64 = env::var("SPACEDECK_RING_APPEND_COUNT")
        .unwrap()
        .parse()
        .unwrap();
    let ring = Ring::at(dir, 8);
    for offset in 0..count {
        ring.record_at(&sample(&host), base + offset).unwrap();
    }
}

#[test]
fn noclobber_worker() {
    let Ok(path) = env::var("SPACEDECK_NOCLOBBER_PATH") else {
        return;
    };
    let content = env::var("SPACEDECK_NOCLOBBER_CONTENT").unwrap();
    match statedir::publish_private_noclobber(Path::new(&path), content.as_bytes()) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => panic!("unexpected no-clobber error: {error}"),
    }
}

#[test]
fn atomic_replace_fault_worker() {
    let Ok(path) = env::var("SPACEDECK_ATOMIC_REPLACE_FAULT_PATH") else {
        return;
    };
    println!("STATE_FAULT_WORKER_READY");
    io::stdout().flush().unwrap();
    let result = statedir::replace_atomically(Path::new(&path), b"new", None);
    assert!(result.is_err(), "fault injection did not reach publication");
    println!("STATE_FAULT_WORKER_ASSERTIONS_PASSED");
}

#[cfg(target_os = "linux")]
#[test]
fn paused_atomic_replace_fault_worker() {
    let Ok(path) = env::var("SPACEDECK_ATOMIC_REPLACE_FAULT_PATH") else {
        return;
    };
    let ready = env::var("SPACEDECK_ATOMIC_REPLACE_FAULT_READY").unwrap();
    let go = env::var("SPACEDECK_ATOMIC_REPLACE_FAULT_GO").unwrap();
    let done = env::var("SPACEDECK_ATOMIC_REPLACE_FAULT_DONE").unwrap();
    let release = env::var("SPACEDECK_ATOMIC_REPLACE_FAULT_RELEASE").unwrap();
    fs::write(&ready, b"ready").unwrap();
    while !Path::new(&go).exists() {
        thread::sleep(Duration::from_millis(10));
    }
    let result = statedir::replace_atomically(Path::new(&path), b"new", None);
    // Published by rename: the parent reads `done` as soon as it exists, and
    // a file created and then written is empty in between (seen on queue7 as
    // `left: []`).
    let verdict = format!("{done}.writing");
    fs::write(
        &verdict,
        if result.is_err() {
            &b"err"[..]
        } else {
            &b"ok"[..]
        },
    )
    .unwrap();
    fs::rename(&verdict, &done).unwrap();
    while !Path::new(&release).exists() {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(result.is_err(), "fault injection did not reach publication");
}
