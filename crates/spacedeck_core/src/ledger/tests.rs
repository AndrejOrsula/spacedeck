#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::float_cmp,
    clippy::cast_precision_loss
)]
use crate::job::{JobId, JobStatus};
use crate::ledger::{By, Ledger, LedgerEntry, tally};
use crate::schedule::JobOutcome;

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
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-ledger-{}", std::process::id()));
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

#[test]
fn entries_are_returned_oldest_first_when_appends_are_out_of_order() {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-ledger-order-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let ledger = Ledger::at(dir.join("ledger.jsonl"));
    let now = 100 * 86_400_000;
    for (host, at) in [
        ("new", now - 100),
        ("old", now - 300),
        ("middle", now - 200),
    ] {
        ledger
            .append(&LedgerEntry::of(
                &outcome(host, 1, JobStatus::Exited(0), at),
                None,
                at,
            ))
            .unwrap();
    }
    let hosts: Vec<_> = ledger
        .read(now, 1)
        .unwrap()
        .into_iter()
        .map(|entry| entry.host)
        .collect();
    assert_eq!(hosts, ["old", "middle", "new"]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn eight_threads_appending_at_once_leave_eight_whole_records() {
    // The two-write append this replaces put the record and its newline on
    // the file separately, so a second writer's record could land between
    // them and produce one line that parses as neither. Eight threads is
    // enough to hit it reliably on a shared runner. State locks have a
    // bounded wait, so a busy test process can report WouldBlock even
    // though the writer is making progress; retry only that expected
    // contention within a test-wide budget. Other I/O errors and a lock
    // that never makes progress still fail the test. The budget covers
    // all 128 fsynced appends; 10 s expired on a host at load average 50,
    // and 30 s on a gate host near 50 while a descheduled holder kept the
    // lock past its 2 s bound.
    const THREADS: usize = 8;
    const APPENDS_PER_THREAD: u32 = 16;
    const CONTENTION_BUDGET: std::time::Duration = std::time::Duration::from_secs(90);
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-ledger-concurrent-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let ledger = Ledger::at(dir.join("ledger.jsonl"));
    let now = 100 * 86_400_000;
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
    let deadline = std::time::Instant::now() + CONTENTION_BUDGET;
    std::thread::scope(|scope| {
        let mut workers = Vec::with_capacity(THREADS);
        for thread in 0..THREADS {
            let ledger = ledger.clone();
            let barrier = std::sync::Arc::clone(&barrier);
            workers.push(scope.spawn(move || {
                    barrier.wait();
                    let mut retries = 0;
                    for run in 0..APPENDS_PER_THREAD {
                        let entry = LedgerEntry::of(
                            &outcome(
                                &format!("h{thread}"),
                                1,
                                JobStatus::Exited(0),
                                now - u64::from(run),
                            ),
                            Some("m"),
                            now,
                        );
                        loop {
                            if std::time::Instant::now() >= deadline {
                                return Err(format!(
                                    "thread {thread}, run {run}: contention budget {CONTENTION_BUDGET:?} expired after {retries} WouldBlock retries"
                                ));
                            }
                            match ledger.append(&entry) {
                                Ok(()) => break,
                                Err(error)
                                    if error.kind() == std::io::ErrorKind::WouldBlock
                                        && std::time::Instant::now() < deadline =>
                                {
                                    retries += 1;
                                    std::thread::yield_now();
                                }
                                Err(error) => {
                                    return Err(format!(
                                        "thread {thread}, run {run}, retries {retries}: {error}"
                                    ));
                                }
                            }
                        }
                    }
                    Ok(retries)
                }));
        }
        let mut retries = 0;
        let mut failures = Vec::new();
        for worker in workers {
            match worker.join() {
                Ok(Ok(count)) => retries += count,
                Ok(Err(error)) => failures.push(error),
                Err(_) => failures.push("worker panicked".to_owned()),
            }
        }
        assert!(
            failures.is_empty(),
            "append workers failed; WouldBlock retries={retries}: {failures:?}"
        );
    });
    let read = ledger.read_counted(now, 365).unwrap();
    assert_eq!(read.skipped, 0, "interleaved appends corrupted a line");
    assert_eq!(read.entries.len(), THREADS * APPENDS_PER_THREAD as usize);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_line_that_does_not_parse_is_counted_rather_than_only_dropped() {
    use std::io::Write as _;

    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-ledger-torn-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("ledger.jsonl");
    let ledger = Ledger::at(&path);
    let now = 100 * 86_400_000;
    ledger
        .append(&LedgerEntry::of(
            &outcome("a", 1, JobStatus::Exited(0), now - 1000),
            Some("m"),
            now,
        ))
        .unwrap();
    // What a torn write from the old append path left behind.
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(b"{\"host\":\"b\",\n").unwrap();
    drop(file);
    let read = ledger.read_counted(now, 365).unwrap();
    assert_eq!(read.entries.len(), 1);
    assert_eq!(read.skipped, 1, "a damaged line was dropped silently");
    let _ = std::fs::remove_dir_all(&dir);
}
