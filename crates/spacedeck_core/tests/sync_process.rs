//! Process ownership and output bounds for native sync (/A06).

#![cfg(feature = "system")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use spacedeck_core::contract::AGGREGATE_OUTPUT_CEILING_BYTES;
use spacedeck_core::sync;
use spacedeck_core::sync::{SyncCancellation, SyncError, Transfer};
use spacedeck_core::transport::OUTPUT_CEILING_BYTES;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, atomic};
use std::{fs, process, slice};
#[cfg(target_os = "linux")]
use tokio::sync::oneshot;
#[cfg(target_os = "linux")]
use tokio::task::JoinHandle;
use tokio::time;

fn scratch(name: &str) -> PathBuf {
    let path = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-sync-process-{}-{name}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("scratch directory");
    path
}

fn shell_transfer(script: impl Into<String>) -> Transfer {
    Transfer {
        host: "test-host".to_owned(),
        argv: vec!["/bin/sh".to_owned(), "-c".to_owned(), script.into()],
        destination: String::new(),
        destination_is_remote: true,
        mkpath: false,
        local: None,
    }
}

fn quote(path: &Path) -> String {
    format!("'{}'", path.display().to_string().replace('\'', "'\\''"))
}

async fn wait_for_file(path: &Path) {
    time::timeout(Duration::from_secs(2), async {
        while !path.exists() {
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("process did not publish its marker");
}

#[tokio::test]
async fn cancellation_kills_and_reaps_the_owned_rsync_child() {
    let dir = scratch("reap");
    let marker = dir.join("pid");
    let transfer = shell_transfer(format!(
        "printf '%s\\n' $$ > {}; while :; do :; done",
        quote(&marker)
    ));
    let cancellation = SyncCancellation::new();
    let worker_cancellation = cancellation.clone();
    let worker = tokio::spawn(async move {
        sync::execute_with_cancel(&transfer, &[], &worker_cancellation).await
    });

    wait_for_file(&marker).await;
    let pid: i32 = fs::read_to_string(&marker)
        .expect("pid marker")
        .trim()
        .parse()
        .expect("numeric pid");
    cancellation.cancel();
    let result = time::timeout(Duration::from_secs(2), worker)
        .await
        .expect("cancelled transfer did not finish")
        .expect("worker task panicked");
    assert!(matches!(
        result,
        Err(SyncError::Cancelled {
            remote_state_unknown: true
        })
    ));
    assert!(
        !Path::new(&format!("/proc/{pid}")).exists(),
        "child was not reaped"
    );
    fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn cancellation_reaps_every_active_transfer() {
    let dir = scratch("reap-all");
    let mut transfers = Vec::new();
    let mut markers = Vec::new();
    for index in 0..3 {
        let marker = dir.join(format!("pid-{index}"));
        markers.push(marker.clone());
        let mut transfer = shell_transfer(format!(
            "printf '%s\\n' $$ > {}; while :; do :; done",
            quote(&marker)
        ));
        transfer.host = format!("test-host-{index}");
        transfers.push(transfer);
    }
    let cancellation = SyncCancellation::new();
    let worker_cancellation = cancellation.clone();
    let worker = tokio::spawn(async move {
        sync::execute_all_with_cancel(&transfers, &[], transfers.len(), &worker_cancellation).await
    });

    for marker in &markers {
        wait_for_file(marker).await;
    }
    let pids: Vec<i32> = markers
        .iter()
        .map(|marker| {
            fs::read_to_string(marker)
                .expect("pid marker")
                .trim()
                .parse()
                .expect("numeric pid")
        })
        .collect();
    cancellation.cancel();
    let result = time::timeout(Duration::from_secs(2), worker)
        .await
        .expect("cancelled transfers did not finish")
        .expect("worker task panicked");
    assert!(matches!(
        result,
        Err(SyncError::Cancelled {
            remote_state_unknown: true
        })
    ));
    for pid in pids {
        assert!(
            !Path::new(&format!("/proc/{pid}")).exists(),
            "child {pid} survived"
        );
    }
    fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn cancellation_kills_and_reaps_a_verify_hook() {
    let dir = scratch("verify-cancel");
    let marker = dir.join("verify-pid");
    let destination = dir.join("destination");
    fs::create_dir_all(&destination).expect("destination");
    let transfer = Transfer {
        host: "test-host".to_owned(),
        argv: vec!["/bin/sh".to_owned(), "-c".to_owned(), "exit 0".to_owned()],
        destination: destination.display().to_string(),
        destination_is_remote: false,
        mkpath: false,
        local: None,
    };
    let verify = vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        format!(
            "printf '%s\\n' $$ > {}; while :; do :; done",
            quote(&marker)
        ),
    ];
    let cancellation = SyncCancellation::new();
    let worker_cancellation = cancellation.clone();
    let worker = tokio::spawn(async move {
        sync::execute_with_cancel(&transfer, &verify, &worker_cancellation).await
    });

    wait_for_file(&marker).await;
    cancellation.cancel();
    let result = time::timeout(Duration::from_secs(2), worker)
        .await
        .expect("cancelled verify did not finish")
        .expect("worker task panicked");
    assert!(matches!(
        result,
        Err(SyncError::Cancelled {
            remote_state_unknown: false
        })
    ));
    fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn cancellation_during_reader_drain_keeps_a_naturally_completed_transfer() {
    let dir = scratch("completion-race");
    let marker = dir.join("child-exited");
    let transfer = shell_transfer(format!(
        "(sleep 0.2; printf ready > {}; sleep 0.5) & exit 0",
        quote(&marker)
    ));
    let cancellation = SyncCancellation::new();
    let worker_cancellation = cancellation.clone();
    let worker = tokio::spawn(async move {
        sync::execute_with_cancel(&transfer, &[], &worker_cancellation).await
    });

    // The background process publishes this only after the shell has exited.
    // It keeps the inherited stdout descriptor open so the worker is draining
    // readers when cancellation is requested.
    wait_for_file(&marker).await;
    cancellation.cancel();
    let result = time::timeout(Duration::from_secs(2), worker)
        .await
        .expect("completed transfer did not finish")
        .expect("worker task panicked")
        .expect("natural completion must win after child exit");
    assert_eq!(result.exit, 0);
    fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn rsync_and_verify_output_are_bounded_and_visible() {
    let dir = scratch("output");
    let destination = dir.join("destination");
    fs::create_dir_all(&destination).expect("destination");
    let transfer = Transfer {
        host: "test-host".to_owned(),
        argv: vec![
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            "head -c 9000000 /dev/zero".to_owned(),
        ],
        destination: destination.display().to_string(),
        destination_is_remote: false,
        mkpath: false,
        local: None,
    };
    let verify = vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "head -c 9000000 /dev/zero".to_owned(),
    ];
    let outcome = sync::execute_with_cancel(&transfer, &verify, &SyncCancellation::new())
        .await
        .expect("bounded process output");
    assert!(outcome.truncated);
    assert!(outcome.stdout.len() <= OUTPUT_CEILING_BYTES);
    assert!(outcome.stderr.len() <= OUTPUT_CEILING_BYTES);
    assert_eq!(outcome.verify_exit, Some(0));
    fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn aggregate_sync_output_is_bounded_in_transfer_order() {
    let dir = scratch("aggregate-output");
    let transfers: Vec<_> = (0..9)
        .map(|host| {
            let mut transfer = shell_transfer("head -c 9000000 /dev/zero".to_owned());
            transfer.host = format!("host-{host}");
            transfer.destination = dir.join(format!("host-{host}")).display().to_string();
            transfer.destination_is_remote = false;
            transfer
        })
        .collect();
    let verify = vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "head -c 9000000 /dev/zero".to_owned(),
    ];
    let outcomes = sync::execute_all(&transfers, &verify, 4)
        .await
        .expect("aggregate output");
    let retained: usize = outcomes
        .iter()
        .map(|outcome| outcome.stdout.len() + outcome.stderr.len())
        .sum();
    assert!(retained <= AGGREGATE_OUTPUT_CEILING_BYTES);
    let per_transfer = AGGREGATE_OUTPUT_CEILING_BYTES / transfers.len();
    assert!(
        outcomes
            .iter()
            .all(|outcome| outcome.stdout.len() + outcome.stderr.len() <= per_transfer)
    );
    assert!(
        outcomes
            .iter()
            .all(|outcome| outcome.verify_exit == Some(0))
    );
    assert!(outcomes.iter().any(|outcome| outcome.truncated));
    fs::remove_dir_all(dir).ok();
}

/// Two transfers into the same destination on one host never overlap: the
/// second starts only after the first has finished, whatever the requested
/// concurrency, and outcomes keep transfer order.
#[tokio::test]
async fn colliding_destinations_run_one_after_another() {
    let dir = scratch("serial-collision");
    let log = dir.join("order");
    let transfers = vec![
        shell_transfer(format!(
            "sleep 0.3; printf a >> {}; printf first",
            quote(&log)
        )),
        shell_transfer(format!("printf b >> {}; printf second", quote(&log))),
    ];
    assert!(!sync::can_run_concurrently(&transfers));
    let outcomes = sync::execute_all(&transfers, &[], 4)
        .await
        .expect("serial transfers");
    assert_eq!(fs::read_to_string(&log).unwrap(), "ab");
    let stdout: Vec<&str> = outcomes.iter().map(|o| o.stdout.as_str()).collect();
    assert_eq!(stdout, ["first", "second"]);
    fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn dry_run_does_not_create_a_pull_destination() {
    let dir = scratch("dry-run-destination");
    let destination = dir.join("new").join("host").join("logs");
    let transfer = Transfer {
        host: "test-host".to_owned(),
        argv: vec![
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            "exit 0".to_owned(),
            "--dry-run".to_owned(),
        ],
        destination: destination.display().to_string(),
        destination_is_remote: false,
        mkpath: false,
        local: None,
    };

    let outcome = sync::execute_with_cancel(&transfer, &[], &SyncCancellation::new())
        .await
        .expect("dry-run process");
    assert_eq!(outcome.exit, 0);
    let verify = vec!["/bin/sh".to_owned(), "-c".to_owned(), "exit 7".to_owned()];
    let outcome = sync::execute_with_cancel(&transfer, &verify, &SyncCancellation::new())
        .await
        .expect("dry-run process with verify hook");
    assert_eq!(outcome.verify_exit, None);
    assert!(!destination.exists());
    assert!(!destination.parent().unwrap().parent().unwrap().exists());
    fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn destination_setup_rolls_back_only_directories_created_by_this_operation() {
    let dir = scratch("destination-rollback");
    let blocker = dir.join("parent-file");
    fs::write(&blocker, "not a directory").expect("blocker");
    let created_parent = dir.join("new-parent");
    // The `..` component makes setup create `new-parent` before it reaches the
    // pre-existing file, exercising rollback after a partial mkdir sequence.
    let destination = created_parent.join("..").join("parent-file").join("leaf");
    let transfer = Transfer {
        host: "test-host".to_owned(),
        argv: vec!["/bin/sh".to_owned(), "-c".to_owned(), "exit 0".to_owned()],
        destination: destination.display().to_string(),
        destination_is_remote: false,
        mkpath: false,
        local: None,
    };

    let error = sync::execute_with_cancel(&transfer, &[], &SyncCancellation::new())
        .await
        .expect_err("a file in the destination path must fail setup");
    assert!(matches!(error, SyncError::DestinationCreate { .. }));
    assert!(!created_parent.exists());
    assert!(blocker.exists());
    fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn empty_process_argv_is_rejected_without_panicking() {
    let transfer = Transfer {
        host: "test-host".to_owned(),
        argv: Vec::new(),
        destination: String::new(),
        destination_is_remote: true,
        mkpath: false,
        local: None,
    };
    let error = sync::execute_with_cancel(&transfer, &[], &SyncCancellation::new())
        .await
        .expect_err("empty argv must fail");
    assert!(matches!(
        error,
        SyncError::EmptyCommand { command: "rsync" }
    ));
}

#[tokio::test]
async fn watch_returns_callback_errors_and_coalesces_changes() {
    let dir = scratch("watch-error");
    let cancellation = SyncCancellation::new();
    let callback_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&callback_calls);
    let result = sync::watch_with_cancel(slice::from_ref(&dir), &cancellation, move || {
        let calls = Arc::clone(&calls);
        async move {
            let call = calls.fetch_add(1, atomic::Ordering::SeqCst);
            if call == 0 {
                Err(SyncError::CallbackFailed {
                    message: "fixture callback failed".to_owned(),
                })
            } else {
                Ok(())
            }
        }
    })
    .await;
    assert!(matches!(
        result,
        Err(SyncError::CallbackFailed { message }) if message == "fixture callback failed"
    ));
    assert_eq!(
        callback_calls.load(atomic::Ordering::SeqCst),
        1,
        "callback failure must stop the watch"
    );
    fs::remove_dir_all(dir).ok();
}

/// Counts a watch's callbacks over the real notify backend.
#[cfg(target_os = "linux")]
struct CountedWatch {
    calls: Arc<AtomicUsize>,
    cancellation: SyncCancellation,
    task: JoinHandle<Result<(), SyncError>>,
}

#[cfg(target_os = "linux")]
impl CountedWatch {
    fn over(source: &Path) -> Self {
        let calls = Arc::new(AtomicUsize::new(0));
        let cancellation = SyncCancellation::new();
        let (counted, worker, watched) =
            (Arc::clone(&calls), cancellation.clone(), source.to_owned());
        let task = tokio::spawn(async move {
            sync::watch_with_cancel(slice::from_ref(&watched), &worker, move || {
                counted.fetch_add(1, atomic::Ordering::SeqCst);
                async { Ok(()) }
            })
            .await
        });
        Self {
            calls,
            cancellation,
            task,
        }
    }

    fn count(&self) -> usize {
        self.calls.load(atomic::Ordering::SeqCst)
    }

    /// The count once no callback has run for well over a debounce period.
    async fn settled(&self) -> usize {
        let mut last = self.count();
        for _ in 0..30 {
            time::sleep(Duration::from_millis(1500)).await;
            let now = self.count();
            if now == last && now > 0 {
                return now;
            }
            last = now;
        }
        panic!("the watch never settled: {last} callbacks");
    }

    /// Whether the count passes `count` within a generous bound.
    async fn passes(&self, count: usize) -> bool {
        for _ in 0..200 {
            if self.count() > count {
                return true;
            }
            time::sleep(Duration::from_millis(50)).await;
        }
        false
    }

    async fn stop(self) {
        self.cancellation.cancel();
        self.task.await.unwrap().unwrap();
    }
}

/// inotify drops a watch whose directory is deleted, and notify never adds it
/// back: a source removed and recreated used to sync once and then never again.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_recreated_source_directory_is_still_watched() {
    let dir = scratch("watch-recreated-dir");
    let source = dir.join("src");
    fs::create_dir_all(&source).unwrap();
    let watch = CountedWatch::over(&source);
    watch.settled().await;

    fs::remove_dir_all(&source).unwrap();
    fs::create_dir(&source).unwrap();
    let recreated = watch.settled().await;
    fs::write(source.join("new"), b"x").unwrap();
    let seen = watch.passes(recreated).await;
    watch.stop().await;
    fs::remove_dir_all(dir).ok();
    assert!(seen, "a write into the recreated source must start a sync");
}

/// An editor that saves by renaming a temporary file over the source replaces
/// the inode the watch was on; the second save used to go unseen.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_source_file_replaced_by_rename_is_still_watched() {
    let dir = scratch("watch-replaced-file");
    let source = dir.join("settings.toml");
    fs::write(&source, b"a = 1\n").unwrap();
    let watch = CountedWatch::over(&source);
    watch.settled().await;

    let replace = |content: &[u8]| {
        let temporary = dir.join(".settings.toml.swp");
        fs::write(&temporary, content).unwrap();
        fs::rename(&temporary, &source).unwrap();
    };
    replace(b"a = 2\n");
    let first = watch.settled().await;
    replace(b"a = 3\n");
    let seen = watch.passes(first).await;
    watch.stop().await;
    fs::remove_dir_all(dir).ok();
    assert!(seen, "a second rename-on-save must start a sync");
}

/// Exercises the real notify backend while the first transfer owns a blocked
/// child. Every source write must collapse into one follow-up transfer, and a
/// source write racing the callback's return must remain part of that same
/// follow-up. The second transfer is then cancelled to prove the watch leaves
/// no owned process behind.
#[cfg(target_os = "linux")]
struct NotifyFloodFixture {
    dir: PathBuf,
    source: PathBuf,
    release_first: PathBuf,
    first_started: PathBuf,
    second_started: PathBuf,
    second_pid: PathBuf,
    first_pid_marker: PathBuf,
    active: PathBuf,
    overlap: PathBuf,
    transfer: Transfer,
}

#[cfg(target_os = "linux")]
impl NotifyFloodFixture {
    fn new() -> Self {
        let dir = scratch("notify-flood");
        let source = dir.join("source");
        let state = dir.join("state");
        fs::create_dir_all(&source).expect("source directory");
        fs::create_dir_all(&state).expect("state directory");
        let release_first = state.join("release-first");
        let first_started = state.join("first-started");
        let first_pid_marker = state.join("first-pid");
        let second_started = state.join("second-started");
        let second_pid = state.join("second-pid");
        let active = state.join("active");
        let overlap = state.join("overlap");
        let script = format!(
            r#"
active={}
state={}
if ! mkdir "$active" 2>/dev/null; then touch "$state/overlap"; fi
trap 'rmdir "$active" 2>/dev/null || true' EXIT
if [ ! -e "$state/first-started" ]; then
    printf '%s\n' "$$" > "$state/first-pid"
    touch "$state/first-started"
    while [ ! -e {} ]; do kill -0 {owner} 2>/dev/null || exit 97; done
else
    printf '%s\n' "$$" > "$state/second-pid"
    touch "$state/second-started"
    while kill -0 {owner} 2>/dev/null; do :; done
fi
"#,
            quote(&active),
            quote(&state),
            quote(&release_first),
            // Fenced on this test process: a run that is killed must not
            // leave these loops spinning.
            owner = process::id(),
        );
        Self {
            dir,
            source,
            release_first,
            first_started,
            second_started,
            second_pid,
            first_pid_marker,
            active,
            overlap,
            transfer: shell_transfer(script),
        }
    }
}

#[cfg(target_os = "linux")]
struct NotifyFloodRun {
    cancellation: SyncCancellation,
    callback_calls: Arc<AtomicUsize>,
    first_done_rx: oneshot::Receiver<()>,
    release_callback_tx: oneshot::Sender<()>,
    worker: JoinHandle<Result<(), SyncError>>,
}

#[cfg(target_os = "linux")]
fn start_notify_flood_watch(fixture: &NotifyFloodFixture) -> NotifyFloodRun {
    let cancellation = SyncCancellation::new();
    let callback_calls = Arc::new(AtomicUsize::new(0));
    let (first_done_tx, first_done_rx) = oneshot::channel();
    let (release_callback_tx, release_callback_rx) = oneshot::channel();
    let calls = Arc::clone(&callback_calls);
    let worker_cancellation = cancellation.clone();
    let callback_cancellation = worker_cancellation.clone();
    let watched = fixture.source.clone();
    let transfer = fixture.transfer.clone();
    let worker = tokio::spawn(async move {
        let mut first_done = Some(first_done_tx);
        let mut release_callback = Some(release_callback_rx);
        sync::watch_with_cancel(slice::from_ref(&watched), &worker_cancellation, move || {
            let call = calls.fetch_add(1, atomic::Ordering::SeqCst);
            let transfer = transfer.clone();
            let cancellation = callback_cancellation.clone();
            let first_done = (call == 0).then(|| first_done.take().expect("first callback"));
            let release_callback = (call == 0).then(|| {
                release_callback
                    .take()
                    .expect("first callback release receiver")
            });
            async move {
                let result = sync::execute_with_cancel(&transfer, &[], &cancellation).await;
                if let Some(first_done) = first_done {
                    first_done.send(()).expect("first callback waiter");
                }
                if let Some(release_callback) = release_callback {
                    release_callback.await.expect("release first callback");
                }
                result.map(|_| ())
            }
        })
        .await
    });
    NotifyFloodRun {
        cancellation,
        callback_calls,
        first_done_rx,
        release_callback_tx,
        worker,
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn real_notify_flood_during_blocked_rsync_is_bounded_and_cancelled_cleanly() {
    let fixture = NotifyFloodFixture::new();
    let NotifyFloodRun {
        cancellation,
        callback_calls,
        first_done_rx,
        release_callback_tx,
        worker,
    } = start_notify_flood_watch(&fixture);

    wait_for_file(&fixture.first_started).await;
    assert!(
        fixture.active.exists(),
        "first transfer did not remain blocked"
    );
    for index in 0..1024 {
        fs::write(
            fixture.source.join(format!("storm-{index}")),
            index.to_string(),
        )
        .expect("real notify flood write");
    }
    fs::write(&fixture.release_first, "release").expect("release first transfer");
    time::timeout(Duration::from_secs(2), first_done_rx)
        .await
        .expect("first callback did not complete")
        .expect("first callback waiter");

    // This write occurs while the first callback is still held after its
    // process completed. It is the final event racing callback completion.
    fs::write(fixture.source.join("final-race"), "final").expect("final race write");
    release_callback_tx
        .send(())
        .expect("release first callback");
    wait_for_file(&fixture.second_started).await;
    assert_eq!(
        callback_calls.load(atomic::Ordering::SeqCst),
        2,
        "notify flood and final race must produce one coalesced follow-up"
    );

    cancellation.cancel();
    let result = time::timeout(Duration::from_secs(2), worker)
        .await
        .expect("cancelled watch did not finish")
        .expect("watch task panicked");
    assert!(matches!(
        result,
        Err(SyncError::Cancelled {
            remote_state_unknown: true
        })
    ));
    let pid: i32 = fs::read_to_string(&fixture.second_pid)
        .expect("second pid marker")
        .trim()
        .parse()
        .expect("numeric second pid");
    assert!(
        !Path::new(&format!("/proc/{pid}")).exists(),
        "cancelled rsync child was not reaped"
    );
    assert!(
        !fixture.overlap.exists(),
        "watch started overlapping transfers"
    );
    let first_pid: i32 = fs::read_to_string(&fixture.first_pid_marker)
        .expect("first pid marker")
        .trim()
        .parse()
        .expect("numeric first pid");
    assert!(
        !Path::new(&format!("/proc/{first_pid}")).exists(),
        "naturally completed rsync child was not reaped"
    );
    fs::remove_dir_all(fixture.dir).ok();
}
