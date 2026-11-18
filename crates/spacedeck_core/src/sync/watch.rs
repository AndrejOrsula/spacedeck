use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use notify::{RecursiveMode, Watcher as _};

use super::{SyncCancellation, SyncError};
use notify::RecommendedWatcher;
use notify::event::MetadataKind;
use std::future::Future;
use std::{fs, path};
use tokio::sync::watch;
use tokio::time;

/// Whether an event describes a change worth syncing.
///
/// This filter is not an optimisation, it is what stops the watcher driving
/// itself in a circle. `rsync` *reads* every source file, inotify reports
/// each read as an access event, and a watcher that treats those as changes
/// re-syncs, which reads the files again. Measured before the filter went
/// in: an idle watch on three files ran a transfer roughly twice a second,
/// forever.
fn is_real_change(event: &notify::Result<notify::Event>) -> bool {
    use notify::event::{EventKind, ModifyKind};

    let Ok(event) = event else {
        // An error from the watcher is worth a resync: the usual cause is a
        // dropped event queue, which means changes were missed.
        return true;
    };
    match event.kind {
        // Access-time updates are the same feedback loop wearing a
        // different hat. Permission and ownership changes still count,
        // because `rsync -a` propagates them.
        EventKind::Access(_)
        | EventKind::Modify(ModifyKind::Metadata(MetadataKind::AccessTime)) => false,
        _ => true,
    }
}

/// How long the watcher waits for quiet before syncing.
///
/// A single editor save fires several filesystem events — write, chmod,
/// rename of a temporary file — and a build fires thousands. Debouncing is
/// what turns that into one transfer instead of one per event.
pub const DEBOUNCE: Duration = Duration::from_millis(400);

/// Marks the watch dirty when an event can affect the source tree.
///
/// The event itself is intentionally not retained. A resync reads the
/// current tree, and a watcher error is treated as dirty so a dropped
/// backend queue cannot turn into a silent missed update.
fn signal(tx: &watch::Sender<()>, event: &notify::Result<notify::Event>) {
    if is_real_change(event) {
        let _ = tx.send(());
    }
}

/// The platform watcher over a sync's sources, kept armed.
///
/// A backend watches an inode, not a name: inotify drops the watch when a
/// source is deleted, and `notify` never adds it back. A source directory
/// removed and recreated, or a source file replaced by an editor's
/// rename-on-save, therefore fired once and then never again, while the
/// watch went on looking healthy. Each source's parent is watched too, for
/// events naming the source itself; one that creates, removes or renames a
/// source, or a watcher error, re-establishes the source watches before the
/// next sync. Re-arming unwatches first: `FSEvents` appends a path to its
/// stream on every `watch` without checking for one already there.
struct SourceWatch {
    watcher: RecommendedWatcher,
    sources: Arc<[PathBuf]>,
    rearm: Arc<AtomicBool>,
}

impl SourceWatch {
    fn new(paths: &[PathBuf], tx: watch::Sender<()>) -> Result<Self, SyncError> {
        // Absolute, so the parent's events and the source's own name the
        // source the same way.
        let sources: Arc<[PathBuf]> = paths
            .iter()
            .map(|path| path::absolute(path).unwrap_or_else(|_| path.clone()))
            .collect();
        // FSEvents reports canonical paths, so a source under a symbolic
        // link (`/tmp` on macOS) is matched by its resolved name as well.
        let mut names: Vec<PathBuf> = sources.to_vec();
        for source in sources.iter() {
            if let Ok(resolved) = fs::canonicalize(source)
                && !names.contains(&resolved)
            {
                names.push(resolved);
            }
        }
        let watched: Arc<[PathBuf]> = names.into();
        let rearm = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&rearm);
        let mut backend = notify::recommended_watcher(move |event| {
            if !concerns_sources(&event, &watched) {
                return;
            }
            if names_a_source(&event, &watched) {
                flag.store(true, Ordering::Release);
            }
            // A send failure means the receiver is gone, i.e. the watch is
            // over.
            signal(&tx, &event);
        })
        .map_err(|e| SyncError::NotRunnable {
            message: e.to_string(),
        })?;
        for (path, source) in paths.iter().zip(sources.iter()) {
            backend
                .watch(source, RecursiveMode::Recursive)
                .map_err(|e| SyncError::NotRunnable {
                    message: format!("cannot watch {}: {e}", path.display()),
                })?;
            // Best effort: without it the source is watched as before,
            // and only a replacement goes unseen.
            if let Some(parent) = source.parent() {
                let _ = backend.watch(parent, RecursiveMode::NonRecursive);
            }
        }
        Ok(Self {
            watcher: backend,
            sources,
            rearm,
        })
    }

    /// Watches again any source whose watch the backend may have dropped.
    ///
    /// A source that is still missing stays unwatched; its parent reports
    /// the moment it returns, which asks for this again.
    fn rearm(&mut self) {
        if self.rearm.swap(false, Ordering::AcqRel) {
            for source in self.sources.iter() {
                let _ = self.watcher.unwatch(source);
                let _ = self.watcher.watch(source, RecursiveMode::Recursive);
            }
        }
    }
}

/// Whether an event can affect a source: a parent's other entries cannot.
fn concerns_sources(event: &notify::Result<notify::Event>, sources: &[PathBuf]) -> bool {
    match event {
        Ok(event) if !event.paths.is_empty() => event
            .paths
            .iter()
            .any(|path| sources.iter().any(|source| path.starts_with(source))),
        _ => true,
    }
}

/// Whether an event may have replaced a source or lost its watch.
///
/// Only a creation, removal or rename of the source itself, a rescan
/// request or an error qualifies; an ordinary edit of a source file names
/// the source too, and re-arming on every save would churn the backend.
fn names_a_source(event: &notify::Result<notify::Event>, sources: &[PathBuf]) -> bool {
    use notify::event::{EventKind, ModifyKind};

    let Ok(event) = event else {
        return true;
    };
    if event.need_rescan() {
        return true;
    }
    matches!(
        event.kind,
        EventKind::Create(_) | EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_))
    ) && event
        .paths
        .iter()
        .any(|path| sources.iter().any(|source| path == source))
}

/// Runs the dirty loop behind [`watch`].
///
/// A watch channel keeps only its latest value, so an arbitrary number of
/// filesystem events retains one unit value and schedules one follow-up
/// pass. The receiver marks the value seen before the callback starts; an
/// event racing the callback's completion therefore advances the version
/// again and is observed by the next `changed` call.
async fn run_until_stopped<F, Fut>(
    receiver: &mut watch::Receiver<()>,
    on_change: &mut F,
    cancellation: &SyncCancellation,
    debounce: Duration,
) -> Result<(), SyncError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), SyncError>>,
{
    if cancellation.is_cancelled() {
        return Ok(());
    }
    on_change().await?;
    loop {
        tokio::select! {
            () = cancellation.cancelled() => return Ok(()),
            changed = receiver.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
            }
        }
        // Keep waiting for a quiet period. `changed` already marked the
        // first dirty version as seen, and `borrow_and_update` marks any
        // versions that arrived during this quiet period. A closed
        // sender still leaves the current dirty pass useful, so closure
        // means "no further debounce" rather than dropping this pass.
        loop {
            tokio::select! {
                () = cancellation.cancelled() => return Ok(()),
                () = time::sleep(debounce) => {}
            }
            let changed = receiver.has_changed().is_ok_and(|changed| changed);
            if !changed {
                break;
            }
            receiver.borrow_and_update();
        }
        if cancellation.is_cancelled() {
            return Ok(());
        }
        on_change().await?;
    }
}

/// Watches `paths` and calls `on_change` after each quiet period.
///
/// Runs until the future is dropped or a watch cannot be established. The
/// first call happens immediately, so a watch starts from a synchronised
/// state rather than from whatever the last edit happened to be.
///
/// # Errors
///
/// [`SyncError::NotRunnable`] when the platform watcher cannot be created
/// or a path cannot be watched — a missing source directory is the usual
/// cause, and silently watching nothing would look like a working sync that
/// never fires.
pub async fn watch<F, Fut>(paths: &[PathBuf], mut on_change: F) -> Result<(), SyncError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ()>,
{
    let cancellation = SyncCancellation::new();
    let (tx, mut rx) = watch::channel(());
    let mut sources = SourceWatch::new(paths, tx)?;
    if cancellation.is_cancelled() {
        return Ok(());
    }
    on_change().await;
    while !cancellation.is_cancelled() && rx.changed().await.is_ok() {
        loop {
            tokio::select! {
                () = cancellation.cancelled() => return Ok(()),
                () = time::sleep(DEBOUNCE) => {}
            }
            let changed = rx.has_changed().is_ok_and(|changed| changed);
            if !changed {
                break;
            }
            rx.borrow_and_update();
        }
        if cancellation.is_cancelled() {
            return Ok(());
        }
        sources.rearm();
        on_change().await;
    }
    Ok(())
}

/// Watches `paths`, propagating cancellation through an active callback.
///
/// The callback owns the same [`SyncCancellation`] value supplied by the
/// caller (usually by cloning it into its closure). A callback error ends
/// the watch and is returned to the caller; it is never converted into a
/// successful idle watch.
///
/// # Errors
///
/// Returns [`SyncError::NotRunnable`] when the platform watcher cannot be
/// created or a path cannot be watched, or the callback's own
/// [`SyncError`] when it fails.
pub async fn watch_with_cancel<F, Fut>(
    paths: &[PathBuf],
    cancellation: &SyncCancellation,
    mut on_change: F,
) -> Result<(), SyncError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), SyncError>>,
{
    // The callback runs on notify's thread. A watch channel gives it a
    // nonblocking, one-value dirty signal instead of retaining one heap
    // event for every write in a build or editor save storm.
    let (tx, mut rx) = watch::channel(());
    let mut sources = SourceWatch::new(paths, tx)?;
    let mut armed = || {
        sources.rearm();
        on_change()
    };
    run_until_stopped(&mut rx, &mut armed, cancellation, DEBOUNCE).await
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use notify::event;
    use notify::event::AccessKind;
    use std::path;
    use std::path::Path;
    use tokio::sync::{oneshot, watch};
    use tokio::time;

    async fn wait_for(signal: oneshot::Receiver<()>) {
        time::timeout(Duration::from_secs(1), signal)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn only_a_replacement_or_a_lost_queue_rearms_the_source_watches() {
        // FSEvents appends a stream path on every `watch`, so a re-arm on
        // each edit of a watched file grew the stream without bound.
        use notify::event::{
            CreateKind, DataChange, EventKind, Flag, ModifyKind, RemoveKind, RenameMode,
        };

        let source = path::PathBuf::from("/w/src/file.txt");
        let sources = [source.clone()];
        let on = |kind: EventKind, path: &Path| {
            Ok(notify::Event::new(kind).add_path(path.to_path_buf()))
        };
        let edit = on(
            EventKind::Modify(ModifyKind::Data(DataChange::Content)),
            &source,
        );
        assert!(!super::names_a_source(&edit, &sources));
        let inner = on(
            EventKind::Create(CreateKind::File),
            Path::new("/w/src/other.txt"),
        );
        assert!(!super::names_a_source(&inner, &sources));
        for kind in [
            EventKind::Create(CreateKind::File),
            EventKind::Remove(RemoveKind::File),
            EventKind::Modify(ModifyKind::Name(RenameMode::To)),
        ] {
            assert!(
                super::names_a_source(&on(kind, &source), &sources),
                "{kind:?}"
            );
        }
        let rescan = Ok(notify::Event::new(EventKind::Other).set_flag(Flag::Rescan));
        assert!(super::names_a_source(&rescan, &sources));
        assert!(super::names_a_source(
            &Err(notify::Error::generic("event queue overflow")),
            &sources
        ));
    }

    #[test]
    fn access_events_are_filtered_but_watcher_errors_mark_dirty() {
        let (tx, receiver) = watch::channel(());
        let access = Ok(notify::Event::new(event::EventKind::Access(
            AccessKind::Any,
        )));
        super::signal(&tx, &access);
        assert!(!receiver.has_changed().unwrap());

        let error = Err(notify::Error::generic("event queue overflow"));
        super::signal(&tx, &error);
        assert!(receiver.has_changed().unwrap());
    }

    #[tokio::test]
    async fn an_idle_watch_stops_without_another_filesystem_event() {
        let (_sender, mut receiver) = watch::channel(());
        let cancellation = super::SyncCancellation::new();
        let worker_cancellation = cancellation.clone();
        let (started, ready) = oneshot::channel();
        let mut task = tokio::spawn(async move {
            let mut started = Some(started);
            let mut callback = || {
                let started = started.take();
                async move {
                    if let Some(started) = started {
                        let _ = started.send(());
                    }
                    Ok(())
                }
            };
            super::run_until_stopped(
                &mut receiver,
                &mut callback,
                &worker_cancellation,
                Duration::ZERO,
            )
            .await
        });
        wait_for(ready).await;
        cancellation.cancel();
        let stopped = time::timeout(Duration::from_secs(1), &mut task).await;
        if stopped.is_err() {
            task.abort();
            let _ = task.await;
        }
        assert!(
            stopped.is_ok(),
            "idle cancellation waited for a filesystem event"
        );
        stopped.unwrap().unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_flood_during_a_blocked_callback_keeps_one_follow_up_and_the_final_race() {
        let (tx, mut receiver) = watch::channel(());
        let calls = Arc::new(AtomicUsize::new(0));
        let loop_calls = Arc::clone(&calls);
        let completion_signal = tx.clone();

        let (first_started_tx, first_started_rx) = oneshot::channel();
        let (second_started_tx, second_started_rx) = oneshot::channel();
        let (third_started_tx, third_started_rx) = oneshot::channel();
        let (release_first_tx, release_first_rx) = oneshot::channel();
        let (release_second_tx, release_second_rx) = oneshot::channel();

        let task = tokio::spawn(async move {
            let mut first_started = Some(first_started_tx);
            let mut second_started = Some(second_started_tx);
            let mut third_started = Some(third_started_tx);
            let mut release_first = Some(release_first_rx);
            let mut release_second = Some(release_second_rx);
            let mut completion_signal = Some(completion_signal);
            let mut callback = || {
                let call = loop_calls.fetch_add(1, Ordering::SeqCst) + 1;
                let started = match call {
                    1 => first_started.take(),
                    2 => second_started.take(),
                    3 => third_started.take(),
                    _ => None,
                };
                let release = match call {
                    1 => release_first.take(),
                    2 => release_second.take(),
                    _ => None,
                };
                let completion_signal = if call == 2 {
                    completion_signal.take()
                } else {
                    None
                };
                async move {
                    if let Some(started) = started {
                        let _ = started.send(());
                    }
                    if let Some(release) = release {
                        let _ = release.await;
                    }
                    if let Some(signal) = completion_signal {
                        let _ = signal.send(());
                    }
                    Ok(())
                }
            };

            let cancellation = super::SyncCancellation::new();
            super::run_until_stopped(&mut receiver, &mut callback, &cancellation, Duration::ZERO)
                .await
                .unwrap();
        });

        wait_for(first_started_rx).await;
        // A blocked callback must retain one dirty indication regardless
        // of how many events the backend reports while it is busy.
        for _ in 0..16_384 {
            tx.send(()).unwrap();
        }
        release_first_tx.send(()).unwrap();

        wait_for(second_started_rx).await;
        // This signal is emitted after the second callback's awaited work
        // and immediately before it returns. It must remain visible as a
        // third pass rather than being cleared with the second one.
        release_second_tx.send(()).unwrap();

        wait_for(third_started_rx).await;
        drop(tx);
        time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}
