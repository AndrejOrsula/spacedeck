//! Sync profiles: named push and pull transfers over `rsync`.
//!
//! spacedeck does not implement file transfer. `rsync` is universal, decades
//! hardened, and already installed everywhere this tool runs; re-implementing
//! its delta algorithm would be a worse version of a solved problem. What
//! spacedeck contributes is everything around it: host-set expansion, bounded
//! parallelism, a plan you can read before anything moves, and profiles that
//! live in configuration instead of in seven shell scripts whose host lists are
//! maintained by commenting lines out.
//!
//! This is the one place the "no shelling to `ssh`" rule does not apply, and
//! the exception is deliberate: `rsync` owns its connection end to end, so the
//! rule that bars spacedeck from *implementing a transport* by driving `ssh`
//! does not reach it.
//!
//! # The include/exclude idiom
//!
//! `rsync` matches filter rules in order and takes the first hit, which makes
//! "only these file types" surprisingly easy to get wrong. A bare
//! `--include='*.mp4'` transfers nothing, because the directories holding the
//! files are excluded before rsync ever descends into them. The generated
//! argument list therefore emits user excludes first (so they win outright),
//! then `--include=*/` to let recursion happen, then the include patterns, then
//! a final `--exclude=*`.

#[cfg(feature = "system")]
mod cancellation;
#[cfg(any(test, feature = "system"))]
mod diagnostics;
mod error;
mod plan;
mod profile;

#[cfg(feature = "system")]
mod run;
#[cfg(feature = "system")]
mod watch;
#[cfg(all(test, feature = "system"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod watch_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use std::{fs, process, slice};
    use tokio::time;
    use tokio::time::Instant;

    #[tokio::test]
    #[cfg_attr(not(target_os = "linux"), ignore = "FSEvents timing differs")]
    async fn reading_the_sources_does_not_retrigger_the_watch() {
        // The regression this exists for: rsync reads every source file,
        // inotify reports each read, and a watcher that treats reads as changes
        // syncs forever. Measured before the filter: an idle watch on three
        // files ran a transfer about twice a second.
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-watch-{}-{}",
            process::id(),
            "loop"
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        for name in ["a.txt", "b.txt", "c.txt"] {
            fs::write(dir.join(name), "x").unwrap();
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let watched = dir.clone();
        let task = tokio::spawn(async move {
            let _ = super::watch(slice::from_ref(&watched), || {
                let counter = Arc::clone(&counter);
                let watched = watched.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    // Stand in for rsync: open and read every source.
                    if let Ok(entries) = fs::read_dir(&watched) {
                        for entry in entries.flatten() {
                            let _ = fs::read(entry.path());
                        }
                    }
                }
            })
            .await;
        });

        // A sync arriving is polled for, so a loaded host only slows the
        // test; staying quiet can only be watched for, over five debounce
        // periods, in which the old loop synced about twice a second.
        let reached = |want: usize| {
            let calls = Arc::clone(&calls);
            async move {
                let deadline = Instant::now() + Duration::from_secs(30);
                while calls.load(Ordering::SeqCst) < want {
                    assert!(
                        Instant::now() < deadline,
                        "sync {want} did not run within 30 s"
                    );
                    time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        let quiet = 5 * super::DEBOUNCE;

        reached(1).await;
        time::sleep(quiet).await;
        let idle = calls.load(Ordering::SeqCst);
        assert_eq!(idle, 1, "the watcher retriggered itself {idle} times");

        fs::write(dir.join("d.txt"), "new").unwrap();
        reached(2).await;
        time::sleep(quiet).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "a real change did not fire exactly one sync"
        );

        task.abort();
        let _ = fs::remove_dir_all(&dir);
    }
}

#[cfg(feature = "system")]
pub use cancellation::SyncCancellation;
#[cfg(any(test, feature = "system"))]
use diagnostics::only_missing_source_diagnostics;
pub use error::SyncError;
#[cfg(feature = "system")]
pub use plan::alias_resolution_hint;
pub(crate) use plan::bracket_ipv6;
#[cfg(feature = "system")]
pub(crate) use plan::is_dry_run;
#[cfg(feature = "system")]
use plan::local_destination_parent;
#[cfg(feature = "system")]
pub(crate) use plan::strip_brackets;
#[cfg(feature = "system")]
use plan::validate_local_transfer;
pub use plan::{Endpoint, LocalTransfer, PREVIEW_OUT_FORMAT, Transfer, lookup};
pub use profile::{Direction, SyncProfile};
#[cfg(feature = "system")]
pub use run::DeletionPreview;
#[cfg(feature = "system")]
pub use run::TransferOutcome;
#[cfg(feature = "system")]
pub use run::can_run_concurrently;
#[cfg(feature = "system")]
pub use run::every_source_absent;
#[cfg(feature = "system")]
pub use run::execute;
#[cfg(feature = "system")]
pub use run::execute_all;
#[cfg(feature = "system")]
pub use run::execute_all_with_cancel;
#[cfg(feature = "system")]
pub use run::execute_with_cancel;
#[cfg(feature = "system")]
pub use watch::DEBOUNCE;
#[cfg(feature = "system")]
pub use watch::watch;
#[cfg(feature = "system")]
pub use watch::watch_with_cancel;

#[cfg(test)]
mod tests;
