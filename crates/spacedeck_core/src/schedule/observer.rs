//! Drain observer implementations and composition.

use super::JobOutcome;
use crate::jobs::JobClientError;

/// Something that wants to hear about a drain as it happens.
///
/// A trait rather than a channel because the two consumers want different
/// things: the CLI prints a line, the MCP face turns each event into a
/// subscription message, and neither should have to drain a queue it did not
/// ask for.
pub trait DrainObserver: Send + Sync {
    /// A job was launched.
    fn placed(&self, _outcome: &JobOutcome) {}
    /// A job reached a terminal state.
    fn finished(&self, _outcome: &JobOutcome) {}
    /// Placement entered a held state, such as a closed night window.
    fn held(&self, _reason: &str) {}
    /// A matrix point could not be placed on this round.
    fn waiting(&self, _index: usize, _reason: &str) {}
    /// A job this drain observed as `lost` kept its leases, because the
    /// reclaim that should have freed them failed.
    ///
    /// Non-fatal by design: the job is still reported with the status the
    /// target gave it and the drain carries on with the rest of the fleet. But
    /// it is not nothing — the host keeps those slots held until a later
    /// reclaim succeeds, which is exactly the slow capacity leak reclaim
    /// exists to close — so it is reported here rather than dropped. Nothing
    /// in a serialized drain report changes; a face that wants to show it
    /// overrides this, and [`Recorder`] also routes it to its warning sink.
    fn reclaim_failed(&self, _outcome: &JobOutcome, _error: &JobClientError) {}
}

/// The observer every face needs underneath its own: the ledger line and the
/// `job_done` hook.
///
/// Both are the *watching client's* job rather than the scheduler's — the
/// target's job directory is pruned, so this is the moment and the machine
/// that knows a job ended — and both were re-implemented per face,
/// which is why the cockpit's submit wrote no ledger line at all: work placed
/// from the cockpit reached the same fleet as work placed from a shell and was
/// invisible to `spacedeck usage`.
///
/// Wraps the face's own observer rather than replacing it, so a face that also
/// prints keeps printing.
pub struct Recorder<'a> {
    manifest: Option<String>,
    ledger: Option<crate::ledger::Ledger>,
    job_done: Vec<String>,
    /// Whether a failed hook has already been reported. Once, not once per
    /// job: a misspelled program name on a fifty-job sweep would otherwise
    /// produce fifty identical lines interleaved with the results they bury.
    hook_reported: std::sync::atomic::AtomicBool,
    inner: Option<&'a dyn DrainObserver>,
    warn: Option<&'a (dyn Fn(&str) + Send + Sync)>,
}

impl<'a> Recorder<'a> {
    /// A recorder for one manifest without an ambient ledger.
    ///
    /// Application boundaries may inject their selected ledger with
    /// [`Self::with_ledger`]. Keeping fieldnode out of this constructor makes
    /// a library drain independent of the caller's XDG state.
    #[must_use]
    pub fn for_manifest(manifest: &str) -> Self {
        Self {
            manifest: Some(manifest.to_owned()),
            ledger: None,
            job_done: Vec::new(),
            hook_reported: std::sync::atomic::AtomicBool::new(false),
            inner: None,
            warn: None,
        }
    }

    /// The optional ledger to write to.
    ///
    /// Both a [`crate::ledger::Ledger`] and an `Option<Ledger>` are accepted,
    /// so application boundaries can pass an optional explicitly selected
    /// store while existing callers can inject a concrete one.
    #[must_use]
    pub fn with_ledger(mut self, ledger: impl Into<Option<crate::ledger::Ledger>>) -> Self {
        self.ledger = ledger.into();
        self
    }

    /// The argv to run locally when a job reaches a terminal state, from
    /// `[hooks] job_done`.
    #[must_use]
    pub fn with_job_done(mut self, argv: Vec<String>) -> Self {
        self.job_done = argv;
        self
    }

    /// The face's own observer, called first so its output leads.
    #[must_use]
    pub fn with_inner(mut self, inner: &'a dyn DrainObserver) -> Self {
        self.inner = Some(inner);
        self
    }

    /// Where to report a ledger write, a hook, or a lost-job reclaim that
    /// failed.
    ///
    /// Absent, all three are silent here (the inner observer still hears about
    /// a failed reclaim): a cockpit has no stderr to print to, and none of
    /// them is worth ending a drain over.
    #[must_use]
    pub fn reporting_to(mut self, warn: &'a (dyn Fn(&str) + Send + Sync)) -> Self {
        self.warn = Some(warn);
        self
    }

    fn report(&self, message: &str) {
        if let Some(warn) = self.warn {
            warn(message);
        }
    }
}

impl std::fmt::Debug for Recorder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Recorder")
            .field("manifest", &self.manifest)
            .field("job_done", &self.job_done)
            .finish_non_exhaustive()
    }
}

impl DrainObserver for Recorder<'_> {
    fn placed(&self, outcome: &JobOutcome) {
        if let Some(inner) = self.inner {
            inner.placed(outcome);
        }
    }

    fn held(&self, reason: &str) {
        if let Some(inner) = self.inner {
            inner.held(reason);
        }
    }

    fn waiting(&self, index: usize, reason: &str) {
        if let Some(inner) = self.inner {
            inner.waiting(index, reason);
        }
    }

    fn reclaim_failed(&self, outcome: &JobOutcome, error: &JobClientError) {
        if let Some(inner) = self.inner {
            inner.reclaim_failed(outcome, error);
        }
        // Every time, not once like the hook: each line names a different
        // job whose slots are still held, which is the thing to go and fix.
        self.report(&format!(
            "could not reclaim the leases of lost job {} on {}: {error}",
            outcome.id, outcome.host
        ));
    }

    fn finished(&self, outcome: &JobOutcome) {
        if let Some(inner) = self.inner {
            inner.finished(outcome);
        }
        if let Some(ledger) = &self.ledger {
            let entry = crate::ledger::LedgerEntry::of(
                outcome,
                self.manifest.as_deref(),
                crate::ring::now_unix_ms(),
            );
            if let Err(error) = ledger.append(&entry) {
                self.report(&format!("could not write the ledger line: {error}"));
            }
        }
        if let Some(problem) = crate::inventory::fire_hook(
            &self.job_done,
            &[
                ("job_id", outcome.id.as_str()),
                ("host", &outcome.host),
                ("tag", outcome.tag.as_deref().unwrap_or("")),
                ("status", &outcome.status.to_string()),
            ],
        ) && !self
            .hook_reported
            .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            self.report(&problem);
        }
    }
}

/// An observer that does nothing.
#[derive(Debug, Clone, Copy, Default)]
pub struct SilentObserver;

impl DrainObserver for SilentObserver {}
