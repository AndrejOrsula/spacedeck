#[cfg(feature = "system")]
/// Cooperative cancellation shared by a sync watch and its active transfers.
///
/// The token is deliberately small and local to the sync layer. It does not
/// detach a process: a transfer observes it, kills its owned child, waits for
/// that child, and drains the bounded output readers before returning.
#[derive(Clone, Debug, Default)]
pub struct SyncCancellation {
    inner: std::sync::Arc<SyncCancellationState>,
}

#[cfg(feature = "system")]
#[derive(Debug)]
struct SyncCancellationState {
    cancelled: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

#[cfg(feature = "system")]
impl Default for SyncCancellationState {
    fn default() -> Self {
        Self {
            cancelled: std::sync::atomic::AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        }
    }
}

#[cfg(feature = "system")]
impl SyncCancellation {
    /// Creates a token in the active state.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Requests cancellation. Repeated requests are harmless.
    pub fn cancel(&self) {
        if !self
            .inner
            .cancelled
            .swap(true, std::sync::atomic::Ordering::Release)
        {
            self.inner.notify.notify_waiters();
        }
    }

    /// Whether cancellation has been requested.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.inner
            .cancelled
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(super) async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let notified = self.inner.notify.notified();
        tokio::pin!(notified);
        // Register before checking the flag again. Without this, a cancel
        // between constructing and first polling `notified` could be consumed
        // by `notify_waiters` while this future was still unregistered.
        let _ = notified.as_mut().enable();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}
