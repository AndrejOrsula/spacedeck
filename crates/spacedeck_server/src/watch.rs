//! Owned, bounded lifecycle for interactive server operations.
//!
//! A watch is a server operation with a caller-owned control identity.  The
//! identity is kept private and is required for every lifecycle mutation.  The
//! registry deliberately separates admission/state bookkeeping from the work
//! future: no registry lock is held while a runner performs network or process
//! I/O.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::time::Instant;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use spacedeck::job::JobId;

use crate::answers::PlanRequired;
use crate::state::{FaceError, Spacedeck};

// The lifecycle, kind, event and gang snapshot are core operation facts.
// Server response wrappers add only HTTP/MCP metadata (schema, lease and
// ownership); they must not grow a second semantic model.
use crate::state;
use spacedeck::contract::ErrorCode;
use spacedeck::jobs::JobClientError;
use spacedeck::ops::{
    GangWatchError, GangWatchSpec, ReadBounds, WatchControlId, WatchPolicy,
    WatchSurvivorCancellation, WatchWorkerExit,
};
pub use spacedeck::ops::{
    GangWatchMember, GangWatchSnapshot, WatchEvent, WatchKind, WatchLifecycle,
};
use spacedeck::run::{RunAuthorityPin, RunId, RunPermitState, RunRecord};
use spacedeck::schedule::ResumeError;
use spacedeck::sync::{Direction, SyncCancellation, Transfer};
use spacedeck::{contract, launch, ops, paths, schedule, sync, transport};
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::path::PathBuf;
use std::sync::MutexGuard;
use tokio::runtime::Handle;
use tokio::sync::{Notify, watch};
use tokio::time;

/// Client lease duration.  A heartbeat renews this lease while the operation
/// remains attached; expiration detaches it and never revives it.
pub const CLIENT_LEASE: Duration = Duration::from_secs(30);
/// Minimum interval between lease renewals from one client.
pub const HEARTBEAT_MIN_INTERVAL: Duration = Duration::from_secs(5);
/// Hard ceiling for active watches, regardless of configuration.
pub const MAX_ACTIVE_WATCHES: usize = 32;
/// Maximum terminal operations retained by the registry.
pub const MAX_TERMINAL_HISTORY: usize = 64;
/// Maximum age of a retained terminal operation.
pub const TERMINAL_RETENTION: Duration = Duration::from_secs(60);
/// Maximum event count retained by one operation.
pub const MAX_EVENTS: usize = 64;
/// Maximum UTF-8 text bytes retained by one operation's event ring.
pub const MAX_EVENT_BYTES: usize = 64 * 1024;

/// Compatibility name for server status wrappers.
pub type WatchState = WatchLifecycle;

/// A start request shared by the HTTP and MCP adapters.
///
/// `control_id` is a caller credential. It is accepted on this wire type so a
/// plan/confirm round trip can carry the same identity, but it is never copied
/// into status, audit, event or `Debug` output.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchStartRequest {
    /// Private caller identity. Reuse it when retrying the same start.
    /// 16-128 ASCII letters, digits, `.`, `_` or `-`, from a secure random
    /// source.
    #[schemars(length(min = 16, max = 128), regex(pattern = r"^[A-Za-z0-9._-]+$"))]
    pub control_id: String,
    /// Operation kind.
    pub kind: WatchKind,
    /// Configured push profile for a sync watch.
    pub profile: Option<String>,
    /// Existing gang identity for a gang watch.
    pub gang_id: Option<String>,
    /// Optional coordinated run selector for a gang watch. Omitted resolves a
    /// unique coordinated run, or uses legacy v1-only discovery when none exist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Optional host narrowing.
    pub hosts: Option<String>,
    /// Gang cancellation grace, captured before approval.
    pub grace_secs: Option<u32>,
    /// Gang polling interval. Values below one second are normalised.
    pub interval_secs: Option<u64>,
    /// Gang worker-exit policy, captured before approval.
    pub on_worker_exit: Option<WatchPolicy>,
    /// Explicit plan-only request.
    #[serde(default)]
    pub plan: bool,
    /// One-shot approval token.
    pub plan_token: Option<String>,
    /// Client supplied only on a confirmation round after the server's plan.
    pub snapshot: Option<GangWatchSnapshot>,
}

/// Private control credentials for an existing watch.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchControlRequest {
    /// Public operation identity.
    pub operation_id: String,
    /// Caller-private identity.
    /// 16-128 ASCII letters, digits, `.`, `_` or `-`, from a secure random
    /// source.
    #[schemars(length(min = 16, max = 128), regex(pattern = r"^[A-Za-z0-9._-]+$"))]
    pub control_id: String,
}

/// Private control credentials plus an event cursor.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchStatusRequest {
    /// Public operation identity.
    pub operation_id: String,
    /// Caller-private identity.
    /// 16-128 ASCII letters, digits, `.`, `_` or `-`, from a secure random
    /// source.
    #[schemars(length(min = 16, max = 128), regex(pattern = r"^[A-Za-z0-9._-]+$"))]
    pub control_id: String,
    /// Return events after this sequence number.
    #[serde(default)]
    pub after: u64,
}

impl Debug for WatchStartRequest {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WatchStartRequest")
            .field("control_id", &"[redacted]")
            .field("kind", &self.kind)
            .field("profile", &self.profile)
            .field("gang_id", &self.gang_id)
            .field("run_id", &self.run_id)
            .field("hosts", &self.hosts)
            .field("grace_secs", &self.grace_secs)
            .field("interval_secs", &self.interval_secs)
            .field("on_worker_exit", &self.on_worker_exit)
            .field("plan", &self.plan)
            .field("plan_token", &self.plan_token)
            .field("snapshot", &self.snapshot)
            .finish()
    }
}

/// A successful start response.
#[derive(Clone, Serialize, JsonSchema)]
pub struct WatchStarted {
    /// Answer schema.
    pub schema: &'static str,
    /// Success marker.
    pub ok: bool,
    /// Public operation identity.
    pub operation_id: String,
    /// Kind of operation.
    pub kind: WatchKind,
    /// Current lifecycle state.
    pub state: WatchState,
    /// Private identity to retain for heartbeat/status/stop and retries.
    pub control_id: String,
    /// Seconds in the client lease.
    pub lease_secs: u64,
    /// Safe human-readable summary.
    pub summary: String,
    /// Whether this was an idempotent retry of an existing operation.
    pub idempotent: bool,
    /// Immutable gang facts, when this is a gang watch.
    pub snapshot: Option<GangWatchSnapshot>,
}

/// The plan-or-start answer returned by a watch start adapter.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(extend("type" = "object"))]
#[serde(untagged)]
pub enum WatchStartAnswer {
    /// The request was admitted to the approval rail but did no work.
    Plan(PlanRequired),
    /// The operation was admitted and its runner was started.
    Started(WatchStarted),
}

impl Debug for WatchStarted {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WatchStarted")
            .field("schema", &self.schema)
            .field("ok", &self.ok)
            .field("operation_id", &self.operation_id)
            .field("kind", &self.kind)
            .field("state", &self.state)
            .field("control_id", &"[redacted]")
            .field("lease_secs", &self.lease_secs)
            .field("summary", &self.summary)
            .field("idempotent", &self.idempotent)
            .field("snapshot", &self.snapshot)
            .finish()
    }
}

/// Public lifecycle and event status.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct WatchStatus {
    /// Answer schema.
    pub schema: &'static str,
    /// Success marker.
    pub ok: bool,
    /// Public operation identity.
    pub operation_id: String,
    /// Kind of operation.
    pub kind: WatchKind,
    /// Current lifecycle state.
    pub state: WatchState,
    /// Whether this call still has an attached lease.
    pub attached: bool,
    /// Whole seconds until the lease expires, when attached.
    pub lease_remaining_secs: Option<u64>,
    /// Whole seconds until another heartbeat may renew, when applicable.
    pub heartbeat_after_secs: Option<u64>,
    /// Events after the requested sequence, bounded by the ring.
    pub events: Vec<WatchEvent>,
    /// Whether event history was dropped or visibly truncated.
    pub events_truncated: bool,
    /// Safe operation summary.
    pub summary: String,
    /// Terminal error, if one occurred. Never contains the control identity.
    pub error: Option<String>,
    /// Immutable gang facts, when this is a gang watch.
    pub snapshot: Option<GangWatchSnapshot>,
}

/// The result a runner reports when it ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchRunOutcome {
    /// Work completed successfully.
    Completed {
        /// Safe completion summary emitted as a progress event.
        summary: String,
    },
    /// Work failed and should remain visibly failed.
    Failed {
        /// Failure detail safe to retain in the owned status record.
        error: String,
    },
    /// Work observed the explicit stop request.
    Cancelled {
        /// Safe cancellation summary emitted as a progress event.
        summary: String,
    },
}

/// Cooperative cancellation for a runner.
#[derive(Clone)]
pub struct WatchCancellation {
    cancelled: Arc<AtomicBool>,
    detached: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl Debug for WatchCancellation {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WatchCancellation")
            .field("cancelled", &self.is_cancelled())
            .field("attached", &self.is_attached())
            .finish()
    }
}

impl WatchCancellation {
    fn new() -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            detached: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Requests runner cancellation. Repeated calls are harmless.
    pub fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::AcqRel) {
            self.notify.notify_waiters();
        }
    }

    /// Whether explicit cancellation was requested.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Whether the client lease still promises attached supervision.
    #[must_use]
    pub fn is_attached(&self) -> bool {
        !self.detached.load(Ordering::Acquire)
    }

    /// Waits until cancellation or lease detachment.
    pub async fn cancelled(&self) {
        if self.is_cancelled() || !self.is_attached() {
            return;
        }
        let notified = self.notify.notified();
        if self.is_cancelled() || !self.is_attached() {
            return;
        }
        notified.await;
    }

    fn detach(&self) {
        if !self.detached.swap(true, Ordering::AcqRel) {
            self.notify.notify_waiters();
        }
    }
}

/// Future returned by a server watch runner.
pub type WatchFuture = Pin<Box<dyn Future<Output = WatchRunOutcome> + Send + 'static>>;
/// Work factory installed after a watch has passed admission and approval.
pub type WatchRunner = Box<dyn FnOnce(WatchContext) -> WatchFuture + Send + 'static>;

fn lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, WatchError> {
    mutex.lock().map_err(|_| WatchError::Unavailable)
}

/// Context passed to a runner.  Emitting an event never waits on the registry
/// and therefore cannot hold a registry lock across runner work.
pub struct WatchContext {
    /// Cooperative stop and attachment state.
    pub cancellation: WatchCancellation,
    emitter: WatchEmitter,
}

impl Debug for WatchContext {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WatchContext")
            .field("cancellation", &self.cancellation)
            .field("emitter", &"[internal]")
            .finish()
    }
}

impl WatchContext {
    /// Appends a bounded progress event.
    pub fn event(&self, kind: impl Into<String>, text: impl Into<String>) {
        self.emitter
            .emit(kind.into(), text.into(), false, None, None);
    }

    /// Appends a core event while retaining its structured payload.
    pub fn event_from_core(&self, event: WatchEvent) {
        self.emitter.emit(
            event.kind,
            event.text,
            event.truncated,
            event.worker_exit,
            event.survivor_cancellation,
        );
    }
}

#[derive(Clone)]
struct WatchEmitter {
    id: String,
    registry: Weak<RegistryInner>,
}

impl WatchEmitter {
    fn emit(
        &self,
        kind: String,
        text: String,
        source_truncated: bool,
        worker_exit: Option<WatchWorkerExit>,
        survivor_cancellation: Option<WatchSurvivorCancellation>,
    ) {
        let Some(registry) = self.registry.upgrade() else {
            return;
        };
        registry.emit(
            &self.id,
            kind,
            text,
            source_truncated,
            worker_exit,
            survivor_cancellation,
        );
    }
}

struct Operation {
    id: String,
    kind: WatchKind,
    /// Private caller credential. Never include this in a derived `Debug`.
    control_id: String,
    /// Private effective request material, which may contain secret values.
    fingerprint: serde_json::Value,
    summary: String,
    snapshot: Option<GangWatchSnapshot>,
    cancellation: WatchCancellation,
    state: Mutex<OperationState>,
}

struct OperationState {
    state: WatchState,
    lease_deadline: Instant,
    last_heartbeat: Instant,
    events: VecDeque<WatchEvent>,
    event_bytes: usize,
    next_sequence: u64,
    dropped_events: u64,
    dropped_bytes: u64,
    event_truncated: bool,
    error: Option<String>,
    finished_at: Option<Instant>,
    runner_started: bool,
}

/// Whether a watch start spawned a runner that must observe cancellation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RunnerStart {
    /// A runner task was started for the operation.
    Started,
    /// No runner was supplied; the operation has nothing to stop.
    Absent,
}

impl Operation {
    fn new(
        id: String,
        kind: WatchKind,
        control_id: String,
        fingerprint: serde_json::Value,
        summary: String,
        snapshot: Option<GangWatchSnapshot>,
    ) -> Self {
        let now = Instant::now();
        Self {
            id,
            kind,
            control_id,
            fingerprint,
            summary,
            snapshot,
            cancellation: WatchCancellation::new(),
            state: Mutex::new(OperationState {
                state: WatchState::Starting,
                lease_deadline: now + CLIENT_LEASE,
                last_heartbeat: now,
                events: VecDeque::new(),
                event_bytes: 0,
                next_sequence: 1,
                dropped_events: 0,
                dropped_bytes: 0,
                event_truncated: false,
                error: None,
                finished_at: None,
                runner_started: false,
            }),
        }
    }

    fn status(&self, after: u64, now: Instant) -> Result<WatchStatus, WatchError> {
        let state = lock(&self.state)?;
        let lease_remaining_secs = if state.state.attached() && now < state.lease_deadline {
            Some(state.lease_deadline.duration_since(now).as_secs())
        } else {
            None
        };
        let heartbeat_after_secs = if state.state.attached()
            && now.saturating_duration_since(state.last_heartbeat) < HEARTBEAT_MIN_INTERVAL
        {
            Some(
                HEARTBEAT_MIN_INTERVAL
                    .saturating_sub(now.saturating_duration_since(state.last_heartbeat))
                    .as_secs(),
            )
        } else {
            None
        };
        Ok(WatchStatus {
            schema: contract::SCHEMA,
            ok: true,
            operation_id: self.id.clone(),
            kind: self.kind,
            state: state.state,
            attached: state.state.attached() && !self.cancellation.detached.load(Ordering::Acquire),
            lease_remaining_secs,
            heartbeat_after_secs,
            events: state
                .events
                .iter()
                .filter(|event| event.sequence > after)
                .cloned()
                .collect(),
            events_truncated: state.event_truncated
                || state.dropped_events != 0
                || state.dropped_bytes != 0,
            summary: self.summary.clone(),
            error: state.error.clone(),
            snapshot: self.snapshot.clone(),
        })
    }

    fn mark_running(&self, runner: RunnerStart) -> Result<(), WatchError> {
        let mut state = lock(&self.state)?;
        if state.state == WatchState::Starting {
            state.state = WatchState::Running;
        }
        state.runner_started = matches!(runner, RunnerStart::Started);
        Ok(())
    }

    /// Detaches the watch when its client lease has run out at `now`, deciding
    /// and acting under one lock.
    ///
    /// The reaper used to read the expiry, release the lock and then detach
    /// unconditionally. A heartbeat that sampled its clock just before the
    /// deadline could take the lock in between, renew the lease and answer
    /// `Renewed` — and the reaper then detached the watch it had just renewed.
    /// Re-reading the deadline under the same lock that detaches makes
    /// the two orders the only outcomes: renewed and attached, or expired and
    /// refused to the late heartbeat.
    fn mark_detached_if_expired(&self, now: Instant) -> Result<bool, WatchError> {
        let mut state = lock(&self.state)?;
        if state.state.is_terminal() || !state.state.attached() || now < state.lease_deadline {
            return Ok(false);
        }
        self.detach_locked(&mut state, now);
        Ok(true)
    }

    /// Ends supervision of an attached watch whose lease has run out. The
    /// caller holds the state lock and has checked that the watch is attached
    /// and its deadline has passed.
    fn detach_locked(&self, state: &mut OperationState, now: Instant) {
        state.state = match self.kind {
            WatchKind::Sync => WatchState::Expired,
            WatchKind::Gang => WatchState::Unsupervised,
        };
        state.finished_at = Some(now);
        self.cancellation.detach();
    }

    fn request_stop(&self) -> Result<StopDecision, WatchError> {
        let mut state = lock(&self.state)?;
        if state.state.is_terminal() {
            return Ok(StopDecision::AlreadyTerminal);
        }
        if self.kind == WatchKind::Gang {
            // Stopping a gang watch detaches supervision. Ranks remain under
            // their target-side job owners, and the approved worker policy is
            // no longer allowed to cancel survivors after this transition.
            self.cancellation.detach();
            if state.runner_started {
                state.state = WatchState::Detached;
                state.finished_at = Some(Instant::now());
                return Ok(StopDecision::DetachedRunner);
            }
            state.state = WatchState::Detached;
            state.finished_at = Some(Instant::now());
            return Ok(StopDecision::DetachedFinished);
        }
        self.cancellation.cancel();
        if state.runner_started {
            state.state = WatchState::Stopping;
            Ok(StopDecision::Runner)
        } else {
            state.state = WatchState::Cancelled;
            state.finished_at = Some(Instant::now());
            Ok(StopDecision::Finished)
        }
    }

    fn heartbeat(&self) -> Result<HeartbeatDecision, WatchError> {
        let now = Instant::now();
        let mut state = lock(&self.state)?;
        if state.state.is_terminal() || !state.state.attached() {
            return Ok(HeartbeatDecision::NotAttached);
        }
        if now >= state.lease_deadline {
            self.detach_locked(&mut state, now);
            return Ok(HeartbeatDecision::Expired);
        }
        let since = now.saturating_duration_since(state.last_heartbeat);
        if since < HEARTBEAT_MIN_INTERVAL {
            return Ok(HeartbeatDecision::TooSoon(
                HEARTBEAT_MIN_INTERVAL.saturating_sub(since),
            ));
        }
        state.last_heartbeat = now;
        state.lease_deadline = now + CLIENT_LEASE;
        Ok(HeartbeatDecision::Renewed)
    }

    fn finish(&self, outcome: WatchRunOutcome) -> Result<(), WatchError> {
        let mut state = lock(&self.state)?;
        if state.state.is_terminal() {
            return Ok(());
        }
        match outcome {
            WatchRunOutcome::Completed { summary } => {
                state.state = WatchState::Completed;
                state.finished_at = Some(Instant::now());
                if !summary.is_empty() {
                    // The operation summary remains fixed for idempotent start
                    // identity. Progress/failure detail belongs in an event.
                    drop(state);
                    self.emit("completed".to_owned(), summary);
                    return Ok(());
                }
            }
            WatchRunOutcome::Failed { error } => {
                state.state = WatchState::Failed;
                state.error = Some(bound_text(error).text);
            }
            WatchRunOutcome::Cancelled { summary } => {
                state.state = WatchState::Cancelled;
                state.finished_at = Some(Instant::now());
                if !summary.is_empty() {
                    drop(state);
                    self.emit("cancelled".to_owned(), summary);
                    return Ok(());
                }
            }
        }
        state.finished_at = Some(Instant::now());
        Ok(())
    }

    fn emit(&self, kind: String, text: String) {
        self.emit_details(kind, text, false, None, None);
    }

    fn emit_details(
        &self,
        kind: String,
        text: String,
        source_truncated: bool,
        worker_exit: Option<WatchWorkerExit>,
        survivor_cancellation: Option<WatchSurvivorCancellation>,
    ) {
        let fixed_bytes =
            event_fixed_bytes(&kind, worker_exit.as_ref(), survivor_cancellation.as_ref());
        let BoundedText {
            text,
            truncated: text_truncated,
        } = if fixed_bytes <= MAX_EVENT_BYTES {
            bound_text_to(text, MAX_EVENT_BYTES - fixed_bytes)
        } else {
            BoundedText {
                truncated: !text.is_empty(),
                text: String::new(),
            }
        };
        let truncated = source_truncated || text_truncated;
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let sequence = state.next_sequence;
        state.next_sequence = state.next_sequence.saturating_add(1);
        let event = WatchEvent {
            sequence,
            kind,
            text,
            truncated,
            worker_exit,
            survivor_cancellation,
        };
        if event.truncated {
            state.event_truncated = true;
        }
        if fixed_bytes <= MAX_EVENT_BYTES {
            state.event_bytes = state
                .event_bytes
                .saturating_add(fixed_bytes.saturating_add(event.text.len()));
            state.events.push_back(event);
            while state.events.len() > MAX_EVENTS || state.event_bytes > MAX_EVENT_BYTES {
                let Some(old) = state.events.pop_front() else {
                    break;
                };
                state.event_bytes = state.event_bytes.saturating_sub(event_total_bytes(&old));
                state.dropped_events = state.dropped_events.saturating_add(1);
                state.dropped_bytes = state
                    .dropped_bytes
                    .saturating_add(event_total_bytes(&old) as u64);
            }
        } else {
            // Structured identities remain exact in the live core event, but
            // this server ring cannot retain one whose fixed payload exceeds
            // its total byte budget.
            state.dropped_events = state.dropped_events.saturating_add(1);
        }
    }
}

enum StopDecision {
    AlreadyTerminal,
    Runner,
    DetachedRunner,
    Finished,
    DetachedFinished,
}

enum HeartbeatDecision {
    Renewed,
    Expired,
    NotAttached,
    TooSoon(Duration),
}

struct RegistryState {
    active: HashMap<String, Arc<Operation>>,
    by_control: HashMap<String, String>,
    terminal: VecDeque<Arc<Operation>>,
}

struct RegistryInner {
    limit: usize,
    state: Mutex<RegistryState>,
}

impl RegistryInner {
    fn emit(
        &self,
        id: &str,
        kind: String,
        text: String,
        source_truncated: bool,
        worker_exit: Option<WatchWorkerExit>,
        survivor_cancellation: Option<WatchSurvivorCancellation>,
    ) {
        let Ok(state) = self.state.lock() else {
            return;
        };
        let operation = state.active.get(id).cloned().or_else(|| {
            state
                .terminal
                .iter()
                .find(|operation| operation.id == id)
                .cloned()
        });
        if let Some(operation) = operation {
            operation.emit_details(
                kind,
                text,
                source_truncated,
                worker_exit,
                survivor_cancellation,
            );
        }
    }

    fn finish(&self, id: &str, outcome: WatchRunOutcome) {
        let Ok(state) = self.state.lock() else {
            return;
        };
        let Some(operation) = state.active.get(id).cloned() else {
            return;
        };
        drop(state);
        if operation.finish(outcome).is_err() {
            return;
        }
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if !state
            .active
            .remove(id)
            .is_some_and(|active| Arc::ptr_eq(&active, &operation))
        {
            return;
        }
        state.terminal.push_back(operation);
        while state.terminal.len() > MAX_TERMINAL_HISTORY {
            if let Some(old) = state.terminal.pop_front() {
                remove_control_if_matches(&mut state.by_control, &old);
            }
        }
    }

    fn reap(&self, now: Instant) {
        let Ok(state) = self.state.lock() else {
            return;
        };
        let active: Vec<_> = state.active.values().cloned().collect();
        drop(state);
        for operation in active {
            if operation.mark_detached_if_expired(now).unwrap_or(false) {
                operation.emit(
                    "detached".to_owned(),
                    "client lease expired; supervision is detached".to_owned(),
                );
            }
        }

        let Ok(mut state) = self.state.lock() else {
            return;
        };
        loop {
            let old = {
                let Some(operation) = state.terminal.front() else {
                    break;
                };
                let Ok(operation_state) = operation.state.lock() else {
                    break;
                };
                operation_state.finished_at.is_some_and(|finished| {
                    now.saturating_duration_since(finished) >= TERMINAL_RETENTION
                })
            };
            if !old {
                break;
            }
            if let Some(old) = state.terminal.pop_front() {
                remove_control_if_matches(&mut state.by_control, &old);
            }
        }
    }
}

fn remove_control_if_matches(by_control: &mut HashMap<String, String>, operation: &Operation) {
    if by_control
        .get(&operation.control_id)
        .is_some_and(|id| id == &operation.id)
    {
        by_control.remove(&operation.control_id);
    }
}

/// Bounded operation registry shared by server faces.
#[derive(Clone)]
pub struct WatchRegistry {
    inner: Arc<RegistryInner>,
}

impl Debug for WatchRegistry {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let Ok(state) = self.inner.state.lock() else {
            return formatter
                .debug_struct("WatchRegistry")
                .field("limit", &self.inner.limit)
                .field("state", &"unavailable")
                .finish();
        };
        formatter
            .debug_struct("WatchRegistry")
            .field("limit", &self.inner.limit)
            .field("active", &state.active.len())
            .field("terminal", &state.terminal.len())
            .finish()
    }
}

/// Errors from admission and lifecycle controls.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WatchError {
    /// The configured or requested control identity is not usable.
    ///
    /// The message is the rule, not a guess at which part of it was broken:
    /// it said "empty, too long or contains control whitespace", which a
    /// two-character identity is none of, and the rule itself was nowhere an
    /// agent could read it. It never echoes the identity, which is a
    /// credential.
    #[error("invalid watch control identity: use 16-128 ASCII letters, digits, '.', '_' or '-'")]
    InvalidControl,
    /// The active watch cap is full.
    #[error("active watch limit reached ({limit})")]
    Capacity {
        /// Configured active-operation limit.
        limit: usize,
    },
    /// A control identity already owns another effective operation.
    #[error("watch control identity already owns a different operation")]
    ControlConflict,
    /// The operation does not exist in active or retained terminal state.
    #[error("watch operation was not found")]
    NotFound,
    /// The control identity did not own the operation.
    #[error("watch operation is owned by another caller")]
    NotOwner,
    /// A watch mutex was poisoned and its contents are unavailable.
    #[error("watch state is unavailable")]
    Unavailable,
    /// Heartbeat arrived before the minimum interval.
    #[error("heartbeat arrived too soon; retry in {retry_after_ms} ms")]
    TooSoon {
        /// Minimum delay before renewal.
        retry_after_ms: u64,
    },
}

/// The result of starting a watch.
#[derive(Debug, Clone)]
pub struct StartResult {
    /// Public start answer.
    pub started: WatchStarted,
    /// Whether the caller supplied a new admission.
    pub newly_admitted: bool,
}

impl WatchRegistry {
    /// Creates a registry and starts its independent lease/history reaper when
    /// a Tokio runtime is available.
    #[must_use]
    pub fn new(configured_limit: usize) -> Self {
        let inner = Arc::new(RegistryInner {
            limit: configured_limit.min(MAX_ACTIVE_WATCHES),
            state: Mutex::new(RegistryState {
                active: HashMap::new(),
                by_control: HashMap::new(),
                terminal: VecDeque::new(),
            }),
        });
        if let Ok(handle) = Handle::try_current() {
            let weak = Arc::downgrade(&inner);
            handle.spawn(async move {
                loop {
                    time::sleep(Duration::from_secs(1)).await;
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    inner.reap(Instant::now());
                }
            });
        }
        Self { inner }
    }

    /// Configured active limit after the hard ceiling.
    #[must_use]
    pub fn limit(&self) -> usize {
        self.inner.limit
    }

    /// Atomically admits a new operation or returns the existing idempotent
    /// operation for the same private control identity and effective input.
    ///
    /// The runner is constructed and spawned after the registry lock is
    /// released. The closure is never invoked for an idempotent retry.
    ///
    /// # Errors
    ///
    /// Returns [`WatchError::InvalidControl`] for an invalid caller identity,
    /// [`WatchError::Capacity`] when the active limit is full,
    /// [`WatchError::ControlConflict`] when the identity retries different
    /// inputs, [`WatchError::NotFound`] when a retained retry target vanished,
    /// or [`WatchError::Unavailable`] when registry state is poisoned.
    pub fn start(
        &self,
        control_id: String,
        kind: WatchKind,
        fingerprint: serde_json::Value,
        summary: String,
        snapshot: Option<GangWatchSnapshot>,
        runner: Option<WatchRunner>,
    ) -> Result<StartResult, WatchError> {
        validate_control(&control_id)?;
        let (operation, runner) = {
            let mut state = lock(&self.inner.state)?;
            if let Some(existing) = existing_start(&state, &control_id, kind, &fingerprint)? {
                return Ok(existing);
            }
            let operation = admit_operation(
                &mut state,
                self.inner.limit,
                kind,
                control_id,
                fingerprint,
                summary,
                snapshot,
            )?;
            (operation, runner)
        };

        operation.emit(
            "started".to_owned(),
            "watch admitted and awaiting runner".to_owned(),
        );
        start_runner(&self.inner, &operation, runner)?;
        Ok(StartResult {
            started: started_view(&operation, false)?,
            newly_admitted: true,
        })
    }

    /// Returns an idempotent owned operation before approval is attempted.
    ///
    /// This closes the retry path where a first start needed a plan because
    /// its host count exceeded the automatic-confirmation ceiling. A later
    /// retry has no reusable token, so it must still find the same operation
    /// rather than minting an unrelated second plan.
    ///
    /// # Errors
    ///
    /// Returns [`WatchError::InvalidControl`] for an invalid caller identity,
    /// [`WatchError::ControlConflict`] for different effective inputs, or
    /// [`WatchError::NotFound`] when the retained operation vanished, or
    /// [`WatchError::Unavailable`] when registry or operation state is poisoned.
    pub fn existing(
        &self,
        control_id: &str,
        kind: WatchKind,
        fingerprint: &serde_json::Value,
    ) -> Result<Option<StartResult>, WatchError> {
        validate_control(control_id)?;
        let state = lock(&self.inner.state)?;
        let Some(existing_id) = state.by_control.get(control_id) else {
            return Ok(None);
        };
        let operation = state
            .active
            .get(existing_id)
            .cloned()
            .or_else(|| {
                state
                    .terminal
                    .iter()
                    .find(|operation| operation.id == existing_id.as_str())
                    .cloned()
            })
            .ok_or(WatchError::NotFound)?;
        if operation.kind != kind || operation.fingerprint != *fingerprint {
            return Err(WatchError::ControlConflict);
        }
        Ok(Some(StartResult {
            started: started_view(&operation, true)?,
            newly_admitted: false,
        }))
    }

    /// Renews an owned operation's lease, subject to the five-second floor.
    ///
    /// # Errors
    ///
    /// Returns [`WatchError::InvalidControl`] or [`WatchError::NotFound`] for
    /// invalid ownership credentials, [`WatchError::NotOwner`] for another
    /// caller's operation, [`WatchError::TooSoon`] before the renewal floor,
    /// or [`WatchError::Unavailable`] when watch state is poisoned.
    pub fn heartbeat(
        &self,
        operation_id: &str,
        control_id: &str,
    ) -> Result<WatchStatus, WatchError> {
        let operation = self.find_owned(operation_id, control_id)?;
        match operation.heartbeat()? {
            HeartbeatDecision::Renewed
            | HeartbeatDecision::Expired
            | HeartbeatDecision::NotAttached => operation.status(0, Instant::now()),
            HeartbeatDecision::TooSoon(duration) => Err(WatchError::TooSoon {
                retry_after_ms: u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
            }),
        }
    }

    /// Reads owned operation status and bounded events.
    ///
    /// # Errors
    ///
    /// Returns [`WatchError::InvalidControl`] or [`WatchError::NotFound`] for
    /// invalid ownership credentials, [`WatchError::NotOwner`] for another
    /// caller's operation, or [`WatchError::Unavailable`] when watch state is
    /// poisoned.
    pub fn status(
        &self,
        operation_id: &str,
        control_id: &str,
        after: u64,
    ) -> Result<WatchStatus, WatchError> {
        let operation = self.find_owned(operation_id, control_id)?;
        operation.status(after, Instant::now())
    }

    /// Requests an owned operation to stop.  A terminal operation returns its
    /// retained terminal status, which makes repeated stop calls idempotent.
    ///
    /// # Errors
    ///
    /// Returns [`WatchError::InvalidControl`] or [`WatchError::NotFound`] for
    /// invalid ownership credentials, [`WatchError::NotOwner`] for another
    /// caller's operation, or [`WatchError::Unavailable`] when watch state is
    /// poisoned.
    pub fn stop(&self, operation_id: &str, control_id: &str) -> Result<WatchStatus, WatchError> {
        let operation = self.find_owned(operation_id, control_id)?;
        match operation.request_stop()? {
            StopDecision::AlreadyTerminal => {}
            StopDecision::Runner => operation.emit(
                "stopping".to_owned(),
                "stop requested; runner cleanup is in progress".to_owned(),
            ),
            StopDecision::DetachedRunner => operation.emit(
                "detached".to_owned(),
                "gang supervision detached; ranks remain running".to_owned(),
            ),
            StopDecision::Finished => {
                operation.emit("cancelled".to_owned(), "watch stopped".to_owned());
                self.inner.finish(
                    operation_id,
                    WatchRunOutcome::Cancelled {
                        summary: String::new(),
                    },
                );
            }
            StopDecision::DetachedFinished => {
                operation.emit(
                    "detached".to_owned(),
                    "gang supervision detached; ranks remain running".to_owned(),
                );
                self.inner.finish(
                    operation_id,
                    WatchRunOutcome::Cancelled {
                        summary: String::new(),
                    },
                );
            }
        }
        operation.status(0, Instant::now())
    }

    fn find_owned(
        &self,
        operation_id: &str,
        control_id: &str,
    ) -> Result<Arc<Operation>, WatchError> {
        validate_control(control_id)?;
        let state = lock(&self.inner.state)?;
        let operation = state
            .active
            .get(operation_id)
            .cloned()
            .or_else(|| {
                state
                    .terminal
                    .iter()
                    .find(|operation| operation.id == operation_id)
                    .cloned()
            })
            .ok_or(WatchError::NotFound)?;
        if operation.control_id != control_id {
            return Err(WatchError::NotOwner);
        }
        Ok(operation)
    }
}

fn existing_start(
    state: &RegistryState,
    control_id: &str,
    kind: WatchKind,
    fingerprint: &serde_json::Value,
) -> Result<Option<StartResult>, WatchError> {
    let Some(existing_id) = state.by_control.get(control_id) else {
        return Ok(None);
    };
    let existing = state
        .active
        .get(existing_id)
        .cloned()
        .or_else(|| {
            state
                .terminal
                .iter()
                .find(|operation| operation.id == *existing_id)
                .cloned()
        })
        .ok_or(WatchError::NotFound)?;
    if existing.kind != kind || existing.fingerprint != *fingerprint {
        return Err(WatchError::ControlConflict);
    }
    Ok(Some(StartResult {
        started: started_view(&existing, true)?,
        newly_admitted: false,
    }))
}

fn admit_operation(
    state: &mut RegistryState,
    limit: usize,
    kind: WatchKind,
    control_id: String,
    fingerprint: serde_json::Value,
    summary: String,
    snapshot: Option<GangWatchSnapshot>,
) -> Result<Arc<Operation>, WatchError> {
    if limit == 0 || state.active.len() >= limit {
        return Err(WatchError::Capacity { limit });
    }
    let operation = Arc::new(Operation::new(
        JobId::mint().to_string(),
        kind,
        control_id.clone(),
        fingerprint,
        summary,
        snapshot,
    ));
    state.by_control.insert(control_id, operation.id.clone());
    state
        .active
        .insert(operation.id.clone(), Arc::clone(&operation));
    Ok(operation)
}

fn start_runner(
    registry: &Arc<RegistryInner>,
    operation: &Arc<Operation>,
    runner: Option<WatchRunner>,
) -> Result<(), WatchError> {
    let Some(runner) = runner else {
        return operation.mark_running(RunnerStart::Absent);
    };
    let context = WatchContext {
        cancellation: operation.cancellation.clone(),
        emitter: WatchEmitter {
            id: operation.id.clone(),
            registry: Arc::downgrade(registry),
        },
    };
    operation.mark_running(RunnerStart::Started)?;
    let weak = Arc::downgrade(registry);
    let id = operation.id.clone();
    if let Ok(handle) = Handle::try_current() {
        handle.spawn(async move {
            let outcome = runner(context).await;
            if let Some(registry) = weak.upgrade() {
                registry.finish(&id, outcome);
            }
        });
    } else {
        let outcome = WatchRunOutcome::Failed {
            error: "watch runner requires a Tokio runtime".to_owned(),
        };
        operation.finish(outcome.clone())?;
        registry.finish(&operation.id, outcome);
    }
    Ok(())
}

fn validate_control(control_id: &str) -> Result<(), WatchError> {
    WatchControlId::try_new(control_id.to_owned())
        .map(|_| ())
        .map_err(|_| WatchError::InvalidControl)
}

fn started_view(operation: &Operation, idempotent: bool) -> Result<WatchStarted, WatchError> {
    let state = lock(&operation.state)?.state;
    Ok(WatchStarted {
        schema: contract::SCHEMA,
        ok: true,
        operation_id: operation.id.clone(),
        kind: operation.kind,
        state,
        control_id: operation.control_id.clone(),
        lease_secs: CLIENT_LEASE.as_secs(),
        summary: operation.summary.clone(),
        idempotent,
        snapshot: operation.snapshot.clone(),
    })
}

/// Event text after applying a byte budget.
#[derive(Debug)]
struct BoundedText {
    /// The kept text, cut on a UTF-8 character boundary.
    text: String,
    /// Whether any bytes were removed.
    truncated: bool,
}

/// Truncates one event while preserving valid UTF-8 and makes the truncation
/// observable to clients.
fn bound_text(text: String) -> BoundedText {
    bound_text_to(text, MAX_EVENT_BYTES)
}

/// Truncates one event text to a caller-supplied byte budget while preserving
/// valid UTF-8.
fn bound_text_to(text: String, max_bytes: usize) -> BoundedText {
    if text.len() <= max_bytes {
        return BoundedText {
            text,
            truncated: false,
        };
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    BoundedText {
        text: text[..end].to_owned(),
        truncated: true,
    }
}

/// Bytes that cannot be shortened without losing a structured watch identity.
fn event_fixed_bytes(
    kind: &str,
    worker_exit: Option<&WatchWorkerExit>,
    survivor_cancellation: Option<&WatchSurvivorCancellation>,
) -> usize {
    kind.len()
        .saturating_add(worker_exit.map_or(0, |worker| {
            worker
                .job_id
                .len()
                .saturating_add(worker.host.len())
                .saturating_add(worker.status.len())
                .saturating_add(worker.rank.map_or(0, |rank| rank.to_string().len()))
        }))
        .saturating_add(survivor_cancellation.map_or(0, |cancel| {
            cancel
                .job_id
                .len()
                .saturating_add(cancel.host.len())
                .saturating_add(cancel.outcome.len())
        }))
}

fn event_total_bytes(event: &WatchEvent) -> usize {
    event_fixed_bytes(
        &event.kind,
        event.worker_exit.as_ref(),
        event.survivor_cancellation.as_ref(),
    )
    .saturating_add(event.text.len())
}

#[derive(Clone)]
struct CoordinatedWatchBinding {
    manifest_id: String,
    run_id: Option<RunId>,
    authority_pin: RunAuthorityPin,
    catalog_run_ids: Vec<RunId>,
}

/// Prepared, approved-input work for one server watch.
pub struct PreparedWatch {
    /// Kind of operation.
    pub kind: WatchKind,
    /// Safe human-readable operation summary.
    pub summary: String,
    /// Host-set expression bound by the approval.
    pub on: String,
    /// Resolved hosts bound by the approval.
    pub hosts: Vec<spacedeck::Host>,
    /// Effective request material retained privately by the plan and registry.
    pub fingerprint: serde_json::Value,
    /// Gang facts captured before approval, when applicable.
    pub snapshot: Option<GangWatchSnapshot>,
    /// Coordinated identity/pin/catalog captured for a gang approval.
    run_binding: Option<CoordinatedWatchBinding>,
    /// Runner installed after approval.
    pub runner: WatchRunner,
}

/// Starts a server watch through the shared plan/confirm gate.
///
/// Gang membership is read before the gate so a confirmation token binds the
/// concrete workers and policy it approved. The registry owns the runner after
/// this function returns; no network or process operation runs under its lock.
///
/// # Errors
///
/// Returns a [`FaceError`] when request validation, host or gang preparation,
/// approval, or registry admission fails.
pub async fn start(
    deck: &Spacedeck,
    request: WatchStartRequest,
) -> Result<WatchStartAnswer, FaceError> {
    if request.plan && request.plan_token.is_some() {
        return Err(FaceError::refused(
            "a watch plan request cannot also consume a plan token",
        ));
    }
    let prepared = prepare(deck, &request).await?;
    revalidate_coordinated_binding(deck, prepared.run_binding.as_ref()).await?;
    if !request.plan
        && request.plan_token.is_none()
        && let Some(existing) = deck
            .watch_registry()
            .existing(&request.control_id, prepared.kind, &prepared.fingerprint)
            .map_err(registry_error)?
    {
        return Ok(WatchStartAnswer::Started(existing.started));
    }
    let names: Vec<String> = prepared
        .hosts
        .iter()
        .map(|host| host.name.clone())
        .collect();
    let gate = crate::state::Gate {
        face: deck.face(),
        action: "watch",
        token: request.plan_token.as_deref(),
        summary: &prepared.summary,
        on: &prepared.on,
        argv: match prepared.kind {
            WatchKind::Sync => vec![
                "watch".to_owned(),
                "sync".to_owned(),
                request.profile.clone().unwrap_or_default(),
            ],
            WatchKind::Gang => vec![
                "watch".to_owned(),
                "gang".to_owned(),
                request.gang_id.clone().unwrap_or_default(),
                prepared
                    .run_binding
                    .as_ref()
                    .and_then(|binding| binding.run_id.as_ref())
                    .map_or_else(String::new, |run_id| run_id.as_str().to_owned()),
            ],
        },
        hosts: &names,
        payload: prepared.fingerprint.clone(),
        plan_only: false,
    };
    if let Some(mut plan) = deck.gate_with_plan(&gate, request.plan)? {
        plan.run_id = prepared
            .run_binding
            .as_ref()
            .and_then(|binding| binding.run_id.as_ref())
            .map(|run_id| run_id.as_str().to_owned());
        return Ok(WatchStartAnswer::Plan(plan));
    }
    let started = deck
        .watch_registry()
        .start(
            request.control_id,
            prepared.kind,
            prepared.fingerprint,
            prepared.summary,
            prepared.snapshot,
            Some(prepared.runner),
        )
        .map_err(registry_error)?;
    Ok(WatchStartAnswer::Started(started.started))
}

/// Translates a registry failure into the common server error shape.
#[must_use]
pub fn registry_error(error: WatchError) -> FaceError {
    match error {
        other @ WatchError::NotFound => FaceError::coded(ErrorCode::NotFound, other.to_string()),
        other @ WatchError::Capacity { .. } => {
            FaceError::coded(ErrorCode::InvalidArguments, other.to_string())
        }
        other @ (WatchError::InvalidControl
        | WatchError::ControlConflict
        | WatchError::NotOwner
        | WatchError::TooSoon { .. }) => FaceError::refused(other.to_string()),
        other @ WatchError::Unavailable => FaceError::internal(other.to_string()),
    }
}

struct PreparedWatchParts {
    kind: WatchKind,
    on: String,
    hosts: Vec<spacedeck::Host>,
    snapshot: Option<GangWatchSnapshot>,
    run_binding: Option<CoordinatedWatchBinding>,
    /// Concrete sync argv and canonical paths bound into the private approval.
    transfer_bindings: Vec<serde_json::Value>,
    /// Effective sync destination-creation mode, when applicable.
    mkpath: Option<bool>,
    runner: WatchRunner,
    summary: String,
}

async fn prepare(
    deck: &Spacedeck,
    request: &WatchStartRequest,
) -> Result<PreparedWatch, FaceError> {
    validate_watch_request(request)?;
    let parts = match request.kind {
        WatchKind::Sync => prepare_sync(deck, request)?,
        WatchKind::Gang => prepare_gang(deck, request).await?,
    };
    let fingerprint = prepared_fingerprint(request, &parts)?;
    Ok(PreparedWatch {
        kind: parts.kind,
        summary: parts.summary,
        on: parts.on,
        hosts: parts.hosts,
        fingerprint,
        snapshot: parts.snapshot,
        run_binding: parts.run_binding,
        runner: parts.runner,
    })
}

fn validate_watch_request(request: &WatchStartRequest) -> Result<(), FaceError> {
    WatchControlId::try_new(request.control_id.clone())
        .map_err(|_| FaceError::refused(WatchError::InvalidControl.to_string()))?;
    if request.kind == WatchKind::Sync && request.run_id.is_some() {
        return Err(FaceError::refused_with_data(
            "run_id applies only to gang watches",
            Some(serde_json::json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "selector_not_applicable",
                },
            })),
        ));
    }
    Ok(())
}

fn prepared_fingerprint(
    request: &WatchStartRequest,
    parts: &PreparedWatchParts,
) -> Result<serde_json::Value, FaceError> {
    let mut canonical = request.clone();
    canonical.plan = false;
    canonical.plan_token = None;
    canonical.snapshot.clone_from(&parts.snapshot);
    if let Some(binding) = &parts.run_binding {
        canonical.run_id = binding
            .run_id
            .as_ref()
            .map(|run_id| run_id.as_str().to_owned());
    }
    let mut fingerprint =
        serde_json::to_value(canonical).map_err(|error| FaceError::internal(error.to_string()))?;
    if let Some(binding) = &parts.run_binding
        && let Some(object) = fingerprint.as_object_mut()
    {
        add_run_binding_fingerprint(object, binding);
    }
    if let Some(mkpath) = parts.mkpath
        && let Some(object) = fingerprint.as_object_mut()
    {
        object.insert("effective_mkpath".to_owned(), serde_json::json!(mkpath));
    }
    if !parts.transfer_bindings.is_empty()
        && let Some(object) = fingerprint.as_object_mut()
    {
        object.insert(
            "transfer_bindings".to_owned(),
            serde_json::Value::Array(parts.transfer_bindings.clone()),
        );
    }
    Ok(fingerprint)
}

fn add_run_binding_fingerprint(
    object: &mut serde_json::Map<String, serde_json::Value>,
    binding: &CoordinatedWatchBinding,
) {
    object.insert(
        "authority".to_owned(),
        serde_json::json!(binding.authority_pin),
    );
    object.insert(
        "catalog_run_ids".to_owned(),
        serde_json::json!(
            binding
                .catalog_run_ids
                .iter()
                .map(RunId::as_str)
                .collect::<Vec<_>>()
        ),
    );
}

fn prepare_sync(
    deck: &Spacedeck,
    request: &WatchStartRequest,
) -> Result<PreparedWatchParts, FaceError> {
    let profile_name = request
        .profile
        .as_deref()
        .ok_or_else(|| FaceError::refused("sync watch requires a profile"))?;
    let profile = sync::lookup(&deck.config().sync, profile_name)
        .map_err(|error| FaceError::coded(ErrorCode::NotFound, error.to_string()))?
        .clone();
    profile
        .validate(profile_name)
        .map_err(|error| FaceError::refused(error.to_string()))?;
    if profile.direction != Direction::Push {
        return Err(FaceError::refused(
            "watch only supports configured push profiles",
        ));
    }
    let profile_hosts = profile
        .host_set(profile_name)
        .map_err(|error| FaceError::refused(error.to_string()))?;
    let (on, hosts) = deck.sync_hosts(&profile_hosts, request.hosts.as_deref())?;
    let mut transfers = Vec::with_capacity(hosts.len());
    for host in &hosts {
        transfers.push(
            profile
                .transfer_for_host(profile_name, host, false)
                .map_err(|error| state::transfer_error(&error))?,
        );
    }
    let paths: Vec<_> = profile
        .sources
        .iter()
        .map(|source| local_path(source))
        .collect();
    let summary = format!("watch {}", profile.plan_summary(profile_name, &transfers));
    let transfer_bindings = transfers.iter().map(transfer_binding).collect();
    let max_concurrent = deck.config().defaults.max_concurrent.max(1);
    let runner = sync_watch_runner(paths, transfers, profile.verify, max_concurrent);
    Ok(PreparedWatchParts {
        kind: WatchKind::Sync,
        on,
        hosts,
        snapshot: None,
        run_binding: None,
        transfer_bindings,
        mkpath: Some(profile.mkpath),
        runner,
        summary,
    })
}

fn sync_watch_runner(
    paths: Vec<PathBuf>,
    transfers: Vec<Transfer>,
    verify: Vec<String>,
    max_concurrent: usize,
) -> WatchRunner {
    Box::new(move |context| {
        Box::pin(async move {
            let cancellation = SyncCancellation::new();
            let bridge_cancellation = cancellation.clone();
            let control = context.cancellation.clone();
            let bridge = tokio::spawn(async move {
                control.cancelled().await;
                bridge_cancellation.cancel();
            });
            let callback = {
                let cancellation = cancellation.clone();
                let context = &context;
                move || {
                    let cancellation = cancellation.clone();
                    let transfers = transfers.clone();
                    let verify = verify.clone();
                    async move {
                        context.event("sync_started", "source change detected");
                        match sync::execute_all_with_cancel(
                            &transfers,
                            &verify,
                            max_concurrent,
                            &cancellation,
                        )
                        .await
                        {
                            Ok(outcomes) => {
                                let ok = outcomes.iter().filter(|outcome| outcome.ok()).count();
                                let truncated =
                                    outcomes.iter().filter(|outcome| outcome.truncated).count();
                                let truncation = if truncated == 0 {
                                    String::new()
                                } else {
                                    format!(", output truncated for {truncated} host(s)")
                                };
                                context.event(
                                    "sync_completed",
                                    format!(
                                        "sync completed: {ok}/{} host(s) succeeded{truncation}",
                                        outcomes.len(),
                                    ),
                                );
                                Ok(())
                            }
                            Err(error) => {
                                context.event("sync_error", error.to_string());
                                Err(error)
                            }
                        }
                    }
                }
            };
            let result = sync::watch_with_cancel(&paths, &cancellation, callback).await;
            bridge.abort();
            if !context.cancellation.is_attached() {
                return WatchRunOutcome::Cancelled {
                    summary: "sync watch detached".to_owned(),
                };
            }
            if context.cancellation.is_cancelled() {
                return WatchRunOutcome::Cancelled {
                    summary: "sync watch stopped".to_owned(),
                };
            }
            match result {
                Ok(()) => WatchRunOutcome::Completed {
                    summary: "sync watch completed".to_owned(),
                },
                Err(error) => WatchRunOutcome::Failed {
                    error: error.to_string(),
                },
            }
        })
    })
}

#[allow(
    clippy::too_many_lines,
    reason = "coordinated and v1-only fallback selection must remain one ordered admission boundary"
)]
async fn prepare_gang(
    deck: &Spacedeck,
    request: &WatchStartRequest,
) -> Result<PreparedWatchParts, FaceError> {
    let gang_id = request
        .gang_id
        .as_deref()
        .ok_or_else(|| FaceError::refused("gang watch requires a gang_id"))?;
    let on = request.hosts.as_deref().unwrap_or("@all").to_owned();
    let hosts = deck.hosts(&on)?;
    let run_id = request
        .run_id
        .as_deref()
        .map(|raw| RunId::parse(raw.to_owned()))
        .transpose()
        .map_err(|error| {
            FaceError::refused_with_data(
                format!("invalid coordinated run_id: {error}"),
                Some(serde_json::json!({
                    "code": ErrorCode::InvalidArguments,
                    "run_error": {
                        "schema": "spacedeck/run-error-v1",
                        "kind": "invalid_run_id",
                    },
                })),
            )
        })?;
    let mut spec = GangWatchSpec {
        gang_id: gang_id.to_owned(),
        run_id: run_id.clone(),
        on: on.clone(),
        interval_secs: request.interval_secs.unwrap_or(2),
        grace_secs: request
            .grace_secs
            .unwrap_or(launch::DEFAULT_KILL_GRACE_SECS),
    };
    let client = deck.job_client();
    // Every read before approval — the snapshot, the run selection that
    // re-reads it, the authority pin — is one read under the deadline;
    // a host that stalls is an unavailable host.
    let bounds = ReadBounds::of(deck.config());
    let snapshot = if deck.token_authority().is_some() {
        let (authority, _) = deck.require_run_authority()?;
        match ops::snapshot_gang_watch_with_authority(
            &client,
            &authority,
            deck.inventory().hosts(),
            &hosts,
            &spec,
            bounds,
        )
        .await
        {
            Ok(snapshot) => {
                let selected_run_id = snapshot.run_id.as_ref().ok_or_else(|| {
                    FaceError::internal_with_data(
                        "coordinated gang watch returned no run identity",
                        Some(serde_json::json!({
                            "code": ErrorCode::Internal,
                            "run_error": {
                                "schema": "spacedeck/run-error-v1",
                                "kind": "run_identity_missing",
                            },
                        })),
                    )
                })?;
                let selected = transport::within(
                    &authority.locator,
                    bounds.deadline,
                    schedule::select_coordinated_run(
                        &client,
                        &authority,
                        deck.inventory().hosts(),
                        gang_id,
                        Some(selected_run_id),
                    ),
                )
                .await
                .map_err(|error| state::coordinated_selection_error(&error))?;
                if !snapshot_matches_run_record(&snapshot, &selected.record) {
                    return Err(FaceError::refused_with_data(
                        "gang membership changed while preparing watch approval; request a fresh plan",
                        Some(serde_json::json!({
                            "code": ErrorCode::InvalidArguments,
                            "run_error": {
                                "schema": "spacedeck/run-error-v1",
                                "kind": "selection_changed",
                                "run_id": selected_run_id.as_str(),
                                "membership_changed": true,
                            },
                        })),
                    ));
                }
                spec.run_id = Some(selected.record.run_id.clone());
                let binding = CoordinatedWatchBinding {
                    manifest_id: gang_id.to_owned(),
                    run_id: Some(selected.record.run_id),
                    authority_pin: selected.record.authority,
                    catalog_run_ids: selected.run_ids,
                };
                if let Some(expected) = &request.snapshot
                    && expected != &snapshot
                {
                    return Err(FaceError::refused(
                        "gang snapshot changed since the request was prepared",
                    ));
                }
                if let Some(policy) = request.on_worker_exit
                    && policy != snapshot.policy
                {
                    return Err(FaceError::refused(
                        "on_worker_exit does not match the stored gang policy",
                    ));
                }
                let summary = format!(
                    "watch gang {:?} run {} across {} member(s), policy {}",
                    gang_id,
                    selected_run_id.as_str(),
                    snapshot.members.len(),
                    snapshot.policy
                );
                let interval = Duration::from_secs(spec.interval_secs.max(1));
                let runner =
                    gang_watch_runner(deck.clone(), hosts.clone(), snapshot.clone(), interval);
                return Ok(PreparedWatchParts {
                    kind: WatchKind::Gang,
                    on,
                    hosts,
                    snapshot: Some(snapshot),
                    run_binding: Some(binding),
                    transfer_bindings: Vec::new(),
                    mkpath: None,
                    runner,
                    summary,
                });
            }
            Err(GangWatchError::NoCoordinatedRun { .. }) if run_id.is_none() => {
                // A name-only legacy watch is permitted only after the
                // authority catalog proves there is no coordinated run.
                let pin = transport::within(
                    &authority.locator,
                    bounds.deadline,
                    client.measure_run_authority_pin(Some(&authority), deck.inventory().hosts()),
                )
                .await
                .map_err(state::coordinated_job_client_error)?;
                let binding = CoordinatedWatchBinding {
                    manifest_id: gang_id.to_owned(),
                    run_id: None,
                    authority_pin: pin,
                    catalog_run_ids: Vec::new(),
                };
                let snapshot = ops::snapshot_gang_watch(&client, &hosts, &spec, bounds)
                    .await
                    .map_err(core_gang_error)?;
                if let Some(expected) = &request.snapshot
                    && expected != &snapshot
                {
                    return Err(FaceError::refused(
                        "gang snapshot changed since the request was prepared",
                    ));
                }
                if let Some(policy) = request.on_worker_exit
                    && policy != snapshot.policy
                {
                    return Err(FaceError::refused(
                        "on_worker_exit does not match the stored gang policy",
                    ));
                }
                let summary = format!(
                    "watch legacy gang {:?} across {} member(s), policy {}",
                    gang_id,
                    snapshot.members.len(),
                    snapshot.policy
                );
                let interval = Duration::from_secs(spec.interval_secs.max(1));
                let runner =
                    gang_watch_runner(deck.clone(), hosts.clone(), snapshot.clone(), interval);
                return Ok(PreparedWatchParts {
                    kind: WatchKind::Gang,
                    on,
                    hosts,
                    snapshot: Some(snapshot),
                    run_binding: Some(binding),
                    transfer_bindings: Vec::new(),
                    mkpath: None,
                    runner,
                    summary,
                });
            }
            Err(error) => return Err(core_gang_error(error)),
        }
    } else {
        if run_id.is_some() {
            let _ = deck.require_run_authority()?;
        }
        ops::snapshot_gang_watch(&client, &hosts, &spec, bounds)
            .await
            .map_err(core_gang_error)?
    };
    if let Some(expected) = &request.snapshot
        && expected != &snapshot
    {
        return Err(FaceError::refused(
            "gang snapshot changed since the request was prepared",
        ));
    }
    if let Some(policy) = request.on_worker_exit
        && policy != snapshot.policy
    {
        return Err(FaceError::refused(
            "on_worker_exit does not match the stored gang policy",
        ));
    }
    let summary = format!(
        "watch legacy gang {:?} across {} member(s), policy {}",
        gang_id,
        snapshot.members.len(),
        snapshot.policy
    );
    let interval = Duration::from_secs(spec.interval_secs.max(1));
    let runner = gang_watch_runner(deck.clone(), hosts.clone(), snapshot.clone(), interval);
    Ok(PreparedWatchParts {
        kind: WatchKind::Gang,
        on,
        hosts,
        snapshot: Some(snapshot),
        run_binding: None,
        transfer_bindings: Vec::new(),
        mkpath: None,
        runner,
        summary,
    })
}

fn snapshot_matches_run_record(snapshot: &GangWatchSnapshot, record: &RunRecord) -> bool {
    if snapshot.run_id.as_ref() != Some(&record.run_id)
        || snapshot.manifest_id != record.manifest_id
        || snapshot.members.len() != record.permits.len()
    {
        return false;
    }
    // The immutable member set includes every gang rank, including ranks that
    // elasticity has not placed yet. The approval snapshot contains exactly
    // the admitted permits; requiring one snapshot member for every run member
    // incorrectly rejects valid partially placed gangs.
    record.members.iter().all(|member| {
        member.id == format!("gang-rank:{}", member.ordinal)
            && match record
                .permits
                .iter()
                .find(|permit| permit.member_id == member.id)
            {
                Some(permit) => member.host.as_deref() == Some(permit.host.as_str()),
                None => member.host.is_none(),
            }
    }) && record.permits.iter().all(|permit| {
        let Some(member) = record
            .members
            .iter()
            .find(|member| member.id == permit.member_id)
        else {
            return false;
        };
        permit.state != RunPermitState::Reserved
            && snapshot.members.iter().any(|observed| {
                observed.rank == Some(member.ordinal)
                    && observed.host == permit.host
                    && observed.job_id == permit.job_id
            })
    })
}

async fn revalidate_coordinated_binding(
    deck: &Spacedeck,
    binding: Option<&CoordinatedWatchBinding>,
) -> Result<(), FaceError> {
    let Some(binding) = binding else {
        return Ok(());
    };
    let (authority, _) = deck.require_run_authority()?;
    let client = deck.job_client();
    // The same deadline as preparation: approval must not wait on a host
    // that stalled since the plan was made.
    let deadline = ReadBounds::of(deck.config()).deadline;
    let selected = transport::within(
        &authority.locator,
        deadline,
        schedule::select_coordinated_run(
            &client,
            &authority,
            deck.inventory().hosts(),
            &binding.manifest_id,
            binding.run_id.as_ref(),
        ),
    )
    .await;
    let (authority_changed, catalog_changed, identity_changed) = match selected {
        Ok(selected) => {
            let identity_changed = binding
                .run_id
                .as_ref()
                .is_none_or(|run_id| selected.record.run_id.as_str() != run_id.as_str());
            (
                selected.record.authority != binding.authority_pin,
                selected.run_ids != binding.catalog_run_ids,
                identity_changed,
            )
        }
        Err(ResumeError::LegacyPlacementRefused { .. }) if binding.run_id.is_none() => {
            let latest_pin = transport::within(
                &authority.locator,
                deadline,
                client.measure_run_authority_pin(Some(&authority), deck.inventory().hosts()),
            )
            .await
            .map_err(state::coordinated_job_client_error)?;
            (
                latest_pin != binding.authority_pin,
                !binding.catalog_run_ids.is_empty(),
                false,
            )
        }
        Err(error) => return Err(state::coordinated_selection_error(&error)),
    };
    if authority_changed || catalog_changed || identity_changed {
        return Err(FaceError::refused_with_data(
            "the coordinated gang run authority or catalog changed while preparing watch approval",
            Some(serde_json::json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "selection_changed",
                    "run_id": binding.run_id.as_ref().map(RunId::as_str),
                    "authority_changed": authority_changed,
                    "catalog_changed": catalog_changed,
                },
            })),
        ));
    }
    Ok(())
}

fn gang_watch_runner(
    deck: Spacedeck,
    hosts: Vec<spacedeck::Host>,
    snapshot: GangWatchSnapshot,
    interval: Duration,
) -> WatchRunner {
    Box::new(move |context| {
        Box::pin(async move {
            let (signal, mut receiver) = watch::channel(false);
            let bridge_signal = signal.clone();
            let control = context.cancellation.clone();
            let bridge = tokio::spawn(async move {
                control.cancelled().await;
                let _ = bridge_signal.send(true);
            });
            let client = deck.job_client();
            let result =
                ops::run_gang_watch(&client, hosts, snapshot, interval, &mut receiver, |event| {
                    context.event_from_core(event);
                    Ok(())
                })
                .await;
            bridge.abort();
            if !context.cancellation.is_attached() {
                return WatchRunOutcome::Cancelled {
                    summary: "gang supervision detached; ranks remain running".to_owned(),
                };
            }
            if context.cancellation.is_cancelled() {
                return WatchRunOutcome::Cancelled {
                    summary: "gang watch stopped".to_owned(),
                };
            }
            match result {
                Ok(result) => match result.lifecycle {
                    ops::WatchLifecycle::Failed => WatchRunOutcome::Failed {
                        error: result.summary,
                    },
                    _ => WatchRunOutcome::Completed {
                        summary: result.summary,
                    },
                },
                Err(error) => WatchRunOutcome::Failed {
                    error: error.to_string(),
                },
            }
        })
    })
}

fn local_path(source: &str) -> PathBuf {
    PathBuf::from(paths::expand_tilde(source))
}

/// Private approval projection for a concrete sync transfer. Local canonical
/// paths and the route bit stay inside the fingerprint; watch status and
/// events never expose this value.
fn transfer_binding(transfer: &Transfer) -> serde_json::Value {
    serde_json::json!({
        "host": transfer.host,
        "argv": transfer.argv,
        "destination": transfer.destination,
        "destination_is_remote": transfer.destination_is_remote,
        "mkpath": transfer.mkpath,
    })
}

fn core_gang_error(error: GangWatchError) -> FaceError {
    match error {
        GangWatchError::NotFound { gang_id } => FaceError::coded(
            ErrorCode::NotFound,
            format!("no stored gang manifest {gang_id:?} on the requested hosts"),
        ),
        GangWatchError::AmbiguousRuns { gang_id, run_ids } => FaceError::refused_with_data(
            format!("gang {gang_id:?} has multiple coordinated runs; select one"),
            Some(serde_json::json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "ambiguous_run",
                    "manifest_id": gang_id,
                    "candidate_run_ids": run_ids.iter().map(RunId::as_str).collect::<Vec<_>>(),
                },
            })),
        ),
        GangWatchError::Polling(JobClientError::RunNotFound {
            manifest_id,
            run_id,
        }) => FaceError::refused_with_data(
            format!("coordinated run {run_id} for manifest {manifest_id:?} was not found"),
            Some(serde_json::json!({
                "code": ErrorCode::NotFound,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "unknown_run",
                    "manifest_id": manifest_id,
                    "run_id": run_id,
                },
            })),
        ),
        // The failing host and whether a retry can help travel with the code,
        // as they do for every other read that did not finish.
        GangWatchError::Polling(error) => state::coordinated_job_client_error(error),
        other => FaceError::refused(other.to_string()),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use spacedeck::manifest::ManifestKind;
    use spacedeck::ops::{GangWatchError, WatchPolicy, WatchWorkerExit};
    use spacedeck::run;
    use spacedeck::run::{
        RunAuthorityPin, RunBackend, RunId, RunPermit, RunPermitState, RunRecord,
    };
    use spacedeck::token::{SubmissionMember, SubmissionOptions};
    use std::{str, thread};
    use tokio::time;

    fn fingerprint(name: &str) -> serde_json::Value {
        serde_json::json!({"name": name})
    }

    #[test]
    fn ambiguous_gang_watch_error_preserves_every_candidate_run_id() {
        let run_ids: Vec<_> = [
            "0000000000000000000000000000000000000000000000000000000000000001",
            "0000000000000000000000000000000000000000000000000000000000000002",
            "0000000000000000000000000000000000000000000000000000000000000003",
        ]
        .into_iter()
        .map(|id| RunId::parse(id.to_owned()).unwrap())
        .collect();
        let error = core_gang_error(GangWatchError::AmbiguousRuns {
            gang_id: "sweep".to_owned(),
            run_ids: run_ids.clone(),
        });
        let data = error.data.expect("typed ambiguity data");
        assert_eq!(
            data["run_error"]["candidate_run_ids"],
            serde_json::json!(run_ids.iter().map(RunId::as_str).collect::<Vec<_>>())
        );
        assert_eq!(data["run_error"]["kind"], "ambiguous_run");
    }

    #[test]
    fn coordinated_snapshot_matches_admitted_permits_with_unplaced_ranks() {
        let run_id = RunId::parse("a".repeat(64)).unwrap();
        let record = RunRecord {
            schema: run::RUN_RECORD_VERSION.to_owned(),
            run_id: run_id.clone(),
            revision: 1,
            manifest_id: "elastic-gang".to_owned(),
            kind: ManifestKind::Gang,
            fingerprint: "fingerprint".to_owned(),
            created_at_ms: 1,
            options: SubmissionOptions {
                allow_degraded: false,
                drain_to_completion: true,
                max_parallel: 2,
                max_tenants: None,
                retention_days: 1,
                log_cap_bytes: 1024,
                env_passthrough: Vec::new(),
            },
            snapshot_digest: "digest".to_owned(),
            authority: RunAuthorityPin {
                namespace: "test".to_owned(),
                locator: "authority".to_owned(),
                endpoint: "authority".to_owned(),
                backend: RunBackend::Local,
                machine_id: "machine".to_owned(),
                physical_state_root: "/state".to_owned(),
                execution_uid: 1,
                transport_identity_digest: "0".repeat(64),
            },
            candidates: Vec::new(),
            members: vec![
                SubmissionMember {
                    id: "gang-rank:0".to_owned(),
                    ordinal: 0,
                    host: Some("h1".to_owned()),
                    local_rank: 0,
                    slots: 1,
                },
                SubmissionMember {
                    id: "gang-rank:1".to_owned(),
                    ordinal: 1,
                    host: None,
                    local_rank: 0,
                    slots: 1,
                },
            ],
            token_identity: None,
            permits: vec![RunPermit {
                member_id: "gang-rank:0".to_owned(),
                job_id: "job-0".to_owned(),
                host: "h1".to_owned(),
                state: RunPermitState::Submitted,
            }],
        };
        let snapshot = GangWatchSnapshot {
            manifest_id: "elastic-gang".to_owned(),
            run_id: Some(run_id),
            found_on: "authority".to_owned(),
            members: vec![GangWatchMember {
                job_id: "job-0".to_owned(),
                host: "h1".to_owned(),
                rank: Some(0),
            }],
            policy: WatchPolicy::Kill,
            grace_secs: 30,
        };

        assert!(snapshot_matches_run_record(&snapshot, &record));

        let mut omitted_permit = snapshot;
        omitted_permit.members.clear();
        assert!(!snapshot_matches_run_record(&omitted_permit, &record));
    }

    #[tokio::test(start_paused = true)]
    async fn admission_is_bounded_and_same_control_retry_is_idempotent() {
        let registry = WatchRegistry::new(1);
        let first = registry
            .start(
                "caller-one-000000".to_owned(),
                WatchKind::Sync,
                fingerprint("one"),
                "one".to_owned(),
                None,
                None,
            )
            .unwrap();
        assert!(first.newly_admitted);
        let retry = registry
            .start(
                "caller-one-000000".to_owned(),
                WatchKind::Sync,
                fingerprint("one"),
                "one".to_owned(),
                None,
                None,
            )
            .unwrap();
        assert!(!retry.newly_admitted);
        assert_eq!(retry.started.operation_id, first.started.operation_id);
        assert_eq!(
            registry
                .start(
                    "caller-two-000000".to_owned(),
                    WatchKind::Sync,
                    fingerprint("two"),
                    "two".to_owned(),
                    None,
                    None,
                )
                .unwrap_err(),
            WatchError::Capacity { limit: 1 }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn heartbeat_floor_and_expiry_never_revive_a_detached_operation() {
        let registry = WatchRegistry::new(1);
        let started = registry
            .start(
                "caller-one-000000".to_owned(),
                WatchKind::Gang,
                fingerprint("gang"),
                "gang".to_owned(),
                None,
                None,
            )
            .unwrap()
            .started;
        assert!(matches!(
            registry.heartbeat(&started.operation_id, "caller-one-000000"),
            Err(WatchError::TooSoon { .. })
        ));
        time::advance(CLIENT_LEASE + Duration::from_secs(1)).await;
        let status = registry
            .heartbeat(&started.operation_id, "caller-one-000000")
            .unwrap();
        assert_eq!(status.state, WatchState::Unsupervised);
        assert!(!status.attached);
        time::advance(CLIENT_LEASE).await;
        let late = registry
            .heartbeat(&started.operation_id, "caller-one-000000")
            .unwrap();
        assert_eq!(late.state, WatchState::Unsupervised);
        assert!(!late.attached);
    }

    #[tokio::test(start_paused = true)]
    async fn a_heartbeat_that_renews_before_the_reaper_acts_keeps_the_watch_attached() {
        // The reaper sampled its clock at the lease deadline and decided
        // to detach; a heartbeat that sampled its clock just before the
        // deadline renewed the lease first. The reaper's decision is re-made
        // under the lock that detaches, so the renewed watch stays attached and
        // no `detached` event is emitted.
        let registry = WatchRegistry::new(1);
        let started = registry
            .start(
                "caller-one-000000".to_owned(),
                WatchKind::Gang,
                fingerprint("gang"),
                "gang".to_owned(),
                None,
                None,
            )
            .unwrap()
            .started;
        let operation = registry
            .find_owned(&started.operation_id, "caller-one-000000")
            .unwrap();
        let reaper_sample = Instant::now() + CLIENT_LEASE;
        time::advance(CLIENT_LEASE.saturating_sub(Duration::from_millis(1))).await;
        assert!(matches!(
            operation.heartbeat().unwrap(),
            HeartbeatDecision::Renewed
        ));

        // The reaper's own sample predates the renewal: neither the check
        // nor the reaper that makes it may detach the renewed watch. There is
        // no unconditional detach left for a reaper to call.
        assert!(!operation.mark_detached_if_expired(reaper_sample).unwrap());
        registry.inner.reap(reaper_sample);
        let status = registry
            .status(&started.operation_id, "caller-one-000000", 0)
            .unwrap();
        assert!(status.attached, "{status:?}");
        assert!(
            status.events.iter().all(|event| event.kind != "detached"),
            "{status:?}"
        );

        // The renewed lease still runs out on its own.
        time::advance(CLIENT_LEASE).await;
        registry.inner.reap(Instant::now());
        let status = registry
            .status(&started.operation_id, "caller-one-000000", 0)
            .unwrap();
        assert_eq!(status.state, WatchState::Unsupervised);
        assert!(!status.attached);
        assert!(
            status.events.iter().any(|event| event.kind == "detached"),
            "{status:?}"
        );
        assert!(!operation.mark_detached_if_expired(Instant::now()).unwrap());
    }

    #[test]
    fn poisoned_registry_fails_admission_and_observation_closed() {
        let registry = WatchRegistry::new(1);
        let inner = Arc::clone(&registry.inner);
        let poisoned = thread::spawn(move || {
            let _state = inner.state.lock().unwrap();
            panic!("poison registry lock");
        })
        .join();
        assert!(poisoned.is_err());

        assert!(matches!(
            registry.start(
                "caller-one-000000".to_owned(),
                WatchKind::Sync,
                fingerprint("one"),
                "one".to_owned(),
                None,
                None,
            ),
            Err(WatchError::Unavailable)
        ));
        assert!(matches!(
            registry.existing("caller-one-000000", WatchKind::Sync, &fingerprint("one")),
            Err(WatchError::Unavailable)
        ));
        registry.inner.reap(Instant::now());
        registry.inner.finish(
            "unknown",
            WatchRunOutcome::Completed {
                summary: String::new(),
            },
        );
        assert!(format!("{registry:?}").contains("unavailable"));
    }

    #[tokio::test(start_paused = true)]
    async fn poisoned_operation_state_is_unavailable_and_cleanup_keeps_ownership() {
        let registry = WatchRegistry::new(1);
        let started = registry
            .start(
                "caller-one-000000".to_owned(),
                WatchKind::Sync,
                fingerprint("one"),
                "one".to_owned(),
                None,
                None,
            )
            .unwrap()
            .started;
        let operation = registry
            .find_owned(&started.operation_id, "caller-one-000000")
            .unwrap();
        let poisoned_operation = Arc::clone(&operation);
        assert!(
            thread::spawn(move || {
                let _state = poisoned_operation.state.lock().unwrap();
                panic!("poison operation lock");
            })
            .join()
            .is_err()
        );

        assert!(matches!(
            registry.status(&started.operation_id, "caller-one-000000", 0),
            Err(WatchError::Unavailable)
        ));
        assert!(matches!(
            registry.stop(&started.operation_id, "caller-one-000000"),
            Err(WatchError::Unavailable)
        ));
        assert!(matches!(
            operation.heartbeat(),
            Err(WatchError::Unavailable)
        ));
        assert_eq!(
            operation.finish(WatchRunOutcome::Completed {
                summary: String::new(),
            }),
            Err(WatchError::Unavailable)
        );
        assert_eq!(
            operation.mark_detached_if_expired(Instant::now()),
            Err(WatchError::Unavailable)
        );

        registry.inner.reap(Instant::now());
        registry.inner.finish(
            &started.operation_id,
            WatchRunOutcome::Completed {
                summary: String::new(),
            },
        );
        let state = registry.inner.state.lock().unwrap();
        assert!(state.active.contains_key(&started.operation_id));
        assert!(state.terminal.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn stop_is_owned_idempotent_and_terminal_state_survives_event_eviction() {
        let registry = WatchRegistry::new(1);
        let started = registry
            .start(
                "caller-one-000000".to_owned(),
                WatchKind::Sync,
                fingerprint("sync"),
                "sync".to_owned(),
                None,
                None,
            )
            .unwrap()
            .started;
        let operation = registry
            .find_owned(&started.operation_id, "caller-one-000000")
            .unwrap();
        for index in 0..(MAX_EVENTS + 4) {
            operation.emit("progress".to_owned(), format!("event-{index}"));
        }
        let stopped = registry
            .stop(&started.operation_id, "caller-one-000000")
            .unwrap();
        assert_eq!(stopped.state, WatchState::Cancelled);
        assert!(stopped.events_truncated);
        let again = registry
            .stop(&started.operation_id, "caller-one-000000")
            .unwrap();
        assert_eq!(again.state, WatchState::Cancelled);
        assert_eq!(
            registry
                .status(&started.operation_id, "other-caller-000000", 0)
                .unwrap_err(),
            WatchError::NotOwner
        );
    }

    #[test]
    fn event_text_is_utf8_safe_and_visibly_bounded() {
        let BoundedText { text, truncated } = bound_text("é".repeat(MAX_EVENT_BYTES));
        assert!(truncated);
        assert!(text.len() <= MAX_EVENT_BYTES);
        assert!(str::from_utf8(text.as_bytes()).is_ok());
    }

    #[test]
    fn event_budget_includes_structured_worker_identity() {
        let control = "caller-private-000000";
        let registry = WatchRegistry::new(1);
        let started = registry
            .start(
                control.to_owned(),
                WatchKind::Gang,
                fingerprint("structured"),
                "structured".to_owned(),
                None,
                None,
            )
            .unwrap()
            .started;
        let operation = registry.find_owned(&started.operation_id, control).unwrap();
        let worker_exit = WatchWorkerExit {
            job_id: "job-1".to_owned(),
            host: "edge".to_owned(),
            rank: Some(2),
            status: "failed".to_owned(),
        };
        let fixed = event_fixed_bytes("worker_exited", Some(&worker_exit), None);
        operation.emit_details(
            "worker_exited".to_owned(),
            "é".repeat(MAX_EVENT_BYTES),
            false,
            Some(worker_exit),
            None,
        );
        let status = registry.status(&started.operation_id, control, 0).unwrap();
        assert_eq!(status.events.len(), 1);
        let event = &status.events[0];
        assert!(event.truncated);
        assert!(event.text.len() <= MAX_EVENT_BYTES - fixed);
        assert!(str::from_utf8(event.text.as_bytes()).is_ok());
    }

    #[test]
    fn control_identity_is_validated_and_redacted_from_debug() {
        assert_eq!(
            validate_control("too-short").unwrap_err(),
            WatchError::InvalidControl
        );
        let control = "caller-private-000000";
        let started = WatchRegistry::new(1)
            .start(
                control.to_owned(),
                WatchKind::Sync,
                fingerprint("debug"),
                "debug".to_owned(),
                None,
                None,
            )
            .unwrap()
            .started;
        let rendered = format!("{started:?}");
        assert!(!rendered.contains(control));
        assert!(rendered.contains("[redacted]"));
    }
}
