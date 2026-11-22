//! The operations a face performs, with one answer for each.
//!
//! The architecture says every face calls one core API. For the fleet's
//! *reads* that was true — telemetry, the job listing — and for the rest it was
//! not: the cockpit, the MCP tools and the command line each fanned out, each
//! reconciled, and each shaped rows, which is three chances to answer the same
//! question differently. The session sweep was three copies, and peeking at a
//! session by name was three copies of which one had quietly stopped resolving
//! the multiplexer.
//!
//! What lives here is the operation and its typed failure. What does not is
//! presentation: the JSON envelope is the CLI's and the server's, the table is
//! the cockpit's, and the tool schema is MCP's. A function here returns facts.
//!
//! [`FleetError`] is wasm-clean because a browser face renders failures it was
//! handed over HTTP; the operations are behind `system`, because they need a
//! transport.

use std::collections::VecDeque;

#[cfg(feature = "system")]
use crate::contract;
#[cfg(feature = "system")]
use crate::exec::ExecError;
#[cfg(feature = "system")]
use crate::fanout;
#[cfg(feature = "system")]
use crate::gang::GangError;
#[cfg(feature = "system")]
use crate::gang::GangPlan;
use crate::gang::OnWorkerExit;
#[cfg(feature = "system")]
use crate::inventory::LocalIdentity;
#[cfg(feature = "system")]
use crate::job;
#[cfg(feature = "system")]
use crate::job::JobId;
#[cfg(feature = "system")]
use crate::job::JobMeta;
#[cfg(feature = "system")]
use crate::job::JobObservation;
#[cfg(feature = "system")]
use crate::job::JobStatus;
#[cfg(feature = "system")]
use crate::job::PollReport;
#[cfg(feature = "system")]
use crate::jobs::CancelOutcome;
#[cfg(feature = "system")]
use crate::jobs::FoundManifest;
#[cfg(feature = "system")]
use crate::jobs::HostContext;
#[cfg(feature = "system")]
use crate::jobs::JobClient;
#[cfg(feature = "system")]
use crate::jobs::JobClientError;
#[cfg(feature = "system")]
use crate::jobs::Occupancy;
#[cfg(feature = "system")]
use crate::jobs::run::CoordinatedRun;
use crate::launch;
#[cfg(feature = "system")]
use crate::launch::PollScope;
#[cfg(feature = "system")]
use crate::listing::UnreachableHost;
#[cfg(feature = "system")]
use crate::manifest::Manifest;
#[cfg(feature = "system")]
use crate::manifest::ManifestError;
#[cfg(feature = "system")]
use crate::manifest::ManifestKind;
use crate::run::RunId;
#[cfg(feature = "system")]
use crate::run::RunPermit;
#[cfg(feature = "system")]
use crate::run::RunRecord;
#[cfg(feature = "system")]
use crate::session;
#[cfg(feature = "system")]
use crate::session::Backend;
#[cfg(feature = "system")]
use crate::session::Session;
use crate::session::SessionError;
#[cfg(feature = "system")]
use crate::telemetry::HostSample;
#[cfg(feature = "system")]
use crate::telemetry::Sampler;
#[cfg(feature = "system")]
use crate::token;
#[cfg(feature = "system")]
use crate::token::SubmissionCandidateHost;
#[cfg(feature = "system")]
use crate::token::SubmissionMember;
#[cfg(feature = "system")]
use crate::token::TokenAuthority;
#[cfg(feature = "system")]
use crate::transport;
#[cfg(feature = "system")]
use crate::transport::TransportError;
use serde::de::Visitor;
use serde::{Deserialize, Deserializer, Serialize, de};
#[cfg(feature = "system")]
use std::collections::BTreeMap;
#[cfg(feature = "system")]
use std::collections::BTreeSet;
#[cfg(feature = "system")]
use std::collections::btree_map;
use std::fmt::{Debug, Display, Formatter};
#[cfg(feature = "system")]
use std::slice;
#[cfg(feature = "system")]
use std::str;
#[cfg(feature = "system")]
use std::time::Duration;
#[cfg(feature = "system")]
use std::time::Instant;
use std::{error, fmt};
#[cfg(feature = "system")]
use tokio::sync::watch;
#[cfg(feature = "system")]
use tokio::time;

/// The lease granted to an attached interactive operation.
pub const WATCH_LEASE_SECS: u64 = 30;
/// Maximum interval at which an attached client should renew a lease.
pub const WATCH_HEARTBEAT_SECS: u64 = 5;
/// Maximum number of active watches accepted by any one owner.
pub const WATCH_ACTIVE_HARD_CAP: usize = 32;
/// Maximum terminal events retained in a watch's event history.
pub const WATCH_EVENT_CAP: usize = 64;
/// Maximum total UTF-8 bytes retained in a watch's event history.
///
/// The accounting includes the event kind and structured worker or
/// cancellation identity strings as well as the human text. A structured
/// identity is never shortened to fit this budget.
pub const WATCH_EVENT_BYTES_CAP: usize = 64 * 1024;
/// Maximum time one read phase of a gang watch may delay worker policy.
#[cfg(feature = "system")]
const GANG_WATCH_READ_DEADLINE: Duration = Duration::from_secs(5);

/// An opaque caller-owned identity for one interactive operation.
///
/// The identity is sent over the private control path, but it is deliberately
/// redacted by [`Debug`]. A control credential must never turn up in an audit
/// line, public job listing, panic, or ordinary diagnostic accidentally.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct WatchControlId(String);

impl<'de> Deserialize<'de> for WatchControlId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ControlIdVisitor;

        impl Visitor<'_> for ControlIdVisitor {
            type Value = WatchControlId;

            fn expecting(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
                formatter.write_str("an opaque watch control identity string")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                WatchControlId::try_new(value.to_owned()).map_err(|_| {
                    E::custom(
                        "invalid watch control identity: use 16-128 ASCII letters, digits, '.', '_' or '-'",
                    )
                })
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                self.visit_str(&value)
            }
        }

        // Do not let a deserializer include an unexpected scalar's complete
        // value in its error text: this field is a caller credential.
        deserializer
            .deserialize_string(ControlIdVisitor)
            .map_err(|_| {
                de::Error::custom(
                    "invalid watch control identity: require an opaque 16-128 byte ASCII string",
                )
            })
    }
}

impl WatchControlId {
    /// Minimum identity length accepted from a caller.
    pub const MIN_BYTES: usize = 16;
    /// Maximum identity length accepted from a caller.
    pub const MAX_BYTES: usize = 128;

    /// Validates a caller-provided opaque identity.
    ///
    /// The control identity must be generated by the caller with a
    /// cryptographically secure source. Core validates its wire shape and
    /// keeps it private; it cannot prove entropy after the fact.
    ///
    /// # Errors
    ///
    /// Returns [`WatchModelError::InvalidControlId`] when the value is outside
    /// the bounded ASCII identity format.
    pub fn try_new(value: impl Into<String>) -> Result<Self, WatchModelError> {
        let value = value.into();
        if value.len() < Self::MIN_BYTES || value.len() > Self::MAX_BYTES {
            return Err(WatchModelError::InvalidControlId {
                reason: format!(
                    "must be between {} and {} bytes",
                    Self::MIN_BYTES,
                    Self::MAX_BYTES
                ),
            });
        }
        if !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        {
            return Err(WatchModelError::InvalidControlId {
                reason: "contains a character outside ASCII letters, digits, '.', '_' and '-'"
                    .to_owned(),
            });
        }
        Ok(Self(value))
    }

    /// The private identity as a wire value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Mints an opaque identity on a native build.
    #[cfg(feature = "system")]
    #[must_use]
    pub fn mint() -> Self {
        // JobId::mint is backed by ULID randomness and has the required
        // 26-character Crockford alphabet. Strip its public prefix so a
        // control credential cannot be mistaken for a job id in diagnostics.
        let value = JobId::mint();
        let raw = value
            .as_str()
            .strip_prefix(job::JOB_ID_PREFIX)
            .unwrap_or(value.as_str());
        Self(raw.to_owned())
    }
}

impl Debug for WatchControlId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("WatchControlId([redacted])")
    }
}

/// Errors in the shared watch request model.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WatchModelError {
    /// A caller identity was absent, oversized, or unsafe as wire data.
    #[error("invalid watch control identity: {reason}")]
    InvalidControlId {
        /// Why the identity was refused.
        reason: String,
    },
    /// A control operation did not name an operation.
    #[error("watch operation id is empty")]
    EmptyOperationId,
}

/// Which kind of long-lived operation is attached to a client.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchKind {
    /// Watch configured local sources and run a push profile after changes.
    Sync,
    /// Supervise the ranks belonging to one stored gang manifest.
    Gang,
}

impl Display for WatchKind {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Sync => "sync",
            Self::Gang => "gang",
        })
    }
}

/// Worker-exit policy captured by a gang watch before approval.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchPolicy {
    /// Cancel live survivors after a worker exits.
    Kill,
    /// Report the exit and leave survivors running.
    Notify,
    /// Ignore worker exits until all members finish.
    Ignore,
}

impl Display for WatchPolicy {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Kill => "kill",
            Self::Notify => "notify",
            Self::Ignore => "ignore",
        })
    }
}

impl From<OnWorkerExit> for WatchPolicy {
    fn from(policy: OnWorkerExit) -> Self {
        match policy {
            OnWorkerExit::Kill => Self::Kill,
            OnWorkerExit::Notify => Self::Notify,
            OnWorkerExit::Ignore => Self::Ignore,
        }
    }
}

/// A configured push profile to watch.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncWatchSpec {
    /// The configured profile name.
    pub profile: String,
    /// Optional narrowing within the configured profile endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<String>,
}

/// A stored gang manifest to supervise.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GangWatchSpec {
    /// Stored manifest or gang identity.
    pub gang_id: String,
    /// Exact coordinated manifest run to supervise, when selected.
    ///
    /// When present, the authority path reads only this run. `None` asks that
    /// path to require one unambiguous catalog run; without an authority, the
    /// legacy path considers only v1 jobs with no run identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    /// Host-set expression used to find the stored manifest and members.
    #[serde(default = "default_watch_host_set")]
    pub on: String,
    /// Poll interval in seconds. Zero is normalised to one by adapters.
    #[serde(default = "default_watch_interval_secs")]
    pub interval_secs: u64,
    /// Grace period for an approved survivor cancellation.
    #[serde(default = "default_watch_grace_secs")]
    pub grace_secs: u32,
}

fn default_watch_host_set() -> String {
    "@all".to_owned()
}

fn default_watch_interval_secs() -> u64 {
    2
}

fn default_watch_grace_secs() -> u32 {
    launch::DEFAULT_KILL_GRACE_SECS
}

/// The operation-specific part of a watch start request.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WatchSpec {
    /// Filesystem-backed push watch.
    Sync(SyncWatchSpec),
    /// Job-backed gang supervision.
    Gang(GangWatchSpec),
}

impl WatchSpec {
    /// The operation kind.
    #[must_use]
    pub fn kind(&self) -> WatchKind {
        match self {
            Self::Sync(_) => WatchKind::Sync,
            Self::Gang(_) => WatchKind::Gang,
        }
    }
}

/// Canonical request for starting or confirming a watch.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatchStartRequest {
    /// Caller-private operation identity.
    pub control_id: WatchControlId,
    /// Sync or gang operation details.
    pub spec: WatchSpec,
    /// Ask for a safe preview and confirmation token.
    #[serde(default)]
    pub plan_only: bool,
    /// One-shot confirmation token from a prior plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_token: Option<String>,
    /// Gang membership/policy snapshot retained by a plan, when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<GangWatchSnapshot>,
}

/// The immutable gang facts captured before approval.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GangWatchSnapshot {
    /// Manifest identity read from the target.
    pub manifest_id: String,
    /// Coordinated run identity. Absent only for the legacy name-wide watch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    /// Host that supplied the stored manifest.
    pub found_on: String,
    /// Concrete members observed before approval.
    pub members: Vec<GangWatchMember>,
    /// Policy read from the manifest.
    pub policy: WatchPolicy,
    /// Cancellation grace approved with the policy.
    pub grace_secs: u32,
}

/// One concrete gang member in a preapproval snapshot.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GangWatchMember {
    /// Job identity.
    pub job_id: String,
    /// Inventory host holding the job.
    pub host: String,
    /// Rank, where metadata supplied one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<u32>,
}

/// The retained gang membership facts used while re-adopting a stored gang.
///
/// Unlike a watch snapshot, a resume must preserve the distinction between a
/// complete admitted world and a partial observation so the face can return
/// its existing partial-resume refusal. The member metadata is still checked
/// with the same rules as a watch before that distinction is reported.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GangResumeMembers {
    /// Validated retained members, ordered by rank.
    pub members: Vec<GangWatchMember>,
    /// The admitted world size stored with every member.
    pub world_size: u32,
    /// A bounded ascending sample of ranks absent from the admitted world.
    pub missing_ranks: Vec<u32>,
}

/// A typed response from watch admission/start.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WatchStartAnswer {
    /// A plan that caused no workload side effect.
    Planned {
        /// Server or native plan token.
        plan_token: String,
        /// Unix wall-clock expiry for the plan.
        expires_at: u64,
        /// Safe preview text.
        summary: String,
        /// Canonical request, including a gang snapshot where needed.
        request: WatchStartRequest,
    },
    /// A running operation and its public identity.
    Started(WatchStarted),
}

/// Public result returned after a watch starts.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchStarted {
    /// Public operation identity; control credentials are separate.
    pub operation_id: String,
    /// Sync or gang.
    pub kind: WatchKind,
    /// Initial lifecycle state.
    pub lifecycle: WatchLifecycle,
    /// Safe summary.
    pub summary: String,
    /// Immutable gang facts, if this is a gang operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<GangWatchSnapshot>,
    /// Lease duration granted to the caller.
    pub lease_secs: u64,
}

/// Lifecycle state visible to a caller.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchLifecycle {
    /// The operation is being initialised.
    Starting,
    /// The caller is attached and the operation is active.
    Running,
    /// The caller explicitly detached; work may continue independently.
    Detached,
    /// The lease expired; gang ranks remain running and supervision is gone.
    Unsupervised,
    /// The caller requested stop.
    Stopping,
    /// The operation completed successfully.
    Completed,
    /// The operation ended with a failure.
    Failed,
    /// The operation was cancelled.
    Cancelled,
    /// The client lease expired before a heartbeat.
    Expired,
}

/// Compatibility name for callers that refer to the lifecycle as state.
pub type WatchState = WatchLifecycle;

impl WatchLifecycle {
    /// Whether no further operation transition is allowed.
    #[must_use]
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Detached
                | Self::Unsupervised
                | Self::Completed
                | Self::Failed
                | Self::Cancelled
                | Self::Expired
        )
    }

    /// Whether the operation still promises attached supervision.
    #[must_use]
    pub fn attached(self) -> bool {
        matches!(self, Self::Starting | Self::Running | Self::Stopping)
    }
}

/// The private operation handle needed by heartbeat/status/stop.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatchControlRequest {
    /// Public operation identity.
    pub operation_id: String,
    /// Caller-private identity.
    pub control_id: WatchControlId,
}

impl Debug for WatchControlRequest {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WatchControlRequest")
            .field("operation_id", &self.operation_id)
            .field("control_id", &self.control_id)
            .finish()
    }
}

impl WatchControlRequest {
    /// Builds a control request and rejects an empty public id.
    ///
    /// # Errors
    ///
    /// Returns [`WatchModelError::EmptyOperationId`] when `operation_id` is
    /// empty.
    pub fn new(
        operation_id: impl Into<String>,
        control_id: WatchControlId,
    ) -> Result<Self, WatchModelError> {
        let operation_id = operation_id.into();
        if operation_id.is_empty() {
            return Err(WatchModelError::EmptyOperationId);
        }
        Ok(Self {
            operation_id,
            control_id,
        })
    }
}

/// A heartbeat response.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchHeartbeat {
    /// Public operation identity.
    pub operation_id: String,
    /// Lifecycle after renewal.
    pub lifecycle: WatchLifecycle,
    /// Remaining lease in seconds, when still attached.
    pub lease_secs: u64,
}

/// A status response with bounded event history.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchStatus {
    /// Public operation identity.
    pub operation_id: String,
    /// Sync or gang.
    pub kind: WatchKind,
    /// Current lifecycle.
    pub lifecycle: WatchLifecycle,
    /// Remaining lease, if still attached.
    pub lease_secs: Option<u64>,
    /// Last operation error, if any.
    pub error: Option<String>,
    /// Immutable gang snapshot, if applicable.
    pub snapshot: Option<GangWatchSnapshot>,
    /// Events retained since the caller's last status request.
    pub events: Vec<WatchEvent>,
    /// Events discarded due to the bounded history.
    pub dropped_events: u64,
}

/// A stop response.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchStopped {
    /// Public operation identity.
    pub operation_id: String,
    /// Final public lifecycle.
    pub lifecycle: WatchLifecycle,
    /// Whether a still-running gang was detached rather than killed.
    pub detached: bool,
    /// Safe outcome text.
    pub summary: String,
}

/// One bounded progress event.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchEvent {
    /// Monotonic event sequence within one operation.
    pub sequence: u64,
    /// Stable event discriminator.
    pub kind: String,
    /// Human-readable progress text.
    pub text: String,
    /// Whether the text was shortened at the byte ceiling.
    pub truncated: bool,
    /// Structured worker identity for a gang exit event.
    ///
    /// The text remains a safe human summary. Consumers that need to retain
    /// rank, host or target status use this field instead of parsing text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_exit: Option<WatchWorkerExit>,
    /// Structured result for a survivor cancellation request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub survivor_cancellation: Option<WatchSurvivorCancellation>,
}

/// Target identity and status carried by a gang worker exit event.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatchWorkerExit {
    /// Target-side job identity.
    pub job_id: String,
    /// Inventory host holding the worker.
    pub host: String,
    /// Rank, when target metadata supplied it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<u32>,
    /// Terminal target status.
    pub status: String,
}

/// Outcome of asking the target to stop a surviving gang member.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatchSurvivorCancellation {
    /// Target-side job identity.
    pub job_id: String,
    /// Inventory host holding the survivor.
    pub host: String,
    /// Stable cancellation outcome name.
    pub outcome: String,
}

/// A snapshot of retained watch events and the count of discarded events.
#[derive(Debug, Clone)]
pub struct WatchEventSnapshot {
    /// Retained events in chronological order.
    pub events: Vec<WatchEvent>,
    /// Total number of events dropped due to the ring bounds.
    pub dropped_events: u64,
}

/// Bounded event history used by native and server owners.
#[derive(Debug, Clone, Default)]
pub struct WatchEventLog {
    events: VecDeque<WatchEvent>,
    bytes: usize,
    next_sequence: u64,
    dropped_events: u64,
}

impl WatchEventLog {
    /// Appends an event, retaining at most 64 entries and 64 KiB of event data.
    pub fn push(&mut self, kind: impl Into<String>, text: impl Into<String>) -> WatchEvent {
        self.push_with_worker_exit(kind, text, None)
    }

    /// Appends an event with structured worker identity, retaining the same
    /// bounded history as push.
    pub fn push_with_worker_exit(
        &mut self,
        kind: impl Into<String>,
        text: impl Into<String>,
        worker_exit: Option<WatchWorkerExit>,
    ) -> WatchEvent {
        self.append(WatchEvent {
            sequence: self.next_sequence,
            kind: kind.into(),
            text: text.into(),
            truncated: false,
            worker_exit,
            survivor_cancellation: None,
        })
    }

    /// Appends an event with a structured survivor-cancellation outcome.
    pub fn push_with_survivor_cancellation(
        &mut self,
        kind: impl Into<String>,
        text: impl Into<String>,
        cancellation: Option<WatchSurvivorCancellation>,
    ) -> WatchEvent {
        self.append(WatchEvent {
            sequence: self.next_sequence,
            kind: kind.into(),
            text: text.into(),
            truncated: false,
            worker_exit: None,
            survivor_cancellation: cancellation,
        })
    }

    /// Retains an event emitted by another bounded watch layer.
    ///
    /// The incoming sequence is deliberately replaced with this ring's
    /// sequence so locally generated and forwarded events share one cursor.
    pub fn push_event(&mut self, mut event: WatchEvent) -> WatchEvent {
        event.sequence = self.next_sequence;
        self.append(event)
    }

    /// Adds an event after applying the text and ring bounds.
    fn append(&mut self, mut event: WatchEvent) -> WatchEvent {
        self.next_sequence = self.next_sequence.saturating_add(1);

        // Structured identity is part of the event's payload and must remain
        // exact. If it alone exceeds the ring budget, return the event to the
        // live caller but drop it from history rather than truncating an id.
        let fixed_bytes = event.fixed_bytes();
        if fixed_bytes <= WATCH_EVENT_BYTES_CAP {
            let available = WATCH_EVENT_BYTES_CAP - fixed_bytes;
            if event.text.len() > available {
                let mut end = available;
                while end > 0 && !event.text.is_char_boundary(end) {
                    end -= 1;
                }
                event.text.truncate(end);
                event.truncated = true;
            }
            let event_bytes = fixed_bytes.saturating_add(event.text.len());
            self.bytes = self.bytes.saturating_add(event_bytes);
            self.events.push_back(event.clone());
            while self.events.len() > WATCH_EVENT_CAP || self.bytes > WATCH_EVENT_BYTES_CAP {
                if let Some(old) = self.events.pop_front() {
                    self.bytes = self.bytes.saturating_sub(old.total_bytes());
                    self.dropped_events = self.dropped_events.saturating_add(1);
                }
            }
        } else {
            // No text budget remains. Keep the structured fields untouched in
            // the returned event, but bound text delivered to the caller too.
            if !event.text.is_empty() {
                event.text.clear();
                event.truncated = true;
            }
            self.dropped_events = self.dropped_events.saturating_add(1);
        }
        event
    }

    /// A snapshot of retained events and the number discarded.
    #[must_use]
    pub fn snapshot(&self) -> WatchEventSnapshot {
        WatchEventSnapshot {
            events: self.events.iter().cloned().collect(),
            dropped_events: self.dropped_events,
        }
    }

    /// Whether no event is retained.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

impl WatchEvent {
    /// Bytes that cannot be shortened without losing structured identity.
    fn fixed_bytes(&self) -> usize {
        self.kind
            .len()
            .saturating_add(self.worker_exit.as_ref().map_or(0, |worker| {
                worker
                    .job_id
                    .len()
                    .saturating_add(worker.host.len())
                    .saturating_add(worker.status.len())
                    .saturating_add(worker.rank.map_or(0, |rank| rank.to_string().len()))
            }))
            .saturating_add(self.survivor_cancellation.as_ref().map_or(0, |cancel| {
                cancel
                    .job_id
                    .len()
                    .saturating_add(cancel.host.len())
                    .saturating_add(cancel.outcome.len())
            }))
    }

    /// Total bytes counted against the retained event budget.
    fn total_bytes(&self) -> usize {
        self.fixed_bytes().saturating_add(self.text.len())
    }
}

/// Why an operation could not answer.
///
/// One error for every face. A bare `String` threw away the one thing the core
/// is careful about: whether the failure is worth trying again.
/// [`crate::transport::TransportError::is_retryable`] distinguishes a host that
/// was never reached from a command that may be running right now, and a face
/// that flattens both to a sentence cannot tell a refresh from a repeat.
///
/// The sentence survives — [`std::fmt::Display`] and the conversion into
/// `String` both yield [`FleetError::message`] unchanged, so a caller that only
/// wants to print keeps printing exactly what it printed before.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FleetError {
    /// The host the failure concerns, when it concerns one.
    pub host: Option<String>,
    /// What kind of failure it is.
    pub kind: FleetErrorKind,
    /// Whether asking again could plausibly succeed *and* could not repeat
    /// work. Never true for a refusal: the answer would be the same.
    pub retryable: bool,
    /// The sentence a person reads.
    pub message: String,
}

/// The kinds of failure the seam distinguishes.
///
/// Deliberately coarse. A view branches on "can I offer a retry" and "is this
/// backend simply the wrong place to ask"; anything finer belongs in the
/// message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FleetErrorKind {
    /// This backend cannot do this at all. Trying again, or trying harder,
    /// changes nothing — the other backend is where the question belongs.
    Unsupported,
    /// A policy, a guard or an allowlist refused. The fleet is reachable and
    /// the answer is no.
    Refused,
    /// The fleet was unreachable, or answered in a way that is not an answer.
    Transport,
    /// What was asked for is not there: no such job, no such host, no store.
    NotFound,
    /// Everything else, including a local failure of the face itself.
    Other,
}

impl FleetError {
    /// A failure with no host and nothing retryable about it.
    #[must_use]
    pub fn new(kind: FleetErrorKind, message: impl Into<String>) -> Self {
        Self {
            host: None,
            kind,
            retryable: false,
            message: message.into(),
        }
    }

    /// The sentence a backend gives for something it cannot do.
    ///
    /// One phrasing, so the refusals read as a deliberate boundary rather than
    /// as several different things going wrong.
    #[must_use]
    pub fn unsupported(what: &str) -> Self {
        Self::new(
            FleetErrorKind::Unsupported,
            format!("{what} is not available from this backend"),
        )
    }

    /// A policy said no.
    #[must_use]
    pub fn refused(message: impl Into<String>) -> Self {
        Self::new(FleetErrorKind::Refused, message)
    }

    /// The thing asked for is not there.
    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(FleetErrorKind::NotFound, message)
    }

    /// The fleet was unreachable or answered badly.
    #[must_use]
    pub fn transport(message: impl Into<String>, retryable: bool) -> Self {
        Self {
            host: None,
            kind: FleetErrorKind::Transport,
            retryable,
            message: message.into(),
        }
    }

    /// Names the host this failure concerns.
    #[must_use]
    pub fn on_host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }
}

impl Display for FleetError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl error::Error for FleetError {}

impl From<FleetError> for String {
    /// So a caller that only prints the sentence needs no change: the cockpit
    /// status line and the CLI both take a `String` and always did.
    fn from(error: FleetError) -> Self {
        error.message
    }
}

impl From<String> for FleetError {
    /// The unclassified case. Present so that a message built where the cause
    /// is already flattened does not have to invent a kind it does not know.
    fn from(message: String) -> Self {
        Self::new(FleetErrorKind::Other, message)
    }
}

impl From<&str> for FleetError {
    fn from(message: &str) -> Self {
        Self::new(FleetErrorKind::Other, message)
    }
}

impl From<SessionError> for FleetError {
    /// Keeps a session cause's public class, host and transport retryability.
    ///
    /// A malformed pane is an answered failure, so it remains `Other` at this
    /// coarse fleet seam rather than becoming an unanswered transport error.
    fn from(error: SessionError) -> Self {
        use crate::session::SessionError as E;

        match error {
            E::MalformedTarget { .. }
            | E::EmptyName
            | E::MalformedName { .. }
            | E::ZellijOptionLikeName { .. } => Self::refused(error.to_string()),
            #[cfg(feature = "system")]
            E::NotLocal { .. } => Self::refused(error.to_string()),
            E::NoSuchSession { ref host, .. } => {
                Self::not_found(error.to_string()).on_host(host.clone())
            }
            #[cfg(feature = "system")]
            E::Transport { source, .. } => source.into(),
            E::MalformedPeek { ref host, .. } => {
                Self::new(FleetErrorKind::Other, error.to_string()).on_host(host.clone())
            }
        }
    }
}

#[cfg(feature = "system")]
impl From<JobClientError> for FleetError {
    /// A job operation carries typed session and transport failures. Preserve
    /// both rather than flattening either one into an unhosted sentence.
    fn from(error: JobClientError) -> Self {
        if let JobClientError::PartialGangLaunch { source, .. } = &error {
            let failure_host = source.host().map(str::to_owned);
            let mut fleet = Self::from((**source).clone());
            fleet.host = failure_host;
            fleet.retryable = false;
            fleet.message = error.to_string();
            return fleet;
        }

        match error {
            JobClientError::AcknowledgedRunProgress {
                run_id,
                member_id,
                job_id,
                host,
                source,
            } => {
                let message = format!(
                    "target {host} acknowledged job {job_id} for run {run_id}, member {member_id}, but durable run progress failed: {source}; reconcile before retrying"
                );
                let failure_host = source.host().map(str::to_owned);
                let mut fleet = Self::from(*source);
                fleet.host = failure_host;
                fleet.retryable = false;
                fleet.message = message;
                fleet
            }
            JobClientError::Transport(inner) => inner.into(),
            JobClientError::Session(inner) => inner.into(),
            JobClientError::RemoteFailed { ref host, .. } => {
                Self::new(FleetErrorKind::Other, error.to_string()).on_host(host.clone())
            }
            JobClientError::JobsDegraded { .. } => Self::refused(error.to_string()),
            other => Self::new(FleetErrorKind::Other, other.to_string()),
        }
    }
}

#[cfg(feature = "system")]
impl From<ExecError> for FleetError {
    /// A run that never started, and why: an expression that named nothing is
    /// not the same failure as one the blast-radius cap refused.
    fn from(error: ExecError) -> Self {
        match error {
            ExecError::NoHosts => Self::not_found(error.to_string()),
            ExecError::TooManyHosts { .. } => Self::refused(error.to_string()),
            ExecError::Render(_) => Self::new(FleetErrorKind::Other, error.to_string()),
        }
    }
}

#[cfg(feature = "system")]
impl From<TransportError> for FleetError {
    /// The conversion this type exists for: the host and the retry decision
    /// come from the core's own judgement rather than from a face's guess.
    fn from(error: TransportError) -> Self {
        Self {
            host: Some(error.host().to_owned()),
            kind: FleetErrorKind::Transport,
            retryable: error.is_retryable(),
            message: error.to_string(),
        }
    }
}

/// How much of a session's pane a face reads when it does not say.
///
/// A screen's worth and a little more: the pane is redrawn in place rather
/// than appended to, so this is a window size and not a history depth.
pub const DEFAULT_PEEK_LINES: u32 = 200;

/// One terminal session, and the host it is on.
///
/// The host is part of the sighting because every face shows sessions from
/// more than one machine at once, and a row without its host is not a row.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSighting {
    /// The host it lives on, by inventory name.
    pub host: String,
    /// The session itself, as the multiplexer reported it.
    pub session: Session,
}

/// What one sweep of the fleet's sessions found.
///
/// `unreachable` and `exited` are counts rather than omissions: "no sessions
/// anywhere" and "I could not look at four machines" mean different things to
/// whoever asked, and an exited session that is filtered out of a view still
/// exists.
#[cfg(feature = "system")]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionSweep {
    /// Every session found, in the order the hosts were given.
    pub sightings: Vec<SessionSighting>,
    /// How many hosts did not answer.
    pub unreachable: usize,
    /// Which hosts those are, each with why, in the row a jobs listing
    /// names its own in.
    pub unreachable_hosts: Vec<UnreachableHost>,
    /// How many of the sightings are exited sessions.
    pub exited: usize,
}

/// Every terminal session on every host of `hosts`.
///
/// Fanned out: asked one at a time, a switched-off host puts its whole
/// `connect_timeout` in series with the rest, which is what made `sessions`
/// over six machines with one down take 3.8 seconds.
///
/// Nothing is filtered here. A face that hides exited sessions does so while
/// rendering, because the count of what it hid is part of what it renders.
///
/// Each host's read is bounded by `deadline`, covering its connection, a cold
/// capability probe and the listing itself. The transport waits for a
/// channel to close and has no bound of its own, so one host whose SSH
/// connects but whose multiplexer never answers — a wedged tmux server — held
/// the whole sweep, and every face behind it, forever. A host that runs out of
/// time is counted in `unreachable`, as any other host that did not answer.
/// Every face passes the configured `telemetry_timeout`: the read-sweep bound
/// that already covers a cold connection's dial and key exchange (and that
/// `config check` measures against them), rather than `connect_timeout`, which
/// bounds the dial alone. `Duration::ZERO` means no bound. Listing is
/// read-only, so abandoning it leaves nothing half-done.
#[cfg(feature = "system")]
pub async fn sessions(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    concurrency: usize,
    deadline: Duration,
) -> SessionSweep {
    let mut pending = Vec::with_capacity(hosts.len());
    for host in hosts {
        pending.push(transport::within(
            &host.name,
            deadline,
            client.sessions(host),
        ));
    }
    let answers = fanout::buffered(pending, concurrency).await;
    let mut sweep = SessionSweep::default();
    for (host, found) in hosts.iter().zip(answers) {
        let found = match found {
            Ok(found) => found,
            Err(error) => {
                sweep.unreachable += 1;
                sweep
                    .unreachable_hosts
                    .push(UnreachableHost::unanswered(&host.name, &error));
                continue;
            }
        };
        for session in found {
            if session.exited {
                sweep.exited += 1;
            }
            sweep.sightings.push(SessionSighting {
                host: host.name.clone(),
                session,
            });
        }
    }
    sweep
}

/// Which multiplexer holds `session` on `host`.
///
/// Resolved by listing rather than by making the caller name a backend: a
/// person or an agent knows the session name they were told about, and the
/// tool that reported it also reported which multiplexer it was. A `hint`
/// narrows the search when the caller does know.
///
/// Without a hint, a name that both multiplexers hold on the same host is
/// refused rather than resolved: listing order would otherwise decide, and a
/// peek or attach would silently reach the session the caller did not mean.
///
/// Unbounded on its own: it is one step of a larger read, and the bound
/// belongs to the whole of it. [`peek_session`] applies one, and a face that
/// calls this directly wraps it in [`crate::transport::within`].
///
/// # Errors
///
/// [`FleetErrorKind::Refused`] when the session name is invalid or, without a
/// hint, is held by both backends; [`FleetErrorKind::NotFound`] when the host
/// is not in the set or holds no session by that name; and a transport failure
/// when it could not be asked.
#[cfg(feature = "system")]
pub async fn locate_session(
    client: &JobClient<'_>,
    host: &crate::Host,
    session: &str,
    hint: Option<Backend>,
) -> Result<Backend, FleetError> {
    session::check_name(session)?;
    let found = client.sessions(host).await?;
    let mut backends: Vec<_> = found
        .iter()
        .filter(|s| s.name == session && hint.is_none_or(|want| s.backend == want))
        .map(|s| s.backend)
        .collect();
    backends.sort_by_key(|backend| backend.as_str());
    backends.dedup();
    if backends.len() > 1 {
        let named = backends
            .iter()
            .map(|backend| backend.as_str())
            .collect::<Vec<_>>()
            .join(" and ");
        return Err(FleetError::refused(format!(
            "session {session:?} on {} is held by both {named}; \
             pass the backend ({}) to choose one",
            host.name,
            backends
                .iter()
                .map(|backend| backend.as_str())
                .collect::<Vec<_>>()
                .join(" or "),
        ))
        .on_host(&host.name));
    }
    backends.first().copied().ok_or_else(|| {
        FleetError::not_found(
            SessionError::NoSuchSession {
                name: session.to_owned(),
                host: host.name.clone(),
            }
            .to_string(),
        )
        .on_host(&host.name)
    })
}

/// What one session is showing right now.
///
/// The pane is text as far as every face is concerned, so the lossy decode
/// happens once here rather than three times in three renderers.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peek {
    /// The host it was read from.
    pub host: String,
    /// The session's name.
    pub session: String,
    /// The multiplexer it turned out to be.
    pub backend: Backend,
    /// The focused pane's visible text.
    pub text: String,
}

/// Reads a session's visible pane without attaching to it.
///
/// Read-only in both backends, which is what makes it safe to hand to callers
/// with no plan-then-confirm rail: it cannot move the focus of whoever is
/// sitting at that machine, and it cannot send it a key.
///
/// One `deadline` bounds the whole read — the lookup listing and the pane
/// dump together, a cold host's connection and capability probe included —
/// for the reason and with the value [`sessions`] gives. `Duration::ZERO`
/// means no bound.
///
/// # Errors
///
/// As [`locate_session`], plus an answered malformed pane or failed dump
/// command classified as [`FleetErrorKind::Other`] with its host, or an
/// unanswered transport failure retaining its host and retryability. A read
/// that outlives `deadline` is the transport's typed
/// [`crate::transport::TransportError::ReadTimedOut`]: a
/// [`FleetErrorKind::Transport`] failure with its host, retryable because
/// both steps are idempotent reads.
#[cfg(feature = "system")]
pub async fn peek_session(
    client: &JobClient<'_>,
    host: &crate::Host,
    session: &str,
    hint: Option<Backend>,
    lines: u32,
    deadline: Duration,
) -> Result<Peek, FleetError> {
    let (backend, pane) = transport::within(&host.name, deadline, async {
        let backend = locate_session(client, host, session, hint).await?;
        let pane = client.peek(host, backend, session, lines).await?;
        Ok::<_, FleetError>((backend, pane))
    })
    .await?;
    Ok(Peek {
        host: host.name.clone(),
        session: session.to_owned(),
        backend,
        text: String::from_utf8_lossy(&pane).into_owned(),
    })
}

/// What one round trip to a host cost.
#[cfg(feature = "system")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pong {
    /// How long the whole exchange took, connection included.
    pub elapsed_ms: u128,
}

/// Runs the cheapest possible command on one host, and times it.
///
/// `true` rather than an echo: the answer being measured is the round trip,
/// and a payload that writes output measures the output as well.
///
/// Unbounded: a host that completes the handshake and never answers holds
/// this for as long as the transport lets it. Every face goes through
/// [`ping_with_timeout`] or [`ping_all`], which bound it.
///
/// # Errors
///
/// A transport failure, or a host that answered with one.
#[cfg(feature = "system")]
pub async fn ping(
    transport: &dyn transport::Transport,
    host: &crate::Host,
) -> Result<Pong, FleetError> {
    ping_with_timeout(transport, host, Duration::ZERO).await
}

/// [`ping`], giving up after `timeout`.
///
/// The bound the CLI always had and the other faces lost: the contact
/// `connect_timeout`, applied to the whole exchange. A host that took longer
/// is reported as having given no answer within the bound, and — unlike a
/// command timeout, which is refused a retry because the command may be
/// running — it is retryable: the probe is a literal `true`, so a
/// second one repeats no work. `Duration::ZERO` means no bound, as
/// `RunOptions::timeout` reads it.
///
/// # Errors
///
/// As [`ping`], plus the bound elapsing.
#[cfg(feature = "system")]
pub async fn ping_with_timeout(
    transport: &dyn transport::Transport,
    host: &crate::Host,
    timeout: Duration,
) -> Result<Pong, FleetError> {
    probe(transport, host, timeout)
        .await
        .map_err(|failure| failure.error)
}

/// Why a probe gave no answer, and whether it got as far as running.
///
/// `FleetError` says whether to try again and nothing about *where* the
/// exchange broke, and the CLI's row needs that: `run` calls a host whose
/// command never started `unreachable` and only a command that ran and
/// failed `failed` (`exec::transport_error_result`), and a `ping` row for the
/// same host must say the same word.
#[cfg(feature = "system")]
struct PingFailure {
    error: FleetError,
    /// Whether the literal `true` executed on the host. False for every
    /// transport failure, the bound elapsing included.
    ran: bool,
}

/// [`ping_with_timeout`], keeping whether the probe ran.
#[cfg(feature = "system")]
async fn probe(
    transport: &dyn transport::Transport,
    host: &crate::Host,
    timeout: Duration,
) -> Result<Pong, PingFailure> {
    let started = Instant::now();
    // A literal shell builtin needs no platform probe or job supervisor. Keep
    // the transport error intact so an unreachable host remains retryable.
    let probe = transport.exec(host, "true", None);
    let transport_failure = |error: FleetError| PingFailure { error, ran: false };
    let outcome = if timeout.is_zero() {
        probe
            .await
            .map_err(FleetError::from)
            .map_err(transport_failure)?
    } else {
        match time::timeout(timeout, probe).await {
            Ok(outcome) => outcome
                .map_err(FleetError::from)
                .map_err(transport_failure)?,
            Err(_) => {
                return Err(transport_failure(
                    FleetError::transport(
                        format!("{}: no answer within {} ms", host.name, timeout.as_millis()),
                        true,
                    )
                    .on_host(&host.name),
                ));
            }
        }
    };
    if outcome.exit == Some(0) {
        Ok(Pong {
            elapsed_ms: started.elapsed().as_millis(),
        })
    } else {
        Err(PingFailure {
            error: FleetError::transport(
                format!(
                    "{}: ping returned {:?}: {}",
                    host.name,
                    outcome.exit,
                    outcome.stderr.trim()
                ),
                false,
            )
            .on_host(&host.name),
            ran: true,
        })
    }
}

/// One row of a fleet-wide ping.
///
/// The same facts on every face: the host, whether it answered, how long the
/// round trip took, whether the probe got as far as running, whether asking
/// again could plausibly succeed, and the sentence for when it did not.
/// `retryable` is the transport's own classification — a host that was never
/// reached, or that gave no answer within the bound, is worth another try
/// because a literal `true` repeats no work; a refused authentication, or a
/// probe that ran and failed, is not — so a face that offers a retry offers
/// one on the core's judgement rather than its own.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PingReport {
    /// The host, by inventory name.
    pub host: String,
    /// Whether the literal probe completed successfully.
    pub ok: bool,
    /// Whether the literal probe executed on the host at all: true for a
    /// success and for a probe that ran and returned a failure, false for
    /// every transport failure — never reached, refused, no channel, or no
    /// answer within the bound. A face that sorts rows into `unreachable`
    /// and `failed` sorts on this, as `run` does.
    pub ran: bool,
    /// How long the whole exchange took, connection included. For a host
    /// that did not answer, how long it took to find that out: a refusal after
    /// fifteen seconds and one after fifteen milliseconds are different
    /// facts about the host, and a zero would have hidden that.
    pub elapsed_ms: u128,
    /// Which class of failure it was. Absent on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<FleetErrorKind>,
    /// Whether trying again could plausibly succeed. Absent on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    /// Why the host did not answer. Absent on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[cfg(feature = "system")]
impl PingReport {
    /// A row from one host's answer, or from the reason it gave none.
    ///
    /// `elapsed_ms` on a failure is the wall time to the failure, which the
    /// error does not carry, so the caller times the probe and says so.
    fn from_outcome(
        host: &crate::Host,
        outcome: Result<Pong, PingFailure>,
        elapsed: Duration,
    ) -> Self {
        match outcome {
            Ok(pong) => Self {
                host: host.name.clone(),
                ok: true,
                ran: true,
                elapsed_ms: pong.elapsed_ms,
                kind: None,
                retryable: None,
                error: None,
            },
            Err(PingFailure { error, ran }) => Self {
                host: host.name.clone(),
                ok: false,
                ran,
                elapsed_ms: elapsed.as_millis(),
                kind: Some(error.kind),
                retryable: Some(error.retryable),
                error: Some(error.message),
            },
        }
    }
}

/// One host's [`PingReport`], bounded by `timeout`.
///
/// [`ping_with_timeout`] rendered as the row every face shows, failure time
/// included. The single-host HTTP route and the fan-out share it so a row
/// means the same thing whichever asked.
#[cfg(feature = "system")]
pub async fn ping_report(
    transport: &dyn transport::Transport,
    host: &crate::Host,
    timeout: Duration,
) -> PingReport {
    let started = Instant::now();
    let outcome = probe(transport, host, timeout).await;
    PingReport::from_outcome(host, outcome, started.elapsed())
}

/// [`ping`] over every host of `hosts`, at most `max_concurrent` in flight and
/// each bounded by `timeout`.
///
/// One fan-out for every face: the CLI, the MCP tool, the HTTP route
/// and the cockpit all call this rather than probing on their own, so a host
/// reported retryable here is reported retryable everywhere. Rows come back in
/// the order the hosts were given, whatever order they answered in.
///
/// `timeout` is the contact `connect_timeout`, and it is what keeps one host
/// that accepted the connection and then went silent from holding the whole
/// answer: without it a fan-out took as long as its slowest host, forever if
/// that host never spoke. `Duration::ZERO` means no bound.
#[cfg(feature = "system")]
pub async fn ping_all(
    transport: &dyn transport::Transport,
    hosts: &[crate::Host],
    max_concurrent: usize,
    timeout: Duration,
) -> Vec<PingReport> {
    let mut pending = Vec::with_capacity(hosts.len());
    for host in hosts {
        pending.push(ping_report(transport, host, timeout));
    }
    fanout::buffered(pending, max_concurrent).await
}

/// A telemetry sample enriched with the host's measured detached-job support.
///
/// Telemetry and capability facts have different failure meanings. A
/// capability probe that fails or times out leaves `reachable`, `error` and
/// `slots` exactly as telemetry reported them; only the additive
/// `job_support_error` becomes set. Successful probes, including a measured
/// `Unsupported` result caused by a missing machine identity, are cached by
/// [`crate::jobs::JobClient`] and become `job_support`.
///
/// Capability reads use the same bounded host fan-out as telemetry and preserve
/// input order. The deadline covers the complete cached read, including a
/// wait on another caller's per-host cold-probe turnstile. Zero keeps the
/// documented unbounded behavior.
#[cfg(feature = "system")]
pub async fn fleet_samples(
    client: &JobClient<'_>,
    sampler: &Sampler,
    hosts: &[crate::Host],
    concurrency: usize,
    deadline: Duration,
) -> Vec<HostSample> {
    let mut telemetry_samples = sampler.sample(client.transport(), hosts, concurrency).await;
    let mut pending = Vec::with_capacity(hosts.len());
    for host in hosts {
        pending.push(async {
            let capabilities = client.capabilities(host);
            let result = if deadline.is_zero() {
                capabilities.await.map_err(|error| error.to_string())
            } else {
                match time::timeout(deadline, capabilities).await {
                    Ok(result) => result.map_err(|error| error.to_string()),
                    Err(_) => Err(format!(
                        "capability probe timed out after {}",
                        display_duration(deadline)
                    )),
                }
            };
            result.map(|capabilities| capabilities.job_support())
        });
    }
    let supports = fanout::buffered(pending, concurrency).await;

    for (sample, support) in telemetry_samples.iter_mut().zip(supports) {
        match support {
            Ok(support) => {
                sample.job_support = Some(support);
                sample.job_support_error = None;
            }
            Err(error) => {
                sample.job_support = None;
                sample.job_support_error = Some(error);
            }
        }
    }
    telemetry_samples
}

#[cfg(feature = "system")]
fn display_duration(duration: Duration) -> String {
    let millis = duration.as_millis();
    if millis.is_multiple_of(1000) {
        format!("{}s", millis / 1000)
    } else {
        format!("{millis}ms")
    }
}

/// What one host has free, as the host itself reports it.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostCapacity {
    /// The host, by inventory name.
    pub host: String,
    /// Its lease occupancy, or why it could not be asked.
    pub occupancy: Result<Occupancy, FleetError>,
}

#[cfg(feature = "system")]
impl HostCapacity {
    /// Free slots, and zero for a host that did not answer.
    ///
    /// A host that could not be asked is not a host with capacity: reporting
    /// one on the strength of not knowing is a confident wrong answer, and it
    /// is the answer that sends a job to a machine that is switched off.
    #[must_use]
    pub fn free(&self) -> u32 {
        self.occupancy.as_ref().map_or(0, Occupancy::free)
    }
}

/// Every host's free capacity, read from the hosts themselves.
///
/// The leases are the answer, not the job list: a slot is held by whoever took
/// it, including another operator, and a face that counts its own non-terminal
/// jobs instead is answering a different question — one that says a machine is
/// free while somebody else is using it.
///
/// Fanned out, because serially this costs a round trip per host on top of
/// whatever sweep it filters.
#[cfg(feature = "system")]
pub async fn capacity(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    concurrency: usize,
) -> Vec<HostCapacity> {
    let mut pending = Vec::with_capacity(hosts.len());
    for host in hosts {
        pending.push(client.occupancy(host));
    }
    let seen = fanout::buffered(pending, concurrency).await;
    hosts
        .iter()
        .zip(seen)
        .map(|(host, occupancy)| HostCapacity {
            host: host.name.clone(),
            occupancy: occupancy.map_err(FleetError::from),
        })
        .collect()
}

#[cfg(all(test, feature = "system", target_os = "linux"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "ops/tests.rs"]
mod tests;

/// Where a job is, and what it is doing there.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobLocation<'h> {
    /// The host holding its paper trail.
    pub host: &'h crate::Host,
    /// Its status as that host reconciles it against its own boot id.
    pub status: JobStatus,
    /// Why process liveness could not be proven for this observation, when
    /// the target supplied a complete uncertain poll.
    pub liveness_error: Option<String>,
}

/// Maximum number of individual failures retained by one job lookup.
///
/// The total failure count remains available in [`JobLookupEvidence`], so a
/// large fleet cannot turn one unavailable lookup into an unbounded diagnostic
/// allocation.
#[cfg(feature = "system")]
pub const MAX_JOB_LOOKUP_FAILURES: usize = 32;

/// Maximum UTF-8 bytes retained for one job lookup failure message.
#[cfg(feature = "system")]
pub const MAX_JOB_LOOKUP_FAILURE_MESSAGE_BYTES: usize = 4 * 1024;

/// One host failure observed during a job lookup.
///
/// A malformed poll is retained as transport evidence because the host did
/// answer, but it did not provide a usable answer to the lookup. It therefore
/// cannot support an authoritative `NotFound` result.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobLookupFailure {
    /// Inventory name of the host that did not provide a usable poll.
    pub host: String,
    /// Coarse failure class for the host response.
    pub kind: FleetErrorKind,
    /// Whether asking this host again could plausibly succeed without replaying
    /// a mutation.
    pub retryable: bool,
    /// Bounded diagnostic detail.
    pub message: String,
    /// Whether the diagnostic was shortened at the byte ceiling.
    pub truncated: bool,
}

/// Bounded evidence collected while searching hosts for one job.
#[cfg(feature = "system")]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct JobLookupEvidence {
    /// Number of hosts requested for this lookup.
    pub queried: usize,
    /// Number of hosts whose poll parsed successfully.
    pub answered: usize,
    /// Number of hosts whose poll failed or was unusable.
    pub failed: usize,
    /// The first bounded set of host failures, in inventory order.
    pub failures: Vec<JobLookupFailure>,
    /// Number of failures omitted after [`MAX_JOB_LOOKUP_FAILURES`].
    pub omitted_failures: usize,
}

#[cfg(feature = "system")]
impl JobLookupEvidence {
    /// Converts incomplete lookup evidence into the shared fleet error.
    ///
    /// Retryability is conservative: every retained failure must be known
    /// retryable, and no failures may have been omitted. A representative
    /// host is attached when one is available; the complete bounded evidence
    /// remains available from this value for structured callers.
    #[must_use]
    pub fn unavailable_error(&self, job: &str) -> FleetError {
        let retryable = self.failed > 0
            && self.omitted_failures == 0
            && self.failures.len() == self.failed
            && self.failures.iter().all(|failure| failure.retryable);
        let detail = self.failures.first().map_or_else(
            || "no host failure detail was retained".to_owned(),
            |failure| format!("{}: {}", failure.host, failure.message),
        );
        let mut message = format!(
            "cannot confirm whether job {job:?} exists: {} of {} host poll(s) failed; {detail}",
            self.failed, self.queried
        );
        let _ = contract::truncate_utf8(&mut message, MAX_JOB_LOOKUP_FAILURE_MESSAGE_BYTES);
        let error = FleetError::transport(message, retryable);
        if let Some(failure) = self.failures.first() {
            error.on_host(failure.host.clone())
        } else {
            error
        }
    }

    /// Records one host failure while retaining bounded diagnostic evidence.
    fn record_failure(&mut self, host: &crate::Host, error: JobClientError) {
        self.failed = self.failed.saturating_add(1);
        if self.failures.len() >= MAX_JOB_LOOKUP_FAILURES {
            self.omitted_failures = self.omitted_failures.saturating_add(1);
            return;
        }

        let (kind, retryable, mut message) = match error {
            JobClientError::Transport(error) => (
                FleetErrorKind::Transport,
                error.is_retryable(),
                error.to_string(),
            ),
            // A poll that ran but could not be parsed is an unusable host
            // answer. Keep it in the same unavailable class as transport
            // errors rather than letting the compatibility conversion call it
            // an unrelated local failure.
            error => (FleetErrorKind::Transport, false, error.to_string()),
        };
        let truncated = contract::truncate_utf8(&mut message, MAX_JOB_LOOKUP_FAILURE_MESSAGE_BYTES);
        self.failures.push(JobLookupFailure {
            host: host.name.clone(),
            kind,
            retryable,
            message,
            truncated,
        });
    }
}

/// The typed result of searching a fleet for one job.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobLookup<'h> {
    /// The job was observed. Other host failures, if any, remain in evidence.
    Found {
        /// Host and reconciled status for the observed job.
        location: JobLocation<'h>,
        /// Poll evidence from every requested host.
        evidence: JobLookupEvidence,
    },
    /// Every requested host answered and none reported the job.
    NotFound {
        /// Successful poll evidence proving the absence.
        evidence: JobLookupEvidence,
    },
    /// No job was observed, but at least one host did not provide a usable poll.
    Unavailable {
        /// Bounded evidence explaining why absence is not proven.
        evidence: JobLookupEvidence,
    },
}

/// How a read that asks every host fans out (the single-read deadline).
///
/// `concurrency` hosts are asked at once, and each host's read must finish
/// within `deadline` or that host is reported unavailable; zero means no
/// bound, as `telemetry_timeout` reads it. Every face builds this from its
/// configuration with [`ReadBounds::of`], so a lookup cannot be started with
/// a fan-out bound and no deadline.
#[cfg(feature = "system")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadBounds {
    /// Hosts asked at once; at least one.
    pub concurrency: usize,
    /// How long one host's read may take before it is abandoned.
    pub deadline: Duration,
}

#[cfg(feature = "system")]
impl ReadBounds {
    /// Bounds from explicit values; a zero `concurrency` is raised to one.
    #[must_use]
    pub fn new(concurrency: usize, deadline: Duration) -> Self {
        Self {
            concurrency: concurrency.max(1),
            deadline,
        }
    }

    /// The configured bounds: `max_concurrent` hosts at once, each under
    /// `telemetry_timeout`, the deadline the listing paths already used.
    #[must_use]
    pub fn of(config: &crate::Config) -> Self {
        Self::new(
            config.defaults.max_concurrent,
            config.defaults.telemetry_timeout,
        )
    }
}

/// Finds the host holding one job.
///
/// Fanned out, and the hosts' order is kept — so the host that answers for a
/// job is still the first one in the inventory that has it, which is what makes
/// this a search rather than a race. Walked serially it paid every switched-off
/// machine's `connect_timeout` before trying the next, which is what made
/// tailing one log wait on the whole fleet.
///
/// This compatibility wrapper preserves the historical option API. New callers
/// should use [`lookup_job`] so an unavailable host cannot become `None` and be
/// rendered as a confirmed absence.
#[cfg(feature = "system")]
pub async fn locate_job<'h>(
    client: &JobClient<'_>,
    hosts: &'h [crate::Host],
    id: &JobId,
    bounds: ReadBounds,
) -> Option<JobLocation<'h>> {
    match lookup_job(client, hosts, id, bounds).await {
        JobLookup::Found { location, .. } => Some(location),
        JobLookup::NotFound { .. } | JobLookup::Unavailable { .. } => None,
    }
}

/// Finds the host holding one job and preserves incomplete-search evidence.
///
/// One read-only poll is sent to each host, `bounds.concurrency` at a time and
/// each under `bounds.deadline`; this operation never retries a command. A host
/// with a transport or parse failure is recorded as failed, and so is a host
/// that accepted the connection and then did not finish its poll within the
/// deadline (`ReadTimedOut`): it used to hold the lookup, and every face
/// waiting on it, for as long as the channel stayed open. If no host reports
/// the job, any such failure yields [`JobLookup::Unavailable`] instead of an
/// authoritative [`JobLookup::NotFound`]. A found job wins because its
/// target-side record is direct evidence, while failures from other hosts
/// remain visible in the returned evidence.
#[cfg(feature = "system")]
pub async fn lookup_job<'h>(
    client: &JobClient<'_>,
    hosts: &'h [crate::Host],
    id: &JobId,
    bounds: ReadBounds,
) -> JobLookup<'h> {
    let mut pending = Vec::with_capacity(hosts.len());
    for host in hosts {
        pending.push(transport::within(
            &host.name,
            bounds.deadline,
            client.poll(host, slice::from_ref(id)),
        ));
    }
    let polled = fanout::buffered(pending, bounds.concurrency).await;
    let mut evidence = JobLookupEvidence {
        queried: hosts.len(),
        ..JobLookupEvidence::default()
    };
    let mut found = None;
    for (host, report) in hosts.iter().zip(polled) {
        match report {
            Ok(report) => {
                evidence.answered = evidence.answered.saturating_add(1);
                if found.is_none()
                    && let Some(observation) = report.jobs.iter().find(|job| &job.id == id)
                {
                    found = Some(JobLocation {
                        host,
                        status: observation.reconcile(&report.boot_id),
                        liveness_error: observation.liveness_error.clone(),
                    });
                }
            }
            Err(error) => evidence.record_failure(host, error),
        }
    }

    match found {
        Some(location) => JobLookup::Found { location, evidence },
        None if evidence.failed == 0 => JobLookup::NotFound { evidence },
        None => JobLookup::Unavailable { evidence },
    }
}

/// Errors while attaching a gang watch to target-side state.
#[cfg(feature = "system")]
#[derive(Debug, thiserror::Error)]
pub enum GangWatchError {
    /// No manifest matched the requested identity and host set.
    #[error("no stored gang manifest {gang_id:?} on the requested hosts")]
    NotFound {
        /// Requested manifest identity.
        gang_id: String,
    },
    /// No coordinated run exists, so a caller may consider legacy discovery.
    #[error("no coordinated run exists for gang {gang_id:?}")]
    NoCoordinatedRun {
        /// Requested manifest identity.
        gang_id: String,
    },
    /// More than one coordinated run exists and no selector was supplied.
    #[error("gang {gang_id:?} has multiple coordinated runs; select one: {run_ids:?}")]
    AmbiguousRuns {
        /// Requested manifest identity.
        gang_id: String,
        /// Available canonical run IDs.
        run_ids: Vec<RunId>,
    },
    /// The stored manifest could not be decoded.
    #[error("cannot read gang manifest: {0}")]
    Manifest(#[from] ManifestError),
    /// The stored manifest is not a valid gang plan.
    #[error("cannot build gang watch plan: {0}")]
    Gang(#[from] GangError),
    /// A target query failed before it returned a member list.
    #[error("gang watch polling failed: {0}")]
    Polling(#[from] JobClientError),
    /// A manifest was found but no retained member record was visible.
    #[error("gang {gang_id:?} has no retained member records")]
    EmptyMembership {
        /// Requested gang identity.
        gang_id: String,
    },
    /// The target data did not prove the complete admitted world and rank map.
    ///
    /// A watch must fail closed here. Treating a pruned retained record,
    /// malformed legacy metadata or a member whose identity changed as an
    /// absent rank can turn a partial gang into a false successful completion.
    /// A host that could not be read at all is not evidence about the gang:
    /// that is a [`Self::Polling`] failure, an unavailable host.
    #[error("gang {gang_id:?} membership is uncertain: {reason}")]
    MembershipUncertain {
        /// Requested gang identity.
        gang_id: String,
        /// Evidence that prevented a complete snapshot.
        reason: String,
    },
    /// The operation's progress sink rejected an event.
    #[error("gang watch progress callback failed: {0}")]
    Observer(String),
}

/// The outcome of a gang watch loop.
#[cfg(feature = "system")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GangWatchResult {
    /// Final public lifecycle.
    pub lifecycle: WatchLifecycle,
    /// Safe outcome text.
    pub summary: String,
    /// Retained progress events.
    pub events: Vec<WatchEvent>,
    /// Number of events evicted by the bounds.
    pub dropped_events: u64,
}

#[cfg(feature = "system")]
enum GangPoll {
    /// A fresh target membership observation.
    Members {
        /// The members read from hosts that answered.
        jobs: Vec<(String, JobId, JobStatus)>,
        /// What could not be read — hosts that did not answer and records
        /// that did not parse — in words, empty when the read was complete.
        unread: Vec<String>,
        /// At least one host membership poll did not answer within its bound.
        membership_poll_incomplete: bool,
        /// Evidence that cannot authorize partial policy action.
        blocking_evidence: bool,
    },
    /// The controller was detached while polling.
    Detached,
    /// The cancellation channel changed without requesting detachment.
    Retry,
}

#[cfg(feature = "system")]
fn gang_policy_deferred(
    missing: usize,
    unread: &[String],
    membership_poll_incomplete: bool,
    blocking_evidence: bool,
    worker_exit_observed: bool,
) -> bool {
    // A bounded host poll may be unread while other approved members are
    // observed. Blocking evidence still refuses policy; the design allows partial
    // action after an exit is independently observed.
    blocking_evidence
        || (!unread.is_empty() && !membership_poll_incomplete)
        || (missing > 0 && !worker_exit_observed)
}

#[cfg(feature = "system")]
fn insert_poll_observation(
    observations: &mut BTreeMap<JobId, JobObservation>,
    observation: JobObservation,
) -> Result<(), &'static str> {
    match observations.entry(observation.id.clone()) {
        btree_map::Entry::Vacant(entry) => {
            entry.insert(observation);
            Ok(())
        }
        btree_map::Entry::Occupied(entry) if entry.get() == &observation => Ok(()),
        btree_map::Entry::Occupied(_) => Err("poll observation conflicts with prior row"),
    }
}

#[cfg(feature = "system")]
fn publish_gang_event<F>(
    history: &mut WatchEventLog,
    emit: &mut F,
    kind: &str,
    text: String,
) -> Result<(), GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    let event = history.push(kind, text);
    emit_bounded(event, emit)
}

#[cfg(feature = "system")]
fn emit_bounded<F>(event: WatchEvent, emit: &mut F) -> Result<(), GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    // Structured identities are never shortened. If an untrusted host name or
    // other identity already consumes the whole event budget, omit the live
    // callback just as the history ring omits the event. Returning it would
    // violate the bounded-event contract while changing it would corrupt the
    // identity consumers use for cancellation.
    if event.fixed_bytes() > WATCH_EVENT_BYTES_CAP {
        return Ok(());
    }
    emit(event).map_err(GangWatchError::Observer)
}

#[cfg(feature = "system")]
fn publish_worker_exit<F>(
    history: &mut WatchEventLog,
    emit: &mut F,
    member: &GangWatchMember,
    host: &str,
    status: &JobStatus,
) -> Result<(), GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    let event = history.push_with_worker_exit(
        "worker_exited",
        format!("worker {} exited with {status}", member.job_id),
        Some(WatchWorkerExit {
            job_id: member.job_id.clone(),
            host: host.to_owned(),
            rank: member.rank,
            status: status.to_string(),
        }),
    );
    emit_bounded(event, emit)
}

#[cfg(feature = "system")]
fn detached_gang_result<F>(
    snapshot: &GangWatchSnapshot,
    history: &mut WatchEventLog,
    emit: &mut F,
) -> Result<GangWatchResult, GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    publish_gang_event(
        history,
        emit,
        "detached",
        format!(
            "watch detached; gang {} remains running",
            snapshot.manifest_id
        ),
    )?;
    let WatchEventSnapshot {
        events,
        dropped_events,
    } = history.snapshot();
    Ok(GangWatchResult {
        lifecycle: WatchLifecycle::Detached,
        summary: "gang supervision detached; ranks remain running".to_owned(),
        events,
        dropped_events,
    })
}

#[cfg(feature = "system")]
async fn poll_gang_members(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    snapshot: &GangWatchSnapshot,
    cancel: &mut watch::Receiver<bool>,
) -> Result<GangPoll, GangWatchError> {
    // Counted, not lenient. A timed-out name sweep is retained as
    // unread, then approved IDs are polled independently so a responsive host
    // can still provide the exit evidence needed for partial policy action.
    let poll = async {
        if let Ok(read) = time::timeout(
            GANG_WATCH_READ_DEADLINE,
            client.jobs_of_manifest_counted(
                hosts,
                &snapshot.manifest_id,
                fanout::DEFAULT_PROBE_CONCURRENCY,
            ),
        )
        .await
        {
            let membership_poll_incomplete = !read.unreachable.is_empty();
            let blocking_evidence = !read.unreadable.is_empty() || !read.liveness_errors.is_empty();
            let unread: Vec<String> = read
                .unreachable
                .iter()
                .map(|entry| {
                    format!(
                        "membership poll host {} did not answer ({})",
                        entry.host, entry.error
                    )
                })
                .chain(read.unreadable.iter().map(|record| {
                    format!(
                        "job {} on {} is unreadable ({})",
                        record.job_id, record.host, record.error
                    )
                }))
                .collect();
            let expected: BTreeSet<_> = snapshot
                .members
                .iter()
                .map(|member| (member.host.clone(), member.job_id.clone()))
                .collect();
            let mut unread = unread;
            unread.extend(
                read.liveness_errors
                    .iter()
                    .filter(|(key, _)| {
                        expected.contains(&(key.host.clone(), key.job_id.to_string()))
                    })
                    .map(|(key, error)| {
                        format!(
                            "job {} on {} has uncertain liveness ({error})",
                            key.job_id, key.host
                        )
                    }),
            );
            let jobs = read
                .jobs
                .into_iter()
                .filter(|job| is_legacy_gang_member(&job.meta))
                .map(|job| (job.host, job.meta.job_id, job.status))
                .collect();
            GangPoll::Members {
                jobs,
                unread,
                membership_poll_incomplete,
                blocking_evidence,
            }
        } else {
            let mut result = poll_approved_gang_members(client, hosts, snapshot).await;
            if let GangPoll::Members {
                unread,
                membership_poll_incomplete,
                blocking_evidence,
                ..
            } = &mut result
            {
                *membership_poll_incomplete = true;
                *blocking_evidence = !unread.is_empty();
                unread.extend(hosts.iter().map(|host| {
                    format!(
                        "host {} membership poll exceeded {} ms",
                        host.name,
                        GANG_WATCH_READ_DEADLINE.as_millis()
                    )
                }));
            }
            result
        }
    };
    tokio::select! {
        result = poll => Ok(result),
        changed = cancel.changed() => {
            if changed.is_err() || *cancel.borrow() {
                Ok(GangPoll::Detached)
            } else {
                Ok(GangPoll::Retry)
            }
        }
    }
}

#[cfg(feature = "system")]
async fn poll_approved_gang_members(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    snapshot: &GangWatchSnapshot,
) -> GangPoll {
    let by_host: BTreeMap<_, Vec<_>> = {
        let mut grouped = BTreeMap::new();
        for member in &snapshot.members {
            match JobId::parse(&member.job_id) {
                Ok(id) => grouped
                    .entry(member.host.clone())
                    .or_insert_with(Vec::new)
                    .push((member.clone(), id)),
                Err(error) => {
                    return GangPoll::Members {
                        jobs: Vec::new(),
                        unread: vec![format!("approved member has an invalid job ID: {error}")],
                        membership_poll_incomplete: false,
                        blocking_evidence: true,
                    };
                }
            }
        }
        grouped
    };
    let polls: Vec<_> = hosts
        .iter()
        .filter_map(|host| {
            let members = by_host.get(&host.name)?;
            let ids: Vec<_> = members.iter().map(|(_, id)| id.clone()).collect();
            Some((host, members, ids))
        })
        .collect();
    let reads: Vec<_> = polls
        .iter()
        .map(|(host, _, ids)| {
            transport::within(
                &host.name,
                GANG_WATCH_READ_DEADLINE,
                client.poll_scoped(host, ids, PollScope::Active),
            )
        })
        .collect();
    let reports = fanout::buffered(reads, fanout::DEFAULT_PROBE_CONCURRENCY).await;
    let mut jobs = Vec::new();
    let mut unread = Vec::new();
    for ((host, members, _), report) in polls.into_iter().zip(reports) {
        match report {
            Ok(report) => read_approved_host_report(host, members, &report, &mut jobs, &mut unread),
            Err(error) => unread.push(format!(
                "membership poll for approved members on {} did not answer ({error})",
                host.name
            )),
        }
    }
    let blocking_evidence = !unread.is_empty();
    GangPoll::Members {
        jobs,
        unread,
        membership_poll_incomplete: false,
        blocking_evidence,
    }
}

/// Takes each approved member's row from its host's report, naming a member
/// whose row is absent or whose identity is not what approval recorded.
#[cfg(feature = "system")]
fn read_approved_host_report(
    host: &crate::Host,
    members: &[(GangWatchMember, JobId)],
    report: &PollReport,
    jobs: &mut Vec<(String, JobId, JobStatus)>,
    unread: &mut Vec<String>,
) {
    for (member, id) in members {
        if let Some(observation) = report.jobs.iter().find(|row| row.id == *id) {
            if let Some(error) = &observation.liveness_error {
                unread.push(format!(
                    "approved job {} on {} has uncertain liveness ({error})",
                    member.job_id, host.name
                ));
            }
            if observation.run_id.is_some() || observation.run_id_error.is_some() {
                unread.push(format!(
                    "approved legacy job {} on {} has unexpected run identity",
                    member.job_id, host.name
                ));
            }
            jobs.push((
                host.name.clone(),
                id.clone(),
                observation.reconcile(&report.boot_id),
            ));
        } else {
            unread.push(format!(
                "approved job {} on {} was not observed",
                member.job_id, host.name
            ));
        }
    }
}

#[cfg(feature = "system")]
type CoordinatedHostTargets = Vec<(crate::Host, Vec<(GangWatchMember, JobId)>, Vec<JobId>)>;

#[cfg(feature = "system")]
fn group_coordinated_watch_targets(
    hosts: &[crate::Host],
    snapshot: &GangWatchSnapshot,
) -> Result<(CoordinatedHostTargets, Vec<String>), GangWatchError> {
    let mut grouped = BTreeMap::<String, Vec<(GangWatchMember, JobId)>>::new();
    let mut unread = Vec::new();
    for (member, job_id) in coordinated_member_targets(snapshot)? {
        if !hosts.iter().any(|host| host.name == member.host) {
            unread.push(format!(
                "pinned host {} for member {} is unavailable",
                member.host, member.job_id
            ));
            continue;
        }
        grouped
            .entry(member.host.clone())
            .or_default()
            .push((member, job_id));
    }

    let mut host_targets = Vec::with_capacity(grouped.len());
    for host in hosts {
        if let Some(members) = grouped.remove(&host.name) {
            let ids: Vec<JobId> = members.iter().map(|(_, id)| id.clone()).collect();
            host_targets.push((host.clone(), members, ids));
        }
    }
    unread.extend(
        grouped
            .into_keys()
            .map(|host| format!("pinned host {host} for coordinated members is unavailable")),
    );
    Ok((host_targets, unread))
}

#[cfg(feature = "system")]
fn reconcile_coordinated_host_poll(
    snapshot: &GangWatchSnapshot,
    run_id: &RunId,
    host: &crate::Host,
    members: &[(GangWatchMember, JobId)],
    report: PollReport,
    unread: &mut Vec<String>,
) -> Result<Vec<(String, JobId, JobStatus)>, GangWatchError> {
    let mut observations = collect_member_observations(snapshot, host, members, report.jobs)?;

    let mut jobs = Vec::with_capacity(members.len());
    for (member, job_id) in members {
        let Some(observation) = observations.remove(job_id) else {
            unread.push(format!(
                "approved member {} on {} was not visible; policy deferred",
                member.job_id, host.name
            ));
            continue;
        };
        check_member_observation_identity(snapshot, run_id, member, &observation)?;
        if let Some(error) = &observation.liveness_error {
            unread.push(format!(
                "member {} on {} has uncertain liveness ({error}); policy deferred",
                member.job_id, host.name
            ));
        }
        let status = observation.reconcile(&report.boot_id);
        jobs.push((host.name.clone(), job_id.clone(), status));
    }
    Ok(jobs)
}

/// Keeps the polled rows that belong to approved members, refusing a host
/// that reported conflicting rows for one.
#[cfg(feature = "system")]
fn collect_member_observations(
    snapshot: &GangWatchSnapshot,
    host: &crate::Host,
    members: &[(GangWatchMember, JobId)],
    polled: Vec<JobObservation>,
) -> Result<BTreeMap<JobId, JobObservation>, GangWatchError> {
    let mut observations = BTreeMap::new();
    for observation in polled {
        if !members
            .iter()
            .any(|(member, _)| member.job_id == observation.id.to_string())
        {
            continue;
        }
        if insert_poll_observation(&mut observations, observation).is_err() {
            return Err(uncertain_membership(
                &snapshot.manifest_id,
                format!(
                    "pinned host {} reported conflicting rows for a member",
                    host.name
                ),
            ));
        }
    }
    Ok(observations)
}

/// Refuses a member row whose run, manifest or gang identity is not the
/// approved run's.
#[cfg(feature = "system")]
fn check_member_observation_identity(
    snapshot: &GangWatchSnapshot,
    run_id: &RunId,
    member: &GangWatchMember,
    observation: &JobObservation,
) -> Result<(), GangWatchError> {
    if let Some(error) = observation.run_id_error.as_deref() {
        return Err(uncertain_membership(
            &snapshot.manifest_id,
            format!(
                "member {} has invalid run metadata ({error})",
                member.job_id
            ),
        ));
    }
    if observation.run_id.as_ref() != Some(run_id)
        || observation.manifest.as_deref() != Some(snapshot.manifest_id.as_str())
        || observation.gang.as_deref() != Some(snapshot.manifest_id.as_str())
    {
        return Err(uncertain_membership(
            &snapshot.manifest_id,
            format!(
                "member {} poll identity differs from the approved run",
                member.job_id
            ),
        ));
    }
    Ok(())
}

#[cfg(feature = "system")]
async fn read_coordinated_gang_members(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    snapshot: &GangWatchSnapshot,
    run_id: &RunId,
) -> Result<GangPoll, GangWatchError> {
    let (host_targets, mut unread) = group_coordinated_watch_targets(hosts, snapshot)?;
    let mut membership_poll_incomplete = !unread.is_empty();
    let mut blocking_evidence = false;
    let polls: Vec<_> = host_targets
        .iter()
        .map(|(host, _, ids)| {
            transport::within(
                &host.name,
                GANG_WATCH_READ_DEADLINE,
                client.poll_scoped(host, ids, PollScope::Active),
            )
        })
        .collect();
    let reports = fanout::buffered(polls, fanout::DEFAULT_PROBE_CONCURRENCY).await;
    let mut jobs = Vec::with_capacity(snapshot.members.len());
    for ((host, members, _ids), report) in host_targets.iter().zip(reports) {
        match report {
            Ok(report) => {
                let before = unread.len();
                jobs.extend(reconcile_coordinated_host_poll(
                    snapshot,
                    run_id,
                    host,
                    members,
                    report,
                    &mut unread,
                )?);
                blocking_evidence |= unread.len() > before;
            }
            Err(error) => {
                membership_poll_incomplete = true;
                unread.push(format!(
                    "membership poll on pinned host {} did not answer ({error})",
                    host.name
                ));
            }
        }
    }
    Ok(GangPoll::Members {
        jobs,
        unread,
        membership_poll_incomplete,
        blocking_evidence,
    })
}

#[cfg(feature = "system")]
async fn poll_coordinated_gang_members(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    snapshot: &GangWatchSnapshot,
    cancel: &mut watch::Receiver<bool>,
) -> Result<GangPoll, GangWatchError> {
    let Some(run_id) = snapshot.run_id.as_ref() else {
        return Err(uncertain_membership(
            &snapshot.manifest_id,
            "coordinated poll has no selected run ID",
        ));
    };
    let read = read_coordinated_gang_members(client, hosts, snapshot, run_id);
    tokio::select! {
        result = read => result,
        changed = cancel.changed() => {
            if changed.is_err() || *cancel.borrow() {
                Ok(GangPoll::Detached)
            } else {
                Ok(GangPoll::Retry)
            }
        }
    }
}

#[cfg(feature = "system")]
fn coordinated_member_targets(
    snapshot: &GangWatchSnapshot,
) -> Result<Vec<(GangWatchMember, JobId)>, GangWatchError> {
    if snapshot.run_id.is_none() {
        return Err(uncertain_membership(
            &snapshot.manifest_id,
            "coordinated poll has no selected run ID",
        ));
    }
    snapshot
        .members
        .iter()
        .map(|member| {
            JobId::parse(&member.job_id)
                .map(|job_id| (member.clone(), job_id))
                .map_err(|error| {
                    uncertain_membership(
                        &snapshot.manifest_id,
                        format!("approved member has an invalid job ID: {error}"),
                    )
                })
        })
        .collect()
}

#[cfg(feature = "system")]
fn validate_coordinated_member_meta(
    manifest_id: &str,
    run_id: &RunId,
    member: &GangWatchMember,
    meta: &JobMeta,
) -> Result<(), GangWatchError> {
    let rank = metadata_rank(meta).map_err(|reason| uncertain_membership(manifest_id, reason))?;
    if meta.schema != job::JOB_META_V2_SCHEMA
        || meta.run_id.as_ref() != Some(run_id)
        || meta.job_id.to_string() != member.job_id
        || meta.manifest_id.as_deref() != Some(manifest_id)
        || meta.gang_id.as_deref() != Some(manifest_id)
        || meta.host != member.host
        || Some(rank) != member.rank
    {
        return Err(uncertain_membership(
            manifest_id,
            format!(
                "job {} metadata no longer matches its approved run member",
                member.job_id
            ),
        ));
    }
    Ok(())
}

#[cfg(feature = "system")]
fn run_watch_local_identity(
    client: &JobClient<'_>,
    host: &crate::Host,
) -> Result<Option<LocalIdentity>, GangWatchError> {
    let approval = client
        .transport()
        .approval_identity(host)
        .map_err(|error| uncertain_membership(&host.name, error.to_string()))?;
    let backend = approval.get("backend").and_then(serde_json::Value::as_str);
    if !host.local {
        if backend == Some("local") {
            return Err(uncertain_membership(
                &host.name,
                "SSH run candidate resolved to the local transport backend",
            ));
        }
        return Ok(None);
    }
    if backend != Some("local") {
        return Err(uncertain_membership(
            &host.name,
            "local run candidate has no local transport identity",
        ));
    }
    let uid = approval
        .get("uid")
        .and_then(serde_json::Value::as_u64)
        .and_then(|uid| u32::try_from(uid).ok())
        .ok_or_else(|| uncertain_membership(&host.name, "local transport identity has no UID"))?;
    let hostname = approval
        .get("hostname")
        .and_then(serde_json::Value::as_str)
        .filter(|hostname| !hostname.is_empty())
        .ok_or_else(|| {
            uncertain_membership(&host.name, "local transport identity has no hostname")
        })?;
    Ok(Some(LocalIdentity {
        uid,
        hostname: hostname.to_owned(),
    }))
}

#[cfg(feature = "system")]
fn observed_snapshot_members(
    snapshot: &GangWatchSnapshot,
    by_id: &BTreeMap<String, (String, JobId, JobStatus)>,
) -> Vec<(GangWatchMember, String, JobId, JobStatus)> {
    snapshot
        .members
        .iter()
        .filter_map(|member| {
            by_id.get(&member.job_id).map(|(host, job_id, status)| {
                (member.clone(), host.clone(), job_id.clone(), status.clone())
            })
        })
        .collect()
}

#[cfg(feature = "system")]
async fn wait_for_gang_poll(interval: Duration, cancel: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        () = time::sleep(interval) => false,
        changed = cancel.changed() => changed.is_err() || *cancel.borrow(),
    }
}

#[cfg(feature = "system")]
fn finished_gang_result<F>(
    snapshot: &GangWatchSnapshot,
    dead: &[(GangWatchMember, String, JobId, JobStatus)],
    history: &mut WatchEventLog,
    emit: &mut F,
) -> Result<GangWatchResult, GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    let success = dead.iter().all(|(_, _, _, status)| status.is_success());
    let lifecycle = if success {
        WatchLifecycle::Completed
    } else {
        WatchLifecycle::Failed
    };
    let summary = if success {
        format!("gang {} completed", snapshot.manifest_id)
    } else {
        format!(
            "gang {} finished with worker failures",
            snapshot.manifest_id
        )
    };
    publish_gang_event(history, emit, "summary", summary.clone())?;
    let WatchEventSnapshot {
        events,
        dropped_events,
    } = history.snapshot();
    Ok(GangWatchResult {
        lifecycle,
        summary,
        events,
        dropped_events,
    })
}

#[cfg(feature = "system")]
async fn cancel_surviving_gang_members<F>(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    alive: Vec<(GangWatchMember, String, JobId, JobStatus)>,
    grace_secs: u32,
    history: &mut WatchEventLog,
    emit: &mut F,
) -> Result<(), GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    publish_gang_event(
        history,
        emit,
        "policy",
        format!("worker exited; cancelling {} survivor(s)", alive.len()),
    )?;
    // Every survivor is asked at once, one host's after another, before any
    // outcome is published: each cancel can wait out its grace, so a gang
    // over many hosts took the sum, and an event that could not be published
    // part way through used to leave the remaining survivors running. The
    // events keep the order of `alive`.
    let answers = ask_survivors_to_cancel(client, hosts, &alive, grace_secs).await;
    for ((member, host_name, _job_id, _status), answer) in alive.iter().zip(answers) {
        let Some(answer) = answer else {
            publish_gang_event(
                history,
                emit,
                "cancellation_error",
                format!(
                    "survivor {} host {} is unavailable",
                    member.job_id, host_name
                ),
            )?;
            continue;
        };
        publish_survivor_answer(history, emit, member, host_name, answer)?;
    }
    Ok(())
}

/// Asks every survivor's host to cancel it, one host's survivors after
/// another, and returns the answers in the order of `alive`; `None` where the
/// survivor's host is not in the inventory.
#[cfg(feature = "system")]
async fn ask_survivors_to_cancel(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    alive: &[(GangWatchMember, String, JobId, JobStatus)],
    grace_secs: u32,
) -> Vec<Option<Result<CancelOutcome, JobClientError>>> {
    let targets: Vec<Option<&crate::Host>> = alive
        .iter()
        .map(|(_, host_name, _, _)| hosts.iter().find(|host| host.name == host_name.as_str()))
        .collect();
    let runs = fanout::host_runs(
        alive
            .iter()
            .map(|(_, host_name, job_id, _)| (host_name.as_str(), job_id.as_str())),
    );
    let mut asks = Vec::with_capacity(runs.len());
    for run in runs {
        let targets = &targets;
        asks.push(async move {
            let mut answers = Vec::with_capacity(run.len());
            for index in run {
                let answer = match targets[index] {
                    Some(host) => Some(client.cancel(host, &alive[index].2, grace_secs).await),
                    None => None,
                };
                answers.push((index, answer));
            }
            answers
        });
    }
    fanout::in_given_order(fanout::buffered(asks, fanout::DEFAULT_PROBE_CONCURRENCY).await)
}

/// Publishes one survivor's cancellation answer.
#[cfg(feature = "system")]
fn publish_survivor_answer<F>(
    history: &mut WatchEventLog,
    emit: &mut F,
    member: &GangWatchMember,
    host_name: &str,
    answer: Result<CancelOutcome, JobClientError>,
) -> Result<(), GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    match answer {
        Ok(outcome) => {
            let kind = survivor_cancellation_kind(outcome);
            let event = history.push_with_survivor_cancellation(
                kind,
                format!("survivor {}: {outcome:?}", member.job_id),
                Some(WatchSurvivorCancellation {
                    job_id: member.job_id.clone(),
                    host: host_name.to_owned(),
                    outcome: format!("{outcome:?}"),
                }),
            );
            emit_bounded(event, emit)
        }
        Err(error) => publish_gang_event(
            history,
            emit,
            "cancellation_error",
            format!("survivor {}: {error}", member.job_id),
        ),
    }
}

/// The watch event kind that reports a survivor's cancel outcome.
#[cfg(feature = "system")]
fn survivor_cancellation_kind(outcome: CancelOutcome) -> &'static str {
    match outcome {
        CancelOutcome::Terminated | CancelOutcome::Killed => "survivor_cancelled",
        CancelOutcome::AlreadyGone => "survivor_already_gone",
        CancelOutcome::Unkillable => "survivor_uncancelled",
        CancelOutcome::StaleBoot
        | CancelOutcome::NoProcessGroup
        | CancelOutcome::NoSuchJob
        | CancelOutcome::Indeterminate => "cancellation_indeterminate",
    }
}

#[cfg(feature = "system")]
fn uncertain_membership(gang_id: &str, reason: impl Into<String>) -> GangWatchError {
    GangWatchError::MembershipUncertain {
        gang_id: gang_id.to_owned(),
        reason: reason.into(),
    }
}

/// A failed membership read, classified by whether a host answered.
///
/// A read that never finished — an unreachable host, or one that stalled past
/// its deadline — is an unavailable host, retryable and reported as
/// such; only what an answering host said can make the membership uncertain.
#[cfg(feature = "system")]
fn gang_read_error(gang_id: &str, error: JobClientError) -> GangWatchError {
    match error {
        error @ JobClientError::Transport(_) => GangWatchError::Polling(error),
        error => uncertain_membership(gang_id, error.to_string()),
    }
}

#[cfg(feature = "system")]
fn ensure_legacy_gang_watch(spec: &GangWatchSpec) -> Result<(), GangWatchError> {
    if spec.run_id.is_some() {
        return Err(GangWatchError::MembershipUncertain {
            gang_id: spec.gang_id.clone(),
            reason: "an explicit run_id requires snapshot_gang_watch_with_authority".to_owned(),
        });
    }
    Ok(())
}

#[cfg(feature = "system")]
fn is_legacy_gang_member(meta: &JobMeta) -> bool {
    meta.schema == contract::SCHEMA && meta.run_id.is_none() && meta.is_supported_version()
}

#[cfg(feature = "system")]
fn select_unambiguous_gang_run(gang_id: &str, run_ids: &[RunId]) -> Result<RunId, GangWatchError> {
    match run_ids {
        [] => Err(GangWatchError::NoCoordinatedRun {
            gang_id: gang_id.to_owned(),
        }),
        [run_id] => Ok(run_id.clone()),
        many => Err(GangWatchError::AmbiguousRuns {
            gang_id: gang_id.to_owned(),
            run_ids: many.to_vec(),
        }),
    }
}

#[cfg(feature = "system")]
fn metadata_rank(meta: &JobMeta) -> Result<u32, String> {
    let top_level = meta.rank;
    let axis = match meta.axes.get("rank") {
        Some(value) => Some(value.parse::<u32>().map_err(|_| {
            format!(
                "job {} has invalid legacy rank axis {:?}",
                meta.job_id, value
            )
        })?),
        None => None,
    };
    match (top_level, axis) {
        (Some(top_level), Some(axis)) if top_level != axis => Err(format!(
            "job {} has conflicting rank metadata ({top_level} and {axis})",
            meta.job_id
        )),
        (Some(rank), _) | (None, Some(rank)) => Ok(rank),
        (None, None) => Err(format!(
            "job {} has no rank in top-level or legacy metadata",
            meta.job_id
        )),
    }
}

#[cfg(feature = "system")]
fn metadata_world_size(meta: &JobMeta) -> Result<u32, String> {
    let value = meta.axes.get("world_size").ok_or_else(|| {
        format!(
            "job {} has no stored admitted world_size; legacy gang metadata is unsupported",
            meta.job_id
        )
    })?;
    let world_size = value.parse::<u32>().map_err(|_| {
        format!(
            "job {} has invalid admitted world_size {:?}",
            meta.job_id, value
        )
    })?;
    if world_size == 0 {
        return Err(format!("job {} has zero admitted world_size", meta.job_id));
    }
    Ok(world_size)
}

#[cfg(feature = "system")]
const MISSING_RANK_SAMPLE_LIMIT: usize = 8;

#[cfg(feature = "system")]
fn missing_rank_sample(world_size: u32, by_rank: &BTreeMap<u32, GangWatchMember>) -> Vec<u32> {
    let mut missing = Vec::with_capacity(MISSING_RANK_SAMPLE_LIMIT);
    let mut candidate = 0_u32;
    for rank in by_rank.keys().copied() {
        if missing.len() >= MISSING_RANK_SAMPLE_LIMIT {
            break;
        }
        while candidate < rank && missing.len() < MISSING_RANK_SAMPLE_LIMIT {
            missing.push(candidate);
            candidate = candidate.saturating_add(1);
        }
        if candidate == rank {
            candidate = candidate.saturating_add(1);
        }
    }
    while candidate < world_size && missing.len() < MISSING_RANK_SAMPLE_LIMIT {
        missing.push(candidate);
        candidate = candidate.saturating_add(1);
    }
    missing
}

#[cfg(feature = "system")]
#[allow(clippy::too_many_lines)]
fn collect_gang_resume_members(
    gang_id: &str,
    plan: &GangPlan,
    records: Vec<(String, JobMeta, JobStatus)>,
) -> Result<GangResumeMembers, GangWatchError> {
    if records.is_empty() {
        return Err(GangWatchError::EmptyMembership {
            gang_id: gang_id.to_owned(),
        });
    }

    let mut world_size = None;
    let mut by_rank = BTreeMap::new();
    let mut seen_ids = BTreeSet::new();
    for (host, meta, _status) in records {
        let (rank, member_world_size) = validate_gang_resume_member(gang_id, plan, &host, &meta)?;
        update_gang_resume_world_size(gang_id, &meta, member_world_size, &mut world_size)?;
        validate_gang_resume_rank(gang_id, &meta, rank, member_world_size)?;
        let job_id = meta.job_id.to_string();
        if !seen_ids.insert(job_id.clone()) {
            return Err(uncertain_membership(
                gang_id,
                format!("job {job_id} was observed more than once"),
            ));
        }
        if by_rank
            .insert(
                rank,
                GangWatchMember {
                    job_id,
                    host,
                    rank: Some(rank),
                },
            )
            .is_some()
        {
            return Err(uncertain_membership(
                gang_id,
                format!("rank {rank} was observed more than once"),
            ));
        }
    }

    let Some(world_size) = world_size else {
        return Err(uncertain_membership(
            gang_id,
            "no admitted world_size was available",
        ));
    };
    let missing_ranks = missing_rank_sample(world_size, &by_rank);
    Ok(GangResumeMembers {
        members: by_rank.into_values().collect(),
        world_size,
        missing_ranks,
    })
}

/// Checks a resumed member's attribution and the admitted world size against the plan.
#[cfg(feature = "system")]
fn validate_gang_resume_member(
    gang_id: &str,
    plan: &GangPlan,
    host: &str,
    meta: &JobMeta,
) -> Result<(u32, u32), GangWatchError> {
    validate_gang_resume_attribution(gang_id, host, meta)?;
    let rank = metadata_rank(meta).map_err(|reason| uncertain_membership(gang_id, reason))?;
    let member_world_size = read_gang_resume_world_size(gang_id, plan, meta)?;
    Ok((rank, member_world_size))
}

/// Checks the gang ID and host against the job's metadata.
#[cfg(feature = "system")]
fn validate_gang_resume_attribution(
    gang_id: &str,
    host: &str,
    meta: &JobMeta,
) -> Result<(), GangWatchError> {
    if meta
        .gang_id
        .as_deref()
        .is_some_and(|value| value != gang_id)
    {
        return Err(uncertain_membership(
            gang_id,
            format!(
                "job {} has gang metadata {:?}, expected {:?}",
                meta.job_id, meta.gang_id, gang_id
            ),
        ));
    }
    if meta.host != host {
        return Err(uncertain_membership(
            gang_id,
            format!(
                "job {} is recorded on host {:?} but was read from {:?}",
                meta.job_id, meta.host, host
            ),
        ));
    }
    Ok(())
}

/// Reads a resumed member's admitted world size and checks the plan quorum.
#[cfg(feature = "system")]
fn read_gang_resume_world_size(
    gang_id: &str,
    plan: &GangPlan,
    meta: &JobMeta,
) -> Result<u32, GangWatchError> {
    let member_world_size =
        metadata_world_size(meta).map_err(|reason| uncertain_membership(gang_id, reason))?;
    if member_world_size < plan.min_workers || member_world_size > plan.workers {
        return Err(uncertain_membership(
            gang_id,
            format!(
                "job {} stores admitted world_size {}, outside plan quorum {}..{}",
                meta.job_id, member_world_size, plan.min_workers, plan.workers
            ),
        ));
    }
    Ok(member_world_size)
}

/// Records the first admitted world size and requires later members to agree.
#[cfg(feature = "system")]
fn update_gang_resume_world_size(
    gang_id: &str,
    meta: &JobMeta,
    member_world_size: u32,
    world_size: &mut Option<u32>,
) -> Result<(), GangWatchError> {
    if let Some(expected) = *world_size {
        if expected != member_world_size {
            return Err(uncertain_membership(
                gang_id,
                format!(
                    "job {} stores world_size {}, but another member stores {}",
                    meta.job_id, member_world_size, expected
                ),
            ));
        }
    } else {
        *world_size = Some(member_world_size);
    }
    Ok(())
}

/// Checks that the rank fits the admitted world after world sizes have been reconciled.
#[cfg(feature = "system")]
fn validate_gang_resume_rank(
    gang_id: &str,
    meta: &JobMeta,
    rank: u32,
    member_world_size: u32,
) -> Result<(), GangWatchError> {
    if rank >= member_world_size {
        return Err(uncertain_membership(
            gang_id,
            format!(
                "job {} stores rank {}, outside admitted world_size {}",
                meta.job_id, rank, member_world_size
            ),
        ));
    }
    Ok(())
}

/// Validates retained gang records while preserving an incomplete admission
/// for the caller's partial-resume refusal.
///
/// Every returned member has a checked optional gang id, source host, rank,
/// job id and admitted world size. The admitted world size is elastic within
/// the plan's quorum; [`GangResumeMembers::missing_ranks`] is empty only when
/// the observed ranks prove the complete admitted world.
///
/// # Errors
///
/// Returns [`GangWatchError::EmptyMembership`] for an empty record set or
/// [`GangWatchError::MembershipUncertain`] for malformed, conflicting or
/// otherwise unsafe metadata.
#[cfg(feature = "system")]
pub fn validate_gang_resume_members(
    gang_id: &str,
    plan: &GangPlan,
    records: Vec<(String, JobMeta, JobStatus)>,
) -> Result<GangResumeMembers, GangWatchError> {
    collect_gang_resume_members(gang_id, plan, records)
}

/// Validates a complete retained gang snapshot for supervision.
///
/// This is the strict watch form of [`validate_gang_resume_members`]: an
/// incomplete admitted world is rejected rather than returned to a caller
/// that might mistake it for a smaller gang.
///
/// # Errors
///
/// Returns [`GangWatchError::EmptyMembership`] for an empty record set or
/// [`GangWatchError::MembershipUncertain`] for incomplete or malformed
/// membership metadata.
#[cfg(feature = "system")]
pub fn validate_gang_snapshot_members(
    gang_id: &str,
    plan: &GangPlan,
    records: Vec<(String, JobMeta, JobStatus)>,
) -> Result<Vec<GangWatchMember>, GangWatchError> {
    let validated = collect_gang_resume_members(gang_id, plan, records)?;
    if !validated.missing_ranks.is_empty() {
        return Err(uncertain_membership(
            gang_id,
            format!(
                "observed {} member(s) for admitted world_size {}; missing rank(s) sample (up to {MISSING_RANK_SAMPLE_LIMIT}) {:?}",
                validated.members.len(),
                validated.world_size,
                validated.missing_ranks
            ),
        ));
    }
    Ok(validated.members)
}

/// Reads the stored gang manifest and member records needed for approval.
///
/// This is intentionally separate from [`run_gang_watch`]. Callers must take
/// this snapshot before they show a confirmation prompt; otherwise a rank
/// ending or a manifest changing while the prompt is open changes what the
/// approval actually means. Every host read runs under `bounds.deadline`:
/// a host that stalls after the handshake is a typed polling
/// failure, as an unreachable one is, never a smaller or uncertain gang.
///
/// # Errors
///
/// Returns [`GangWatchError::NotFound`] when no manifest is found,
/// [`GangWatchError::EmptyMembership`] when it has no retained members, or a
/// typed manifest, gang-plan or polling error when the target data is invalid
/// or unavailable.
#[cfg(feature = "system")]
pub async fn snapshot_gang_watch(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    spec: &GangWatchSpec,
    bounds: ReadBounds,
) -> Result<GangWatchSnapshot, GangWatchError> {
    // An explicit selector must never fall back to retained name-path copies:
    // coordinated snapshots are owned by the run authority.
    ensure_legacy_gang_watch(spec)?;
    // The manifest and member list are read before approval so the caller can
    // bind exactly these facts into its confirmation token.
    let Some(FoundManifest {
        host: found_on,
        text,
    }) = client
        .find_manifest_strict(hosts, &spec.gang_id, bounds.deadline)
        .await
        .map_err(|error| gang_read_error(&spec.gang_id, error))?
    else {
        return Err(GangWatchError::NotFound {
            gang_id: spec.gang_id.clone(),
        });
    };
    let manifest = Manifest::from_toml(&text)?;
    let plan = GangPlan::from_manifest(&manifest)?;
    // Poll every requested host strictly. The ordinary manifest listing is
    // allowed to skip an unavailable host, but approval must preserve that
    // uncertainty: a missing rank cannot be interpreted as a smaller gang.
    let records = client
        .jobs_of_manifest_strict(hosts, &spec.gang_id, bounds.deadline)
        .await
        .map_err(|error| gang_read_error(&spec.gang_id, error))?;
    // A legacy name read must never fold coordinated job-v2 members into its
    // membership. Those records require their authority snapshot and exact
    // run selector, even when their manifest name matches this legacy copy.
    let records: Vec<_> = records
        .into_iter()
        .filter(|job| is_legacy_gang_member(&job.meta))
        .map(|job| (job.host, job.meta, job.status))
        .collect();
    let members = validate_gang_snapshot_members(&spec.gang_id, &plan, records)?;
    Ok(GangWatchSnapshot {
        manifest_id: spec.gang_id.clone(),
        run_id: None,
        found_on,
        members,
        policy: plan.on_worker_exit.into(),
        grace_secs: spec.grace_secs,
    })
}

/// Selects the explicit run ID or requires one unique catalog result.
///
/// # Errors
///
/// Returns catalog errors or a typed refusal when the catalog is empty or
/// ambiguous.
#[cfg(feature = "system")]
async fn select_gang_watch_run(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[crate::Host],
    spec: &GangWatchSpec,
    deadline: Duration,
) -> Result<RunId, GangWatchError> {
    if let Some(run_id) = &spec.run_id {
        return Ok(run_id.clone());
    }
    let catalog = client.list_runs_with_authority(Some(authority), inventory, &spec.gang_id);
    let runs = transport::within(&authority.locator, deadline, catalog)
        .await
        .map_err(GangWatchError::Polling)?;
    let run_ids: Vec<_> = runs.iter().map(|run| run.run_id.clone()).collect();
    select_unambiguous_gang_run(&spec.gang_id, &run_ids)
}

#[cfg(feature = "system")]
fn validate_gang_watch_run_snapshot(
    spec: &GangWatchSpec,
    run_id: &RunId,
    record: &RunRecord,
    snapshot: &[u8],
) -> Result<GangPlan, GangWatchError> {
    if record.kind != ManifestKind::Gang
        || record.manifest_id != spec.gang_id
        || &record.run_id != run_id
    {
        return Err(uncertain_membership(
            &spec.gang_id,
            "selected authority record is not this gang run",
        ));
    }
    let plan = parse_gang_watch_plan(spec, snapshot)?;
    validate_gang_watch_members(spec, record, &plan)?;
    Ok(plan)
}

/// Parses the selected gang's immutable manifest into a plan.
#[cfg(feature = "system")]
fn parse_gang_watch_plan(
    spec: &GangWatchSpec,
    snapshot: &[u8],
) -> Result<GangPlan, GangWatchError> {
    let text = str::from_utf8(snapshot).map_err(|error| {
        uncertain_membership(
            &spec.gang_id,
            format!("immutable run snapshot is not UTF-8 TOML: {error}"),
        )
    })?;
    let manifest = Manifest::from_toml(text)?;
    if manifest.manifest.name != spec.gang_id || manifest.manifest.kind != ManifestKind::Gang {
        return Err(uncertain_membership(
            &spec.gang_id,
            "immutable run snapshot does not describe the selected gang",
        ));
    }
    GangPlan::from_manifest(&manifest).map_err(Into::into)
}

/// Checks the persisted gang member set and requires at least one admitted rank.
#[cfg(feature = "system")]
fn validate_gang_watch_members(
    spec: &GangWatchSpec,
    record: &RunRecord,
    plan: &GangPlan,
) -> Result<(), GangWatchError> {
    if record.members.len() != plan.ranks.len() {
        return Err(uncertain_membership(
            &spec.gang_id,
            format!(
                "run records {} members for a {}-rank gang",
                record.members.len(),
                plan.ranks.len()
            ),
        ));
    }

    if record.permits.is_empty() {
        return Err(GangWatchError::EmptyMembership {
            gang_id: spec.gang_id.clone(),
        });
    }
    // The immutable member set covers the requested gang. Permits name only
    // the admitted elastic world, so unplaced ranks need no permit.
    check_gang_member_ids(spec, record, plan)
}

/// Refuses a run member that is not one of the plan's `gang-rank:N` ranks.
#[cfg(feature = "system")]
fn check_gang_member_ids(
    spec: &GangWatchSpec,
    record: &RunRecord,
    plan: &GangPlan,
) -> Result<(), GangWatchError> {
    for member in &record.members {
        let rank = member.ordinal;
        let expected_member_id = format!("gang-rank:{rank}");
        if member.id != expected_member_id || rank as usize >= plan.ranks.len() {
            return Err(uncertain_membership(
                &spec.gang_id,
                format!("run contains unexpected gang member {:?}", member.id),
            ));
        }
    }
    Ok(())
}

#[cfg(feature = "system")]
async fn read_one_gang_watch_member(
    client: &JobClient<'_>,
    selected_hosts: &[crate::Host],
    spec: &GangWatchSpec,
    record: &RunRecord,
    member: &SubmissionMember,
    permit: &RunPermit,
    deadline: Duration,
) -> Result<(String, JobMeta, JobStatus), GangWatchError> {
    // The caller validated the record against the selected run, so its own
    // run identity is the one every member must carry.
    let run_id = &record.run_id;
    let rank = member.ordinal;
    check_member_permit(spec, record, member, permit)?;
    let (host, candidate) = pinned_member_target(selected_hosts, spec, record, permit)?;
    // Reprobe at this identity boundary. A cached alias answer must not let
    // an inventory edit redirect this exact member read.
    client.forget(&host.name).await;
    // Each member read runs under the read deadline: a pinned host
    // that stalls after the handshake is an unavailable host, as an
    // unreachable one is, instead of holding the watch start open.
    let context = transport::within(&host.name, deadline, client.context(host))
        .await
        .map_err(|error| gang_read_error(&spec.gang_id, error))?;
    if member_target_changed(client, host, candidate, &context)? {
        return Err(uncertain_membership(
            &spec.gang_id,
            format!(
                "pinned member host {:?} changed target identity",
                permit.host
            ),
        ));
    }
    let (job_id, meta) =
        read_member_meta(client, host, spec, run_id, permit, rank, deadline).await?;
    let status = transport::within(&host.name, deadline, client.status(host, &job_id))
        .await
        .map_err(|error| gang_read_error(&spec.gang_id, error))?;
    Ok((host.name.clone(), meta, status))
}

/// Reads a pinned member's metadata and checks it against the approved run.
#[cfg(feature = "system")]
async fn read_member_meta(
    client: &JobClient<'_>,
    host: &crate::Host,
    spec: &GangWatchSpec,
    run_id: &RunId,
    permit: &RunPermit,
    rank: u32,
    deadline: Duration,
) -> Result<(JobId, JobMeta), GangWatchError> {
    let job_id = JobId::parse(&permit.job_id).map_err(|error| {
        uncertain_membership(&spec.gang_id, format!("invalid permit job ID: {error}"))
    })?;
    let meta = transport::within(&host.name, deadline, client.meta(host, &job_id))
        .await
        .map_err(|error| gang_read_error(&spec.gang_id, error))?;
    validate_coordinated_member_meta(
        &spec.gang_id,
        run_id,
        &GangWatchMember {
            job_id: permit.job_id.clone(),
            host: permit.host.clone(),
            rank: Some(rank),
        },
        &meta,
    )?;
    Ok((job_id, meta))
}

/// Checks that a run member is pinned to its permit's host and job identity.
#[cfg(feature = "system")]
fn check_member_permit(
    spec: &GangWatchSpec,
    record: &RunRecord,
    member: &SubmissionMember,
    permit: &RunPermit,
) -> Result<(), GangWatchError> {
    if member.host.as_deref() != Some(permit.host.as_str()) {
        return Err(uncertain_membership(
            &spec.gang_id,
            format!("run member {:?} has no pinned permit", member.id),
        ));
    }
    let expected_job_id =
        token::stable_job_id(record.run_id.as_str(), &member.id, record.created_at_ms);
    if permit.job_id != expected_job_id.to_string() {
        return Err(uncertain_membership(
            &spec.gang_id,
            format!("run member {:?} has an unexpected job identity", member.id),
        ));
    }
    Ok(())
}

/// Finds a permit's pinned host in the inventory and among the run's
/// candidates, refusing one whose endpoint changed.
#[cfg(feature = "system")]
fn pinned_member_target<'a>(
    selected_hosts: &'a [crate::Host],
    spec: &GangWatchSpec,
    record: &'a RunRecord,
    permit: &RunPermit,
) -> Result<(&'a crate::Host, &'a SubmissionCandidateHost), GangWatchError> {
    let host = selected_hosts
        .iter()
        .find(|host| host.name == permit.host)
        .ok_or_else(|| {
            uncertain_membership(
                &spec.gang_id,
                format!(
                    "pinned member host {:?} is outside the inventory",
                    permit.host
                ),
            )
        })?;
    let candidate = record
        .candidates
        .iter()
        .find(|candidate| candidate.name == permit.host)
        .ok_or_else(|| {
            uncertain_membership(
                &spec.gang_id,
                format!(
                    "pinned member host {:?} is not a run candidate",
                    permit.host
                ),
            )
        })?;
    if host.addr != candidate.addr {
        return Err(uncertain_membership(
            &spec.gang_id,
            format!("pinned member host {:?} changed endpoint", permit.host),
        ));
    }
    Ok((host, candidate))
}

/// Whether a pinned host's machine, state root or local identity differs
/// from the run candidate it was admitted as.
#[cfg(feature = "system")]
fn member_target_changed(
    client: &JobClient<'_>,
    host: &crate::Host,
    candidate: &SubmissionCandidateHost,
    context: &HostContext,
) -> Result<bool, GangWatchError> {
    Ok(
        context.capabilities.machine_id.as_deref() != Some(candidate.machine_id.as_str())
            || context.state_root.path() != candidate.state_root
            || run_watch_local_identity(client, host)? != candidate.local_identity,
    )
}

#[cfg(feature = "system")]
async fn read_gang_watch_members(
    client: &JobClient<'_>,
    selected_hosts: &[crate::Host],
    spec: &GangWatchSpec,
    record: &RunRecord,
    deadline: Duration,
) -> Result<Vec<(String, JobMeta, JobStatus)>, GangWatchError> {
    let mut records = Vec::with_capacity(record.permits.len());
    for permit in &record.permits {
        let member = record
            .members
            .iter()
            .find(|member| member.id == permit.member_id)
            .ok_or_else(|| {
                uncertain_membership(
                    &spec.gang_id,
                    format!(
                        "permit references unknown run member {:?}",
                        permit.member_id
                    ),
                )
            })?;
        records.push(
            read_one_gang_watch_member(
                client,
                selected_hosts,
                spec,
                record,
                member,
                permit,
                deadline,
            )
            .await?,
        );
    }
    Ok(records)
}

/// Reads one coordinated gang from its pinned authority.
///
/// The authority read supplies the immutable manifest snapshot. Membership
/// comes only from that run's permits; every job is read by its exact ID on its
/// pinned host and must carry matching `spacedeck/job-v2` metadata.
///
/// `inventory` is complete for authority resolution. `selected_hosts` bounds
/// member access and must contain every permit's pinned host. With no explicit
/// `spec.run_id`, the catalog must contain exactly one run. Only an empty
/// catalog returns [`GangWatchError::NoCoordinatedRun`] for legacy fallback.
/// The catalog, run-record and member reads each run under `bounds.deadline`.
///
/// # Errors
///
/// Returns typed authority, plan, or membership failures without legacy
/// fallback. Only [`GangWatchError::NoCoordinatedRun`] permits that fallback.
#[cfg(feature = "system")]
pub async fn snapshot_gang_watch_with_authority(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[crate::Host],
    selected_hosts: &[crate::Host],
    spec: &GangWatchSpec,
    bounds: ReadBounds,
) -> Result<GangWatchSnapshot, GangWatchError> {
    let run_id = select_gang_watch_run(client, authority, inventory, spec, bounds.deadline).await?;
    let read = client.read_run_with_authority(Some(authority), inventory, &spec.gang_id, &run_id);
    let selected = transport::within(&authority.locator, bounds.deadline, read)
        .await
        .map_err(GangWatchError::Polling)?;
    let CoordinatedRun { record, snapshot } = selected;
    let plan = validate_gang_watch_run_snapshot(spec, &run_id, &record, &snapshot)?;
    let records =
        read_gang_watch_members(client, selected_hosts, spec, &record, bounds.deadline).await?;
    let members = validate_gang_snapshot_members(&spec.gang_id, &plan, records)?;
    Ok(GangWatchSnapshot {
        manifest_id: spec.gang_id.clone(),
        run_id: Some(run_id),
        found_on: authority.locator.clone(),
        members,
        policy: plan.on_worker_exit.into(),
        grace_secs: spec.grace_secs,
    })
}

/// Runs the core gang supervision loop against a pre-approved snapshot.
///
/// The callback receives bounded, ordered events and may persist or broadcast
/// them. A cancellation signal only detaches this controller: it never kills a
/// gang merely because the watching client disconnected. The approved
/// `kill` policy is applied only while this loop remains attached.
///
/// # Errors
///
/// Returns a polling, empty-membership or cancellation-observer error. A
/// detached controller is reported as a successful [`WatchLifecycle::Detached`]
/// result because the gang ranks remain running.
#[cfg(feature = "system")]
pub async fn run_gang_watch<F>(
    client: &JobClient<'_>,
    hosts: Vec<crate::Host>,
    snapshot: GangWatchSnapshot,
    interval: Duration,
    cancel: &mut watch::Receiver<bool>,
    mut emit: F,
) -> Result<GangWatchResult, GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    let mut history = WatchEventLog::default();
    let mut reported = BTreeSet::new();
    let interval = interval.max(Duration::from_secs(1));
    publish_gang_watch_attached(&snapshot, &mut history, &mut emit)?;
    let mut context = GangWatchContext {
        client,
        hosts: &hosts,
        snapshot: &snapshot,
        interval,
        cancel,
        history: &mut history,
        reported: &mut reported,
        emit: &mut emit,
    };

    loop {
        if *context.cancel.borrow() {
            return detached_gang_result(context.snapshot, context.history, context.emit);
        }
        let poll = poll_snapshot_gang_members(
            context.client,
            context.hosts,
            context.snapshot,
            context.cancel,
        )
        .await?;
        if let Some(result) = process_gang_watch_poll(&mut context, poll).await? {
            return Ok(result);
        }
    }
}

/// Holds mutable state shared by gang watch helpers.
#[cfg(feature = "system")]
struct GangWatchContext<'a, 'client, F> {
    client: &'a JobClient<'client>,
    hosts: &'a [crate::Host],
    snapshot: &'a GangWatchSnapshot,
    interval: Duration,
    cancel: &'a mut watch::Receiver<bool>,
    history: &'a mut WatchEventLog,
    reported: &'a mut BTreeSet<String>,
    emit: &'a mut F,
}

#[cfg(feature = "system")]
/// Publishes the initial gang watch event.
fn publish_gang_watch_attached<F>(
    snapshot: &GangWatchSnapshot,
    history: &mut WatchEventLog,
    emit: &mut F,
) -> Result<(), GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    publish_gang_event(
        history,
        emit,
        "attached",
        format!(
            "watching gang {} with {} member(s)",
            snapshot.manifest_id,
            snapshot.members.len()
        ),
    )
}

#[cfg(feature = "system")]
/// Polls the selected membership path for a snapshot.
async fn poll_snapshot_gang_members(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    snapshot: &GangWatchSnapshot,
    cancel: &mut watch::Receiver<bool>,
) -> Result<GangPoll, GangWatchError> {
    if snapshot.run_id.is_some() {
        poll_coordinated_gang_members(client, hosts, snapshot, cancel).await
    } else {
        poll_gang_members(client, hosts, snapshot, cancel).await
    }
}

#[cfg(feature = "system")]
/// Applies one membership poll and returns when supervision is complete.
async fn process_gang_watch_poll<F>(
    context: &mut GangWatchContext<'_, '_, F>,
    poll: GangPoll,
) -> Result<Option<GangWatchResult>, GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    match poll {
        GangPoll::Detached => {
            detached_gang_result(context.snapshot, context.history, context.emit).map(Some)
        }
        GangPoll::Retry => Ok(None),
        GangPoll::Members {
            jobs,
            unread,
            membership_poll_incomplete,
            blocking_evidence,
        } => {
            process_gang_watch_members(
                context,
                jobs,
                unread,
                membership_poll_incomplete,
                blocking_evidence,
            )
            .await
        }
    }
}

#[cfg(feature = "system")]
/// Applies policy to the observed membership and advances the watch.
async fn process_gang_watch_members<F>(
    context: &mut GangWatchContext<'_, '_, F>,
    jobs: Vec<(String, JobId, JobStatus)>,
    unread: Vec<String>,
    membership_poll_incomplete: bool,
    blocking_evidence: bool,
) -> Result<Option<GangWatchResult>, GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    ensure_gang_watch_members_observed(context.snapshot, &jobs, &unread)?;
    let by_id: BTreeMap<_, _> = jobs
        .into_iter()
        .map(|(host, job_id, status)| (job_id.to_string(), (host, job_id, status)))
        .collect();
    let missing = context
        .snapshot
        .members
        .iter()
        .filter(|member| !by_id.contains_key(&member.job_id))
        .count();
    let observed = observed_snapshot_members(context.snapshot, &by_id);
    let (dead, alive): (Vec<_>, Vec<_>) = observed
        .into_iter()
        .partition(|(_, _, _, status)| status.is_terminal());

    if gang_policy_deferred(
        missing,
        &unread,
        membership_poll_incomplete,
        blocking_evidence,
        !dead.is_empty(),
    ) {
        publish_gang_policy_deferred(missing, &unread, context.history, context.emit)?;
        return wait_gang_watch_next(
            context.snapshot,
            context.interval,
            context.cancel,
            context.history,
            context.emit,
        )
        .await;
    }
    publish_new_gang_worker_exits(&dead, context.reported, context.history, context.emit)?;
    if dead.is_empty() {
        return wait_gang_watch_next(
            context.snapshot,
            context.interval,
            context.cancel,
            context.history,
            context.emit,
        )
        .await;
    }
    if alive.is_empty() {
        return finished_gang_result(context.snapshot, &dead, context.history, context.emit)
            .map(Some);
    }
    if context.snapshot.policy == WatchPolicy::Kill {
        return cancel_gang_watch_survivors(context, alive, &unread)
            .await
            .map(Some);
    }
    publish_gang_watch_policy(context.snapshot, alive.len(), context.history, context.emit)?;
    wait_gang_watch_next(
        context.snapshot,
        context.interval,
        context.cancel,
        context.history,
        context.emit,
    )
    .await
}

#[cfg(feature = "system")]
/// Rejects an empty, fully readable gang membership poll.
fn ensure_gang_watch_members_observed(
    snapshot: &GangWatchSnapshot,
    jobs: &[(String, JobId, JobStatus)],
    unread: &[String],
) -> Result<(), GangWatchError> {
    if jobs.is_empty() && unread.is_empty() {
        return Err(GangWatchError::EmptyMembership {
            gang_id: snapshot.manifest_id.clone(),
        });
    }
    Ok(())
}

#[cfg(feature = "system")]
/// Publishes why incomplete membership prevents a policy action.
fn publish_gang_policy_deferred<F>(
    missing: usize,
    unread: &[String],
    history: &mut WatchEventLog,
    emit: &mut F,
) -> Result<(), GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    let text = if unread.is_empty() {
        format!("{missing} approved gang member(s) were not visible; policy deferred")
    } else {
        format!(
            "{missing} approved gang member(s) were not visible ({}); policy deferred",
            unread.join("; ")
        )
    };
    publish_gang_event(history, emit, "polling_error", text)
}

#[cfg(feature = "system")]
/// Publishes each newly observed terminal worker once.
fn publish_new_gang_worker_exits<F>(
    dead: &[(GangWatchMember, String, JobId, JobStatus)],
    reported: &mut BTreeSet<String>,
    history: &mut WatchEventLog,
    emit: &mut F,
) -> Result<(), GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    for (member, host, _job_id, status) in dead {
        if reported.insert(member.job_id.clone()) {
            publish_worker_exit(history, emit, member, host, status)?;
        }
    }
    Ok(())
}

#[cfg(feature = "system")]
/// Waits for the next poll or returns the detached lifecycle.
async fn wait_gang_watch_next<F>(
    snapshot: &GangWatchSnapshot,
    interval: Duration,
    cancel: &mut watch::Receiver<bool>,
    history: &mut WatchEventLog,
    emit: &mut F,
) -> Result<Option<GangWatchResult>, GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    if wait_for_gang_poll(interval, cancel).await {
        detached_gang_result(snapshot, history, emit).map(Some)
    } else {
        Ok(None)
    }
}

#[cfg(feature = "system")]
/// Publishes the notify or ignore policy event.
fn publish_gang_watch_policy<F>(
    snapshot: &GangWatchSnapshot,
    alive: usize,
    history: &mut WatchEventLog,
    emit: &mut F,
) -> Result<(), GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    publish_gang_event(
        history,
        emit,
        "policy",
        format!(
            "worker exit observed; {alive} survivor(s) remain under {:?}",
            snapshot.policy
        ),
    )
}

#[cfg(feature = "system")]
/// Cancels known survivors and builds the failed watch result.
async fn cancel_gang_watch_survivors<F>(
    context: &mut GangWatchContext<'_, '_, F>,
    alive: Vec<(GangWatchMember, String, JobId, JobStatus)>,
    unread: &[String],
) -> Result<GangWatchResult, GangWatchError>
where
    F: FnMut(WatchEvent) -> Result<(), String>,
{
    let alive_count = alive.len();
    cancel_surviving_gang_members(
        context.client,
        context.hosts,
        alive,
        context.snapshot.grace_secs,
        context.history,
        context.emit,
    )
    .await?;
    let summary = if unread.is_empty() {
        format!(
            "gang {} failed; {} survivor(s) cancellation requested",
            context.snapshot.manifest_id, alive_count
        )
    } else {
        format!(
            "gang {} failed; {} observed survivor(s) cancellation requested; membership poll incomplete: {}",
            context.snapshot.manifest_id,
            alive_count,
            unread.join("; ")
        )
    };
    publish_gang_event(context.history, context.emit, "summary", summary.clone())?;
    let WatchEventSnapshot {
        events,
        dropped_events,
    } = context.history.snapshot();
    Ok(GangWatchResult {
        lifecycle: WatchLifecycle::Failed,
        summary,
        events,
        dropped_events,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "ops/watch_tests.rs"]
mod watch_tests;
