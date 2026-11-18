//! The machine-readable output contracts.
//!
//! Schema stability is a promise, so these types are the contract rather than a
//! rendering of it: `--json` output *is* these serde types, which is what stops
//! a separate "machine format" from drifting away from the core API.
//!
//! There are deliberately two shapes, because one cannot cover both cases:
//!
//! * Commands that finish emit a single [`Envelope`].
//! * Commands that stream — `run --stream`, `tail --follow`, `status --watch` —
//!   emit **NDJSON**: one [`StreamEvent`] per line, each carrying a `type`
//!   discriminator, closed by a final `summary` event holding the same fields
//!   the envelope would have had. A single envelope cannot express a stream
//!   without buffering until completion, which defeats the point of streaming.
//!
//! Both shapes carry the `schema` key, and evolution within v1 is additive only.

use std::collections::BTreeMap;

use crate::hostset::HostSetError;
#[cfg(feature = "system")]
use crate::jobs::CancelError;
#[cfg(feature = "system")]
use crate::jobs::JobClientError;
#[cfg(feature = "system")]
use crate::launch::LaunchError;
#[cfg(feature = "system")]
use crate::plan::GateError;
#[cfg(feature = "system")]
use crate::schedule::PrepareError;
#[cfg(feature = "system")]
use crate::schedule::ResumeError;
#[cfg(feature = "system")]
use crate::schedule::SubmitError;
use crate::session::SessionError;
use crate::telemetry::HostSample;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::fmt::{Display, Formatter};
use std::str::FromStr;

/// The schema identifier stamped on every machine-readable object.
pub const SCHEMA: &str = "spacedeck/v1";

/// Maximum output retained by one aggregate response.
///
/// Per-host transport output has its own ceiling. This separate budget keeps a
/// fan-out from multiplying that ceiling by the number of hosts before a face
/// can serialize the answer. Admission is deterministic in the supplied
/// result order, which is host order for the executor.
pub const AGGREGATE_OUTPUT_CEILING_BYTES: usize = 64 << 20;

/// Compatibility alias for callers that describe limits as maxima.
pub const MAX_AGGREGATE_OUTPUT_BYTES: usize = AGGREGATE_OUTPUT_CEILING_BYTES;

/// Returns the largest prefix of `text` that ends on a UTF-8 boundary and fits
/// in `max_bytes`.
///
/// The helper is crate-visible so the system transport can apply the same
/// byte-level rule before decoding channel data. A character can occupy more
/// than one byte; counting characters here would make the memory bound false.
pub(crate) fn utf8_prefix_len(text: &str, max_bytes: usize) -> usize {
    let mut end = text.len().min(max_bytes);
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    end
}

/// Truncates a valid UTF-8 string to a byte budget and reports whether bytes
/// were removed.
pub(crate) fn truncate_utf8(text: &mut String, max_bytes: usize) -> bool {
    if text.len() <= max_bytes {
        return false;
    }
    text.truncate(utf8_prefix_len(text, max_bytes));
    true
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_false(value: &bool) -> bool {
    !*value
}

/// Bounds the output carried by a set of host results.
///
/// Standard output is admitted before standard error for each result, and
/// results are visited in their supplied order. The rule is intentionally
/// simple and stable: a completion arriving earlier cannot consume more of the
/// shared budget than a host that appears later in the canonical result list.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OutputBound {
    /// Bytes retained across both output streams.
    pub retained_bytes: usize,
    /// Whether at least one stream was shortened.
    pub truncated: bool,
}

/// Applies an aggregate output budget in place.
#[must_use]
pub fn bound_results(results: &mut [HostResult], max_bytes: usize) -> OutputBound {
    let mut bound = OutputBound::default();
    let mut remaining = max_bytes;
    for result in results {
        bound.truncated |= output_was_truncated(result);
        let stdout_limit = remaining.min(result.stdout.len());
        if truncate_utf8(&mut result.stdout, stdout_limit) {
            bound.truncated = true;
        }
        remaining -= result.stdout.len();

        let stderr_limit = remaining.min(result.stderr.len());
        if truncate_utf8(&mut result.stderr, stderr_limit) {
            bound.truncated = true;
        }
        remaining -= result.stderr.len();
        bound.retained_bytes = bound
            .retained_bytes
            .saturating_add(result.stdout.len().saturating_add(result.stderr.len()));
    }
    bound
}

/// How one host's participation in a fan-out ended.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostStatus {
    /// The command ran and exited zero.
    Ok,
    /// The command ran and exited non-zero.
    Failed,
    /// The host could not be reached, or authentication failed.
    ///
    /// Deliberately its own class rather than a kind of failure: a network blip
    /// and a failing command call for different responses, and telemetry treats
    /// reachability as a fact rather than an error.
    Unreachable,
    /// The operation was cancelled before this host finished.
    Cancelled,
}

/// One host's result within a fan-out.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostResult {
    /// Inventory name of the host.
    pub host: String,
    /// Outcome class.
    pub status: HostStatus,
    /// The remote command's exit code, when it ran at all.
    ///
    /// This is the *payload's* code, and it is data. It never becomes
    /// spacedeck's own exit code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit: Option<i32>,
    /// Captured standard output.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stdout: String,
    /// Captured standard error.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stderr: String,
    /// Wall-clock duration of this host's operation.
    pub duration_ms: u64,
    /// Why the host is unreachable, or why the operation failed before running.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Whether asking this host again could plausibly succeed.
    ///
    /// Filled from the transport's own classification for rows that did not
    /// run — `unreachable`, or a command that failed to start — so a `ping`
    /// row and a `run` row say the same thing about the same host. `None`
    /// when the command ran: its exit code is the answer then, not a retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
}

impl HostResult {
    /// Builds a successful result.
    #[must_use]
    pub fn ok(host: impl Into<String>, exit: i32, stdout: String, duration_ms: u64) -> Self {
        Self {
            host: host.into(),
            status: if exit == 0 {
                HostStatus::Ok
            } else {
                HostStatus::Failed
            },
            exit: Some(exit),
            stdout,
            stderr: String::new(),
            duration_ms,
            error: None,
            retryable: None,
        }
    }

    /// Builds an unreachable result.
    #[must_use]
    pub fn unreachable(
        host: impl Into<String>,
        error: impl Into<String>,
        duration_ms: u64,
    ) -> Self {
        Self {
            host: host.into(),
            status: HostStatus::Unreachable,
            exit: None,
            stdout: String::new(),
            stderr: String::new(),
            duration_ms,
            error: Some(error.into()),
            retryable: None,
        }
    }
}

pub(crate) const OUTPUT_TRUNCATION_MARKER: &str = "spacedeck: output passed ";

fn output_was_truncated(result: &HostResult) -> bool {
    result.stderr.contains(OUTPUT_TRUNCATION_MARKER)
        || result
            .error
            .as_deref()
            .is_some_and(|error| error.starts_with(OUTPUT_TRUNCATION_MARKER))
}

/// Counts across a fan-out.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Summary {
    /// Hosts addressed.
    pub total: usize,
    /// Hosts that succeeded.
    pub ok: usize,
    /// Hosts whose command failed.
    pub failed: usize,
    /// Hosts that could not be reached.
    pub unreachable: usize,
    /// Hosts cancelled before finishing.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub cancelled: usize,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(n: &usize) -> bool {
    *n == 0
}

impl Summary {
    /// Counts a slice of results.
    #[must_use]
    pub fn of(results: &[HostResult]) -> Self {
        let mut s = Self {
            total: results.len(),
            ..Self::default()
        };
        for r in results {
            match r.status {
                HostStatus::Ok => s.ok += 1,
                HostStatus::Failed => s.failed += 1,
                HostStatus::Unreachable => s.unreachable += 1,
                HostStatus::Cancelled => s.cancelled += 1,
            }
        }
        s
    }

    /// Classifies the fan-out into spacedeck's stable exit-code contract.
    ///
    /// This classifies *spacedeck's* outcome, never the payload's. A job that
    /// legitimately exits 2, or optimizer's exit 42 meaning "pruned", must not be
    /// confusable with spacedeck's own usage error.
    #[must_use]
    pub fn exit_code(&self) -> ExitCode {
        if self.cancelled > 0 {
            return ExitCode::Cancelled;
        }
        if self.total == 0 {
            // An expression that resolves to no hosts executed nothing, which
            // is a usage problem rather than a silent success.
            return ExitCode::Usage;
        }
        if self.ok == self.total {
            ExitCode::Success
        } else if self.ok == 0 {
            ExitCode::TotalFailure
        } else {
            ExitCode::PartialFailure
        }
    }
}

/// A machine-readable classification of a refusal.
///
/// The exit code classifies the fan-out and nothing else, so an agent deciding
/// what to do about a refusal had only the English sentence to go on — and a
/// sentence is not an interface: "host \"sprak1\" is not in the inventory (did
/// you mean \"queue1\"?)" and "the host set matched no hosts" call for
/// different actions and differ only in prose. The MCP face sends one in an
/// error's `data`, the HTTP face as `code` in the failure envelope, and the
/// command line's `--json` error envelope as `code` whenever the failing
/// operation named one; a failure written only for a person carries
/// the sentence alone rather than a guessed classification.
///
/// The wire form is the variant name in `snake_case`, which a test pins.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// A host named by the expression is not in the inventory.
    UnknownHost,
    /// A group named by the expression is not defined.
    UnknownGroup,
    /// The expression parsed but named nothing.
    MatchedNothing,
    /// The expression named more hosts than `limits.max_hosts_per_op`.
    TooManyHosts,
    /// A host in the set is tagged `no-exec` and the verb runs something.
    NoExec,
    /// Nothing in the resolved set may take the work now: every host was kept
    /// out by a weekday reservation, a closed inventory window,
    /// or by placement, and nothing ran.
    NoEligibleHost,
    /// A host is not the machine its inventory entry describes: the probe
    /// contradicted its `machine_id` or `hostname` expectation, and
    /// nothing ran there.
    IdentityMismatch,
    /// The host-set expression does not parse, or names a host outside the
    /// inventory that a job path cannot hold as one component.
    InvalidHostSet,
    /// The manifest does not parse, or does not expand.
    InvalidManifest,
    /// The arguments are wrong: missing, contradictory, or unparseable.
    InvalidArguments,
    /// The call needs a plan token it did not carry.
    PlanRequired,
    /// The plan token was unknown, spent, expired, or minted for another call.
    PlanRefused,
    /// What was asked for is not there: a job, a manifest, a profile, a
    /// session. The caller's error on every face — MCP `invalid_params`,
    /// HTTP 404, command-line exit 2 — because nothing ran on its behalf.
    NotFound,
    /// A host could not be reached, or the command could not be run on it.
    /// Retryable when the transport says so — MCP `internal_error` with
    /// `retryable` in `data`, or an `isError` result for a listing no host
    /// answered; HTTP 503, beside the row for a ping; command-line exit 3 (or
    /// 1 when some hosts answered).
    Unreachable,
    /// Something went wrong that is not the caller's fault, including a host
    /// that answered with malformed pane data.
    Internal,
}

impl ErrorCode {
    /// The wire form: the variant name in `snake_case`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnknownHost => "unknown_host",
            Self::UnknownGroup => "unknown_group",
            Self::MatchedNothing => "matched_nothing",
            Self::TooManyHosts => "too_many_hosts",
            Self::NoExec => "no_exec",
            Self::NoEligibleHost => "no_eligible_host",
            Self::IdentityMismatch => "identity_mismatch",
            Self::InvalidHostSet => "invalid_host_set",
            Self::InvalidManifest => "invalid_manifest",
            Self::InvalidArguments => "invalid_arguments",
            Self::PlanRequired => "plan_required",
            Self::PlanRefused => "plan_refused",
            Self::NotFound => "not_found",
            Self::Unreachable => "unreachable",
            Self::Internal => "internal",
        }
    }
}

impl FromStr for ErrorCode {
    type Err = ();

    /// Reads a code back from its wire form.
    ///
    /// The inverse of [`ErrorCode::as_str`], for a face that receives a
    /// refusal as text — the HTTP face wraps the MCP face's tools, so a code
    /// that crossed that boundary as a string has to survive the crossing
    /// rather than flatten to "something went wrong".
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        [
            Self::UnknownHost,
            Self::UnknownGroup,
            Self::MatchedNothing,
            Self::TooManyHosts,
            Self::NoExec,
            Self::NoEligibleHost,
            Self::IdentityMismatch,
            Self::InvalidHostSet,
            Self::InvalidManifest,
            Self::InvalidArguments,
            Self::PlanRequired,
            Self::PlanRefused,
            Self::NotFound,
            Self::Unreachable,
            Self::Internal,
        ]
        .into_iter()
        .find(|code| code.as_str() == text)
        .ok_or(())
    }
}

impl Display for ErrorCode {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<&HostSetError> for ErrorCode {
    fn from(error: &HostSetError) -> Self {
        use crate::hostset::HostSetError as E;

        match error {
            E::UnknownHost { .. } => Self::UnknownHost,
            E::UnknownGroup { .. } => Self::UnknownGroup,
            E::MatchedNothing { .. } => Self::MatchedNothing,
            E::TooManyHosts { .. } => Self::TooManyHosts,
            E::NoExec { .. } => Self::NoExec,
            E::Empty
            | E::UnclosedBracket { .. }
            | E::InvalidRange { .. }
            | E::TooLarge { .. }
            | E::TooManyGroups { .. }
            | E::PathUnsafeHost { .. }
            | E::OptionLikeHost { .. } => Self::InvalidHostSet,
        }
    }
}

/// Classifies a session-layer cause without requiring a system-backed client.
///
/// Session data crosses the HTTP boundary into a WASM face, so the shared
/// contract owns this mapping even though session operations themselves are
/// system-gated.
impl From<&SessionError> for ErrorCode {
    fn from(error: &SessionError) -> Self {
        use crate::session::SessionError as E;

        match error {
            E::MalformedTarget { .. }
            | E::EmptyName
            | E::MalformedName { .. }
            | E::ZellijOptionLikeName { .. } => Self::InvalidArguments,
            #[cfg(feature = "system")]
            E::NotLocal { .. } => Self::InvalidArguments,
            E::NoSuchSession { .. } => Self::NotFound,
            #[cfg(feature = "system")]
            E::Transport { .. } => Self::Unreachable,
            E::MalformedPeek { .. } => Self::Internal,
        }
    }
}

#[cfg(feature = "system")]
impl From<&GateError> for ErrorCode {
    fn from(_: &GateError) -> Self {
        Self::PlanRefused
    }
}

// The ones below name types that only exist with `system`: a cancel, a
// manifest, a resume and a job client are all things a browser build has
// no way to perform. The codes themselves are not gated — a face that receives one of
// these over HTTP still reads it by name.
#[cfg(feature = "system")]
impl From<&CancelError> for ErrorCode {
    fn from(_: &CancelError) -> Self {
        Self::InvalidArguments
    }
}

#[cfg(feature = "system")]
impl From<&PrepareError> for ErrorCode {
    fn from(error: &PrepareError) -> Self {
        use crate::schedule::PrepareError as E;

        match error {
            E::Parse(_) | E::Expand(_) => Self::InvalidManifest,
            // A host-set failure from a manifest is about the inventory, not
            // about the file, and the code should send a reader to the same
            // place the message does.
            E::Hosts(_) => Self::InvalidHostSet,
        }
    }
}

#[cfg(feature = "system")]
impl From<&ResumeError> for ErrorCode {
    fn from(error: &ResumeError) -> Self {
        use crate::schedule::ResumeError as E;

        match error {
            E::AmbiguousRuns { .. }
            | E::LegacyPlacementRefused { .. }
            | E::RunCapIncrease { .. } => Self::InvalidArguments,
            E::UnknownRun { .. } | E::NotStored { .. } => Self::NotFound,
            E::Stored { .. } => Self::InvalidManifest,
            E::Hosts(_) => Self::InvalidHostSet,
            // The narrowing parsed and resolved, but its intersection with a
            // remaining job's own host set named nothing.
            E::NarrowedAway { .. } => Self::MatchedNothing,
            E::Client(inner) => Self::from(inner),
            // Whatever the first host's error was, the resume refused because
            // the fleet could not be read: never `not_found`, never `internal`.
            // Retryability comes from `ResumeError::retryable`.
            E::Unreachable { .. } => Self::Unreachable,
            // The host answered and a retained record on it is broken: not a
            // fleet that could not be asked, and not a missing thing either.
            // Nothing a caller sent is wrong, so it is the one code left.
            E::UnreadableRecord { .. } => Self::Internal,
        }
    }
}

#[cfg(feature = "system")]
impl From<&SubmitError> for ErrorCode {
    fn from(error: &SubmitError) -> Self {
        use crate::schedule::SubmitError as E;

        match error {
            E::Client(inner) => Self::from(inner),
            E::RunCoordinationRequired | E::RunIdNotSelectable | E::RunCapIncrease { .. } => {
                Self::InvalidArguments
            }
            E::RunSelection(inner) => Self::from(inner.as_ref()),
            E::RunProgressUnknown { .. }
            | E::TokenExecutionUnknown { .. }
            | E::PreLaunchHook { .. }
            | E::TokenPending { .. }
            | E::GangReservationRefused => Self::Internal,
            E::TokenConflict { .. } | E::GangAdmission(_) => Self::InvalidArguments,
            E::Fingerprint(_) => Self::InvalidManifest,
            E::ManifestStore { source, .. } | E::ManifestStoreIndeterminate { source, .. } => {
                Self::from(source.as_ref())
            }
        }
    }
}

#[cfg(feature = "system")]
impl From<&JobClientError> for ErrorCode {
    fn from(error: &JobClientError) -> Self {
        use crate::jobs::JobClientError as E;

        match error {
            E::Transport(_) => Self::Unreachable,
            E::Session(inner) => Self::from(inner),
            E::AcknowledgedRunProgress { source, .. } | E::PartialGangLaunch { source, .. } => {
                Self::from(source.as_ref())
            }
            E::NoSuchJob { .. } => Self::NotFound,
            E::IdentityMismatch { .. } => Self::IdentityMismatch,
            // Refused before any rank started, as `run` refuses a host
            // outside its window.
            E::GangHostClosed { .. } => Self::NoEligibleHost,
            E::Launch(LaunchError::Metadata { .. }) => Self::Internal,
            // Every launch refusal but metadata serialisation is about the
            // command or environment the caller sent, and nothing was started.
            E::LogFollowZeroBytes | E::Launch(_) => Self::InvalidArguments,
            _ => Self::Internal,
        }
    }
}

/// spacedeck's stable process exit codes.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum ExitCode {
    /// Success on all targets.
    Success = 0,
    /// Some hosts or jobs failed.
    PartialFailure = 1,
    /// Usage or configuration error; nothing was executed.
    Usage = 2,
    /// All targets failed or were unreachable.
    TotalFailure = 3,
    /// Cancelled by the user or a signal.
    Cancelled = 4,
}

impl ExitCode {
    /// Every code, in numeric order.
    ///
    /// The table `spacedeck schema` carries, and the one `docs/automation.md`
    /// transcribes; a test keeps the two agreeing.
    pub const ALL: [Self; 5] = [
        Self::Success,
        Self::PartialFailure,
        Self::Usage,
        Self::TotalFailure,
        Self::Cancelled,
    ];

    /// The code's name, as the schema document spells it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::PartialFailure => "partial_failure",
            Self::Usage => "usage",
            Self::TotalFailure => "total_failure",
            Self::Cancelled => "cancelled",
        }
    }

    /// One line saying what the code classifies.
    ///
    /// It classifies spacedeck's outcome and never the payload's: a job that
    /// exits 2 is a field in the results, not this process's code.
    #[must_use]
    pub fn meaning(self) -> &'static str {
        match self {
            Self::Success => "everything succeeded",
            Self::PartialFailure => "partial failure: some hosts or jobs failed",
            Self::Usage => "usage or configuration error; nothing ran",
            Self::TotalFailure => "total failure: every target failed or was unreachable",
            Self::Cancelled => "cancelled by the user or a signal",
        }
    }
}

impl From<ExitCode> for i32 {
    fn from(code: ExitCode) -> Self {
        code as Self
    }
}

/// The result envelope emitted by commands that terminate.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    /// Schema identifier; always [`SCHEMA`] within v1.
    pub schema: String,
    /// Whether every host succeeded.
    pub ok: bool,
    /// The verb that produced this envelope.
    pub command: String,
    /// Per-host results, in host-set order.
    pub results: Vec<HostResult>,
    /// Counts.
    pub summary: Summary,
    /// Whether the aggregate output budget shortened one or more results.
    ///
    /// This field is additive and omitted for the ordinary, lossless case, so
    /// existing readers continue to accept the envelope unchanged.
    #[serde(default, skip_serializing_if = "is_false")]
    pub output_truncated: bool,
}

impl Envelope {
    /// Builds an envelope from a command name and its results.
    #[must_use]
    pub fn new(command: impl Into<String>, mut results: Vec<HostResult>) -> Self {
        let output = bound_results(&mut results, AGGREGATE_OUTPUT_CEILING_BYTES);
        let summary = Summary::of(&results);
        Self {
            schema: SCHEMA.to_owned(),
            ok: summary.exit_code() == ExitCode::Success,
            command: command.into(),
            results,
            summary,
            output_truncated: output.truncated,
        }
    }
}

/// One line of an NDJSON stream.
///
/// The `type` discriminator is the first thing a consumer reads, and the
/// variants are additive within v1.
///
/// Not `Eq`: a telemetry sample carries load averages, and floats have no
/// total equality.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamEvent {
    /// One line of output from one host.
    Line {
        /// Schema identifier.
        schema: String,
        /// Host that produced the line.
        host: String,
        /// Which stream it came from.
        stream: Stream,
        /// The line, without its trailing newline.
        text: String,
        /// Whether this fragment continues a logical line emitted earlier.
        #[serde(default, skip_serializing_if = "is_false")]
        continuation: bool,
        /// Whether the logical line was split at the per-line bound.
        #[serde(default, skip_serializing_if = "is_false")]
        truncated: bool,
        /// Whether the source carried a newline after this fragment.
        #[serde(default, skip_serializing_if = "is_false")]
        unterminated: bool,
    },
    /// A host finished.
    HostDone {
        /// Schema identifier.
        schema: String,
        /// The host.
        host: String,
        /// Its exit code, when it ran.
        #[serde(skip_serializing_if = "Option::is_none")]
        exit: Option<i32>,
        /// Outcome class.
        status: HostStatus,
        /// Wall-clock duration.
        duration_ms: u64,
        /// Why the host did not run or failed before running, as the
        /// envelope's `results[].error` says it.
        ///
        /// Additive and optional within v1: absent when the command
        /// ran, so a consumer that predates it reads the same object it always
        /// did. Without it a streaming face could say only *that* a host was
        /// unreachable, and the cockpit drew such a host as a run that printed
        /// nothing.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// Whether asking this host again could plausibly succeed, as the
        /// envelope's `results[].retryable` says it.
        ///
        /// Additive and optional within v1, and absent when the
        /// command ran, whose exit code is the answer then.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retryable: Option<bool>,
    },
    /// The host `run --stream --pick` chose and every host it did not
    /// choose, written once, before any line event; no other stream
    /// carries it.
    Placement {
        /// Schema identifier.
        schema: String,
        /// The chosen host's inventory name.
        chosen: String,
        /// Each host that was not admitted, with why, in inventory order.
        excluded: Vec<ExcludedHost>,
    },
    /// One host's telemetry at one tick of `status --watch`.
    Sample {
        /// Schema identifier.
        schema: String,
        /// The measurement, boxed so a sample does not size every event.
        sample: Box<HostSample>,
    },
    /// The final object of every stream.
    Summary {
        /// Schema identifier.
        schema: String,
        /// Whether every host succeeded.
        ok: bool,
        /// Counts, identical to the envelope's.
        summary: Summary,
        /// Whether aggregate output was shortened before the final report.
        #[serde(default, skip_serializing_if = "is_false")]
        output_truncated: bool,
        /// Whether the observer disappeared or stopped accepting events.
        #[serde(default, skip_serializing_if = "is_false")]
        observer_lost: bool,
        /// Number of events rejected by the bounded observer queue.
        #[serde(default, skip_serializing_if = "is_zero")]
        events_dropped: usize,
        /// Why a stream that had begun closed before any host started: the
        /// verb's own refusal, in the words its `--json` error envelope
        /// gives as `error`.
        ///
        /// This and the three fields after it are additive and optional
        /// within v1, and absent whenever the fan-out ran: each
        /// host's outcome is then on its `host_done`, and `summary` counts
        /// them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// The refusal's machine-readable class, when it has one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<ErrorCode>,
        /// The one host the refusal is about, when there is exactly one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        host: Option<String>,
        /// Whether the same call could succeed later, when that is known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retryable: Option<bool>,
    },
}

/// A verb's own refusal, as a stream that had already begun closes with it:
/// the fields a `--json` error envelope would carry.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StreamRefusal {
    /// The sentence a person reads.
    pub error: String,
    /// The machine-readable class, when the refusal named one.
    pub code: Option<ErrorCode>,
    /// The one host the refusal is about, when there is exactly one.
    pub host: Option<String>,
    /// Whether the same call could succeed later, when that is known.
    pub retryable: Option<bool>,
}

/// A host a placement did not admit, and why.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExcludedHost {
    /// Inventory host name.
    pub host: String,
    /// Why it was not admitted.
    pub reason: String,
}

impl StreamEvent {
    /// Builds a [`StreamEvent::Placement`].
    #[must_use]
    pub fn placement(chosen: impl Into<String>, excluded: Vec<ExcludedHost>) -> Self {
        Self::Placement {
            schema: SCHEMA.to_owned(),
            chosen: chosen.into(),
            excluded,
        }
    }

    /// Builds a [`StreamEvent::Line`].
    #[must_use]
    pub fn line(host: impl Into<String>, stream: Stream, text: impl Into<String>) -> Self {
        Self::Line {
            schema: SCHEMA.to_owned(),
            host: host.into(),
            stream,
            text: text.into(),
            continuation: false,
            truncated: false,
            unterminated: false,
        }
    }

    /// Builds one bounded fragment of a logical output line.
    #[must_use]
    pub fn line_fragment(
        host: impl Into<String>,
        stream: Stream,
        text: impl Into<String>,
        continuation: bool,
        truncated: bool,
        unterminated: bool,
    ) -> Self {
        Self::Line {
            schema: SCHEMA.to_owned(),
            host: host.into(),
            stream,
            text: text.into(),
            continuation,
            truncated,
            unterminated,
        }
    }

    /// Builds a [`StreamEvent::HostDone`] from a finished result.
    #[must_use]
    pub fn host_done(result: &HostResult) -> Self {
        Self::HostDone {
            schema: SCHEMA.to_owned(),
            host: result.host.clone(),
            exit: result.exit,
            status: result.status,
            duration_ms: result.duration_ms,
            error: result.error.clone(),
            retryable: result.retryable,
        }
    }

    /// Builds a [`StreamEvent::Sample`].
    #[must_use]
    pub fn sample(sample: HostSample) -> Self {
        Self::Sample {
            schema: SCHEMA.to_owned(),
            sample: Box::new(sample),
        }
    }

    /// Builds the closing [`StreamEvent::Summary`].
    #[must_use]
    pub fn summary(summary: Summary) -> Self {
        Self::summary_with_details(summary, false, false, 0)
    }

    /// Builds a closing summary with bounded-stream delivery details.
    #[must_use]
    pub fn summary_with_details(
        summary: Summary,
        output_truncated: bool,
        observer_lost: bool,
        events_dropped: usize,
    ) -> Self {
        Self::Summary {
            schema: SCHEMA.to_owned(),
            ok: summary.exit_code() == ExitCode::Success,
            summary,
            output_truncated,
            observer_lost,
            events_dropped,
            error: None,
            code: None,
            host: None,
            retryable: None,
        }
    }

    /// Builds the closing summary of a stream that had begun and was then
    /// refused before any host started: `ok` is false, the
    /// counts are `summary`'s, and the refusal is carried as the verb's
    /// error envelope would carry it.
    #[must_use]
    pub fn refused_summary(summary: Summary, refusal: StreamRefusal) -> Self {
        let StreamRefusal {
            error,
            code,
            host,
            retryable,
        } = refusal;
        Self::Summary {
            schema: SCHEMA.to_owned(),
            ok: false,
            summary,
            output_truncated: false,
            observer_lost: false,
            events_dropped: 0,
            error: Some(error),
            code,
            host,
            retryable,
        }
    }
}

/// Which of a process's output streams a line came from.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stream {
    /// Standard output.
    Stdout,
    /// Standard error.
    Stderr,
}

/// A group of hosts that produced byte-identical output with the same outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fold {
    /// The hosts, in first-seen order.
    pub hosts: Vec<String>,
    /// The shared standard output.
    pub output: String,
    /// The shared standard error.
    ///
    /// Part of the fold key rather than dropped: a failing command says why on
    /// stderr, and two hosts that failed differently are not one answer.
    pub stderr: String,
    /// The shared exit code.
    pub exit: Option<i32>,
    /// Whether the aggregate fold budget shortened either shared stream.
    pub truncated: bool,
    /// Bytes retained in the two shared streams.
    pub retained_bytes: usize,
}

impl Fold {
    /// The hosts rendered as a rangeset, clush-style.
    #[must_use]
    pub fn label(&self) -> String {
        fold_hosts(&self.hosts)
    }
}

/// Groups results by identical output, exit code and outcome.
///
/// Folding is what makes a 10-host `uname -m` one line instead of ten, and it
/// is why the fleet stays readable as it grows.
///
/// Stderr is part of the key. It was not at first, and the result was that a
/// command failing across the fleet printed the host names, a colon, and
/// nothing — the diagnosis was in the JSON shape and nowhere a person could
/// see it. Folding hosts whose stderr differs would be worse than dropping it:
/// it would present several distinct failures as one.
///
/// The outcome — status and retryability — is part of the key for the same
/// reason: with no output and no exit code, a command that never started, a
/// cancelled one, and an unreachable host are not one answer either.
#[must_use]
pub fn fold_results(results: &[HostResult]) -> Vec<Fold> {
    fold_results_with_budget(results, AGGREGATE_OUTPUT_CEILING_BYTES)
}

/// Groups results while retaining at most `max_bytes` of distinct output.
///
/// Group equality is checked against the original results, so two outputs that
/// only differ after the retained prefix never fold together. Representatives
/// are copied once, after all groups are known; repeated eight-mebibyte answers
/// therefore retain one copy rather than one key clone per host. Budget
/// admission uses the lexicographically smallest host in each group, while the
/// returned groups retain first-seen order. This makes memory admission
/// independent of network completion order without changing the established
/// display order.
#[must_use]
pub fn fold_results_with_budget(results: &[HostResult], max_bytes: usize) -> Vec<Fold> {
    #[derive(Debug)]
    struct Group {
        representative: usize,
        hosts: Vec<String>,
    }

    let mut groups: Vec<Group> = Vec::new();
    for (index, result) in results.iter().enumerate() {
        if let Some(group) = groups.iter_mut().find(|group| {
            let representative = &results[group.representative];
            representative.stdout == result.stdout
                && representative.stderr == result.stderr
                && representative.exit == result.exit
                && representative.status == result.status
                && representative.retryable == result.retryable
        }) {
            group.hosts.push(result.host.clone());
        } else {
            groups.push(Group {
                representative: index,
                hosts: vec![result.host.clone()],
            });
        }
    }

    let mut admission_order: Vec<usize> = (0..groups.len()).collect();
    admission_order.sort_by(|&left, &right| {
        groups[left]
            .hosts
            .iter()
            .min()
            .cmp(&groups[right].hosts.iter().min())
            .then_with(|| left.cmp(&right))
    });

    let mut retained: Vec<Option<Fold>> = (0..groups.len()).map(|_| None).collect();
    let mut remaining = max_bytes;
    for index in admission_order {
        let group = &groups[index];
        let source = &results[group.representative];
        let stdout_limit = remaining.min(source.stdout.len());
        let stdout_len = utf8_prefix_len(&source.stdout, stdout_limit);
        let output = source.stdout[..stdout_len].to_owned();
        let stdout_truncated = stdout_len < source.stdout.len();
        remaining -= output.len();

        let stderr_limit = remaining.min(source.stderr.len());
        let stderr_len = utf8_prefix_len(&source.stderr, stderr_limit);
        let stderr = source.stderr[..stderr_len].to_owned();
        let stderr_truncated = stderr_len < source.stderr.len();
        remaining -= stderr.len();

        retained[index] = Some(Fold {
            hosts: group.hosts.clone(),
            output,
            stderr,
            exit: source.exit,
            truncated: stdout_truncated || stderr_truncated || output_was_truncated(source),
            retained_bytes: stdout_len.saturating_add(stderr_len),
        });
    }

    retained.into_iter().flatten().collect()
}

/// Renders a list of host names as a rangeset — the inverse of expansion.
///
/// `queue1 queue2 queue3 queue6` becomes `queue[1-3,6]`. Names without a
/// numeric suffix are emitted as they are, so the function degrades to a plain
/// comma list rather than mangling anything it does not understand.
#[must_use]
pub fn fold_hosts(hosts: &[String]) -> String {
    // (prefix, digit width) -> numbers, preserving first-seen prefix order.
    let mut order: Vec<String> = Vec::new();
    let mut groups: BTreeMap<String, (usize, Vec<u64>)> = BTreeMap::new();
    let mut literals: Vec<String> = Vec::new();

    for host in hosts {
        let digits = host.len() - host.trim_end_matches(|c: char| c.is_ascii_digit()).len();
        if digits == 0 {
            // A repeated name must not be printed twice. Callers normally hand
            // in a de-duplicated HostSet, but folding is public and should not
            // rely on someone else having been careful.
            if !literals.contains(host) {
                literals.push(host.clone());
                order.push(host.clone());
            }
            continue;
        }
        let (prefix, number) = host.split_at(host.len() - digits);
        let Ok(value) = number.parse::<u64>() else {
            if !literals.contains(host) {
                literals.push(host.clone());
                order.push(host.clone());
            }
            continue;
        };
        // Padded and unpadded names are different families: `node08` must not
        // fold together with `node8`.
        let width = if number.starts_with('0') {
            number.len()
        } else {
            0
        };
        let key = format!("{prefix}\u{0}{width}");
        if !groups.contains_key(&key) {
            order.push(key.clone());
        }
        groups
            .entry(key)
            .or_insert((width, Vec::new()))
            .1
            .push(value);
    }

    let mut parts: Vec<String> = Vec::new();
    for key in order {
        if let Some((width, numbers)) = groups.remove(&key) {
            let prefix = key.split('\u{0}').next().unwrap_or_default().to_owned();
            let mut numbers = numbers;
            numbers.sort_unstable();
            numbers.dedup();
            if numbers.len() == 1 {
                let n = numbers[0];
                parts.push(format!("{prefix}{n:0width$}"));
            } else {
                parts.push(format!("{prefix}[{}]", ranges_of(&numbers, width)));
            }
        } else if literals.contains(&key) {
            parts.push(key);
        }
    }
    parts.join(",")
}

/// Collapses a sorted list of numbers into `a-b,c` notation.
fn ranges_of(numbers: &[u64], width: usize) -> String {
    let mut out: Vec<String> = Vec::new();
    let mut idx = 0;
    while idx < numbers.len() {
        let start = numbers[idx];
        let mut end = start;
        while idx + 1 < numbers.len() && numbers[idx + 1] == end + 1 {
            idx += 1;
            end = numbers[idx];
        }
        if start == end {
            out.push(format!("{start:0width$}"));
        } else {
            out.push(format!("{start:0width$}-{end:0width$}"));
        }
        idx += 1;
    }
    out.join(",")
}

#[cfg(test)]
#[path = "contract/tests.rs"]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
