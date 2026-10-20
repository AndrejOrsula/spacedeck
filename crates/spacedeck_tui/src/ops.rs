//! The seam between what the cockpit draws and where the data comes from.
//!
//! The TUI holds no fleet logic of its own. It asks a [`FleetOps`] for
//! snapshots and issues, and renders whatever it gets — which is what lets the
//! same view code run in two places that cannot share a transport.
//!
//! # Why this trait exists rather than a direct call
//!
//! `spacedeck_core`'s transport is russh over tokio, which does not build for
//! `wasm32-unknown-unknown`. Under WASM the core supplies *types* only — that is
//! exactly what the `system` feature gate buys — and the cockpit's data source
//! becomes the REST/WS API instead of an SSH session. Two implementations, one
//! trait, one view layer.
//!
//! The seam is also what makes the views testable: every test in this crate
//! renders against a canned implementation, with no host and no terminal.

use std::collections::BTreeMap;

use spacedeck::job::JobStatus;
use spacedeck::recovery::CapacityPolicy;
use spacedeck::telemetry::HostSample;

/// One row of the jobs view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRow {
    /// The job.
    pub id: String,
    /// Durable manifest run identity, when this is a coordinated job.
    pub run_id: Option<String>,
    /// Where it runs.
    pub host: String,
    /// Its label, when the manifest gave it one.
    pub tag: Option<String>,
    /// The manifest it came from.
    pub manifest: Option<String>,
    /// The gang it belongs to, when the manifest admitted one.
    pub gang: Option<String>,
    /// Where it is in its life.
    pub status: JobStatus,
    /// Why liveness could not be confirmed, when the poll still answered.
    ///
    /// This is diagnostic evidence only.  The status above remains the
    /// recorded/reconciled job state, including when the reason is present.
    pub liveness_error: Option<String>,
}

/// One row of the sync view.
///
/// Deserialisable because the HTTP data source reads these straight from
/// `/api/v1/sync` — the server's configuration is authoritative for the fleet
/// being driven, and a hand-written second parser is a second thing to keep in
/// step with the first.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SyncRow {
    /// Profile name.
    pub name: String,
    /// Push or pull.
    pub direction: String,
    /// The host-set expression it operates on.
    pub host_set: String,
}

/// One row of the sessions view.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SessionRow {
    /// The host it lives on.
    pub host: String,
    /// The session name.
    pub name: String,
    /// Which multiplexer.
    pub backend: String,
    /// Whether it has ended.
    pub exited: bool,
}

/// One host, as the *configuration* declares it rather than as it measured.
///
/// The Config view answers "what did I say about this fleet", which is a
/// different question from the Fleet view's "what is it doing" — and the
/// difference is where inventory drift lives.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ConfigHostRow {
    /// Inventory name.
    pub name: String,
    /// How this client reaches it.
    pub addr: String,
    /// Labels.
    pub tags: Vec<String>,
    /// Declared GPU count.
    pub gpus: u32,
    /// Schedulable slots.
    pub slots: u32,
    /// Whether the host refuses exec verbs.
    pub no_exec: bool,
    /// What the capability probe said, once it has been asked.
    pub probe: Option<String>,
}

/// One named group or tag, and what it resolves to.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SetRow {
    /// `@group` or `%tag`, as it is written.
    pub name: String,
    /// Which kind it is.
    pub kind: String,
    /// The hosts it names.
    pub members: Vec<String>,
}

/// One plan token waiting to be confirmed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PlanRow {
    /// The token.
    pub token: String,
    /// The verb it authorises.
    pub action: String,
    /// The line a person reads before approving.
    pub summary: String,
    /// Seconds until it expires.
    pub expires_in: i64,
}

/// How far back the idle mark looks.
///
/// An hour: long enough that a card between two jobs does not read as idle,
/// short enough that a card freed twenty minutes ago is visible as free.
pub const IDLE_WINDOW_MS: u64 = 60 * 60 * 1000;

/// Rows read from a local state file, with the lines that could not be read.
///
/// A damaged audit trail or ledger is not an empty one: the count is
/// carried beside the rows so every face can say how much the rows rest on.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Counted<T> {
    /// What parsed.
    pub rows: Vec<T>,
    /// Non-empty lines that were malformed or of an unsupported schema.
    pub skipped: usize,
}

impl<T> Counted<T> {
    /// Rows from a file every line of which parsed.
    #[must_use]
    pub fn complete(rows: Vec<T>) -> Self {
        Self { rows, skipped: 0 }
    }
}

impl<T> Default for Counted<T> {
    fn default() -> Self {
        Self::complete(Vec::new())
    }
}

/// One line of the ledger's totals.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LedgerRow {
    /// What the total is for: a manifest, an actor or a host.
    pub key: String,
    /// How many jobs were seen ending.
    pub jobs: u64,
    /// Slot-hours they occupied.
    pub slot_hours: f64,
}

/// One line of `doctor`'s report.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CheckRow {
    /// What was checked.
    pub name: String,
    /// `ok`, `warn` or `fail`.
    pub verdict: String,
    /// What was found.
    pub detail: String,
}

/// One record from the audit log, as history.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HistoryRow {
    /// RFC 3339, UTC.
    pub at: String,
    /// The verb.
    pub action: String,
    /// The host set, as it was written.
    pub on: String,
    /// The argv, element by element.
    pub argv: Vec<String>,
    /// Whether it was only planned.
    pub plan_only: bool,
}

/// One job, in full — everything `job --json` returns.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct JobDetail {
    /// The job.
    pub id: String,
    /// Durable manifest run identity, when this is a coordinated job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Where it ran.
    pub host: String,
    /// Where it is in its life.
    pub status: String,
    /// Why liveness could not be confirmed, when the poll still answered.
    ///
    /// Additive so a server response from before that change still decodes.
    #[serde(default)]
    pub liveness_error: Option<String>,
    /// Its label.
    pub tag: Option<String>,
    /// The manifest it came from.
    pub manifest: Option<String>,
    /// The gang it belongs to.
    pub gang: Option<String>,
    /// Its exit code, once it has one.
    pub exit: Option<i32>,
    /// The last line the payload wrote to its result file.
    ///
    /// The ecosystem's result convention, and until now reachable only
    /// through `job --json`.
    pub result_line: Option<String>,
    /// What was run.
    pub argv: Vec<String>,
    /// Anything else worth showing, as label and value.
    pub extra: Vec<(String, String)>,
    /// The lifecycle journal, in file order.
    ///
    /// Diagnostic only: `status`, `exit` and `result_line` stay the truth.
    /// Defaulted on decode so a server that predates the field still answers.
    #[serde(default)]
    pub events: Vec<spacedeck::job::LifecycleEvent>,
    /// Journal lines nothing could read.
    #[serde(default)]
    pub events_skipped: usize,
    /// Historical observations from this face's selected telemetry ring.
    ///
    /// This is diagnostic context only: it does not attribute host usage to
    /// this job or change the recorded lifecycle state.
    #[serde(default)]
    pub telemetry_context: Option<spacedeck::job_diagnostics::TelemetryContext>,
    /// The bounded trailing stderr diagnostic, when the target could read it.
    ///
    /// An absent value means unreadable or unavailable; an empty value means
    /// a readable empty log.
    #[serde(default)]
    pub stderr_tail: Option<String>,
    /// Whether source bytes, lines, or output bytes were omitted.
    #[serde(default)]
    pub stderr_tail_truncated: bool,
}

/// A slice of a job's log, plus where to read from next.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogChunk {
    /// The text read.
    pub text: String,
    /// The offset to ask for next time.
    pub next_offset: u64,
    /// The file generation, so a rotation is visible.
    pub generation: u64,
}

/// What a fan-out read came back with, and how much of the fleet it could
/// not ask.
///
/// A host that is switched off contributes no rows to `jobs` or `sessions`,
/// and that is right: a cockpit that goes blank because one machine rebooted is
/// worse than one with a gap. But a gap that is not *announced* is a lie by
/// omission — a job on the rebooted host simply vanishes from the table, and
/// "3 job(s), 1 active" reads as the whole truth. The count travels with the
/// rows so every face can say "and 2 host(s) could not be asked" next to them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listing<T> {
    /// What the reachable hosts answered.
    pub rows: Vec<T>,
    /// How many hosts answered nothing at all.
    pub unreachable: usize,
}

impl<T> Listing<T> {
    /// A listing from hosts that all answered.
    #[must_use]
    pub fn complete(rows: Vec<T>) -> Self {
        Self {
            rows,
            unreachable: 0,
        }
    }
}

/// A jobs listing and any hosts whose retained jobs could not be pruned.
///
/// Retention warnings are separate from readable rows and unreachable-host
/// counts: a host can answer with jobs even when cleanup on that host failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobListing {
    /// Readable job rows and hosts that did not answer.
    pub listing: Listing<JobRow>,
    /// Hosts where retention cleanup failed.
    pub retention_warnings: Vec<String>,
}

impl From<Listing<JobRow>> for JobListing {
    fn from(listing: Listing<JobRow>) -> Self {
        Self {
            listing,
            retention_warnings: Vec::new(),
        }
    }
}

/// One host's answer to an interactive fan-out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRow {
    /// The hosts that gave this answer, folded.
    pub hosts: String,
    /// Their shared exit code.
    pub exit: Option<i32>,
    /// Their shared output.
    pub output: String,
}

/// What a `run` came back with.
///
/// A face may hold a wide run at its own plan gate rather than performing it,
/// and the cockpit has to be able to tell that apart from an answer: over HTTP
/// this used to arrive as an error saying "confirm from a shell", which made a
/// run past `autoconfirm_max_hosts` impossible from a phone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunAnswer {
    /// The run happened; these are the folded answers.
    Rows(Vec<RunRow>),
    /// The face's gate held it. Read the summary, then confirm with the token.
    NeedsConfirmation {
        /// The token that authorises exactly this call, once.
        token: String,
        /// Unix seconds after which the token is refused.
        expires_at: u64,
        /// The line a person reads before approving.
        summary: String,
    },
}

/// Where a submit manifest comes from.
///
/// A native picker supplies a file reference; a browser supplies the bytes it
/// selected or edited.  Keeping the two cases distinct prevents an HTTP face
/// from accidentally treating an operator's path as a path on the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestInput {
    /// A file selected from the native manifest directories.
    File(String),
    /// Manifest TOML already held by the caller.
    Text(String),
}

impl ManifestInput {
    /// A native file reference.
    #[must_use]
    pub fn file(path: impl Into<String>) -> Self {
        Self::File(path.into())
    }

    /// Inline manifest text.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text(text.into())
    }
}

/// The canonical request for submitting a manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitRequest {
    /// File reference or inline manifest text.
    pub manifest: ManifestInput,
    /// Fleet-wide idempotency token.
    pub idempotency_token: String,
    /// Run identity resolved by a plan and retained only for confirmation.
    pub run_id: Option<String>,
    /// Optional host-set narrowing.
    pub on: Option<String>,
    /// Whether to keep placing until every job is done.
    pub drain: bool,
    /// Ask for a preview and approval token without executing.
    pub plan_only: bool,
    /// Token returned by a previous plan.
    pub plan_token: Option<String>,
    /// Native file content identity captured during planning.
    ///
    /// This remains in the in-memory request and never crosses the wire.  A
    /// changed file therefore cannot silently confirm an old preview.
    pub content_identity: Option<String>,
}

impl SubmitRequest {
    /// Builds a request for an inline manifest.
    #[must_use]
    pub fn text(manifest: impl Into<String>, idempotency_token: impl Into<String>) -> Self {
        Self {
            manifest: ManifestInput::Text(manifest.into()),
            idempotency_token: idempotency_token.into(),
            run_id: None,
            on: None,
            drain: false,
            plan_only: false,
            plan_token: None,
            content_identity: None,
        }
    }

    /// Builds a request for a native manifest file.
    #[must_use]
    pub fn file(path: impl Into<String>, idempotency_token: impl Into<String>) -> Self {
        Self {
            manifest: ManifestInput::File(path.into()),
            idempotency_token: idempotency_token.into(),
            run_id: None,
            on: None,
            drain: false,
            plan_only: false,
            plan_token: None,
            content_identity: None,
        }
    }
}

/// The canonical request for resuming a stored manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeRequest {
    /// Manifest identity.
    pub manifest_id: String,
    /// Select exactly one coordinated run when a manifest has several.
    pub run_id: Option<String>,
    /// Optional search or candidate host-set narrowing.
    pub on: Option<String>,
    /// Ask for a preview and approval token without executing.
    pub plan_only: bool,
    /// Token returned by a previous plan.
    pub plan_token: Option<String>,
}

impl ResumeRequest {
    /// Builds a resume request.
    #[must_use]
    pub fn new(manifest_id: impl Into<String>) -> Self {
        Self {
            manifest_id: manifest_id.into(),
            run_id: None,
            on: None,
            plan_only: false,
            plan_token: None,
        }
    }
}

/// The canonical request for running a sync profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncRequest {
    /// Profile name.
    pub profile: String,
    /// Optional narrowing intersected with the profile endpoint.
    pub on: Option<String>,
    /// Ask for a preview and approval token without transferring.
    pub plan_only: bool,
    /// Token returned by a previous plan.
    pub plan_token: Option<String>,
}

impl SyncRequest {
    /// Builds a sync request.
    #[must_use]
    pub fn new(profile: impl Into<String>) -> Self {
        Self {
            profile: profile.into(),
            on: None,
            plan_only: false,
            plan_token: None,
        }
    }
}

/// A safe plan returned before a mutation executes.
///
/// `request` is the exact canonical request the caller must retain for
/// confirmation. The summary, host names and safe command previews are the
/// public view; raw manifest and environment values do not belong here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan<R> {
    /// One-shot confirmation token, backed by the native or server plan store.
    pub token: String,
    /// Unix seconds after which the plan store refuses the token.
    pub expires_at: u64,
    /// Operation name.
    pub action: String,
    /// Safe human-readable preview.
    pub summary: String,
    /// Resolved host names.
    pub hosts: Vec<String>,
    /// Confirmation instruction.
    pub next_step: String,
    /// Safe command previews, when the backend can expand the planned jobs.
    ///
    /// Older backends may omit this additive field. Keeping it optional lets
    /// the shared face preserve their plan response while newer native and
    /// HTTP paths show the same redacted command matrix.
    pub jobs: Option<Vec<spacedeck::manifest::JobPreview>>,
    /// Durable run identity, when the backend has resolved one for the plan.
    pub run_id: Option<String>,
    /// Canonical request to send on confirmation.
    pub request: R,
}

impl<R> Plan<R> {
    /// Whether this is a server-issued one-shot token.
    #[must_use]
    pub fn has_token(&self) -> bool {
        !self.token.is_empty()
    }

    /// The safe preview text.
    #[must_use]
    pub fn preview(&self) -> &str {
        &self.summary
    }

    /// The canonical request retained for confirmation.
    #[must_use]
    pub fn canonical_request(&self) -> &R {
        &self.request
    }
}

/// A mutation either asks for confirmation or returns its typed result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Gated<T, R> {
    /// No workload side effect occurred; retain this plan and request.
    Plan(Plan<R>),
    /// The mutation completed.
    Completed(T),
}

/// The canonical request for cancelling one job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelRequest {
    /// Job identity as accepted by the server route.
    pub job: String,
    /// Ask for a preview and approval token without signalling anything.
    pub plan_only: bool,
    /// Token returned by a previous plan.
    pub plan_token: Option<String>,
}

impl CancelRequest {
    /// Builds a request for one job selector.
    #[must_use]
    pub fn new(job: impl Into<String>) -> Self {
        Self {
            job: job.into(),
            plan_only: false,
            plan_token: None,
        }
    }
}

/// One job the cancel operation signalled.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CancelledJob {
    /// Host where the job was found.
    pub host: String,
    /// Job identity.
    pub job_id: String,
    /// Target-side cancellation outcome.
    pub outcome: String,
}

/// One host a cancel could not ask, so a job it names may still be running
/// there.
///
/// A host that could not be asked is never read as a host with nothing
/// on it. A cancel that reached some hosts and not others stops what it
/// reached and carries one of these per host it did not, rather than looking
/// complete while jobs keep running.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CancelUnreachable {
    /// Inventory name of the host that did not answer.
    pub host: String,
    /// Why it could not be asked.
    pub error: String,
    /// Whether asking again unchanged could succeed. Absent from a server
    /// that does not say, which reads as "not known to be retryable".
    #[serde(default)]
    pub retryable: bool,
}

/// Typed result of a cancel operation.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Cancelled {
    /// Answer contract version.
    pub schema: String,
    /// Whether every selected job was signalled and every host was asked.
    pub ok: bool,
    /// Per-job cancellation outcomes.
    pub cancelled: Vec<CancelledJob>,
    /// Number of selected jobs.
    pub summary: CancelSummary,
    /// Hosts that could not be asked, one row each.
    ///
    /// Additive: a server from before that change does not send it, and an empty
    /// list is what that server's answer meant.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreachable: Vec<CancelUnreachable>,
}

/// Counts in a cancel result.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CancelSummary {
    /// Number of selected jobs.
    pub total: usize,
    /// How many of them were not seen to stop: every outcome but
    /// `Terminated`, `Killed` and `AlreadyGone`, a failed request included.
    ///
    /// The rule the command line's exit code and the server's `ok` use, so
    /// the status line can say how many jobs may still be running rather
    /// than counting every row as signalled. Additive: a server from before
    /// it does not send it, and zero is what that answer can be read as.
    #[serde(default)]
    pub not_stopped: usize,
}

/// The canonical request for waking one host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeRequest {
    /// Inventory host to wake.
    pub host: String,
    /// Ask for a preview and approval token without sending a packet.
    pub plan_only: bool,
    /// Token returned by a previous plan.
    pub plan_token: Option<String>,
}

impl WakeRequest {
    /// Builds a request for one inventory host.
    #[must_use]
    pub fn new(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            plan_only: false,
            plan_token: None,
        }
    }
}

/// One magic packet sent by a wake operation.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WakeSent {
    /// Host addressed by the packet.
    pub host: String,
    /// Whether the packet was sent.
    pub sent: bool,
    /// Send failure, when any.
    pub error: Option<String>,
}

/// Typed result of a wake operation.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Woken {
    /// Answer contract version.
    pub schema: String,
    /// Whether every requested packet was sent.
    pub ok: bool,
    /// Packets sent locally by the operation.
    pub sent: Vec<WakeSent>,
    /// Relay host outcomes, where a relay was requested.
    pub relayed: Vec<spacedeck::contract::HostResult>,
    /// Counts of packet and relay outcomes.
    pub summary: spacedeck::contract::Summary,
}

/// Typed cancel response, including a confirmation plan.
pub type CancelAnswer = Gated<Cancelled, CancelRequest>;
/// Typed wake response, including a confirmation plan.
pub type WakeAnswer = Gated<Woken, WakeRequest>;

/// One job that finished during submit or resume.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FinishedJob {
    /// Job identity.
    pub job_id: String,
    /// Host where it ran.
    pub host: String,
    /// Optional manifest tag.
    pub tag: Option<String>,
    /// Terminal status.
    pub status: String,
}

/// One job still running after submit or resume.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunningJob {
    /// Job identity.
    pub job_id: String,
    /// Host where it runs.
    pub host: String,
    /// Optional manifest tag.
    pub tag: Option<String>,
}

/// One expanded job that could not be placed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UnplacedJob {
    /// Matrix index.
    pub index: usize,
    /// Why it did not fit.
    pub reason: String,
}

/// Liveness uncertainty found while reading a retained resume job.
///
/// The host and job id keep this diagnostic tied to the existing-job count;
/// uncertainty never changes resume status or placement accounting.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ResumeLivenessError {
    /// Host retaining the job.
    pub host: String,
    /// Retained job identity.
    pub job_id: String,
    /// Why process liveness could not be established.
    pub liveness_error: String,
}

/// The idempotency token had already been used by an earlier submit.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AlreadySubmitted {
    /// Answer contract version.
    pub schema: String,
    /// Whether the earlier submission was accepted.
    pub ok: bool,
    /// Distinguishes this outcome from a fresh placement.
    pub idempotent: bool,
    /// Existing manifest identity.
    pub manifest_id: String,
    /// Durable run identity, when this submission was coordinated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Safe explanation.
    pub note: String,
}

/// A fresh submit result.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Submitted {
    /// Answer contract version.
    pub schema: String,
    /// Whether every expanded job was placed and completed successfully.
    pub ok: bool,
    /// Manifest identity.
    pub manifest_id: String,
    /// Durable run identity for this submission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Number of expanded jobs.
    pub total: usize,
    /// Jobs that finished.
    pub finished: Vec<FinishedJob>,
    /// Jobs still running.
    pub running: Vec<RunningJob>,
    /// Jobs that could not be placed.
    pub unplaced: Vec<UnplacedJob>,
    /// Safe next-step message.
    pub note: String,
}

/// Typed submit result, including idempotent replay.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum SubmitAnswer {
    /// The idempotency token was already consumed.
    Already(AlreadySubmitted),
    /// Jobs were placed.
    Placed(Submitted),
}

/// A resume preview, including the no-work-left case.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ResumePreview {
    /// Answer contract version.
    pub schema: String,
    /// Whether the preview was valid.
    pub ok: bool,
    /// Manifest identity.
    pub manifest_id: String,
    /// Durable run identity selected for this preview.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Host where the stored manifest was found.
    pub found_on: String,
    /// Number of expanded jobs.
    pub total: usize,
    /// Number already placed.
    pub already_placed: usize,
    /// Number remaining.
    pub remaining: usize,
    /// Always zero for a preview.
    pub placed_now: usize,
    /// Hosts left out by the narrowing that did not answer, whose points
    /// were not counted; empty without a narrowing.
    #[serde(default)]
    pub unread_excluded: Vec<String>,
    /// Liveness diagnostics for already placed jobs. Absent on older servers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub liveness_errors: Vec<ResumeLivenessError>,
}

/// A resume result after placing what fits.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Resumed {
    /// Answer contract version.
    pub schema: String,
    /// Whether every remaining job was placed.
    pub ok: bool,
    /// Manifest identity.
    pub manifest_id: String,
    /// Durable run identity selected for this resume.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Host where the stored manifest was found.
    pub found_on: String,
    /// Number of expanded jobs.
    pub total: usize,
    /// Number already placed before this call.
    pub already_placed: usize,
    /// Number still remaining after this call's placement.
    pub remaining: usize,
    /// Jobs still running.
    pub running: Vec<RunningJob>,
    /// Jobs that could not be placed.
    pub unplaced: Vec<UnplacedJob>,
    /// Safe next-step message.
    pub note: String,
    /// Hosts left out by the narrowing that did not answer, whose points
    /// were not counted; empty without a narrowing.
    #[serde(default)]
    pub unread_excluded: Vec<String>,
    /// Liveness diagnostics for already placed jobs. Absent on older servers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub liveness_errors: Vec<ResumeLivenessError>,
}

/// Stable detail text for retained-job liveness diagnostics.
#[must_use]
pub fn resume_liveness_detail(errors: &[ResumeLivenessError]) -> Option<String> {
    (!errors.is_empty()).then(|| {
        errors
            .iter()
            .map(|error| format!("{} {}: {}", error.host, error.job_id, error.liveness_error))
            .collect::<Vec<_>>()
            .join("; ")
    })
}

/// What introduces each non-fatal drain warning appended to an answer note.
///
/// A drain that places work can hit problems that do not end it, chiefly a
/// lost job whose leases could not be reclaimed, so its slots stay held. The
/// answers have no field for them; they ride on the note instead, each behind
/// this separator, so a face that otherwise replaces the note with its own
/// sentence can still find and show them. A served answer uses the same text.
pub const NOTE_WARNING_SEPARATOR: &str = "; warning: ";

/// The most drain warnings one answer note carries; the rest are counted.
pub const MAX_NOTE_WARNINGS: usize = 8;

/// `note` with each drain warning appended behind [`NOTE_WARNING_SEPARATOR`].
#[must_use]
pub fn note_with_warnings(mut note: String, warnings: &[String]) -> String {
    for warning in warnings {
        note.push_str(NOTE_WARNING_SEPARATOR);
        note.push_str(warning);
    }
    note
}

/// The drain warnings carried by an answer note, as one line starting at the
/// first `warning: `, when there are any.
///
/// The notes warnings are appended to are fixed sentences, none containing
/// [`NOTE_WARNING_SEPARATOR`], so its first occurrence starts the warnings.
#[must_use]
pub fn note_warnings(note: &str) -> Option<&str> {
    note.find(NOTE_WARNING_SEPARATOR)
        .map(|at| &note[at + "; ".len()..])
}

/// Typed resume result.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum ResumeAnswer {
    /// A requested preview or a queue with nothing left.
    Preview(ResumePreview),
    /// Jobs were placed.
    Placed(Resumed),
}

/// One host's sync outcome.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SyncResult {
    /// Host identity.
    pub host: String,
    /// Whether transfer and verification succeeded.
    pub ok: bool,
    /// Rsync exit code.
    pub exit: i32,
    /// Files transferred, where rsync reported it.
    pub files: Option<u64>,
    /// Whether retained process output was shortened by an output ceiling.
    #[serde(default)]
    pub truncated: bool,
}

/// Sync outcome counts.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SyncSummary {
    /// Hosts attempted.
    pub total: usize,
    /// Successful transfers, and sources missing while another host had one.
    pub ok: usize,
    /// Transfers that count against the sync, as every face scores them.
    pub failed: usize,
}

/// Typed sync result.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Synced {
    /// Answer contract version.
    pub schema: String,
    /// Whether every transfer succeeded.
    pub ok: bool,
    /// Profile name.
    pub profile: String,
    /// Push or pull.
    pub direction: String,
    /// Selected hosts, in stable order.
    pub hosts: Vec<String>,
    /// One outcome per selected host.
    pub results: Vec<SyncResult>,
    /// Outcome counts.
    pub summary: SyncSummary,
}

/// Compatibility aliases for callers that name outcomes as results.
pub type SubmitResult = SubmitAnswer;
/// Complete typed submit response, including its canonical request.
pub type SubmitResponse = Gated<SubmitAnswer, SubmitRequest>;
/// Compatibility alias for the typed resume result.
pub type ResumeResult = ResumeAnswer;
/// Complete typed resume response, including its canonical request.
pub type ResumeResponse = Gated<ResumeAnswer, ResumeRequest>;
/// Compatibility alias for the typed sync result.
pub type SyncAnswer = Synced;
/// Complete typed sync response, including its canonical request.
pub type SyncResponse = Gated<SyncAnswer, SyncRequest>;

/// The future a [`FleetOps`] method returns.
///
/// `Send` off the web, and not on it. A browser is single-threaded and its
/// `fetch` futures hold `Rc` handles, so requiring `Send` there does not merely
/// fail to help — it makes the WASM implementation impossible to write. This
/// alias is where that difference between the two targets lives, and it is the
/// only place it does.
#[cfg(not(target_arch = "wasm32"))]
pub type OpsFuture<'a, T> = futures::future::BoxFuture<'a, T>;

/// The future a [`FleetOps`] method returns.
#[cfg(target_arch = "wasm32")]
pub type OpsFuture<'a, T> = futures::future::LocalBoxFuture<'a, T>;

/// Thread-safety, where the target has threads.
#[cfg(not(target_arch = "wasm32"))]
pub trait Threadsafe: Send + Sync {}

#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + Sync> Threadsafe for T {}

/// Thread-safety, where the target has none.
#[cfg(target_arch = "wasm32")]
pub trait Threadsafe {}

#[cfg(target_arch = "wasm32")]
impl<T> Threadsafe for T {}

/// The trend series per host: activity per point, oldest first, a gap where
/// the host was down.
pub type Trends = BTreeMap<String, Vec<Option<u64>>>;

/// One host's free lease capacity and the fresh GPU-recovery policy that
/// produced it.
///
/// The policy is optional for compatibility with old servers and old native
/// answers. When present it belongs to this capacity read, so a caller must
/// prefer it over an older policy carried by the Fleet sample.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CapacityRow {
    /// Slots currently free according to target-side leases.
    pub free: u32,
    /// Fresh capacity policy, when the source supplied one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_policy: Option<CapacityPolicy>,
}

/// A run's events as they arrive, for the Run view to fold line by line.
///
/// A standard-library channel rather than an async one, so the event loop can
/// drain it between frames with `try_recv` on any target.
pub type LiveRun = std::sync::mpsc::Receiver<spacedeck::contract::StreamEvent>;

/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::{
    FleetError as OpsError, FleetErrorKind as OpsErrorKind, GangWatchMember, GangWatchSnapshot,
    GangWatchSpec, SyncWatchSpec, WATCH_ACTIVE_HARD_CAP, WATCH_LEASE_SECS, WatchControlId,
    WatchControlRequest, WatchEvent, WatchEventLog, WatchHeartbeat, WatchKind, WatchLifecycle,
    WatchPolicy, WatchSpec, WatchStartAnswer, WatchStartRequest, WatchStarted, WatchState,
    WatchStatus, WatchStopped,
};

/// What the cockpit can ask of a fleet.
///
/// Deliberately small. Anything a view needs that is not here is a sign the
/// view is about to grow logic that belongs in the core.
pub trait FleetOps: Threadsafe {
    /// A telemetry snapshot of every host.
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>>;

    /// The trend behind each host's row: the last few points' activity from
    /// the telemetry ring, oldest first, a gap where the host was down.
    ///
    /// Asked after [`FleetOps::fleet`], which is what appends to the ring.
    /// Empty by default, for a source that keeps no history.
    fn trends(&self) -> OpsFuture<'_, Result<Trends, OpsError>> {
        Box::pin(async { Ok(BTreeMap::new()) })
    }

    /// Every job the fleet knows about.
    ///
    /// `all` includes the finished ones. It is a parameter rather than a filter
    /// on the answer because a finished job has left the target's active index,
    /// so listing them means reading job directories — a different, more
    /// expensive read that the default should not pay for.
    fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>>;

    /// Jobs plus retention cleanup warnings, when the backend can report them.
    ///
    /// The default keeps existing implementations compatible and reports no
    /// warnings while preserving their existing jobs result.
    fn jobs_with_diagnostics(&self, all: bool) -> OpsFuture<'_, Result<JobListing, OpsError>> {
        Box::pin(async move { self.jobs(all).await.map(JobListing::from) })
    }

    /// A slice of one job's log.
    ///
    /// `stderr` picks the stream. The two are captured into separate files,
    /// so there is no ordering between them and a combined view would
    /// invent one — which is why this is a toggle rather than a merge.
    fn logs<'a>(
        &'a self,
        job: &'a str,
        offset: u64,
        stderr: bool,
    ) -> OpsFuture<'a, Result<LogChunk, OpsError>>;

    /// The configured sync profiles.
    fn sync_profiles(&self) -> Vec<SyncRow>;

    /// A fan-out, folded.
    ///
    /// `cwd` and `env` are the Run view's other two fields, and they are
    /// parameters rather than something folded into `command` because they
    /// mean different things on the wire: a directory is entered by the script,
    /// and an environment name is carried as channel data on stdin
    /// so the value is in no argv on either machine. A backend that
    /// cannot honour one refuses rather than running the command without it.
    fn run<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a [String],
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>>;

    /// Runs with explicit private environment values supplied by a browser.
    ///
    /// Native callers use the ordinary run method so names retain their
    /// existing process-environment lookup. A browser must send the already
    /// validated values; a backend that cannot carry this typed field refuses
    /// rather than looking names up somewhere else.
    fn run_with_explicit_environment<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a spacedeck::env::SecretEnvironment,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        let _ = (host_set, command, cwd, env);
        Box::pin(async {
            Err(OpsError::unsupported(
                "this backend does not support explicit browser environments",
            ))
        })
    }

    /// Re-sends a run the face's gate held, with the token it minted.
    ///
    /// Defaulted to a plain run, because a backend that never holds one has
    /// nothing to confirm: the local faces gate in the cockpit itself, before
    /// a byte is sent.
    fn confirm_run<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        plan_token: &'a str,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        let _ = plan_token;
        self.run(host_set, command, None, &[])
    }

    /// Confirms a run while preserving the original directory and environment names.
    ///
    /// Existing backends keep their context-free confirmation behavior. A
    /// backend must explicitly support context before it can confirm such a
    /// request; dropping fields or bypassing an overridden gate is unsafe.
    fn confirm_run_with_context<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a [String],
        plan_token: &'a str,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        if cwd.is_some() || !env.is_empty() {
            return Box::pin(async {
                Err(OpsError::refused(
                    "this backend does not support run confirmation with context",
                ))
            });
        }
        self.confirm_run(host_set, command, plan_token)
    }

    /// Confirms a browser run while preserving its explicit private values.
    fn confirm_run_with_explicit_environment<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a spacedeck::env::SecretEnvironment,
        plan_token: &'a str,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        let _ = (host_set, command, cwd, env, plan_token);
        Box::pin(async {
            Err(OpsError::unsupported(
                "this backend does not support explicit browser environments",
            ))
        })
    }

    /// The hosts of the last run answered with rows that did not run, taken.
    ///
    /// Only for a source whose run answer arrives already folded: a
    /// [`RunRow`] has no per-host status, so without this an unreachable host
    /// read as a run that printed nothing. Each entry keeps its
    /// `status` and `error` and no output. Taken rather than peeked, so an
    /// answer is read against the run it came from and never a later one;
    /// the default, for a source whose rows need no such note, is empty.
    fn take_run_outcomes(&self) -> Vec<spacedeck::contract::HostResult> {
        Vec::new()
    }

    /// Start a run whose output arrives line by line, or say that this source
    /// cannot: `Ok(None)` means "use [`FleetOps::run`]", which every source
    /// supports. clush's `-bL` gathers by line as results arrive rather than
    /// after completion; over SSH that is `run --stream`'s event set, and the
    /// Run view folds each partial answer as it grows.
    ///
    /// # Errors
    ///
    /// The same refusals as [`FleetOps::run`] — an unknown set, a `no-exec`
    /// host, an environment name that is not set here.
    fn run_live(
        &self,
        _host_set: &str,
        _command: &[String],
        _cwd: Option<&str>,
        _env: &[String],
    ) -> Result<Option<LiveRun>, String> {
        Ok(None)
    }

    /// Stop a job, or return a typed plan before signalling it.
    fn cancel<'a>(
        &'a self,
        request: &'a CancelRequest,
    ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>>;

    /// How OpenSSH should be told to reach this host, or `None` if this
    /// backend cannot say.
    ///
    /// Deliberately *not* a russh session. An interactive login wants a pty,
    /// job control, `ProxyJump`, agent forwarding and every other thing
    /// `~/.ssh/config` already says — which the architecture names as authoritative for how
    /// to connect. Re-implementing that inside the cockpit would be a second,
    /// worse ssh client; shelling out to the real one costs nothing and
    /// inherits all of it.
    ///
    /// The answer is the inventory's `addr`, not the inventory *name*: the two
    /// differ whenever a host is keyed by something other than its ssh alias.
    fn ssh_target(&self, host: &str) -> Option<String>;

    /// Counts one use of `verb`, when the read-path counter is on.
    ///
    /// The event loop calls this when
    /// a keystroke changes the view and for a `peek`, never for a timer
    /// refresh — the question is what the person opened, not how often the
    /// screen redrew. The default counts nothing: the canned backend has no
    /// configuration, and the browser cockpit has no file to write.
    fn note(&self, _verb: &str) {}

    // Everything below has a default that refuses, and that is the design.
    //
    // The cockpit runs against two backends with genuinely different reach: the
    // native one holds an inventory, a transport and a plan store, while the
    // browser one holds a URL and a token. A trait where every method had to be
    // written twice would either grow stubs nobody read or push `#[cfg]` into
    // the view layer, and the acceptance criterion is that `view.rs` never
    // learns which backend it is on. So the seam answers "this backend cannot"
    // in a sentence, the view renders the sentence, and both faces stay honest.

    /// Free capacity per host, which is a lease fact rather than a telemetry
    /// one and therefore its own read. Each row may also carry the fresh
    /// recovery policy used to compute effective capacity.
    fn free_slots(&self) -> OpsFuture<'_, Result<BTreeMap<String, CapacityRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("free slots")) })
    }

    /// Reachability for one host, as a sentence.
    fn ping<'a>(&'a self, host: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = host;
        Box::pin(async move { Err(OpsError::unsupported("ping")) })
    }

    /// What the capability probe says about one host, as label and value.
    ///
    /// The rows are `(label, value)` rather than a struct because the two
    /// backends learn different things about a host and this pane prints
    /// whatever it is given.
    fn host_detail<'a>(
        &'a self,
        host: &'a str,
    ) -> OpsFuture<'a, Result<Vec<(String, String)>, OpsError>> {
        let _ = host;
        Box::pin(async move { Err(OpsError::unsupported("host detail")) })
    }

    /// One job's full record.
    fn job_detail<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<JobDetail, OpsError>> {
        let _ = job;
        Box::pin(async move { Err(OpsError::unsupported("job detail")) })
    }

    /// The terminal sessions on every host.
    fn sessions(&self) -> OpsFuture<'_, Result<Listing<SessionRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("sessions")) })
    }

    /// One session's visible pane, without attaching to it.
    fn peek<'a>(
        &'a self,
        host: &'a str,
        session: &'a str,
    ) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = (host, session);
        Box::pin(async move { Err(OpsError::unsupported("peek")) })
    }

    /// One session's visible pane, constrained to the backend named by its
    /// selected listing row. Implementations without backend-aware peeking
    /// retain their existing behavior through `peek`.
    fn peek_for_backend<'a>(
        &'a self,
        host: &'a str,
        session: &'a str,
        backend: spacedeck::session::Backend,
    ) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = backend;
        self.peek(host, session)
    }

    /// The argv that attaches a terminal to a session, or `None` if this
    /// backend has no terminal to hand over or `backend` names no multiplexer
    /// it knows.
    ///
    /// `backend` is the session row's own spelling (`tmux`, `zellij`): the two
    /// multiplexers spell attach differently, and the listing is the only
    /// thing that knows which one holds a given name.
    fn attach_argv(&self, host: &str, session: &str, backend: &str) -> Option<Vec<String>> {
        let _ = (host, session, backend);
        None
    }

    /// Resolves an attach command when a local multiplexer needs a bounded
    /// session lookup. The default keeps remote and HTTP adapters synchronous.
    #[cfg(feature = "native")]
    fn attach_argv_async<'a>(
        &'a self,
        host: &'a str,
        session: &'a str,
        backend: &'a str,
    ) -> OpsFuture<'a, Result<Option<Vec<String>>, OpsError>> {
        let argv = self.attach_argv(host, session, backend);
        Box::pin(async move { Ok(argv) })
    }

    /// Builds the command handed to the foreground terminal.
    ///
    /// Native local hosts override this to apply the same sanitized process
    /// environment used by local transport execution. Remote and HTTP faces
    /// retain the ordinary argv path.
    ///
    /// # Errors
    ///
    /// Returns a message when the command cannot be constructed.
    #[cfg(feature = "native")]
    fn foreground_command(
        &self,
        _host: &str,
        argv: &[String],
    ) -> Result<std::process::Command, String> {
        let executable = argv
            .first()
            .ok_or_else(|| "cannot start an empty foreground command".to_owned())?;
        let mut command = std::process::Command::new(executable);
        command.args(&argv[1..]);
        Ok(command)
    }

    /// What was run against this fleet, newest first.
    fn history(&self) -> OpsFuture<'_, Result<Counted<HistoryRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("history")) })
    }

    /// Manifest files the submit picker can offer.
    fn manifests(&self) -> Vec<String> {
        Vec::new()
    }

    /// Queue a manifest, or return a typed plan before doing so.
    fn submit<'a>(
        &'a self,
        request: &'a SubmitRequest,
    ) -> OpsFuture<'a, Result<Gated<SubmitAnswer, SubmitRequest>, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("submit")) })
    }

    /// Re-adopt a half-drained manifest, or return a typed plan.
    fn resume<'a>(
        &'a self,
        request: &'a ResumeRequest,
    ) -> OpsFuture<'a, Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("resume")) })
    }

    /// Run a sync profile, or return a typed plan before transferring.
    fn sync<'a>(
        &'a self,
        request: &'a SyncRequest,
    ) -> OpsFuture<'a, Result<Gated<SyncAnswer, SyncRequest>, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("sync")) })
    }

    /// Starts a client-attached sync or gang watch.
    ///
    /// The request carries the caller-private control identity. Backends must
    /// retain the exact effective request across a plan/confirm retry and
    /// refuse a reused identity whose inputs differ.
    fn watch_start<'a>(
        &'a self,
        request: &'a WatchStartRequest,
    ) -> OpsFuture<'a, Result<WatchStartAnswer, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("watch start")) })
    }

    /// Renews an attached watch's monotonic client lease.
    fn watch_heartbeat<'a>(
        &'a self,
        request: &'a WatchControlRequest,
    ) -> OpsFuture<'a, Result<WatchHeartbeat, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("watch heartbeat")) })
    }

    /// Reads a watch's lifecycle and bounded event history.
    fn watch_status<'a>(
        &'a self,
        request: &'a WatchControlRequest,
    ) -> OpsFuture<'a, Result<WatchStatus, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("watch status")) })
    }

    /// Stops or detaches a watch. Gang supervision never kills ranks solely
    /// because this explicit control request arrived.
    fn watch_stop<'a>(
        &'a self,
        request: &'a WatchControlRequest,
    ) -> OpsFuture<'a, Result<WatchStopped, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("watch stop")) })
    }

    /// Whether this backend can read the inventory at all.
    ///
    /// The three inventory reads below return a `Vec` rather than a `Result`,
    /// and the default is empty — which over HTTP rendered the Config view's
    /// Hosts, Sets and New-host panes as *empty tables*, indistinguishable from
    /// an inventory with nothing in it. `write_host` had the refusal sentence
    /// this side needed and the reads had nowhere to put one; this is where the
    /// view learns to print it.
    fn reads_inventory(&self) -> bool {
        false
    }

    /// The inventory as configured, which is a different question from what
    /// the fleet is doing.
    fn config_hosts(&self) -> Vec<ConfigHostRow> {
        Vec::new()
    }

    /// Every group and tag, with its members.
    fn config_sets(&self) -> Vec<SetRow> {
        Vec::new()
    }

    /// Wake one host that is off, or return a typed plan before sending.
    ///
    /// Mutating, and confirmed first whatever the count: a key pressed
    /// on the wrong row must not put a packet on the wire.
    fn wake<'a>(&'a self, request: &'a WakeRequest) -> OpsFuture<'a, Result<WakeAnswer, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("wake")) })
    }

    /// How many of each host's cards the ring saw idle through the window.
    ///
    /// A mark beside the trend column, on `gpus --idle`'s rule: a card counts
    /// only when every sample in the window is at or under the threshold.
    fn idle_gpus(&self) -> OpsFuture<'_, Result<BTreeMap<String, usize>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("idle GPUs")) })
    }

    /// Slot-hours over the window, by whatever the ledger totals by.
    fn ledger(&self) -> OpsFuture<'_, Result<Counted<LedgerRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("the ledger")) })
    }

    /// What this machine says about itself, as `doctor` reports it.
    fn checks(&self) -> OpsFuture<'_, Result<Vec<CheckRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("the self-check")) })
    }

    /// The plan tokens waiting to be confirmed.
    fn plans(&self) -> OpsFuture<'_, Result<Vec<PlanRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("plans")) })
    }

    /// Withdraw a plan token.
    fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = token;
        Box::pin(async move { Err(OpsError::unsupported("plans revoke")) })
    }

    /// `~/.ssh/config` aliases that are not in the inventory yet.
    ///
    /// Candidates for the host proposer, and nothing more: the inventory *is*
    /// the allowlist, so appearing here is not membership.
    fn candidate_hosts(&self) -> Vec<String> {
        Vec::new()
    }

    /// The block `config init --write` would add for this alias, as a preview.
    fn propose_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = alias;
        Box::pin(async move { Err(OpsError::unsupported("proposing a host")) })
    }

    /// Write a proposed host into the configuration.
    ///
    /// **Propose, never grant.** The refusal in the default is the important
    /// half: the inventory belongs to the machine running `serve`, and a phone
    /// driving a fleet over HTTP does not get to widen its own allowlist.
    fn write_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = alias;
        Box::pin(async move {
            Err(OpsError::refused(
                "adding a host is refused from this backend: the inventory is the allowlist \
                 and it belongs to the machine holding the keys",
            ))
        })
    }

    /// The configuration file, for the editor.
    fn config_path(&self) -> Option<String> {
        None
    }

    /// Hosts an expression resolves to, for the confirmation modal.
    ///
    /// `None` when this backend cannot resolve without a round trip, in which
    /// case the modal names the expression rather than the hosts.
    fn resolve(&self, expression: &str) -> Option<Vec<String>> {
        let _ = expression;
        None
    }

    /// Above how many hosts a mutating action has to be confirmed.
    ///
    /// The same rail the CLI and MCP already share. Two by default,
    /// which is what an unconfigured fleet gets.
    fn autoconfirm_max_hosts(&self) -> usize {
        2
    }

    /// How often the Fleet and Jobs views re-read.
    fn refresh_interval(&self) -> std::time::Duration {
        std::time::Duration::from_secs(5)
    }
}

/// The processes holding this host's GPUs, as host-detail rows.
///
/// One rendering for both backends: the native one samples the host itself and
/// the remote one reads the server's sample, and a detail pane that described
/// the same processes two ways would be two panes.
///
/// A host with no GPU, or one whose cards are free, contributes nothing —
/// which is what makes this safe to call unconditionally.
#[must_use]
pub fn gpu_process_rows(sample: &spacedeck::telemetry::HostSample) -> Vec<(String, String)> {
    sample
        .processes
        .iter()
        .map(|process| {
            (
                match process.gpu {
                    Some(index) => format!("gpu {index} pid {}", process.pid),
                    None => format!("gpu ? pid {}", process.pid),
                },
                format!(
                    "{} {} {}",
                    process.user.as_deref().unwrap_or("?"),
                    process
                        .memory_mb
                        .map_or_else(|| "?".to_owned(), |mb| format!("{mb} MiB")),
                    process.command,
                ),
            )
        })
        .collect()
}

/// A [`FleetOps`] that answers from canned data.
///
/// Not only a test double: it is how the view layer is developed and reviewed
/// without a fleet, and how a reader of these tests can see exactly what a
/// screen looks like for a given state.
#[derive(Debug, Default, Clone)]
pub struct CannedOps {
    /// Every verb `note` was given, so a test can read what was counted.
    pub noted: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    /// What `fleet` returns.
    pub hosts: Vec<HostSample>,
    /// What `jobs` returns.
    pub jobs: Vec<JobRow>,
    /// What `sync_profiles` returns.
    pub profiles: Vec<SyncRow>,
    /// Log text keyed by job id.
    pub logs: BTreeMap<String, String>,
    /// What `run` returns.
    pub run: Vec<RunRow>,
    /// What `take_run_outcomes` hands over once after a run, as `HttpOps`
    /// does for the hosts that did not run.
    pub run_outcomes: std::sync::Arc<std::sync::Mutex<Vec<spacedeck::contract::HostResult>>>,
    /// Every wake request received, so a test can read whether the first one
    /// was a plan request.
    pub wakes: std::sync::Arc<std::sync::Mutex<Vec<WakeRequest>>>,
    /// Whether `wake` answers with a plan; otherwise it refuses as a source
    /// that takes the defaults does.
    pub plans_wakes: bool,
    /// When set, every call fails with this message.
    pub failure: Option<String>,
}

impl FleetOps for CannedOps {
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone().into()),
                None => Ok(self.hosts.clone()),
            }
        })
    }

    fn jobs(&self, _all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone().into()),
                None => Ok(Listing::complete(self.jobs.clone())),
            }
        })
    }

    fn logs<'a>(
        &'a self,
        job: &'a str,
        offset: u64,
        _stderr: bool,
    ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
        Box::pin(async move {
            let whole = self.logs.get(job).cloned().unwrap_or_default();
            let mut start = usize::try_from(offset)
                .unwrap_or(usize::MAX)
                .min(whole.len());
            // A byte offset can land inside a multi-byte character, where a
            // slice panics; skip to the next whole one. `whole.len()` is
            // always a boundary, so this ends.
            while !whole.is_char_boundary(start) {
                start += 1;
            }
            let text = whole[start..].to_owned();
            Ok(LogChunk {
                next_offset: whole.len() as u64,
                text,
                generation: 0,
            })
        })
    }

    fn sync_profiles(&self) -> Vec<SyncRow> {
        self.profiles.clone()
    }

    // The canned backend knows no inventory, so it answers with the name it
    // was given: enough for a test to assert that the effect carried the host
    // the cursor was on.
    fn ssh_target(&self, host: &str) -> Option<String> {
        Some(host.to_owned())
    }

    fn note(&self, verb: &str) {
        if let Ok(mut noted) = self.noted.lock() {
            noted.push(verb.to_owned());
        }
    }

    fn run<'a>(
        &'a self,
        _host_set: &'a str,
        _command: &'a [String],
        _cwd: Option<&'a str>,
        _env: &'a [String],
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone().into()),
                None => Ok(RunAnswer::Rows(self.run.clone())),
            }
        })
    }

    fn take_run_outcomes(&self) -> Vec<spacedeck::contract::HostResult> {
        self.run_outcomes
            .lock()
            .map(|mut outcomes| std::mem::take(&mut *outcomes))
            .unwrap_or_default()
    }

    fn wake<'a>(&'a self, request: &'a WakeRequest) -> OpsFuture<'a, Result<WakeAnswer, OpsError>> {
        Box::pin(async move {
            if let Ok(mut wakes) = self.wakes.lock() {
                wakes.push(request.clone());
            }
            if !self.plans_wakes {
                return Err(OpsError::unsupported("wake"));
            }
            Ok(Gated::Plan(Plan {
                token: "canned-wake-plan".to_owned(),
                expires_at: 0,
                action: "wake".to_owned(),
                summary: format!("wake host {}", request.host),
                hosts: vec![request.host.clone()],
                next_step: "press y to wake it".to_owned(),
                jobs: None,
                run_id: None,
                request: request.clone(),
            }))
        })
    }

    fn cancel<'a>(
        &'a self,
        request: &'a CancelRequest,
    ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
        Box::pin(async move {
            Ok(Gated::Completed(Cancelled {
                schema: "spacedeck/v1".to_owned(),
                ok: true,
                cancelled: vec![CancelledJob {
                    host: "canned".to_owned(),
                    job_id: request.job.clone(),
                    outcome: format!("cancelled {}", request.job),
                }],
                summary: CancelSummary {
                    total: 1,
                    not_stopped: 0,
                },
                unreachable: Vec::new(),
            }))
        })
    }
}

#[cfg(feature = "native")]
mod native {
    use std::collections::{BTreeMap, VecDeque};
    use std::sync::Arc;

    use super::{Counted, OpsError, OpsErrorKind, Trends};

    use spacedeck::hostset::Allowlist;
    use spacedeck::jobs::JobClient;
    use spacedeck::telemetry::Sampler;
    use spacedeck::transport::Transport;
    use spacedeck::{Config, Host, HostSet, Inventory};

    use super::{
        AlreadySubmitted, CancelAnswer, CancelRequest, CancelSummary, CancelUnreachable, Cancelled,
        CancelledJob, CapacityRow, CheckRow, ConfigHostRow, FinishedJob, FleetOps,
        GangWatchSnapshot, Gated, HistoryRow, IDLE_WINDOW_MS, JobDetail, JobListing, JobRow,
        LedgerRow, Listing, LogChunk, ManifestInput, OpsFuture, Plan, PlanRow, ResumeAnswer,
        ResumeLivenessError, ResumePreview, ResumeRequest, Resumed, RunAnswer, RunRow, RunningJob,
        SessionRow, SetRow, SubmitAnswer, SubmitRequest, Submitted, SyncAnswer, SyncRequest,
        SyncResult, SyncRow, SyncSummary, Synced, UnplacedJob, WATCH_ACTIVE_HARD_CAP,
        WATCH_LEASE_SECS, WakeAnswer, WakeRequest, WakeSent, WatchControlId, WatchControlRequest,
        WatchEventLog, WatchHeartbeat, WatchKind, WatchLifecycle, WatchSpec, WatchStartAnswer,
        WatchStartRequest, WatchStatus, WatchStopped, Woken,
    };

    /// Maximum manifest paths retained by the native picker.
    const MAX_MANIFEST_FILES: usize = 256;

    /// A drain's non-fatal warnings, collected for its answer.
    ///
    /// The recorder's sink is a shared `Fn` called from inside the drain, so
    /// the lines go through a mutex rather than to stderr, which would corrupt
    /// the terminal the cockpit is drawn on.
    ///
    /// At most [`super::MAX_NOTE_WARNINGS`] are kept, then counted: a failing
    /// ledger warns once per placed job, and a status line is one row.
    #[derive(Default)]
    struct DrainWarnings(std::sync::Mutex<(Vec<String>, usize)>);

    impl DrainWarnings {
        fn push(&self, message: &str) {
            let mut kept = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if kept.0.len() < super::MAX_NOTE_WARNINGS {
                kept.0.push(message.to_owned());
            } else {
                kept.1 += 1;
            }
        }

        fn take(&self) -> Vec<String> {
            let (mut warnings, omitted) = std::mem::take(
                &mut *self
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
            if omitted > 0 {
                warnings.push(format!("{omitted} more not shown"));
            }
            warnings
        }

        /// A failed drain's error, still carrying what went wrong before it.
        fn onto_error(&self, mut error: OpsError) -> OpsError {
            error.message = super::note_with_warnings(error.message, &self.take());
            error
        }
    }

    /// Maximum successful job-to-host bindings retained by one cockpit.
    ///
    /// A job id is stable for the lifetime of a target record, so a positive
    /// binding can be reused by the Jobs, Detail and Logs views. Misses are
    /// deliberately never inserted: an absent record can appear later.
    const MAX_JOB_HOST_CACHE_ENTRIES: usize = 256;

    /// Bounded positive bindings from a job id to its inventory host.
    #[derive(Default)]
    struct JobHostCache {
        hosts: BTreeMap<spacedeck::job::JobId, String>,
        order: VecDeque<spacedeck::job::JobId>,
    }

    impl JobHostCache {
        fn insert(&mut self, id: spacedeck::job::JobId, host: String) {
            if let Some(cached) = self.hosts.get_mut(&id) {
                *cached = host;
                return;
            }
            if self.hosts.len() >= MAX_JOB_HOST_CACHE_ENTRIES
                && let Some(oldest) = self.order.pop_front()
            {
                self.hosts.remove(&oldest);
            }
            self.order.push_back(id.clone());
            self.hosts.insert(id, host);
        }

        fn remove(&mut self, id: &spacedeck::job::JobId) {
            self.hosts.remove(id);
            self.order.retain(|cached| cached != id);
        }

        fn extend<I>(&mut self, bindings: I)
        where
            I: IntoIterator<Item = (spacedeck::job::JobId, String)>,
        {
            for (id, host) in bindings {
                self.insert(id, host);
            }
        }
    }

    /// The direct-SSH data source.
    pub struct NativeOps {
        config: Config,
        inventory: Inventory,
        transport: Arc<spacedeck::HostTransport>,
        hosts: Vec<Host>,
        /// Capability and wire context shared by every job operation in this
        /// cockpit session. A fresh `JobClient` may borrow the same cache, so
        /// opening a log after the Jobs view does not probe the host again.
        contexts: spacedeck::jobs::ContextCache,
        /// Successful read-only job placement, bounded to this cockpit's life.
        job_hosts: std::sync::Mutex<JobHostCache>,
        sampler: std::sync::Arc<Sampler>,
        /// The telemetry ring the sampler appends to, read back for trends.
        ring: Option<spacedeck::ring::Ring>,
        /// Shared admission for local filesystem reads and sampler ring writes.
        ///
        /// Every synchronous state operation from this native face shares the
        /// core gate with the sampler. A single process-wide budget prevents a
        /// refresh burst from retaining an unbounded set of blocking jobs.
        blocking: spacedeck::telemetry::BlockingAdmission,
        /// Where plan tokens live, so the Config view can show and revoke them.
        plans: Option<spacedeck::plan::PlanStore>,
        /// The audit log, read back as history and as the Run view's recall.
        audit: Option<spacedeck::audit::AuditLog>,
        /// The observed-job ledger selected at this cockpit's boundary.
        ///
        /// Keeping the selection here makes submit, resume, the ledger pane
        /// and doctor inspect the same store. Tests can pass `None` without
        /// discovering the operator's ledger.
        ledger: Option<spacedeck::ledger::Ledger>,
        /// The configuration file, for `e` and for the host proposer.
        config_path: Option<std::path::PathBuf>,
        /// The read-path counter, when `[usage] enabled = true`.
        usage: Option<spacedeck::usage::UsageCounter>,
        /// What this session has already counted.
        ///
        /// The counter answers "which verbs does anyone use", and the
        /// cockpit's own answer is a keystroke: `j`, `k`, tab, tab, tab. One
        /// line per view switch made `usage.tsv` grow without bound on a
        /// cockpit left open, and made every reading of the file say that the
        /// TUI's views are the most-used part of the tool because they are the
        /// cheapest thing to press. Counted once per session per verb: a
        /// session that opened the Jobs view is the fact worth having, and the
        /// four hundred times it flipped back is not.
        counted: std::sync::Mutex<std::collections::BTreeSet<String>>,
        /// Client-attached interactive operations owned by this cockpit.
        watches: Arc<std::sync::Mutex<BTreeMap<String, NativeWatch>>>,
        /// Native plans retain their complete watch request until confirmation.
        watch_plans: Arc<std::sync::Mutex<BTreeMap<String, WatchStartRequest>>>,
    }

    /// Mutable state shared by a native watch's worker and its lifecycle calls.
    struct NativeWatch {
        control_id: WatchControlId,
        request: WatchStartRequest,
        status: Arc<std::sync::Mutex<NativeWatchStatus>>,
        cancel: tokio::sync::watch::Sender<bool>,
    }

    struct NativeWatchStatus {
        kind: WatchKind,
        lifecycle: WatchLifecycle,
        deadline: std::time::Instant,
        error: Option<String>,
        snapshot: Option<GangWatchSnapshot>,
        events: WatchEventLog,
    }

    type SyncWatchData = (
        spacedeck::sync::SyncProfile,
        Vec<Host>,
        Vec<std::path::PathBuf>,
        Vec<spacedeck::sync::Transfer>,
    );

    struct PreparedWatch {
        request: WatchStartRequest,
        plan_token: Option<String>,
        hosts: Vec<Host>,
        sync_data: Option<SyncWatchData>,
        snapshot: Option<GangWatchSnapshot>,
        summary: String,
    }

    struct PreparedSync {
        profile: spacedeck::sync::SyncProfile,
        expression: String,
        hosts: Vec<Host>,
        names: Vec<String>,
        transfers: Vec<spacedeck::sync::Transfer>,
        summary: String,
    }

    struct PreparedSubmit {
        request: SubmitRequest,
        prepared: spacedeck::schedule::Prepared,
        authority_pin: spacedeck::run::RunAuthorityPin,
        names: Vec<String>,
        jobs: Vec<spacedeck::manifest::JobPreview>,
        summary: String,
    }

    struct PreparedResume {
        request: ResumeRequest,
        found: spacedeck::schedule::Resumption,
        coordinated: Option<spacedeck::schedule::CoordinatedResumption>,
        search_expression: String,
        names: Vec<String>,
        jobs: Vec<spacedeck::manifest::JobPreview>,
        summary: String,
    }

    struct NativePlanBinding {
        action: String,
        summary: String,
        on: String,
        argv: Vec<String>,
        hosts: Vec<String>,
        payload: serde_json::Value,
    }

    impl NativePlanBinding {
        fn gate<'a>(
            &'a self,
            token: Option<&'a str>,
            plan_only: bool,
        ) -> spacedeck::plan::Gate<'a> {
            spacedeck::plan::Gate {
                face: spacedeck::audit::Face::Tui,
                action: &self.action,
                token,
                summary: &self.summary,
                on: &self.on,
                argv: self.argv.clone(),
                hosts: &self.hosts,
                payload: self.payload.clone(),
                plan_only,
            }
        }
    }

    /// Waits for the private cancellation channel to carry a stop request.
    ///
    /// `watch::Receiver::changed` can wake for an unchanged value after a
    /// sender is dropped, so keep checking the value and return on closure.
    async fn wait_for_watch_cancel(receiver: &mut tokio::sync::watch::Receiver<bool>) {
        loop {
            if *receiver.borrow() {
                return;
            }
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }

    struct NativeWatchWorker {
        request: WatchStartRequest,
        sync_data: Option<SyncWatchData>,
        snapshot: Option<GangWatchSnapshot>,
        transport: Arc<spacedeck::HostTransport>,
        contexts: spacedeck::jobs::ContextCache,
        hosts: Vec<Host>,
        max_concurrent: usize,
        status: Arc<std::sync::Mutex<NativeWatchStatus>>,
        cancel: tokio::sync::watch::Receiver<bool>,
    }

    impl NativeWatchWorker {
        async fn run(self) -> Result<WatchLifecycle, String> {
            let Self {
                request,
                sync_data,
                snapshot,
                transport,
                contexts,
                hosts,
                max_concurrent,
                status,
                cancel,
            } = self;
            match (request.spec, sync_data, snapshot) {
                (WatchSpec::Sync(_), Some((profile, _hosts, paths, transfers)), None) => {
                    Self::run_sync(profile, paths, transfers, max_concurrent, status, cancel).await
                }
                (WatchSpec::Gang(spec), None, Some(snapshot)) => {
                    Self::run_gang(
                        transport,
                        contexts,
                        hosts,
                        snapshot,
                        std::time::Duration::from_secs(spec.interval_secs.max(1)),
                        status,
                        cancel,
                    )
                    .await
                }
                _ => Err("invalid native watch worker request".to_owned()),
            }
        }

        async fn run_sync(
            profile: spacedeck::sync::SyncProfile,
            paths: Vec<std::path::PathBuf>,
            transfers: Vec<spacedeck::sync::Transfer>,
            max_concurrent: usize,
            status: Arc<std::sync::Mutex<NativeWatchStatus>>,
            mut cancel: tokio::sync::watch::Receiver<bool>,
        ) -> Result<WatchLifecycle, String> {
            let cancellation = spacedeck::sync::SyncCancellation::new();
            let callback_cancellation = cancellation.clone();
            let callback_status = Arc::clone(&status);
            let callback = move || {
                let callback_status = Arc::clone(&callback_status);
                let transfers = transfers.clone();
                let profile = profile.clone();
                let cancellation = callback_cancellation.clone();
                async move {
                    if let Ok(mut state) = callback_status.lock() {
                        state.events.push("sync_started", "source change detected");
                    }
                    match spacedeck::sync::execute_all_with_cancel(
                        &transfers,
                        &profile.verify,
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
                            if let Ok(mut state) = callback_status.lock() {
                                state.events.push(
                                    "sync_completed",
                                    format!(
                                        "sync completed: {ok}/{} host(s) succeeded{truncation}",
                                        outcomes.len(),
                                    ),
                                );
                            }
                            Ok(())
                        }
                        Err(error) => {
                            let message = error.to_string();
                            if let Ok(mut state) = callback_status.lock() {
                                state.error = Some(message.clone());
                                state.events.push("sync_error", message);
                            }
                            Err(error)
                        }
                    }
                }
            };
            let watch = spacedeck::sync::watch_with_cancel(&paths, &cancellation, callback);
            tokio::pin!(watch);
            tokio::select! {
                result = &mut watch => result.map(|()| WatchLifecycle::Completed).map_err(|error| error.to_string()),
                () = wait_for_watch_cancel(&mut cancel) => {
                    cancellation.cancel();
                    match watch.await {
                        Ok(()) | Err(spacedeck::sync::SyncError::Cancelled { .. }) => {
                            Ok(WatchLifecycle::Detached)
                        }
                        Err(error) => Err(error.to_string()),
                    }
                }
            }
        }

        async fn run_gang(
            transport: Arc<spacedeck::HostTransport>,
            contexts: spacedeck::jobs::ContextCache,
            hosts: Vec<Host>,
            snapshot: GangWatchSnapshot,
            interval: std::time::Duration,
            status: Arc<std::sync::Mutex<NativeWatchStatus>>,
            mut cancel: tokio::sync::watch::Receiver<bool>,
        ) -> Result<WatchLifecycle, String> {
            let client = spacedeck::jobs::JobClient::with_contexts(transport.as_ref(), contexts);
            spacedeck::ops::run_gang_watch(
                &client,
                hosts,
                snapshot,
                interval,
                &mut cancel,
                move |event| {
                    if let Ok(mut state) = status.lock() {
                        state.events.push_event(event);
                    }
                    Ok(())
                },
            )
            .await
            .map(|outcome| outcome.lifecycle)
            .map_err(|error| error.to_string())
        }
    }

    fn finish_native_watch(
        status: &Arc<std::sync::Mutex<NativeWatchStatus>>,
        result: Result<WatchLifecycle, String>,
    ) {
        let Ok(mut state) = status.lock() else {
            return;
        };
        match result {
            Ok(lifecycle) => {
                if !matches!(lifecycle, WatchLifecycle::Detached) {
                    state.lifecycle = lifecycle;
                }
            }
            Err(error) => {
                state.error = Some(error.clone());
                state.lifecycle = WatchLifecycle::Failed;
                state.events.push("watch_error", error);
            }
        }
    }

    fn spawn_watch_reaper(
        status: &Arc<std::sync::Mutex<NativeWatchStatus>>,
        cancel: tokio::sync::watch::Sender<bool>,
    ) {
        let status = Arc::clone(status);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                let Ok(mut state) = status.lock() else {
                    return;
                };
                if state.lifecycle.is_terminal()
                    || matches!(
                        state.lifecycle,
                        WatchLifecycle::Detached | WatchLifecycle::Unsupervised
                    )
                {
                    return;
                }
                if std::time::Instant::now() >= state.deadline {
                    state.lifecycle = match state.kind {
                        WatchKind::Gang => WatchLifecycle::Unsupervised,
                        WatchKind::Sync => WatchLifecycle::Expired,
                    };
                    state
                        .events
                        .push("lease_expired", "client lease expired; operation detached");
                    let _ = cancel.send(true);
                    return;
                }
            }
        });
    }

    impl NativeOps {
        /// Builds a data source over an inventory and a transport.
        ///
        /// # Errors
        ///
        /// When `@all` does not resolve — an inventory with no usable hosts is
        /// worth refusing at start-up rather than showing as an empty grid.
        pub fn new<T>(config: Config, inventory: Inventory, transport: T) -> Result<Self, String>
        where
            T: Into<spacedeck::HostTransport>,
        {
            Self::new_with_ledger(
                config,
                inventory,
                transport,
                spacedeck::ledger::Ledger::discover(),
            )
        }

        /// Builds a data source with an explicitly selected ledger.
        ///
        /// The native application boundary uses [`Self::new`], which selects
        /// the operator's conventional ledger once. Fixture callers use this
        /// constructor to avoid ambient ledger discovery; other stores still
        /// need their own fixture isolation.
        ///
        /// # Errors
        ///
        /// When `@all` does not resolve — an inventory with no usable hosts is
        /// worth refusing at start-up rather than showing as an empty grid.
        pub fn new_with_ledger<T>(
            config: Config,
            inventory: Inventory,
            transport: T,
            ledger: Option<spacedeck::ledger::Ledger>,
        ) -> Result<Self, String>
        where
            T: Into<spacedeck::HostTransport>,
        {
            let transport = transport.into();
            let set = HostSet::resolve("@all", &inventory, Allowlist::Enforced)
                .map_err(|e| e.to_string())?;
            let hosts: Vec<Host> = set
                .hosts()
                .iter()
                .filter_map(|name| inventory.get(name).cloned())
                .collect();
            if hosts.is_empty() {
                // Said with what to do, as the missing-file refusal is: an
                // empty `config.toml` used to stop here with no next step.
                return Err(
                    "the inventory has no hosts to show: add a [hosts.<name>] block \
                            to the configuration, or propose them from ~/.ssh/config with \
                            `spacedeck config init` (and `config init --write` to save it)"
                        .to_owned(),
                );
            }
            let ring = spacedeck::ring::Ring::discover(config.defaults.ring_samples)
                .map(|ring| ring.with_sampled_by("native"));
            let blocking = spacedeck::telemetry::BlockingAdmission::new(
                spacedeck::telemetry::DEFAULT_BLOCKING_READS,
            );
            let sampler = std::sync::Arc::new(
                Sampler::new(config.defaults.sampler_ttl)
                    .with_deadline(config.defaults.telemetry_timeout)
                    .with_ring(ring.clone())
                    .with_blocking_admission(blocking.clone()),
            );
            let usage = spacedeck::usage::UsageCounter::if_enabled(&config.usage);
            Ok(Self {
                usage,
                config,
                inventory,
                transport: Arc::new(transport),
                hosts,
                contexts: spacedeck::jobs::ContextCache::default(),
                job_hosts: std::sync::Mutex::new(JobHostCache::default()),
                sampler,
                ring,
                blocking,
                plans: spacedeck::plan::PlanStore::discover(),
                audit: spacedeck::audit::AuditLog::discover(),
                ledger,
                config_path: None,
                counted: std::sync::Mutex::new(std::collections::BTreeSet::new()),
                watches: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
                watch_plans: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
            })
        }

        /// Makes a short-lived client over this session's shared context.
        fn job_client(&self) -> JobClient<'_> {
            JobClient::with_contexts(self.transport.as_ref(), Arc::clone(&self.contexts))
        }

        /// The recorder a submit or resume drain reports through: ledger,
        /// `job_done` hook, and `warn` for what fails without ending the
        /// drain — a ledger write, a hook, or a lost job's reclaim.
        ///
        /// The CLI and the server print those to stderr; here stderr is the
        /// screen, so the caller collects them into the answer instead.
        fn drain_recorder<'a>(
            &self,
            manifest: &str,
            warn: &'a (dyn Fn(&str) + Send + Sync),
        ) -> spacedeck::schedule::Recorder<'a> {
            spacedeck::schedule::Recorder::for_manifest(manifest)
                .with_ledger(self.ledger.clone())
                .with_job_done(self.config.hooks.job_done.clone())
                .reporting_to(warn)
        }

        /// The configured bound for concurrent native reads.
        ///
        /// Read sweeps share the same SSH-session budget as telemetry and
        /// mutations. Keeping the value at the backend seam means a cockpit
        /// honours `[defaults].max_concurrent` for jobs, sessions, capacity
        /// and per-job lookup instead of silently reverting to the generic
        /// probe default.
        fn read_concurrency(&self) -> usize {
            self.config.defaults.max_concurrent
        }

        /// The fan-out and single-read deadline of every read that
        /// asks hosts about one job: a host that answered and then stalled is
        /// reported unreachable instead of holding the pane.
        fn read_bounds(&self) -> spacedeck::ops::ReadBounds {
            spacedeck::ops::ReadBounds::new(
                self.read_concurrency(),
                self.config.defaults.telemetry_timeout,
            )
        }

        /// Runs one local filesystem read on the blocking pool.
        ///
        /// Admission happens before `spawn_blocking`, and the permit lives in
        /// the closure until the operation ends. Dropping the caller future
        /// therefore cannot make a detached read look like an available slot.
        async fn run_blocking<T, F>(&self, operation: F) -> Result<T, String>
        where
            T: Send + 'static,
            F: FnOnce() -> T + Send + 'static,
        {
            self.blocking.run(operation).await
        }

        /// Tells the cockpit which file the configuration came from.
        ///
        /// Passed in rather than rediscovered, because the CLI already resolved
        /// `--config`, `$SPACEDECK_CONFIG` and the default in that order, and
        /// two answers to "which file is this" is one too many.
        #[must_use]
        pub fn with_config_path(mut self, path: Option<std::path::PathBuf>) -> Self {
            self.config_path = path;
            self
        }

        /// The hosts a set expression names, or an empty list if it does not
        /// resolve.
        ///
        /// Read-only: these are the hosts a view is about to *show*, so a host
        /// tagged `no-exec` is one of them.
        fn resolve_hosts(&self, expression: &str) -> Vec<Host> {
            self.resolve_with(expression, spacedeck::hostset::Usage::ReadOnly)
                .unwrap_or_default()
        }

        /// The hosts and the script a run needs, with the same rails the other
        /// faces apply: a fan-out typed into the Run view reaches the same
        /// fleet as one typed at a shell.
        fn prepare_run(
            &self,
            host_set: &str,
            command: &[String],
            cwd: Option<&str>,
            env: &[String],
        ) -> Result<(Vec<Host>, spacedeck::Script), String> {
            let hosts = self.exec_hosts(host_set)?;
            let mut script = spacedeck::Script::new(command.to_vec());
            if let Some(cwd) = cwd {
                script = script.with_cwd(cwd);
            }
            // Refused rather than sent empty, as `run --env` refuses: a command
            // running with a credential silently absent is the failure the
            // field exists to avoid. The rule is the core's; the wording is
            // this face's, because the field has a different name here.
            let carried = spacedeck::env::carried(env).map_err(|missing| {
                format!(
                    "env {}: not set in this environment, so there is nothing to carry",
                    missing.join(", ")
                )
            })?;
            for (name, value) in carried {
                script = script.with_secret_env(&name, value);
            }
            Ok((hosts, script))
        }

        /// The bounds every other face applies to a run.
        ///
        /// Left at the type's default this was *no* bound, and the cockpit had
        /// no way out of a command that hung.
        fn run_options(&self) -> spacedeck::exec::RunOptions {
            spacedeck::exec::RunOptions::for_commands(&self.config.defaults)
        }

        /// Refuses an incomplete coordinated-run authority before any host
        /// probe or target contact.
        fn coordinated_authority(&self) -> Result<&spacedeck::token::TokenAuthority, OpsError> {
            let authority = self.config.token_authority.as_ref().ok_or_else(|| {
                OpsError::refused(
                    spacedeck::schedule::SubmitError::RunCoordinationRequired.to_string(),
                )
            })?;
            let host = authority
                .host(self.inventory.hosts())
                .map_err(|error| OpsError::refused(error.to_string()))?;
            let Some(state_root) = host.state_root.as_deref() else {
                return Err(OpsError::refused(format!(
                    "coordinated-run authority host {} requires an explicitly configured absolute state_root",
                    host.name
                )));
            };
            if !std::path::Path::new(state_root).is_absolute() {
                return Err(OpsError::refused(format!(
                    "coordinated-run authority host {} state_root is not absolute",
                    host.name
                )));
            }
            Ok(authority)
        }

        /// The deployment's half of a submit's options, as the other faces
        /// build it from the same configuration.
        fn submit_options(
            &self,
            token: Option<String>,
            drain_to_completion: bool,
        ) -> spacedeck::schedule::SubmitOptions {
            spacedeck::schedule::SubmitOptions {
                token,
                allow_degraded: false,
                drain_to_completion,
                retention_days: self.config.defaults.job_retention_days,
                concurrency: self.config.defaults.max_concurrent,
                env_passthrough: self.config.defaults.env_passthrough.clone(),
                max_tenants: Some(self.config.limits.max_tenants),
                sampler: Some(std::sync::Arc::clone(&self.sampler)),
                run_id: None,
            }
        }

        /// The hosts a verb may *run something on*: resolved, capped, and with
        /// the `no-exec` refusal the CLI and MCP faces apply.
        ///
        /// One function, because the cockpit had three copies of "resolve a
        /// set" and only `run` applied the rails — `submit` and `resume` would
        /// have placed work on a host tagged not to run things, and past the
        /// per-operation cap, from a keystroke.
        fn exec_hosts(&self, expression: &str) -> Result<Vec<Host>, String> {
            self.resolve_with(expression, spacedeck::hostset::Usage::Exec)
        }

        /// The cockpit's one call into the core resolver.
        ///
        /// `Allowlist::Enforced`, always: the cockpit has no
        /// `--unsafe-any-host` and is not going to grow one from a keystroke.
        fn resolve_with(
            &self,
            expression: &str,
            usage: spacedeck::hostset::Usage,
        ) -> Result<Vec<Host>, String> {
            spacedeck::hostset::resolve_hosts(
                expression,
                &self.inventory,
                Allowlist::Enforced,
                &self.config.limits,
                usage,
            )
            .map_err(|e| e.to_string())
        }

        /// Appends one record to the audit log, if there is one.
        ///
        /// The cockpit is a face like the other three, and for a while it was
        /// the one face whose mutating actions left no trace: a `run` typed
        /// here reached the same fleet as one typed at a shell and was in no
        /// trail. A failure to write is reported on the status line by the
        /// caller if it cares; the action has already happened.
        fn record(&self, entry: &spacedeck::audit::AuditEntry) {
            if let Some(log) = &self.audit {
                let _ = log.append(entry);
            }
        }

        /// Reads a manifest only from the directories exposed by the picker.
        ///
        /// A native path is never accepted merely because it exists: the
        /// picker is the allowlist, and a plan remembers the bytes' identity so
        /// editing a file after preview cannot confirm the old operation.
        async fn read_manifest(
            &self,
            input: &ManifestInput,
            expected_identity: Option<&str>,
        ) -> Result<(String, String), OpsError> {
            let text = match input {
                ManifestInput::File(path) => {
                    if !self.manifests().iter().any(|candidate| candidate == path) {
                        return Err(OpsError::refused(format!(
                            "manifest {path:?} is outside the configured manifest directories"
                        )));
                    }
                    let read_path = path.clone();
                    self.run_blocking(move || {
                        spacedeck::statedir::read_to_string_bounded(
                            std::path::Path::new(&read_path),
                            spacedeck::statedir::MAX_STATE_READ_BYTES,
                        )
                    })
                    .await
                    .map_err(OpsError::from)?
                    .map_err(|error| {
                        OpsError::new(
                            super::OpsErrorKind::Other,
                            format!("could not read manifest {path:?}: {error}"),
                        )
                    })?
                }
                ManifestInput::Text(text) => text.clone(),
            };
            let identity = content_identity(&text);
            if let Some(expected) = expected_identity
                && expected != identity
            {
                return Err(OpsError::refused(
                    "the manifest changed after planning; create a new plan",
                ));
            }
            Ok((text, identity))
        }

        /// Mints a compatibility one-shot token for actions whose effective
        /// request is already checked before this adapter reaches the gate.
        /// Submit, resume, sync and watch use [`Self::make_bound_plan`] so
        /// their request and target bindings survive confirmation.
        fn make_plan<R>(
            &self,
            action: &str,
            summary: String,
            hosts: Vec<String>,
            request: R,
        ) -> Result<Plan<R>, OpsError> {
            let Some(store) = &self.plans else {
                return Err(OpsError::refused(
                    "cannot create a native plan without a plan store",
                ));
            };
            let minted = store
                .mint(
                    action,
                    &summary,
                    &hosts,
                    serde_json::Value::Null,
                    spacedeck::plan::DEFAULT_TTL_SECS,
                    spacedeck::plan::now_secs(),
                )
                .map_err(|error| OpsError::new(OpsErrorKind::Other, error.to_string()))?;
            Ok(Plan {
                token: minted.token,
                expires_at: minted.expires_at,
                action: action.to_owned(),
                summary,
                hosts,
                next_step: format!("confirm this {action} in the cockpit to execute"),
                jobs: None,
                run_id: None,
                request,
            })
        }

        /// Consumes a native one-shot plan immediately before its mutation.
        fn consume_plan(&self, token: &str, action: &str) -> Result<(), OpsError> {
            let Some(store) = &self.plans else {
                return Err(OpsError::refused(
                    "cannot confirm a native plan without a plan store",
                ));
            };
            store
                .consume(token, action, spacedeck::plan::now_secs())
                .map(|_| ())
                .map_err(|error| OpsError::refused(error.to_string()))
        }

        /// Adds the selected inventory and transport facts to a private
        /// approval payload. Public plan summaries never include this value.
        fn approval_payload(
            &self,
            request: &serde_json::Value,
            hosts: &[Host],
        ) -> Result<serde_json::Value, OpsError> {
            let mut targets = Vec::with_capacity(hosts.len());
            for host in hosts {
                let transport = self
                    .transport
                    .approval_identity(host)
                    .map_err(|error| OpsError::new(OpsErrorKind::Other, error.to_string()))?;
                targets.push(serde_json::json!({
                    "name": host.name,
                    "inventory": {
                        "addr": host.addr,
                        "local": host.local,
                        "peer_addr": host.peer_addr,
                        "state_root": host.state_root,
                        "slots": host.slots,
                        "gpus": host.gpus,
                        "slots_explicit": host.slots_explicit,
                        "path": host.path,
                        "strict_gpu": host.strict_gpu,
                        "tags": host.tags,
                    },
                    "transport": transport,
                }));
            }
            Ok(serde_json::json!({
                "approval_version": 1,
                "request": request,
                "config": {
                    "max_concurrent": self.config.defaults.max_concurrent,
                    "max_hosts_per_op": self.config.limits.max_hosts_per_op,
                    "max_jobs_per_manifest": self.config.limits.max_jobs_per_manifest,
                    "max_running_per_manifest": self.config.limits.max_running_per_manifest,
                    "max_tenants": self.config.limits.max_tenants,
                    "max_event_connections": self.config.limits.max_event_connections,
                    "max_watch_operations": self.config.limits.max_watch_operations,
                },
                "defaults": {
                    "user": self.config.defaults.user,
                    "max_concurrent": self.config.defaults.max_concurrent,
                    "connect_timeout_secs": self.config.defaults.connect_timeout.as_secs(),
                    "connect_timeout_nanos": self.config.defaults.connect_timeout.subsec_nanos(),
                    "handshake_timeout_secs": self.config.defaults.handshake_timeout.as_secs(),
                    "handshake_timeout_nanos": self.config.defaults.handshake_timeout.subsec_nanos(),
                    "command_timeout_secs": self.config.defaults.command_timeout.as_secs(),
                    "command_timeout_nanos": self.config.defaults.command_timeout.subsec_nanos(),
                    "sampler_ttl_secs": self.config.defaults.sampler_ttl.as_secs(),
                    "sampler_ttl_nanos": self.config.defaults.sampler_ttl.subsec_nanos(),
                    "ring_samples": self.config.defaults.ring_samples,
                    "job_retention_days": self.config.defaults.job_retention_days,
                    "env_passthrough": self.config.defaults.env_passthrough,
                    "env_passthrough_values": spacedeck::env::lift(
                        &self.config.defaults.env_passthrough,
                    ),
                    "state_root": self.config.defaults.state_root,
                },
                "hooks": {
                    "job_done": self.config.hooks.job_done,
                },
                "token_authority": self.config.token_authority.as_ref().map(|authority| {
                    serde_json::json!({
                        "locator": authority.locator,
                        "machine_id": authority.machine_id,
                        "namespace": authority.namespace,
                    })
                }),
                "targets": targets,
            }))
        }

        /// Uses the shared binding-aware gate for native plans whose effective
        /// request and target inputs must survive the confirmation round trip.
        fn make_bound_plan<R>(
            &self,
            binding: &NativePlanBinding,
            request: R,
        ) -> Result<Plan<R>, OpsError> {
            let Some(store) = &self.plans else {
                return Err(OpsError::refused(
                    "cannot create a native plan without a plan store",
                ));
            };
            let gate = binding.gate(None, true);
            let decision = spacedeck::plan::check(
                store,
                &gate,
                self.config.limits.autoconfirm_max_hosts,
                spacedeck::plan::now_secs(),
            )
            .map_err(|error| OpsError::new(OpsErrorKind::Other, error.to_string()))?;
            let spacedeck::plan::Gated::Confirm { plan, .. } = decision else {
                return Err(OpsError::new(
                    OpsErrorKind::Other,
                    "native plan gate did not return a confirmation",
                ));
            };
            Ok(Plan {
                token: plan.token,
                expires_at: plan.expires_at,
                action: binding.action.clone(),
                summary: binding.summary.clone(),
                hosts: binding.hosts.clone(),
                next_step: format!("confirm this {} in the cockpit to execute", binding.action),
                jobs: None,
                run_id: None,
                request,
            })
        }

        /// Recomputes the exact private binding before consuming a native
        /// token. A changed profile, narrowing, transfer route or inventory
        /// identity spends and refuses the token through the shared gate.
        fn consume_bound_plan(
            &self,
            token: &str,
            binding: &NativePlanBinding,
        ) -> Result<(), OpsError> {
            let Some(store) = &self.plans else {
                return Err(OpsError::refused(
                    "cannot confirm a native plan without a plan store",
                ));
            };
            let gate = binding.gate(Some(token), false);
            let decision = spacedeck::plan::check(
                store,
                &gate,
                self.config.limits.autoconfirm_max_hosts,
                spacedeck::plan::now_secs(),
            )
            .map_err(|error| OpsError::refused(error.to_string()))?;
            match decision {
                spacedeck::plan::Gated::Proceed { .. } => Ok(()),
                spacedeck::plan::Gated::Confirm { .. } => Err(OpsError::new(
                    OpsErrorKind::Other,
                    "native confirmation gate returned a new plan",
                )),
            }
        }

        fn sync_gate_argv(request: &SyncRequest, expression: &str) -> Vec<String> {
            if request.on.is_some() {
                vec![
                    request.profile.clone(),
                    "--on".to_owned(),
                    expression.to_owned(),
                ]
            } else {
                vec![request.profile.clone()]
            }
        }

        fn submit_gate_argv(request: &SubmitRequest, manifest_name: &str) -> Vec<String> {
            let mut argv = vec![manifest_name.to_owned()];
            if let Some(on) = &request.on {
                argv.extend(["--on".to_owned(), on.clone()]);
            }
            if request.drain {
                argv.push("--drain".to_owned());
            }
            argv
        }

        fn resume_gate_argv(request: &ResumeRequest, search_expression: &str) -> Vec<String> {
            let mut argv = vec![request.manifest_id.clone()];
            if let Some(run_id) = &request.run_id {
                argv.extend(["--run-id".to_owned(), run_id.clone()]);
            }
            if request.on.is_some() {
                argv.extend(["--on".to_owned(), search_expression.to_owned()]);
            }
            argv
        }

        fn planned_binding(planned: &[spacedeck::manifest::PlannedJob]) -> Vec<serde_json::Value> {
            planned
                .iter()
                .map(|job| {
                    serde_json::json!({
                        "index": job.index,
                        "axes": job.axes,
                        "slots": job.slots,
                        "require": job.require,
                        "on": job.on,
                    })
                })
                .collect()
        }

        fn submit_approval_payload(
            &self,
            request: &SubmitRequest,
            prepared: &PreparedSubmit,
        ) -> Result<serde_json::Value, OpsError> {
            let manifest_fingerprint = prepared
                .prepared
                .manifest
                .effective_fingerprint()
                .map_err(|error| OpsError::refused(error.to_string()))?;
            let source = match &request.manifest {
                ManifestInput::File(path) => serde_json::json!({
                    "kind": "file",
                    "path": path,
                }),
                ManifestInput::Text(_) => serde_json::json!({ "kind": "text" }),
            };
            self.approval_payload(
                &serde_json::json!({
                    "kind": "submit",
                    "manifest": source,
                    "manifest_fingerprint": manifest_fingerprint,
                    "run_id": request.run_id,
                    "authority_pin": prepared.authority_pin,
                    "content_identity": request.content_identity,
                    "idempotency_token": request.idempotency_token,
                    "on": request.on,
                    "effective_on": prepared.prepared.expression,
                    "drain": request.drain,
                    "planned": Self::planned_binding(&prepared.prepared.planned),
                    "jobs": prepared.jobs,
                    "submit_options": {
                        "allow_degraded": false,
                        "retention_days": self.config.defaults.job_retention_days,
                        "concurrency": self.config.defaults.max_concurrent,
                        "env_passthrough": self.config.defaults.env_passthrough,
                        "max_tenants": self.config.limits.max_tenants,
                    },
                }),
                &prepared.prepared.hosts,
            )
        }

        fn resume_approval_payload(
            &self,
            request: &ResumeRequest,
            prepared: &PreparedResume,
        ) -> Result<serde_json::Value, OpsError> {
            let manifest_fingerprint = prepared
                .found
                .manifest
                .effective_fingerprint()
                .map_err(|error| OpsError::refused(error.to_string()))?;
            let remaining = prepared
                .found
                .remaining
                .iter()
                .map(|job| job.index as u64)
                .collect::<Vec<_>>();
            self.approval_payload(
                &serde_json::json!({
                    "kind": "resume",
                    "manifest_id": request.manifest_id,
                    "run_id": request.run_id,
                    "authority_pin": prepared
                        .coordinated
                        .as_ref()
                        .map(|resume| &resume.record.authority),
                    "on": request.on,
                    "search_expression": prepared.search_expression,
                    "found_on": prepared.found.found_on,
                    "manifest_fingerprint": manifest_fingerprint,
                    "planned": Self::planned_binding(&prepared.found.planned),
                    "remaining": remaining,
                    "host_sets": prepared.found.host_sets,
                    "unread_excluded": prepared.found.unread_excluded,
                    "submit_options": {
                        "allow_degraded": false,
                        "retention_days": self.config.defaults.job_retention_days,
                        "concurrency": self.config.defaults.max_concurrent,
                        "env_passthrough": self.config.defaults.env_passthrough,
                        "max_tenants": self.config.limits.max_tenants,
                    },
                }),
                &prepared.found.hosts,
            )
        }

        fn sync_approval_payload(
            &self,
            request: &SyncRequest,
            prepared: &PreparedSync,
        ) -> Result<serde_json::Value, OpsError> {
            self.approval_payload(
                &serde_json::json!({
                    "profile": request.profile,
                    "profile_hosts": prepared.expression,
                    "on": request.on,
                    "direction": prepared.profile.direction,
                    "sources": prepared.profile.sources,
                    "to": prepared.profile.to,
                    "from": prepared.profile.from,
                    "into": prepared.profile.into,
                    "include": prepared.profile.include,
                    "exclude": prepared.profile.exclude,
                    "prune_empty_dirs": prepared.profile.prune_empty_dirs,
                    "mkpath": prepared.profile.mkpath,
                    "delete": prepared.profile.delete,
                    "verify": prepared.profile.verify,
                    "rsync_args": prepared.profile.rsync_args,
                    "hosts": prepared.names,
                    "transfers": prepared
                        .transfers
                        .iter()
                        .map(Self::transfer_binding)
                        .collect::<Vec<_>>(),
                    "max_concurrent": self.config.defaults.max_concurrent,
                }),
                &prepared.hosts,
            )
        }

        fn transfer_binding(transfer: &spacedeck::sync::Transfer) -> serde_json::Value {
            serde_json::json!({
                "host": transfer.host,
                "argv": transfer.argv,
                "destination": transfer.destination,
                "destination_is_remote": transfer.destination_is_remote,
                "mkpath": transfer.mkpath,
                "local": transfer.local.as_ref().map(|local| serde_json::json!({
                    "profile": local.profile,
                    "direction": local.direction.to_string(),
                    "sources": local.sources,
                    "delete": local.delete,
                    "parent_guarded": local.parent_guarded,
                })),
            })
        }

        fn watch_gate_argv(request: &WatchStartRequest) -> (String, Vec<String>) {
            match &request.spec {
                WatchSpec::Sync(spec) => {
                    let on = spec.on.as_deref().unwrap_or("@all").to_owned();
                    (
                        on.clone(),
                        vec![spec.profile.clone(), "--on".to_owned(), on],
                    )
                }
                WatchSpec::Gang(spec) => {
                    let mut argv = vec![spec.gang_id.clone()];
                    if let Some(run_id) = &spec.run_id {
                        argv.extend(["--run-id".to_owned(), run_id.as_str().to_owned()]);
                    }
                    argv.extend(["--on".to_owned(), spec.on.clone()]);
                    (spec.on.clone(), argv)
                }
            }
        }

        fn watch_approval_payload(
            &self,
            request: &WatchStartRequest,
            hosts: &[Host],
            sync_data: Option<&SyncWatchData>,
            snapshot: Option<&GangWatchSnapshot>,
        ) -> Result<serde_json::Value, OpsError> {
            let mut payload = serde_json::json!({
                "kind": "watch",
                "request": request,
                "hosts": hosts.iter().map(|host| host.name.clone()).collect::<Vec<_>>(),
            });
            if let Some((profile, _profile_hosts, paths, transfers)) = sync_data {
                payload["sync"] = serde_json::json!({
                    "profile": profile,
                    "paths": paths,
                    "transfers": transfers
                        .iter()
                        .map(Self::transfer_binding)
                        .collect::<Vec<_>>(),
                    "max_concurrent": self.config.defaults.max_concurrent,
                });
            }
            if let Some(snapshot) = snapshot {
                payload["snapshot"] = serde_json::to_value(snapshot)
                    .map_err(|error| OpsError::new(OpsErrorKind::Other, error.to_string()))?;
            }
            self.approval_payload(&payload, hosts)
        }

        /// Resolves the configured push profile and its local source paths.
        fn prepare_sync_watch(
            &self,
            spec: &super::SyncWatchSpec,
        ) -> Result<SyncWatchData, OpsError> {
            let profile = spacedeck::sync::lookup(&self.config.sync, &spec.profile)
                .map_err(|error| OpsError::not_found(error.to_string()))?
                .clone();
            profile
                .validate(&spec.profile)
                .map_err(|error| OpsError::refused(error.to_string()))?;
            if profile.direction != spacedeck::sync::Direction::Push {
                return Err(OpsError::refused(
                    "watch only supports configured push profiles; a pull would need a target-side watcher",
                ));
            }
            let profile_expression = profile
                .host_set(&spec.profile)
                .map_err(|error| OpsError::refused(error.to_string()))?;
            let profile_hosts = self.resolve_hosts(&profile_expression);
            let (expression, hosts) = match spec.on.as_deref() {
                None => (profile_expression, profile_hosts),
                Some(on) => {
                    let narrowed = self.resolve_hosts(on);
                    let allowed: std::collections::BTreeSet<&str> = profile_hosts
                        .iter()
                        .map(|host| host.name.as_str())
                        .collect();
                    if narrowed
                        .iter()
                        .any(|host| !allowed.contains(host.name.as_str()))
                    {
                        return Err(OpsError::refused(format!(
                            "sync host set {on:?} widens profile host set {profile_expression:?}"
                        )));
                    }
                    let selected: std::collections::BTreeSet<&str> =
                        narrowed.iter().map(|host| host.name.as_str()).collect();
                    (
                        on.to_owned(),
                        profile_hosts
                            .into_iter()
                            .filter(|host| selected.contains(host.name.as_str()))
                            .collect(),
                    )
                }
            };
            if hosts.is_empty() {
                return Err(OpsError::not_found(format!(
                    "{expression} matched no hosts"
                )));
            }
            let mut transfers = Vec::with_capacity(hosts.len());
            for host in &hosts {
                transfers.push(
                    profile
                        .transfer_for_host(&spec.profile, host, false)
                        .map_err(|error| OpsError::refused(error.to_string()))?,
                );
            }
            let paths = profile
                .sources
                .iter()
                .map(|source| std::path::PathBuf::from(expand_tilde(source)))
                .collect();
            Ok((profile, hosts, paths, transfers))
        }

        /// Converts mutable native state into the public status type.
        fn public_watch_status(operation_id: &str, state: &NativeWatchStatus) -> WatchStatus {
            let (events, dropped_events) = state.events.snapshot();
            let lease_secs = (!state.lifecycle.is_terminal()
                && !matches!(
                    state.lifecycle,
                    WatchLifecycle::Detached | WatchLifecycle::Unsupervised
                ))
            .then(|| {
                state
                    .deadline
                    .saturating_duration_since(std::time::Instant::now())
                    .as_secs()
            });
            WatchStatus {
                operation_id: operation_id.to_owned(),
                kind: state.kind,
                lifecycle: state.lifecycle,
                lease_secs,
                error: state.error.clone(),
                snapshot: state.snapshot.clone(),
                events,
                dropped_events,
            }
        }

        /// Creates the public started answer from an internal entry.
        fn public_watch_started(
            operation_id: &str,
            entry: &NativeWatch,
        ) -> Result<super::WatchStarted, OpsError> {
            let state = entry
                .status
                .lock()
                .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch state lock poisoned"))?;
            Ok(super::WatchStarted {
                operation_id: operation_id.to_owned(),
                kind: state.kind,
                lifecycle: state.lifecycle,
                summary: match state.kind {
                    WatchKind::Sync => "sync watch attached".to_owned(),
                    WatchKind::Gang => "gang watch attached".to_owned(),
                },
                snapshot: state.snapshot.clone(),
                lease_secs: WATCH_LEASE_SECS,
            })
        }

        /// Starts the worker and independent lease reaper for one entry.
        fn spawn_watch_worker(
            &self,
            request: WatchStartRequest,
            status: &Arc<std::sync::Mutex<NativeWatchStatus>>,
            cancel: tokio::sync::watch::Sender<bool>,
            hosts: Vec<Host>,
            sync_data: Option<SyncWatchData>,
            snapshot: Option<GangWatchSnapshot>,
        ) {
            let worker = NativeWatchWorker {
                request,
                sync_data,
                snapshot,
                transport: Arc::clone(&self.transport),
                contexts: Arc::clone(&self.contexts),
                hosts,
                max_concurrent: self.config.defaults.max_concurrent,
                status: Arc::clone(status),
                cancel: cancel.subscribe(),
            };
            let worker_status = Arc::clone(status);
            tokio::spawn(async move {
                let result = worker.run().await;
                finish_native_watch(&worker_status, result);
            });
            spawn_watch_reaper(status, cancel);
        }

        fn prepare_sync(&self, request: &SyncRequest) -> Result<PreparedSync, OpsError> {
            let profile = spacedeck::sync::lookup(&self.config.sync, &request.profile)
                .map_err(|error| OpsError::not_found(error.to_string()))?
                .clone();
            profile
                .validate(&request.profile)
                .map_err(|error| OpsError::refused(error.to_string()))?;
            let profile_expression = profile
                .host_set(&request.profile)
                .map_err(|error| OpsError::refused(error.to_string()))?;
            let profile_hosts = self.resolve_hosts(&profile_expression);
            let (expression, hosts) = match request.on.as_deref() {
                None => (profile_expression, profile_hosts),
                Some(on) => {
                    let narrowed = self.resolve_hosts(on);
                    let allowed: std::collections::BTreeSet<&str> = profile_hosts
                        .iter()
                        .map(|host| host.name.as_str())
                        .collect();
                    if narrowed
                        .iter()
                        .any(|host| !allowed.contains(host.name.as_str()))
                    {
                        return Err(OpsError::refused(format!(
                            "sync host set {on:?} widens profile host set {profile_expression:?}"
                        )));
                    }
                    let selected: std::collections::BTreeSet<&str> =
                        narrowed.iter().map(|host| host.name.as_str()).collect();
                    (
                        on.to_owned(),
                        profile_hosts
                            .into_iter()
                            .filter(|host| selected.contains(host.name.as_str()))
                            .collect(),
                    )
                }
            };
            if hosts.is_empty() {
                return Err(OpsError::not_found(format!(
                    "{expression} matched no hosts"
                )));
            }
            let names: Vec<String> = hosts.iter().map(|host| host.name.clone()).collect();
            let transfers = hosts
                .iter()
                .map(|host| {
                    profile
                        .transfer_for_host(&request.profile, host, false)
                        .map_err(|error| OpsError::refused(error.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let summary = profile.plan_summary(&request.profile, &transfers);
            Ok(PreparedSync {
                profile,
                expression,
                hosts,
                names,
                transfers,
                summary,
            })
        }

        fn plan_sync(
            &self,
            request: &SyncRequest,
            prepared: &PreparedSync,
        ) -> Result<Gated<SyncAnswer, SyncRequest>, OpsError> {
            let mut entry = spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "sync")
                .on(&prepared.expression)
                .hosts(prepared.names.clone())
                .argv([request.profile.clone()])
                .plan_only();
            if request.on.is_some() {
                entry = entry.argv([
                    request.profile.clone(),
                    "--on".to_owned(),
                    prepared.expression.clone(),
                ]);
            }
            self.record(&entry);
            let payload = self.sync_approval_payload(request, prepared)?;
            let mut plan = self.make_bound_plan(
                &NativePlanBinding {
                    action: "sync".to_owned(),
                    summary: prepared.summary.clone(),
                    on: prepared.expression.clone(),
                    argv: Self::sync_gate_argv(request, &prepared.expression),
                    hosts: prepared.names.clone(),
                    payload,
                },
                request.clone(),
            )?;
            // Sync plans have no job matrix, but retain the optional field as
            // an explicit empty value for adapters that inspect the DTO.
            plan.jobs = Some(Vec::new());
            Ok(Gated::Plan(plan))
        }

        async fn execute_sync(
            &self,
            request: &SyncRequest,
            prepared: PreparedSync,
        ) -> Result<Gated<SyncAnswer, SyncRequest>, OpsError> {
            if let Some(token) = request.plan_token.as_deref() {
                let payload = self.sync_approval_payload(request, &prepared)?;
                self.consume_bound_plan(
                    token,
                    &NativePlanBinding {
                        action: "sync".to_owned(),
                        summary: prepared.summary.clone(),
                        on: prepared.expression.clone(),
                        argv: Self::sync_gate_argv(request, &prepared.expression),
                        hosts: prepared.names.clone(),
                        payload,
                    },
                )?;
            }
            let outcomes = spacedeck::sync::execute_all(
                &prepared.transfers,
                &prepared.profile.verify,
                self.config.defaults.max_concurrent,
            )
            .await
            .map_err(|error| OpsError::new(OpsErrorKind::Other, error.to_string()))?;
            self.record(
                &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "sync")
                    .on(&prepared.expression)
                    .hosts(prepared.names.clone())
                    .argv([request.profile.clone()]),
            );
            let results: Vec<SyncResult> = outcomes
                .iter()
                .map(|outcome| SyncResult {
                    host: outcome.host.clone(),
                    ok: outcome.ok(),
                    exit: outcome.exit,
                    files: outcome.files_transferred(),
                    truncated: outcome.truncated,
                })
                .collect();
            // A source missing on some hosts but not all is an idle host, as
            // the CLI and the served faces count it.
            let every_absent = spacedeck::sync::every_source_absent(&outcomes);
            let failed = outcomes
                .iter()
                .filter(|outcome| outcome.fails_fan_out(every_absent))
                .count();
            let ok = outcomes.len() - failed;
            Ok(Gated::Completed(Synced {
                schema: "spacedeck/v1".to_owned(),
                ok: failed == 0,
                profile: request.profile.clone(),
                direction: prepared.profile.direction.to_string(),
                hosts: prepared.names,
                results,
                summary: SyncSummary {
                    total: outcomes.len(),
                    ok,
                    failed,
                },
            }))
        }

        fn effective_watch_request(
            &self,
            request: &WatchStartRequest,
        ) -> Result<WatchStartRequest, OpsError> {
            if request.plan_only && request.plan_token.is_some() {
                return Err(OpsError::refused(
                    "a watch plan request cannot also consume a plan token",
                ));
            }
            if request.plan_token.is_none() && !request.plan_only && request.snapshot.is_some() {
                return Err(OpsError::refused(
                    "a gang snapshot can only be used from its native confirmation plan",
                ));
            }
            let mut effective = request.clone();
            effective.plan_only = false;
            effective.plan_token = None;
            if let Some(token) = request.plan_token.as_deref() {
                let planned = self
                    .watch_plans
                    .lock()
                    .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch plan lock poisoned"))?
                    .get(token)
                    .cloned()
                    .ok_or_else(|| OpsError::refused("unknown, spent or expired watch plan"))?;
                let mut planned_effective = planned;
                planned_effective.plan_only = false;
                planned_effective.plan_token = None;
                if planned_effective != effective {
                    return Err(OpsError::refused(
                        "watch control identity or effective inputs differ from the approved plan",
                    ));
                }
            }
            Ok(effective)
        }

        async fn prepare_gang_watch(
            &self,
            spec: &super::GangWatchSpec,
            approved_snapshot: Option<&super::GangWatchSnapshot>,
        ) -> Result<
            (
                Vec<Host>,
                super::GangWatchSpec,
                super::GangWatchSnapshot,
                String,
            ),
            OpsError,
        > {
            let mut spec = spec.clone();
            let coordinated_requested =
                spec.run_id.is_some() || self.config.token_authority.is_some();
            let hosts = if coordinated_requested {
                self.exec_hosts(&spec.on).map_err(OpsError::refused)?
            } else {
                self.resolve_hosts(&spec.on)
            };
            if hosts.is_empty() {
                return Err(OpsError::not_found(format!("{} matched no hosts", spec.on)));
            }
            let client = self.job_client();
            let snapshot = if coordinated_requested {
                let authority = self.coordinated_authority()?;
                match spacedeck::ops::snapshot_gang_watch_with_authority(
                    &client,
                    authority,
                    self.inventory.hosts(),
                    &hosts,
                    &spec,
                    self.read_bounds(),
                )
                .await
                {
                    Ok(snapshot) => {
                        spec.run_id.clone_from(&snapshot.run_id);
                        snapshot
                    }
                    Err(spacedeck::ops::GangWatchError::NoCoordinatedRun { .. })
                        if spec.run_id.is_none() =>
                    {
                        if approved_snapshot.is_some_and(|snapshot| snapshot.run_id.is_some()) {
                            return Err(OpsError::refused(
                                "the coordinated gang run from the watch plan no longer exists",
                            ));
                        }
                        spacedeck::ops::snapshot_gang_watch(
                            &client,
                            &hosts,
                            &spec,
                            self.read_bounds(),
                        )
                        .await
                        .map_err(gang_watch_error)?
                    }
                    Err(error) => return Err(gang_watch_error(error)),
                }
            } else {
                spacedeck::ops::snapshot_gang_watch(&client, &hosts, &spec, self.read_bounds())
                    .await
                    .map_err(gang_watch_error)?
            };
            if snapshot.manifest_id != spec.gang_id || snapshot.members.is_empty() {
                return Err(OpsError::refused(
                    "the gang snapshot does not match the requested operation",
                ));
            }
            if approved_snapshot.is_some_and(|approved| approved != &snapshot) {
                return Err(OpsError::refused(
                    "gang membership changed after planning; create a new watch plan",
                ));
            }
            let summary = format!(
                "watch gang {:?} across {} member(s), policy {:?}",
                spec.gang_id,
                snapshot.members.len(),
                snapshot.policy
            );
            Ok((hosts, spec, snapshot, summary))
        }

        async fn prepare_watch(
            &self,
            request: &WatchStartRequest,
        ) -> Result<PreparedWatch, OpsError> {
            let plan_token = request.plan_token.clone();
            let mut effective_request = self.effective_watch_request(request)?;
            let (hosts, sync_data, snapshot, summary) = match &request.spec {
                WatchSpec::Sync(spec) => {
                    let (profile, hosts, paths, transfers) = self.prepare_sync_watch(spec)?;
                    let names: Vec<_> = hosts.iter().map(|host| host.name.clone()).collect();
                    let summary = format!(
                        "watch sync push profile {:?} across {} host(s): {}",
                        spec.profile,
                        names.len(),
                        names.join(", ")
                    );
                    (
                        hosts.clone(),
                        Some((profile, hosts, paths, transfers)),
                        None,
                        summary,
                    )
                }
                WatchSpec::Gang(spec) => {
                    let (hosts, spec, snapshot, summary) = self
                        .prepare_gang_watch(spec, request.snapshot.as_ref())
                        .await?;
                    effective_request.spec = WatchSpec::Gang(spec);
                    (hosts, None, Some(snapshot), summary)
                }
            };
            if let Some(snapshot) = snapshot.clone() {
                effective_request.snapshot = Some(snapshot);
            }
            Ok(PreparedWatch {
                request: effective_request,
                plan_token,
                hosts,
                sync_data,
                snapshot,
                summary,
            })
        }

        fn plan_watch(&self, prepared: PreparedWatch) -> Result<WatchStartAnswer, OpsError> {
            let PreparedWatch {
                request,
                sync_data,
                snapshot,
                hosts,
                summary,
                ..
            } = prepared;
            let names: Vec<String> = hosts.iter().map(|host| host.name.clone()).collect();
            let (on, argv) = Self::watch_gate_argv(&request);
            let payload = self.watch_approval_payload(
                &request,
                &hosts,
                sync_data.as_ref(),
                snapshot.as_ref(),
            )?;
            let plan = self.make_bound_plan(
                &NativePlanBinding {
                    action: "watch".to_owned(),
                    summary: summary.clone(),
                    on,
                    argv,
                    hosts: names,
                    payload,
                },
                request.clone(),
            )?;
            let mut plan = plan;
            plan.run_id = snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.run_id.as_ref())
                .map(|run_id| run_id.as_str().to_owned());
            self.watch_plans
                .lock()
                .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch plan lock poisoned"))?
                .insert(plan.token.clone(), request.clone());
            Ok(WatchStartAnswer::Planned {
                plan_token: plan.token,
                expires_at: plan.expires_at,
                summary,
                request,
            })
        }

        fn consume_watch_plan(
            &self,
            token: &str,
            request: &WatchStartRequest,
            hosts: &[Host],
            sync_data: Option<&SyncWatchData>,
            snapshot: Option<&GangWatchSnapshot>,
            summary: &str,
        ) -> Result<(), OpsError> {
            let (on, argv) = Self::watch_gate_argv(request);
            let payload = self.watch_approval_payload(request, hosts, sync_data, snapshot)?;
            let names: Vec<String> = hosts.iter().map(|host| host.name.clone()).collect();
            self.consume_bound_plan(
                token,
                &NativePlanBinding {
                    action: "watch".to_owned(),
                    summary: summary.to_owned(),
                    on,
                    argv,
                    hosts: names,
                    payload,
                },
            )
        }

        fn check_watch_capacity(
            &self,
            watches: &BTreeMap<String, NativeWatch>,
        ) -> Result<(), OpsError> {
            let active = watches
                .values()
                .filter(|entry| {
                    entry
                        .status
                        .lock()
                        .map(|state| {
                            !state.lifecycle.is_terminal()
                                && !matches!(
                                    state.lifecycle,
                                    WatchLifecycle::Detached | WatchLifecycle::Unsupervised
                                )
                        })
                        .unwrap_or(true)
                })
                .count();
            let configured_cap = self.config.limits.max_watch_operations;
            if configured_cap == 0 {
                return Err(OpsError::refused(
                    "interactive watches are disabled by limits.max_watch_operations = 0",
                ));
            }
            let cap = configured_cap.min(WATCH_ACTIVE_HARD_CAP);
            if active >= cap {
                return Err(OpsError::refused(format!(
                    "active watch limit reached ({cap})"
                )));
            }
            Ok(())
        }

        fn admit_watch(&self, prepared: PreparedWatch) -> Result<WatchStartAnswer, OpsError> {
            let PreparedWatch {
                request,
                plan_token,
                hosts,
                sync_data,
                snapshot,
                summary,
            } = prepared;
            if let Some(token) = plan_token.as_deref() {
                self.consume_watch_plan(
                    token,
                    &request,
                    &hosts,
                    sync_data.as_ref(),
                    snapshot.as_ref(),
                    &summary,
                )?;
                self.watch_plans
                    .lock()
                    .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch plan lock poisoned"))?
                    .remove(token);
            }
            let mut watches = self
                .watches
                .lock()
                .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch registry lock poisoned"))?;
            for (operation_id, entry) in watches.iter() {
                if entry.control_id == request.control_id {
                    let mut prior = entry.request.clone();
                    prior.plan_only = false;
                    prior.plan_token = None;
                    if prior == request {
                        return Self::public_watch_started(operation_id, entry)
                            .map(WatchStartAnswer::Started);
                    }
                    return Err(OpsError::refused(
                        "watch control identity is already bound to different effective inputs",
                    ));
                }
            }
            self.check_watch_capacity(&watches)?;
            let operation_id = spacedeck::job::JobId::mint().to_string();
            let (cancel, _receiver) = tokio::sync::watch::channel(false);
            let kind = request.spec.kind();
            let status = Arc::new(std::sync::Mutex::new(NativeWatchStatus {
                kind,
                lifecycle: WatchLifecycle::Starting,
                deadline: std::time::Instant::now()
                    + std::time::Duration::from_secs(WATCH_LEASE_SECS),
                error: None,
                snapshot: snapshot.clone(),
                events: WatchEventLog::default(),
            }));
            if let Ok(mut state) = status.lock() {
                state.events.push("starting", summary);
            }
            watches.insert(
                operation_id.clone(),
                NativeWatch {
                    control_id: request.control_id.clone(),
                    request: request.clone(),
                    status: Arc::clone(&status),
                    cancel: cancel.clone(),
                },
            );
            drop(watches);
            self.spawn_watch_worker(request, &status, cancel, hosts, sync_data, snapshot);
            let watches = self
                .watches
                .lock()
                .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch registry lock poisoned"))?;
            let entry = watches.get(&operation_id).ok_or_else(|| {
                OpsError::new(OpsErrorKind::Other, "watch disappeared after admission")
            })?;
            Self::public_watch_started(&operation_id, entry).map(WatchStartAnswer::Started)
        }

        /// The inventory entry for a name, refused the same way everywhere.
        fn host_named(&self, host: &str) -> Result<&Host, OpsError> {
            self.inventory.get(host).ok_or_else(|| {
                OpsError::not_found(format!("{host} is not in the inventory")).on_host(host)
            })
        }

        /// Finds the host holding a job, so a per-job read does not fan out
        /// twice. Successful placement is cached for this cockpit lifetime;
        /// misses are never cached because target state can change.
        ///
        /// The search itself is the core's, and fanned out there: this face
        /// walked the fleet one host at a time, so opening a log with one
        /// machine switched off waited for its whole `connect_timeout` first.
        async fn host_of(&self, id: &spacedeck::job::JobId) -> Result<&Host, OpsError> {
            let cached = self
                .job_hosts
                .lock()
                .map_err(|_| OpsError::new(OpsErrorKind::Other, "job host cache lock poisoned"))?
                .hosts
                .get(id)
                .cloned();
            if let Some(host_name) = cached {
                if let Some(host) = self.inventory.get(&host_name) {
                    return Ok(host);
                }
                self.job_hosts
                    .lock()
                    .map_err(|_| {
                        OpsError::new(OpsErrorKind::Other, "job host cache lock poisoned")
                    })?
                    .remove(id);
            }
            let client = self.job_client();
            match spacedeck::ops::lookup_job(&client, &self.hosts, id, self.read_bounds()).await {
                spacedeck::ops::JobLookup::Found { location, .. } => {
                    let host = location.host;
                    self.job_hosts
                        .lock()
                        .map_err(|_| {
                            OpsError::new(OpsErrorKind::Other, "job host cache lock poisoned")
                        })?
                        .insert(id.clone(), host.name.clone());
                    Ok(host)
                }
                spacedeck::ops::JobLookup::NotFound { .. } => {
                    Err(OpsError::not_found(format!("no job {id} on any host")))
                }
                spacedeck::ops::JobLookup::Unavailable { evidence } => {
                    Err(evidence.unavailable_error(&id.to_string()))
                }
            }
        }

        async fn prepare_submit(
            &self,
            request: &SubmitRequest,
        ) -> Result<PreparedSubmit, OpsError> {
            let authority = self.coordinated_authority()?;
            let authority_pin = self
                .job_client()
                .measure_run_authority_pin(Some(authority), self.inventory.hosts())
                .await
                .map_err(|error| OpsError::refused(error.to_string()))?;
            let (text, identity) = self
                .read_manifest(&request.manifest, request.content_identity.as_deref())
                .await?;
            let mut canonical = request.clone();
            canonical.content_identity = Some(identity);
            // Read, override, expand, resolve — in core. The exec
            // rails come with it: a job naming its own machine is confined
            // to it, and a `no-exec` host is refused rather than placed on.
            let prepared = spacedeck::schedule::prepare_submit(
                &text,
                request.on.as_deref(),
                None,
                &self.config.limits,
                &|expression| self.exec_hosts(expression),
            )
            .map_err(|e| e.to_string())?;
            let names: Vec<String> = prepared
                .hosts
                .iter()
                .map(|host| host.name.clone())
                .collect();
            let summary = format!(
                "submit manifest {:?}: {} job(s), placed among {} candidate host(s) ({})",
                prepared.manifest.manifest.name,
                prepared.planned.len(),
                names.len(),
                names.join(", ")
            );
            let jobs = spacedeck::manifest::preview_matrix(&prepared.manifest, &prepared.planned)
                .map_err(|error| OpsError::refused(error.to_string()))?;
            let mut summary = summary;
            spacedeck::manifest::append_command_previews(&mut summary, &jobs);
            Ok(PreparedSubmit {
                request: canonical,
                prepared,
                authority_pin,
                names,
                jobs,
                summary,
            })
        }

        fn plan_submit(
            &self,
            mut prepared: PreparedSubmit,
        ) -> Result<Gated<SubmitAnswer, SubmitRequest>, OpsError> {
            let options = self.submit_options(
                Some(prepared.request.idempotency_token.clone()),
                prepared.request.drain,
            );
            let submission =
                spacedeck::schedule::PreparedSubmission::Matrix(prepared.prepared.clone());
            let run_id = spacedeck::schedule::submission_run_id(&submission, &options)
                .map_err(|error| OpsError::refused(error.to_string()))?;
            prepared.request.run_id = Some(run_id.as_str().to_owned());
            let payload = self.submit_approval_payload(&prepared.request, &prepared)?;
            let PreparedSubmit {
                request,
                prepared,
                names,
                jobs,
                summary,
                ..
            } = prepared;
            self.record(
                &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "submit")
                    .on(&prepared.expression)
                    .hosts(names.clone())
                    .argv([prepared.manifest.manifest.name.clone()])
                    .plan_only(),
            );
            let on = prepared.expression.clone();
            let argv = Self::submit_gate_argv(&request, &prepared.manifest.manifest.name);
            let mut plan = self.make_bound_plan(
                &NativePlanBinding {
                    action: "submit".to_owned(),
                    summary,
                    on,
                    argv,
                    hosts: names,
                    payload,
                },
                request,
            )?;
            plan.run_id = plan.request.run_id.clone();
            plan.jobs = Some(jobs);
            Ok(Gated::Plan(plan))
        }

        async fn authorize_submit(
            &self,
            prepared: &PreparedSubmit,
        ) -> Result<
            (
                spacedeck::schedule::SubmitOptions,
                spacedeck::token::TokenAuthority,
            ),
            OpsError,
        > {
            let request = &prepared.request;
            let token = request.plan_token.as_deref();
            if request.run_id.is_some() && token.is_none() {
                return Err(OpsError::refused(
                    "a submit run ID is accepted only while confirming its plan",
                ));
            }
            if token.is_some() && request.run_id.is_none() {
                return Err(OpsError::refused(
                    "the coordinated run ID from the submit plan is required for confirmation",
                ));
            }
            let selected_run_id = request
                .run_id
                .as_deref()
                .map(|value| {
                    spacedeck::run::RunId::parse(value.to_owned())
                        .map_err(|error| OpsError::refused(error.to_string()))
                })
                .transpose()?;
            let authority = self.coordinated_authority()?;
            if token.is_some() {
                let current_pin = self
                    .job_client()
                    .measure_run_authority_pin(Some(authority), self.inventory.hosts())
                    .await
                    .map_err(|error| OpsError::refused(error.to_string()))?;
                if current_pin != prepared.authority_pin {
                    return Err(OpsError::refused(
                        "the coordinated-run authority changed after the submit plan; create a new plan",
                    ));
                }
            }
            let mut options =
                self.submit_options(Some(request.idempotency_token.clone()), request.drain);
            options.run_id.clone_from(&selected_run_id);
            let submission =
                spacedeck::schedule::PreparedSubmission::Matrix(prepared.prepared.clone());
            let expected_run_id = spacedeck::schedule::submission_run_id(&submission, &options)
                .map_err(|error| OpsError::refused(error.to_string()))?;
            if selected_run_id
                .as_ref()
                .is_some_and(|selected| selected != &expected_run_id)
            {
                return Err(OpsError::refused(
                    "the coordinated run ID changed after the submit plan; create a new plan",
                ));
            }
            options.run_id = Some(expected_run_id.clone());
            if let Some(token) = token {
                let mut canonical_request = request.clone();
                canonical_request.run_id = Some(expected_run_id.as_str().to_owned());
                let payload = self.submit_approval_payload(&canonical_request, prepared)?;
                let binding = NativePlanBinding {
                    action: "submit".to_owned(),
                    summary: "native submit confirmation".to_owned(),
                    on: prepared.prepared.expression.clone(),
                    argv: Self::submit_gate_argv(
                        request,
                        &prepared.prepared.manifest.manifest.name,
                    ),
                    hosts: prepared.names.clone(),
                    payload,
                };
                self.consume_bound_plan(token, &binding)?;
            }
            Ok((options, authority.clone()))
        }

        async fn execute_submit(
            &self,
            prepared: PreparedSubmit,
        ) -> Result<Gated<SubmitAnswer, SubmitRequest>, OpsError> {
            let (options, authority) = self.authorize_submit(&prepared).await?;
            let PreparedSubmit {
                prepared, names, ..
            } = prepared;
            let warnings = DrainWarnings::default();
            let warn = |message: &str| warnings.push(message);
            let recorder = self.drain_recorder(&prepared.manifest.manifest.name, &warn);
            // Placed, not drained, unless the request explicitly asks for
            // the bounded drain path. A tokened submission is claimed at the
            // pinned authority, as the CLI and the server claim it;
            // without one configured, a token is refused rather than swept
            // across whatever the inventory holds today.
            let authority = authority.clone();
            let client = JobClient::with_authority(self.transport.as_ref(), authority.clone());
            let submitted = spacedeck::schedule::submit_prepared_with_run_authority(
                &client,
                &spacedeck::schedule::PreparedSubmission::Matrix(prepared.clone()),
                &options,
                &authority,
                &self.hosts,
                &recorder,
            )
            .await
            .map_err(|e| warnings.onto_error(e.to_string().into()))?;
            self.record(
                &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "submit")
                    .on(&prepared.expression)
                    .hosts(names)
                    .argv([prepared.manifest.manifest.name.clone()]),
            );
            Ok(Gated::Completed(Self::submit_answer(
                &prepared,
                &submitted.run_id,
                submitted.outcome,
                &warnings.take(),
            )?))
        }

        /// The submit answer, with the drain's non-fatal `warnings` on its
        /// note so the status line shows them.
        fn submit_answer(
            prepared: &spacedeck::schedule::Prepared,
            run_id: &spacedeck::run::RunId,
            submitted: spacedeck::schedule::SubmittedSubmission,
            warnings: &[String],
        ) -> Result<SubmitAnswer, OpsError> {
            match submitted {
                spacedeck::schedule::SubmittedSubmission::AlreadyDone { owner } => {
                    Ok(SubmitAnswer::Already(AlreadySubmitted {
                        schema: "spacedeck/v1".to_owned(),
                        ok: true,
                        idempotent: true,
                        manifest_id: owner,
                        run_id: Some(run_id.as_str().to_owned()),
                        note: "this idempotency token was already used; nothing was submitted"
                            .to_owned(),
                    }))
                }
                spacedeck::schedule::SubmittedSubmission::Matrix(placed) => {
                    let report = placed.report;
                    let finished = report
                        .finished
                        .iter()
                        .map(|job| FinishedJob {
                            job_id: job.id.to_string(),
                            host: job.host.clone(),
                            tag: job.tag.clone(),
                            status: job.status.to_string(),
                        })
                        .collect();
                    let running = report
                        .running
                        .iter()
                        .map(|job| RunningJob {
                            job_id: job.id.to_string(),
                            host: job.host.clone(),
                            tag: job.tag.clone(),
                        })
                        .collect();
                    let unplaced = report
                        .unplaced
                        .iter()
                        .map(|(index, reason)| UnplacedJob {
                            index: *index,
                            reason: reason.clone(),
                        })
                        .collect();
                    Ok(SubmitAnswer::Placed(Submitted {
                        schema: "spacedeck/v1".to_owned(),
                        ok: report.failed() == 0 && report.unplaced.is_empty(),
                        manifest_id: prepared.manifest.manifest.name.clone(),
                        run_id: Some(run_id.as_str().to_owned()),
                        total: prepared.planned.len(),
                        finished,
                        running,
                        unplaced,
                        note: super::note_with_warnings(
                            "watch the Jobs tab for live status".to_owned(),
                            warnings,
                        ),
                    }))
                }
                spacedeck::schedule::SubmittedSubmission::Gang(_) => Err(OpsError::refused(
                    "the matrix submit adapter received a coordinated gang outcome",
                )),
            }
        }

        async fn prepare_resume(
            &self,
            request: &ResumeRequest,
        ) -> Result<PreparedResume, OpsError> {
            let authority = self.coordinated_authority()?;
            let client = self.job_client();
            let search_expression = request.on.as_deref().unwrap_or("@all");
            // The coordinated finder resolves selection from the pinned
            // authority, then applies this expression only as placement
            // narrowing while preserving the original observation set.
            let requested_run_id = request
                .run_id
                .as_deref()
                .map(|value| {
                    spacedeck::run::RunId::parse(value.to_owned())
                        .map_err(|error| OpsError::refused(error.to_string()))
                })
                .transpose()?;
            let coordinated = spacedeck::schedule::find_coordinated_resumption(
                &client,
                authority,
                self.inventory.hosts(),
                &request.manifest_id,
                requested_run_id.as_ref(),
                None,
                &self.config.limits,
                &|expression| self.exec_hosts(expression),
                self.config.defaults.max_concurrent.max(1),
                request.on.as_deref(),
            )
            .await
            .map_err(|error| resume_error(&error))?;
            let mut canonical_request = request.clone();
            canonical_request.run_id = Some(coordinated.run_id.as_str().to_owned());
            let found = coordinated.inner.clone();
            let names: Vec<String> = found.hosts.iter().map(|host| host.name.clone()).collect();
            let mut summary = format!(
                "resume manifest {:?}: {} of {} job(s) left, placed among {} candidate host(s) ({})",
                request.manifest_id,
                found.remaining.len(),
                found.planned.len(),
                names.len(),
                names.join(", ")
            );
            let jobs = spacedeck::manifest::preview_matrix(&found.manifest, &found.remaining)
                .map_err(|error| OpsError::refused(error.to_string()))?;
            spacedeck::manifest::append_command_previews(&mut summary, &jobs);
            if !found.unread_excluded.is_empty() {
                use std::fmt::Write as _;
                let _ = write!(
                    summary,
                    "; {} host(s) outside the narrowing did not answer and were not read ({}), \
                     so any point still on them was not counted",
                    found.unread_excluded.len(),
                    found.unread_excluded.join(", ")
                );
            }
            let liveness_errors = resume_liveness_errors(&found.liveness_errors);
            if !liveness_errors.is_empty() {
                use std::fmt::Write as _;
                summary.push_str("\nLiveness uncertain for retained job(s):");
                for error in &liveness_errors {
                    let _ = write!(
                        summary,
                        "\n  {} on {}: {}",
                        error.job_id, error.host, error.liveness_error
                    );
                }
            }
            Ok(PreparedResume {
                request: canonical_request,
                found,
                coordinated: Some(coordinated),
                search_expression: search_expression.to_owned(),
                names,
                jobs,
                summary,
            })
        }

        fn plan_resume(
            &self,
            prepared: PreparedResume,
        ) -> Result<Gated<ResumeAnswer, ResumeRequest>, OpsError> {
            let payload = self.resume_approval_payload(&prepared.request, &prepared)?;
            let PreparedResume {
                request,
                search_expression,
                names,
                jobs,
                summary,
                ..
            } = prepared;
            self.record(
                &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "resume")
                    .on(&search_expression)
                    .hosts(names.clone())
                    .argv([request.manifest_id.clone()])
                    .plan_only(),
            );
            let argv = Self::resume_gate_argv(&request, &search_expression);
            let mut plan = self.make_bound_plan(
                &NativePlanBinding {
                    action: "resume".to_owned(),
                    summary,
                    on: search_expression,
                    argv,
                    hosts: names,
                    payload,
                },
                request,
            )?;
            plan.jobs = Some(jobs);
            plan.run_id = plan.request.run_id.clone();
            Ok(Gated::Plan(plan))
        }

        /// The resume answer, with the drain's non-fatal `warnings` on its
        /// note so the status line shows them.
        fn resumed_answer(
            request: &ResumeRequest,
            found: spacedeck::schedule::Resumption,
            run_id: &spacedeck::run::RunId,
            report: &spacedeck::schedule::DrainReport,
            warnings: &[String],
        ) -> Resumed {
            let running = report
                .running
                .iter()
                .map(|job| RunningJob {
                    job_id: job.id.to_string(),
                    host: job.host.clone(),
                    tag: job.tag.clone(),
                })
                .collect();
            let unplaced = report
                .unplaced
                .iter()
                .map(|(index, reason)| UnplacedJob {
                    index: *index,
                    reason: reason.clone(),
                })
                .collect();
            Resumed {
                schema: "spacedeck/v1".to_owned(),
                ok: report.unplaced.is_empty(),
                manifest_id: request.manifest_id.clone(),
                run_id: Some(run_id.as_str().to_owned()),
                found_on: found.found_on,
                total: found.planned.len(),
                already_placed: found.existing.len(),
                remaining: found.remaining.len(),
                running,
                unplaced,
                note: super::note_with_warnings(
                    "what fitted now was placed; call resume again for the rest".to_owned(),
                    warnings,
                ),
                unread_excluded: found.unread_excluded,
                liveness_errors: resume_liveness_errors(&found.liveness_errors),
            }
        }

        async fn execute_resume(
            &self,
            prepared: PreparedResume,
        ) -> Result<Gated<ResumeAnswer, ResumeRequest>, OpsError> {
            let token = prepared.request.plan_token.clone();
            let payload = token
                .as_deref()
                .map(|_| self.resume_approval_payload(&prepared.request, &prepared))
                .transpose()?;
            let PreparedResume {
                request,
                found,
                coordinated,
                search_expression,
                names,
                ..
            } = prepared;
            if let (Some(token), Some(payload)) = (token.as_deref(), payload) {
                let argv = Self::resume_gate_argv(&request, &search_expression);
                self.consume_bound_plan(
                    token,
                    &NativePlanBinding {
                        action: "resume".to_owned(),
                        summary: "native resume confirmation".to_owned(),
                        on: search_expression,
                        argv,
                        hosts: names.clone(),
                        payload,
                    },
                )?;
            }
            if found.remaining.is_empty() {
                return Ok(Gated::Completed(ResumeAnswer::Preview(ResumePreview {
                    schema: "spacedeck/v1".to_owned(),
                    ok: true,
                    manifest_id: request.manifest_id.clone(),
                    run_id: request.run_id.clone(),
                    found_on: found.found_on.clone(),
                    total: found.planned.len(),
                    already_placed: found.existing.len(),
                    remaining: 0,
                    placed_now: 0,
                    unread_excluded: found.unread_excluded.clone(),
                    liveness_errors: resume_liveness_errors(&found.liveness_errors),
                })));
            }
            let coordinated = coordinated.ok_or_else(|| {
                OpsError::refused("coordinated resume selection was lost before placement")
            })?;
            let authority = self.coordinated_authority()?.clone();
            let client = self.job_client();
            let mut options = self.submit_options(None, false);
            options.run_id = Some(coordinated.run_id.clone());
            let warnings = DrainWarnings::default();
            let warn = |message: &str| warnings.push(message);
            let drained = spacedeck::schedule::resume_coordinated_manifest(
                &client,
                &coordinated,
                &options,
                &authority,
                self.inventory.hosts(),
                &self.drain_recorder(&found.manifest.manifest.name, &warn),
            )
            .await
            .map_err(|error| warnings.onto_error(coordinated_resume_ops_error(&error)))?;
            let run_id = drained.run_id;
            let report = drained.report;
            self.record(
                &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "resume")
                    .on(&found.manifest.manifest.on)
                    .hosts(names)
                    .argv([request.manifest_id.clone()]),
            );
            Ok(Gated::Completed(ResumeAnswer::Placed(
                Self::resumed_answer(&request, found, &run_id, &report, &warnings.take()),
            )))
        }
    }

    fn resume_liveness_errors(
        errors: &std::collections::BTreeMap<(String, spacedeck::job::JobId), String>,
    ) -> Vec<ResumeLivenessError> {
        errors
            .iter()
            .map(|((host, job_id), liveness_error)| ResumeLivenessError {
                host: host.clone(),
                job_id: job_id.to_string(),
                liveness_error: liveness_error.clone(),
            })
            .collect()
    }

    /// A deterministic identity for native file content.
    ///
    /// The server binds the full manifest through its private approval key.
    /// Native plans only need to detect a changed local file between the two
    /// modal steps, so a stable standard-library digest is sufficient and keeps
    /// this crate free of a native-only hashing dependency.
    fn content_identity(text: &str) -> String {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        text.hash(&mut hasher);
        format!("{:016x}", hasher.finish())
    }

    /// Expands a leading home marker for a path the local notify watcher opens.
    fn expand_tilde(path: &str) -> String {
        path.strip_prefix("~/")
            .and_then(|rest| {
                std::env::var("HOME")
                    .ok()
                    .map(|home| format!("{home}/{rest}"))
            })
            .unwrap_or_else(|| path.to_owned())
    }

    /// Whether a failed job poll or cancel could succeed if asked again.
    ///
    /// Only the transport can say; every other job-client failure is an
    /// answer from the host, which asking again does not change.
    fn cancel_error_retryable(error: &spacedeck::jobs::JobClientError) -> bool {
        matches!(
            error,
            spacedeck::jobs::JobClientError::Transport(transport) if transport.is_retryable()
        )
    }

    /// What a cancel approval says: the job, the hosts it was found on, and
    /// the hosts that could not be asked.
    ///
    /// The approval must say what it cannot see, so the person
    /// confirming does not read the plan as covering the whole fleet.
    fn cancel_plan_summary(job: &str, names: &[String], unanswered: &[String]) -> String {
        use std::fmt::Write as _;
        let mut summary = format!("cancel job {job} on {}", names.join(", "));
        if !unanswered.is_empty() {
            let _ = write!(
                summary,
                "; could not ask {} host(s) ({}), job(s) there may still be running",
                unanswered.len(),
                unanswered.join(", ")
            );
        }
        summary
    }

    /// Whether a cancel outcome means the job is definitely no longer
    /// running.
    ///
    /// The command line's rule (its row `ok` and exit code) and the server's:
    /// `Unkillable` still holds its slot, `Indeterminate` was not confirmed,
    /// and `StaleBoot`, `NoProcessGroup` and `NoSuchJob` signalled nothing.
    /// This face counted every answered target as signalled, so an
    /// `Indeterminate` cancel read as a clean one.
    const fn cancel_stopped(outcome: spacedeck::jobs::CancelOutcome) -> bool {
        matches!(
            outcome,
            spacedeck::jobs::CancelOutcome::Terminated
                | spacedeck::jobs::CancelOutcome::Killed
                | spacedeck::jobs::CancelOutcome::AlreadyGone
        )
    }

    /// What asking every target to cancel produced.
    struct CancelRun {
        /// One row per target, failures included.
        rows: Vec<CancelledJob>,
        /// Rows whose job was not seen to stop.
        not_stopped: usize,
        /// The first failure's typed error, when no target answered at all.
        nobody_answered: Option<OpsError>,
    }

    /// Cancels every target in turn and keeps every answer, with how many of
    /// them were not seen to stop.
    ///
    /// A cancel that failed on one host used to return that error and drop
    /// the rows of the jobs it had already signalled, so the person saw a
    /// failure and no record of what did stop. When no target
    /// answered at all there is no progress to keep, and the first failure's
    /// typed error — its host, whether to retry — says more than a row that
    /// only repeats it; it is returned beside the rows rather than instead of
    /// them, so the caller records the attempt before reporting it.
    async fn cancel_each(
        client: &JobClient<'_>,
        targets: &[(&Host, spacedeck::job::JobId)],
    ) -> CancelRun {
        let mut first_failure = None;
        let mut answered = 0_usize;
        let mut not_stopped = 0_usize;
        let mut rows = Vec::with_capacity(targets.len());
        for (host, id) in targets {
            let outcome = match client
                .cancel(host, id, spacedeck::launch::DEFAULT_KILL_GRACE_SECS)
                .await
            {
                Ok(outcome) => {
                    answered += 1;
                    if !cancel_stopped(outcome) {
                        not_stopped += 1;
                    }
                    format!("{outcome:?}")
                }
                Err(error) => {
                    not_stopped += 1;
                    let outcome = format!("failed: {error}");
                    first_failure.get_or_insert_with(|| OpsError::from(error));
                    outcome
                }
            };
            rows.push(CancelledJob {
                host: host.name.clone(),
                job_id: id.to_string(),
                outcome,
            });
        }
        CancelRun {
            rows,
            not_stopped,
            nobody_answered: first_failure.filter(|_| answered == 0),
        }
    }

    /// The failure for a cancel that found no job and could not ask some
    /// host, or `None` when every host answered (and "not found" is true).
    ///
    /// The job may be running on exactly the host that was down, so
    /// the sentence names the hosts rather than saying there was nothing to
    /// cancel. The kind comes from the first host's own error; it is
    /// retryable only when every host's error is, since a retry that cannot
    /// help on one of them does not answer the question. The host is named
    /// when there is exactly one, as the other faces do.
    fn unreachable_cancel_error(
        job: &str,
        unreachable: Vec<(&Host, spacedeck::jobs::JobClientError)>,
    ) -> Option<OpsError> {
        let hosts: Vec<String> = unreachable
            .iter()
            .map(|(host, _)| host.name.clone())
            .collect();
        let retryable = unreachable
            .iter()
            .all(|(_, error)| cancel_error_retryable(error));
        let (_, first) = unreachable.into_iter().next()?;
        let mut error = OpsError::transport(
            format!(
                "cancel {job}: could not ask {} host(s) ({}), so the job may still be running \
                 there: {first}",
                hosts.len(),
                hosts.join(", ")
            ),
            retryable,
        );
        if let [host] = hosts.as_slice() {
            error = error.on_host(host.clone());
        }
        Some(error)
    }

    /// A gang watch that could not take its snapshot. A read that did not
    /// finish keeps its host, kind and retry flag, as every other unanswered
    /// read does; what the fleet's records said is a refusal.
    fn gang_watch_error(error: spacedeck::ops::GangWatchError) -> OpsError {
        match error {
            spacedeck::ops::GangWatchError::Polling(source) => OpsError::from(source),
            other => OpsError::refused(other.to_string()),
        }
    }

    /// The cockpit's sentence for a resume that could not be worked out.
    ///
    /// An unreachable host is a refusal, not a gap to plan around: a
    /// matrix point still running there would otherwise be placed again
    /// beside itself. The message says so, so the person reads "nothing was
    /// started" rather than a bare transport error.
    fn resume_error(error: &spacedeck::schedule::ResumeError) -> OpsError {
        match error {
            spacedeck::schedule::ResumeError::AmbiguousRuns { name, run_ids } => {
                let candidates = run_ids
                    .iter()
                    .map(spacedeck::run::RunId::as_str)
                    .collect::<Vec<_>>()
                    .join(", ");
                return OpsError::refused(format!(
                    "ambiguous coordinated runs for {name:?}; select with `resume {name} --run-id ID`; candidate IDs: {candidates}"
                ));
            }
            spacedeck::schedule::ResumeError::UnknownRun { name, run_id } => {
                return OpsError::refused(format!(
                    "coordinated run {run_id} for manifest {name:?} does not exist; no name-only fallback was attempted"
                ));
            }
            spacedeck::schedule::ResumeError::LegacyPlacementRefused { name } => {
                return OpsError::refused(format!(
                    "manifest {name:?} has no coordinated run record; legacy state is inspection-only and cannot authorize placement"
                ));
            }
            spacedeck::schedule::ResumeError::Client(source) => {
                let mut out = OpsError::from(source.clone());
                out.message =
                    format!("resume refused before placement; nothing was started twice: {source}");
                return out;
            }
            _ => {}
        }
        let spacedeck::schedule::ResumeError::Unreachable {
            name,
            hosts,
            source,
            ..
        } = &error
        else {
            // An unreadable record's own sentence already says which directory
            // and what to do; it is not a transport failure to retry.
            return OpsError::from(error.to_string());
        };
        let mut out = OpsError::transport(
            format!(
                "resume {name:?} refused: {} host(s) could not be read ({}), so what is left to \
                 place is not known and nothing was started twice; bring them back, or leave out \
                 a host you know is gone for good with a narrowed resume (`spacedeck resume \
                 {name} --on <set>`): {source}",
                hosts.len(),
                hosts.join(", ")
            ),
            error.retryable().unwrap_or(false),
        );
        if let Some(host) = error.host() {
            out = out.on_host(host);
        }
        out
    }

    fn coordinated_resume_ops_error(
        error: &spacedeck::schedule::CoordinatedResumeError,
    ) -> OpsError {
        match error {
            spacedeck::schedule::CoordinatedResumeError::Client(source) => {
                OpsError::from(source.clone())
            }
            spacedeck::schedule::CoordinatedResumeError::Identity { .. }
            | spacedeck::schedule::CoordinatedResumeError::CapIncrease { .. } => {
                OpsError::refused(error.to_string())
            }
        }
    }

    /// A listing no host answered, as the failure it is.
    ///
    /// The same rule and sentence as `GET /api/v1/jobs` and the CLI: one host
    /// answering with nothing is an answer, every host silent is not, and an
    /// empty table under it would read as "nothing is running".
    fn unanswered_listing(what: &str, hosts: usize, unreachable: usize) -> Option<OpsError> {
        (hosts > 0 && unreachable >= hosts).then(|| {
            OpsError::transport(
                format!(
                    "no host answered the {what} listing: {unreachable} of {hosts} host(s) \
                     could not be asked, so an empty list here says nothing about what is running"
                ),
                true,
            )
        })
    }

    impl FleetOps for NativeOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<spacedeck::telemetry::HostSample>, OpsError>> {
            Box::pin(async move {
                // Telemetry and the measured job capability share this
                // session's context cache, so a refresh does not probe a host
                // twice and an uncertain capability cannot remove its row.
                let client = self.job_client();
                Ok(spacedeck::ops::fleet_samples(
                    &client,
                    &self.sampler,
                    &self.hosts,
                    self.read_concurrency(),
                    self.config.defaults.telemetry_timeout,
                )
                .await)
            })
        }

        fn trends(&self) -> OpsFuture<'_, Result<Trends, OpsError>> {
            Box::pin(async move {
                let Some(ring) = self.ring.clone() else {
                    return Ok(BTreeMap::new());
                };
                let hosts = self.hosts.clone();
                self.run_blocking(move || {
                    hosts
                        .iter()
                        .map(|host| {
                            let points = ring.read(&host.name);
                            (
                                host.name.clone(),
                                spacedeck::ring::series(
                                    &points,
                                    spacedeck::ring::TREND_POINTS,
                                    spacedeck::ring::Point::activity,
                                ),
                            )
                        })
                        .collect()
                })
                .await
                .map_err(OpsError::from)
            })
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            Box::pin(async move {
                self.jobs_with_diagnostics(all)
                    .await
                    .map(|listing| listing.listing)
            })
        }

        fn jobs_with_diagnostics(&self, all: bool) -> OpsFuture<'_, Result<JobListing, OpsError>> {
            Box::pin(async move {
                let client = self.job_client();
                let scope = if all {
                    spacedeck::launch::PollScope::All
                } else {
                    spacedeck::launch::PollScope::Active
                };
                // The core listing, like every other face. What this
                // loses along with the duplication: a `meta.json` read per job,
                // which cost one round trip each for a label the poll line
                // already carries — sixteen jobs on a loopback host took 1.10 s
                // against a 0.15 s baseline. An unreachable host still
                // contributes nothing rather than failing the whole view, and
                // is still counted, so the gap is announced rather than hidden.
                let listing = spacedeck::listing::list_jobs_within(
                    &client,
                    &self.hosts,
                    scope,
                    self.read_concurrency(),
                    spacedeck::listing::Retention::Days(self.config.defaults.job_retention_days),
                    self.config.token_authority.as_ref(),
                    self.inventory.hosts(),
                    self.config.defaults.telemetry_timeout,
                )
                .await;
                if let Some(error) =
                    unanswered_listing("jobs", self.hosts.len(), listing.unreachable)
                {
                    return Err(error);
                }
                self.job_hosts
                    .lock()
                    .map_err(|_| {
                        OpsError::new(OpsErrorKind::Other, "job host cache lock poisoned")
                    })?
                    .extend(
                        listing
                            .rows
                            .iter()
                            .map(|row| (row.job_id.clone(), row.host.clone())),
                    );
                let rows = listing
                    .rows
                    .into_iter()
                    .map(|row| JobRow {
                        id: row.job_id.to_string(),
                        run_id: row.run_id.map(|run_id| run_id.to_string()),
                        host: row.host,
                        tag: row.tag,
                        manifest: row.manifest_id,
                        gang: row.gang_id,
                        status: row.status,
                        liveness_error: row.liveness_error,
                    })
                    .collect();
                Ok(JobListing {
                    listing: Listing {
                        rows,
                        unreachable: listing.unreachable,
                    },
                    retention_warnings: listing.prune_failed,
                })
            })
        }

        fn logs<'a>(
            &'a self,
            job: &'a str,
            offset: u64,
            stderr: bool,
        ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
            Box::pin(async move {
                let id = spacedeck::job::JobId::parse(job).map_err(|e| e.to_string())?;
                let client = self.job_client();
                let host = self.host_of(&id).await?;
                let read = client.log(host, &id, stderr, offset, 64 * 1024);
                let slice =
                    spacedeck::transport::within(&host.name, self.read_bounds().deadline, read)
                        .await?;
                Ok(LogChunk {
                    text: slice.text().into_owned(),
                    next_offset: slice.next_offset,
                    generation: slice.generation,
                })
            })
        }

        fn note(&self, verb: &str) {
            let Some(counter) = &self.usage else {
                return;
            };
            // First time this session, or not at all. See `counted`.
            if let Ok(mut seen) = self.counted.lock()
                && !seen.insert(verb.to_owned())
            {
                return;
            }
            let _ = counter.note(spacedeck::audit::Face::Tui, verb);
        }

        fn ssh_target(&self, host: &str) -> Option<String> {
            let entry = self.inventory.get(host)?;
            // The same function the `shell` verb calls, so the two cannot
            // drift. Everything subtle about it — why the user is resolved
            // here rather than left to OpenSSH, why the alias is passed rather
            // than the hostname — is documented on `SshTransport::shell_argv`.
            if entry.local {
                return None;
            }
            let argv = self.transport.ssh().shell_argv(entry);
            argv.into_iter().nth(1)
        }

        fn foreground_command(
            &self,
            host: &str,
            argv: &[String],
        ) -> Result<std::process::Command, String> {
            let entry = self
                .inventory
                .get(host)
                .ok_or_else(|| format!("unknown host {host}"))?;
            if entry.local {
                self.transport
                    .local_command(entry, argv)
                    .map_err(|error| error.to_string())
            } else {
                let executable = argv
                    .first()
                    .ok_or_else(|| "cannot start an empty foreground command".to_owned())?;
                let mut command = std::process::Command::new(executable);
                command.args(&argv[1..]);
                Ok(command)
            }
        }

        fn sync_profiles(&self) -> Vec<SyncRow> {
            self.config
                .sync
                .iter()
                .map(|(name, profile)| SyncRow {
                    name: name.clone(),
                    direction: profile.direction.to_string(),
                    host_set: profile.host_set(name).unwrap_or_else(|_| "?".to_owned()),
                })
                .collect()
        }

        fn run<'a>(
            &'a self,
            host_set: &'a str,
            command: &'a [String],
            cwd: Option<&'a str>,
            env: &'a [String],
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            Box::pin(async move {
                let (hosts, script) = self.prepare_run(host_set, command, cwd, env)?;
                let results = spacedeck::exec::run(
                    self.transport.as_ref(),
                    &hosts,
                    &script,
                    &spacedeck::WireCommand::default(),
                    &self.run_options(),
                )
                .await?;
                // Every field a replay needs, which this face used to omit:
                // a cockpit run replayed from `history` ran in the wrong
                // directory and without its credentials.
                let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
                self.record(&spacedeck::audit::AuditEntry::for_run(
                    spacedeck::audit::RunRecord {
                        face: spacedeck::audit::Face::Tui,
                        on: host_set,
                        hosts: &names,
                        argv: command,
                        cwd,
                        env,
                        script: None,
                        replay_of: None,
                    },
                ));
                Ok(RunAnswer::Rows(
                    spacedeck::contract::fold_results(&results)
                        .iter()
                        .map(|fold| RunRow {
                            hosts: fold.label(),
                            exit: fold.exit,
                            output: fold.output.clone(),
                        })
                        .collect(),
                ))
            })
        }

        fn run_live(
            &self,
            host_set: &str,
            command: &[String],
            cwd: Option<&str>,
            env: &[String],
        ) -> Result<Option<super::LiveRun>, String> {
            let (hosts, script) = self.prepare_run(host_set, command, cwd, env)?;
            let (tx, rx) = std::sync::mpsc::channel();
            let (events, mut incoming) = tokio::sync::mpsc::channel(256);
            let transport = Arc::clone(&self.transport);
            let options = self.run_options();
            let audit = self.audit.clone();
            let on = host_set.to_owned();
            let argv = command.to_vec();
            let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
            let cwd = cwd.map(str::to_owned);
            let env = env.to_vec();
            // The run itself, on the runtime; the events cross to the event
            // loop's channel as they come, and the trail is written when the
            // run ends, as the one-shot path writes it.
            tokio::spawn(async move {
                let forward = async {
                    while let Some(event) = incoming.recv().await {
                        if tx.send(event).is_err() {
                            break;
                        }
                    }
                };
                let wire = spacedeck::WireCommand::default();
                let run = spacedeck::exec::run_streamed(
                    transport.as_ref(),
                    &hosts,
                    &script,
                    &wire,
                    &options,
                    events,
                );
                let ((), _finished) = tokio::join!(forward, run);
                if let Some(log) = audit {
                    let _ = log.append(&spacedeck::audit::AuditEntry::for_run(
                        spacedeck::audit::RunRecord {
                            face: spacedeck::audit::Face::Tui,
                            on: &on,
                            hosts: &names,
                            argv: &argv,
                            cwd: cwd.as_deref(),
                            env: &env,
                            script: None,
                            replay_of: None,
                        },
                    ));
                }
            });
            Ok(Some(rx))
        }

        fn cancel<'a>(
            &'a self,
            request: &'a CancelRequest,
        ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
            Box::pin(async move {
                // The selector rule is core's, so the cockpit finds the
                // same job the command line would.
                let selector = spacedeck::jobs::CancelSelector::from_parts(
                    Some(&request.job),
                    None,
                    None,
                    false,
                )
                .map_err(|e| e.to_string())?;
                let client = self.job_client();
                let resolution = spacedeck::jobs::resolve_cancel(
                    &client,
                    &self.hosts,
                    &selector,
                    self.read_bounds(),
                )
                .await;
                let unanswered = resolution.unreachable_hosts();
                let spacedeck::jobs::CancelResolution {
                    targets,
                    unreachable,
                } = resolution;
                // No target *and* a host that did not answer is
                // "could not ask", never "nothing to cancel" — the job may be
                // running on exactly the host that was down.
                if targets.is_empty() {
                    return Err(unreachable_cancel_error(&request.job, unreachable)
                        .unwrap_or_else(|| {
                            OpsError::not_found(format!("no job {} on any host", request.job))
                        }));
                }
                let unreachable: Vec<CancelUnreachable> = unreachable
                    .into_iter()
                    .map(|(host, error)| CancelUnreachable {
                        host: host.name.clone(),
                        retryable: cancel_error_retryable(&error),
                        error: error.to_string(),
                    })
                    .collect();
                let mut names: Vec<String> =
                    targets.iter().map(|(host, _)| host.name.clone()).collect();
                names.dedup();
                let summary = cancel_plan_summary(&request.job, &names, &unanswered);
                if request.plan_only {
                    if request.plan_token.is_some() {
                        return Err(OpsError::refused(
                            "a cancel plan request cannot also consume a plan token",
                        ));
                    }
                    return Ok(Gated::Plan(self.make_plan(
                        "job_cancel",
                        summary,
                        names,
                        request.clone(),
                    )?));
                }
                if let Some(token) = request.plan_token.as_deref() {
                    self.consume_plan(token, "job_cancel")?;
                }
                let run = cancel_each(&client, &targets).await;
                // Recorded before any failure is reported: a cancel whose every
                // target failed may still have delivered SIGTERM, and returning
                // first left no trail of an attempt that did something. The
                // hosts it could not ask are named too, as the command line
                // records its whole host set.
                let audited: std::collections::BTreeSet<&String> =
                    names.iter().chain(unanswered.iter()).collect();
                self.record(
                    &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "cancel")
                        .on(names.join(","))
                        .hosts(audited)
                        .argv([request.job.clone()]),
                );
                if let Some(error) = run.nobody_answered {
                    return Err(error);
                }
                let ok = run.not_stopped == 0 && unreachable.is_empty();
                Ok(Gated::Completed(Cancelled {
                    schema: "spacedeck/v1".to_owned(),
                    ok,
                    summary: CancelSummary {
                        total: run.rows.len(),
                        not_stopped: run.not_stopped,
                    },
                    cancelled: run.rows,
                    unreachable,
                }))
            })
        }

        fn free_slots(
            &self,
        ) -> OpsFuture<'_, Result<std::collections::BTreeMap<String, CapacityRow>, OpsError>>
        {
            Box::pin(async move {
                let client = self.job_client();
                // Leases, which is what capacity means. This pane used
                // to count the non-terminal jobs a poll returned instead, and
                // that is a different question: a slot another operator is
                // holding showed here as free.
                let capacity =
                    spacedeck::ops::capacity(&client, &self.hosts, self.read_concurrency()).await;
                Ok(capacity
                    .iter()
                    .map(|host| {
                        let (free, capacity_policy) =
                            host.occupancy.as_ref().map_or((0, None), |occupancy| {
                                (occupancy.free(), occupancy.capacity_policy.clone())
                            });
                        (
                            host.host.clone(),
                            CapacityRow {
                                free,
                                capacity_policy,
                            },
                        )
                    })
                    .collect())
            })
        }

        fn ping<'a>(&'a self, host: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let entry = self.host_named(host)?;
                // The same bound every other face applies: a host
                // that opens a session and never answers `true` must not hang
                // the cockpit.
                let pong = spacedeck::ops::ping_with_timeout(
                    self.transport.as_ref(),
                    entry,
                    self.config.defaults.connect_timeout,
                )
                .await?;
                Ok(format!("{host}: answered in {} ms", pong.elapsed_ms))
            })
        }

        fn host_detail<'a>(
            &'a self,
            host: &'a str,
        ) -> OpsFuture<'a, Result<Vec<(String, String)>, OpsError>> {
            Box::pin(async move {
                let Some(entry) = self.inventory.get(host) else {
                    return Err(
                        OpsError::not_found(format!("{host} is not in the inventory"))
                            .on_host(host),
                    );
                };
                let mut facts = vec![
                    ("addr".to_owned(), entry.addr.clone()),
                    ("tags".to_owned(), entry.tags.join(", ")),
                    ("slots".to_owned(), entry.slots.to_string()),
                    ("gpus (declared)".to_owned(), entry.gpus.to_string()),
                ];
                // A probe rather than a re-read of the configuration: the point
                // of this pane is the difference between the two.
                match spacedeck::capability::probe(self.transport.as_ref(), entry).await {
                    Ok(caps) => {
                        facts.push(("jobs".to_owned(), format!("{:?}", caps.job_support())));
                        facts.push(("uname".to_owned(), caps.uname.clone()));
                        facts.push(("hostname".to_owned(), caps.hostname.clone()));
                        facts.push(("nproc".to_owned(), caps.nproc.to_string()));
                        facts.push((
                            "gpus (measured)".to_owned(),
                            caps.gpu_count
                                .map_or_else(|| "-".to_owned(), |n| n.to_string()),
                        ));
                        facts.push(("path".to_owned(), caps.path.clone()));
                        let missing: Vec<&str> = ["rsync", "curl", "git", "sudo", "chezmoi"]
                            .into_iter()
                            .filter(|tool| caps.lacks(tool))
                            .collect();
                        if !missing.is_empty() {
                            facts.push(("missing".to_owned(), missing.join(", ")));
                        }
                        for (index, warning) in caps.warnings().into_iter().enumerate() {
                            facts.push((format!("warning {}", index + 1), warning));
                        }
                    }
                    // Unreachable is a fact about the host, not a failure of
                    // this pane: the row exists, and saying so beats an error
                    // where a detail view should be.
                    Err(error) => facts.push(("probe".to_owned(), error.to_string())),
                }
                // Who is on the card, from the sweep this cockpit is already
                // running: the question before asking for a machine's GPUs is
                // whether somebody else is on it.
                let sampled = self
                    .sampler
                    .sample(self.transport.as_ref(), std::slice::from_ref(entry), 1)
                    .await;
                if let Some(sample) = sampled.first() {
                    facts.extend(super::gpu_process_rows(sample));
                }
                Ok(facts)
            })
        }

        fn job_detail<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<JobDetail, OpsError>> {
            Box::pin(async move {
                let id = spacedeck::job::JobId::parse(job).map_err(|e| e.to_string())?;
                let host = self.host_of(&id).await?;
                let client = self.job_client();
                // One deadline over the three reads, as the served
                // status does.
                let reads = async {
                    let meta = client.meta(host, &id).await?;
                    let report = client.poll(host, std::slice::from_ref(&id)).await?;
                    // The supervisor's own record, which is where
                    // `result_line` lives — the ecosystem's result convention,
                    // and until now reachable only through `job --json`.
                    let outcome = client.outcome(host, &id).await.unwrap_or_default();
                    Ok::<_, spacedeck::jobs::JobClientError>((meta, report, outcome))
                };
                let (meta, report, outcome) =
                    spacedeck::transport::within(&host.name, self.read_bounds().deadline, reads)
                        .await?;
                let observation = report.jobs.iter().find(|j| j.id == id);
                let status = observation.map(|j| j.reconcile(&report.boot_id));
                let liveness_error = observation.and_then(|j| j.liveness_error.clone());
                // Historical context belongs to this native application's
                // selected ring. Keep the filesystem read behind the same
                // bounded admission as sampler writes; a diagnostic read
                // cannot stall the async worker or rewrite job state.
                let ring = self.ring.clone();
                let host_name = host.name.clone();
                let started_at = outcome.started_at.clone();
                let ended_at = outcome.ended_at.clone();
                let now_ms = spacedeck::ring::now_unix_ms();
                let telemetry_context = self
                    .run_blocking(move || {
                        spacedeck::job_diagnostics::from_ring(
                            ring.as_ref(),
                            &host_name,
                            started_at.as_deref(),
                            ended_at.as_deref(),
                            now_ms,
                            "native",
                        )
                    })
                    .await
                    .unwrap_or_else(|error| {
                        spacedeck::job_diagnostics::TelemetryContext::unavailable("native", error)
                    });
                let mut extra: Vec<(String, String)> = vec![
                    ("owner".to_owned(), meta.owner.clone()),
                    ("submitted".to_owned(), meta.submitted_at.clone()),
                ];
                if let Some(started) = &outcome.started_at {
                    extra.push(("started".to_owned(), started.clone()));
                }
                if let Some(ended) = &outcome.ended_at {
                    extra.push(("ended".to_owned(), ended.clone()));
                }
                if let Some(rank) = meta.rank {
                    extra.push(("rank".to_owned(), rank.to_string()));
                }
                extra.extend(meta.axes.iter().map(|(k, v)| (k.clone(), v.clone())));
                Ok(JobDetail {
                    id: job.to_owned(),
                    run_id: meta.run_id.as_ref().map(ToString::to_string),
                    host: host.name.clone(),
                    status: status
                        .as_ref()
                        .map_or_else(|| "unknown".to_owned(), ToString::to_string),
                    liveness_error,
                    tag: meta.tag.clone(),
                    manifest: meta.manifest_id.clone(),
                    gang: meta.gang_id.clone(),
                    exit: match status {
                        Some(spacedeck::job::JobStatus::Exited(code)) => Some(code),
                        _ => None,
                    },
                    result_line: outcome.result_line.clone(),
                    // The argv is not in `meta.json`: the payload is delivered
                    // base64-encoded and the record keeps identity rather than
                    // the script. Saying nothing beats reconstructing it.
                    argv: Vec::new(),
                    extra,
                    events: outcome.events.events.clone(),
                    events_skipped: outcome.events.skipped,
                    telemetry_context: Some(telemetry_context),
                    stderr_tail: outcome.stderr_tail.clone(),
                    stderr_tail_truncated: outcome.stderr_tail_truncated,
                })
            })
        }

        fn sessions(&self) -> OpsFuture<'_, Result<Listing<SessionRow>, OpsError>> {
            Box::pin(async move {
                let client = self.job_client();
                // The sweep is the core's; the rows are this view's. A host
                // that cannot be reached contributes nothing and is counted,
                // which is the same everywhere because it happens once.
                let sweep = spacedeck::ops::sessions(
                    &client,
                    &self.hosts,
                    self.read_concurrency(),
                    self.config.defaults.telemetry_timeout,
                )
                .await;
                if let Some(error) =
                    unanswered_listing("sessions", self.hosts.len(), sweep.unreachable)
                {
                    return Err(error);
                }
                Ok(Listing {
                    rows: sweep
                        .sightings
                        .iter()
                        .map(|sighting| SessionRow {
                            host: sighting.host.clone(),
                            name: sighting.session.name.clone(),
                            backend: sighting.session.backend.as_str().to_owned(),
                            exited: sighting.session.exited,
                        })
                        .collect(),
                    unreachable: sweep.unreachable,
                })
            })
        }

        fn peek<'a>(
            &'a self,
            host: &'a str,
            session: &'a str,
        ) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let entry = self.host_named(host)?;
                let client = self.job_client();
                // The multiplexer is resolved by listing, as the other two
                // faces have always resolved it. This one asked zellij for
                // every session, so a tmux session listed one pane away could
                // not be read from the pane that listed it.
                let peek = spacedeck::ops::peek_session(
                    &client,
                    entry,
                    session,
                    None,
                    spacedeck::ops::DEFAULT_PEEK_LINES,
                    self.config.defaults.telemetry_timeout,
                )
                .await?;
                Ok(peek.text)
            })
        }

        fn peek_for_backend<'a>(
            &'a self,
            host: &'a str,
            session: &'a str,
            backend: spacedeck::session::Backend,
        ) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let entry = self.host_named(host)?;
                let client = self.job_client();
                let peek = spacedeck::ops::peek_session(
                    &client,
                    entry,
                    session,
                    Some(backend),
                    spacedeck::ops::DEFAULT_PEEK_LINES,
                    self.config.defaults.telemetry_timeout,
                )
                .await?;
                Ok(peek.text)
            })
        }

        fn attach_argv(&self, host: &str, session: &str, backend: &str) -> Option<Vec<String>> {
            // Refused rather than defaulted: guessing zellij for every row is
            // exactly how a tmux session came to be attached with the wrong
            // client.
            let backend = spacedeck::session::Backend::parse(backend)?;
            spacedeck::session::check_attach_name(backend, session).ok()?;
            let entry = self.inventory.get(host)?;
            if entry.local {
                return Some(match backend {
                    spacedeck::session::Backend::Tmux => {
                        vec![
                            "tmux".to_owned(),
                            "attach".to_owned(),
                            "-t".to_owned(),
                            session.to_owned(),
                        ]
                    }
                    spacedeck::session::Backend::Zellij => {
                        vec!["zellij".to_owned(), "attach".to_owned(), session.to_owned()]
                    }
                });
            }
            let resolved = self.transport.ssh().resolve(entry);
            let local = std::env::var("USER").unwrap_or_default();
            // The user spacedeck itself would connect as, stated only when
            // `ssh` would not arrive at the same one — otherwise the printed
            // line logs in as whoever runs it, whose $HOME holds none of the
            // sessions just listed.
            let user = (resolved.user != local).then(|| resolved.user.clone());
            spacedeck::session::attach_command(backend, &entry.addr, session, user.as_deref()).ok()
        }

        fn attach_argv_async<'a>(
            &'a self,
            host: &'a str,
            session: &'a str,
            backend: &'a str,
        ) -> OpsFuture<'a, Result<Option<Vec<String>>, OpsError>> {
            let Some(entry) = self.inventory.get(host).cloned() else {
                return Box::pin(async move {
                    Err(OpsError::not_found(format!(
                        "{host} is not in the inventory"
                    )))
                });
            };
            let Some(backend) = spacedeck::session::Backend::parse(backend) else {
                return Box::pin(async { Ok(None) });
            };
            if entry.local {
                let transport = Arc::clone(&self.transport);
                let session = session.to_owned();
                return Box::pin(async move {
                    spacedeck::session::local_attach_argv(
                        transport.as_ref(),
                        &entry,
                        backend,
                        &session,
                    )
                    .await
                    .map(Some)
                    .map_err(|error| OpsError::refused(error.to_string()).on_host(&entry.name))
                });
            }
            Box::pin(async move { Ok(self.attach_argv(host, session, &backend.to_string())) })
        }

        fn history(&self) -> OpsFuture<'_, Result<Counted<HistoryRow>, OpsError>> {
            Box::pin(async move {
                let Some(log) = self.audit.clone() else {
                    return Ok(Counted::default());
                };
                let actor = spacedeck::audit::current_actor();
                let read = self
                    .run_blocking(move || {
                        log.read_counted(200, &|entry| {
                            !entry.plan_only && (actor.is_empty() || entry.actor == actor)
                        })
                    })
                    .await
                    .map_err(OpsError::from)?
                    .map_err(|error| error.to_string())?;
                Ok(Counted {
                    rows: read
                        .entries
                        .into_iter()
                        .map(|entry| HistoryRow {
                            at: entry.at,
                            action: entry.action,
                            on: entry.on.unwrap_or_default(),
                            argv: entry.argv,
                            plan_only: entry.plan_only,
                        })
                        .collect(),
                    skipped: read.skipped,
                })
            })
        }

        fn manifests(&self) -> Vec<String> {
            let mut out = Vec::new();
            for dir in &self.config.tui.manifest_dirs {
                if out.len() >= MAX_MANIFEST_FILES {
                    break;
                }
                let expanded = if let Some(rest) = dir.strip_prefix("~/") {
                    std::env::var("HOME")
                        .map_or_else(|_| dir.clone(), |home| format!("{home}/{rest}"))
                } else {
                    dir.clone()
                };
                let Ok(entries) = std::fs::read_dir(&expanded) else {
                    continue;
                };
                for entry in entries {
                    if out.len() >= MAX_MANIFEST_FILES {
                        break;
                    }
                    let Ok(entry) = entry else {
                        continue;
                    };
                    let path = entry.path();
                    if path.extension().is_some_and(|e| e == "toml") {
                        out.push(path.display().to_string());
                    }
                }
            }
            out.sort();
            out
        }

        fn sync<'a>(
            &'a self,
            request: &'a SyncRequest,
        ) -> OpsFuture<'a, Result<Gated<SyncAnswer, SyncRequest>, OpsError>> {
            Box::pin(async move {
                if request.plan_only && request.plan_token.is_some() {
                    return Err(OpsError::refused(
                        "a sync plan request cannot also consume a plan token",
                    ));
                }
                let prepared = self.prepare_sync(request)?;
                if request.plan_only {
                    return self.plan_sync(request, &prepared);
                }
                self.execute_sync(request, prepared).await
            })
        }

        fn watch_start<'a>(
            &'a self,
            request: &'a WatchStartRequest,
        ) -> OpsFuture<'a, Result<WatchStartAnswer, OpsError>> {
            Box::pin(async move {
                let prepared = self.prepare_watch(request).await?;
                if request.plan_only {
                    self.plan_watch(prepared)
                } else {
                    self.admit_watch(prepared)
                }
            })
        }

        fn watch_heartbeat<'a>(
            &'a self,
            request: &'a WatchControlRequest,
        ) -> OpsFuture<'a, Result<WatchHeartbeat, OpsError>> {
            Box::pin(async move {
                let watches = self.watches.lock().map_err(|_| {
                    OpsError::new(OpsErrorKind::Other, "watch registry lock poisoned")
                })?;
                let entry = watches.get(&request.operation_id).ok_or_else(|| {
                    OpsError::not_found(format!("watch {} does not exist", request.operation_id))
                })?;
                if entry.control_id != request.control_id {
                    return Err(OpsError::refused(
                        "watch control identity does not own this operation",
                    ));
                }
                let mut state = entry
                    .status
                    .lock()
                    .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch state lock poisoned"))?;
                if state.lifecycle.is_terminal()
                    || matches!(
                        state.lifecycle,
                        WatchLifecycle::Detached | WatchLifecycle::Unsupervised
                    )
                {
                    return Err(OpsError::refused(
                        "watch lease is no longer active and cannot be revived",
                    ));
                }
                if std::time::Instant::now() >= state.deadline {
                    state.lifecycle = match state.kind {
                        WatchKind::Gang => WatchLifecycle::Unsupervised,
                        WatchKind::Sync => WatchLifecycle::Expired,
                    };
                    state.events.push("lease_expired", "watch lease expired");
                    let _ = entry.cancel.send(true);
                    return Err(OpsError::refused("watch lease expired; start a new watch"));
                }
                state.deadline =
                    std::time::Instant::now() + std::time::Duration::from_secs(WATCH_LEASE_SECS);
                Ok(WatchHeartbeat {
                    operation_id: request.operation_id.clone(),
                    lifecycle: state.lifecycle,
                    lease_secs: WATCH_LEASE_SECS,
                })
            })
        }

        fn watch_status<'a>(
            &'a self,
            request: &'a WatchControlRequest,
        ) -> OpsFuture<'a, Result<WatchStatus, OpsError>> {
            Box::pin(async move {
                let watches = self.watches.lock().map_err(|_| {
                    OpsError::new(OpsErrorKind::Other, "watch registry lock poisoned")
                })?;
                let entry = watches.get(&request.operation_id).ok_or_else(|| {
                    OpsError::not_found(format!("watch {} does not exist", request.operation_id))
                })?;
                if entry.control_id != request.control_id {
                    return Err(OpsError::refused(
                        "watch control identity does not own this operation",
                    ));
                }
                let state = entry
                    .status
                    .lock()
                    .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch state lock poisoned"))?;
                Ok(Self::public_watch_status(&request.operation_id, &state))
            })
        }

        fn watch_stop<'a>(
            &'a self,
            request: &'a WatchControlRequest,
        ) -> OpsFuture<'a, Result<WatchStopped, OpsError>> {
            Box::pin(async move {
                let watches = self.watches.lock().map_err(|_| {
                    OpsError::new(OpsErrorKind::Other, "watch registry lock poisoned")
                })?;
                let entry = watches.get(&request.operation_id).ok_or_else(|| {
                    OpsError::not_found(format!("watch {} does not exist", request.operation_id))
                })?;
                if entry.control_id != request.control_id {
                    return Err(OpsError::refused(
                        "watch control identity does not own this operation",
                    ));
                }
                let mut state = entry
                    .status
                    .lock()
                    .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch state lock poisoned"))?;
                if state.lifecycle.is_terminal() {
                    return Ok(WatchStopped {
                        operation_id: request.operation_id.clone(),
                        lifecycle: state.lifecycle,
                        detached: false,
                        summary: "watch already ended".to_owned(),
                    });
                }
                let summary = match state.kind {
                    WatchKind::Gang => {
                        "watch stopped; gang supervision detached and ranks remain running"
                    }
                    WatchKind::Sync => "watch stopped; sync watcher detached",
                };
                state.lifecycle = WatchLifecycle::Detached;
                state.events.push("detached", summary);
                let _ = entry.cancel.send(true);
                Ok(WatchStopped {
                    operation_id: request.operation_id.clone(),
                    lifecycle: WatchLifecycle::Detached,
                    detached: true,
                    summary: match state.kind {
                        WatchKind::Gang => "watch detached; workload remains running".to_owned(),
                        WatchKind::Sync => {
                            "watch detached; sync watcher remains available".to_owned()
                        }
                    },
                })
            })
        }

        fn reads_inventory(&self) -> bool {
            true
        }

        fn config_hosts(&self) -> Vec<ConfigHostRow> {
            self.hosts
                .iter()
                .map(|host| ConfigHostRow {
                    name: host.name.clone(),
                    addr: host.addr.clone(),
                    tags: host.tags.clone(),
                    gpus: host.gpus,
                    slots: host.slots,
                    no_exec: host.is_no_exec(),
                    probe: None,
                })
                .collect()
        }

        fn config_sets(&self) -> Vec<SetRow> {
            let mut out: Vec<SetRow> = self
                .config
                .groups
                .keys()
                .map(|name| SetRow {
                    name: format!("@{name}"),
                    kind: "group".to_owned(),
                    members: self
                        .resolve_hosts(&format!("@{name}"))
                        .iter()
                        .map(|h| h.name.clone())
                        .collect(),
                })
                .collect();
            let mut tags: Vec<String> = self
                .hosts
                .iter()
                .flat_map(|h| h.tags.clone())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            tags.sort();
            for tag in tags {
                out.push(SetRow {
                    members: self
                        .hosts
                        .iter()
                        .filter(|h| h.tags.contains(&tag))
                        .map(|h| h.name.clone())
                        .collect(),
                    name: format!("%{tag}"),
                    kind: "tag".to_owned(),
                });
            }
            out
        }

        fn wake<'a>(
            &'a self,
            request: &'a WakeRequest,
        ) -> OpsFuture<'a, Result<WakeAnswer, OpsError>> {
            Box::pin(async move {
                let Some(entry) = self.inventory.get(&request.host) else {
                    return Err(OpsError::not_found(format!(
                        "{} is not in the inventory",
                        request.host
                    ))
                    .on_host(&request.host));
                };
                if request.plan_only {
                    if request.plan_token.is_some() {
                        return Err(OpsError::refused(
                            "a wake plan request cannot also consume a plan token",
                        ));
                    }
                    // A plan for a packet that cannot be built is refused as
                    // the send would be, before a confirmation offers it: a
                    // host with no `mac` used to be asked "wake it?" and only
                    // refused after `y`.
                    spacedeck::wake::packets_for(std::slice::from_ref(entry))
                        .map_err(|e| OpsError::refused(e.to_string()).on_host(&request.host))?;
                    return Ok(Gated::Plan(self.make_plan(
                        "wake",
                        format!("wake host {}", request.host),
                        vec![entry.name.clone()],
                        request.clone(),
                    )?));
                }
                if let Some(token) = request.plan_token.as_deref() {
                    self.consume_plan(token, "wake")?;
                }
                let packets = spacedeck::wake::packets_for(std::slice::from_ref(entry))
                    .map_err(|e| e.to_string())?;
                let sent = spacedeck::wake::send_locally(&packets);
                match sent.first() {
                    Some((host, None)) => Ok(Gated::Completed(Woken {
                        schema: "spacedeck/v1".to_owned(),
                        ok: true,
                        sent: vec![WakeSent {
                            host: host.clone(),
                            sent: true,
                            error: None,
                        }],
                        relayed: Vec::new(),
                        summary: spacedeck::contract::Summary {
                            total: 1,
                            ok: 1,
                            failed: 0,
                            unreachable: 0,
                            cancelled: 0,
                        },
                    })),
                    Some((host, Some(error))) => {
                        Err(OpsError::transport(format!("{host}: {error}"), false).on_host(host))
                    }
                    None => Err(OpsError::transport(
                        format!("{}: nothing to send", request.host),
                        false,
                    )
                    .on_host(&request.host)),
                }
            })
        }

        fn idle_gpus(&self) -> OpsFuture<'_, Result<BTreeMap<String, usize>, OpsError>> {
            Box::pin(async move {
                let Some(ring) = self.ring.clone() else {
                    // Not an error: a fleet with the ring off has no idleness
                    // to report, and a column that is simply blank says that
                    // better than a message nobody asked for.
                    return Ok(BTreeMap::new());
                };
                let names: Vec<String> = self.hosts.iter().map(|h| h.name.clone()).collect();
                let report = self
                    .run_blocking(move || {
                        spacedeck::ring::idle_over_result(
                            &ring,
                            &names,
                            IDLE_WINDOW_MS,
                            spacedeck::ring::DEFAULT_IDLE_THRESHOLD,
                            spacedeck::ring::now_unix_ms(),
                        )
                    })
                    .await
                    .map_err(OpsError::from)?
                    .map_err(|error| error.to_string())?;
                Ok(report
                    .hosts
                    .into_iter()
                    .filter(|host| !host.idle.is_empty())
                    .map(|host| (host.host, host.idle.len()))
                    .collect())
            })
        }

        fn ledger(&self) -> OpsFuture<'_, Result<Counted<LedgerRow>, OpsError>> {
            Box::pin(async move {
                let Some(ledger) = self.ledger.clone() else {
                    return Ok(Counted::default());
                };
                let read = self
                    .run_blocking(move || {
                        ledger.read_counted(
                            spacedeck::ring::now_unix_ms(),
                            spacedeck::ledger::DEFAULT_DAYS,
                        )
                    })
                    .await
                    .map_err(OpsError::from)?
                    .map_err(|error| error.to_string())?;
                Ok(Counted {
                    rows: spacedeck::ledger::tally(&read.entries, spacedeck::ledger::By::Manifest)
                        .into_iter()
                        .map(|row| LedgerRow {
                            key: row.key,
                            jobs: row.jobs as u64,
                            slot_hours: row.slot_hours,
                        })
                        .collect(),
                    skipped: read.skipped,
                })
            })
        }

        fn checks(&self) -> OpsFuture<'_, Result<Vec<CheckRow>, OpsError>> {
            Box::pin(async move {
                // This machine only: probing the fleet is a connection per
                // host, and the Config view is a description of what was
                // configured rather than a sweep.
                let stores = spacedeck::doctor::LocalStores {
                    audit: self.audit.clone(),
                    usage: self.usage.clone(),
                    ring: self.ring.clone(),
                    ledger: self.ledger.clone(),
                    plans: self.plans.clone(),
                };
                Ok(
                    spacedeck::doctor::local_checks_with_stores(Some(&self.config), &stores)
                        .into_iter()
                        .map(|check| CheckRow {
                            name: check.name,
                            verdict: check.verdict.to_string(),
                            detail: check.detail,
                        })
                        .collect(),
                )
            })
        }

        fn plans(&self) -> OpsFuture<'_, Result<Vec<PlanRow>, OpsError>> {
            Box::pin(async move {
                let Some(store) = &self.plans else {
                    return Ok(Vec::new());
                };
                let now = spacedeck::plan::now_secs();
                // Off the async worker: the scan reads every file in the store
                // and deletes the expired ones, and the design allows the state root
                // to be a slow or networked `$HOME`.
                let store = store.clone();
                let pending = self
                    .run_blocking(move || store.pending(now))
                    .await
                    .map_err(OpsError::from)?
                    .map_err(|error| error.to_string())?;
                Ok(pending
                    .into_iter()
                    .map(|plan| PlanRow {
                        expires_in: i64::try_from(plan.expires_at).unwrap_or(0)
                            - i64::try_from(now).unwrap_or(0),
                        token: plan.token,
                        action: plan.action,
                        summary: plan.summary,
                    })
                    .collect())
            })
        }

        fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let Some(store) = &self.plans else {
                    return Err(OpsError::not_found(
                        "there is no plan store on this machine",
                    ));
                };
                let note = match store.revoke(token) {
                    Ok(()) => format!("{token} revoked"),
                    // As the server answers it: cleanup revokes tokens that may
                    // already be spent, and must not replace a real failure.
                    Err(spacedeck::plan::PlanError::Unknown { .. }) => {
                        "no such token; it was already used, revoked, or expired".to_owned()
                    }
                    Err(error) => return Err(error.to_string().into()),
                };
                // The token is a bearer credential: kept out of the trail, as
                // the server and CLI record it.
                self.record(
                    &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "plans revoke")
                        .argv(["revoke"]),
                );
                Ok(note)
            })
        }

        fn config_path(&self) -> Option<String> {
            self.config_path
                .as_ref()
                .map(|path| path.display().to_string())
        }

        fn resolve(&self, expression: &str) -> Option<Vec<String>> {
            HostSet::resolve(expression, &self.inventory, Allowlist::Enforced)
                .ok()
                .map(|set| set.hosts().to_vec())
        }

        fn autoconfirm_max_hosts(&self) -> usize {
            self.config.limits.autoconfirm_max_hosts
        }

        fn submit<'a>(
            &'a self,
            request: &'a SubmitRequest,
        ) -> OpsFuture<'a, Result<Gated<SubmitAnswer, SubmitRequest>, OpsError>> {
            Box::pin(async move {
                if self.config.token_authority.is_none() {
                    return Err(OpsError::refused(
                        spacedeck::schedule::SubmitError::RunCoordinationRequired.to_string(),
                    ));
                }
                if request.plan_only && request.plan_token.is_some() {
                    return Err(OpsError::refused(
                        "a submit plan request cannot also consume a plan token",
                    ));
                }
                if request.run_id.is_some() && request.plan_token.is_none() {
                    return Err(OpsError::refused(
                        "a submit run ID is accepted only while confirming its plan",
                    ));
                }
                if request.plan_token.is_some() && request.run_id.is_none() {
                    return Err(OpsError::refused(
                        "the coordinated run ID from the submit plan is required for confirmation",
                    ));
                }
                let prepared = self.prepare_submit(request).await?;
                if request.plan_only {
                    self.plan_submit(prepared)
                } else {
                    Box::pin(self.execute_submit(prepared)).await
                }
            })
        }

        fn resume<'a>(
            &'a self,
            request: &'a ResumeRequest,
        ) -> OpsFuture<'a, Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>> {
            Box::pin(async move {
                if request.plan_only && request.plan_token.is_some() {
                    return Err(OpsError::refused(
                        "a resume plan request cannot also consume a plan token",
                    ));
                }
                let prepared = self.prepare_resume(request).await?;
                if request.plan_only {
                    self.plan_resume(prepared)
                } else {
                    Box::pin(self.execute_resume(prepared)).await
                }
            })
        }

        fn candidate_hosts(&self) -> Vec<String> {
            let Some(parsed) = user_ssh_config() else {
                return Vec::new();
            };
            let mut out: Vec<String> = parsed
                .entries
                .iter()
                .flat_map(|entry| entry.patterns.clone())
                // A wildcard is refused rather than offered, exactly as
                // `config init` refuses it: a wildcard in an allowlist is not
                // an allowlist. A `!negated` pattern names no host at all.
                .filter(|pattern| {
                    !pattern.contains('*') && !pattern.contains('?') && !pattern.starts_with('!')
                })
                .filter(|pattern| self.inventory.get(pattern).is_none())
                .collect();
            out.sort();
            out.dedup();
            out
        }

        fn propose_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let proposal = proposal_for(user_ssh_config(), alias)?;
                if proposal.accepted == 0 {
                    return Err(OpsError::refused(format!(
                        "{alias} would be proposed commented out:\n{}",
                        proposal.rendered.trim()
                    )));
                }
                Ok(proposal.rendered)
            })
        }

        fn write_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let Some(path) = self.config_path.clone() else {
                    return Err(OpsError::not_found("no configuration file to write to"));
                };
                let proposal = proposal_for(user_ssh_config(), alias)?;
                if proposal.accepted == 0 {
                    return Err(OpsError::refused(format!(
                        "{alias} is not something to add unreviewed; edit the file by hand"
                    )));
                }
                // Appended, never rewritten. The configuration is the operator's
                // file and holds comments this has no business reflowing, so the
                // block goes on the end exactly as `config init --write` renders
                // it and the operator moves it if they care where it sits.
                append_host_block(&path, alias, &proposal.rendered)?;
                // A grant of access is the one thing the trail must never miss.
                self.record(
                    &spacedeck::audit::AuditEntry::new(
                        spacedeck::audit::Face::Tui,
                        "config add-host",
                    )
                    .hosts([alias.to_owned()])
                    .argv([alias.to_owned(), path.display().to_string()]),
                );
                Ok(format!(
                    "{alias} added to {} — restart the cockpit to load it",
                    path.display()
                ))
            })
        }

        fn refresh_interval(&self) -> std::time::Duration {
            self.config.tui.refresh
        }
    }

    /// Appends a rendered host block to the operator's configuration.
    ///
    /// The configuration *is* the allowlist, so this is the one write the
    /// cockpit makes that must never lose what was there. It takes the same
    /// stable sibling lock every other cooperating writer of the file takes,
    /// reads under it, and distinguishes the file's absence from a
    /// file it could not read: an unreadable file used to become an empty
    /// one, which then read as a fleet with no hosts. A block for an alias the
    /// file already grants is refused rather than duplicated, which is also
    /// what two cockpits adding the same host at once resolve to.
    fn append_host_block(
        path: &std::path::Path,
        alias: &str,
        rendered: &str,
    ) -> Result<(), OpsError> {
        let _lock = spacedeck::statedir::StateLock::acquire(path)
            .map_err(|e| format!("could not lock {}: {e}", path.display()))?;
        let mut current = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(e) => {
                return Err(OpsError::from(format!(
                    "could not read {}: {e}; nothing was written",
                    path.display()
                )));
            }
        };
        let header = format!("[hosts.{alias:?}]");
        if current.lines().any(|line| line.trim_end() == header) {
            return Err(OpsError::refused(format!(
                "{alias} is already in {}",
                path.display()
            )));
        }
        if !current.is_empty() && !current.ends_with('\n') {
            current.push('\n');
        }
        if !current.is_empty() {
            current.push('\n');
        }
        current.push_str(rendered.trim_end());
        current.push('\n');
        // Through a temporary and a rename, keeping the file's own
        // permissions. This is a read-modify-write of the operator's
        // configuration — which *is* the allowlist — and the direct
        // `write` it replaces truncated first: an interrupted cockpit
        // left an empty `config.toml`, which reads as a fleet with no
        // hosts and an allowlist that permits nothing.
        if path.exists() {
            spacedeck::statedir::replace_atomically(path, current.as_bytes(), None)
        } else {
            spacedeck::statedir::publish_private_noclobber(path, current.as_bytes())
        }
        .map_err(|e| format!("could not write {}: {e}", path.display()))?;
        Ok(())
    }

    /// The user's `~/.ssh/config`, loaded as `config init` loads it.
    ///
    /// Read as a file rather than as text, so an `Include` resolves relative
    /// to `~/.ssh` as `ssh` resolves it. Parsing the text resolved it against
    /// the cockpit's working directory: an alias under `Include config.d/*`
    /// was "not in ~/.ssh/config" here while `config init` proposed it, and a
    /// `config.d/` that happened to sit in the working directory was read
    /// instead. An include that cannot be read hides only its own hosts.
    fn user_ssh_config() -> Option<spacedeck::ssh::SshConfigFile> {
        std::env::var_os("HOME")?;
        let path = spacedeck::ssh::user_config_path();
        std::fs::metadata(&path).ok()?;
        spacedeck::ssh::SshConfigFile::load_lenient(&path).ok()
    }

    /// The proposal for one alias, or why there is none.
    fn proposal_for(
        loaded: Option<spacedeck::ssh::SshConfigFile>,
        alias: &str,
    ) -> Result<spacedeck::propose::Proposal, OpsError> {
        let loaded = loaded.ok_or_else(|| "no ~/.ssh/config to propose from".to_owned())?;
        Ok(spacedeck::propose::propose_host_from(&loaded, alias)
            .ok_or_else(|| format!("{alias} is not in ~/.ssh/config"))?)
    }

    #[cfg(test)]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    mod tests {
        use super::{
            CancelRequest, CancelSummary, CancelUnreachable, Cancelled, CancelledJob, Inventory,
            JobHostCache, MAX_JOB_HOST_CACHE_ENTRIES, NativeOps, NativePlanBinding, NativeWatch,
            NativeWatchStatus, NativeWatchWorker, PreparedResume, PreparedSync, ResumeRequest,
            SubmitRequest, SyncRequest, coordinated_resume_ops_error, resume_error,
        };
        use crate::FleetOps;
        use spacedeck::ssh::SshConfigFile;
        use spacedeck::ssh::SshTransport;

        #[test]
        fn ambiguous_resume_diagnostic_keeps_every_run_selector() {
            let run_ids = [
                spacedeck::run::RunId::parse("0".repeat(64)).expect("first run ID"),
                spacedeck::run::RunId::parse("1".repeat(64)).expect("second run ID"),
                spacedeck::run::RunId::parse("2".repeat(64)).expect("third run ID"),
            ];
            let error = resume_error(&spacedeck::schedule::ResumeError::AmbiguousRuns {
                name: "manifest".to_owned(),
                run_ids: run_ids.to_vec(),
            });

            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
            assert!(error.message.contains("resume manifest --run-id ID"));
            for run_id in run_ids {
                assert!(error.message.contains(run_id.as_str()), "{error}");
            }
        }

        #[test]
        fn resume_candidate_identity_transport_refuses_with_host_context() {
            // Coordinated resume validates each immutable candidate identity
            // before it scans retained jobs. An unavailable candidate reaches
            // this typed Client variant, rather than the legacy Unreachable
            // aggregate, and must still be shown as a transport refusal.
            let error = spacedeck::schedule::ResumeError::Client(
                spacedeck::jobs::JobClientError::Transport(
                    spacedeck::transport::TransportError::Unreachable {
                        host: "edge".to_owned(),
                        message: "connection refused".to_owned(),
                    },
                ),
            );
            let error = resume_error(&error);

            assert_eq!(error.kind, super::super::OpsErrorKind::Transport, "{error}");
            assert_eq!(error.host.as_deref(), Some("edge"), "{error}");
            assert!(error.message.contains("resume"), "{error}");
            assert!(
                error.message.contains("nothing was started twice"),
                "{error}"
            );
        }

        #[test]
        fn coordinated_resume_client_transport_keeps_typed_context() {
            let error = spacedeck::schedule::CoordinatedResumeError::Client(
                spacedeck::jobs::JobClientError::Transport(
                    spacedeck::transport::TransportError::Unreachable {
                        host: "edge".to_owned(),
                        message: "connection refused".to_owned(),
                    },
                ),
            );
            let error = coordinated_resume_ops_error(&error);

            assert_eq!(error.kind, super::super::OpsErrorKind::Transport, "{error}");
            assert_eq!(error.host.as_deref(), Some("edge"), "{error}");
            assert!(error.retryable, "{error}");
            assert!(error.message.contains("could not reach edge"), "{error}");
        }

        #[test]
        fn coordinated_resume_identity_and_cap_errors_are_refusals() {
            let run_id = spacedeck::run::RunId::parse("0".repeat(64)).unwrap();
            let errors = [
                spacedeck::schedule::CoordinatedResumeError::Identity {
                    manifest_id: "m".to_owned(),
                    run_id: run_id.clone(),
                    detail: "snapshot changed".to_owned(),
                },
                spacedeck::schedule::CoordinatedResumeError::CapIncrease {
                    run_id,
                    persisted: 2,
                    requested: 3,
                },
            ];

            for source in errors {
                let expected_message = source.to_string();
                let error = coordinated_resume_ops_error(&source);
                assert_eq!(error.kind, super::super::OpsErrorKind::Refused, "{error}");
                assert!(!error.retryable, "{error}");
                assert_eq!(error.message, expected_message);
            }
        }

        fn scratch_config(label: &str) -> std::path::PathBuf {
            use std::sync::atomic::{AtomicUsize, Ordering};
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let dir = spacedeck_test_support::scratch_root().join(format!(
                "spacedeck-tui-append-host-{}-{label}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            dir.join("config.toml")
        }

        /// The add-host proposal follows an `Include` relative to the file,
        /// never to the working directory, and refuses an alias nowhere in it.
        #[test]
        fn add_host_proposes_an_alias_defined_in_an_include() {
            let dir = scratch_config("include").with_file_name("ssh");
            std::fs::create_dir_all(dir.join("config.d")).unwrap();
            std::fs::write(
                dir.join("config.d/extra"),
                "Host pi\n  HostName 192.0.2.50\n",
            )
            .unwrap();
            let root = dir.join("config");
            std::fs::write(
                &root,
                "Include config.d/*\nHost nas\n  HostName 127.0.0.1\n",
            )
            .unwrap();
            let loaded = || SshConfigFile::load_lenient(&root).ok();
            let proposal = super::proposal_for(loaded(), "pi").expect("pi is in the include");
            assert!(
                proposal.rendered.contains("[hosts.\"pi\"]"),
                "{}",
                proposal.rendered
            );
            assert!(super::proposal_for(loaded(), "nowhere").is_err());
            assert!(super::proposal_for(None, "pi").is_err());
        }

        const RENDERED: &str = "[hosts.\"edge\"]\naddr = \"10.254.0.4\"\n";

        #[test]
        fn appending_a_host_keeps_every_byte_the_operator_wrote() {
            let path = scratch_config("keep");
            let original = "# curated by hand\n[hosts.\"nova\"]\naddr = \"nova\"";
            std::fs::write(&path, original).unwrap();
            super::append_host_block(&path, "edge", RENDERED).unwrap();
            let after = std::fs::read_to_string(&path).unwrap();
            assert!(after.starts_with(original), "{after}");
            assert!(
                after.ends_with("\n\n[hosts.\"edge\"]\naddr = \"10.254.0.4\"\n"),
                "{after}"
            );
        }

        #[test]
        fn an_unreadable_configuration_is_left_alone_rather_than_emptied() {
            let path = scratch_config("unreadable");
            // A directory where the file should be: `read_to_string` fails
            // with something other than NotFound, and the old code turned
            // that into an empty allowlist plus one host.
            std::fs::create_dir(&path).unwrap();
            let error = super::append_host_block(&path, "edge", RENDERED).unwrap_err();
            assert!(error.to_string().contains("nothing was written"), "{error}");
            assert!(path.is_dir(), "the unreadable path must not be replaced");
        }

        #[test]
        fn a_host_the_file_already_grants_is_refused_rather_than_duplicated() {
            let path = scratch_config("duplicate");
            std::fs::write(&path, RENDERED).unwrap();
            let error = super::append_host_block(&path, "edge", RENDERED).unwrap_err();
            assert!(error.to_string().contains("already in"), "{error}");
            assert_eq!(std::fs::read_to_string(&path).unwrap(), RENDERED);
        }

        #[test]
        fn a_missing_configuration_is_created_privately() {
            let path = scratch_config("missing");
            super::append_host_block(&path, "edge", RENDERED).unwrap();
            assert_eq!(std::fs::read_to_string(&path).unwrap(), RENDERED);
        }

        #[test]
        fn two_appenders_serialise_through_the_sibling_lock() {
            let path = scratch_config("race");
            std::fs::write(&path, "").unwrap();
            let lock = spacedeck::statedir::StateLock::acquire(&path).unwrap();
            let other = path.clone();
            let handle =
                std::thread::spawn(move || super::append_host_block(&other, "edge", RENDERED));
            // Held past the bounded acquisition window: the appender must
            // fail rather than write around the lock.
            std::thread::sleep(
                spacedeck::statedir::LOCK_TIMEOUT + std::time::Duration::from_millis(200),
            );
            let result = handle.join().unwrap();
            assert!(result.is_err(), "the appender wrote around a held lock");
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "");
            drop(lock);
            super::append_host_block(&path, "edge", RENDERED).unwrap();
            assert_eq!(std::fs::read_to_string(&path).unwrap(), RENDERED);
        }

        const PLAN_MANIFEST: &str = r#"
[manifest]
name = "native-plan"
on = "edge"

[job]
command = ["true"]
"#;

        fn native_plan_ops_with_transport(
            label: &str,
            transport: SshTransport,
        ) -> (NativeOps, std::path::PathBuf) {
            native_plan_ops_configured(label, transport, false)
        }

        fn native_plan_ops_configured(
            label: &str,
            transport: SshTransport,
            coordinated: bool,
        ) -> (NativeOps, std::path::PathBuf) {
            use std::sync::atomic::{AtomicUsize, Ordering};

            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let suffix = NEXT.fetch_add(1, Ordering::Relaxed);
            let state = spacedeck_test_support::scratch_root().join(format!(
                "spacedeck-tui-native-plan-{}-{label}-{suffix}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&state);
            let inventory_text = if coordinated {
                std::fs::create_dir(&state).expect("create private native plan root");
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700))
                        .expect("secure private native plan root");
                }
                let machine_id: String = ["/etc/machine-id", "/var/lib/dbus/machine-id"]
                    .into_iter()
                    .find_map(|path| std::fs::read_to_string(path).ok())
                    .map(|value| value.trim().to_owned())
                    .filter(|value| !value.is_empty())
                    .unwrap_or_else(|| {
                        std::process::Command::new("uname")
                            .arg("-n")
                            .output()
                            .expect("read local authority machine identity")
                            .stdout
                            .into_iter()
                            .take_while(|byte| !byte.is_ascii_whitespace())
                            .map(char::from)
                            .collect()
                    });
                format!(
                    "[hosts.edge]\nlocal = true\nstate_root = {:?}\n\
                     \n[token_authority]\nlocator = \"edge\"\nmachine_id = {machine_id:?}\n\
                     namespace = \"tui-native-plan\"\n",
                    state.to_string_lossy()
                )
            } else {
                "[hosts.edge]\n".to_owned()
            };
            let (mut config, inventory) = Inventory::from_toml(&inventory_text).unwrap();
            config.sync.insert(
                "push".to_owned(),
                spacedeck::sync::SyncProfile::copy("edge", vec!["/tmp".to_owned()], "/tmp"),
            );
            let mut ops = NativeOps::new_with_ledger(config, inventory, transport, None).unwrap();
            ops.plans = Some(spacedeck::plan::PlanStore::at(&state));
            // These tests inspect the adapter's plan and transport boundaries;
            // no audit or operator-state record belongs to their fixture.
            ops.audit = None;
            (ops, state)
        }

        #[derive(Clone, Default)]
        struct NativeFleetTransport {
            calls: std::sync::Arc<std::sync::Mutex<Vec<(String, bool)>>>,
        }

        impl NativeFleetTransport {
            fn calls(&self) -> Vec<(String, bool)> {
                self.calls.lock().unwrap().clone()
            }
        }

        impl spacedeck::transport::Transport for NativeFleetTransport {
            fn exec<'a>(
                &'a self,
                host: &'a spacedeck::Host,
                command: &'a str,
                _stdin: Option<&'a [u8]>,
            ) -> spacedeck::transport::BoxFuture<
                'a,
                Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
            > {
                let host_name = host.name.clone();
                let telemetry = command.contains("Z3B1X2RlYWRsaW5l");
                self.calls
                    .lock()
                    .unwrap()
                    .push((host_name.clone(), telemetry));
                Box::pin(async move {
                    let stdout = if telemetry {
                        "uptime=42\nload=0.1 0.2 0.3\nmem_total=100\nmem_avail=80\n".to_owned()
                    } else {
                        let machine_id = if host_name == "native_noid" {
                            ""
                        } else {
                            "native-machine"
                        };
                        format!(
                            "uname=Linux x86_64\nhost={host_name}\nsh=yes\nsetsid=yes\n\
                             setsid_wait=yes\nbase64=-d\nproc=yes\nmachine_id={machine_id}\n\
                             boot_id=boot-{host_name}\nhas_python3=yes\npath=/usr/bin:/bin\n\
                             home=/tmp\n"
                        )
                    };
                    Ok(spacedeck::transport::ExecOutcome {
                        exit: Some(0),
                        stdout,
                        stderr: String::new(),
                        truncated: false,
                    })
                })
            }
        }

        fn native_fleet_host(name: &str) -> spacedeck::Host {
            spacedeck::Host {
                name: name.to_owned(),
                addr: format!("{name}.example"),
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 2,
                slots_explicit: true,
                strict_gpu: false,
                path: None,
                state_root: None,
                mac: None,
                reserve: None,
                identity: None,
            }
        }

        #[test]
        fn native_local_sessions_use_direct_argv_and_refuse_ssh_shells() {
            let (config, inventory) =
                Inventory::from_toml("[hosts.localhost]\nlocal = true\n").unwrap();
            let transport = spacedeck::HostTransport::from_ssh(SshTransport::from_user_config(
                "nobody".to_owned(),
            ));
            let ops = NativeOps::new_with_ledger(config, inventory, transport, None).unwrap();
            assert_eq!(ops.ssh_target("localhost"), None);
            assert_eq!(
                ops.attach_argv("localhost", "work run", "tmux"),
                Some(vec![
                    "tmux".to_owned(),
                    "attach".to_owned(),
                    "-t".to_owned(),
                    "work run".to_owned(),
                ])
            );
            for name in ["-c", "--help"] {
                assert_eq!(ops.attach_argv("localhost", name, "zellij"), None);
            }
        }

        #[tokio::test]
        async fn native_fleet_uses_shared_core_cache_and_keeps_telemetry_rows() {
            // NativeOps stores the production routing transport, so this deterministic
            // seam test uses the exact fleet_samples composition and shared
            // ContextCache that NativeOps::fleet uses for each refresh.
            let transport = NativeFleetTransport::default();
            let contexts = spacedeck::jobs::ContextCache::default();
            let first_client = spacedeck::jobs::JobClient::with_contexts(
                &transport,
                std::sync::Arc::clone(&contexts),
            );
            let second_client = spacedeck::jobs::JobClient::with_contexts(&transport, contexts);
            let sampler = spacedeck::telemetry::Sampler::new(std::time::Duration::from_secs(60));
            let hosts = [
                native_fleet_host("native_supported"),
                native_fleet_host("native_noid"),
            ];

            let first = spacedeck::ops::fleet_samples(
                &first_client,
                &sampler,
                &hosts,
                2,
                std::time::Duration::from_secs(5),
            )
            .await;
            let second = spacedeck::ops::fleet_samples(
                &second_client,
                &sampler,
                &hosts,
                2,
                std::time::Duration::from_secs(5),
            )
            .await;

            for samples in [&first, &second] {
                assert_eq!(samples.len(), 2);
                assert!(samples[0].reachable);
                assert_eq!(samples[0].load, Some([0.1, 0.2, 0.3]));
                assert_eq!(samples[0].mem_total_kb, Some(100));
                assert_eq!(samples[0].mem_available_kb, Some(80));
                assert_eq!(
                    samples[0].job_support,
                    Some(spacedeck::capability::JobSupport::Supported)
                );
                assert!(samples[0].job_support_error.is_none());
                assert!(samples[1].reachable);
                assert_eq!(
                    samples[1].job_support,
                    Some(spacedeck::capability::JobSupport::Unsupported)
                );
                assert!(samples[1].job_support_error.is_none());
            }

            let calls = transport.calls();
            for host in ["native_supported", "native_noid"] {
                assert_eq!(
                    calls
                        .iter()
                        .filter(|(called, telemetry)| called == host && *telemetry)
                        .count(),
                    1,
                    "telemetry for {host} must be shared across native refreshes"
                );
                assert_eq!(
                    calls
                        .iter()
                        .filter(|(called, telemetry)| called == host && !*telemetry)
                        .count(),
                    1,
                    "measured support for {host} must be shared across native refreshes"
                );
            }
        }

        #[tokio::test]
        async fn native_history_counts_the_audit_lines_it_could_not_parse() {
            let (mut ops, state) = native_plan_ops("history-skipped");
            let audit_path = state.join("audit.jsonl");
            let log = spacedeck::audit::AuditLog::at(audit_path.clone());
            log.append(&spacedeck::audit::AuditEntry::new(
                spacedeck::audit::Face::Tui,
                "run",
            ))
            .unwrap();
            {
                use std::io::Write as _;
                let mut file = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&audit_path)
                    .unwrap();
                file.write_all(b"this line is not a record\n").unwrap();
            }
            ops.audit = Some(log);
            let history = ops.history().await.unwrap();
            assert_eq!(history.rows.len(), 1, "{history:?}");
            assert_eq!(history.skipped, 1, "{history:?}");
            assert_eq!(
                crate::counted_status("1 record(s) of history".to_owned(), history.skipped),
                "1 record(s) of history; 1 unreadable line(s) skipped"
            );
            let _ = std::fs::remove_dir_all(&state);
        }

        /// A transport whose only host, `edge`, refuses the connection at
        /// once: port 1 on loopback has no listener, so a poll fails fast
        /// with a transport error rather than waiting out a timeout.
        fn refusing_transport() -> SshTransport {
            SshTransport::new(
                SshConfigFile::parse("Host edge\n  HostName 127.0.0.1\n  Port 1\n"),
                "nobody".to_owned(),
            )
            .with_connect_timeout(std::time::Duration::from_millis(200))
            .with_handshake_timeout(std::time::Duration::from_millis(200))
        }

        #[tokio::test]
        async fn native_cancel_with_an_unreachable_host_names_it_instead_of_not_found() {
            // The job may be running on exactly the host that was
            // down. This answered "no job ... on any host" (`NotFound`) while
            // the only host that could have it did not answer.
            let (ops, state) =
                native_plan_ops_with_transport("cancel-unreachable", refusing_transport());
            let job = "sd-01JQZ000000000000000000000";
            for plan_only in [true, false] {
                let mut request = CancelRequest::new(job);
                request.plan_only = plan_only;
                let error = ops
                    .cancel(&request)
                    .await
                    .expect_err("an unanswered host must not yield a cancel");
                assert_ne!(error.kind, super::super::OpsErrorKind::NotFound, "{error}");
                assert_eq!(error.kind, super::super::OpsErrorKind::Transport, "{error}");
                assert_eq!(error.host.as_deref(), Some("edge"), "{error}");
                assert!(
                    error.message.contains("could not ask 1 host(s) (edge)"),
                    "{error}"
                );
                assert!(error.message.contains("may still be running"), "{error}");
                assert!(!error.message.contains("no job"), "{error}");
            }
            let _ = std::fs::remove_dir_all(state);
        }

        #[test]
        fn drain_warnings_are_capped_and_the_rest_counted() {
            let warnings = super::DrainWarnings::default();
            for index in 0..20 {
                warnings.push(&format!("w{index}"));
            }
            let kept = warnings.take();
            assert_eq!(kept.len(), crate::ops::MAX_NOTE_WARNINGS + 1, "{kept:?}");
            assert_eq!(kept.last().map(String::as_str), Some("12 more not shown"));
            assert!(warnings.take().is_empty());
        }

        #[test]
        fn a_failed_lost_job_reclaim_reaches_the_submit_answer_and_status_line() {
            use spacedeck::schedule::DrainObserver as _;

            // The drain calls this when a job it saw `lost` kept its leases
            // because the reclaim failed. Without a sink on the recorder the
            // TUI dropped it, and stderr would corrupt the screen.
            let (ops, state) =
                native_plan_ops_with_transport("reclaim-warning", refusing_transport());
            let id = spacedeck::job::JobId::mint();
            let lost = spacedeck::schedule::JobOutcome {
                index: 0,
                id: id.clone(),
                host: "edge".to_owned(),
                tag: None,
                status: spacedeck::job::JobStatus::Lost,
                slots: 1,
                placed_at_unix_ms: 0,
            };
            let failure = spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::ExecFailed {
                    host: "edge".to_owned(),
                    message: "injected reclaim failure".to_owned(),
                },
            );
            let warnings = super::DrainWarnings::default();
            let warn = |message: &str| warnings.push(message);
            ops.drain_recorder("reclaim", &warn)
                .reclaim_failed(&lost, &failure);

            let host = ops.inventory.hosts()[0].clone();
            let prepared = spacedeck::schedule::prepare_submit(
                "[manifest]\nname = \"reclaim\"\non = \"edge\"\n\n[job]\ncommand = [\"true\"]\n",
                None,
                None,
                &ops.config.limits,
                &|_| Ok(vec![host.clone()]),
            )
            .unwrap();
            let run_id = spacedeck::run::RunId::parse("a".repeat(64)).unwrap();
            let submitted = spacedeck::schedule::SubmittedSubmission::Matrix(Box::new(
                spacedeck::schedule::SubmitReport {
                    report: spacedeck::schedule::DrainReport {
                        finished: vec![lost],
                        running: Vec::new(),
                        unplaced: Vec::new(),
                    },
                    prune_failed: Vec::new(),
                    stored_on: Some("edge".to_owned()),
                },
            ));
            let answer =
                NativeOps::submit_answer(&prepared, &run_id, submitted, &warnings.take()).unwrap();

            let super::SubmitAnswer::Placed(placed) = &answer else {
                panic!("a drained matrix is a placement: {answer:?}")
            };
            let expected = format!(
                "warning: could not reclaim the leases of lost job {id} on edge: \
                 could not execute on edge: injected reclaim failure"
            );
            assert_eq!(
                super::super::note_warnings(&placed.note),
                Some(expected.as_str()),
                "{}",
                placed.note
            );
            let status = crate::adapter::submit_status(&answer);
            assert!(status.contains(&expected), "{status}");
            assert!(warnings.take().is_empty(), "each warning is reported once");
            let _ = std::fs::remove_dir_all(state);
        }

        #[tokio::test]
        async fn native_resume_without_authority_refuses_before_transport() {
            let (ops, state) =
                native_plan_ops_with_transport("resume-authority-required", refusing_transport());
            let request = ResumeRequest::new("native-plan");
            let error = ops
                .resume(&request)
                .await
                .expect_err("coordinated resume must require its configured authority");
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused, "{error}");
            assert!(
                error.message.contains("coordinated-run authority"),
                "{error}"
            );
            assert_eq!(
                ops.transport.ssh().connections_opened(),
                0,
                "missing authority must refuse before contacting a target"
            );
            let _ = std::fs::remove_dir_all(state);
        }

        #[test]
        fn a_cancel_plan_summary_names_the_hosts_it_could_not_ask() {
            let names = ["a".to_owned()];
            assert_eq!(
                super::cancel_plan_summary("sd-x", &names, &[]),
                "cancel job sd-x on a"
            );
            assert_eq!(
                super::cancel_plan_summary("sd-x", &names, &["b".to_owned(), "c".to_owned()]),
                "cancel job sd-x on a; could not ask 2 host(s) (b, c), job(s) there may still be \
                 running"
            );
        }

        #[test]
        fn a_partial_cancel_status_names_the_hosts_it_could_not_ask() {
            let answer = Cancelled {
                schema: "spacedeck/v1".to_owned(),
                ok: false,
                cancelled: vec![CancelledJob {
                    host: "a".to_owned(),
                    job_id: "sd-01JQZ0000000000000000000".to_owned(),
                    outcome: "Terminated".to_owned(),
                }],
                summary: CancelSummary {
                    total: 1,
                    not_stopped: 0,
                },
                unreachable: vec![CancelUnreachable {
                    host: "b".to_owned(),
                    error: "connection refused".to_owned(),
                    retryable: true,
                }],
            };
            let status = crate::adapter::cancel_status(&answer);
            assert_eq!(
                status,
                "cancel: 1/1 job(s) stopped; 1 host(s) could not be asked (b), job(s) there may \
                 still be running"
            );
            let complete = Cancelled {
                ok: true,
                unreachable: Vec::new(),
                ..answer.clone()
            };
            assert_eq!(
                crate::adapter::cancel_status(&complete),
                "cancel: 1/1 job(s) stopped"
            );

            // A job that did not stop and a host that could not be asked are
            // both said: the unreachable note used to replace the other.
            let both = Cancelled {
                summary: CancelSummary {
                    total: 1,
                    not_stopped: 1,
                },
                ..answer.clone()
            };
            assert_eq!(
                crate::adapter::cancel_status(&both),
                "cancel: 0/1 job(s) stopped; 1 job(s) not confirmed stopped; 1 host(s) could \
                 not be asked (b), job(s) there may still be running"
            );

            // A server that predates `not_stopped` still gets its verdict said.
            let legacy: Cancelled = serde_json::from_value(serde_json::json!({
                "schema": "spacedeck/v1",
                "ok": false,
                "cancelled": [],
                "summary": { "total": 1 },
            }))
            .unwrap();
            assert_eq!(
                crate::adapter::cancel_status(&legacy),
                "cancel: 1/1 job(s) stopped; some jobs were not confirmed stopped"
            );
        }

        /// Retryable only when every unanswered host's failure is: the first
        /// host's flag alone told the person to retry a fleet where another
        /// host had refused authentication.
        #[test]
        fn an_unreachable_cancel_is_retryable_only_when_every_host_is() {
            let (_, inventory) = Inventory::from_toml("[hosts.a]\n\n[hosts.b]\n").unwrap();
            let a = inventory.get("a").unwrap();
            let b = inventory.get("b").unwrap();
            let refused = |host: &str| {
                spacedeck::jobs::JobClientError::Transport(
                    spacedeck::transport::TransportError::Unreachable {
                        host: host.to_owned(),
                        message: "connection refused".to_owned(),
                    },
                )
            };
            let denied = spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::AuthFailed {
                    host: "b".to_owned(),
                    message: "permission denied".to_owned(),
                },
            );
            let mixed =
                super::unreachable_cancel_error("sd-x", vec![(a, refused("a")), (b, denied)])
                    .unwrap();
            assert!(!mixed.retryable, "{mixed}");
            assert_eq!(mixed.host, None);
            let every =
                super::unreachable_cancel_error("sd-x", vec![(a, refused("a")), (b, refused("b"))])
                    .unwrap();
            assert!(every.retryable, "{every}");
        }

        /// The command line's rule, outcome by outcome.
        #[test]
        fn only_a_definite_end_counts_as_a_stopped_cancel() {
            use spacedeck::jobs::CancelOutcome as O;
            for outcome in [O::Terminated, O::Killed, O::AlreadyGone] {
                assert!(super::cancel_stopped(outcome), "{outcome:?}");
            }
            for outcome in [
                O::Unkillable,
                O::StaleBoot,
                O::NoProcessGroup,
                O::NoSuchJob,
                O::Indeterminate,
            ] {
                assert!(!super::cancel_stopped(outcome), "{outcome:?}");
            }
        }

        fn native_plan_ops(label: &str) -> (NativeOps, std::path::PathBuf) {
            native_plan_ops_configured(
                label,
                SshTransport::new(SshConfigFile::default(), "nobody".to_owned()),
                true,
            )
        }

        fn native_plan_ops_with_local_authority(
            label: &str,
            transport: SshTransport,
        ) -> (NativeOps, std::path::PathBuf) {
            use std::sync::atomic::{AtomicUsize, Ordering};

            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let suffix = NEXT.fetch_add(1, Ordering::Relaxed);
            let state = spacedeck_test_support::scratch_root().join(format!(
                "spacedeck-tui-native-plan-local-auth-{}-{label}-{suffix}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&state);
            std::fs::create_dir(&state).expect("create private native plan root");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700))
                    .expect("secure private native plan root");
            }
            let authority_root = state.join("authority-state");
            std::fs::create_dir(&authority_root).expect("create private authority state root");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&authority_root, std::fs::Permissions::from_mode(0o700))
                    .expect("secure private authority state root");
            }
            let machine_id: String = ["/etc/machine-id", "/var/lib/dbus/machine-id"]
                .into_iter()
                .find_map(|path| std::fs::read_to_string(path).ok())
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| {
                    std::process::Command::new("uname")
                        .arg("-n")
                        .output()
                        .expect("read local authority machine identity")
                        .stdout
                        .into_iter()
                        .take_while(|byte| !byte.is_ascii_whitespace())
                        .map(char::from)
                        .collect()
                });
            // Keep the inventory address equal to the SSH alias below; the
            // ephemeral port is selected by this alias in SshConfigFile.
            let inventory_text = format!(
                "[hosts.edge]\naddr = \"edge\"\n\
                 [hosts.authority]\nlocal = true\nstate_root = {:?}\n\
                 \n[token_authority]\nlocator = \"authority\"\nmachine_id = {machine_id:?}\n\
                 namespace = \"tui-native-plan-local-auth\"\n",
                authority_root.to_string_lossy()
            );
            let (config, inventory) = Inventory::from_toml(&inventory_text).unwrap();
            let mut ops = NativeOps::new_with_ledger(config, inventory, transport, None).unwrap();
            ops.plans = Some(spacedeck::plan::PlanStore::at(state.join("plans")));
            ops.audit = None;
            (ops, state)
        }

        #[tokio::test]
        async fn native_ledger_reads_the_boundary_selected_store() {
            let (config, inventory) = Inventory::from_toml("[hosts.edge]\n").unwrap();
            let dir = spacedeck_test_support::scratch_root().join(format!(
                "spacedeck-tui-native-ledger-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let ledger = spacedeck::ledger::Ledger::at(dir.join("ledger.jsonl"));
            let now = spacedeck::ring::now_unix_ms();
            let outcome = spacedeck::schedule::JobOutcome {
                index: 0,
                id: spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap(),
                host: "edge".to_owned(),
                tag: Some("fixture".to_owned()),
                status: spacedeck::job::JobStatus::Exited(0),
                slots: 1,
                placed_at_unix_ms: now.saturating_sub(1_000),
            };
            ledger
                .append(&spacedeck::ledger::LedgerEntry::of(
                    &outcome,
                    Some("native-ledger"),
                    now,
                ))
                .unwrap();
            let mut ops = NativeOps::new_with_ledger(
                config,
                inventory,
                SshTransport::from_user_config("nobody".to_owned()),
                Some(ledger.clone()),
            )
            .unwrap();
            ops.audit = None;
            ops.plans = None;
            ops.ring = None;
            ops.usage = None;

            let read = ops.ledger().await.unwrap();
            assert_eq!(read.rows.len(), 1, "{read:?}");
            assert_eq!(read.rows[0].key, "native-ledger");
            let checks = ops.checks().await.unwrap();
            let ledger_check = checks
                .iter()
                .find(|check| check.name == "ledger")
                .expect("selected ledger is checked");
            assert!(
                ledger_check.detail.starts_with(&dir.display().to_string()),
                "{ledger_check:?}"
            );
            let _ = std::fs::remove_dir_all(dir);
        }

        fn expired_plan(store: &spacedeck::plan::PlanStore, action: &str) -> spacedeck::plan::Plan {
            store
                .mint(
                    action,
                    "native plan fixture",
                    &["edge".to_owned()],
                    serde_json::Value::Null,
                    spacedeck::plan::DEFAULT_TTL_SECS,
                    0,
                )
                .unwrap()
        }

        /// A wake plan for a host with no `mac` is refused as the send would
        /// be, so the cockpit never asks "wake it?" about a packet it cannot
        /// build.
        #[tokio::test]
        async fn a_wake_plan_for_a_host_without_a_mac_is_refused_before_confirmation() {
            let (ops, state) = native_plan_ops_with_local_authority(
                "wake-no-mac",
                SshTransport::new(SshConfigFile::default(), "nobody".to_owned()),
            );
            let mut request = crate::ops::WakeRequest::new("edge");
            request.plan_only = true;
            let error = ops.wake(&request).await.unwrap_err();
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
            assert!(error.message.contains("mac"), "{error}");
            assert!(
                ops.plans
                    .clone()
                    .unwrap()
                    .pending(0)
                    .unwrap_or_default()
                    .is_empty()
            );
            let _ = std::fs::remove_dir_all(state);
        }

        /// Revoking a token that is already spent is the no-op the server
        /// answers, so cleanup after a failed approval never reports an error
        /// over the failure it is cleaning up after.
        #[tokio::test]
        async fn revoking_an_unknown_or_spent_token_locally_is_a_no_op() {
            let (mut ops, state) = native_plan_ops("revoke-unknown");
            let audit = spacedeck::audit::AuditLog::at(state.join("audit.jsonl"));
            ops.audit = Some(audit.clone());
            let store = ops.plans.clone().unwrap();
            assert!(
                ops.revoke_plan("never-minted")
                    .await
                    .unwrap()
                    .contains("no such token")
            );
            let plan = expired_plan(&store, "submit");
            let first = ops.revoke_plan(&plan.token).await.unwrap();
            assert!(first.ends_with("revoked"), "{first}");
            let again = ops.revoke_plan(&plan.token).await.unwrap();
            assert!(again.contains("no such token"), "{again}");
            // Every revocation is recorded, and none records the token.
            let entries = audit.read(16, &|_| true).unwrap();
            assert_eq!(entries.len(), 3, "{entries:?}");
            let trail = std::fs::read_to_string(state.join("audit.jsonl")).unwrap();
            assert!(!trail.contains(&plan.token), "{trail}");
            assert!(!trail.contains("never-minted"), "{trail}");
            let _ = std::fs::remove_dir_all(state);
        }

        /// Every host silent is a failure; one host answering nothing is an
        /// answer, as on the HTTP face.
        #[test]
        fn a_listing_no_host_answered_is_a_failure() {
            let error = super::unanswered_listing("jobs", 5, 5).unwrap();
            assert!(error.retryable);
            assert!(error.message.contains("5 of 5"), "{error}");
            assert!(super::unanswered_listing("jobs", 5, 4).is_none());
            assert!(super::unanswered_listing("sessions", 0, 0).is_none());
        }

        /// An empty inventory says what to do next, as a missing one does.
        #[test]
        fn an_empty_inventory_refusal_names_the_next_step() {
            let (config, inventory) = Inventory::from_toml("").unwrap();
            let Err(message) = NativeOps::new_with_ledger(
                config,
                inventory,
                SshTransport::new(SshConfigFile::default(), "nobody".to_owned()),
                None,
            ) else {
                panic!("an empty inventory started a cockpit");
            };
            assert!(message.contains("config init"), "{message}");
            assert!(message.contains("[hosts."), "{message}");
        }

        #[tokio::test]
        async fn native_expired_plans_refuse_submit_resume_and_sync_before_transport() {
            let (ops, state) = native_plan_ops("expiry");
            let store = ops.plans.clone().unwrap();
            let opened = ops.transport.ssh().connections_opened();

            let mut submit = SubmitRequest::text(PLAN_MANIFEST, "");
            submit.plan_only = true;
            let plan = match ops.submit(&submit).await.unwrap() {
                super::super::Gated::Plan(plan) => plan,
                super::super::Gated::Completed(_) => panic!("plan-only submit executed"),
            };
            submit = plan.request;
            submit.plan_only = false;
            submit.plan_token = Some(expired_plan(&store, "submit").token);
            let error = ops.submit(&submit).await.unwrap_err();
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
            assert!(error.message.contains("expired"), "{error}");

            let sync_plan = expired_plan(&store, "sync");
            let mut sync = SyncRequest::new("push");
            sync.plan_token = Some(sync_plan.token);
            let error = ops.sync(&sync).await.unwrap_err();
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
            assert!(error.message.contains("expired"), "{error}");

            // Resume's preparation normally reads the target before the plan
            // token is consumed. Exercise its post-preparation seam with an
            // empty remaining set so an expired token still proves that no
            // transport work can start.
            let manifest = spacedeck::manifest::Manifest::from_toml(PLAN_MANIFEST).unwrap();
            let planned = manifest.expand(16).unwrap();
            let resume_plan = expired_plan(&store, "resume");
            let prepared = PreparedResume {
                request: ResumeRequest {
                    manifest_id: "native-plan".to_owned(),
                    run_id: None,
                    on: None,
                    plan_only: false,
                    plan_token: Some(resume_plan.token),
                },
                found: spacedeck::schedule::Resumption {
                    found_on: "edge".to_owned(),
                    manifest,
                    planned,
                    existing: Vec::new(),
                    liveness_errors: std::collections::BTreeMap::new(),
                    remaining: Vec::new(),
                    hosts: ops.hosts.clone(),
                    observation_hosts: ops.hosts.clone(),
                    host_sets: std::collections::BTreeMap::new(),
                    max_parallel: 1,
                    unread_excluded: Vec::new(),
                },
                coordinated: None,
                search_expression: "edge".to_owned(),
                names: vec!["edge".to_owned()],
                jobs: Vec::new(),
                summary: "native plan fixture".to_owned(),
            };
            let error = Box::pin(ops.execute_resume(prepared)).await.unwrap_err();
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
            assert!(error.message.contains("expired"), "{error}");

            assert_eq!(
                ops.transport.ssh().connections_opened(),
                opened,
                "an expired confirmation must stop before transport work"
            );
            let _ = std::fs::remove_dir_all(state);
        }

        #[tokio::test]
        async fn native_submit_plan_keeps_file_identity_until_confirmation() {
            let (mut ops, state) = native_plan_ops("content");
            let manifests = state.join("manifests");
            std::fs::create_dir_all(&manifests).unwrap();
            let path = manifests.join("job.toml");
            std::fs::write(&path, PLAN_MANIFEST).unwrap();
            ops.config.tui.manifest_dirs = vec![manifests.display().to_string()];

            let mut request = SubmitRequest::file(path.display().to_string(), "content-token");
            request.plan_only = true;
            let plan = match ops.submit(&request).await.unwrap() {
                super::super::Gated::Plan(plan) => plan,
                super::super::Gated::Completed(_) => panic!("plan-only submit executed"),
            };
            assert_eq!(plan.request.manifest, request.manifest);
            assert_eq!(plan.request.idempotency_token, request.idempotency_token);
            assert_eq!(plan.request.on, request.on);
            assert_eq!(plan.request.drain, request.drain);
            assert_eq!(plan.request.plan_only, request.plan_only);
            assert_eq!(plan.request.plan_token, request.plan_token);
            assert!(plan.request.content_identity.is_some());
            assert!(plan.summary.contains("command:"), "{}", plan.summary);
            assert!(plan.jobs.as_ref().is_some_and(|jobs| !jobs.is_empty()));

            // The confirmation carries the digest captured by preparation.
            // Re-reading a changed allowed file must refuse before consuming
            // the token or reaching the transport.
            let changed = PLAN_MANIFEST.replace("[\"true\"]", "[\"false\"]");
            std::fs::write(&path, changed).unwrap();
            let token = plan.token.clone();
            let mut confirmation = plan.request;
            confirmation.plan_only = false;
            confirmation.plan_token = Some(token.clone());
            let error = ops.submit(&confirmation).await.unwrap_err();
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
            assert!(error.message.contains("manifest changed"), "{error}");
            assert!(
                ops.plans
                    .as_ref()
                    .unwrap()
                    .peek(&token, spacedeck::plan::now_secs())
                    .is_ok()
            );
            assert_eq!(ops.transport.ssh().connections_opened(), 0);
            let _ = std::fs::remove_dir_all(state);
        }

        #[tokio::test]
        async fn native_submit_confirmation_starts_once_and_duplicate_is_refused() {
            use std::sync::Arc;
            use std::sync::atomic::{AtomicUsize, Ordering};
            use std::time::Duration;

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let accepted = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&accepted);
            let accept_task = tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    count.fetch_add(1, Ordering::SeqCst);
                    drop(stream);
                }
            });
            let transport = SshTransport::new(
                SshConfigFile::parse(&format!("Host edge\n  HostName 127.0.0.1\n  Port {port}\n")),
                "nobody".to_owned(),
            )
            .with_connect_timeout(Duration::from_millis(50))
            .with_handshake_timeout(Duration::from_millis(50));
            let (ops, state) = native_plan_ops_with_local_authority("duplicate", transport);

            let mut request = SubmitRequest::text(PLAN_MANIFEST, "");
            request.plan_only = true;
            let plan = match ops.submit(&request).await.unwrap() {
                super::super::Gated::Plan(plan) => plan,
                super::super::Gated::Completed(_) => panic!("plan-only submit executed"),
            };
            let token = plan.token.clone();
            let mut confirmation = plan.request;
            confirmation.plan_only = false;
            confirmation.plan_token = Some(token);

            let first = ops.submit(&confirmation).await;
            assert!(
                first.is_err(),
                "the fake SSH endpoint cannot execute a submit: {first:?}"
            );
            tokio::time::timeout(Duration::from_secs(1), async {
                while accepted.load(Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the first confirmation should reach the fake endpoint: {}",
                    first
                        .as_ref()
                        .err()
                        .map_or_else(String::new, ToString::to_string)
                )
            });
            let started = accepted.load(Ordering::SeqCst);
            let second = ops.submit(&confirmation).await.unwrap_err();
            assert_eq!(second.kind, super::super::OpsErrorKind::Refused);
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(
                accepted.load(Ordering::SeqCst),
                started,
                "a duplicate confirmation must not start another external operation"
            );

            accept_task.abort();
            let _ = std::fs::remove_dir_all(state);
        }

        #[tokio::test]
        async fn a_native_tokened_submit_without_an_authority_is_refused_before_transport() {
            let (ops, state) = native_plan_ops_with_transport(
                "token-authority-required",
                SshTransport::new(SshConfigFile::default(), "nobody".to_owned()),
            );
            assert!(ops.config.token_authority.is_none());
            let request = SubmitRequest::text(PLAN_MANIFEST, "tokened-without-authority");
            let error = ops.submit(&request).await.unwrap_err();
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
            assert!(
                error.message.contains(
                    "manifest submissions require the configured coordinated-run authority"
                ),
                "{error}"
            );
            assert_eq!(
                ops.transport.ssh().connections_opened(),
                0,
                "a refused token claim must not open a connection or launch anything"
            );
            let _ = std::fs::remove_dir_all(state);
        }

        #[tokio::test]
        async fn a_native_untokened_submit_without_an_authority_is_refused_before_transport() {
            let (ops, state) = native_plan_ops_with_transport(
                "untokened",
                SshTransport::new(SshConfigFile::default(), "nobody".to_owned()),
            );
            assert!(ops.config.token_authority.is_none());

            let request = SubmitRequest::text(PLAN_MANIFEST, "");
            let error = ops.submit(&request).await.unwrap_err();
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
            assert!(
                error.message.contains("coordinated-run authority"),
                "{error}"
            );
            assert_eq!(
                ops.transport.ssh().connections_opened(),
                0,
                "an uncoordinated submission must stop before transport"
            );
            let _ = std::fs::remove_dir_all(state);
        }

        #[tokio::test]
        async fn a_native_submit_with_a_relative_authority_root_is_refused_before_transport() {
            let dir = spacedeck_test_support::scratch_root().join(format!(
                "spacedeck-tui-relative-authority-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let config_text = "[hosts.edge]\nstate_root = \"relative/state\"\n\
                               \n[token_authority]\nlocator = \"edge\"\n\
                               machine_id = \"fixture-machine\"\nnamespace = \"fixture\"\n";
            let (config, inventory) = Inventory::from_toml(config_text).unwrap();
            let transport = SshTransport::new(SshConfigFile::default(), "nobody".to_owned());
            let mut ops = NativeOps::new_with_ledger(config, inventory, transport, None).unwrap();
            ops.plans = Some(spacedeck::plan::PlanStore::at(&dir));
            ops.audit = None;

            let error = ops
                .submit(&SubmitRequest::text(PLAN_MANIFEST, ""))
                .await
                .unwrap_err();
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
            assert!(
                error.message.contains("state_root is not absolute"),
                "{error}"
            );
            assert_eq!(ops.transport.ssh().connections_opened(), 0);
            let _ = std::fs::remove_dir_all(dir);
        }

        async fn assert_duplicate_resume(ops: &NativeOps) {
            let manifest = spacedeck::manifest::Manifest::from_toml(PLAN_MANIFEST).unwrap();
            let planned = manifest.expand(16).unwrap();
            let make_resume = |token: String| PreparedResume {
                request: ResumeRequest {
                    manifest_id: "native-plan".to_owned(),
                    run_id: None,
                    on: None,
                    plan_only: false,
                    plan_token: Some(token),
                },
                found: spacedeck::schedule::Resumption {
                    found_on: "edge".to_owned(),
                    manifest: manifest.clone(),
                    planned: planned.clone(),
                    existing: Vec::new(),
                    liveness_errors: std::collections::BTreeMap::new(),
                    remaining: Vec::new(),
                    hosts: Vec::new(),
                    observation_hosts: Vec::new(),
                    host_sets: std::collections::BTreeMap::new(),
                    max_parallel: 1,
                    unread_excluded: Vec::new(),
                },
                coordinated: None,
                search_expression: "edge".to_owned(),
                names: vec!["edge".to_owned()],
                jobs: Vec::new(),
                summary: "native plan fixture".to_owned(),
            };
            let resume_prepared = make_resume(String::new());
            let resume_payload = ops
                .resume_approval_payload(&resume_prepared.request, &resume_prepared)
                .unwrap();
            let resume_token = ops
                .make_bound_plan(
                    &NativePlanBinding {
                        action: "resume".to_owned(),
                        summary: "native plan fixture".to_owned(),
                        on: "edge".to_owned(),
                        argv: vec!["native-plan".to_owned()],
                        hosts: vec!["edge".to_owned()],
                        payload: resume_payload,
                    },
                    resume_prepared.request.clone(),
                )
                .unwrap()
                .token;
            assert!(matches!(
                Box::pin(ops.execute_resume(make_resume(resume_token.clone())))
                    .await
                    .unwrap(),
                super::super::Gated::Completed(super::super::ResumeAnswer::Preview(_))
            ));
            let error = Box::pin(ops.execute_resume(make_resume(resume_token)))
                .await
                .unwrap_err();
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
        }

        async fn assert_duplicate_sync(ops: &NativeOps) {
            let profile = ops.config.sync.get("push").unwrap().clone();
            let make_sync = || PreparedSync {
                profile: profile.clone(),
                expression: "edge".to_owned(),
                hosts: Vec::new(),
                names: Vec::new(),
                transfers: Vec::new(),
                summary: "native plan fixture".to_owned(),
            };
            let make_sync_request = |token: String| SyncRequest {
                profile: "push".to_owned(),
                on: None,
                plan_only: false,
                plan_token: Some(token),
            };
            let sync_prepared = make_sync();
            let sync_request = SyncRequest::new("push");
            let sync_payload = ops
                .sync_approval_payload(&sync_request, &sync_prepared)
                .unwrap();
            let sync_token = ops
                .make_bound_plan(
                    &NativePlanBinding {
                        action: "sync".to_owned(),
                        summary: "native plan fixture".to_owned(),
                        on: "edge".to_owned(),
                        argv: vec!["push".to_owned()],
                        hosts: Vec::new(),
                        payload: sync_payload,
                    },
                    sync_request,
                )
                .unwrap()
                .token;
            assert!(matches!(
                ops.execute_sync(&make_sync_request(sync_token.clone()), make_sync())
                    .await
                    .unwrap(),
                super::super::Gated::Completed(_)
            ));
            let error = ops
                .execute_sync(&make_sync_request(sync_token.clone()), make_sync())
                .await
                .unwrap_err();
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused);
        }

        #[tokio::test]
        async fn native_resume_and_sync_duplicate_confirmations_are_refused() {
            let (ops, state) = native_plan_ops("duplicate-empty");
            Box::pin(assert_duplicate_resume(&ops)).await;
            assert_duplicate_sync(&ops).await;
            assert_eq!(ops.transport.ssh().connections_opened(), 0);
            let _ = std::fs::remove_dir_all(state);
        }

        #[test]
        fn native_job_host_cache_keeps_positive_bindings_bounded() {
            let mut cache = JobHostCache::default();
            let mut ids = Vec::new();
            for index in 0..=MAX_JOB_HOST_CACHE_ENTRIES {
                let id = spacedeck::job::JobId::mint();
                cache.insert(id.clone(), format!("host-{index}"));
                ids.push(id);
            }

            assert_eq!(cache.hosts.len(), MAX_JOB_HOST_CACHE_ENTRIES);
            assert!(!cache.hosts.contains_key(&ids[0]));
            assert_eq!(
                cache.hosts.get(ids.last().unwrap()),
                Some(&format!("host-{MAX_JOB_HOST_CACHE_ENTRIES}"))
            );
        }

        #[test]
        fn unavailable_native_lookup_keeps_transport_evidence_typed() {
            let id = spacedeck::job::JobId::mint();
            let evidence = spacedeck::ops::JobLookupEvidence {
                queried: 2,
                answered: 1,
                failed: 1,
                failures: vec![spacedeck::ops::JobLookupFailure {
                    host: "ghost".to_owned(),
                    kind: spacedeck::ops::FleetErrorKind::Transport,
                    retryable: true,
                    message: "connection timed out".to_owned(),
                    truncated: false,
                }],
                omitted_failures: 0,
            };
            let error = evidence.unavailable_error(&id.to_string());

            assert_eq!(error.kind, super::super::OpsErrorKind::Transport);
            assert!(error.retryable);
            assert_eq!(error.host.as_deref(), Some("ghost"));
            assert!(error.message.contains("ghost"));
            assert!(error.message.contains("connection timed out"));
        }

        #[tokio::test]
        async fn configured_read_concurrency_bounds_mock_fanout() {
            use std::sync::Arc;
            use std::sync::atomic::{AtomicUsize, Ordering};

            let (config, inventory) = Inventory::from_toml(
                r"
[defaults]
max_concurrent = 2

[hosts.a]
[hosts.b]
[hosts.c]
[hosts.d]
",
            )
            .unwrap();
            let ops = NativeOps::new_with_ledger(
                config,
                inventory,
                SshTransport::from_user_config("nobody".to_owned()),
                None,
            )
            .unwrap();
            let current = Arc::new(AtomicUsize::new(0));
            let peak = Arc::new(AtomicUsize::new(0));
            let hosts = ops.hosts.clone();
            let concurrency = ops.read_concurrency();

            let answers = spacedeck::fanout::for_each_host(&hosts, concurrency, |_| {
                let current = Arc::clone(&current);
                let peak = Arc::clone(&peak);
                async move {
                    let now = current.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    current.fetch_sub(1, Ordering::SeqCst);
                }
            })
            .await;

            assert_eq!(answers.len(), hosts.len());
            assert_eq!(peak.load(Ordering::SeqCst), 2);
        }

        /// Two hosts, one of them somewhere commands must not be run.
        const INVENTORY: &str = r#"
[limits]
max_hosts_per_op = 1

[hosts.edge]
[hosts.login]
tags = ["no-exec"]
"#;

        fn ops() -> NativeOps {
            let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
            // No connection is opened by construction, and none should be
            // opened by the calls below — the refusals happen first.
            let transport = SshTransport::from_user_config("nobody".to_owned());
            NativeOps::new_with_ledger(config, inventory, transport, None).unwrap()
        }

        #[test]
        fn attach_hands_each_session_to_the_multiplexer_it_was_listed_under() {
            // The row knows its backend; the argv used to ignore it and run
            // zellij for every session, so `a` on a tmux row failed on the
            // target with a zellij error about a session it never had.
            let ops = ops();
            let tmux = ops.attach_argv("edge", "run", "tmux").unwrap();
            assert_eq!(tmux.last().unwrap(), "tmux attach -t '=run'");
            let zellij = ops.attach_argv("edge", "run", "zellij").unwrap();
            assert_eq!(zellij.last().unwrap(), "zellij attach 'run'");
            // A backend this build cannot name is refused, not guessed.
            assert!(ops.attach_argv("edge", "run", "screen").is_none());
        }

        #[tokio::test]
        async fn the_run_view_refuses_a_no_exec_host_like_every_other_face() {
            // The Run view is a fan-out with a text box in front of it. It
            // reaches the same fleet a shell does, so "it is only a view" is
            // not a reason for it to have a different blast radius — and for a
            // while it had neither this rail nor the next one.
            let error = ops()
                .run("login", &["true".to_owned()], None, &[])
                .await
                .expect_err("a no-exec host must be refused");
            assert!(error.message.contains("login"), "{error}");
            assert!(error.message.contains("no-exec"), "{error}");
        }

        #[tokio::test]
        async fn the_run_view_obeys_the_blast_radius_cap() {
            let error = ops()
                .run("edge,login", &["true".to_owned()], None, &[])
                .await
                .expect_err("two hosts against a cap of one must be refused");
            assert!(
                error.message.contains('2') && error.message.contains('1'),
                "{error}"
            );
        }

        async fn wait_for_pid_file(path: &std::path::Path) -> u32 {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while !path.exists() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "native watch did not start its transfer"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            std::fs::read_to_string(path)
                .unwrap()
                .trim()
                .parse::<u32>()
                .unwrap()
        }

        async fn wait_for_pid_exit(pid: u32) {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
            while std::process::Command::new("kill")
                .args(["-0", &pid.to_string()])
                .status()
                .is_ok_and(|status| status.success())
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "native watch stop returned while its transfer was still alive"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }

        #[tokio::test]
        async fn stopping_a_native_sync_watch_reaps_its_active_transfer() {
            use std::sync::Arc;
            use std::time::{Duration, Instant};

            let (config, inventory) = Inventory::from_toml("[hosts.edge]\n").unwrap();
            let ops = NativeOps::new_with_ledger(
                config,
                inventory,
                SshTransport::from_user_config("nobody".to_owned()),
                None,
            )
            .unwrap();
            let operation_id = "native-watch-cancel".to_owned();
            let control_id = super::WatchControlId::new("native-watch-control").unwrap();
            let request = super::WatchStartRequest {
                control_id: control_id.clone(),
                spec: super::WatchSpec::Sync(spacedeck::ops::SyncWatchSpec {
                    profile: "test".to_owned(),
                    on: None,
                }),
                plan_only: false,
                plan_token: None,
                snapshot: None,
            };
            let dir = spacedeck_test_support::scratch_root().join(format!(
                "spacedeck-native-watch-{}-{}",
                std::process::id(),
                operation_id
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let pid_file = dir.join("pid");
            let command = format!("echo $$ > {}; exec sleep 30", pid_file.to_string_lossy());
            let transfer = spacedeck::sync::Transfer {
                host: "edge".to_owned(),
                argv: vec!["sh".to_owned(), "-c".to_owned(), command],
                destination: String::new(),
                destination_is_remote: true,
                mkpath: false,
                local: None,
            };
            let profile = spacedeck::sync::SyncProfile::copy(
                "@all",
                vec!["source".to_owned()],
                "/destination",
            );
            let status = Arc::new(std::sync::Mutex::new(NativeWatchStatus {
                kind: super::WatchKind::Sync,
                lifecycle: super::WatchLifecycle::Starting,
                deadline: Instant::now() + Duration::from_secs(60),
                error: None,
                snapshot: None,
                events: super::WatchEventLog::default(),
            }));
            let (cancel, _receiver) = tokio::sync::watch::channel(false);
            ops.watches.lock().unwrap().insert(
                operation_id.clone(),
                NativeWatch {
                    control_id: control_id.clone(),
                    request: request.clone(),
                    status: Arc::clone(&status),
                    cancel: cancel.clone(),
                },
            );
            ops.spawn_watch_worker(
                request,
                &status,
                cancel,
                Vec::new(),
                Some((profile, Vec::new(), vec![dir.clone()], vec![transfer])),
                None,
            );

            let pid = wait_for_pid_file(&pid_file).await;
            let stop = ops
                .watch_stop(&super::WatchControlRequest {
                    operation_id,
                    control_id,
                })
                .await
                .unwrap();
            assert_eq!(stop.lifecycle, super::WatchLifecycle::Detached);

            wait_for_pid_exit(pid).await;
            let _ = std::fs::remove_dir_all(dir);
        }

        #[tokio::test]
        async fn a_cancelled_native_gang_watch_detaches_without_touching_ranks() {
            use std::sync::Arc;
            use std::time::{Duration, Instant};

            let (config, inventory) = Inventory::from_toml("[hosts.edge]\n").unwrap();
            let ops = NativeOps::new_with_ledger(
                config,
                inventory,
                SshTransport::from_user_config("nobody".to_owned()),
                None,
            )
            .unwrap();
            let snapshot = super::GangWatchSnapshot {
                manifest_id: "gang-1".to_owned(),
                run_id: None,
                found_on: "edge".to_owned(),
                members: vec![spacedeck::ops::GangWatchMember {
                    job_id: "job-1".to_owned(),
                    host: "edge".to_owned(),
                    rank: Some(0),
                }],
                policy: spacedeck::ops::WatchPolicy::Kill,
                grace_secs: 1,
            };
            let status = Arc::new(std::sync::Mutex::new(NativeWatchStatus {
                kind: super::WatchKind::Gang,
                lifecycle: super::WatchLifecycle::Starting,
                deadline: Instant::now() + Duration::from_secs(60),
                error: None,
                snapshot: Some(snapshot.clone()),
                events: super::WatchEventLog::default(),
            }));
            // A pre-cancelled controller must detach before its first poll. If
            // it reached the transport, this test would try to contact the
            // fixture host and the detached-workload guarantee would be false.
            let (_cancel, receiver) = tokio::sync::watch::channel(true);
            let result = NativeWatchWorker::run_gang(
                Arc::clone(&ops.transport),
                Arc::clone(&ops.contexts),
                ops.hosts.clone(),
                snapshot,
                Duration::from_secs(2),
                Arc::clone(&status),
                receiver,
            )
            .await;
            assert_eq!(result, Ok(super::WatchLifecycle::Detached));
            let (events, _) = status.lock().unwrap().events.snapshot();
            assert_eq!(
                events
                    .iter()
                    .map(|event| event.kind.as_str())
                    .collect::<Vec<_>>(),
                vec!["attached", "detached"]
            );
        }
    }
}

#[cfg(feature = "native")]
pub use native::NativeOps;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::gpu_process_rows;
    use spacedeck::telemetry::{GpuProcess, HostSample};

    #[test]
    fn note_warnings_round_trip_and_stay_absent_without_any() {
        let note = "watch the Jobs tab for live status".to_owned();
        assert_eq!(super::note_with_warnings(note.clone(), &[]), note);
        assert_eq!(super::note_warnings(&note), None);
        let warned =
            super::note_with_warnings(note, &["first on a".to_owned(), "second on b".to_owned()]);
        assert_eq!(
            warned,
            "watch the Jobs tab for live status; warning: first on a; warning: second on b"
        );
        assert_eq!(
            super::note_warnings(&warned),
            Some("warning: first on a; warning: second on b")
        );
    }

    /// The methods `FleetOps` defaults to a refusal, and the backends that
    /// answer them for real.
    ///
    /// The audit's finding was that a defaulted method drifts without the
    /// compiler noticing: add one, implement it in the native backend, forget
    /// the HTTP one, and the cockpit silently says "not available from this
    /// backend" forever. Requiring all of them is the wrong fix — the two
    /// backends have genuinely different reach, and stubs nobody reads are
    /// worse than a refusal that is read. So the census is written down, and
    /// changing it is a deliberate edit rather than an omission.
    const DEFAULTED: &[&str] = &[
        "free_slots",
        "ping",
        "host_detail",
        "job_detail",
        "sessions",
        "peek",
        "history",
        "submit",
        "resume",
        "sync",
        "watch_start",
        "watch_heartbeat",
        "watch_status",
        "watch_stop",
        "wake",
        "idle_gpus",
        "ledger",
        "checks",
        "plans",
        "revoke_plan",
        "propose_host",
    ];

    /// What the HTTP backend deliberately leaves refused, and why.
    ///
    /// Proposing a host reads the operator's own `~/.ssh/config`, which is a
    /// file on the machine holding the keys and not on the one holding the
    /// browser.
    const HTTP_LEAVES_REFUSED: &[&str] = &["propose_host"];

    /// The trait's own text, read as text.
    ///
    /// A test in the style of the server's route census: the source is the
    /// only place the defaults exist, so the source is what is read.
    fn defaulted_in_source() -> Vec<String> {
        let source = include_str!("ops.rs");
        let trait_start = source
            .find("pub trait FleetOps")
            .expect("the trait is in this file");
        let trait_end = source[trait_start..].find("\n}\n").expect("the trait ends") + trait_start;
        source[trait_start..trait_end]
            .split("\n    fn ")
            .skip(1)
            .filter(|method| {
                method.contains("OpsError::unsupported(")
                    // Explicit browser values are a separate capability. The
                    // native backend deliberately keeps the name-only path,
                    // so these defaults are not part of its refusal census.
                    && !method.starts_with("run_with_explicit_environment")
                    && !method.starts_with("confirm_run_with_explicit_environment")
            })
            .map(|method| {
                method
                    .split(['<', '('])
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .to_owned()
            })
            .collect()
    }

    #[cfg(feature = "native")]
    async fn watch_refusals(ops: &dyn super::FleetOps) -> Vec<(&'static str, super::OpsError)> {
        vec![
            (
                "watch_start",
                ops.watch_start(&super::WatchStartRequest {
                    control_id: super::WatchControlId::new("control-id-12345678")
                        .expect("control id"),
                    spec: super::WatchSpec::Sync(super::SyncWatchSpec {
                        profile: "p".to_owned(),
                        on: None,
                    }),
                    plan_only: false,
                    plan_token: None,
                    snapshot: None,
                })
                .await
                .expect_err("refused"),
            ),
            (
                "watch_heartbeat",
                ops.watch_heartbeat(
                    &super::WatchControlRequest::new(
                        "operation",
                        super::WatchControlId::new("control-id-12345678").expect("control id"),
                    )
                    .expect("control request"),
                )
                .await
                .expect_err("refused"),
            ),
            (
                "watch_status",
                ops.watch_status(
                    &super::WatchControlRequest::new(
                        "operation",
                        super::WatchControlId::new("control-id-12345678").expect("control id"),
                    )
                    .expect("control request"),
                )
                .await
                .expect_err("refused"),
            ),
            (
                "watch_stop",
                ops.watch_stop(
                    &super::WatchControlRequest::new(
                        "operation",
                        super::WatchControlId::new("control-id-12345678").expect("control id"),
                    )
                    .expect("control request"),
                )
                .await
                .expect_err("refused"),
            ),
        ]
    }

    /// Every refusal a backend gives for something it cannot do, checked as a
    /// contract rather than as a sentence.
    ///
    /// The `Transport` conformance suite's shape: one function that any
    /// implementation can be run through, so a second backend inherits the
    /// checks instead of restating them.
    #[cfg(feature = "native")]
    async fn conformance_a_refusal_is_typed_as_one(ops: &dyn super::FleetOps) {
        let mut refusals: Vec<(&str, super::OpsError)> = vec![
            ("free_slots", ops.free_slots().await.expect_err("refused")),
            ("ping", ops.ping("h").await.expect_err("refused")),
            (
                "host_detail",
                ops.host_detail("h").await.expect_err("refused"),
            ),
            (
                "job_detail",
                ops.job_detail("j").await.expect_err("refused"),
            ),
            ("sessions", ops.sessions().await.expect_err("refused")),
            ("peek", ops.peek("h", "s").await.expect_err("refused")),
            ("history", ops.history().await.expect_err("refused")),
            (
                "submit",
                ops.submit(&super::SubmitRequest::text("m", "t"))
                    .await
                    .expect_err("refused"),
            ),
            (
                "resume",
                ops.resume(&super::ResumeRequest::new("m"))
                    .await
                    .expect_err("refused"),
            ),
            (
                "sync",
                ops.sync(&super::SyncRequest::new("p"))
                    .await
                    .expect_err("refused"),
            ),
            (
                "wake",
                ops.wake(&super::WakeRequest::new("h"))
                    .await
                    .expect_err("refused"),
            ),
            ("idle_gpus", ops.idle_gpus().await.expect_err("refused")),
            ("ledger", ops.ledger().await.expect_err("refused")),
            ("checks", ops.checks().await.expect_err("refused")),
            ("plans", ops.plans().await.expect_err("refused")),
            (
                "revoke_plan",
                ops.revoke_plan("tok").await.expect_err("refused"),
            ),
            (
                "propose_host",
                ops.propose_host("a").await.expect_err("refused"),
            ),
        ];
        refusals.extend(watch_refusals(ops).await);
        assert_eq!(refusals.len(), DEFAULTED.len());
        for (name, error) in refusals {
            assert_eq!(
                error.kind,
                super::OpsErrorKind::Unsupported,
                "{name}: a backend that cannot do a thing says so as Unsupported"
            );
            assert!(
                !error.retryable,
                "{name}: asking a backend twice for something it cannot do is still no"
            );
            assert!(
                !error.message.is_empty(),
                "{name}: a refusal a person cannot read is not a refusal"
            );
        }
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn a_backend_that_takes_the_defaults_refuses_in_one_voice() {
        conformance_a_refusal_is_typed_as_one(&super::CannedOps::default()).await;
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn canned_logs_resume_mid_character_without_panicking() {
        // Offsets are bytes, and a byte offset can land inside a multi-byte
        // character; slicing there panicked. The canned backend skips forward
        // to the next character rather than answer half of one.
        use super::FleetOps as _;
        let mut ops = super::CannedOps::default();
        ops.logs.insert("job".to_owned(), "λx".to_owned());
        let len = "λx".len() as u64;
        let mid = ops.logs("job", 1, false).await.unwrap();
        assert_eq!(mid.text, "x");
        assert_eq!(mid.next_offset, len);
        assert_eq!(ops.logs("job", 0, false).await.unwrap().text, "λx");
        assert_eq!(ops.logs("job", 2, false).await.unwrap().text, "x");
        assert_eq!(ops.logs("job", 99, false).await.unwrap().text, "");
    }

    #[test]
    fn every_defaulted_method_is_in_the_census() {
        assert_eq!(defaulted_in_source(), DEFAULTED);
    }

    #[test]
    fn the_native_backend_answers_every_defaulted_method_for_real() {
        let source = include_str!("ops.rs");
        let native = &source[source
            .find("impl FleetOps for NativeOps")
            .expect("the native backend is in this file")..];
        for method in DEFAULTED {
            assert!(
                native.contains(&format!("fn {method}")),
                "the native backend leaves {method} refused, which is not what it is for"
            );
        }
    }

    #[test]
    fn the_http_backend_answers_every_defaulted_method_it_can_reach() {
        let source = include_str!("remote.rs");
        let http = &source[source
            .find("impl FleetOps for HttpOps")
            .expect("the HTTP backend is in that file")..];
        for method in DEFAULTED {
            let implemented = http.contains(&format!("fn {method}"));
            let excused = HTTP_LEAVES_REFUSED.contains(method);
            assert!(
                implemented != excused,
                "{method}: the HTTP backend and HTTP_LEAVES_REFUSED disagree; \
                 implement it or say here why it stays refused"
            );
        }
    }

    #[test]
    fn the_detail_pane_names_who_is_holding_each_card() {
        let sample = HostSample {
            host: "lab01".to_owned(),
            reachable: true,
            gpu_processes: 2,
            processes: vec![
                GpuProcess {
                    gpu: Some(0),
                    pid: 4021,
                    user: Some("kwame".to_owned()),
                    command: "/opt/conda/bin/python".to_owned(),
                    memory_mb: Some(2400),
                },
                // The owner `ps` would not say, which is exactly the case this
                // exists for: another user's process on a shared machine.
                GpuProcess {
                    gpu: Some(1),
                    pid: 991,
                    user: None,
                    command: "python".to_owned(),
                    memory_mb: None,
                },
            ],
            ..HostSample::default()
        };
        let rows = gpu_process_rows(&sample);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, "gpu 0 pid 4021");
        assert!(rows[0].1.contains("kwame"), "{rows:?}");
        assert!(rows[0].1.contains("2400 MiB"), "{rows:?}");
        assert_eq!(rows[1].0, "gpu 1 pid 991");
        assert!(rows[1].1.starts_with("? ?"), "{rows:?}");
    }

    #[test]
    fn a_host_with_nothing_on_its_cards_adds_no_rows() {
        // What makes this safe to call for every host: a GPU-less machine is a
        // first-class member of the fleet and its detail pane says nothing
        // about GPUs at all.
        let sample = HostSample {
            host: "vps1".to_owned(),
            reachable: true,
            ..HostSample::default()
        };
        assert!(gpu_process_rows(&sample).is_empty());
    }
}
