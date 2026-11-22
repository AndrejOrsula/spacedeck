use std::collections::BTreeMap;

#[cfg(not(target_arch = "wasm32"))]
use futures::future::BoxFuture;
#[cfg(target_arch = "wasm32")]
use futures::future::LocalBoxFuture;
use spacedeck::contract::{HostResult, StreamEvent, Summary};
use spacedeck::job::{JobStatus, LifecycleEvent};
use spacedeck::job_diagnostics::TelemetryContext;
use spacedeck::manifest::JobPreview;
use spacedeck::recovery::CapacityPolicy;
use std::sync::mpsc;

#[cfg(any(feature = "native", feature = "http"))]
use super::OpsError;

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
    /// Older servers omit this field.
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
    pub events: Vec<LifecycleEvent>,
    /// Journal lines nothing could read.
    #[serde(default)]
    pub events_skipped: usize,
    /// Historical observations from this face's selected telemetry ring.
    ///
    /// This is diagnostic context only: it does not attribute host usage to
    /// this job or change the recorded lifecycle state.
    #[serde(default)]
    pub telemetry_context: Option<TelemetryContext>,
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

/// A jobs listing, the hosts it could not poll, and any hosts whose retained
/// jobs could not be pruned.
///
/// Retention warnings are separate from readable rows and unreachable-host
/// counts: a host can answer with jobs even when cleanup on that host failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobListing {
    /// Readable job rows and hosts that did not answer.
    pub listing: Listing<JobRow>,
    /// Which hosts `listing.unreachable` counts, each with why.
    ///
    /// The count alone said the table was incomplete and not where to look.
    /// Empty when every host answered, and from a server that predates the
    /// `GET /api/v1/jobs` `unreachable` array and sends only the count.
    pub unreachable_hosts: Vec<CancelUnreachable>,
    /// Hosts where retention cleanup failed.
    pub retention_warnings: Vec<String>,
}

/// A session listing and the hosts it could not ask.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionListing {
    /// Readable session rows and how many hosts did not answer.
    pub listing: Listing<SessionRow>,
    /// Which hosts `listing.unreachable` counts, each with why.
    ///
    /// Empty when every host answered, and from a server that predates the
    /// `GET /api/v1/sessions` `unreachable` array and sends only the count.
    pub unreachable_hosts: Vec<CancelUnreachable>,
}

impl From<Listing<SessionRow>> for SessionListing {
    fn from(listing: Listing<SessionRow>) -> Self {
        Self {
            listing,
            unreachable_hosts: Vec::new(),
        }
    }
}

impl From<Listing<JobRow>> for JobListing {
    fn from(listing: Listing<JobRow>) -> Self {
        Self {
            listing,
            unreachable_hosts: Vec::new(),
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

    /// Refuses a submit whose plan flag, plan token and run ID do not belong
    /// together. `plan_with_token` is the data source's refusal for a plan
    /// request that also carries a plan token.
    #[cfg(any(feature = "native", feature = "http"))]
    pub(crate) fn check_plan_fields(&self, plan_with_token: &'static str) -> Result<(), OpsError> {
        if self.plan_only && self.plan_token.is_some() {
            return Err(OpsError::refused(plan_with_token));
        }
        if self.run_id.is_some() && self.plan_token.is_none() {
            return Err(OpsError::refused(
                "a submit run ID is accepted only while confirming its plan",
            ));
        }
        if self.plan_token.is_some() && self.run_id.is_none() {
            return Err(OpsError::refused(
                "the coordinated run ID from the submit plan is required for confirmation",
            ));
        }
        Ok(())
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
    pub jobs: Option<Vec<JobPreview>>,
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
///
/// A jobs listing names the hosts it could not poll in the same row
/// ([`JobListing::unreachable_hosts`]), as `jobs --json` and
/// `GET /api/v1/jobs` send it in their `unreachable` array.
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

/// A failed listing's sentence, followed by the hosts that did not answer.
///
/// A listing no host answered is an error, so it has no rows to carry the
/// names in. At most two hosts are named and each reason is cut, since the
/// sentence lands on one status line.
#[must_use]
pub fn name_unanswered(message: &str, hosts: &[CancelUnreachable]) -> String {
    const NAMED: usize = 2;
    const HOST_CHARS: usize = 24;
    const ERROR_CHARS: usize = 64;

    /// One line of at most `limit` characters; a poll error may span lines.
    fn cut(text: &str, limit: usize) -> String {
        let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
        if line.chars().count() <= limit {
            line
        } else {
            let kept: String = line.chars().take(limit - 1).collect();
            format!("{kept}…")
        }
    }

    if hosts.is_empty() {
        return message.to_owned();
    }
    let mut named: Vec<String> = hosts
        .iter()
        .take(NAMED)
        .map(|host| {
            format!(
                "{}: {}",
                cut(&host.host, HOST_CHARS),
                cut(&host.error, ERROR_CHARS)
            )
        })
        .collect();
    if hosts.len() > NAMED {
        named.push(format!("+{} more", hosts.len() - NAMED));
    }
    format!("{message} — {}", named.join("; "))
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
    /// Older servers omit this field, and an empty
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
    pub relayed: Vec<HostResult>,
    /// Counts of packet and relay outcomes.
    pub summary: Summary,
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

/// The future a [`FleetOps`](crate::ops::FleetOps) method returns.
///
/// `Send` off the web, and not on it. A browser is single-threaded and its
/// `fetch` futures hold `Rc` handles, so requiring `Send` there does not merely
/// fail to help — it makes the WASM implementation impossible to write. This
/// alias is where that difference between the two targets lives, and it is the
/// only place it does.
#[cfg(not(target_arch = "wasm32"))]
pub type OpsFuture<'a, T> = BoxFuture<'a, T>;

/// The future a [`FleetOps`](crate::ops::FleetOps) method returns.
#[cfg(target_arch = "wasm32")]
pub type OpsFuture<'a, T> = LocalBoxFuture<'a, T>;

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
pub type LiveRun = mpsc::Receiver<StreamEvent>;
