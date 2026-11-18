//! The shape of every MCP tool's answer, as a type.
//!
//! Until this module existed each tool returned `Json<Value>` and advertised an
//! `outputSchema` of `{}` — a schema that accepts anything, which is a promise
//! to validate and a refusal to. An agent reading `tools/list` learned the name
//! of every field it could pass in and nothing at all about what came back, so
//! the only way to know the shape of an answer was to make a call and look.
//!
//! Every type here is `Serialize` and `JsonSchema`, so the schema a client
//! validates against is derived from the value the server actually builds.
//! There is no second document to keep in step: rename a field and the
//! published schema renames with it.
//!
//! Two shapes recur and are worth naming before the rest.
//!
//! **[`Gated<T>`]** is what a mutating tool returns: either the plan-then-
//! confirm envelope or the answer. The gate is not an error and not an
//! exception — it is one of the two things a mutating call means — so it is a
//! variant rather than a field that is sometimes there.
//!
//! **`schema`** is on every answer that carried it before, and absent from the
//! plan envelope, which never did. This module changed no wire shape; it only
//! wrote down the shapes that were already being sent.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::Serialize;

use spacedeck::audit::AuditEntry;
use spacedeck::capability::HostCapabilities;
use spacedeck::contract::{ErrorCode, HostResult, HostStatus, SCHEMA, Summary};
use spacedeck::doctor::{Check, Verdict};
use spacedeck::job::{JobId, JobMeta, LifecycleEvent};
use spacedeck::job_diagnostics::TelemetryContext;
use spacedeck::ledger::TallyRow;
use spacedeck::manifest::JobPreview;
use spacedeck::ops::{FleetErrorKind, PingReport};
use spacedeck::recovery::CapacityPolicy;
use spacedeck::ring::IdleHost;
use spacedeck::schedule::{Exclusion, Pick};
use spacedeck::telemetry::HostSample;

/// The contract version every answer carries.
///
/// A function rather than a constant field default, because `serde` has no
/// notion of "always this value" and the tools construct these structs by hand.
#[must_use]
pub fn schema() -> &'static str {
    SCHEMA
}

/// Version advertised by the REST and MCP faces for safety negotiation.
pub const API_VERSION: &str = "spacedeck/http/v1";
/// Version of the private approval binding understood by this server.
pub const APPROVAL_VERSION: &str = "spacedeck/approval/v2";

/// Safety features a caller must negotiate before sending a mutation.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "CapabilitiesFeatures")]
#[allow(clippy::struct_excessive_bools)]
pub struct CapabilitiesFeatures {
    /// Explicit plan-only requests are supported on every mutating seam.
    pub plan_only: bool,
    /// Sync accepts a host set narrowed from the profile endpoint.
    pub narrowed_sync: bool,
    /// Pending plans and history expose safe projections only.
    pub safe_plan_summaries: bool,
    /// Mutating and read answers have typed DTOs.
    pub typed_mutations: bool,
    /// Owned sync and gang watch lifecycles are available.
    pub interactive_watches: bool,
    /// Manifest submit and resume use durable coordinated run identities.
    #[serde(default)]
    pub coordinated_runs: bool,
}

/// REST/MCP capability and version advertisement.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Capabilities")]
pub struct Capabilities {
    /// The answer contract version.
    pub schema: &'static str,
    /// REST API version used for endpoint negotiation.
    pub api_version: &'static str,
    /// Approval binding and public-summary version.
    pub approval_version: &'static str,
    /// Safety features implemented by this server.
    pub features: CapabilitiesFeatures,
}

/// A fresh reachability round trip to one host.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Ping")]
pub struct Ping {
    /// The answer contract version.
    pub schema: &'static str,
    /// Inventory name that was asked.
    pub host: String,
    /// Whether the literal probe completed successfully.
    pub ok: bool,
    /// Whether the literal probe executed on the host at all: true on
    /// success and for a probe that ran and returned a failure, false for
    /// every transport failure — never reached, authentication refused, no
    /// channel, or no answer within the contact `connect_timeout`. The CLI
    /// sorts its `ping` rows into `unreachable` and `failed` on this, as
    /// `run` does.
    pub ran: bool,
    /// Round trip duration in milliseconds. For a host that did not answer,
    /// how long it took to find out.
    pub elapsed_ms: u128,
    /// Which class of failure it was, in the core's coarse vocabulary
    /// (`transport`, `refused`, `not_found`, `unsupported`, `other`); a probe
    /// that did not answer is `transport`. Absent on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Whether asking again could plausibly succeed, as the transport itself
    /// classifies the failure. Absent on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    /// Why the host did not answer. Absent on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl From<PingReport> for Ping {
    fn from(report: PingReport) -> Self {
        Self {
            schema: schema(),
            host: report.host,
            ok: report.ok,
            ran: report.ran,
            elapsed_ms: report.elapsed_ms,
            kind: report.kind.map(|kind| kind_name(kind).to_owned()),
            retryable: report.retryable,
            error: report.error,
        }
    }
}

/// A `FleetErrorKind` as its wire word: the `snake_case` name it serialises
/// to, so the ping row and the error envelope agree on the spelling.
fn kind_name(kind: FleetErrorKind) -> &'static str {
    match kind {
        FleetErrorKind::Unsupported => "unsupported",
        FleetErrorKind::Refused => "refused",
        FleetErrorKind::Transport => "transport",
        FleetErrorKind::NotFound => "not_found",
        FleetErrorKind::Other => "other",
    }
}

/// A fresh reachability round trip to every host of a set.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "PingFleet")]
pub struct PingFleet {
    /// The answer contract version.
    pub schema: &'static str,
    /// One row per host, in the order the host set expanded to.
    pub hosts: Vec<Ping>,
}

/// What a mutating tool answers: the gate, or the thing itself.
///
/// Every untagged answer enum here says `type: "object"` beside its `anyOf`:
/// MCP 2025-06-18 declares a tool's `outputSchema` as an object schema, and
/// the derived root of an untagged enum is `anyOf` alone, which a strict
/// client may reject. Every variant is an object, so it is true.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Gated", extend("type" = "object"))]
#[serde(untagged)]
#[expect(
    clippy::large_enum_variant,
    reason = "PlanRequired keeps its public Rust and serialized shape; submit plans now carry an optional run identity"
)]
pub enum Gated<T> {
    /// The call was expanded, recorded and not performed. Call again with the
    /// token to perform it.
    Plan(PlanRequired),
    /// The call was performed.
    Done(T),
}

/// The plan-then-confirm envelope.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "PlanRequired")]
pub struct PlanRequired {
    /// Always true: it is what distinguishes this from the answer.
    pub confirmation_required: bool,
    /// The one-shot token that authorises the same call again.
    pub plan_token: String,
    /// Unix seconds after which the token is refused.
    pub expires_at: u64,
    /// The verb this plan is for.
    pub action: String,
    /// Coordinated run identity to echo when confirming a submit plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Safe human-readable operation preview; sync includes per-host transfer lines.
    pub summary: String,
    /// Every host the call would reach.
    pub hosts: Vec<String>,
    /// What to do with the token.
    pub next_step: String,
    /// Liveness diagnostics found while preparing a resume plan. Absent for
    /// ordinary plans and when every retained job had definite liveness.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub liveness_errors: Vec<ResumeLivenessError>,
    /// Safe command-only previews for submit and remaining resume work.
    ///
    /// Empty for operations without a manifest command projection. The core
    /// projection excludes environment values, working directories and raw
    /// manifest text.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub jobs: Vec<JobPreview>,
    /// A picked run's choice and exclusions; absent for every other
    /// plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<Placement>,
}

impl PlanRequired {
    /// The plan with a picked run's choice; unchanged without one.
    #[must_use]
    pub fn placed(mut self, pick: Option<&Pick>) -> Self {
        self.placement = pick.and_then(Placement::of);
        self
    }
}

/// The host a `run` with `pick` chose and every host it did not choose, in
/// inventory order: the command line's `placement`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Placement")]
pub struct Placement {
    /// The chosen host's inventory name.
    pub chosen: String,
    /// Each host that was not admitted, with why.
    pub excluded: Vec<SkippedHost>,
}

impl Placement {
    /// A pick that chose a host, as the answer carries it; `None` for one
    /// that chose none, which is a refusal rather than an answer.
    #[must_use]
    pub fn of(pick: &Pick) -> Option<Self> {
        Some(Self {
            chosen: pick.chosen.clone()?,
            excluded: SkippedHost::all(&pick.excluded),
        })
    }
}

/// Safe public projection of a pending approval.
///
/// Private binding material, raw request payloads and secret-bearing manifest
/// text never enter this type. The core plan retains the same public fields,
/// but this DTO keeps the server wire contract structurally independent from
/// the private store representation.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "PlanSummary")]
pub struct PlanSummary {
    /// The answer contract version of the pending plan.
    pub schema: String,
    /// The one-shot token, or a redaction marker for read-only callers.
    pub token: String,
    /// The verb this plan authorises.
    pub action: String,
    /// Human-readable safe summary.
    pub summary: String,
    /// Resolved inventory host names.
    pub hosts: Vec<String>,
    /// Unix seconds when it was minted.
    pub minted_at: u64,
    /// Unix seconds after which it is refused.
    pub expires_at: u64,
}

/// `fleet_status`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "FleetStatus")]
pub struct FleetStatus {
    /// The contract version.
    pub schema: &'static str,
    /// One sample per host, in inventory order. Each GPU may carry an
    /// optional `memory` marker (`supported`, `unsupported` or `unknown`)
    /// beside its unchanged numeric memory fields; `unknown` preserves an
    /// unreadable or malformed sample without turning it into zero. A sample
    /// may also carry the fresh GPU-recovery capacity policy, including its
    /// effective slots and any warning.
    pub hosts: Vec<HostSample>,
    /// The last few activity points per host, as the cockpit draws them.
    pub trends: BTreeMap<String, Vec<Option<u64>>>,
}

/// `gpus_idle`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "GpusIdle")]
pub struct GpusIdle {
    /// The contract version.
    pub schema: &'static str,
    /// The window judged, in seconds.
    pub window_s: u64,
    /// The utilisation at or under which a card counts as idle.
    pub idle_threshold_pct: u32,
    /// One row per host asked about.
    pub results: Vec<IdleHost>,
    /// Ring lines nothing could parse, which every verdict above rests on
    /// fewer samples for.
    pub skipped_lines: usize,
}

/// How many checks landed on each verdict.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "VerdictCounts")]
pub struct VerdictCounts {
    /// Checks that passed.
    pub ok: usize,
    /// Checks that found something worth saying.
    pub warn: usize,
    /// Checks that found something in the way.
    pub fail: usize,
}

/// `doctor`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Doctor")]
pub struct Doctor {
    /// The contract version.
    pub schema: &'static str,
    /// Whether every check passed.
    pub ok: bool,
    /// The worst verdict any check reached.
    pub worst: Verdict,
    /// Every check, in the order they ran.
    pub checks: Vec<Check>,
    /// The verdicts, counted.
    pub summary: VerdictCounts,
}

/// `ledger`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "LedgerAnswer")]
pub struct LedgerAnswer {
    /// The contract version.
    pub schema: &'static str,
    /// How many days back the totals cover.
    pub days: u32,
    /// What the rows are grouped by: `manifest`, `actor` or `host`.
    pub by: String,
    /// The totals, largest first.
    pub totals: Vec<TallyRow>,
    /// How many observed jobs the totals rest on.
    pub jobs: usize,
    /// Ledger lines nothing could parse.
    pub skipped_lines: usize,
}

/// A host that can take work, and how much.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "FreeHost")]
pub struct FreeHost {
    /// Inventory name.
    pub host: String,
    /// Slots not currently leased.
    pub free: u32,
    /// Effective slots available to this host's policy.
    pub capacity: u32,
    /// The observed capacity policy, when recovery facts were available.
    ///
    /// This is optional so older responses remain readable and so an
    /// unreachable host remains represented by [`UnreachableHost`]. The
    /// `capacity` field is the policy's effective value when this is present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_policy: Option<CapacityPolicy>,
    /// Its tags, for a caller deciding between candidates.
    pub tags: Vec<String>,
    /// How many GPUs the inventory declares.
    pub gpus: u32,
    /// Free memory, where the sweep reached it.
    pub mem_available_mb: Option<u64>,
}

/// A host that could not be asked.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "UnreachableHost")]
pub struct UnreachableHost {
    /// Inventory name.
    pub host: String,
    /// Why the question could not be put to it.
    pub unreachable: String,
}

/// One row of `free_slots`: an answer, or the reason there is none.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "SlotCandidate")]
#[serde(untagged)]
pub enum SlotCandidate {
    /// The host answered.
    Free(FreeHost),
    /// The host did not.
    Unreachable(UnreachableHost),
}

/// `free_slots`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "FreeSlots")]
pub struct FreeSlots {
    /// The contract version.
    pub schema: &'static str,
    /// Every host that passed the filters, whether or not it answered.
    pub candidates: Vec<SlotCandidate>,
}

/// One terminal session on one host.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "SessionRow")]
pub struct SessionRow {
    /// Inventory name of the host it is on.
    pub host: String,
    /// Which multiplexer: `zellij` or `tmux`.
    pub backend: String,
    /// The session's name.
    pub name: String,
    /// When it was created, in Unix seconds, where the backend says.
    pub created_unix: Option<u64>,
    /// Whether somebody is attached to it right now.
    pub attached: bool,
    /// How many windows or tabs it holds, where the backend says.
    pub windows: Option<u32>,
    /// Whether it has exited and is only resurrectable.
    pub exited: bool,
}

/// What `list_sessions` could and could not see.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "SessionCounts")]
pub struct SessionCounts {
    /// Sessions returned.
    pub total: usize,
    /// Exited sessions left out, which `include_exited` returns.
    pub exited_hidden: usize,
    /// Hosts that could not be asked.
    pub unreachable: usize,
}

/// `list_sessions`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Sessions")]
pub struct Sessions {
    /// The contract version.
    pub schema: &'static str,
    /// False when the listing reached no host at all: an empty `sessions`
    /// then means "could not look", not "nobody is working". One host
    /// answering with nothing is an answer, and is `true`.
    pub ok: bool,
    /// `unreachable` when the listing reached no host; absent otherwise. With
    /// it the tool result is `isError`, and the listing fields stay beside it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<ErrorCode>,
    /// Why the listing is not an answer, when `code` is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Every session found, host by host.
    pub sessions: Vec<SessionRow>,
    /// Hosts that could not be asked, sorted by name. Absent when every host
    /// answered.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreachable: Vec<CancelUnreachable>,
    /// What was seen and what was not.
    pub summary: SessionCounts,
}

/// `peek_session`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Peek")]
pub struct Peek {
    /// The host the session is on.
    pub host: String,
    /// The contract version.
    pub schema: &'static str,
    /// The session's name.
    pub session: String,
    /// Which multiplexer answered.
    pub backend: String,
    /// What the focused pane is showing.
    pub text: String,
}

/// One rank of a gang, as `job_status` reports it.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "RankRow")]
pub struct RankRow {
    /// The host it landed on.
    pub host: String,
    /// Its job id.
    pub job_id: JobId,
    /// Its rank, where the launch recorded one.
    pub rank: Option<u32>,
    /// The job's tag.
    pub tag: Option<String>,
    /// Its lifecycle state.
    pub status: String,
    /// Why the target could not establish liveness for this job, when known.
    ///
    /// The diagnostic preserves the recorded nonterminal state and occupancy;
    /// it never turns an uncertain observation into a terminal answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness_error: Option<String>,
}

/// `job_status` for a gang.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "GangStatus")]
pub struct GangStatus {
    /// The contract version.
    pub schema: &'static str,
    /// The gang asked about.
    pub gang_id: String,
    /// Every rank found, by rank. A row may carry `liveness_error` when the
    /// target preserved its state but could not establish process liveness.
    pub ranks: Vec<RankRow>,
    /// Always `unsupervised` from this face: supervision is a property of a
    /// live client, and a conversation ends.
    pub supervision: String,
    /// How many hosts could not be polled, so `ranks` may be missing some.
    ///
    /// Always present, as on the manifest and active answers: a gang of four
    /// with two ranks listed beside a nonzero count is "could not look", not
    /// a gang that lost two ranks.
    pub unreachable: usize,
    /// The hosts behind `unreachable`, sorted by name. Absent when every host
    /// was polled.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreachable_hosts: Vec<String>,
}

/// One job of a manifest.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ManifestJobRow")]
pub struct ManifestJobRow {
    /// The host it is on.
    pub host: String,
    /// Its job id.
    pub job_id: JobId,
    /// Durable coordinated run identity, absent on legacy v1 job metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Its tag.
    pub tag: Option<String>,
    /// The matrix point it came from.
    pub axes: BTreeMap<String, String>,
    /// Its lifecycle state.
    pub status: String,
    /// Why the target could not establish liveness for this job, when known.
    ///
    /// Older responses omit this additive field; an uncertain observation
    /// keeps the recorded status and occupancy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness_error: Option<String>,
}

/// `job_status` for a manifest.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ManifestStatus")]
pub struct ManifestStatus {
    /// The contract version.
    pub schema: &'static str,
    /// The manifest asked about.
    pub manifest_id: String,
    /// Every job of it that any host still knows about. A row may carry
    /// `liveness_error` when the target preserved its state but could not
    /// establish process liveness.
    pub jobs: Vec<ManifestJobRow>,
    /// How many hosts could not be read completely, so `jobs` may be missing
    /// some.
    ///
    /// A count, as `GET /api/v1/jobs` carries: an empty `jobs` beside a
    /// nonzero count is "could not look", not "none".
    pub unreachable: usize,
    /// The hosts behind `unreachable`, sorted by name. Absent when every host
    /// was read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreachable_hosts: Vec<String>,
    /// How many retained records on hosts that answered could not be read:
    /// a job directory whose `meta.json` is missing, does not parse, or
    /// carries another schema, and whose poll line does not name another
    /// manifest.
    ///
    /// Each may be a job of this manifest, so `jobs` may be missing it even
    /// with `unreachable` at zero. Always present, as `unreachable` is.
    pub unreadable: usize,
    /// The records behind `unreadable`, sorted by host and job id, with the
    /// directory an operator would look at. Absent when every record was read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreadable_records: Vec<UnreadableRecord>,
}

/// One retained record `job_status` could not read.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "UnreadableRecord")]
pub struct UnreadableRecord {
    /// The host that holds the directory.
    pub host: String,
    /// The directory's job id.
    pub job_id: JobId,
    /// The job directory on that host.
    pub path: String,
}

/// `job_status` for one job.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "JobDetail")]
pub struct JobDetail {
    /// The contract version.
    pub schema: &'static str,
    /// The job asked about.
    pub job_id: JobId,
    /// The host holding it.
    pub host: String,
    /// Its lifecycle state.
    pub status: String,
    /// Why the target could not establish liveness for this job, when known.
    ///
    /// The diagnostic is observational. Terminal records and valid boot
    /// boundaries remain authoritative.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness_error: Option<String>,
    /// The last non-empty line of its stdout, by the ecosystem's convention.
    pub result_line: Option<String>,
    /// When it started, as the supervisor wrote it.
    pub started_at: Option<String>,
    /// When it ended, as the supervisor wrote it.
    pub ended_at: Option<String>,
    /// What the target recorded about it at launch.
    pub meta: Option<JobMeta>,
    /// Historical observations from this server's ring, not job resource attribution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry_context: Option<TelemetryContext>,
    /// At most 20 logical lines and 4 KiB from the job's stderr.
    ///
    /// Absent when unavailable; an empty string is a readable empty log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr_tail: Option<String>,
    /// Whether source bytes or complete lines were omitted from the tail.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stderr_tail_truncated: bool,
    /// The job's lifecycle journal, in file order.
    ///
    /// A diagnostic trail, never an authority: `status`, `result_line` and
    /// the exit code stay the truth, and an event never overrides them.
    /// Absent when the target wrote none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<LifecycleEvent>,
    /// Journal lines nothing could read: not JSON, not an event, or written
    /// for another job. Absent when zero.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub events_skipped: usize,
}

/// `skip_serializing_if` for a count that is only worth a field when it says
/// something.
#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// One running job, as the argument-free `job_status` lists it.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ActiveJobRow")]
pub struct ActiveJobRow {
    /// The host it is on.
    pub host: String,
    /// Its job id.
    pub job_id: JobId,
    /// Its lifecycle state.
    pub status: String,
    /// Coordinated run that owns this job, omitted for legacy jobs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Why the target could not establish liveness for this job, when known.
    ///
    /// The row remains visible with its recorded status and occupancy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness_error: Option<String>,
}

/// `job_status` with no selector: what is active.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ActiveJobs")]
pub struct ActiveJobs {
    /// The contract version.
    pub schema: &'static str,
    /// False when the listing reached no host at all.
    pub ok: bool,
    /// `unreachable` when the listing reached no host; absent otherwise. With
    /// it the tool result is `isError`, and the listing fields stay beside it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<ErrorCode>,
    /// Why the listing is not an answer, when `code` is set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Every job every reachable host is running. A row may carry
    /// `liveness_error` when the target preserved its state but could not
    /// establish process liveness.
    pub active: Vec<ActiveJobRow>,
    /// How many hosts could not be polled.
    ///
    /// The same count `GET /api/v1/jobs` carries in its summary: without it,
    /// a fleet with its only busy host down answered an empty list that
    /// looked complete.
    pub unreachable: usize,
    /// The hosts behind `unreachable`, sorted by name. Absent when every host
    /// was polled.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreachable_hosts: Vec<String>,
    /// Hosts whose retention sweep failed, as `GET /api/v1/jobs` names them.
    pub prune_failed: Vec<String>,
}

/// `job_status`, which answers a different shape per selector.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "JobStatus", extend("type" = "object"))]
#[serde(untagged)]
pub enum JobStatus {
    /// `gang_id` was given.
    Gang(GangStatus),
    /// `manifest_id` was given.
    Manifest(ManifestStatus),
    /// `job_id` was given.
    One(Box<JobDetail>),
    /// Nothing was given.
    Active(ActiveJobs),
}

/// `job_logs`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "JobLogs")]
pub struct JobLogs {
    /// The contract version.
    pub schema: &'static str,
    /// The job.
    pub job_id: JobId,
    /// The host holding it.
    pub host: String,
    /// The slice itself.
    pub text: String,
    /// The offset to ask for next, which is the point of the tool.
    pub next_offset: u64,
    /// How large the log is now.
    pub size: u64,
    /// Which generation of the file this is, so a truncation is visible.
    pub generation: u64,
}

/// One transfer a plan would make.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "PlannedTransfer")]
pub struct PlannedTransfer {
    /// The host.
    pub host: String,
    /// Where the bytes would land.
    pub destination: String,
    /// How many files `rsync --dry-run` would have moved.
    pub would_transfer: Option<u64>,
    /// Whether the bounded `rsync` output was shortened.
    pub truncated: bool,
    /// The exact `rsync` invocation.
    pub argv: Vec<String>,
}

/// `sync_plan`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "SyncPlan")]
pub struct SyncPlan {
    /// The contract version.
    pub schema: &'static str,
    /// The profile.
    pub profile: String,
    /// `push` or `pull`.
    pub direction: String,
    /// Whether the profile opts into creating missing remote destination
    /// parents. Pull profiles retain their historical local-parent behavior.
    #[serde(default)]
    pub mkpath: bool,
    /// The resolved selected hosts, after an optional narrowing.
    pub hosts: Vec<String>,
    /// One planned transfer per host.
    pub transfers: Vec<PlannedTransfer>,
}

/// Hosts that answered the same thing, folded into one row.
///
/// `status`, `error`, `errors`, `retryable` and `stderr` are additive.
/// Without them an unreachable host folded to `{"exit": null, "stdout": ""}` —
/// the same row as a command that ran and printed nothing — while the CLI's
/// `--json` and REST `results[]` rows for the same call said `unreachable`,
/// why, and whether to retry. Hosts fold together when their output, exit
/// code, status and retryability agree; their error sentences name the host,
/// so they are kept by host in `errors` rather than splitting the row.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Fold")]
pub struct Fold {
    /// The hosts, as a rangeset.
    pub hosts: String,
    /// How the hosts' participation ended: `ok`, `failed`, `unreachable` or
    /// `cancelled`, the word the CLI and REST rows use.
    pub status: HostStatus,
    /// The exit code they shared. Absent (`null`) when the command never ran.
    pub exit: Option<i32>,
    /// The standard output they shared.
    pub stdout: String,
    /// The standard error they shared, where a failing command says why.
    /// Omitted when empty.
    ///
    /// `default` beside `skip_serializing_if`: without it `schemars` lists the
    /// field as required, and every fold with an empty stderr — every
    /// unreachable host, and most successes — failed the published schema, so
    /// a validating client discarded the whole `run` answer.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stderr: String,
    /// Why the hosts were not reached, or why the command did not start: the
    /// first host's sentence.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Each host's own sentence, by host, when the hosts in this row gave
    /// different ones. Absent when `error` speaks for all of them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub errors: Option<BTreeMap<String, String>>,
    /// Whether asking again could plausibly succeed, as the transport
    /// classifies the failure. Absent when the command ran: its exit
    /// code is the answer then.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
}

/// `run`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Run")]
pub struct Run {
    /// The contract version.
    pub schema: &'static str,
    /// Whether every host ran it and none failed.
    pub ok: bool,
    /// The answers, folded.
    pub folded: Vec<Fold>,
    /// The counts.
    pub summary: Summary,
    /// The hosts a weekday reservation kept out of the set; absent
    /// when there were none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reserved: Vec<SkippedHost>,
    /// With `pick`, the chosen host and every excluded one; absent
    /// without a pick.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<Placement>,
}

/// A host left out of a `run` before anything was sent to it.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "SkippedHost")]
pub struct SkippedHost {
    /// Inventory host name.
    pub host: String,
    /// Why it was left out.
    pub reason: String,
}

impl SkippedHost {
    /// Every exclusion as the answer carries it.
    #[must_use]
    pub fn all(excluded: &[Exclusion]) -> Vec<Self> {
        excluded
            .iter()
            .map(|e| Self {
                host: e.host.clone(),
                reason: e.reason.clone(),
            })
            .collect()
    }
}

/// `replay` of a `run` record.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ReplayRun")]
pub struct ReplayRun {
    /// The contract version.
    pub schema: &'static str,
    /// Whether every host ran it and none failed.
    pub ok: bool,
    /// The record this repeated.
    pub replay_of: String,
    /// The answers, folded.
    pub folded: Vec<Fold>,
    /// The counts.
    pub summary: Summary,
    /// The hosts a weekday reservation kept out of the set; absent
    /// when there were none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reserved: Vec<SkippedHost>,
}

/// One host's share of a transfer, after it ran.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "TransferResult")]
pub struct TransferResult {
    /// The host.
    pub host: String,
    /// Whether `rsync` and any verification both succeeded.
    pub ok: bool,
    /// `ok`, `failed` or `unreachable`, the word `run` rows use.
    pub status: HostStatus,
    /// Why the transfer failed: ssh's own line for an unreachable host, else
    /// rsync's error output or the verify hook's exit. Absent on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Whether asking again could plausibly succeed: true for an unreachable
    /// host, absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    /// `rsync`'s exit code.
    pub exit: i32,
    /// How many files moved, where `--stats` said.
    pub files: Option<u64>,
    /// Whether the bounded `rsync` output was shortened.
    pub truncated: bool,
    /// Where the bytes landed.
    pub destination: String,
}

/// `copy` and `fetch`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Transfers")]
pub struct Transfers {
    /// The contract version.
    pub schema: &'static str,
    /// Whether every host's transfer succeeded, apart from a source missing
    /// on some hosts but not all.
    pub ok: bool,
    /// `push` or `pull`.
    pub direction: String,
    /// One row per host.
    pub transfers: Vec<TransferResult>,
}

/// One host's share of a profile, after it ran.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "SyncResult")]
pub struct SyncResult {
    /// The host.
    pub host: String,
    /// Whether `rsync` and any verification both succeeded.
    pub ok: bool,
    /// `ok`, `failed` or `unreachable`, the word `run` rows use.
    pub status: HostStatus,
    /// Why the transfer failed: ssh's own line for an unreachable host, else
    /// rsync's error output or the verify hook's exit. Absent on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Whether asking again could plausibly succeed: true for an unreachable
    /// host, absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    /// `rsync`'s exit code.
    pub exit: i32,
    /// How many files moved, where `--stats` said.
    pub files: Option<u64>,
    /// Whether the bounded `rsync` output was shortened.
    pub truncated: bool,
}

/// How a profile's transfers ended.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "SyncCounts")]
pub struct SyncCounts {
    /// Hosts transferred to or from.
    pub total: usize,
    /// Hosts whose transfer succeeded, or whose source was missing while
    /// another host's was not.
    pub ok: usize,
    /// Hosts whose transfer counts against the sync: every host that did not
    /// succeed, except a missing source when some host had one.
    pub failed: usize,
    /// How many of the `failed` hosts could not be reached at all.
    pub unreachable: usize,
    /// Hosts whose only failure was a missing source. They are in `failed`
    /// only when every host's source was missing.
    pub source_absent: usize,
}

/// `sync`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Sync")]
pub struct Sync {
    /// The contract version.
    pub schema: &'static str,
    /// Whether every host's transfer succeeded, apart from a source missing
    /// on some hosts but not all.
    pub ok: bool,
    /// The profile.
    pub profile: String,
    /// `push` or `pull`.
    pub direction: String,
    /// The resolved selected hosts used by this transfer.
    pub hosts: Vec<String>,
    /// One row per host.
    pub results: Vec<SyncResult>,
    /// The counts.
    pub summary: SyncCounts,
}

/// One magic packet this machine sent.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "WakeSent")]
pub struct WakeSent {
    /// The host it was addressed to.
    pub host: String,
    /// Whether the send itself succeeded, which is not whether the host woke.
    pub sent: bool,
    /// Why it did not, where it did not.
    pub error: Option<String>,
}

/// `wake`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Wake")]
pub struct Wake {
    /// The contract version.
    pub schema: &'static str,
    /// Whether the packets went out. A packet sent is not a host awake.
    pub ok: bool,
    /// What this machine sent, and to whom.
    pub sent: Vec<WakeSent>,
    /// What each relay peer answered, where `via` named any.
    pub relayed: Vec<HostResult>,
    /// The relays' counts.
    pub summary: Summary,
}

/// A job that has finished, as `submit` reports it.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "FinishedJob")]
pub struct FinishedJob {
    /// Its job id.
    pub job_id: JobId,
    /// The host it ran on.
    pub host: String,
    /// Its tag.
    pub tag: Option<String>,
    /// How it ended.
    pub status: String,
}

/// A job that is still running.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "RunningJob")]
pub struct RunningJob {
    /// Its job id.
    pub job_id: JobId,
    /// The host it is on.
    pub host: String,
    /// Its tag.
    pub tag: Option<String>,
}

/// A matrix point that no host could take.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "UnplacedJob")]
pub struct UnplacedJob {
    /// Its index in the expansion.
    pub index: usize,
    /// Why it did not fit.
    pub reason: String,
}

/// `submit`, when the idempotency token had already been used.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "AlreadySubmitted")]
pub struct AlreadySubmitted {
    /// The contract version.
    pub schema: &'static str,
    /// Always true: the earlier submit is the outcome.
    pub ok: bool,
    /// Always true, and the field a caller branches on.
    pub idempotent: bool,
    /// The manifest the token belongs to.
    pub manifest_id: String,
    /// Durable identity shared by this submission and any resume.
    pub run_id: String,
    /// What happened, in a sentence.
    pub note: String,
}

/// `submit`, when jobs were placed.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Submitted")]
pub struct Submitted {
    /// The contract version.
    pub schema: &'static str,
    /// Whether everything was placed and nothing failed.
    pub ok: bool,
    /// The manifest's name, which is its id.
    pub manifest_id: String,
    /// Durable identity shared by this submission and any resume.
    pub run_id: String,
    /// How many jobs the matrix expanded to.
    pub total: usize,
    /// Jobs that have already finished.
    pub finished: Vec<FinishedJob>,
    /// Jobs still running.
    pub running: Vec<RunningJob>,
    /// Jobs nothing could take.
    pub unplaced: Vec<UnplacedJob>,
    /// What to do next.
    pub note: String,
}

/// `submit`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Submit", extend("type" = "object"))]
#[serde(untagged)]
pub enum Submit {
    /// This token had already been used.
    Already(AlreadySubmitted),
    /// Jobs were placed.
    Placed(Box<Submitted>),
}

/// `replay`, which answers whatever the record it repeats answers.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Replay", extend("type" = "object"))]
#[serde(untagged)]
pub enum Replay {
    /// The record was a `run`.
    Run(ReplayRun),
    /// The record was a `submit`.
    Submit(Box<Submit>),
}

/// `config_check`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ConfigCheck")]
pub struct ConfigCheck {
    /// The contract version.
    pub schema: &'static str,
    /// One report per host.
    pub hosts: Vec<HostCapabilities>,
}

/// `history`, from a server that keeps a trail.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "History")]
pub struct History {
    /// The contract version.
    pub schema: &'static str,
    /// The records, newest first.
    pub records: Vec<AuditEntry>,
    /// Audit lines nothing could parse. A damaged trail is not an empty one,
    /// and the reader is told how much of it the records above do not cover.
    pub skipped_lines: usize,
}

/// `history`, from a server that keeps none.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "NoHistory")]
pub struct NoHistory {
    /// The contract version.
    pub schema: &'static str,
    /// Always empty.
    pub records: Vec<AuditEntry>,
    /// Why it is empty, which is not the same as "nothing has been run".
    pub note: String,
}

/// `history`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "HistoryAnswer", extend("type" = "object"))]
#[serde(untagged)]
pub enum HistoryAnswer {
    /// There is a trail.
    Records(History),
    /// There is not.
    None(NoHistory),
}

/// `plans_list`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "PlansList")]
pub struct PlansList {
    /// The contract version.
    pub schema: &'static str,
    /// Every token minted and not yet used, revoked or expired.
    pub plans: Vec<PlanSummary>,
}

/// `plans_revoke`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "PlansRevoke")]
pub struct PlansRevoke {
    /// The contract version.
    pub schema: &'static str,
    /// Always true: the caller has the outcome it wanted either way.
    pub ok: bool,
    /// Whether a token was actually removed.
    pub revoked: bool,
    /// Which of the two happened, in a sentence.
    pub note: String,
}

/// Liveness uncertainty found while reading a retained resume job.
///
/// The host and job id keep this diagnostic tied to the existing-job count;
/// uncertainty never changes resume status or placement accounting.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ResumeLivenessError")]
pub struct ResumeLivenessError {
    /// The host retaining the job.
    pub host: String,
    /// The retained job.
    pub job_id: JobId,
    /// Why process liveness could not be established.
    pub liveness_error: String,
}

/// `resume` with `plan`, or with nothing left to place.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ResumePreview")]
pub struct ResumePreview {
    /// The contract version.
    pub schema: &'static str,
    /// Always true: nothing was attempted, so nothing failed.
    pub ok: bool,
    /// The manifest.
    pub manifest_id: String,
    /// Coordinated run selected by this preview.
    pub run_id: String,
    /// The host whose copy of the manifest was used.
    pub found_on: String,
    /// How many jobs the matrix expands to.
    pub total: usize,
    /// How many had already been placed.
    pub already_placed: usize,
    /// How many are left to place.
    pub remaining: usize,
    /// Always zero, because this call placed nothing.
    pub placed_now: usize,
    /// Hosts that could hold a point, did not answer, and were left out by the
    /// caller's `hosts` narrowing. Their points are absent from this preview's
    /// placement counts, but reporting them does not free uncertain run
    /// permits or authorize replacements. Missing records for submitted
    /// permits can still refuse resume. Empty without a narrowing: then an
    /// unanswered host refuses the resume.
    pub unread_excluded: Vec<String>,
    /// Liveness diagnostics for already placed jobs. Absent when every
    /// retained job had a definite liveness observation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub liveness_errors: Vec<ResumeLivenessError>,
    /// Safe command-only previews for jobs still selected for resume.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub jobs: Vec<JobPreview>,
}

/// `resume`, which either shows the queue or places from it.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ResumeAnswer", extend("type" = "object"))]
#[serde(untagged)]
pub enum ResumeAnswer {
    /// `plan` was asked for, or there was nothing left.
    Preview(ResumePreview),
    /// Jobs were placed.
    Placed(Box<Resume>),
}

/// `resume`, when it placed jobs.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Resume")]
pub struct Resume {
    /// The contract version.
    pub schema: &'static str,
    /// Whether everything left was placed.
    pub ok: bool,
    /// The manifest.
    pub manifest_id: String,
    /// Coordinated run selected by this placement attempt.
    pub run_id: String,
    /// The host whose copy of the manifest was used.
    pub found_on: String,
    /// How many jobs the matrix expands to.
    pub total: usize,
    /// How many had already been placed.
    pub already_placed: usize,
    /// How many were left to place.
    pub remaining: usize,
    /// What this call started.
    pub running: Vec<RunningJob>,
    /// What still did not fit.
    pub unplaced: Vec<UnplacedJob>,
    /// What to do next.
    pub note: String,
    /// Hosts that could hold a point, did not answer, and were left out by the
    /// caller's `hosts` narrowing. Their points are absent from this call's
    /// placement counts, but reporting them does not free uncertain run
    /// permits or authorize replacements. Missing records for submitted
    /// permits can still refuse resume.
    pub unread_excluded: Vec<String>,
    /// Liveness diagnostics for already placed jobs. Absent when every
    /// retained job had a definite liveness observation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub liveness_errors: Vec<ResumeLivenessError>,
}

/// One job this call signalled.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "CancelledJob")]
pub struct CancelledJob {
    /// The host it was on.
    pub host: String,
    /// Its job id.
    pub job_id: JobId,
    /// What the cancel found: a live process, or one already gone. `failed`
    /// when the host could not be asked to cancel, so the job may still be
    /// running.
    pub outcome: String,
    /// Whether the job is definitely no longer running: `Terminated`,
    /// `Killed` or `AlreadyGone`.
    ///
    /// Every other outcome — `Unkillable`, `Indeterminate`, `StaleBoot`,
    /// `NoProcessGroup`, `NoSuchJob`, `failed` — is a job this call did not
    /// see stop, the rule the command line's row `ok` and its exit code use.
    pub stopped: bool,
    /// Why the cancel failed, on a `failed` row only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Whether asking again could succeed, on a `failed` row only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
}

/// A host a cancel could not ask, so jobs the selector names may still be
/// running there.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "CancelUnreachable")]
pub struct CancelUnreachable {
    /// Inventory name.
    pub host: String,
    /// Why its poll failed.
    pub error: String,
    /// Whether asking again could succeed.
    pub retryable: bool,
}

/// How many jobs a cancel named.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "CancelCounts")]
pub struct CancelCounts {
    /// Rows in `cancelled`: every job the cancel asked a host to stop.
    pub total: usize,
    /// Rows whose host could not be asked to cancel.
    pub failed: usize,
    /// Rows whose job was not seen to stop: every row with `stopped: false`,
    /// the `failed` ones included.
    ///
    /// A count of its own rather than a wider `failed`, so a reader of
    /// `failed` keeps its meaning — "could not ask" — while an answer whose
    /// host said `Indeterminate` or `Unkillable` is still visibly not a clean
    /// stop.
    pub not_stopped: usize,
    /// Hosts that could not be polled, one per `unreachable` row.
    pub unreachable: usize,
}

/// `job_cancel`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Cancel")]
pub struct Cancel {
    /// The contract version.
    pub schema: &'static str,
    /// Whether every named job definitely stopped and every host was polled.
    ///
    /// A cancel that matched nothing is refused rather than reported as a
    /// success over an empty set, so false means partial: a row with
    /// `stopped: false` (counted in `summary.not_stopped`) or an `unreachable`
    /// host. The same verdict as the command line's exit code.
    pub ok: bool,
    /// One row per job, including the ones whose cancel failed.
    pub cancelled: Vec<CancelledJob>,
    /// Hosts that could not be polled, sorted by name. Absent when every host
    /// answered.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreachable: Vec<CancelUnreachable>,
    /// The counts.
    pub summary: CancelCounts,
}
