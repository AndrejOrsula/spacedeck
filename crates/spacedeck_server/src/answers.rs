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
use spacedeck::contract::{Summary, SCHEMA};
use spacedeck::doctor::{Check, Verdict};
use spacedeck::job::{JobId, JobMeta};
use spacedeck::ledger::TallyRow;
use spacedeck::plan::Plan;
use spacedeck::ring::IdleHost;
use spacedeck::telemetry::HostSample;

/// The contract version every answer carries.
///
/// A function rather than a constant field default, because `serde` has no
/// notion of "always this value" and the tools construct these structs by hand.
#[must_use]
pub fn schema() -> &'static str {
    SCHEMA
}

/// What a mutating tool answers: the gate, or the thing itself.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Gated")]
#[serde(untagged)]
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
    /// What would happen, in a sentence a person reads.
    pub summary: String,
    /// Every host the call would reach.
    pub hosts: Vec<String>,
    /// What to do with the token.
    pub next_step: String,
}

/// `fleet_status`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "FleetStatus")]
pub struct FleetStatus {
    /// The contract version.
    pub schema: &'static str,
    /// One sample per host, in inventory order.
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
    /// Slots the inventory believes it has.
    pub capacity: u32,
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
    /// Every session found, host by host.
    pub sessions: Vec<SessionRow>,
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
}

/// `job_status` for a gang.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "GangStatus")]
pub struct GangStatus {
    /// The contract version.
    pub schema: &'static str,
    /// The gang asked about.
    pub gang_id: String,
    /// Every rank found, by rank.
    pub ranks: Vec<RankRow>,
    /// Always `unsupervised` from this face: supervision is a property of a
    /// live client, and a conversation ends.
    pub supervision: String,
}

/// One job of a manifest.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ManifestJobRow")]
pub struct ManifestJobRow {
    /// The host it is on.
    pub host: String,
    /// Its job id.
    pub job_id: JobId,
    /// Its tag.
    pub tag: Option<String>,
    /// The matrix point it came from.
    pub axes: BTreeMap<String, String>,
    /// Its lifecycle state.
    pub status: String,
}

/// `job_status` for a manifest.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ManifestStatus")]
pub struct ManifestStatus {
    /// The contract version.
    pub schema: &'static str,
    /// The manifest asked about.
    pub manifest_id: String,
    /// Every job of it that any host still knows about.
    pub jobs: Vec<ManifestJobRow>,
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
    /// The last non-empty line of its stdout, by the ecosystem's convention.
    pub result_line: Option<String>,
    /// When it started, as the supervisor wrote it.
    pub started_at: Option<String>,
    /// When it ended, as the supervisor wrote it.
    pub ended_at: Option<String>,
    /// What the target recorded about it at launch.
    pub meta: Option<JobMeta>,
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
}

/// `job_status` with no selector: what is active.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ActiveJobs")]
pub struct ActiveJobs {
    /// The contract version.
    pub schema: &'static str,
    /// Every job every reachable host is running.
    pub active: Vec<ActiveJobRow>,
}

/// `job_status`, which answers a different shape per selector.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "JobStatus")]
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
    /// One planned transfer per host.
    pub transfers: Vec<PlannedTransfer>,
}

/// Hosts that answered the same thing, folded into one row.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Fold")]
pub struct Fold {
    /// The hosts, as a rangeset.
    pub hosts: String,
    /// The exit code they shared.
    pub exit: Option<i32>,
    /// The standard output they shared.
    pub stdout: String,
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
}

/// One host's share of a transfer, after it ran.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "TransferResult")]
pub struct TransferResult {
    /// The host.
    pub host: String,
    /// Whether `rsync` and any verification both succeeded.
    pub ok: bool,
    /// `rsync`'s exit code.
    pub exit: i32,
    /// How many files moved, where `--stats` said.
    pub files: Option<u64>,
    /// Where the bytes landed.
    pub destination: String,
}

/// `copy` and `fetch`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Transfers")]
pub struct Transfers {
    /// The contract version.
    pub schema: &'static str,
    /// Whether every host's transfer succeeded.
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
    /// `rsync`'s exit code.
    pub exit: i32,
    /// How many files moved, where `--stats` said.
    pub files: Option<u64>,
}

/// How a profile's transfers ended.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "SyncCounts")]
pub struct SyncCounts {
    /// Hosts transferred to or from.
    pub total: usize,
    /// Hosts whose transfer succeeded.
    pub ok: usize,
    /// Hosts whose transfer did not.
    pub failed: usize,
}

/// `sync`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Sync")]
pub struct Sync {
    /// The contract version.
    pub schema: &'static str,
    /// Whether every host's transfer succeeded.
    pub ok: bool,
    /// The profile.
    pub profile: String,
    /// `push` or `pull`.
    pub direction: String,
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
    pub relayed: Vec<spacedeck::contract::HostResult>,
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
#[schemars(title = "Submit")]
#[serde(untagged)]
pub enum Submit {
    /// This token had already been used.
    Already(AlreadySubmitted),
    /// Jobs were placed.
    Placed(Box<Submitted>),
}

/// `replay`, which answers whatever the record it repeats answers.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Replay")]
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
#[schemars(title = "HistoryAnswer")]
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
    pub plans: Vec<Plan>,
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
}

/// `resume`, which either shows the queue or places from it.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "ResumeAnswer")]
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
}

/// One job this call signalled.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "CancelledJob")]
pub struct CancelledJob {
    /// The host it was on.
    pub host: String,
    /// Its job id.
    pub job_id: JobId,
    /// What the cancel found: a live process, or one already gone.
    pub outcome: String,
}

/// How many jobs a cancel named.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "CancelCounts")]
pub struct CancelCounts {
    /// Jobs signalled.
    pub total: usize,
}

/// `job_cancel`.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "Cancel")]
pub struct Cancel {
    /// The contract version.
    pub schema: &'static str,
    /// Always true: a cancel that matched nothing is refused rather than
    /// reported as a success over an empty set.
    pub ok: bool,
    /// One row per job.
    pub cancelled: Vec<CancelledJob>,
    /// The counts.
    pub summary: CancelCounts,
}
