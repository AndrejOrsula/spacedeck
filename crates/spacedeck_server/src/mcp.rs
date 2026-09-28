//! The MCP face: the same core the CLI drives, exposed as typed tools.
//!
//! Everything here is a thin adapter over [`spacedeck::jobs::JobClient`] and the
//! other core types; no behaviour is defined in this module that the CLI does
//! not also get. The safety rails live in [`crate::state`], shared with the HTTP
//! face, so the rule cannot drift between them.
//!
//! # The session tools, and what they are for
//!
//! `list_sessions` and `peek_session` were the two the MCP spec names that stayed absent
//! rather than stubbed. They are here now: the session adapter turned out not
//! to need the zellij upgrade it had been parked behind, because 0.42.1 already
//! answers `list-sessions` and `dump-screen` against a session that is not the
//! current one.
//!
//! Both are read-only and neither is behind the plan-then-confirm rail, which
//! is a deliberate line rather than an oversight: a peek cannot move the focus
//! of whoever is sitting at that machine and cannot send it a key. What it can
//! do is show an agent that somebody is already working on a host before it
//! asks for that host's GPUs.
//!
//! # Interactive watches
//!
//! `watch_start` admits a client-owned sync or gang operation after the shared
//! plan/confirm rail captures its effective inputs. `watch_status` returns a
//! bounded event cursor, while `watch_heartbeat` and `watch_stop` require the
//! same private control identity. A disconnected client can let its lease
//! expire; gang ranks remain target-owned and become `unsupervised` rather than
//! being killed because the MCP conversation ended.

use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::model::{
    Implementation, ListResourceTemplatesResult, ListResourcesResult, PaginatedRequestParams,
    ProtocolVersion, ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult,
    ResourceContents, ServerCapabilities, ServerInfo, SubscribeRequestParams, SubscriptionFilter,
    UnsubscribeRequestParams,
};
use rmcp::{ErrorData, ServerHandler};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use spacedeck::audit::{AuditEntry, Face};
use spacedeck::contract::Summary;
use spacedeck::job::JobId;
use spacedeck::schedule::{self};
use std::collections::BTreeMap;

use crate::answers;
use crate::state::{FaceError, Spacedeck};

const MAX_PENDING_PLANS: usize = 32;
const SAFETY_CAPABILITY: &str = "spacedeck/safety";

/// The machine-readable safety contract carried by the MCP initialize result.
///
/// Keep this object byte-for-byte equivalent in meaning to the REST
/// `/api/v1/capabilities` answer. Instructions are useful to a human, but an
/// agent must be able to reject an old server from the handshake alone.
fn safety_capability() -> rmcp::model::JsonObject {
    let mut features = serde_json::Map::new();
    features.insert("plan_only".to_owned(), Value::Bool(true));
    features.insert("narrowed_sync".to_owned(), Value::Bool(true));
    features.insert("safe_plan_summaries".to_owned(), Value::Bool(true));
    features.insert("typed_mutations".to_owned(), Value::Bool(true));
    features.insert("interactive_watches".to_owned(), Value::Bool(true));

    let mut capability = serde_json::Map::new();
    capability.insert("schema".to_owned(), json!(answers::schema()));
    capability.insert("api_version".to_owned(), json!(answers::API_VERSION));
    capability.insert(
        "approval_version".to_owned(),
        json!(answers::APPROVAL_VERSION),
    );
    capability.insert("features".to_owned(), Value::Object(features));
    capability
}

impl From<FaceError> for ErrorData {
    fn from(error: FaceError) -> Self {
        // The code travels in the error's `data`, which is the only field of a
        // JSON-RPC error an agent can read structurally.
        let data = Some(serde_json::json!({"code": error.code}));
        match error.kind {
            crate::state::FaceErrorKind::Refused => Self::invalid_params(error.message, data),
            crate::state::FaceErrorKind::Internal => Self::internal_error(error.message, data),
        }
    }
}

/// Lists `on` beside `hosts` in a read tool's published input schema.
///
/// `on` is the command line's spelling and REST's query alias, and the read
/// tools accept it through `#[serde(alias)]` — which `schemars` does not
/// publish, so an agent reading `tools/list` could not know it was accepted.
/// Listed rather than hidden: an argument a tool accepts is one
/// its schema names. Giving both is refused as a duplicate field.
fn list_on_alias(schema: &mut schemars::Schema) {
    if let Some(properties) = schema
        .get_mut("properties")
        .and_then(serde_json::Value::as_object_mut)
    {
        if properties.contains_key("hosts") {
            properties.insert(
                "on".to_owned(),
                json!({
                    "type": ["string", "null"],
                    "description": "The same as `hosts`, as the command line spells it. Give one or the other.",
                }),
            );
        }
    }
}

/// `hosts` for the read-only tools.
///
/// Every read tool's arguments refuse a field they do not declare, as the
/// mutating ones always have. A read that ignored one answered a
/// different question: `job_status {"job": ...}`, a slip for `job_id`, came
/// back as the active listing — an empty one reads as "my job is not
/// running". The refusal names the fields that do exist.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct HostsArgs {
    /// Host-set expression such as `@queues`, `queue[1-10]` or `%gpu!edge`.
    /// Defaults to every inventory host that is not tagged `no-exec`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `gpus_idle`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct GpusIdleArgs {
    /// Host-set expression. Defaults to `@all`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
    /// How far back to look, as a duration such as `30m`, `2h` or `1d`.
    /// Defaults to `1h`.
    pub window: Option<String>,
    /// The utilisation, in percent, a card must have stayed at or under for
    /// every sample in the window. Defaults to 5.
    pub threshold: Option<u32>,
}

/// Arguments for `doctor`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DoctorArgs {
    /// Probe every host as well, which costs one connection each. Defaults to
    /// true; false reports this machine only.
    pub probe: Option<bool>,
}

/// What the ledger totals by.
///
/// An enum in the schema rather than a string checked in the tool body: a value
/// outside the set is then refused as input validation, the `isError` result a
/// model reads and corrects, and the schema lists the three it may use.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum LedgerBy {
    /// By manifest name.
    #[default]
    Manifest,
    /// By the actor that placed the work.
    Actor,
    /// By host.
    Host,
}

impl LedgerBy {
    /// The wire word, as the answer's `by` echoes it.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manifest => "manifest",
            Self::Actor => "actor",
            Self::Host => "host",
        }
    }
}

/// Which multiplexer a session peek asks, when a name exists in both.
///
/// An enum in the schema for the reason [`LedgerBy`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PeekBackend {
    /// tmux.
    Tmux,
    /// zellij.
    Zellij,
}

/// Arguments for `ledger`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LedgerArgs {
    /// How many days back to total. Defaults to 30.
    pub days: Option<u32>,
    /// What to total by: `manifest`, `actor` or `host`. Defaults to
    /// `manifest`.
    pub by: Option<LedgerBy>,
}

/// Arguments for `free_slots`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct FreeSlotsArgs {
    /// Host-set expression. Defaults to `@all`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
    /// Tags every candidate must carry, as bare names.
    pub require: Option<Vec<String>>,
    /// Mebibytes of memory a candidate must have available.
    ///
    /// A slot says how many jobs a host will take, not how much memory each
    /// one needs. A host with a free slot and 400 MiB left will accept a job
    /// and then have it OOM-killed, which spacedeck reports faithfully as a
    /// job that died — true, and not the answer that helps.
    pub min_free_mem_mb: Option<u64>,
}

/// Arguments for `job_status`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct JobStatusArgs {
    /// One job. Omit to list what is active.
    pub job_id: Option<String>,
    /// Every job from one manifest.
    pub manifest_id: Option<String>,
    /// Every rank of one gang, with its supervision state.
    pub gang_id: Option<String>,
    /// Host-set expression to search. Defaults to `@all`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `list_sessions`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct ListSessionsArgs {
    /// Host-set expression to search. Defaults to `@all`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
    /// Include sessions that have already exited. Defaults to false.
    ///
    /// zellij keeps an exited session listed so it can be resurrected, and they
    /// accumulate: on the reference fleet 151 of 154 were dead. An agent asking
    /// "is somebody working here" is answered wrongly by those, and pays for
    /// them in context.
    pub include_exited: Option<bool>,
}

/// Arguments for `peek_session`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PeekSessionArgs {
    /// The host the session is on.
    pub host: String,
    /// The session name, as `list_sessions` reported it.
    pub session: String,
    /// How many lines of the pane to return. Defaults to 200.
    pub lines: Option<u32>,
    /// Which multiplexer, `tmux` or `zellij`, when one name exists in both.
    /// Usually unnecessary.
    pub backend: Option<PeekBackend>,
}

/// Arguments for `job_logs`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct JobLogsArgs {
    /// The job.
    pub job_id: String,
    /// Byte offset to read from. Pass back `next_offset` to pay only for new
    /// output.
    pub offset: Option<u64>,
    /// Most log bytes to read. Defaults to 65536; larger requests are capped at
    /// 262144. Pass back `next_offset` for subsequent slices.
    pub max_bytes: Option<u64>,
    /// Read the error stream instead of the output stream.
    pub stderr: Option<bool>,
    /// Host-set expression to search. Defaults to `@all`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `run`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunArgs {
    /// Host-set expression.
    pub hosts: String,
    /// The command, as an argv array. Element zero is the program. Omit it
    /// when `script` carries the payload.
    #[serde(default)]
    pub command: Vec<String>,
    /// A shell script to run instead of a command: the body itself, not a
    /// path. It runs under `sh` with `set -e`, so the first failing line ends
    /// it and is the host's exit status. At most 65536 bytes. One of
    /// `command` and `script`, never both.
    pub script: Option<String>,
    /// Seconds before a host is given up on. Zero means no limit.
    pub timeout_secs: Option<u64>,
    /// Hosts to operate on at once. May lower the configured cap, never raise.
    pub max_concurrent: Option<usize>,
    /// Working directory on the target. A leading `~` is not expanded.
    pub cwd: Option<String>,
    /// Explicit secret environment values delivered on stdin. The server does
    /// not look up these names in its own environment.
    #[serde(default)]
    pub env: spacedeck::env::SecretEnvironment,
    /// Preview and mint a confirmation token without running anything.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `submit`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubmitArgs {
    /// The manifest, as inline TOML.
    pub manifest: String,
    /// Run the queue to completion rather than placing what fits and returning.
    pub drain: Option<bool>,
    /// Required. Submitting twice with the same token submits once.
    pub idempotency_token: String,
    /// Host-set expression, overriding the manifest's own.
    pub hosts: Option<String>,
    /// Preview and mint a confirmation token without storing or launching the
    /// manifest.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `wake`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WakeArgs {
    /// Host-set expression naming what to wake. Every host in it needs a
    /// `mac` in the inventory.
    pub hosts: String,
    /// A host set to send the packet from as well, for targets this machine
    /// has no broadcast route to — a tailnet carries none. Each relay needs
    /// `python3`.
    pub via: Option<String>,
    /// Preview and mint a confirmation token without sending packets.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `replay`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReplayArgs {
    /// The record's id, or enough of its start to name one record.
    pub record_id: String,
    /// Host-set expression to run it on instead of the one the record names.
    pub hosts: Option<String>,
    /// Required when the record is a `submit`: submitting twice with the same
    /// token submits once, and the token is the caller's to choose.
    pub idempotency_token: Option<String>,
    /// Preview and mint a confirmation token without replaying the record.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `job_cancel`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobCancelArgs {
    /// One job to stop. Give exactly one of this, `manifest_id` or `gang_id`.
    pub job_id: Option<String>,
    /// Every job of one manifest. A sweep is stopped as a unit.
    pub manifest_id: Option<String>,
    /// Every rank of one gang. Ranks are co-scheduled, so they stop together.
    pub gang_id: Option<String>,
    /// Host-set expression to search. Defaults to `@all`.
    pub hosts: Option<String>,
    /// Seconds between `SIGTERM` and `SIGKILL`.
    pub grace_secs: Option<u32>,
    /// Preview and mint a confirmation token without signalling jobs.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for the sync tools.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SyncArgs {
    /// Profile name, as declared under `[sync.<name>]`.
    pub profile: String,
    /// Optional host set narrowed from the profile's endpoint.
    #[serde(alias = "hosts")]
    pub on: Option<String>,
    /// Preview and mint a confirmation token without running rsync.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for the read-only `sync_plan` preview.
///
/// This is intentionally a separate schema from [`SyncArgs`]. A preview is
/// already dry-run and has no confirmation token; reusing the mutating input
/// advertised fields that the handler then rejected, which made the published
/// tool contract claim to accept arguments it could never use.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct SyncPlanArgs {
    /// Profile name, as declared under `[sync.<name>]`.
    pub profile: String,
    /// Optional host set narrowed from the profile's endpoint.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `copy`: a push with no profile behind it.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CopyArgs {
    /// Host-set expression: where the files go.
    pub hosts: String,
    /// Local paths to send.
    pub sources: Vec<String>,
    /// The destination directory on each host.
    pub destination: String,
    /// Patterns to skip, as `rsync` spells them.
    pub exclude: Option<Vec<String>>,
    /// Create missing remote destination parents before a push.
    ///
    /// The mode is opt-in and is part of the approval binding. Omitted wire
    /// values remain the historical `false` default.
    #[serde(default)]
    pub mkpath: bool,
    /// Preview and mint a confirmation token without transferring files.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `fetch`: a pull with no profile behind it.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FetchArgs {
    /// Host-set expression: where the files come from.
    pub hosts: String,
    /// The path on each host.
    pub remote: String,
    /// Local destination. Put `{host}` in it to keep the hosts apart; a set of
    /// more than one host is refused without it.
    pub into: String,
    /// Patterns to skip, as `rsync` spells them.
    pub exclude: Option<Vec<String>>,
    /// Preview and mint a confirmation token without transferring files.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `config_check`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct ConfigCheckArgs {
    /// Host-set expression. Defaults to `@all`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `history`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HistoryArgs {
    /// How many records to return. Defaults to 20, capped at 200.
    pub limit: Option<usize>,
    /// Only records naming this host among the ones an action reached.
    pub host: Option<String>,
    /// Only this verb.
    pub action: Option<String>,
    /// Include actions that were only planned. Off by default.
    pub plans: Option<bool>,
    /// Every actor, not only the one running this server. Off by default,
    /// as the CLI verb's `--all-actors` is.
    pub all_actors: Option<bool>,
}

/// The arguments of a tool that takes none.
///
/// A struct rather than no parameter at all, so the published schema says
/// `additionalProperties: false` like every other tool's and an argument sent
/// by mistake is refused rather than ignored.
#[derive(Debug, Default, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoArgs {}

/// Arguments for `plans_revoke`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PlansRevokeArgs {
    /// The token to revoke.
    pub plan_token: String,
}

/// Arguments for `resume`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResumeArgs {
    /// The manifest's name, as its `[manifest] name` gives it.
    pub manifest_id: String,
    /// Host-set expression narrowing a matrix resume: the rest is placed only
    /// on hosts in both this set and each job's own `on`, never outside it.
    /// Also where the manifest is searched for without a token authority;
    /// defaults to `@all`. Hosts it leaves out are still read, and one that
    /// does not answer is named in `unread_excluded` rather than refused.
    pub hosts: Option<String>,
    /// Report what is left and place nothing.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous `resume` answer, to confirm it.
    pub plan_token: Option<String>,
}

/// The target-side facts needed to inspect a stored gang during resume.
///
/// Matrix resumption lives in `schedule::find_resumption`. That API quite
/// deliberately rejects gang manifests because a gang is not a matrix. Keep
/// the server adapter's gang path explicit so a partial stored gang cannot be
/// accidentally expanded and launched with a different admission.
struct GangResume {
    found_on: String,
    existing: Vec<(String, spacedeck::job::JobMeta, spacedeck::job::JobStatus)>,
    liveness_errors: BTreeMap<(String, JobId), String>,
    admitted_world_size: usize,
    remaining: Vec<spacedeck::gang::RankRequirement>,
    unread_excluded: Vec<String>,
}

/// What `resume` found stored under a manifest id, before it takes the
/// kind-specific path.
enum StoredResume {
    /// Not stored on any host that answered, with every host answering, or a
    /// matrix manifest: both are `find_resumption`'s to answer, from the
    /// manifest it loads itself.
    NotGang,
    /// A gang, inspected completely.
    Gang(Box<GangResume>),
}

struct TransferRequest<'a> {
    verb: &'static str,
    profile: &'a spacedeck::sync::SyncProfile,
    expression: &'a str,
    plan_token: Option<&'a str>,
    plan_only: bool,
    argv: Vec<String>,
    payload: Value,
}

struct ReplayRunRequest<'a> {
    args: &'a ReplayArgs,
    entry: &'a AuditEntry,
    expression: &'a str,
    command: &'a [String],
    cwd: Option<String>,
    env: &'a [String],
    script: Option<std::path::PathBuf>,
}

struct PreparedReplayRun {
    hosts: Vec<spacedeck::Host>,
    names: Vec<String>,
    script_argv: Vec<String>,
    script_body: Option<String>,
    rendered: spacedeck::render::Script,
    options: spacedeck::exec::RunOptions,
}

#[rmcp::tool_router]
impl Spacedeck {
    /// Query one exact host's target-owned workflow capability and lease.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn workflow_query(
        &self,
        Parameters(args): Parameters<crate::workflow::QueryArgs>,
    ) -> Result<Json<crate::workflow::QueryAnswer>, ErrorData> {
        crate::workflow::query(self, args).await
    }

    /// Acquire, renew, fence or release one target-owned workflow lease.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn workflow_control(
        &self,
        Parameters(args): Parameters<crate::workflow::ControlArgs>,
    ) -> Result<Json<answers::Gated<crate::workflow::ControlAnswer>>, ErrorData> {
        crate::workflow::control(self, args).await
    }

    /// Launch one zero-slot detached job under a target-owned workflow guard.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn workflow_submit(
        &self,
        Parameters(args): Parameters<crate::workflow::SubmitArgs>,
    ) -> Result<Json<answers::Gated<crate::workflow::SubmitAnswer>>, ErrorData> {
        crate::workflow::submit(self, args).await
    }

    /// Push one prepared source through a configured, non-deleting workflow
    /// sync profile and a guarded rsync server.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn workflow_copy(
        &self,
        Parameters(args): Parameters<crate::workflow::CopyArgs>,
    ) -> Result<Json<answers::Gated<crate::workflow::CopyAnswer>>, ErrorData> {
        crate::workflow::copy(self, args).await
    }

    /// Per-host reachability, load, memory, disk, GPU and measured job-support
    /// snapshot. Each GPU may carry an optional `memory` marker with
    /// `supported`, `unsupported` or `unknown`; its numeric memory fields stay
    /// unchanged. A successful capability probe reports `supported`,
    /// `degraded` or `unsupported`; a failed or timed-out probe keeps the
    /// telemetry row and reports the uncertainty in `job_support_error`.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn fleet_status(
        &self,
        Parameters(args): Parameters<HostsArgs>,
    ) -> Result<Json<answers::FleetStatus>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = self.job_client();
        let sampler = self.sampler();
        let samples = spacedeck::ops::fleet_samples(
            &client,
            &sampler,
            &hosts,
            self.config().defaults.max_concurrent.max(1),
            self.config().defaults.telemetry_timeout,
        )
        .await;
        // The trend series beside the sample, as `GET /api/v1/fleet` already
        // answers it: the operator's cockpit shows a host's last few points
        // and the agent's `fleet_status` did not, so the two faces described
        // the same fleet differently.
        let trends = self
            .trends_bounded(&hosts)
            .await
            .map_err(|error| ErrorData::internal_error(error, None))?;
        Ok(Json(answers::FleetStatus {
            schema: answers::schema(),
            hosts: samples,
            trends,
        }))
    }

    /// A fresh round trip to every host of a set, and whether to try again.
    ///
    /// Cheap: one literal `true` per host over the fleet's contact
    /// concurrency, nothing cached, no telemetry, no job supervisor. The
    /// answer an agent wants after a launch fails or a host goes quiet,
    /// without paying for a full `fleet_status`. Each row carries `host`,
    /// `ok`, `ran` and `elapsed_ms`; a row that did not answer carries
    /// `kind`, `error` and `retryable`, which is the transport's own
    /// classification — `true` means the host was never reached, or gave no
    /// answer within the contact `connect_timeout`, and asking again could
    /// plausibly succeed; `false` means a repeat would say the same thing (a
    /// refused authentication, a probe that ran and failed). `ran` is whether
    /// the literal probe executed at all: false for every transport failure,
    /// true for a probe that ran and returned a failure, which is how the CLI
    /// tells `unreachable` from `failed`. `elapsed_ms` on a row that did not
    /// answer is how long it took to find out. `hosts` defaults to `@all`.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn ping(
        &self,
        Parameters(args): Parameters<HostsArgs>,
    ) -> Result<Json<answers::PingFleet>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let defaults = &self.config().defaults;
        let reports = spacedeck::ops::ping_all(
            self.transport(),
            &hosts,
            defaults.max_concurrent.max(1),
            defaults.connect_timeout,
        )
        .await;
        Ok(Json(answers::PingFleet {
            schema: answers::schema(),
            hosts: reports.into_iter().map(answers::Ping::from).collect(),
        }))
    }

    /// The GPUs the telemetry ring saw idle for a whole window.
    ///
    /// What `gpus --idle` answers, from the same ring and the same rule: a
    /// card counts as idle only when every sample in the window is at or under
    /// the threshold, so one busy minute disqualifies it. A host the sweep
    /// could not reach contributes no samples and therefore no verdict — the
    /// `samples` count is what says whether a row rests on anything.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn gpus_idle(
        &self,
        Parameters(args): Parameters<GpusIdleArgs>,
    ) -> Result<Json<answers::GpusIdle>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let raw = args.window.as_deref().unwrap_or("1h");
        let window = spacedeck::inventory::parse_duration(raw).ok_or_else(|| {
            ErrorData::invalid_params(
                format!("could not read {raw:?} as a duration; try \"30m\", \"2h\" or \"90s\""),
                None,
            )
        })?;
        let threshold = args
            .threshold
            .unwrap_or(spacedeck::ring::DEFAULT_IDLE_THRESHOLD);
        // Read the same ring the process's sampler writes. Re-discovering it
        // here made an injected/test ring invisible and, in production, let a
        // server answer from a different state root than its fleet sweep.
        let sampler = self.sampler();
        let ring = sampler.ring().cloned().ok_or_else(|| {
            ErrorData::invalid_params(
                "the telemetry ring is off (`defaults.ring_samples = 0`) or there is no \
                 state directory, so there is nothing to judge idleness from",
                None,
            )
        })?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let window_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
        let now = spacedeck::ring::now_unix_ms();
        let report = self
            .run_blocking(move || {
                spacedeck::ring::idle_over_result(&ring, &names, window_ms, threshold, now)
            })
            .await
            .map_err(|error| ErrorData::internal_error(error, None))?
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        Ok(Json(answers::GpusIdle {
            schema: answers::schema(),
            window_s: window.as_secs(),
            idle_threshold_pct: threshold,
            results: report.hosts,
            // A damaged ring file makes every verdict above rest on less than
            // it says. The CLI says so on stderr; a tool has no stderr, so it
            // is a field.
            skipped_lines: report.skipped,
        }))
    }

    /// Why this machine cannot do what it is being asked to do.
    ///
    /// The same report `spacedeck doctor` prints, from the same checks: the
    /// state directory and whether `$HOME` is shared, the SSH agent, the
    /// audit trail, the counter, the ring, the ledger, the plan store, and —
    /// unless `probe` is false — every host as the first-contact probe
    /// measures it. An agent that is refused by a host should be able to ask
    /// why without a human reading a terminal.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn doctor(
        &self,
        Parameters(args): Parameters<DoctorArgs>,
    ) -> Result<Json<answers::Doctor>, ErrorData> {
        // This face's own first line: a server was handed its configuration,
        // so "where it came from" is not a path it can name.
        let config = self.config().clone();
        let inventory_summary = format!(
            "as given to this server: {} host(s), {} group(s), {} sync profile(s)",
            self.inventory().hosts().len(),
            config.groups.len(),
            config.sync.len()
        );
        // The server owns the selected state handles. Keep those synchronous
        // reads away from the async worker and admit them through the same
        // bounded seam as the other state views; do not rediscover `$HOME`
        // from inside the blocking worker.
        let stores = self.doctor_stores();
        let mut checks = vec![spacedeck::doctor::Check::ok("config", inventory_summary)];
        let local = self
            .run_blocking(move || {
                spacedeck::doctor::local_checks_with_stores(Some(&config), &stores)
            })
            .await
            .map_err(|error| ErrorData::internal_error(error, None))?;
        checks.extend(local);
        if args.probe.unwrap_or(true) {
            let hosts = self.hosts("@all")?;
            checks.extend(
                spacedeck::doctor::host_checks(
                    self.transport(),
                    &hosts,
                    self.config().defaults.max_concurrent.max(1),
                )
                .await,
            );
        } else {
            checks.push(spacedeck::doctor::Check::ok(
                "hosts",
                "not probed (`probe: false`); `config_check` or `doctor` without it measures them",
            ));
        }
        let worst = spacedeck::doctor::worst(&checks);
        let counted =
            |want: spacedeck::doctor::Verdict| checks.iter().filter(|c| c.verdict == want).count();
        let summary = answers::VerdictCounts {
            ok: counted(spacedeck::doctor::Verdict::Ok),
            warn: counted(spacedeck::doctor::Verdict::Warn),
            fail: counted(spacedeck::doctor::Verdict::Fail),
        };
        Ok(Json(answers::Doctor {
            schema: answers::schema(),
            ok: worst == spacedeck::doctor::Verdict::Ok,
            worst,
            checks,
            summary,
        }))
    }

    /// Who ran what, where, and for how long, over the last few days.
    ///
    /// The totals `spacedeck ledger` prints, from the same file: the ledger is
    /// written by whichever client watched a job to its end, so it is
    /// a record of observed work rather than of every job ever placed.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn ledger(
        &self,
        Parameters(args): Parameters<LedgerArgs>,
    ) -> Result<Json<answers::LedgerAnswer>, ErrorData> {
        let chosen = args.by.unwrap_or_default();
        let by = match chosen {
            LedgerBy::Manifest => spacedeck::ledger::By::Manifest,
            LedgerBy::Actor => spacedeck::ledger::By::Actor,
            LedgerBy::Host => spacedeck::ledger::By::Host,
        };
        let days = args.days.unwrap_or(spacedeck::ledger::DEFAULT_DAYS);
        let ledger = self.ledger_store().cloned().ok_or_else(|| {
            ErrorData::invalid_params(
                "this server has no selected ledger state, so there is no ledger to read",
                None,
            )
        })?;
        let ledger_path = ledger.path().display().to_string();
        let now = spacedeck::ring::now_unix_ms();
        let read = self
            .run_blocking(move || ledger.read_counted(now, days))
            .await
            .map_err(|error| ErrorData::internal_error(error, None))?
            .map_err(|error| {
                ErrorData::internal_error(format!("could not read {ledger_path}: {error}"), None)
            })?;
        Ok(Json(answers::LedgerAnswer {
            schema: answers::schema(),
            days,
            by: chosen.as_str().to_owned(),
            totals: spacedeck::ledger::tally(&read.entries, by),
            jobs: read.entries.len(),
            skipped_lines: read.skipped,
        }))
    }

    /// Placement candidates: hosts and how many effective capacity slots each
    /// has free. Reachable rows preserve the fresh GPU-recovery policy and any
    /// warning beside that count.
    ///
    /// Named for capacity rather than GPUs, so it answers a fleet with none.
    /// Occupancy is read from the hosts, not remembered here, so a
    /// second operator's jobs are visible. Recovery uncertainty remains a
    /// reachable `Free` row with its policy diagnostic; it is not rewritten as
    /// `Unreachable`.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn free_slots(
        &self,
        Parameters(args): Parameters<FreeSlotsArgs>,
    ) -> Result<Json<answers::FreeSlots>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let require = args.require.unwrap_or_default();
        let client = self.job_client();

        // Memory is only sampled when it was asked about. It is a second round
        // trip per host, and most callers want capacity rather than a full
        // telemetry sweep.
        let memory = if args.min_free_mem_mb.is_some() {
            let sampler = self.sampler();
            sampler
                .sample(
                    self.transport(),
                    &hosts,
                    self.config().defaults.max_concurrent.max(1),
                )
                .await
                .into_iter()
                .map(|s| (s.host.clone(), s.mem_available_kb))
                .collect()
        } else {
            std::collections::BTreeMap::new()
        };

        // Filtered first, then asked all at once. The filters are local — tags
        // come from the inventory and memory from the sweep above — so nothing
        // here needs a round trip to decide, and a host that survives them is a
        // host worth dialling in parallel with the others. Serially, an
        // unreachable machine cost its full `connect_timeout` before the next
        // was tried, which is the same arithmetic that made the CLI's
        // `status --free` take 3.0s where it now takes 1.24s.
        let eligible: Vec<&spacedeck::Host> = hosts
            .iter()
            .filter(|host| require.iter().all(|t| host.tags.iter().any(|h| h == t)))
            .filter(|host| {
                // A host that could not be asked is not a host that qualifies:
                // reporting it as a candidate on the strength of not knowing is
                // the kind of confident wrong answer this tool exists to avoid.
                args.min_free_mem_mb.is_none_or(|want_mb| {
                    let available_mb = memory
                        .get(&host.name)
                        .copied()
                        .flatten()
                        .map_or(0, |kb| kb / 1024);
                    available_mb >= want_mb
                })
            })
            .collect();

        let eligible: Vec<spacedeck::Host> = eligible.into_iter().cloned().collect();
        let read = spacedeck::ops::capacity(
            &client,
            &eligible,
            self.config().defaults.max_concurrent.max(1),
        )
        .await;

        let mut candidates = Vec::new();
        for (host, capacity) in eligible.iter().zip(read) {
            match capacity.occupancy {
                Ok(occupancy) => candidates.push(answers::SlotCandidate::Free(answers::FreeHost {
                    host: host.name.clone(),
                    free: occupancy.free(),
                    capacity: occupancy.capacity,
                    capacity_policy: occupancy.capacity_policy,
                    tags: host.tags.clone(),
                    gpus: host.gpus,
                    mem_available_mb: memory
                        .get(&host.name)
                        .copied()
                        .flatten()
                        .map(|kb| kb / 1024),
                })),
                Err(error) => {
                    candidates.push(answers::SlotCandidate::Unreachable(
                        answers::UnreachableHost {
                            host: host.name.clone(),
                            unreachable: error.message,
                        },
                    ));
                }
            }
        }
        Ok(Json(answers::FreeSlots {
            schema: answers::schema(),
            candidates,
        }))
    }

    /// Terminal sessions per host: who is working where, and on what.
    ///
    /// Sessions are a person's interactive presence, not spacedeck jobs. This
    /// is how an agent answers "is somebody already on that machine" before
    /// asking for its GPUs.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn list_sessions(
        &self,
        Parameters(args): Parameters<ListSessionsArgs>,
    ) -> Result<Json<answers::Sessions>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = self.job_client();

        // The sweep is the core's, fanned out there: asked one at a time, an
        // unreachable host put its whole `connect_timeout` in series with the
        // rest. What is left here is the filter this face offers and the
        // envelope it answers in.
        let sweep = spacedeck::ops::sessions(
            &client,
            &hosts,
            self.config().defaults.max_concurrent.max(1),
        )
        .await;

        let include_exited = args.include_exited.unwrap_or(false);
        let sessions: Vec<answers::SessionRow> = sweep
            .sightings
            .iter()
            .filter(|sighting| include_exited || !sighting.session.exited)
            .map(|sighting| answers::SessionRow {
                host: sighting.host.clone(),
                backend: sighting.session.backend.as_str().to_owned(),
                name: sighting.session.name.clone(),
                created_unix: sighting.session.created_unix,
                attached: sighting.session.attached,
                windows: sighting.session.windows,
                exited: sighting.session.exited,
            })
            .collect();
        let summary = answers::SessionCounts {
            total: sessions.len(),
            // Named rather than silently dropped, so an agent that wanted them
            // knows they exist and which argument returns them.
            exited_hidden: if include_exited { 0 } else { sweep.exited },
            // A host that cannot be reached is counted rather than dropped:
            // "no sessions anywhere" and "I could not look at four machines"
            // mean different things to whoever asked.
            unreachable: sweep.unreachable,
        };
        let (ok, code, error) = listing_verdict("session", hosts.len(), sweep.unreachable);
        Ok(Json(answers::Sessions {
            schema: answers::schema(),
            ok,
            code,
            error,
            sessions,
            summary,
        }))
    }

    /// The text a session is currently showing, without attaching to it.
    ///
    /// Read-only in both backends, which is what makes it safe to hand an
    /// agent with no plan-then-confirm rail: it cannot move the focus of
    /// whoever is sitting at that machine, and it cannot send it a key.
    ///
    /// What comes back is the session's *focused pane*, not its whole layout —
    /// neither multiplexer offers a version-independent way to ask for one
    /// pane, and getting there by sending focus commands would stop this being
    /// read-only.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn peek_session(
        &self,
        Parameters(args): Parameters<PeekSessionArgs>,
    ) -> Result<Json<answers::Peek>, ErrorData> {
        let hosts = self.hosts(&args.host)?;
        let host = hosts.first().ok_or_else(|| {
            FaceError::coded(
                spacedeck::contract::ErrorCode::MatchedNothing,
                format!("{} matched no host", args.host),
            )
        })?;
        let hint = args.backend.map(|backend| match backend {
            PeekBackend::Tmux => spacedeck::session::Backend::Tmux,
            PeekBackend::Zellij => spacedeck::session::Backend::Zellij,
        });

        let client = self.job_client();
        // Resolved by listing rather than by making the caller name a
        // multiplexer: an agent knows the session name it was told about.
        // Both halves are the core's, so all three faces resolve it the same
        // way and the pane is decoded once.
        let peek = spacedeck::ops::peek_session(
            &client,
            host,
            &args.session,
            hint,
            args.lines.unwrap_or(spacedeck::ops::DEFAULT_PEEK_LINES),
        )
        .await
        .map_err(fleet_error)?;
        Ok(Json(answers::Peek {
            schema: answers::schema(),
            host: peek.host,
            session: peek.session,
            backend: peek.backend.as_str().to_owned(),
            text: peek.text,
        }))
    }

    /// Lifecycle state, placement, timing and `result_line` for jobs.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn job_status(
        &self,
        Parameters(args): Parameters<JobStatusArgs>,
    ) -> Result<Json<answers::JobStatus>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = self.job_client();

        if let Some(gang_id) = &args.gang_id {
            // The MCP spec asks for this and for "the supervision state" beside it. Ranks
            // are matched on the gang id the launch recorded, falling back to
            // the manifest name for a gang launched before that was written.
            let mut pending = Vec::with_capacity(hosts.len());
            for host in &hosts {
                pending.push(client.poll_scoped(host, &[], spacedeck::launch::PollScope::All));
            }
            let polled =
                spacedeck::fanout::buffered(pending, self.config().defaults.max_concurrent.max(1))
                    .await;

            let mut ranks = Vec::new();
            let mut unreachable_hosts = Vec::new();
            let gang_label = spacedeck::job::poll_label(gang_id);
            for (host, result) in hosts.iter().zip(polled) {
                // Counted, not skipped: a rank list with the down host's ranks
                // silently missing read as the whole gang.
                let Ok(report) = result else {
                    unreachable_hosts.push(host.name.clone());
                    continue;
                };
                for observation in &report.jobs {
                    let matches = gang_label.as_deref().is_some_and(|gang| {
                        observation.gang.as_deref() == Some(gang)
                            || observation.manifest.as_deref() == Some(gang)
                    });
                    if !matches {
                        continue;
                    }
                    let meta = client.meta(host, &observation.id).await.ok();
                    ranks.push(answers::RankRow {
                        host: host.name.clone(),
                        job_id: observation.id.clone(),
                        rank: meta.as_ref().and_then(|m| m.rank),
                        tag: observation.tag.clone(),
                        status: observation.reconcile(&report.boot_id).to_string(),
                        liveness_error: observation.liveness_error.clone(),
                    });
                }
            }
            ranks.sort_by_key(|r| r.rank);
            unreachable_hosts.sort();
            return Ok(Json(answers::JobStatus::Gang(answers::GangStatus {
                schema: answers::schema(),
                gang_id: gang_id.clone(),
                ranks,
                unreachable: unreachable_hosts.len(),
                unreachable_hosts,
                // Supervision is a property of a live client, not of the gang.
                // Nothing here is attached, so saying anything else
                // would be a promise this face cannot keep — a gang submitted
                // over `mcp --stdio` goes unsupervised when the conversation
                // ends, and `on_worker_exit` is not enforced.
                supervision: "unsupervised".to_owned(),
            })));
        }

        if let Some(manifest_id) = &args.manifest_id {
            // Counted, so a host that could not be read is said rather than
            // skipped: the lenient read answered an empty list that looked
            // complete while the only host running the manifest was down.
            // Still an answer, not a refusal — this is a listing, and
            // the jobs that were read are worth having.
            let read = client
                .jobs_of_manifest_counted(
                    &hosts,
                    manifest_id,
                    self.config().defaults.max_concurrent.max(1),
                )
                .await;
            let unreachable_hosts = read.unreachable_hosts();
            return Ok(Json(answers::JobStatus::Manifest(
                answers::ManifestStatus {
                    schema: answers::schema(),
                    manifest_id: manifest_id.clone(),
                    unreachable: unreachable_hosts.len(),
                    unreachable_hosts,
                    unreadable: read.unreadable.len(),
                    unreadable_records: read
                        .unreadable
                        .iter()
                        .map(|record| answers::UnreadableRecord {
                            host: record.host.clone(),
                            job_id: record.job_id.clone(),
                            path: record.path.clone(),
                        })
                        .collect(),
                    jobs: read
                        .jobs
                        .iter()
                        .map(|(host, meta, status)| answers::ManifestJobRow {
                            host: host.clone(),
                            job_id: meta.job_id.clone(),
                            tag: meta.tag.clone(),
                            axes: meta.axes.clone(),
                            status: status.to_string(),
                            liveness_error: read
                                .liveness_error(host, &meta.job_id)
                                .map(str::to_owned),
                        })
                        .collect(),
                },
            )));
        }

        if let Some(raw) = &args.job_id {
            let id =
                JobId::parse(raw).map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
            match spacedeck::ops::lookup_job(
                &client,
                &hosts,
                &id,
                self.config().defaults.max_concurrent.max(1),
            )
            .await
            {
                spacedeck::ops::JobLookup::Found { location, .. } => {
                    let host = location.host;
                    let meta = client.meta(host, &id).await.ok();
                    // The result line and the timings the supervisor wrote at
                    // exit. This tool's own doc comment has always promised
                    // them, and the architecture names this return alongside `job --json`
                    // as where the result line is surfaced.
                    let outcome = client.outcome(host, &id).await.unwrap_or_default();
                    let telemetry_context = self
                        .job_telemetry_context(
                            &host.name,
                            outcome.started_at.clone(),
                            outcome.ended_at.clone(),
                        )
                        .await;
                    return Ok(Json(answers::JobStatus::One(Box::new(
                        answers::JobDetail {
                            schema: answers::schema(),
                            job_id: id.clone(),
                            host: host.name.clone(),
                            status: location.status.to_string(),
                            liveness_error: location.liveness_error.clone(),
                            result_line: outcome.result_line,
                            started_at: outcome.started_at,
                            ended_at: outcome.ended_at,
                            meta,
                            events: outcome.events.events,
                            events_skipped: outcome.events.skipped,
                            telemetry_context: Some(telemetry_context),
                            stderr_tail: outcome.stderr_tail,
                            stderr_tail_truncated: outcome.stderr_tail_truncated,
                        },
                    ))));
                }
                spacedeck::ops::JobLookup::NotFound { .. } => {
                    return Err(FaceError::coded(
                        spacedeck::contract::ErrorCode::NotFound,
                        format!("no job {id} on any host in that set"),
                    )
                    .into());
                }
                spacedeck::ops::JobLookup::Unavailable { evidence } => {
                    let error = evidence.unavailable_error(id.as_str());
                    return Err(ErrorData::internal_error(
                        error.message,
                        Some(serde_json::json!({
                            "code": spacedeck::contract::ErrorCode::Unreachable,
                            "kind": error.kind,
                            "host": error.host,
                            "retryable": error.retryable,
                            "lookup": evidence,
                        })),
                    ));
                }
            }
        }

        // The core listing, like every other face. This branch asked
        // the hosts one at a time, so a fleet with nine machines down paid nine
        // connect timeouts in sequence before an agent got an answer — and it
        // returned them unsorted, where the CLI sorted by id. The retention
        // sweep travels with the listing, which is how an agent-only
        // operator collects finished job directories at all.
        let listing = spacedeck::listing::list_jobs(
            &client,
            &hosts,
            spacedeck::launch::PollScope::Active,
            self.config().defaults.max_concurrent.max(1),
            spacedeck::listing::Retention::Days(self.config().defaults.job_retention_days),
        )
        .await;
        let active = listing
            .rows
            .iter()
            .map(|row| answers::ActiveJobRow {
                host: row.host.clone(),
                job_id: row.job_id.clone(),
                status: row.status.to_string(),
                liveness_error: row.liveness_error.clone(),
            })
            .collect();
        let (ok, code, error) = listing_verdict("job", hosts.len(), listing.unreachable);
        Ok(Json(answers::JobStatus::Active(answers::ActiveJobs {
            schema: answers::schema(),
            ok,
            code,
            error,
            active,
            // What `GET /api/v1/jobs` has always carried and this dropped, so
            // an agent saw an empty list that looked complete.
            unreachable: listing.unreachable,
            prune_failed: listing.prune_failed,
        })))
    }

    /// A slice of one job's log, with the offset to ask for next.
    ///
    /// The offset is the whole point: an agent following a two-hour run pays
    /// for new bytes only. A slice that would end inside a multi-byte character
    /// holds the partial sequence back rather than returning a broken one.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn job_logs(
        &self,
        Parameters(args): Parameters<JobLogsArgs>,
    ) -> Result<Json<answers::JobLogs>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let id = JobId::parse(&args.job_id)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let client = self.job_client();
        let offset = args.offset.unwrap_or(0);
        let max_bytes = args
            .max_bytes
            .unwrap_or(64 * 1024)
            .min(spacedeck::jobs::LOG_FOLLOW_CHUNK_BYTES);

        // The search is the core's, fanned out there and keeping the hosts'
        // order so the same host answers as before. Serially, an agent tailing
        // a log paid every switched-off machine's `connect_timeout` per poll.
        let found = match spacedeck::ops::lookup_job(
            &client,
            &hosts,
            &id,
            self.config().defaults.max_concurrent.max(1),
        )
        .await
        {
            spacedeck::ops::JobLookup::Found { location, .. } => Some(location),
            spacedeck::ops::JobLookup::NotFound { .. } => None,
            spacedeck::ops::JobLookup::Unavailable { evidence } => {
                let error = evidence.unavailable_error(id.as_str());
                return Err(ErrorData::internal_error(
                    error.message,
                    Some(serde_json::json!({
                        "code": spacedeck::contract::ErrorCode::Unreachable,
                        "kind": error.kind,
                        "host": error.host,
                        "retryable": error.retryable,
                        "lookup": evidence,
                    })),
                ));
            }
        };
        if let Some(found) = found {
            let host = found.host;
            let slice = client
                .log(host, &id, args.stderr.unwrap_or(false), offset, max_bytes)
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
            return Ok(Json(answers::JobLogs {
                schema: answers::schema(),
                job_id: id,
                host: host.name.clone(),
                text: slice.text().into_owned(),
                next_offset: slice.next_offset,
                size: slice.size,
                generation: slice.generation,
            }));
        }
        Err(FaceError::coded(
            spacedeck::contract::ErrorCode::NotFound,
            format!("no job {id} on any host in that set"),
        )
        .into())
    }

    /// What a sync profile would transfer, without transferring it.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn sync_plan(
        &self,
        Parameters(args): Parameters<SyncPlanArgs>,
    ) -> Result<Json<answers::SyncPlan>, ErrorData> {
        let profile = spacedeck::sync::lookup(&self.config().sync, &args.profile)
            .map_err(|error| profile_lookup_error(&error))?;
        let expression = profile
            .host_set(&args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let (_expression, hosts) = self.sync_hosts(&expression, args.hosts.as_deref())?;
        let mut planned = Vec::with_capacity(hosts.len());
        for host in &hosts {
            planned.push(
                profile
                    .transfer_for_host(&args.profile, host, true)
                    .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?,
            );
        }
        // `execute_all` decides for itself whether these can overlap: a pull
        // whose `into` has no `{host}` writes every machine into one directory,
        // and running those at once would interleave them.
        let outcomes = spacedeck::sync::execute_all(
            &planned,
            &[],
            self.config().defaults.max_concurrent.max(1),
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let mut transfers = Vec::with_capacity(planned.len());
        for ((host, transfer), outcome) in hosts.iter().zip(&planned).zip(outcomes) {
            transfers.push(answers::PlannedTransfer {
                host: host.name.clone(),
                destination: transfer.destination.clone(),
                would_transfer: outcome.files_transferred(),
                truncated: outcome.truncated,
                argv: public_transfer_argv(profile, transfer, true),
            });
        }
        Ok(Json(answers::SyncPlan {
            schema: answers::schema(),
            profile: args.profile.clone(),
            direction: profile.direction.to_string(),
            mkpath: profile.mkpath,
            hosts: hosts.iter().map(|host| host.name.clone()).collect(),
            transfers,
        }))
    }

    /// Run one command across a host set and fold identical answers together.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    async fn run(
        &self,
        Parameters(args): Parameters<RunArgs>,
    ) -> Result<Json<answers::Gated<answers::Run>>, ErrorData> {
        let (script, recorded) = crate::state::run_payload(&args.command, args.script.as_deref())?;
        let mut script = script;
        if let Some(cwd) = &args.cwd {
            script = script.with_cwd(cwd);
        }
        for (name, value) in args.env.iter() {
            script = script.with_secret_env(name, value);
        }
        let hosts = self.exec_hosts(&args.hosts)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let options = spacedeck::exec::RunOptions {
            max_concurrent: args
                .max_concurrent
                .unwrap_or(self.config().defaults.max_concurrent)
                .min(self.config().defaults.max_concurrent)
                .max(1),
            timeout: args
                .timeout_secs
                .map_or(self.config().defaults.command_timeout, |s| {
                    std::time::Duration::from_secs(s)
                }),
            ..spacedeck::exec::RunOptions::for_commands(&self.config().defaults)
        };
        let identities = hosts
            .iter()
            .map(|host| spacedeck::transport::Transport::approval_identity(self.transport(), host))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        let approval = spacedeck::plan::RunApproval::new(
            &script,
            &options,
            &self.config().limits,
            &identities,
        );
        let summary = approval.summary(&recorded, &names);
        if let Some(plan) = self.gate_with_plan(
            &crate::state::Gate {
                face: self.face(),
                action: "run",
                token: args.plan_token.as_deref(),
                summary: &summary,
                on: &args.hosts,
                argv: script.argv.clone(),
                hosts: &names,
                payload: approval.payload(),
                plan_only: false,
            },
            args.plan.unwrap_or(false),
        )? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }
        let results = spacedeck::exec::run(
            self.transport(),
            &hosts,
            &script,
            &spacedeck::WireCommand::default(),
            &options,
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let summary_counts = Summary::of(&results);
        self.record(
            &AuditEntry::for_run(spacedeck::audit::RunRecord {
                face: self.face(),
                on: &args.hosts,
                hosts: &names,
                argv: &recorded,
                cwd: args.cwd.as_deref(),
                env: &args.env.names().map(str::to_owned).collect::<Vec<_>>(),
                script: None,
                replay_of: None,
            })
            .summary(summary_counts),
        );
        // Folded, so ten identical Queue answers cost one string rather than
        // ten copies of it.
        let folds = spacedeck::contract::fold_results(&results);
        Ok(Json(answers::Gated::Done(answers::Run {
            schema: answers::schema(),
            ok: summary_counts.failed == 0 && summary_counts.unreachable == 0,
            folded: folded(&results, folds),
            summary: summary_counts,
        })))
    }

    /// Start an owned, bounded sync or gang watch.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn watch_start(
        &self,
        Parameters(args): Parameters<crate::watch::WatchStartRequest>,
    ) -> Result<Json<crate::watch::WatchStartAnswer>, ErrorData> {
        crate::watch::start(self, args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
    }

    /// Renew an attached watch lease.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = false))]
    pub(crate) async fn watch_heartbeat(
        &self,
        Parameters(args): Parameters<crate::watch::WatchControlRequest>,
    ) -> Result<Json<crate::watch::WatchStatus>, ErrorData> {
        self.watch_registry()
            .heartbeat(&args.operation_id, &args.control_id)
            .map(Json)
            .map_err(crate::watch::registry_error)
            .map_err(ErrorData::from)
    }

    /// Read an owned watch's lifecycle and bounded event history.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn watch_status(
        &self,
        Parameters(args): Parameters<crate::watch::WatchStatusRequest>,
    ) -> Result<Json<crate::watch::WatchStatus>, ErrorData> {
        self.watch_registry()
            .status(&args.operation_id, &args.control_id, args.after)
            .map(Json)
            .map_err(crate::watch::registry_error)
            .map_err(ErrorData::from)
    }

    /// Stop an owned watch, detaching gang supervision when applicable.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn watch_stop(
        &self,
        Parameters(args): Parameters<crate::watch::WatchControlRequest>,
    ) -> Result<Json<crate::watch::WatchStatus>, ErrorData> {
        self.watch_registry()
            .stop(&args.operation_id, &args.control_id)
            .map(Json)
            .map_err(crate::watch::registry_error)
            .map_err(ErrorData::from)
    }

    /// Send local files to a host set, without a profile.
    ///
    /// The one-off half of `sync`: a model file to every Queue, where writing
    /// a `[sync.<name>]` block first would be ceremony. It builds the same
    /// profile type in memory and hands it to the same transfer, so the bytes
    /// move exactly as a written profile's would.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn copy(
        &self,
        Parameters(args): Parameters<CopyArgs>,
    ) -> Result<Json<answers::Gated<answers::Transfers>>, ErrorData> {
        let mut profile = spacedeck::sync::SyncProfile::copy(
            &args.hosts,
            args.sources.clone(),
            &args.destination,
        );
        profile.exclude = args.exclude.clone().unwrap_or_default();
        profile.mkpath = args.mkpath;
        let mut argv = args.sources.clone();
        argv.push(args.destination.clone());
        self.transfer_once(TransferRequest {
            verb: "copy",
            profile: &profile,
            expression: &args.hosts,
            plan_token: args.plan_token.as_deref(),
            plan_only: args.plan.unwrap_or(false),
            argv,
            payload: json!({
                "hosts": args.hosts,
                "sources": args.sources,
                "destination": args.destination,
                "exclude": args.exclude,
                "mkpath": args.mkpath,
            }),
        })
        .await
    }

    /// Bring a path back from each host, without a profile.
    ///
    /// `{host}` in `into` is what keeps the hosts apart, and a set of more
    /// than one host without it is refused: the shape this is used for is
    /// `~/runs` from every machine, where the file names are the same on all
    /// of them and the last one would win.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn fetch(
        &self,
        Parameters(args): Parameters<FetchArgs>,
    ) -> Result<Json<answers::Gated<answers::Transfers>>, ErrorData> {
        let mut profile =
            spacedeck::sync::SyncProfile::fetch(&args.hosts, &args.remote, &args.into);
        profile.exclude = args.exclude.clone().unwrap_or_default();
        self.transfer_once(TransferRequest {
            verb: "fetch",
            profile: &profile,
            expression: &args.hosts,
            plan_token: args.plan_token.as_deref(),
            plan_only: args.plan.unwrap_or(false),
            argv: vec![args.remote.clone(), args.into.clone()],
            payload: json!({
                "hosts": args.hosts,
                "remote": args.remote,
                "into": args.into,
                "exclude": args.exclude,
            }),
        })
        .await
    }

    /// Wake hosts that are off, by wake-on-LAN.
    ///
    /// Every target needs a `mac` in the inventory, and a set containing one
    /// without is refused whole rather than half done. The packet is UDP to
    /// the broadcast address and is harmless where it cannot reach, so the
    /// local send is always attempted; `via` names peers to send it from as
    /// well, for a fleet this machine has no broadcast route to.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = false))]
    pub(crate) async fn wake(
        &self,
        Parameters(args): Parameters<WakeArgs>,
    ) -> Result<Json<answers::Gated<answers::Wake>>, ErrorData> {
        let hosts = self.hosts(&args.hosts)?;
        let packets = spacedeck::wake::packets_for(&hosts)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let relays = match &args.via {
            Some(via) => self.exec_hosts(via)?,
            None => Vec::new(),
        };
        let relay_options = spacedeck::exec::RunOptions::for_contact(&self.config().defaults);

        let summary = format!(
            "wake {} host(s): {}{}",
            names.len(),
            names.join(", "),
            args.via
                .as_deref()
                .map_or(String::new(), |via| format!(" (through {via})"))
        );
        if let Some(plan) = self.gate_with_plan(
            &crate::state::Gate {
                face: self.face(),
                action: "wake",
                token: args.plan_token.as_deref(),
                summary: &summary,
                on: &args.hosts,
                argv: args
                    .via
                    .iter()
                    .flat_map(|v| ["--via".to_owned(), v.clone()])
                    .collect(),
                hosts: &names,
                payload: json!({
                    "hosts": args.hosts,
                    "via": args.via,
                    "relay_hosts": relays.iter().map(|host| host.name.clone()).collect::<Vec<_>>(),
                    "relay_connect_timeout_secs": relay_options.timeout.as_secs(),
                    "relay_max_concurrent": relay_options.max_concurrent,
                }),
                plan_only: false,
            },
            args.plan.unwrap_or(false),
        )? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let local = spacedeck::wake::send_locally(&packets);
        let relayed = match &args.via {
            Some(_via) => {
                spacedeck::wake::through_relays(self.transport(), &relays, &packets, &relay_options)
                    .await
                    .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?
            }
            None => Vec::new(),
        };

        self.record(
            &AuditEntry::new(self.face(), "wake")
                .on(&args.hosts)
                .hosts(names.clone())
                .argv(
                    args.via
                        .iter()
                        .flat_map(|v| ["--via".to_owned(), v.clone()]),
                ),
        );
        let relayed_summary = Summary::of(&relayed);
        Ok(Json(answers::Gated::Done(answers::Wake {
            schema: answers::schema(),
            // A packet sent is not a host awake: the answer says what was sent
            // and from where, and `fleet_status` says who came back.
            ok: args.via.is_none() || relayed.is_empty() || relayed_summary.ok > 0,
            sent: local
                .iter()
                .map(|(host, error)| answers::WakeSent {
                    host: host.clone(),
                    sent: error.is_none(),
                    error: error.clone(),
                })
                .collect(),
            relayed,
            summary: relayed_summary,
        })))
    }

    /// Run an earlier record again, exactly as it ran.
    ///
    /// The record is the plan: its host set, its command or script path, its
    /// working directory and its environment. Only `run` and `submit` records
    /// replay, and a `run` whose script arrived as a body over a face that
    /// does not keep bodies is refused by name rather than replayed as
    /// something else.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn replay(
        &self,
        Parameters(args): Parameters<ReplayArgs>,
    ) -> Result<Json<answers::Gated<answers::Replay>>, ErrorData> {
        let log = self
            .audit_log()
            .ok_or_else(|| {
                ErrorData::invalid_params(
                    "this server keeps no audit log, so there is no record to replay",
                    None,
                )
            })?
            .clone();
        // Every actor's records: a server is driven by agents that do not
        // share the operator's user name, and a record made through this face
        // must be replayable through it.
        let record_id = args.record_id.clone();
        let entry = self
            .run_blocking(move || spacedeck::audit::find_record(&log, &record_id, ""))
            .await
            .map_err(|error| ErrorData::internal_error(error, None))?
            .map_err(|error| replay_lookup_error(&error))?;
        let replay =
            spacedeck::audit::replay_of(&entry).map_err(|e| ErrorData::invalid_params(e, None))?;

        match replay {
            spacedeck::audit::Replay::Run {
                on,
                argv,
                cwd,
                env,
                script,
            } => {
                let expression = args.hosts.clone().unwrap_or(on);
                let Json(answer) = self
                    .replay_run(ReplayRunRequest {
                        args: &args,
                        entry: &entry,
                        expression: &expression,
                        command: &argv,
                        cwd,
                        env: &env,
                        script,
                    })
                    .await?;
                Ok(Json(match answer {
                    answers::Gated::Plan(plan) => answers::Gated::Plan(plan),
                    answers::Gated::Done(run) => answers::Gated::Done(answers::Replay::Run(run)),
                }))
            }
            spacedeck::audit::Replay::Submit {
                on,
                manifest,
                digest,
            } => {
                let token = args.idempotency_token.clone().ok_or_else(|| {
                    ErrorData::invalid_params(
                        format!(
                            "record {} is a submit, and replaying it needs an \
                             `idempotency_token`: without one a retry after a timeout places the \
                             work twice",
                            entry.id
                        ),
                        None,
                    )
                })?;
                let manifest_path = manifest.clone();
                let text = self
                    .run_blocking(move || {
                        spacedeck::statedir::read_to_string_bounded(
                            &manifest_path,
                            spacedeck::statedir::MAX_STATE_READ_BYTES,
                        )
                    })
                    .await
                    .map_err(|error| ErrorData::internal_error(error, None))?
                    .map_err(|error| {
                        ErrorData::invalid_params(
                            format!("could not read {}: {error}", manifest.display()),
                            None,
                        )
                    })?;
                if spacedeck::token::digest(&text) != digest {
                    return Err(ErrorData::invalid_params(
                        format!(
                            "{} has changed since record {} submitted it; submit it afresh \
                             rather than replaying a record of a different file",
                            manifest.display(),
                            entry.id
                        ),
                        None,
                    ));
                }
                let Json(answer) = self
                    .submit(Parameters(SubmitArgs {
                        manifest: text,
                        drain: Some(false),
                        idempotency_token: token,
                        hosts: args.hosts.clone().or(on),
                        plan: args.plan,
                        plan_token: args.plan_token.clone(),
                    }))
                    .await?;
                Ok(Json(match answer {
                    answers::Gated::Plan(plan) => answers::Gated::Plan(plan),
                    answers::Gated::Done(submitted) => {
                        answers::Gated::Done(answers::Replay::Submit(Box::new(submitted)))
                    }
                }))
            }
        }
    }

    /// The half `copy` and `fetch` share: check, gate, transfer, record.
    ///
    /// A one-off goes through the same `execute_all` a named profile does, so
    /// there is one transfer implementation on this face as there is on the
    /// command line.
    async fn transfer_once(
        &self,
        request: TransferRequest<'_>,
    ) -> Result<Json<answers::Gated<answers::Transfers>>, ErrorData> {
        let TransferRequest {
            verb,
            profile,
            expression,
            plan_token,
            plan_only,
            argv,
            payload: request_payload,
        } = request;
        profile
            .validate(verb)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let hosts = self.hosts(expression)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        profile
            .check_one_destination_per_host(hosts.len())
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;

        // Construct the exact transfers before the approval gate. Besides
        // making the later execution reuse one construction, this binds the
        // local/SSH route and the canonical local paths into the private
        // approval payload. A host alias or backend change cannot confirm a
        // token for a different rsync invocation.
        let mut transfers = Vec::with_capacity(hosts.len());
        for host in &hosts {
            transfers.push(
                profile
                    .transfer_for_host(verb, host, false)
                    .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?,
            );
        }
        let mut summary = profile.plan_summary(verb, &transfers);
        if profile.mkpath {
            // Preserve the established one-off plan wording alongside the
            // concrete route and paths from the shared formatter.
            summary.push_str(" Creation mode: create missing destination parents.");
        }
        // Bind the complete normalized transfer request. This value is used
        // only by the private approval fingerprint; public plan and audit
        // answers carry the safe host and argv projections.
        let payload = json!({
            "request": request_payload,
            "direction": profile.direction,
            "sources": profile.sources.clone(),
            "to": profile.to.clone(),
            "from": profile.from.clone(),
            "into": profile.into.clone(),
            "include": profile.include.clone(),
            "exclude": profile.exclude.clone(),
            "prune_empty_dirs": profile.prune_empty_dirs,
            "mkpath": profile.mkpath,
            "delete": profile.delete,
            "verify": profile.verify.clone(),
            "rsync_args": profile.rsync_args.clone(),
            "hosts": names.clone(),
            "argv": argv.clone(),
            "transfers": transfers.iter().map(transfer_binding).collect::<Vec<_>>(),
            "max_concurrent": self.config().defaults.max_concurrent,
        });
        if let Some(plan) = self.gate_with_plan(
            &crate::state::Gate {
                face: self.face(),
                action: verb,
                token: plan_token,
                summary: &summary,
                on: expression,
                argv: argv.clone(),
                hosts: &names,
                payload,
                plan_only: false,
            },
            plan_only,
        )? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let outcomes = spacedeck::sync::execute_all(
            &transfers,
            &profile.verify,
            self.config().defaults.max_concurrent.max(1),
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let mut results = Vec::with_capacity(outcomes.len());
        for ((host, transfer), outcome) in hosts.iter().zip(&transfers).zip(outcomes) {
            let (status, error, retryable) = transfer_verdict(&outcome);
            results.push(answers::TransferResult {
                host: host.name.clone(),
                ok: outcome.ok(),
                status,
                error,
                retryable,
                exit: outcome.exit,
                files: outcome.files_transferred(),
                truncated: outcome.truncated,
                destination: transfer.destination.clone(),
            });
        }
        self.record(
            &AuditEntry::new(self.face(), verb)
                .on(expression)
                .hosts(names.clone())
                .argv(argv),
        );
        Ok(Json(answers::Gated::Done(answers::Transfers {
            schema: answers::schema(),
            ok: results.iter().all(|row| row.ok),
            direction: profile.direction.to_string(),
            transfers: results,
        })))
    }

    async fn prepare_replay_run(
        &self,
        request: &ReplayRunRequest<'_>,
    ) -> Result<PreparedReplayRun, ErrorData> {
        let hosts = self.exec_hosts(request.expression)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let script_argv;
        let mut script_body = None;
        let mut rendered = if let Some(path) = &request.script {
            let display = path.display().to_string();
            let read_path = path.clone();
            let body = self
                .run_blocking(move || {
                    spacedeck::statedir::read_to_string_bounded(
                        &read_path,
                        spacedeck::statedir::MAX_STATE_READ_BYTES,
                    )
                })
                .await
                .map_err(|error| ErrorData::internal_error(error, None))?
                .map_err(|error| {
                    ErrorData::invalid_params(format!("could not read {display}: {error}"), None)
                })?;
            script_body = Some(body.clone());
            script_argv = vec!["--script".to_owned(), display];
            spacedeck::render::Script::from_body(body)
        } else {
            script_argv = request.command.to_vec();
            spacedeck::render::Script::new(request.command.to_vec())
        };
        if let Some(cwd) = &request.cwd {
            rendered = rendered.with_cwd(cwd);
        }
        // The record names the variables it carried, not their values: a
        // secret travels on stdin and is never written to the trail.
        // So a replay lifts them from *this* process's environment, and a name
        // that is not set here is refused rather than sent empty — the failure
        // a silently absent credential produces is minutes away from its cause.
        let missing = spacedeck::env::missing(request.env);
        if !missing.is_empty() {
            return Err(ErrorData::invalid_params(
                format!(
                    "record {} carried {}, which {} not set for this server, so a replay would \
                     run without {}",
                    request.entry.id,
                    missing.join(", "),
                    if missing.len() == 1 { "is" } else { "are" },
                    if missing.len() == 1 { "it" } else { "them" }
                ),
                None,
            ));
        }
        for (name, value) in spacedeck::env::lift(request.env) {
            rendered = rendered.with_secret_env(name, value);
        }
        let options = spacedeck::exec::RunOptions::for_commands(&self.config().defaults);
        Ok(PreparedReplayRun {
            hosts,
            names,
            script_argv,
            script_body,
            rendered,
            options,
        })
    }

    /// The `run` half of a replay: the gate, the run, and a record that says
    /// which record it came from.
    ///
    /// Not `run`'s own body, because a replay carries a working directory and
    /// an environment that a `run` call over this face cannot: they came from
    /// wherever the original ran, and dropping them would replay something
    /// else.
    async fn replay_run(
        &self,
        request: ReplayRunRequest<'_>,
    ) -> Result<Json<answers::Gated<answers::ReplayRun>>, ErrorData> {
        let PreparedReplayRun {
            hosts,
            names,
            script_argv,
            script_body,
            rendered,
            options,
        } = self.prepare_replay_run(&request).await?;
        let summary = format!(
            "replay {} on {} host(s): {}",
            request.entry.id,
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate_with_plan(
            &crate::state::Gate {
                face: self.face(),
                action: "replay",
                token: request.args.plan_token.as_deref(),
                summary: &summary,
                on: request.expression,
                argv: script_argv.clone(),
                hosts: &names,
                payload: json!({
                    "record_id": request.entry.id,
                    "hosts": request.expression,
                    "argv": script_argv.clone(),
                    "cwd": request.cwd.clone(),
                    "env_names": request.env.to_vec(),
                    "script": request.script.as_ref().map(|path| path.display().to_string()),
                    "script_body": script_body,
                    "timeout_secs": options.timeout.as_secs(),
                    "max_concurrent": options.max_concurrent,
                    "retries": options.retries,
                    "retry_backoff_ms": options.retry_backoff.as_millis(),
                    "aggregate_output_bytes": options.aggregate_output_bytes,
                }),
                plan_only: false,
            },
            request.args.plan.unwrap_or(false),
        )? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let wire = spacedeck::WireCommand::default();
        let results = spacedeck::exec::run(self.transport(), &hosts, &rendered, &wire, &options)
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        let summary_counts = Summary::of(&results);
        self.record(
            &AuditEntry::for_run(spacedeck::audit::RunRecord {
                face: self.face(),
                on: request.expression,
                hosts: &names,
                argv: &script_argv,
                cwd: request.cwd.as_deref(),
                env: request.env,
                script: request
                    .script
                    .as_ref()
                    .map(|path| path.display().to_string())
                    .as_deref(),
                replay_of: Some(&request.entry.id),
            })
            .summary(summary_counts),
        );
        let folds = spacedeck::contract::fold_results(&results);
        Ok(Json(answers::Gated::Done(answers::ReplayRun {
            schema: answers::schema(),
            ok: summary_counts.failed == 0 && summary_counts.unreachable == 0,
            replay_of: request.entry.id.clone(),
            folded: folded(&results, folds),
            summary: summary_counts,
        })))
    }

    /// Queue a manifest's jobs onto the fleet.
    ///
    /// `idempotency_token` is required rather than optional: an agent that
    /// retries after a timeout is the ordinary case, and without a token the
    /// retry launches a second copy of work that is already running.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn submit(
        &self,
        Parameters(args): Parameters<SubmitArgs>,
    ) -> Result<Json<answers::Gated<answers::Submit>>, ErrorData> {
        if args.idempotency_token.is_empty() {
            return Err(ErrorData::invalid_params(
                "idempotency_token is required and may not be empty",
                None,
            ));
        }
        // Read, override, expand, resolve and dispatch by manifest kind — in
        // core, so this face cannot drift from the command line about
        // where a manifest's jobs may land. A gang stays a gang all the way to
        // target-side admission; it never passes through matrix expansion.
        let prepared = schedule::prepare_submission(
            &args.manifest,
            args.hosts.as_deref(),
            None,
            &self.config().limits,
            &|on| self.exec_hosts(on).map_err(|e| e.to_string()),
        )
        .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let names: Vec<String> = prepared.hosts().iter().map(|h| h.name.clone()).collect();
        let expression = prepared.manifest().manifest.on.clone();
        let total = match &prepared {
            schedule::PreparedSubmission::Matrix(matrix) => matrix.planned.len(),
            schedule::PreparedSubmission::Gang(gang) => gang.plan.workers as usize,
        };
        let command_previews = submission_command_previews(&prepared)
            .map_err(|error| ErrorData::invalid_params(error.to_string(), None))?;
        let drain_all = args.drain.unwrap_or(false);
        let submit_options = self.submit_options(Some(args.idempotency_token.clone()), drain_all);
        let effective_manifest_fingerprint = prepared
            .manifest()
            .effective_fingerprint()
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let approval_config = self.approval_config();
        let approval_targets = self.approval_targets(prepared.hosts());

        // A token claim is the only submit step that needs the configured
        // authority. A wide first call is still allowed to mint a local
        // approval plan; the authority is required before the confirming call
        // (or an automatically confirmed small call), before that plan token
        // can be consumed or any target-side state is touched.
        if !args.plan.unwrap_or(false)
            && (args.plan_token.is_some()
                || prepared.hosts().len() <= self.config().limits.autoconfirm_max_hosts)
        {
            let _ = self.require_token_authority()?;
        }

        // The plan names the job set, not the placement: placement is
        // recomputed at drain time by design, and implying host-level approval
        // would be a promise this cannot keep.
        let mut summary = format!(
            "submit {} manifest {:?}: {} job(s), placed among {} candidate host(s) ({}). \
             Placement is chosen at drain time, so this approves the job set rather \
             than a host assignment.",
            match prepared.kind() {
                spacedeck::manifest::ManifestKind::Matrix => "matrix",
                spacedeck::manifest::ManifestKind::Gang => "gang",
            },
            prepared.manifest().manifest.name,
            total,
            names.len(),
            names.join(", ")
        );
        spacedeck::manifest::append_command_previews(&mut summary, &command_previews);
        if let Some(plan) = self.gate_with_plan(
            &crate::state::Gate {
                face: self.face(),
                action: "submit",
                token: args.plan_token.as_deref(),
                summary: &summary,
                on: &expression,
                argv: vec![prepared.manifest().manifest.name.clone()],
                hosts: &names,
                payload: json!({
                    "manifest_id": prepared.manifest().manifest.name.clone(),
                    "manifest_digest": effective_manifest_fingerprint,
                    "kind": match prepared.kind() {
                        spacedeck::manifest::ManifestKind::Matrix => "matrix",
                        spacedeck::manifest::ManifestKind::Gang => "gang",
                    },
                    "hosts": expression.clone(),
                    "drain": drain_all,
                    "idempotency_token": args.idempotency_token.clone(),
                    "max_parallel": prepared.max_parallel(),
                    "allow_degraded": submit_options.allow_degraded,
                    "retention_days": submit_options.retention_days,
                    "concurrency": submit_options.concurrency,
                    "env_passthrough": submit_options.env_passthrough.clone(),
                    "max_tenants": submit_options.max_tenants,
                    "config": approval_config,
                    "targets": approval_targets,
                }),
                plan_only: false,
            },
            args.plan.unwrap_or(false),
        )? {
            let mut plan = plan;
            plan.jobs = command_previews;
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let client = self.job_client();
        let (authority, _) = self.require_token_authority()?;
        let submitted = schedule::submit_prepared_with_authority(
            &client,
            &prepared,
            &submit_options,
            &authority,
            self.inventory().hosts(),
            &schedule::Recorder::for_manifest(&prepared.manifest().manifest.name)
                .with_ledger(self.ledger_store().cloned())
                .with_job_done(self.config().hooks.job_done.clone()),
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let (finished, running, unplaced, ok, note) = match submitted {
            schedule::SubmittedSubmission::AlreadyDone { owner } => {
                return Ok(Json(answers::Gated::Done(answers::Submit::Already(
                    answers::AlreadySubmitted {
                        schema: answers::schema(),
                        ok: true,
                        idempotent: true,
                        manifest_id: owner,
                        note: "this idempotency token was already used; nothing was submitted"
                            .to_owned(),
                    },
                ))));
            }
            schedule::SubmittedSubmission::Matrix(placed) => {
                let report = placed.report;
                let ok = report.failed() == 0 && report.unplaced.is_empty();
                let note = if drain_all {
                    "the queue was drained to completion"
                } else {
                    "only what fits now was placed; call submit again with drain=true, \
                     or use the CLI's resume, to run the rest"
                };
                (
                    report
                        .finished
                        .iter()
                        .map(|j| answers::FinishedJob {
                            job_id: j.id.clone(),
                            host: j.host.clone(),
                            tag: j.tag.clone(),
                            status: j.status.to_string(),
                        })
                        .collect(),
                    running_jobs(&report.running),
                    unplaced_jobs(&report.unplaced),
                    ok,
                    note.to_owned(),
                )
            }
            schedule::SubmittedSubmission::Gang(placed) => {
                let running = placed
                    .launched
                    .iter()
                    .map(|(_, host, id)| answers::RunningJob {
                        job_id: id.clone(),
                        host: host.clone(),
                        tag: None,
                    })
                    .collect();
                let note = format!(
                    "gang admitted {} of {} rank(s); supervision is unsupervised over MCP",
                    placed.admission.world_size, total
                );
                (Vec::new(), running, Vec::new(), true, note)
            }
        };

        self.record(
            &AuditEntry::new(self.face(), "submit")
                .on(&expression)
                .hosts(names.clone())
                .argv([prepared.manifest().manifest.name.clone()]),
        );
        Ok(Json(answers::Gated::Done(answers::Submit::Placed(
            Box::new(answers::Submitted {
                schema: answers::schema(),
                // A failed job counts. This asked only whether everything was
                // *placed*, so a drain in which every job ran and every job
                // exited non-zero came back `ok: true` — while the CLI, over
                // the same core and the same report, called it a failure. Two
                // faces are allowed to say different things; they are not
                // allowed to disagree about whether the work succeeded.
                ok,
                manifest_id: prepared.manifest().manifest.name.clone(),
                total,
                finished,
                running,
                unplaced,
                note,
            }),
        ))))
    }

    /// Whether each host can carry detached jobs, and what it is missing.
    ///
    /// The `config check` verb, which had no tool at all — so an agent could
    /// place work on a host and only then discover that it has no `setsid`, or
    /// push to one that has no `rsync`. Read-only, and it answers before a
    /// transfer rather than during one.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn config_check(
        &self,
        Parameters(args): Parameters<ConfigCheckArgs>,
    ) -> Result<Json<answers::ConfigCheck>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let reports = spacedeck::capability::probe_all(
            self.transport(),
            &hosts,
            self.config().defaults.max_concurrent.max(1),
        )
        .await;
        Ok(Json(answers::ConfigCheck {
            schema: answers::schema(),
            hosts: reports,
        }))
    }

    /// What was run against this fleet, newest first.
    ///
    /// Reads the audit log rather than a second store: every mutating action is
    /// already one line there, and the design guarantees no secret is, because values
    /// that must not be readable travel as channel data and never enter argv.
    /// The question it answers is "what did I run on that host yesterday",
    /// which an agent otherwise has no way to ask at all.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn history(
        &self,
        Parameters(args): Parameters<HistoryArgs>,
    ) -> Result<Json<answers::HistoryAnswer>, ErrorData> {
        let Some(log) = self.audit_log() else {
            return Ok(Json(answers::HistoryAnswer::None(answers::NoHistory {
                schema: answers::schema(),
                records: Vec::new(),
                note: "this server records no audit trail, so it has no history".to_owned(),
            })));
        };
        let log = log.clone();
        let plans = args.plans.unwrap_or(false);
        let limit = args.limit.unwrap_or(20).min(200);
        let actor = if args.all_actors.unwrap_or(false) {
            String::new()
        } else {
            std::env::var("USER").unwrap_or_default()
        };
        let action = args.action;
        let host = args.host;
        let read = self
            .run_blocking(move || {
                log.read_counted(limit, &|entry| {
                    if !plans && entry.plan_only {
                        return false;
                    }
                    if !actor.is_empty() && entry.actor != actor {
                        return false;
                    }
                    if let Some(action) = &action {
                        if &entry.action != action {
                            return false;
                        }
                    }
                    if let Some(host) = &host {
                        if !entry.hosts.iter().any(|h| h == host) {
                            return false;
                        }
                    }
                    true
                })
            })
            .await
            .map_err(|error| ErrorData::internal_error(error, None))?
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        Ok(Json(answers::HistoryAnswer::Records(answers::History {
            schema: answers::schema(),
            records: read.entries,
            skipped_lines: read.skipped,
        })))
    }

    /// The plan tokens this fleet has minted and not yet consumed.
    ///
    /// An agent that issued a plan and changed its mind had no way to see it,
    /// let alone withdraw it — so the token sat until it expired, still able to
    /// authorise the call.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn plans_list(
        &self,
        Parameters(NoArgs {}): Parameters<NoArgs>,
    ) -> Result<Json<answers::PlansList>, ErrorData> {
        // The scan reads and may delete every file in the store, on a state
        // root that allows to be a slow or networked `$HOME`. On the
        // async worker that is a stalled runtime thread rather than a slow
        // listing, and this face serves other calls from the same threads.
        let store = self.plans().clone();
        let pending = self
            .run_blocking(move || store.pending(spacedeck::plan::now_secs()))
            .await
            .map_err(|error| ErrorData::internal_error(error, None))?
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?
            .into_iter()
            .take(MAX_PENDING_PLANS)
            .collect::<Vec<_>>();
        Ok(Json(answers::PlansList {
            schema: answers::schema(),
            plans: pending
                .into_iter()
                .map(|plan| answers::PlanSummary {
                    schema: plan.schema,
                    token: if crate::state::Grant::current()
                        .is_some_and(|grant| grant == crate::state::Grant::ReadOnly)
                    {
                        "(redacted: this token needs the full grant)".to_owned()
                    } else {
                        plan.token
                    },
                    action: plan.action,
                    summary: plan.summary,
                    hosts: plan.hosts,
                    minted_at: plan.minted_at,
                    expires_at: plan.expires_at,
                })
                .collect(),
        }))
    }

    /// Withdraw a plan token before it is used or expires.
    ///
    /// Not destructive in the sense the annotation means: revoking a token
    /// removes an *authorisation*, so the failure mode is that something does
    /// not happen. That is the safe direction, and it is why this needs no gate
    /// of its own.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = false))]
    pub(crate) async fn plans_revoke(
        &self,
        Parameters(args): Parameters<PlansRevokeArgs>,
    ) -> Result<Json<answers::PlansRevoke>, ErrorData> {
        // A missing token is not an error: an agent revoking something that
        // has already been used, revoked or expired has got the outcome it
        // wanted, and reporting a failure would invite a retry loop over a
        // token that will never exist again.
        let store = self.plans().clone();
        let token = args.plan_token;
        let revoked = match self
            .run_blocking(move || store.revoke(&token))
            .await
            .map_err(|error| ErrorData::internal_error(error, None))?
        {
            Ok(()) => true,
            Err(spacedeck::plan::PlanError::Unknown { .. }) => false,
            Err(error) => return Err(ErrorData::internal_error(error.to_string(), None)),
        };
        // The plan token is a bearer credential. Keep it out of the audit
        // trail even after revocation, where it could otherwise be recovered
        // from history by a caller who cannot spend it.
        self.record(&AuditEntry::new(self.face(), "plans revoke").argv(["revoke"]));
        Ok(Json(answers::PlansRevoke {
            schema: answers::schema(),
            ok: true,
            revoked,
            note: if revoked {
                "the token can no longer authorise anything"
            } else {
                "no such token; it was already used, revoked, or expired"
            }
            .to_owned(),
        }))
    }

    /// Re-adopt a stored manifest and place matrix work that is left.
    ///
    /// The whole point, reachable from an agent: the manifest's text and
    /// every job it produced live on the targets, so this works from a process
    /// that has never seen the file. An agent whose session ended mid-drain had
    /// no way back before this — the jobs kept running, and nothing would ever
    /// place the rest of the queue.
    ///
    /// It places what fits and returns, rather than draining to completion. A
    /// tool call that blocked for the length of a sweep is not a tool an agent
    /// can use; poll `job_status`, and call this again for the rest. A partial
    /// gang restart is refused because its original admission and peer world
    /// must remain fixed.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn resume(
        &self,
        Parameters(args): Parameters<ResumeArgs>,
    ) -> Result<Json<answers::Gated<answers::ResumeAnswer>>, ErrorData> {
        let expression = args.hosts.clone().unwrap_or_else(|| "@all".to_owned());
        let client = self.job_client();

        // A configured authority is the one stable home for a manifest. The
        // placement set may be narrowed or reordered between calls, so using
        // the caller's candidates as the search source would make resume
        // depend on whichever worker happened to be selected first. Keep the
        // legacy search only for deployments that predate the authority
        // setting; they retain their hash-derived manifest homes.
        let search = if self.token_authority().is_some() {
            let (_, authority_host) = self.require_token_authority()?;
            vec![authority_host]
        } else {
            self.exec_hosts(&expression)?
        };

        // `Manifest::expand` intentionally rejects gangs. Inspect the stored
        // kind first so a partial gang resume is refused rather than falling
        // through the matrix-only resumption API.
        if let StoredResume::Gang(gang) = self
            .find_gang_resume(&client, &search, &args.manifest_id, args.hosts.as_deref())
            .await?
        {
            return Self::resume_gang(&args, *gang);
        }

        // Find, parse, expand, subtract what already ran, resolve — in core.
        // `search` is where the stored manifest is looked for; the
        // candidates come from the manifest's own expression, narrowed by each
        // job's `on`, exactly as at submit. Retained jobs are read across both,
        // so a point already on a worker is not placed again when the search
        // was the token authority alone.
        //
        // An explicit `hosts` is the narrowing of the manifest core loads, the
        // CLI's `--on` exactly: it intersects each remaining job's own
        // host set and never replaces it, so `hosts: "queue9"` cannot place
        // outside a stored `on = "@queues"`. Without `hosts` there is no
        // narrowing, and the stored expressions resolve as they always have.
        let narrowing = args.hosts.as_deref();
        let resolve = |on: &str| self.exec_hosts(on);
        let found = schedule::find_resumption(
            &client,
            &search,
            &args.manifest_id,
            None,
            &self.config().limits,
            &|on| resolve(on).map_err(|e| e.to_string()),
            self.config().defaults.max_concurrent.max(1),
            narrowing,
        )
        .await
        .map_err(|e| match e {
            schedule::ResumeError::NotStored { name } => ErrorData::invalid_params(
                format!(
                    "no stored manifest {name:?} on any host matching {expression}; submit it \
                     once and it becomes resumable"
                ),
                None,
            ),
            // The advice names this face's own lever, so it is one an agent
            // can act on: a `hosts` that leaves a dead host out lets the
            // resume proceed past it, and names it.
            unreachable @ schedule::ResumeError::Unreachable { .. } => {
                let mut error = resume_error(&unreachable);
                error.message = format!(
                    "{}; nothing was placed. Bring the hosts back, or narrow `hosts` to leave out \
                     one you know is gone for good",
                    error.message
                )
                .into();
                error
            }
            other => resume_error(&other),
        })?;

        let command_previews =
            spacedeck::manifest::preview_matrix(&found.manifest, &found.remaining)
                .map_err(|error| ErrorData::invalid_params(error.to_string(), None))?;

        if found.remaining.is_empty() && !args.plan.unwrap_or(false) && args.plan_token.is_none() {
            return Ok(Json(answers::Gated::Done(answers::ResumeAnswer::Preview(
                answers::ResumePreview {
                    schema: answers::schema(),
                    ok: true,
                    manifest_id: args.manifest_id.clone(),
                    found_on: found.found_on.clone(),
                    total: found.planned.len(),
                    already_placed: found.existing.len(),
                    remaining: found.remaining.len(),
                    placed_now: 0,
                    unread_excluded: found.unread_excluded.clone(),
                    liveness_errors: resume_liveness_errors(&found.liveness_errors),
                    jobs: command_previews,
                },
            ))));
        }

        // Bind approval to the candidate pool of the complete stored
        // manifest, rather than the pool for only the points still left.
        // Finished points can remove a per-job `on` expression from the
        // recomputed remainder; that is a safe shrink, not permission to
        // change the approved placement boundary. A later inventory change
        // that widens this pool still changes the HMAC-bound payload and is
        // refused at confirmation.
        //
        // The narrowing cuts that pool the way it cuts placement: an
        // intersection, so the bound candidates never name a host the stored
        // manifest does not, and a different `hosts` binds different ones.
        //
        // A job's `on` resolves leniently here, as it does for core's read: a
        // finished job whose `on` names a host since removed made the plan
        // fail with a host-set error although nothing will be placed there.
        // A *remaining* job's `on` has already resolved strictly in
        // `find_resumption`, so every host placement may use is still bound;
        // expressions are walked in sorted order, so the pool is deterministic.
        let manifest_expression = found.manifest.manifest.on.clone();
        let mut approval_hosts = resolve(&manifest_expression)?;
        for job_expression in found
            .planned
            .iter()
            .map(|job| job.on.as_str())
            .filter(|on| *on != manifest_expression)
            .collect::<std::collections::BTreeSet<_>>()
        {
            let Ok(resolved) = resolve(job_expression) else {
                continue;
            };
            for host in resolved {
                if !approval_hosts.iter().any(|h| h.name == host.name) {
                    approval_hosts.push(host);
                }
            }
        }
        if let Some(narrowing) = narrowing {
            let narrowed = resolve(narrowing)?;
            approval_hosts.retain(|host| narrowed.iter().any(|h| h.name == host.name));
        }
        let names: Vec<String> = approval_hosts.iter().map(|h| h.name.clone()).collect();

        // Gated like `submit`, because it is a submit: this places work on
        // machines, and an agent that had a gated `submit` refused must not
        // find the same placement ungated one verb over.
        let mut summary = format!(
            "resume manifest {:?}: {} of {} job(s) left, placed among {} candidate host(s) ({}). \
             Placement is chosen at drain time, so this approves the job set rather \
             than a host assignment.",
            args.manifest_id,
            found.remaining.len(),
            found.planned.len(),
            names.len(),
            names.join(", ")
        );
        spacedeck::manifest::append_command_previews(&mut summary, &command_previews);
        if !found.unread_excluded.is_empty() {
            summary.push_str(&unread_excluded_note(&found.unread_excluded));
        }
        append_resume_liveness_summary(&mut summary, &found.liveness_errors);
        let resume_options = self.submit_options(None, false);
        if let Some(mut plan) = self.gate_with_plan(
            &crate::state::Gate {
                face: self.face(),
                action: "resume",
                token: args.plan_token.as_deref(),
                summary: &summary,
                on: &expression,
                argv: vec![args.manifest_id.clone()],
                hosts: &names,
                payload: json!({
                    "manifest_id": args.manifest_id.clone(),
                    "hosts": expression.clone(),
                    "remaining": found.remaining.iter().map(|job| job.index).collect::<Vec<_>>(),
                    "candidates": names.clone(),
                    "unread_excluded": found.unread_excluded.clone(),
                    "manifest": found.manifest.clone(),
                    "max_parallel": found.max_parallel,
                    "host_sets": found.host_sets.clone(),
                    "allow_degraded": resume_options.allow_degraded,
                    "retention_days": resume_options.retention_days,
                    "concurrency": resume_options.concurrency,
                    "env_passthrough": resume_options.env_passthrough.clone(),
                    "max_tenants": resume_options.max_tenants,
                }),
                plan_only: false,
            },
            args.plan.unwrap_or(false),
        )? {
            plan.liveness_errors = resume_liveness_errors(&found.liveness_errors);
            let mut plan = plan;
            plan.jobs = command_previews;
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        // Placed, not drained: an agent's call returns, and the queue is
        // picked up by the next `resume`.
        let report = schedule::resume_manifest(
            &client,
            &found,
            &resume_options,
            &schedule::Recorder::for_manifest(&found.manifest.manifest.name)
                .with_ledger(self.ledger_store().cloned())
                .with_job_done(self.config().hooks.job_done.clone()),
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        self.record(
            &AuditEntry::new(self.face(), "resume")
                .on(&expression)
                .hosts(names)
                .argv([args.manifest_id.clone()]),
        );
        Ok(Json(answers::Gated::Done(answers::ResumeAnswer::Placed(
            Box::new(answers::Resume {
                schema: answers::schema(),
                ok: report.unplaced.is_empty(),
                manifest_id: args.manifest_id.clone(),
                found_on: found.found_on.clone(),
                total: found.planned.len(),
                already_placed: found.existing.len(),
                remaining: found.remaining.len(),
                running: running_jobs(&report.running),
                unplaced: unplaced_jobs(&report.unplaced),
                note: "what fitted now was placed; call resume again for the rest".to_owned(),
                unread_excluded: found.unread_excluded.clone(),
                liveness_errors: resume_liveness_errors(&found.liveness_errors),
            }),
        ))))
    }

    /// Finds a stored gang and computes whether all ranks are present.
    ///
    /// A stored matrix manifest comes back as [`StoredResume::NotGang`]; the
    /// matrix path loads it again through `find_resumption`, which is where an
    /// explicit `hosts` narrows it.
    ///
    /// The manifest itself comes from the configured authority when one is
    /// present, while existing rank state is reconciled across every host on
    /// which the stored gang could have placed a rank. A worker set is one
    /// unit: every retained job must carry valid rank metadata before the
    /// server can call the set complete. Status is retained for the preview,
    /// but does not change rank completeness.
    #[allow(clippy::too_many_lines)]
    async fn find_gang_resume(
        &self,
        client: &spacedeck::jobs::JobClient<'_>,
        search: &[spacedeck::Host],
        manifest_id: &str,
        narrowing: Option<&str>,
    ) -> Result<StoredResume, ErrorData> {
        // Counted, not lenient: a stored gang whose only copy is on a host that
        // did not answer was "no gang here", and the matrix path then called it
        // "not stored". Missing falls through to `find_resumption`,
        // which gives the caller the not-stored refusal.
        let (found_on, text) = match client.find_manifest_counted(search, manifest_id).await {
            spacedeck::jobs::ManifestSearch::Found { host, text } => (host, text),
            spacedeck::jobs::ManifestSearch::Missing => return Ok(StoredResume::NotGang),
            spacedeck::jobs::ManifestSearch::Unanswered(unanswered) => {
                let error = schedule::ResumeError::unreachable(manifest_id, unanswered)
                    .ok_or_else(|| {
                        ErrorData::internal_error("an unanswered search named no host", None)
                    })?;
                return Err(resume_error(&error));
            }
        };
        let manifest = spacedeck::manifest::Manifest::from_toml(&text)
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        if manifest.manifest.kind != spacedeck::manifest::ManifestKind::Gang {
            return Ok(StoredResume::NotGang);
        }
        // The stored manifest's default set is required for a complete read,
        // but a rank-specific `on` may have disappeared since admission. CLI
        // resume treats that historical set as adding no hosts, so keep the
        // shared gang plan while making only the default expression strict.
        let manifest_on = manifest.manifest.on.clone();
        let prepared = schedule::prepare_submission(
            &text,
            None,
            None,
            &self.config().limits,
            &|on| match self.exec_hosts(on) {
                Ok(hosts) => Ok(hosts),
                Err(_error) if on != manifest_on => Ok(Vec::new()),
                Err(error) => Err(error.to_string()),
            },
        )
        .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        let schedule::PreparedSubmission::Gang(prepared) = prepared else {
            return Err(ErrorData::internal_error(
                "stored gang manifest was prepared as a matrix",
                None,
            ));
        };

        let narrowed = narrowing
            .map(|expression| {
                self.exec_hosts(expression).map(|hosts| {
                    hosts
                        .into_iter()
                        .map(|host| host.name)
                        .collect::<std::collections::BTreeSet<_>>()
                })
            })
            .transpose()?;

        // Read every host on which this gang could have placed a rank: the
        // stored default set, each resolvable rank-specific set, and the
        // manifest-search hosts. This matches CLI resume and avoids unrelated
        // inventory outages changing the answer.
        let mut read_hosts = prepared.hosts.clone();
        for rank in &prepared.plan.ranks {
            let Some(on) = rank.on.as_deref() else {
                continue;
            };
            let Ok(hosts) = self.exec_hosts(on) else {
                continue;
            };
            for host in hosts {
                if !read_hosts.iter().any(|existing| existing.name == host.name) {
                    read_hosts.push(host);
                }
            }
        }
        for host in search {
            if !read_hosts.iter().any(|existing| existing.name == host.name) {
                read_hosts.push(host.clone());
            }
        }

        // Read every retained rank, including healthy excluded hosts.
        // Explicit narrowing may tolerate unanswered excluded hosts, but never
        // removes observed ranks or relaxes the completeness check below.
        // The strict read
        // stopped at the first failure and named one host, and it treated a
        // job directory the retention sweep removed mid-read as missing, so a
        // prune race answered `not_found`. A host that did not answer is
        // `unreachable` with `hosts`; a record that answered unreadable is its
        // own refusal naming the directory.
        let mut read = client
            .jobs_of_manifest_counted(
                &read_hosts,
                manifest_id,
                self.config().defaults.max_concurrent.max(1),
            )
            .await;
        let mut unread_excluded = Vec::new();
        if let Some(narrowed) = &narrowed {
            read.unreachable.retain(|(host, _)| {
                if narrowed.contains(host) {
                    true
                } else {
                    unread_excluded.push(host.clone());
                    false
                }
            });
        }
        unread_excluded.sort();
        if let Some(error) = schedule::ResumeError::incomplete_read(manifest_id, &mut read) {
            return Err(resume_error(&error));
        }
        let existing = read.jobs;
        let liveness_errors = read.liveness_errors;
        let validated = match spacedeck::ops::validate_gang_resume_members(
            manifest_id,
            &prepared.plan,
            existing.clone(),
        ) {
            Ok(validated) => validated,
            Err(spacedeck::ops::GangWatchError::EmptyMembership { .. }) => {
                let message = if unread_excluded.is_empty() {
                    format!(
                        "gang {manifest_id:?} has no retained ranks to resume; submit it again with a new --token"
                    )
                } else {
                    format!(
                        "gang {manifest_id:?} has no retained ranks on the hosts that answered; {} outside `hosts` did not answer and may still hold ranks",
                        unread_excluded.join(", ")
                    )
                };
                return Err(ErrorData::invalid_params(
                    message,
                    Some(json!({
                        "code": "not_found",
                        "unread_excluded": unread_excluded,
                    })),
                ));
            }
            Err(error) => return Err(ErrorData::internal_error(error.to_string(), None)),
        };
        let remaining = if validated.missing_ranks.is_empty() {
            // An elastic admission may be smaller than the requested worker
            // count. Once every admitted rank is present, there is no rank to
            // add to that co-scheduled world.
            Vec::new()
        } else {
            let observed = validated
                .members
                .iter()
                .filter_map(|member| member.rank)
                .collect::<std::collections::BTreeSet<_>>();
            prepared
                .plan
                .ranks
                .iter()
                .filter(|rank| rank.rank < validated.world_size && !observed.contains(&rank.rank))
                .cloned()
                .collect()
        };
        Ok(StoredResume::Gang(Box::new(GangResume {
            found_on,
            existing,
            liveness_errors,
            admitted_world_size: usize::try_from(validated.world_size).unwrap_or(usize::MAX),
            remaining,
            unread_excluded,
        })))
    }

    /// Reports a stored gang, refusing a partial restart.
    fn resume_gang(
        args: &ResumeArgs,
        gang: GangResume,
    ) -> Result<Json<answers::Gated<answers::ResumeAnswer>>, ErrorData> {
        let GangResume {
            found_on,
            existing,
            liveness_errors,
            admitted_world_size,
            remaining,
            unread_excluded,
            ..
        } = gang;
        if !remaining.is_empty() {
            let excluded = if unread_excluded.is_empty() {
                String::new()
            } else {
                format!(
                    "; unanswered hosts excluded by narrowing: {} (they may still hold ranks)",
                    unread_excluded.join(", ")
                )
            };
            return Err(ErrorData::invalid_params(
                format!(
                    "gang manifest {:?} has {} rank(s) without the original admission; partial gang resume is refused, rerun the complete submission after reconciling its target state{excluded}",
                    args.manifest_id,
                    remaining.len(),
                ),
                Some(json!({
                    "code": "invalid_arguments",
                    "unread_excluded": unread_excluded,
                })),
            ));
        }
        Ok(Json(answers::Gated::Done(answers::ResumeAnswer::Preview(
            answers::ResumePreview {
                schema: answers::schema(),
                ok: true,
                manifest_id: args.manifest_id.clone(),
                found_on,
                total: admitted_world_size,
                already_placed: existing.len(),
                remaining: 0,
                placed_now: 0,
                unread_excluded,
                liveness_errors: resume_liveness_errors(&liveness_errors),
                jobs: Vec::new(),
            },
        ))))
    }

    /// Stop a job, killing its whole process group.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn job_cancel(
        &self,
        Parameters(args): Parameters<JobCancelArgs>,
    ) -> Result<Json<answers::Gated<answers::Cancel>>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = self.job_client();

        // The MCP spec specifies `job_id | manifest_id | gang_id`, and this face had only
        // the first — so an agent that submitted a fifty-point sweep could stop
        // it only one job at a time, while the CLI stopped it in one call. Two
        // faces over one core should not disagree about what a verb can name.
        let crate::state::ResolvedCancel {
            targets,
            unreachable,
            what,
        } = self.resolve_cancel(&client, &hosts, &args).await?;
        let unanswered: Vec<String> = unreachable.iter().map(|(h, _)| h.name.clone()).collect();
        if targets.is_empty() {
            // Nothing found on the hosts that answered is only "nothing to
            // cancel" when every host answered. With the only host running the
            // manifest switched off this said "matched no running job", and an
            // agent took that as done while the jobs kept running.
            if let Some(error) = unreachable_cancel_error(&what, unreachable) {
                return Err(error);
            }
            return Err(ErrorData::invalid_params(
                format!("{what} matched no running job in that host set"),
                None,
            ));
        }

        let names: Vec<String> = targets
            .iter()
            .map(|(host, _)| host.name.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut summary = format!(
            "cancel {} job(s) for {what} on {}",
            targets.len(),
            names.join(", ")
        );
        if !unanswered.is_empty() {
            // Said in the sentence a person approves, not only in the payload:
            // "cancel 3 jobs" reads as the whole sweep unless it says which
            // hosts it could not see.
            summary = format!(
                "{summary}; {} host(s) could not be asked and may still be running jobs for \
                 {what}: {}",
                unanswered.len(),
                unanswered.join(", ")
            );
        }
        let grace = args
            .grace_secs
            .unwrap_or(spacedeck::launch::DEFAULT_KILL_GRACE_SECS);
        if let Some(plan) = self.gate_with_plan(
            &crate::state::Gate {
                face: self.face(),
                action: "job_cancel",
                token: args.plan_token.as_deref(),
                summary: &summary,
                on: args.hosts.as_deref().unwrap_or("@all"),
                argv: vec![what.clone()],
                hosts: &names,
                // `unreachable` is bound with the jobs: the approval
                // was given for a plan that named these unanswered hosts, and a
                // confirmation that resolves a different set — a host that came
                // back, or another that went away — is refused as a different
                // call rather than executed under a summary nobody read. The
                // list is sorted by the core, so an unchanged fleet recomputes
                // the same payload.
                payload: json!({
                    "job_id": args.job_id,
                    "manifest_id": args.manifest_id,
                    "gang_id": args.gang_id,
                    "grace_secs": grace,
                    "jobs": targets.iter().map(|(h, id)| json!({
                        "host": h.name,
                        "job_id": id,
                    })).collect::<Vec<_>>(),
                    "unreachable": unanswered,
                }),
                plan_only: false,
            },
            args.plan.unwrap_or(false),
        )? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        // Every target is asked, whatever the one before it answered: a failure
        // on the second host used to return an internal error and discard the
        // rows of jobs already stopped, so a caller could not tell what had
        // happened.
        let mut results = Vec::with_capacity(targets.len());
        for (host, id) in &targets {
            let row = match client.cancel(host, id, grace).await {
                Ok(outcome) => answers::CancelledJob {
                    host: host.name.clone(),
                    job_id: id.clone(),
                    outcome: format!("{outcome:?}"),
                    stopped: cancel_stopped(outcome),
                    error: None,
                    retryable: None,
                },
                Err(error) => {
                    let error = spacedeck::ops::FleetError::from(error);
                    answers::CancelledJob {
                        host: host.name.clone(),
                        job_id: id.clone(),
                        outcome: "failed".to_owned(),
                        stopped: false,
                        error: Some(error.message),
                        retryable: Some(error.retryable),
                    }
                }
            };
            results.push(row);
        }
        // Every host the call asked, the unanswered ones included, as the
        // command line records its whole resolved host set: a trail naming
        // only where jobs were found hid the hosts a cancel could not see
        //
        let audited: std::collections::BTreeSet<&String> =
            names.iter().chain(unanswered.iter()).collect();
        self.record(
            &AuditEntry::new(self.face(), "job_cancel")
                .on(args.hosts.as_deref().unwrap_or("@all"))
                .hosts(audited)
                .argv([what.clone()]),
        );
        let unreachable = unreachable
            .into_iter()
            .map(|(host, error)| {
                let error = spacedeck::ops::FleetError::from(error);
                answers::CancelUnreachable {
                    host: host.name,
                    error: error.message,
                    retryable: error.retryable,
                }
            })
            .collect();
        Ok(Json(answers::Gated::Done(cancel_answer(
            results,
            unreachable,
        ))))
    }

    /// Execute a named sync profile.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn sync(
        &self,
        Parameters(args): Parameters<SyncArgs>,
    ) -> Result<Json<answers::Gated<answers::Sync>>, ErrorData> {
        let profile = spacedeck::sync::lookup(&self.config().sync, &args.profile)
            .map_err(|error| profile_lookup_error(&error))?;
        let profile_expression = profile
            .host_set(&args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let (expression, hosts) = self.sync_hosts(&profile_expression, args.on.as_deref())?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let mut transfers = Vec::with_capacity(hosts.len());
        for host in &hosts {
            transfers.push(
                profile
                    .transfer_for_host(&args.profile, host, false)
                    .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?,
            );
        }

        let summary = profile.plan_summary(&args.profile, &transfers);
        if let Some(plan) = self.gate_with_plan(
            &crate::state::Gate {
                face: self.face(),
                action: "sync",
                token: args.plan_token.as_deref(),
                summary: &summary,
                on: &expression,
                argv: if args.on.is_some() {
                    vec![args.profile.clone(), "--on".to_owned(), expression.clone()]
                } else {
                    vec![args.profile.clone()]
                },
                hosts: &names,
                payload: json!({
                    "profile": &args.profile,
                    "profile_hosts": profile_expression.clone(),
                    "on": expression.clone(),
                    "hosts": names.clone(),
                    "direction": profile.direction,
                    "sources": profile.sources.clone(),
                    "to": profile.to.clone(),
                    "from": profile.from.clone(),
                    "into": profile.into.clone(),
                    "include": profile.include.clone(),
                    "exclude": profile.exclude.clone(),
                    "prune_empty_dirs": profile.prune_empty_dirs,
                    "mkpath": profile.mkpath,
                    "delete": profile.delete,
                    "verify": profile.verify.clone(),
                    "rsync_args": profile.rsync_args.clone(),
                    "transfers": transfers.iter().map(transfer_binding).collect::<Vec<_>>(),
                    "max_concurrent": self.config().defaults.max_concurrent,
                }),
                plan_only: false,
            },
            args.plan.unwrap_or(false),
        )? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let outcomes = spacedeck::sync::execute_all(
            &transfers,
            &profile.verify,
            self.config().defaults.max_concurrent.max(1),
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let mut results = Vec::with_capacity(outcomes.len());
        for (host, outcome) in hosts.iter().zip(outcomes) {
            let (status, error, retryable) = transfer_verdict(&outcome);
            results.push(answers::SyncResult {
                host: host.name.clone(),
                ok: outcome.ok(),
                status,
                error,
                retryable,
                exit: outcome.exit,
                files: outcome.files_transferred(),
                truncated: outcome.truncated,
            });
        }
        self.record(
            &AuditEntry::new(self.face(), "sync")
                .on(&expression)
                .hosts(names.clone())
                .argv([args.profile.clone()]),
        );
        let summary = sync_counts(&results);
        Ok(Json(answers::Gated::Done(answers::Sync {
            schema: answers::schema(),
            // The verdict, which this had only per host. An agent asking
            // whether a sync worked had to fold `results` itself, while the
            // same profile over the CLI answered in one field — and `run` and
            // `submit` on this very face answer in one field too.
            ok: summary.failed == 0,
            profile: args.profile.clone(),
            direction: profile.direction.to_string(),
            hosts: names.clone(),
            summary,
            results,
        })))
    }
}

/// The `unreachable` refusal for a cancel that found nothing because some host
/// could not be asked, or `None` when every host answered.
///
/// Shaped as the job lookup's unavailable read is — `code`, `kind`, `host` when
/// exactly one, `retryable` — plus every unanswered host by name, so the HTTP
/// face answers 503 with the same fields. Retryable only when every
/// host's failure is.
fn unreachable_cancel_error(
    what: &str,
    unreachable: Vec<(spacedeck::Host, spacedeck::jobs::JobClientError)>,
) -> Option<ErrorData> {
    let first = unreachable.first()?;
    let hosts: Vec<String> = unreachable.iter().map(|(h, _)| h.name.clone()).collect();
    let host = (hosts.len() == 1).then(|| hosts[0].clone());
    let detail = format!("{}: {}", first.0.name, first.1);
    let retryable = unreachable
        .into_iter()
        .all(|(_, error)| spacedeck::ops::FleetError::from(error).retryable);
    Some(ErrorData::internal_error(
        format!(
            "cannot tell whether {what} has running jobs: {} host(s) could not be asked ({}); {detail}",
            hosts.len(),
            hosts.join(", "),
        ),
        Some(json!({
            "code": spacedeck::contract::ErrorCode::Unreachable,
            "kind": spacedeck::ops::FleetErrorKind::Transport,
            "host": host,
            "retryable": retryable,
            "hosts": hosts,
        })),
    ))
}

/// An unknown sync profile, as every face classifies it: `not_found`.
///
/// The core's `lookup` fails only for a name the configuration does not
/// declare, and that is the documented `not_found` — HTTP 404 — not the
/// generic `invalid_arguments` it used to reach an agent as, or the bare
/// JSON-RPC error with no code at all.
pub(crate) fn profile_lookup_error(error: &spacedeck::sync::SyncError) -> ErrorData {
    FaceError::coded(spacedeck::contract::ErrorCode::NotFound, error.to_string()).into()
}

/// A replay whose record could not be picked, classified as the command line
/// classifies it.
///
/// A missing record is `not_found`; an ambiguous prefix is
/// `invalid_arguments`, because more of the id is the caller's fix; an
/// unreadable log is `internal`. Classification never parses display text.
fn replay_lookup_error(error: &spacedeck::audit::AuditLookupError) -> ErrorData {
    use spacedeck::audit::AuditLookupError;
    let message = error.to_string();
    let code = match error {
        AuditLookupError::NotFound { .. } => spacedeck::contract::ErrorCode::NotFound,
        AuditLookupError::Ambiguous { .. } => spacedeck::contract::ErrorCode::InvalidArguments,
        AuditLookupError::Read { .. } => return FaceError::internal(message).into(),
    };
    FaceError::coded(code, message).into()
}

/// A failure from the core's fleet seam, in the classification the command
/// line gives it.
///
/// An unanswered host is `unreachable` with the transport's own `retryable`
/// and the host — 503 over HTTP — where it used to be a bare internal error, so
/// an agent read "the host is off" as "spacedeck is broken" and gave up.
/// Something that is not there is `not_found`; a refusal is the caller's
/// `invalid_arguments`; anything else is `internal`.
fn fleet_error(error: spacedeck::ops::FleetError) -> ErrorData {
    use spacedeck::contract::ErrorCode;
    use spacedeck::ops::FleetErrorKind;
    let (code, caller) = match error.kind {
        FleetErrorKind::Transport => (ErrorCode::Unreachable, false),
        FleetErrorKind::NotFound => (ErrorCode::NotFound, true),
        FleetErrorKind::Refused => (ErrorCode::InvalidArguments, true),
        FleetErrorKind::Unsupported | FleetErrorKind::Other => (ErrorCode::Internal, false),
    };
    let mut data = json!({"code": code, "kind": error.kind, "host": error.host});
    if error.kind == FleetErrorKind::Transport {
        data["retryable"] = json!(error.retryable);
    }
    if caller {
        ErrorData::invalid_params(error.message, Some(data))
    } else {
        ErrorData::internal_error(error.message, Some(data))
    }
}

/// Whether a cancel outcome means the job is definitely no longer running.
///
/// The command line's rule (its row `ok` and exit code): `Terminated`,
/// `Killed` and `AlreadyGone` only. `Unkillable` still holds its slot,
/// `Indeterminate` was not confirmed, and `StaleBoot`, `NoProcessGroup` and
/// `NoSuchJob` signalled nothing, so none of them is a stop this call saw.
/// This face counted every answered row as success, so an agent read an
/// `Unkillable` GPU job as cancelled.
const fn cancel_stopped(outcome: spacedeck::jobs::CancelOutcome) -> bool {
    matches!(
        outcome,
        spacedeck::jobs::CancelOutcome::Terminated
            | spacedeck::jobs::CancelOutcome::Killed
            | spacedeck::jobs::CancelOutcome::AlreadyGone
    )
}

/// The `job_cancel` answer from the rows collected and the hosts not asked.
///
/// `ok` is the verdict an agent branches on: false when a row's job was not
/// seen to stop or a host could not be polled, since either way a job the
/// selector names may still be running — the command line's exit code
/// for the same rows.
fn cancel_answer(
    cancelled: Vec<answers::CancelledJob>,
    unreachable: Vec<answers::CancelUnreachable>,
) -> answers::Cancel {
    let failed = cancelled.iter().filter(|row| row.error.is_some()).count();
    let not_stopped = cancelled.iter().filter(|row| !row.stopped).count();
    answers::Cancel {
        schema: answers::schema(),
        ok: not_stopped == 0 && unreachable.is_empty(),
        summary: answers::CancelCounts {
            total: cancelled.len(),
            failed,
            not_stopped,
            unreachable: unreachable.len(),
        },
        cancelled,
        unreachable,
    }
}

/// The error a resume failure carries, classified from the core's own error.
///
/// Still an internal JSON-RPC error, as every resume failure but "not stored"
/// was, but no longer a bare one: `data` carries the core's code, the host when
/// there is exactly one, the retryability and, for `unreachable`, every host
/// that could not be read. A resume that could not read the fleet is
/// `unreachable` — 503 over HTTP — never an unclassified internal error.
/// A retained record that could not be read carries `records`, each
/// with the host, job id and job directory the message sends the operator to.
fn resume_error(error: &schedule::ResumeError) -> ErrorData {
    let mut data = json!({
        "code": spacedeck::contract::ErrorCode::from(error),
        "host": error.host(),
    });
    // Sent only when it is known: an unreadable record is `false`, a
    // transport failure says for itself, and a manifest, host-set or
    // not-stored refusal omits it rather than claiming `false`.
    if let Some(retryable) = error.retryable() {
        data["retryable"] = json!(retryable);
    }
    match error {
        schedule::ResumeError::Unreachable {
            hosts, retryable, ..
        } => {
            data["hosts"] = json!(hosts);
            // Always sent for an unreachable fleet, by the every-host rule: an
            // unanswered host whose retryability is unknown counts as not
            // retryable.
            data["retryable"] = json!(retryable.unwrap_or(false));
        }
        schedule::ResumeError::UnreadableRecord { records, .. } => {
            data["records"] = records
                .iter()
                .map(|record| {
                    json!({
                        "host": record.host,
                        "job_id": record.job_id.to_string(),
                        "path": record.path,
                    })
                })
                .collect();
        }
        _ => {}
    }
    ErrorData::internal_error(error.to_string(), Some(data))
}

fn resume_liveness_errors(
    errors: &BTreeMap<(String, JobId), String>,
) -> Vec<answers::ResumeLivenessError> {
    errors
        .iter()
        .map(
            |((host, job_id), liveness_error)| answers::ResumeLivenessError {
                host: host.clone(),
                job_id: job_id.clone(),
                liveness_error: liveness_error.clone(),
            },
        )
        .collect()
}

/// Builds the command-only projection for a prepared submission.
///
/// This deliberately consumes no inventory facts beyond the preparation that
/// already happened. Matrix points and merged gang ranks remain symbolic where
/// admission has not supplied a host, job id or rendezvous value.
fn submission_command_previews(
    prepared: &schedule::PreparedSubmission,
) -> Result<Vec<spacedeck::manifest::JobPreview>, spacedeck::manifest::ManifestError> {
    match prepared {
        schedule::PreparedSubmission::Matrix(matrix) => {
            spacedeck::manifest::preview_matrix(&matrix.manifest, &matrix.planned)
        }
        schedule::PreparedSubmission::Gang(gang) => gang.plan.command_previews(),
    }
}

fn append_resume_liveness_summary(
    summary: &mut String,
    errors: &BTreeMap<(String, JobId), String>,
) {
    if errors.is_empty() {
        return;
    }
    summary.push_str("\nLiveness uncertain for retained job(s):");
    for ((host, job_id), error) in errors {
        summary.push_str("\n  ");
        summary.push_str(&job_id.to_string());
        summary.push_str(" on ");
        summary.push_str(host);
        summary.push_str(": ");
        summary.push_str(error);
    }
}

/// The sentence a resume plan adds for hosts its narrowing left out unread.
fn unread_excluded_note(hosts: &[String]) -> String {
    format!(
        " {} host(s) outside `hosts` did not answer and were not read ({}); any point still on \
         them was not counted and may be placed again.",
        hosts.len(),
        hosts.join(", ")
    )
}

/// Which of a listener's tokens authorised this request, if either.
///
/// The HTTP face puts the [`crate::state::Grant`] in the request's extensions
/// and rmcp carries the request's parts into the tool call's context, so this
/// reads the same decision the middleware already made rather than comparing
/// a token a second time. Over stdio there is no listener and no token: the
/// answer is `None`, which means every tool.
#[cfg(feature = "http")]
fn grant_of(
    context: &rmcp::service::RequestContext<rmcp::RoleServer>,
) -> Option<crate::state::Grant> {
    context
        .extensions
        .get::<axum::http::request::Parts>()
        .and_then(|parts| parts.extensions.get::<crate::state::Grant>().copied())
}

/// Without the HTTP face there is no listener, so there is no token.
#[cfg(not(feature = "http"))]
#[allow(clippy::needless_pass_by_value)]
fn grant_of(
    _context: &rmcp::service::RequestContext<rmcp::RoleServer>,
) -> Option<crate::state::Grant> {
    None
}

/// Returns the listener grant, refusing a call whose authorization was lost on
/// the way into the MCP service. Stdio has no listener and therefore keeps its
/// existing unrestricted `None` semantics.
fn require_http_grant(
    deck: &Spacedeck,
    context: &rmcp::service::RequestContext<rmcp::RoleServer>,
) -> Result<Option<crate::state::Grant>, ErrorData> {
    let grant = grant_of(context);
    if deck.is_http() && grant.is_none() {
        return Err(ErrorData::invalid_params(
            "listener authorization was not carried into the MCP request",
            Some(serde_json::json!({ "code": "unauthorized" })),
        ));
    }
    Ok(grant)
}

/// Builds the cache boundary for one watcher.
///
/// Host identity is always derived from the complete inventory. A listener
/// request that lost its grant gets its own scope, rather than falling back to
/// stdio or sharing a full/read-only answer accidentally.
fn watch_scope(
    deck: &Spacedeck,
    hosts: &[spacedeck::Host],
    grant: Option<crate::state::Grant>,
) -> crate::resources::ResourceScope {
    let grant = match grant {
        Some(grant) => grant.as_str(),
        None if deck.is_http() => "http:unattributed",
        None => "stdio",
    };
    crate::resources::ResourceScope::for_hosts(hosts, grant)
}

/// Whether a tool declares itself read-only.
///
/// Absent annotations mean mutating, as the reference page's own rule does: an
/// unannotated tool is one nobody has classified.
fn tool_is_read_only(name: &str) -> bool {
    tool_manifest()
        .iter()
        .find(|tool| tool.name == name)
        .and_then(|tool| tool.annotations.as_ref())
        .and_then(|annotations| annotations.read_only_hint)
        .unwrap_or(false)
}

/// The running jobs of a placement report, as the answer type carries them.
fn running_jobs(running: &[spacedeck::schedule::JobOutcome]) -> Vec<answers::RunningJob> {
    running
        .iter()
        .map(|j| answers::RunningJob {
            job_id: j.id.clone(),
            host: j.host.clone(),
            tag: j.tag.clone(),
        })
        .collect()
}

/// The matrix points nothing could take.
fn unplaced_jobs(unplaced: &[(usize, String)]) -> Vec<answers::UnplacedJob> {
    unplaced
        .iter()
        .map(|(index, reason)| answers::UnplacedJob {
            index: *index,
            reason: reason.clone(),
        })
        .collect()
}

/// A sync's counts from its rows. `failed` is every row that is not `ok`, as
/// it always was; `unreachable` says how many of those never reached their
/// host, as `run`'s summary does.
fn sync_counts(results: &[answers::SyncResult]) -> answers::SyncCounts {
    let failed = results.iter().filter(|row| !row.ok).count();
    answers::SyncCounts {
        total: results.len(),
        ok: results.len() - failed,
        failed,
        unreachable: results
            .iter()
            .filter(|row| row.status == spacedeck::contract::HostStatus::Unreachable)
            .count(),
    }
}

/// Private approval projection of one concrete transfer.
///
/// The public plan path is intentionally separate. This projection may carry
/// canonical local paths and the complete argv because it is nested under the
/// server's HMAC-bound approval payload; it never becomes an answer or audit
/// field. `destination_is_remote` is the route bit that prevents a local
/// placeholder address from being mistaken for an SSH endpoint.
fn transfer_binding(transfer: &spacedeck::sync::Transfer) -> Value {
    json!({
        "host": transfer.host,
        "argv": transfer.argv,
        "destination": transfer.destination,
        "destination_is_remote": transfer.destination_is_remote,
        "mkpath": transfer.mkpath,
        "parent_guarded": transfer
            .local
            .as_ref()
            .is_some_and(|local| local.parent_guarded),
    })
}

/// Keeps the compatibility `argv` field useful in a public plan without
/// exposing profile escape hatches or a generated remote wrapper. Paths remain
/// concrete for review; arbitrary rsync options stay represented by bounded
/// placeholders.
fn public_transfer_argv(
    profile: &spacedeck::sync::SyncProfile,
    transfer: &spacedeck::sync::Transfer,
    dry_run: bool,
) -> Vec<String> {
    let path_count = match profile.direction {
        spacedeck::sync::Direction::Push => profile.sources.len().checked_add(1),
        spacedeck::sync::Direction::Pull => Some(2),
    };
    let Some(path_count) = path_count else {
        return vec!["<redacted-transfer-argv>".to_owned()];
    };
    let Some(suffix_count) = path_count.checked_add(1) else {
        return vec!["<redacted-transfer-argv>".to_owned()];
    };
    let Some(separator) = transfer.argv.len().checked_sub(suffix_count) else {
        return vec!["<redacted-transfer-argv>".to_owned()];
    };
    if transfer.argv.get(separator).map(String::as_str) != Some("--") {
        return vec!["<redacted-transfer-argv>".to_owned()];
    }
    let private_count = profile.rsync_args.len();
    if private_count > separator
        || transfer.argv[separator - private_count..separator] != profile.rsync_args
    {
        return vec!["<redacted-transfer-argv>".to_owned()];
    }
    let mut argv = transfer.argv.clone();
    for argument in &mut argv[separator - private_count..separator] {
        "<redacted-rsync-arg>".clone_into(argument);
    }
    let wrapper_expected =
        profile.mkpath && profile.direction == spacedeck::sync::Direction::Push && !dry_run;
    if wrapper_expected {
        let wrapper_index = separator.saturating_sub(private_count + 1);
        if argv
            .get(wrapper_index)
            .is_some_and(|argument| argument.starts_with("--rsync-path="))
        {
            "<redacted-rsync-path>".clone_into(&mut argv[wrapper_index]);
        } else {
            return vec!["<redacted-transfer-argv>".to_owned()];
        }
    }
    argv
}

/// What a finished transfer's row says about why.
///
/// A failed host was `exit: 255` and nothing else, the failure-without-a-reason
/// `run` had. The core already classifies an unreachable host from ssh's own
/// diagnostic; that is `unreachable` and retryable. Any other failure is
/// `failed`, with rsync's error output, or the verify hook's exit when rsync
/// itself succeeded.
fn transfer_verdict(
    outcome: &spacedeck::sync::TransferOutcome,
) -> (
    spacedeck::contract::HostStatus,
    Option<String>,
    Option<bool>,
) {
    use spacedeck::contract::HostStatus;
    if outcome.ok() {
        return (HostStatus::Ok, None, None);
    }
    if outcome.unreachable() {
        return (
            HostStatus::Unreachable,
            Some(outcome.unreachable_reason()),
            Some(true),
        );
    }
    let stderr = outcome.stderr.trim();
    let error = if outcome.exit != 0 && !stderr.is_empty() {
        stderr.to_owned()
    } else if outcome.exit != 0 {
        format!("rsync exited {}", outcome.exit)
    } else {
        format!(
            "the verify hook exited {}",
            outcome.verify_exit.unwrap_or_default()
        )
    };
    (HostStatus::Failed, Some(error), None)
}

/// The folded answers, as the answer type carries them.
///
/// `Fold` keeps the hosts as a list and renders them as a rangeset on demand;
/// the answer carries the rendered form, because that is what a reader wants
/// and what this face has always sent.
///
/// The core folds on output and exit code. Each of its folds is split again
/// here by the class of the outcome: `status` and `retryable`, in
/// first-seen order. Not by the error sentence: a transport error names its
/// host ("could not reach a: ..."), so splitting on it gave every down host a
/// row of its own and fifty down hosts fifty rows. The row carries the first
/// host's `error`, and `errors` by host when the hosts' sentences differ, so
/// no reason is lost. Status follows the exit code, so a core fold almost never
/// splits; when it does, the shared text is cloned for the earlier splits and
/// moved into the last, and for a fold that does not split nothing is cloned.
fn folded(
    results: &[spacedeck::contract::HostResult],
    folds: Vec<spacedeck::contract::Fold>,
) -> Vec<answers::Fold> {
    let by_host: std::collections::HashMap<&str, &spacedeck::contract::HostResult> = results
        .iter()
        .map(|result| (result.host.as_str(), result))
        .collect();
    let mut rows = Vec::with_capacity(folds.len());
    for fold in folds {
        let mut splits: Vec<(&spacedeck::contract::HostResult, Vec<String>)> = Vec::new();
        for host in &fold.hosts {
            let Some(result) = by_host.get(host.as_str()).copied() else {
                continue;
            };
            match splits.iter_mut().find(|(first, _)| {
                first.status == result.status && first.retryable == result.retryable
            }) {
                Some((_, hosts)) => hosts.push(host.clone()),
                None => splits.push((result, vec![host.clone()])),
            }
        }
        let spacedeck::contract::Fold {
            output,
            stderr,
            exit,
            ..
        } = fold;
        let mut shared = Some((output, stderr));
        let last = splits.len().saturating_sub(1);
        for (index, (first, hosts)) in splits.into_iter().enumerate() {
            let (stdout, stderr) = if index == last {
                shared.take().unwrap_or_default()
            } else {
                shared.clone().unwrap_or_default()
            };
            let distinct = hosts
                .iter()
                .filter_map(|host| by_host.get(host.as_str()))
                .any(|result| result.error != first.error);
            let errors = distinct.then(|| {
                hosts
                    .iter()
                    .filter_map(|host| by_host.get(host.as_str()))
                    .filter_map(|result| Some((result.host.clone(), result.error.clone()?)))
                    .collect()
            });
            rows.push(answers::Fold {
                hosts: spacedeck::contract::fold_hosts(&hosts),
                status: first.status,
                exit,
                stdout,
                stderr,
                error: first.error.clone(),
                errors,
                retryable: first.retryable,
            });
        }
    }
    rows
}

/// Every prompt this face advertises, without starting a server.
pub use crate::prompts::prompt_manifest;
/// Every resource this face advertises, without starting a server.
pub use crate::resources::resource_manifest;
/// Every resource template this face advertises.
pub use crate::resources::template_manifest;
/// The URI of the schema resource.
pub use crate::resources::SCHEMA_URI as SCHEMA_RESOURCE_URI;

/// The complete MCP tool catalog, without starting a server or touching a
/// fleet.
///
/// A reference page can be generated from the same router as the full-grant and
/// stdio `tools/list` responses, rather than from a list somebody keeps up to
/// date by hand. An HTTP read-only grant filters this catalog at
/// runtime by each tool's `read_only_hint`; generated references still describe
/// the complete contract.
#[must_use]
pub fn tool_manifest() -> Vec<rmcp::model::Tool> {
    Spacedeck::tool_router().list_all()
}

// The macro generates an `async fn` that dispatches without awaiting when the
// router answers from its own table, which is what `get_info` does.
#[allow(
    unknown_lints,
    clippy::unused_async_trait_impl,
    reason = "generated by rmcp's tool_handler; the lint postdates the pinned MSRV"
)]
#[rmcp::tool_handler]
#[allow(deprecated)]
impl ServerHandler for Spacedeck {
    // Written out rather than generated, so that every tool call passes one
    // place on its way to the router: the read-path counter sees the tool's
    // name here and nowhere else, and a tool added later is counted without
    // anyone remembering to. The body is what the macro would have written.
    async fn call_tool(
        &self,
        request: rmcp::model::CallToolRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, ErrorData> {
        let router = Self::tool_router();
        // Only a successful call to a known router entry is counted. The name
        // is the client's text, and the counter's file is line-oriented: a
        // client that named a tool with a newline in it would otherwise write
        // a line of its own choosing into a file the operator reads back.
        // Parameter decoding happens in the router, so counting before it
        // would record malformed mutating requests as tool use.
        let tool_name = request.name.clone();
        // Which token authorised this call, when it arrived over a listener
        // that has two. Read from the request rather than from a
        // task-local: the streamable-HTTP service runs a tool call on a task
        // of its own, so anything scoped around the middleware is gone by the
        // time the tool runs — and a rail that silently stopped applying is
        // the failure mode this whole check exists to prevent.
        let grant = require_http_grant(self, &context)?;
        // The read-only token opens the tools that declare themselves
        // read-only and no others. Checked here, once, rather than in twenty
        // tool bodies: a tool added later is covered by the annotation it
        // already has to carry, and a tool with no annotation is treated as
        // mutating — an unclassified tool called read-only is the wrong way to
        // be wrong. A call that arrives over a listener with no grant at all
        // is refused for the same reason: the decision was made and did not
        // reach here, and a lost authorisation is not a full one.
        if !self.may_mutate_with(grant) && !tool_is_read_only(&request.name) {
            return Err(ErrorData::invalid_params(
                format!(
                    "{} changes something on the fleet, and this is the read-only token; it \
                     opens the tools that only read",
                    request.name
                ),
                Some(serde_json::json!({"code": "refused"})),
            ));
        }
        // What the client declared when it connected, in scope for the
        // audit record of whatever this call does.
        let client = context.peer.peer_info().map(|info| client_record(&info));
        let tcc = rmcp::handler::server::tool::ToolCallContext::new(self, request, context);
        // Both: this crate's `CLIENT`, which tool bodies read, and the core's
        // `ACTOR`, which is what `AuditLog::append` stamps every record with
        // whatever face wrote it.
        let call = spacedeck::audit::ACTOR.scope(
            client.clone(),
            crate::state::CLIENT.scope(client, router.call(tcc)),
        );
        let result = match grant {
            // In scope so the record says which token acted, stamped in the
            // one place records are written.
            Some(grant) => crate::state::GRANT.scope(grant, call).await,
            None => call.await,
        };
        let result = coded_tool_result(result);
        if router.get(&tool_name).is_some()
            && result.as_ref().is_ok_and(|answer| {
                if let rmcp::model::CallToolResponse::Complete(result) = answer {
                    !result.is_error.unwrap_or(false)
                } else {
                    true
                }
            })
        {
            self.note_usage(Face::Mcp, &tool_name);
        }
        result
    }

    /// Lists the complete catalog for stdio and full grants, and only tools
    /// annotated as read-only for an HTTP read-only grant. The generated
    /// reference still describes the complete catalog returned by
    /// [`tool_manifest`].
    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::ListToolsResult, ErrorData> {
        let grant = require_http_grant(self, &context)?;
        let supports_cache_hints = context
            .protocol_version()
            .is_some_and(|version| version >= rmcp::model::ProtocolVersion::V_2026_07_28);
        let mut tools = tool_manifest();
        if !self.may_mutate_with(grant) {
            tools.retain(|tool| {
                tool.annotations
                    .as_ref()
                    .and_then(|annotations| annotations.read_only_hint)
                    .unwrap_or(false)
            });
        }
        // Full-grant and stdio callers receive the complete catalog. A
        // read-only HTTP grant receives only tools whose annotations say they
        // read; sharing that filtered response could give another caller the
        // wrong tool set, so an HTTP catalog is private to its client.
        let cache_scope = if self.is_http() {
            supports_cache_hints.then_some(rmcp::model::CacheScope::Private)
        } else {
            supports_cache_hints.then_some(rmcp::model::CacheScope::Public)
        };
        Ok(rmcp::model::ListToolsResult {
            result_type: Some(rmcp::model::ResultType::COMPLETE),
            tools,
            meta: None,
            next_cursor: None,
            ttl_ms: supports_cache_hints.then_some(0),
            cache_scope,
        })
    }

    // The prompts. A client that turns them into typed commands — Claude
    // Code does — is the only reason this primitive is here: it is where the
    // *order* of a fleet investigation is written down, which no tool
    // description has a place for.
    async fn list_prompts(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::ListPromptsResult, ErrorData> {
        require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "prompts/list");
        Ok(rmcp::model::ListPromptsResult::with_all_items(
            crate::prompts::prompt_manifest(),
        ))
    }

    async fn get_prompt(
        &self,
        request: rmcp::model::GetPromptRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::GetPromptResponse, ErrorData> {
        require_http_grant(self, &context)?;
        // The point of the counter is to say which parts of this face anyone
        // actually uses, and a prompt nobody types is a paragraph to delete
        // rather than to maintain.
        self.note_usage(Face::Mcp, "prompt");
        Ok(crate::prompts::render(&request.name, request.arguments.as_ref())?.into())
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "resources/list");
        // The catalogue changes only when the binary does (SEP-2549), and it
        // names the fleet's resources, so it is the client's to cache and
        // nobody else's.
        Ok(ListResourcesResult::with_all_items(resource_manifest())
            .with_ttl_ms(crate::resources::freshness(
                crate::resources::SCHEMA_URI,
                self.config().defaults.sampler_ttl,
            ))
            .with_cache_scope(crate::resources::CACHE_SCOPE))
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListResourceTemplatesResult, ErrorData> {
        require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "resources/templates");
        Ok(
            ListResourceTemplatesResult::with_all_items(template_manifest())
                .with_ttl_ms(crate::resources::freshness(
                    crate::resources::SCHEMA_URI,
                    self.config().defaults.sampler_ttl,
                ))
                .with_cache_scope(crate::resources::CACHE_SCOPE),
        )
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "resources/read");
        let (text, mime) = self.read_resource_text(&request.uri).await?;
        // How long this answer may be treated as fresh, and by whom
        // (SEP-2549): the sampler's own window for the fleet, the watcher's
        // cadence for the jobs and a log, and the client alone in every case,
        // because each of these names hosts.
        let ttl_ms = crate::resources::freshness(&request.uri, self.config().defaults.sampler_ttl);
        Ok(
            ReadResourceResult::new(vec![ResourceContents::TextResourceContents {
                uri: request.uri,
                mime_type: Some(mime.to_owned()),
                text,
                meta: None,
            }])
            .with_ttl_ms(ttl_ms)
            .with_cache_scope(crate::resources::CACHE_SCOPE)
            .into(),
        )
    }

    // The legacy pair, for a client that does not speak 2026-07-28. Both
    // drive the same watcher `listen` does; the difference is who carries the
    // notification.
    async fn subscribe(
        &self,
        request: SubscribeRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<(), ErrorData> {
        let grant = require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "resources/subscribe");
        if !crate::resources::is_known(&request.uri) {
            return Err(ErrorData::resource_not_found(
                format!("no resource at {}", request.uri),
                None,
            ));
        }
        let hosts = self
            .hosts("@all")
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        let scope = watch_scope(self, &hosts, grant);
        let key = session_key(&context)?;
        let deck = self.clone();
        let peer = context.peer.clone();
        let uri = request.uri.clone();
        let poller = self.resource_poller();
        let handle = tokio::spawn(async move {
            let mut watch = crate::resources::Watch::over_with(vec![uri], poller, scope);
            loop {
                // A cloned peer keeps the request's handle alive, but its
                // channel reports the owning MCP service's disconnect. Check
                // before every cadence so an idle subscription is reaped even
                // when no resource changed to trigger a notification error.
                if peer.is_transport_closed() {
                    return;
                }
                tokio::time::sleep(crate::resources::WATCH_INTERVAL).await;
                if peer.is_transport_closed() {
                    return;
                }
                for changed in watch.tick(&deck).await {
                    let param = rmcp::model::ResourceUpdatedNotificationParam::new(changed);
                    // The peer's notification channel is finite. A client
                    // that stops draining it must not retain a watcher and its
                    // polling work forever.
                    match tokio::time::timeout(
                        std::time::Duration::from_secs(1),
                        peer.notify_resource_updated(param),
                    )
                    .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(_)) | Err(_) => return,
                    }
                }
            }
        });
        self.try_add_watcher(key, request.uri, handle)
            .map(|_| ())
            .ok_or_else(|| {
                ErrorData::internal_error(
                    format!(
                        "resource subscription limit reached ({})",
                        crate::state::MAX_LEGACY_WATCHERS
                    ),
                    None,
                )
            })
    }

    async fn unsubscribe(
        &self,
        request: UnsubscribeRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<(), ErrorData> {
        require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "resources/unsubscribe");
        self.remove_watcher(session_key(&context)?, &request.uri);
        Ok(())
    }

    fn accepted_subscription_filter(
        &self,
        requested: &SubscriptionFilter,
    ) -> Option<SubscriptionFilter> {
        let uris: Vec<String> = requested
            .resource_subscriptions
            .as_ref()
            .into_iter()
            .flatten()
            .filter(|uri| crate::resources::is_known(uri))
            .take(crate::resources::MAX_SUBSCRIPTION_URIS)
            .cloned()
            .collect();
        Some(
            SubscriptionFilter::builder()
                .resource_subscriptions(uris)
                .build(),
        )
    }

    async fn listen(&self, context: rmcp::service::SubscriptionContext) -> Result<(), ErrorData> {
        require_http_grant(self, context.request_context())?;
        self.note_usage(Face::Mcp, "resources/listen");
        // A subscription without an initialized peer has no stable session
        // identity. Refuse it before polling so a reconnect cannot inherit a
        // prior session's scope or watcher bookkeeping.
        let _ = session_key(context.request_context())?;
        let uris = context
            .accepted()
            .resource_subscriptions
            .clone()
            .unwrap_or_default();
        let hosts = self
            .hosts("@all")
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        let scope = watch_scope(self, &hosts, grant_of(context.request_context()));
        let mut watch = crate::resources::Watch::over_with(uris, self.resource_poller(), scope);
        loop {
            tokio::select! {
                () = context.cancelled() => return Ok(()),
                () = tokio::time::sleep(crate::resources::WATCH_INTERVAL) => {}
            }
            for changed in watch.tick(self).await {
                // A subscription sink is client-owned backpressure. Bound a
                // blocked notification so a peer that stopped draining does
                // not retain this watcher and its polling work forever.
                let notified = tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    context.sink().notify_resource_updated(changed),
                )
                .await;
                if !matches!(notified, Ok(Ok(()))) {
                    return Ok(());
                }
            }
        }
    }

    fn get_info(&self) -> ServerInfo {
        let mut identity = Implementation::from_build_env();
        "spacedeck".clone_into(&mut identity.name);
        spacedeck::VERSION.clone_into(&mut identity.version);
        let mut info = ServerInfo::default();
        info.protocol_version = ProtocolVersion::LATEST;
        let mut capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_prompts()
            .enable_resources()
            .enable_resources_subscribe()
            .build();
        let mut experimental = rmcp::model::ExperimentalCapabilities::new();
        experimental.insert(SAFETY_CAPABILITY.to_owned(), safety_capability());
        capabilities.experimental = Some(experimental);
        info.capabilities = capabilities;
        info.server_info = identity;
        info.instructions = Some(
            "Command deck for a personal compute fleet.\n\n\
                 Mutating tools that act on the fleet (run, submit, resume, replay, \
                 job_cancel, sync, copy, fetch, wake, watch_start, workflow_control, \
                 workflow_submit and workflow_copy) support explicit plan=true. That mode \
                 always returns a typed plan and makes no workload claim, store, sync, launch \
                 or cancellation; call the same tool again with plan_token to execute. \
                 Host-count confirmation still applies when plan is omitted. A token is valid \
                 for one call, for one verb, and expires. watch_heartbeat, watch_stop and \
                 plans_revoke also change state, but only a watch or an approval the caller \
                 already holds, and take no plan.\n\n\
                 Safety versions and features are advertised in the machine-readable \
                 capabilities.experimental[spacedeck/safety] object. REST clients get the \
                 same object from GET /api/v1/capabilities. Before sending a mutation, a \
                 client must check that its features include plan_only, narrowed_sync and \
                 typed_mutations; that check is the negotiation, and no request field or \
                 method replaces it.\n\n\
                 An argument that does not parse is a tool result with isError whose text \
                 begins \"invalid_arguments: \" and names the problem: correct the call. Every \
                 other refusal is a JSON-RPC error whose data.code is one of the documented \
                 codes (not_found, unknown_host, unreachable, plan_refused, ...); unreachable \
                 carries retryable. A listing no host answered is an isError result with \
                 ok: false and code: unreachable.\n\n\
                 submit requires an idempotency_token: a retry with the same one returns \
                 the original submission rather than launching the work twice.\n\n\
                 Workflow tools advertise spacedeck/workflow-v1. workflow_query is read-only; \
                 workflow_control uses acquire, renew, fence and release under the same grant \
                 and plan rail; workflow_submit launches a zero-slot guarded job; and \
                 workflow_copy accepts only a prepared source below a configured non-deleting \
                 push profile root; use a dedicated snapshot profile/root when ordinary sources \
                 do not contain it.\n\n\
                 job_logs takes an offset and returns next_offset — pass it back to read \
                 only what is new, rather than re-reading a growing log.\n\n\
                 Hosts outside the configured inventory are refused. There is no override."
                .to_owned(),
        );
        info
    }
}

/// Every refusal a tool call ends in carries a code.
///
/// Three things reached a client without the code an agent is told to branch
/// on, and are finished here, once, rather than in forty call sites a later
/// tool could forget:
///
/// - rmcp's router turns an argument that does not deserialize — a missing
///   `hosts`, a misspelled field, a negative `limit` — into a result with
///   `isError: true` and a sentence. That channel is kept: the MCP
///   specification files input validation under tool execution errors, which
///   clients show to the model so it can correct its call, while a JSON-RPC
///   error may never reach it. Its text is prefixed with the
///   code, `invalid_arguments: `. It carries no `structuredContent`: the MCP
///   specification requires structured content to match the tool's
///   `outputSchema`, and a client that validates it — the TypeScript SDK does,
///   `isError` or not — throws the refusal away and shows the model a schema
///   mismatch instead.
/// - a listing that reached no host answers with its listing fields and
///   `ok: false` beside a `code`; that result is marked `isError`, so "no host
///   answered" is never read as "nothing is running". Its structured content
///   is the tool's own answer type, so it still matches the schema. Only the
///   two listings (`job_status` with no selector, `list_sessions`) carry a
///   top-level `code` beside `ok: false`: a partial answer — a cancel or resume
///   that reached some hosts — is `ok: false` *without* one and stays a result.
///   An answer type that adds a top-level `code` becomes an error
///   here, which is the rule, not an accident; a test pins both sides.
/// - a JSON-RPC error with no `code` in its `data` gets the code its JSON-RPC
///   class implies: `invalid_arguments` for `invalid_params`, `internal` for
///   anything else. A refusal that already names a code keeps it.
fn coded_tool_result(
    result: Result<rmcp::model::CallToolResponse, ErrorData>,
) -> Result<rmcp::model::CallToolResponse, ErrorData> {
    match result {
        Ok(rmcp::model::CallToolResponse::Complete(mut answer)) => {
            if answer.is_error.unwrap_or(false) && answer.structured_content.is_none() {
                if let Some(message) = argument_refusal(&answer) {
                    answer.content = vec![rmcp::model::ContentBlock::text(format!(
                        "{}: {message}",
                        spacedeck::contract::ErrorCode::InvalidArguments
                    ))];
                }
            } else if answer.structured_content.as_ref().is_some_and(|body| {
                body.get("ok") == Some(&Value::Bool(false))
                    && body.get("code").is_some_and(Value::is_string)
            }) {
                answer.is_error = Some(true);
            }
            Ok(rmcp::model::CallToolResponse::Complete(answer))
        }
        Ok(answer) => Ok(answer),
        Err(error) => Err(with_error_code(error)),
    }
}

/// `ok`, `code` and `error` for a listing over `hosts` hosts of which
/// `unreachable` did not answer.
///
/// The CLI rule of only a listing that reached no host at all failed.
/// One host answering with nothing is an answer.
fn listing_verdict(
    what: &str,
    hosts: usize,
    unreachable: usize,
) -> (bool, Option<spacedeck::contract::ErrorCode>, Option<String>) {
    if hosts == 0 || unreachable < hosts {
        return (true, None, None);
    }
    (
        false,
        Some(spacedeck::contract::ErrorCode::Unreachable),
        Some(format!(
            "no host answered the {what} listing: {unreachable} of {hosts} host(s) could not be \
             asked, so an empty list here says nothing about what is running"
        )),
    )
}

/// The sentence of rmcp's argument-deserialization result, when that is what
/// this is.
///
/// Recognised by rmcp's own prefix, which is the only mark the router leaves:
/// a tool that returns `isError` for a reason of its own is left alone.
fn argument_refusal(answer: &rmcp::model::CallToolResult) -> Option<String> {
    let [content] = answer.content.as_slice() else {
        return None;
    };
    let text = content.as_text()?.text.as_str();
    text.starts_with("failed to deserialize parameters:")
        .then(|| omit_compatibility_aliases(text))
}

/// Serde includes accepted aliases in the expected-field suffix of an
/// unknown-field diagnostic even though they are input compatibility spellings.
/// Keep the alias accepted by the wire contract, while naming only the
/// canonical field in that correction. Restrict the rewrite to this suffix so
/// user-provided field names and invalid values keep their original text.
fn omit_compatibility_aliases(text: &str) -> String {
    const UNKNOWN_FIELD_PREFIX: &str = "failed to deserialize parameters: unknown field ";
    const EXPECTED_FIELDS: &str = ", expected one of ";

    if !text.starts_with(UNKNOWN_FIELD_PREFIX) {
        return text.to_owned();
    }
    let Some((prefix, expected)) = text.rsplit_once(EXPECTED_FIELDS) else {
        return text.to_owned();
    };
    let fields: Vec<&str> = expected.split(", ").collect();
    if !fields.contains(&"`plan_only`") {
        return text.to_owned();
    }
    let fields = fields
        .into_iter()
        .filter(|field| *field != "`plan_only`")
        .collect::<Vec<_>>();
    if fields.is_empty() {
        return text.to_owned();
    }
    format!("{prefix}{EXPECTED_FIELDS}{}", fields.join(", "))
}

/// A JSON-RPC error with the `data.code` its class implies, when it had none.
fn with_error_code(mut error: ErrorData) -> ErrorData {
    let has_code = error
        .data
        .as_ref()
        .and_then(|data| data.get("code"))
        .is_some_and(Value::is_string);
    if has_code {
        return error;
    }
    let code = if error.code == rmcp::model::ErrorCode::INVALID_PARAMS {
        spacedeck::contract::ErrorCode::InvalidArguments
    } else {
        spacedeck::contract::ErrorCode::Internal
    };
    match &mut error.data {
        Some(Value::Object(fields)) => {
            fields.insert("code".to_owned(), json!(code));
        }
        Some(other) => {
            let details = other.take();
            error.data = Some(json!({"code": code, "details": details}));
        }
        None => error.data = Some(json!({"code": code})),
    }
    error
}

/// One connection's key for its watchers: the peer's own initialise record,
/// which every request of a session shares and no other session does.
fn session_key(
    context: &rmcp::service::RequestContext<rmcp::RoleServer>,
) -> Result<usize, ErrorData> {
    context
        .peer
        .peer_info()
        .map(|info| std::sync::Arc::as_ptr(&info) as usize)
        .ok_or_else(|| {
            ErrorData::invalid_params(
                "resource subscriptions require an initialized MCP session",
                None,
            )
        })
}

/// The audit record's view of a connected client.
///
/// The protocol is what the two sides settled on: the client's own version
/// when this server knows it, and the server's latest otherwise, which is the
/// negotiation `rmcp` performs at `initialize`.
fn client_record(info: &rmcp::model::InitializeRequestParams) -> spacedeck::audit::ClientRecord {
    let known = ProtocolVersion::KNOWN_VERSIONS.contains(&info.protocol_version);
    let protocol = if known {
        info.protocol_version.clone()
    } else {
        ProtocolVersion::LATEST
    };
    let mut extensions: Vec<String> = info
        .capabilities
        .extensions
        .as_ref()
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default();
    extensions.sort();
    spacedeck::audit::ClientRecord {
        name: info.client_info.name.clone(),
        version: info.client_info.version.clone(),
        protocol: protocol.to_string(),
        extensions,
        capabilities: declared_capabilities(&info.capabilities),
    }
}

/// What a client said it can be asked to do, as a sorted list of names.
///
/// Only the capabilities a server can act on are listed, and each is named as
/// the wire names it, dotted where the capability has a shape beneath it:
/// `elicitation.form` is the one the plan gate needs to have seen before it
/// can become a dialog rather than a convention. `experimental` is not
/// listed — it carries whatever a client wants and has no agreed meaning — and
/// neither are the extensions, which have a field of their own.
fn declared_capabilities(capabilities: &rmcp::model::ClientCapabilities) -> Vec<String> {
    let mut declared = Vec::new();
    if let Some(elicitation) = &capabilities.elicitation {
        declared.push("elicitation".to_owned());
        if elicitation.form.is_some() {
            declared.push("elicitation.form".to_owned());
        }
        if elicitation.url.is_some() {
            declared.push("elicitation.url".to_owned());
        }
    }
    if capabilities.roots.is_some() {
        declared.push("roots".to_owned());
    }
    if capabilities.sampling.is_some() {
        declared.push("sampling".to_owned());
    }
    declared.sort();
    declared
}

/// Serves over stdio until the client disconnects.
///
/// # Errors
///
/// Propagates transport failures from the MCP layer.
pub async fn serve_stdio(server: Spacedeck) -> Result<(), Box<dyn std::error::Error>> {
    use rmcp::ServiceExt;

    let service = server
        .serve((tokio::io::stdin(), tokio::io::stdout()))
        .await?;
    service.waiting().await?;
    Ok(())
}

#[cfg(test)]
#[path = "../tests/support/schema.rs"]
mod schema_check;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::fmt::Write as _;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    };

    use rmcp::handler::server::wrapper::Parameters;
    use spacedeck::job::{JobId, JobMeta};
    use spacedeck::plan::PlanStore;
    use spacedeck::transport::{BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError};
    use spacedeck::{Host, Inventory};

    use super::{client_record, declared_capabilities, tool_is_read_only, tool_manifest};

    #[test]
    fn replay_lookup_variants_preserve_served_error_codes() {
        use spacedeck::audit::AuditLookupError;
        let cases = [
            (
                AuditLookupError::NotFound {
                    id: "missing".to_owned(),
                    path: "audit.jsonl".into(),
                },
                "not_found",
            ),
            (
                AuditLookupError::Ambiguous {
                    id: "prefix".to_owned(),
                    count: 2,
                    ids: "prefix-a, prefix-b".to_owned(),
                },
                "invalid_arguments",
            ),
            (
                AuditLookupError::Read {
                    path: "audit.jsonl".into(),
                    source: std::io::Error::other("fixture read failure"),
                },
                "internal",
            ),
        ];
        for (error, code) in cases {
            let message = error.to_string();
            let mapped = super::replay_lookup_error(&error);
            assert_eq!(mapped.message, message);
            assert_eq!(mapped.data.as_ref().unwrap()["code"], code);
        }
    }

    const GANG_MANIFEST: &str = r#"
[manifest]
name = "resume-gang"
kind = "gang"
on = "@all"
workers = 2
min_workers = 2

[job]
command = ["true"]
slots_per_job = 1
"#;

    const ELASTIC_GANG_MANIFEST: &str = r#"
[manifest]
name = "resume-elastic"
kind = "gang"
on = "h1"
workers = 4
min_workers = 2

[job]
command = ["true"]
slots_per_job = 1
"#;

    const HISTORICAL_RANK_ON_MANIFEST: &str = r#"
[manifest]
name = "resume-historical"
kind = "gang"
on = "h1"
workers = 2
min_workers = 2

[job]
command = ["true"]
slots_per_job = 1

[rank."1"]
on = "gone"
"#;

    /// A local transport with deterministic capability answers and a call log.
    ///
    /// `LocalTransport` is still used for the operation itself, so these tests
    /// exercise the same rendered scripts as a target. The first call for each
    /// host is the capability probe; pinning its identity keeps the state root
    /// under the test directory and avoids depending on the machine running
    /// the test.
    #[derive(Clone)]
    struct ResumeTransport {
        local: LocalTransport,
        probed: Arc<Mutex<BTreeSet<String>>>,
        calls: Arc<Mutex<Vec<String>>>,
        uncertain_poll: Arc<AtomicBool>,
        synthetic_poll: Arc<AtomicBool>,
    }

    impl ResumeTransport {
        fn new(unreachable: &[&str]) -> Self {
            Self {
                local: unreachable
                    .iter()
                    .fold(LocalTransport::new(), |transport, host| {
                        transport.with_unreachable(*host)
                    }),
                probed: Arc::new(Mutex::new(BTreeSet::new())),
                calls: Arc::new(Mutex::new(Vec::new())),
                uncertain_poll: Arc::new(AtomicBool::new(false)),
                synthetic_poll: Arc::new(AtomicBool::new(false)),
            }
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }

        fn set_uncertain_poll(&self, uncertain: bool) {
            self.uncertain_poll.store(uncertain, Ordering::Release);
        }

        fn set_synthetic_poll(&self, synthetic: bool) {
            self.synthetic_poll.store(synthetic, Ordering::Release);
        }
    }

    impl Transport for ResumeTransport {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            let host = host.clone();
            let command = command.to_owned();
            let stdin = stdin.map(<[u8]>::to_vec);
            let local = self.local.clone();
            let probed = Arc::clone(&self.probed);
            let calls = Arc::clone(&self.calls);
            let uncertain_poll = Arc::clone(&self.uncertain_poll);
            let synthetic_poll = Arc::clone(&self.synthetic_poll);
            Box::pin(async move {
                calls.lock().unwrap().push(host.name.clone());
                if local.unreachable.iter().any(|name| name == &host.name) {
                    return Err(TransportError::Unreachable {
                        host: host.name,
                        message: "synthetic unreachable host".to_owned(),
                    });
                }
                let first = probed.lock().unwrap().insert(host.name.clone());
                if first {
                    return Ok(ExecOutcome {
                        exit: Some(0),
                        stdout: "uname=Linux x86_64\nhost=resume-test\nsh=yes\nsetsid=yes\n\
                                  setsid_wait=yes\nbase64=-d\nsha256=sha256sum\nproc=yes\n\
                                  machine_id=resume-test-machine\nboot_id=\nhome=/tmp\n"
                            .to_owned(),
                        stderr: String::new(),
                        truncated: false,
                    });
                }
                let mut outcome = local.exec(&host, &command, stdin.as_deref()).await?;
                if synthetic_poll.load(Ordering::Acquire)
                    && (outcome.stdout.contains("poll_complete") || outcome.exit == Some(2))
                {
                    let liveness = if uncertain_poll.load(Ordering::Acquire) {
                        "liveness=unknown:process_group_liveness_unknown"
                    } else {
                        "liveness=ok"
                    };
                    outcome.stdout = format!(
                        "boot_id\tresume-test-machine\njob\tsd-01JTESTTESTTESTTESTTESTTAB\trunning\t\tyes,yes\t\tresume-matrix\t\tno\t\t{liveness}\npoll_complete\t1\n"
                    );
                    outcome.stderr.clear();
                    outcome.exit = Some(if uncertain_poll.load(Ordering::Acquire) {
                        75
                    } else {
                        0
                    });
                }
                if uncertain_poll.load(Ordering::Acquire)
                    && outcome.stdout.contains("poll_complete")
                {
                    outcome.stdout = outcome.stdout.replace(
                        "liveness=ok",
                        "liveness=unknown:process_group_liveness_unknown",
                    );
                    outcome.exit = Some(75);
                }
                Ok(outcome)
            })
        }
    }

    fn resume_deck(
        base: &std::path::Path,
        transport: ResumeTransport,
        hosts: &[&str],
    ) -> super::Spacedeck {
        let mut text = format!("[defaults]\nstate_root = {:?}\n\n", base.to_string_lossy());
        for host in hosts {
            write!(
                text,
                "[hosts.{host}]\naddr = \"{host}\"\nstate_root = {:?}\nslots = 2\n\n",
                base.join(host).to_string_lossy()
            )
            .unwrap();
        }
        let (config, inventory) = Inventory::from_toml(&text).unwrap();
        super::Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(transport),
            PlanStore::at(base.join("plans")),
            None,
            None,
            None,
        )
    }

    fn resume_root(base: &std::path::Path, host: &str) -> std::path::PathBuf {
        base.join(host).join("resume-test-machine")
    }

    fn write_manifest(base: &std::path::Path, host: &str) {
        let path = resume_root(base, host).join("manifests/resume-gang/manifest.toml");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, GANG_MANIFEST).unwrap();
    }

    fn write_rank(base: &std::path::Path, state_host: &str, rank: u32, host: &str) {
        write_rank_for(
            base,
            state_host,
            rank,
            host,
            "resume-gang",
            "resume-gang",
            2,
        );
    }

    fn write_rank_for(
        base: &std::path::Path,
        state_host: &str,
        rank: u32,
        host: &str,
        manifest_id: &str,
        gang_id: &str,
        world_size: u32,
    ) {
        let id = JobId::parse(if rank == 0 {
            "sd-01JTESTTESTTESTTESTTESTTES"
        } else {
            "sd-01JTESTTESTTESTTESTTESTTEF"
        })
        .unwrap();
        let path = resume_root(base, state_host).join(format!("jobs/{id}"));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("status"), "exited:0\n").unwrap();
        let meta = JobMeta {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            job_id: id,
            manifest_id: Some(manifest_id.to_owned()),
            gang_id: Some(gang_id.to_owned()),
            rank: Some(rank),
            tag: None,
            host: host.to_owned(),
            owner: "test".to_owned(),
            submitted_at: "2026-09-08T00:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 1024,
            axes: BTreeMap::from([("world_size".to_owned(), world_size.to_string())]),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        };
        std::fs::write(path.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
    }

    fn write_matrix_job(base: &std::path::Path, state_host: &str, seed: &str) {
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTAB").unwrap();
        let path = resume_root(base, state_host).join(format!("jobs/{id}"));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("status"), "running\n").unwrap();
        let meta = JobMeta {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            job_id: id,
            manifest_id: Some("resume-matrix".to_owned()),
            gang_id: None,
            rank: None,
            tag: None,
            host: state_host.to_owned(),
            owner: "test".to_owned(),
            submitted_at: "2026-09-08T00:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 1024,
            axes: BTreeMap::from([("seed".to_owned(), seed.to_owned())]),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        };
        std::fs::write(path.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
    }

    /// Every tool the read-only token may call.
    ///
    /// Written down rather than derived, because deriving it from the same
    /// annotation the rail reads would assert nothing. A tool added without an
    /// annotation is treated as mutating and fails this list loudly, which is
    /// the safe direction; a *mutating* tool that gains `read_only_hint` by
    /// copy-paste is the failure this exists to catch.
    const READ_ONLY: &[&str] = &[
        "config_check",
        "doctor",
        "fleet_status",
        "free_slots",
        "gpus_idle",
        "history",
        "job_logs",
        "job_status",
        "ledger",
        "list_sessions",
        "peek_session",
        "ping",
        "plans_list",
        "sync_plan",
        "watch_status",
        "workflow_query",
    ];

    #[test]
    fn the_read_only_rail_opens_exactly_the_tools_that_only_read() {
        let mut open: Vec<String> = tool_manifest()
            .iter()
            .map(|tool| tool.name.to_string())
            .filter(|name| tool_is_read_only(name))
            .collect();
        open.sort();
        assert_eq!(open, READ_ONLY);
    }

    #[test]
    fn a_tool_nobody_has_heard_of_is_not_read_only() {
        // The rail asks this question of whatever name arrived on the wire.
        // An unknown tool must fall on the mutating side: the call fails
        // either way, and failing as "not for this token" is the honest order
        // to fail in.
        assert!(!tool_is_read_only("rm_minus_rf"));
        assert!(!tool_is_read_only(""));
    }

    #[test]
    fn sync_plan_schema_only_advertises_preview_inputs() {
        let tool = tool_manifest()
            .into_iter()
            .find(|tool| tool.name == "sync_plan")
            .expect("sync_plan is published");
        let properties = tool
            .input_schema
            .get("properties")
            .and_then(serde_json::Value::as_object)
            .expect("sync_plan input properties");
        assert!(properties.contains_key("profile"));
        assert!(properties.contains_key("hosts"));
        for rejected in ["plan", "plan_only", "plan_token"] {
            assert!(
                !properties.contains_key(rejected),
                "sync_plan must not advertise {rejected}"
            );
        }
        let required = tool
            .input_schema
            .get("required")
            .and_then(serde_json::Value::as_array)
            .expect("sync_plan required properties");
        assert_eq!(required, &[serde_json::json!("profile")]);
    }

    #[test]
    fn a_client_that_declares_nothing_declares_nothing() {
        let capabilities = rmcp::model::ClientCapabilities::default();
        assert!(declared_capabilities(&capabilities).is_empty());
    }

    #[test]
    fn the_capabilities_a_client_declares_are_named_the_way_the_wire_names_them() {
        // Built from the wire's own JSON rather than from a struct literal:
        // these types are `non_exhaustive`, and a test that goes through the
        // deserializer is testing what a client actually sends.
        let capabilities: rmcp::model::ClientCapabilities = serde_json::from_value(
            serde_json::json!({"elicitation": {"form": {}}, "roots": {"listChanged": false}}),
        )
        .expect("the wire shape of a client's capabilities");
        // Sorted, dotted where the capability has a shape beneath it, and
        // `sampling` absent because it was not offered. the plan-gate dialog
        // turns on `elicitation.form` being visible here.
        assert_eq!(
            declared_capabilities(&capabilities),
            ["elicitation", "elicitation.form", "roots"]
        );
    }

    fn assert_unknown_field_is_rejected<T>(mut value: serde_json::Value)
    where
        T: serde::de::DeserializeOwned,
    {
        let serde_json::Value::Object(object) = &mut value else {
            panic!("test request must be an object");
        };
        object.insert(
            "unexpected_safety_field".to_owned(),
            serde_json::Value::Bool(true),
        );
        assert!(
            serde_json::from_value::<T>(value).is_err(),
            "unknown field was accepted"
        );
    }

    #[test]
    fn mutating_requests_reject_unknown_fields() {
        assert_unknown_field_is_rejected::<super::RunArgs>(serde_json::json!({
            "hosts": "@all",
            "command": ["true"]
        }));
        assert_unknown_field_is_rejected::<super::SubmitArgs>(serde_json::json!({
            "manifest": "manifest",
            "idempotency_token": "token"
        }));
        assert_unknown_field_is_rejected::<super::WakeArgs>(serde_json::json!({
            "hosts": "@all"
        }));
        assert_unknown_field_is_rejected::<super::ReplayArgs>(serde_json::json!({
            "record_id": "record"
        }));
        assert_unknown_field_is_rejected::<super::JobCancelArgs>(serde_json::json!({
            "job_id": "job"
        }));
        assert_unknown_field_is_rejected::<super::SyncArgs>(serde_json::json!({
            "profile": "profile"
        }));
        assert_unknown_field_is_rejected::<super::CopyArgs>(serde_json::json!({
            "hosts": "@all",
            "sources": ["source"],
            "destination": "destination"
        }));
        let legacy = serde_json::from_value::<super::CopyArgs>(serde_json::json!({
            "hosts": "@all",
            "sources": ["source"],
            "destination": "destination"
        }))
        .unwrap();
        assert!(!legacy.mkpath, "omitted mkpath keeps the old wire default");
        let enabled = serde_json::from_value::<super::CopyArgs>(serde_json::json!({
            "hosts": "@all",
            "sources": ["source"],
            "destination": "destination",
            "mkpath": true
        }))
        .unwrap();
        assert!(enabled.mkpath);
        assert_unknown_field_is_rejected::<super::FetchArgs>(serde_json::json!({
            "hosts": "@all",
            "remote": "remote",
            "into": "{host}"
        }));
        assert_unknown_field_is_rejected::<super::PlansRevokeArgs>(serde_json::json!({
            "plan_token": "token"
        }));
        assert_unknown_field_is_rejected::<super::ResumeArgs>(serde_json::json!({
            "manifest_id": "manifest"
        }));
    }

    /// A read that ignored a misspelled argument answered a different
    /// question, so the read tools refuse unknown fields as the mutating ones
    /// do, and say so in the schema an agent reads first.
    #[test]
    fn read_requests_reject_unknown_fields() {
        let empty = serde_json::json!({});
        assert_unknown_field_is_rejected::<super::HostsArgs>(empty.clone());
        assert_unknown_field_is_rejected::<super::GpusIdleArgs>(empty.clone());
        assert_unknown_field_is_rejected::<super::DoctorArgs>(empty.clone());
        assert_unknown_field_is_rejected::<super::LedgerArgs>(empty.clone());
        assert_unknown_field_is_rejected::<super::FreeSlotsArgs>(empty.clone());
        assert_unknown_field_is_rejected::<super::JobStatusArgs>(empty.clone());
        assert_unknown_field_is_rejected::<super::ListSessionsArgs>(empty.clone());
        assert_unknown_field_is_rejected::<super::ConfigCheckArgs>(empty.clone());
        assert_unknown_field_is_rejected::<super::HistoryArgs>(empty);
        assert_unknown_field_is_rejected::<super::PeekSessionArgs>(serde_json::json!({
            "host": "a",
            "session": "s"
        }));
        assert_unknown_field_is_rejected::<super::JobLogsArgs>(serde_json::json!({
            "job_id": "sd-x"
        }));
        let typo = serde_json::from_value::<super::JobStatusArgs>(serde_json::json!({
            "job": "sd-x"
        }))
        .unwrap_err()
        .to_string();
        assert!(typo.contains("job_id"), "{typo}");
        // `on`, the command line's spelling, is the alias of `hosts` on every
        // read tool, as REST accepts it.
        let on =
            serde_json::from_value::<super::JobStatusArgs>(serde_json::json!({"on": "a"})).unwrap();
        assert_eq!(on.hosts.as_deref(), Some("a"));
        for tool in super::tool_manifest() {
            if !super::tool_is_read_only(&tool.name) {
                continue;
            }
            assert_eq!(
                tool.input_schema.get("additionalProperties"),
                Some(&serde_json::Value::Bool(false)),
                "{} accepts fields it does not declare",
                tool.name
            );
        }
    }

    /// MCP 2025-06-18 declares `outputSchema` as `{type: "object", ...}`. An
    /// answer that is one of several shapes derives a root of `anyOf` alone,
    /// which a strict client may reject; every tool's root says `object`.
    #[test]
    fn every_output_schema_is_an_object_at_the_root() {
        for tool in super::tool_manifest() {
            let Some(schema) = tool.output_schema.as_ref() else {
                continue;
            };
            assert_eq!(
                schema.get("type"),
                Some(&serde_json::json!("object")),
                "{}'s outputSchema root is not an object: {schema:?}",
                tool.name
            );
        }
    }

    /// An argument that does not deserialize stays a tool execution error, as
    /// the MCP specification asks, with the code leading its text and no
    /// `structuredContent`, which would have to match the tool's
    /// `outputSchema`.
    #[test]
    fn argument_failures_become_coded_refusals() {
        let answer = rmcp::model::CallToolResult::error(vec![rmcp::model::ContentBlock::text(
            "failed to deserialize parameters: missing field `hosts`",
        )]);
        let Ok(rmcp::model::CallToolResponse::Complete(result)) =
            super::coded_tool_result(Ok(answer.into()))
        else {
            panic!("an argument refusal is a tool result");
        };
        assert_eq!(result.is_error, Some(true));
        assert!(result.structured_content.is_none());
        let text = &result.content[0].as_text().unwrap().text;
        assert_eq!(
            text,
            "invalid_arguments: failed to deserialize parameters: missing field `hosts`"
        );

        // REV2-S4: a partial answer is `ok: false` without a top-level `code`,
        // and stays a result rather than an error: a partial cancel,
        // and a resume that could not read a host it was told to leave out.
        let partial_cancel = super::cancel_answer(
            Vec::new(),
            vec![crate::answers::CancelUnreachable {
                host: "down".to_owned(),
                error: "could not reach down".to_owned(),
                retryable: true,
            }],
        );
        for partial in [
            serde_json::to_value(&partial_cancel).unwrap(),
            serde_json::json!({"schema": "spacedeck/v1", "ok": false, "placed": [],
                               "unread_excluded": ["down"]}),
        ] {
            assert_eq!(partial["ok"], false);
            let Ok(rmcp::model::CallToolResponse::Complete(result)) = super::coded_tool_result(Ok(
                rmcp::model::CallToolResult::structured(partial.clone()).into(),
            )) else {
                panic!("a partial answer is a tool result");
            };
            assert_ne!(result.is_error, Some(true), "{partial}");
        }

        let bare = super::coded_tool_result(Err(rmcp::ErrorData::internal_error("boom", None)))
            .unwrap_err();
        assert_eq!(bare.data, Some(serde_json::json!({"code": "internal"})));
        let kept = super::coded_tool_result(Err(rmcp::ErrorData::invalid_params(
            "gone",
            Some(serde_json::json!({"code": "not_found", "host": "a"})),
        )))
        .unwrap_err();
        assert_eq!(
            kept.data,
            Some(serde_json::json!({"code": "not_found", "host": "a"}))
        );
    }

    /// REV1-S8: a failed transfer row says why, as a `run` row does.
    #[test]
    fn a_failed_transfer_row_says_why_and_whether_to_retry() {
        use spacedeck::contract::HostStatus;
        let outcome =
            |exit: i32, stderr: &str, verify_exit: Option<i32>| spacedeck::sync::TransferOutcome {
                host: "a".to_owned(),
                exit,
                stdout: String::new(),
                stderr: stderr.to_owned(),
                verify_exit,
                truncated: false,
            };
        assert_eq!(
            super::transfer_verdict(&outcome(0, "", None)),
            (HostStatus::Ok, None, None)
        );
        let (status, error, retryable) = super::transfer_verdict(&outcome(
            255,
            "ssh: connect to host 127.0.0.1 port 1: Connection refused\nrsync: connection unexpectedly closed\n",
            None,
        ));
        assert_eq!(status, HostStatus::Unreachable);
        assert!(error.unwrap().contains("Connection refused"));
        assert_eq!(retryable, Some(true));
        let (status, error, retryable) =
            super::transfer_verdict(&outcome(23, "rsync: some files vanished", None));
        assert_eq!(status, HostStatus::Failed);
        assert_eq!(error.as_deref(), Some("rsync: some files vanished"));
        assert_eq!(retryable, None);
        let (status, error, _) = super::transfer_verdict(&outcome(0, "", Some(4)));
        assert_eq!(status, HostStatus::Failed);
        assert_eq!(error.as_deref(), Some("the verify hook exited 4"));
    }

    /// REV2-S6: a sync summary counts its unreachable hosts, as `run`'s does.
    #[test]
    fn a_sync_summary_counts_the_hosts_it_could_not_reach() {
        use spacedeck::contract::HostStatus;
        let row = |status: HostStatus| crate::answers::SyncResult {
            host: "h".to_owned(),
            ok: status == HostStatus::Ok,
            status,
            error: None,
            retryable: None,
            exit: 0,
            files: None,
            truncated: false,
        };
        let counts = super::sync_counts(&[
            row(HostStatus::Ok),
            row(HostStatus::Failed),
            row(HostStatus::Unreachable),
        ]);
        assert_eq!(
            (counts.total, counts.ok, counts.failed, counts.unreachable),
            (3, 1, 2, 1)
        );
    }

    #[test]
    fn a_client_speaking_a_protocol_this_server_does_not_know_is_recorded_as_the_latest() {
        // The trail must not carry a version string the client invented: what
        // was negotiated is what rmcp will speak, which is the latest known.
        let latest = rmcp::model::ProtocolVersion::LATEST.to_string();
        let info: rmcp::model::InitializeRequestParams =
            serde_json::from_value(serde_json::json!({
                "protocolVersion": latest,
                "capabilities": {},
                "clientInfo": {"name": "a-client", "version": "9.9.9"},
            }))
            .expect("the wire shape of an initialize request");
        let known = client_record(&info);
        assert_eq!(known.name, "a-client");
        assert_eq!(known.version, "9.9.9");
        assert_eq!(known.protocol, latest);

        let invented: rmcp::model::InitializeRequestParams =
            serde_json::from_value(serde_json::json!({
                "protocolVersion": "1999-01-01",
                "capabilities": {},
                "clientInfo": {"name": "a-client", "version": "9.9.9"},
            }))
            .expect("a client may send any string here");
        assert_eq!(client_record(&invented).protocol, latest);
    }

    #[tokio::test]
    async fn partial_gang_resume_refuses_before_gate_or_workload_calls() {
        let base = std::env::temp_dir().join(format!(
            "spacedeck-mcp-resume-partial-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let transport = ResumeTransport::new(&[]);
        let observed = transport.clone();
        let deck = resume_deck(&base, transport, &["h1"]);
        write_manifest(&base, "h1");
        write_rank(&base, "h1", 0, "h1");

        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-gang".to_owned(),
                hosts: Some("@all".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
        else {
            panic!("a partial gang must be refused");
        };
        assert_eq!(error.code, rmcp::model::ErrorCode::INVALID_PARAMS);
        assert!(error.message.contains("partial gang resume is refused"));
        assert!(deck
            .plans()
            .pending(spacedeck::plan::now_secs())
            .unwrap()
            .is_empty());
        assert_eq!(observed.calls().len(), 4, "{error}");
        assert!(!resume_root(&base, "h1")
            .join("jobs/sd-01JTESTTESTTESTTESTTESTTEF")
            .exists());
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn unreachable_inventory_host_refuses_gang_resume() {
        let base = std::env::temp_dir().join(format!(
            "spacedeck-mcp-resume-unreachable-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let transport = ResumeTransport::new(&["down"]);
        let observed = transport.clone();
        let deck = resume_deck(&base, transport, &["h1", "down"]);
        write_manifest(&base, "h1");

        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-gang".to_owned(),
                hosts: Some("@all".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
        else {
            panic!("an unreachable inventory host must make the snapshot uncertain");
        };
        assert_eq!(error.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
        assert!(error.message.contains("down"), "{error}");
        assert!(deck
            .plans()
            .pending(spacedeck::plan::now_secs())
            .unwrap()
            .is_empty());
        assert!(observed.calls().len() >= 4, "{error}");
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn complete_gang_resume_is_a_zero_mutation_preview() {
        let base = std::env::temp_dir().join(format!(
            "spacedeck-mcp-resume-complete-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let transport = ResumeTransport::new(&[]);
        let observed = transport.clone();
        let deck = resume_deck(&base, transport, &["h1", "h2"]);
        write_manifest(&base, "h1");
        write_manifest(&base, "h2");
        write_rank(&base, "h1", 0, "h1");
        write_rank(&base, "h1", 1, "h1");

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-gang".to_owned(),
                hosts: Some("@all".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
            .expect("a complete gang should return its preview")
            .0;
        let super::answers::Gated::Done(super::answers::ResumeAnswer::Preview(preview)) = answer
        else {
            panic!("complete gang resume was not a preview: {answer:?}");
        };
        assert_eq!(preview.manifest_id, "resume-gang");
        assert_eq!(preview.total, 2);
        assert_eq!(preview.already_placed, 2);
        assert_eq!(preview.remaining, 0);
        assert_eq!(preview.placed_now, 0);
        assert!(deck
            .plans()
            .pending(spacedeck::plan::now_secs())
            .unwrap()
            .is_empty());
        assert_eq!(observed.calls().len(), 7, "{:?}", observed.calls());
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn elastic_admitted_gang_is_complete_below_requested_workers() {
        let base = scratch("resume-gang-elastic");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_named_manifest(&base, "h1", "resume-elastic", ELASTIC_GANG_MANIFEST);
        write_rank_for(&base, "h1", 0, "h1", "resume-elastic", "resume-elastic", 2);
        write_rank_for(&base, "h1", 1, "h1", "resume-elastic", "resume-elastic", 2);

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-elastic".to_owned(),
                hosts: Some("h1".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
            .expect("the complete admitted quorum should preview");
        let super::answers::Gated::Done(super::answers::ResumeAnswer::Preview(preview)) = answer.0
        else {
            panic!("elastic gang resume was not a preview");
        };
        assert_eq!(preview.total, 2);
        assert_eq!(preview.already_placed, 2);
        assert_eq!(preview.remaining, 0);
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn partial_elastic_gang_counts_only_admitted_missing_ranks() {
        let base = scratch("resume-gang-elastic-partial");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_named_manifest(&base, "h1", "resume-elastic", ELASTIC_GANG_MANIFEST);
        write_rank_for(&base, "h1", 0, "h1", "resume-elastic", "resume-elastic", 2);

        let result = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-elastic".to_owned(),
                hosts: Some("h1".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await;
        let Err(error) = result else {
            panic!("an incomplete admitted quorum must refuse resume");
        };

        assert_eq!(error.code, rmcp::model::ErrorCode::INVALID_PARAMS);
        assert!(error.message.contains("partial gang resume is refused"));
        assert!(error.message.contains("1 rank(s) without"), "{error}");
        assert!(!error.message.contains("3 rank(s) without"), "{error}");
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn narrowed_gang_read_ignores_unrelated_unreachable_inventory_hosts() {
        let base = scratch("resume-gang-unrelated-unreachable");
        let transport = ResumeTransport::new(&["down"]);
        let observed = transport.clone();
        let deck = resume_deck(&base, transport, &["h1", "down"]);
        write_named_manifest(&base, "h1", "resume-elastic", ELASTIC_GANG_MANIFEST);
        write_rank_for(&base, "h1", 0, "h1", "resume-elastic", "resume-elastic", 2);
        write_rank_for(&base, "h1", 1, "h1", "resume-elastic", "resume-elastic", 2);

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-elastic".to_owned(),
                hosts: Some("h1".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
            .expect("an unrelated unreachable host must not block a narrowed read");
        assert!(matches!(
            answer.0,
            super::answers::Gated::Done(super::answers::ResumeAnswer::Preview(_))
        ));
        assert!(!observed.calls().iter().any(|host| host == "down"));
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn missing_historical_rank_host_set_does_not_block_gang_resume() {
        let base = scratch("resume-gang-historical-rank-on");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_named_manifest(
            &base,
            "h1",
            "resume-historical",
            HISTORICAL_RANK_ON_MANIFEST,
        );
        write_rank_for(
            &base,
            "h1",
            0,
            "h1",
            "resume-historical",
            "resume-historical",
            2,
        );
        write_rank_for(
            &base,
            "h1",
            1,
            "h1",
            "resume-historical",
            "resume-historical",
            2,
        );

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-historical".to_owned(),
                hosts: Some("h1".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
            .expect("an unresolved historical rank set is ignored for reads");
        assert!(matches!(
            answer.0,
            super::answers::Gated::Done(super::answers::ResumeAnswer::Preview(_))
        ));
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn conflicting_legacy_rank_metadata_refuses_gang_resume() {
        let base = scratch("resume-gang-corrupt-rank");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_manifest(&base, "h1");
        write_rank(&base, "h1", 0, "h1");
        write_rank(&base, "h1", 1, "h1");

        let path = resume_root(&base, "h1").join("jobs/sd-01JTESTTESTTESTTESTTESTTES/meta.json");
        let mut meta: JobMeta = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        meta.axes.insert("rank".to_owned(), "1".to_owned());
        std::fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();

        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-gang".to_owned(),
                hosts: Some("h1".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
        else {
            panic!("conflicting rank metadata must refuse");
        };
        assert_eq!(error.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
        assert!(
            error.message.contains("conflicting rank metadata"),
            "{error}"
        );
        let _ = std::fs::remove_dir_all(base);
    }

    const MATRIX_MANIFEST: &str = r#"
[manifest]
name = "resume-matrix"
on = "@all"

[matrix]
seed = ["1", "2"]

[job]
command = ["true"]
slots_per_job = 1
"#;

    fn write_named_manifest(base: &std::path::Path, host: &str, name: &str, text: &str) {
        let path = resume_root(base, host).join(format!("manifests/{name}/manifest.toml"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn scratch(name: &str) -> std::path::PathBuf {
        let base =
            std::env::temp_dir().join(format!("spacedeck-mcp-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        base
    }

    struct ScratchRoot(std::path::PathBuf);

    impl ScratchRoot {
        fn new(name: &str) -> Self {
            Self(scratch(name))
        }
    }

    impl std::ops::Deref for ScratchRoot {
        type Target = std::path::Path;

        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }

    impl Drop for ScratchRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn cancel_args(manifest_id: &str) -> super::JobCancelArgs {
        super::JobCancelArgs {
            job_id: None,
            manifest_id: Some(manifest_id.to_owned()),
            gang_id: None,
            hosts: Some("@all".to_owned()),
            grace_secs: None,
            plan: None,
            plan_token: None,
        }
    }

    /// The classification the design requires of a read that could not ask a host.
    fn assert_unreachable(error: &rmcp::ErrorData, hosts: &[&str]) {
        assert_eq!(
            error.code,
            rmcp::model::ErrorCode::INTERNAL_ERROR,
            "{error}"
        );
        let data = error.data.as_ref().expect("structured error data");
        assert_eq!(data["code"], "unreachable", "{data}");
        assert_eq!(data["hosts"], serde_json::json!(hosts), "{data}");
        if hosts.len() == 1 {
            assert_eq!(data["host"], hosts[0], "{data}");
        } else {
            assert!(
                data.get("host").is_none_or(serde_json::Value::is_null),
                "{data}"
            );
        }
        // The fixture's hosts refuse the connection, which is worth retrying.
        assert_eq!(data["retryable"], true, "{data}");
    }

    /// A manifest whose only host is down is `unreachable`, never
    /// "matched no running job".
    #[tokio::test]
    async fn cancel_with_every_host_unanswered_is_unreachable_not_empty() {
        let base = scratch("cancel-unreachable");
        let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["down"]);
        let Err(error) = deck
            .job_cancel(Parameters(cancel_args("resume-matrix")))
            .await
        else {
            panic!("a cancel that asked nobody must not succeed");
        };
        assert_unreachable(&error, &["down"]);
        let _ = std::fs::remove_dir_all(base);
    }

    /// Every host answered and nothing matched: still the caller's error.
    #[tokio::test]
    async fn cancel_with_every_host_answering_and_nothing_matched_stays_invalid() {
        let base = scratch("cancel-nothing");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        let Err(error) = deck
            .job_cancel(Parameters(cancel_args("resume-matrix")))
            .await
        else {
            panic!("a cancel that matched nothing must be refused");
        };
        assert_eq!(
            error.code,
            rmcp::model::ErrorCode::INVALID_PARAMS,
            "{error}"
        );
        assert!(error.message.contains("matched no running job"), "{error}");
        let _ = std::fs::remove_dir_all(base);
    }

    /// The Done answer is partial when a row failed or a host was not asked,
    /// and keeps every row it collected.
    #[test]
    fn a_cancel_answer_with_a_failed_row_or_an_unanswered_host_is_partial() {
        let row = |outcome: &str, error: Option<&str>| super::answers::CancelledJob {
            host: "h1".to_owned(),
            job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            outcome: outcome.to_owned(),
            stopped: outcome == "Terminated",
            error: error.map(str::to_owned),
            retryable: error.map(|_| true),
        };
        let complete = super::cancel_answer(vec![row("Terminated", None)], Vec::new());
        assert!(complete.ok);
        let json = serde_json::to_value(&complete).unwrap();
        assert!(json.get("unreachable").is_none(), "{json}");
        assert!(json["cancelled"][0].get("error").is_none(), "{json}");
        assert_eq!(json["summary"]["failed"], 0, "{json}");

        let failed = super::cancel_answer(
            vec![
                row("Terminated", None),
                row("failed", Some("connection reset")),
            ],
            Vec::new(),
        );
        assert!(!failed.ok);
        assert_eq!(
            failed.cancelled.len(),
            2,
            "rows before the failure are kept"
        );
        assert_eq!(failed.summary.total, 2);
        assert_eq!(failed.summary.failed, 1);

        let unanswered = super::cancel_answer(
            vec![row("Terminated", None)],
            vec![super::answers::CancelUnreachable {
                host: "down".to_owned(),
                error: "synthetic unreachable host".to_owned(),
                retryable: true,
            }],
        );
        assert!(!unanswered.ok);
        assert_eq!(unanswered.summary.unreachable, 1);
        let json = serde_json::to_value(&unanswered).unwrap();
        assert_eq!(json["unreachable"][0]["host"], "down", "{json}");
        assert_eq!(json["unreachable"][0]["retryable"], true, "{json}");

        // An answered row that did not stop is partial too, and counted apart
        // from `failed`, which keeps meaning "could not ask".
        let unkillable = super::cancel_answer(
            vec![row("Terminated", None), row("Unkillable", None)],
            Vec::new(),
        );
        assert!(!unkillable.ok);
        assert_eq!(unkillable.summary.failed, 0);
        assert_eq!(unkillable.summary.not_stopped, 1);
        assert_eq!(failed.summary.not_stopped, 1, "a failed row did not stop");
    }

    /// The command line's rule, outcome by outcome: only a definite end is a
    /// stop.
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

    /// The active listing says how many hosts it could not see.
    #[tokio::test]
    async fn job_status_listings_count_the_hosts_they_could_not_read() {
        let base = scratch("status-unreachable");
        let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
        let status = |manifest_id: Option<&str>| super::JobStatusArgs {
            job_id: None,
            manifest_id: manifest_id.map(str::to_owned),
            gang_id: None,
            hosts: Some("@all".to_owned()),
        };

        let active = deck.job_status(Parameters(status(None))).await.unwrap().0;
        let json = serde_json::to_value(&active).unwrap();
        assert_eq!(json["unreachable"], 1, "{json}");
        // The sweep travels with the listing. A host that could not be polled
        // is counted once, as unreachable, and not again as a failed prune.
        assert_eq!(json["prune_failed"], serde_json::json!([]), "{json}");

        let manifest = deck
            .job_status(Parameters(status(Some("resume-matrix"))))
            .await
            .unwrap()
            .0;
        let json = serde_json::to_value(&manifest).unwrap();
        assert_eq!(json["manifest_id"], "resume-matrix", "{json}");
        assert_eq!(json["unreachable"], 1, "{json}");
        assert_eq!(
            json["unreachable_hosts"],
            serde_json::json!(["down"]),
            "{json}"
        );
        let _ = std::fs::remove_dir_all(base);
    }

    /// A manifest listing says which retained records it could not
    /// read. It carried `unreachable` alone, so a record on a host that
    /// answered but whose `meta.json` does not parse — possibly a job of this
    /// manifest — vanished from a list that looked complete.
    #[tokio::test]
    async fn job_status_for_a_manifest_counts_the_records_it_could_not_read() {
        let base = scratch("status-unreadable");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        let status = || super::JobStatusArgs {
            job_id: None,
            manifest_id: Some("resume-matrix".to_owned()),
            gang_id: None,
            hosts: Some("@all".to_owned()),
        };

        // Every record read: the count is there, the list is not.
        write_launching(&base, "h1", "resume-matrix", None);
        let json =
            serde_json::to_value(deck.job_status(Parameters(status())).await.unwrap().0).unwrap();
        assert_eq!(json["jobs"].as_array().unwrap().len(), 1, "{json}");
        assert_eq!(json["unreadable"], 0, "{json}");
        assert!(json.get("unreadable_records").is_none(), "{json}");

        let id = "sd-01JTESTTESTTESTTESTTESTTAB";
        let dir = resume_root(&base, "h1").join(format!("jobs/{id}"));
        std::fs::write(dir.join("meta.json"), "{ not json").unwrap();
        let json =
            serde_json::to_value(deck.job_status(Parameters(status())).await.unwrap().0).unwrap();
        assert_eq!(json["jobs"].as_array().unwrap().len(), 0, "{json}");
        assert_eq!(json["unreachable"], 0, "{json}");
        assert_eq!(json["unreadable"], 1, "{json}");
        let records = json["unreadable_records"].as_array().unwrap();
        assert_eq!(records.len(), 1, "{json}");
        assert_eq!(records[0]["host"], "h1", "{json}");
        assert_eq!(records[0]["job_id"], id, "{json}");
        assert!(
            records[0]["path"]
                .as_str()
                .unwrap()
                .ends_with(&format!("jobs/{id}")),
            "{json}"
        );
        let _ = std::fs::remove_dir_all(base);
    }

    /// A matrix resume that could not read every host refuses as
    /// `unreachable`, rather than placing points that may still be running.
    #[tokio::test]
    async fn matrix_resume_with_an_unanswered_host_is_unreachable() {
        let base = scratch("resume-matrix-unreachable");
        let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
        write_named_manifest(&base, "h1", "resume-matrix", MATRIX_MANIFEST);
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-matrix".to_owned(),
                hosts: Some("@all".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
        else {
            panic!("a resume that could not read every host must refuse");
        };
        assert_unreachable(&error, &["down"]);
        assert!(deck
            .plans()
            .pending(spacedeck::plan::now_secs())
            .unwrap()
            .is_empty());
        let _ = std::fs::remove_dir_all(base);
    }

    /// An operator who knows a host is gone for good narrows `hosts`,
    /// and the narrowing reaches the stored manifest's own expression as the
    /// CLI's `--on` does. It used to change only the manifest search, so the
    /// retained-job read still covered the dead host and the resume refused
    /// however the caller narrowed — while the refusal advised narrowing.
    #[tokio::test]
    async fn matrix_resume_narrowed_past_a_dead_host_proceeds() {
        let base = scratch("resume-matrix-narrowed");
        let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
        write_named_manifest(&base, "h1", "resume-matrix", MATRIX_MANIFEST);

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-matrix".to_owned(),
                hosts: Some("h1".to_owned()),
                plan: Some(true),
                plan_token: None,
            }))
            .await
            .unwrap_or_else(|error| panic!("a narrowed resume must get past the refusal: {error}"));
        let crate::answers::Gated::Plan(plan) = answer.0 else {
            panic!("a plan-only resume answers with a plan");
        };
        assert_eq!(plan.hosts, vec!["h1".to_owned()], "{}", plan.summary);
        // Left out by choice, and named rather than silently skipped.
        assert!(
            plan.summary
                .contains("did not answer and were not read (down)"),
            "{}",
            plan.summary
        );

        // Narrowed to a set that still holds the dead host, it refuses.
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-matrix".to_owned(),
                hosts: Some("h1,down".to_owned()),
                plan: Some(true),
                plan_token: None,
            }))
            .await
        else {
            panic!("a narrowing that keeps the dead host must refuse");
        };
        let data = error.data.as_ref().expect("structured error data");
        assert_eq!(data["code"], "unreachable", "{data}");

        // Unnarrowed, the dead host is still refused, and the refusal says
        // how to leave it out on this face.
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-matrix".to_owned(),
                hosts: None,
                plan: Some(true),
                plan_token: None,
            }))
            .await
        else {
            panic!("an unnarrowed resume with a dead host must refuse");
        };
        assert_unreachable(&error, &["down"]);
        assert!(error.message.contains("narrow `hosts`"), "{error}");
        let _ = std::fs::remove_dir_all(base);
    }

    /// A matrix whose stored `on` is narrower than the inventory.
    const CONFINED_MANIFEST: &str = r#"
[manifest]
name = "resume-matrix"
on = "h1,h2"

[matrix]
seed = ["1", "2"]

[job]
command = ["true"]
slots_per_job = 1
"#;

    /// `hosts` intersects the stored `on` and never widens it. Without
    /// `hosts` the candidates are the stored set, not the inventory; a `hosts`
    /// inside it narrows the candidates; one outside it is refused, where it
    /// used to replace the stored `on` and place entirely outside it.
    #[tokio::test]
    async fn matrix_resume_hosts_intersect_the_stored_on_and_never_widen_it() {
        let base = scratch("resume-matrix-intersect");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1", "h2", "h3"]);
        // Stored everywhere, so each narrowed search finds it: without a token
        // authority the search follows `hosts`.
        for host in ["h1", "h2", "h3"] {
            write_named_manifest(&base, host, "resume-matrix", CONFINED_MANIFEST);
        }
        let plan_hosts = |answer: crate::answers::Gated<crate::answers::ResumeAnswer>| {
            let crate::answers::Gated::Plan(plan) = answer else {
                panic!("a plan-only resume answers with a plan");
            };
            plan.hosts
        };

        let unnarrowed = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-matrix".to_owned(),
                hosts: None,
                plan: Some(true),
                plan_token: None,
            }))
            .await
            .unwrap();
        assert_eq!(plan_hosts(unnarrowed.0), vec!["h1", "h2"]);

        let narrowed = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-matrix".to_owned(),
                hosts: Some("h2,h3".to_owned()),
                plan: Some(true),
                plan_token: None,
            }))
            .await
            .unwrap();
        assert_eq!(plan_hosts(narrowed.0), vec!["h2"]);

        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-matrix".to_owned(),
                hosts: Some("h3".to_owned()),
                plan: Some(true),
                plan_token: None,
            }))
            .await
        else {
            panic!("a narrowing outside the stored `on` must refuse");
        };
        let data = error.data.as_ref().expect("structured error data");
        assert_eq!(data["code"], "matched_nothing", "{data}");
        // Not known, so not sent.
        assert!(data.get("retryable").is_none(), "{data}");
        assert!(error.message.contains("h3"), "{error}");
        let _ = std::fs::remove_dir_all(base);
    }

    /// A plan made with an explicit `hosts` is confirmed by the same
    /// call carrying its token. The narrowing binds the approved candidates,
    /// so the confirmation must rebuild exactly the payload the plan bound.
    #[tokio::test]
    async fn matrix_resume_narrowed_by_hosts_confirms_with_the_same_arguments() {
        let base = scratch("resume-matrix-confirm-hosts");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1", "h2", "h3"]);
        for host in ["h1", "h2", "h3"] {
            write_named_manifest(&base, host, "resume-matrix", CONFINED_MANIFEST);
        }
        let args = |plan: Option<bool>, plan_token: Option<String>| super::ResumeArgs {
            manifest_id: "resume-matrix".to_owned(),
            hosts: Some("h2,h3".to_owned()),
            plan,
            plan_token,
        };
        let crate::answers::Gated::Plan(plan) = deck
            .resume(Parameters(args(Some(true), None)))
            .await
            .unwrap()
            .0
        else {
            panic!("a plan-only resume answers with a plan");
        };
        assert_eq!(plan.hosts, vec!["h2".to_owned()], "{}", plan.summary);

        let answer = deck
            .resume(Parameters(args(None, Some(plan.plan_token))))
            .await
            .unwrap_or_else(|error| panic!("the same arguments must confirm: {error}"));
        let crate::answers::Gated::Done(crate::answers::ResumeAnswer::Placed(placed)) = answer.0
        else {
            panic!("a confirmed resume places");
        };
        assert_eq!(placed.remaining, 2);
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn matrix_resume_plan_surfaces_liveness_without_binding_it() {
        let base = ScratchRoot::new("resume-matrix-liveness-plan");
        let transport = ResumeTransport::new(&[]);
        let observed = transport.clone();
        let deck = resume_deck(&base, transport, &["h1"]);
        write_named_manifest(&base, "h1", "resume-matrix", MATRIX_MANIFEST);
        write_matrix_job(&base, "h1", "1");
        observed.set_synthetic_poll(true);
        observed.set_uncertain_poll(true);

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-matrix".to_owned(),
                hosts: None,
                plan: Some(true),
                plan_token: None,
            }))
            .await
            .expect("a resume plan with one retained job should answer");
        let crate::answers::Gated::Plan(plan) = answer.0 else {
            panic!("a plan-only resume answers with a plan");
        };
        assert_eq!(plan.liveness_errors.len(), 1, "{}", plan.summary);
        assert_eq!(plan.liveness_errors[0].host, "h1");
        assert_eq!(
            plan.liveness_errors[0].job_id,
            JobId::parse("sd-01JTESTTESTTESTTESTTESTTAB").unwrap()
        );
        assert_eq!(
            plan.liveness_errors[0].liveness_error,
            "process_group_liveness_unknown"
        );
        assert!(
            plan.summary
                .contains("Liveness uncertain for retained job(s):"),
            "{}",
            plan.summary
        );
        assert!(
            plan.summary
                .contains("sd-01JTESTTESTTESTTESTTESTTAB on h1: process_group_liveness_unknown"),
            "{}",
            plan.summary
        );
        assert_eq!(plan.jobs.len(), 1, "{}", plan.summary);
        assert_eq!(plan.jobs[0].axes["seed"], "2", "{}", plan.summary);
        let serde_json::Value::Array(command) =
            serde_json::to_value(&plan.jobs[0].command).expect("matrix command preview serializes")
        else {
            panic!("matrix resume preview should preserve argv form");
        };
        assert_eq!(command[0], "true", "{}", plan.summary);
        let plan_json = serde_json::to_string(&plan).unwrap();
        assert!(!plan_json.contains("/private"), "{plan_json}");
        assert!(!plan_json.contains("SECRET"), "{plan_json}");

        // The next read is definite and therefore has a different public
        // summary. The same token must still confirm: liveness is diagnostic
        // output, never part of the approval binding or payload.
        observed.set_uncertain_poll(false);
        let confirmed = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-matrix".to_owned(),
                hosts: None,
                plan: None,
                plan_token: Some(plan.plan_token),
            }))
            .await
            .expect("volatile liveness diagnostics must not invalidate approval");
        let crate::answers::Gated::Done(crate::answers::ResumeAnswer::Placed(placed)) = confirmed.0
        else {
            panic!("confirmed resume should place the remaining point");
        };
        assert_eq!(placed.already_placed, 1);
    }

    /// A finished job whose own `on` names a host no longer in the
    /// inventory does not fail a resume plan. Core reads past it; the MCP
    /// approval pool resolved every planned job's `on` strictly, so the plan
    /// failed with a host-set error although nothing needed that host.
    #[tokio::test]
    async fn matrix_resume_plan_survives_a_finished_job_whose_on_names_a_removed_host() {
        let base = scratch("resume-matrix-removed-on");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_named_manifest(
            &base,
            "h1",
            "resume-matrix",
            "[manifest]\nname = \"resume-matrix\"\non = \"h1\"\n\n[matrix]\nseed = [\"1\"]\n\n\
             [job]\ncommand = [\"true\"]\non = \"gone\"\nslots_per_job = 1\n",
        );
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTAB").unwrap();
        let path = resume_root(&base, "h1").join(format!("jobs/{id}"));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("status"), "exited:0\n").unwrap();
        std::fs::write(path.join("manifest"), "resume-matrix\n").unwrap();
        let meta = JobMeta {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            job_id: id,
            manifest_id: Some("resume-matrix".to_owned()),
            gang_id: None,
            rank: None,
            tag: None,
            host: "h1".to_owned(),
            owner: "test".to_owned(),
            submitted_at: "2026-09-08T00:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 1024,
            axes: std::iter::once(("seed".to_owned(), "1".to_owned())).collect(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        };
        std::fs::write(path.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-matrix".to_owned(),
                hosts: None,
                plan: Some(true),
                plan_token: None,
            }))
            .await
            .unwrap_or_else(|error| panic!("a finished job's removed host must not fail: {error}"));
        let crate::answers::Gated::Plan(plan) = answer.0 else {
            panic!("a plan-only resume answers with a plan");
        };
        assert_eq!(plan.hosts, vec!["h1".to_owned()], "{}", plan.summary);
        assert!(
            plan.summary.contains("0 of 1 job(s) left"),
            "{}",
            plan.summary
        );
        let _ = std::fs::remove_dir_all(base);
    }

    /// A stored manifest not found while a host did not answer is
    /// `unreachable`, not "no stored manifest".
    #[tokio::test]
    async fn resume_of_a_manifest_not_found_while_a_host_was_down_is_unreachable() {
        let base = scratch("resume-missing-unreachable");
        let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-gang".to_owned(),
                hosts: Some("@all".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
        else {
            panic!("a manifest that may be on the unanswered host is not a resume");
        };
        assert_unreachable(&error, &["down"]);
        let _ = std::fs::remove_dir_all(base);
    }

    /// A gang resume whose rank read could not ask every host names
    /// every one of them as `unreachable`. The strict read stopped at the first
    /// failure and named only that host.
    #[tokio::test]
    async fn gang_resume_with_unanswered_rank_hosts_names_every_one() {
        let base = scratch("resume-gang-unreachable");
        let deck = resume_deck(
            &base,
            ResumeTransport::new(&["down1", "down2"]),
            &["h1", "down1", "down2"],
        );
        write_manifest(&base, "h1");
        write_rank(&base, "h1", 0, "h1");
        for hosts in [None, Some("@all".to_owned())] {
            let Err(error) = deck
                .resume(Parameters(super::ResumeArgs {
                    manifest_id: "resume-gang".to_owned(),
                    hosts,
                    plan: None,
                    plan_token: None,
                }))
                .await
            else {
                panic!("unanswered hosts inside the selection must refuse");
            };
            assert_unreachable(&error, &["down1", "down2"]);
        }
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn excluded_unanswered_hosts_do_not_make_a_partial_gang_complete() {
        let base = scratch("resume-gang-excluded-partial");
        let deck = resume_deck(
            &base,
            ResumeTransport::new(&["down2", "down1"]),
            &["h1", "down2", "down1"],
        );
        write_manifest(&base, "h1");
        write_rank(&base, "h1", 0, "h1");
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-gang".to_owned(),
                hosts: Some("h1".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
        else {
            panic!("missing original rank remains a refusal");
        };
        assert!(error.message.contains("partial gang resume is refused"));
        assert!(error.message.contains("down1, down2"));
        let data = error.data.as_ref().unwrap();
        assert_eq!(data["code"], "invalid_arguments");
        assert_eq!(
            data["unread_excluded"],
            serde_json::json!(["down1", "down2"])
        );
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn gang_resume_narrowing_counts_answered_excluded_ranks() {
        let base = scratch("resume-gang-excluded-unanswered");
        let deck = resume_deck(
            &base,
            ResumeTransport::new(&["down"]),
            &["h1", "h2", "down"],
        );
        write_manifest(&base, "h1");
        write_rank(&base, "h1", 0, "h1");
        write_rank(&base, "h2", 1, "h2");
        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-gang".to_owned(),
                hosts: Some("h1".to_owned()),
                plan: Some(true),
                plan_token: None,
            }))
            .await
            .expect("excluded unanswered host does not hide the two observed ranks");
        let crate::answers::Gated::Done(crate::answers::ResumeAnswer::Preview(preview)) = answer.0
        else {
            panic!("complete gang is an observed preview, not a new placement");
        };
        assert_eq!(preview.already_placed, 2);
        assert_eq!(preview.remaining, 0);
        assert_eq!(preview.placed_now, 0);
        assert_eq!(preview.unread_excluded, ["down"]);
        let _ = std::fs::remove_dir_all(base);
    }

    /// A gang resume over a rank record whose metadata does not parse refuses
    /// with the record's host, id and directory, not as a host that is down.
    #[tokio::test]
    async fn gang_resume_over_an_unreadable_record_names_the_directory() {
        let base = scratch("resume-gang-unreadable");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_manifest(&base, "h1");
        write_rank(&base, "h1", 0, "h1");
        let id = "sd-01JTESTTESTTESTTESTTESTTES";
        let dir = resume_root(&base, "h1").join(format!("jobs/{id}"));
        std::fs::write(dir.join("meta.json"), "{ not json").unwrap();
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                manifest_id: "resume-gang".to_owned(),
                hosts: Some("h1".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
        else {
            panic!("an unreadable rank record must refuse the resume");
        };
        let data = error.data.as_ref().expect("structured error data");
        assert_eq!(data["code"], "internal", "{data}");
        assert_eq!(data["retryable"], false, "{data}");
        assert_eq!(data["host"], "h1", "{data}");
        assert_eq!(data["records"][0]["job_id"], id, "{data}");
        assert_eq!(
            data["records"][0]["path"],
            dir.to_string_lossy().as_ref(),
            "{data}"
        );
        assert!(error.message.contains("meta.json"), "{error}");
        let _ = std::fs::remove_dir_all(base);
    }

    /// A job still launching on `host`: no process group recorded yet, so a
    /// poll counts it as live and a cancel has nothing definite to signal.
    fn write_launching(base: &std::path::Path, host: &str, manifest: &str, gang: Option<&str>) {
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTAB").unwrap();
        let path = resume_root(base, host).join(format!("jobs/{id}"));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("status"), "launching\n").unwrap();
        // What a poll reads the selector from, as a launch writes them.
        std::fs::write(path.join("manifest"), format!("{manifest}\n")).unwrap();
        std::fs::write(path.join("gang"), format!("{}\n", gang.unwrap_or(""))).unwrap();
        let active = resume_root(base, host).join("active");
        std::fs::create_dir_all(&active).unwrap();
        std::fs::write(active.join(id.as_str()), "").unwrap();
        let meta = JobMeta {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            job_id: id,
            manifest_id: Some(manifest.to_owned()),
            gang_id: gang.map(str::to_owned),
            rank: gang.map(|_| 0),
            tag: None,
            host: host.to_owned(),
            owner: "test".to_owned(),
            submitted_at: "2026-09-08T00:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 1024,
            axes: BTreeMap::new(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        };
        std::fs::write(path.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
    }

    /// A gang listing says which hosts it could not read, so a short
    /// rank list is not taken for the whole gang.
    #[tokio::test]
    async fn job_status_for_a_gang_counts_the_hosts_it_could_not_read() {
        let base = scratch("status-gang-unreachable");
        let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
        write_launching(&base, "h1", "resume-gang", Some("stored-gang"));
        let gang = deck
            .job_status(Parameters(super::JobStatusArgs {
                job_id: None,
                manifest_id: None,
                gang_id: Some("stored-gang".to_owned()),
                hosts: Some("@all".to_owned()),
            }))
            .await
            .unwrap()
            .0;
        let json = serde_json::to_value(&gang).unwrap();
        assert_eq!(json["gang_id"], "stored-gang", "{json}");
        assert_eq!(json["ranks"].as_array().unwrap().len(), 1, "{json}");
        assert_eq!(json["unreachable"], 1, "{json}");
        assert_eq!(
            json["unreachable_hosts"],
            serde_json::json!(["down"]),
            "{json}"
        );

        // Every host read: the count is still there, the list is not.
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        let gang = deck
            .job_status(Parameters(super::JobStatusArgs {
                job_id: None,
                manifest_id: None,
                gang_id: Some("stored-gang".to_owned()),
                hosts: Some("@all".to_owned()),
            }))
            .await
            .unwrap()
            .0;
        let json = serde_json::to_value(&gang).unwrap();
        assert_eq!(json["unreachable"], 0, "{json}");
        assert!(json.get("unreachable_hosts").is_none(), "{json}");
        let _ = std::fs::remove_dir_all(base);
    }

    /// The poll writer and parser trim surrounding label whitespace. MCP
    /// keeps the caller's raw gang id in its answer while matching that
    /// normalized poll label, so a copied id with trailing whitespace still
    /// finds the rank.
    #[tokio::test]
    async fn job_status_for_a_gang_matches_a_normalized_poll_label() {
        let base = scratch("status-gang-normalized-label");
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_launching(&base, "h1", "resume-gang", Some("stored-gang"));
        let id = "sd-01JTESTTESTTESTTESTTESTTAB";
        let gang_path = resume_root(&base, "h1").join(format!("jobs/{id}/gang"));
        std::fs::write(gang_path, "stored-gang \n").unwrap();

        let answer = deck
            .job_status(Parameters(super::JobStatusArgs {
                job_id: None,
                manifest_id: None,
                gang_id: Some("stored-gang ".to_owned()),
                hosts: Some("@all".to_owned()),
            }))
            .await
            .unwrap()
            .0;
        let json = serde_json::to_value(&answer).unwrap();
        assert_eq!(json["gang_id"], "stored-gang ", "{json}");
        assert_eq!(json["ranks"].as_array().unwrap().len(), 1, "{json}");
        assert_eq!(json["ranks"][0]["job_id"], id, "{json}");
        let _ = std::fs::remove_dir_all(base);
    }

    /// A partial cancel's plan names the host it could not ask, in the
    /// sentence approved and in the payload the token is bound to — so the
    /// token does not confirm a cancel over a different set of unanswered
    /// hosts.
    #[tokio::test]
    async fn a_partial_cancel_plan_binds_and_names_the_unanswered_host() {
        let base = scratch("cancel-plan-partial");
        write_launching(&base, "h1", "resume-matrix", None);
        let plan_args = || {
            let mut args = cancel_args("resume-matrix");
            args.plan = Some(true);
            args
        };
        let confirm = |token: String| {
            let mut args = cancel_args("resume-matrix");
            args.plan_token = Some(token);
            args
        };

        let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
        let super::answers::Gated::Plan(plan) =
            deck.job_cancel(Parameters(plan_args())).await.unwrap().0
        else {
            panic!("a plan request answers with a plan");
        };
        assert!(plan.summary.contains("down"), "{}", plan.summary);
        assert_eq!(plan.hosts, vec!["h1".to_owned()], "{plan:?}");

        // The host came back: the fleet the approval described is gone, and
        // the token was bound to the unanswered list, so it is refused.
        let back = resume_deck(&base, ResumeTransport::new(&[]), &["h1", "down"]);
        let refused = back.job_cancel(Parameters(confirm(plan.plan_token))).await;
        assert!(
            refused.is_err(),
            "a token bound to an unanswered host confirmed a call that had none"
        );

        // Unchanged fleet: the same plan confirms.
        let super::answers::Gated::Plan(plan) =
            deck.job_cancel(Parameters(plan_args())).await.unwrap().0
        else {
            panic!("a plan request answers with a plan");
        };
        let done = deck
            .job_cancel(Parameters(confirm(plan.plan_token)))
            .await
            .unwrap()
            .0;
        assert!(matches!(done, super::answers::Gated::Done(_)));
        let _ = std::fs::remove_dir_all(base);
    }

    /// The partial cancel itself stops what it reached and says which
    /// host it could not ask; and a target that did not definitely stop is
    /// not `ok`, as the command line's row and exit code already say.
    #[tokio::test]
    async fn a_partial_cancel_is_not_ok_and_counts_what_did_not_stop() {
        let base = scratch("cancel-partial");
        let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
        write_launching(&base, "h1", "resume-matrix", None);
        let answer = deck
            .job_cancel(Parameters(cancel_args("resume-matrix")))
            .await
            .unwrap()
            .0;
        let json = serde_json::to_value(&answer).unwrap();
        assert_eq!(json["ok"], false, "{json}");
        assert_eq!(json["cancelled"].as_array().unwrap().len(), 1, "{json}");
        assert_eq!(json["unreachable"][0]["host"], "down", "{json}");
        assert_eq!(json["summary"]["unreachable"], 1, "{json}");

        // The same job with every host answering: a job that recorded no
        // process group was not signalled, so the answer is still not `ok`.
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        let answer = deck
            .job_cancel(Parameters(cancel_args("resume-matrix")))
            .await
            .unwrap()
            .0;
        let json = serde_json::to_value(&answer).unwrap();
        let row = &json["cancelled"][0];
        assert_ne!(row["outcome"], "Terminated", "{json}");
        assert_eq!(row["stopped"], false, "{json}");
        assert_eq!(json["ok"], false, "{json}");
        assert_eq!(json["summary"]["not_stopped"], 1, "{json}");
        assert!(json.get("unreachable").is_none(), "{json}");
        let _ = std::fs::remove_dir_all(base);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod answer_schema_tests {
    //! R3-S1: answers the tools really build — executed, partial, failed —
    //! are instances of the `outputSchema` their tool publishes. A client that
    //! validates discards a result that is not, so a field the schema calls
    //! required and the answer omits is an answer an agent never sees.

    use std::sync::Arc;

    use rmcp::handler::server::wrapper::Parameters;
    use spacedeck::audit::AuditLog;
    use spacedeck::plan::PlanStore;
    use spacedeck::transport::LocalTransport;
    use spacedeck::Inventory;

    use super::schema_check::mismatch;

    /// Fails with the path of the first mismatch.
    fn assert_matches(tool: &str, answer: &serde_json::Value) {
        let schema = super::tool_manifest()
            .into_iter()
            .find(|candidate| candidate.name == tool)
            .and_then(|candidate| candidate.output_schema)
            .unwrap_or_else(|| panic!("{tool} publishes no outputSchema"));
        let schema = serde_json::Value::Object((*schema).clone());
        if let Some(reason) = mismatch(&schema, &schema, answer, "$") {
            panic!("{tool}: {reason}\n{answer}");
        }
    }

    fn args<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Parameters<T> {
        Parameters(serde_json::from_value(value).unwrap())
    }

    /// One host that runs commands on this machine and one that never
    /// answers, with an audit log so a run can be replayed.
    fn deck(name: &str) -> (super::Spacedeck, std::path::PathBuf) {
        let base = std::env::temp_dir().join(format!(
            "spacedeck-answer-schema-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let text = format!(
            "[hosts.h1]\naddr = \"h1\"\nstate_root = {:?}\n\n[hosts.down]\naddr = \"down\"\n",
            base.join("h1").to_string_lossy()
        );
        let (config, inventory) = Inventory::from_toml(&text).unwrap();
        let deck = super::Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(LocalTransport::new().with_unreachable("down")),
            PlanStore::at(base.join("plans")),
            Some(AuditLog::at(base.join("audit.jsonl"))),
            None,
            None,
        );
        (deck, base)
    }

    #[tokio::test]
    async fn executed_answers_match_the_schema_their_tool_publishes() {
        let (deck, base) = deck("executed");

        // Executed runs: one that succeeded with nothing on stderr, one that
        // failed and said why, and one whose host never answered.
        for (hosts, command) in [
            ("h1", serde_json::json!(["true"])),
            (
                "h1",
                serde_json::json!(["sh", "-c", "echo oops >&2; exit 3"]),
            ),
            ("down", serde_json::json!(["true"])),
        ] {
            let answer = deck
                .run(args(
                    serde_json::json!({"hosts": hosts, "command": command}),
                ))
                .await
                .unwrap()
                .0;
            let json = serde_json::to_value(&answer).unwrap();
            assert!(json.get("folded").is_some(), "the run executed: {json}");
            assert_matches("run", &json);
        }

        // The first run, replayed and executed.
        let history = deck
            .history(args(serde_json::json!({"all_actors": true})))
            .await
            .unwrap()
            .0;
        let history = serde_json::to_value(&history).unwrap();
        assert_matches("history", &history);
        let record = history["records"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find(|record| record["action"] == "run")
            .and_then(|record| record["id"].as_str())
            .expect("a run record")
            .to_owned();
        let replay = deck
            .replay(args(
                serde_json::json!({"record_id": record, "hosts": "h1"}),
            ))
            .await
            .unwrap()
            .0;
        let replay = serde_json::to_value(&replay).unwrap();
        assert!(
            replay.get("folded").is_some(),
            "the replay executed: {replay}"
        );
        assert_matches("replay", &replay);

        // Listings: answered, and answered by no host (the `isError` shape).
        for hosts in ["h1,down", "down"] {
            let listing = deck
                .job_status(args(serde_json::json!({"hosts": hosts})))
                .await
                .unwrap()
                .0;
            assert_matches("job_status", &serde_json::to_value(&listing).unwrap());
            let sessions = deck
                .list_sessions(args(serde_json::json!({"hosts": hosts})))
                .await
                .unwrap()
                .0;
            assert_matches("list_sessions", &serde_json::to_value(&sessions).unwrap());
        }
        let ping = deck
            .ping(args(serde_json::json!({"hosts": "h1,down"})))
            .await
            .unwrap()
            .0;
        assert_matches("ping", &serde_json::to_value(&ping).unwrap());
        let plans = deck
            .plans_list(Parameters(super::NoArgs {}))
            .await
            .unwrap()
            .0;
        assert_matches("plans_list", &serde_json::to_value(&plans).unwrap());
        let plan = deck
            .run(args(
                serde_json::json!({"hosts": "h1", "command": ["true"], "plan": true}),
            ))
            .await
            .unwrap()
            .0;
        assert_matches("run", &serde_json::to_value(&plan).unwrap());

        let _ = std::fs::remove_dir_all(base);
    }

    /// A partial cancel, as the tool's own answer builder makes it: rows
    /// collected and a host that could not be asked.
    #[tokio::test]
    async fn a_partial_cancel_matches_its_schema() {
        let (_deck, base) = deck("cancel");
        let partial = super::cancel_answer(
            Vec::new(),
            vec![crate::answers::CancelUnreachable {
                host: "down".to_owned(),
                error: "could not reach down".to_owned(),
                retryable: true,
            }],
        );
        assert_matches("job_cancel", &serde_json::to_value(&partial).unwrap());
        let _ = std::fs::remove_dir_all(base);
    }

    /// The static half of R3-S1: a field that is omitted when empty must also
    /// have a `default`, or `schemars` publishes it as required. `Option`
    /// fields are never required, so only the others are checked.
    #[test]
    fn no_answer_field_is_skipped_without_a_default() {
        for (file, source) in [
            ("answers.rs", include_str!("answers.rs")),
            ("watch.rs", include_str!("watch.rs")),
            ("workflow.rs", include_str!("workflow.rs")),
        ] {
            let lines: Vec<&str> = source.lines().collect();
            for (index, line) in lines.iter().enumerate() {
                let attribute = line.trim_start().starts_with("#[serde(");
                if !attribute || !line.contains("skip_serializing_if") || line.contains("default") {
                    continue;
                }
                let field = lines[index + 1..]
                    .iter()
                    .map(|line| line.trim())
                    .find(|line| !line.starts_with('#') && !line.starts_with("//"))
                    .unwrap_or_default();
                assert!(
                    field.contains(": Option<"),
                    "{file}:{}: `{field}` is skipped when empty but has no default",
                    index + 1
                );
            }
        }
    }

    /// Sync and transfer rows for each outcome. The transfers themselves run
    /// the system `rsync` over `ssh`, which these tests may not reach a host
    /// with, so the rows are built by the same helpers the tools use.
    #[test]
    fn sync_and_transfer_answers_match_their_schemas() {
        let outcome = |exit: i32, stderr: &str| spacedeck::sync::TransferOutcome {
            host: "a".to_owned(),
            exit,
            stdout: String::new(),
            stderr: stderr.to_owned(),
            verify_exit: None,
            truncated: false,
        };
        let outcomes = [
            outcome(0, ""),
            outcome(23, "rsync: some files vanished"),
            outcome(255, "ssh: connect to host a port 22: Connection refused\n"),
        ];
        let results: Vec<crate::answers::SyncResult> = outcomes
            .iter()
            .map(|outcome| {
                let (status, error, retryable) = super::transfer_verdict(outcome);
                crate::answers::SyncResult {
                    host: outcome.host.clone(),
                    ok: outcome.ok(),
                    status,
                    error,
                    retryable,
                    exit: outcome.exit,
                    files: outcome.files_transferred(),
                    truncated: outcome.truncated,
                }
            })
            .collect();
        let summary = super::sync_counts(&results);
        let sync = crate::answers::Gated::Done(crate::answers::Sync {
            schema: crate::answers::schema(),
            ok: summary.failed == 0,
            profile: "dots".to_owned(),
            direction: "push".to_owned(),
            hosts: vec!["a".to_owned()],
            results,
            summary,
        });
        assert_matches("sync", &serde_json::to_value(&sync).unwrap());
        let transfers = crate::answers::Gated::Done(crate::answers::Transfers {
            schema: crate::answers::schema(),
            ok: false,
            direction: "push".to_owned(),
            transfers: outcomes
                .iter()
                .map(|outcome| {
                    let (status, error, retryable) = super::transfer_verdict(outcome);
                    crate::answers::TransferResult {
                        host: outcome.host.clone(),
                        ok: outcome.ok(),
                        status,
                        error,
                        retryable,
                        exit: outcome.exit,
                        files: outcome.files_transferred(),
                        truncated: outcome.truncated,
                        destination: "/tmp/x".to_owned(),
                    }
                })
                .collect(),
        });
        assert_matches("copy", &serde_json::to_value(&transfers).unwrap());
    }
}
