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
use serde_json::{Value, json};
use spacedeck::audit::{AuditEntry, Face};
use spacedeck::contract::Summary;
use spacedeck::job::JobId;

use crate::answers;
#[cfg(test)]
use crate::operations::{cancel_answer, cancel_stopped, sync_counts, transfer_verdict};
use crate::state::{FaceError, Spacedeck};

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
    features.insert("coordinated_runs".to_owned(), Value::Bool(true));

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
        let data = error
            .data
            .or_else(|| Some(serde_json::json!({"code": error.code})));
        match error.kind {
            crate::state::FaceErrorKind::Refused => Self::invalid_params(error.message, data),
            crate::state::FaceErrorKind::Internal => Self::internal_error(error.message, data),
        }
    }
}

/// Compatibility paths for the shared request types.
pub use crate::requests::{
    ConfigCheckArgs, CopyArgs, DoctorArgs, FetchArgs, FreeSlotsArgs, GpusIdleArgs, HistoryArgs,
    HostsArgs, JobCancelArgs, JobLogsArgs, JobStatusArgs, LedgerArgs, LedgerBy, ListSessionsArgs,
    NoArgs, PeekBackend, PeekSessionArgs, PlansRevokeArgs, ReplayArgs, ResumeArgs, RunArgs,
    SubmitArgs, SyncArgs, SyncPlanArgs, WakeArgs,
};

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
        self.gpus_idle_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.doctor_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.ledger_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.free_slots_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.list_sessions_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.peek_session_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
    }

    /// Lifecycle state, placement, timing and `result_line` for jobs.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn job_status(
        &self,
        Parameters(args): Parameters<JobStatusArgs>,
    ) -> Result<Json<answers::JobStatus>, ErrorData> {
        self.job_status_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
            .map_err(|error| crate::operations::profile_lookup_error(&error))?;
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
        self.copy_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.fetch_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.wake_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
                        run_id: args.run_id.clone(),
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
        self.submit_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.config_check_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.history_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.plans_list_operation(NoArgs {})
            .await
            .map(Json)
            .map_err(ErrorData::from)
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
        self.plans_revoke_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
    }

    /// Re-adopt a coordinated run and place what is left. Optional `run_id`
    /// selects one exact submission when the manifest name has multiple runs;
    /// omission succeeds only for one catalog match. Legacy state is readable
    /// but cannot authorize placement. A partial gang restart remains refused
    /// because its original admission and peer world must remain fixed.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn resume(
        &self,
        Parameters(args): Parameters<ResumeArgs>,
    ) -> Result<Json<answers::Gated<answers::ResumeAnswer>>, ErrorData> {
        Box::pin(self.resume_operation(args))
            .await
            .map(Json)
            .map_err(ErrorData::from)
    }

    /// Stop a job, killing its whole process group.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn job_cancel(
        &self,
        Parameters(args): Parameters<JobCancelArgs>,
    ) -> Result<Json<answers::Gated<answers::Cancel>>, ErrorData> {
        self.job_cancel_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
    }

    /// Execute a named sync profile.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn sync(
        &self,
        Parameters(args): Parameters<SyncArgs>,
    ) -> Result<Json<answers::Gated<answers::Sync>>, ErrorData> {
        self.sync_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
    }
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

pub(crate) fn profile_lookup_error(error: &spacedeck::sync::SyncError) -> ErrorData {
    crate::operations::profile_lookup_error(error).into()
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

/// Every prompt this face advertises, without starting a server.
pub use crate::prompts::prompt_manifest;
/// The URI of the schema resource.
pub use crate::resources::SCHEMA_URI as SCHEMA_RESOURCE_URI;
/// Every resource this face advertises, without starting a server.
pub use crate::resources::resource_manifest;
/// Every resource template this face advertises.
pub use crate::resources::template_manifest;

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
                 typed_mutations before mutations; before submit, resume, or gang watch, it \
                 must also check coordinated_runs. That check is the negotiation; no request field or \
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
/// the wire names it, dotted where the capability has a shape beneath it,
/// such as `elicitation.form`. Recording a capability does not enable it.
/// `experimental` is not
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
    use std::collections::BTreeMap;
    use std::fmt::Write as _;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };

    use rmcp::handler::server::wrapper::Parameters;
    use serde_json::Value;
    use spacedeck::job::{JOB_META_V2_SCHEMA, JobId, JobMeta};
    use spacedeck::manifest::ManifestKind;
    use spacedeck::plan::PlanStore;
    use spacedeck::run::{RunId, RunRecord};
    use spacedeck::ssh::{SshConfigFile, SshTransport};
    use spacedeck::token::{
        SubmissionCandidateHost, SubmissionMember, SubmissionOptions, TokenAuthority, stable_job_id,
    };
    use spacedeck::transport::{BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError};
    use spacedeck::{Host, HostTransport, Inventory};

    use super::{
        client_record, declared_capabilities, safety_capability, tool_is_read_only, tool_manifest,
    };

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
    /// exercise the same rendered scripts as a target. Capability probes use
    /// one stable synthetic identity on every fresh probe, while operation
    /// results still come from the target transport.
    #[derive(Clone)]
    struct ResumeTransport {
        local: LocalTransport,
        local_host: Arc<HostTransport>,
        calls: Arc<Mutex<Vec<String>>>,
        uncertain_poll: Arc<AtomicBool>,
        synthetic_poll: Arc<AtomicBool>,
        synthetic_job_id: Arc<Mutex<String>>,
    }

    impl ResumeTransport {
        fn new(unreachable: &[&str]) -> Self {
            Self {
                local: unreachable
                    .iter()
                    .fold(LocalTransport::new(), |transport, host| {
                        transport.with_unreachable(*host)
                    }),
                local_host: Arc::new(HostTransport::from_ssh(SshTransport::new(
                    SshConfigFile::default(),
                    "spacedeck-fixture".to_owned(),
                ))),
                calls: Arc::new(Mutex::new(Vec::new())),
                uncertain_poll: Arc::new(AtomicBool::new(false)),
                synthetic_poll: Arc::new(AtomicBool::new(false)),
                synthetic_job_id: Arc::new(Mutex::new("sd-01JTESTTESTTESTTESTTESTTAB".to_owned())),
            }
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }

        fn clear_calls(&self) {
            self.calls.lock().unwrap().clear();
        }

        fn set_uncertain_poll(&self, uncertain: bool) {
            self.uncertain_poll.store(uncertain, Ordering::Release);
        }

        fn set_synthetic_poll(&self, synthetic: bool) {
            self.synthetic_poll.store(synthetic, Ordering::Release);
        }

        fn set_synthetic_job_id(&self, job_id: &JobId) {
            *self.synthetic_job_id.lock().unwrap() = job_id.as_str().to_owned();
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
            let local_host = Arc::clone(&self.local_host);
            let calls = Arc::clone(&self.calls);
            let uncertain_poll = Arc::clone(&self.uncertain_poll);
            let synthetic_poll = Arc::clone(&self.synthetic_poll);
            let synthetic_job_id = Arc::clone(&self.synthetic_job_id);
            Box::pin(async move {
                calls.lock().unwrap().push(host.name.clone());
                if local.unreachable.iter().any(|name| name == &host.name) {
                    return Err(TransportError::Unreachable {
                        host: host.name,
                        message: "synthetic unreachable host".to_owned(),
                    });
                }
                let is_capability_probe = command
                    == spacedeck::capability::bootstrap_wire_command(
                        spacedeck::capability::PROBE_SCRIPT,
                    );
                if !host.local && is_capability_probe {
                    return Ok(ExecOutcome {
                        exit: Some(0),
                        stdout: "uname=Linux x86_64\nhost=resume-test\nsh=yes\nsetsid=yes\n\
                                  setsid_wait=yes\nbase64=-d\nsha256=sha256sum\nproc=yes\nhas_python3=yes\n\
                                  machine_id=resume-test-machine\nboot_id=\nhome=/tmp\n"
                            .to_owned(),
                        stderr: String::new(),
                        truncated: false,
                    });
                }
                let mut outcome = if host.local {
                    local_host.exec(&host, &command, stdin.as_deref()).await?
                } else {
                    local.exec(&host, &command, stdin.as_deref()).await?
                };
                if synthetic_poll.load(Ordering::Acquire)
                    && (outcome.stdout.contains("poll_complete") || outcome.exit == Some(2))
                {
                    let liveness = if uncertain_poll.load(Ordering::Acquire) {
                        "liveness=unknown:process_group_liveness_unknown"
                    } else {
                        "liveness=ok"
                    };
                    let job_id = synthetic_job_id.lock().unwrap().clone();
                    let boot_id = outcome
                        .stdout
                        .lines()
                        .find_map(|line| line.strip_prefix("boot_id\t"))
                        .unwrap_or("resume-test-machine");
                    outcome.stdout = format!(
                        "boot_id\t{boot_id}\njob\t{job_id}\trunning\t\tyes,yes\t\tresume-matrix\t\tno\t\t{liveness}\tv2:{RESUME_RUN_ID}\npoll_complete\t1\n"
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

        fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
            if host.local {
                self.local_host.approval_identity(host)
            } else {
                self.local.approval_identity(host)
            }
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

    fn coordinated_resume_deck(
        base: &std::path::Path,
        transport: ResumeTransport,
        hosts: &[&str],
    ) -> super::Spacedeck {
        assert!(base.is_absolute(), "fixture state root must be absolute");
        create_private_test_dir(base);
        let authority_root = base.join("h1");
        create_private_test_dir(&authority_root);
        create_private_test_dir(&authority_root.join(local_machine_id()));
        let mut text = format!("[defaults]\nstate_root = {:?}\n\n", base.to_string_lossy());
        for host in hosts {
            if *host == "h1" {
                write!(
                    text,
                    "[hosts.h1]\nlocal = true\npeer_addr = \"127.0.0.1\"\nstate_root = {:?}\nslots = 2\n\n",
                    authority_root.to_string_lossy()
                )
                .unwrap();
            } else {
                write!(
                    text,
                    "[hosts.{host}]\naddr = \"{host}\"\npeer_addr = \"192.0.2.{}\"\nstate_root = {:?}\nslots = 2\n\n",
                    hosts.iter().position(|candidate| *candidate == *host).unwrap() + 1,
                    base.join(host).to_string_lossy()
                )
                .unwrap();
            }
        }
        let (mut config, inventory) = Inventory::from_toml(&text).unwrap();
        config.token_authority =
            Some(TokenAuthority::new("h1", local_machine_id(), "mcp-resume-tests").unwrap());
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

    const RESUME_RUN_ID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    async fn resume_candidate_identities(
        client: &spacedeck::jobs::JobClient<'_>,
        inventory: &[Host],
    ) -> Vec<SubmissionCandidateHost> {
        let mut candidates = Vec::with_capacity(inventory.len());
        for host in inventory {
            let (machine_id, state_root) = match client.context(host).await {
                Ok(context) => (
                    context
                        .capabilities
                        .machine_id
                        .as_deref()
                        .unwrap_or("resume-test-machine")
                        .to_owned(),
                    context.state_root.path().to_owned(),
                ),
                Err(_) => (
                    "resume-test-machine".to_owned(),
                    host.state_root
                        .as_deref()
                        .unwrap_or("/tmp/spacedeck-mcp-resume")
                        .to_owned()
                        + "/resume-test-machine",
                ),
            };
            let candidate = SubmissionCandidateHost::new(
                host.name.clone(),
                host.addr.clone(),
                machine_id,
                state_root,
            )
            .unwrap();
            let candidate = if host.local {
                let approval = client.transport().approval_identity(host).unwrap();
                assert_eq!(approval["backend"], "local");
                let uid = u32::try_from(approval["uid"].as_u64().unwrap()).unwrap();
                let hostname = approval["hostname"].as_str().unwrap().to_owned();
                candidate
                    .with_local_identity(spacedeck::inventory::LocalIdentity { uid, hostname })
                    .unwrap()
            } else {
                candidate
            };
            candidates.push(candidate);
        }
        candidates
    }

    async fn register_resume_run(
        deck: &super::Spacedeck,
        manifest_id: &str,
        kind: ManifestKind,
        snapshot: &str,
        members: Vec<SubmissionMember>,
        submitted: &[(&str, &str)],
    ) -> RunRecord {
        let authority = TokenAuthority::new("h1", local_machine_id(), "mcp-resume-tests").unwrap();
        let client = deck.job_client();
        let inventory = deck.inventory().hosts().to_vec();
        let pin = client
            .measure_run_authority_pin(Some(&authority), &inventory)
            .await
            .unwrap();
        let candidates = resume_candidate_identities(&client, &inventory).await;
        let (run_id, fingerprint, submission_identity, created_at_ms) =
            claim_resume_run_identity(&client, &authority, &inventory).await;
        let (run_members, admitted_members) =
            resume_run_members(kind, snapshot, members, submitted);
        let mut record = RunRecord::new(
            run_id.clone(),
            manifest_id,
            kind,
            fingerprint,
            created_at_ms,
            SubmissionOptions {
                allow_degraded: false,
                drain_to_completion: true,
                max_parallel: run_members.len().max(1),
                max_tenants: None,
                retention_days: 7,
                log_cap_bytes: 1024,
                env_passthrough: Vec::new(),
            },
            spacedeck::jobs::run::run_snapshot_digest(snapshot.as_bytes()),
            pin,
            candidates,
            run_members,
            Some(submission_identity),
        )
        .unwrap();
        client
            .create_run_with_authority(Some(&authority), &inventory, &record, snapshot.as_bytes())
            .await
            .unwrap();
        register_resume_run_permits(
            &client,
            &authority,
            &inventory,
            &mut record,
            &admitted_members,
            submitted,
        )
        .await;
        register_resume_submission_progress(
            &client,
            &authority,
            &inventory,
            &record,
            snapshot,
            &admitted_members,
        )
        .await;
        record
    }

    async fn claim_resume_run_identity(
        client: &spacedeck::jobs::JobClient<'_>,
        authority: &TokenAuthority,
        inventory: &[Host],
    ) -> (RunId, String, spacedeck::token::TokenIdentity, u64) {
        let run_id = RunId::parse(RESUME_RUN_ID).unwrap();
        let fingerprint = "b".repeat(64);
        let raw_token = format!("spacedeck-internal-run-{}", run_id.as_str());
        let identity = authority.token(&raw_token).unwrap();
        let owner = match client
            .claim_token_with_authority(
                authority,
                inventory,
                &raw_token,
                run_id.as_str(),
                &fingerprint,
            )
            .await
            .unwrap()
        {
            spacedeck::token::AuthorityClaim::Won(owner) => owner,
            claim => panic!("fresh isolated fixture must win its token claim: {claim:?}"),
        };
        let created_at_ms = owner
            .created_at_ms
            .expect("a new authority claim carries its creation timestamp");
        (run_id, fingerprint, identity, created_at_ms)
    }

    fn resume_run_members(
        kind: ManifestKind,
        snapshot: &str,
        members: Vec<SubmissionMember>,
        submitted: &[(&str, &str)],
    ) -> (Vec<SubmissionMember>, Vec<SubmissionMember>) {
        match kind {
            ManifestKind::Matrix => {
                let immutable = members
                    .iter()
                    .map(|member| SubmissionMember::new(member.id.clone(), member.ordinal))
                    .collect();
                let admitted = submitted
                    .iter()
                    .map(|(member_id, host)| {
                        let mut member = members
                            .iter()
                            .find(|member| member.id == *member_id)
                            .expect("submitted matrix member is in the immutable plan")
                            .clone();
                        member.host = Some((*host).to_owned());
                        member
                    })
                    .collect();
                (immutable, admitted)
            }
            ManifestKind::Gang => {
                let manifest = spacedeck::manifest::Manifest::from_toml(snapshot).unwrap();
                let plan = spacedeck::gang::GangPlan::from_manifest(&manifest).unwrap();
                let immutable = plan
                    .ranks
                    .iter()
                    .map(|rank| {
                        SubmissionMember::new(format!("gang-rank:{}", rank.rank), rank.rank)
                    })
                    .collect();
                (immutable, members)
            }
        }
    }

    async fn register_resume_run_permits(
        client: &spacedeck::jobs::JobClient<'_>,
        authority: &TokenAuthority,
        inventory: &[Host],
        record: &mut RunRecord,
        admitted_members: &[SubmissionMember],
        submitted: &[(&str, &str)],
    ) {
        for member in admitted_members {
            let host = member
                .host
                .as_deref()
                .expect("admitted fixture member has a host");
            let job_id = stable_job_id(record.run_id.as_str(), &member.id, record.created_at_ms);
            let expected = record.clone();
            let mut reserved = expected.clone();
            reserved
                .reserve_member(
                    &member.id,
                    job_id.as_str(),
                    host,
                    record.options.max_parallel,
                )
                .unwrap();
            persist_resume_run_transition(client, authority, inventory, &expected, &reserved).await;
            *record = reserved;
            if submitted
                .iter()
                .any(|(id, submitted_host)| *id == member.id && *submitted_host == host)
            {
                let expected = record.clone();
                let mut next = expected.clone();
                next.mark_submitted(&member.id, job_id.as_str()).unwrap();
                persist_resume_run_transition(client, authority, inventory, &expected, &next).await;
                *record = next;
            }
        }
    }

    async fn persist_resume_run_transition(
        client: &spacedeck::jobs::JobClient<'_>,
        authority: &TokenAuthority,
        inventory: &[Host],
        expected: &RunRecord,
        next: &RunRecord,
    ) {
        client
            .compare_exchange_run_with_authority(
                Some(authority),
                inventory,
                &expected.manifest_id,
                &expected.run_id,
                expected,
                next,
            )
            .await
            .unwrap();
    }

    async fn register_resume_submission_progress(
        client: &spacedeck::jobs::JobClient<'_>,
        authority: &TokenAuthority,
        inventory: &[Host],
        run: &RunRecord,
        snapshot: &str,
        admitted_members: &[SubmissionMember],
    ) {
        let identity = run.token_identity.as_ref().unwrap();
        let owner = spacedeck::token::TokenOwner::new_at(
            run.run_id.as_str(),
            Some(&run.fingerprint),
            Some(run.created_at_ms),
        )
        .unwrap();
        let candidate_hosts = run
            .candidates
            .iter()
            .map(|candidate| candidate.name.clone())
            .collect::<Vec<_>>();
        let mut progress = spacedeck::token::SubmissionRecord::new_with_candidates_and_identities(
            run.run_id.as_str(),
            run.manifest_id.clone(),
            run.kind,
            run.fingerprint.clone(),
            run.created_at_ms,
            run.options.clone(),
            candidate_hosts.clone(),
            run.candidates.clone(),
            run.members.clone(),
        )
        .unwrap();
        progress.mark_hook_running().unwrap();
        progress.mark_hook_completed().unwrap();
        match run.kind {
            ManifestKind::Matrix => {
                for permit in &run.permits {
                    progress
                        .mark_member_admitted(&permit.member_id, &permit.host, &candidate_hosts)
                        .unwrap();
                    if permit.state == spacedeck::run::RunPermitState::Submitted {
                        progress.mark_member_launched(&permit.member_id).unwrap();
                    }
                }
            }
            ManifestKind::Gang => {
                let admission =
                    resume_gang_submission_admission(snapshot, admitted_members, inventory);
                progress.mark_launch_ready(admission).unwrap();
                for permit in &run.permits {
                    if permit.state == spacedeck::run::RunPermitState::Submitted {
                        progress.mark_member_launched(&permit.member_id).unwrap();
                    }
                }
            }
        }
        client
            .store_submission_record_with_identity(
                authority, inventory, identity, &owner, &progress,
            )
            .await
            .unwrap();
    }

    fn matrix_members(hosts: &[Option<&str>]) -> Vec<SubmissionMember> {
        hosts
            .iter()
            .enumerate()
            .map(|(ordinal, host)| SubmissionMember {
                id: format!("matrix:{ordinal}"),
                ordinal: u32::try_from(ordinal).unwrap(),
                host: host.map(str::to_owned),
                local_rank: 0,
                slots: 1,
            })
            .collect()
    }

    fn local_machine_id() -> String {
        for path in ["/etc/machine-id", "/var/lib/dbus/machine-id"] {
            if let Ok(value) = std::fs::read_to_string(path) {
                let value = value.trim();
                if !value.is_empty() {
                    return value.to_owned();
                }
            }
        }
        HostTransport::from_ssh(SshTransport::new(
            SshConfigFile::default(),
            "spacedeck-fixture".to_owned(),
        ))
        .local_identity()
        .expect("local target identity")
        .hostname
    }

    fn create_private_test_dir(path: &std::path::Path) {
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            builder.mode(0o700);
        }
        builder.create(path).unwrap_or_else(|error| {
            panic!(
                "exclusively create private fixture directory {}: {error}",
                path.display()
            )
        });
    }

    fn resume_root(base: &std::path::Path, host: &str) -> std::path::PathBuf {
        let local_root = base.join(host).join(local_machine_id());
        if host == "h1" && local_root.is_dir() {
            local_root
        } else {
            base.join(host).join("resume-test-machine")
        }
    }

    fn resume_gang_submission_admission(
        snapshot: &str,
        members: &[SubmissionMember],
        inventory: &[Host],
    ) -> spacedeck::token::SubmissionAdmission {
        let manifest = spacedeck::manifest::Manifest::from_toml(snapshot).unwrap();
        let plan = spacedeck::gang::GangPlan::from_manifest(&manifest).unwrap();
        let mut assignments = members
            .iter()
            .map(|member| {
                let host = member.host.clone().unwrap();
                spacedeck::gang::Assignment {
                    rank: member.ordinal,
                    host,
                    local_rank: member.local_rank,
                    slots: member.slots,
                }
            })
            .collect::<Vec<_>>();
        assignments.sort_by_key(|assignment| assignment.rank);
        let addresses = assignments
            .iter()
            .map(|assignment| {
                let host = inventory
                    .iter()
                    .find(|host| host.name == assignment.host)
                    .expect("admitted member host is in fixture inventory");
                (
                    assignment.rank,
                    spacedeck::gang::peer_address(host).expect("fixture peer address"),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let coord_addr = addresses.get(&0).unwrap().clone();
        let peers = assignments
            .iter()
            .map(|assignment| format!("{}:{}", addresses[&assignment.rank], plan.coord_port))
            .collect::<Vec<_>>();
        let mut material = format!(
            "{}\0{}\0{}\0",
            assignments.len(),
            coord_addr,
            plan.coord_port
        );
        for assignment in &assignments {
            let _ = write!(
                material,
                "{}\0{}\0{}\0{}\0",
                assignment.rank, assignment.host, assignment.local_rank, assignment.slots
            );
        }
        for peer in &peers {
            material.push_str(peer);
            material.push('\0');
        }
        let fingerprint = spacedeck::token::fingerprint(material.as_bytes());
        let hosts = assignments
            .iter()
            .map(|assignment| assignment.host.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let token_members = assignments
            .iter()
            .map(|assignment| {
                SubmissionMember::on_host(
                    format!("gang-rank:{}", assignment.rank),
                    assignment.rank,
                    assignment.host.clone(),
                )
                .with_admission_facts(assignment.local_rank, assignment.slots)
            })
            .collect();
        let mut admission =
            spacedeck::token::SubmissionAdmission::new(hosts, token_members, fingerprint).unwrap();
        admission.world_size = u32::try_from(assignments.len()).unwrap();
        admission.coord_addr = coord_addr;
        admission.coord_port = plan.coord_port;
        admission.peers = peers;
        admission
    }

    fn write_manifest(base: &std::path::Path, host: &str) {
        let path = resume_root(base, host).join("manifests/resume-gang/manifest.toml");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, GANG_MANIFEST).unwrap();
    }

    #[derive(Clone, Copy)]
    struct CoordinatedRankFixture<'a> {
        rank: u32,
        host: &'a str,
        manifest_id: &'a str,
        gang_id: &'a str,
        world_size: u32,
    }

    fn write_coordinated_rank_for(
        base: &std::path::Path,
        state_host: &str,
        fixture: CoordinatedRankFixture<'_>,
        run: &RunRecord,
    ) -> JobId {
        let CoordinatedRankFixture {
            rank,
            host,
            manifest_id,
            gang_id,
            world_size,
        } = fixture;
        let member_id = format!("gang-rank:{rank}");
        let id = stable_job_id(run.run_id.as_str(), &member_id, run.created_at_ms);
        let path = resume_root(base, state_host).join(format!("jobs/{id}"));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("status"), "exited:0\n").unwrap();
        let meta = JobMeta {
            run_id: Some(run.run_id.clone()),
            schema: JOB_META_V2_SCHEMA.to_owned(),
            job_id: id.clone(),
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
        id
    }

    fn write_coordinated_matrix_job(
        base: &std::path::Path,
        state_host: &str,
        seed: &str,
        member_ordinal: u32,
        run: &RunRecord,
    ) -> JobId {
        let member_id = format!("matrix:{member_ordinal}");
        let id = stable_job_id(run.run_id.as_str(), &member_id, run.created_at_ms);
        let path = resume_root(base, state_host).join(format!("jobs/{id}"));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("status"), "running\n").unwrap();
        let meta = JobMeta {
            run_id: Some(run.run_id.clone()),
            schema: JOB_META_V2_SCHEMA.to_owned(),
            job_id: id.clone(),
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
        id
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
    fn safety_handshake_advertises_coordinated_run_support() {
        assert_eq!(
            safety_capability()["features"]["coordinated_runs"],
            Value::Bool(true)
        );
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
        // `sampling` absent because it was not offered. Capability recording
        // does not enable elicitation in the plan gate.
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
        let run_id = "a".repeat(64);
        let selected = serde_json::from_value::<super::ResumeArgs>(serde_json::json!({
            "manifest_id": "manifest",
            "run_id": run_id
        }))
        .expect("resume publishes its optional run selector");
        assert_eq!(selected.run_id.as_deref(), Some(run_id.as_str()));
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
        let deck = coordinated_resume_deck(&base, transport, &["h1"]);
        write_manifest(&base, "h1");
        let members = (0..2)
            .map(|rank| SubmissionMember {
                id: format!("gang-rank:{rank}"),
                ordinal: rank,
                host: Some("h1".to_owned()),
                local_rank: rank,
                slots: 1,
            })
            .collect();
        let run_id = register_resume_run(
            &deck,
            "resume-gang",
            ManifestKind::Gang,
            GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1")],
        )
        .await;
        let rank_id = write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        observed.clear_calls();

        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        assert!(
            deck.plans()
                .pending(spacedeck::plan::now_secs())
                .unwrap()
                .is_empty()
        );
        assert!(observed.calls().iter().all(|host| host == "h1"), "{error}");
        assert!(
            !resume_root(&base, "h1")
                .join(format!(
                    "jobs/{}",
                    stable_job_id(run_id.run_id.as_str(), "gang-rank:1", run_id.created_at_ms)
                ))
                .exists()
        );
        assert!(
            resume_root(&base, "h1")
                .join(format!("jobs/{rank_id}"))
                .exists()
        );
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
        let deck = coordinated_resume_deck(&base, transport, &["h1", "down"]);
        write_manifest(&base, "h1");
        let members = (0..2)
            .map(|rank| SubmissionMember {
                id: format!("gang-rank:{rank}"),
                ordinal: rank,
                host: Some("h1".to_owned()),
                local_rank: rank,
                slots: 1,
            })
            .collect();
        let run_id = register_resume_run(
            &deck,
            "resume-gang",
            ManifestKind::Gang,
            GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
        )
        .await;
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 1,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        observed.clear_calls();

        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        assert!(
            deck.plans()
                .pending(spacedeck::plan::now_secs())
                .unwrap()
                .is_empty()
        );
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
        let deck = coordinated_resume_deck(&base, transport, &["h1", "h2"]);
        write_manifest(&base, "h1");
        write_manifest(&base, "h2");
        let members = (0..2)
            .map(|rank| SubmissionMember {
                id: format!("gang-rank:{rank}"),
                ordinal: rank,
                host: Some("h1".to_owned()),
                local_rank: rank,
                slots: 1,
            })
            .collect();
        let run_id = register_resume_run(
            &deck,
            "resume-gang",
            ManifestKind::Gang,
            GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
        )
        .await;
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 1,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        observed.clear_calls();

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        assert_eq!(preview.run_id, run_id.run_id.as_str());
        assert_eq!(preview.total, 2);
        assert_eq!(preview.already_placed, 2);
        assert_eq!(preview.remaining, 0);
        assert_eq!(preview.placed_now, 0);
        assert!(
            deck.plans()
                .pending(spacedeck::plan::now_secs())
                .unwrap()
                .is_empty()
        );
        assert!(
            observed
                .calls()
                .iter()
                .all(|host| host == "h1" || host == "h2")
        );
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn elastic_admitted_gang_is_complete_below_requested_workers() {
        let base = scratch("resume-gang-elastic");
        let transport = ResumeTransport::new(&[]);
        let observed = transport.clone();
        let deck = coordinated_resume_deck(&base, transport, &["h1"]);
        write_named_manifest(&base, "h1", "resume-elastic", ELASTIC_GANG_MANIFEST);
        let members = (0..2)
            .map(|rank| SubmissionMember {
                id: format!("gang-rank:{rank}"),
                ordinal: rank,
                host: Some("h1".to_owned()),
                local_rank: rank,
                slots: 1,
            })
            .collect();
        let run_id = register_resume_run(
            &deck,
            "resume-elastic",
            ManifestKind::Gang,
            ELASTIC_GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
        )
        .await;
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-elastic",
                gang_id: "resume-elastic",
                world_size: 2,
            },
            &run_id,
        );
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 1,
                host: "h1",
                manifest_id: "resume-elastic",
                gang_id: "resume-elastic",
                world_size: 2,
            },
            &run_id,
        );
        observed.clear_calls();

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        assert_eq!(preview.run_id, run_id.run_id.as_str());
        assert_eq!(preview.already_placed, 2);
        assert_eq!(preview.remaining, 0);
        assert!(observed.calls().iter().all(|host| host == "h1"));
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn partial_elastic_gang_counts_only_admitted_missing_ranks() {
        let base = scratch("resume-gang-elastic-partial");
        let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_named_manifest(&base, "h1", "resume-elastic", ELASTIC_GANG_MANIFEST);
        let members = (0..2)
            .map(|rank| SubmissionMember {
                id: format!("gang-rank:{rank}"),
                ordinal: rank,
                host: Some("h1".to_owned()),
                local_rank: rank,
                slots: 1,
            })
            .collect();
        let run_id = register_resume_run(
            &deck,
            "resume-elastic",
            ManifestKind::Gang,
            ELASTIC_GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1")],
        )
        .await;
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-elastic",
                gang_id: "resume-elastic",
                world_size: 2,
            },
            &run_id,
        );

        let result = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        let deck = coordinated_resume_deck(&base, transport, &["h1", "down"]);
        write_named_manifest(&base, "h1", "resume-elastic", ELASTIC_GANG_MANIFEST);
        let members = (0..2)
            .map(|rank| SubmissionMember {
                id: format!("gang-rank:{rank}"),
                ordinal: rank,
                host: Some("h1".to_owned()),
                local_rank: rank,
                slots: 1,
            })
            .collect();
        let run_id = register_resume_run(
            &deck,
            "resume-elastic",
            ManifestKind::Gang,
            ELASTIC_GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
        )
        .await;
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-elastic",
                gang_id: "resume-elastic",
                world_size: 2,
            },
            &run_id,
        );
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 1,
                host: "h1",
                manifest_id: "resume-elastic",
                gang_id: "resume-elastic",
                world_size: 2,
            },
            &run_id,
        );
        observed.clear_calls();

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_named_manifest(
            &base,
            "h1",
            "resume-historical",
            HISTORICAL_RANK_ON_MANIFEST,
        );
        let members = (0..2)
            .map(|rank| SubmissionMember {
                id: format!("gang-rank:{rank}"),
                ordinal: rank,
                host: Some("h1".to_owned()),
                local_rank: rank,
                slots: 1,
            })
            .collect();
        let run_id = register_resume_run(
            &deck,
            "resume-historical",
            ManifestKind::Gang,
            HISTORICAL_RANK_ON_MANIFEST,
            members,
            &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
        )
        .await;
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-historical",
                gang_id: "resume-historical",
                world_size: 2,
            },
            &run_id,
        );
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 1,
                host: "h1",
                manifest_id: "resume-historical",
                gang_id: "resume-historical",
                world_size: 2,
            },
            &run_id,
        );

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
    async fn conflicting_rank_metadata_refuses_coordinated_gang_resume() {
        let base = scratch("resume-gang-corrupt-rank");
        let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_manifest(&base, "h1");
        let members = (0..2)
            .map(|rank| SubmissionMember {
                id: format!("gang-rank:{rank}"),
                ordinal: rank,
                host: Some("h1".to_owned()),
                local_rank: rank,
                slots: 1,
            })
            .collect();
        let run_id = register_resume_run(
            &deck,
            "resume-gang",
            ManifestKind::Gang,
            GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
        )
        .await;
        let rank0 = write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 1,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );

        let path = resume_root(&base, "h1").join(format!("jobs/{rank0}/meta.json"));
        let mut meta: JobMeta = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        meta.axes.insert("rank".to_owned(), "1".to_owned());
        std::fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();

        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        let deck = coordinated_resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
        write_named_manifest(&base, "h1", "resume-matrix", MATRIX_MANIFEST);
        let run_id = register_resume_run(
            &deck,
            "resume-matrix",
            ManifestKind::Matrix,
            MATRIX_MANIFEST,
            matrix_members(&[None, None]),
            &[],
        )
        .await;
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
                manifest_id: "resume-matrix".to_owned(),
                hosts: Some("@all".to_owned()),
                plan: None,
                plan_token: None,
            }))
            .await
        else {
            panic!("a resume that could not read every host must refuse");
        };
        assert_eq!(error.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
        let data = error.data.as_ref().expect("structured error data");
        assert_eq!(data["code"], "unreachable", "{data}");
        assert_eq!(data["host"], "down", "{data}");
        assert!(data.get("hosts").is_none(), "{data}");
        assert_eq!(data["retryable"], true, "{data}");
        assert!(
            deck.plans()
                .pending(spacedeck::plan::now_secs())
                .unwrap()
                .is_empty()
        );
        let _ = std::fs::remove_dir_all(base);
    }

    /// Explicit narrowing may exclude an unreachable immutable run
    /// candidate, but identity preflight refuses when that candidate remains
    /// selected or when no narrowing was supplied. The excluded host is named
    /// in the plan because its retained jobs were not read.
    #[tokio::test]
    async fn matrix_resume_narrowed_past_a_dead_host_proceeds() {
        let base = scratch("resume-matrix-narrowed");
        let deck = coordinated_resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
        write_named_manifest(&base, "h1", "resume-matrix", MATRIX_MANIFEST);
        let run_id = register_resume_run(
            &deck,
            "resume-matrix",
            ManifestKind::Matrix,
            MATRIX_MANIFEST,
            matrix_members(&[None, None]),
            &[],
        )
        .await;

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        assert_eq!(plan.run_id.as_deref(), Some(run_id.run_id.as_str()));
        // Left out by choice, and named rather than silently skipped.
        assert!(
            plan.summary
                .contains("did not answer and were not read (down)"),
            "{}",
            plan.summary
        );

        // Keeping the dead candidate in the narrowing refuses at identity preflight.
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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

        // Without narrowing, identity preflight returns the direct transport
        // failure rather than the aggregate retained-job read error.
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
                manifest_id: "resume-matrix".to_owned(),
                hosts: None,
                plan: Some(true),
                plan_token: None,
            }))
            .await
        else {
            panic!("an unnarrowed resume with a dead host must refuse");
        };
        assert_eq!(error.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
        let data = error.data.as_ref().expect("structured error data");
        assert_eq!(data["code"], "unreachable", "{data}");
        assert_eq!(data["host"], "down", "{data}");
        assert!(data.get("hosts").is_none(), "{data}");
        assert_eq!(data["retryable"], true, "{data}");
        assert!(
            error.message.contains("synthetic unreachable host"),
            "{error}"
        );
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
        let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1", "h2", "h3"]);
        // Stored everywhere, so each narrowed search finds it: without a token
        // authority the search follows `hosts`.
        for host in ["h1", "h2", "h3"] {
            write_named_manifest(&base, host, "resume-matrix", CONFINED_MANIFEST);
        }
        let run_id = register_resume_run(
            &deck,
            "resume-matrix",
            ManifestKind::Matrix,
            CONFINED_MANIFEST,
            matrix_members(&[None, None]),
            &[],
        )
        .await;
        let plan_hosts = |answer: crate::answers::Gated<crate::answers::ResumeAnswer>| {
            let crate::answers::Gated::Plan(plan) = answer else {
                panic!("a plan-only resume answers with a plan");
            };
            plan.hosts
        };

        let unnarrowed = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
                run_id: Some(run_id.run_id.to_string()),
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
                run_id: Some(run_id.run_id.to_string()),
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
        let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1", "h2", "h3"]);
        for host in ["h1", "h2", "h3"] {
            write_named_manifest(&base, host, "resume-matrix", CONFINED_MANIFEST);
        }
        let run_id = register_resume_run(
            &deck,
            "resume-matrix",
            ManifestKind::Matrix,
            CONFINED_MANIFEST,
            matrix_members(&[None, None]),
            &[],
        )
        .await;
        let args = |plan: Option<bool>, plan_token: Option<String>| super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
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
        assert_eq!(plan.run_id.as_deref(), Some(run_id.run_id.as_str()));

        let answer = deck
            .resume(Parameters(args(None, Some(plan.plan_token))))
            .await
            .unwrap_or_else(|error| panic!("the same arguments must confirm: {error}"));
        let crate::answers::Gated::Done(crate::answers::ResumeAnswer::Placed(placed)) = answer.0
        else {
            panic!("a confirmed resume places");
        };
        assert_eq!(placed.remaining, 2);
        assert_eq!(placed.run_id, run_id.run_id.as_str());
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn matrix_resume_plan_surfaces_liveness_without_binding_it() {
        let base = ScratchRoot::new("resume-matrix-liveness-plan");
        let transport = ResumeTransport::new(&[]);
        let observed = transport.clone();
        let deck = coordinated_resume_deck(&base, transport, &["h1"]);
        write_named_manifest(&base, "h1", "resume-matrix", MATRIX_MANIFEST);
        let run_id = register_resume_run(
            &deck,
            "resume-matrix",
            ManifestKind::Matrix,
            MATRIX_MANIFEST,
            matrix_members(&[Some("h1"), None]),
            &[("matrix:0", "h1")],
        )
        .await;
        let job_id = write_coordinated_matrix_job(&base, "h1", "1", 0, &run_id);
        observed.set_synthetic_job_id(&job_id);
        observed.set_synthetic_poll(true);
        observed.set_uncertain_poll(true);

        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        assert_eq!(plan.run_id.as_deref(), Some(run_id.run_id.as_str()));
        assert_eq!(plan.liveness_errors[0].host, "h1");
        assert_eq!(plan.liveness_errors[0].job_id, job_id);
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
                .contains(&format!("{job_id} on h1: process_group_liveness_unknown")),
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
                run_id: Some(run_id.run_id.to_string()),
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
        assert_eq!(placed.run_id, run_id.run_id.as_str());
    }

    /// A finished job whose own `on` names a host no longer in the
    /// inventory does not fail a resume plan. Core reads past it; the MCP
    /// approval pool resolved every planned job's `on` strictly, so the plan
    /// failed with a host-set error although nothing needed that host.
    #[tokio::test]
    async fn matrix_resume_plan_survives_a_finished_job_whose_on_names_a_removed_host() {
        let base = scratch("resume-matrix-removed-on");
        let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        let snapshot = "[manifest]\nname = \"resume-matrix\"\non = \"h1\"\n\n[matrix]\nseed = [\"1\"]\n\n\
             [job]\ncommand = [\"true\"]\non = \"gone\"\nslots_per_job = 1\n";
        write_named_manifest(&base, "h1", "resume-matrix", snapshot);
        let run_id = register_resume_run(
            &deck,
            "resume-matrix",
            ManifestKind::Matrix,
            snapshot,
            matrix_members(&[Some("h1")]),
            &[("matrix:0", "h1")],
        )
        .await;
        let id = stable_job_id(run_id.run_id.as_str(), "matrix:0", run_id.created_at_ms);
        let path = resume_root(&base, "h1").join(format!("jobs/{id}"));
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("status"), "exited:0\n").unwrap();
        std::fs::write(path.join("manifest"), "resume-matrix\n").unwrap();
        let meta = JobMeta {
            run_id: Some(run_id.run_id.clone()),
            schema: JOB_META_V2_SCHEMA.to_owned(),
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
                run_id: Some(run_id.run_id.to_string()),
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
        let deck = coordinated_resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
        let members = (0..2)
            .map(|rank| SubmissionMember {
                id: format!("gang-rank:{rank}"),
                ordinal: rank,
                host: Some("down".to_owned()),
                local_rank: rank,
                slots: 1,
            })
            .collect();
        let run_id = register_resume_run(
            &deck,
            "resume-gang",
            ManifestKind::Gang,
            GANG_MANIFEST,
            members,
            &[("gang-rank:0", "down"), ("gang-rank:1", "down")],
        )
        .await;
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        let deck = coordinated_resume_deck(
            &base,
            ResumeTransport::new(&["down1", "down2"]),
            &["h1", "down1", "down2"],
        );
        write_manifest(&base, "h1");
        let members = vec![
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
                host: Some("down1".to_owned()),
                local_rank: 0,
                slots: 1,
            },
        ];
        let run_id = register_resume_run(
            &deck,
            "resume-gang",
            ManifestKind::Gang,
            GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1"), ("gang-rank:1", "down1")],
        )
        .await;
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        for hosts in [None, Some("@all".to_owned())] {
            let Err(error) = deck
                .resume(Parameters(super::ResumeArgs {
                    run_id: Some(run_id.run_id.to_string()),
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
        let deck = coordinated_resume_deck(
            &base,
            ResumeTransport::new(&["down2", "down1"]),
            &["h1", "down2", "down1"],
        );
        write_manifest(&base, "h1");
        let members = vec![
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
                host: Some("down1".to_owned()),
                local_rank: 0,
                slots: 1,
            },
        ];
        let run_id = register_resume_run(
            &deck,
            "resume-gang",
            ManifestKind::Gang,
            GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1"), ("gang-rank:1", "down1")],
        )
        .await;
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        let deck = coordinated_resume_deck(
            &base,
            ResumeTransport::new(&["down"]),
            &["h1", "h2", "down"],
        );
        write_manifest(&base, "h1");
        let members = vec![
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
                host: Some("h2".to_owned()),
                local_rank: 0,
                slots: 1,
            },
        ];
        let run_id = register_resume_run(
            &deck,
            "resume-gang",
            ManifestKind::Gang,
            GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1"), ("gang-rank:1", "h2")],
        )
        .await;
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        write_coordinated_rank_for(
            &base,
            "h2",
            CoordinatedRankFixture {
                rank: 1,
                host: "h2",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        let answer = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        write_manifest(&base, "h1");
        let members = (0..2)
            .map(|rank| SubmissionMember {
                id: format!("gang-rank:{rank}"),
                ordinal: rank,
                host: Some("h1".to_owned()),
                local_rank: rank,
                slots: 1,
            })
            .collect();
        let run_id = register_resume_run(
            &deck,
            "resume-gang",
            ManifestKind::Gang,
            GANG_MANIFEST,
            members,
            &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
        )
        .await;
        let id = write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 0,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        write_coordinated_rank_for(
            &base,
            "h1",
            CoordinatedRankFixture {
                rank: 1,
                host: "h1",
                manifest_id: "resume-gang",
                gang_id: "resume-gang",
                world_size: 2,
            },
            &run_id,
        );
        let dir = resume_root(&base, "h1").join(format!("jobs/{id}"));
        std::fs::write(dir.join("meta.json"), "{ not json").unwrap();
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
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
        assert_eq!(data["records"][0]["job_id"], id.as_str(), "{data}");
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
            run_id: None,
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
    use spacedeck::Inventory;
    use spacedeck::audit::AuditLog;
    use spacedeck::plan::PlanStore;
    use spacedeck::transport::LocalTransport;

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
