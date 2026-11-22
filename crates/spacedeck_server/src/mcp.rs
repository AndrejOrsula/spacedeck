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
    ResourceContents, ServerCapabilities, ServerConfig, SubscribeRequestParams, SubscriptionFilter,
    UnsubscribeRequestParams,
};
use rmcp::{ErrorData, ServerHandler};
use serde_json::{Value, json};
use spacedeck::audit::{AuditEntry, Face};
use spacedeck::contract::Summary;
use spacedeck::job::JobId;

use crate::answers;
#[cfg(test)]
use crate::operations::cancel_answer;
#[cfg(test)]
use crate::operations::cancel_stopped;
#[cfg(test)]
use crate::operations::sync_counts;
#[cfg(test)]
use crate::operations::transfer_verdict;
use crate::state::{FaceError, Spacedeck};

const SAFETY_CAPABILITY: &str = "spacedeck/safety";

/// The machine-readable safety contract carried by the MCP initialize result.
///
/// Keep this object byte-for-byte equivalent in meaning to the REST
/// `/api/v1/capabilities` answer. Instructions are useful to a human, but an
/// agent must be able to reject an old server from the handshake alone.
fn safety_capability() -> JsonObject {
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
            FaceErrorKind::Refused => Self::invalid_params(error.message, data),
            FaceErrorKind::Internal => Self::internal_error(error.message, data),
        }
    }
}

/// Compatibility paths for the shared request types.
pub use crate::requests::ConfigCheckArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::CopyArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::DoctorArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::FetchArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::FreeSlotsArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::GpusIdleArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::HistoryArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::HostsArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::JobCancelArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::JobLogsArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::JobStatusArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::LedgerArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::LedgerBy;
/// Compatibility paths for the shared request types.
pub use crate::requests::ListSessionsArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::NoArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::PeekBackend;
/// Compatibility paths for the shared request types.
pub use crate::requests::PeekSessionArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::PlansRevokeArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::ReplayArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::ResumeArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::RunArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::SubmitArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::SyncArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::SyncPlanArgs;
/// Compatibility paths for the shared request types.
pub use crate::requests::WakeArgs;

#[rmcp::tool_router]
impl Spacedeck {
    /// Query one exact host's target-owned workflow capability and lease.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn workflow_query(
        &self,
        Parameters(args): Parameters<QueryArgs>,
    ) -> Result<Json<QueryAnswer>, ErrorData> {
        workflow::query(self, args).await
    }

    /// Acquire, renew, fence or release one target-owned workflow lease.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn workflow_control(
        &self,
        Parameters(args): Parameters<ControlArgs>,
    ) -> Result<Json<answers::Gated<ControlAnswer>>, ErrorData> {
        workflow::control(self, args).await
    }

    /// Launch one zero-slot detached job under a target-owned workflow guard.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn workflow_submit(
        &self,
        Parameters(args): Parameters<workflow::SubmitArgs>,
    ) -> Result<Json<answers::Gated<SubmitAnswer>>, ErrorData> {
        workflow::submit(self, args).await
    }

    /// Push one prepared source through a configured, non-deleting workflow
    /// sync profile and a guarded rsync server.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn workflow_copy(
        &self,
        Parameters(args): Parameters<workflow::CopyArgs>,
    ) -> Result<Json<answers::Gated<CopyAnswer>>, ErrorData> {
        workflow::copy(self, args).await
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
        let samples = ops::fleet_samples(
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
        let reports = ops::ping_all(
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
            .min(jobs::LOG_FOLLOW_CHUNK_BYTES);

        // The search is the core's, fanned out there and keeping the hosts'
        // order so the same host answers as before. Serially, an agent tailing
        // a log paid every switched-off machine's `connect_timeout` per poll.
        let bounds = ReadBounds::of(self.config());
        let found = match ops::lookup_job(&client, &hosts, &id, bounds).await {
            spacedeck::ops::JobLookup::Found { location, .. } => Some(location),
            spacedeck::ops::JobLookup::NotFound { .. } => None,
            spacedeck::ops::JobLookup::Unavailable { evidence } => {
                let error = evidence.unavailable_error(id.as_str());
                return Err(ErrorData::internal_error(
                    error.message,
                    Some(serde_json::json!({
                        "code": contract::ErrorCode::Unreachable,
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
            // Under the lookup's deadline: answering the poll does not
            // mean the host will finish this read.
            let read = client.log(host, &id, args.stderr.unwrap_or(false), offset, max_bytes);
            let slice = transport::within(&host.name, bounds.deadline, read)
                .await
                // Typed, like the lookup above: a read that timed out keeps
                // its host and retryability instead of a bare internal error.
                .map_err(|e| ErrorData::from(state::coordinated_job_client_error(e)))?;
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
            contract::ErrorCode::NotFound,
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
        let profile = sync::lookup(&self.config().sync, &args.profile)
            .map_err(|error| operations::profile_lookup_error(&error))?;
        let expression = profile
            .host_set(&args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let (_expression, hosts) = self.sync_hosts(&expression, args.hosts.as_deref())?;
        let planned = dry_run_transfers(profile, &args.profile, &hosts)?;
        // `execute_all` decides for itself whether these can overlap: a pull
        // whose `into` has no `{host}` writes every machine into one directory,
        // and running those at once would interleave them.
        let outcomes =
            sync::execute_all(&planned, &[], self.config().defaults.max_concurrent.max(1))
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
        let (script, recorded) = state::run_script(
            &args.command,
            args.script.as_deref(),
            args.cwd.as_ref(),
            &args.env,
        )?;
        let RunTargets {
            hosts,
            reserved,
            pick,
            placement,
        } = self.run_targets(&args.hosts, args.pick_keys()).await?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let options = self.run_options(args.max_concurrent, args.timeout_secs);
        let identities = hosts
            .iter()
            .map(|host| Transport::approval_identity(self.transport(), host))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        let approval = spacedeck::plan::RunApproval::new(
            &script,
            &options,
            &self.config().limits,
            &identities,
        )
        .with_pick(pick.as_ref());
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
            return Ok(Json(answers::Gated::Plan(plan.placed(placement.as_ref()))));
        }
        let results = exec::run(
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
            .picked(placement.is_some())
            .summary(summary_counts),
        );
        // Folded, so ten identical Queue answers cost one string rather than
        // ten copies of it.
        let folds = contract::fold_results(&results);
        Ok(Json(answers::Gated::Done(answers::Run {
            schema: answers::schema(),
            ok: summary_counts.failed == 0 && summary_counts.unreachable == 0,
            folded: operations::folded(&results, folds),
            summary: summary_counts,
            reserved: answers::SkippedHost::all(&reserved),
            placement: placement.as_ref().and_then(answers::Placement::of),
        })))
    }

    /// Start an owned, bounded sync or gang watch.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn watch_start(
        &self,
        Parameters(args): Parameters<WatchStartRequest>,
    ) -> Result<Json<WatchStartAnswer>, ErrorData> {
        watch::start(self, args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
    }

    /// Renew an attached watch lease.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = false))]
    pub(crate) async fn watch_heartbeat(
        &self,
        Parameters(args): Parameters<WatchControlRequest>,
    ) -> Result<Json<WatchStatus>, ErrorData> {
        self.watch_registry()
            .heartbeat(&args.operation_id, &args.control_id)
            .map(Json)
            .map_err(watch::registry_error)
            .map_err(ErrorData::from)
    }

    /// Read an owned watch's lifecycle and bounded event history.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn watch_status(
        &self,
        Parameters(args): Parameters<WatchStatusRequest>,
    ) -> Result<Json<WatchStatus>, ErrorData> {
        self.watch_registry()
            .status(&args.operation_id, &args.control_id, args.after)
            .map(Json)
            .map_err(watch::registry_error)
            .map_err(ErrorData::from)
    }

    /// Stop an owned watch, detaching gang supervision when applicable.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn watch_stop(
        &self,
        Parameters(args): Parameters<WatchControlRequest>,
    ) -> Result<Json<WatchStatus>, ErrorData> {
        self.watch_registry()
            .stop(&args.operation_id, &args.control_id)
            .map(Json)
            .map_err(watch::registry_error)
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
    /// local send is attempted whenever the wake goes ahead; `via` names peers
    /// to send it from as well, for a fleet this machine has no broadcast
    /// route to. Each relay is checked first, within the connect timeout, and
    /// the first unusable one refuses the wake with nothing sent.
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
        self.replay_operation(args)
            .await
            .map(Json)
            .map_err(ErrorData::from)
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

    /// Re-adopt a coordinated run and place what is left. An explicit
    /// `run_id` selects exactly that run; it is required only when the
    /// manifest name matches more than one, since omission succeeds only for
    /// one catalog match. Legacy state is readable but cannot authorize
    /// placement. A partial gang restart remains refused because its original
    /// admission and peer world must remain fixed.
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

/// Which of a listener's tokens authorised this request, if either.
///
/// The HTTP face puts the [`crate::state::Grant`] in the request's extensions
/// and rmcp carries the request's parts into the tool call's context, so this
/// reads the same decision the middleware already made rather than comparing
/// a token a second time. Over stdio there is no listener and no token: the
/// answer is `None`, which means every tool.
#[cfg(feature = "http")]
fn grant_of(context: &RequestContext<rmcp::RoleServer>) -> Option<Grant> {
    context
        .extensions
        .get::<Parts>()
        .and_then(|parts| parts.extensions.get::<Grant>().copied())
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
    context: &RequestContext<RoleServer>,
) -> Result<Option<Grant>, ErrorData> {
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
fn watch_scope(deck: &Spacedeck, hosts: &[spacedeck::Host], grant: Option<Grant>) -> ResourceScope {
    let grant = match grant {
        Some(grant) => grant.as_str(),
        None if deck.is_http() => "http:unattributed",
        None => "stdio",
    };
    ResourceScope::for_hosts(hosts, grant)
}

/// Pushes a legacy subscriber its resource's changes until its transport
/// closes or it stops draining notifications.
async fn notify_legacy_subscriber(
    deck: Spacedeck,
    peer: Peer<RoleServer>,
    uri: String,
    poller: Arc<ResourcePoller>,
    scope: ResourceScope,
) {
    let mut watch = Watch::over_with(vec![uri], poller, scope);
    loop {
        // A cloned peer keeps the request's handle alive, but its
        // channel reports the owning MCP service's disconnect. Check
        // before every cadence so an idle subscription is reaped even
        // when no resource changed to trigger a notification error.
        if peer.is_transport_closed() {
            return;
        }
        time::sleep(resources::WATCH_INTERVAL).await;
        if peer.is_transport_closed() {
            return;
        }
        for changed in watch.tick(&deck).await {
            if !legacy_update_delivered(&peer, changed).await {
                return;
            }
        }
    }
}

/// Whether one change notification reached the subscriber within its bound.
async fn legacy_update_delivered(peer: &Peer<RoleServer>, changed: String) -> bool {
    let param = ResourceUpdatedNotificationParam::new(changed);
    // The peer's notification channel is finite. A client
    // that stops draining it must not retain a watcher and its
    // polling work forever.
    matches!(
        time::timeout(Duration::from_secs(1), peer.notify_resource_updated(param)).await,
        Ok(Ok(()))
    )
}

/// The MCP error a refused legacy watcher registration answers with.
fn legacy_watcher_error(error: LegacyWatcherError) -> ErrorData {
    match error {
        LegacyWatcherError::Unavailable => {
            ErrorData::from(watch::registry_error(WatchError::Unavailable))
        }
        LegacyWatcherError::Capacity => ErrorData::internal_error(
            format!(
                "resource subscription limit reached ({})",
                state::MAX_LEGACY_WATCHERS
            ),
            None,
        ),
        LegacyWatcherError::GenerationExhausted => ErrorData::internal_error(
            "resource subscription generation exhausted",
            Some(serde_json::json!({"code": "internal"})),
        ),
    }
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

pub(crate) fn profile_lookup_error(error: &SyncError) -> ErrorData {
    operations::profile_lookup_error(error).into()
}

/// The dry-run transfer a profile makes for each host, or its first refusal.
fn dry_run_transfers(
    profile: &SyncProfile,
    name: &str,
    hosts: &[spacedeck::Host],
) -> Result<Vec<Transfer>, ErrorData> {
    let mut planned = Vec::with_capacity(hosts.len());
    for host in hosts {
        planned.push(
            profile
                .transfer_for_host(name, host, true)
                .map_err(|e| match e {
                    SyncError::HostWindowClosed { .. } => state::transfer_error(&e).into(),
                    _ => ErrorData::invalid_params(e.to_string(), None),
                })?,
        );
    }
    Ok(planned)
}

/// Keeps the compatibility `argv` field useful in a public plan without
/// exposing profile escape hatches or a generated remote wrapper. Paths remain
/// concrete for review; arbitrary rsync options stay represented by bounded
/// placeholders.
fn public_transfer_argv(profile: &SyncProfile, transfer: &Transfer, dry_run: bool) -> Vec<String> {
    let Some((separator, private_count)) = private_rsync_span(profile, transfer) else {
        return vec!["<redacted-transfer-argv>".to_owned()];
    };
    let mut argv = transfer.argv.clone();
    for argument in &mut argv[separator - private_count..separator] {
        "<redacted-rsync-arg>".clone_into(argument);
    }
    let wrapper_expected = profile.mkpath && profile.direction == Direction::Push && !dry_run;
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

/// Where the `--` separator sits and how many profile rsync arguments precede
/// it, or `None` when the argv does not have the shape the profile implies.
fn private_rsync_span(profile: &SyncProfile, transfer: &Transfer) -> Option<(usize, usize)> {
    let path_count = match profile.direction {
        Direction::Push => profile.sources.len().checked_add(1),
        Direction::Pull => Some(2),
    }?;
    let suffix_count = path_count.checked_add(1)?;
    let separator = transfer.argv.len().checked_sub(suffix_count)?;
    if transfer.argv.get(separator).map(String::as_str) != Some("--") {
        return None;
    }
    let private_count = profile.rsync_args.len();
    if private_count > separator
        || transfer.argv[separator - private_count..separator] != profile.rsync_args
    {
        return None;
    }
    Some((separator, private_count))
}

/// Every prompt this face advertises, without starting a server.
pub use crate::prompts::prompt_manifest;
/// The URI of the schema resource.
pub use crate::resources::SCHEMA_URI as SCHEMA_RESOURCE_URI;
/// Every resource this face advertises, without starting a server.
pub use crate::resources::resource_manifest;
/// Every resource template this face advertises.
pub use crate::resources::template_manifest;
use crate::resources::{ResourcePoller, ResourceScope, Watch};
use crate::state::{FaceErrorKind, Grant, LegacyWatcherError, RunTargets};
use crate::watch::{
    WatchControlRequest, WatchError, WatchStartAnswer, WatchStartRequest, WatchStatus,
    WatchStatusRequest,
};
use crate::workflow::{
    ControlAnswer, ControlArgs, CopyAnswer, QueryAnswer, QueryArgs, SubmitAnswer,
};
use crate::{operations, prompts, resources, state, watch, workflow};
#[cfg(feature = "http")]
use axum::http::request::Parts;
use rmcp::model::{
    CacheScope, CallToolRequestParams, CallToolResponse, CallToolResult, ClientCapabilities,
    ContentBlock, ExperimentalCapabilities, GetPromptRequestParams, GetPromptResponse,
    InitializeRequestParams, JsonObject, ListPromptsResult, ListToolsResult,
    ResourceUpdatedNotificationParam, ResultType, Tool,
};
use rmcp::service::{Peer, RequestContext, SubscriptionContext};
use rmcp::{RoleServer, model};
use serde::Serialize;
use spacedeck::audit::ClientRecord;
use spacedeck::ops::ReadBounds;
use spacedeck::sync::{Direction, SyncError, SyncProfile, Transfer};
use spacedeck::transport::Transport;
use spacedeck::{audit, contract, exec, jobs, launch, ops, sync, transport};
use std::io::{ErrorKind, Write};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use std::{error, io, task};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::{io as tokio_io, time};

/// The complete MCP tool catalog, without starting a server or touching a
/// fleet.
///
/// A reference page can be generated from the same router as the full-grant and
/// stdio `tools/list` responses, rather than from a list somebody keeps up to
/// date by hand. An HTTP read-only grant filters this catalog at
/// runtime by each tool's `read_only_hint`; generated references still describe
/// the complete contract.
#[must_use]
pub fn tool_manifest() -> Vec<Tool> {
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
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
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
        let call = audit::ACTOR.scope(
            client.clone(),
            state::CLIENT.scope(client, router.call(tcc)),
        );
        let result = match grant {
            // In scope so the record says which token acted, stamped in the
            // one place records are written.
            Some(grant) => state::GRANT.scope(grant, call).await,
            None => call.await,
        };
        let result = coded_tool_result(result);
        if router.get(&tool_name).is_some()
            && result.as_ref().is_ok_and(|answer| {
                if let CallToolResponse::Complete(result) = answer {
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
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let grant = require_http_grant(self, &context)?;
        let supports_cache_hints = context
            .protocol_version()
            .is_some_and(|version| version >= model::ProtocolVersion::V_2026_07_28);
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
            supports_cache_hints.then_some(CacheScope::Private)
        } else {
            supports_cache_hints.then_some(CacheScope::Public)
        };
        Ok(ListToolsResult {
            result_type: Some(ResultType::COMPLETE),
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
        context: RequestContext<RoleServer>,
    ) -> Result<ListPromptsResult, ErrorData> {
        require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "prompts/list");
        Ok(ListPromptsResult::with_all_items(prompts::prompt_manifest()))
    }

    async fn get_prompt(
        &self,
        request: GetPromptRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<GetPromptResponse, ErrorData> {
        require_http_grant(self, &context)?;
        // The point of the counter is to say which parts of this face anyone
        // actually uses, and a prompt nobody types is a paragraph to delete
        // rather than to maintain.
        self.note_usage(Face::Mcp, "prompt");
        Ok(prompts::render(&request.name, request.arguments.as_ref())?.into())
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "resources/list");
        // The catalogue changes only when the binary does (SEP-2549), and it
        // names the fleet's resources, so it is the client's to cache and
        // nobody else's.
        Ok(ListResourcesResult::with_all_items(resource_manifest())
            .with_ttl_ms(resources::freshness(
                resources::SCHEMA_URI,
                self.config().defaults.sampler_ttl,
            ))
            .with_cache_scope(resources::CACHE_SCOPE))
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, ErrorData> {
        require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "resources/templates");
        Ok(
            ListResourceTemplatesResult::with_all_items(template_manifest())
                .with_ttl_ms(resources::freshness(
                    resources::SCHEMA_URI,
                    self.config().defaults.sampler_ttl,
                ))
                .with_cache_scope(resources::CACHE_SCOPE),
        )
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "resources/read");
        let (text, mime) = self.read_resource_text(&request.uri).await?;
        // How long this answer may be treated as fresh, and by whom
        // (SEP-2549): the sampler's own window for the fleet, the watcher's
        // cadence for the jobs and a log, and the client alone in every case,
        // because each of these names hosts.
        let ttl_ms = resources::freshness(&request.uri, self.config().defaults.sampler_ttl);
        Ok(
            ReadResourceResult::new(vec![ResourceContents::TextResourceContents {
                uri: request.uri,
                mime_type: Some(mime.to_owned()),
                text,
                meta: None,
            }])
            .with_ttl_ms(ttl_ms)
            .with_cache_scope(resources::CACHE_SCOPE)
            .into(),
        )
    }

    // The legacy pair, for a client that does not speak 2026-07-28. Both
    // drive the same watcher `listen` does; the difference is who carries the
    // notification.
    async fn subscribe(
        &self,
        request: SubscribeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        let grant = require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "resources/subscribe");
        if !resources::is_known(&request.uri) {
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
        let peer = context.peer;
        let uri = request.uri.clone();
        let poller = self.resource_poller();
        let handle = tokio::spawn(notify_legacy_subscriber(deck, peer, uri, poller, scope));
        self.try_add_watcher_checked(key, request.uri, handle)
            .map(|_| ())
            .map_err(legacy_watcher_error)
    }

    async fn unsubscribe(
        &self,
        request: UnsubscribeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        require_http_grant(self, &context)?;
        self.note_usage(Face::Mcp, "resources/unsubscribe");
        self.try_remove_watcher_checked(session_key(&context)?, &request.uri)
            .map_err(watch::registry_error)
            .map_err(ErrorData::from)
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
            .filter(|uri| resources::is_known(uri))
            .take(resources::MAX_SUBSCRIPTION_URIS)
            .cloned()
            .collect();
        Some(
            SubscriptionFilter::builder()
                .resource_subscriptions(uris)
                .build(),
        )
    }

    async fn listen(&self, context: SubscriptionContext) -> Result<(), ErrorData> {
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
        let mut watch = Watch::over_with(uris, self.resource_poller(), scope);
        loop {
            tokio::select! {
                () = context.cancelled() => return Ok(()),
                () = time::sleep(resources::WATCH_INTERVAL) => {}
            }
            for changed in watch.tick(self).await {
                // A subscription sink is client-owned backpressure. Bound a
                // blocked notification so a peer that stopped draining does
                // not retain this watcher and its polling work forever.
                let notified = time::timeout(
                    Duration::from_secs(1),
                    context.sink().notify_resource_updated(changed),
                )
                .await;
                if !matches!(notified, Ok(Ok(()))) {
                    return Ok(());
                }
            }
        }
    }

    fn get_info(&self) -> ServerConfig {
        let mut identity = Implementation::from_build_env();
        "spacedeck".clone_into(&mut identity.name);
        spacedeck::VERSION.clone_into(&mut identity.version);
        let mut info = ServerConfig::default();
        info.protocol_version = ProtocolVersion::LATEST;
        let mut capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_prompts()
            .enable_resources()
            .enable_resources_subscribe()
            .build();
        let mut experimental = ExperimentalCapabilities::new();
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
    result: Result<CallToolResponse, ErrorData>,
) -> Result<CallToolResponse, ErrorData> {
    match result {
        Ok(CallToolResponse::Complete(mut answer)) => {
            if answer.is_error.unwrap_or(false) && answer.structured_content.is_none() {
                if let Some(message) = argument_refusal(&answer) {
                    answer.content = vec![ContentBlock::text(format!(
                        "{}: {message}",
                        contract::ErrorCode::InvalidArguments
                    ))];
                }
            } else if answer.structured_content.as_ref().is_some_and(|body| {
                body.get("ok") == Some(&Value::Bool(false))
                    && body.get("code").is_some_and(Value::is_string)
            }) {
                answer.is_error = Some(true);
            }
            keep_within_answer_budget(&mut answer);
            Ok(CallToolResponse::Complete(answer))
        }
        Ok(answer) => Ok(answer),
        Err(error) => Err(with_error_code(error)),
    }
}

/// The serialized size past which a tool result stops repeating its
/// structured content as text.
///
/// The official SDK clients accept one message of at most 16 MiB; the
/// difference is room for the JSON-RPC envelope and the transport's framing.
const ANSWER_BUDGET_BYTES: usize = 15 * 1024 * 1024;

/// Replaces the text blocks of an over-budget result with a short notice.
///
/// A tool answer travels twice in one result, as `structuredContent` and as
/// the same JSON in a text block, so one stream at the 8 MiB output bound made
/// a message no official client would read. The structured content is the
/// contract and stays whole; the text says where to read it. A result with
/// no structured content keeps its text, since nothing else carries it.
fn keep_within_answer_budget(answer: &mut CallToolResult) {
    if answer.structured_content.is_none() {
        return;
    }
    let result_bytes = serialized_len(answer);
    if result_bytes <= ANSWER_BUDGET_BYTES {
        return;
    }
    answer.content = vec![ContentBlock::text(
        serde_json::json!({
            "notice": "text_omitted",
            "read": "structuredContent",
            "result_bytes": result_bytes,
            "limit_bytes": ANSWER_BUDGET_BYTES,
        })
        .to_string(),
    )];
}

/// The length of a value's compact JSON, counted without building it.
fn serialized_len(value: &impl Serialize) -> usize {
    struct Count(usize);
    impl Write for Count {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    // A value that fails to serialize here fails again when it is sent, and
    // that failure is the one the caller sees; what was counted so far is
    // only ever compared with the budget.
    let _ = serde_json::to_writer(&mut count, value);
    count.0
}

/// The sentence of rmcp's argument-deserialization result, when that is what
/// this is.
///
/// Recognised by rmcp's own prefix, which is the only mark the router leaves:
/// a tool that returns `isError` for a reason of its own is left alone.
fn argument_refusal(answer: &CallToolResult) -> Option<String> {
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
    let fields: Vec<_> = fields
        .into_iter()
        .filter(|field| *field != "`plan_only`")
        .collect();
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
    let code = if error.code == model::ErrorCode::INVALID_PARAMS {
        contract::ErrorCode::InvalidArguments
    } else {
        contract::ErrorCode::Internal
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
fn session_key(context: &RequestContext<RoleServer>) -> Result<usize, ErrorData> {
    context
        .peer
        .peer_info()
        .map(|info| Arc::as_ptr(&info) as usize)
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
/// when this server knows it, and otherwise the newest version that still has
/// an `initialize` handshake, which is the negotiation `rmcp` performs there.
fn client_record(info: &InitializeRequestParams) -> ClientRecord {
    let known = ProtocolVersion::KNOWN_VERSIONS.contains(&info.protocol_version);
    let protocol = if known {
        info.protocol_version.clone()
    } else {
        ProtocolVersion::LATEST_WITH_INITIALIZE
    };
    let mut extensions: Vec<String> = info
        .capabilities
        .extensions
        .as_ref()
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default();
    extensions.sort();
    ClientRecord {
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
fn declared_capabilities(capabilities: &ClientCapabilities) -> Vec<String> {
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

/// The longest line the stdio face reads before it ends the session.
///
/// rmcp reads a stdio message to its newline with no bound, so a client
/// could make the server buffer one endless line. The largest request the
/// core accepts is a `submit` carrying an inline manifest of up to
/// [`spacedeck::launch::MANIFEST_FRAME_CEILING`] bytes, and JSON escaping at
/// most triples TOML text (a non-ASCII character as a `\u` surrogate pair),
/// so four times that ceiling leaves the envelope room and refuses nothing
/// the core would take.
const STDIO_LINE_BYTES: usize = 4 * launch::MANIFEST_FRAME_CEILING;

/// Serves over stdio until the client disconnects.
///
/// A line longer than 64 MiB (four times the manifest ceiling) ends the
/// session as a read error, which rmcp treats as the client going away.
///
/// # Errors
///
/// Propagates transport failures from the MCP layer.
pub async fn serve_stdio(server: Spacedeck) -> Result<(), Box<dyn error::Error>> {
    use rmcp::ServiceExt;

    let service = server
        .serve((
            BoundedLines::new(tokio_io::stdin(), STDIO_LINE_BYTES),
            tokio_io::stdout(),
        ))
        .await?;
    service.waiting().await?;
    Ok(())
}

/// A reader that fails once a line runs past `cap` bytes without a newline.
///
/// It counts what it passes on rather than buffering it, so the bound costs
/// nothing on a well-formed stream.
struct BoundedLines<R> {
    inner: R,
    cap: usize,
    run: usize,
}

impl<R> BoundedLines<R> {
    fn new(inner: R, cap: usize) -> Self {
        Self { inner, cap, run: 0 }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for BoundedLines<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        std::task::ready!(Pin::new(&mut this.inner).poll_read(cx, buf))?;
        let mut overlong = false;
        for &byte in &buf.filled()[before..] {
            if byte == b'\n' {
                this.run = 0;
            } else {
                this.run += 1;
                overlong |= this.run > this.cap;
            }
        }
        if overlong {
            // A read that fails hands nothing on (the `AsyncRead` contract),
            // and the session ends here, so what this one read is dropped.
            buf.set_filled(before);
            return Poll::Ready(Err(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "an MCP message over stdio ran past {} bytes without a newline",
                    this.cap
                ),
            )));
        }
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
#[path = "../tests/support/schema.rs"]
mod schema_check;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "mcp/tests.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "mcp/answer_schema_tests.rs"]
mod answer_schema_tests;
