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
//! # `watch`, which is named in the MCP spec and is not here
//!
//! Absent rather than stubbed, and the reason is a real one rather than
//! unfinished work. Supervision is a property of a live client: the
//! thing that enforces `on_worker_exit` is a process watching the ranks, and
//! over `mcp --stdio` that process is this one — it ends when the conversation
//! does. A `watch` tool could return immediately having attached nothing, which
//! would be a lie, or block the tool call for the gang's lifetime, which is not
//! a shape a tool call has.
//!
//! What is here instead is honesty at the point of asking: `job_status` with a
//! `gang_id` reports `supervision: "unsupervised"`, because that is what a gang
//! launched from here is. `spacedeck watch <gang-id>` from a shell — inside a
//! session on an always-on host — is the thing that supervises one, and it is
//! the same core underneath.
//!
//! The gang lifecycle events 05 sketches (`gang_up`, `worker_exited`,
//! `gang_failed`) belong to that same missing subscription and are absent for
//! the same reason. A tool that exists and does nothing is worse for an agent
//! than one that is missing, because absence is discoverable and a lie is not.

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
use spacedeck::jobs::JobClient;
use spacedeck::schedule::{self, DrainObserver, DrainOptions, JobOutcome};
use spacedeck::Manifest;

use crate::state::{FaceError, Spacedeck};

impl From<FaceError> for ErrorData {
    fn from(error: FaceError) -> Self {
        match error {
            FaceError::Refused(message) => Self::invalid_params(message, None),
            FaceError::Internal(message) => Self::internal_error(message, None),
        }
    }
}

/// `hosts` for the read-only tools.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct HostsArgs {
    /// Host-set expression such as `@queues`, `queue[1-10]` or `%gpu!edge`.
    /// Defaults to every inventory host that is not tagged `no-exec`.
    pub hosts: Option<String>,
}

/// Arguments for `free_slots`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct FreeSlotsArgs {
    /// Host-set expression. Defaults to `@all`.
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
pub struct JobStatusArgs {
    /// One job. Omit to list what is active.
    pub job_id: Option<String>,
    /// Every job from one manifest.
    pub manifest_id: Option<String>,
    /// Every rank of one gang, with its supervision state.
    pub gang_id: Option<String>,
    /// Host-set expression to search. Defaults to `@all`.
    pub hosts: Option<String>,
}

/// Arguments for `list_sessions`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ListSessionsArgs {
    /// Host-set expression to search. Defaults to `@all`.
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
pub struct PeekSessionArgs {
    /// The host the session is on.
    pub host: String,
    /// The session name, as `list_sessions` reported it.
    pub session: String,
    /// How many lines of the pane to return. Defaults to 200.
    pub lines: Option<u32>,
    /// Which multiplexer, when one name exists in both. Usually unnecessary.
    pub backend: Option<String>,
}

/// Arguments for `job_logs`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct JobLogsArgs {
    /// The job.
    pub job_id: String,
    /// Byte offset to read from. Pass back `next_offset` to pay only for new
    /// output.
    pub offset: Option<u64>,
    /// Most bytes to return.
    pub max_bytes: Option<u64>,
    /// Read the error stream instead of the output stream.
    pub stderr: Option<bool>,
    /// Host-set expression to search. Defaults to `@all`.
    pub hosts: Option<String>,
}

/// Arguments for `run`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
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
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `submit`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct SubmitArgs {
    /// The manifest, as inline TOML.
    pub manifest: String,
    /// Run the queue to completion rather than placing what fits and returning.
    pub drain: Option<bool>,
    /// Required. Submitting twice with the same token submits once.
    pub idempotency_token: String,
    /// Host-set expression, overriding the manifest's own.
    pub hosts: Option<String>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `job_cancel`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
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
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for the sync tools.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct SyncArgs {
    /// Profile name, as declared under `[sync.<name>]`.
    pub profile: String,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `config_check`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ConfigCheckArgs {
    /// Host-set expression. Defaults to `@all`.
    pub hosts: Option<String>,
}

/// Arguments for `history`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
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

/// Arguments for `plans_revoke`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct PlansRevokeArgs {
    /// The token to revoke.
    pub plan_token: String,
}

/// Arguments for `resume`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ResumeArgs {
    /// The manifest's name, as its `[manifest] name` gives it.
    pub manifest_id: String,
    /// Host-set expression to search and place on. Defaults to `@all`.
    pub hosts: Option<String>,
    /// Report what is left and place nothing.
    pub plan: Option<bool>,
    /// A token from a previous `resume` answer, to confirm it.
    pub plan_token: Option<String>,
}

#[rmcp::tool_router]
impl Spacedeck {
    /// Per-host reachability, load, memory, disk and GPU snapshot.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn fleet_status(
        &self,
        Parameters(args): Parameters<HostsArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let sampler = self.sampler();
        let samples = sampler
            .sample(
                self.transport(),
                &hosts,
                self.config().defaults.max_concurrent,
            )
            .await;
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "hosts": samples,
        })))
    }

    /// Placement candidates: hosts and how many capacity slots each has free.
    ///
    /// Named for capacity rather than GPUs, so it answers a fleet with none.
    /// Occupancy is read from the hosts, not remembered here, so a
    /// second operator's jobs are visible.
    #[rmcp::tool(annotations(read_only_hint = true))]
    async fn free_slots(
        &self,
        Parameters(args): Parameters<FreeSlotsArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let require = args.require.unwrap_or_default();
        let client = JobClient::new(self.transport());

        // Memory is only sampled when it was asked about. It is a second round
        // trip per host, and most callers want capacity rather than a full
        // telemetry sweep.
        let memory = if args.min_free_mem_mb.is_some() {
            let sampler = self.sampler();
            sampler
                .sample(
                    self.transport(),
                    &hosts,
                    self.config().defaults.max_concurrent,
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

        let mut pending = Vec::with_capacity(eligible.len());
        for host in &eligible {
            pending.push(client.occupancy(host));
        }
        let occupancies =
            spacedeck::fanout::buffered(pending, spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY)
                .await;

        let mut candidates = Vec::new();
        for (host, occupancy) in eligible.iter().zip(occupancies) {
            match occupancy {
                Ok(occupancy) => candidates.push(json!({
                    "host": host.name,
                    "free": occupancy.free(),
                    "capacity": occupancy.capacity,
                    "tags": host.tags,
                    "gpus": host.gpus,
                    "mem_available_mb": memory
                        .get(&host.name)
                        .copied()
                        .flatten()
                        .map(|kb| kb / 1024),
                })),
                Err(error) => candidates.push(json!({
                    "host": host.name,
                    "unreachable": error.to_string(),
                })),
            }
        }
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "candidates": candidates,
        })))
    }

    /// Terminal sessions per host: who is working where, and on what.
    ///
    /// Sessions are a person's interactive presence, not spacedeck jobs. This
    /// is how an agent answers "is somebody already on that machine" before
    /// asking for its GPUs.
    #[rmcp::tool(annotations(read_only_hint = true))]
    async fn list_sessions(
        &self,
        Parameters(args): Parameters<ListSessionsArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = JobClient::new(self.transport());

        // Fanned out. Asked one at a time, an unreachable host put its whole
        // `connect_timeout` in series with the rest — the same arithmetic the
        // CLI's session verbs were fixed for, still being paid here.
        let mut pending = Vec::with_capacity(hosts.len());
        for host in &hosts {
            pending.push(client.sessions(host));
        }
        let found_all =
            spacedeck::fanout::buffered(pending, spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY)
                .await;

        let include_exited = args.include_exited.unwrap_or(false);
        let mut sessions = Vec::new();
        let mut unreachable = 0usize;
        let mut exited_hidden = 0usize;
        for (host, result) in hosts.iter().zip(found_all) {
            match result {
                Ok(found) => {
                    for session in found {
                        if session.exited {
                            exited_hidden += 1;
                            if !include_exited {
                                continue;
                            }
                        }
                        sessions.push(json!({
                            "host": host.name,
                            "backend": session.backend.as_str(),
                            "name": session.name,
                            "created_unix": session.created_unix,
                            "attached": session.attached,
                            "windows": session.windows,
                            "exited": session.exited,
                        }));
                    }
                }
                // A host that cannot be reached is counted rather than dropped:
                // "no sessions anywhere" and "I could not look at four
                // machines" mean different things to whoever asked.
                Err(_) => unreachable += 1,
            }
        }
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "sessions": sessions,
            "summary": {
                "total": sessions.len(),
                // Named rather than silently dropped, so an agent that wanted
                // them knows they exist and which argument returns them.
                "exited_hidden": if include_exited { 0 } else { exited_hidden },
                "unreachable": unreachable,
            },
        })))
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
    async fn peek_session(
        &self,
        Parameters(args): Parameters<PeekSessionArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(&args.host)?;
        let host = hosts.first().ok_or_else(|| {
            ErrorData::invalid_params(format!("{} matched no host", args.host), None)
        })?;
        let hint = match args.backend.as_deref() {
            None => None,
            Some(text) => Some(spacedeck::session::Backend::parse(text).ok_or_else(|| {
                ErrorData::invalid_params(format!("{text:?} is not a known backend"), None)
            })?),
        };

        let client = JobClient::new(self.transport());
        // Resolved by listing rather than by making the caller name a
        // multiplexer: an agent knows the session name it was told about.
        let sessions = client
            .sessions(host)
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        let found = sessions
            .iter()
            .filter(|s| s.name == args.session)
            .find(|s| hint.is_none_or(|want| s.backend == want))
            .ok_or_else(|| {
                ErrorData::invalid_params(
                    spacedeck::session::SessionError::NoSuchSession {
                        name: args.session.clone(),
                        host: host.name.clone(),
                    }
                    .to_string(),
                    None,
                )
            })?;

        let pane = client
            .peek(
                host,
                found.backend,
                &args.session,
                args.lines.unwrap_or(200),
            )
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "host": host.name,
            "session": args.session,
            "backend": found.backend.as_str(),
            "text": String::from_utf8_lossy(&pane),
        })))
    }

    /// Lifecycle state, placement, timing and `result_line` for jobs.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn job_status(
        &self,
        Parameters(args): Parameters<JobStatusArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = JobClient::new(self.transport());

        if let Some(gang_id) = &args.gang_id {
            // The MCP spec asks for this and for "the supervision state" beside it. Ranks
            // are matched on the gang id the launch recorded, falling back to
            // the manifest name for a gang launched before that was written.
            let mut pending = Vec::with_capacity(hosts.len());
            for host in &hosts {
                pending.push(client.poll_scoped(host, &[], spacedeck::launch::PollScope::All));
            }
            let polled =
                spacedeck::fanout::buffered(pending, spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY)
                    .await;

            let mut ranks = Vec::new();
            for (host, result) in hosts.iter().zip(polled) {
                let Ok(report) = result else {
                    continue;
                };
                for observation in &report.jobs {
                    if observation.gang.as_deref() != Some(gang_id.as_str())
                        && observation.manifest.as_deref() != Some(gang_id.as_str())
                    {
                        continue;
                    }
                    let meta = client.meta(host, &observation.id).await.ok();
                    ranks.push(json!({
                        "host": host.name,
                        "job_id": observation.id,
                        "rank": meta.as_ref().and_then(|m| m.rank),
                        "tag": observation.tag,
                        "status": observation.reconcile(&report.boot_id).to_string(),
                    }));
                }
            }
            ranks.sort_by_key(|r| r["rank"].as_u64());
            return Ok(Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "gang_id": gang_id,
                "ranks": ranks,
                // Supervision is a property of a live client, not of the gang.
                // Nothing here is attached, so saying anything else
                // would be a promise this face cannot keep — a gang submitted
                // over `mcp --stdio` goes unsupervised when the conversation
                // ends, and `on_worker_exit` is not enforced.
                "supervision": "unsupervised",
            })));
        }

        if let Some(manifest_id) = &args.manifest_id {
            let jobs = client
                .jobs_of_manifest(&hosts, manifest_id)
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
            return Ok(Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "manifest_id": manifest_id,
                "jobs": jobs.iter().map(|(host, meta, status)| json!({
                    "host": host,
                    "job_id": meta.job_id,
                    "tag": meta.tag,
                    "axes": meta.axes,
                    "status": status.to_string(),
                })).collect::<Vec<_>>(),
            })));
        }

        if let Some(raw) = &args.job_id {
            let id =
                JobId::parse(raw).map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
            let mut pending = Vec::with_capacity(hosts.len());
            for host in &hosts {
                pending.push(client.poll(host, std::slice::from_ref(&id)));
            }
            let polled =
                spacedeck::fanout::buffered(pending, spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY)
                    .await;

            for (host, result) in hosts.iter().zip(polled) {
                let Ok(report) = result else {
                    continue;
                };
                let Some(observation) = report.jobs.iter().find(|j| j.id == id) else {
                    continue;
                };
                let meta = client.meta(host, &id).await.ok();
                // The result line and the timings the supervisor wrote at exit.
                // This tool's own doc comment has always promised them, and the architecture
                // names this return alongside `job --json` as where the result
                // line is surfaced — it was surfaced in neither.
                let outcome = client.outcome(host, &id).await.unwrap_or_default();
                return Ok(Json(json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "job_id": id,
                    "host": host.name,
                    "status": observation.reconcile(&report.boot_id).to_string(),
                    "result_line": outcome.result_line,
                    "started_at": outcome.started_at,
                    "ended_at": outcome.ended_at,
                    "meta": meta,
                })));
            }
            return Err(ErrorData::invalid_params(
                format!("no job {id} on any host in that set"),
                None,
            ));
        }

        let mut active = Vec::new();
        for host in &hosts {
            let Ok(report) = client.poll(host, &[]).await else {
                continue;
            };
            for observation in &report.jobs {
                active.push(json!({
                    "host": host.name,
                    "job_id": observation.id,
                    "status": observation.reconcile(&report.boot_id).to_string(),
                }));
            }
        }
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "active": active,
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
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let id = JobId::parse(&args.job_id)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let client = JobClient::new(self.transport());
        let offset = args.offset.unwrap_or(0);
        let max_bytes = args.max_bytes.unwrap_or(64 * 1024).min(1024 * 1024);

        // Fanned out to find the host holding the job, keeping the hosts' order
        // so the same host answers as before. Serially, an agent tailing a log
        // paid every switched-off machine's `connect_timeout` on every poll.
        let mut pending = Vec::with_capacity(hosts.len());
        for host in &hosts {
            pending.push(client.poll(host, std::slice::from_ref(&id)));
        }
        let polled =
            spacedeck::fanout::buffered(pending, spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY)
                .await;

        for (host, result) in hosts.iter().zip(polled) {
            let Ok(report) = result else {
                continue;
            };
            if !report.jobs.iter().any(|j| j.id == id) {
                continue;
            }
            let slice = client
                .log(host, &id, args.stderr.unwrap_or(false), offset, max_bytes)
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
            return Ok(Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "job_id": id,
                "host": host.name,
                "text": slice.text(),
                "next_offset": slice.next_offset,
                "size": slice.size,
                "generation": slice.generation,
            })));
        }
        Err(ErrorData::invalid_params(
            format!("no job {id} on any host in that set"),
            None,
        ))
    }

    /// What a sync profile would transfer, without transferring it.
    #[rmcp::tool(annotations(read_only_hint = true))]
    async fn sync_plan(
        &self,
        Parameters(args): Parameters<SyncArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let profile = spacedeck::sync::lookup(&self.config().sync, &args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let expression = profile
            .host_set(&args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let hosts = self.hosts(&expression)?;
        let mut planned = Vec::with_capacity(hosts.len());
        for host in &hosts {
            planned.push(
                profile
                    .transfer(&args.profile, &host.name, &host.addr, true)
                    .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?,
            );
        }
        // `execute_all` decides for itself whether these can overlap: a pull
        // whose `into` has no `{host}` writes every machine into one directory,
        // and running those at once would interleave them.
        let outcomes =
            spacedeck::sync::execute_all(&planned, &[], self.config().defaults.max_concurrent)
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let mut transfers = Vec::with_capacity(planned.len());
        for ((host, transfer), outcome) in hosts.iter().zip(&planned).zip(outcomes) {
            transfers.push(json!({
                "host": host.name,
                "destination": transfer.destination,
                "would_transfer": outcome.files_transferred(),
                "argv": transfer.argv,
            }));
        }
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "profile": args.profile,
            "direction": profile.direction.to_string(),
            "transfers": transfers,
        })))
    }

    /// Run one command across a host set and fold identical answers together.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    async fn run(&self, Parameters(args): Parameters<RunArgs>) -> Result<Json<Value>, ErrorData> {
        let (script, recorded) = crate::state::run_payload(&args.command, args.script.as_deref())?;
        let hosts = self.exec_hosts(&args.hosts)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let summary = format!(
            "run {} on {} host(s): {}",
            spacedeck::render::sh_display(&recorded),
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(crate::state::Gate {
            face: Face::Mcp,
            action: "run",
            token: args.plan_token.as_ref(),
            summary: &summary,
            on: &args.hosts,
            argv: recorded.clone(),
            hosts: &names,
            payload: json!({"hosts": args.hosts, "command": args.command, "script": args.script}),
        })? {
            return Ok(Json(plan));
        }

        let options = spacedeck::exec::RunOptions {
            // Lower, never raise: the configured cap is a ceiling that a tool
            // call may choose to stay under.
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
            ..spacedeck::exec::RunOptions::default()
        };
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
            &AuditEntry::new(Face::Mcp, "run")
                .on(&args.hosts)
                .hosts(names)
                .argv(recorded)
                .summary(summary_counts),
        );
        // Folded, so ten identical Queue answers cost one string rather than
        // ten copies of it.
        let folds = spacedeck::contract::fold_results(&results);
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": summary_counts.failed == 0 && summary_counts.unreachable == 0,
            "folded": folds.iter().map(|fold| json!({
                "hosts": fold.label(),
                "exit": fold.exit,
                "stdout": fold.output,
            })).collect::<Vec<_>>(),
            "summary": summary_counts,
        })))
    }

    /// Queue a manifest's jobs onto the fleet.
    ///
    /// `idempotency_token` is required rather than optional: an agent that
    /// retries after a timeout is the ordinary case, and without a token the
    /// retry launches a second copy of work that is already running.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    async fn submit(
        &self,
        Parameters(args): Parameters<SubmitArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let manifest = Manifest::from_toml(&args.manifest)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let planned = manifest
            .expand(self.config().limits.max_jobs_per_manifest)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let expression = args
            .hosts
            .clone()
            .unwrap_or_else(|| manifest.manifest.on.clone());
        // The candidate pool is the union of what every planned job can reach,
        // and `host_sets` is what confines each job to its own `on`. Without
        // it the drain placed a job that named its own host anywhere the
        // manifest's set reached — the CLI resolved this from the start and
        // this face did not, which is two faces disagreeing about where work
        // is allowed to land.
        let (hosts, host_sets) = schedule::resolve_job_host_sets(
            &planned,
            &self.exec_hosts(&expression)?,
            &expression,
            &|on| self.exec_hosts(on).map_err(|e| e.to_string()),
        )
        .map_err(|e| ErrorData::invalid_params(e, None))?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();

        // The plan names the job set, not the placement: placement is
        // recomputed at drain time by design, and implying host-level approval
        // would be a promise this cannot keep.
        let summary = format!(
            "submit manifest {:?}: {} job(s), placed among {} candidate host(s) ({}). \
             Placement is chosen at drain time, so this approves the job set rather \
             than a host assignment.",
            manifest.manifest.name,
            planned.len(),
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(crate::state::Gate {
            face: Face::Mcp,
            action: "submit",
            token: args.plan_token.as_ref(),
            summary: &summary,
            on: &expression,
            argv: vec![args.manifest.clone()],
            hosts: &names,
            payload: json!({"manifest": args.manifest, "hosts": expression}),
        })? {
            return Ok(Json(plan));
        }

        let client = JobClient::new(self.transport());
        match client
            .claim_token_fleetwide(&hosts, &args.idempotency_token, &manifest.manifest.name)
            .await
        {
            Ok(spacedeck::token::TokenClaim::Won) => {}
            Ok(spacedeck::token::TokenClaim::Lost { owner }) => {
                return Ok(Json(json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "ok": true,
                    "idempotent": true,
                    "manifest_id": owner,
                    "note": "this idempotency token was already used; nothing was submitted",
                })));
            }
            Ok(spacedeck::token::TokenClaim::Pending) => {
                return Err(ErrorData::internal_error(
                    "another client is claiming this idempotency token right now; retry shortly",
                    None,
                ));
            }
            Err(error) => return Err(ErrorData::internal_error(error.to_string(), None)),
        }

        let _ = client
            .store_manifest(
                spacedeck::token::home(&manifest.manifest.name, &hosts).unwrap_or(&hosts[0]),
                &manifest.manifest.name,
                &args.manifest,
            )
            .await;

        let drain_all = args.drain.unwrap_or(false);
        let max_parallel = manifest
            .manifest
            .max_parallel
            .unwrap_or(self.config().limits.max_running_per_manifest)
            .min(self.config().limits.max_running_per_manifest);
        let options = DrainOptions {
            max_parallel,
            log_cap_bytes: manifest
                .manifest
                .log_cap_bytes
                .unwrap_or(spacedeck::launch::DEFAULT_LOG_CAP_BYTES),
            poll_interval: schedule::ACTIVE_POLL_INTERVAL,
            max_placements: if drain_all { None } else { Some(max_parallel) },
            wait_for_completion: drain_all,
            // The same caps and the same forwarding the CLI applies. A face
            // that quietly drops either would be a different tool wearing the
            // same configuration.
            env_passthrough: self.config().defaults.env_passthrough.clone(),
            max_tenants: Some(self.config().limits.max_tenants),
            sampler: Some(std::sync::Arc::new(self.sampler())),
            host_sets,
            ..DrainOptions::default()
        };
        let report = schedule::drain(
            &client,
            &hosts,
            &manifest,
            &planned,
            &options,
            &LedgerObserver::for_manifest(&manifest.manifest.name),
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        self.record(
            &AuditEntry::new(Face::Mcp, "submit")
                .on(&expression)
                .hosts(names)
                .argv([manifest.manifest.name.clone()]),
        );
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            // A failed job counts. This asked only whether everything was
            // *placed*, so a drain in which every job ran and every job exited
            // non-zero came back `ok: true` — while the CLI, over the same
            // core and the same report, called it a failure. Two faces are
            // allowed to say different things; they are not allowed to
            // disagree about whether the work succeeded.
            "ok": report.failed() == 0 && report.unplaced.is_empty(),
            "manifest_id": manifest.manifest.name,
            "total": planned.len(),
            "finished": report.finished.iter().map(|j| json!({
                "job_id": j.id, "host": j.host, "tag": j.tag, "status": j.status.to_string(),
            })).collect::<Vec<_>>(),
            "running": report.running.iter().map(|j| json!({
                "job_id": j.id, "host": j.host, "tag": j.tag,
            })).collect::<Vec<_>>(),
            "unplaced": report.unplaced.iter().map(|(index, why)| json!({
                "index": index, "reason": why,
            })).collect::<Vec<_>>(),
            "note": if drain_all {
                "the queue was drained to completion"
            } else {
                "only what fits now was placed; call submit again with drain=true, \
                 or use the CLI's resume, to run the rest"
            },
        })))
    }

    /// Whether each host can carry detached jobs, and what it is missing.
    ///
    /// The `config check` verb, which had no tool at all — so an agent could
    /// place work on a host and only then discover that it has no `setsid`, or
    /// push to one that has no `rsync`. Read-only, and it answers before a
    /// transfer rather than during one.
    #[rmcp::tool(annotations(read_only_hint = true))]
    async fn config_check(
        &self,
        Parameters(args): Parameters<ConfigCheckArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let reports = spacedeck::capability::probe_all(
            self.transport(),
            &hosts,
            self.config().defaults.max_concurrent,
        )
        .await;
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "hosts": reports,
        })))
    }

    /// What was run against this fleet, newest first.
    ///
    /// Reads the audit log rather than a second store: every mutating action is
    /// already one line there, and the design guarantees no secret is, because values
    /// that must not be readable travel as channel data and never enter argv.
    /// The question it answers is "what did I run on that host yesterday",
    /// which an agent otherwise has no way to ask at all.
    #[rmcp::tool(annotations(read_only_hint = true))]
    fn history(&self, Parameters(args): Parameters<HistoryArgs>) -> Result<Json<Value>, ErrorData> {
        let Some(log) = self.audit_log() else {
            return Ok(Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "records": [],
                "note": "this server records no audit trail, so it has no history",
            })));
        };
        let plans = args.plans.unwrap_or(false);
        let limit = args.limit.unwrap_or(20).min(200);
        let actor = if args.all_actors.unwrap_or(false) {
            String::new()
        } else {
            std::env::var("USER").unwrap_or_default()
        };
        let records = log
            .read(limit, &|entry| {
                if !plans && entry.plan_only {
                    return false;
                }
                if !actor.is_empty() && entry.actor != actor {
                    return false;
                }
                if let Some(action) = &args.action {
                    if &entry.action != action {
                        return false;
                    }
                }
                if let Some(host) = &args.host {
                    if !entry.hosts.iter().any(|h| h == host) {
                        return false;
                    }
                }
                true
            })
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "records": records,
        })))
    }

    /// The plan tokens this fleet has minted and not yet consumed.
    ///
    /// An agent that issued a plan and changed its mind had no way to see it,
    /// let alone withdraw it — so the token sat until it expired, still able to
    /// authorise the call.
    #[rmcp::tool(annotations(read_only_hint = true))]
    fn plans_list(&self) -> Result<Json<Value>, ErrorData> {
        let pending = self
            .plans()
            .pending(spacedeck::plan::now_secs())
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "plans": pending,
        })))
    }

    /// Withdraw a plan token before it is used or expires.
    ///
    /// Not destructive in the sense the annotation means: revoking a token
    /// removes an *authorisation*, so the failure mode is that something does
    /// not happen. That is the safe direction, and it is why this needs no gate
    /// of its own.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = false))]
    fn plans_revoke(&self, Parameters(args): Parameters<PlansRevokeArgs>) -> Json<Value> {
        // A missing token is not an error: an agent revoking something that
        // has already been used, revoked or expired has got the outcome it
        // wanted, and reporting a failure would invite a retry loop over a
        // token that will never exist again.
        let revoked = self.plans().revoke(&args.plan_token).is_ok();
        self.record(&AuditEntry::new(Face::Mcp, "plans revoke").argv([args.plan_token.clone()]));
        Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "revoked": revoked,
            "note": if revoked {
                "the token can no longer authorise anything"
            } else {
                "no such token; it was already used, revoked, or expired"
            },
        }))
    }

    /// Re-adopt a half-drained manifest and place what is left.
    ///
    /// The whole point, reachable from an agent: the manifest's text and
    /// every job it produced live on the targets, so this works from a process
    /// that has never seen the file. An agent whose session ended mid-drain had
    /// no way back before this — the jobs kept running, and nothing would ever
    /// place the rest of the queue.
    ///
    /// It places what fits and returns, rather than draining to completion. A
    /// tool call that blocked for the length of a sweep is not a tool an agent
    /// can use; poll `job_status`, and call this again for the rest.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    async fn resume(
        &self,
        Parameters(args): Parameters<ResumeArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let expression = args.hosts.clone().unwrap_or_else(|| "@all".to_owned());
        let hosts = self.exec_hosts(&expression)?;
        let client = JobClient::new(self.transport());

        let Some((found_on, text)) = client
            .find_manifest(&hosts, &args.manifest_id)
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?
        else {
            return Err(ErrorData::invalid_params(
                format!(
                    "no stored manifest {:?} on any host matching {expression}; submit it once \
                     and it becomes resumable",
                    args.manifest_id
                ),
                None,
            ));
        };
        let manifest = Manifest::from_toml(&text).map_err(|e| {
            ErrorData::internal_error(
                format!("the manifest stored on {found_on} no longer parses: {e}"),
                None,
            )
        })?;
        let planned = manifest
            .expand(self.config().limits.max_jobs_per_manifest)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        let existing = client
            .jobs_of_manifest(&hosts, &args.manifest_id)
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        let placed: std::collections::BTreeSet<usize> = existing
            .iter()
            .filter_map(|(_, meta, _)| meta.axes.get("index").and_then(|i| i.parse().ok()))
            .collect();
        let remaining: Vec<_> = planned
            .iter()
            .filter(|job| !placed.contains(&job.index))
            .cloned()
            .collect();

        if args.plan.unwrap_or(false) || remaining.is_empty() {
            return Ok(Json(json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "manifest_id": args.manifest_id,
                "found_on": found_on,
                "total": planned.len(),
                "already_placed": existing.len(),
                "remaining": remaining.len(),
                "placed_now": 0,
            })));
        }

        // The same resolution `submit` does: a job whose own `on` narrows
        // placement narrows it here too, and `hosts` — the search set — is what
        // the manifest's own expression means, so an agent's `hosts` argument
        // narrows where the rest of the queue lands.
        let (hosts, host_sets) =
            schedule::resolve_job_host_sets(&remaining, &hosts, &manifest.manifest.on, &|on| {
                self.exec_hosts(on).map_err(|e| e.to_string())
            })
            .map_err(|e| ErrorData::invalid_params(e, None))?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();

        // Gated like `submit`, because it is a submit: this places work on
        // machines, and an agent that had a gated `submit` refused must not
        // find the same placement ungated one verb over.
        let summary = format!(
            "resume manifest {:?}: {} of {} job(s) left, placed among {} candidate host(s) ({}). \
             Placement is chosen at drain time, so this approves the job set rather \
             than a host assignment.",
            args.manifest_id,
            remaining.len(),
            planned.len(),
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(crate::state::Gate {
            face: Face::Mcp,
            action: "resume",
            token: args.plan_token.as_ref(),
            summary: &summary,
            on: &expression,
            argv: vec![args.manifest_id.clone()],
            hosts: &names,
            payload: json!({"manifest_id": args.manifest_id, "hosts": expression}),
        })? {
            return Ok(Json(plan));
        }

        let max_parallel = manifest
            .manifest
            .max_parallel
            .unwrap_or(self.config().limits.max_running_per_manifest)
            .min(self.config().limits.max_running_per_manifest);
        let options = DrainOptions {
            max_parallel,
            log_cap_bytes: manifest
                .manifest
                .log_cap_bytes
                .unwrap_or(spacedeck::launch::DEFAULT_LOG_CAP_BYTES),
            poll_interval: schedule::ACTIVE_POLL_INTERVAL,
            max_placements: Some(max_parallel),
            wait_for_completion: false,
            env_passthrough: self.config().defaults.env_passthrough.clone(),
            max_tenants: Some(self.config().limits.max_tenants),
            sampler: Some(std::sync::Arc::new(self.sampler())),
            host_sets,
            ..DrainOptions::default()
        };
        let report = schedule::drain(
            &client,
            &hosts,
            &manifest,
            &remaining,
            &options,
            &LedgerObserver::for_manifest(&manifest.manifest.name),
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        self.record(
            &AuditEntry::new(Face::Mcp, "resume")
                .on(&expression)
                .hosts(names)
                .argv([args.manifest_id.clone()]),
        );
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": report.unplaced.is_empty(),
            "manifest_id": args.manifest_id,
            "found_on": found_on,
            "total": planned.len(),
            "already_placed": existing.len(),
            "remaining": remaining.len(),
            "running": report.running.iter().map(|j| json!({
                "job_id": j.id, "host": j.host, "tag": j.tag,
            })).collect::<Vec<_>>(),
            "unplaced": report.unplaced.iter().map(|(index, why)| json!({
                "index": index, "reason": why,
            })).collect::<Vec<_>>(),
            "note": "what fitted now was placed; call resume again for the rest",
        })))
    }

    /// Stop a job, killing its whole process group.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    async fn job_cancel(
        &self,
        Parameters(args): Parameters<JobCancelArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = JobClient::new(self.transport());

        // The MCP spec specifies `job_id | manifest_id | gang_id`, and this face had only
        // the first — so an agent that submitted a fifty-point sweep could stop
        // it only one job at a time, while the CLI stopped it in one call. Two
        // faces over one core should not disagree about what a verb can name.
        let (targets, what) = self.resolve_cancel(&client, &hosts, &args).await?;
        if targets.is_empty() {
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
        let summary = format!(
            "cancel {} job(s) for {what} on {}",
            targets.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(crate::state::Gate {
            face: Face::Mcp,
            action: "job_cancel",
            token: args.plan_token.as_ref(),
            summary: &summary,
            on: args.hosts.as_deref().unwrap_or("@all"),
            argv: vec![what.clone()],
            hosts: &names,
            payload: json!({
                "job_id": args.job_id,
                "manifest_id": args.manifest_id,
                "gang_id": args.gang_id,
                "jobs": targets.iter().map(|(h, id)| json!({
                    "host": h.name,
                    "job_id": id,
                })).collect::<Vec<_>>(),
            }),
        })? {
            return Ok(Json(plan));
        }

        let grace = args
            .grace_secs
            .unwrap_or(spacedeck::launch::DEFAULT_KILL_GRACE_SECS);
        let mut results = Vec::new();
        for (host, id) in &targets {
            let outcome = client
                .cancel(host, id, grace)
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
            results.push(json!({
                "host": host.name,
                "job_id": id,
                "outcome": format!("{outcome:?}"),
            }));
        }
        self.record(
            &AuditEntry::new(Face::Mcp, "job_cancel")
                .hosts(names.clone())
                .argv([what.clone()]),
        );
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            // A cancel that matched nothing is refused above, so reaching here
            // means every named job was signalled. Said in a field rather than
            // left to be inferred, because that is what the other mutating
            // tools on this face do.
            "ok": true,
            "cancelled": results,
            "summary": { "total": results.len() },
        })))
    }

    /// Execute a named sync profile.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    async fn sync(&self, Parameters(args): Parameters<SyncArgs>) -> Result<Json<Value>, ErrorData> {
        let profile = spacedeck::sync::lookup(&self.config().sync, &args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let expression = profile
            .host_set(&args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let hosts = self.hosts(&expression)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();

        let summary = format!(
            "sync profile {:?} ({}) across {} host(s): {}",
            args.profile,
            profile.direction,
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(crate::state::Gate {
            face: Face::Mcp,
            action: "sync",
            token: args.plan_token.as_ref(),
            summary: &summary,
            on: &args.profile,
            argv: vec![args.profile.clone()],
            hosts: &names,
            payload: json!({"profile": args.profile}),
        })? {
            return Ok(Json(plan));
        }

        let mut transfers = Vec::with_capacity(hosts.len());
        for host in &hosts {
            transfers.push(
                profile
                    .transfer(&args.profile, &host.name, &host.addr, false)
                    .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?,
            );
        }
        let outcomes = spacedeck::sync::execute_all(
            &transfers,
            &profile.verify,
            self.config().defaults.max_concurrent,
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let mut results = Vec::with_capacity(outcomes.len());
        for (host, outcome) in hosts.iter().zip(outcomes) {
            results.push(json!({
                "host": host.name,
                "ok": outcome.ok(),
                "exit": outcome.exit,
                "files": outcome.files_transferred(),
            }));
        }
        self.record(
            &AuditEntry::new(Face::Mcp, "sync")
                .on(&expression)
                .hosts(names)
                .argv([args.profile.clone()]),
        );
        let failed = results
            .iter()
            .filter(|row| row["ok"] != serde_json::Value::Bool(true))
            .count();
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            // The verdict, which this had only per host. An agent asking
            // whether a sync worked had to fold `results` itself, while the
            // same profile over the CLI answered in one field — and `run` and
            // `submit` on this very face answer in one field too.
            "ok": failed == 0,
            "profile": args.profile,
            "direction": profile.direction.to_string(),
            "results": results,
            "summary": {
                "total": results.len(),
                "ok": results.len() - failed,
                "failed": failed,
            },
        })))
    }
}

/// The drain observer for this face: silent on the wire, and the ledger's
/// writer, because this is the client that saw each job end.
struct LedgerObserver {
    manifest: String,
    ledger: Option<spacedeck::ledger::Ledger>,
}

impl LedgerObserver {
    fn for_manifest(manifest: &str) -> Self {
        Self {
            manifest: manifest.to_owned(),
            ledger: spacedeck::ledger::Ledger::discover(),
        }
    }
}

impl DrainObserver for LedgerObserver {
    fn finished(&self, outcome: &JobOutcome) {
        if let Some(ledger) = &self.ledger {
            let entry = spacedeck::ledger::LedgerEntry::of(
                outcome,
                Some(&self.manifest),
                spacedeck::ring::now_unix_ms(),
            );
            let _ = ledger.append(&entry);
        }
    }
}

/// Every resource this face advertises, without starting a server.
pub use crate::resources::resource_manifest;
/// Every resource template this face advertises.
pub use crate::resources::template_manifest;
/// The URI of the schema resource.
pub use crate::resources::SCHEMA_URI as SCHEMA_RESOURCE_URI;

/// Every tool this face advertises, without starting a server or touching a
/// fleet.
///
/// The point is that a reference page can be generated from the same router the
/// server answers `tools/list` from, rather than from a list somebody keeps up
/// to date by hand.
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
        // Only a name the router knows is counted. The name is the client's
        // text, and the counter's file is line-oriented: a client that named
        // a tool with a newline in it would otherwise write a line of its own
        // choosing into a file the operator reads back. Nothing decides
        // anything on that file, but it should not be writable by the far
        // end of a socket either.
        if router.get(&request.name).is_some() {
            self.note_usage(Face::Mcp, &request.name);
        }
        // What the client declared when it connected, in scope for the
        // audit record of whatever this call does (§12 A0).
        let client = context.peer.peer_info().map(|info| client_record(&info));
        let tcc = rmcp::handler::server::tool::ToolCallContext::new(self, request, context);
        crate::state::CLIENT.scope(client, router.call(tcc)).await
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        Ok(ListResourcesResult::with_all_items(resource_manifest()))
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListResourceTemplatesResult, ErrorData> {
        Ok(ListResourceTemplatesResult::with_all_items(
            template_manifest(),
        ))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        self.note_usage(Face::Mcp, "resource");
        let (text, mime) = self.read_resource_text(&request.uri).await?;
        Ok(
            ReadResourceResult::new(vec![ResourceContents::TextResourceContents {
                uri: request.uri,
                mime_type: Some(mime.to_owned()),
                text,
                meta: None,
            }])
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
        if !crate::resources::is_known(&request.uri) {
            return Err(ErrorData::resource_not_found(
                format!("no resource at {}", request.uri),
                None,
            ));
        }
        let key = session_key(&context);
        let deck = self.clone();
        let peer = context.peer.clone();
        let uri = request.uri.clone();
        let handle = tokio::spawn(async move {
            let mut watch = crate::resources::Watch::over(vec![uri]);
            loop {
                tokio::time::sleep(crate::resources::WATCH_INTERVAL).await;
                for changed in watch.tick(&deck).await {
                    let param = rmcp::model::ResourceUpdatedNotificationParam::new(changed);
                    if peer.notify_resource_updated(param).await.is_err() {
                        return;
                    }
                }
            }
        });
        self.add_watcher(key, request.uri, handle);
        Ok(())
    }

    async fn unsubscribe(
        &self,
        request: UnsubscribeRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<(), ErrorData> {
        self.remove_watcher(session_key(&context), &request.uri);
        Ok(())
    }

    fn accepted_subscription_filter(
        &self,
        requested: &SubscriptionFilter,
    ) -> Option<SubscriptionFilter> {
        let uris: Vec<String> = requested
            .resource_subscriptions
            .clone()
            .unwrap_or_default()
            .into_iter()
            .filter(|u| crate::resources::is_known(u))
            .collect();
        Some(
            SubscriptionFilter::builder()
                .resource_subscriptions(uris)
                .build(),
        )
    }

    async fn listen(&self, context: rmcp::service::SubscriptionContext) -> Result<(), ErrorData> {
        let uris = context
            .accepted()
            .resource_subscriptions
            .clone()
            .unwrap_or_default();
        let mut watch = crate::resources::Watch::over(uris);
        loop {
            tokio::select! {
                () = context.cancelled() => return Ok(()),
                () = tokio::time::sleep(crate::resources::WATCH_INTERVAL) => {}
            }
            for changed in watch.tick(self).await {
                if context
                    .sink()
                    .notify_resource_updated(changed)
                    .await
                    .is_err()
                {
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
        info.capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_resources()
            .enable_resources_subscribe()
            .build();
        info.server_info = identity;
        info.instructions = Some(
            "Command deck for a personal compute fleet.\n\n\
                 Mutating tools (run, submit, resume, job_cancel, sync) answer with a plan and a \
                 one-shot plan_token instead of acting, whenever they would touch more \
                 hosts than the configured autoconfirm limit. Read the summary, then call \
                 the same tool again with plan_token to execute. A token is valid for one \
                 call, for one verb, and expires.\n\n\
                 submit requires an idempotency_token: a retry with the same one returns \
                 the original submission rather than launching the work twice.\n\n\
                 job_logs takes an offset and returns next_offset — pass it back to read \
                 only what is new, rather than re-reading a growing log.\n\n\
                 Hosts outside the configured inventory are refused. There is no override."
                .to_owned(),
        );
        info
    }
}

/// One connection's key for its watchers: the peer's own initialise record,
/// which every request of a session shares and no other session does.
fn session_key(context: &rmcp::service::RequestContext<rmcp::RoleServer>) -> usize {
    context
        .peer
        .peer_info()
        .map_or(0, |info| std::sync::Arc::as_ptr(&info) as usize)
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
    }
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
