//! The MCP face: the same core the CLI drives, exposed as typed tools.
//!
//! The thesis this implements is that a coding agent is a fleet operator, and
//! that its current best option — raw `ssh` strings through a shell tool — is
//! stateless, token-hungry and unsafe. Everything here is a thin adapter over
//! [`spacedeck::jobs::JobClient`] and the other core types; no behaviour is
//! defined in this crate that the CLI does not also get.
//!
//! # The rails, and why they are here rather than in the tools
//!
//! **Plan then confirm.** Every mutating tool returns a plan and a one-shot
//! token unless it is given one. The check is [`spacedeck::plan`], shared with
//! the CLI, so the rule cannot drift between faces.
//!
//! **No allowlist bypass.** The CLI has `--unsafe-any-host`; this face
//! deliberately has no equivalent, and there is no argument that produces one.
//! An agent operates on the inventory or on nothing.
//!
//! **Caps lower, never raise.** A tool call may ask for a smaller
//! `max_concurrent` than the configuration allows. It cannot ask for a larger
//! one, however it phrases the request.
//!
//! # What is not here yet
//!
//! `list_sessions` and `peek_session` need the session adapter, which
//! waits on a zellij version the reference fleet has not been upgraded to.
//! `watch` needs gang supervision. Both are named in the MCP spec and neither is
//! stubbed: a tool that exists and does nothing is worse for an agent than a
//! tool that is absent, because absence is discoverable and a lie is not.

use std::sync::Arc;

use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::model::{Implementation, ProtocolVersion, ServerCapabilities, ServerInfo};
use rmcp::{ErrorData, ServerHandler};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use spacedeck::audit::{AuditEntry, AuditLog, Face};
use spacedeck::contract::Summary;
use spacedeck::hostset::Allowlist;
use spacedeck::job::JobId;
use spacedeck::jobs::JobClient;
use spacedeck::plan::{self, PlanStore};
use spacedeck::schedule::{self, DrainOptions, SilentObserver};
use spacedeck::ssh::SshTransport;
use spacedeck::{Config, Host, HostSet, Inventory, Manifest};

/// Everything the tools share.
struct Inner {
    config: Config,
    inventory: Inventory,
    transport: SshTransport,
    plans: PlanStore,
    audit: Option<AuditLog>,
}

/// The MCP server.
#[derive(Clone)]
pub struct Spacedeck {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Spacedeck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Spacedeck")
            .field("hosts", &self.inner.inventory.hosts().len())
            .finish()
    }
}

impl Spacedeck {
    /// Builds a server over an inventory and a transport.
    #[must_use]
    pub fn new(
        config: Config,
        inventory: Inventory,
        transport: SshTransport,
        plans: PlanStore,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                config,
                inventory,
                transport,
                plans,
                audit: AuditLog::discover(),
            }),
        }
    }

    /// Resolves a host-set expression under the inventory allowlist.
    ///
    /// Always `Allowlist::Enforced`: there is no MCP equivalent of
    /// `--unsafe-any-host`, by design, and no argument that reaches this
    /// function can change that.
    fn hosts(&self, expression: &str) -> Result<Vec<Host>, ErrorData> {
        let set = HostSet::resolve(expression, &self.inner.inventory, Allowlist::Enforced)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        if set.is_empty() {
            return Err(ErrorData::invalid_params(
                format!("{expression} matched no hosts in the inventory"),
                None,
            ));
        }
        // The cap is the configuration's, and no argument reaching this
        // function can raise it.
        let cap = self.inner.config.limits.max_hosts_per_op;
        if set.len() > cap {
            return Err(ErrorData::invalid_params(
                spacedeck::exec::ExecError::TooManyHosts {
                    count: set.len(),
                    cap,
                }
                .to_string(),
                None,
            ));
        }
        set.hosts()
            .iter()
            .map(|name| {
                self.inner.inventory.get(name).cloned().ok_or_else(|| {
                    ErrorData::invalid_params(
                        format!("{name} resolved from {expression} but is not in the inventory"),
                        None,
                    )
                })
            })
            .collect()
    }

    fn record(&self, entry: &AuditEntry) {
        if let Some(log) = &self.inner.audit {
            let _ = log.append(entry);
        }
    }

    /// The plan-then-confirm gate every mutating tool passes through.
    ///
    /// Returns `Ok(None)` when the caller may proceed — either it presented a
    /// valid token, or the blast radius is inside `autoconfirm_max_hosts` — and
    /// `Ok(Some(plan))` when it must read the plan and call again.
    fn gate(
        &self,
        action: &str,
        token: Option<&String>,
        summary: &str,
        hosts: &[String],
        payload: Value,
    ) -> Result<Option<Value>, ErrorData> {
        let now = plan::now_secs();
        if let Some(token) = token {
            let plan = self
                .inner
                .plans
                .consume(token, action, now)
                .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
            self.record(
                &AuditEntry::new(Face::Mcp, action)
                    .hosts(plan.hosts.clone())
                    .argv([format!("plan_token={token}")]),
            );
            return Ok(None);
        }
        // Host count alone, never command content: "this looks read-only" is
        // not machine-classifiable, and `curl … | sh` reads like a fetch.
        if plan::may_autoconfirm(hosts.len(), self.inner.config.limits.autoconfirm_max_hosts) {
            return Ok(None);
        }
        let minted = self
            .inner
            .plans
            .mint(action, summary, hosts, payload, plan::DEFAULT_TTL_SECS, now)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        self.record(
            &AuditEntry::new(Face::Mcp, action)
                .hosts(hosts.to_vec())
                .plan_only(),
        );
        Ok(Some(json!({
            "confirmation_required": true,
            "plan_token": minted.token,
            "expires_at": minted.expires_at,
            "action": action,
            "summary": summary,
            "hosts": hosts,
            "next_step": format!(
                "read the summary, then call {action} again with plan_token to execute"
            ),
        })))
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
}

/// Arguments for `job_status`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct JobStatusArgs {
    /// One job. Omit to list what is active.
    pub job_id: Option<String>,
    /// Every job from one manifest.
    pub manifest_id: Option<String>,
    /// Host-set expression to search. Defaults to `@all`.
    pub hosts: Option<String>,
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
    /// The command, as an argv array. Element zero is the program.
    pub command: Vec<String>,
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
    /// The job to stop.
    pub job_id: String,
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

#[rmcp::tool_router]
impl Spacedeck {
    /// Per-host reachability, load, memory, disk and GPU snapshot.
    #[rmcp::tool(annotations(read_only_hint = true))]
    async fn fleet_status(
        &self,
        Parameters(args): Parameters<HostsArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let sampler = spacedeck::telemetry::Sampler::new(self.inner.config.defaults.sampler_ttl);
        let samples = sampler
            .sample(
                &self.inner.transport,
                &hosts,
                self.inner.config.defaults.max_concurrent,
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
        let client = JobClient::new(&self.inner.transport);
        let mut candidates = Vec::new();
        for host in &hosts {
            if !require.iter().all(|t| host.tags.iter().any(|h| h == t)) {
                continue;
            }
            match client.occupancy(host).await {
                Ok(occupancy) => candidates.push(json!({
                    "host": host.name,
                    "free": occupancy.free(),
                    "capacity": occupancy.capacity,
                    "tags": host.tags,
                    "gpus": host.gpus,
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

    /// Lifecycle state, placement, timing and `result_line` for jobs.
    #[rmcp::tool(annotations(read_only_hint = true))]
    async fn job_status(
        &self,
        Parameters(args): Parameters<JobStatusArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = JobClient::new(&self.inner.transport);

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
            for host in &hosts {
                let Ok(report) = client.poll(host, std::slice::from_ref(&id)).await else {
                    continue;
                };
                let Some(observation) = report.jobs.iter().find(|j| j.id == id) else {
                    continue;
                };
                let meta = client.meta(host, &id).await.ok();
                return Ok(Json(json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "job_id": id,
                    "host": host.name,
                    "status": observation.reconcile(&report.boot_id).to_string(),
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
    async fn job_logs(
        &self,
        Parameters(args): Parameters<JobLogsArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let id = JobId::parse(&args.job_id)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let client = JobClient::new(&self.inner.transport);
        let offset = args.offset.unwrap_or(0);
        let max_bytes = args.max_bytes.unwrap_or(64 * 1024).min(1024 * 1024);

        for host in &hosts {
            let Ok(report) = client.poll(host, std::slice::from_ref(&id)).await else {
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
        let profile = spacedeck::sync::lookup(&self.inner.config.sync, &args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let expression = profile
            .host_set(&args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let hosts = self.hosts(&expression)?;
        let mut transfers = Vec::new();
        for host in &hosts {
            let transfer = profile
                .transfer(&args.profile, &host.name, &host.addr, true)
                .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
            let outcome = spacedeck::sync::execute(&transfer, &[])
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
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
        if args.command.is_empty() {
            return Err(ErrorData::invalid_params("command is empty", None));
        }
        let hosts = self.hosts(&args.hosts)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let summary = format!(
            "run {:?} on {} host(s): {}",
            args.command.join(" "),
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(
            "run",
            args.plan_token.as_ref(),
            &summary,
            &names,
            json!({"hosts": args.hosts, "command": args.command}),
        )? {
            return Ok(Json(plan));
        }

        let script = spacedeck::Script::new(args.command.clone());
        let options = spacedeck::exec::RunOptions {
            // Lower, never raise: the configured cap is a ceiling that a tool
            // call may choose to stay under.
            max_concurrent: args
                .max_concurrent
                .unwrap_or(self.inner.config.defaults.max_concurrent)
                .min(self.inner.config.defaults.max_concurrent)
                .max(1),
            timeout: args
                .timeout_secs
                .map_or(self.inner.config.defaults.command_timeout, |s| {
                    std::time::Duration::from_secs(s)
                }),
            ..spacedeck::exec::RunOptions::default()
        };
        let results = spacedeck::exec::run(
            &self.inner.transport,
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
                .argv(args.command.clone())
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
            .expand(self.inner.config.limits.max_jobs_per_manifest)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let expression = args
            .hosts
            .clone()
            .unwrap_or_else(|| manifest.manifest.on.clone());
        let hosts = self.hosts(&expression)?;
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
        if let Some(plan) = self.gate(
            "submit",
            args.plan_token.as_ref(),
            &summary,
            &names,
            json!({"manifest": args.manifest, "hosts": expression}),
        )? {
            return Ok(Json(plan));
        }

        let client = JobClient::new(&self.inner.transport);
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
            .unwrap_or(self.inner.config.limits.max_running_per_manifest)
            .min(self.inner.config.limits.max_running_per_manifest);
        let options = DrainOptions {
            max_parallel,
            log_cap_bytes: manifest
                .manifest
                .log_cap_bytes
                .unwrap_or(spacedeck::launch::DEFAULT_LOG_CAP_BYTES),
            poll_interval: schedule::ACTIVE_POLL_INTERVAL,
            max_placements: if drain_all { None } else { Some(max_parallel) },
            wait_for_completion: drain_all,
            ..DrainOptions::default()
        };
        let report = schedule::drain(
            &client,
            &hosts,
            &manifest,
            &planned,
            &options,
            &SilentObserver,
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
            "ok": report.unplaced.is_empty(),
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

    /// Stop a job, killing its whole process group.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    async fn job_cancel(
        &self,
        Parameters(args): Parameters<JobCancelArgs>,
    ) -> Result<Json<Value>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let id = JobId::parse(&args.job_id)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let client = JobClient::new(&self.inner.transport);

        let mut found = None;
        for host in &hosts {
            if let Ok(report) = client.poll(host, std::slice::from_ref(&id)).await {
                if report.jobs.iter().any(|j| j.id == id) {
                    found = Some(host.clone());
                    break;
                }
            }
        }
        let Some(host) = found else {
            return Err(ErrorData::invalid_params(
                format!("no job {id} on any host in that set"),
                None,
            ));
        };

        let summary = format!("cancel job {id} on {}", host.name);
        if let Some(plan) = self.gate(
            "job_cancel",
            args.plan_token.as_ref(),
            &summary,
            std::slice::from_ref(&host.name),
            json!({"job_id": args.job_id}),
        )? {
            return Ok(Json(plan));
        }

        let outcome = client
            .cancel(
                &host,
                &id,
                args.grace_secs
                    .unwrap_or(spacedeck::launch::DEFAULT_KILL_GRACE_SECS),
            )
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        self.record(
            &AuditEntry::new(Face::Mcp, "job_cancel")
                .hosts([host.name.clone()])
                .argv([args.job_id.clone()]),
        );
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "job_id": id,
            "host": host.name,
            "result": format!("{outcome:?}"),
        })))
    }

    /// Execute a named sync profile.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    async fn sync(&self, Parameters(args): Parameters<SyncArgs>) -> Result<Json<Value>, ErrorData> {
        let profile = spacedeck::sync::lookup(&self.inner.config.sync, &args.profile)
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
        if let Some(plan) = self.gate(
            "sync",
            args.plan_token.as_ref(),
            &summary,
            &names,
            json!({"profile": args.profile}),
        )? {
            return Ok(Json(plan));
        }

        let mut results = Vec::new();
        for host in &hosts {
            let transfer = profile
                .transfer(&args.profile, &host.name, &host.addr, false)
                .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
            let outcome = spacedeck::sync::execute(&transfer, &profile.verify)
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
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
        Ok(Json(json!({
            "schema": spacedeck::contract::SCHEMA,
            "profile": args.profile,
            "direction": profile.direction.to_string(),
            "results": results,
        })))
    }
}

#[rmcp::tool_handler]
impl ServerHandler for Spacedeck {
    fn get_info(&self) -> ServerInfo {
        let mut identity = Implementation::from_build_env();
        "spacedeck".clone_into(&mut identity.name);
        spacedeck::VERSION.clone_into(&mut identity.version);
        let mut info = ServerInfo::default();
        info.protocol_version = ProtocolVersion::LATEST;
        info.capabilities = ServerCapabilities::builder().enable_tools().build();
        info.server_info = identity;
        info.instructions = Some(
            "Command deck for a personal compute fleet.\n\n\
                 Mutating tools (run, submit, job_cancel, sync) answer with a plan and a \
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
