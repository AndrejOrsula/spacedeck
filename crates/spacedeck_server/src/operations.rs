//! Shared typed server operations; protocol adapters only wrap their results.
//!
//! Fleet semantics remain in core. These handlers preserve the shared
//! approval, audit, selection and answer projection used by REST and MCP.

use crate::requests::{
    ConfigCheckArgs, CopyArgs, DoctorArgs, FetchArgs, FreeSlotsArgs, GpusIdleArgs, HistoryArgs,
    JobCancelArgs, JobStatusArgs, LedgerArgs, LedgerBy, ListSessionsArgs, NoArgs, PeekBackend,
    PeekSessionArgs, PlansRevokeArgs, ReplayArgs, ResumeArgs, SubmitArgs, SyncArgs, WakeArgs,
};
use crate::state::{FaceError, Grant, ResolvedCancel, Spacedeck};
use crate::{answers, state};
use serde_json::{Value, json};
use spacedeck::audit::{AuditEntry, Replay};
use spacedeck::contract::{ErrorCode, Fold, HostResult, HostStatus, Summary};
use spacedeck::doctor::{Check, Verdict};
use spacedeck::exec::RunOptions;
use spacedeck::gang::{GangPlan, RankRequirement};
use spacedeck::job::{JobId, JobMeta, JobStatus};
use spacedeck::jobs::{
    CancelOutcome, JobClient, JobClientError, ManifestJobs, UnreachableManifestHost,
};
use spacedeck::launch::PollScope;
use spacedeck::ledger::By;
use spacedeck::listing::Retention;
use spacedeck::manifest::{JobPreview, Manifest, ManifestError, ManifestKind};
use spacedeck::ops::{FleetError, GangWatchError, ReadBounds};
use spacedeck::plan::PlanError;
use spacedeck::render::Script;
use spacedeck::run::{RunAuthorityPin, RunId};
use spacedeck::schedule::{Exclusion, JobOutcome};
use spacedeck::session::Backend;
use spacedeck::sync::{SyncError, SyncProfile, Transfer, TransferOutcome};
use spacedeck::token::TokenAuthority;
use spacedeck::wake::WakeError;
use spacedeck::{
    audit, capability, contract, doctor, env, exec, fanout, inventory, job, launch, ledger,
    listing, manifest, ops, plan, ring, schedule, statedir, sync, token, transport, wake,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::string::FromUtf8Error;
use std::sync::Mutex;
use std::{mem, slice};

/// The target-side facts needed to inspect a stored gang during resume.
///
/// Matrix resumption lives in `schedule::find_resumption`. That API quite
/// deliberately rejects gang manifests because a gang is not a matrix. Keep
/// the server adapter's gang path explicit so a partial stored gang cannot be
/// accidentally expanded and launched with a different admission.
struct GangResume {
    found_on: String,
    existing: Vec<(String, JobMeta, JobStatus)>,
    liveness_errors: BTreeMap<(String, JobId), String>,
    admitted_world_size: usize,
    remaining: Vec<RankRequirement>,
    unread_excluded: Vec<String>,
}

struct SelectedGangResumeJobs {
    existing: Vec<(String, JobMeta, JobStatus)>,
    liveness_errors: BTreeMap<(String, JobId), String>,
    unread_excluded: Vec<String>,
}

struct GangResumeValidation {
    world_size: u32,
    remaining: Vec<RankRequirement>,
}

/// Which audit records a history request asks for.
struct HistoryFilter {
    plans: bool,
    actor: String,
    action: Option<String>,
    host: Option<String>,
}

impl HistoryFilter {
    /// Whether a record is one the request asked for.
    fn admits(&self, entry: &AuditEntry) -> bool {
        if !self.plans && entry.plan_only {
            return false;
        }
        if !self.actor.is_empty() && entry.actor != self.actor {
            return false;
        }
        if let Some(action) = &self.action
            && &entry.action != action
        {
            return false;
        }
        if let Some(host) = &self.host
            && !entry.hosts.iter().any(|h| h == host)
        {
            return false;
        }
        true
    }
}

struct TransferRequest<'a> {
    verb: &'static str,
    profile: &'a SyncProfile,
    expression: &'a str,
    plan_token: Option<&'a str>,
    plan_only: bool,
    argv: Vec<String>,
    payload: Value,
}

struct MatrixResumeContext<'a, 'client> {
    client: &'a JobClient<'client>,
    authority: &'a TokenAuthority,
    args: &'a ResumeArgs,
    found: schedule::CoordinatedResumption,
    expression: &'a str,
    authority_pin: &'a RunAuthorityPin,
    catalog_run_ids: &'a [RunId],
}

struct PreparedServerSubmission {
    authority: TokenAuthority,
    prepared: schedule::PreparedSubmission,
    names: Vec<String>,
    expression: String,
    total: usize,
    command_previews: Vec<JobPreview>,
    submit_options: schedule::SubmitOptions,
    run_id: RunId,
    manifest_fingerprint: String,
    approval_config: Value,
    approval_targets: Value,
    approval_authority_pin: RunAuthorityPin,
}

struct MatrixResumeApproval<'a, 'client> {
    client: &'a JobClient<'client>,
    authority: &'a TokenAuthority,
    args: &'a ResumeArgs,
    run_id: &'a RunId,
    inner: &'a schedule::Resumption,
    expression: &'a str,
    authority_pin: &'a RunAuthorityPin,
    catalog_run_ids: &'a [RunId],
    command_previews: Vec<JobPreview>,
    names: Vec<String>,
    summary: String,
    resume_options: schedule::SubmitOptions,
}

struct MatrixResumeExecution<'a, 'client> {
    client: &'a JobClient<'client>,
    authority: &'a TokenAuthority,
    args: &'a ResumeArgs,
    found: schedule::CoordinatedResumption,
    expression: &'a str,
    names: Vec<String>,
    resume_options: schedule::SubmitOptions,
}

struct ReplayRunRequest<'a> {
    args: &'a ReplayArgs,
    entry: &'a AuditEntry,
    expression: &'a str,
    command: &'a [String],
    cwd: Option<String>,
    env: &'a [String],
    script: Option<PathBuf>,
}

struct PreparedReplayRun {
    hosts: Vec<spacedeck::Host>,
    reserved: Vec<Exclusion>,
    names: Vec<String>,
    script_argv: Vec<String>,
    script_body: Option<String>,
    rendered: Script,
    options: RunOptions,
}

impl Spacedeck {
    /// The GPUs the telemetry ring saw idle for a whole window.
    ///
    /// What `gpus --idle` answers, from the same ring and the same rule: a
    /// card counts as idle only when every sample in the window is at or under
    /// the threshold, so one busy minute disqualifies it. A host the sweep
    /// could not reach contributes no samples and therefore no verdict — the
    /// `samples` count is what says whether a row rests on anything.
    pub(crate) async fn gpus_idle_operation(
        &self,
        args: GpusIdleArgs,
    ) -> Result<answers::GpusIdle, FaceError> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let raw = args.window.as_deref().unwrap_or("1h");
        let window = inventory::parse_duration(raw).ok_or_else(|| {
            FaceError::refused_with_data(
                format!("could not read {raw:?} as a duration; try \"30m\", \"2h\" or \"90s\""),
                None,
            )
        })?;
        let threshold = args.threshold.unwrap_or(ring::DEFAULT_IDLE_THRESHOLD);
        // Read the same ring the process's sampler writes. Re-discovering it
        // here made an injected/test ring invisible and, in production, let a
        // server answer from a different state root than its fleet sweep.
        let sampler = self.sampler();
        let ring = sampler.ring().cloned().ok_or_else(|| {
            FaceError::refused_with_data(
                "the telemetry ring is off (`defaults.ring_samples = 0`) or there is no \
                 state directory, so there is nothing to judge idleness from",
                None,
            )
        })?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let window_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
        let now = ring::now_unix_ms();
        let report = self
            .run_blocking(move || ring::idle_over_result(&ring, &names, window_ms, threshold, now))
            .await
            .map_err(|error| FaceError::internal_with_data(error, None))?
            .map_err(|error| FaceError::internal_with_data(error.to_string(), None))?;
        Ok(answers::GpusIdle {
            schema: answers::schema(),
            window_s: window.as_secs(),
            idle_threshold_pct: threshold,
            results: report.hosts,
            // A damaged ring file makes every verdict above rest on less than
            // it says. The CLI says so on stderr; a tool has no stderr, so it
            // is a field.
            skipped_lines: report.skipped,
        })
    }

    /// Why this machine cannot do what it is being asked to do.
    ///
    /// The same report `spacedeck doctor` prints, from the same checks: the
    /// state directory and whether `$HOME` is shared, the SSH agent, the
    /// audit trail, the counter, the ring, the ledger, the plan store, and —
    /// unless `probe` is false — every host as the first-contact probe
    /// measures it. An agent that is refused by a host should be able to ask
    /// why without a human reading a terminal.
    pub(crate) async fn doctor_operation(
        &self,
        args: DoctorArgs,
    ) -> Result<answers::Doctor, FaceError> {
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
        let mut checks = vec![Check::ok("config", inventory_summary)];
        let local = self
            .run_blocking(move || doctor::local_checks_with_stores(Some(&config), &stores))
            .await
            .map_err(|error| FaceError::internal_with_data(error, None))?;
        checks.extend(local);
        if args.probe.unwrap_or(true) {
            let hosts = self.hosts("@all")?;
            checks.extend(
                doctor::host_checks(
                    self.transport(),
                    &hosts,
                    self.config().defaults.max_concurrent.max(1),
                )
                .await,
            );
        } else {
            checks.push(Check::ok(
                "hosts",
                "not probed (`probe: false`); `config_check` or `doctor` without it measures them",
            ));
        }
        let worst = doctor::worst(&checks);
        let counted = |want: Verdict| checks.iter().filter(|c| c.verdict == want).count();
        let summary = answers::VerdictCounts {
            ok: counted(Verdict::Ok),
            warn: counted(Verdict::Warn),
            fail: counted(Verdict::Fail),
        };
        Ok(answers::Doctor {
            schema: answers::schema(),
            ok: worst == Verdict::Ok,
            worst,
            checks,
            summary,
        })
    }

    /// Who ran what, where, and for how long, over the last few days.
    ///
    /// The totals `spacedeck ledger` prints, from the same file: the ledger is
    /// written by whichever client watched a job to its end, so it is
    /// a record of observed work rather than of every job ever placed.
    pub(crate) async fn ledger_operation(
        &self,
        args: LedgerArgs,
    ) -> Result<answers::LedgerAnswer, FaceError> {
        let chosen = args.by.unwrap_or_default();
        let by = match chosen {
            LedgerBy::Manifest => By::Manifest,
            LedgerBy::Actor => By::Actor,
            LedgerBy::Host => By::Host,
        };
        let days = args.days.unwrap_or(ledger::DEFAULT_DAYS);
        let ledger = self.ledger_store().cloned().ok_or_else(|| {
            FaceError::refused_with_data(
                "this server has no selected ledger state, so there is no ledger to read",
                None,
            )
        })?;
        let ledger_path = ledger.path().display().to_string();
        let now = ring::now_unix_ms();
        let read = self
            .run_blocking(move || ledger.read_counted(now, days))
            .await
            .map_err(|error| FaceError::internal_with_data(error, None))?
            .map_err(|error| {
                FaceError::internal_with_data(
                    format!("could not read {ledger_path}: {error}"),
                    None,
                )
            })?;
        Ok(answers::LedgerAnswer {
            schema: answers::schema(),
            days,
            by: chosen.as_str().to_owned(),
            totals: ledger::tally(&read.entries, by),
            jobs: read.entries.len(),
            skipped_lines: read.skipped,
        })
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
    pub(crate) async fn free_slots_operation(
        &self,
        args: FreeSlotsArgs,
    ) -> Result<answers::FreeSlots, FaceError> {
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
            BTreeMap::new()
        };

        // Filtered first, then asked all at once. The filters are local — tags
        // come from the inventory and memory from the sweep above — so nothing
        // here needs a round trip to decide, and a host that survives them is a
        // host worth dialling in parallel with the others. Serially, an
        // unreachable machine cost its full `connect_timeout` before the next
        // was tried, which is the same arithmetic that made the CLI's
        // `status --free` take 3.0s where it now takes 1.24s.
        let eligible: Vec<spacedeck::Host> = hosts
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
            .cloned()
            .collect();

        let read = ops::capacity(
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
        Ok(answers::FreeSlots {
            schema: answers::schema(),
            candidates,
        })
    }

    /// Terminal sessions per host: who is working where, and on what.
    ///
    /// Sessions are a person's interactive presence, not spacedeck jobs. This
    /// is how an agent answers "is somebody already on that machine" before
    /// asking for its GPUs.
    pub(crate) async fn list_sessions_operation(
        &self,
        args: ListSessionsArgs,
    ) -> Result<answers::Sessions, FaceError> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = self.job_client();

        // The sweep is the core's, fanned out there: asked one at a time, an
        // unreachable host put its whole `connect_timeout` in series with the
        // rest. What is left here is the filter this face offers and the
        // envelope it answers in. Each host is bounded by the read-sweep
        // deadline, so a wedged multiplexer is one unreachable host rather than
        // a request that never answers.
        let sweep = ops::sessions(
            &client,
            &hosts,
            self.config().defaults.max_concurrent.max(1),
            self.config().defaults.telemetry_timeout,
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
        let ListingVerdict { ok, code, error } =
            listing_verdict("session", hosts.len(), sweep.unreachable);
        let mut unreachable: Vec<answers::CancelUnreachable> = sweep
            .unreachable_hosts
            .into_iter()
            .map(|host| answers::CancelUnreachable {
                host: host.host,
                error: host.error,
                retryable: host.retryable,
            })
            .collect();
        unreachable.sort_by(|a, b| a.host.cmp(&b.host));
        Ok(answers::Sessions {
            schema: answers::schema(),
            ok,
            code,
            error,
            sessions,
            unreachable,
            summary,
        })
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
    pub(crate) async fn peek_session_operation(
        &self,
        args: PeekSessionArgs,
    ) -> Result<answers::Peek, FaceError> {
        let hosts = self.hosts(&args.host)?;
        let host = hosts.first().ok_or_else(|| {
            FaceError::coded(
                ErrorCode::MatchedNothing,
                format!("{} matched no host", args.host),
            )
        })?;
        let hint = args.backend.map(|backend| match backend {
            PeekBackend::Tmux => Backend::Tmux,
            PeekBackend::Zellij => Backend::Zellij,
        });

        let client = self.job_client();
        // Resolved by listing rather than by making the caller name a
        // multiplexer: an agent knows the session name it was told about.
        // Both halves are the core's, so all three faces resolve it the same
        // way and the pane is decoded once.
        let peek = ops::peek_session(
            &client,
            host,
            &args.session,
            hint,
            args.lines.unwrap_or(ops::DEFAULT_PEEK_LINES),
            self.config().defaults.telemetry_timeout,
        )
        .await
        .map_err(fleet_error)?;
        Ok(answers::Peek {
            schema: answers::schema(),
            host: peek.host,
            session: peek.session,
            backend: peek.backend.as_str().to_owned(),
            text: peek.text,
        })
    }

    /// Lifecycle state, placement, timing and `result_line` for jobs.
    pub(crate) async fn job_status_operation(
        &self,
        args: JobStatusArgs,
    ) -> Result<answers::JobStatus, FaceError> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = self.job_client();

        if let Some(gang_id) = &args.gang_id {
            return self.gang_job_status(&client, &hosts, gang_id).await;
        }

        if let Some(manifest_id) = &args.manifest_id {
            return self.manifest_job_status(&client, &hosts, manifest_id).await;
        }

        if let Some(raw) = &args.job_id {
            return self.single_job_status(&client, &hosts, raw).await;
        }

        // The core listing, like every other face. This branch asked
        // the hosts one at a time, so a fleet with nine machines down paid nine
        // connect timeouts in sequence before an agent got an answer — and it
        // returned them unsorted, where the CLI sorted by id. The retention
        // sweep travels with the listing, which is how an agent-only
        // operator collects finished job directories at all.
        let listing = listing::list_jobs_within(
            &client,
            &hosts,
            PollScope::Active,
            self.config().defaults.max_concurrent.max(1),
            Retention::Days(self.config().defaults.job_retention_days),
            self.config().token_authority.as_ref(),
            self.inventory().hosts(),
            self.config().defaults.telemetry_timeout,
        )
        .await;
        let active = listing
            .rows
            .iter()
            .map(|row| answers::ActiveJobRow {
                host: row.host.clone(),
                job_id: row.job_id.clone(),
                status: row.status.to_string(),
                run_id: row.run_id.as_ref().map(|run_id| run_id.as_str().to_owned()),
                liveness_error: row.liveness_error.clone(),
            })
            .collect();
        let ListingVerdict { ok, code, error } =
            listing_verdict("job", hosts.len(), listing.unreachable.len());
        // Named, as the gang and manifest answers name theirs: a count said
        // that hosts were missing and not which. The core listing
        // keeps the order it asked in, so the sort is this answer's.
        let mut unreachable_hosts: Vec<String> = listing
            .unreachable
            .iter()
            .map(|unreachable| unreachable.host.clone())
            .collect();
        unreachable_hosts.sort();
        Ok(answers::JobStatus::Active(answers::ActiveJobs {
            schema: answers::schema(),
            ok,
            code,
            error,
            active,
            // What `GET /api/v1/jobs` has always carried and this dropped, so
            // an agent saw an empty list that looked complete.
            unreachable: listing.unreachable.len(),
            unreachable_hosts,
            prune_failed: listing.prune_failed,
        }))
    }

    async fn gang_job_status(
        &self,
        client: &JobClient<'_>,
        hosts: &[spacedeck::Host],
        gang_id: &str,
    ) -> Result<answers::JobStatus, FaceError> {
        // The MCP spec asks for this and for "the supervision state" beside it. Ranks
        // are matched on the gang id the launch recorded, falling back to
        // the manifest name for a gang launched before that was written.
        //
        // Each host's poll and its ranks' metadata reads share one
        // `telemetry_timeout`, so a host that stalls after the handshake is
        // one unreachable host rather than a request held forever. A host
        // past its deadline contributes no ranks: a partial rank list would
        // read as the gang's whole share on it.
        let deadline = self.config().defaults.telemetry_timeout;
        let concurrency = self.config().defaults.max_concurrent.max(1);
        let gang_label = job::poll_label(gang_id);
        // Pushed in a loop, not mapped through a closure: a closure-built
        // future is not provably `Send` for every lifetime the served tool
        // router needs.
        let mut reads = Vec::with_capacity(hosts.len());
        for host in hosts {
            reads.push(transport::within(
                &host.name,
                deadline,
                gang_ranks_on(client, host, gang_label.as_deref()),
            ));
        }
        let read = fanout::buffered(reads, concurrency).await;

        let mut ranks = Vec::new();
        let mut unreachable_hosts = Vec::new();
        for (host, result) in hosts.iter().zip(read) {
            // Counted, not skipped: a rank list with the down host's ranks
            // silently missing read as the whole gang.
            match result {
                Ok(host_ranks) => ranks.extend(host_ranks),
                Err(_) => unreachable_hosts.push(host.name.clone()),
            }
        }
        ranks.sort_by_key(|r| r.rank);
        unreachable_hosts.sort();
        Ok(answers::JobStatus::Gang(answers::GangStatus {
            schema: answers::schema(),
            gang_id: gang_id.to_owned(),
            ranks,
            unreachable: unreachable_hosts.len(),
            unreachable_hosts,
            // Supervision is a property of a live client, not of the gang.
            // Nothing here is attached, so saying anything else
            // would be a promise this face cannot keep — a gang submitted
            // over `mcp --stdio` goes unsupervised when the conversation
            // ends, and `on_worker_exit` is not enforced.
            supervision: "unsupervised".to_owned(),
        }))
    }

    async fn manifest_job_status(
        &self,
        client: &JobClient<'_>,
        hosts: &[spacedeck::Host],
        manifest_id: &str,
    ) -> Result<answers::JobStatus, FaceError> {
        // Counted, so a host that could not be read is said rather than
        // skipped: the lenient read answered an empty list that looked
        // complete while the only host running the manifest was down.
        // Still an answer, not a refusal — this is a listing, and
        // the jobs that were read are worth having.
        //
        // Each host is read under its own `telemetry_timeout`. The core read
        // is fleet-wide with no deadline, so it is asked one host at a time
        // and the hosts are fanned out here: a host that stalls is named
        // unreachable (`ReadTimedOut`) and every other host's jobs survive.
        // Its read is a poll plus metadata reads, so abandoning it is safe.
        let deadline = self.config().defaults.telemetry_timeout;
        let concurrency = self.config().defaults.max_concurrent.max(1);
        let mut reads = Vec::with_capacity(hosts.len());
        for host in hosts {
            reads.push(transport::within(
                &host.name,
                deadline,
                manifest_jobs_on(client, host, manifest_id),
            ));
        }
        let mut read = ManifestJobs::default();
        // `buffered` keeps the hosts' order, which `jobs` promises.
        let results = fanout::buffered(reads, concurrency).await;
        for (host, result) in hosts.iter().zip(results) {
            match result {
                Ok(one) => {
                    read.jobs.extend(one.jobs);
                    read.unreachable.extend(one.unreachable);
                    read.unreadable.extend(one.unreadable);
                    read.liveness_errors.extend(one.liveness_errors);
                }
                Err(error) => read.unreachable.push(UnreachableManifestHost {
                    host: host.name.clone(),
                    error,
                }),
            }
        }
        // The order the fleet-wide read sorts these into.
        read.unreachable.sort_by(|a, b| a.host.cmp(&b.host));
        read.unreadable
            .sort_by(|a, b| (&a.host, &a.job_id).cmp(&(&b.host, &b.job_id)));
        let unreachable_hosts = read.unreachable_hosts();
        Ok(answers::JobStatus::Manifest(answers::ManifestStatus {
            schema: answers::schema(),
            manifest_id: manifest_id.to_owned(),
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
                .map(|job| answers::ManifestJobRow {
                    host: job.host.clone(),
                    job_id: job.meta.job_id.clone(),
                    run_id: job
                        .meta
                        .run_id
                        .as_ref()
                        .map(|run_id| run_id.as_str().to_owned()),
                    tag: job.meta.tag.clone(),
                    axes: job.meta.axes.clone(),
                    status: job.status.to_string(),
                    liveness_error: read
                        .liveness_error(&job.host, &job.meta.job_id)
                        .map(str::to_owned),
                })
                .collect(),
        }))
    }

    async fn single_job_status(
        &self,
        client: &JobClient<'_>,
        hosts: &[spacedeck::Host],
        raw: &str,
    ) -> Result<answers::JobStatus, FaceError> {
        let id =
            JobId::parse(raw).map_err(|e| FaceError::refused_with_data(e.to_string(), None))?;
        let bounds = ReadBounds::of(self.config());
        match ops::lookup_job(client, hosts, &id, bounds).await {
            spacedeck::ops::JobLookup::Found { location, .. } => {
                let host = location.host;
                // The record and the result line share one deadline, the
                // lookup's: a host that answered the poll and then
                // stalled is a typed unavailable host, not a request held
                // open. Within the deadline a record that cannot be read
                // stays absent and a missing outcome stays empty, as before.
                let reads = async {
                    let meta = client.meta(host, &id).await.ok();
                    // The result line and the timings the supervisor wrote at
                    // exit. This tool's own doc comment has always promised
                    // them, and the architecture names this return alongside `job --json`
                    // as where the result line is surfaced.
                    let outcome = client.outcome(host, &id).await.unwrap_or_default();
                    Ok::<_, JobClientError>((meta, outcome))
                };
                let (meta, outcome) = transport::within(&host.name, bounds.deadline, reads)
                    .await
                    .map_err(state::coordinated_job_client_error)?;
                let telemetry_context = self
                    .job_telemetry_context(
                        &host.name,
                        outcome.started_at.clone(),
                        outcome.ended_at.clone(),
                    )
                    .await;
                Ok(answers::JobStatus::One(Box::new(answers::JobDetail {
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
                })))
            }
            spacedeck::ops::JobLookup::NotFound { .. } => Err(FaceError::coded(
                ErrorCode::NotFound,
                format!("no job {id} on any host in that set"),
            )),
            spacedeck::ops::JobLookup::Unavailable { evidence } => {
                let error = evidence.unavailable_error(id.as_str());
                Err(FaceError::internal_with_data(
                    error.message,
                    Some(serde_json::json!({
                        "code": ErrorCode::Unreachable,
                        "kind": error.kind,
                        "host": error.host,
                        "retryable": error.retryable,
                        "lookup": evidence,
                    })),
                ))
            }
        }
    }

    /// Send local files to a host set, without a profile.
    ///
    /// The one-off half of `sync`: a model file to every Queue, where writing
    /// a `[sync.<name>]` block first would be ceremony. It builds the same
    /// profile type in memory and hands it to the same transfer, so the bytes
    /// move exactly as a written profile's would.
    pub(crate) async fn copy_operation(
        &self,
        args: CopyArgs,
    ) -> Result<answers::Gated<answers::Transfers>, FaceError> {
        let mut profile = SyncProfile::copy(&args.hosts, args.sources.clone(), &args.destination);
        profile.exclude = args.exclude.clone().unwrap_or_default();
        profile.mkpath = args.mkpath;
        let mut command_args = args.sources.clone();
        command_args.push(args.destination.clone());
        self.transfer_once(TransferRequest {
            verb: "copy",
            profile: &profile,
            expression: &args.hosts,
            plan_token: args.plan_token.as_deref(),
            plan_only: args.plan.unwrap_or(false),
            argv: command_args,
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
    pub(crate) async fn fetch_operation(
        &self,
        args: FetchArgs,
    ) -> Result<answers::Gated<answers::Transfers>, FaceError> {
        let mut profile = SyncProfile::fetch(&args.hosts, &args.remote, &args.into);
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
    /// local send is attempted whenever the wake goes ahead; `via` names peers
    /// to send it from as well, for a fleet this machine has no broadcast
    /// route to. Each relay is checked first, within the connect timeout, and
    /// the first unusable one refuses the wake with nothing sent.
    pub(crate) async fn wake_operation(
        &self,
        args: WakeArgs,
    ) -> Result<answers::Gated<answers::Wake>, FaceError> {
        let hosts = self.hosts(&args.hosts)?;
        let packets = wake::packets_for(&hosts).map_err(|e| wake_error(&e))?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let relays = self.wake_relays(args.via.as_deref())?;
        let relay_options = RunOptions::for_contact(&self.config().defaults);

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
            return Ok(answers::Gated::Plan(plan));
        }

        self.send_wake(&args, &packets, &relays, &relay_options, &names)
            .await
            .map(answers::Gated::Done)
    }

    /// The relay hosts a wake goes through, refused when one is outside its
    /// window.
    fn wake_relays(&self, via: Option<&str>) -> Result<Vec<spacedeck::Host>, FaceError> {
        let relays = match via {
            Some(via) => self.exec_hosts(via)?,
            None => Vec::new(),
        };
        // Before the plan as well as the send: a relay outside its window
        // would refuse the confirmed wake anyway.
        if let Some(refusal) = schedule::window_refusal_now(&relays) {
            return Err(FaceError::coded(ErrorCode::NoEligibleHost, refusal));
        }
        Ok(relays)
    }

    /// Sends a confirmed wake: the relays checked, the local broadcast, the
    /// audit record, then the relays asked to send.
    async fn send_wake(
        &self,
        args: &WakeArgs,
        packets: &[wake::Packet],
        relays: &[spacedeck::Host],
        relay_options: &RunOptions,
        names: &[String],
    ) -> Result<answers::Wake, FaceError> {
        // Every relay is asked what it can run before anything is sent, the
        // local broadcast included: an unusable relay sends nothing at all.
        let checked = match &args.via {
            Some(_via) => Some(
                wake::check_relays(self.transport(), relays, relay_options)
                    .await
                    .map_err(|e| wake_error(&e))?,
            ),
            None => None,
        };
        let local = wake::send_locally(packets);

        // Packets have left this machine whatever the relays do, so the trail
        // records the wake before the relays are asked: a request dropped
        // while they answer, or a relay failure, cannot leave it unrecorded.
        self.record(
            &AuditEntry::new(self.face(), "wake")
                .on(&args.hosts)
                .hosts(names.to_vec())
                .argv(
                    args.via
                        .iter()
                        .flat_map(|v| ["--via".to_owned(), v.clone()]),
                ),
        );
        let relayed = match &checked {
            Some(checked) => checked
                .send(self.transport(), packets, relay_options)
                .await
                .map_err(|e| FaceError::refused_with_data(e.to_string(), None))?,
            None => Vec::new(),
        };
        let relayed_summary = Summary::of(&relayed);
        Ok(answers::Wake {
            schema: answers::schema(),
            ok: wake_went_out(args.via.is_some(), &local, &relayed, &relayed_summary),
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
        })
    }

    /// The half `copy` and `fetch` share: check, gate, transfer, record.
    ///
    /// A one-off goes through the same `execute_all` a named profile does, so
    /// there is one transfer implementation on this face as there is on the
    /// command line.
    async fn transfer_once(
        &self,
        request: TransferRequest<'_>,
    ) -> Result<answers::Gated<answers::Transfers>, FaceError> {
        let TransferRequest {
            verb,
            profile,
            expression,
            plan_token,
            plan_only,
            argv,
            payload: request_payload,
        } = request;
        let hosts = self.one_off_transfer_hosts(profile, verb, expression)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();

        // Construct the exact transfers before the approval gate. Besides
        // making the later execution reuse one construction, this binds the
        // local/SSH route and the canonical local paths into the private
        // approval payload. A host alias or backend change cannot confirm a
        // token for a different rsync invocation.
        let transfers = planned_transfers(profile, verb, &hosts)?;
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
            return Ok(answers::Gated::Plan(plan));
        }

        let outcomes = sync::execute_all(
            &transfers,
            &profile.verify,
            self.config().defaults.max_concurrent.max(1),
        )
        .await
        .map_err(|e| FaceError::internal_with_data(e.to_string(), None))?;

        let results = transfer_results(&hosts, &transfers, &outcomes);
        self.record(
            &AuditEntry::new(self.face(), verb)
                .on(expression)
                .hosts(names.clone())
                .argv(argv),
        );
        Ok(answers::Gated::Done(answers::Transfers {
            schema: answers::schema(),
            // Scored as `sync` scores it: a source missing beside one that is not.
            ok: sync_counts(&outcomes).failed == 0,
            direction: profile.direction.to_string(),
            transfers: results,
        }))
    }

    /// The hosts a valid one-off transfer goes to, refused when the profile
    /// cannot give each of them its own destination.
    fn one_off_transfer_hosts(
        &self,
        profile: &SyncProfile,
        verb: &str,
        expression: &str,
    ) -> Result<Vec<spacedeck::Host>, FaceError> {
        profile
            .validate(verb)
            .map_err(|e| FaceError::refused_with_data(e.to_string(), None))?;
        let hosts = self.hosts(expression)?;
        profile
            .check_one_destination_per_host(hosts.len())
            .map_err(|e| FaceError::refused_with_data(e.to_string(), None))?;
        Ok(hosts)
    }

    /// Queue a manifest's jobs onto the fleet.
    ///
    /// `idempotency_token` is required rather than optional: an agent that
    /// retries after a timeout is the ordinary case, and without a token the
    /// retry launches a second copy of work that is already running.
    pub(crate) async fn submit_operation(
        &self,
        args: SubmitArgs,
    ) -> Result<answers::Gated<answers::Submit>, FaceError> {
        let prepared = self.prepare_server_submission(&args).await?;
        if let Some(plan) = self.plan_server_submission(&args, &prepared)? {
            return Ok(answers::Gated::Plan(plan));
        }
        self.execute_submission(
            &prepared.prepared,
            &prepared.submit_options,
            prepared.names,
            prepared.expression,
            prepared.total,
            &prepared.authority,
        )
        .await
    }

    async fn prepare_server_submission(
        &self,
        args: &SubmitArgs,
    ) -> Result<PreparedServerSubmission, FaceError> {
        refuse_unbound_submit(args)?;
        // Resolve the configured authority before parsing or resolving the
        // requested manifest. A planned or submitted operation must never
        // exist without the explicit absolute root that owns its run catalog.
        let (authority, _) = self.require_run_authority()?;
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
        .map_err(|e| FaceError::refused_with_data(e.to_string(), None))?;
        let names: Vec<String> = prepared.hosts().iter().map(|h| h.name.clone()).collect();
        let expression = prepared.manifest().manifest.on.clone();
        let total = submission_total(&prepared);
        let command_previews = submission_command_previews(&prepared)
            .map_err(|error| FaceError::refused_with_data(error.to_string(), None))?;
        let drain_all = args.drain.unwrap_or(false);
        let mut submit_options =
            self.submit_options(Some(args.idempotency_token.clone()), drain_all);
        submit_options.run_id = parse_run_selector(args.run_id.as_deref())?;
        // Initial submits have no caller selector and preview the token-derived
        // identity. A confirmation already carries the identity bound by its
        // plan; let the approval gate consume or refuse that request before the
        // coordinated submit path validates it against the idempotency token.
        let run_id = planned_run_id(&prepared, &submit_options)?;
        submit_options.run_id = Some(run_id.clone());
        let effective_manifest_fingerprint = prepared
            .manifest()
            .effective_fingerprint()
            .map_err(|e| FaceError::refused_with_data(e.to_string(), None))?;
        let approval_config = self.approval_config();
        let approval_targets = self.approval_targets(prepared.hosts());
        // Bind approvals to the freshly measured physical authority. A stable
        // token authority name alone does not prove that its target root, UID,
        // or transport endpoint still identifies the same run catalog.
        let client = self.job_client();
        let approval_authority_pin = client
            .measure_run_authority_pin(Some(&authority), self.inventory().hosts())
            .await
            .map_err(FaceError::from)?;
        Ok(PreparedServerSubmission {
            authority,
            prepared,
            names,
            expression,
            total,
            command_previews,
            submit_options,
            run_id,
            manifest_fingerprint: effective_manifest_fingerprint,
            approval_config,
            approval_targets,
            approval_authority_pin,
        })
    }

    fn plan_server_submission(
        &self,
        args: &SubmitArgs,
        submission: &PreparedServerSubmission,
    ) -> Result<Option<answers::PlanRequired>, FaceError> {
        // The plan names the job set, not the placement: placement is
        // recomputed at drain time by design, and implying host-level approval
        // would be a promise this cannot keep.
        let mut summary = format!(
            "submit {} manifest {:?} as run {}: {} job(s), placed among {} candidate host(s) ({}). \
             Placement is chosen at drain time, so this approves the job set rather \
             than a host assignment.",
            match submission.prepared.kind() {
                ManifestKind::Matrix => "matrix",
                ManifestKind::Gang => "gang",
            },
            submission.prepared.manifest().manifest.name,
            submission.run_id.as_str(),
            submission.total,
            submission.names.len(),
            submission.names.join(", ")
        );
        manifest::append_command_previews(&mut summary, &submission.command_previews);
        if let Some(plan) = self.gate_with_plan(
            &crate::state::Gate {
                face: self.face(),
                action: "submit",
                token: args.plan_token.as_deref(),
                summary: &summary,
                on: &submission.expression,
                argv: vec![
                    submission.prepared.manifest().manifest.name.clone(),
                    submission.run_id.as_str().to_owned(),
                ],
                hosts: &submission.names,
                payload: json!({
                    "manifest_id": submission.prepared.manifest().manifest.name.clone(),
                    "run_id": submission.run_id.as_str(),
                    "manifest_digest": submission.manifest_fingerprint,
                    "kind": match submission.prepared.kind() {
                        ManifestKind::Matrix => "matrix",
                        ManifestKind::Gang => "gang",
                    },
                    "hosts": submission.expression.clone(),
                    "drain": submission.submit_options.drain_to_completion,
                    "idempotency_token": args.idempotency_token.clone(),
                    "max_parallel": submission.prepared.max_parallel(),
                    "allow_degraded": submission.submit_options.allow_degraded,
                    "retention_days": submission.submit_options.retention_days,
                    "concurrency": submission.submit_options.concurrency,
                    "env_passthrough": submission.submit_options.env_passthrough.clone(),
                    "max_tenants": submission.submit_options.max_tenants,
                    "config": submission.approval_config,
                    "targets": submission.approval_targets,
                    "authority": submission.approval_authority_pin,
                }),
                plan_only: false,
            },
            args.plan.unwrap_or(false),
        )? {
            let mut plan = plan;
            plan.run_id = Some(submission.run_id.as_str().to_owned());
            plan.jobs.clone_from(&submission.command_previews);
            return Ok(Some(plan));
        }
        Ok(None)
    }

    async fn execute_submission(
        &self,
        prepared: &schedule::PreparedSubmission,
        submit_options: &schedule::SubmitOptions,
        names: Vec<String>,
        expression: String,
        total: usize,
        authority: &TokenAuthority,
    ) -> Result<answers::Gated<answers::Submit>, FaceError> {
        let drain_all = submit_options.drain_to_completion;
        let client = self.job_client();
        let warnings = DrainWarnings::default();
        let warn = |message: &str| warnings.report(message);
        let submitted = schedule::submit_prepared_with_run_authority(
            &client,
            prepared,
            submit_options,
            authority,
            self.inventory().hosts(),
            &schedule::Recorder::for_manifest(&prepared.manifest().manifest.name)
                .with_ledger(self.ledger_store().cloned())
                .with_job_done(self.config().hooks.job_done.clone())
                .reporting_to(&warn),
        )
        .await
        .map_err(submit_error)?;
        let run_id = submitted.run_id.as_str().to_owned();
        let submitted = submitted.outcome;

        let (finished, running, unplaced, ok, note) = match submitted {
            schedule::SubmittedSubmission::AlreadyDone { owner } => {
                return Ok(answers::Gated::Done(answers::Submit::Already(
                    answers::AlreadySubmitted {
                        schema: answers::schema(),
                        ok: true,
                        idempotent: true,
                        manifest_id: owner,
                        run_id,
                        note: "this idempotency token was already used; nothing was submitted"
                            .to_owned(),
                    },
                )));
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
                .argv([prepared.manifest().manifest.name.clone(), run_id.clone()]),
        );
        Ok(answers::Gated::Done(answers::Submit::Placed(Box::new(
            answers::Submitted {
                schema: answers::schema(),
                // A failed job counts. This asked only whether everything was
                // *placed*, so a drain in which every job ran and every job
                // exited non-zero came back `ok: true` — while the CLI, over
                // the same core and the same report, called it a failure. Two
                // faces are allowed to say different things; they are not
                // allowed to disagree about whether the work succeeded.
                ok,
                manifest_id: prepared.manifest().manifest.name.clone(),
                run_id,
                total,
                finished,
                running,
                unplaced,
                note: warnings.onto_note(note),
            },
        ))))
    }

    /// Whether each host can carry detached jobs, and what it is missing.
    ///
    /// The `config check` verb, which had no tool at all — so an agent could
    /// place work on a host and only then discover that it has no `setsid`, or
    /// push to one that has no `rsync`. Read-only, and it answers before a
    /// transfer rather than during one.
    pub(crate) async fn config_check_operation(
        &self,
        args: ConfigCheckArgs,
    ) -> Result<answers::ConfigCheck, FaceError> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let reports = capability::probe_all(
            self.transport(),
            &hosts,
            self.config().defaults.max_concurrent.max(1),
        )
        .await;
        Ok(answers::ConfigCheck {
            schema: answers::schema(),
            hosts: reports,
        })
    }

    /// What was run against this fleet, newest first.
    ///
    /// Reads the audit log rather than a second store: every mutating action is
    /// already one line there, and the design guarantees no secret is, because values
    /// that must not be readable travel as channel data and never enter argv.
    /// The question it answers is "what did I run on that host yesterday",
    /// which an agent otherwise has no way to ask at all.
    pub(crate) async fn history_operation(
        &self,
        args: HistoryArgs,
    ) -> Result<answers::HistoryAnswer, FaceError> {
        let Some(log) = self.audit_log() else {
            return Ok(answers::HistoryAnswer::None(answers::NoHistory {
                schema: answers::schema(),
                records: Vec::new(),
                note: "this server records no audit trail, so it has no history".to_owned(),
            }));
        };
        let log = log.clone();
        let plans = args.plans.unwrap_or(false);
        let limit = args.limit.unwrap_or(20).min(200);
        let actor = if args.all_actors.unwrap_or(false) {
            String::new()
        } else {
            audit::current_actor()
        };
        let filter = HistoryFilter {
            plans,
            actor,
            action: args.action,
            host: args.host,
        };
        let read = self
            .run_blocking(move || log.read_counted(limit, &|entry| filter.admits(entry)))
            .await
            .map_err(|error| FaceError::internal_with_data(error, None))?
            .map_err(|error| FaceError::internal_with_data(error.to_string(), None))?;
        Ok(answers::HistoryAnswer::Records(answers::History {
            schema: answers::schema(),
            records: read.entries,
            skipped_lines: read.skipped,
        }))
    }

    /// The plan tokens this fleet has minted and not yet consumed.
    ///
    /// An agent that issued a plan and changed its mind had no way to see it,
    /// let alone withdraw it — so the token sat until it expired, still able to
    /// authorise the call.
    pub(crate) async fn plans_list_operation(
        &self,
        NoArgs {}: NoArgs,
    ) -> Result<answers::PlansList, FaceError> {
        // The scan reads and may delete every file in the store, on a state
        // root that allows to be a slow or networked `$HOME`. On the
        // async worker that is a stalled runtime thread rather than a slow
        // listing, and this face serves other calls from the same threads.
        let store = self.plans().clone();
        let pending = self
            .run_blocking(move || store.pending(plan::now_secs()))
            .await
            .map_err(|error| FaceError::internal_with_data(error, None))?
            .map_err(|error| FaceError::internal_with_data(error.to_string(), None))?;
        Ok(answers::PlansList {
            schema: answers::schema(),
            plans: pending
                .into_iter()
                .map(|plan| answers::PlanSummary {
                    schema: plan.schema,
                    token: if Grant::current().is_some_and(|grant| grant == Grant::ReadOnly) {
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
        })
    }

    /// Withdraw a plan token before it is used or expires.
    ///
    /// Not destructive in the sense the annotation means: revoking a token
    /// removes an *authorisation*, so the failure mode is that something does
    /// not happen. That is the safe direction, and it is why this needs no gate
    /// of its own.
    pub(crate) async fn plans_revoke_operation(
        &self,
        args: PlansRevokeArgs,
    ) -> Result<answers::PlansRevoke, FaceError> {
        // A missing token is not an error: an agent revoking something that
        // has already been used, revoked or expired has got the outcome it
        // wanted, and reporting a failure would invite a retry loop over a
        // token that will never exist again.
        let store = self.plans().clone();
        let token = args.plan_token;
        let revoked = match self
            .run_blocking(move || store.revoke(&token))
            .await
            .map_err(|error| FaceError::internal_with_data(error, None))?
        {
            Ok(()) => true,
            Err(PlanError::Unknown { .. }) => false,
            Err(error) => return Err(FaceError::internal_with_data(error.to_string(), None)),
        };
        // The plan token is a bearer credential. Keep it out of the audit
        // trail even after revocation, where it could otherwise be recovered
        // from history by a caller who cannot spend it.
        self.record(&AuditEntry::new(self.face(), "plans revoke").argv(["revoke"]));
        Ok(answers::PlansRevoke {
            schema: answers::schema(),
            ok: true,
            revoked,
            note: if revoked {
                "the token can no longer authorise anything"
            } else {
                "no such token; it was already used, revoked, or expired"
            }
            .to_owned(),
        })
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
    pub(crate) async fn resume_operation(
        &self,
        args: ResumeArgs,
    ) -> Result<answers::Gated<answers::ResumeAnswer>, FaceError> {
        let expression = args.hosts.clone().unwrap_or_else(|| "@all".to_owned());
        let client = self.job_client();
        let requested_run_id = parse_run_selector(args.run_id.as_deref())?;
        let (authority, authority_host) = self.require_run_authority()?;
        let selected = schedule::select_coordinated_run(
            &client,
            &authority,
            self.inventory().hosts(),
            &args.manifest_id,
            requested_run_id.as_ref(),
        )
        .await
        .map_err(|error| coordinated_selection_error(&error))?;
        let run_id = selected.record.run_id.clone();
        let selected_authority_pin = selected.record.authority.clone();
        let selected_run_ids = selected.run_ids.clone();

        // The run-scoped immutable snapshot, rather than a mutable name-path
        // copy on a worker, is the manifest authority for both kinds.
        let stored_text = String::from_utf8(selected.snapshot)
            .map_err(|error| invalid_snapshot_error(&run_id, &error))?;

        if selected.record.kind == ManifestKind::Gang {
            let search = vec![authority_host];
            let gang = self
                .find_gang_resume(
                    &client,
                    &search,
                    &args.manifest_id,
                    &run_id,
                    &stored_text,
                    args.hosts.as_deref(),
                )
                .await?;
            return Self::resume_gang(&args, &run_id, *gang);
        }

        let narrowing = args.hosts.as_deref();
        let resolve = |on: &str| self.exec_hosts(on);
        let found = schedule::find_coordinated_resumption(
            &client,
            &authority,
            self.inventory().hosts(),
            &args.manifest_id,
            requested_run_id.as_ref(),
            None,
            &self.config().limits,
            &|on| resolve(on).map_err(|e| e.to_string()),
            self.config().defaults.max_concurrent.max(1),
            narrowing,
        )
        .await
        .map_err(|error| resume_error(&error))?;

        if found.record.authority != selected_authority_pin {
            return Err(resume_authority_changed(&run_id));
        }

        self.resume_matrix(MatrixResumeContext {
            client: &client,
            authority: &authority,
            args: &args,
            found,
            expression: &expression,
            authority_pin: &selected_authority_pin,
            catalog_run_ids: &selected_run_ids,
        })
        .await
    }

    async fn resume_matrix(
        &self,
        context: MatrixResumeContext<'_, '_>,
    ) -> Result<answers::Gated<answers::ResumeAnswer>, FaceError> {
        let MatrixResumeContext {
            client,
            authority,
            args,
            found,
            expression,
            authority_pin,
            catalog_run_ids,
        } = context;
        let run_id = found.run_id.clone();
        let inner = &found.inner;
        let command_previews = manifest::preview_matrix(&inner.manifest, &inner.remaining)
            .map_err(|error| FaceError::refused_with_data(error.to_string(), None))?;

        if inner.remaining.is_empty() && !args.plan.unwrap_or(false) && args.plan_token.is_none() {
            return Ok(answers::Gated::Done(answers::ResumeAnswer::Preview(
                matrix_resume_preview(&args.manifest_id, &run_id, inner, command_previews),
            )));
        }

        let approval_hosts = self.resume_approval_hosts(inner, args.hosts.as_deref())?;
        let names: Vec<String> = approval_hosts.iter().map(|h| h.name.clone()).collect();

        // Gated like `submit`, because it is a submit: this places work on
        // machines, and an agent that had a gated `submit` refused must not
        // find the same placement ungated one verb over.
        let summary =
            matrix_resume_summary(&args.manifest_id, &run_id, inner, &names, &command_previews);
        let mut resume_options = self.submit_options(None, false);
        // Preserve the caller's selector for core's confirmation-time check;
        // the resolved run identity is bound separately in the approval payload.
        resume_options.run_id = parse_run_selector(args.run_id.as_deref())?;
        if let Some(plan) = self
            .plan_matrix_resume(MatrixResumeApproval {
                client,
                authority,
                args,
                run_id: &run_id,
                inner,
                expression,
                authority_pin,
                catalog_run_ids,
                command_previews,
                names: names.clone(),
                summary,
                resume_options: resume_options.clone(),
            })
            .await?
        {
            return Ok(answers::Gated::Plan(plan));
        }

        self.execute_matrix_resume(MatrixResumeExecution {
            client,
            authority,
            args,
            found,
            expression,
            names,
            resume_options,
        })
        .await
    }

    async fn execute_matrix_resume(
        &self,
        execution: MatrixResumeExecution<'_, '_>,
    ) -> Result<answers::Gated<answers::ResumeAnswer>, FaceError> {
        let MatrixResumeExecution {
            client,
            authority,
            args,
            found,
            expression,
            names,
            resume_options,
        } = execution;
        let run_id = found.run_id.clone();
        let inner = &found.inner;
        // Placed, not drained: an agent's call returns, and the queue is
        // picked up by the next `resume`.
        let warnings = DrainWarnings::default();
        let warn = |message: &str| warnings.report(message);
        let drained = schedule::resume_coordinated_manifest(
            client,
            &found,
            &resume_options,
            authority,
            self.inventory().hosts(),
            &schedule::Recorder::for_manifest(&inner.manifest.manifest.name)
                .with_ledger(self.ledger_store().cloned())
                .with_job_done(self.config().hooks.job_done.clone())
                .reporting_to(&warn),
        )
        .await
        .map_err(coordinated_resume_error)?;
        if drained.run_id != run_id {
            return Err(FaceError::internal_with_data(
                "coordinated resume returned a different run identity than the approved selector",
                Some(json!({
                    "code": ErrorCode::Internal,
                    "run_error": {
                        "schema": "spacedeck/run-error-v1",
                        "kind": "resume_identity_changed",
                        "selected_run_id": run_id.as_str(),
                        "returned_run_id": drained.run_id.as_str(),
                    },
                })),
            ));
        }
        let report = drained.report;

        self.record(
            &AuditEntry::new(self.face(), "resume")
                .on(expression)
                .hosts(names)
                .argv([args.manifest_id.clone(), run_id.as_str().to_owned()]),
        );
        Ok(answers::Gated::Done(answers::ResumeAnswer::Placed(
            Box::new(answers::Resume {
                schema: answers::schema(),
                ok: report.unplaced.is_empty(),
                manifest_id: args.manifest_id.clone(),
                run_id: run_id.as_str().to_owned(),
                found_on: inner.found_on.clone(),
                total: inner.planned.len(),
                already_placed: inner.existing.len(),
                remaining: inner.remaining.len(),
                running: running_jobs(&report.running),
                unplaced: unplaced_jobs(&report.unplaced),
                note: warnings.onto_note(
                    "what fitted now was placed; call resume again for the rest".to_owned(),
                ),
                unread_excluded: inner.unread_excluded.clone(),
                liveness_errors: resume_liveness_errors(&inner.liveness_errors),
            }),
        )))
    }

    async fn plan_matrix_resume(
        &self,
        approval: MatrixResumeApproval<'_, '_>,
    ) -> Result<Option<answers::PlanRequired>, FaceError> {
        let MatrixResumeApproval {
            client,
            authority,
            args,
            run_id,
            inner,
            expression,
            authority_pin,
            catalog_run_ids,
            command_previews,
            names,
            summary,
            resume_options,
        } = approval;
        // Discovery and approval-host resolution can take time. Re-measure
        // the configured authority and catalog immediately before consuming
        // or minting the approval so neither can drift underneath the gate.
        let latest = schedule::select_coordinated_run(
            client,
            authority,
            self.inventory().hosts(),
            &args.manifest_id,
            Some(run_id),
        )
        .await
        .map_err(|error| coordinated_selection_error(&error))?;
        let authority_changed = !latest.record.authority.eq(authority_pin);
        let catalog_changed = latest.run_ids.as_slice() != catalog_run_ids;
        if authority_changed || catalog_changed || !latest.record.run_id.eq(run_id) {
            return Err(FaceError::refused_with_data(
                "the selected run authority or catalog changed while preparing resume approval; request a fresh plan",
                Some(json!({
                    "code": ErrorCode::InvalidArguments,
                    "run_error": {
                        "schema": "spacedeck/run-error-v1",
                        "kind": "selection_changed",
                        "run_id": run_id.as_str(),
                        "authority_changed": authority_changed,
                        "catalog_changed": catalog_changed,
                    },
                })),
            ));
        }
        if let Some(mut plan) = self.gate_with_plan(
            &crate::state::Gate {
                face: self.face(),
                action: "resume",
                token: args.plan_token.as_deref(),
                summary: &summary,
                on: expression,
                argv: vec![args.manifest_id.clone(), run_id.as_str().to_owned()],
                hosts: &names,
                payload: json!({
                    "manifest_id": args.manifest_id.clone(),
                    "run_id": run_id.as_str(),
                    "authority": authority_pin,
                    "catalog_run_ids": catalog_run_ids.iter().map(RunId::as_str).collect::<Vec<_>>(),
                    "hosts": expression,
                    "remaining": inner.remaining.iter().map(|job| job.index).collect::<Vec<_>>(),
                    "candidates": names,
                    "unread_excluded": inner.unread_excluded.clone(),
                    "manifest": inner.manifest.clone(),
                    "max_parallel": inner.max_parallel,
                    "host_sets": inner.host_sets.clone(),
                    "allow_degraded": resume_options.allow_degraded,
                    "retention_days": resume_options.retention_days,
                    "concurrency": resume_options.concurrency,
                    "env_passthrough": resume_options.env_passthrough,
                    "max_tenants": resume_options.max_tenants,
                }),
                plan_only: false,
            },
            args.plan.unwrap_or(false),
        )? {
            plan.run_id = Some(run_id.as_str().to_owned());
            plan.liveness_errors = resume_liveness_errors(&inner.liveness_errors);
            plan.jobs = command_previews;
            return Ok(Some(plan));
        }
        Ok(None)
    }

    fn resume_approval_hosts(
        &self,
        found: &schedule::Resumption,
        narrowing: Option<&str>,
    ) -> Result<Vec<spacedeck::Host>, FaceError> {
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
        let resolve = |on: &str| self.exec_hosts(on);
        let manifest_expression = found.manifest.manifest.on.clone();
        let mut approval_hosts = resolve(&manifest_expression)?;
        for job_expression in found
            .planned
            .iter()
            .map(|job| job.on.as_str())
            .filter(|on| *on != manifest_expression)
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
        Ok(approval_hosts)
    }

    /// Computes whether all ranks from an immutable coordinated snapshot are
    /// present, reconciling target jobs across every possible placement host.
    /// A worker set is one
    /// unit: every retained job must carry valid rank metadata before the
    /// server can call the set complete. Status is retained for the preview,
    /// but does not change rank completeness.
    async fn find_gang_resume(
        &self,
        client: &JobClient<'_>,
        search: &[spacedeck::Host],
        manifest_id: &str,
        run_id: &RunId,
        text: &str,
        narrowing: Option<&str>,
    ) -> Result<Box<GangResume>, FaceError> {
        let found_on = search
            .first()
            .map_or_else(String::new, |host| host.name.clone());
        let prepared = self.prepare_gang_resume(text)?;
        let narrowed = narrowing
            .map(|expression| {
                self.exec_hosts(expression).map(|hosts| {
                    hosts
                        .into_iter()
                        .map(|host| host.name)
                        .collect::<BTreeSet<_>>()
                })
            })
            .transpose()?;
        let read_hosts = self.gang_resume_hosts(&prepared, search);

        // Read every retained rank, including healthy excluded hosts.
        // Explicit narrowing may tolerate unanswered excluded hosts, but never
        // removes observed ranks or relaxes the completeness check below.
        // The strict read stopped at the first failure and named one host, and
        // treated a directory pruned mid-read as missing. A host that did not
        // answer is `unreachable` with `hosts`; an unreadable record has its
        // own refusal naming the directory.
        let mut read = client
            .jobs_of_manifest_counted(
                &read_hosts,
                manifest_id,
                self.config().defaults.max_concurrent.max(1),
            )
            .await;
        let selected =
            Self::selected_gang_resume_jobs(manifest_id, run_id, &mut read, narrowed.as_ref())?;
        let validated = Self::validate_gang_resume(
            manifest_id,
            &prepared.plan,
            &selected.existing,
            &selected.unread_excluded,
        )?;
        Ok(Box::new(GangResume {
            found_on,
            existing: selected.existing,
            liveness_errors: selected.liveness_errors,
            admitted_world_size: usize::try_from(validated.world_size).unwrap_or(usize::MAX),
            remaining: validated.remaining,
            unread_excluded: selected.unread_excluded,
        }))
    }

    fn prepare_gang_resume(&self, text: &str) -> Result<schedule::PreparedGang, FaceError> {
        let manifest = Manifest::from_toml(text)
            .map_err(|error| FaceError::internal_with_data(error.to_string(), None))?;
        // The stored manifest's default set is required for a complete read,
        // but a rank-specific `on` may have disappeared since admission. CLI
        // resume treats that historical set as adding no hosts, so keep the
        // shared gang plan while making only the default expression strict.
        let manifest_on = manifest.manifest.on.clone();
        let prepared =
            schedule::prepare_submission(text, None, None, &self.config().limits, &|on| match self
                .exec_hosts(on)
            {
                Ok(hosts) => Ok(hosts),
                Err(_error) if on != manifest_on => Ok(Vec::new()),
                Err(error) => Err(error.to_string()),
            })
            .map_err(|error| FaceError::internal_with_data(error.to_string(), None))?;
        let schedule::PreparedSubmission::Gang(prepared) = prepared else {
            return Err(FaceError::internal_with_data(
                "stored gang manifest was prepared as a matrix",
                None,
            ));
        };
        Ok(prepared)
    }

    fn gang_resume_hosts(
        &self,
        prepared: &schedule::PreparedGang,
        search: &[spacedeck::Host],
    ) -> Vec<spacedeck::Host> {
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
        read_hosts
    }

    fn selected_gang_resume_jobs(
        manifest_id: &str,
        run_id: &RunId,
        read: &mut ManifestJobs,
        narrowed: Option<&BTreeSet<String>>,
    ) -> Result<SelectedGangResumeJobs, FaceError> {
        // A manifest name can own several coordinated runs. Retain only the
        // selected run's ranks before validating its fixed gang world.
        read.jobs
            .retain(|job| job.meta.run_id.as_ref() == Some(run_id));
        let selected_job_ids: BTreeSet<JobId> = read
            .jobs
            .iter()
            .map(|job| job.meta.job_id.clone())
            .collect();
        read.liveness_errors
            .retain(|key, _| selected_job_ids.contains(&key.job_id));
        let mut unread_excluded = Vec::new();
        if let Some(narrowed) = narrowed {
            read.unreachable.retain(|entry| {
                if narrowed.contains(&entry.host) {
                    true
                } else {
                    unread_excluded.push(entry.host.clone());
                    false
                }
            });
        }
        unread_excluded.sort();
        if let Some(error) = schedule::ResumeError::incomplete_read(manifest_id, read) {
            return Err(resume_error(&error));
        }
        let existing: Vec<(String, JobMeta, JobStatus)> = mem::take(&mut read.jobs)
            .into_iter()
            .map(|job| (job.host, job.meta, job.status))
            .collect();
        let liveness_errors: BTreeMap<(String, JobId), String> =
            mem::take(&mut read.liveness_errors)
                .into_iter()
                .map(|(key, error)| ((key.host, key.job_id), error))
                .collect();
        Ok(SelectedGangResumeJobs {
            existing,
            liveness_errors,
            unread_excluded,
        })
    }

    fn validate_gang_resume(
        manifest_id: &str,
        plan: &GangPlan,
        existing: &[(String, JobMeta, JobStatus)],
        unread_excluded: &[String],
    ) -> Result<GangResumeValidation, FaceError> {
        let validated = match ops::validate_gang_resume_members(
            manifest_id,
            plan,
            existing.to_vec(),
        ) {
            Ok(validated) => validated,
            Err(GangWatchError::EmptyMembership { .. }) => {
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
                return Err(FaceError::refused_with_data(
                    message,
                    Some(json!({
                        "code": "not_found",
                        "unread_excluded": unread_excluded,
                    })),
                ));
            }
            Err(error) => return Err(FaceError::internal_with_data(error.to_string(), None)),
        };
        let remaining = if validated.missing_ranks.is_empty() {
            // An elastic admission may be smaller than the requested worker
            // count. Once every admitted rank is present, there is no rank to
            // add to that co-scheduled world.
            Vec::new()
        } else {
            let observed: BTreeSet<_> = validated
                .members
                .iter()
                .filter_map(|member| member.rank)
                .collect();
            plan.ranks
                .iter()
                .filter(|rank| rank.rank < validated.world_size && !observed.contains(&rank.rank))
                .cloned()
                .collect()
        };
        Ok(GangResumeValidation {
            world_size: validated.world_size,
            remaining,
        })
    }

    /// Reports a stored gang, refusing a partial restart.
    fn resume_gang(
        args: &ResumeArgs,
        run_id: &RunId,
        gang: GangResume,
    ) -> Result<answers::Gated<answers::ResumeAnswer>, FaceError> {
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
            return Err(FaceError::refused_with_data(
                format!(
                    "gang manifest {:?} has {} rank(s) without the original admission; partial gang resume is refused, rerun the complete submission after reconciling its target state{excluded}",
                    args.manifest_id,
                    remaining.len(),
                ),
                Some(json!({
                    "code": "invalid_arguments",
                    "unread_excluded": unread_excluded,
                        "run_error": {
                            "schema": "spacedeck/run-error-v1",
                            "kind": "partial_gang_resume_refused",
                            "run_id": run_id.as_str(),
                        },
                })),
            ));
        }
        Ok(answers::Gated::Done(answers::ResumeAnswer::Preview(
            answers::ResumePreview {
                schema: answers::schema(),
                ok: true,
                manifest_id: args.manifest_id.clone(),
                run_id: run_id.as_str().to_owned(),
                found_on,
                total: admitted_world_size,
                already_placed: existing.len(),
                remaining: 0,
                placed_now: 0,
                unread_excluded,
                liveness_errors: resume_liveness_errors(&liveness_errors),
                jobs: Vec::new(),
            },
        )))
    }

    /// Stop a job, killing its whole process group.
    pub(crate) async fn job_cancel_operation(
        &self,
        args: JobCancelArgs,
    ) -> Result<answers::Gated<answers::Cancel>, FaceError> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = self.job_client();

        // The MCP spec specifies `job_id | manifest_id | gang_id`, and this face had only
        // the first — so an agent that submitted a fifty-point sweep could stop
        // it only one job at a time, while the CLI stopped it in one call. Two
        // faces over one core should not disagree about what a verb can name.
        let ResolvedCancel {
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
            return Err(FaceError::refused_with_data(
                format!("{what} matched no running job in that host set"),
                None,
            ));
        }

        let names: Vec<String> = targets
            .iter()
            .map(|(host, _)| host.name.clone())
            .collect::<BTreeSet<_>>()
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
        let grace = args.grace_secs.unwrap_or(launch::DEFAULT_KILL_GRACE_SECS);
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
            return Ok(answers::Gated::Plan(plan));
        }

        let results = cancel_targets(
            &client,
            &targets,
            grace,
            self.config().defaults.max_concurrent.max(1),
        )
        .await;
        // Every host the call asked, the unanswered ones included, as the
        // command line records its whole resolved host set: a trail naming
        // only where jobs were found hid the hosts a cancel could not see
        //
        let audited: BTreeSet<&String> = names.iter().chain(unanswered.iter()).collect();
        self.record(
            &AuditEntry::new(self.face(), "job_cancel")
                .on(args.hosts.as_deref().unwrap_or("@all"))
                .hosts(audited)
                .argv([what.clone()]),
        );
        let unreachable = unreachable
            .into_iter()
            .map(|(host, error)| {
                let error = FleetError::from(error);
                answers::CancelUnreachable {
                    host: host.name,
                    error: error.message,
                    retryable: error.retryable,
                }
            })
            .collect();
        Ok(answers::Gated::Done(cancel_answer(results, unreachable)))
    }

    /// Execute a named sync profile.
    pub(crate) async fn sync_operation(
        &self,
        args: SyncArgs,
    ) -> Result<answers::Gated<answers::Sync>, FaceError> {
        let profile = sync::lookup(&self.config().sync, &args.profile)
            .map_err(|error| profile_lookup_error(&error))?;
        let profile_expression = profile
            .host_set(&args.profile)
            .map_err(|e| FaceError::refused_with_data(e.to_string(), None))?;
        let (expression, hosts) = self.sync_hosts(&profile_expression, args.on.as_deref())?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let transfers = planned_transfers(profile, &args.profile, &hosts)?;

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
            return Ok(answers::Gated::Plan(plan));
        }

        let outcomes = sync::execute_all(
            &transfers,
            &profile.verify,
            self.config().defaults.max_concurrent.max(1),
        )
        .await
        .map_err(|e| FaceError::internal_with_data(e.to_string(), None))?;

        let summary = sync_counts(&outcomes);
        let results = sync_results(&hosts, outcomes);
        self.record(
            &AuditEntry::new(self.face(), "sync")
                .on(&expression)
                .hosts(names.clone())
                .argv([args.profile.clone()]),
        );
        Ok(answers::Gated::Done(answers::Sync {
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
        }))
    }

    /// Run an earlier record again, exactly as it ran.
    ///
    /// The record is the plan: its host set, its command or script path, its
    /// working directory and its environment. Only `run` and `submit` records
    /// replay, and a `run` whose script arrived as a body over a face that
    /// does not keep bodies is refused by name rather than replayed as
    /// something else.
    pub(crate) async fn replay_operation(
        &self,
        args: ReplayArgs,
    ) -> Result<answers::Gated<answers::Replay>, FaceError> {
        let log = self
            .audit_log()
            .ok_or_else(|| {
                FaceError::refused(
                    "this server keeps no audit log, so there is no record to replay",
                )
            })?
            .clone();
        // Every actor's records: a server is driven by agents that do not
        // share the operator's user name, and a record made through this face
        // must be replayable through it.
        let record_id = args.record_id.clone();
        let entry = self
            .run_blocking(move || audit::find_record(&log, &record_id, ""))
            .await
            .map_err(FaceError::internal)?
            .map_err(|error| replay_lookup_error(&error))?;
        let replay = audit::replay_of(&entry).map_err(FaceError::refused)?;

        match replay {
            Replay::Run {
                on,
                argv,
                cwd,
                env,
                script,
            } => {
                let expression = args.hosts.clone().unwrap_or(on);
                let answer = self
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
                Ok(gated_as(answer, answers::Replay::Run))
            }
            Replay::Submit {
                on,
                manifest,
                digest,
            } => {
                self.replay_submit(&args, &entry, on, manifest, &digest)
                    .await
            }
        }
    }

    /// The `submit` half of a replay: the recorded manifest, unchanged since,
    /// submitted again under the caller's idempotency token.
    async fn replay_submit(
        &self,
        args: &ReplayArgs,
        entry: &AuditEntry,
        on: Option<String>,
        manifest: PathBuf,
        digest: &str,
    ) -> Result<answers::Gated<answers::Replay>, FaceError> {
        let token = args.idempotency_token.clone().ok_or_else(|| {
            FaceError::refused(format!(
                "record {} is a submit, and replaying it needs an \
                             `idempotency_token`: without one a retry after a timeout places the \
                             work twice",
                entry.id
            ))
        })?;
        let text = self.recorded_manifest_text(entry, manifest, digest).await?;
        let answer = self
            .submit_operation(SubmitArgs {
                manifest: text,
                drain: Some(false),
                idempotency_token: token,
                run_id: args.run_id.clone(),
                hosts: args.hosts.clone().or(on),
                plan: args.plan,
                plan_token: args.plan_token.clone(),
            })
            .await?;
        Ok(gated_as(answer, |submitted| {
            answers::Replay::Submit(Box::new(submitted))
        }))
    }

    /// The text of the manifest a submit record names, refused when the file
    /// cannot be read or is no longer the one the record submitted.
    async fn recorded_manifest_text(
        &self,
        entry: &AuditEntry,
        manifest: PathBuf,
        digest: &str,
    ) -> Result<String, FaceError> {
        let manifest_path = manifest.clone();
        let text = self
            .run_blocking(move || {
                statedir::read_to_string_bounded(&manifest_path, statedir::MAX_STATE_READ_BYTES)
            })
            .await
            .map_err(FaceError::internal)?
            .map_err(|error| {
                FaceError::refused(format!("could not read {}: {error}", manifest.display()))
            })?;
        if token::digest(&text) != digest {
            return Err(FaceError::refused(format!(
                "{} has changed since record {} submitted it; submit it afresh \
                             rather than replaying a record of a different file",
                manifest.display(),
                entry.id
            )));
        }
        Ok(text)
    }

    async fn prepare_replay_run(
        &self,
        request: &ReplayRunRequest<'_>,
    ) -> Result<PreparedReplayRun, FaceError> {
        let (hosts, reserved) = self.run_hosts(request.expression)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let script_argv;
        let mut script_body = None;
        let mut rendered = if let Some(path) = &request.script {
            let display = path.display().to_string();
            let read_path = path.clone();
            let body = self
                .run_blocking(move || {
                    statedir::read_to_string_bounded(&read_path, statedir::MAX_STATE_READ_BYTES)
                })
                .await
                .map_err(FaceError::internal)?
                .map_err(|error| {
                    FaceError::refused(format!("could not read {display}: {error}"))
                })?;
            script_body = Some(body.clone());
            script_argv = vec!["--script".to_owned(), display];
            Script::from_body(body)
        } else {
            script_argv = request.command.to_vec();
            Script::new(request.command.to_vec())
        };
        if let Some(cwd) = &request.cwd {
            rendered = rendered.with_cwd(cwd);
        }
        // The record names the variables it carried, not their values: a
        // secret travels on stdin and is never written to the trail.
        // So a replay lifts them from *this* process's environment, and a name
        // that is not set here is refused rather than sent empty — the failure
        // a silently absent credential produces is minutes away from its cause.
        let missing = env::missing(request.env);
        if !missing.is_empty() {
            return Err(FaceError::refused(format!(
                "record {} carried {}, which {} not set for this server, so a replay would \
                     run without {}",
                request.entry.id,
                missing.join(", "),
                if missing.len() == 1 { "is" } else { "are" },
                if missing.len() == 1 { "it" } else { "them" }
            )));
        }
        for (name, value) in env::lift(request.env) {
            rendered = rendered.with_secret_env(name, value);
        }
        let options = RunOptions::for_commands(&self.config().defaults);
        Ok(PreparedReplayRun {
            hosts,
            reserved,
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
    ) -> Result<answers::Gated<answers::ReplayRun>, FaceError> {
        let PreparedReplayRun {
            hosts,
            reserved,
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
            return Ok(answers::Gated::Plan(plan));
        }

        let wire = spacedeck::WireCommand::default();
        let results = exec::run(self.transport(), &hosts, &rendered, &wire, &options)
            .await
            .map_err(|e| FaceError::internal(e.to_string()))?;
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
        let folds = contract::fold_results(&results);
        Ok(answers::Gated::Done(answers::ReplayRun {
            schema: answers::schema(),
            ok: summary_counts.failed == 0 && summary_counts.unreachable == 0,
            replay_of: request.entry.id.clone(),
            folded: folded(&results, folds),
            summary: summary_counts,
            reserved: answers::SkippedHost::all(&reserved),
        }))
    }
}

/// A replay whose record could not be picked, classified as the command line
/// classifies it.
///
/// A missing record is `not_found`; an ambiguous prefix is
/// `invalid_arguments`, because more of the id is the caller's fix; an
/// unreadable log is `internal`. Classification never parses display text.
pub(crate) fn replay_lookup_error(error: &audit::AuditLookupError) -> FaceError {
    use spacedeck::audit::AuditLookupError;
    let message = error.to_string();
    let code = match error {
        AuditLookupError::NotFound { .. } => ErrorCode::NotFound,
        AuditLookupError::Ambiguous { .. } => ErrorCode::InvalidArguments,
        AuditLookupError::Read { .. } => return FaceError::internal(message),
    };
    FaceError::coded(code, message)
}

/// The folded answers, as the answer type carries them.
///
/// `Fold` keeps the hosts as a list and renders them as a rangeset on demand;
/// the answer carries the rendered form, because that is what a reader wants
/// and what this face has always sent.
///
/// The core folds on output, exit code and the class of the outcome:
/// `status` and `retryable`. Not on the error sentence: a transport error names
/// its host ("could not reach a: ..."), so keying on it gave every down host a
/// row of its own and fifty down hosts fifty rows. The row carries the first
/// host's `error`, and `errors` by host when the hosts' sentences differ, so
/// no reason is lost.
pub(crate) fn folded(results: &[HostResult], folds: Vec<Fold>) -> Vec<answers::Fold> {
    let by_host: HashMap<&str, &HostResult> = results
        .iter()
        .map(|result| (result.host.as_str(), result))
        .collect();
    let mut rows = Vec::with_capacity(folds.len());
    for fold in folds {
        let members: Vec<&HostResult> = fold
            .hosts
            .iter()
            .filter_map(|host| by_host.get(host.as_str()).copied())
            .collect();
        let Some(first) = members.first().copied() else {
            continue;
        };
        let distinct = members.iter().any(|result| result.error != first.error);
        let errors = distinct.then(|| {
            members
                .iter()
                .filter_map(|result| Some((result.host.clone(), result.error.clone()?)))
                .collect()
        });
        rows.push(answers::Fold {
            hosts: contract::fold_hosts(&fold.hosts),
            status: first.status,
            exit: fold.exit,
            stdout: fold.output,
            stderr: fold.stderr,
            error: first.error.clone(),
            errors,
            retryable: first.retryable,
        });
    }
    rows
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
    unreachable: Vec<(spacedeck::Host, JobClientError)>,
) -> Option<FaceError> {
    let first = unreachable.first()?;
    let hosts: Vec<String> = unreachable.iter().map(|(h, _)| h.name.clone()).collect();
    let host = (hosts.len() == 1).then(|| hosts[0].clone());
    let detail = format!("{}: {}", first.0.name, first.1);
    let retryable = unreachable
        .into_iter()
        .all(|(_, error)| FleetError::from(error).retryable);
    Some(FaceError::internal_with_data(
        format!(
            "cannot tell whether {what} has running jobs: {} host(s) could not be asked ({}); {detail}",
            hosts.len(),
            hosts.join(", "),
        ),
        Some(json!({
            "code": ErrorCode::Unreachable,
            "kind": ops::FleetErrorKind::Transport,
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
pub(crate) fn profile_lookup_error(error: &SyncError) -> FaceError {
    FaceError::coded(ErrorCode::NotFound, error.to_string())
}

/// A wake the core refused before sending: a target or relay outside its
/// window is `no_eligible_host`; anything else is a refusal.
pub(crate) fn wake_error(error: &WakeError) -> FaceError {
    match error {
        WakeError::WindowClosed(_) => {
            FaceError::coded(ErrorCode::NoEligibleHost, error.to_string())
        }
        _ => FaceError::refused_with_data(error.to_string(), None),
    }
}

/// A failure from the core's fleet seam, in the classification the command
/// line gives it.
///
/// An unanswered host is `unreachable` with the transport's own `retryable`
/// and the host — 503 over HTTP — where it used to be a bare internal error, so
/// an agent read "the host is off" as "spacedeck is broken" and gave up.
/// Something that is not there is `not_found`; a refusal is the caller's
/// `invalid_arguments`; anything else is `internal`.
pub(crate) fn fleet_error(error: FleetError) -> FaceError {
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
        FaceError::refused_with_data(error.message, Some(data))
    } else {
        FaceError::internal_with_data(error.message, Some(data))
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
pub(crate) const fn cancel_stopped(outcome: CancelOutcome) -> bool {
    matches!(
        outcome,
        CancelOutcome::Terminated | CancelOutcome::Killed | CancelOutcome::AlreadyGone
    )
}

/// The `job_cancel` answer from the rows collected and the hosts not asked.
///
/// `ok` is the verdict an agent branches on: false when a row's job was not
/// seen to stop or a host could not be polled, since either way a job the
/// selector names may still be running — the command line's exit code
/// for the same rows.
pub(crate) fn cancel_answer(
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
/// Still an internal JSON-RPC error for core discovery failures, but no longer
/// a bare one: `data` carries the core's code, the host when
/// there is exactly one, the retryability and, for `unreachable`, every host
/// that could not be read. A resume that could not read the fleet is
/// `unreachable` — 503 over HTTP — never an unclassified internal error.
/// A retained record that could not be read carries `records`, each
/// with the host, job id and job directory the message sends the operator to.
fn resume_error(error: &schedule::ResumeError) -> FaceError {
    state::resume_error(error)
}

pub(crate) fn coordinated_selection_error(error: &schedule::ResumeError) -> FaceError {
    state::coordinated_selection_error(error)
}

fn parse_run_selector(raw: Option<&str>) -> Result<Option<RunId>, FaceError> {
    raw.map(RunId::parse).transpose().map_err(|error| {
        FaceError::refused_with_data(
            format!("invalid coordinated run_id: {error}"),
            Some(json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "invalid_run_id",
                }
            })),
        )
    })
}

fn coordinated_resume_error(error: schedule::CoordinatedResumeError) -> FaceError {
    match error {
        schedule::CoordinatedResumeError::Client(error) => {
            state::coordinated_job_client_error(error)
        }
        schedule::CoordinatedResumeError::Identity {
            manifest_id,
            run_id,
            detail,
        } => FaceError::refused_with_data(
            format!(
                "coordinated run {} for manifest {:?} cannot resume: {detail}",
                run_id.as_str(),
                manifest_id
            ),
            Some(json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "identity_mismatch",
                    "manifest_id": manifest_id,
                    "run_id": run_id.as_str(),
                    "detail": detail,
                },
            })),
        ),
        schedule::CoordinatedResumeError::CapIncrease {
            run_id,
            persisted,
            requested,
        } => FaceError::refused_with_data(
            format!(
                "coordinated run {} has immutable max_parallel {persisted}; requested {requested}",
                run_id.as_str()
            ),
            Some(json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "cap_increase_refused",
                    "run_id": run_id.as_str(),
                    "persisted_max_parallel": persisted,
                    "requested_max_parallel": requested,
                },
            })),
        ),
    }
}

/// Whether a wake went out: through at least one relay when relays were
/// named, else as every local broadcast.
fn wake_went_out(
    via_relays: bool,
    local: &[(String, Option<String>)],
    relayed: &[HostResult],
    relayed_summary: &Summary,
) -> bool {
    // A packet sent is not a host awake: the answer says what was sent
    // and from where, and `fleet_status` says who came back.
    // Without a relay the local broadcast is the only route, and
    // every packet must have left for the wake to have gone out.
    if via_relays {
        relayed.is_empty() || relayed_summary.ok > 0
    } else {
        wake::local_summary(local).failed == 0
    }
}

/// The exact transfer for every host, built once before the approval gate.
fn planned_transfers(
    profile: &SyncProfile,
    name: &str,
    hosts: &[spacedeck::Host],
) -> Result<Vec<Transfer>, FaceError> {
    let mut transfers = Vec::with_capacity(hosts.len());
    for host in hosts {
        transfers.push(
            profile
                .transfer_for_host(name, host, false)
                .map_err(|e| state::transfer_error(&e))?,
        );
    }
    Ok(transfers)
}

/// One answer row per host of a finished one-off transfer.
fn transfer_results(
    hosts: &[spacedeck::Host],
    transfers: &[Transfer],
    outcomes: &[TransferOutcome],
) -> Vec<answers::TransferResult> {
    let mut results = Vec::with_capacity(outcomes.len());
    for ((host, transfer), outcome) in hosts.iter().zip(transfers).zip(outcomes) {
        let (status, error, retryable) = transfer_verdict(outcome);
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
    results
}

/// Refuses a submit whose run selector, plan token or idempotency token do
/// not belong together.
fn refuse_unbound_submit(args: &SubmitArgs) -> Result<(), FaceError> {
    if args.plan_token.is_none() && args.run_id.is_some() {
        return Err(FaceError::refused_with_data(
            "run_id is server-minted on an initial submit; only echo a planned run_id with plan_token",
            Some(json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "run_id_not_selectable",
                },
            })),
        ));
    }
    if args.plan_token.is_some() && args.run_id.is_none() {
        return Err(FaceError::refused_with_data(
            "confirming a coordinated submit requires the run_id returned by its plan",
            Some(json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "planned_run_id_required",
                },
            })),
        ));
    }
    if args.idempotency_token.is_empty() {
        return Err(FaceError::refused_with_data(
            "idempotency_token is required and may not be empty",
            None,
        ));
    }
    Ok(())
}

/// A gated answer with its performed half mapped; a plan passes through.
fn gated_as<T, U>(answer: answers::Gated<T>, done: impl FnOnce(T) -> U) -> answers::Gated<U> {
    match answer {
        answers::Gated::Plan(plan) => answers::Gated::Plan(plan),
        answers::Gated::Done(performed) => answers::Gated::Done(done(performed)),
    }
}

/// How many jobs a prepared submission places.
fn submission_total(prepared: &schedule::PreparedSubmission) -> usize {
    match prepared {
        schedule::PreparedSubmission::Matrix(matrix) => matrix.planned.len(),
        schedule::PreparedSubmission::Gang(gang) => gang.plan.workers as usize,
    }
}

/// The run identity a submission is planned under: the one its confirmation
/// echoes, else the one its idempotency token derives.
fn planned_run_id(
    prepared: &schedule::PreparedSubmission,
    submit_options: &schedule::SubmitOptions,
) -> Result<RunId, FaceError> {
    match &submit_options.run_id {
        Some(run_id) => Ok(run_id.clone()),
        None => schedule::submission_run_id(prepared, submit_options).map_err(submit_error),
    }
}

/// The internal error for a coordinated run whose manifest snapshot is not
/// UTF-8.
fn invalid_snapshot_error(run_id: &RunId, error: &FromUtf8Error) -> FaceError {
    FaceError::internal_with_data(
        format!(
            "coordinated run {} has a non-UTF-8 manifest snapshot: {error}",
            run_id.as_str()
        ),
        Some(json!({
            "code": ErrorCode::Internal,
            "run_error": {
                "schema": "spacedeck/run-error-v1",
                "kind": "invalid_snapshot",
                "run_id": run_id.as_str(),
            }
        })),
    )
}

/// The refusal for a run whose authority changed between selection and
/// resumption.
fn resume_authority_changed(run_id: &RunId) -> FaceError {
    FaceError::refused_with_data(
        "the coordinated run authority changed while preparing resume approval; request a fresh plan",
        Some(json!({
            "code": ErrorCode::InvalidArguments,
            "run_error": {
                "schema": "spacedeck/run-error-v1",
                "kind": "authority_changed",
                "run_id": run_id.as_str(),
            },
        })),
    )
}

/// What a matrix resume asks approval for, in the plan's words.
fn matrix_resume_summary(
    manifest_id: &str,
    run_id: &RunId,
    inner: &schedule::Resumption,
    names: &[String],
    command_previews: &[JobPreview],
) -> String {
    let mut summary = format!(
        "resume manifest {:?} run {}: {} of {} job(s) left, placed among {} candidate host(s) ({}). \
         Placement is chosen at drain time, so this approves the job set rather \
         than a host assignment.",
        manifest_id,
        run_id.as_str(),
        inner.remaining.len(),
        inner.planned.len(),
        names.len(),
        names.join(", ")
    );
    manifest::append_command_previews(&mut summary, command_previews);
    if !inner.unread_excluded.is_empty() {
        summary.push_str(&unread_excluded_note(&inner.unread_excluded));
    }
    append_resume_liveness_summary(&mut summary, &inner.liveness_errors);
    summary
}

/// One answer row per host of a finished profile sync.
fn sync_results(
    hosts: &[spacedeck::Host],
    outcomes: Vec<TransferOutcome>,
) -> Vec<answers::SyncResult> {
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
    results
}

fn submit_error(error: schedule::SubmitError) -> FaceError {
    match error {
        schedule::SubmitError::RunCoordinationRequired => FaceError::refused_with_data(
            "manifest submissions require the configured coordinated-run authority",
            Some(json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "coordination_required",
                },
            })),
        ),
        schedule::SubmitError::RunIdNotSelectable => FaceError::refused_with_data(
            "run IDs are selected only by token retry or resume; a new submission cannot choose one",
            Some(json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "run_id_not_selectable",
                },
            })),
        ),
        schedule::SubmitError::RunSelection(error) => coordinated_selection_error(&error),
        schedule::SubmitError::Client(error) => state::coordinated_job_client_error(error),
        // The shared classification rather than a blanket `internal`, as the
        // CLI reads it: a token that belongs to a different submission or a
        // cap increase is the caller's to change, and a token another client
        // is claiming right now is worth a retry.
        other => {
            let code = ErrorCode::from(&other);
            let mut data = json!({"code": code});
            if matches!(
                other,
                schedule::SubmitError::TokenPending { .. }
                    | schedule::SubmitError::GangReservationRefused
            ) {
                data["retryable"] = json!(true);
            }
            match code {
                ErrorCode::Internal | ErrorCode::Unreachable => {
                    FaceError::internal_with_data(other.to_string(), Some(data))
                }
                _ => FaceError::refused_with_data(other.to_string(), Some(data)),
            }
        }
    }
}

fn matrix_resume_preview(
    manifest_id: &str,
    run_id: &RunId,
    found: &schedule::Resumption,
    jobs: Vec<JobPreview>,
) -> answers::ResumePreview {
    answers::ResumePreview {
        schema: answers::schema(),
        ok: true,
        manifest_id: manifest_id.to_owned(),
        run_id: run_id.as_str().to_owned(),
        found_on: found.found_on.clone(),
        total: found.planned.len(),
        already_placed: found.existing.len(),
        remaining: found.remaining.len(),
        placed_now: 0,
        unread_excluded: found.unread_excluded.clone(),
        liveness_errors: resume_liveness_errors(&found.liveness_errors),
        jobs,
    }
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
) -> Result<Vec<JobPreview>, ManifestError> {
    match prepared {
        schedule::PreparedSubmission::Matrix(matrix) => {
            manifest::preview_matrix(&matrix.manifest, &matrix.planned)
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

/// The running jobs of a placement report, as the answer type carries them.
fn running_jobs(running: &[JobOutcome]) -> Vec<answers::RunningJob> {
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

/// A sync's counts, scored as the CLI scores them. `failed` is every transfer
/// that counts against the fan-out: a source missing on some hosts but not all
/// is an idle host, counted in `source_absent` and not in `failed`, though its
/// row still says nothing was transferred. `unreachable` says how many of the
/// failures never reached their host, as `run`'s summary does.
pub(crate) fn sync_counts(outcomes: &[TransferOutcome]) -> answers::SyncCounts {
    let every_absent = sync::every_source_absent(outcomes);
    let failed = outcomes
        .iter()
        .filter(|outcome| outcome.fails_fan_out(every_absent))
        .count();
    answers::SyncCounts {
        total: outcomes.len(),
        ok: outcomes.len() - failed,
        failed,
        unreachable: outcomes
            .iter()
            .filter(|outcome| !outcome.ok() && outcome.unreachable())
            .count(),
        source_absent: outcomes
            .iter()
            .filter(|outcome| outcome.source_absent())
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
pub(crate) fn transfer_binding(transfer: &Transfer) -> Value {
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

/// What a finished transfer's row says about why.
///
/// A failed host was `exit: 255` and nothing else, the failure-without-a-reason
/// `run` had. The core already classifies an unreachable host from ssh's own
/// diagnostic; that is `unreachable` and retryable. Any other failure is
/// `failed`, with rsync's error output, or the verify hook's exit when rsync
/// itself succeeded.
pub(crate) fn transfer_verdict(
    outcome: &TransferOutcome,
) -> (HostStatus, Option<String>, Option<bool>) {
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

/// Whether a listing answered from at least one host, and its refusal fields if none did.
struct ListingVerdict {
    /// `true` when zero hosts were asked or at least one answered.
    ok: bool,
    /// `ErrorCode::Unreachable` when every asked host failed to answer.
    code: Option<ErrorCode>,
    /// Explanation of why the listing could not say anything about the fleet.
    error: Option<String>,
}

/// `ok`, `code` and `error` for a listing over `hosts` hosts of which
/// `unreachable` did not answer.
///
/// The CLI rule of only a listing that reached no host at all failed.
/// One host answering with nothing is an answer.
fn listing_verdict(what: &str, hosts: usize, unreachable: usize) -> ListingVerdict {
    if hosts == 0 || unreachable < hosts {
        return ListingVerdict {
            ok: true,
            code: None,
            error: None,
        };
    }
    ListingVerdict {
        ok: false,
        code: Some(ErrorCode::Unreachable),
        error: Some(format!(
            "no host answered the {what} listing: {unreachable} of {hosts} host(s) could not be \
             asked, so an empty list here says nothing about what is running"
        )),
    }
}

async fn cancel_targets(
    client: &JobClient<'_>,
    targets: &[(spacedeck::Host, JobId)],
    grace: u32,
    concurrency: usize,
) -> Vec<answers::CancelledJob> {
    // Every target is asked, whatever the one before it answered: a failure
    // on the second host used to return an internal error and discard the
    // rows of jobs already stopped, so a caller could not tell what had
    // happened. Hosts are asked at once and one host's jobs
    // one after another, as the command line does: each cancel can wait out
    // its grace on the target, so a series over the fleet took the sum.
    let runs = fanout::host_runs(
        targets
            .iter()
            .map(|(host, id)| (host.name.as_str(), id.as_str())),
    );
    // Pushed in a loop, not mapped through a closure, for the same `Send`
    // reason as the listings above.
    let mut asks = Vec::with_capacity(runs.len());
    for run in runs {
        asks.push(async move {
            let mut answers = Vec::with_capacity(run.len());
            for index in run {
                let (host, id) = &targets[index];
                answers.push((index, cancel_one(client, host, id, grace).await));
            }
            answers
        });
    }
    fanout::in_given_order(fanout::buffered(asks, concurrency).await)
}

async fn cancel_one(
    client: &JobClient<'_>,
    host: &spacedeck::Host,
    id: &JobId,
    grace: u32,
) -> answers::CancelledJob {
    match client.cancel(host, id, grace).await {
        Ok(outcome) => answers::CancelledJob {
            host: host.name.clone(),
            job_id: id.clone(),
            outcome: format!("{outcome:?}"),
            stopped: cancel_stopped(outcome),
            error: None,
            retryable: None,
        },
        Err(error) => {
            let error = FleetError::from(error);
            answers::CancelledJob {
                host: host.name.clone(),
                job_id: id.clone(),
                outcome: "failed".to_owned(),
                stopped: false,
                error: Some(error.message),
                retryable: Some(error.retryable),
            }
        }
    }
}

/// Where a served drain's non-fatal problems go: a failed ledger write or
/// completion hook, or a lost job whose leases could not be reclaimed.
///
/// Dropping them would hide a slot that stays held. They go to the serving
/// process's stderr beside its other operator diagnostics, and onto the
/// answer's note so the client that asked — a browser cockpit, a remote TUI,
/// an agent — hears too: the answers have no field for them.
///
/// Every warning reaches stderr; the note keeps the first
/// [`DrainWarnings::MAX_ON_NOTE`] and counts the rest, since a failing ledger
/// warns once per placed job and the answer would otherwise grow with the run.
/// Kept drain warnings and the count omitted beyond [`DrainWarnings::MAX_ON_NOTE`].
#[derive(Default)]
struct DrainWarningState {
    /// Warnings up to [`DrainWarnings::MAX_ON_NOTE`].
    warnings: Vec<String>,
    /// Count of warnings dropped from the note after [`DrainWarnings::MAX_ON_NOTE`].
    omitted: usize,
}

#[derive(Default)]
struct DrainWarnings(Mutex<DrainWarningState>);

impl DrainWarnings {
    /// What separates each warning on a note. The browser cockpit finds them
    /// by this text: it is `spacedeck_tui::ops::NOTE_WARNING_SEPARATOR`.
    const NOTE_SEPARATOR: &'static str = "; warning: ";

    /// As `spacedeck_tui::ops::MAX_NOTE_WARNINGS`.
    const MAX_ON_NOTE: usize = 8;

    fn report(&self, message: &str) {
        eprintln!("spacedeck: {message}");
        let Ok(mut kept) = self.0.lock() else {
            return;
        };
        if kept.warnings.len() < Self::MAX_ON_NOTE {
            kept.warnings.push(message.to_owned());
        } else {
            kept.omitted += 1;
        }
    }

    fn onto_note(&self, mut note: String) -> String {
        use std::fmt::Write as _;
        let Ok(mut kept) = self.0.lock() else {
            let warning = "drain warning state unavailable (mutex poisoned)";
            eprintln!("spacedeck: {warning}");
            note.push_str(Self::NOTE_SEPARATOR);
            note.push_str(warning);
            return note;
        };
        let DrainWarningState { warnings, omitted } = mem::take(&mut *kept);
        for warning in warnings {
            note.push_str(Self::NOTE_SEPARATOR);
            note.push_str(&warning);
        }
        if omitted > 0 {
            note.push_str(Self::NOTE_SEPARATOR);
            let _ = write!(note, "{omitted} more not shown");
        }
        note
    }
}

/// One host's ranks of a gang: a poll of every retained job, then the
/// matching jobs' metadata for their rank, one read at a time.
///
/// One at a time because the caller already runs up to `max_concurrent`
/// hosts at once, and that is the limit on in-flight SSH operations for the
/// whole command: reading each host's ranks concurrently as well multiplied
/// it, to 256 operations at the default 16. A rank whose metadata cannot be
/// read keeps its row without a rank; only the poll failing fails the host.
/// The caller bounds the whole read.
async fn gang_ranks_on(
    client: &JobClient<'_>,
    host: &spacedeck::Host,
    gang_label: Option<&str>,
) -> Result<Vec<answers::RankRow>, JobClientError> {
    let report = client.poll_scoped(host, &[], PollScope::All).await?;
    let matching: Vec<_> = report
        .jobs
        .iter()
        .filter(|observation| {
            gang_label.is_some_and(|gang| {
                observation.gang.as_deref() == Some(gang)
                    || observation.manifest.as_deref() == Some(gang)
            })
        })
        .collect();
    let mut reads = Vec::with_capacity(matching.len());
    for observation in &matching {
        reads.push(client.meta(host, &observation.id));
    }
    let metas = fanout::buffered(reads, 1).await;
    Ok(matching
        .into_iter()
        .zip(metas)
        .map(|(observation, meta)| answers::RankRow {
            host: host.name.clone(),
            job_id: observation.id.clone(),
            rank: meta.ok().and_then(|m| m.rank),
            tag: observation.tag.clone(),
            status: observation.reconcile(&report.boot_id).to_string(),
            liveness_error: observation.liveness_error.clone(),
        })
        .collect())
}

/// One host's half of a manifest status: the core's counted read asked about
/// this host alone, so the caller can bound it by the host's deadline.
///
/// Infallible in itself (the read reports its own failures in its answer);
/// the `Result` is the shape `transport::within` adds its timeout to.
async fn manifest_jobs_on(
    client: &JobClient<'_>,
    host: &spacedeck::Host,
    manifest_id: &str,
) -> Result<ManifestJobs, JobClientError> {
    Ok(client
        .jobs_of_manifest_counted(slice::from_ref(host), manifest_id, 1)
        .await)
}

#[cfg(test)]
mod tests;
