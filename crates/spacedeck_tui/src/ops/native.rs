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
    CancelledJob, CapacityRow, CheckRow, ConfigHostRow, FinishedJob, FleetOps, GangWatchSnapshot,
    Gated, HistoryRow, IDLE_WINDOW_MS, JobDetail, JobListing, JobRow, LedgerRow, Listing, LogChunk,
    ManifestInput, OpsFuture, Plan, PlanRow, ResumeAnswer, ResumeLivenessError, ResumePreview,
    ResumeRequest, Resumed, RunAnswer, RunRow, RunningJob, SessionListing, SessionRow, SetRow,
    SubmitAnswer, SubmitRequest, Submitted, SyncAnswer, SyncRequest, SyncResult, SyncRow,
    SyncSummary, Synced, UnplacedJob, WATCH_ACTIVE_HARD_CAP, WATCH_LEASE_SECS, WakeAnswer,
    WakeRequest, WakeSent, WatchControlId, WatchControlRequest, WatchEventLog, WatchHeartbeat,
    WatchKind, WatchLifecycle, WatchSpec, WatchStartAnswer, WatchStartRequest, WatchStatus,
    WatchStopped, Woken,
};
use spacedeck::audit::{AuditEntry, AuditLog, Face};
use spacedeck::contract::Summary;
use spacedeck::doctor::LocalStores;
use spacedeck::exec::RunOptions;
use spacedeck::hostset::Usage;
use spacedeck::job::{JobId, JobMeta, JobStatus};
use spacedeck::job_diagnostics::TelemetryContext;
use spacedeck::jobs::{
    CancelOutcome, CancelResolution, CancelSelector, CancelTarget, ContextCache, JobClientError,
    UnreachableCancelHost,
};
use spacedeck::launch::{JobOutcomeRecord, PollScope};
use spacedeck::ledger::{By, Ledger};
use spacedeck::listing::Retention;
use spacedeck::manifest::{JobPreview, PlannedJob};
use spacedeck::ops::{GangWatchError, ReadBounds};
use spacedeck::plan::{Gate, PlanError, PlanStore};
use spacedeck::propose::Proposal;
use spacedeck::ring::{Point, Ring};
use spacedeck::run::{RunAuthorityPin, RunId};
use spacedeck::schedule::{
    CoordinatedResumeError, CoordinatedResumption, DrainReport, Prepared, PreparedSubmission,
    Recorder, ResumeError, Resumption, SubmitError, SubmitOptions, SubmittedSubmission,
};
use spacedeck::session::Backend;
use spacedeck::ssh::SshConfigFile;
use spacedeck::statedir::StateLock;
use spacedeck::sync::{Direction, SyncCancellation, SyncError, SyncProfile, Transfer};
use spacedeck::telemetry::{BlockingAdmission, HostSample};
use spacedeck::token::TokenAuthority;
use spacedeck::usage::UsageCounter;
use spacedeck::{
    audit, capability, contract, doctor, env as spacedeck_env, exec, hostset, job_diagnostics,
    jobs, launch, ledger, listing, manifest, ops, paths, plan, propose, ring, schedule, session,
    ssh, statedir, sync as spacedeck_sync, telemetry, transport, wake,
};
use std::collections::BTreeSet;
use std::collections::hash_map::DefaultHasher;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, mpsc};
use std::time::Instant;
use std::{env, fs, mem, slice, sync, time};
use tokio::sync::{mpsc as tokio_mpsc, watch};
use tokio::time as tokio_time;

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
struct DrainWarnings(Mutex<(Vec<String>, usize)>);

impl DrainWarnings {
    fn push(&self, message: &str) {
        let Ok(mut kept) = self.0.lock() else {
            return;
        };
        if kept.0.len() < super::MAX_NOTE_WARNINGS {
            kept.0.push(message.to_owned());
        } else {
            kept.1 += 1;
        }
    }

    fn take(&self) -> Vec<String> {
        let Ok(mut kept) = self.0.lock() else {
            return vec![
                "drain warning diagnostics unavailable (warning recorder lock poisoned)".to_owned(),
            ];
        };
        let (mut warnings, omitted) = mem::take(&mut *kept);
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
    hosts: BTreeMap<JobId, String>,
    order: VecDeque<JobId>,
}

impl JobHostCache {
    fn insert(&mut self, id: JobId, host: String) {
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

    fn remove(&mut self, id: &JobId) {
        self.hosts.remove(id);
        self.order.retain(|cached| cached != id);
    }

    fn extend<I>(&mut self, bindings: I)
    where
        I: IntoIterator<Item = (JobId, String)>,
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
    contexts: ContextCache,
    /// Successful read-only job placement, bounded to this cockpit's life.
    job_hosts: Mutex<JobHostCache>,
    sampler: sync::Arc<Sampler>,
    /// The telemetry ring the sampler appends to, read back for trends.
    ring: Option<Ring>,
    /// Shared admission for local filesystem reads and sampler ring writes.
    ///
    /// Every synchronous state operation from this native face shares the
    /// core gate with the sampler. A single process-wide budget prevents a
    /// refresh burst from retaining an unbounded set of blocking jobs.
    blocking: BlockingAdmission,
    /// Where plan tokens live, so the Config view can show and revoke them.
    plans: Option<PlanStore>,
    /// The audit log, read back as history and as the Run view's recall.
    audit: Option<AuditLog>,
    /// The observed-job ledger selected at this cockpit's boundary.
    ///
    /// Keeping the selection here makes submit, resume, the ledger pane
    /// and doctor inspect the same store. Tests can pass `None` without
    /// discovering the operator's ledger.
    ledger: Option<Ledger>,
    /// The configuration file, for `e` and for the host proposer.
    config_path: Option<PathBuf>,
    /// The read-path counter, when `[usage] enabled = true`.
    usage: Option<UsageCounter>,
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
    counted: Mutex<BTreeSet<String>>,
    /// Client-attached interactive operations owned by this cockpit.
    watches: Arc<Mutex<BTreeMap<String, NativeWatch>>>,
    /// Native plans retain their complete watch request until confirmation.
    watch_plans: Arc<Mutex<BTreeMap<String, PendingWatchPlan>>>,
}

/// Finished watches whose status one cockpit keeps readable.
const WATCH_FINISHED_HISTORY: usize = 64;
/// Unconfirmed watch plans one cockpit keeps.
const WATCH_PLAN_HISTORY: usize = 64;

/// A planned watch waiting for its confirmation.
struct PendingWatchPlan {
    /// When the plan store stops honouring the token, in epoch seconds.
    expires_at: u64,
    request: WatchStartRequest,
}

/// Drops plans whose token has expired, then the soonest to expire until
/// one more fits: a cockpit left open that plans and never confirms would
/// otherwise keep every request it ever planned.
fn forget_stale_watch_plans(plans: &mut BTreeMap<String, PendingWatchPlan>, now: u64) {
    plans.retain(|_, plan| plan.expires_at > now);
    while plans.len() >= WATCH_PLAN_HISTORY {
        let Some(oldest) = plans
            .iter()
            .min_by_key(|(_, plan)| plan.expires_at)
            .map(|(token, _)| token.clone())
        else {
            break;
        };
        plans.remove(&oldest);
    }
}

/// Keeps every watch that still runs and the most recent finished ones.
/// Operation identifiers sort by mint time, so the first finished entries
/// are the oldest.
fn forget_old_finished_watches(watches: &mut BTreeMap<String, NativeWatch>) {
    let finished: Vec<String> = watches
        .iter()
        .filter(|(_, entry)| {
            entry
                .status
                .lock()
                .is_ok_and(|state| state.lifecycle.is_terminal())
        })
        .map(|(operation_id, _)| operation_id.clone())
        .collect();
    let excess = finished.len().saturating_sub(WATCH_FINISHED_HISTORY);
    for operation_id in finished.iter().take(excess) {
        watches.remove(operation_id);
    }
}

/// Mutable state shared by a native watch's worker and its lifecycle calls.
struct NativeWatch {
    control_id: WatchControlId,
    request: WatchStartRequest,
    status: Arc<Mutex<NativeWatchStatus>>,
    cancel: watch::Sender<bool>,
}

struct NativeWatchStatus {
    kind: WatchKind,
    lifecycle: WatchLifecycle,
    deadline: Instant,
    error: Option<String>,
    snapshot: Option<GangWatchSnapshot>,
    events: WatchEventLog,
}

impl NativeWatchStatus {
    /// Whether the lease has nothing left to renew or expire: the watch ended,
    /// detached, or runs unsupervised. [`WatchLifecycle::is_terminal`] counts
    /// detached and unsupervised watches as terminal, so it answers alone.
    fn lease_is_over(&self) -> bool {
        self.lifecycle.is_terminal()
    }

    /// Ends a lease that has reached its deadline and records `note`; false
    /// while the lease still has time.
    fn expire_if_due(&mut self, note: &str) -> bool {
        if Instant::now() < self.deadline {
            return false;
        }
        self.lifecycle = match self.kind {
            WatchKind::Gang => WatchLifecycle::Unsupervised,
            WatchKind::Sync => WatchLifecycle::Expired,
        };
        self.events.push("lease_expired", note);
        true
    }
}

/// Resolved sync profile, host list, watched paths, and transfers for a sync watch.
struct SyncWatchData {
    /// Configured sync profile to run on changes.
    profile: SyncProfile,
    /// Target hosts selected for the sync watch.
    profile_hosts: Vec<Host>,
    /// Local source paths watched for filesystem events.
    paths: Vec<PathBuf>,
    /// Pre-built per-host transfer specifications.
    transfers: Vec<Transfer>,
}

struct PreparedWatch {
    request: WatchStartRequest,
    plan_token: Option<String>,
    hosts: Vec<Host>,
    sync_data: Option<SyncWatchData>,
    snapshot: Option<GangWatchSnapshot>,
    summary: String,
}

struct PreparedSync {
    profile: SyncProfile,
    expression: String,
    hosts: Vec<Host>,
    names: Vec<String>,
    transfers: Vec<Transfer>,
    summary: String,
}

struct PreparedSubmit {
    request: SubmitRequest,
    prepared: Prepared,
    authority_pin: RunAuthorityPin,
    names: Vec<String>,
    jobs: Vec<JobPreview>,
    summary: String,
}

struct PreparedResume {
    request: ResumeRequest,
    found: Resumption,
    coordinated: Option<CoordinatedResumption>,
    search_expression: String,
    names: Vec<String>,
    jobs: Vec<JobPreview>,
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
    fn gate<'a>(&'a self, token: Option<&'a str>, plan_only: bool) -> Gate<'a> {
        spacedeck::plan::Gate {
            face: Face::Tui,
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
async fn wait_for_watch_cancel(receiver: &mut watch::Receiver<bool>) {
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
    contexts: ContextCache,
    hosts: Vec<Host>,
    max_concurrent: usize,
    status: Arc<Mutex<NativeWatchStatus>>,
    cancel: watch::Receiver<bool>,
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
            (
                WatchSpec::Sync(_),
                Some(SyncWatchData {
                    profile,
                    profile_hosts: _,
                    paths,
                    transfers,
                }),
                None,
            ) => Self::run_sync(profile, paths, transfers, max_concurrent, status, cancel).await,
            (WatchSpec::Gang(spec), None, Some(snapshot)) => {
                Self::run_gang(
                    transport,
                    contexts,
                    hosts,
                    snapshot,
                    time::Duration::from_secs(spec.interval_secs.max(1)),
                    status,
                    cancel,
                )
                .await
            }
            _ => Err("invalid native watch worker request".to_owned()),
        }
    }

    async fn run_sync(
        profile: SyncProfile,
        paths: Vec<PathBuf>,
        transfers: Vec<Transfer>,
        max_concurrent: usize,
        status: Arc<Mutex<NativeWatchStatus>>,
        mut cancel: watch::Receiver<bool>,
    ) -> Result<WatchLifecycle, String> {
        let cancellation = SyncCancellation::new();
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
                match spacedeck_sync::execute_all_with_cancel(
                    &transfers,
                    &profile.verify,
                    max_concurrent,
                    &cancellation,
                )
                .await
                {
                    Ok(outcomes) => {
                        let ok = outcomes.iter().filter(|outcome| outcome.ok()).count();
                        let truncated = outcomes.iter().filter(|outcome| outcome.truncated).count();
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
        let watch = spacedeck_sync::watch_with_cancel(&paths, &cancellation, callback);
        tokio::pin!(watch);
        tokio::select! {
            result = &mut watch => result.map(|()| WatchLifecycle::Completed).map_err(|error| error.to_string()),
            () = wait_for_watch_cancel(&mut cancel) => {
                cancellation.cancel();
                match watch.await {
                    Ok(()) | Err(SyncError::Cancelled { .. }) => {
                        Ok(WatchLifecycle::Detached)
                    }
                    Err(error) => Err(error.to_string()),
                }
            }
        }
    }

    async fn run_gang(
        transport: Arc<spacedeck::HostTransport>,
        contexts: ContextCache,
        hosts: Vec<Host>,
        snapshot: GangWatchSnapshot,
        interval: time::Duration,
        status: Arc<Mutex<NativeWatchStatus>>,
        mut cancel: watch::Receiver<bool>,
    ) -> Result<WatchLifecycle, String> {
        let client = spacedeck::jobs::JobClient::with_contexts(transport.as_ref(), contexts);
        ops::run_gang_watch(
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
    status: &Arc<Mutex<NativeWatchStatus>>,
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

fn spawn_watch_reaper(status: &Arc<Mutex<NativeWatchStatus>>, cancel: watch::Sender<bool>) {
    let status = Arc::clone(status);
    tokio::spawn(async move {
        loop {
            tokio_time::sleep(time::Duration::from_secs(1)).await;
            let Ok(mut state) = status.lock() else {
                return;
            };
            if state.lease_is_over() {
                return;
            }
            if state.expire_if_due("client lease expired; operation detached") {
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
    pub fn try_new<T>(config: Config, inventory: Inventory, transport: T) -> Result<Self, String>
    where
        T: Into<spacedeck::HostTransport>,
    {
        Self::try_new_with_ledger(config, inventory, transport, Ledger::discover())
    }

    /// Builds a data source with an explicitly selected ledger.
    ///
    /// The native application boundary uses [`Self::try_new`], which selects
    /// the operator's conventional ledger once. Fixture callers use this
    /// constructor to avoid ambient ledger discovery; other stores still
    /// need their own fixture isolation.
    ///
    /// # Errors
    ///
    /// When `@all` does not resolve — an inventory with no usable hosts is
    /// worth refusing at start-up rather than showing as an empty grid.
    pub fn try_new_with_ledger<T>(
        config: Config,
        inventory: Inventory,
        transport: T,
        ledger: Option<Ledger>,
    ) -> Result<Self, String>
    where
        T: Into<spacedeck::HostTransport>,
    {
        let transport = transport.into();
        let set =
            HostSet::resolve("@all", &inventory, Allowlist::Enforced).map_err(|e| e.to_string())?;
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
        let ring =
            Ring::discover(config.defaults.ring_samples).map(|ring| ring.with_sampled_by("native"));
        let blocking = BlockingAdmission::new(telemetry::DEFAULT_BLOCKING_READS);
        let sampler = sync::Arc::new(
            Sampler::new(config.defaults.sampler_ttl)
                .with_deadline(config.defaults.telemetry_timeout)
                .with_ring(ring.clone())
                .with_blocking_admission(blocking.clone()),
        );
        let usage = UsageCounter::if_enabled(&config.usage);
        Ok(Self {
            usage,
            config,
            inventory,
            transport: Arc::new(transport),
            hosts,
            contexts: ContextCache::default(),
            job_hosts: Mutex::new(JobHostCache::default()),
            sampler,
            ring,
            blocking,
            plans: PlanStore::discover(),
            audit: AuditLog::discover(),
            ledger,
            config_path: None,
            counted: Mutex::new(BTreeSet::new()),
            watches: Arc::new(Mutex::new(BTreeMap::new())),
            watch_plans: Arc::new(Mutex::new(BTreeMap::new())),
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
    ) -> Recorder<'a> {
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
    fn read_bounds(&self) -> ReadBounds {
        ReadBounds::new(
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
    pub fn with_config_path(mut self, path: Option<PathBuf>) -> Self {
        self.config_path = path;
        self
    }

    /// The hosts a set expression names, or an empty list if it does not
    /// resolve.
    ///
    /// Read-only: these are the hosts a view is about to *show*, so a host
    /// tagged `no-exec` is one of them.
    fn resolve_hosts(&self, expression: &str) -> Vec<Host> {
        self.resolve_with(expression, Usage::ReadOnly)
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
        // This view has nowhere to say which hosts it set aside, so a host
        // outside its own window refuses the run rather than vanishing from
        // it.
        if let Some(refusal) = schedule::window_refusal_now(&hosts) {
            return Err(refusal);
        }
        let mut script = spacedeck::Script::new(command.to_vec());
        if let Some(cwd) = cwd {
            script = script.with_cwd(cwd);
        }
        // Refused rather than sent empty, as `run --env` refuses: a command
        // running with a credential silently absent is the failure the
        // field exists to avoid. The rule is the core's; the wording is
        // this face's, because the field has a different name here.
        let carried = spacedeck_env::carried(env).map_err(|missing| {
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
    fn run_options(&self) -> RunOptions {
        RunOptions::for_commands(&self.config.defaults)
    }

    /// Refuses an incomplete coordinated-run authority before any host
    /// probe or target contact.
    fn coordinated_authority(&self) -> Result<&TokenAuthority, OpsError> {
        let authority =
            self.config.token_authority.as_ref().ok_or_else(|| {
                OpsError::refused(SubmitError::RunCoordinationRequired.to_string())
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
        if !Path::new(state_root).is_absolute() {
            return Err(OpsError::refused(format!(
                "coordinated-run authority host {} state_root is not absolute",
                host.name
            )));
        }
        Ok(authority)
    }

    /// The deployment's half of a submit's options, as the other faces
    /// build it from the same configuration.
    fn submit_options(&self, token: Option<String>, drain_to_completion: bool) -> SubmitOptions {
        SubmitOptions {
            token,
            allow_degraded: false,
            drain_to_completion,
            retention_days: self.config.defaults.job_retention_days,
            concurrency: self.config.defaults.max_concurrent,
            env_passthrough: self.config.defaults.env_passthrough.clone(),
            max_tenants: Some(self.config.limits.max_tenants),
            sampler: Some(sync::Arc::clone(&self.sampler)),
            run_id: None,
            wall_clock: None,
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
        self.resolve_with(expression, Usage::Exec)
    }

    /// The cockpit's one call into the core resolver.
    ///
    /// `Allowlist::Enforced`, always: the cockpit has no
    /// `--unsafe-any-host` and is not going to grow one from a keystroke.
    fn resolve_with(&self, expression: &str, usage: Usage) -> Result<Vec<Host>, String> {
        hostset::resolve_hosts(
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
    fn record(&self, entry: &AuditEntry) {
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
                    statedir::read_to_string_bounded(
                        Path::new(&read_path),
                        statedir::MAX_STATE_READ_BYTES,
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
                plan::DEFAULT_TTL_SECS,
                plan::now_secs(),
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
            .consume(token, action, plan::now_secs())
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
                "env_passthrough_values": spacedeck_env::lift(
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
        let decision = plan::check(
            store,
            &gate,
            self.config.limits.autoconfirm_max_hosts,
            plan::now_secs(),
        )
        .map_err(|error| OpsError::new(OpsErrorKind::Other, error.to_string()))?;
        let plan::Gated::Confirm { plan, .. } = decision else {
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
    fn consume_bound_plan(&self, token: &str, binding: &NativePlanBinding) -> Result<(), OpsError> {
        let Some(store) = &self.plans else {
            return Err(OpsError::refused(
                "cannot confirm a native plan without a plan store",
            ));
        };
        let gate = binding.gate(Some(token), false);
        let decision = plan::check(
            store,
            &gate,
            self.config.limits.autoconfirm_max_hosts,
            plan::now_secs(),
        )
        .map_err(|error| OpsError::refused(error.to_string()))?;
        match decision {
            plan::Gated::Proceed { .. } => Ok(()),
            plan::Gated::Confirm { .. } => Err(OpsError::new(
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

    fn planned_binding(planned: &[PlannedJob]) -> Vec<serde_json::Value> {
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
        let remaining: Vec<_> = prepared
            .found
            .remaining
            .iter()
            .map(|job| job.index as u64)
            .collect();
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

    fn transfer_binding(transfer: &Transfer) -> serde_json::Value {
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
        if let Some(SyncWatchData {
            profile,
            profile_hosts: _,
            paths,
            transfers,
        }) = sync_data
        {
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
    fn prepare_sync_watch(&self, spec: &super::SyncWatchSpec) -> Result<SyncWatchData, OpsError> {
        let profile = self.sync_watch_profile(&spec.profile)?;
        let hosts = self.sync_watch_hosts(spec, &profile)?;
        let transfers = Self::sync_watch_transfers(spec, &profile, &hosts)?;
        let paths = profile
            .sources
            .iter()
            .map(|source| PathBuf::from(expand_tilde(source)))
            .collect();
        Ok(SyncWatchData {
            profile,
            profile_hosts: hosts,
            paths,
            transfers,
        })
    }

    fn sync_watch_profile(&self, name: &str) -> Result<SyncProfile, OpsError> {
        let profile = spacedeck_sync::lookup(&self.config.sync, name)
            .map_err(|error| OpsError::not_found(error.to_string()))?
            .clone();
        profile
            .validate(name)
            .map_err(|error| OpsError::refused(error.to_string()))?;
        if profile.direction != Direction::Push {
            return Err(OpsError::refused(
                "watch only supports configured push profiles; a pull would need a target-side watcher",
            ));
        }
        Ok(profile)
    }

    fn sync_watch_hosts(
        &self,
        spec: &super::SyncWatchSpec,
        profile: &SyncProfile,
    ) -> Result<Vec<Host>, OpsError> {
        let profile_expression = profile
            .host_set(&spec.profile)
            .map_err(|error| OpsError::refused(error.to_string()))?;
        let profile_hosts = self.resolve_hosts(&profile_expression);
        let (expression, hosts) = match spec.on.as_deref() {
            None => (profile_expression, profile_hosts),
            Some(on) => {
                let narrowed = self.resolve_hosts(on);
                let allowed: BTreeSet<&str> = profile_hosts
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
                let selected: BTreeSet<&str> =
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
        Ok(hosts)
    }

    fn sync_watch_transfers(
        spec: &super::SyncWatchSpec,
        profile: &SyncProfile,
        hosts: &[Host],
    ) -> Result<Vec<Transfer>, OpsError> {
        let mut transfers = Vec::with_capacity(hosts.len());
        for host in hosts {
            transfers.push(
                profile
                    .transfer_for_host(&spec.profile, host, false)
                    .map_err(|error| OpsError::refused(error.to_string()))?,
            );
        }
        Ok(transfers)
    }

    fn prepare_cancel_resolution<'a>(
        job: &str,
        resolution: CancelResolution<'a>,
    ) -> Result<CancelPreparation<'a>, OpsError> {
        let unanswered = resolution.unreachable_hosts();
        let CancelResolution {
            targets,
            unreachable,
        } = resolution;
        if targets.is_empty() {
            return Err(unreachable_cancel_error(job, unreachable)
                .unwrap_or_else(|| OpsError::not_found(format!("no job {job} on any host"))));
        }
        let unreachable = unreachable
            .into_iter()
            .map(|entry| CancelUnreachable {
                host: entry.host.name.clone(),
                retryable: cancel_error_retryable(&entry.error),
                error: entry.error.to_string(),
            })
            .collect();
        let mut names: Vec<String> = targets
            .iter()
            .map(|target| target.host.name.clone())
            .collect();
        names.dedup();
        let summary = cancel_plan_summary(job, &names, &unanswered);
        Ok(CancelPreparation {
            targets,
            unreachable,
            unanswered,
            names,
            summary,
        })
    }

    fn cancel_plan(
        &self,
        request: &CancelRequest,
        prepared: &CancelPreparation<'_>,
    ) -> Result<Option<CancelAnswer>, OpsError> {
        if !request.plan_only {
            return Ok(None);
        }
        if request.plan_token.is_some() {
            return Err(OpsError::refused(
                "a cancel plan request cannot also consume a plan token",
            ));
        }
        Ok(Some(Gated::Plan(self.make_plan(
            "job_cancel",
            prepared.summary.clone(),
            prepared.names.clone(),
            request.clone(),
        )?)))
    }

    fn record_cancel_attempt(&self, request: &CancelRequest, prepared: &CancelPreparation<'_>) {
        // Record before reporting failure: a cancel whose every target failed
        // may still have delivered SIGTERM. Hosts it could not ask are named too.
        let audited: BTreeSet<&String> = prepared
            .names
            .iter()
            .chain(prepared.unanswered.iter())
            .collect();
        self.record(
            &AuditEntry::new(Face::Tui, "cancel")
                .on(prepared.names.join(","))
                .hosts(audited)
                .argv([request.job.clone()]),
        );
    }

    /// Converts mutable native state into the public status type.
    fn public_watch_status(operation_id: &str, state: &NativeWatchStatus) -> WatchStatus {
        let snapshot = state.events.snapshot();
        let lease_secs = (!state.lifecycle.is_terminal()
            && !matches!(
                state.lifecycle,
                WatchLifecycle::Detached | WatchLifecycle::Unsupervised
            ))
        .then(|| {
            state
                .deadline
                .saturating_duration_since(Instant::now())
                .as_secs()
        });
        WatchStatus {
            operation_id: operation_id.to_owned(),
            kind: state.kind,
            lifecycle: state.lifecycle,
            lease_secs,
            error: state.error.clone(),
            snapshot: state.snapshot.clone(),
            events: snapshot.events,
            dropped_events: snapshot.dropped_events,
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
        status: &Arc<Mutex<NativeWatchStatus>>,
        cancel: watch::Sender<bool>,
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
        let profile = spacedeck_sync::lookup(&self.config.sync, &request.profile)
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
                let allowed: BTreeSet<&str> = profile_hosts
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
                let selected: BTreeSet<&str> =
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
        let transfers: Vec<_> = hosts
            .iter()
            .map(|host| {
                profile
                    .transfer_for_host(&request.profile, host, false)
                    .map_err(|error| OpsError::refused(error.to_string()))
            })
            .collect::<Result<_, _>>()?;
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
        let mut entry = AuditEntry::new(Face::Tui, "sync")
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
        let outcomes = spacedeck_sync::execute_all(
            &prepared.transfers,
            &prepared.profile.verify,
            self.config.defaults.max_concurrent,
        )
        .await
        .map_err(|error| OpsError::new(OpsErrorKind::Other, error.to_string()))?;
        self.record(
            &AuditEntry::new(Face::Tui, "sync")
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
        let every_absent = spacedeck_sync::every_source_absent(&outcomes);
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
                .map(|plan| plan.request.clone())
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
        let coordinated_requested = spec.run_id.is_some() || self.config.token_authority.is_some();
        let hosts = self.gang_watch_hosts(&spec.on, coordinated_requested)?;
        let client = self.job_client();
        let snapshot = self
            .gang_watch_snapshot(
                &client,
                &hosts,
                &mut spec,
                approved_snapshot,
                coordinated_requested,
            )
            .await?;
        Self::check_gang_snapshot(&spec, &snapshot, approved_snapshot)?;
        let summary = format!(
            "watch gang {:?} across {} member(s), policy {:?}",
            spec.gang_id,
            snapshot.members.len(),
            snapshot.policy
        );
        Ok((hosts, spec, snapshot, summary))
    }

    /// The hosts a gang watch reads: the exec-checked set when a coordinated
    /// run is asked for, the plain resolution otherwise; never an empty set.
    fn gang_watch_hosts(
        &self,
        on: &str,
        coordinated_requested: bool,
    ) -> Result<Vec<Host>, OpsError> {
        let hosts = if coordinated_requested {
            self.exec_hosts(on).map_err(OpsError::refused)?
        } else {
            self.resolve_hosts(on)
        };
        if hosts.is_empty() {
            return Err(OpsError::not_found(format!("{on} matched no hosts")));
        }
        Ok(hosts)
    }

    /// Takes the membership snapshot a gang watch starts from, through the
    /// run authority when a coordinated run is asked for.
    async fn gang_watch_snapshot(
        &self,
        client: &JobClient<'_>,
        hosts: &[Host],
        spec: &mut super::GangWatchSpec,
        approved_snapshot: Option<&super::GangWatchSnapshot>,
        coordinated_requested: bool,
    ) -> Result<super::GangWatchSnapshot, OpsError> {
        if coordinated_requested {
            return self
                .coordinated_gang_snapshot(client, hosts, spec, approved_snapshot)
                .await;
        }
        ops::snapshot_gang_watch(client, hosts, spec, self.read_bounds())
            .await
            .map_err(gang_watch_error)
    }

    /// Snapshots a gang through the run authority and binds the spec to the
    /// run it found; a gang with no coordinated run is read as a legacy one
    /// unless the approved plan named a run.
    async fn coordinated_gang_snapshot(
        &self,
        client: &JobClient<'_>,
        hosts: &[Host],
        spec: &mut super::GangWatchSpec,
        approved_snapshot: Option<&super::GangWatchSnapshot>,
    ) -> Result<super::GangWatchSnapshot, OpsError> {
        let authority = self.coordinated_authority()?;
        match ops::snapshot_gang_watch_with_authority(
            client,
            authority,
            self.inventory.hosts(),
            hosts,
            spec,
            self.read_bounds(),
        )
        .await
        {
            Ok(snapshot) => {
                spec.run_id.clone_from(&snapshot.run_id);
                Ok(snapshot)
            }
            Err(GangWatchError::NoCoordinatedRun { .. }) if spec.run_id.is_none() => {
                if approved_snapshot.is_some_and(|snapshot| snapshot.run_id.is_some()) {
                    return Err(OpsError::refused(
                        "the coordinated gang run from the watch plan no longer exists",
                    ));
                }
                ops::snapshot_gang_watch(client, hosts, spec, self.read_bounds())
                    .await
                    .map_err(gang_watch_error)
            }
            Err(error) => Err(gang_watch_error(error)),
        }
    }

    /// Refuses a snapshot that is not the requested gang, or that differs
    /// from the one the plan approved.
    fn check_gang_snapshot(
        spec: &super::GangWatchSpec,
        snapshot: &super::GangWatchSnapshot,
        approved_snapshot: Option<&super::GangWatchSnapshot>,
    ) -> Result<(), OpsError> {
        if snapshot.manifest_id != spec.gang_id || snapshot.members.is_empty() {
            return Err(OpsError::refused(
                "the gang snapshot does not match the requested operation",
            ));
        }
        if approved_snapshot.is_some_and(|approved| approved != snapshot) {
            return Err(OpsError::refused(
                "gang membership changed after planning; create a new watch plan",
            ));
        }
        Ok(())
    }

    async fn prepare_watch(&self, request: &WatchStartRequest) -> Result<PreparedWatch, OpsError> {
        let plan_token = request.plan_token.clone();
        let mut effective_request = self.effective_watch_request(request)?;
        let (hosts, sync_data, snapshot, summary) = match &request.spec {
            WatchSpec::Sync(spec) => {
                let sync_data = self.prepare_sync_watch(spec)?;
                let hosts = sync_data.profile_hosts.clone();
                let names: Vec<String> = hosts.iter().map(|host| host.name.clone()).collect();
                let summary = format!(
                    "watch sync push profile {:?} across {} host(s): {}",
                    spec.profile,
                    names.len(),
                    names.join(", ")
                );
                (hosts, Some(sync_data), None, summary)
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
        let payload =
            self.watch_approval_payload(&request, &hosts, sync_data.as_ref(), snapshot.as_ref())?;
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
        let mut plans = self
            .watch_plans
            .lock()
            .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch plan lock poisoned"))?;
        forget_stale_watch_plans(&mut plans, plan::now_secs());
        plans.insert(
            plan.token.clone(),
            PendingWatchPlan {
                expires_at: plan.expires_at,
                request: request.clone(),
            },
        );
        drop(plans);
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
            self.spend_watch_plan(
                token,
                &request,
                &hosts,
                sync_data.as_ref(),
                snapshot.as_ref(),
                &summary,
            )?;
        }
        let mut watches = self
            .watches
            .lock()
            .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch registry lock poisoned"))?;
        if let Some(answer) = Self::bound_watch_answer(&watches, &request) {
            return answer;
        }
        self.check_watch_capacity(&watches)?;
        forget_old_finished_watches(&mut watches);
        let operation_id = JobId::mint().to_string();
        let (cancel, _receiver) = watch::channel(false);
        let kind = request.spec.kind();
        let status = Arc::new(Mutex::new(NativeWatchStatus {
            kind,
            lifecycle: WatchLifecycle::Starting,
            deadline: Instant::now() + time::Duration::from_secs(WATCH_LEASE_SECS),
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

    /// Consumes the approved plan a watch start confirms and forgets its
    /// pending record.
    fn spend_watch_plan(
        &self,
        token: &str,
        request: &WatchStartRequest,
        hosts: &[Host],
        sync_data: Option<&SyncWatchData>,
        snapshot: Option<&GangWatchSnapshot>,
        summary: &str,
    ) -> Result<(), OpsError> {
        self.consume_watch_plan(token, request, hosts, sync_data, snapshot, summary)?;
        self.watch_plans
            .lock()
            .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch plan lock poisoned"))?
            .remove(token);
        Ok(())
    }

    /// The answer for a control identity that already owns a watch: that
    /// watch again for the same inputs, a refusal for different ones.
    fn bound_watch_answer(
        watches: &BTreeMap<String, NativeWatch>,
        request: &WatchStartRequest,
    ) -> Option<Result<WatchStartAnswer, OpsError>> {
        for (operation_id, entry) in watches {
            if entry.control_id == request.control_id {
                let mut prior = entry.request.clone();
                prior.plan_only = false;
                prior.plan_token = None;
                if &prior == request {
                    return Some(
                        Self::public_watch_started(operation_id, entry)
                            .map(WatchStartAnswer::Started),
                    );
                }
                return Some(Err(OpsError::refused(
                    "watch control identity is already bound to different effective inputs",
                )));
            }
        }
        None
    }

    /// The inventory entry for a name, refused the same way everywhere.
    fn host_named(&self, host: &str) -> Result<&Host, OpsError> {
        self.inventory.get(host).ok_or_else(|| {
            OpsError::not_found(format!("{host} is not in the inventory")).on_host(host)
        })
    }

    /// The host a job was last found on, while the inventory still has it; a
    /// binding to a host that has left the inventory is dropped.
    fn cached_job_host(&self, id: &JobId) -> Result<Option<&Host>, OpsError> {
        let cached = self
            .job_hosts
            .lock()
            .map_err(|_| OpsError::new(OpsErrorKind::Other, "job host cache lock poisoned"))?
            .hosts
            .get(id)
            .cloned();
        if let Some(host_name) = cached {
            if let Some(host) = self.inventory.get(&host_name) {
                return Ok(Some(host));
            }
            self.job_hosts
                .lock()
                .map_err(|_| OpsError::new(OpsErrorKind::Other, "job host cache lock poisoned"))?
                .remove(id);
        }
        Ok(None)
    }

    /// Finds the host holding a job, so a per-job read does not fan out
    /// twice. Successful placement is cached for this cockpit lifetime;
    /// misses are never cached because target state can change.
    ///
    /// The search itself is the core's, and fanned out there: this face
    /// walked the fleet one host at a time, so opening a log with one
    /// machine switched off waited for its whole `connect_timeout` first.
    async fn host_of(&self, id: &JobId) -> Result<&Host, OpsError> {
        if let Some(host) = self.cached_job_host(id)? {
            return Ok(host);
        }
        let client = self.job_client();
        match ops::lookup_job(&client, &self.hosts, id, self.read_bounds()).await {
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

    /// Appends an accepted proposal to the configuration and records the
    /// grant; a proposal that would only be written commented out is refused.
    fn append_proposed_host(
        &self,
        path: &Path,
        alias: &str,
        proposal: &Proposal,
    ) -> Result<String, OpsError> {
        if proposal.accepted == 0 {
            return Err(OpsError::refused(format!(
                "{alias} is not something to add unreviewed; edit the file by hand"
            )));
        }
        // Appended, never rewritten. The configuration is the operator's
        // file and holds comments this has no business reflowing, so the
        // block goes on the end exactly as `config init --write` renders
        // it and the operator moves it if they care where it sits.
        append_host_block(path, alias, &proposal.rendered)?;
        // A grant of access is the one thing the trail must never miss.
        self.record(
            &AuditEntry::new(Face::Tui, "config add-host")
                .hosts([alias.to_owned()])
                .argv([alias.to_owned(), path.display().to_string()]),
        );
        Ok(format!(
            "{alias} added to {} — restart the cockpit to load it",
            path.display()
        ))
    }

    /// Plans one host's wake, refusing a request that also carries a token
    /// and a host no packet can be built for.
    fn plan_wake(&self, entry: &Host, request: &WakeRequest) -> Result<WakeAnswer, OpsError> {
        if request.plan_token.is_some() {
            return Err(OpsError::refused(
                "a wake plan request cannot also consume a plan token",
            ));
        }
        // A plan for a packet that cannot be built is refused as
        // the send would be, before a confirmation offers it: a
        // host with no `mac` used to be asked "wake it?" and only
        // refused after `y`.
        wake::packets_for(slice::from_ref(entry))
            .map_err(|e| OpsError::refused(e.to_string()).on_host(&request.host))?;
        Ok(Gated::Plan(self.make_plan(
            "wake",
            format!("wake host {}", request.host),
            vec![entry.name.clone()],
            request.clone(),
        )?))
    }

    async fn prepare_submit(&self, request: &SubmitRequest) -> Result<PreparedSubmit, OpsError> {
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
        let prepared = schedule::prepare_submit(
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
        let jobs = manifest::preview_matrix(&prepared.manifest, &prepared.planned)
            .map_err(|error| OpsError::refused(error.to_string()))?;
        let mut summary = summary;
        manifest::append_command_previews(&mut summary, &jobs);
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
        let submission = PreparedSubmission::Matrix(prepared.prepared.clone());
        let run_id = schedule::submission_run_id(&submission, &options)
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
            &AuditEntry::new(Face::Tui, "submit")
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
    ) -> Result<(SubmitOptions, TokenAuthority), OpsError> {
        let request = &prepared.request;
        let token = request.plan_token.as_deref();
        let selected_run_id = Self::selected_submit_run_id(request)?;
        let authority = self.coordinated_authority()?;
        if token.is_some() {
            self.check_submit_authority_pin(authority, prepared).await?;
        }
        let mut options =
            self.submit_options(Some(request.idempotency_token.clone()), request.drain);
        options.run_id.clone_from(&selected_run_id);
        let expected_run_id =
            Self::expected_submit_run_id(prepared, &options, selected_run_id.as_ref())?;
        options.run_id = Some(expected_run_id.clone());
        if let Some(token) = token {
            self.consume_submit_plan(token, prepared, &expected_run_id)?;
        }
        Ok((options, authority.clone()))
    }

    /// The run a submit confirmation names, refused when the run ID and the
    /// plan token do not come together.
    fn selected_submit_run_id(request: &SubmitRequest) -> Result<Option<RunId>, OpsError> {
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
        request
            .run_id
            .as_deref()
            .map(|value| {
                RunId::parse(value.to_owned()).map_err(|error| OpsError::refused(error.to_string()))
            })
            .transpose()
    }

    /// Refuses a confirmation whose run authority is no longer the one its
    /// plan measured.
    async fn check_submit_authority_pin(
        &self,
        authority: &TokenAuthority,
        prepared: &PreparedSubmit,
    ) -> Result<(), OpsError> {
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
        Ok(())
    }

    /// The run ID this submission derives now, refused when it is not the
    /// one the confirmation selected.
    fn expected_submit_run_id(
        prepared: &PreparedSubmit,
        options: &SubmitOptions,
        selected_run_id: Option<&RunId>,
    ) -> Result<RunId, OpsError> {
        let submission = PreparedSubmission::Matrix(prepared.prepared.clone());
        let expected_run_id = schedule::submission_run_id(&submission, options)
            .map_err(|error| OpsError::refused(error.to_string()))?;
        if selected_run_id.is_some_and(|selected| selected != &expected_run_id) {
            return Err(OpsError::refused(
                "the coordinated run ID changed after the submit plan; create a new plan",
            ));
        }
        Ok(expected_run_id)
    }

    /// Consumes the plan a submit confirmation carries, bound to the request
    /// with its derived run ID.
    fn consume_submit_plan(
        &self,
        token: &str,
        prepared: &PreparedSubmit,
        expected_run_id: &RunId,
    ) -> Result<(), OpsError> {
        let request = &prepared.request;
        let mut canonical_request = request.clone();
        canonical_request.run_id = Some(expected_run_id.as_str().to_owned());
        let payload = self.submit_approval_payload(&canonical_request, prepared)?;
        let binding = NativePlanBinding {
            action: "submit".to_owned(),
            summary: "native submit confirmation".to_owned(),
            on: prepared.prepared.expression.clone(),
            argv: Self::submit_gate_argv(request, &prepared.prepared.manifest.manifest.name),
            hosts: prepared.names.clone(),
            payload,
        };
        self.consume_bound_plan(token, &binding)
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
        let submitted = schedule::submit_prepared_with_run_authority(
            &client,
            &PreparedSubmission::Matrix(prepared.clone()),
            &options,
            &authority,
            &self.hosts,
            &recorder,
        )
        .await
        .map_err(|e| warnings.onto_error(e.to_string().into()))?;
        self.record(
            &AuditEntry::new(Face::Tui, "submit")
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
        prepared: &Prepared,
        run_id: &RunId,
        submitted: SubmittedSubmission,
        warnings: &[String],
    ) -> Result<SubmitAnswer, OpsError> {
        match submitted {
            SubmittedSubmission::AlreadyDone { owner } => {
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
            SubmittedSubmission::Matrix(placed) => {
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
            SubmittedSubmission::Gang(_) => Err(OpsError::refused(
                "the matrix submit adapter received a coordinated gang outcome",
            )),
        }
    }

    async fn prepare_resume(&self, request: &ResumeRequest) -> Result<PreparedResume, OpsError> {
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
                RunId::parse(value.to_owned()).map_err(|error| OpsError::refused(error.to_string()))
            })
            .transpose()?;
        let coordinated = schedule::find_coordinated_resumption(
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
        let jobs = manifest::preview_matrix(&found.manifest, &found.remaining)
            .map_err(|error| OpsError::refused(error.to_string()))?;
        manifest::append_command_previews(&mut summary, &jobs);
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
            &AuditEntry::new(Face::Tui, "resume")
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
        found: Resumption,
        run_id: &RunId,
        report: &DrainReport,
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
        let drained = schedule::resume_coordinated_manifest(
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
            &AuditEntry::new(Face::Tui, "resume")
                .on(&found.manifest.manifest.on)
                .hosts(names)
                .argv([request.manifest_id.clone()]),
        );
        Ok(Gated::Completed(ResumeAnswer::Placed(
            Self::resumed_answer(&request, found, &run_id, &report, &warnings.take()),
        )))
    }
}

fn resume_liveness_errors(errors: &BTreeMap<(String, JobId), String>) -> Vec<ResumeLivenessError> {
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
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// Expands a leading home marker for a path the local notify watcher opens.
fn expand_tilde(path: &str) -> String {
    paths::expand_tilde(path)
}

/// Whether a failed job poll or cancel could succeed if asked again.
///
/// Only the transport can say; every other job-client failure is an
/// answer from the host, which asking again does not change.
fn cancel_error_retryable(error: &JobClientError) -> bool {
    matches!(
        error,
        JobClientError::Transport(transport) if transport.is_retryable()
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
const fn cancel_stopped(outcome: CancelOutcome) -> bool {
    matches!(
        outcome,
        CancelOutcome::Terminated | CancelOutcome::Killed | CancelOutcome::AlreadyGone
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

/// Inputs resolved before a cancel plan or cancellation is executed.
struct CancelPreparation<'h> {
    targets: Vec<CancelTarget<'h>>,
    unreachable: Vec<CancelUnreachable>,
    unanswered: Vec<String>,
    names: Vec<String>,
    summary: String,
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
async fn cancel_each(client: &JobClient<'_>, targets: &[CancelTarget<'_>]) -> CancelRun {
    let mut first_failure = None;
    let mut answered = 0_usize;
    let mut not_stopped = 0_usize;
    let mut rows = Vec::with_capacity(targets.len());
    for target in targets {
        let host = target.host;
        let id = &target.job_id;
        let outcome = match client
            .cancel(host, id, launch::DEFAULT_KILL_GRACE_SECS)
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
    unreachable: Vec<UnreachableCancelHost<'_>>,
) -> Option<OpsError> {
    let hosts: Vec<String> = unreachable
        .iter()
        .map(|entry| entry.host.name.clone())
        .collect();
    let retryable = unreachable
        .iter()
        .all(|entry| cancel_error_retryable(&entry.error));
    let first = unreachable.into_iter().next()?.error;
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

/// The labelled facts a job's detail pane lists under its fixed fields:
/// owner and submission time, then start, end, rank and axes when known.
fn job_detail_extra(meta: &JobMeta, outcome: &JobOutcomeRecord) -> Vec<(String, String)> {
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
    extra
}

/// The answer for one host's wake from what the local broadcast reported.
fn wake_answer(requested: &str, sent: &[(String, Option<String>)]) -> Result<WakeAnswer, OpsError> {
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
            summary: Summary {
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
        None => Err(
            OpsError::transport(format!("{requested}: nothing to send"), false).on_host(requested),
        ),
    }
}

/// A gang watch that could not take its snapshot. A read that did not
/// finish keeps its host, kind and retry flag, as every other unanswered
/// read does; what the fleet's records said is a refusal.
fn gang_watch_error(error: GangWatchError) -> OpsError {
    match error {
        GangWatchError::Polling(source) => OpsError::from(source),
        other => OpsError::refused(other.to_string()),
    }
}

/// The cockpit's sentence for a resume that could not be worked out.
///
/// An unreachable host is a refusal, not a gap to plan around: a
/// matrix point still running there would otherwise be placed again
/// beside itself. The message says so, so the person reads "nothing was
/// started" rather than a bare transport error.
fn resume_error(error: &ResumeError) -> OpsError {
    match error {
        ResumeError::AmbiguousRuns { name, run_ids } => {
            let candidates = run_ids
                .iter()
                .map(RunId::as_str)
                .collect::<Vec<_>>()
                .join(", ");
            return OpsError::refused(format!(
                "ambiguous coordinated runs for {name:?}; select with `resume {name} --run-id ID`; candidate IDs: {candidates}"
            ));
        }
        ResumeError::UnknownRun { name, run_id } => {
            return OpsError::refused(format!(
                "coordinated run {run_id} for manifest {name:?} does not exist; no name-only fallback was attempted"
            ));
        }
        ResumeError::LegacyPlacementRefused { name } => {
            return OpsError::refused(format!(
                "manifest {name:?} has no coordinated run record; legacy state is inspection-only and cannot authorize placement"
            ));
        }
        ResumeError::Client(source) => {
            let mut out = OpsError::from(source.clone());
            out.message =
                format!("resume refused before placement; nothing was started twice: {source}");
            return out;
        }
        _ => {}
    }
    let ResumeError::Unreachable {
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

fn coordinated_resume_ops_error(error: &CoordinatedResumeError) -> OpsError {
    match error {
        CoordinatedResumeError::Client(source) => OpsError::from(source.clone()),
        CoordinatedResumeError::Identity { .. } | CoordinatedResumeError::CapIncrease { .. } => {
            OpsError::refused(error.to_string())
        }
    }
}

/// A listing no host answered, as the failure it is.
///
/// The same rule and sentence as `GET /api/v1/jobs` and the CLI: one host
/// answering with nothing is an answer, every host silent is not, and an
/// empty table under it would read as "nothing is running".
///
/// `silent` names the hosts where the listing knows them: this failure
/// keeps the previous rows on screen, and the strip above them names the
/// hosts of that earlier listing, not of this one.
fn unanswered_listing(
    what: &str,
    hosts: usize,
    unreachable: usize,
    silent: &[CancelUnreachable],
) -> Option<OpsError> {
    (hosts > 0 && unreachable >= hosts).then(|| {
        OpsError::transport(
            super::name_unanswered(
                &format!(
                    "no host answered the {what} listing: {unreachable} of {hosts} host(s) \
                     could not be asked, so an empty list here says nothing about what is running"
                ),
                silent,
            ),
            true,
        )
    })
}

impl FleetOps for NativeOps {
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
        Box::pin(async move {
            // Telemetry and the measured job capability share this
            // session's context cache, so a refresh does not probe a host
            // twice and an uncertain capability cannot remove its row.
            let client = self.job_client();
            Ok(ops::fleet_samples(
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
                            ring::series(&points, ring::TREND_POINTS, Point::activity),
                        )
                    })
                    .collect()
            })
            .await
            .map_err(OpsError::from)
        })
    }

    fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
        super::jobs_without_diagnostics(self, all)
    }

    fn jobs_with_diagnostics(&self, all: bool) -> OpsFuture<'_, Result<JobListing, OpsError>> {
        Box::pin(async move {
            let client = self.job_client();
            let scope = if all {
                PollScope::All
            } else {
                PollScope::Active
            };
            // The core listing, like every other face. What this
            // loses along with the duplication: a `meta.json` read per job,
            // which cost one round trip each for a label the poll line
            // already carries — sixteen jobs on a loopback host took 1.10 s
            // against a 0.15 s baseline. An unreachable host still
            // contributes nothing rather than failing the whole view, and
            // is still counted, so the gap is announced rather than hidden.
            let listing = listing::list_jobs_within(
                &client,
                &self.hosts,
                scope,
                self.read_concurrency(),
                Retention::Days(self.config.defaults.job_retention_days),
                self.config.token_authority.as_ref(),
                self.inventory.hosts(),
                self.config.defaults.telemetry_timeout,
            )
            .await;
            self.job_hosts
                .lock()
                .map_err(|_| OpsError::new(OpsErrorKind::Other, "job host cache lock poisoned"))?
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
            // Named, as core names them, in the row `cancel` uses.
            let unreachable_hosts: Vec<CancelUnreachable> = listing
                .unreachable
                .into_iter()
                .map(|host| CancelUnreachable {
                    host: host.host,
                    error: host.error,
                    retryable: host.retryable,
                })
                .collect();
            if let Some(error) = unanswered_listing(
                "jobs",
                self.hosts.len(),
                unreachable_hosts.len(),
                &unreachable_hosts,
            ) {
                return Err(error);
            }
            Ok(JobListing {
                listing: Listing {
                    rows,
                    unreachable: unreachable_hosts.len(),
                },
                unreachable_hosts,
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
            let id = JobId::parse(job).map_err(|e| e.to_string())?;
            let client = self.job_client();
            let host = self.host_of(&id).await?;
            let read = client.log(host, &id, stderr, offset, 64 * 1024);
            let slice = transport::within(&host.name, self.read_bounds().deadline, read).await?;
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
        let _ = counter.note(Face::Tui, verb);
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

    fn foreground_command(&self, host: &str, argv: &[String]) -> Result<Command, String> {
        let entry = self
            .inventory
            .get(host)
            .ok_or_else(|| format!("unknown host {host}"))?;
        // A shell or attach opened here is a login on the host: refused
        // outside its window.
        if let Some(refusal) = schedule::window_refusal_now(slice::from_ref(entry)) {
            return Err(refusal);
        }
        if entry.local {
            self.transport
                .local_command(entry, argv)
                .map_err(|error| error.to_string())
        } else {
            let executable = argv
                .first()
                .ok_or_else(|| "cannot start an empty foreground command".to_owned())?;
            let mut command = Command::new(executable);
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
            let results = exec::run(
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
            self.record(&AuditEntry::for_run(spacedeck::audit::RunRecord {
                face: Face::Tui,
                on: host_set,
                hosts: &names,
                argv: command,
                cwd,
                env,
                script: None,
                replay_of: None,
            }));
            Ok(RunAnswer::Rows(
                contract::fold_results(&results)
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
        let (tx, rx) = mpsc::channel();
        let (events, mut incoming) = tokio_mpsc::channel(256);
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
            let run =
                exec::run_streamed(transport.as_ref(), &hosts, &script, &wire, &options, events);
            let ((), _finished) = tokio::join!(forward, run);
            if let Some(log) = audit {
                let _ = log.append(&AuditEntry::for_run(spacedeck::audit::RunRecord {
                    face: Face::Tui,
                    on: &on,
                    hosts: &names,
                    argv: &argv,
                    cwd: cwd.as_deref(),
                    env: &env,
                    script: None,
                    replay_of: None,
                }));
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
            let selector = CancelSelector::try_from_parts(Some(&request.job), None, None, false)
                .map_err(|e| e.to_string())?;
            let client = self.job_client();
            let resolution =
                jobs::resolve_cancel(&client, &self.hosts, &selector, self.read_bounds()).await;
            let prepared = Self::prepare_cancel_resolution(&request.job, resolution)?;
            if let Some(answer) = self.cancel_plan(request, &prepared)? {
                return Ok(answer);
            }
            if let Some(token) = request.plan_token.as_deref() {
                self.consume_plan(token, "job_cancel")?;
            }
            let run = cancel_each(&client, &prepared.targets).await;
            self.record_cancel_attempt(request, &prepared);
            if let Some(error) = run.nobody_answered {
                return Err(error);
            }
            let ok = run.not_stopped == 0 && prepared.unreachable.is_empty();
            Ok(Gated::Completed(Cancelled {
                schema: "spacedeck/v1".to_owned(),
                ok,
                summary: CancelSummary {
                    total: run.rows.len(),
                    not_stopped: run.not_stopped,
                },
                cancelled: run.rows,
                unreachable: prepared.unreachable,
            }))
        })
    }

    fn free_slots(&self) -> OpsFuture<'_, Result<BTreeMap<String, CapacityRow>, OpsError>> {
        Box::pin(async move {
            let client = self.job_client();
            // Leases, which is what capacity means. This pane used
            // to count the non-terminal jobs a poll returned instead, and
            // that is a different question: a slot another operator is
            // holding showed here as free.
            let capacity = ops::capacity(&client, &self.hosts, self.read_concurrency()).await;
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
            let pong = ops::ping_with_timeout(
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
                    OpsError::not_found(format!("{host} is not in the inventory")).on_host(host),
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
            match capability::probe(self.transport.as_ref(), entry).await {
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
                .sample(self.transport.as_ref(), slice::from_ref(entry), 1)
                .await;
            if let Some(sample) = sampled.first() {
                facts.extend(super::gpu_process_rows(sample));
            }
            Ok(facts)
        })
    }

    fn job_detail<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<JobDetail, OpsError>> {
        Box::pin(async move {
            let id = JobId::parse(job).map_err(|e| e.to_string())?;
            let host = self.host_of(&id).await?;
            let client = self.job_client();
            // One deadline over the three reads, as the served
            // status does.
            let reads = async {
                let meta = client.meta(host, &id).await?;
                let report = client.poll(host, slice::from_ref(&id)).await?;
                // The supervisor's own record, which is where
                // `result_line` lives — the ecosystem's result convention,
                // and until now reachable only through `job --json`.
                let outcome = client.outcome(host, &id).await.unwrap_or_default();
                Ok::<_, JobClientError>((meta, report, outcome))
            };
            let (meta, report, outcome) =
                transport::within(&host.name, self.read_bounds().deadline, reads).await?;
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
            let now_ms = ring::now_unix_ms();
            let telemetry_context = self
                .run_blocking(move || {
                    job_diagnostics::from_ring(
                        ring.as_ref(),
                        &host_name,
                        started_at.as_deref(),
                        ended_at.as_deref(),
                        now_ms,
                        "native",
                    )
                })
                .await
                .unwrap_or_else(|error| TelemetryContext::unavailable("native", error));
            let extra = job_detail_extra(&meta, &outcome);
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
                    Some(JobStatus::Exited(code)) => Some(code),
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
        super::sessions_without_diagnostics(self)
    }

    fn sessions_with_diagnostics(&self) -> OpsFuture<'_, Result<SessionListing, OpsError>> {
        Box::pin(async move {
            let client = self.job_client();
            // The sweep is the core's; the rows are this view's. A host
            // that cannot be reached contributes nothing and is counted,
            // which is the same everywhere because it happens once.
            let sweep = ops::sessions(
                &client,
                &self.hosts,
                self.read_concurrency(),
                self.config.defaults.telemetry_timeout,
            )
            .await;
            let silent: Vec<CancelUnreachable> = sweep
                .unreachable_hosts
                .iter()
                .map(|host| CancelUnreachable {
                    host: host.host.clone(),
                    error: host.error.clone(),
                    retryable: host.retryable,
                })
                .collect();
            if let Some(error) =
                unanswered_listing("sessions", self.hosts.len(), sweep.unreachable, &silent)
            {
                return Err(error);
            }
            Ok(SessionListing {
                listing: Listing {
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
                },
                unreachable_hosts: silent,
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
            let peek = ops::peek_session(
                &client,
                entry,
                session,
                None,
                ops::DEFAULT_PEEK_LINES,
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
        backend: Backend,
    ) -> OpsFuture<'a, Result<String, OpsError>> {
        Box::pin(async move {
            let entry = self.host_named(host)?;
            let client = self.job_client();
            let peek = ops::peek_session(
                &client,
                entry,
                session,
                Some(backend),
                ops::DEFAULT_PEEK_LINES,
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
        let backend = Backend::parse(backend)?;
        session::check_attach_name(backend, session).ok()?;
        let entry = self.inventory.get(host)?;
        if entry.local {
            return Some(match backend {
                Backend::Tmux => {
                    vec![
                        "tmux".to_owned(),
                        "attach".to_owned(),
                        "-t".to_owned(),
                        session.to_owned(),
                    ]
                }
                Backend::Zellij => {
                    vec!["zellij".to_owned(), "attach".to_owned(), session.to_owned()]
                }
            });
        }
        let resolved = self.transport.ssh().resolve(entry);
        let local = env::var("USER").unwrap_or_default();
        // The user spacedeck itself would connect as, stated only when
        // `ssh` would not arrive at the same one — otherwise the printed
        // line logs in as whoever runs it, whose $HOME holds none of the
        // sessions just listed.
        let user = (resolved.user != local).then(|| resolved.user.clone());
        session::attach_command(backend, &entry.addr, session, user.as_deref()).ok()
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
        let Some(backend) = Backend::parse(backend) else {
            return Box::pin(async { Ok(None) });
        };
        if entry.local {
            let transport = Arc::clone(&self.transport);
            let session = session.to_owned();
            return Box::pin(async move {
                session::local_attach_argv(transport.as_ref(), &entry, backend, &session)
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
            let actor = audit::current_actor();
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
            let expanded = expand_tilde(dir);
            let Ok(entries) = fs::read_dir(&expanded) else {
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
            let watches = self
                .watches
                .lock()
                .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch registry lock poisoned"))?;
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
            if state.lease_is_over() {
                return Err(OpsError::refused(
                    "watch lease is no longer active and cannot be revived",
                ));
            }
            if state.expire_if_due("watch lease expired") {
                let _ = entry.cancel.send(true);
                return Err(OpsError::refused("watch lease expired; start a new watch"));
            }
            state.deadline = Instant::now() + time::Duration::from_secs(WATCH_LEASE_SECS);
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
            let watches = self
                .watches
                .lock()
                .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch registry lock poisoned"))?;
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
            let watches = self
                .watches
                .lock()
                .map_err(|_| OpsError::new(OpsErrorKind::Other, "watch registry lock poisoned"))?;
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
                    WatchKind::Sync => "watch detached; sync watcher remains available".to_owned(),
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
            .collect::<BTreeSet<_>>()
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

    fn wake<'a>(&'a self, request: &'a WakeRequest) -> OpsFuture<'a, Result<WakeAnswer, OpsError>> {
        Box::pin(async move {
            let Some(entry) = self.inventory.get(&request.host) else {
                return Err(OpsError::not_found(format!(
                    "{} is not in the inventory",
                    request.host
                ))
                .on_host(&request.host));
            };
            if request.plan_only {
                return self.plan_wake(entry, request);
            }
            if let Some(token) = request.plan_token.as_deref() {
                self.consume_plan(token, "wake")?;
            }
            let packets = wake::packets_for(slice::from_ref(entry)).map_err(|e| e.to_string())?;
            let sent = wake::send_locally(&packets);
            wake_answer(&request.host, &sent)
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
                    ring::idle_over_result(
                        &ring,
                        &names,
                        IDLE_WINDOW_MS,
                        ring::DEFAULT_IDLE_THRESHOLD,
                        ring::now_unix_ms(),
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
                    ledger.read_counted(ring::now_unix_ms(), ledger::DEFAULT_DAYS)
                })
                .await
                .map_err(OpsError::from)?
                .map_err(|error| error.to_string())?;
            Ok(Counted {
                rows: ledger::tally(&read.entries, By::Manifest)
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
            let stores = LocalStores {
                audit: self.audit.clone(),
                usage: self.usage.clone(),
                ring: self.ring.clone(),
                ledger: self.ledger.clone(),
                plans: self.plans.clone(),
            };
            Ok(
                doctor::local_checks_with_stores(Some(&self.config), &stores)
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
            let now = plan::now_secs();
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
                Err(PlanError::Unknown { .. }) => {
                    "no such token; it was already used, revoked, or expired".to_owned()
                }
                Err(error) => return Err(error.to_string().into()),
            };
            // The token is a bearer credential: kept out of the trail, as
            // the server and CLI record it.
            self.record(&AuditEntry::new(Face::Tui, "plans revoke").argv(["revoke"]));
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
                    SubmitError::RunCoordinationRequired.to_string(),
                ));
            }
            request.check_plan_fields("a submit plan request cannot also consume a plan token")?;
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
            self.append_proposed_host(&path, alias, &proposal)
        })
    }

    fn refresh_interval(&self) -> time::Duration {
        self.config.tui.refresh
    }
}

/// The configuration's text, empty when the file does not exist yet; a file
/// that exists and cannot be read is an error, never an empty file.
fn read_configuration(path: &Path) -> Result<String, OpsError> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(text),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(OpsError::from(format!(
            "could not read {}: {e}; nothing was written",
            path.display()
        ))),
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
fn append_host_block(path: &Path, alias: &str, rendered: &str) -> Result<(), OpsError> {
    let _lock =
        StateLock::acquire(path).map_err(|e| format!("could not lock {}: {e}", path.display()))?;
    let mut current = read_configuration(path)?;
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
        statedir::replace_atomically(path, current.as_bytes(), None)
    } else {
        statedir::publish_private_noclobber(path, current.as_bytes())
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
fn user_ssh_config() -> Option<SshConfigFile> {
    let path = ssh::user_config_path()?;
    fs::metadata(&path).ok()?;
    SshConfigFile::load_lenient(&path).ok()
}

/// The proposal for one alias, or why there is none.
fn proposal_for(loaded: Option<SshConfigFile>, alias: &str) -> Result<Proposal, OpsError> {
    let loaded = loaded.ok_or_else(|| "no ~/.ssh/config to propose from".to_owned())?;
    Ok(propose::propose_host_from(&loaded, alias)
        .ok_or_else(|| format!("{alias} is not in ~/.ssh/config"))?)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{
        CancelRequest, CancelSummary, CancelUnreachable, Cancelled, CancelledJob, Inventory,
        JobHostCache, MAX_JOB_HOST_CACHE_ENTRIES, NativeOps, NativePlanBinding, NativeWatch,
        NativeWatchStatus, NativeWatchWorker, PreparedResume, PreparedSync, ResumeRequest,
        SubmitRequest, SyncRequest, SyncWatchData,
    };
    use crate::ops::{
        GangWatchSnapshot, GangWatchSpec, Gated, OpsError, OpsErrorKind, SubmitAnswer, WakeRequest,
        WatchControlRequest, WatchKind, WatchLifecycle, WatchSpec, WatchStartAnswer,
        WatchStartRequest,
    };
    use crate::{FleetOps, adapter, ops as spacedeck_tui_ops};
    use spacedeck::audit::{AuditEntry, AuditLog, Face};
    use spacedeck::capability::JobSupport;
    use spacedeck::contract::StreamEvent;
    use spacedeck::job::{JobId, JobStatus, StateRoot};
    use spacedeck::jobs::{ContextCache, JobClientError, UnreachableCancelHost};
    use spacedeck::ledger::{Ledger, LedgerEntry};
    use spacedeck::manifest::Manifest;
    use spacedeck::ops::{
        FleetErrorKind, GangWatchMember, JobLookupEvidence, JobLookupFailure, SyncWatchSpec,
        WatchPolicy,
    };
    use spacedeck::plan::PlanStore;
    use spacedeck::propose::Proposal;
    use spacedeck::ring::Ring;
    use spacedeck::run::RunId;
    use spacedeck::schedule::{
        CoordinatedResumeError, DrainReport, JobOutcome, ResumeError, Resumption, SubmitReport,
        SubmittedSubmission,
    };
    use spacedeck::session::Backend;
    use spacedeck::ssh::{SshConfigFile, SshTransport};
    use spacedeck::statedir::StateLock;
    use spacedeck::sync::{SyncProfile, Transfer};
    use spacedeck::telemetry::{GpuSample, HostSample};
    use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
    use spacedeck::{fanout, ops, plan, ring, schedule, statedir, telemetry};
    use std::collections::BTreeMap;
    use std::fs::OpenOptions;
    #[cfg(unix)]
    use std::fs::Permissions;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::Mutex;
    use std::time::{Instant, SystemTime};
    use std::{fs, process, sync, thread, time};
    use tokio::net::TcpListener;
    use tokio::sync::watch;
    use tokio::{task, time as tokio_time};

    #[test]
    fn ambiguous_resume_diagnostic_keeps_every_run_selector() {
        let run_ids = [
            RunId::parse("0".repeat(64)).expect("first run ID"),
            RunId::parse("1".repeat(64)).expect("second run ID"),
            RunId::parse("2".repeat(64)).expect("third run ID"),
        ];
        let error = super::resume_error(&ResumeError::AmbiguousRuns {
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
        let error = ResumeError::Client(JobClientError::Transport(TransportError::Unreachable {
            host: "edge".to_owned(),
            message: "connection refused".to_owned(),
        }));
        let error = super::resume_error(&error);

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
        let error = CoordinatedResumeError::Client(JobClientError::Transport(
            TransportError::Unreachable {
                host: "edge".to_owned(),
                message: "connection refused".to_owned(),
            },
        ));
        let error = super::coordinated_resume_ops_error(&error);

        assert_eq!(error.kind, super::super::OpsErrorKind::Transport, "{error}");
        assert_eq!(error.host.as_deref(), Some("edge"), "{error}");
        assert!(error.retryable, "{error}");
        assert!(error.message.contains("could not reach edge"), "{error}");
    }

    #[test]
    fn coordinated_resume_identity_and_cap_errors_are_refusals() {
        let run_id = RunId::parse("0".repeat(64)).unwrap();
        let errors = [
            CoordinatedResumeError::Identity {
                manifest_id: "m".to_owned(),
                run_id: run_id.clone(),
                detail: "snapshot changed".to_owned(),
            },
            CoordinatedResumeError::CapIncrease {
                run_id,
                persisted: 2,
                requested: 3,
            },
        ];

        for source in errors {
            let expected_message = source.to_string();
            let error = super::coordinated_resume_ops_error(&source);
            assert_eq!(error.kind, super::super::OpsErrorKind::Refused, "{error}");
            assert!(!error.retryable, "{error}");
            assert_eq!(error.message, expected_message);
        }
    }

    fn scratch_config(label: &str) -> PathBuf {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-tui-append-host-{}-{label}-{}",
            process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir.join("config.toml")
    }

    /// The add-host proposal follows an `Include` relative to the file,
    /// never to the working directory, and refuses an alias nowhere in it.
    #[test]
    fn add_host_proposes_an_alias_defined_in_an_include() {
        let dir = scratch_config("include").with_file_name("ssh");
        fs::create_dir_all(dir.join("config.d")).unwrap();
        fs::write(
            dir.join("config.d/extra"),
            "Host pi\n  HostName 192.0.2.50\n",
        )
        .unwrap();
        let root = dir.join("config");
        fs::write(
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
        fs::write(&path, original).unwrap();
        super::append_host_block(&path, "edge", RENDERED).unwrap();
        let after = fs::read_to_string(&path).unwrap();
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
        fs::create_dir(&path).unwrap();
        let error = super::append_host_block(&path, "edge", RENDERED).unwrap_err();
        assert!(error.to_string().contains("nothing was written"), "{error}");
        assert!(path.is_dir(), "the unreadable path must not be replaced");
    }

    #[test]
    fn a_host_the_file_already_grants_is_refused_rather_than_duplicated() {
        let path = scratch_config("duplicate");
        fs::write(&path, RENDERED).unwrap();
        let error = super::append_host_block(&path, "edge", RENDERED).unwrap_err();
        assert!(error.to_string().contains("already in"), "{error}");
        assert_eq!(fs::read_to_string(&path).unwrap(), RENDERED);
    }

    #[test]
    fn a_missing_configuration_is_created_privately() {
        let path = scratch_config("missing");
        super::append_host_block(&path, "edge", RENDERED).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), RENDERED);
    }

    #[test]
    fn two_appenders_serialise_through_the_sibling_lock() {
        let path = scratch_config("race");
        fs::write(&path, "").unwrap();
        let lock = StateLock::acquire(&path).unwrap();
        let other = path.clone();
        let handle = thread::spawn(move || super::append_host_block(&other, "edge", RENDERED));
        // Held past the bounded acquisition window: the appender must
        // fail rather than write around the lock.
        thread::sleep(statedir::LOCK_TIMEOUT + time::Duration::from_millis(200));
        let result = handle.join().unwrap();
        assert!(result.is_err(), "the appender wrote around a held lock");
        assert_eq!(fs::read_to_string(&path).unwrap(), "");
        drop(lock);
        super::append_host_block(&path, "edge", RENDERED).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), RENDERED);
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
    ) -> (NativeOps, PathBuf) {
        native_plan_ops_configured(label, transport, false)
    }

    fn native_plan_ops_configured(
        label: &str,
        transport: SshTransport,
        coordinated: bool,
    ) -> (NativeOps, PathBuf) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let suffix = NEXT.fetch_add(1, Ordering::Relaxed);
        let state = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-tui-native-plan-{}-{label}-{suffix}",
            process::id()
        ));
        let _ = fs::remove_dir_all(&state);
        let inventory_text = if coordinated {
            fs::create_dir(&state).expect("create private native plan root");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&state, Permissions::from_mode(0o700))
                    .expect("secure private native plan root");
            }
            let machine_id: String = ["/etc/machine-id", "/var/lib/dbus/machine-id"]
                .into_iter()
                .find_map(|path| fs::read_to_string(path).ok())
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| {
                    Command::new("uname")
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
            SyncProfile::copy("edge", vec!["/tmp".to_owned()], "/tmp"),
        );
        let mut ops = NativeOps::try_new_with_ledger(config, inventory, transport, None).unwrap();
        ops.plans = Some(PlanStore::at(&state));
        // These tests inspect the adapter's plan and transport boundaries;
        // no audit or operator-state record belongs to their fixture.
        ops.audit = None;
        (ops, state)
    }

    #[derive(Clone, Default)]
    struct NativeFleetTransport {
        calls: sync::Arc<Mutex<Vec<(String, bool)>>>,
    }

    impl NativeFleetTransport {
        fn calls(&self) -> Vec<(String, bool)> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl Transport for NativeFleetTransport {
        fn exec<'a>(
            &'a self,
            host: &'a spacedeck::Host,
            command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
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
                Ok(ExecOutcome {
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
            strict_runner: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            window: None,
            identity: None,
        }
    }

    /// The run view has no set-aside, so a host outside its own window
    /// refuses the whole run, by name or by set, and a set without such a
    /// host still runs; a shell or attach on it is not started either.
    #[test]
    fn native_run_refuses_a_host_outside_its_window() {
        // A UTC window opening two hours from now and closing an hour later.
        let now = SystemTime::now()
            .duration_since(time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let edge = |hours: u64| {
            let minute = ((now / 60) + hours * 60) % (24 * 60);
            format!("{:02}:{:02}", minute / 60, minute % 60)
        };
        let (config, inventory) = Inventory::from_toml(&format!(
            "[hosts.lab03]\naddr = \"lab03.example\"\n\
             window = {{ tz = \"UTC\", open = {:?}, close = {:?} }}\n\n\
             [hosts.relay01]\naddr = \"relay01.example\"\n",
            edge(2),
            edge(3),
        ))
        .unwrap();
        let transport =
            spacedeck::HostTransport::from_ssh(SshTransport::from_user_config("nobody".to_owned()));
        let ops = NativeOps::try_new_with_ledger(config, inventory, transport, None).unwrap();
        let command = ["true".to_owned()];
        for set in ["lab03", "lab03,relay01"] {
            let error = ops.prepare_run(set, &command, None, &[]).unwrap_err();
            assert!(
                error.starts_with(
                    "outside the host window now, so nothing ran (lab03: host window closed"
                ),
                "{set}: {error}"
            );
        }
        let (hosts, _) = ops.prepare_run("relay01", &command, None, &[]).unwrap();
        assert_eq!(hosts.len(), 1);
        // Shell and attach both start through the foreground command.
        let login = ["ssh".to_owned(), "lab03".to_owned()];
        let error = ops.foreground_command("lab03", &login).unwrap_err();
        assert!(error.contains("lab03: host window closed"), "{error}");
        assert!(ops.foreground_command("relay01", &login).is_ok());
    }

    #[test]
    fn native_local_sessions_use_direct_argv_and_refuse_ssh_shells() {
        let (config, inventory) =
            Inventory::from_toml("[hosts.localhost]\nlocal = true\n").unwrap();
        let transport =
            spacedeck::HostTransport::from_ssh(SshTransport::from_user_config("nobody".to_owned()));
        let ops = NativeOps::try_new_with_ledger(config, inventory, transport, None).unwrap();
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
        let contexts = ContextCache::default();
        let first_client =
            spacedeck::jobs::JobClient::with_contexts(&transport, sync::Arc::clone(&contexts));
        let second_client = spacedeck::jobs::JobClient::with_contexts(&transport, contexts);
        let sampler = telemetry::Sampler::new(time::Duration::from_secs(60));
        let hosts = [
            native_fleet_host("native_supported"),
            native_fleet_host("native_noid"),
        ];

        let first = ops::fleet_samples(
            &first_client,
            &sampler,
            &hosts,
            2,
            time::Duration::from_secs(5),
        )
        .await;
        let second = ops::fleet_samples(
            &second_client,
            &sampler,
            &hosts,
            2,
            time::Duration::from_secs(5),
        )
        .await;

        for samples in [&first, &second] {
            assert_eq!(samples.len(), 2);
            assert!(samples[0].reachable);
            assert_eq!(samples[0].load, Some([0.1, 0.2, 0.3]));
            assert_eq!(samples[0].mem_total_kb, Some(100));
            assert_eq!(samples[0].mem_available_kb, Some(80));
            assert_eq!(samples[0].job_support, Some(JobSupport::Supported));
            assert!(samples[0].job_support_error.is_none());
            assert!(samples[1].reachable);
            assert_eq!(samples[1].job_support, Some(JobSupport::Unsupported));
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
        let log = AuditLog::at(audit_path.clone());
        log.append(&AuditEntry::new(Face::Tui, "run")).unwrap();
        {
            use std::io::Write as _;
            let mut file = OpenOptions::new().append(true).open(&audit_path).unwrap();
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
        let _ = fs::remove_dir_all(&state);
    }

    /// A transport whose only host, `edge`, refuses the connection at
    /// once: port 1 on loopback has no listener, so a poll fails fast
    /// with a transport error rather than waiting out a timeout.
    fn refusing_transport() -> SshTransport {
        SshTransport::new(
            SshConfigFile::parse("Host edge\n  HostName 127.0.0.1\n  Port 1\n"),
            "nobody".to_owned(),
        )
        .with_connect_timeout(time::Duration::from_millis(200))
        .with_handshake_timeout(time::Duration::from_millis(200))
    }

    /// On the native face: a listing that read one host and could not
    /// poll another names the silent one, with core's sentence and its retry
    /// verdict, beside the count, instead of only counting it.
    #[cfg(unix)]
    #[tokio::test]
    async fn native_jobs_name_the_host_the_listing_could_not_poll() {
        use std::os::unix::fs::PermissionsExt as _;

        let state = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-tui-native-unpolled-{}", process::id()));
        let _ = fs::remove_dir_all(&state);
        let target = state.join("target");
        fs::create_dir_all(&target).unwrap();
        for dir in [&state, &target] {
            fs::set_permissions(dir, Permissions::from_mode(0o700)).unwrap();
        }
        // `answering` is this machine under the private state root; `down`
        // refuses at once (port 1 on loopback). A wide read deadline, so a
        // loaded machine cannot turn the answering host into a second gap.
        let (config, inventory) = Inventory::from_toml(&format!(
            "[defaults]\ntelemetry_timeout = \"60s\"\n\n\
             [hosts.answering]\nlocal = true\nstate_root = {:?}\n\n\
             [hosts.down]\naddr = \"down\"\n",
            target.to_string_lossy()
        ))
        .unwrap();
        let transport = SshTransport::new(
            SshConfigFile::parse("Host down\n  HostName 127.0.0.1\n  Port 1\n"),
            "nobody".to_owned(),
        )
        .with_connect_timeout(time::Duration::from_millis(200))
        .with_handshake_timeout(time::Duration::from_millis(200));
        let mut ops = NativeOps::try_new_with_ledger(config, inventory, transport, None).unwrap();
        ops.plans = Some(PlanStore::at(state.join("plans")));
        ops.audit = None;

        let result = ops.jobs_with_diagnostics(false).await;
        fs::remove_dir_all(&state).unwrap();
        assert!(!state.exists(), "{}", state.display());
        let listing = result.expect("one host answered, so this is a listing");
        assert!(listing.listing.rows.is_empty(), "{listing:?}");
        assert_eq!(listing.listing.unreachable, 1, "{listing:?}");
        let [down] = listing.unreachable_hosts.as_slice() else {
            panic!("exactly the silent host is named: {listing:?}");
        };
        assert_eq!(down.host, "down", "{listing:?}");
        assert!(down.error.contains("down"), "{down:?}");
        assert!(down.retryable, "a refused connection may answer later");
    }

    /// A session listing that read one host and could not ask
    /// another names the silent one beside the count, as the jobs listing
    /// does.
    #[cfg(unix)]
    #[tokio::test]
    async fn native_sessions_name_the_host_the_listing_could_not_ask() {
        use std::os::unix::fs::PermissionsExt as _;

        let state = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-tui-native-unasked-{}", process::id()));
        let _ = fs::remove_dir_all(&state);
        let target = state.join("target");
        fs::create_dir_all(&target).unwrap();
        for dir in [&state, &target] {
            fs::set_permissions(dir, Permissions::from_mode(0o700)).unwrap();
        }
        // `answering` is this machine under the private state root; `down`
        // refuses at once (port 1 on loopback). A wide read deadline, so a
        // loaded machine cannot turn the answering host into a second gap.
        let (config, inventory) = Inventory::from_toml(&format!(
            "[defaults]\ntelemetry_timeout = \"60s\"\n\n\
             [hosts.answering]\nlocal = true\nstate_root = {:?}\n\n\
             [hosts.down]\naddr = \"down\"\n",
            target.to_string_lossy()
        ))
        .unwrap();
        let transport = SshTransport::new(
            SshConfigFile::parse("Host down\n  HostName 127.0.0.1\n  Port 1\n"),
            "nobody".to_owned(),
        )
        .with_connect_timeout(time::Duration::from_millis(200))
        .with_handshake_timeout(time::Duration::from_millis(200));
        let mut ops = NativeOps::try_new_with_ledger(config, inventory, transport, None).unwrap();
        ops.plans = Some(PlanStore::at(state.join("plans")));
        ops.audit = None;

        let result = ops.sessions_with_diagnostics().await;
        fs::remove_dir_all(&state).unwrap();
        assert!(!state.exists(), "{}", state.display());
        let listing = result.expect("one host answered, so this is a listing");
        assert_eq!(listing.listing.unreachable, 1, "{listing:?}");
        let [down] = listing.unreachable_hosts.as_slice() else {
            panic!("exactly the silent host is named: {listing:?}");
        };
        assert_eq!(down.host, "down", "{listing:?}");
        assert!(down.error.contains("down"), "{down:?}");
        assert!(down.retryable, "a refused connection may answer later");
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
        let _ = fs::remove_dir_all(state);
    }

    #[tokio::test]
    async fn native_cancel_unreachable_path_returns_without_hanging() {
        let (ops, state) =
            native_plan_ops_with_transport("cancel-unreachable-bounded", refusing_transport());
        let request = CancelRequest::new("sd-01JQZ000000000000000000000");
        let result = tokio_time::timeout(time::Duration::from_secs(3), ops.cancel(&request)).await;
        let error = result
            .expect("cancel must resolve instead of leaving its future pending")
            .expect_err("an unanswered host must fail the cancel");
        assert_eq!(error.kind, super::super::OpsErrorKind::Transport, "{error}");
        let _ = fs::remove_dir_all(state);
    }

    #[tokio::test]
    async fn native_cancel_reports_a_confirmed_local_job_as_stopped() {
        let (ops, state) = native_plan_ops("cancel-completed");
        let manifest = r#"
[manifest]
name = "native-cancel-completed"
on = "edge"

[job]
command = ["sleep", "30"]
"#;
        let mut request = SubmitRequest::text(manifest, "");
        request.plan_only = true;
        let plan = match ops.submit(&request).await.unwrap() {
            super::super::Gated::Plan(plan) => plan,
            super::super::Gated::Completed(_) => panic!("plan-only submit executed"),
        };
        let mut confirmation = plan.request;
        confirmation.plan_only = false;
        confirmation.plan_token = Some(plan.token);
        let submitted = match ops.submit(&confirmation).await.unwrap() {
            super::super::Gated::Completed(super::super::SubmitAnswer::Placed(submitted)) => {
                submitted
            }
            other => panic!("local fixture did not place a job: {other:?}"),
        };
        let [job] = submitted.running.as_slice() else {
            panic!("sleep job should still be running: {submitted:?}");
        };

        let mut request = CancelRequest::new(&job.job_id);
        request.plan_only = true;
        let plan = match ops.cancel(&request).await.unwrap() {
            Gated::Plan(plan) => plan,
            Gated::Completed(_) => {
                fs::remove_dir_all(&state).unwrap();
                panic!("plan-only cancel stopped the job");
            }
        };
        assert!(!plan.token.is_empty());
        assert!(plan.summary.contains(&job.job_id));
        let mut request = plan.request;
        request.plan_only = false;
        request.plan_token = Some(plan.token);
        let cancelled = match ops.cancel(&request).await.unwrap() {
            Gated::Completed(cancelled) => cancelled,
            Gated::Plan(_) => panic!("approved cancel returned another plan"),
        };
        assert!(cancelled.ok, "{cancelled:?}");
        assert_eq!(cancelled.summary.not_stopped, 0, "{cancelled:?}");
        let _ = fs::remove_dir_all(state);
    }

    #[tokio::test]
    async fn native_cancel_does_not_confirm_a_job_with_an_invalid_start_key() {
        let (ops, state) = native_plan_ops("cancel-indeterminate");
        let manifest = r#"
[manifest]
name = "native-cancel-indeterminate"
on = "edge"

[job]
command = ["sleep", "30"]
"#;
        let mut request = SubmitRequest::text(manifest, "");
        request.plan_only = true;
        let plan = match ops.submit(&request).await.unwrap() {
            super::super::Gated::Plan(plan) => plan,
            super::super::Gated::Completed(_) => panic!("plan-only submit executed"),
        };
        let mut confirmation = plan.request;
        confirmation.plan_only = false;
        confirmation.plan_token = Some(plan.token);
        let submitted = match ops.submit(&confirmation).await.unwrap() {
            super::super::Gated::Completed(super::super::SubmitAnswer::Placed(submitted)) => {
                submitted
            }
            other => panic!("local fixture did not place a job: {other:?}"),
        };
        let [job] = submitted.running.as_slice() else {
            panic!("sleep job should still be running: {submitted:?}");
        };
        let machine_id = fs::read_to_string("/etc/machine-id").unwrap();
        let state_root = StateRoot::under(&state.display().to_string(), machine_id.trim());
        let job_id = JobId::parse(&job.job_id).unwrap();
        let job_dir = PathBuf::from(state_root.job_dir(&job_id));
        fs::write(job_dir.join("start_key"), "invalid\n").unwrap();

        let cancelled = match ops.cancel(&CancelRequest::new(&job.job_id)).await.unwrap() {
            super::super::Gated::Completed(cancelled) => cancelled,
            super::super::Gated::Plan(_) => panic!("unplanned cancel returned a plan"),
        };
        assert!(!cancelled.ok, "{cancelled:?}");
        assert_eq!(cancelled.summary.not_stopped, 1, "{cancelled:?}");

        let pgid = fs::read_to_string(job_dir.join("pgid")).unwrap();
        let _ = Command::new("/bin/kill")
            .args(["-KILL", "--", &format!("-{}", pgid.trim())])
            .status();
        let _ = fs::remove_dir_all(state);
    }

    #[test]
    fn native_sync_watch_selects_profile_hosts_and_builds_each_transfer() {
        let (ops, state) = native_plan_ops("sync-watch-selection");
        let profile = &ops.config.sync["push"];
        let spec = SyncWatchSpec {
            profile: "push".to_owned(),
            on: None,
        };
        let hosts = ops.sync_watch_hosts(&spec, profile).unwrap();
        assert_eq!(
            hosts
                .iter()
                .map(|host| host.name.as_str())
                .collect::<Vec<_>>(),
            ["edge"]
        );

        let transfers = NativeOps::sync_watch_transfers(&spec, profile, &hosts).unwrap();
        assert_eq!(transfers.len(), 1);
        assert_eq!(transfers[0].host, "edge");
        assert_eq!(transfers[0].destination, "/tmp");
        assert!(!transfers[0].destination_is_remote);
        assert!(transfers[0].local.is_some());
        let _ = fs::remove_dir_all(state);
    }

    #[test]
    fn native_cancel_attempt_is_audited_with_answered_and_unanswered_hosts() {
        let (mut ops, state) = native_plan_ops("cancel-audit");
        let audit_path = state.join("audit.jsonl");
        let audit = AuditLog::at(audit_path.clone());
        ops.audit = Some(audit.clone());
        let request = CancelRequest::new("sd-01JQZ000000000000000000000");
        let prepared = super::CancelPreparation {
            targets: Vec::new(),
            unreachable: Vec::new(),
            unanswered: vec!["silent".to_owned()],
            names: vec!["edge".to_owned()],
            summary: "cancel fixture".to_owned(),
        };

        ops.record_cancel_attempt(&request, &prepared);

        let entries = audit.read(16, &|_| true).unwrap();
        assert_eq!(entries.len(), 1, "{entries:?}");
        assert_eq!(entries[0].action, "cancel");
        assert_eq!(entries[0].on.as_deref(), Some("edge"));
        assert_eq!(entries[0].hosts, ["edge", "silent"]);
        assert_eq!(entries[0].argv, [request.job]);
        let _ = fs::remove_dir_all(state);
    }

    #[test]
    fn drain_warnings_are_capped_and_the_rest_counted() {
        let warnings = super::DrainWarnings::default();
        for index in 0..20 {
            warnings.push(&format!("w{index}"));
        }
        let kept = warnings.take();
        assert_eq!(
            kept.len(),
            spacedeck_tui_ops::MAX_NOTE_WARNINGS + 1,
            "{kept:?}"
        );
        assert_eq!(kept.last().map(String::as_str), Some("12 more not shown"));
        assert!(warnings.take().is_empty());
    }

    #[test]
    fn poisoned_drain_warnings_report_diagnostics_unavailable() {
        let warnings = sync::Arc::new(super::DrainWarnings::default());
        let poisoning_warnings = sync::Arc::clone(&warnings);
        let joined = thread::spawn(move || {
            let mut kept = poisoning_warnings.0.lock().expect("warning lock");
            kept.0.push("must not be recovered".to_owned());
            panic!("poison warning recorder");
        })
        .join();
        assert!(joined.is_err(), "the joined thread must poison the lock");

        let unavailable = "drain warning diagnostics unavailable (warning recorder lock poisoned)";
        assert_eq!(warnings.take(), vec![unavailable]);
        warnings.push("later warning is also unavailable");
        assert_eq!(warnings.take(), vec![unavailable]);
    }

    #[test]
    fn a_failed_lost_job_reclaim_reaches_the_submit_answer_and_status_line() {
        use spacedeck::schedule::DrainObserver as _;

        // The drain calls this when a job it saw `lost` kept its leases
        // because the reclaim failed. Without a sink on the recorder the
        // TUI dropped it, and stderr would corrupt the screen.
        let (ops, state) = native_plan_ops_with_transport("reclaim-warning", refusing_transport());
        let id = JobId::mint();
        let lost = JobOutcome {
            index: 0,
            id: id.clone(),
            host: "edge".to_owned(),
            tag: None,
            status: JobStatus::Lost,
            slots: 1,
            placed_at_unix_ms: 0,
        };
        let failure = JobClientError::Transport(TransportError::ExecFailed {
            host: "edge".to_owned(),
            message: "injected reclaim failure".to_owned(),
        });
        let warnings = super::DrainWarnings::default();
        let warn = |message: &str| warnings.push(message);
        ops.drain_recorder("reclaim", &warn)
            .reclaim_failed(&lost, &failure);

        let host = ops.inventory.hosts()[0].clone();
        let prepared = schedule::prepare_submit(
            "[manifest]\nname = \"reclaim\"\non = \"edge\"\n\n[job]\ncommand = [\"true\"]\n",
            None,
            None,
            &ops.config.limits,
            &|_| Ok(vec![host.clone()]),
        )
        .unwrap();
        let run_id = RunId::parse("a".repeat(64)).unwrap();
        let submitted = SubmittedSubmission::Matrix(Box::new(SubmitReport {
            report: DrainReport {
                finished: vec![lost],
                running: Vec::new(),
                unplaced: Vec::new(),
            },
            prune_failed: Vec::new(),
            stored_on: Some("edge".to_owned()),
        }));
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
        let status = adapter::submit_status(&answer);
        assert!(status.contains(&expected), "{status}");
        assert!(warnings.take().is_empty(), "each warning is reported once");
        let _ = fs::remove_dir_all(state);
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
        let _ = fs::remove_dir_all(state);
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
        let status = adapter::cancel_status(&answer);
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
            adapter::cancel_status(&complete),
            "cancel: 1/1 job(s) stopped"
        );

        // A job that did not stop and a host that could not be asked are
        // both said: the unreachable note used to replace the other.
        let both = Cancelled {
            summary: CancelSummary {
                total: 1,
                not_stopped: 1,
            },
            ..answer
        };
        assert_eq!(
            adapter::cancel_status(&both),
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
            adapter::cancel_status(&legacy),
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
            JobClientError::Transport(TransportError::Unreachable {
                host: host.to_owned(),
                message: "connection refused".to_owned(),
            })
        };
        let denied = JobClientError::Transport(TransportError::AuthFailed {
            host: "b".to_owned(),
            message: "permission denied".to_owned(),
        });
        let mixed = super::unreachable_cancel_error(
            "sd-x",
            vec![
                UnreachableCancelHost {
                    host: a,
                    error: refused("a"),
                },
                UnreachableCancelHost {
                    host: b,
                    error: denied,
                },
            ],
        )
        .unwrap();
        assert!(!mixed.retryable, "{mixed}");
        assert_eq!(mixed.host, None);
        let every = super::unreachable_cancel_error(
            "sd-x",
            vec![
                UnreachableCancelHost {
                    host: a,
                    error: refused("a"),
                },
                UnreachableCancelHost {
                    host: b,
                    error: refused("b"),
                },
            ],
        )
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

    fn native_plan_ops(label: &str) -> (NativeOps, PathBuf) {
        native_plan_ops_configured(
            label,
            SshTransport::new(SshConfigFile::default(), "nobody".to_owned()),
            true,
        )
    }

    fn native_plan_ops_with_local_authority(
        label: &str,
        transport: SshTransport,
    ) -> (NativeOps, PathBuf) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let suffix = NEXT.fetch_add(1, Ordering::Relaxed);
        let state = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-tui-native-plan-local-auth-{}-{label}-{suffix}",
            process::id()
        ));
        let _ = fs::remove_dir_all(&state);
        fs::create_dir(&state).expect("create private native plan root");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&state, Permissions::from_mode(0o700))
                .expect("secure private native plan root");
        }
        let authority_root = state.join("authority-state");
        fs::create_dir(&authority_root).expect("create private authority state root");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&authority_root, Permissions::from_mode(0o700))
                .expect("secure private authority state root");
        }
        let machine_id: String = ["/etc/machine-id", "/var/lib/dbus/machine-id"]
            .into_iter()
            .find_map(|path| fs::read_to_string(path).ok())
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| {
                Command::new("uname")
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
        let mut ops = NativeOps::try_new_with_ledger(config, inventory, transport, None).unwrap();
        ops.plans = Some(PlanStore::at(state.join("plans")));
        ops.audit = None;
        (ops, state)
    }

    #[tokio::test]
    async fn native_ledger_reads_the_boundary_selected_store() {
        let (config, inventory) = Inventory::from_toml("[hosts.edge]\n").unwrap();
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-tui-native-ledger-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let ledger = Ledger::at(dir.join("ledger.jsonl"));
        let now = ring::now_unix_ms();
        let outcome = JobOutcome {
            index: 0,
            id: JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap(),
            host: "edge".to_owned(),
            tag: Some("fixture".to_owned()),
            status: JobStatus::Exited(0),
            slots: 1,
            placed_at_unix_ms: now.saturating_sub(1_000),
        };
        ledger
            .append(&LedgerEntry::of(&outcome, Some("native-ledger"), now))
            .unwrap();
        let mut ops = NativeOps::try_new_with_ledger(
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
        let _ = fs::remove_dir_all(dir);
    }

    fn expired_plan(store: &PlanStore, action: &str) -> plan::Plan {
        store
            .mint(
                action,
                "native plan fixture",
                &["edge".to_owned()],
                serde_json::Value::Null,
                plan::DEFAULT_TTL_SECS,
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
        let mut request = spacedeck_tui_ops::WakeRequest::new("edge");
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
        let _ = fs::remove_dir_all(state);
    }

    /// Revoking a token that is already spent is the no-op the server
    /// answers, so cleanup after a failed approval never reports an error
    /// over the failure it is cleaning up after.
    #[tokio::test]
    async fn revoking_an_unknown_or_spent_token_locally_is_a_no_op() {
        let (mut ops, state) = native_plan_ops("revoke-unknown");
        let audit = AuditLog::at(state.join("audit.jsonl"));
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
        let trail = fs::read_to_string(state.join("audit.jsonl")).unwrap();
        assert!(!trail.contains(&plan.token), "{trail}");
        assert!(!trail.contains("never-minted"), "{trail}");
        let _ = fs::remove_dir_all(state);
    }

    /// Every host silent is a failure; one host answering nothing is an
    /// answer, as on the HTTP face.
    #[test]
    fn a_listing_no_host_answered_is_a_failure() {
        let error = super::unanswered_listing("jobs", 5, 5, &[]).unwrap();
        assert!(error.retryable);
        assert!(error.message.contains("5 of 5"), "{error}");
        assert!(super::unanswered_listing("jobs", 5, 4, &[]).is_none());
        assert!(super::unanswered_listing("sessions", 0, 0, &[]).is_none());
    }

    /// The Sessions view names who did not answer too, now that core's
    /// sweep does.
    #[tokio::test]
    async fn a_sessions_listing_no_host_answered_names_the_host() {
        let (config, inventory) = Inventory::from_toml("[hosts.down]\naddr = \"down\"\n").unwrap();
        let transport = SshTransport::new(
            SshConfigFile::parse("Host down\n  HostName 127.0.0.1\n  Port 1\n"),
            "nobody".to_owned(),
        )
        .with_connect_timeout(time::Duration::from_millis(200))
        .with_handshake_timeout(time::Duration::from_millis(200));
        let ops = NativeOps::try_new_with_ledger(config, inventory, transport, None).unwrap();
        let error = ops
            .sessions()
            .await
            .expect_err("no host answered, so this is not a listing");
        assert!(
            error
                .message
                .starts_with("no host answered the sessions listing: 1 of 1"),
            "{error}"
        );
        assert!(error.message.contains(" — down: "), "{error}");
    }

    /// The refresh that reached nobody says who, since the strip
    /// above the kept rows still names an earlier listing's hosts.
    #[test]
    fn a_listing_no_host_answered_names_the_hosts_it_could_not_ask() {
        let silent = |host: &str, error: &str| super::CancelUnreachable {
            host: host.to_owned(),
            error: error.to_owned(),
            retryable: true,
        };
        let error = super::unanswered_listing(
            "jobs",
            3,
            3,
            &[
                silent("nova", "connection\nrefused"),
                silent("zeus", &"x".repeat(200)),
                silent("apollo", "timed out"),
            ],
        )
        .unwrap();
        assert!(
            error.message.ends_with(&format!(
                " — nova: connection refused; zeus: {}…; +1 more",
                "x".repeat(63)
            )),
            "{error}"
        );
    }

    /// An empty inventory says what to do next, as a missing one does.
    #[test]
    fn an_empty_inventory_refusal_names_the_next_step() {
        let (config, inventory) = Inventory::from_toml("").unwrap();
        let Err(message) = NativeOps::try_new_with_ledger(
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
        let manifest = Manifest::from_toml(PLAN_MANIFEST).unwrap();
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
            found: Resumption {
                found_on: "edge".to_owned(),
                manifest,
                planned,
                existing: Vec::new(),
                liveness_errors: BTreeMap::new(),
                remaining: Vec::new(),
                hosts: ops.hosts.clone(),
                observation_hosts: ops.hosts.clone(),
                host_sets: BTreeMap::new(),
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
        let _ = fs::remove_dir_all(state);
    }

    #[tokio::test]
    async fn native_submit_plan_keeps_file_identity_until_confirmation() {
        let (mut ops, state) = native_plan_ops("content");
        let manifests = state.join("manifests");
        fs::create_dir_all(&manifests).unwrap();
        let path = manifests.join("job.toml");
        fs::write(&path, PLAN_MANIFEST).unwrap();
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
        fs::write(&path, changed).unwrap();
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
                .peek(&token, plan::now_secs())
                .is_ok()
        );
        assert_eq!(ops.transport.ssh().connections_opened(), 0);
        let _ = fs::remove_dir_all(state);
    }

    #[tokio::test]
    async fn native_submit_confirmation_starts_once_and_duplicate_is_refused() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
        tokio_time::timeout(Duration::from_secs(1), async {
            while accepted.load(Ordering::SeqCst) == 0 {
                tokio_time::sleep(Duration::from_millis(5)).await;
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
        tokio_time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            started,
            "a duplicate confirmation must not start another external operation"
        );

        accept_task.abort();
        let _ = fs::remove_dir_all(state);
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
            error
                .message
                .contains("manifest submissions require the configured coordinated-run authority"),
            "{error}"
        );
        assert_eq!(
            ops.transport.ssh().connections_opened(),
            0,
            "a refused token claim must not open a connection or launch anything"
        );
        let _ = fs::remove_dir_all(state);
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
        let _ = fs::remove_dir_all(state);
    }

    #[tokio::test]
    async fn a_native_submit_with_a_relative_authority_root_is_refused_before_transport() {
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-tui-relative-authority-{}",
            process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let config_text = "[hosts.edge]\nstate_root = \"relative/state\"\n\
                               \n[token_authority]\nlocator = \"edge\"\n\
                               machine_id = \"fixture-machine\"\nnamespace = \"fixture\"\n";
        let (config, inventory) = Inventory::from_toml(config_text).unwrap();
        let transport = SshTransport::new(SshConfigFile::default(), "nobody".to_owned());
        let mut ops = NativeOps::try_new_with_ledger(config, inventory, transport, None).unwrap();
        ops.plans = Some(PlanStore::at(&dir));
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
        let _ = fs::remove_dir_all(dir);
    }

    async fn assert_duplicate_resume(ops: &NativeOps) {
        let manifest = Manifest::from_toml(PLAN_MANIFEST).unwrap();
        let planned = manifest.expand(16).unwrap();
        let make_resume = |token: String| PreparedResume {
            request: ResumeRequest {
                manifest_id: "native-plan".to_owned(),
                run_id: None,
                on: None,
                plan_only: false,
                plan_token: Some(token),
            },
            found: Resumption {
                found_on: "edge".to_owned(),
                manifest: manifest.clone(),
                planned: planned.clone(),
                existing: Vec::new(),
                liveness_errors: BTreeMap::new(),
                remaining: Vec::new(),
                hosts: Vec::new(),
                observation_hosts: Vec::new(),
                host_sets: BTreeMap::new(),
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
        let profile = ops.config.sync["push"].clone();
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
        let _ = fs::remove_dir_all(state);
    }

    #[test]
    fn native_job_host_cache_keeps_positive_bindings_bounded() {
        let mut cache = JobHostCache::default();
        let mut ids = Vec::new();
        for index in 0..=MAX_JOB_HOST_CACHE_ENTRIES {
            let id = JobId::mint();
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
        let id = JobId::mint();
        let evidence = JobLookupEvidence {
            queried: 2,
            answered: 1,
            failed: 1,
            failures: vec![JobLookupFailure {
                host: "ghost".to_owned(),
                kind: FleetErrorKind::Transport,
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
        let ops = NativeOps::try_new_with_ledger(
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

        let answers = fanout::for_each_host(&hosts, concurrency, |_| {
            let current = Arc::clone(&current);
            let peak = Arc::clone(&peak);
            async move {
                let now = current.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio_time::sleep(time::Duration::from_millis(20)).await;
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
        NativeOps::try_new_with_ledger(config, inventory, transport, None).unwrap()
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

    async fn wait_for_pid_file(path: &Path) -> u32 {
        let deadline = Instant::now() + time::Duration::from_secs(2);
        while !path.exists() {
            assert!(
                Instant::now() < deadline,
                "native watch did not start its transfer"
            );
            tokio_time::sleep(time::Duration::from_millis(10)).await;
        }
        fs::read_to_string(path)
            .unwrap()
            .trim()
            .parse::<u32>()
            .unwrap()
    }

    async fn wait_for_pid_exit(pid: u32) {
        let deadline = Instant::now() + time::Duration::from_secs(3);
        while Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .is_ok_and(|status| status.success())
        {
            assert!(
                Instant::now() < deadline,
                "native watch stop returned while its transfer was still alive"
            );
            tokio_time::sleep(time::Duration::from_millis(10)).await;
        }
    }

    fn sync_watch_request(control: &str) -> super::WatchStartRequest {
        super::WatchStartRequest {
            control_id: super::WatchControlId::try_new(format!("native-watch-control-{control}"))
                .unwrap(),
            spec: super::WatchSpec::Sync(SyncWatchSpec {
                profile: "test".to_owned(),
                on: None,
            }),
            plan_only: false,
            plan_token: None,
            snapshot: None,
        }
    }

    fn watch_in(lifecycle: super::WatchLifecycle, control: &str) -> NativeWatch {
        let request = sync_watch_request(control);
        NativeWatch {
            control_id: request.control_id.clone(),
            request,
            status: sync::Arc::new(Mutex::new(NativeWatchStatus {
                kind: super::WatchKind::Sync,
                lifecycle,
                deadline: Instant::now(),
                error: None,
                snapshot: None,
                events: super::WatchEventLog::default(),
            })),
            cancel: watch::channel(false).0,
        }
    }

    #[test]
    fn finished_watches_stay_bounded_and_the_recent_ones_stay_readable() {
        let mut watches = BTreeMap::new();
        watches.insert(
            "op-0000-running".to_owned(),
            watch_in(super::WatchLifecycle::Running, "running"),
        );
        let finished = super::WATCH_FINISHED_HISTORY + 40;
        for index in 0..finished {
            watches.insert(
                format!("op-{:04}", index + 1),
                watch_in(super::WatchLifecycle::Completed, &format!("done-{index}")),
            );
            super::forget_old_finished_watches(&mut watches);
        }
        assert_eq!(watches.len(), super::WATCH_FINISHED_HISTORY + 1);
        assert!(
            watches.contains_key("op-0000-running"),
            "a watch that still runs is never forgotten, however old"
        );
        assert!(watches.contains_key(&format!("op-{finished:04}")));
        assert!(!watches.contains_key("op-0001"));
    }

    #[test]
    fn abandoned_watch_plans_stay_bounded_and_the_recent_ones_stay_confirmable() {
        let mut plans = BTreeMap::new();
        let planned = super::WATCH_PLAN_HISTORY + 40;
        for index in 0..planned {
            let now = 1_000 + u64::try_from(index).unwrap();
            super::forget_stale_watch_plans(&mut plans, now);
            plans.insert(
                format!("token-{index:04}"),
                super::PendingWatchPlan {
                    expires_at: now + 100_000,
                    request: sync_watch_request("plan"),
                },
            );
        }
        assert_eq!(plans.len(), super::WATCH_PLAN_HISTORY);
        assert!(plans.contains_key(&format!("token-{:04}", planned - 1)));
        assert!(!plans.contains_key("token-0000"));

        super::forget_stale_watch_plans(&mut plans, 1_000_000);
        assert!(plans.is_empty(), "an expired plan is not kept");
    }

    #[tokio::test]
    async fn stopping_a_native_sync_watch_reaps_its_active_transfer() {
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        let (config, inventory) = Inventory::from_toml("[hosts.edge]\n").unwrap();
        let ops = NativeOps::try_new_with_ledger(
            config,
            inventory,
            SshTransport::from_user_config("nobody".to_owned()),
            None,
        )
        .unwrap();
        let operation_id = "native-watch-cancel".to_owned();
        let control_id = super::WatchControlId::try_new("native-watch-control").unwrap();
        let request = super::WatchStartRequest {
            control_id: control_id.clone(),
            spec: super::WatchSpec::Sync(SyncWatchSpec {
                profile: "test".to_owned(),
                on: None,
            }),
            plan_only: false,
            plan_token: None,
            snapshot: None,
        };
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-native-watch-{}-{}",
            process::id(),
            operation_id
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let pid_file = dir.join("pid");
        let command = format!("echo $$ > {}; exec sleep 30", pid_file.to_string_lossy());
        let transfer = Transfer {
            host: "edge".to_owned(),
            argv: vec!["sh".to_owned(), "-c".to_owned(), command],
            destination: String::new(),
            destination_is_remote: true,
            mkpath: false,
            local: None,
        };
        let profile = SyncProfile::copy("@all", vec!["source".to_owned()], "/destination");
        let status = Arc::new(Mutex::new(NativeWatchStatus {
            kind: super::WatchKind::Sync,
            lifecycle: super::WatchLifecycle::Starting,
            deadline: Instant::now() + Duration::from_secs(60),
            error: None,
            snapshot: None,
            events: super::WatchEventLog::default(),
        }));
        let (cancel, _receiver) = watch::channel(false);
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
            Some(SyncWatchData {
                profile,
                profile_hosts: Vec::new(),
                paths: vec![dir.clone()],
                transfers: vec![transfer],
            }),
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
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_cancelled_native_gang_watch_detaches_without_touching_ranks() {
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        let (config, inventory) = Inventory::from_toml("[hosts.edge]\n").unwrap();
        let ops = NativeOps::try_new_with_ledger(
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
            members: vec![GangWatchMember {
                job_id: "job-1".to_owned(),
                host: "edge".to_owned(),
                rank: Some(0),
            }],
            policy: WatchPolicy::Kill,
            grace_secs: 1,
        };
        let status = Arc::new(Mutex::new(NativeWatchStatus {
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
        let (_cancel, receiver) = watch::channel(true);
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
        let events = status.lock().unwrap().events.snapshot().events;
        assert_eq!(
            events
                .iter()
                .map(|event| event.kind.as_str())
                .collect::<Vec<_>>(),
            vec!["attached", "detached"]
        );
    }

    /// The lease reaper ends a watch whose client stopped renewing it: a sync
    /// watch expires, a gang watch is left unsupervised, and each worker is
    /// told to stop. A watch that already detached is left as it is.
    #[tokio::test]
    async fn the_lease_reaper_expires_an_unrenewed_watch_and_stops_its_worker() {
        let sync_watch = watch_in(WatchLifecycle::Starting, "reaper-sync");
        let gang_watch = watch_in(WatchLifecycle::Starting, "reaper-gang");
        gang_watch.status.lock().unwrap().kind = WatchKind::Gang;
        let detached = watch_in(WatchLifecycle::Detached, "reaper-detached");
        let stops = [&sync_watch, &gang_watch, &detached].map(|entry| entry.cancel.subscribe());
        for entry in [&sync_watch, &gang_watch, &detached] {
            super::spawn_watch_reaper(&entry.status, entry.cancel.clone());
        }
        tokio_time::timeout(time::Duration::from_secs(20), async {
            while !(*stops[0].borrow() && *stops[1].borrow()) {
                tokio_time::sleep(time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("both expired leases stop their workers");

        assert_eq!(
            sync_watch.status.lock().unwrap().lifecycle,
            WatchLifecycle::Expired
        );
        assert_eq!(
            gang_watch.status.lock().unwrap().lifecycle,
            WatchLifecycle::Unsupervised
        );
        let events = sync_watch.status.lock().unwrap().events.snapshot().events;
        let last = events.last().expect("the expiry is recorded");
        assert_eq!(last.kind, "lease_expired");
        assert_eq!(last.text, "client lease expired; operation detached");
        assert_eq!(
            detached.status.lock().unwrap().lifecycle,
            WatchLifecycle::Detached
        );
        assert!(
            !*stops[2].borrow(),
            "a detached watch has no worker to stop"
        );
        assert!(
            detached
                .status
                .lock()
                .unwrap()
                .events
                .snapshot()
                .events
                .is_empty()
        );
    }

    fn control_of(operation: &str, entry: &NativeWatch) -> WatchControlRequest {
        WatchControlRequest {
            operation_id: operation.to_owned(),
            control_id: entry.control_id.clone(),
        }
    }

    /// A heartbeat renews the lease of the watch its control identity owns
    /// and nothing else: not an unknown operation, not another client's
    /// watch, and not one that already detached.
    #[tokio::test]
    async fn a_heartbeat_renews_only_a_live_lease_its_own_control_holds() {
        let ops = ops();
        let live = watch_in(WatchLifecycle::Starting, "beat-live");
        let renewed_after = Instant::now() + time::Duration::from_secs(10);
        live.status.lock().unwrap().deadline = renewed_after;
        let live_control = control_of("op-live", &live);
        let status = sync::Arc::clone(&live.status);
        let detached = watch_in(WatchLifecycle::Detached, "beat-detached");
        let detached_control = control_of("op-detached", &detached);
        ops.watches.lock().unwrap().extend([
            ("op-live".to_owned(), live),
            ("op-detached".to_owned(), detached),
        ]);

        let beat = ops.watch_heartbeat(&live_control).await.unwrap();
        assert_eq!(beat.operation_id, "op-live");
        assert_eq!(beat.lifecycle, WatchLifecycle::Starting);
        assert_eq!(beat.lease_secs, super::WATCH_LEASE_SECS);
        assert!(status.lock().unwrap().deadline > renewed_after);

        let mut unknown = live_control.clone();
        unknown.operation_id = "op-none".to_owned();
        let missing = ops.watch_heartbeat(&unknown).await.unwrap_err();
        assert_eq!(missing.kind, OpsErrorKind::NotFound);
        assert_eq!(missing.message, "watch op-none does not exist");

        let mut foreign = live_control.clone();
        foreign.operation_id = "op-detached".to_owned();
        let foreign = ops.watch_heartbeat(&foreign).await.unwrap_err();
        assert_eq!(foreign.kind, OpsErrorKind::Refused);
        assert_eq!(
            foreign.message,
            "watch control identity does not own this operation"
        );

        let over = ops.watch_heartbeat(&detached_control).await.unwrap_err();
        assert_eq!(
            over.message,
            "watch lease is no longer active and cannot be revived"
        );
    }

    /// A heartbeat that arrives after the deadline cannot revive the lease:
    /// the watch expires, the expiry is recorded and its worker is stopped.
    #[tokio::test]
    async fn a_heartbeat_after_the_deadline_expires_the_lease_and_stops_the_worker() {
        let ops = ops();
        // `watch_in` leases until now, so the lease is already due.
        let late = watch_in(WatchLifecycle::Starting, "beat-late");
        let control = control_of("op-late", &late);
        let status = sync::Arc::clone(&late.status);
        let stop = late.cancel.subscribe();
        ops.watches
            .lock()
            .unwrap()
            .insert("op-late".to_owned(), late);

        let error = ops.watch_heartbeat(&control).await.unwrap_err();

        assert_eq!(error.kind, OpsErrorKind::Refused);
        assert_eq!(error.message, "watch lease expired; start a new watch");
        assert_eq!(status.lock().unwrap().lifecycle, WatchLifecycle::Expired);
        assert!(*stop.borrow(), "the worker of an expired lease is stopped");
        let events = status.lock().unwrap().events.snapshot().events;
        let last = events.last().expect("the expiry is recorded");
        assert_eq!(last.kind, "lease_expired");
        assert_eq!(last.text, "watch lease expired");
    }

    fn push_watch_request(control: &str) -> WatchStartRequest {
        let mut request = sync_watch_request(control);
        request.spec = WatchSpec::Sync(SyncWatchSpec {
            profile: "push".to_owned(),
            on: None,
        });
        request
    }

    /// A watch plan binds the profile and hosts it names. Confirming it for
    /// a control identity that already holds that watch spends the plan and
    /// answers with the watch it has, rather than starting a second worker.
    #[tokio::test]
    async fn a_confirmed_watch_plan_is_spent_and_answers_with_the_watch_already_held() {
        let (ops, state) = native_plan_ops("watch-plan-held");
        let mut request = push_watch_request("plan-held");
        request.plan_only = true;
        let WatchStartAnswer::Planned {
            plan_token,
            summary,
            request: planned,
            ..
        } = ops.watch_start(&request).await.unwrap()
        else {
            panic!("a plan-only watch start attached a watch");
        };
        assert_eq!(
            summary,
            "watch sync push profile \"push\" across 1 host(s): edge"
        );
        assert!(!planned.plan_only);
        assert!(ops.watch_plans.lock().unwrap().contains_key(&plan_token));
        assert!(ops.watches.lock().unwrap().is_empty());

        let mut held = watch_in(WatchLifecycle::Starting, "plan-held");
        held.request = planned.clone();
        ops.watches
            .lock()
            .unwrap()
            .insert("op-held".to_owned(), held);
        let mut confirmation = planned;
        confirmation.plan_token = Some(plan_token.clone());
        let WatchStartAnswer::Started(started) = ops.watch_start(&confirmation).await.unwrap()
        else {
            panic!("a confirmed watch start returned another plan");
        };
        assert_eq!(started.operation_id, "op-held");
        assert_eq!(started.summary, "sync watch attached");
        assert!(!ops.watch_plans.lock().unwrap().contains_key(&plan_token));
        assert_eq!(ops.watches.lock().unwrap().len(), 1);

        let spent = ops.watch_start(&confirmation).await.unwrap_err();
        assert_eq!(spent.kind, OpsErrorKind::Refused);
        assert_eq!(spent.message, "unknown, spent or expired watch plan");
        let _ = fs::remove_dir_all(state);
    }

    /// One control identity owns one set of inputs: starting a different
    /// watch under it is refused, and no second watch is registered.
    #[tokio::test]
    async fn a_control_identity_bound_to_other_inputs_is_refused() {
        let (ops, state) = native_plan_ops("watch-bound-other");
        // The held watch is bound to profile `test`; the request asks `push`.
        ops.watches.lock().unwrap().insert(
            "op-held".to_owned(),
            watch_in(WatchLifecycle::Starting, "bound-other"),
        );

        let error = ops
            .watch_start(&push_watch_request("bound-other"))
            .await
            .unwrap_err();

        assert_eq!(error.kind, OpsErrorKind::Refused);
        assert_eq!(
            error.message,
            "watch control identity is already bound to different effective inputs"
        );
        assert_eq!(ops.watches.lock().unwrap().len(), 1);
        let _ = fs::remove_dir_all(state);
    }

    fn gang_watch_spec(gang: &str, on: &str) -> GangWatchSpec {
        GangWatchSpec {
            gang_id: gang.to_owned(),
            run_id: None,
            on: on.to_owned(),
            interval_secs: 1,
            grace_secs: 1,
        }
    }

    fn gang_watch_plan_request(control: &str, gang: &str, on: &str) -> WatchStartRequest {
        let mut request = sync_watch_request(control);
        request.spec = WatchSpec::Gang(gang_watch_spec(gang, on));
        request.plan_only = true;
        request
    }

    fn gang_snapshot(gang: &str) -> GangWatchSnapshot {
        GangWatchSnapshot {
            manifest_id: gang.to_owned(),
            run_id: None,
            found_on: "edge".to_owned(),
            members: vec![GangWatchMember {
                job_id: "job-1".to_owned(),
                host: "edge".to_owned(),
                rank: Some(0),
            }],
            policy: WatchPolicy::Kill,
            grace_secs: 1,
        }
    }

    /// With a run authority configured, a gang nobody submitted has neither
    /// a coordinated run nor a legacy record: the watch is refused with the
    /// fleet's own sentence, and a plan that named a run is told it is gone.
    #[tokio::test]
    async fn a_gang_watch_refuses_a_gang_the_fleet_has_no_record_of() {
        let (ops, state) = native_plan_ops("gang-missing");
        let request = gang_watch_plan_request("gang-missing", "no-such-gang", "edge");

        let error = ops.watch_start(&request).await.unwrap_err();
        assert_eq!(error.kind, OpsErrorKind::Refused, "{error}");
        assert_eq!(
            error.message,
            "no stored gang manifest \"no-such-gang\" on the requested hosts"
        );
        assert!(ops.watch_plans.lock().unwrap().is_empty());

        let mut approved = gang_snapshot("no-such-gang");
        approved.run_id = Some(RunId::parse("0".repeat(64)).unwrap());
        let Err(gone) = ops
            .prepare_gang_watch(&gang_watch_spec("no-such-gang", "edge"), Some(&approved))
            .await
        else {
            panic!("a plan for a run that no longer exists is refused");
        };
        assert_eq!(gone.kind, OpsErrorKind::Refused);
        assert_eq!(
            gone.message,
            "the coordinated gang run from the watch plan no longer exists"
        );
        let _ = fs::remove_dir_all(state);
    }

    /// Without a run authority the gang is read from the hosts themselves:
    /// a set that names no host is said so, and a host that did not answer
    /// stays a typed transport failure on that host, not a missing gang.
    #[tokio::test]
    async fn a_gang_watch_names_an_empty_host_set_and_keeps_an_unanswered_read_typed() {
        let (ops, state) = native_plan_ops_with_transport("gang-unread", refusing_transport());

        let empty = ops
            .watch_start(&gang_watch_plan_request("gang-empty", "gang-1", "%nobody"))
            .await
            .unwrap_err();
        assert_eq!(empty.kind, OpsErrorKind::NotFound);
        assert_eq!(empty.message, "%nobody matched no hosts");

        let unread = ops
            .watch_start(&gang_watch_plan_request("gang-unread", "gang-1", "edge"))
            .await
            .unwrap_err();
        assert_eq!(unread.kind, OpsErrorKind::Transport, "{unread}");
        assert_eq!(unread.host.as_deref(), Some("edge"), "{unread}");
        let _ = fs::remove_dir_all(state);
    }

    /// A snapshot starts a watch only when it is the requested gang with at
    /// least one member, and the same snapshot the plan approved.
    #[test]
    fn a_gang_snapshot_must_be_the_requested_gang_and_the_one_the_plan_approved() {
        let spec = gang_watch_spec("gang-1", "edge");
        let snapshot = gang_snapshot("gang-1");
        assert!(NativeOps::check_gang_snapshot(&spec, &snapshot, None).is_ok());
        assert!(NativeOps::check_gang_snapshot(&spec, &snapshot, Some(&snapshot)).is_ok());

        let mismatch = "the gang snapshot does not match the requested operation";
        let other = gang_snapshot("gang-2");
        let error = NativeOps::check_gang_snapshot(&spec, &other, None).unwrap_err();
        assert_eq!(error.kind, OpsErrorKind::Refused);
        assert_eq!(error.message, mismatch);
        let mut empty = snapshot.clone();
        empty.members.clear();
        let error = NativeOps::check_gang_snapshot(&spec, &empty, None).unwrap_err();
        assert_eq!(error.message, mismatch);

        let mut regrown = snapshot.clone();
        regrown.members.push(GangWatchMember {
            job_id: "job-2".to_owned(),
            host: "edge".to_owned(),
            rank: Some(1),
        });
        let error = NativeOps::check_gang_snapshot(&spec, &regrown, Some(&snapshot)).unwrap_err();
        assert_eq!(
            error.message,
            "gang membership changed after planning; create a new watch plan"
        );
    }

    /// A local job still running on the fixture host, placed through the
    /// plan and its confirmation as the cockpit places one.
    async fn place_sleeping_job(ops: &NativeOps) -> String {
        let manifest = r#"
[manifest]
name = "native-job-lookup"
on = "edge"

[job]
command = ["sleep", "30"]
"#;
        let mut request = SubmitRequest::text(manifest, "");
        request.plan_only = true;
        let Gated::Plan(plan) = ops.submit(&request).await.unwrap() else {
            panic!("plan-only submit executed");
        };
        let mut confirmation = plan.request;
        confirmation.plan_only = false;
        confirmation.plan_token = Some(plan.token);
        let Gated::Completed(SubmitAnswer::Placed(submitted)) =
            ops.submit(&confirmation).await.unwrap()
        else {
            panic!("the local fixture did not place a job");
        };
        submitted.running[0].job_id.clone()
    }

    async fn stop_job(ops: &NativeOps, job: &str) {
        let mut request = CancelRequest::new(job);
        request.plan_only = true;
        let Gated::Plan(plan) = ops.cancel(&request).await.unwrap() else {
            panic!("plan-only cancel stopped the job");
        };
        let mut request = plan.request;
        request.plan_only = false;
        request.plan_token = Some(plan.token);
        let Gated::Completed(cancelled) = ops.cancel(&request).await.unwrap() else {
            panic!("approved cancel returned another plan");
        };
        assert!(cancelled.ok, "{cancelled:?}");
    }

    /// A job is looked up across the fleet once; the host it was found on
    /// is remembered, and the detail pane reads the job from that host.
    #[tokio::test]
    async fn a_placed_job_is_found_on_its_host_and_its_placement_remembered() {
        let (ops, state) = native_plan_ops("job-lookup-found");
        let job = place_sleeping_job(&ops).await;
        let id = JobId::parse(&job).unwrap();
        ops.job_hosts.lock().unwrap().remove(&id);

        let found = ops.host_of(&id).await.map(|host| host.name.clone());
        let remembered = ops.job_hosts.lock().unwrap().hosts.get(&id).cloned();
        let detail = ops.job_detail(&job).await;
        stop_job(&ops, &job).await;

        assert_eq!(found.unwrap(), "edge");
        assert_eq!(remembered.as_deref(), Some("edge"));
        let detail = detail.unwrap();
        assert_eq!(detail.id, job);
        assert_eq!(detail.host, "edge");
        assert_eq!(detail.manifest.as_deref(), Some("native-job-lookup"));
        let labels: Vec<&str> = detail
            .extra
            .iter()
            .map(|(label, _)| label.as_str())
            .collect();
        assert_eq!(labels[..2], ["owner", "submitted"], "{labels:?}");
        assert!(!labels.contains(&"rank"), "{labels:?}");
        let _ = fs::remove_dir_all(state);
    }

    /// A job no host holds is not found, and a remembered placement on a
    /// host that has left the inventory is forgotten rather than trusted.
    #[tokio::test]
    async fn a_job_no_host_holds_is_not_found_and_a_stale_placement_is_forgotten() {
        let (ops, state) = native_plan_ops("job-lookup-missing");
        let id = JobId::mint();
        ops.job_hosts
            .lock()
            .unwrap()
            .insert(id.clone(), "retired".to_owned());

        let Err(error) = ops.host_of(&id).await else {
            panic!("no host holds the job");
        };

        assert_eq!(error.kind, OpsErrorKind::NotFound, "{error}");
        assert_eq!(error.message, format!("no job {id} on any host"));
        assert!(!ops.job_hosts.lock().unwrap().hosts.contains_key(&id));
        let _ = fs::remove_dir_all(state);
    }

    /// A lookup no host answered is a transport failure on that host: the
    /// job may well exist, so it is not reported as missing.
    #[tokio::test]
    async fn a_job_lookup_no_host_answered_is_unavailable_rather_than_missing() {
        let (ops, state) =
            native_plan_ops_with_transport("job-lookup-unread", refusing_transport());
        let id = JobId::mint();

        let Err(error) = ops.host_of(&id).await else {
            panic!("the only host is down");
        };

        assert_eq!(error.kind, OpsErrorKind::Transport, "{error}");
        assert_eq!(error.host.as_deref(), Some("edge"), "{error}");
        assert!(ops.job_hosts.lock().unwrap().hosts.is_empty());
        let _ = fs::remove_dir_all(state);
    }

    /// A peek through a named multiplexer refuses a host outside the
    /// inventory before any connection, and names the host it could not
    /// reach.
    #[tokio::test]
    async fn a_backend_peek_names_an_unknown_host_and_one_it_could_not_reach() {
        let (ops, state) = native_plan_ops_with_transport("peek-backend", refusing_transport());

        let unknown = ops
            .peek_for_backend("ghost", "main", Backend::Tmux)
            .await
            .unwrap_err();
        assert_eq!(unknown.kind, OpsErrorKind::NotFound);
        assert_eq!(unknown.message, "ghost is not in the inventory");
        assert_eq!(unknown.host.as_deref(), Some("ghost"));

        let unreachable = ops
            .peek_for_backend("edge", "main", Backend::Tmux)
            .await
            .unwrap_err();
        assert_eq!(unreachable.kind, OpsErrorKind::Transport, "{unreachable}");
        assert_eq!(unreachable.host.as_deref(), Some("edge"), "{unreachable}");
        let _ = fs::remove_dir_all(state);
    }

    /// The idle column counts, per host, the GPUs whose recent samples all
    /// sat at or under the idle threshold; with the ring off it is blank.
    #[tokio::test]
    async fn idle_gpus_count_the_quiet_gpus_the_ring_holds_for_each_host() {
        let (mut ops, state) = native_plan_ops("idle-gpus");
        ops.ring = None;
        assert_eq!(ops.idle_gpus().await.unwrap(), BTreeMap::new());

        let ring = Ring::at(state.join("ring"), 4);
        let gpu = |index, utilization_pct| GpuSample {
            index,
            name: "NVIDIA A100".to_owned(),
            memory_total_mb: None,
            memory_used_mb: None,
            memory: None,
            utilization_pct,
            utilization_unknown: false,
            temperature_c: 40,
            temperature_unknown: false,
            uuid: None,
        };
        ring.record(&HostSample {
            host: "edge".to_owned(),
            reachable: true,
            gpus: vec![gpu(0, 0), gpu(1, 97)],
            ..HostSample::default()
        })
        .unwrap();
        ops.ring = Some(ring);

        assert_eq!(
            ops.idle_gpus().await.unwrap(),
            BTreeMap::from([("edge".to_owned(), 1)])
        );
        let _ = fs::remove_dir_all(state);
    }

    /// The Run view's live run streams the host's output and its end, and
    /// leaves the same audit record a one-shot run leaves; a host set the
    /// inventory does not have is refused before anything starts.
    #[tokio::test]
    async fn a_live_run_streams_its_host_and_is_audited_once() {
        let (mut ops, state) = native_plan_ops("live-run");
        let audit = AuditLog::at(state.join("audit.jsonl"));
        ops.audit = Some(audit.clone());
        let command = ["echo".to_owned(), "live-run-line".to_owned()];

        let refused = ops.run_live("ghost", &command, None, &[]).unwrap_err();
        assert!(refused.contains("ghost"), "{refused}");

        let events = ops
            .run_live("edge", &command, None, &[])
            .expect("the local host accepts the run")
            .expect("the native face streams a run");
        // The channel closes when the run's task ends, after its audit record.
        let drain = task::spawn_blocking(move || events.iter().collect::<Vec<_>>());
        let seen = tokio_time::timeout(time::Duration::from_secs(60), drain)
            .await
            .expect("the run ends")
            .unwrap();

        assert!(
            seen.iter().any(|event| matches!(
                event,
                StreamEvent::Line { host, text, .. } if host == "edge" && text == "live-run-line"
            )),
            "{seen:?}"
        );
        assert!(
            seen.iter().any(|event| matches!(
                event,
                StreamEvent::HostDone { host, exit: Some(0), .. } if host == "edge"
            )),
            "{seen:?}"
        );
        let entries = audit.read(16, &|_| true).unwrap();
        assert_eq!(entries.len(), 1, "{entries:?}");
        assert_eq!(entries[0].action, "run");
        assert_eq!(entries[0].on.as_deref(), Some("edge"));
        assert_eq!(entries[0].hosts, ["edge"]);
        assert_eq!(entries[0].argv, command);
        let _ = fs::remove_dir_all(state);
    }

    /// A cockpit over one host that can be woken and one that cannot, with
    /// a private plan store and no audit trail.
    fn wake_ops(label: &str) -> (NativeOps, PathBuf) {
        let state = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-tui-native-wake-{}-{label}",
            process::id()
        ));
        let _ = fs::remove_dir_all(&state);
        let (config, inventory) =
            Inventory::from_toml("[hosts.edge]\nmac = \"aa:bb:cc:dd:ee:ff\"\n[hosts.nas]\n")
                .unwrap();
        let transport = SshTransport::new(SshConfigFile::default(), "nobody".to_owned());
        let mut ops = NativeOps::try_new_with_ledger(config, inventory, transport, None).unwrap();
        ops.plans = Some(PlanStore::at(&state));
        ops.audit = None;
        (ops, state)
    }

    /// A wake is planned for a host a packet can be built for. Every
    /// refusal below is decided before a packet exists: a host outside the
    /// inventory, a plan request carrying a token, a token the store never
    /// minted, and a host with no `mac`.
    #[tokio::test]
    async fn a_wake_is_planned_for_a_host_with_a_mac_and_refused_before_any_packet_otherwise() {
        let (ops, state) = wake_ops("plan");

        let unknown = ops.wake(&WakeRequest::new("ghost")).await.unwrap_err();
        assert_eq!(unknown.kind, OpsErrorKind::NotFound);
        assert_eq!(unknown.message, "ghost is not in the inventory");
        assert_eq!(unknown.host.as_deref(), Some("ghost"));

        let mut request = WakeRequest::new("edge");
        request.plan_only = true;
        let Gated::Plan(plan) = ops.wake(&request).await.unwrap() else {
            panic!("a plan-only wake sent a packet");
        };
        assert_eq!(plan.action, "wake");
        assert_eq!(plan.summary, "wake host edge");
        assert_eq!(plan.hosts, ["edge"]);

        request.plan_token = Some(plan.token);
        let both = ops.wake(&request).await.unwrap_err();
        assert_eq!(both.kind, OpsErrorKind::Refused);
        assert_eq!(
            both.message,
            "a wake plan request cannot also consume a plan token"
        );

        let mut forged = WakeRequest::new("edge");
        forged.plan_token = Some("not-a-minted-plan-token".to_owned());
        let forged = ops.wake(&forged).await.unwrap_err();
        assert_eq!(forged.kind, OpsErrorKind::Refused, "{forged}");

        let bare = ops.wake(&WakeRequest::new("nas")).await.unwrap_err();
        assert!(bare.message.contains("mac"), "{bare}");
        let _ = fs::remove_dir_all(state);
    }

    /// What the local broadcast reported becomes the wake's answer: the
    /// packet that left, the send that failed on its host, or nothing sent.
    #[test]
    fn a_wake_answer_reports_the_packet_sent_the_failed_send_and_nothing_to_send() {
        let sent = [("edge".to_owned(), None)];
        let Gated::Completed(woken) = super::wake_answer("edge", &sent).unwrap() else {
            panic!("a sent packet is a completed wake");
        };
        assert!(woken.ok);
        assert_eq!(woken.sent.len(), 1);
        assert_eq!(woken.sent[0].host, "edge");
        assert!(woken.sent[0].sent);
        assert_eq!((woken.summary.total, woken.summary.ok), (1, 1));

        let failed = [("edge".to_owned(), Some("network is down".to_owned()))];
        let failed = super::wake_answer("edge", &failed).unwrap_err();
        assert_eq!(failed.kind, OpsErrorKind::Transport);
        assert_eq!(failed.message, "edge: network is down");
        assert_eq!(failed.host.as_deref(), Some("edge"));
        assert!(!failed.retryable);

        let nothing = super::wake_answer("edge", &[]).unwrap_err();
        assert_eq!(nothing.kind, OpsErrorKind::Transport);
        assert_eq!(nothing.message, "edge: nothing to send");
        assert_eq!(nothing.host.as_deref(), Some("edge"));
    }

    /// A submit's plan flag, plan token and run ID come together or not at
    /// all; each mismatch is refused with its own sentence before anything
    /// is prepared.
    #[tokio::test]
    async fn a_native_submit_refuses_plan_fields_that_do_not_belong_together() {
        let (ops, state) = native_plan_ops("submit-fields");

        let mut both = SubmitRequest::text(PLAN_MANIFEST, "");
        both.plan_only = true;
        both.plan_token = Some("token".to_owned());
        let both = ops.submit(&both).await.unwrap_err();
        assert_eq!(both.kind, OpsErrorKind::Refused);
        assert_eq!(
            both.message,
            "a submit plan request cannot also consume a plan token"
        );

        let mut run_only = SubmitRequest::text(PLAN_MANIFEST, "");
        run_only.run_id = Some("0".repeat(64));
        let run_only = ops.submit(&run_only).await.unwrap_err();
        assert_eq!(
            run_only.message,
            "a submit run ID is accepted only while confirming its plan"
        );

        let mut token_only = SubmitRequest::text(PLAN_MANIFEST, "");
        token_only.plan_token = Some("token".to_owned());
        let token_only = ops.submit(&token_only).await.unwrap_err();
        assert_eq!(
            token_only.message,
            "the coordinated run ID from the submit plan is required for confirmation"
        );
        let _ = fs::remove_dir_all(state);
    }

    /// Authorizing a prepared submit checks the confirmation again at the
    /// point of use: a run ID without its token, a token without its run
    /// ID, a run ID that is not one, and a token no plan minted are each
    /// refused before anything is placed.
    #[tokio::test]
    async fn authorizing_a_prepared_submit_refuses_a_confirmation_no_plan_backs() {
        let (ops, state) = native_plan_ops("authorize-submit");
        let request = SubmitRequest::text(PLAN_MANIFEST, "");
        let mut prepared = ops.prepare_submit(&request).await.unwrap();
        let refusal = |result: Result<_, OpsError>| -> OpsError {
            let Err(error) = result else {
                panic!("the confirmation is refused");
            };
            error
        };

        prepared.request.run_id = Some("0".repeat(64));
        let error = refusal(ops.authorize_submit(&prepared).await);
        assert_eq!(
            error.message,
            "a submit run ID is accepted only while confirming its plan"
        );

        prepared.request.run_id = None;
        prepared.request.plan_token = Some("token".to_owned());
        let error = refusal(ops.authorize_submit(&prepared).await);
        assert_eq!(
            error.message,
            "the coordinated run ID from the submit plan is required for confirmation"
        );

        prepared.request.run_id = Some("not-a-run-id".to_owned());
        let error = refusal(ops.authorize_submit(&prepared).await);
        assert_eq!(error.kind, OpsErrorKind::Refused, "{error}");

        prepared.request.run_id = Some("0".repeat(64));
        let error = refusal(ops.authorize_submit(&prepared).await);
        assert_eq!(error.kind, OpsErrorKind::Refused, "{error}");
        assert_eq!(
            error.message,
            "plan token is unknown, already used, or revoked"
        );
        let _ = fs::remove_dir_all(state);
    }

    /// An accepted proposal is appended to the configuration and the grant
    /// is recorded; one that would only be written commented out is refused
    /// and the file is left as it was.
    #[test]
    fn an_accepted_host_proposal_is_appended_and_recorded_and_a_commented_one_refused() {
        let path = scratch_config("append-proposed");
        let (mut ops, state) = native_plan_ops("append-proposed");
        let audit = AuditLog::at(state.join("audit.jsonl"));
        ops.audit = Some(audit.clone());
        let ssh = path.with_file_name("ssh-config");
        fs::write(&ssh, "Host pi\n  HostName 192.0.2.50\n").unwrap();
        let proposal = super::proposal_for(SshConfigFile::load_lenient(&ssh).ok(), "pi").unwrap();

        let message = ops.append_proposed_host(&path, "pi", &proposal).unwrap();

        assert_eq!(
            message,
            format!(
                "pi added to {} — restart the cockpit to load it",
                path.display()
            )
        );
        let written = fs::read_to_string(&path).unwrap();
        assert!(written.contains("[hosts.\"pi\"]"), "{written}");
        let entries = audit.read(16, &|_| true).unwrap();
        assert_eq!(entries.len(), 1, "{entries:?}");
        assert_eq!(entries[0].action, "config add-host");
        assert_eq!(entries[0].hosts, ["pi"]);
        assert_eq!(
            entries[0].argv,
            ["pi".to_owned(), path.display().to_string()]
        );

        let commented = Proposal {
            rendered: "# [hosts.\"odd\"]\n".to_owned(),
            accepted: 0,
            skipped: 1,
        };
        let error = ops
            .append_proposed_host(&path, "odd", &commented)
            .unwrap_err();
        assert_eq!(error.kind, OpsErrorKind::Refused);
        assert_eq!(
            error.message,
            "odd is not something to add unreviewed; edit the file by hand"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), written);
        assert_eq!(audit.read(16, &|_| true).unwrap().len(), 1);
        let _ = fs::remove_dir_all(state);
    }

    /// Adding a host needs a configuration file to write to and an alias
    /// the account's SSH configuration names. The alias here is one no SSH
    /// configuration names, so the refusal holds whichever account's file
    /// is read, and nothing is written or offered.
    #[tokio::test]
    async fn adding_a_host_needs_a_configuration_file_and_an_alias_ssh_knows() {
        let (mut ops, state) = native_plan_ops("write-host");
        let alias = "spacedeck-fixture-alias-no-ssh-config-names";

        let unwritable = ops.write_host(alias).await.unwrap_err();
        assert_eq!(unwritable.kind, OpsErrorKind::NotFound);
        assert_eq!(unwritable.message, "no configuration file to write to");

        let path = scratch_config("write-host");
        ops.config_path = Some(path.clone());
        let unknown = ops.write_host(alias).await.unwrap_err();
        assert!(unknown.message.contains("~/.ssh/config"), "{unknown}");
        assert!(!path.exists(), "a refused host must not create the file");
        assert!(!ops.candidate_hosts().contains(&alias.to_owned()));
        let _ = fs::remove_dir_all(state);
    }

    /// A manifest with only legacy state cannot be placed again: the
    /// refusal says the record is inspection-only.
    #[test]
    fn a_resume_from_legacy_state_is_refused_as_inspection_only() {
        let error = super::resume_error(&ResumeError::LegacyPlacementRefused {
            name: "matrix".to_owned(),
        });

        assert_eq!(error.kind, OpsErrorKind::Refused);
        assert_eq!(
            error.message,
            "manifest \"matrix\" has no coordinated run record; legacy state is \
             inspection-only and cannot authorize placement"
        );
    }

    /// A resume that could not read a host names it, keeps the transport's
    /// retry verdict and says nothing was started twice; any other failure
    /// keeps the sentence the core already wrote for it.
    #[test]
    fn a_resume_with_an_unread_host_names_it_and_other_failures_keep_their_sentence() {
        let unread = ResumeError::Unreachable {
            name: "matrix".to_owned(),
            hosts: vec!["edge".to_owned()],
            source: JobClientError::Transport(TransportError::Unreachable {
                host: "edge".to_owned(),
                message: "connection refused".to_owned(),
            }),
            retryable: Some(true),
        };
        let error = super::resume_error(&unread);
        assert_eq!(error.kind, OpsErrorKind::Transport, "{error}");
        assert!(error.retryable, "{error}");
        assert_eq!(error.host.as_deref(), Some("edge"), "{error}");
        assert!(
            error
                .message
                .starts_with("resume \"matrix\" refused: 1 host(s) could not be read (edge)"),
            "{error}"
        );
        assert!(
            error.message.contains("nothing was started twice"),
            "{error}"
        );
        assert!(
            error
                .message
                .contains("`spacedeck resume matrix --on <set>`"),
            "{error}"
        );

        let missing = ResumeError::NotStored {
            name: "matrix".to_owned(),
        };
        let error = super::resume_error(&missing);
        assert_eq!(error.message, "no stored manifest \"matrix\" on any host");
        assert_eq!(error.host, None);
    }
}
