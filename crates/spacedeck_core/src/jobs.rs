//! The client half of the job engine: one type that turns the generated
//! scripts into typed operations against real hosts.
//!
//! Everything a face needs — the CLI, the MCP server, the TUI — goes through
//! [`JobClient`]. It owns three things the callers should not have to repeat:
//! the capability probe and the per-host facts derived from it, the ordering
//! rules that make a launch safe, and the parsing of every script's output.
//!
//! # What is cached, and why that is safe
//!
//! A host's capabilities are probed once per client process and kept. They
//! describe the machine (`setsid`, `base64`, `/proc`, `$HOME`, the machine id),
//! not its load, so a stale answer would mean the host was reinstalled
//! mid-session. The boot id *is* volatile, and is therefore taken from each
//! poll's own response rather than from the cache — reconciliation depends on
//! it being current, and a cached boot id would make a reboot invisible.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::capability::{self, Capabilities, JobSupport};
use crate::inventory::Host;
use crate::job::{JobId, JobMeta, JobStatus, LogSlice, PollReport, StateRoot};
use crate::launch::{
    self, cancel_script, claim_slots_script, launch, log_script, occupancy_script, poll_script,
    LaunchSpec, PollScope,
};
use crate::manifest::RenderedCommand;
use crate::render::{Script, WireCommand};
use crate::transport::{Transport, TransportError};

/// The per-host facts a job operation needs, derived once from the probe.
#[derive(Debug, Clone)]
pub struct HostContext {
    /// What the host can do.
    pub capabilities: Capabilities,
    /// Where its job state lives.
    pub state_root: StateRoot,
    /// The wire encoding it understands.
    pub wire: WireCommand,
}

/// Errors from a client-side job operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum JobClientError {
    /// The host could not be reached, or the command failed to run.
    #[error(transparent)]
    Transport(#[from] TransportError),
    /// The scripts could not be rendered.
    #[error(transparent)]
    Launch(#[from] launch::LaunchError),
    /// A response could not be parsed.
    #[error(transparent)]
    Job(#[from] crate::job::JobError),
    /// The session layer refused, or could not read what came back.
    #[error(transparent)]
    Session(#[from] crate::session::SessionError),
    /// The host carries jobs with a weaker guarantee, and the caller did not
    /// opt in.
    ///
    /// `setsid` without `--wait`: the supervisor cannot be told when the
    /// payload has started, so it waits on the payload's own readiness signal
    /// instead. `--allow-degraded` accepts that trade knowingly.
    #[error("host {host} runs detached jobs with a weaker guarantee ({reason}); pass --allow-degraded to accept it")]
    JobsDegraded {
        /// Inventory name of the host.
        host: String,
        /// The probe finding that decided it.
        reason: String,
    },
    /// The host has no stable machine id, so its state root cannot be scoped
    /// to it.
    ///
    /// Keys the job state root on the machine id precisely because the
    /// reference inventory contains hosts with a shared `$HOME`: without it,
    /// five machines collapse into one slot tree and every remote job is
    /// declared `lost`. Falling back to a constant — which is what
    /// `unwrap_or("unknown")` did — recreates that collision for exactly the
    /// hosts that cannot supply an id, silently, under a name that reads like
    /// a placeholder rather than like a shared root.
    ///
    /// The probe tries `/etc/machine-id`, then D-Bus's copy, then `uname -n`,
    /// so reaching this means all three failed. Read-only verbs are
    /// unaffected: this refusal is only for the ones that keep state.
    #[error(
        "host {host} reports no stable machine id (/etc/machine-id, the D-Bus copy and \
         `uname -n` all came back empty), so its job state root cannot be scoped to it. \
         Two hosts sharing a $HOME would then share one slot tree. Run, ping, status \
         and sync still work here"
    )]
    NoMachineId {
        /// Inventory name of the host.
        host: String,
    },
    /// The host cannot carry detached jobs at all.
    ///
    /// Not something to try harder at, and not something a flag opens: without
    /// a second session the supervisor shares the payload's process group, so
    /// an escalated cancel destroys the status writer and the job is pinned
    /// `running` forever. Opting in would be opting into a confirmed defect,
    /// which is why `--allow-degraded` does not reach this case — it said it
    /// did for a while, and following that advice produced the identical
    /// refusal a second time.
    #[error("host {host} cannot run detached jobs ({reason}). --allow-degraded does not cover this: without a second session a cancel would destroy the job's own status writer. Run, ping, status and sync still work here")]
    JobsUnsupported {
        /// Inventory name of the host.
        host: String,
        /// The probe finding that decided it.
        reason: String,
    },
    /// The host already carries as many zero-slot jobs as the caps allow.
    ///
    /// A zero-slot job takes no lease, so the mutex that stops slots being
    /// double-booked never sees it — the CLI spec says as much, that `slots_per_job = 0`
    /// is otherwise unbounded. `limits.max_tenants` was the answer to that and
    /// was read by nothing, so the answer did not apply.
    #[error("host {host} already runs {running} zero-slot job(s), which is limits.max_tenants = {cap}; those take no capacity lease, so this is the only thing counting them")]
    TooManyTenants {
        /// Inventory name of the host.
        host: String,
        /// How many are already there.
        running: usize,
        /// The configured cap.
        cap: usize,
    },
    /// The host had no free slot for this job.
    #[error("host {host} has no free slot for a job needing {wanted}")]
    NoCapacity {
        /// Inventory name of the host.
        host: String,
        /// Slots the job asked for.
        wanted: u32,
    },
    /// A remote command exited non-zero.
    #[error("{operation} on {host} failed with exit {exit}: {stderr}")]
    RemoteFailed {
        /// What was being attempted.
        operation: String,
        /// Inventory name of the host.
        host: String,
        /// The remote exit code.
        exit: i32,
        /// Whatever the remote command said.
        stderr: String,
    },
    /// A job's metadata could not be read back.
    #[error("cannot read job {id} on {host}: {message}")]
    NoSuchJob {
        /// The job asked about.
        id: String,
        /// Inventory name of the host.
        host: String,
        /// What went wrong.
        message: String,
    },
    /// A job was written by a client speaking a different contract version.
    ///
    /// Refused rather than interpreted: `JobMeta` carries a `schema` field for
    /// exactly this, and reading a newer layout with an older reader is how a
    /// field that changed meaning becomes a wrong answer instead of an error.
    #[error(
        "job {id} on {host} was written under contract {found}, and this client speaks          {expected}; upgrade the client that reads it, or leave the job to the one that          launched it"
    )]
    SchemaMismatch {
        /// The job asked about.
        id: String,
        /// Inventory name of the host.
        host: String,
        /// What the record says.
        found: String,
        /// What this client speaks.
        expected: &'static str,
    },
    /// The job's `meta.json` is there and is not readable as one.
    ///
    /// Distinct from [`JobClientError::NoSuchJob`], which is what a *missing*
    /// record is, and the distinction is the point: a partial read used to
    /// surface as "no such job", so a live job became invisible and the error
    /// told the operator something false about their fleet. The record is
    /// written through `.tmp` plus `mv` so this should not happen from a
    /// concurrent read at all — which is why, if it does, saying what was
    /// actually found matters more than guessing.
    #[error(
        "job {id} on {host} has a meta.json that could not be read as one ({message}); the \
         job may well be running — check `spacedeck jobs --on {host}` before assuming it is gone"
    )]
    CorruptMetadata {
        /// The job asked about.
        id: String,
        /// Inventory name of the host.
        host: String,
        /// What the parser said.
        message: String,
    },
}

/// The knobs a gang launch shares across every rank.
///
/// A struct rather than three more parameters: `launch_gang` already takes the
/// plan, the admission and the gang id, and a call site with eight positional
/// arguments is one where two of them get swapped eventually.
#[derive(Debug, Clone, Default)]
pub struct GangLaunchOptions {
    /// Log cap for every rank.
    pub log_cap_bytes: u64,
    /// Whether to place onto hosts probed `degraded`.
    pub allow_degraded: bool,
    /// Variable names lifted from this client's environment into every rank's.
    pub env_passthrough: Vec<String>,
    /// Cap on zero-slot jobs per host. Gangs routinely have a zero-slot rank.
    pub max_tenants: Option<usize>,
}

/// Everything one `submit` needs to know about one job.
#[derive(Debug, Clone)]
pub struct SubmitRequest {
    /// The command, with every template already resolved.
    pub command: RenderedCommand,
    /// Working directory on the target.
    pub cwd: Option<String>,
    /// Environment. Values travel on stdin.
    pub env: std::collections::BTreeMap<String, String>,
    /// Human label.
    pub tag: Option<String>,
    /// The manifest this job came from, if any.
    pub manifest_id: Option<String>,
    /// The gang this job is a rank of, if any.
    ///
    /// `JobMeta` has carried this field and `rank` since that change and `submit` set
    /// both to `None` unconditionally, so every rank of every gang recorded
    /// itself as belonging to no gang. They are `skip_serializing_if` fields,
    /// so the effect was not a wrong value but an absent one: a gang rank was
    /// indistinguishable from an ordinary job except by reading its axes.
    pub gang_id: Option<String>,
    /// This job's rank within its gang, if any.
    pub rank: Option<u32>,
    /// The axis values that produced it.
    pub axes: std::collections::BTreeMap<String, String>,
    /// Slots to claim before launching. Zero is a coordinator-style tenant.
    pub slots: u32,
    /// Log cap in bytes.
    pub log_cap_bytes: u64,
    /// Whether to proceed on a host probed `degraded`.
    pub allow_degraded: bool,
    /// Cap on zero-slot jobs per host, when the caller has one to apply.
    ///
    /// Only consulted for a zero-slot request: a job that claims a slot is
    /// already bounded by the lease. `None` applies no cap, which is what a
    /// caller with no configuration in hand should pass rather than guessing a
    /// number.
    pub max_tenants: Option<usize>,
    /// The id to launch under, when the caller already needed to know it.
    ///
    /// `{job_id}` is a template built-in, and a template is resolved *before*
    /// this request exists — so a caller that renders one has to mint the id
    /// first and say so here, or the rendered command will name a job that is
    /// not the job. `None` mints a fresh id, which is right for every caller
    /// whose command does not reference it.
    pub id: Option<JobId>,
}

impl Default for SubmitRequest {
    fn default() -> Self {
        Self {
            command: RenderedCommand::Argv(Vec::new()),
            cwd: None,
            env: std::collections::BTreeMap::new(),
            tag: None,
            manifest_id: None,
            gang_id: None,
            rank: None,
            axes: std::collections::BTreeMap::new(),
            slots: 1,
            log_cap_bytes: launch::DEFAULT_LOG_CAP_BYTES,
            allow_degraded: false,
            max_tenants: None,
            id: None,
        }
    }
}

/// What a cancel achieved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    /// The group ended within the grace period, after `SIGTERM`.
    Terminated,
    /// The group needed `SIGKILL`.
    Killed,
    /// The group survived `SIGKILL`; the slot is deliberately still held.
    Unkillable,
    /// The job was already over.
    AlreadyGone,
    /// The recorded boot id no longer matches, so nothing was signalled.
    ///
    /// The job is `lost`. Signalling anyway would have sent `SIGKILL` to
    /// whatever inherited that recycled process-group id.
    StaleBoot,
    /// The job never recorded a process group.
    NoProcessGroup,
    /// There is no such job directory on this host.
    NoSuchJob,
}

impl CancelOutcome {
    fn parse(stdout: &str) -> Self {
        for line in stdout.lines() {
            if let Some(value) = line.trim().strip_prefix("result=") {
                return match value {
                    "terminated" => Self::Terminated,
                    "killed" => Self::Killed,
                    "unkillable" => Self::Unkillable,
                    "already_gone" => Self::AlreadyGone,
                    "stale_boot" => Self::StaleBoot,
                    "no_pgid" => Self::NoProcessGroup,
                    _ => Self::NoSuchJob,
                };
            }
        }
        Self::NoSuchJob
    }
}

/// One host's slot occupancy, read from the host itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Occupancy {
    /// Slot indices currently leased.
    pub held: Vec<u32>,
    /// The capacity the inventory believes this host has.
    ///
    /// Client-side belief on purpose, and stated as such: the `mkdir` mutex
    /// enforces exclusivity *per index*, so a client with a stale inventory
    /// claiming slot 3 on a one-GPU host is permitted. `config check` is what
    /// keeps inventories honest; the lease is not.
    pub capacity: u32,
}

impl Occupancy {
    /// Slots free for a new job.
    #[must_use]
    pub fn free(&self) -> u32 {
        self.capacity
            .saturating_sub(u32::try_from(self.held.len()).unwrap_or(u32::MAX))
    }
}

/// Where rank 0's mpirun hostfile lives on the target.
///
/// Under the job rather than at the top of the state root, so two gangs
/// launched at once cannot overwrite each other's, and so the file is pruned
/// with the job that owns it.
fn hostfile_path(state_root: &str, rank_zero: &JobId) -> String {
    format!("{state_root}/jobs/{rank_zero}/hostfile")
}

/// A client-side handle to the fleet's job engine.
pub struct JobClient<'a> {
    transport: &'a dyn Transport,
    contexts: ContextCache,
}

/// A per-host capability cache that outlives any one [`JobClient`].
///
/// A `JobClient` borrows its transport, so a long-lived process cannot simply
/// keep one: `serve` builds a client per request, and for a long time that
/// meant re-probing every host on every call — the capability cache and the
/// telemetry TTL never helped the one face built to have many viewers. The
/// cache is therefore its own value, shared by clone, and a client made with
/// [`JobClient::with_contexts`] inherits what earlier ones learned.
pub type ContextCache = Arc<Mutex<HashMap<String, Arc<HostContext>>>>;

impl<'a> JobClient<'a> {
    /// Creates a client over a transport, with a cache of its own.
    #[must_use]
    pub fn new(transport: &'a dyn Transport) -> Self {
        Self {
            transport,
            contexts: ContextCache::default(),
        }
    }

    /// Creates a client sharing an existing capability cache.
    ///
    /// For a process that answers many requests over one transport. The cache
    /// is keyed by inventory name and invalidated when a host's `boot_id`
    /// changes, so a rebooted machine is re-probed rather than remembered
    /// wrongly.
    #[must_use]
    pub fn with_contexts(transport: &'a dyn Transport, contexts: ContextCache) -> Self {
        Self {
            transport,
            contexts,
        }
    }

    /// This client's capability cache, to hand to the next client.
    #[must_use]
    pub fn contexts(&self) -> ContextCache {
        Arc::clone(&self.contexts)
    }

    /// Forgets what was probed about `host`.
    ///
    /// Called when a host's `boot_id` no longer matches what the cached
    /// context was probed against: everything in it — the state root, the
    /// wire encoding, what the host can do — was true of a machine that has
    /// since restarted.
    pub async fn forget(&self, host: &str) {
        self.contexts.lock().await.remove(host);
    }

    /// The transport this client reaches hosts through, for a sampler that
    /// rides the same connections.
    #[must_use]
    pub fn transport(&self) -> &'a dyn Transport {
        self.transport
    }

    /// The per-host context, probing on first use.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] when the host cannot be reached.
    pub async fn context(&self, host: &Host) -> Result<Arc<HostContext>, JobClientError> {
        if let Some(cached) = self.contexts.lock().await.get(&host.name) {
            return Ok(Arc::clone(cached));
        }
        let capabilities = capability::probe(self.transport, host).await?;
        // Refused rather than pooled under a constant: see `NoMachineId`.
        let machine_id = capabilities
            .machine_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| JobClientError::NoMachineId {
                host: host.name.clone(),
            })?;
        let state_root = match &host.state_root {
            Some(base) => StateRoot::under(base, machine_id),
            None => StateRoot::new(&capabilities.home, machine_id),
        };
        let context = Arc::new(HostContext {
            wire: capabilities.wire_command(),
            capabilities,
            state_root,
        });
        self.contexts
            .lock()
            .await
            .insert(host.name.clone(), Arc::clone(&context));
        Ok(context)
    }

    /// Runs one already-rendered script on a host and returns its stdout.
    async fn exec(
        &self,
        host: &Host,
        context: &HostContext,
        operation: &str,
        script: &str,
        stdin: Option<&[u8]>,
    ) -> Result<String, JobClientError> {
        let outcome = self
            .transport
            .exec(host, &context.wire.render(script), stdin)
            .await?;
        match outcome.exit {
            Some(0) => Ok(outcome.stdout),
            // No exit status means the channel ended without one — the peer
            // dropped, or the command was signalled. Whatever arrived is a
            // *prefix*, and every parser below this point reads a prefix as a
            // complete answer: a truncated poll is a job that has vanished from
            // the listing, a truncated cancel is `no_such_job`. `exec.rs` has
            // always called this a failure for `run`; the job path treated it
            // as success, which is the same evidence read two ways.
            None => Err(JobClientError::RemoteFailed {
                operation: operation.to_owned(),
                host: host.name.clone(),
                exit: -1,
                stderr: "the remote command ended without an exit status, so its \
                         output may be incomplete"
                    .to_owned(),
            }),
            Some(exit) => Err(JobClientError::RemoteFailed {
                operation: operation.to_owned(),
                host: host.name.clone(),
                exit,
                stderr: outcome.stderr.trim().to_owned(),
            }),
        }
    }

    /// Claims slots, launches the job, and returns its id.
    ///
    /// The ordering is the contract: slots are claimed *before* the launch, and
    /// the job's `meta.json` records which ones, so the supervisor can release
    /// exactly those and a reclaimer can tell whose lease it is looking at. A
    /// launch that fails after the claim gives the slots straight back rather
    /// than leaking them.
    ///
    /// # Errors
    ///
    /// [`JobClientError::JobsDegraded`] for a host that needs `--allow-degraded`,
    /// [`JobClientError::JobsUnsupported`] for one that cannot carry jobs at all,
    /// [`JobClientError::NoCapacity`] when the slots could not be claimed, and
    /// [`JobClientError::Transport`] for anything the network did.
    pub async fn submit(
        &self,
        host: &Host,
        request: &SubmitRequest,
    ) -> Result<JobId, JobClientError> {
        let context = self.context(host).await?;
        match context.capabilities.job_support() {
            JobSupport::Supported => {}
            JobSupport::Degraded if request.allow_degraded => {}
            JobSupport::Degraded => {
                return Err(JobClientError::JobsDegraded {
                    host: host.name.clone(),
                    reason: "setsid cannot wait, so an exit code is recovered indirectly"
                        .to_owned(),
                })
            }
            JobSupport::Unsupported => {
                return Err(JobClientError::JobsUnsupported {
                    host: host.name.clone(),
                    reason: context
                        .capabilities
                        .warnings()
                        .first()
                        .cloned()
                        .unwrap_or_else(|| "no setsid".to_owned()),
                })
            }
        }

        let id = request.id.clone().unwrap_or_else(JobId::mint);
        self.refuse_if_host_is_full_of_tenants(host, request)
            .await?;
        let slots = if request.slots == 0 {
            Vec::new()
        } else {
            let out = self
                .exec(
                    host,
                    &context,
                    "slot claim",
                    &claim_slots_script(&context.state_root, &id, request.slots, host.slots),
                    None,
                )
                .await?;
            launch::parse_claim(&out).ok_or_else(|| JobClientError::NoCapacity {
                host: host.name.clone(),
                wanted: request.slots,
            })?
        };

        let mut spec = LaunchSpec::new(
            context.state_root.clone(),
            id.clone(),
            request.command.clone(),
            JobMeta {
                schema: crate::contract::SCHEMA.to_owned(),
                job_id: id.clone(),
                manifest_id: request.manifest_id.clone(),
                gang_id: request.gang_id.clone(),
                rank: request.rank,
                tag: request.tag.clone(),
                host: host.name.clone(),
                owner: std::env::var("USER").unwrap_or_default(),
                submitted_at: now_rfc3339(),
                slots: slots.clone(),
                log_cap_bytes: request.log_cap_bytes,
                axes: request.axes.clone(),
            },
        );
        spec.cwd.clone_from(&request.cwd);
        spec.env.clone_from(&request.env);
        spec.log_cap_bytes = request.log_cap_bytes;
        spec.setsid_wait = context.capabilities.setsid_wait;
        spec.path.clone_from(&host.path);
        if let Some(flag) = &context.capabilities.base64_decode_flag {
            spec.base64_decode_flag.clone_from(flag);
        }

        let rendered = launch(&spec)?;
        match self
            .exec(
                host,
                &context,
                "launch",
                &rendered.script,
                Some(&rendered.stdin),
            )
            .await
        {
            Ok(_) => Ok(id),
            Err(error) => {
                // Give the leases back. The supervisor is the usual releaser,
                // but it never started, so nothing else would ever free these.
                if !slots.is_empty() {
                    let give_back = release_script(&slots, &id);
                    let _ = self
                        .exec(host, &context, "slot release", &give_back, None)
                        .await;
                }
                Err(error)
            }
        }
    }

    /// Lists the multiplexer sessions on one host.
    ///
    /// Sessions are not jobs and this method changes nothing: it is here rather
    /// than in a client of its own because the probe cache, the wire encoding
    /// and the connection pool are all already here, and a second client would
    /// mean a second probe of every host to learn the same three facts.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] for anything the network did.
    pub async fn sessions(
        &self,
        host: &Host,
    ) -> Result<Vec<crate::session::Session>, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "sessions",
                &crate::session::list_script(),
                None,
            )
            .await?;
        // The fallback clock is this machine's, and it is used only when the
        // target could not report its own — which is why it is passed in
        // rather than reached for inside the parser.
        Ok(crate::session::parse_list(&out, now_unix()))
    }

    /// Reads a session's visible pane without attaching to it.
    ///
    /// Read-only in both backends. An agent calling this cannot move the focus
    /// of whoever is sitting at that machine, which is the property that makes
    /// it safe to expose over MCP without a plan-then-confirm rail.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Session`] for a name no multiplexer could have made or
    /// a response that is not a pane, [`JobClientError::Transport`] otherwise.
    pub async fn peek(
        &self,
        host: &Host,
        backend: crate::session::Backend,
        name: &str,
        lines: u32,
    ) -> Result<Vec<u8>, JobClientError> {
        crate::session::check_name(name)?;
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "peek",
                &crate::session::peek_script(backend, name, lines),
                None,
            )
            .await?;
        Ok(crate::session::parse_peek(&out, &host.name)?)
    }

    /// Refuses a zero-slot job on a host that already carries its share.
    ///
    /// A zero-slot job takes no lease, so the `mkdir` mutex that stops capacity
    /// being double-booked never sees it, and `limits.max_tenants` is the only
    /// thing that can count them. Checked before anything is claimed or
    /// written, and only for the case it applies to: a job that takes a slot is
    /// already bounded by the lease it takes.
    ///
    /// # Errors
    ///
    /// [`JobClientError::TooManyTenants`], or whatever the poll did.
    async fn refuse_if_host_is_full_of_tenants(
        &self,
        host: &Host,
        request: &SubmitRequest,
    ) -> Result<(), JobClientError> {
        if request.slots != 0 {
            return Ok(());
        }
        let Some(cap) = request.max_tenants else {
            return Ok(());
        };
        let report = self.poll(host, &[]).await?;
        let running = report
            .jobs
            .iter()
            .filter(|j| j.tenant && !j.reconcile(&report.boot_id).is_terminal())
            .count();
        if running >= cap {
            return Err(JobClientError::TooManyTenants {
                host: host.name.clone(),
                running,
                cap,
            });
        }
        Ok(())
    }

    /// Polls one host: every job in its active index, plus any named extras.
    ///
    /// One round trip per host, not per job — a host with fifty jobs costs the
    /// same as a host with one.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`], or a parse failure if the script and this
    /// client disagree.
    pub async fn poll(&self, host: &Host, extra: &[JobId]) -> Result<PollReport, JobClientError> {
        self.poll_scoped(host, extra, PollScope::Active).await
    }

    /// Polls one host, choosing whether finished jobs are included.
    ///
    /// # Errors
    ///
    /// As [`Self::poll`].
    pub async fn poll_scoped(
        &self,
        host: &Host,
        extra: &[JobId],
        scope: PollScope,
    ) -> Result<PollReport, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "poll",
                &poll_script(&context.state_root, extra, scope),
                None,
            )
            .await?;
        let report = PollReport::parse(&out)?;
        // A poll is the one call that returns the target's current boot id, so
        // it is where a cache shared across requests learns that the machine it
        // remembers has restarted. Everything in the context — the state root,
        // the wire encoding, what the host can do — was probed on the machine
        // before the reboot, and a `serve` that keeps one cache for its whole
        // life would otherwise hold that answer forever.
        if !report.boot_id.is_empty()
            && context
                .capabilities
                .boot_id
                .as_deref()
                .is_some_and(|known| known != report.boot_id)
        {
            self.forget(&host.name).await;
        }
        Ok(report)
    }

    /// Cancels one job.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn cancel(
        &self,
        host: &Host,
        id: &JobId,
        grace_secs: u32,
    ) -> Result<CancelOutcome, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "cancel",
                &cancel_script(&context.state_root, id, grace_secs),
                None,
            )
            .await?;
        Ok(CancelOutcome::parse(&out))
    }

    /// Reads one job's `meta.json`.
    ///
    /// # Errors
    ///
    /// [`JobClientError::NoSuchJob`] when there is no record to read,
    /// [`JobClientError::CorruptMetadata`] when there is one and it is not
    /// readable as a record, and [`JobClientError::SchemaMismatch`] when it
    /// names a contract this client does not speak.
    pub async fn meta(&self, host: &Host, id: &JobId) -> Result<JobMeta, JobClientError> {
        let context = self.context(host).await?;
        let script = Script::new([
            "cat",
            "--",
            &format!("{}/meta.json", context.state_root.job_dir(id)),
        ]);
        let out = self
            .transport
            .exec(
                host,
                &context
                    .wire
                    .render_script(&script)
                    .map_err(|e| JobClientError::Launch(launch::LaunchError::from(e)))?,
                None,
            )
            .await?;
        // Absent and unreadable are different facts and used to be the same
        // error. `cat` of a file that is not there writes nothing, so an empty
        // answer is "no such job"; anything else is a record that exists and
        // did not parse, and calling that "no such job" tells an operator their
        // running job is gone.
        let meta: JobMeta = serde_json::from_str(&out.stdout).map_err(|e| {
            if out.stdout.trim().is_empty() {
                JobClientError::NoSuchJob {
                    id: id.to_string(),
                    host: host.name.clone(),
                    message: e.to_string(),
                }
            } else {
                JobClientError::CorruptMetadata {
                    id: id.to_string(),
                    host: host.name.clone(),
                    message: e.to_string(),
                }
            }
        })?;
        // The field exists "so an older client can refuse a newer layout"
        // (`JobMeta::schema`), and until now nothing read it — a promise of
        // forward compatibility that would have been discovered as a
        // misinterpretation instead of a refusal. Compared rather than parsed:
        // the contract is one string, and a client that does not recognise it
        // has nothing to fall back on.
        if meta.schema != crate::contract::SCHEMA {
            return Err(JobClientError::SchemaMismatch {
                id: id.to_string(),
                host: host.name.clone(),
                found: meta.schema,
                expected: crate::contract::SCHEMA,
            });
        }
        Ok(meta)
    }

    /// Reads one job's recorded status directly, without the index.
    ///
    /// Used by `job <id>`, which must work for a finished job that has already
    /// left the active index.
    ///
    /// # Errors
    ///
    /// [`JobClientError::NoSuchJob`] when the status cannot be read.
    pub async fn status(&self, host: &Host, id: &JobId) -> Result<JobStatus, JobClientError> {
        let report = self.poll(host, std::slice::from_ref(id)).await?;
        report
            .jobs
            .iter()
            .find(|j| &j.id == id)
            .map(|j| j.reconcile(&report.boot_id))
            .ok_or_else(|| JobClientError::NoSuchJob {
                id: id.to_string(),
                host: host.name.clone(),
                message: "no job directory on this host".to_owned(),
            })
    }

    /// Removes finished job directories older than `days`, and says how many.
    ///
    /// The architecture's "garbage-collected on next contact", which nothing was doing. Best
    /// effort by nature: a host that cannot be reached simply keeps its
    /// directories until it can be.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn prune(&self, host: &Host, days: u32) -> Result<usize, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "prune",
                &launch::prune_script(&context.state_root, days),
                None,
            )
            .await?;
        Ok(launch::parse_prune(&out))
    }

    /// How many process groups are using this host's GPUs and are not ours.
    ///
    /// What `strict_gpu = true` consults. settled on soft-by-default with
    /// a per-host opt-in, and the opt-in did nothing: the key was parsed and
    /// never read, so a host that asked to be protected from a colleague's work
    /// was scheduled onto exactly as before.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn foreign_gpu_groups(&self, host: &Host) -> Result<usize, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "foreign gpu",
                &launch::foreign_gpu_script(&context.state_root),
                None,
            )
            .await?;
        Ok(launch::parse_foreign_gpu(&out))
    }

    /// Reads what the supervisor recorded when a job ended.
    ///
    /// The result line above all: the architecture says it is surfaced in `job --json` and in
    /// the MCP `job_status` return, and it was surfaced in neither — the
    /// supervisor wrote the file and no client opened it, so the ecosystem
    /// convention this exists for (an objective value on the last stdout line)
    /// captured a value and threw it away.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn outcome(
        &self,
        host: &Host,
        id: &JobId,
    ) -> Result<launch::JobOutcomeRecord, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "outcome",
                &launch::outcome_script(&context.state_root, id),
                None,
            )
            .await?;
        Ok(launch::parse_outcome(&out))
    }

    /// Reads a slice of one job's log.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`], or a decode failure.
    pub async fn log(
        &self,
        host: &Host,
        id: &JobId,
        stderr: bool,
        offset: u64,
        max_bytes: u64,
    ) -> Result<LogSlice, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "log read",
                &log_script(&context.state_root, id, stderr, offset, max_bytes),
                None,
            )
            .await?;
        Ok(LogSlice::parse(&out, offset)?)
    }

    /// Claims an idempotency token on one host.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn claim_token(
        &self,
        host: &Host,
        digest: &str,
        owner: &str,
    ) -> Result<crate::token::TokenClaim, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "token claim",
                &launch::claim_token_script(&context.state_root, digest, owner),
                None,
            )
            .await?;
        Ok(launch::parse_token_claim(&out))
    }

    /// Reads a token's record on one host without claiming it.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn lookup_token(
        &self,
        host: &Host,
        digest: &str,
    ) -> Result<crate::token::TokenClaim, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "token lookup",
                &launch::token_lookup_script(&context.state_root, digest),
                None,
            )
            .await?;
        Ok(launch::parse_token_claim(&out))
    }

    /// Claims a token on its home host, sweeping the fleet if that host is
    /// unreachable.
    ///
    /// Returns `Won` only when nothing anywhere holds the token. An unreachable
    /// home host is deliberately *not* treated as "no token": that assumption
    /// is precisely how the duplicate this mechanism prevents gets launched.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] when the home host is unreachable *and*
    /// some other host reports the token held — the caller must not proceed.
    pub async fn claim_token_fleetwide(
        &self,
        hosts: &[Host],
        token: &str,
        owner: &str,
    ) -> Result<crate::token::TokenClaim, JobClientError> {
        use crate::token::{self, TokenClaim};

        let digest = token::digest(token);
        let Some(home) = token::home(token, hosts) else {
            return Ok(TokenClaim::Won);
        };

        match self.claim_token(home, &digest, owner).await {
            Ok(TokenClaim::Pending) => {
                // The winner is mid-claim. Bounded backoff, because the gap
                // between the two `mkdir`s is one round trip at most.
                for _ in 0..5 {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    match self.lookup_token(home, &digest).await {
                        Ok(TokenClaim::Pending) => {}
                        other => return other,
                    }
                }
                Ok(TokenClaim::Pending)
            }
            Ok(claim) => Ok(claim),
            Err(home_error) => {
                // The home host is unreachable. Sweep the rest before deciding:
                // a token claimed earlier, when the fleet looked different, may
                // live elsewhere, and assuming absence launches the duplicate.
                for host in hosts {
                    if host.name == home.name {
                        continue;
                    }
                    if let Ok(TokenClaim::Lost { owner }) = self.lookup_token(host, &digest).await {
                        return Ok(TokenClaim::Lost { owner });
                    }
                }
                Err(home_error)
            }
        }
    }

    /// Stores a manifest's text on the host that owns its record.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn store_manifest(
        &self,
        host: &Host,
        manifest_id: &str,
        toml: &str,
    ) -> Result<(), JobClientError> {
        let context = self.context(host).await?;
        let decode_flag = context
            .capabilities
            .base64_decode_flag
            .as_deref()
            .unwrap_or("-d");
        let out = self
            .exec(
                host,
                &context,
                "manifest store",
                &launch::store_manifest_script(&context.state_root, manifest_id, toml, decode_flag),
                None,
            )
            .await?;
        // The script exits zero either way, so the answer is in its output. A
        // store that failed and was reported as success is a `resume` that
        // finds nothing later, a long way from the cause.
        if !out.lines().any(|line| line.trim() == "result=stored") {
            return Err(JobClientError::RemoteFailed {
                operation: "manifest store".to_owned(),
                host: host.name.clone(),
                exit: 1,
                stderr: "the target could not decode the manifest".to_owned(),
            });
        }
        Ok(())
    }

    /// Reads a stored manifest back, if this host has one.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn read_manifest(
        &self,
        host: &Host,
        manifest_id: &str,
    ) -> Result<Option<String>, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "manifest read",
                &launch::read_manifest_script(&context.state_root, manifest_id),
                None,
            )
            .await?;
        Ok(launch::parse_stored_manifest(&out))
    }

    /// Finds a stored manifest anywhere on the fleet.
    ///
    /// Tries the hash-derived home first, then sweeps. The sweep is not
    /// belt-and-braces: a manifest stored when the inventory had a different
    /// host list hashes to a different home, and refusing to look would turn
    /// "resume this" into "no such manifest" for the oldest sweeps.
    ///
    /// # Errors
    ///
    /// Never — an unreachable host is simply not where the manifest was found.
    pub async fn find_manifest(
        &self,
        hosts: &[Host],
        manifest_id: &str,
    ) -> Result<Option<(String, String)>, JobClientError> {
        let home = crate::token::home(manifest_id, hosts);
        if let Some(home) = home {
            if let Ok(Some(text)) = self.read_manifest(home, manifest_id).await {
                return Ok(Some((home.name.clone(), text)));
            }
        }
        for host in hosts {
            if home.is_some_and(|h| h.name == host.name) {
                continue;
            }
            if let Ok(Some(text)) = self.read_manifest(host, manifest_id).await {
                return Ok(Some((host.name.clone(), text)));
            }
        }
        Ok(None)
    }

    /// Every job on the fleet that came from one manifest.
    ///
    /// Reads the retained job directories rather than the active index, because
    /// resuming has to know what already *finished* as well as what is running.
    ///
    /// # Errors
    ///
    /// Never — an unreachable host contributes nothing rather than failing the
    /// whole query.
    pub async fn jobs_of_manifest(
        &self,
        hosts: &[Host],
        manifest_id: &str,
    ) -> Result<Vec<(String, JobMeta, JobStatus)>, JobClientError> {
        let mut out = Vec::new();
        for host in hosts {
            let Ok(report) = self.poll_scoped(host, &[], PollScope::All).await else {
                continue;
            };
            for observation in &report.jobs {
                let Ok(meta) = self.meta(host, &observation.id).await else {
                    continue;
                };
                if meta.manifest_id.as_deref() == Some(manifest_id) {
                    out.push((
                        host.name.clone(),
                        meta,
                        observation.reconcile(&report.boot_id),
                    ));
                }
            }
        }
        Ok(out)
    }

    /// Lists jobs belonging to other UNIX users on a host.
    ///
    /// Returns the jobs and the number of home directories that could not be
    /// read — on most systems most of them cannot, and reporting "nobody" when
    /// the answer is "I could not look" would be worse than saying nothing.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn foreign_jobs(
        &self,
        host: &Host,
    ) -> Result<(Vec<launch::ForeignJob>, u32), JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "foreign jobs",
                &launch::foreign_jobs_script(&context.capabilities.home),
                None,
            )
            .await?;
        Ok(launch::parse_foreign_jobs(&out))
    }

    /// Launches an admitted gang, rank by rank.
    ///
    /// Launching is **not atomic and the design says so**: admission is
    /// all-or-nothing, but N workers are N independent SSH execs with no
    /// two-phase commit. If one fails, the ranks already started are cancelled
    /// unless the policy says to leave them — recorded as a defined state
    /// rather than left as N orphans waiting on a `world_size` that will never
    /// arrive.
    ///
    /// # Errors
    ///
    /// The first launch failure, after cleaning up whatever had started.
    pub async fn launch_gang(
        &self,
        hosts: &[Host],
        plan: &crate::gang::GangPlan,
        admission: &crate::gang::Admission,
        gang_id: &str,
        options: &GangLaunchOptions,
    ) -> Result<Vec<(u32, String, JobId)>, JobClientError> {
        let GangLaunchOptions {
            log_cap_bytes,
            allow_degraded,
            env_passthrough,
            max_tenants,
        } = options;
        let mut launched: Vec<(u32, String, JobId)> = Vec::new();

        for assignment in &admission.assignments {
            let Some(host) = hosts.iter().find(|h| h.name == assignment.host) else {
                continue;
            };
            let Some(requirement) = plan.ranks.iter().find(|r| r.rank == assignment.rank) else {
                continue;
            };

            // Minted here and handed to `submit` below, so `{job_id}` names the
            // job it is rendered into rather than something that merely looks
            // like an id. Per-rank uniqueness — what a rank writing its own
            // artifacts depends on — comes free, and the rank is still in the
            // tag for anyone reading a directory listing.
            let rank_id = JobId::mint();

            // Rank 0 gets a hostfile path; the others do not, because handing
            // every worker a path only one of them has invites a confusing
            // failure.
            //
            // In rank 0's own job directory rather than at the top of the state
            // root, where it was: one path per host meant two gangs launched
            // together overwrote each other's file, and the first gang's rank 0
            // would then `mpirun --hostfile` onto the second gang's hosts. It
            // also makes the file disappear with the job it belongs to, under
            // the same retention window as everything else.
            let hostfile = if assignment.rank == 0 {
                self.context(host)
                    .await
                    .ok()
                    .map(|c| hostfile_path(c.state_root.path(), &rank_id))
            } else {
                None
            };

            let mut vars = admission.rendezvous(gang_id, assignment.rank, plan.worker_port_base);
            vars.insert("host".to_owned(), host.name.clone());
            vars.insert("job_id".to_owned(), rank_id.to_string());

            let rendered =
                match crate::manifest::render_job(&requirement.job, &plan.name, vars.clone()) {
                    Ok(rendered) => rendered,
                    Err(error) => {
                        self.unwind_gang(hosts, &launched, plan).await;
                        return Err(JobClientError::NoSuchJob {
                            id: format!("{gang_id} rank {}", assignment.rank),
                            host: host.name.clone(),
                            message: error.to_string(),
                        });
                    }
                };

            let mut env = rendered.env;
            // Same rule as the matrix path: the manifest's own values win, and
            // a name that is not set on this client is skipped rather than
            // exported empty.
            for (key, value) in crate::env::lift(env_passthrough) {
                env.entry(key).or_insert(value);
            }
            // The rendezvous set is *not* a passthrough and does override:
            // spacedeck computed it, and a manifest cannot know it in advance.
            for (key, value) in admission.environment(
                gang_id,
                assignment.rank,
                plan.worker_port_base,
                hostfile.as_deref(),
            ) {
                env.insert(key, value);
            }

            let request = SubmitRequest {
                command: rendered.command,
                cwd: rendered.cwd,
                env,
                tag: rendered
                    .tag
                    .or_else(|| Some(format!("{}-r{}", plan.name, assignment.rank))),
                manifest_id: Some(plan.name.clone()),
                // The gang and the rank, recorded where `job <id>` reads them.
                // The CLI spec asks for gangs to appear in `jobs`/`tail`/`cancel` as one
                // unit with per-worker drill-down, and neither is possible if
                // every rank claims to belong to nothing.
                gang_id: Some(gang_id.to_owned()),
                rank: Some(assignment.rank),
                axes: std::collections::BTreeMap::from([
                    ("rank".to_owned(), assignment.rank.to_string()),
                    ("role".to_owned(), requirement.role.to_string()),
                ]),
                slots: assignment.slots,
                log_cap_bytes: *log_cap_bytes,
                allow_degraded: *allow_degraded,
                max_tenants: *max_tenants,
                id: Some(rank_id),
            };

            match self.submit(host, &request).await {
                Ok(id) => launched.push((assignment.rank, host.name.clone(), id)),
                Err(error) => {
                    self.unwind_gang(hosts, &launched, plan).await;
                    return Err(error);
                }
            }
        }

        // The hostfile lands after the launch rather than before, because it
        // names the hosts that actually took ranks.
        //
        // A failure here unwinds the gang exactly as a failed rank does. Rank
        // 0's environment already carries `SPACEDECK_HOSTFILE`, so the file is
        // a promise this client has made to a process that is already running:
        // discarding the error left `mpirun --hostfile` to die on a missing
        // path, on the target, with nothing in the gang's output saying why,
        // while the other ranks sat in a rendezvous that would never complete.
        if let Some((_, host_name, id)) = launched.iter().find(|(rank, _, _)| *rank == 0) {
            if let Some(host) = hosts.iter().find(|h| &h.name == host_name) {
                if let Err(error) = self.write_hostfile(host, id, &admission.hostfile()).await {
                    self.unwind_gang(hosts, &launched, plan).await;
                    return Err(error);
                }
            }
        }
        Ok(launched)
    }

    /// Cancels the ranks that had started when a gang launch failed.
    async fn unwind_gang(
        &self,
        hosts: &[Host],
        launched: &[(u32, String, JobId)],
        plan: &crate::gang::GangPlan,
    ) {
        if plan.on_worker_exit == crate::gang::OnWorkerExit::Ignore {
            // The one policy that says to leave survivors alone means exactly
            // that, including here.
            return;
        }
        for (_, host_name, id) in launched {
            if let Some(host) = hosts.iter().find(|h| &h.name == host_name) {
                let _ = self
                    .cancel(host, id, crate::launch::DEFAULT_KILL_GRACE_SECS)
                    .await;
            }
        }
    }

    /// Writes rank 0's mpirun hostfile into rank 0's own job directory.
    async fn write_hostfile(
        &self,
        host: &Host,
        rank_zero: &JobId,
        contents: &str,
    ) -> Result<(), JobClientError> {
        let context = self.context(host).await?;
        let path = hostfile_path(context.state_root.path(), rank_zero);
        let directory = path.rsplit_once('/').map_or("", |(dir, _)| dir).to_owned();
        let script = Script::new([
            "sh",
            "-c",
            // 0600 like everything else the job dir holds. The directory is
            // 0700, so this changes no one's access today; it stops the one
            // file written at the ambient umask from being the exception
            // somebody later assumes is deliberate.
            &format!(
                "mkdir -p {dir} && cat >{file} && chmod 600 {file} 2>/dev/null || true",
                dir = crate::render::sh_quote(&directory),
                file = crate::render::sh_quote(&path)
            ),
        ]);
        let command = context
            .wire
            .render_script(&script)
            .map_err(|e| JobClientError::Launch(crate::launch::LaunchError::from(e)))?;
        let outcome = self
            .transport
            .exec(host, &command, Some(contents.as_bytes()))
            .await?;
        // A transport that delivered the command is not a command that worked:
        // a full disk, a read-only state root or a `mkdir` that lost a race all
        // come back as a clean exec with a non-zero status.
        if outcome.exit != Some(0) {
            return Err(JobClientError::NoSuchJob {
                id: rank_zero.to_string(),
                host: host.name.clone(),
                message: format!(
                    "the gang's hostfile could not be written to {path}: {} (exit {})",
                    outcome.stderr.trim(),
                    outcome
                        .exit
                        .map_or_else(|| "none".to_owned(), |code| code.to_string())
                ),
            });
        }
        Ok(())
    }

    /// Reclaims every lease held by a job that is gone.
    ///
    /// Only the supervisor releases a lease in the normal case, because it
    /// outlives the client by construction. That leaves one hole: a job whose
    /// supervisor died — an OOM kill, a reboot — holds its slots forever, and a
    /// host quietly loses capacity every time it happens. This is the deliberate
    /// act that closes it, and it re-checks liveness on the target rather than
    /// trusting a decision the client made several round trips ago.
    ///
    /// Returns the number of leases actually reclaimed.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn reclaim_lost(&self, host: &Host, id: &JobId) -> Result<usize, JobClientError> {
        let context = self.context(host).await?;
        let Ok(meta) = self.meta(host, id).await else {
            return Ok(0);
        };
        let mut reclaimed = 0;
        for (index, slot) in meta.slots.iter().enumerate() {
            // The tomb name only has to be unique among concurrent reclaimers
            // of the same slot, and the job id already is.
            let tomb = format!("{id}-{index}");
            let out = self
                .exec(
                    host,
                    &context,
                    "lease reclaim",
                    &launch::reclaim_slot_script(&context.state_root, slot, id, &tomb),
                    None,
                )
                .await?;
            if launch::parse_reclaim(&out) == launch::Reclaim::Reclaimed {
                reclaimed += 1;
            }
        }
        Ok(reclaimed)
    }

    /// Reads a host's slot occupancy from the host itself.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn occupancy(&self, host: &Host) -> Result<Occupancy, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "occupancy",
                &occupancy_script(&context.state_root),
                None,
            )
            .await?;
        let mut held = Vec::new();
        for line in out.lines() {
            if let Some(value) = line.trim().strip_prefix("slot=") {
                if let Ok(index) = value.parse() {
                    held.push(index);
                }
            }
        }
        held.sort_unstable();
        Ok(Occupancy {
            held,
            capacity: host.slots,
        })
    }
}

/// A script that hands a set of leases back.
fn release_script(slots: &[String], id: &JobId) -> String {
    use std::fmt::Write as _;

    use crate::render::sh_quote;

    let mut s = String::new();
    let _ = writeln!(s, "SD_JOB={}", sh_quote(id.as_str()));
    for slot in slots {
        let quoted = sh_quote(slot);
        let _ = writeln!(s, "rmdir {quoted}/\"$SD_JOB\" 2>/dev/null || true");
        let _ = writeln!(s, "rmdir {quoted} 2>/dev/null || true");
    }
    s
}

/// This machine's clock, in Unix seconds.
///
/// Only ever a *fallback*: a session's age is relative to the target's present,
/// so the target reports its own clock in the same round trip and this is what
/// is used when it could not.
fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The current time as RFC 3339, to the second.
///
/// Hand-rolled rather than pulling a date library into the core: this is the
/// only place the client needs a timestamp, and `meta.json` pairs it with the
/// target-written `started_at` precisely so that skew between the two is
/// visible rather than authoritative.
fn now_rfc3339() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let days = secs / 86_400;
    let time = secs % 86_400;
    let (year, month, day) = civil_from_days(i64::try_from(days).unwrap_or(0));
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        time / 3600,
        (time % 3600) / 60,
        time % 60
    )
}

/// Howard Hinnant's `civil_from_days`, the standard shift-the-epoch-to-March
/// algorithm. Exact for every date this program will ever see.
#[allow(
    clippy::similar_names,
    reason = "doe/doy/yoe are the published algorithm's names"
)]
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (
        if m <= 2 { y + 1 } else { y },
        u32::try_from(m).unwrap_or(1),
        u32::try_from(d).unwrap_or(1),
    )
}

/// What a `cancel` names.
///
/// Three faces each had their own version of "which jobs does this stop", and
/// they disagreed in ways nobody would choose: one dropped terminal jobs and
/// one did not, one matched a gang by its id alone, and the sort order that
/// makes two runs against an unchanged fleet cancel the same jobs in the same
/// order existed in two of the three.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelSelector {
    /// One job, by its full id. A prefix is a face's shorthand and is resolved
    /// before it gets here, so that the confirmation names the job that would
    /// actually stop.
    Job(JobId),
    /// Every non-terminal job of one manifest.
    Manifest(String),
    /// Every non-terminal job of one gang, by gang id or by the manifest name
    /// it launched under.
    Gang(String),
    /// Every non-terminal job reachable under this operator's state root.
    AllMine,
}

impl CancelSelector {
    /// Builds a selector from the three mutually exclusive arguments every
    /// face offers, plus `--all-mine`.
    ///
    /// # Errors
    ///
    /// [`CancelError::Selector`] when the count is not exactly one, and
    /// [`CancelError::Job`] when a job id does not parse.
    pub fn from_parts(
        job: Option<&str>,
        manifest: Option<&str>,
        gang: Option<&str>,
        all_mine: bool,
    ) -> Result<Self, CancelError> {
        let given = usize::from(job.is_some())
            + usize::from(manifest.is_some())
            + usize::from(gang.is_some())
            + usize::from(all_mine);
        if given != 1 {
            return Err(CancelError::Selector);
        }
        if let Some(raw) = job {
            return Ok(Self::Job(JobId::parse(raw)?));
        }
        if let Some(name) = manifest {
            return Ok(Self::Manifest(name.to_owned()));
        }
        if let Some(name) = gang {
            return Ok(Self::Gang(name.to_owned()));
        }
        Ok(Self::AllMine)
    }

    /// How a confirmation names this selector.
    #[must_use]
    pub fn describe(&self) -> String {
        match self {
            Self::Job(id) => format!("job {id}"),
            Self::Manifest(name) => format!("manifest {name}"),
            Self::Gang(name) => format!("gang {name}"),
            Self::AllMine => "every job of yours".to_owned(),
        }
    }
}

/// Why a cancel could not be resolved.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CancelError {
    /// Not exactly one of job, manifest, gang or `--all-mine` was given.
    #[error("give exactly one of job_id, manifest_id, gang_id or --all-mine")]
    Selector,
    /// A job id did not parse.
    #[error(transparent)]
    Job(#[from] crate::job::JobError),
}

/// The jobs a selector names, in a stable order.
///
/// A host that cannot be reached contributes nothing rather than failing the
/// resolution: a cancel over a fleet with one machine down should still stop
/// what it can reach, and the caller sees which hosts answered by what comes
/// back.
///
/// Terminal jobs are dropped for every selector *except* a single job id: that
/// one names a specific job, and the caller asked about it deserves its real
/// answer rather than "nothing to cancel".
pub async fn resolve_cancel<'h>(
    client: &JobClient<'_>,
    hosts: &'h [Host],
    selector: &CancelSelector,
) -> Vec<(&'h Host, JobId)> {
    if let CancelSelector::Job(id) = selector {
        for host in hosts {
            if let Ok(report) = client.poll(host, std::slice::from_ref(id)).await {
                if report.jobs.iter().any(|j| j.id == *id) {
                    return vec![(host, id.clone())];
                }
            }
        }
        return Vec::new();
    }

    let mut targets: Vec<(&Host, JobId)> = Vec::new();
    for host in hosts {
        let Ok(report) = client
            .poll_scoped(host, &[], crate::launch::PollScope::Active)
            .await
        else {
            continue;
        };
        for observation in &report.jobs {
            if observation.reconcile(&report.boot_id).is_terminal() {
                continue;
            }
            let matches = match selector {
                // Every job under this state root is this operator's, because
                // the state root is their own `$HOME` on each host. There is no
                // filter to apply; another operator's jobs are not reachable
                // from here at all.
                CancelSelector::AllMine => true,
                CancelSelector::Manifest(name) => observation.manifest.as_deref() == Some(name),
                // A gang matches on its own id, falling back to the manifest
                // name it launched under: a rank from before gangs recorded a
                // gang id has only the second.
                CancelSelector::Gang(name) => {
                    observation.gang.as_deref() == Some(name)
                        || observation.manifest.as_deref() == Some(name)
                }
                // Handled above, before any polling: a single id is located
                // rather than scanned for.
                CancelSelector::Job(_) => false,
            };
            if matches {
                targets.push((host, observation.id.clone()));
            }
        }
    }
    // Sorted, so two runs against an unchanged fleet cancel in the same order
    // and print the same list.
    targets.sort_by(|a, b| (&a.0.name, &a.1).cmp(&(&b.0.name, &b.1)));
    targets
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {

    /// Exactly one selector, on every face. Two is as much a mistake as none:
    /// a call naming both a manifest and a gang has no answer that is not a
    /// guess about which the caller meant.
    #[test]
    fn a_cancel_names_exactly_one_thing() {
        use super::{CancelError, CancelSelector};

        assert_eq!(
            CancelSelector::from_parts(None, None, None, false).unwrap_err(),
            CancelError::Selector
        );
        assert_eq!(
            CancelSelector::from_parts(None, Some("sweep"), Some("gang-1"), false).unwrap_err(),
            CancelError::Selector
        );
        assert_eq!(
            CancelSelector::from_parts(None, Some("sweep"), None, true).unwrap_err(),
            CancelError::Selector
        );

        assert_eq!(
            CancelSelector::from_parts(None, Some("sweep"), None, false).unwrap(),
            CancelSelector::Manifest("sweep".to_owned())
        );
        assert_eq!(
            CancelSelector::from_parts(None, None, Some("g"), false).unwrap(),
            CancelSelector::Gang("g".to_owned())
        );
        assert_eq!(
            CancelSelector::from_parts(None, None, None, true).unwrap(),
            CancelSelector::AllMine
        );

        // A job id is parsed here, so a face refuses "sd-oops" before it polls
        // a fleet for it.
        assert!(matches!(
            CancelSelector::from_parts(Some("not-an-id"), None, None, false).unwrap_err(),
            CancelError::Job(_)
        ));
    }

    /// Every face puts this into a sentence, so each form has to read as one.
    #[test]
    fn a_selector_describes_itself() {
        use super::CancelSelector;

        assert_eq!(
            CancelSelector::Manifest("sweep".to_owned()).describe(),
            "manifest sweep"
        );
        assert_eq!(
            CancelSelector::Gang("g-1".to_owned()).describe(),
            "gang g-1"
        );
        assert_eq!(CancelSelector::AllMine.describe(), "every job of yours");
    }
    use super::*;

    /// A transport that answers every probe with a host that has no machine id.
    struct NoIdentity;

    impl Transport for NoIdentity {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            Box::pin(async move {
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: "\
uname=Linux x86_64
host=nameless
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=
boot_id=
home_fstype=nfs
home_dev=server:/exports/home
linger=no
kill_user_processes=false
kill_user_conf=
gpu=none
nproc=8
path=/usr/bin:/bin
home=/home/user
"
                    .to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    /// A transport that answers a probe and counts how often it was asked.
    struct CountingProbe {
        calls: std::sync::atomic::AtomicUsize,
    }

    impl Transport for CountingProbe {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Box::pin(async move {
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: "\
uname=Linux x86_64
host=edge
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=0ba87995b8474f18aa3247f3398085f8
boot_id=de87c45a-bc60-4ddd-88aa-2cd2a8a15365
home_fstype=ext2/ext3
home_dev=/dev/nvme0n1p2
linger=no
kill_user_processes=false
kill_user_conf=
gpu=none
nproc=32
path=/usr/bin:/bin
home=/home/user
"
                    .to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn a_second_client_over_a_shared_cache_probes_nothing() {
        // What `serve` needs and did not have: a `JobClient` borrows its
        // transport, so a long-lived process builds one per request — and with
        // a cache per client, every request re-probed every host. The cache is
        // the thing that outlives the client.
        let transport = CountingProbe {
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let host = Host {
            name: "edge".to_owned(),
            addr: "edge".to_owned(),
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        };

        let first = JobClient::new(&transport);
        first.context(&host).await.unwrap();
        let after_first = transport.calls.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(after_first, 1, "the first request has to probe");

        let second = JobClient::with_contexts(&transport, first.contexts());
        second.context(&host).await.unwrap();
        assert_eq!(
            transport.calls.load(std::sync::atomic::Ordering::Relaxed),
            after_first,
            "the second request re-probed a host the first had already probed"
        );

        // And a host the cache has been told to forget is probed again, which
        // is what a changed `boot_id` triggers.
        second.forget("edge").await;
        second.context(&host).await.unwrap();
        assert_eq!(
            transport.calls.load(std::sync::atomic::Ordering::Relaxed),
            after_first + 1
        );
    }

    #[tokio::test]
    async fn a_host_with_no_machine_id_is_refused_rather_than_given_the_unknown_root() {
        // The case the design introduced the host-scoped root to prevent: this host
        // has a network `$HOME`, so a constant fallback would have put it and
        // every other id-less host on the same shared filesystem into one slot
        // tree — and each would then declare the others' jobs `lost`.
        let transport = NoIdentity;
        let client = JobClient::new(&transport);
        let host = Host {
            name: "nameless".to_owned(),
            addr: "nameless".to_owned(),
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        };
        let error = client
            .context(&host)
            .await
            .expect_err("a host with no machine id was given a state root anyway");
        assert!(
            matches!(&error, JobClientError::NoMachineId { host } if host == "nameless"),
            "{error:?}"
        );
        // And the message says what still works, because most of the tool does.
        let text = error.to_string();
        assert!(
            text.contains("Run, ping, status and sync still work"),
            "{text}"
        );
    }

    #[test]
    fn a_cancel_result_parses() {
        assert_eq!(
            CancelOutcome::parse("result=terminated\n"),
            CancelOutcome::Terminated
        );
        assert_eq!(
            CancelOutcome::parse("result=stale_boot\n"),
            CancelOutcome::StaleBoot
        );
        assert_eq!(CancelOutcome::parse(""), CancelOutcome::NoSuchJob);
    }

    #[test]
    fn free_capacity_never_underflows() {
        // A stale inventory can believe in fewer slots than are leased, and a
        // wrapping subtraction there would report billions of free slots on a
        // full machine.
        let occupancy = Occupancy {
            held: vec![0, 1, 2],
            capacity: 1,
        };
        assert_eq!(occupancy.free(), 0);
    }

    #[test]
    fn the_timestamp_is_a_real_rfc_3339_date() {
        let stamp = now_rfc3339();
        assert_eq!(stamp.len(), 20, "{stamp}");
        assert!(stamp.ends_with('Z'), "{stamp}");
        assert!(stamp.starts_with("20"), "{stamp}");
        // A date library is a heavy dependency for one field; a wrong date is a
        // job table that sorts wrongly, so the arithmetic is checked instead.
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
        assert_eq!(civil_from_days(20_673), (2026, 8, 8));
        // The two dates every hand-rolled calendar gets wrong: a leap year
        // divisible by 400, and the day after a century that is not one.
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(47_541), (2100, 3, 1));
    }

    #[test]
    fn releasing_a_lease_removes_the_owner_record_first() {
        let script = release_script(
            &["/state/slots/0".to_owned()],
            &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        );
        let owner = script.find("rmdir '/state/slots/0'/\"$SD_JOB\"").unwrap();
        let slot = script.find("rmdir '/state/slots/0' ").unwrap();
        assert!(owner < slot, "{script}");
    }
}
