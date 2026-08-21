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
    /// The host cannot carry detached jobs, and the caller did not opt in.
    ///
    /// Not something to try harder at: without a second session the supervisor
    /// shares the payload's process group, so an escalated cancel destroys the
    /// status writer and the job is pinned `running` forever. `--allow-degraded`
    /// accepts that trade knowingly.
    #[error("host {host} cannot run detached jobs ({reason}); pass --allow-degraded to accept the weaker guarantee")]
    JobsUnsupported {
        /// Inventory name of the host.
        host: String,
        /// The probe finding that decided it.
        reason: String,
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
    /// The axis values that produced it.
    pub axes: std::collections::BTreeMap<String, String>,
    /// Slots to claim before launching. Zero is a coordinator-style tenant.
    pub slots: u32,
    /// Log cap in bytes.
    pub log_cap_bytes: u64,
    /// Whether to proceed on a host probed `degraded`.
    pub allow_degraded: bool,
}

impl Default for SubmitRequest {
    fn default() -> Self {
        Self {
            command: RenderedCommand::Argv(Vec::new()),
            cwd: None,
            env: std::collections::BTreeMap::new(),
            tag: None,
            manifest_id: None,
            axes: std::collections::BTreeMap::new(),
            slots: 1,
            log_cap_bytes: launch::DEFAULT_LOG_CAP_BYTES,
            allow_degraded: false,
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

/// A client-side handle to the fleet's job engine.
pub struct JobClient<'a> {
    transport: &'a dyn Transport,
    contexts: Mutex<HashMap<String, Arc<HostContext>>>,
}

impl<'a> JobClient<'a> {
    /// Creates a client over a transport.
    #[must_use]
    pub fn new(transport: &'a dyn Transport) -> Self {
        Self {
            transport,
            contexts: Mutex::new(HashMap::new()),
        }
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
        let state_root = match &host.state_root {
            Some(base) => StateRoot::under(
                base,
                capabilities.machine_id.as_deref().unwrap_or("unknown"),
            ),
            None => StateRoot::new(
                &capabilities.home,
                capabilities.machine_id.as_deref().unwrap_or("unknown"),
            ),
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
            Some(0) | None => Ok(outcome.stdout),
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
    /// [`JobClientError::JobsUnsupported`] for a host that cannot carry jobs,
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
                return Err(JobClientError::JobsUnsupported {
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

        let id = JobId::mint();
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
                gang_id: None,
                rank: None,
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
        Ok(PollReport::parse(&out)?)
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
    /// [`JobClientError::NoSuchJob`] when the file is absent or unreadable.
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
        serde_json::from_str(&out.stdout).map_err(|e| JobClientError::NoSuchJob {
            id: id.to_string(),
            host: host.name.clone(),
            message: e.to_string(),
        })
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

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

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
