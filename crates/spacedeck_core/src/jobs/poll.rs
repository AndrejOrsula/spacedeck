//! Read-only host views: sessions, polls, status, outcomes, occupancy and placement.

use crate::inventory::Host;
use crate::job::{JobId, JobStatus, PollReport};
use crate::launch;
use crate::launch::{ForeignJobsRead, PollScope};

use super::{HostContext, JobClient, JobClientError, Occupancy, clock};
use crate::job::JobError;
use crate::placement_read::Read;
use crate::session::{Backend, Session};
use crate::telemetry::Sampler;
use crate::transport::ExecOutcome;
use crate::{job, placement_read, session};
use std::slice;

impl JobClient<'_> {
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
    pub async fn sessions(&self, host: &Host) -> Result<Vec<Session>, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(host, &context, "sessions", &session::list_script(), None)
            .await?;
        // The fallback clock is this machine's, and it is used only when the
        // target could not report its own — which is why it is passed in
        // rather than reached for inside the parser.
        Ok(session::parse_list(&out, clock::now_unix()))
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
        backend: Backend,
        name: &str,
        lines: u32,
    ) -> Result<Vec<u8>, JobClientError> {
        session::check_name(name)?;
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "peek",
                &session::peek_script(backend, name, lines),
                None,
            )
            .await?;
        Ok(session::parse_peek(&out, &host.name)?)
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
        // Poll is the one protocol with a typed, complete exit-75 answer.
        // Keep this exception here rather than weakening `exec`: exit 75 from
        // an ordinary command is still a command failure, while a complete
        // poll uses it to say that one or more rows could not prove liveness.
        let outcome = self
            .transport
            .exec(
                host,
                &context
                    .wire
                    .render(&launch::poll_script(&context.state_root, extra, scope)),
                None,
            )
            .await?;
        let exit = poll_exit(&outcome, host)?;
        let report = PollReport::parse_complete(&outcome.stdout)?;
        check_poll_liveness(exit, &report)?;
        // A poll is the one call that returns the target's current boot id, so
        // it is where a cache shared across requests learns that the machine it
        // remembers has restarted. Everything in the context — the state root,
        // the wire encoding, what the host can do — was probed on the machine
        // before the reboot, and a `serve` that keeps one cache for its whole
        // life would otherwise hold that answer forever.
        if rebooted_since_probe(&context, &report) {
            self.forget(&host.name).await;
        }
        Ok(report)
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
        let report = self.poll(host, slice::from_ref(id)).await?;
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
    /// The same exec brings back the job's lifecycle journal
    /// ([`launch::JobOutcomeRecord::events`]): a target that wrote no
    /// `events.jsonl` yields an empty journal, never an error, and nothing in
    /// it changes the status or result line a face reports.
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
        Ok(launch::parse_outcome(&out, id))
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
        let ForeignJobsRead { jobs, denied } = launch::parse_foreign_jobs(&out);
        Ok((jobs, denied))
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
                &launch::occupancy_script(&context.state_root),
                None,
            )
            .await?;
        let mut held = Vec::new();
        for line in out.lines() {
            if let Some(value) = line.trim().strip_prefix("slot=")
                && let Ok(index) = value.parse()
            {
                held.push(index);
            }
        }
        held.sort_unstable();
        let capacity_policy = self.capacity_policy(host).await;
        Ok(Occupancy {
            held,
            capacity: capacity_policy.effective,
            capacity_policy: Some(capacity_policy),
        })
    }

    /// Reads placement evidence in one target interpreter after context
    /// warm-up. Missing authoritative evidence excludes the host.
    /// `disk_paths` are measured as well, with the host's state root.
    /// A context that cannot be built is the error, so the caller can tell
    /// an identity mismatch from an unreachable host.
    pub(crate) async fn placement_read(
        &self,
        host: &Host,
        sampler: Option<&Sampler>,
        disk_paths: &[String],
    ) -> Result<Read, JobClientError> {
        let context = self.context(host).await?;
        Ok(placement_read::read(self.transport, host, &context, sampler, disk_paths).await)
    }
}

/// The exit status of a complete poll response: zero, or the typed exit 75.
fn poll_exit(outcome: &ExecOutcome, host: &Host) -> Result<i32, JobClientError> {
    if outcome.truncated {
        return Err(JobClientError::RemoteFailed {
            operation: "poll".to_owned(),
            host: host.name.clone(),
            exit: outcome.exit.unwrap_or(-1),
            stderr: "the remote response exceeded the output ceiling and may be incomplete"
                .to_owned(),
        });
    }
    let exit = outcome.exit.ok_or_else(|| JobClientError::RemoteFailed {
        operation: "poll".to_owned(),
        host: host.name.clone(),
        exit: -1,
        stderr: "the remote command ended without an exit status, so its output may be incomplete"
            .to_owned(),
    })?;
    if exit != 0 && exit != 75 {
        return Err(JobClientError::RemoteFailed {
            operation: "poll".to_owned(),
            host: host.name.clone(),
            exit,
            stderr: outcome.stderr.trim().to_owned(),
        });
    }
    Ok(exit)
}

/// Requires exit 75 exactly when some row could not prove liveness.
fn check_poll_liveness(exit: i32, report: &PollReport) -> Result<(), JobClientError> {
    let has_unknown = report
        .jobs
        .iter()
        .any(|observation| observation.liveness_error.is_some());
    if (exit == 0 && has_unknown) || (exit == 75 && !has_unknown) {
        return Err(JobClientError::Job(JobError::MalformedPoll {
            reason: format!("poll exit {exit} is inconsistent with liveness diagnostics"),
        }));
    }
    Ok(())
}

/// Whether the poll's valid boot id differs from the one the cached probe saw.
fn rebooted_since_probe(context: &HostContext, report: &PollReport) -> bool {
    job::valid_boot_id(&report.boot_id)
        && context
            .capabilities
            .boot_id
            .as_deref()
            .is_some_and(|known| job::valid_boot_id(known) && known != report.boot_id)
}
