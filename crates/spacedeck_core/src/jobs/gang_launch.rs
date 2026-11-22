//! Gang launches: validation, rank preparation, hostfile publication and unwinding.

use std::collections::HashMap;
use std::sync::Arc;

use crate::inventory::Host;
use crate::job::JobId;
use crate::render::Script;
use crate::transport::{BoxFuture, ExecOutcome, TransportError};

use super::{
    CancelOutcome, GangAcknowledgementSink, GangLaunchOptions, GangLaunchRequest,
    GangRankAcknowledgement, HostContext, JobClient, JobClientError, LaunchedGangRank,
    LaunchedGangRankWithOrigin, SubmitOrigin, SubmitRequest,
};
use crate::env::CapturedEnvironment;
use crate::gang::{Admission, Assignment, GangPlan, OnWorkerExit, RankRequirement, Role};
use crate::launch::LaunchError;
use crate::{fanout, gang, launch, manifest, render, token};
use std::collections::{BTreeMap, BTreeSet};

struct IgnoreGangAcknowledgements;

impl GangAcknowledgementSink for IgnoreGangAcknowledgements {
    fn acknowledged(
        &mut self,
        _acknowledgement: GangRankAcknowledgement,
    ) -> BoxFuture<'_, Result<(), JobClientError>> {
        Box::pin(async { Ok(()) })
    }
}

/// One rank prepared for submission after every local check has passed.
struct PreparedGangRank {
    assignment: Assignment,
    host: Host,
    request: SubmitRequest,
}

/// Bounded rollback evidence: count every unresolved rank, retain one detail.
struct GangCleanupSummary {
    unresolved: usize,
    first_job_id: String,
    reason: String,
}

/// Target-independent artifacts ready for hostfile publication and rank
/// submission.
struct PreparedGangLaunch {
    rank_zero_host: Host,
    hostfile: String,
    hostfile_contents: String,
    ranks: Vec<PreparedGangRank>,
}

/// Where one gang's mpirun hostfile lives on the target.
///
/// It is published before the first rank starts, so it cannot live under the
/// rank-0 job directory (that directory is created by the rank launch). The
/// hashed submission component keeps arbitrary caller text out of the path
/// while making retries address the same immutable artifact.
fn hostfile_path(state_root: &str, submission_id: &str) -> String {
    let component = token::fingerprint(submission_id.as_bytes());
    format!("{state_root}/gangs/{component}/hostfile")
}

impl JobClient<'_> {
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
        plan: &GangPlan,
        admission: &Admission,
        gang_id: &str,
        options: &GangLaunchOptions,
    ) -> Result<Vec<LaunchedGangRank>, JobClientError> {
        let submission_id = legacy_gang_submission_id(gang_id, plan);
        self.launch_gang_with_submission_id(
            hosts,
            plan,
            admission,
            gang_id,
            &submission_id,
            options,
        )
        .await
    }

    /// Launches an admitted gang using a caller-persisted submission identity.
    ///
    /// The submission identity is the retry boundary. Every rank id and the
    /// hostfile path derive from it, so a lost response or a resumed partial
    /// launch addresses the same target records. Callers that have an
    /// idempotency authority should pass the authority's persisted submission
    /// identity here; [`Self::launch_gang`] remains a compatibility wrapper for
    /// untokened callers.
    ///
    /// All admission and target preparation happens before the first rank is
    /// submitted. In particular, rank 0's hostfile is immutable and ready for
    /// the process before any rank can consume its rendezvous environment.
    ///
    /// # Errors
    ///
    /// The first invalid admission, hostfile publication, or rank launch error.
    pub async fn launch_gang_with_submission_id(
        &self,
        hosts: &[Host],
        plan: &GangPlan,
        admission: &Admission,
        gang_id: &str,
        submission_id: &str,
        options: &GangLaunchOptions,
    ) -> Result<Vec<LaunchedGangRank>, JobClientError> {
        // Untokened callers have no authority creation record. Derive one
        // stable timestamp so retries keep the same rank ids; tokenized
        // callers use the persisted `_at` form instead.
        self.launch_gang_with_submission_id_at(
            hosts,
            plan,
            admission,
            gang_id,
            submission_id,
            legacy_submission_timestamp(submission_id),
            options,
        )
        .await
    }

    /// Launches a gang with a caller-captured passthrough environment.
    ///
    /// The snapshot must be captured before claim or admission. This seam is
    /// used by the submission scheduler so every rank and retry receives the
    /// same values even if the client's process environment changes later.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError`] when validation, hostfile publication, or a
    /// rank launch fails.
    #[expect(
        clippy::too_many_arguments,
        reason = "retain the public compatibility API while the request data remains shared"
    )]
    pub async fn launch_gang_with_submission_id_and_environment(
        &self,
        hosts: &[Host],
        plan: &GangPlan,
        admission: &Admission,
        gang_id: &str,
        submission_id: &str,
        options: &GangLaunchOptions,
        effective_environment: &CapturedEnvironment,
    ) -> Result<Vec<LaunchedGangRank>, JobClientError> {
        self.launch_gang_with_submission_id_at_and_environment(
            hosts,
            plan,
            admission,
            gang_id,
            submission_id,
            legacy_submission_timestamp(submission_id),
            options,
            effective_environment,
        )
        .await
    }

    /// Launches a gang with a persisted submission identity and authority
    /// creation time.
    ///
    /// The creation time is part of each rank's stable ULID prefix. Callers
    /// using a token authority must pass the `created_at_ms` carried by the
    /// winning owner record; a retry must reuse that value exactly.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError`] when validation, hostfile publication, or a
    /// rank launch fails.
    #[expect(
        clippy::too_many_arguments,
        reason = "retain the public compatibility API while the request data remains shared"
    )]
    pub async fn launch_gang_with_submission_id_at(
        &self,
        hosts: &[Host],
        plan: &GangPlan,
        admission: &Admission,
        gang_id: &str,
        submission_id: &str,
        created_at_ms: u64,
        options: &GangLaunchOptions,
    ) -> Result<Vec<LaunchedGangRank>, JobClientError> {
        let effective_environment = CapturedEnvironment::capture(&options.env_passthrough);
        self.launch_gang_with_submission_id_at_and_environment(
            hosts,
            plan,
            admission,
            gang_id,
            submission_id,
            created_at_ms,
            options,
            &effective_environment,
        )
        .await
    }

    /// Launches a gang with a persisted identity and a caller-captured
    /// passthrough environment.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError`] when validation, hostfile publication, or a
    /// rank launch fails.
    #[expect(
        clippy::too_many_arguments,
        reason = "retain the public compatibility API while the request data remains shared"
    )]
    pub async fn launch_gang_with_submission_id_at_and_environment(
        &self,
        hosts: &[Host],
        plan: &GangPlan,
        admission: &Admission,
        gang_id: &str,
        submission_id: &str,
        created_at_ms: u64,
        options: &GangLaunchOptions,
        effective_environment: &CapturedEnvironment,
    ) -> Result<Vec<LaunchedGangRank>, JobClientError> {
        self.launch_gang_with_submission_id_at_and_environment_with_origin(
            hosts,
            plan,
            admission,
            gang_id,
            submission_id,
            created_at_ms,
            options,
            effective_environment,
        )
        .await
        .map(|ranks| {
            ranks
                .into_iter()
                .map(|rank| LaunchedGangRank {
                    rank: rank.rank,
                    host: rank.host,
                    job_id: rank.job_id,
                })
                .collect()
        })
    }

    /// Launches a gang and preserves whether this caller created or reconciled
    /// each deterministic rank. Coordinated schedulers use this to run
    /// placement observers only for ranks created by this invocation.
    #[expect(
        clippy::too_many_arguments,
        reason = "retain the shared gang transaction and compatibility argument set"
    )]
    pub(crate) async fn launch_gang_with_submission_id_at_and_environment_with_origin(
        &self,
        hosts: &[Host],
        plan: &GangPlan,
        admission: &Admission,
        gang_id: &str,
        submission_id: &str,
        created_at_ms: u64,
        options: &GangLaunchOptions,
        effective_environment: &CapturedEnvironment,
    ) -> Result<Vec<LaunchedGangRankWithOrigin>, JobClientError> {
        let input = GangLaunchRequest {
            hosts,
            plan,
            admission,
            gang_id,
            submission_id,
            created_at_ms,
            options,
            effective_environment,
            before_first_submit: None,
        };
        let mut sink = IgnoreGangAcknowledgements;
        self.launch_gang_request(&input, &mut sink).await
    }

    pub(crate) async fn launch_gang_request(
        &self,
        input: &GangLaunchRequest<'_>,
        sink: &mut dyn GangAcknowledgementSink,
    ) -> Result<Vec<LaunchedGangRankWithOrigin>, JobClientError> {
        validate_gang_launch_request(input)?;
        let prepared = self.prepare_gang_launch(input).await?;
        self.publish_hostfile_then_fence(input, &prepared).await?;

        let mut launched = Vec::with_capacity(prepared.ranks.len());
        let mut owned = Vec::with_capacity(prepared.ranks.len());
        let mut acknowledged = Vec::with_capacity(prepared.ranks.len());
        for rank in prepared.ranks {
            let PreparedGangRank {
                assignment,
                host,
                request,
            } = rank;
            match self.submit_with_origin(&host, &request).await {
                Ok((id, origin)) => {
                    launched.push(LaunchedGangRankWithOrigin {
                        rank: assignment.rank,
                        host: host.name.clone(),
                        job_id: id.clone(),
                        origin,
                    });
                    if origin == SubmitOrigin::Created {
                        owned.push(LaunchedGangRank {
                            rank: assignment.rank,
                            host: host.name.clone(),
                            job_id: id.clone(),
                        });
                    }
                    let acknowledgement = GangRankAcknowledgement {
                        rank: assignment.rank,
                        host: host.name.clone(),
                        job_id: id,
                        origin,
                    };
                    acknowledged.push(acknowledgement.clone());
                    sink.acknowledged(acknowledgement).await?;
                }
                Err(error) => {
                    return Err(self
                        .rank_submit_failed(input, &owned, acknowledged, error)
                        .await);
                }
            }
        }
        Ok(launched)
    }

    /// What a failed rank submit reports: the failure itself, or the cleanup
    /// that could not unwind the ranks this invocation created, wrapped as a
    /// partial launch once any rank was acknowledged.
    async fn rank_submit_failed(
        &self,
        input: &GangLaunchRequest<'_>,
        owned: &[LaunchedGangRank],
        acknowledged: Vec<GangRankAcknowledgement>,
        error: JobClientError,
    ) -> JobClientError {
        let source = if let Some(cleanup) = self.unwind_gang(input.hosts, owned, input.plan).await {
            JobClientError::GangCleanupUnresolved {
                submission_id: input.submission_id.to_owned(),
                source: Box::new(error),
                unresolved: cleanup.unresolved,
                first_job_id: cleanup.first_job_id,
                reason: cleanup.reason,
            }
        } else {
            error
        };
        if acknowledged.is_empty() {
            return source;
        }
        JobClientError::PartialGangLaunch {
            submission_id: input.submission_id.to_owned(),
            acknowledged,
            source: Box::new(source),
        }
    }

    /// Publishes rank 0's hostfile, then runs the caller's fence.
    ///
    /// Context probes and this publication awaited the targets, so whatever
    /// the caller judged before them may be stale by now: its fence is the
    /// last word before any rank of this invocation starts.
    async fn publish_hostfile_then_fence(
        &self,
        input: &GangLaunchRequest<'_>,
        prepared: &PreparedGangLaunch,
    ) -> Result<(), JobClientError> {
        self.write_hostfile(
            &prepared.rank_zero_host,
            &prepared.hostfile,
            &prepared.hostfile_contents,
            input.submission_id,
        )
        .await?;
        input.before_first_submit.map_or(Ok(()), |fence| fence())
    }

    async fn prepare_gang_launch(
        &self,
        input: &GangLaunchRequest<'_>,
    ) -> Result<PreparedGangLaunch, JobClientError> {
        let context_by_host = self.probe_gang_contexts(input).await?;
        let rank_zero = input
            .admission
            .assignments
            .iter()
            .find(|assignment| assignment.rank == 0)
            .ok_or_else(|| {
                gang_invalid(input.submission_id, "admission has no rank 0 coordinator")
            })?;
        let rank_zero_host = input
            .hosts
            .iter()
            .find(|host| host.name == rank_zero.host)
            .cloned()
            .ok_or_else(|| {
                gang_invalid(
                    input.submission_id,
                    "rank 0 host disappeared before hostfile publication",
                )
            })?;
        let rank_zero_context = context_by_host.get(&rank_zero.host).ok_or_else(|| {
            gang_invalid(input.submission_id, "rank 0 host has no prepared context")
        })?;
        let hostfile = hostfile_path(rank_zero_context.state_root.path(), input.submission_id);
        let hostfile_contents = input.admission.hostfile();

        let mut ranks = Vec::with_capacity(input.admission.assignments.len());
        for assignment in &input.admission.assignments {
            let host = input
                .hosts
                .iter()
                .find(|host| host.name == assignment.host)
                .cloned()
                .ok_or_else(|| {
                    gang_invalid(
                        input.submission_id,
                        format!(
                            "rank {} names unknown host {:?}",
                            assignment.rank, assignment.host
                        ),
                    )
                })?;
            let requirement = input
                .plan
                .ranks
                .get(usize::try_from(assignment.rank).unwrap_or(usize::MAX))
                .ok_or_else(|| {
                    gang_invalid(
                        input.submission_id,
                        format!("rank {} has no plan requirement", assignment.rank),
                    )
                })?;
            let request = prepare_gang_rank(input, assignment, &host, requirement, &hostfile)?;
            let context = context_by_host.get(&host.name).ok_or_else(|| {
                gang_invalid(
                    input.submission_id,
                    format!("rank {} host has no prepared context", assignment.rank),
                )
            })?;
            Self::check_job_support(&host, context, &request)?;
            ranks.push(PreparedGangRank {
                assignment: assignment.clone(),
                host,
                request,
            });
        }

        Ok(PreparedGangLaunch {
            rank_zero_host,
            hostfile,
            hostfile_contents,
            ranks,
        })
    }

    async fn probe_gang_contexts(
        &self,
        input: &GangLaunchRequest<'_>,
    ) -> Result<HashMap<String, Arc<HostContext>>, JobClientError> {
        let mut contexts = HashMap::new();
        for assignment in &input.admission.assignments {
            if contexts.contains_key(&assignment.host) {
                continue;
            }
            let host = input
                .hosts
                .iter()
                .find(|host| host.name == assignment.host)
                .ok_or_else(|| {
                    gang_invalid(
                        input.submission_id,
                        format!(
                            "rank {} names unknown host {:?}",
                            assignment.rank, assignment.host
                        ),
                    )
                })?;
            let context = self.context(host).await?;
            contexts.insert(host.name.clone(), context);
        }
        Ok(contexts)
    }

    /// Cancels the ranks that had started when a gang launch failed.
    async fn unwind_gang(
        &self,
        hosts: &[Host],
        launched: &[LaunchedGangRank],
        plan: &GangPlan,
    ) -> Option<GangCleanupSummary> {
        if plan.on_worker_exit == OnWorkerExit::Ignore {
            // The one policy that says to leave survivors alone means exactly
            // that, including here.
            return None;
        }
        // Every launched rank is asked at once, one host's after another: each
        // cancel can wait out its grace, so unwinding a wide gang took the
        // sum. The first unresolved rank in launch order names the summary.
        let runs = fanout::host_runs(
            launched
                .iter()
                .map(|rank| (rank.host.as_str(), rank.job_id.as_str())),
        );
        let mut asks = Vec::with_capacity(runs.len());
        for run in runs {
            asks.push(async move {
                let mut answers = Vec::with_capacity(run.len());
                for index in run {
                    let rank = &launched[index];
                    answers.push((
                        index,
                        self.unwind_rank(hosts, &rank.host, &rank.job_id).await,
                    ));
                }
                answers
            });
        }
        let reasons =
            fanout::in_given_order(fanout::buffered(asks, fanout::DEFAULT_PROBE_CONCURRENCY).await);
        let mut summary: Option<GangCleanupSummary> = None;
        for (rank, reason) in launched.iter().zip(reasons) {
            if let Some(mut reason) = reason {
                if let Some(summary) = summary.as_mut() {
                    summary.unresolved = summary.unresolved.saturating_add(1);
                } else {
                    if reason.len() > 4096 {
                        let mut end = 4096;
                        while !reason.is_char_boundary(end) {
                            end -= 1;
                        }
                        reason.truncate(end);
                        reason.push_str(" [truncated]");
                    }
                    summary = Some(GangCleanupSummary {
                        unresolved: 1,
                        first_job_id: rank.job_id.to_string(),
                        reason,
                    });
                }
            }
        }
        summary
    }

    /// Why cancelling one launched rank left it unresolved, or `None`.
    async fn unwind_rank(&self, hosts: &[Host], host_name: &str, id: &JobId) -> Option<String> {
        let Some(host) = hosts.iter().find(|h| h.name == host_name) else {
            return Some("the launch host is no longer available for cancellation".to_owned());
        };
        match self.cancel(host, id, launch::DEFAULT_KILL_GRACE_SECS).await {
            Ok(
                CancelOutcome::Terminated
                | CancelOutcome::Killed
                | CancelOutcome::AlreadyGone
                | CancelOutcome::StaleBoot,
            ) => None,
            Ok(outcome) => Some(format!("cancellation returned {outcome:?}")),
            Err(error) => Some(format!("cancellation failed: {error}")),
        }
    }

    /// Publishes rank 0's mpirun hostfile before any rank launch.
    async fn write_hostfile(
        &self,
        host: &Host,
        path: &str,
        contents: &str,
        submission_id: &str,
    ) -> Result<(), JobClientError> {
        let context = self.context(host).await?;
        let script = hostfile_script(path);
        let command = context
            .wire
            .render_script(&script)
            .map_err(|e| JobClientError::Launch(LaunchError::from(e)))?;
        let outcome = match self
            .transport
            .exec(host, &command, Some(contents.as_bytes()))
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => return Err(hostfile_transport_error(error, host, submission_id)),
        };
        check_hostfile_outcome(&outcome, host, path, submission_id)
    }
}

/// The target script that publishes an immutable hostfile at `path` from
/// stdin.
fn hostfile_script(path: &str) -> Script {
    let directory = path.rsplit_once('/').map_or("", |(dir, _)| dir).to_owned();
    let gang_root = directory
        .rsplit_once('/')
        .map_or_else(|| directory.clone(), |(root, _)| root.to_owned());
    Script::new([
        "sh",
        "-c",
        // The hostfile is an immutable submission artifact. An exclusive
        // temporary plus `ln` prevents a retry with a changed admission
        // from replacing the file a running rank already consumes.
        &format!(
            "set -e; umask 077; \
             if [ -L {root} ] || {{ [ -e {root} ] && [ ! -d {root} ]; }}; then exit 3; fi; \
             mkdir -p {root}; chmod 700 {root}; \
             if [ -L {dir} ] || {{ [ -e {dir} ] && [ ! -d {dir} ]; }}; then exit 3; fi; \
             mkdir -p {dir}; chmod 700 {dir}; \
             tmp={file}.tmp.$$; (set -C; : >\"$tmp\"); \
             cat >\"$tmp\"; chmod 600 \"$tmp\"; \
             if [ -L {file} ]; then rm -f \"$tmp\"; exit 3; fi; \
             if [ -e {file} ]; then \
               cmp -s \"$tmp\" {file} || {{ rm -f \"$tmp\"; exit 3; }}; \
             else \
               if ln \"$tmp\" {file} 2>/dev/null; then :; \
               else cmp -s \"$tmp\" {file} || {{ rm -f \"$tmp\"; exit 3; }}; fi; \
             fi; rm -f \"$tmp\"",
            root = render::sh_quote(&gang_root),
            dir = render::sh_quote(&directory),
            file = render::sh_quote(path)
        ),
    ])
}

/// Classifies a failed hostfile exec: a timeout or post-spawn failure may
/// have published it, anything else is a plain transport failure.
fn hostfile_transport_error(
    error: TransportError,
    host: &Host,
    submission_id: &str,
) -> JobClientError {
    match error {
        error @ TransportError::TimedOut { .. } => JobClientError::LaunchIndeterminate {
            id: submission_id.to_owned(),
            host: host.name.clone(),
            reason: format!("hostfile publication timed out: {error}"),
        },
        // The command started, so the hostfile may be published.
        error @ TransportError::PostSpawnFailed { .. } => JobClientError::LaunchIndeterminate {
            id: submission_id.to_owned(),
            host: host.name.clone(),
            reason: format!("hostfile publication was not confirmed: {error}"),
        },
        error => JobClientError::Transport(error),
    }
}

/// Requires a hostfile publication to have exited zero with its whole
/// response, mapping each other outcome to its typed error.
fn check_hostfile_outcome(
    outcome: &ExecOutcome,
    host: &Host,
    path: &str,
    submission_id: &str,
) -> Result<(), JobClientError> {
    // A transport that delivered the command is not a command that worked:
    // a full disk, a read-only state root or a conflicting retry all come
    // back as a clean exec with a non-zero status.
    if outcome.truncated {
        return Err(JobClientError::LaunchIndeterminate {
            id: submission_id.to_owned(),
            host: host.name.clone(),
            reason: format!("hostfile publication response exceeded the output ceiling at {path}"),
        });
    }
    if outcome.exit.is_none() {
        return Err(JobClientError::LaunchIndeterminate {
            id: submission_id.to_owned(),
            host: host.name.clone(),
            reason: format!("hostfile publication ended without an exit status at {path}"),
        });
    }
    if outcome.exit != Some(0) {
        if outcome.exit == Some(3) {
            return Err(JobClientError::IdempotencyConflict {
                id: submission_id.to_owned(),
                host: host.name.clone(),
                reason: format!(
                    "hostfile at {path} is not compatible: the target already has a different immutable hostfile"
                ),
            });
        }
        return Err(JobClientError::RemoteFailed {
            operation: "gang hostfile".to_owned(),
            host: host.name.clone(),
            exit: outcome.exit.unwrap_or(-1),
            stderr: outcome.stderr.trim().to_owned(),
        });
    }
    Ok(())
}

/// Derives the submission identity retained by the compatibility gang API.
///
/// The scheduled API receives this identity from the token authority. The
/// older direct API has only `gang_id`, so keep one deterministic identity per
/// gang instead of minting a new random id for every rank. The gang id is the
/// direct API's submission boundary: a changed plan reuses the same rank ids
/// and is reported as an idempotency conflict during reconciliation.
fn legacy_gang_submission_id(gang_id: &str, _plan: &GangPlan) -> String {
    token::stable_submission_id("legacy-gang", "gang", gang_id, "legacy-gang-v1")
}

/// Returns the stable job identity for one rank of a gang submission.
fn deterministic_rank_id(submission_id: &str, rank: u32, created_at_ms: u64) -> JobId {
    token::stable_job_id(submission_id, &format!("gang-rank:{rank}"), created_at_ms)
}

/// Supplies a stable ULID timestamp for the legacy gang API.
///
/// That API has no persisted authority record. A deterministic value keeps a
/// retry on the same submission pointed at the same rank ids instead of
/// creating a new identity from the wall clock.
fn legacy_submission_timestamp(submission_id: &str) -> u64 {
    let mut timestamp = 0_u64;
    for byte in submission_id.as_bytes().iter().take(6) {
        timestamp = ((timestamp << 8) | u64::from(*byte)) & token::MAX_ULID_TIMESTAMP_MS;
    }
    timestamp.max(1)
}

/// Checks a persisted gang identity before it reaches any target-side path or
/// shell environment.
fn validate_gang_submission_id(submission_id: &str) -> Result<(), String> {
    if submission_id.is_empty() {
        return Err("submission identity is empty".to_owned());
    }
    if submission_id.len() > token::MAX_AUTHORITY_COMPONENT_BYTES {
        return Err(format!(
            "submission identity is {} bytes, above the {}-byte limit",
            submission_id.len(),
            token::MAX_AUTHORITY_COMPONENT_BYTES
        ));
    }
    if submission_id == "." || submission_id == ".." {
        return Err("submission identity cannot be a path dot component".to_owned());
    }
    if !submission_id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(
            "submission identity must contain only ASCII letters, digits, '-' or '_'".to_owned(),
        );
    }
    Ok(())
}

/// Checks the gang label before it is copied into metadata, environment and
/// template substitutions. It is not a path component, so Unicode and
/// punctuation remain valid; only control records and unbounded input are
/// refused.
fn validate_gang_id(gang_id: &str) -> Result<(), String> {
    if gang_id.is_empty() {
        return Err("gang id is empty".to_owned());
    }
    if gang_id.len() > token::MAX_OWNER_BYTES {
        return Err(format!(
            "gang id is {} bytes, above the {}-byte limit",
            gang_id.len(),
            token::MAX_OWNER_BYTES
        ));
    }
    if gang_id.chars().any(char::is_control) {
        return Err("gang id contains control characters".to_owned());
    }
    Ok(())
}

fn gang_invalid(submission_id: &str, reason: impl Into<String>) -> JobClientError {
    JobClientError::GangLaunchInvalid {
        submission_id: submission_id.to_owned(),
        reason: reason.into(),
    }
}

fn validate_gang_launch_request(input: &GangLaunchRequest<'_>) -> Result<(), JobClientError> {
    validate_gang_submission_id(input.submission_id)
        .map_err(|reason| gang_invalid(input.submission_id, reason))?;
    validate_gang_id(input.gang_id).map_err(|reason| gang_invalid(input.submission_id, reason))?;
    if input.created_at_ms == 0 || input.created_at_ms > token::MAX_ULID_TIMESTAMP_MS {
        return Err(gang_invalid(
            input.submission_id,
            format!(
                "submission creation time {} is outside the valid ULID timestamp range",
                input.created_at_ms
            ),
        ));
    }
    validate_gang_launch_inputs(
        input.hosts,
        input.plan,
        input.admission,
        input.submission_id,
    )?;
    validate_gang_options(input)
}

fn validate_gang_options(input: &GangLaunchRequest<'_>) -> Result<(), JobClientError> {
    let zero_slot = input
        .admission
        .assignments
        .iter()
        .filter(|assignment| assignment.slots == 0);
    if input.options.max_tenants == Some(0) && zero_slot.clone().next().is_some() {
        return Err(gang_invalid(
            input.submission_id,
            "max_tenants = 0 cannot admit a zero-slot rank",
        ));
    }
    let Some(cap) = input.options.max_tenants else {
        return Ok(());
    };
    let mut tenant_counts: HashMap<&str, usize> = HashMap::new();
    for assignment in zero_slot {
        let count = tenant_counts.entry(assignment.host.as_str()).or_default();
        *count = count.saturating_add(1);
        if *count > cap {
            return Err(gang_invalid(
                input.submission_id,
                format!(
                    "host {:?} has {} zero-slot ranks, above max_tenants {}",
                    assignment.host, count, cap
                ),
            ));
        }
    }
    Ok(())
}

fn prepare_gang_rank(
    input: &GangLaunchRequest<'_>,
    assignment: &Assignment,
    host: &Host,
    requirement: &RankRequirement,
    hostfile: &str,
) -> Result<SubmitRequest, JobClientError> {
    let rank_id = deterministic_rank_id(input.submission_id, assignment.rank, input.created_at_ms);
    let mut vars =
        input
            .admission
            .rendezvous(input.gang_id, assignment.rank, input.plan.worker_port_base);
    vars.insert("host".to_owned(), host.name.clone());
    vars.insert("job_id".to_owned(), rank_id.to_string());

    let rendered =
        manifest::render_job(&requirement.job, &input.plan.name, vars).map_err(|error| {
            gang_invalid(
                input.submission_id,
                format!("rank {} cannot be rendered: {error}", assignment.rank),
            )
        })?;
    let mut env = rendered.env;
    input.effective_environment.apply_to(&mut env);
    for (key, value) in input.admission.environment(
        input.gang_id,
        assignment.rank,
        input.plan.worker_port_base,
        (assignment.rank == 0).then_some(hostfile),
    ) {
        env.insert(key, value);
    }

    Ok(SubmitRequest {
        command: rendered.command,
        cwd: rendered.cwd,
        env,
        tag: rendered
            .tag
            .or_else(|| Some(format!("{}-r{}", input.plan.name, assignment.rank))),
        manifest_id: Some(input.plan.name.clone()),
        run_id: input.options.run_id.clone(),
        gang_id: Some(input.gang_id.to_owned()),
        rank: Some(assignment.rank),
        axes: BTreeMap::from([
            ("rank".to_owned(), assignment.rank.to_string()),
            ("role".to_owned(), requirement.role.to_string()),
            // The admitted size may be below the plan's requested worker
            // count when quorum admission is elastic. Persist that placement
            // truth with every rank so a later watch cannot mistake a partial
            // observation for a complete smaller gang.
            (
                "world_size".to_owned(),
                input.admission.world_size.to_string(),
            ),
        ]),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: false,
        slots: assignment.slots,
        log_cap_bytes: input.options.log_cap_bytes,
        memory_max_bytes: input.options.memory_max_bytes,
        allow_degraded: input.options.allow_degraded,
        max_tenants: input.options.max_tenants,
        id: Some(rank_id),
    })
}

/// Validates the complete in-memory gang plan and admission before publishing
/// a hostfile or claiming any rank lease.
fn validate_gang_launch_inputs(
    hosts: &[Host],
    plan: &GangPlan,
    admission: &Admission,
    submission_id: &str,
) -> Result<(), JobClientError> {
    validate_gang_hosts(hosts, submission_id)?;
    let worker_count = validate_gang_plan(plan, submission_id)?;
    let assignment_count =
        validate_gang_admission_shape(plan, admission, worker_count, submission_id)?;
    validate_gang_assignments(hosts, plan, admission, assignment_count, submission_id)
}

fn validate_gang_hosts(hosts: &[Host], submission_id: &str) -> Result<(), JobClientError> {
    if hosts.is_empty() {
        return Err(gang_invalid(submission_id, "host set is empty"));
    }
    let mut host_names = BTreeSet::new();
    for host in hosts {
        if host.name.trim().is_empty()
            || host
                .name
                .chars()
                .any(|character| character.is_control() || character.is_whitespace())
        {
            return Err(gang_invalid(
                submission_id,
                format!(
                    "host name {:?} is empty or contains whitespace or control characters",
                    host.name
                ),
            ));
        }
        if !host_names.insert(host.name.as_str()) {
            return Err(gang_invalid(
                submission_id,
                format!("host name {:?} occurs more than once", host.name),
            ));
        }
    }
    Ok(())
}

fn validate_gang_plan(plan: &GangPlan, submission_id: &str) -> Result<usize, JobClientError> {
    validate_gang_plan_quorum(plan, submission_id)?;
    validate_gang_plan_name(plan, submission_id)?;
    let worker_count = usize::try_from(plan.workers).map_err(|_| {
        gang_invalid(
            submission_id,
            format!("plan worker count {} cannot be represented", plan.workers),
        )
    })?;
    if plan.ranks.len() != worker_count {
        return Err(gang_invalid(
            submission_id,
            format!(
                "plan has {} rank requirements for {} workers",
                plan.ranks.len(),
                plan.workers
            ),
        ));
    }
    validate_gang_rank_requirements(plan, submission_id)?;
    Ok(worker_count)
}

/// Requires at least one worker and a quorum that fits the worker count.
fn validate_gang_plan_quorum(plan: &GangPlan, submission_id: &str) -> Result<(), JobClientError> {
    if plan.workers == 0 {
        return Err(gang_invalid(submission_id, "plan declares zero workers"));
    }
    if plan.min_workers > plan.workers {
        return Err(gang_invalid(
            submission_id,
            format!(
                "plan quorum {} exceeds worker count {}",
                plan.min_workers, plan.workers
            ),
        ));
    }
    Ok(())
}

/// Validates the name used to identify the gang across targets.
fn validate_gang_plan_name(plan: &GangPlan, submission_id: &str) -> Result<(), JobClientError> {
    if plan.name.is_empty()
        || plan.name.len() > token::MAX_OWNER_BYTES
        || plan.name.chars().any(char::is_control)
    {
        return Err(gang_invalid(
            submission_id,
            "plan name is empty, oversized or contains control characters",
        ));
    }
    Ok(())
}

/// Requires ranks in order and reserves the coordinator role for rank zero.
fn validate_gang_rank_requirements(
    plan: &GangPlan,
    submission_id: &str,
) -> Result<(), JobClientError> {
    for (index, requirement) in plan.ranks.iter().enumerate() {
        let expected_rank = u32::try_from(index).unwrap_or(u32::MAX);
        if requirement.rank != expected_rank {
            return Err(gang_invalid(
                submission_id,
                format!(
                    "plan rank requirements are not the complete ordered range 0..{}",
                    plan.workers
                ),
            ));
        }
        let expected_role = if requirement.rank == 0 {
            Role::Coordinator
        } else {
            Role::Worker
        };
        if requirement.role != expected_role {
            return Err(gang_invalid(
                submission_id,
                format!(
                    "plan rank {} has role {}, expected {}",
                    requirement.rank, requirement.role, expected_role
                ),
            ));
        }
    }
    Ok(())
}

fn validate_gang_admission_shape(
    plan: &GangPlan,
    admission: &Admission,
    worker_count: usize,
    submission_id: &str,
) -> Result<usize, JobClientError> {
    let assignment_count = admission.assignments.len();
    validate_gang_admission_world_size(admission, assignment_count, submission_id)?;
    validate_gang_admission_rank_limits(plan, worker_count, assignment_count, submission_id)?;
    validate_gang_admission_peer_count(admission, assignment_count, submission_id)?;
    validate_gang_admission_endpoints(plan, admission, submission_id)?;
    Ok(assignment_count)
}

/// Checks the advertised world size against the number of assignments.
fn validate_gang_admission_world_size(
    admission: &Admission,
    assignment_count: usize,
    submission_id: &str,
) -> Result<(), JobClientError> {
    let expected_world_size = u32::try_from(assignment_count).map_err(|_| {
        gang_invalid(
            submission_id,
            format!("admission has {assignment_count} assignments, above the protocol limit"),
        )
    })?;
    if admission.world_size != expected_world_size {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission world_size {} does not match {} assignments",
                admission.world_size, assignment_count
            ),
        ));
    }
    Ok(())
}

/// Checks the admitted rank count against quorum, plan size, and the parallel cap.
fn validate_gang_admission_rank_limits(
    plan: &GangPlan,
    worker_count: usize,
    assignment_count: usize,
    submission_id: &str,
) -> Result<(), JobClientError> {
    if assignment_count < usize::try_from(plan.min_workers).unwrap_or(usize::MAX) {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission has {} ranks, below quorum {}",
                assignment_count, plan.min_workers
            ),
        ));
    }
    if assignment_count > worker_count {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission has {} ranks, above plan worker count {}",
                assignment_count, plan.workers
            ),
        ));
    }
    if let Some(limit) = plan.max_parallel
        && assignment_count > limit
    {
        return Err(gang_invalid(
            submission_id,
            format!("admission has {assignment_count} ranks, above plan max_parallel {limit}"),
        ));
    }
    Ok(())
}

/// Requires a coordinator assignment and a peer entry per assignment.
fn validate_gang_admission_peer_count(
    admission: &Admission,
    assignment_count: usize,
    submission_id: &str,
) -> Result<(), JobClientError> {
    if admission.assignments.is_empty()
        || !admission
            .assignments
            .iter()
            .any(|assignment| assignment.rank == 0)
    {
        return Err(gang_invalid(
            submission_id,
            "admission has no rank 0 coordinator",
        ));
    }
    if admission.peers.len() != assignment_count {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission has {} peers for {} assignments",
                admission.peers.len(),
                assignment_count
            ),
        ));
    }
    Ok(())
}

/// Validates the coordinator address and port and each advertised peer address.
fn validate_gang_admission_endpoints(
    plan: &GangPlan,
    admission: &Admission,
    submission_id: &str,
) -> Result<(), JobClientError> {
    if unsafe_gang_address(&admission.coord_addr) {
        return Err(gang_invalid(
            submission_id,
            "admission coordinator address is empty or unsafe",
        ));
    }
    if admission.coord_port != plan.coord_port {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission coordinator port {} differs from plan port {}",
                admission.coord_port, plan.coord_port
            ),
        ));
    }
    if admission.peers.iter().any(|peer| unsafe_gang_address(peer)) {
        return Err(gang_invalid(
            submission_id,
            "admission contains an empty or unsafe peer endpoint",
        ));
    }
    Ok(())
}

/// Rejects an empty address or one containing whitespace or control characters.
fn unsafe_gang_address(address: &str) -> bool {
    address.trim().is_empty()
        || address
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
}

fn validate_gang_assignments(
    hosts: &[Host],
    plan: &GangPlan,
    admission: &Admission,
    assignment_count: usize,
    submission_id: &str,
) -> Result<(), JobClientError> {
    let mut ranks = BTreeSet::new();
    let mut local_ranks: HashMap<&str, BTreeSet<u32>> = HashMap::new();
    let mut host_slots: HashMap<&str, u32> = HashMap::new();
    let mut expected_peers = Vec::with_capacity(assignment_count);
    let mut expected_coord_addr = None;
    for (position, assignment) in admission.assignments.iter().enumerate() {
        validate_gang_assignment_rank(
            admission,
            plan,
            position,
            assignment.rank,
            &mut ranks,
            submission_id,
        )?;
        let (host, _requirement, peer, port) =
            gang_assignment_facts(hosts, plan, assignment, submission_id)?;
        record_gang_assignment_load(
            host,
            assignment,
            &mut host_slots,
            &mut local_ranks,
            submission_id,
        )?;
        if assignment.rank == 0 {
            expected_coord_addr = Some(peer.clone());
        }
        expected_peers.push(gang_endpoint(&peer, port));
    }
    validate_contiguous_gang_local_ranks(local_ranks, submission_id)?;
    validate_gang_assignment_endpoints(
        admission,
        expected_coord_addr,
        &expected_peers,
        submission_id,
    )
}

/// Validates rank contiguity, ordering, and uniqueness in the admission.
fn validate_gang_assignment_rank(
    admission: &Admission,
    plan: &GangPlan,
    position: usize,
    rank: u32,
    ranks: &mut BTreeSet<u32>,
    submission_id: &str,
) -> Result<(), JobClientError> {
    if usize::try_from(rank).ok() != Some(position) {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission rank {} is not contiguous: expected rank {position} in world_size {}",
                rank, admission.world_size
            ),
        ));
    }
    if position > 0 && admission.assignments[position - 1].rank >= rank {
        return Err(gang_invalid(
            submission_id,
            "admission assignments are not in rank order",
        ));
    }
    if !ranks.insert(rank) || rank >= plan.workers {
        return Err(gang_invalid(
            submission_id,
            format!("admission rank {rank} is duplicated or outside the plan"),
        ));
    }
    Ok(())
}

/// Accounts for the slots and host-local rank reserved by this assignment.
fn record_gang_assignment_load<'a>(
    host: &'a Host,
    assignment: &Assignment,
    host_slots: &mut HashMap<&'a str, u32>,
    local_ranks: &mut HashMap<&'a str, BTreeSet<u32>>,
    submission_id: &str,
) -> Result<(), JobClientError> {
    let slots = host_slots.entry(host.name.as_str()).or_default();
    let Some(total) = slots.checked_add(assignment.slots) else {
        return Err(gang_invalid(
            submission_id,
            format!("slot total for host {:?} overflowed u32", host.name),
        ));
    };
    *slots = total;
    if total > host.slots {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission assigns {} slot(s) to host {:?}, above capacity {}",
                total, host.name, host.slots
            ),
        ));
    }
    if !local_ranks
        .entry(host.name.as_str())
        .or_default()
        .insert(assignment.local_rank)
    {
        return Err(gang_invalid(
            submission_id,
            format!(
                "host {:?} has duplicate local rank {}",
                host.name, assignment.local_rank
            ),
        ));
    }
    Ok(())
}

/// Requires each host's local ranks to form a contiguous range starting at zero.
fn validate_contiguous_gang_local_ranks(
    local_ranks: HashMap<&str, BTreeSet<u32>>,
    submission_id: &str,
) -> Result<(), JobClientError> {
    for (host_name, ranks) in local_ranks {
        for (expected, actual) in ranks.iter().enumerate() {
            let Some(expected) = u32::try_from(expected).ok() else {
                return Err(gang_invalid(
                    submission_id,
                    format!("host {host_name:?} has too many local ranks"),
                ));
            };
            if *actual != expected {
                return Err(gang_invalid(
                    submission_id,
                    format!("host {host_name:?} has non-contiguous local ranks"),
                ));
            }
        }
    }
    Ok(())
}

/// Compares the coordinator and peer list with the derived assignment endpoints.
fn validate_gang_assignment_endpoints(
    admission: &Admission,
    expected_coord_addr: Option<String>,
    expected_peers: &[String],
    submission_id: &str,
) -> Result<(), JobClientError> {
    if admission.coord_addr != expected_coord_addr.unwrap_or_default() {
        return Err(gang_invalid(
            submission_id,
            "admission coordinator address does not match rank 0's host",
        ));
    }
    if admission.peers.as_slice() != expected_peers {
        return Err(gang_invalid(
            submission_id,
            "admission peer endpoints do not match its assignments",
        ));
    }
    Ok(())
}

fn gang_assignment_facts<'a>(
    hosts: &'a [Host],
    plan: &'a GangPlan,
    assignment: &Assignment,
    submission_id: &str,
) -> Result<(&'a Host, &'a RankRequirement, String, u32), JobClientError> {
    let Some(host) = hosts.iter().find(|host| host.name == assignment.host) else {
        return Err(gang_invalid(
            submission_id,
            format!(
                "rank {} names unknown host {:?}",
                assignment.rank, assignment.host
            ),
        ));
    };
    let Some(requirement) = plan
        .ranks
        .get(usize::try_from(assignment.rank).unwrap_or(usize::MAX))
    else {
        return Err(gang_invalid(
            submission_id,
            format!("rank {} has no plan requirement", assignment.rank),
        ));
    };
    if assignment.slots != requirement.slots {
        return Err(gang_invalid(
            submission_id,
            format!(
                "rank {} requests {} slot(s), but its plan requires {}",
                assignment.rank, assignment.slots, requirement.slots
            ),
        ));
    }
    if assignment.slots > host.slots {
        return Err(gang_invalid(
            submission_id,
            format!(
                "rank {} requests {} slot(s) on host {:?} with capacity {}",
                assignment.rank, assignment.slots, host.name, host.slots
            ),
        ));
    }
    let Some(peer) = gang::peer_address(host) else {
        return Err(gang_invalid(
            submission_id,
            format!("host {:?} has no target-routable peer address", host.name),
        ));
    };
    if peer.trim().is_empty()
        || peer
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
    {
        return Err(gang_invalid(
            submission_id,
            format!("host {:?} has an unsafe peer address", host.name),
        ));
    }
    let Some(port) = plan
        .worker_port_base
        .map_or(Some(u32::from(plan.coord_port)), |base| {
            u32::from(base).checked_add(assignment.local_rank)
        })
    else {
        return Err(gang_invalid(
            submission_id,
            format!(
                "rank {} on host {:?} has a worker port outside u32",
                assignment.rank, host.name
            ),
        ));
    };
    if port > u32::from(u16::MAX) {
        return Err(gang_invalid(
            submission_id,
            format!(
                "rank {} on host {:?} has a worker port {} outside 0..65535",
                assignment.rank, host.name, port
            ),
        ));
    }
    Ok((host, requirement, peer, port))
}

/// Formats the peer endpoint exactly as [`crate::gang::Admission`] does.
/// Keeping this local avoids making the gang module's display helper part of
/// the public API just for input revalidation.
fn gang_endpoint(address: &str, port: u32) -> String {
    let address = address
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(address);
    if address.contains(':') {
        format!("[{address}]:{port}")
    } else {
        format!("{address}:{port}")
    }
}
