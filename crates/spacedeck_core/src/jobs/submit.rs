//! Job submission: workflow guards, leases, deterministic reconciliation and launch.

use std::borrow::Cow;
use std::fmt::Write as _;

use crate::capability::{Capabilities, JobSupport};
use crate::inventory::Host;
use crate::job::{JobId, JobMeta, StateRoot};
use crate::launch;
use crate::launch::LaunchSpec;
use crate::manifest::RenderedCommand;
use crate::transport::TransportError;

use super::{
    ExistingJobState, HostContext, JobClient, JobClientError, SubmitOrigin, SubmitRequest,
};
use crate::workflow::{Context, Response};
use crate::{capability, contract, render, workflow};
use std::collections::BTreeSet;
use std::env;

/// Validates and wraps one workflow submission before the host is contacted.
///
/// The target guard remains authoritative, but rejecting malformed or
/// misattributed context here prevents an invalid request from even reaching a
/// capability probe or a slot/tenant mutation. Shell fragments are represented
/// as `sh -c` argv so their existing shell semantics and stdin environment are
/// preserved inside the workflow-owned descendant supervision.
pub(super) fn prepare_workflow_command(
    host: &Host,
    request: &SubmitRequest,
) -> Result<Option<RenderedCommand>, JobClientError> {
    if request.workflow.is_none() && request.workflow_external_work {
        return Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: "external-work policy requires a workflow context".to_owned(),
        });
    }
    match (&request.workflow, &request.workflow_stage) {
        (None, None) => Ok(None),
        (Some(context), Some(stage)) => {
            wrap_workflow_submission(host, request, context, stage).map(Some)
        }
        (Some(_), None) => Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: "workflow_stage is required when workflow context is set".to_owned(),
        }),
        (None, Some(_)) => Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: "workflow context is required when workflow_stage is set".to_owned(),
        }),
    }
}

/// Validates and wraps a command for a named workflow stage.
fn wrap_workflow_submission(
    host: &Host,
    request: &SubmitRequest,
    context: &Context,
    stage: &str,
) -> Result<RenderedCommand, JobClientError> {
    validate_workflow_submission(host, request, context)?;
    let argv = workflow_submission_argv(host, &request.command)?;
    let guarded = workflow::guarded_argv_with_external_work(
        context,
        stage,
        &argv,
        request.workflow_external_work,
    )
    .map_err(|error| JobClientError::WorkflowInvalid {
        host: host.name.clone(),
        reason: error.to_string(),
    })?;
    Ok(RenderedCommand::Argv(guarded))
}

/// Checks that the workflow context matches the host and requests no slots.
fn validate_workflow_submission(
    host: &Host,
    request: &SubmitRequest,
    context: &Context,
) -> Result<(), JobClientError> {
    context
        .validate()
        .map_err(|error| JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: error.to_string(),
        })?;
    if context.host != host.name {
        return Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: format!(
                "context names host {:?}, selected inventory host is {:?}",
                context.host, host.name
            ),
        });
    }
    if context.state_base != host.state_root {
        return Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: format!(
                "context state_base {:?} does not match the selected host state base {:?}",
                context.state_base, host.state_root
            ),
        });
    }
    if request.slots != 0 {
        return Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: "workflow jobs must request zero slots".to_owned(),
        });
    }
    Ok(())
}

/// Converts a nonempty job command to argv for the workflow supervisor.
fn workflow_submission_argv(
    host: &Host,
    command: &RenderedCommand,
) -> Result<Vec<String>, JobClientError> {
    match command {
        RenderedCommand::Argv(argv) => {
            if argv.is_empty() {
                return Err(JobClientError::WorkflowInvalid {
                    host: host.name.clone(),
                    reason: "workflow command is empty".to_owned(),
                });
            }
            Ok(argv.clone())
        }
        RenderedCommand::Shell(text) => {
            if text.trim().is_empty() {
                return Err(JobClientError::WorkflowInvalid {
                    host: host.name.clone(),
                    reason: "workflow command is empty".to_owned(),
                });
            }
            Ok(vec!["sh".to_owned(), "-c".to_owned(), text.clone()])
        }
    }
}

/// Checks the identity observed by the ordinary capability probe before a
/// guarded launch. The target guard repeats this check under its own lock.
fn check_current_workflow_context(
    host: &Host,
    context: &HostContext,
    request: &SubmitRequest,
) -> Result<(), JobClientError> {
    let Some(workflow) = &request.workflow else {
        return Ok(());
    };
    let machine_id = context.capabilities.machine_id.as_deref();
    if machine_id != Some(workflow.machine_id.as_str()) {
        return Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: format!(
                "context machine_id {:?} does not match the current target identity {:?}",
                workflow.machine_id, machine_id
            ),
        });
    }
    let boot_id = context.capabilities.boot_id.as_deref();
    if boot_id != Some(workflow.boot_id.as_str()) {
        return Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: format!(
                "context boot_id {:?} does not match the current target boot {:?}",
                workflow.boot_id, boot_id
            ),
        });
    }
    Ok(())
}

/// Verifies the target's positive quiescence proof after workflow fencing.
pub(super) fn workflow_fence_confirmed(response: &Response) -> Result<(), String> {
    let lease = response
        .lease
        .as_ref()
        .ok_or_else(|| "fence response omitted the retained lease".to_owned())?;
    if lease.state != "fenced" {
        return Err(format!(
            "fence response reported lease state {:?}",
            lease.state
        ));
    }
    if let Some(stage) = lease
        .stages
        .iter()
        .find(|stage| matches!(stage.state.as_str(), "launching" | "running" | "uncertain"))
    {
        return Err(format!(
            "fenced lease still reports stage {:?} in state {:?}",
            stage.stage_id, stage.state
        ));
    }
    Ok(())
}

impl JobClient<'_> {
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
        self.submit_with_origin(host, request)
            .await
            .map(|(id, _)| id)
    }

    /// Submits one job and records whether this invocation created its target
    /// record. Gang rollback must cancel only records it owns: a concurrent
    /// retry can reconcile an already-created rank successfully.
    pub(crate) async fn submit_with_origin(
        &self,
        host: &Host,
        request: &SubmitRequest,
    ) -> Result<(JobId, SubmitOrigin), JobClientError> {
        let effective_request = match prepare_workflow_command(host, request)? {
            Some(command) => {
                let mut request = request.clone();
                request.command = command;
                Cow::Owned(request)
            }
            None => Cow::Borrowed(request),
        };
        let context = self.context(host).await?;
        check_current_workflow_context(host, &context, &effective_request)?;
        Self::check_job_support(host, &context, &effective_request)?;

        let id = effective_request.id.clone().unwrap_or_else(JobId::mint);
        if effective_request.id.is_some() {
            match self.existing_job_state(host, &context, &id).await? {
                ExistingJobState::Absent => {}
                ExistingJobState::Present => {
                    let expected =
                        Self::launch_spec(&context, host, &id, &effective_request, Vec::new());
                    return self
                        .reconcile_existing_submission(
                            host,
                            &context,
                            &id,
                            &expected,
                            expected_slot_count(&effective_request),
                        )
                        .await
                        .map(|id| (id, SubmitOrigin::Existing));
                }
                ExistingJobState::Indeterminate { reason } => {
                    return Err(JobClientError::LaunchIndeterminate {
                        id: id.to_string(),
                        host: host.name.clone(),
                        reason,
                    });
                }
            }
        }
        let lease_claim = self
            .claim_submission_leases(&context, host, &id, &effective_request)
            .await?;
        let slots = match lease_claim {
            SlotClaim::Claimed(slots) => slots,
            SlotClaim::Existing => {
                // Another caller won the target-side id gate. It has not
                // necessarily published metadata yet, so reconcile the
                // existing identity and preserve an indeterminate outcome
                // instead of acquiring a second GPU lease.
                let expected =
                    Self::launch_spec(&context, host, &id, &effective_request, Vec::new());
                return self
                    .reconcile_existing_submission(
                        host,
                        &context,
                        &id,
                        &expected,
                        expected_slot_count(&effective_request),
                    )
                    .await
                    .map(|id| (id, SubmitOrigin::Existing));
            }
        };
        let spec = Self::launch_spec(&context, host, &id, &effective_request, slots.clone());
        self.launch_submission(host, &context, &id, &slots, &spec)
            .await
    }

    /// Probes whether a deterministic job id already has a target-side job
    /// directory, without claiming leases or launching. Coordinated gang
    /// retries use it to find ranks whose target acknowledgement was never
    /// recorded, before any missing peer can launch.
    pub(crate) async fn deterministic_job_state(
        &self,
        host: &Host,
        id: &JobId,
    ) -> Result<ExistingJobState, JobClientError> {
        let context = self.context(host).await?;
        self.existing_job_state(host, &context, id).await
    }

    /// Reads the target-side job directory marker before acquiring another
    /// lease for a deterministic retry. A marker without complete metadata is
    /// deliberately indeterminate: a retry must not create a second job while
    /// trying to repair the first one.
    pub(super) async fn existing_job_state(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
    ) -> Result<ExistingJobState, JobClientError> {
        let script = super::meta::existing_job_probe_script(&context.state_root, id);
        let out = match self
            .exec(host, context, "job identity probe", &script, None)
            .await
        {
            Ok(out) => out,
            Err(error) => {
                return Ok(ExistingJobState::Indeterminate {
                    reason: format!("job identity probe failed: {error}"),
                });
            }
        };
        let mut result = None;
        for line in out.lines() {
            let line = line.trim();
            let value = line.strip_prefix("result=").ok_or_else(|| {
                JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: "job identity probe returned a malformed answer".to_owned(),
                }
            })?;
            if result.replace(value).is_some() {
                return Ok(ExistingJobState::Indeterminate {
                    reason: "job identity probe returned duplicate results".to_owned(),
                });
            }
        }
        match result {
            Some("absent") => Ok(ExistingJobState::Absent),
            Some("present") => Ok(ExistingJobState::Present),
            Some("indeterminate") | None => Ok(ExistingJobState::Indeterminate {
                reason: "job identity probe could not establish directory ownership".to_owned(),
            }),
            Some(other) => Ok(ExistingJobState::Indeterminate {
                reason: format!("job identity probe returned unknown result {other:?}"),
            }),
        }
    }

    /// Confirms that an existing deterministic id belongs to this exact
    /// submission. A matching id alone is not enough: explicit ids remain a
    /// public API and changed commands must be reported as a conflict.
    async fn reconcile_existing_submission(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
        expected: &LaunchSpec,
        expected_slots: usize,
    ) -> Result<JobId, JobClientError> {
        let meta = match self.meta(host, id).await {
            Ok(meta) => meta,
            Err(JobClientError::NoSuchJob { .. }) => {
                return Err(JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: "job directory exists but its metadata is not published".to_owned(),
                });
            }
            Err(error) => return Err(error),
        };
        if !metadata_matches(&meta, &expected.meta, expected_slots) {
            return Err(JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "job metadata differs from the deterministic retry".to_owned(),
            });
        }
        let command = Self::existing_command(context, id);
        let actual = match self
            .exec(host, context, "job identity command", &command, None)
            .await
        {
            Ok(actual) => actual,
            Err(error) => {
                return Err(JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: format!("existing job command could not be reconciled: {error}"),
                });
            }
        };
        let expected_command = command_record(&expected.command).map_err(|error| {
            JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: format!("submission command could not be encoded: {error}"),
            }
        })?;
        if actual.trim_end() != expected_command {
            return Err(JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "job command differs from the deterministic retry".to_owned(),
            });
        }
        // `meta.json` intentionally does not carry the working directory or
        // the private environment. The launch scripts do, so compare the
        // target's complete launch material before treating an explicit-id
        // retry as the same submission. Reusing only the command and metadata
        // would accept a retry that silently runs with different inputs.
        let expected_env = launch::env_payload(&expected.env).map_err(|error| {
            JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: format!("submission environment could not be encoded: {error}"),
            }
        })?;
        let actual_env = self
            .existing_file(host, context, id, "env", "job identity environment")
            .await?;
        if actual_env.as_bytes() != expected_env {
            return Err(JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "job environment differs from the deterministic retry".to_owned(),
            });
        }

        let (expected_payload, expected_supervisor) = reconciliation_scripts(expected, &meta.slots)
            .map_err(|reason| JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason,
            })?;
        let actual_payload = self
            .existing_file(host, context, id, "payload.sh", "job identity payload")
            .await?;
        if actual_payload != expected_payload {
            return Err(JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason:
                    "job working directory or payload policy differs from the deterministic retry"
                        .to_owned(),
            });
        }
        let actual_supervisor = self
            .existing_file(
                host,
                context,
                id,
                "supervisor.sh",
                "job identity supervisor",
            )
            .await?;
        if actual_supervisor != expected_supervisor {
            return Err(JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "job supervision policy differs from the deterministic retry".to_owned(),
            });
        }
        Ok(id.clone())
    }

    fn existing_command(context: &HostContext, id: &JobId) -> String {
        let command_path = format!("{}/cmd", context.state_root.job_dir(id));
        format!("cat -- {}", render::sh_quote(&command_path))
    }

    /// Reads one immutable launch file while preserving the distinction
    /// between a proven mismatch and a target that cannot be reconciled.
    async fn existing_file(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
        name: &str,
        operation: &str,
    ) -> Result<String, JobClientError> {
        let path = format!("{}/{}", context.state_root.job_dir(id), name);
        self.exec(
            host,
            context,
            operation,
            &format!("cat -- {}", render::sh_quote(&path)),
            None,
        )
        .await
        .map_err(|error| JobClientError::LaunchIndeterminate {
            id: id.to_string(),
            host: host.name.clone(),
            reason: format!("existing job {name} could not be reconciled: {error}"),
        })
    }

    pub(super) fn check_job_support(
        host: &Host,
        context: &HostContext,
        request: &SubmitRequest,
    ) -> Result<(), JobClientError> {
        match context.capabilities.job_support() {
            JobSupport::Supported => Ok(()),
            JobSupport::Degraded if request.allow_degraded => Ok(()),
            JobSupport::Degraded => Err(JobClientError::JobsDegraded {
                host: host.name.clone(),
                reason: Self::job_degraded_reason(&context.capabilities),
            }),
            JobSupport::Unsupported => Err(JobClientError::JobsUnsupported {
                host: host.name.clone(),
                // The deciding finding, not `warnings().first()`: the report
                // order puts the GPU tool first and includes degraded findings.
                reason: context
                    .capabilities
                    .job_unsupported_reason()
                    .unwrap_or("no setsid")
                    .to_owned(),
            }),
        }
    }

    /// Names every measured degradation that made a submit require consent.
    ///
    /// `JobSupport` intentionally remains a small wire enum, so the details
    /// stay in the capability facts. Keep both findings when a host has both:
    /// the caller needs to know that allowing the weaker launch still leaves
    /// liveness status unavailable without Python 3.
    fn job_degraded_reason(capabilities: &Capabilities) -> String {
        let mut reasons = Vec::new();
        if !capabilities.setsid_wait {
            reasons.push("setsid cannot wait, so an exit code is recovered indirectly");
        }
        if capabilities.lacks("python3") {
            reasons.push(capability::PYTHON3_LIVENESS_WARNING);
        }
        if reasons.is_empty() {
            // `JobSupport::Degraded` currently has exactly the two branches
            // above. Keep a stable answer if a future branch is added before
            // its user-facing wording reaches this match.
            "job capability probe reported degraded support".to_owned()
        } else {
            reasons.join("; ")
        }
    }

    /// Claims every lease required by one submit, with target responses kept
    /// separate from launch publication so an ambiguous claim cannot be
    /// mistaken for a launch refusal.
    async fn claim_submission_leases(
        &self,
        context: &HostContext,
        host: &Host,
        id: &JobId,
        request: &SubmitRequest,
    ) -> Result<SlotClaim, JobClientError> {
        if request.slots == 0 {
            let Some(cap) = request.max_tenants else {
                return Ok(SlotClaim::Claimed(Vec::new()));
            };
            return match self.claim_tenant(context, host, id, cap).await? {
                TenantClaim::Claimed { lease } => Ok(SlotClaim::Claimed(vec![lease])),
                TenantClaim::Full { running } => Err(JobClientError::TooManyTenants {
                    host: host.name.clone(),
                    running,
                    cap,
                }),
            };
        }

        let policy = self.capacity_policy(host).await;
        let capacity = policy.effective;
        let out = match self
            .exec(
                host,
                context,
                "slot claim",
                &launch::claim_slots_script(&context.state_root, id, request.slots, capacity),
                None,
            )
            .await
        {
            Ok(out) => out,
            Err(error) if launch_not_started(&error) => return Err(error),
            Err(error) => {
                return Err(JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: format!("slot claim: {error}"),
                });
            }
        };
        match parse_slot_claim(&out, &context.state_root, request.slots, capacity) {
            Ok(Some(claim)) => Ok(claim),
            Ok(None) => Err(JobClientError::NoCapacity {
                host: host.name.clone(),
                wanted: request.slots,
            }),
            Err(reason) => Err(JobClientError::LaunchIndeterminate {
                id: id.to_string(),
                host: host.name.clone(),
                reason: format!("slot claim response: {reason}"),
            }),
        }
    }

    pub(super) fn launch_spec(
        context: &HostContext,
        host: &Host,
        id: &JobId,
        request: &SubmitRequest,
        slots: Vec<String>,
    ) -> LaunchSpec {
        let mut spec = LaunchSpec::new(
            context.state_root.clone(),
            id.clone(),
            request.command.clone(),
            JobMeta {
                schema: contract::SCHEMA.to_owned(),
                job_id: id.clone(),
                manifest_id: request.manifest_id.clone(),
                run_id: None,
                gang_id: request.gang_id.clone(),
                rank: request.rank,
                tag: request.tag.clone(),
                host: host.name.clone(),
                owner: env::var("USER").unwrap_or_default(),
                submitted_at: super::clock::now_rfc3339(),
                slots,
                log_cap_bytes: request.log_cap_bytes,
                axes: request.axes.clone(),
                workflow: request.workflow.clone(),
                workflow_stage: request.workflow_stage.clone(),
                workflow_external_work: request
                    .workflow
                    .as_ref()
                    .map(|_| request.workflow_external_work),
            },
        );
        if let Some(run_id) = request.run_id.clone() {
            spec = spec.with_run_id(run_id);
        }
        spec.cwd.clone_from(&request.cwd);
        spec.env.clone_from(&request.env);
        spec.log_cap_bytes = request.log_cap_bytes;
        spec.memory_max_bytes = request.memory_max_bytes;
        spec.setsid_wait = context.capabilities.setsid_wait;
        spec.path.clone_from(&host.path);
        if let Some(flag @ ("-d" | "-D")) = context.capabilities.base64_decode_flag.as_deref() {
            (*flag).clone_into(&mut spec.base64_decode_flag);
        }
        spec
    }

    async fn launch_submission(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
        slots: &[String],
        spec: &LaunchSpec,
    ) -> Result<(JobId, SubmitOrigin), JobClientError> {
        let rendered = match launch::launch(spec) {
            Ok(rendered) => rendered,
            Err(error) => {
                // No remote command was sent. The lease owner is ours and can
                // be returned immediately.
                self.release_leases(host, context, id, slots).await;
                return Err(JobClientError::Launch(error));
            }
        };
        match self
            .exec(
                host,
                context,
                "launch",
                &rendered.script,
                Some(&rendered.stdin),
            )
            .await
        {
            Ok(stdout) => {
                Self::parse_launch_ack(host, id, &stdout).map(|id| (id, SubmitOrigin::Created))
            }
            Err(JobClientError::RemoteFailed {
                exit: launch::MEMORY_LIMIT_UNAVAILABLE_EXIT,
                stderr,
                ..
            }) if stderr.contains(launch::MEMORY_LIMIT_UNAVAILABLE_MARKER) => {
                // The launch script refused before creating the job directory.
                self.release_leases(host, context, id, slots).await;
                Err(JobClientError::MemoryLimitUnavailable {
                    host: host.name.clone(),
                })
            }
            Err(error) if launch_not_started(&error) => {
                // These variants prove that the command did not reach a
                // running target-side shell. Return capacity to avoid a leak.
                self.release_leases(host, context, id, slots).await;
                Err(error)
            }
            Err(JobClientError::RemoteFailed { exit: 125, .. }) => {
                // The launch script uses 125 for an existing job directory.
                // Reconcile its immutable record before accepting a retry. Do
                // not release them until reconciliation proves that this
                // invocation's claim can be distinguished from the existing
                // job's leases.
                match self
                    .reconcile_existing_submission(host, context, id, spec, slots.len())
                    .await
                {
                    Ok(id) => {
                        self.release_leases(host, context, &id, slots).await;
                        Ok((id, SubmitOrigin::Existing))
                    }
                    Err(error) => {
                        // This invocation did not create the directory: the
                        // launch script returned 125 only after the atomic
                        // mkdir lost to an existing owner. Its lease paths
                        // are therefore distinct from the owner's paths and
                        // can be returned even when the winner has not
                        // published metadata yet. Keeping them here would
                        // strand capacity until a manual reclaim, while a
                        // retry would still be unable to distinguish the
                        // winner by id alone.
                        self.release_leases(host, context, id, slots).await;
                        Err(error)
                    }
                }
            }
            Err(error) => {
                // A command failure, timeout, or channel close may have arrived
                // after the target created the job. Releasing here would let a
                // retry double-launch while the old job still owns capacity.
                Err(JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: error.to_string(),
                })
            }
        }
    }

    fn parse_launch_ack(host: &Host, id: &JobId, stdout: &str) -> Result<JobId, JobClientError> {
        let mut acknowledged = false;
        for line in stdout.lines() {
            let line = line.trim();
            if line == "launch=indeterminate" {
                return Err(JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: "the target did not publish controller readiness".to_owned(),
                });
            }
            if let Some(found) = line.strip_prefix("job_id=") {
                if found != id.as_str() || acknowledged {
                    return Err(JobClientError::LaunchIndeterminate {
                        id: id.to_string(),
                        host: host.name.clone(),
                        reason: "the launch acknowledgement was malformed".to_owned(),
                    });
                }
                acknowledged = true;
                continue;
            }
            return Err(JobClientError::LaunchIndeterminate {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "the launch acknowledgement was malformed".to_owned(),
            });
        }
        if !acknowledged {
            return Err(JobClientError::LaunchIndeterminate {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "the launch acknowledgement was incomplete".to_owned(),
            });
        }
        Ok(id.clone())
    }

    /// Acquires a target-side zero-slot tenant reservation under a bounded
    /// lock. Polling is deliberately absent: the target reservation is the
    /// admission fact, so two independent clients cannot both pass a snapshot.
    async fn claim_tenant(
        &self,
        context: &HostContext,
        host: &Host,
        id: &JobId,
        cap: usize,
    ) -> Result<TenantClaim, JobClientError> {
        let lease = tenant_lease_path(&context.state_root);
        let out = match self
            .exec(
                host,
                context,
                "tenant lease",
                &tenant_claim_script(&context.state_root, id, cap),
                None,
            )
            .await
        {
            Ok(out) => out,
            Err(error) if launch_not_started(&error) => return Err(error),
            Err(_error) => {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            }
        };
        parse_tenant_claim(&out, &lease, host, cap)
    }

    /// Releases all target-side leases held by `id`, best effort.
    async fn release_leases(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
        slots: &[String],
    ) {
        if slots.is_empty() {
            return;
        }
        let give_back = release_script(&context.state_root, slots, id);
        let _ = self
            .exec(host, context, "lease release", &give_back, None)
            .await;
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
    /// [`JobClientError::Transport`] or [`JobClientError::LaunchIndeterminate`]
    /// when the target cannot establish that an owner process group is absent,
    /// and any error of [`Self::meta`] other than
    /// [`JobClientError::NoSuchJob`] when the job's slots cannot be learned.
    pub async fn reclaim_lost(&self, host: &Host, id: &JobId) -> Result<usize, JobClientError> {
        let context = self.context(host).await?;
        // Only a record the target says is not there means there is nothing to
        // reclaim. An unreachable host or an unreadable record is a reclaim
        // that did not happen, and reporting it as zero leases freed hides a
        // host that is still losing capacity.
        let meta = match self.meta(host, id).await {
            Ok(meta) => meta,
            Err(JobClientError::NoSuchJob { .. }) => return Ok(0),
            Err(error) => return Err(error),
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
            match launch::parse_reclaim(&out) {
                launch::Reclaim::Reclaimed => reclaimed += 1,
                launch::Reclaim::OwnerUnknown => {
                    return Err(JobClientError::LaunchIndeterminate {
                        id: id.to_string(),
                        host: host.name.clone(),
                        reason: "the target could not establish owner process-group absence; the lease remains held".to_owned(),
                    });
                }
                launch::Reclaim::Absent
                | launch::Reclaim::NotOwner
                | launch::Reclaim::NotLost
                | launch::Reclaim::OwnerAlive
                | launch::Reclaim::Raced => {}
            }
        }
        Ok(reclaimed)
    }
}

/// A script that hands a set of leases back.
///
/// A zero-slot tenant reservation is shared by every retry of one explicit
/// job id. If the target job directory already exists, that directory is the
/// winner's claim even when its metadata is still being published. Retaining
/// the tenant lease in that case prevents a losing retry from opening the cap
/// while the winner is live.
pub(super) fn release_script(state_root: &StateRoot, slots: &[String], id: &JobId) -> String {
    use std::fmt::Write as _;

    use crate::render;

    let mut s = String::new();
    let _ = writeln!(s, "SD_JOB={}", render::sh_quote(id.as_str()));
    let _ = writeln!(
        s,
        "SD_TENANTS={}",
        render::sh_quote(&tenant_lease_path(state_root))
    );
    let _ = writeln!(
        s,
        "SD_JOB_DIR={}",
        render::sh_quote(&state_root.job_dir(id))
    );
    let _ = writeln!(
        s,
        "SD_CLAIM={}",
        render::sh_quote(&format!("{}/claims/{id}", state_root.path()))
    );
    for slot in slots {
        let quoted = render::sh_quote(slot);
        let _ = writeln!(
            s,
            "if [ {quoted} = \"$SD_TENANTS\" ] && [ -d \"$SD_JOB_DIR\" ]; then :; else"
        );
        let _ = writeln!(s, "  rmdir {quoted}/\"$SD_JOB\" 2>/dev/null || true");
        let _ = writeln!(s, "  rmdir {quoted} 2>/dev/null || true");
        let _ = writeln!(s, "fi");
    }
    // A pre-launch failure has no job directory and therefore owns the id
    // claim. Once a job directory exists, keep the claim for its supervisor;
    // removing it from a losing retry would let a third caller reserve another
    // GPU while the winner is still being reconciled.
    let _ = writeln!(
        s,
        "if [ ! -d \"$SD_JOB_DIR\" ]; then rmdir \"$SD_CLAIM\" 2>/dev/null || true; fi"
    );
    s
}

/// A tenant reservation result. The reservation path itself is stable for the
/// whole host and is recorded as one of the job's lease paths.
#[derive(Debug, Clone, PartialEq, Eq)]
enum TenantClaim {
    Claimed { lease: String },
    Full { running: usize },
}

/// Result of the target-side id gate and slot claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SlotClaim {
    /// This caller owns the returned slot paths.
    Claimed(Vec<String>),
    /// Another caller already owns this deterministic id.
    Existing,
}

/// Number of lease paths a request records in `meta.json`.
fn expected_slot_count(request: &SubmitRequest) -> usize {
    if request.slots == 0 {
        usize::from(request.max_tenants.is_some())
    } else {
        usize::try_from(request.slots).unwrap_or(usize::MAX)
    }
}

/// Compares the immutable metadata of a deterministic retry.
///
/// `owner`, `submitted_at` and exact lease paths are intentionally excluded:
/// the first two are client-local facts and target lease selection is allowed
/// to differ after a reconciliation. The command is checked separately by
/// `reconcile_existing_submission`.
pub(super) fn metadata_matches(meta: &JobMeta, expected: &JobMeta, expected_slots: usize) -> bool {
    meta.schema == expected.schema
        && meta.job_id == expected.job_id
        && meta.manifest_id == expected.manifest_id
        && meta.run_id == expected.run_id
        && meta.gang_id == expected.gang_id
        && meta.rank == expected.rank
        && meta.tag == expected.tag
        && meta.host == expected.host
        && meta.slots.len() == expected_slots
        && meta.log_cap_bytes == expected.log_cap_bytes
        && meta.axes == expected.axes
        && meta.workflow == expected.workflow
        && meta.workflow_stage == expected.workflow_stage
        && meta.workflow_external_work == expected.workflow_external_work
}

/// Encodes the command record exactly as [`launch`] writes it to `cmd`.
///
/// `RenderedCommand` intentionally remains an internal, non-serialized model
/// type. Its two variants use different JSON shapes on disk, so comparing the
/// same record here keeps deterministic retry reconciliation aligned with the
/// launch script without widening that public type's serialization contract.
fn command_record(command: &RenderedCommand) -> Result<String, serde_json::Error> {
    launch::command_record(command)
}

/// Renders the immutable target-side scripts used to reconcile a deterministic
/// retry. The metadata's lease paths come from the existing record: they are
/// part of the supervisor script, but a retry has not acquired a second lease.
fn reconciliation_scripts(
    expected: &LaunchSpec,
    slots: &[String],
) -> Result<(String, String), String> {
    let mut comparison = expected.clone();
    comparison.meta.slots = slots.to_vec();
    let rendered = launch::launch(&comparison).map_err(|error| error.to_string())?;
    let terminator = format!("SPACEDECK_EOF_{}", &comparison.job_id.as_str()[3..]);
    let payload =
        extract_launch_heredoc(&rendered.script, "cat >\"$SD_DIR/payload.sh\"", &terminator)
            .ok_or_else(|| "generated launch is missing its payload script".to_owned())?;
    let supervisor = extract_launch_heredoc(
        &rendered.script,
        "cat >\"$SD_DIR/supervisor.sh\"",
        &terminator,
    )
    .ok_or_else(|| "generated launch is missing its supervisor script".to_owned())?;
    Ok((payload, supervisor))
}

/// Extracts one quoted here-document body from a generated launch script.
fn extract_launch_heredoc(script: &str, marker_prefix: &str, terminator: &str) -> Option<String> {
    let marker = format!("{marker_prefix} <<'{terminator}'\n");
    let body = script.split_once(&marker)?.1;
    let end = format!("\n{terminator}\n");
    let body = body.split_once(&end)?.0;
    Some(format!("{body}\n"))
}

/// Parses and authenticates the slot paths returned by the target claim.
///
/// The target emits paths derived from its own state root, but the response is
/// still untrusted input at this boundary. Only the exact indexed paths that
/// this request could have claimed are handed to the release script. A
/// malformed successful response remains indeterminate so a caller never
/// releases a path it did not prove to own. `None` is an insufficient-capacity
/// answer; `Some(SlotClaim::Existing)` means another caller owns this id gate.
pub(super) fn parse_slot_claim(
    stdout: &str,
    state_root: &StateRoot,
    wanted: u32,
    capacity: u32,
) -> Result<Option<SlotClaim>, &'static str> {
    let SlotClaimFields {
        result,
        slots,
        held,
    } = read_slot_claim_fields(stdout)?;
    match result {
        Some("insufficient") => insufficient_slots(&slots, held, capacity),
        Some("claimed") => claimed_slots(slots, held, wanted, state_root, capacity),
        Some("existing") if slots.is_empty() && held.is_none() => Ok(Some(SlotClaim::Existing)),
        Some(_) => Err("unknown slot-claim result"),
        None => Err("slot-claim response has no result"),
    }
}

/// Accepts an `insufficient` answer carrying no slots and a valid held count.
fn insufficient_slots(
    slots: &[String],
    held: Option<&str>,
    capacity: u32,
) -> Result<Option<SlotClaim>, &'static str> {
    if !slots.is_empty() {
        return Err("insufficient response contains slot fields");
    }
    validate_held_count(held, capacity)?;
    Ok(None)
}

/// Accepts a `claimed` answer carrying exactly `wanted` valid slots and no
/// held count.
fn claimed_slots(
    slots: Vec<String>,
    held: Option<&str>,
    wanted: u32,
    state_root: &StateRoot,
    capacity: u32,
) -> Result<Option<SlotClaim>, &'static str> {
    if held.is_some() || slots.len() != usize::try_from(wanted).unwrap_or(usize::MAX) {
        return Err("claimed response has the wrong slot count");
    }
    validate_claimed_slots(&slots, state_root, capacity)?;
    Ok(Some(SlotClaim::Claimed(slots)))
}

/// Requires an insufficient-capacity answer to carry a held count within
/// `capacity`.
fn validate_held_count(held: Option<&str>, capacity: u32) -> Result<(), &'static str> {
    let Some(value) = held else {
        return Err("insufficient response has no held count");
    };
    let count = value
        .parse::<u32>()
        .map_err(|_| "insufficient response has an invalid held count")?;
    if count > capacity {
        return Err("insufficient response has an out-of-range held count");
    }
    Ok(())
}

/// The raw fields of a slot-claim response.
struct SlotClaimFields<'a> {
    /// The single `result=` value, if any.
    result: Option<&'a str>,
    /// Every `slot=` value, in order.
    slots: Vec<String>,
    /// The single `held=` value, if any.
    held: Option<&'a str>,
}

/// Splits a slot-claim response into its fields, refusing duplicate and
/// unknown ones.
fn read_slot_claim_fields(stdout: &str) -> Result<SlotClaimFields<'_>, &'static str> {
    let mut result = None;
    let mut slots = Vec::new();
    let mut held = None;
    for line in stdout.lines() {
        let line = line.trim();
        if let Some(value) = line.strip_prefix("result=") {
            if result.replace(value).is_some() {
                return Err("duplicate result field");
            }
        } else if let Some(value) = line.strip_prefix("slot=") {
            slots.push(value.to_owned());
        } else if let Some(value) = line.strip_prefix("held=") {
            if held.replace(value).is_some() {
                return Err("duplicate held field");
            }
        } else {
            return Err("unknown slot-claim field");
        }
    }
    Ok(SlotClaimFields {
        result,
        slots,
        held,
    })
}

/// Requires every claimed slot to be a distinct, canonical, in-range index
/// below this state root.
fn validate_claimed_slots(
    slots: &[String],
    state_root: &StateRoot,
    capacity: u32,
) -> Result<(), &'static str> {
    let prefix = format!("{}/slots/", state_root.path());
    let mut seen = BTreeSet::new();
    for slot in slots {
        let Some(index) = slot.strip_prefix(&prefix) else {
            return Err("claimed response contains an invalid or duplicate slot");
        };
        let Ok(parsed) = index.parse::<u32>() else {
            return Err("claimed response contains an invalid or duplicate slot");
        };
        if parsed.to_string() != index || parsed >= capacity || !seen.insert(slot) {
            return Err("claimed response contains an invalid or duplicate slot");
        }
    }
    Ok(())
}

/// The shared parent for zero-slot tenant reservations.
pub(super) fn tenant_lease_path(state_root: &StateRoot) -> String {
    format!("{}/tenants", state_root.path())
}

/// A target-side bounded tenant reservation.
fn tenant_claim_script(state_root: &StateRoot, id: &JobId, cap: usize) -> String {
    let mut s = String::new();
    let root = tenant_lease_path(state_root);
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_TROOT={}", render::sh_quote(&root));
    let _ = writeln!(s, "SD_JOB={}", render::sh_quote(id.as_str()));
    let _ = writeln!(s, "SD_CAP={cap}");
    let _ = writeln!(s, "SD_LOCK=\"$SD_TROOT/.lock\"");
    let _ = writeln!(s, "SD_LEASE=\"$SD_TROOT/$SD_JOB\"");
    let _ = writeln!(s, "SD_LOCK_OWNED=0");
    let _ = writeln!(s, "sd_cleanup() {{");
    let _ = writeln!(s, "  trap - 0 1 2 3 15");
    let _ = writeln!(s, "  if [ \"$SD_LOCK_OWNED\" -eq 1 ]; then");
    let _ = writeln!(s, "    SD_LOCK_OWNED=0");
    let _ = writeln!(s, "    rmdir \"$SD_LOCK\" 2>/dev/null || :");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "}}");
    let _ = writeln!(s, "trap 'sd_cleanup' 0");
    let _ = writeln!(s, "trap 'exit 129' 1");
    let _ = writeln!(s, "trap 'exit 130' 2");
    let _ = writeln!(s, "trap 'exit 131' 3");
    let _ = writeln!(s, "trap 'exit 143' 15");
    let _ = writeln!(
        s,
        "sd_indeterminate() {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "[ -L \"$SD_TROOT\" ] && sd_indeterminate || :");
    let _ = writeln!(
        s,
        "[ -e \"$SD_TROOT\" ] && [ ! -d \"$SD_TROOT\" ] && sd_indeterminate || :"
    );
    let _ = writeln!(s, "mkdir -p \"$SD_TROOT\" 2>/dev/null || sd_indeterminate");
    let _ = writeln!(s, "chmod 700 \"$SD_TROOT\" 2>/dev/null || sd_indeterminate");
    let _ = writeln!(s, "[ -L \"$SD_LEASE\" ] && sd_indeterminate || :");
    // The lock is intentionally never stolen. A stale lock needs target-side
    // reconciliation; treating its age as proof of death would let two
    // submitters exceed the cap.
    let _ = writeln!(s, "SD_TRIES=0");
    let _ = writeln!(s, "while ! mkdir \"$SD_LOCK\" 2>/dev/null; do");
    let _ = writeln!(s, "  SD_TRIES=$((SD_TRIES + 1))");
    let _ = writeln!(s, "  [ \"$SD_TRIES\" -lt 6 ] || sd_indeterminate");
    let _ = writeln!(s, "  sleep 1");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "SD_LOCK_OWNED=1");
    let _ = writeln!(s, "chmod 700 \"$SD_LOCK\" 2>/dev/null || sd_indeterminate");
    // Re-submitting an already admitted id is idempotent and does not consume a
    // second tenant slot.
    let _ = writeln!(
        s,
        "if [ -d \"$SD_LEASE\" ] && [ ! -L \"$SD_LEASE\" ]; then chmod 700 \"$SD_LEASE\" 2>/dev/null || sd_indeterminate; command -v sync >/dev/null 2>&1 && sync 2>/dev/null || sd_indeterminate; printf 'result=claimed\\nrunning=existing\\n'; exit 0; fi"
    );
    let _ = writeln!(s, "SD_RUNNING=0");
    let _ = writeln!(s, "for SD_C in \"$SD_TROOT/\"*; do");
    let _ = writeln!(
        s,
        "  [ -e \"$SD_C\" ] || {{ [ -L \"$SD_C\" ] && sd_indeterminate; continue; }}"
    );
    let _ = writeln!(s, "  [ \"$SD_C\" = \"$SD_LOCK\" ] && continue");
    let _ = writeln!(
        s,
        "  [ -L \"$SD_C\" ] && sd_indeterminate; [ -d \"$SD_C\" ] || sd_indeterminate"
    );
    let _ = writeln!(s, "  SD_RUNNING=$((SD_RUNNING + 1))");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "if [ \"$SD_RUNNING\" -ge \"$SD_CAP\" ]; then");
    let _ = writeln!(s, "  printf 'result=full\\nrunning=%s\\n' \"$SD_RUNNING\"");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "mkdir \"$SD_LEASE\" 2>/dev/null || sd_indeterminate");
    let _ = writeln!(s, "chmod 700 \"$SD_LEASE\" 2>/dev/null || sd_indeterminate");
    // A reservation is an admission fact. Require the target's durable flush
    // primitive before returning success; an absent or failed sync leaves the
    // reservation in place and reports indeterminate rather than over-admitting
    // after a crash.
    let _ = writeln!(
        s,
        "command -v sync >/dev/null 2>&1 && sync 2>/dev/null || sd_indeterminate"
    );
    let _ = writeln!(
        s,
        "printf 'result=claimed\\nrunning=%s\\n' \"$((SD_RUNNING + 1))\""
    );
    s
}

/// Parses the bounded target-side tenant answer.
fn parse_tenant_claim(
    stdout: &str,
    lease: &str,
    host: &Host,
    cap: usize,
) -> Result<TenantClaim, JobClientError> {
    let mut result: Option<&str> = None;
    let mut running: Option<&str> = None;
    for line in stdout.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            return Err(JobClientError::TenantLeaseIndeterminate {
                host: host.name.clone(),
                cap,
            });
        };
        match key {
            "result" if result.is_none() => result = Some(value),
            "running" if running.is_none() => running = Some(value),
            _ => {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            }
        }
    }
    match result {
        Some("claimed") => {
            let Some(running) = running else {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            };
            // `existing` is the idempotent replay marker. A fresh claim must
            // carry a bounded decimal count so a malformed response cannot be
            // accepted as admission proof.
            if running == "existing" {
                return Ok(TenantClaim::Claimed {
                    lease: lease.to_owned(),
                });
            }
            let Ok(running) = running.parse::<usize>() else {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            };
            if running == 0 || running > cap {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            }
            Ok(TenantClaim::Claimed {
                lease: lease.to_owned(),
            })
        }
        Some("full") => {
            let Some(value) = running else {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            };
            let Ok(running) = value.parse::<usize>() else {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            };
            if running < cap {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            }
            Ok(TenantClaim::Full { running })
        }
        _ => Err(JobClientError::TenantLeaseIndeterminate {
            host: host.name.clone(),
            cap,
        }),
    }
}

/// Whether an error proves that a launch command was never started remotely.
///
/// Deliberately not [`TransportError::PostSpawnFailed`] nor
/// [`TransportError::TimedOut`]: both mean the command may be running, so the
/// caller takes its indeterminate path and retains leases until reconciled.
pub(super) fn launch_not_started(error: &JobClientError) -> bool {
    matches!(
        error,
        JobClientError::Launch(_)
            | JobClientError::Transport(
                TransportError::Unreachable { .. }
                    | TransportError::AuthFailed { .. }
                    | TransportError::ChannelOpenFailed { .. }
                    | TransportError::ExecFailed { .. }
            )
    )
}
