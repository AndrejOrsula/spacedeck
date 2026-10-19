//! MCP adapter for the target-owned host workflow protocol.
//!
//! The core workflow module owns the wire protocol and its target checks. This
//! module only resolves one inventory identity, applies the server's grant and
//! approval rails, and turns the typed results into MCP answers.

use std::path::{Component, Path};
use std::time::Duration;

use rmcp::ErrorData;
use rmcp::handler::server::wrapper::Json;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

use spacedeck::audit::AuditEntry;
use spacedeck::contract::Summary;
use spacedeck::job::JobId;
use spacedeck::manifest::RenderedCommand;
use spacedeck::workflow::{self, Acquire, Context, Lease, Response, WorkflowError};

use crate::answers;
use crate::state::{Gate, Spacedeck};

/// The advertised target workflow protocol capability.
pub const CAPABILITY: &str = workflow::SCHEMA;

/// A lifecycle operation on one host-owned workflow lease.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[schemars(title = "WorkflowAction")]
pub enum Action {
    /// Read or reconcile a new ownership acquisition.
    Acquire,
    /// Extend an existing owner's idle lease.
    Renew,
    /// Revoke a generation and require target quiescence proof.
    Fence,
    /// Release an owner after all guarded stages have finished.
    Release,
}

impl Action {
    fn as_str(self) -> &'static str {
        match self {
            Self::Acquire => "acquire",
            Self::Renew => "renew",
            Self::Fence => "fence",
            Self::Release => "release",
        }
    }
}

/// Read-only workflow ownership query.
#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QueryArgs {
    /// Exact inventory host name. Groups and rangesets are refused.
    pub host: String,
}

/// Workflow lifecycle control request.
#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ControlArgs {
    /// Lifecycle operation to perform.
    pub action: Action,
    /// Exact inventory host name. Groups and rangesets are refused.
    pub host: String,
    /// Private acquisition inputs. Required only for `acquire`; its
    /// `token_digest` is never copied into a public answer or summary.
    pub acquire: Option<Acquire>,
    /// Public ownership context. Required for renew, fence and release.
    pub context: Option<Context>,
    /// New idle lease duration for `renew`.
    pub ttl_seconds: Option<u32>,
    /// Preview and mint a confirmation token without contacting the target.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Guarded zero-slot workflow submission.
#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubmitArgs {
    /// Exact target-owned context returned by a successful acquisition.
    pub context: Context,
    /// Stable target stage identity.
    pub stage: String,
    /// Optional preassigned job identity for lost-response reconciliation.
    pub job_id: Option<String>,
    /// Payload argv. It is wrapped by the core workflow guard before launch.
    pub argv: Vec<String>,
    /// Mark this stage as external work. The target proves completion only
    /// after a normal exit 0 and descendant-tree quiescence; failure,
    /// interruption, controller loss, or reboot stays indeterminate until a
    /// daemon-specific terminal proof exists.
    #[serde(default)]
    pub external_work: bool,
    /// Explicit values delivered through the existing private stdin protocol.
    #[serde(default)]
    pub env: spacedeck::env::SecretEnvironment,
    /// Preview and mint a confirmation token without launching a job.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Guarded non-deleting push using a configured sync profile.
#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CopyArgs {
    /// Existing configured push profile. Its host set and destination remain
    /// authoritative for this call.
    pub profile: String,
    /// Prepared source below one of the profile's configured source roots.
    /// Workflow metadata cannot authorize a caller-chosen directory; use a
    /// dedicated snapshot profile/root when the ordinary profile roots do not
    /// contain the prepared source.
    pub source: String,
    /// Explicit destination. It must equal the configured profile destination.
    pub destination: String,
    /// Exact target-owned context returned by a successful acquisition.
    pub context: Context,
    /// Stable target stage identity for the guarded rsync server.
    pub stage: String,
    /// Preview and mint a confirmation token without starting rsync.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Read-only query result.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "WorkflowQuery")]
pub struct QueryAnswer {
    /// The workflow wire schema and capability version.
    pub schema: &'static str,
    /// Exact inventory identity queried.
    pub host: String,
    /// Current target machine identity.
    pub machine_id: String,
    /// Current target boot identity.
    pub boot_id: String,
    /// Target workflow guarantees available to guarded stages.
    pub capabilities: Vec<String>,
    /// Current target ownership, when one exists.
    pub lease: Option<Lease>,
}

/// Lifecycle control result.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "WorkflowControl")]
pub struct ControlAnswer {
    /// The workflow wire schema and capability version.
    pub schema: &'static str,
    /// Lifecycle operation performed.
    pub action: String,
    /// Structured target response.
    pub response: Response,
}

/// Guarded workflow job result.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "WorkflowSubmit")]
pub struct SubmitAnswer {
    /// The workflow wire schema and capability version.
    pub schema: &'static str,
    /// Exact inventory host used for the submission.
    pub host: String,
    /// Actual detached job identity returned by the target launch path.
    pub job_id: JobId,
    /// Public workflow context attribution.
    pub context: Context,
    /// Stable stage identity.
    pub stage: String,
}

/// Guarded workflow transfer result.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "WorkflowCopy")]
pub struct CopyAnswer {
    /// The workflow wire schema and capability version.
    pub schema: &'static str,
    /// Exact inventory host used for the transfer.
    pub host: String,
    /// Public workflow context attribution.
    pub context: Context,
    /// Stable stage identity.
    pub stage: String,
    /// Whether rsync completed successfully.
    pub ok: bool,
    /// Rsync exit status.
    pub exit: i32,
    /// Files transferred, when rsync emitted its stats line.
    pub files: Option<u64>,
    /// Whether the bounded `rsync` output was shortened.
    pub truncated: bool,
    /// Configured destination path.
    pub destination: String,
}

/// Read current ownership without target mutation, approval or audit record.
///
/// # Errors
/// Returns an MCP refusal when the host is not an exact inventory identity or
/// when the target query cannot be validated.
pub async fn query(deck: &Spacedeck, args: QueryArgs) -> Result<Json<QueryAnswer>, ErrorData> {
    let host = deck.workflow_host(&args.host)?;
    let response = workflow::query(deck.transport(), &host)
        .await
        .map_err(|error| match error {
            // A query changes nothing, so asking again is as safe as the
            // transport says it is. The other workflow calls keep
            // `retryable: false`: a lost answer to a control may be a control
            // that was delivered.
            WorkflowError::Transport(inner) => {
                let retryable = inner.is_retryable();
                transport_workflow_error(&inner, retryable)
            }
            other => workflow_error(other),
        })?;
    Ok(Json(QueryAnswer {
        schema: CAPABILITY,
        host: response.host.clone(),
        machine_id: response.machine_id.clone(),
        boot_id: response.boot_id.clone(),
        capabilities: response.capabilities.clone(),
        lease: response.lease,
    }))
}

/// Apply the grant and plan rail, then run one lifecycle operation.
///
/// # Errors
/// Returns an MCP refusal for invalid lifecycle inputs or a target refusal;
/// transport and target protocol failures are returned as MCP internal errors.
pub async fn control(
    deck: &Spacedeck,
    args: ControlArgs,
) -> Result<Json<crate::answers::Gated<ControlAnswer>>, ErrorData> {
    let host = deck.workflow_exec_host(&args.host)?;
    let action = args.action.as_str();
    let ControlInputs {
        context,
        acquire,
        ttl_seconds,
        payload,
    } = control_inputs(&args, &host)?;
    let names = vec![host.name.clone()];
    let summary = match args.action {
        Action::Acquire => format!("workflow acquire on {}", host.name),
        Action::Renew => format!("workflow renew on {}", host.name),
        Action::Fence => format!("workflow fence on {}", host.name),
        Action::Release => format!("workflow release on {}", host.name),
    };
    if let Some(plan) = deck.gate_with_plan(
        &Gate {
            face: deck.face(),
            action: "workflow_control",
            token: args.plan_token.as_deref(),
            summary: &summary,
            on: &args.host,
            argv: vec!["workflow_control".to_owned(), action.to_owned()],
            hosts: &names,
            payload,
            plan_only: false,
        },
        args.plan.unwrap_or(false),
    )? {
        return Ok(Json(answers::Gated::Plan(plan)));
    }

    let response = match args.action {
        Action::Acquire => {
            let Some(acquire) = acquire.as_ref() else {
                return Err(ErrorData::invalid_params(
                    "workflow acquire requires acquire",
                    None,
                ));
            };
            workflow::acquire(deck.transport(), &host, acquire)
                .await
                .map_err(workflow_error)?
        }
        Action::Renew => {
            let Some(context) = context.as_ref() else {
                return Err(ErrorData::invalid_params(
                    "workflow renew requires context",
                    None,
                ));
            };
            let Some(ttl_seconds) = ttl_seconds else {
                return Err(ErrorData::invalid_params(
                    "workflow renew requires ttl_seconds",
                    None,
                ));
            };
            workflow::renew(deck.transport(), &host, context, ttl_seconds)
                .await
                .map_err(workflow_error)?
        }
        Action::Fence => {
            let Some(context) = context.as_ref() else {
                return Err(ErrorData::invalid_params(
                    "workflow fence requires context",
                    None,
                ));
            };
            workflow::fence(deck.transport(), &host, context)
                .await
                .map_err(workflow_error)?
        }
        Action::Release => {
            let Some(context) = context.as_ref() else {
                return Err(ErrorData::invalid_params(
                    "workflow release requires context",
                    None,
                ));
            };
            workflow::release(deck.transport(), &host, context)
                .await
                .map_err(workflow_error)?
        }
    };
    deck.record(
        &AuditEntry::new(deck.face(), "workflow_control")
            .on(&args.host)
            .hosts([host.name.clone()])
            .argv(["workflow_control", action]),
    );
    Ok(Json(answers::Gated::Done(ControlAnswer {
        schema: CAPABILITY,
        action: action.to_owned(),
        response,
    })))
}

/// Submit one guarded workflow stage through the ordinary detached-job path.
///
/// # Errors
/// Returns an MCP refusal for invalid context, stage, or private inputs;
/// transport and target launch failures keep their typed code, and their host
/// and retryability when the job client knows them.
pub async fn submit(
    deck: &Spacedeck,
    args: SubmitArgs,
) -> Result<Json<crate::answers::Gated<SubmitAnswer>>, ErrorData> {
    let host = deck.workflow_context_host(&args.context)?;
    let guarded_argv = workflow::guarded_argv_with_external_work(
        &args.context,
        &args.stage,
        &args.argv,
        args.external_work,
    )
    .map_err(workflow_error)?;
    let job_id = args
        .job_id
        .as_deref()
        .map(JobId::parse)
        .transpose()
        .map_err(|error| ErrorData::invalid_params(error.to_string(), None))?;
    let names = vec![host.name.clone()];
    let summary = format!("workflow submit stage {:?} on {}", args.stage, host.name);
    let environment = args
        .env
        .iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect::<std::collections::BTreeMap<_, _>>();
    let payload = json!({
        "kind": "workflow_submit",
        "host": host.name.clone(),
        "context": args.context.clone(),
        "stage": args.stage.clone(),
        "argv": args.argv.clone(),
        "job_id": job_id.clone(),
        "external_work": args.external_work,
        "guarded_argv": guarded_argv,
        "env": args.env.clone(),
        "slots": 0,
        "max_tenants": deck.config().limits.max_tenants,
    });
    if let Some(plan) = deck.gate_with_plan(
        &Gate {
            face: deck.face(),
            action: "workflow_submit",
            token: args.plan_token.as_deref(),
            summary: &summary,
            on: &host.name,
            argv: submit_safe_argv(&args.stage, args.external_work),
            hosts: &names,
            payload,
            plan_only: false,
        },
        args.plan.unwrap_or(false),
    )? {
        return Ok(Json(answers::Gated::Plan(plan)));
    }

    let request = spacedeck::jobs::SubmitRequest {
        command: RenderedCommand::Argv(args.argv.clone()),
        cwd: None,
        env: environment,
        tag: Some(format!("workflow:{}", args.stage)),
        manifest_id: None,
        run_id: None,
        gang_id: None,
        rank: None,
        axes: std::collections::BTreeMap::new(),
        workflow: Some(args.context.clone()),
        workflow_stage: Some(args.stage.clone()),
        workflow_external_work: args.external_work,
        slots: 0,
        log_cap_bytes: spacedeck::launch::DEFAULT_LOG_CAP_BYTES,
        memory_max_bytes: None,
        allow_degraded: false,
        max_tenants: Some(deck.config().limits.max_tenants),
        id: job_id,
    };
    let job_id = deck
        .job_client()
        .submit(&host, &request)
        .await
        .map_err(|error| ErrorData::from(crate::state::coordinated_job_client_error(error)))?;
    deck.record(
        &AuditEntry::new(deck.face(), "workflow_submit")
            .on(&host.name)
            .hosts([host.name.clone()])
            .argv(submit_safe_argv(&args.stage, args.external_work))
            .env(args.env.names()),
    );
    Ok(Json(answers::Gated::Done(SubmitAnswer {
        schema: CAPABILITY,
        host: host.name,
        job_id,
        context: args.context,
        stage: args.stage,
    })))
}

/// Push one prepared source through a configured, non-deleting profile.
///
/// # Errors
/// Returns an MCP refusal when the configured profile, source, destination, or
/// workflow context is invalid; transfer failures are returned as MCP internal
/// errors with the remote state left explicit when cancellation is uncertain.
pub async fn copy(
    deck: &Spacedeck,
    args: CopyArgs,
) -> Result<Json<crate::answers::Gated<CopyAnswer>>, ErrorData> {
    let PreparedCopy {
        host,
        profile,
        transfer,
    } = prepare_copy(deck, &args)?;
    let names = vec![host.name.clone()];
    let summary = format!(
        "workflow copy {:?} to {:?} on {}",
        args.source, args.destination, host.name
    );
    let payload = json!({
        "kind": "workflow_copy",
        "profile": args.profile.clone(),
        "source": args.source.clone(),
        "destination": args.destination.clone(),
        "context": args.context.clone(),
        "stage": args.stage.clone(),
        "profile_effective": profile.clone(),
        "mkpath": profile.mkpath,
        "argv": transfer.argv.clone(),
        "transfer": {
            "argv": transfer.argv.clone(),
            "destination": transfer.destination.clone(),
            "destination_is_remote": transfer.destination_is_remote,
            "mkpath": transfer.mkpath,
            "parent_guarded": transfer
                .local
                .as_ref()
                .is_some_and(|local| local.parent_guarded),
        },
        "max_concurrent": 1,
    });
    if let Some(plan) = deck.gate_with_plan(
        &Gate {
            face: deck.face(),
            action: "workflow_copy",
            token: args.plan_token.as_deref(),
            summary: &summary,
            on: &host.name,
            argv: vec![
                "workflow_copy".to_owned(),
                args.source.clone(),
                args.destination.clone(),
            ],
            hosts: &names,
            payload,
            plan_only: false,
        },
        args.plan.unwrap_or(false),
    )? {
        return Ok(Json(answers::Gated::Plan(plan)));
    }

    let timeout = workflow_copy_timeout(deck);
    let outcome = execute_copy(deck, &host, &args, &transfer, timeout).await?;
    let ok = outcome.ok();
    record_copy_audit(deck, &host, &args, ok);
    Ok(Json(answers::Gated::Done(CopyAnswer {
        schema: CAPABILITY,
        host: host.name,
        context: args.context,
        stage: args.stage,
        ok: outcome.ok(),
        exit: outcome.exit,
        files: outcome.files_transferred(),
        truncated: outcome.truncated,
        destination: transfer.destination,
    })))
}

fn workflow_copy_timeout(deck: &Spacedeck) -> Duration {
    if deck.config().defaults.command_timeout.is_zero() {
        DEFAULT_COPY_TIMEOUT
    } else {
        deck.config().defaults.command_timeout
    }
}

async fn execute_copy(
    deck: &Spacedeck,
    host: &spacedeck::Host,
    args: &CopyArgs,
    transfer: &spacedeck::sync::Transfer,
    timeout: Duration,
) -> Result<spacedeck::sync::TransferOutcome, ErrorData> {
    let cancellation = spacedeck::sync::SyncCancellation::new();
    let transfers = [transfer.clone()];
    let operation = spacedeck::sync::execute_all_with_cancel(&transfers, &[], 1, &cancellation);
    tokio::pin!(operation);
    let outcomes = tokio::select! {
        result = &mut operation => result,
        () = tokio::time::sleep(timeout) => {
            cancellation.cancel();
            let cleanup = tokio::time::timeout(COPY_CLEANUP_TIMEOUT, &mut operation).await;
            let detail = match cleanup {
                Ok(Ok(_)) => "; cancellation cleanup completed".to_owned(),
                Ok(Err(error)) => format!("; cancellation cleanup reported {error}"),
                Err(_) => format!(
                    "; cancellation cleanup exceeded {} seconds",
                    COPY_CLEANUP_TIMEOUT.as_secs()
                ),
            };
            record_copy_audit(deck, host, args, false);
            return Err(ErrorData::internal_error(
                format!(
                    "workflow_copy local rsync exceeded {} seconds; remote transfer state is unknown{detail}",
                    timeout.as_secs()
                ),
                None,
            ));
        }
    }
    .map_err(|error| ErrorData::internal_error(error.to_string(), None));
    let outcomes = match outcomes {
        Ok(outcomes) => outcomes,
        Err(error) => {
            record_copy_audit(deck, host, args, false);
            return Err(error);
        }
    };
    let Some(outcome) = outcomes.into_iter().next() else {
        record_copy_audit(deck, host, args, false);
        return Err(ErrorData::internal_error(
            "workflow_copy returned no transfer outcome",
            None,
        ));
    };
    Ok(outcome)
}

struct PreparedCopy {
    host: spacedeck::Host,
    profile: spacedeck::sync::SyncProfile,
    transfer: spacedeck::sync::Transfer,
}

fn prepare_copy(deck: &Spacedeck, args: &CopyArgs) -> Result<PreparedCopy, ErrorData> {
    let host = deck.workflow_context_host(&args.context)?;
    let configured = spacedeck::sync::lookup(&deck.config().sync, &args.profile)
        .map_err(|error| crate::mcp::profile_lookup_error(&error))?;
    configured
        .validate(&args.profile)
        .map_err(|error| ErrorData::invalid_params(error.to_string(), None))?;
    if configured.direction != spacedeck::sync::Direction::Push {
        return Err(ErrorData::invalid_params(
            "workflow_copy requires a configured push profile",
            None,
        ));
    }
    if configured.delete || !configured.verify.is_empty() {
        return Err(ErrorData::invalid_params(
            "workflow_copy requires a non-deleting push profile without verify hooks",
            None,
        ));
    }
    if configured
        .to
        .as_deref()
        .is_some_and(is_rsync_daemon_destination)
    {
        return Err(ErrorData::invalid_params(
            "workflow_copy does not support rsync daemon destinations",
            None,
        ));
    }
    reject_unsafe_rsync_args(&configured.rsync_args)?;
    let profile_hosts = configured
        .host_set(&args.profile)
        .map_err(|error| ErrorData::invalid_params(error.to_string(), None))?;
    let profile_hosts = deck.hosts(&profile_hosts)?;
    if !profile_hosts
        .iter()
        .any(|candidate| candidate.name == host.name)
    {
        return Err(ErrorData::invalid_params(
            "workflow_copy profile must include the exact context host",
            None,
        ));
    }
    let configured_destination = configured
        .to
        .as_deref()
        .and_then(|value| value.split_once(':').map(|(_, path)| path.to_owned()))
        .ok_or_else(|| {
            ErrorData::invalid_params(
                "workflow_copy profile has no configured push destination",
                None,
            )
        })?;
    if args.destination != configured_destination {
        return Err(ErrorData::invalid_params(
            "workflow_copy destination must equal the configured profile destination",
            None,
        ));
    }
    require_prepared_source(&args.source, &configured.sources)?;
    let mut profile = configured.clone();
    profile.sources = vec![args.source.clone()];
    let mut transfer = profile
        .transfer_for_host(&args.profile, &host, false)
        .map_err(|error| ErrorData::invalid_params(error.to_string(), None))?;
    if host.local {
        transfer.argv = workflow::guarded_argv_for_directory(
            &args.context,
            &args.stage,
            &transfer.destination,
            &transfer.argv,
        )
        .map_err(workflow_error)?;
        transfer.mark_local_parent_guarded();
    } else {
        // A configured `mkpath` profile already carries its ordinary parent
        // wrapper. Workflow ownership must be the only remote wrapper, so
        // remove that unguarded option before binding the stage guard below.
        if let Some(separator) = transfer.argv.iter().position(|argument| argument == "--")
            && let Some(wrapper) = transfer.argv[..separator]
                .iter()
                .position(|argument| argument.starts_with("--rsync-path="))
        {
            transfer.argv.remove(wrapper);
        }
        let guarded_path =
            workflow::rsync_path_for_directory(&args.context, &args.stage, &args.destination)
                .map_err(workflow_error)?;
        transfer
            .argv
            .insert(1, format!("--rsync-path={guarded_path}"));
    }
    Ok(PreparedCopy {
        host,
        profile,
        transfer,
    })
}

const DEFAULT_COPY_TIMEOUT: Duration = Duration::from_secs(45 * 60);
const COPY_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

fn record_copy_audit(deck: &Spacedeck, host: &spacedeck::Host, args: &CopyArgs, ok: bool) {
    let mut audit = AuditEntry::new(deck.face(), "workflow_copy")
        .on(&host.name)
        .hosts([host.name.clone()])
        .argv([
            "workflow_copy",
            args.source.as_str(),
            args.destination.as_str(),
        ]);
    if !ok {
        audit = audit.summary(Summary {
            total: 1,
            failed: 1,
            ..Summary::default()
        });
    }
    deck.record(&audit);
}

fn submit_safe_argv(stage: &str, external_work: bool) -> Vec<String> {
    let mut argv = vec![
        "workflow_submit".to_owned(),
        "--stage".to_owned(),
        stage.to_owned(),
    ];
    if external_work {
        argv.push("--external-work".to_owned());
    }
    argv.extend(["--argv".to_owned(), "<private>".to_owned()]);
    argv
}

struct ControlInputs {
    context: Option<Context>,
    acquire: Option<Acquire>,
    ttl_seconds: Option<u32>,
    payload: serde_json::Value,
}

fn control_inputs(args: &ControlArgs, host: &spacedeck::Host) -> Result<ControlInputs, ErrorData> {
    let context = args.context.clone();
    let acquire = args.acquire.clone();
    let ttl_seconds = args.ttl_seconds;
    match args.action {
        Action::Acquire => {
            if context.is_some() || ttl_seconds.is_some() {
                return Err(ErrorData::invalid_params(
                    "workflow acquire accepts acquire only; context and ttl_seconds are invalid",
                    None,
                ));
            }
            let acquire = acquire.ok_or_else(|| {
                ErrorData::invalid_params("workflow acquire requires acquire", None)
            })?;
            acquire.validate().map_err(workflow_error)?;
            Ok(ControlInputs {
                context: None,
                acquire: Some(acquire.clone()),
                ttl_seconds: None,
                payload: json!({
                    "schema": CAPABILITY,
                    "action": "acquire",
                    "host": host.name,
                    "acquire": acquire,
                }),
            })
        }
        Action::Renew | Action::Fence | Action::Release => {
            if acquire.is_some() {
                return Err(ErrorData::invalid_params(
                    "workflow lifecycle control does not accept acquire",
                    None,
                ));
            }
            let context = context.ok_or_else(|| {
                ErrorData::invalid_params("workflow renew, fence and release require context", None)
            })?;
            if context.host != host.name || context.state_base != host.state_root {
                return Err(ErrorData::invalid_params(
                    "workflow context host or state_base differs from the selected inventory host",
                    None,
                ));
            }
            context.validate().map_err(workflow_error)?;
            if args.action != Action::Renew && ttl_seconds.is_some() {
                return Err(ErrorData::invalid_params(
                    "ttl_seconds is only valid for workflow renew",
                    None,
                ));
            }
            let ttl_seconds = if args.action == Action::Renew {
                Some(ttl_seconds.unwrap_or(workflow::DEFAULT_TTL_SECONDS))
            } else {
                None
            };
            if let Some(ttl_seconds) = ttl_seconds {
                workflow::Acquire {
                    machine_id: context.machine_id.clone(),
                    boot_id: context.boot_id.clone(),
                    owner: context.owner.clone(),
                    operation_id: context.operation_id.clone(),
                    attempt_id: context.attempt_id.clone(),
                    source_digest: context.source_digest.clone(),
                    parameters_digest: context.parameters_digest.clone(),
                    token_digest: "0".repeat(64),
                    ttl_seconds,
                }
                .validate()
                .map_err(workflow_error)?;
            }
            Ok(ControlInputs {
                context: Some(context.clone()),
                acquire: None,
                ttl_seconds,
                payload: json!({
                    "schema": CAPABILITY,
                    "action": args.action.as_str(),
                    "host": host.name,
                    "context": context,
                    "ttl_seconds": ttl_seconds,
                }),
            })
        }
    }
}

fn require_prepared_source(source: &str, roots: &[String]) -> Result<(), ErrorData> {
    if source.is_empty() || source.contains('\0') {
        return Err(ErrorData::invalid_params(
            "workflow_copy source is empty or contains NUL",
            None,
        ));
    }
    let source = expand_local_path(source);
    let source_path = Path::new(&source);
    if source_path
        .components()
        .any(|part| part == Component::ParentDir)
    {
        return Err(ErrorData::invalid_params(
            "workflow_copy source may not contain '..'",
            None,
        ));
    }
    let metadata = std::fs::symlink_metadata(source_path).map_err(|error| {
        ErrorData::invalid_params(
            format!("workflow_copy source is unavailable: {error}"),
            None,
        )
    })?;
    if !metadata.is_dir() {
        return Err(ErrorData::invalid_params(
            "workflow_copy source must be a regular directory snapshot",
            None,
        ));
    }
    let source = source_path.canonicalize().map_err(|error| {
        ErrorData::invalid_params(
            format!("workflow_copy source is unavailable: {error}"),
            None,
        )
    })?;
    if roots.iter().any(|root| {
        let root = expand_local_path(root);
        let Ok(root) = Path::new(&root).canonicalize() else {
            return false;
        };
        source == root || source.starts_with(root)
    }) {
        return Ok(());
    }
    Err(ErrorData::invalid_params(
        "workflow_copy source must be under a configured sync profile source root",
        None,
    ))
}

fn reject_unsafe_rsync_args(args: &[String]) -> Result<(), ErrorData> {
    for argument in args {
        if argument == "--rsync-path"
            || argument.starts_with("--rsync-path=")
            || argument == "--daemon"
            || argument.starts_with("--daemon=")
            || argument == "--rsh"
            || argument.starts_with("--rsh=")
            || argument == "-e"
            || (argument.starts_with('-')
                && !argument.starts_with("--")
                && argument[1..].contains('e'))
            || argument == "--remote-option"
            || argument.starts_with("--remote-option=")
            || argument == "-M"
            || argument.starts_with("-M")
            || argument == "--dry-run"
            || argument.starts_with("--dry-run=")
            || argument == "--remove-source-files"
            || argument.starts_with("--remove-source-files=")
            || argument == "--files-from"
            || argument.starts_with("--files-from=")
            || argument == "--delete"
            || argument.starts_with("--delete-")
        {
            return Err(ErrorData::invalid_params(
                "workflow_copy profile contains an rsync argument that can bypass the guarded transfer",
                None,
            ));
        }
    }
    Ok(())
}

fn is_rsync_daemon_destination(destination: &str) -> bool {
    destination
        .split_once(':')
        .is_some_and(|(_, path)| path.starts_with(':'))
}

fn expand_local_path(path: &str) -> String {
    let Some(home) = std::env::var_os("HOME") else {
        return path.to_owned();
    };
    let home = home.to_string_lossy();
    if path == "~" {
        home.into_owned()
    } else if let Some(rest) = path.strip_prefix("~/") {
        format!("{home}/{rest}")
    } else {
        path.to_owned()
    }
}

/// A target refusal is `invalid_params`, with the target's code in `data`,
/// unless the target reported its own fault
/// ([`WorkflowError::is_target_fault`]), which is `internal_error`.
fn workflow_error(error: WorkflowError) -> ErrorData {
    if error.is_target_fault()
        && let WorkflowError::Refused { code, message } = error
    {
        return ErrorData::internal_error(
            message,
            Some(json!({"code": code, "capability": CAPABILITY})),
        );
    }
    match error {
        WorkflowError::Invalid(message) => ErrorData::invalid_params(message, None),
        WorkflowError::Refused { code, message } => ErrorData::invalid_params(
            message,
            Some(json!({"code": code, "capability": CAPABILITY})),
        ),
        WorkflowError::Protocol(message) => ErrorData::internal_error(message, None),
        WorkflowError::Timeout => ErrorData::internal_error(
            "workflow control timed out; query ownership before retrying",
            Some(json!({
                "code": spacedeck::contract::ErrorCode::Unreachable,
                "retryable": false,
            })),
        ),
        WorkflowError::Transport(error) => transport_workflow_error(&error, false),
    }
}

/// A workflow call whose host did not answer: `unreachable`, naming the host,
/// rather than an internal error with no code.
fn transport_workflow_error(
    error: &spacedeck::transport::TransportError,
    retryable: bool,
) -> ErrorData {
    ErrorData::internal_error(
        error.to_string(),
        Some(json!({
            "code": spacedeck::contract::ErrorCode::Unreachable,
            "host": error.host(),
            "retryable": retryable,
        })),
    )
}

#[cfg(test)]
mod tests {
    use super::{
        Action, ControlArgs, CopyArgs, DEFAULT_COPY_TIMEOUT, QueryArgs, SubmitArgs, control,
        is_rsync_daemon_destination, prepare_copy, query, reject_unsafe_rsync_args, submit,
        submit_safe_argv, workflow_error,
    };
    use crate::answers;
    use crate::state::Spacedeck;
    use rmcp::handler::server::wrapper::Json;
    use spacedeck::Inventory;
    use spacedeck::plan::PlanStore;
    use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
    use spacedeck::workflow::{Acquire, Context};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct RecordingTransport {
        calls: Arc<AtomicUsize>,
        output: String,
    }

    static FIXTURE_SERIAL: AtomicUsize = AtomicUsize::new(0);

    #[test]
    fn a_target_fault_refusal_is_an_internal_error_and_keeps_its_code() {
        let refused = |code: &str| {
            workflow_error(spacedeck::workflow::WorkflowError::Refused {
                code: code.to_owned(),
                message: "m".to_owned(),
            })
        };
        let busy = refused("busy");
        assert_eq!(busy.code, rmcp::model::ErrorCode::INVALID_PARAMS);
        let fault = refused("corrupt_state");
        assert_eq!(fault.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
        assert_eq!(
            fault.data.as_ref().and_then(|data| data.get("code")),
            Some(&serde_json::json!("corrupt_state"))
        );
    }

    impl Transport for RecordingTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a spacedeck::Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let output = self.output.clone();
            Box::pin(async move {
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: output,
                    ..ExecOutcome::default()
                })
            })
        }
    }

    fn deck(output: &str) -> (Spacedeck, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let transport = Arc::new(RecordingTransport {
            calls: Arc::clone(&calls),
            output: output.to_owned(),
        });
        (deck_over(transport), calls)
    }

    fn deck_over(transport: Arc<dyn Transport>) -> Spacedeck {
        let (config, inventory) = Inventory::from_toml(
            r#"
[hosts.h1]
addr = "h1.example"
"#,
        )
        .expect("workflow fixture inventory");
        let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-workflow-mcp-{}-{}",
            std::process::id(),
            serial
        ));
        let _ = std::fs::remove_dir_all(&dir);
        Spacedeck::new_with_transport(
            config,
            inventory,
            transport,
            PlanStore::at(dir),
            None,
            None,
            None,
        )
    }

    fn acquire() -> Acquire {
        Acquire {
            machine_id: "machine".to_owned(),
            boot_id: "boot".to_owned(),
            owner: "owner".to_owned(),
            operation_id: "operation".to_owned(),
            attempt_id: "attempt".to_owned(),
            source_digest: "a".repeat(64),
            parameters_digest: "b".repeat(64),
            token_digest: "c".repeat(64),
            ttl_seconds: 300,
        }
    }

    fn context(host: &str) -> Context {
        Context {
            host: host.to_owned(),
            state_base: None,
            machine_id: "machine".to_owned(),
            boot_id: "boot".to_owned(),
            lease_id: "lease".to_owned(),
            owner: "owner".to_owned(),
            operation_id: "operation".to_owned(),
            attempt_id: "attempt".to_owned(),
            source_digest: "a".repeat(64),
            parameters_digest: "b".repeat(64),
            generation: 1,
        }
    }

    fn control_args(acquire: Acquire, plan: Option<bool>, token: Option<String>) -> ControlArgs {
        ControlArgs {
            action: Action::Acquire,
            host: "h1".to_owned(),
            acquire: Some(acquire),
            context: None,
            ttl_seconds: None,
            plan,
            plan_token: token,
        }
    }

    #[test]
    fn submit_audit_argv_keeps_the_command_private() {
        assert_eq!(
            submit_safe_argv("bootstrap", false),
            [
                "workflow_submit",
                "--stage",
                "bootstrap",
                "--argv",
                "<private>"
            ]
        );
        assert_eq!(
            submit_safe_argv("bootstrap", true),
            [
                "workflow_submit",
                "--stage",
                "bootstrap",
                "--external-work",
                "--argv",
                "<private>"
            ]
        );
    }

    #[test]
    fn external_work_defaults_to_process_only_when_mcp_field_is_omitted() {
        let mut value = serde_json::to_value(SubmitArgs {
            context: context("h1"),
            stage: "bootstrap".to_owned(),
            job_id: None,
            argv: vec!["true".to_owned()],
            external_work: false,
            env: spacedeck::env::SecretEnvironment::default(),
            plan: None,
            plan_token: None,
        })
        .expect("workflow submit JSON");
        value
            .as_object_mut()
            .expect("workflow submit object")
            .remove("external_work");
        let parsed: SubmitArgs = serde_json::from_value(value).expect("workflow submit defaults");
        assert!(!parsed.external_work);
    }

    #[test]
    fn workflow_copy_default_timeout_is_bounded() {
        assert_eq!(DEFAULT_COPY_TIMEOUT, Duration::from_secs(45 * 60));
    }

    #[test]
    fn workflow_copy_guard_binds_parent_and_rejects_named_user_paths() {
        let guarded = spacedeck::workflow::rsync_path_for_directory(
            &context("h1"),
            "snapshot",
            "/srv/workflow",
        )
        .expect("workflow copy guard");
        let other = spacedeck::workflow::rsync_path_for_directory(
            &context("h1"),
            "snapshot",
            "/other/target",
        )
        .expect("second workflow copy guard");
        assert_ne!(guarded, other);
        assert!(guarded.contains("SPACEDECK_SCRIPT_B64="), "{guarded}");
        assert!(guarded.contains("spacedeck-workflow"), "{guarded}");
        assert!(
            spacedeck::workflow::rsync_path_for_directory(
                &context("h1"),
                "snapshot",
                "~otheruser/workflow",
            )
            .is_err()
        );
    }

    #[test]
    fn local_workflow_copy_wraps_rsync_and_binds_parent_creation() {
        let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-workflow-local-copy-{}-{serial}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let source = root.join("snapshots/source");
        let destination = root.join("destination/nested");
        std::fs::create_dir_all(&source).unwrap();
        let text = format!(
            "[hosts.local]\nlocal = true\n\n[groups]\nwork = [\"local\"]\n\n[sync.workflow]\ndirection = \"push\"\nmkpath = true\nsources = [{:?}]\nto = \"@work:{}\"\n",
            source.display().to_string(),
            destination.display()
        );
        let (config, inventory) = Inventory::from_toml(&text).unwrap();
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(RecordingTransport {
                calls: Arc::new(AtomicUsize::new(0)),
                output: String::new(),
            }),
            PlanStore::at(root.join("plans")),
            None,
            None,
            None,
        );
        let args = CopyArgs {
            profile: "workflow".to_owned(),
            source: source.display().to_string(),
            destination: destination.display().to_string(),
            context: Context {
                host: "local".to_owned(),
                state_base: None,
                machine_id: "machine".to_owned(),
                boot_id: "boot".to_owned(),
                lease_id: "lease".to_owned(),
                owner: "owner".to_owned(),
                operation_id: "operation".to_owned(),
                attempt_id: "attempt".to_owned(),
                source_digest: "a".repeat(64),
                parameters_digest: "b".repeat(64),
                generation: 1,
            },
            stage: "nested-copy".to_owned(),
            plan: Some(true),
            plan_token: None,
        };
        let prepared = prepare_copy(&deck, &args).unwrap();
        assert!(!prepared.transfer.destination_is_remote);
        assert!(prepared.transfer.mkpath);
        assert!(
            prepared
                .transfer
                .argv
                .first()
                .is_some_and(|argument| argument == "python3")
        );
        assert!(
            prepared
                .transfer
                .local
                .as_ref()
                .is_some_and(|local| local.parent_guarded)
        );
        assert!(
            prepared
                .transfer
                .argv
                .iter()
                .any(|argument| argument == "rsync")
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn remote_workflow_copy_replaces_profile_mkpath_wrapper_with_guard() {
        let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-workflow-remote-copy-{}-{serial}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let source = root.join("snapshots/source");
        std::fs::create_dir_all(&source).unwrap();
        let text = format!(
            "[hosts.remote]\naddr = \"remote.example\"\n\n[groups]\nwork = [\"remote\"]\n\n[sync.workflow]\ndirection = \"push\"\nmkpath = true\nsources = [{:?}]\nto = \"@work:/remote/target\"\n",
            source.display().to_string()
        );
        let (config, inventory) = Inventory::from_toml(&text).unwrap();
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(RecordingTransport {
                calls: Arc::new(AtomicUsize::new(0)),
                output: String::new(),
            }),
            PlanStore::at(root.join("plans")),
            None,
            None,
            None,
        );
        let args = CopyArgs {
            profile: "workflow".to_owned(),
            source: source.display().to_string(),
            destination: "/remote/target".to_owned(),
            context: context("remote"),
            stage: "nested-copy".to_owned(),
            plan: Some(true),
            plan_token: None,
        };
        let prepared = prepare_copy(&deck, &args).unwrap();
        assert!(prepared.transfer.destination_is_remote);
        assert!(prepared.transfer.mkpath);
        let wrappers = prepared
            .transfer
            .argv
            .iter()
            .filter(|argument| argument.starts_with("--rsync-path="))
            .collect::<Vec<_>>();
        assert_eq!(wrappers.len(), 1, "{:?}", prepared.transfer.argv);
        assert!(wrappers[0].contains("SPACEDECK_SCRIPT_B64="));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn workflow_copy_rejects_rsync_escape_arguments() {
        for argument in [
            "--rsync-path=unsafe",
            "--daemon",
            "--rsh=unsafe",
            "-e",
            "-essh",
            "--remote-option=--rsync-path=unsafe",
            "-M--rsync-path=unsafe",
            "--delete-after",
            "--dry-run",
            "--files-from=list",
            "--remove-source-files",
        ] {
            assert!(
                reject_unsafe_rsync_args(&[argument.to_owned()]).is_err(),
                "{argument}"
            );
        }
        assert!(reject_unsafe_rsync_args(&["--stats".to_owned()]).is_ok());
        assert!(is_rsync_daemon_destination("@targets::module"));
        assert!(!is_rsync_daemon_destination("@targets:/srv/workflow"));
    }

    #[tokio::test]
    async fn query_uses_the_read_only_workflow_transport_once() {
        let output = serde_json::json!({
            "schema": "spacedeck/workflow-v1",
            "ok": true,
            "host": "h1",
            "machine_id": "machine",
            "boot_id": "boot",
            "capabilities": ["subreaper-v1", "external-work-v1"],
            "lease": null,
        })
        .to_string();
        let (deck, calls) = deck(&output);
        let Json(answer) = query(
            &deck,
            QueryArgs {
                host: "h1".to_owned(),
            },
        )
        .await
        .expect("workflow query");
        assert_eq!(answer.host, "h1");
        assert_eq!(answer.machine_id, "machine");
        assert_eq!(answer.capabilities, ["subreaper-v1", "external-work-v1"]);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn plan_only_control_makes_no_remote_call() {
        let (deck, calls) = deck("");
        let Json(answer) = control(&deck, control_args(acquire(), Some(true), None))
            .await
            .expect("workflow control plan");
        assert!(matches!(answer, answers::Gated::Plan(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    struct Unreachable;

    impl Transport for Unreachable {
        fn exec<'a>(
            &'a self,
            host: &'a spacedeck::Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                Err(TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "fixture offline".to_owned(),
                })
            })
        }
    }

    /// A submit whose host could not be reached says which host and that a
    /// retry may help, as the CLI does, rather than a bare internal error.
    #[tokio::test]
    async fn an_unreachable_submit_keeps_its_host_and_retryability() {
        let deck = deck_over(Arc::new(Unreachable));
        let args = |plan: Option<bool>, plan_token: Option<String>| SubmitArgs {
            context: context("h1"),
            stage: "bootstrap".to_owned(),
            job_id: None,
            argv: vec!["true".to_owned()],
            external_work: false,
            env: spacedeck::env::SecretEnvironment::default(),
            plan,
            plan_token,
        };
        let Json(answer) = submit(&deck, args(Some(true), None))
            .await
            .expect("workflow submit plan");
        let answers::Gated::Plan(plan) = answer else {
            panic!("plan-only submit returned an execution answer");
        };
        let Err(error) = submit(&deck, args(None, Some(plan.plan_token))).await else {
            panic!("a submit to an unreachable host succeeded");
        };
        let data = error.data.expect("structured submit failure");
        assert_eq!(data["code"], "unreachable", "{data}");
        assert_eq!(data["host"], "h1", "{data}");
        assert_eq!(data["retryable"], true, "{data}");
    }

    #[tokio::test]
    async fn invalid_context_is_refused_before_transport() {
        let (deck, calls) = deck("");
        let Err(error) = submit(
            &deck,
            SubmitArgs {
                context: context("other"),
                stage: "bootstrap".to_owned(),
                job_id: None,
                argv: vec!["echo".to_owned(), "private".to_owned()],
                external_work: false,
                env: spacedeck::env::SecretEnvironment::default(),
                plan: None,
                plan_token: None,
            },
        )
        .await
        else {
            panic!("a context for another host was accepted");
        };
        assert!(!error.message.is_empty(), "{error:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn changing_private_inputs_rejects_a_plan_token() {
        let (deck, calls) = deck("");
        let Json(answer) = control(&deck, control_args(acquire(), Some(true), None))
            .await
            .expect("workflow control plan");
        let answers::Gated::Plan(plan) = answer else {
            panic!("plan-only control returned an execution answer");
        };
        let mut changed = acquire();
        changed.token_digest = "d".repeat(64);
        let Err(error) = control(&deck, control_args(changed, None, Some(plan.plan_token))).await
        else {
            panic!("changed private inputs spent this plan");
        };
        assert!(error.message.to_string().contains("plan"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
