//! MCP adapter for the target-owned host workflow protocol.
//!
//! The core workflow module owns the wire protocol and its target checks. This
//! module only resolves one inventory identity, applies the server's grant and
//! confirmation checks, and turns the typed results into MCP answers.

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
use spacedeck::workflow;
use spacedeck::workflow::{Acquire, Context, Lease, Response, WorkflowError};

use crate::answers::Gated;
use crate::state::{FaceError, Gate, Spacedeck};
use crate::{answers, mcp, state};
use spacedeck::contract::ErrorCode;
use spacedeck::env::SecretEnvironment;
use spacedeck::jobs::SubmitRequest;
use spacedeck::sync::{
    Direction, SyncCancellation, SyncError, SyncProfile, Transfer, TransferOutcome,
};
use spacedeck::transport::TransportError;
use spacedeck::{launch, paths, schedule, sync};
use std::collections::BTreeMap;
use std::{fs, slice};
use tokio::time;

/// The advertised target workflow protocol capability.
pub const CAPABILITY: &str = workflow::SCHEMA;

/// An operation on one host's workflow lock.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[schemars(title = "WorkflowAction")]
pub enum Action {
    /// Acquire this host's workflow lock or reconcile an earlier acquisition.
    Acquire,
    /// Extend the current owner's lock.
    Renew,
    /// Fence the lock generation; the target must prove old writers stopped
    /// before replacement.
    Fence,
    /// Release the lock after all guarded stages have finished.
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
    /// Preview without contacting the target. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token from this request's preview.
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
    pub env: SecretEnvironment,
    /// Preview without launching the job. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token from this request's preview.
    pub plan_token: Option<String>,
}

/// Guarded non-deleting push using a configured sync profile.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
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
    /// Preview without syncing files. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token from this request's preview.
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
    /// Workflow guarantees supported by the target.
    pub capabilities: Vec<String>,
    /// Current lock owner and lease details, when known.
    pub lease: Option<Lease>,
}

/// Lifecycle control result.
#[derive(Debug, Serialize, JsonSchema)]
#[schemars(title = "WorkflowControl")]
pub struct ControlAnswer {
    /// The workflow wire schema and capability version.
    pub schema: &'static str,
    /// Lock operation performed: `acquire`, `renew`, `fence` or `release`.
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

/// Check the grant and confirmation, then run one lifecycle operation.
///
/// # Errors
/// Returns an MCP refusal for invalid lifecycle inputs or a target refusal;
/// transport and target protocol failures are returned as MCP internal errors.
pub async fn control(
    deck: &Spacedeck,
    args: ControlArgs,
) -> Result<Json<Gated<ControlAnswer>>, ErrorData> {
    let host = deck.workflow_exec_host(&args.host)?;
    let action = args.action.as_str();
    let ControlInputs {
        context,
        acquire,
        ttl_seconds,
        payload,
    } = control_inputs(&args, &host)?;
    let names = vec![host.name.clone()];
    let summary = format!("workflow {action} on {}", host.name);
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

    let lifecycle = LifecycleInputs {
        context: context.as_ref(),
        acquire: acquire.as_ref(),
        ttl_seconds,
    };
    let response = apply_control(deck, &host, args.action, &lifecycle).await?;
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

/// The validated lifecycle inputs one control action runs with.
struct LifecycleInputs<'a> {
    context: Option<&'a Context>,
    acquire: Option<&'a Acquire>,
    ttl_seconds: Option<u32>,
}

/// Runs one confirmed lifecycle action on the target.
async fn apply_control(
    deck: &Spacedeck,
    host: &spacedeck::Host,
    action: Action,
    inputs: &LifecycleInputs<'_>,
) -> Result<Response, ErrorData> {
    let transport = deck.transport();
    let applied = match action {
        Action::Acquire => {
            let acquire = required(inputs.acquire, "workflow acquire requires acquire")?;
            workflow::acquire(transport, host, acquire).await
        }
        Action::Renew => {
            let (context, ttl_seconds) = renewal_inputs(inputs)?;
            workflow::renew(transport, host, context, ttl_seconds).await
        }
        Action::Fence => {
            let context = required(inputs.context, "workflow fence requires context")?;
            workflow::fence(transport, host, context).await
        }
        Action::Release => {
            let context = required(inputs.context, "workflow release requires context")?;
            workflow::release(transport, host, context).await
        }
    };
    applied.map_err(workflow_error)
}

/// The lease context and lifetime a renewal cannot run without.
fn renewal_inputs<'a>(inputs: &LifecycleInputs<'a>) -> Result<(&'a Context, u32), ErrorData> {
    let context = required(inputs.context, "workflow renew requires context")?;
    let ttl_seconds = required(inputs.ttl_seconds, "workflow renew requires ttl_seconds")?;
    Ok((context, ttl_seconds))
}

/// The lifecycle input an action cannot run without, else the named refusal.
fn required<T>(input: Option<T>, refusal: &'static str) -> Result<T, ErrorData> {
    input.ok_or_else(|| ErrorData::invalid_params(refusal, None))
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
) -> Result<Json<Gated<SubmitAnswer>>, ErrorData> {
    let host = deck.workflow_context_host(&args.context)?;
    // A stage is new work: outside the host's own window it neither runs nor
    // plans, whatever lease it carries.
    if let Some(refusal) = schedule::window_refusal_now(slice::from_ref(&host)) {
        return Err(FaceError::coded(ErrorCode::NoEligibleHost, refusal).into());
    }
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
    let environment: BTreeMap<_, _> = args
        .env
        .iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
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

    let request = SubmitRequest {
        command: RenderedCommand::Argv(args.argv.clone()),
        cwd: None,
        env: environment,
        tag: Some(format!("workflow:{}", args.stage)),
        manifest_id: None,
        run_id: None,
        gang_id: None,
        rank: None,
        axes: BTreeMap::new(),
        workflow: Some(args.context.clone()),
        workflow_stage: Some(args.stage.clone()),
        workflow_external_work: args.external_work,
        slots: 0,
        log_cap_bytes: launch::DEFAULT_LOG_CAP_BYTES,
        memory_max_bytes: None,
        allow_degraded: false,
        max_tenants: Some(deck.config().limits.max_tenants),
        id: job_id,
    };
    let job_id = deck
        .job_client()
        .submit(&host, &request)
        .await
        .map_err(|error| ErrorData::from(state::coordinated_job_client_error(error)))?;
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
pub async fn copy(deck: &Spacedeck, args: CopyArgs) -> Result<Json<Gated<CopyAnswer>>, ErrorData> {
    let prepare_deck = deck.clone();
    let prepare_args = args.clone();
    let PreparedCopy {
        host,
        profile,
        transfer,
    } = deck
        .run_blocking(move || prepare_copy(&prepare_deck, &prepare_args))
        .await
        .map_err(|error| {
            if error == "blocking read admission is full" {
                workflow_error(WorkflowError::Refused {
                    code: "busy".to_owned(),
                    message: "workflow_copy source validation refused because blocking filesystem admission is full"
                        .to_owned(),
                })
            } else {
                ErrorData::internal_error(
                    format!("workflow_copy source validation task failed: {error}"),
                    None,
                )
            }
        })??;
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
    transfer: &Transfer,
    timeout: Duration,
) -> Result<TransferOutcome, ErrorData> {
    let cancellation = SyncCancellation::new();
    let transfers = [transfer.clone()];
    let operation = sync::execute_all_with_cancel(&transfers, &[], 1, &cancellation);
    tokio::pin!(operation);
    let outcomes = tokio::select! {
        result = &mut operation => result,
        () = time::sleep(timeout) => {
            cancellation.cancel();
            let cleanup = time::timeout(COPY_CLEANUP_TIMEOUT, &mut operation).await;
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
    profile: SyncProfile,
    transfer: Transfer,
}

fn prepare_copy(deck: &Spacedeck, args: &CopyArgs) -> Result<PreparedCopy, ErrorData> {
    let host = deck.workflow_context_host(&args.context)?;
    let configured = sync::lookup(&deck.config().sync, &args.profile)
        .map_err(|error| mcp::profile_lookup_error(&error))?;
    require_copy_profile(configured, &args.profile)?;
    require_copy_destination(deck, configured, args, &host)?;
    require_prepared_source(&args.source, &configured.sources)?;
    let mut profile = configured.clone();
    profile.sources = vec![args.source.clone()];
    let transfer = guarded_copy_transfer(&profile, &host, args)?;
    Ok(PreparedCopy {
        host,
        profile,
        transfer,
    })
}

/// Refuses a profile a workflow copy cannot use: anything but a plain,
/// non-deleting push without verify hooks, daemon destinations or unsafe
/// rsync arguments.
fn require_copy_profile(configured: &SyncProfile, name: &str) -> Result<(), ErrorData> {
    configured
        .validate(name)
        .map_err(|error| ErrorData::invalid_params(error.to_string(), None))?;
    if configured.direction != Direction::Push {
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
    reject_unsafe_rsync_args(&configured.rsync_args)
}

/// Refuses a copy whose context host is outside the profile's host set or
/// whose destination is not the profile's configured one.
fn require_copy_destination(
    deck: &Spacedeck,
    configured: &SyncProfile,
    args: &CopyArgs,
    host: &spacedeck::Host,
) -> Result<(), ErrorData> {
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
    Ok(())
}

/// The profile's transfer to the context host, with the stage's workflow
/// guard bound into its argv.
fn guarded_copy_transfer(
    profile: &SyncProfile,
    host: &spacedeck::Host,
    args: &CopyArgs,
) -> Result<Transfer, ErrorData> {
    let mut transfer = profile
        .transfer_for_host(&args.profile, host, false)
        .map_err(|error| match error {
            SyncError::HostWindowClosed { .. } => state::transfer_error(&error).into(),
            _ => ErrorData::invalid_params(error.to_string(), None),
        })?;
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
    Ok(transfer)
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
    let metadata = fs::symlink_metadata(source_path).map_err(|error| {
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
    paths::expand_tilde(path)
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
                "code": ErrorCode::Unreachable,
                "retryable": false,
            })),
        ),
        WorkflowError::Transport(error) => transport_workflow_error(&error, false),
    }
}

/// A workflow call whose host did not answer: `unreachable`, naming the host,
/// rather than an internal error with no code.
fn transport_workflow_error(error: &TransportError, retryable: bool) -> ErrorData {
    ErrorData::internal_error(
        error.to_string(),
        Some(json!({
            "code": ErrorCode::Unreachable,
            "host": error.host(),
            "retryable": retryable,
        })),
    )
}

#[cfg(test)]
#[path = "workflow/tests.rs"]
mod tests;
