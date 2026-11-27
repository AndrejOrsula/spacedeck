use std::collections::BTreeMap;

use serde_json::json;

use spacedeck::contract::ExitCode;
use spacedeck::inventory::Host;
use spacedeck::manifest::RenderedCommand;
use spacedeck::workflow::{Acquire, Context, Response};

use crate::error::CliError;

use super::args::{
    WorkflowAcquireArgs, WorkflowLeaseArgs, WorkflowQueryArgs, WorkflowRenewArgs,
    WorkflowSubmitArgs,
};
use super::{guard, output};
use spacedeck::contract::ErrorCode;
use spacedeck::job::JobId;
use spacedeck::jobs::SubmitRequest;
use spacedeck::{contract, launch, schedule, workflow};
use std::slice;

/// Reads a workflow query without writing an audit record or plan.
pub(super) async fn query(
    cli: &crate::Cli,
    args: &WorkflowQueryArgs,
) -> Result<ExitCode, CliError> {
    let (config, inventory) = crate::load(cli)?;
    let host = guard::singleton_host(cli, &inventory, &args.on, false)?;
    let transport = crate::transport(&config, false);
    let response = workflow::query(&transport, &host).await?;
    output::print_response(cli, "workflow query", &response);
    Ok(ExitCode::Success)
}

/// Acquires a workflow lease after validating target identity and the plan rail.
pub(super) async fn acquire(
    cli: &crate::Cli,
    args: &WorkflowAcquireArgs,
) -> Result<ExitCode, CliError> {
    let (config, host, request) = acquire_request(cli, args)?;
    let transport = crate::transport(&config, false);

    // The private request pins machine and boot identity. Querying before the
    // confirmation check rejects a stale file before changing the target or
    // spending an approval token.
    let identity = workflow::query(&transport, &host).await?;
    ensure_same_boot(&identity, &request)?;

    let action = "workflow acquire";
    if !guard::gate(
        cli,
        &config,
        &transport,
        &host,
        action,
        "acquire workflow ownership",
        output::safe_argv(["--request", "<private>"]),
        json!({"kind": "workflow", "operation": "acquire", "request": request.clone()}),
        args.plan,
        args.plan_token.as_deref(),
    )? {
        return Ok(ExitCode::Success);
    }

    let response = workflow::acquire(&transport, &host, &request)
        .await
        .map_err(guard::after_gate)?;
    output::record_success(action, &host, output::safe_argv(["--request", "<private>"]));
    output::print_response(cli, action, &response);
    Ok(ExitCode::Success)
}

/// The configuration, the one host `--on` names, and the validated acquire
/// request.
fn acquire_request(
    cli: &crate::Cli,
    args: &WorkflowAcquireArgs,
) -> Result<(spacedeck::Config, Host, Acquire), CliError> {
    let (config, inventory) = crate::load(cli)?;
    let host = guard::singleton_host(cli, &inventory, &args.on, true)?;
    let request: Acquire = guard::read_json_file(&args.request, "acquire request")?;
    request.validate().map_err(|error| error.to_string())?;
    Ok((config, host, request))
}

/// Refuses an acquire request written for another machine or an earlier boot.
fn ensure_same_boot(identity: &Response, request: &Acquire) -> Result<(), CliError> {
    if identity.machine_id != request.machine_id || identity.boot_id != request.boot_id {
        return Err(
            "acquire request machine or boot identity differs from the selected target; refresh the request"
                .to_owned().into(),
        );
    }
    Ok(())
}

/// Renews a workflow lease.
pub(super) async fn renew(
    cli: &crate::Cli,
    args: &WorkflowRenewArgs,
) -> Result<ExitCode, CliError> {
    guard::ensure_ttl_seconds(args.ttl_seconds)?;
    let (config, host, context) = guard::leased_target(cli, &args.on, &args.lease)?;
    let transport = crate::transport(&config, false);
    let action = "workflow renew";
    if !guard::gate(
        cli,
        &config,
        &transport,
        &host,
        action,
        "renew workflow ownership",
        output::safe_argv([
            "--lease",
            "<public-context>",
            "--ttl-seconds",
            &args.ttl_seconds.to_string(),
        ]),
        json!({
            "kind": "workflow",
            "operation": "renew",
            "context": context.clone(),
            "ttl_seconds": args.ttl_seconds,
        }),
        args.plan,
        args.plan_token.as_deref(),
    )? {
        return Ok(ExitCode::Success);
    }
    let response = workflow::renew(&transport, &host, &context, args.ttl_seconds)
        .await
        .map_err(guard::after_gate)?;
    output::record_success(
        action,
        &host,
        output::safe_argv([
            "--lease",
            "<public-context>",
            "--ttl-seconds",
            &args.ttl_seconds.to_string(),
        ]),
    );
    output::print_response(cli, action, &response);
    Ok(ExitCode::Success)
}

/// Fences a workflow lease.
pub(super) async fn fence(
    cli: &crate::Cli,
    args: &WorkflowLeaseArgs,
) -> Result<ExitCode, CliError> {
    lease_control(cli, args, "workflow fence", LeaseOperation::Fence).await
}

/// Releases a workflow lease.
pub(super) async fn release(
    cli: &crate::Cli,
    args: &WorkflowLeaseArgs,
) -> Result<ExitCode, CliError> {
    lease_control(cli, args, "workflow release", LeaseOperation::Release).await
}

#[derive(Debug, Clone, Copy)]
enum LeaseOperation {
    Fence,
    Release,
}

async fn lease_control(
    cli: &crate::Cli,
    args: &WorkflowLeaseArgs,
    action: &'static str,
    operation: LeaseOperation,
) -> Result<ExitCode, CliError> {
    let (config, host, context) = guard::leased_target(cli, &args.on, &args.lease)?;
    let transport = crate::transport(&config, false);
    if !guard::gate(
        cli,
        &config,
        &transport,
        &host,
        action,
        action.strip_prefix("workflow ").unwrap_or(action),
        output::safe_argv(["--lease", "<public-context>"]),
        json!({"kind": "workflow", "operation": action, "context": context.clone()}),
        args.plan,
        args.plan_token.as_deref(),
    )? {
        return Ok(ExitCode::Success);
    }
    let response = match operation {
        LeaseOperation::Fence => workflow::fence(&transport, &host, &context).await,
        LeaseOperation::Release => workflow::release(&transport, &host, &context).await,
    }
    .map_err(guard::after_gate)?;
    output::record_success(
        action,
        &host,
        output::safe_argv(["--lease", "<public-context>"]),
    );
    output::print_response(cli, action, &response);
    Ok(ExitCode::Success)
}

/// Submits one zero-slot detached workflow stage.
pub(super) async fn submit(
    cli: &crate::Cli,
    args: &WorkflowSubmitArgs,
) -> Result<ExitCode, CliError> {
    ensure_stage_command(args)?;
    let (config, host, context) = guard::leased_target(cli, &args.on, &args.lease)?;
    // A stage is new work: outside the host's own window it neither runs nor
    // plans, whatever lease it carries.
    if let Some(refusal) = schedule::window_refusal_now(slice::from_ref(&host)) {
        return Err(CliError::classified(refusal, ErrorCode::NoEligibleHost));
    }
    let job_id = args
        .job_id
        .as_deref()
        .map(JobId::parse)
        .transpose()
        .map_err(|_| "workflow --job-id must be a valid spacedeck job id".to_owned())?;
    let transport = crate::transport(&config, false);
    let action = "workflow submit";
    if !guard::gate(
        cli,
        &config,
        &transport,
        &host,
        action,
        "submit one guarded workflow stage",
        output::submit_safe_argv(&args.stage, args.external_work),
        json!({
            "kind": "workflow",
            "operation": "submit",
            "context": context.clone(),
            "stage": args.stage.clone(),
            "argv": args.command.clone(),
            "job_id": job_id.clone(),
            "external_work": args.external_work,
        }),
        args.plan,
        args.plan_token.as_deref(),
    )? {
        return Ok(ExitCode::Success);
    }

    let request = stage_request(args, &config, &context, job_id);
    let client = spacedeck::jobs::JobClient::new(&transport);
    let job_id = client
        .submit(&host, &request)
        .await
        .map_err(guard::after_gate)?;
    output::record_success(
        action,
        &host,
        output::submit_safe_argv(&args.stage, args.external_work),
    );
    print_submitted(cli, action, &host, args, &job_id, &context);
    Ok(ExitCode::Success)
}

/// Refuses a stage id or a command a workflow stage cannot carry.
fn ensure_stage_command(args: &WorkflowSubmitArgs) -> Result<(), CliError> {
    guard::ensure_stage_id(&args.stage)?;
    if args.command.is_empty() || args.command.iter().any(|arg| arg.contains('\0')) {
        return Err("workflow submit command must contain non-NUL argv"
            .to_owned()
            .into());
    }
    Ok(())
}

/// The zero-slot detached job a workflow stage submits.
fn stage_request(
    args: &WorkflowSubmitArgs,
    config: &spacedeck::Config,
    context: &Context,
    job_id: Option<JobId>,
) -> SubmitRequest {
    SubmitRequest {
        command: RenderedCommand::Argv(args.command.clone()),
        cwd: None,
        env: BTreeMap::new(),
        tag: Some(format!("workflow:{}", args.stage)),
        manifest_id: None,
        run_id: None,
        gang_id: None,
        rank: None,
        axes: BTreeMap::new(),
        slots: 0,
        log_cap_bytes: launch::DEFAULT_LOG_CAP_BYTES,
        memory_max_bytes: None,
        allow_degraded: false,
        max_tenants: Some(config.limits.max_tenants),
        id: job_id,
        workflow: Some(context.clone()),
        workflow_stage: Some(args.stage.clone()),
        workflow_external_work: args.external_work,
    }
}

/// Says which job the stage became.
fn print_submitted(
    cli: &crate::Cli,
    action: &str,
    host: &Host,
    args: &WorkflowSubmitArgs,
    job_id: &JobId,
    context: &Context,
) {
    if cli.json {
        output::print_json(&json!({
            "schema": contract::SCHEMA,
            "ok": true,
            "command": action,
            "host": host.name,
            "job_id": job_id,
            "workflow": context,
            "external_work": args.external_work,
        }));
    } else {
        println!("{}: submitted workflow stage {}", host.name, args.stage);
        println!("job: {job_id}");
    }
}
