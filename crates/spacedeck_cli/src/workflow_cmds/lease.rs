use std::collections::BTreeMap;

use serde_json::json;

use spacedeck::contract::ExitCode;
use spacedeck::manifest::RenderedCommand;
use spacedeck::workflow::{Acquire, Context};

use crate::error::CliError;

use super::args::{
    WorkflowAcquireArgs, WorkflowLeaseArgs, WorkflowQueryArgs, WorkflowRenewArgs,
    WorkflowSubmitArgs,
};
use super::guard::{
    after_gate, ensure_context_host, ensure_stage_id, ensure_ttl_seconds, gate, read_context,
    read_json_file, singleton_host,
};
use super::output::{print_json, print_response, record_success, safe_argv, submit_safe_argv};

/// Reads a workflow query without writing an audit record or plan.
pub(super) async fn query(
    cli: &crate::Cli,
    args: &WorkflowQueryArgs,
) -> Result<ExitCode, CliError> {
    let (config, inventory) = crate::load(cli)?;
    let host = singleton_host(cli, &inventory, &args.on, false)?;
    let transport = crate::transport(&config, false);
    let response = spacedeck::workflow::query(&transport, &host).await?;
    print_response(cli, "workflow query", &response);
    Ok(ExitCode::Success)
}

/// Acquires a workflow lease after validating target identity and the plan rail.
pub(super) async fn acquire(
    cli: &crate::Cli,
    args: &WorkflowAcquireArgs,
) -> Result<ExitCode, CliError> {
    let (config, inventory) = crate::load(cli)?;
    let host = singleton_host(cli, &inventory, &args.on, true)?;
    let request: Acquire = read_json_file(&args.request, "acquire request")?;
    request.validate().map_err(|error| error.to_string())?;
    let transport = crate::transport(&config, false);

    // The private request pins machine and boot identity. Querying before the
    // gate makes a stale file a refusal before any target mutation or approval
    // token is spent.
    let identity = spacedeck::workflow::query(&transport, &host).await?;
    if identity.machine_id != request.machine_id || identity.boot_id != request.boot_id {
        return Err(
            "acquire request machine or boot identity differs from the selected target; refresh the request"
                .to_owned().into(),
        );
    }

    let action = "workflow acquire";
    if !gate(
        cli,
        &config,
        &transport,
        &host,
        action,
        "acquire workflow ownership",
        safe_argv(["--request", "<private>"]),
        json!({"kind": "workflow", "operation": "acquire", "request": request.clone()}),
        args.plan,
        args.plan_token.as_deref(),
    )? {
        return Ok(ExitCode::Success);
    }

    let response = spacedeck::workflow::acquire(&transport, &host, &request)
        .await
        .map_err(after_gate)?;
    record_success(action, &host, safe_argv(["--request", "<private>"]));
    print_response(cli, action, &response);
    Ok(ExitCode::Success)
}

/// Renews a workflow lease.
pub(super) async fn renew(
    cli: &crate::Cli,
    args: &WorkflowRenewArgs,
) -> Result<ExitCode, CliError> {
    ensure_ttl_seconds(args.ttl_seconds)?;
    let (config, inventory) = crate::load(cli)?;
    let host = singleton_host(cli, &inventory, &args.on, true)?;
    let context: Context = read_context(&args.lease)?;
    ensure_context_host(&host, &context)?;
    let transport = crate::transport(&config, false);
    let action = "workflow renew";
    if !gate(
        cli,
        &config,
        &transport,
        &host,
        action,
        "renew workflow ownership",
        safe_argv([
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
    let response = spacedeck::workflow::renew(&transport, &host, &context, args.ttl_seconds)
        .await
        .map_err(after_gate)?;
    record_success(
        action,
        &host,
        safe_argv([
            "--lease",
            "<public-context>",
            "--ttl-seconds",
            &args.ttl_seconds.to_string(),
        ]),
    );
    print_response(cli, action, &response);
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
    let (config, inventory) = crate::load(cli)?;
    let host = singleton_host(cli, &inventory, &args.on, true)?;
    let context: Context = read_context(&args.lease)?;
    ensure_context_host(&host, &context)?;
    let transport = crate::transport(&config, false);
    if !gate(
        cli,
        &config,
        &transport,
        &host,
        action,
        action.strip_prefix("workflow ").unwrap_or(action),
        safe_argv(["--lease", "<public-context>"]),
        json!({"kind": "workflow", "operation": action, "context": context.clone()}),
        args.plan,
        args.plan_token.as_deref(),
    )? {
        return Ok(ExitCode::Success);
    }
    let response = match operation {
        LeaseOperation::Fence => spacedeck::workflow::fence(&transport, &host, &context).await,
        LeaseOperation::Release => spacedeck::workflow::release(&transport, &host, &context).await,
    }
    .map_err(after_gate)?;
    record_success(action, &host, safe_argv(["--lease", "<public-context>"]));
    print_response(cli, action, &response);
    Ok(ExitCode::Success)
}

/// Submits one zero-slot detached workflow stage.
pub(super) async fn submit(
    cli: &crate::Cli,
    args: &WorkflowSubmitArgs,
) -> Result<ExitCode, CliError> {
    ensure_stage_id(&args.stage)?;
    if args.command.is_empty() || args.command.iter().any(|arg| arg.contains('\0')) {
        return Err("workflow submit command must contain non-NUL argv"
            .to_owned()
            .into());
    }
    let (config, inventory) = crate::load(cli)?;
    let host = singleton_host(cli, &inventory, &args.on, true)?;
    let context: Context = read_context(&args.lease)?;
    ensure_context_host(&host, &context)?;
    // A stage is new work: outside the host's own window it neither runs nor
    // plans, whatever lease it carries.
    if let Some(refusal) = spacedeck::schedule::window_refusal_now(std::slice::from_ref(&host)) {
        return Err(CliError::classified(
            refusal,
            spacedeck::contract::ErrorCode::NoEligibleHost,
        ));
    }
    let job_id = args
        .job_id
        .as_deref()
        .map(spacedeck::job::JobId::parse)
        .transpose()
        .map_err(|_| "workflow --job-id must be a valid spacedeck job id".to_owned())?;
    let transport = crate::transport(&config, false);
    let action = "workflow submit";
    if !gate(
        cli,
        &config,
        &transport,
        &host,
        action,
        "submit one guarded workflow stage",
        submit_safe_argv(&args.stage, args.external_work),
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

    let request = spacedeck::jobs::SubmitRequest {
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
        log_cap_bytes: spacedeck::launch::DEFAULT_LOG_CAP_BYTES,
        memory_max_bytes: None,
        allow_degraded: false,
        max_tenants: Some(config.limits.max_tenants),
        id: job_id,
        workflow: Some(context.clone()),
        workflow_stage: Some(args.stage.clone()),
        workflow_external_work: args.external_work,
    };
    let client = spacedeck::jobs::JobClient::new(&transport);
    let job_id = client.submit(&host, &request).await.map_err(after_gate)?;
    record_success(
        action,
        &host,
        submit_safe_argv(&args.stage, args.external_work),
    );
    if cli.json {
        print_json(&json!({
            "schema": spacedeck::contract::SCHEMA,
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
    Ok(ExitCode::Success)
}
