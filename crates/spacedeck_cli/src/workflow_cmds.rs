//! CLI adapter for target-owned host workflow leases.
//!
//! Workflow is deliberately a singleton-host interface.  A workflow lease
//! names a concrete inventory identity, so expanding a set here would make a
//! private context look valid for a different target.  The target workflow
//! protocol remains in [`spacedeck::workflow`]; this module only reads bounded
//! files, applies the CLI approval rail, and formats the face's result.

use std::collections::BTreeMap;
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Args, Subcommand};
use serde_json::{Value, json};

use spacedeck::audit::{AuditEntry, Face};
use spacedeck::contract::{ExitCode, Summary};
use spacedeck::inventory::Host;
use spacedeck::manifest::RenderedCommand;
use spacedeck::transport::Transport;
use spacedeck::workflow::{Acquire, Context, Response};

use crate::error::CliError;

/// Maximum bytes accepted from a private acquire request or public lease file.
pub const CONTROL_FILE_BYTES: usize = 64 * 1024;
/// Default bound for a guarded source transfer when config leaves the command
/// timeout disabled.
pub const DEFAULT_COPY_TIMEOUT: Duration = Duration::from_secs(45 * 60);

/// `spacedeck workflow` subcommands.
#[derive(Debug, Subcommand)]
pub enum WorkflowCommand {
    /// Read target identity and current ownership without changing state.
    Query(WorkflowQueryArgs),
    /// Acquire ownership from a bounded private request file.
    Acquire(WorkflowAcquireArgs),
    /// Extend the matching ownership lease.
    Renew(WorkflowRenewArgs),
    /// Revoke the generation and wait for guarded writers to stop.
    Fence(WorkflowLeaseArgs),
    /// Release ownership after all guarded stages have finished.
    Release(WorkflowLeaseArgs),
    /// Submit one zero-slot detached job under a workflow lease.
    Submit(WorkflowSubmitArgs),
    /// Push one immutable workflow source directory under a workflow lease.
    Copy(WorkflowCopyArgs),
}

/// Arguments shared by the read-only query.
#[derive(Debug, Args)]
pub struct WorkflowQueryArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
}

/// Arguments for `workflow acquire`.
#[derive(Debug, Args)]
pub struct WorkflowAcquireArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
    /// Private JSON acquisition request, capped at 64 KiB.
    #[arg(long, value_name = "FILE")]
    pub request: PathBuf,
    /// Mint a plan token and perform no target mutation.
    #[arg(long, conflicts_with = "plan_token")]
    pub plan: bool,
    /// Spend a plan token minted for this exact request.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub plan_token: Option<String>,
}

/// Arguments for lease operations that have no additional scalar.
#[derive(Debug, Args)]
pub struct WorkflowLeaseArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
    /// Public JSON `Context`, capped at 64 KiB.
    #[arg(long, value_name = "FILE")]
    pub lease: PathBuf,
    /// Mint a plan token and perform no target mutation.
    #[arg(long, conflicts_with = "plan_token")]
    pub plan: bool,
    /// Spend a plan token minted for this exact request.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub plan_token: Option<String>,
}

/// Arguments for `workflow renew`.
#[derive(Debug, Args)]
pub struct WorkflowRenewArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
    /// Public JSON `Context`, capped at 64 KiB.
    #[arg(long, value_name = "FILE")]
    pub lease: PathBuf,
    /// New idle lease duration in seconds.
    #[arg(
        long,
        value_name = "SECONDS",
        default_value_t = spacedeck::workflow::DEFAULT_TTL_SECONDS
    )]
    pub ttl_seconds: u32,
    /// Mint a plan token and perform no target mutation.
    #[arg(long, conflicts_with = "plan_token")]
    pub plan: bool,
    /// Spend a plan token minted for this exact request.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub plan_token: Option<String>,
}

/// Arguments for `workflow submit`.
#[derive(Debug, Args)]
pub struct WorkflowSubmitArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
    /// Public JSON `Context`, capped at 64 KiB.
    #[arg(long, value_name = "FILE")]
    pub lease: PathBuf,
    /// Stable stage identity used by target supervision and job attribution.
    #[arg(long, value_name = "ID")]
    pub stage: String,
    /// Optional preassigned job id for lost-response reconciliation.
    #[arg(long, value_name = "JOB_ID")]
    pub job_id: Option<String>,
    /// Mark this stage as external work. The target proves completion only
    /// after a normal exit 0 and descendant-tree quiescence; failure,
    /// interruption, controller loss, or reboot stays indeterminate until a
    /// daemon-specific terminal proof exists.
    #[arg(long)]
    pub external_work: bool,
    /// Command argv. Put `--` before a command whose first word starts `-`.
    #[arg(
        value_name = "ARGV",
        trailing_var_arg = true,
        allow_hyphen_values = true,
        required = true,
        num_args = 1..
    )]
    pub command: Vec<String>,
    /// Mint a plan token and perform no target mutation.
    #[arg(long, conflicts_with = "plan_token")]
    pub plan: bool,
    /// Spend a plan token minted for this exact request.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub plan_token: Option<String>,
}

/// Arguments for `workflow copy`.
#[derive(Debug, Args)]
pub struct WorkflowCopyArgs {
    /// Exact inventory host name. Host sets and external names are refused.
    #[arg(long, value_name = "HOST")]
    pub on: String,
    /// Public JSON `Context`, capped at 64 KiB.
    #[arg(long, value_name = "FILE")]
    pub lease: PathBuf,
    /// Stable stage identity used by target supervision.
    #[arg(long, value_name = "ID")]
    pub stage: String,
    /// Immutable local workflow source directory.
    #[arg(long, value_name = "DIR")]
    pub source: String,
    /// Target destination directory.
    #[arg(long, value_name = "PATH")]
    pub destination: String,
    /// Mint a plan token and perform no target mutation.
    #[arg(long, conflicts_with = "plan_token")]
    pub plan: bool,
    /// Spend a plan token minted for this exact request.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub plan_token: Option<String>,
}

/// Dispatches one workflow subcommand.
pub async fn run(cli: &crate::Cli, command: &WorkflowCommand) -> Result<ExitCode, CliError> {
    match command {
        WorkflowCommand::Query(args) => query(cli, args).await,
        WorkflowCommand::Acquire(args) => acquire(cli, args).await,
        WorkflowCommand::Renew(args) => renew(cli, args).await,
        WorkflowCommand::Fence(args) => fence(cli, args).await,
        WorkflowCommand::Release(args) => release(cli, args).await,
        WorkflowCommand::Submit(args) => submit(cli, args).await,
        WorkflowCommand::Copy(args) => copy(cli, args).await,
    }
}

/// Reads a workflow query without writing an audit record or plan.
async fn query(cli: &crate::Cli, args: &WorkflowQueryArgs) -> Result<ExitCode, CliError> {
    let (config, inventory) = crate::load(cli)?;
    let host = singleton_host(cli, &inventory, &args.on, false)?;
    let transport = crate::transport(&config, false);
    let response = spacedeck::workflow::query(&transport, &host).await?;
    print_response(cli, "workflow query", &response);
    Ok(ExitCode::Success)
}

/// Acquires a workflow lease after validating target identity and the plan rail.
async fn acquire(cli: &crate::Cli, args: &WorkflowAcquireArgs) -> Result<ExitCode, CliError> {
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
async fn renew(cli: &crate::Cli, args: &WorkflowRenewArgs) -> Result<ExitCode, CliError> {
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
async fn fence(cli: &crate::Cli, args: &WorkflowLeaseArgs) -> Result<ExitCode, CliError> {
    lease_control(cli, args, "workflow fence", LeaseOperation::Fence).await
}

/// Releases a workflow lease.
async fn release(cli: &crate::Cli, args: &WorkflowLeaseArgs) -> Result<ExitCode, CliError> {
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
async fn submit(cli: &crate::Cli, args: &WorkflowSubmitArgs) -> Result<ExitCode, CliError> {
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
    let job_id = client.submit(&host, &request).await?;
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

/// Copies an immutable source directory through the guarded rsync path.
async fn copy(cli: &crate::Cli, args: &WorkflowCopyArgs) -> Result<ExitCode, CliError> {
    ensure_stage_id(&args.stage)?;
    let source_path = expand_home(&args.source);
    ensure_snapshot_dir(&source_path)?;
    if args.destination.is_empty() || args.destination.contains('\0') {
        return Err(
            "workflow copy destination must be non-empty and contain no NUL"
                .to_owned()
                .into(),
        );
    }
    let (config, inventory) = crate::load(cli)?;
    let host = singleton_host(cli, &inventory, &args.on, true)?;
    let context: Context = read_context(&args.lease)?;
    ensure_context_host(&host, &context)?;
    let transfer = prepare_workflow_copy(
        &host,
        &context,
        &args.stage,
        &source_path,
        &args.destination,
    )?;
    let transport = crate::transport(&config, false);
    let action = "workflow copy";
    if !gate(
        cli,
        &config,
        &transport,
        &host,
        action,
        "copy one immutable workflow source directory",
        safe_argv([
            "--lease",
            "<public-context>",
            "--stage",
            &args.stage,
            "--source",
            "<snapshot>",
            "--destination",
            &args.destination,
        ]),
        json!({
            "kind": "workflow",
            "operation": "copy",
            "context": context.clone(),
            "stage": args.stage.clone(),
            "source": args.source.clone(),
            "destination": args.destination.clone(),
            "transfer_argv": transfer.argv.clone(),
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
        }),
        args.plan,
        args.plan_token.as_deref(),
    )? {
        return Ok(ExitCode::Success);
    }
    let timeout = workflow_copy_timeout(&config);
    let outcome = match execute_workflow_copy(&transfer, timeout).await {
        Ok(outcome) => outcome,
        Err(error) => {
            record_copy_outcome(
                action,
                &host,
                safe_argv([
                    "--lease",
                    "<public-context>",
                    "--stage",
                    &args.stage,
                    "--source",
                    "<snapshot>",
                    "--destination",
                    &args.destination,
                ]),
                false,
            );
            // The transfer had started; a failure here is never exit 2.
            return Err(CliError::total_failure(error));
        }
    };
    Ok(finish_workflow_copy(
        cli, action, &host, args, &context, &outcome,
    ))
}

fn prepare_workflow_copy(
    host: &Host,
    context: &Context,
    stage: &str,
    source: &str,
    destination: &str,
) -> Result<spacedeck::sync::Transfer, String> {
    let profile =
        spacedeck::sync::SyncProfile::copy(&host.name, vec![source.to_owned()], destination);
    // `SyncProfile::copy` has delete disabled.  This is the only extra rsync
    // argument: the target-side workflow controller owns the remote command.
    profile
        .validate("workflow copy")
        .map_err(|error| error.to_string())?;
    let mut transfer = profile
        .transfer_for_host("workflow copy", host, false)
        .map_err(|error| error.to_string())?;
    if host.local {
        transfer.argv = spacedeck::workflow::guarded_argv_for_directory(
            context,
            stage,
            &transfer.destination,
            &transfer.argv,
        )
        .map_err(|error| error.to_string())?;
        transfer.mark_local_parent_guarded();
    } else {
        let guarded_path =
            spacedeck::workflow::rsync_path_for_directory(context, stage, destination)
                .map_err(|error| error.to_string())?;
        transfer
            .argv
            .insert(1, format!("--rsync-path={guarded_path}"));
    }
    Ok(transfer)
}

fn finish_workflow_copy(
    cli: &crate::Cli,
    action: &str,
    host: &Host,
    args: &WorkflowCopyArgs,
    context: &Context,
    outcome: &spacedeck::sync::TransferOutcome,
) -> ExitCode {
    let ok = outcome.ok();
    record_copy_outcome(
        action,
        host,
        safe_argv([
            "--lease",
            "<public-context>",
            "--stage",
            &args.stage,
            "--source",
            "<snapshot>",
            "--destination",
            &args.destination,
        ]),
        ok,
    );
    if cli.json {
        print_json(&json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": ok,
            "command": action,
            "host": host.name,
            "status": if ok { "completed" } else { "failed" },
            "exit": outcome.exit,
            "truncated": outcome.truncated,
            "workflow": context,
        }));
    } else if ok {
        println!(
            "{}: workflow copy completed (exit {})",
            host.name, outcome.exit
        );
    } else {
        println!(
            "{}: workflow copy failed (exit {})",
            host.name, outcome.exit
        );
    }
    if ok {
        ExitCode::Success
    } else {
        ExitCode::TotalFailure
    }
}

/// Ensures `--on` names one configured host, without host-set expansion.
fn singleton_host(
    cli: &crate::Cli,
    inventory: &spacedeck::Inventory,
    name: &str,
    mutation: bool,
) -> Result<Host, String> {
    if cli.unsafe_any_host {
        return Err(
            "workflow requires an exact inventory host; --unsafe-any-host is not supported"
                .to_owned(),
        );
    }
    let Some(host) = inventory.get(name) else {
        return Err(format!(
            "workflow --on must name exactly one inventory host; {name:?} is not an inventory identity"
        ));
    };
    if mutation {
        spacedeck::inventory::no_exec_refusal(std::slice::from_ref(host)).map_or(Ok(()), Err)?;
    }
    Ok(host.clone())
}

fn ensure_context_host(host: &Host, context: &Context) -> Result<(), String> {
    context.validate().map_err(|error| error.to_string())?;
    if context.host != host.name || context.state_base != host.state_root {
        return Err(
            "workflow lease host or state base differs from the selected inventory host".to_owned(),
        );
    }
    Ok(())
}

fn ensure_stage_id(stage: &str) -> Result<(), String> {
    if stage.is_empty()
        || stage.len() > 128
        || !stage
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    {
        return Err(
            "workflow stage must contain 1..128 ASCII letters, digits, dots, underscores or hyphens"
                .to_owned(),
        );
    }
    Ok(())
}

fn ensure_ttl_seconds(seconds: u32) -> Result<(), String> {
    if !(spacedeck::workflow::MIN_TTL_SECONDS..=spacedeck::workflow::MAX_TTL_SECONDS)
        .contains(&seconds)
    {
        return Err(format!(
            "ttl_seconds must be {}..{}",
            spacedeck::workflow::MIN_TTL_SECONDS,
            spacedeck::workflow::MAX_TTL_SECONDS
        ));
    }
    Ok(())
}

fn workflow_copy_timeout(config: &spacedeck::Config) -> Duration {
    if config.defaults.command_timeout.is_zero() {
        DEFAULT_COPY_TIMEOUT
    } else {
        config.defaults.command_timeout
    }
}

fn ensure_snapshot_dir(path: &str) -> Result<(), String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| format!("workflow source snapshot is unavailable: {error}"))?;
    if !metadata.is_dir() {
        return Err("workflow source must be an immutable directory snapshot".to_owned());
    }
    Ok(())
}

async fn execute_workflow_copy(
    transfer: &spacedeck::sync::Transfer,
    timeout: Duration,
) -> Result<spacedeck::sync::TransferOutcome, String> {
    let cancellation = spacedeck::sync::SyncCancellation::new();
    let operation = spacedeck::sync::execute_all_with_cancel(
        std::slice::from_ref(transfer),
        &[],
        1,
        &cancellation,
    );
    tokio::pin!(operation);
    if let Ok(result) = tokio::time::timeout(timeout, &mut operation).await {
        return result
            .map_err(|error| error.to_string())?
            .into_iter()
            .next()
            .ok_or_else(|| "workflow copy returned no transfer outcome".to_owned());
    }
    cancellation.cancel();
    let cleanup = (&mut operation).await;
    let detail = cleanup
        .err()
        .map(|error| format!(": cleanup reported {error}"))
        .unwrap_or_default();
    Err(format!(
        "workflow copy timed out after {} seconds; remote transfer state is unknown{}",
        timeout.as_secs(),
        detail
    ))
}

fn expand_home(path: &str) -> String {
    match path.strip_prefix("~/") {
        Some(rest) => {
            std::env::var("HOME").map_or_else(|_| path.to_owned(), |home| format!("{home}/{rest}"))
        }
        None => path.to_owned(),
    }
}

fn read_context(path: &Path) -> Result<Context, String> {
    let context: Context = read_json_file(path, "workflow lease")?;
    context.validate().map_err(|error| error.to_string())?;
    Ok(context)
}

fn read_json_file<T>(path: &Path, label: &str) -> Result<T, String>
where
    T: serde::de::DeserializeOwned,
{
    let metadata =
        fs::symlink_metadata(path).map_err(|error| format!("could not read {label}: {error}"))?;
    if !metadata.is_file() {
        return Err(format!("{label} must be a regular file"));
    }
    if metadata.len() > CONTROL_FILE_BYTES as u64 {
        return Err(format!(
            "{label} exceeds the {CONTROL_FILE_BYTES}-byte input limit"
        ));
    }
    let file = fs::File::open(path).map_err(|error| format!("could not read {label}: {error}"))?;
    let capacity = usize::try_from(metadata.len())
        .map_err(|_| format!("{label} size is too large for this platform"))?;
    let mut bytes = Vec::with_capacity(capacity);
    file.take((CONTROL_FILE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("could not read {label}: {error}"))?;
    if bytes.len() > CONTROL_FILE_BYTES {
        return Err(format!(
            "{label} exceeds the {CONTROL_FILE_BYTES}-byte input limit"
        ));
    }
    serde_json::from_slice(&bytes).map_err(|error| format!("invalid {label} JSON: {error}"))
}

/// A failure after `gate` has spent the plan token: the token is gone, so
/// nothing about this call is "nothing ran, retry freely" — never exit 2.
fn after_gate(error: spacedeck::workflow::WorkflowError) -> CliError {
    let error = CliError::from(error);
    if error.exit == ExitCode::Usage {
        // `WorkflowError::Invalid` here means the request the gate accepted
        // was then rejected locally: not the caller's mistake, and the token
        // is spent, so it is classified as an internal total failure.
        error
            .with_exit(ExitCode::TotalFailure)
            .with_code(spacedeck::contract::ErrorCode::Internal)
    } else {
        error
    }
}

/// Applies the shared plan/confirm rail. `false` means a public plan was
/// printed and the caller must stop before target mutation.
#[allow(clippy::too_many_arguments)]
fn gate(
    cli: &crate::Cli,
    config: &spacedeck::Config,
    transport: &dyn Transport,
    host: &Host,
    action: &str,
    summary: &str,
    argv: Vec<String>,
    mut payload: Value,
    plan_only: bool,
    plan_token: Option<&str>,
) -> Result<bool, CliError> {
    let store = spacedeck::plan::PlanStore::discover().ok_or_else(|| {
        "no state directory: neither an absolute $XDG_STATE_HOME nor an absolute $HOME is set"
            .to_owned()
    })?;
    let identity = Transport::approval_identity(transport, host)?;
    payload["transport_identity"] = identity;
    let names = vec![host.name.clone()];
    let request = spacedeck::plan::Gate {
        face: Face::Cli,
        action,
        token: plan_token,
        summary,
        on: &host.name,
        argv,
        hosts: &names,
        payload,
        plan_only,
    };
    match spacedeck::plan::check(
        &store,
        &request,
        config.limits.autoconfirm_max_hosts,
        spacedeck::plan::now_secs(),
    )? {
        spacedeck::plan::Gated::Proceed { entry } => {
            if let Some(entry) = entry {
                crate::record(&entry);
            }
            Ok(true)
        }
        spacedeck::plan::Gated::Confirm { entry, plan } => {
            crate::record(&entry);
            print_plan(cli, &plan);
            Ok(false)
        }
    }
}

fn print_plan(cli: &crate::Cli, plan: &spacedeck::plan::Plan) {
    if cli.json {
        print_json(&json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": plan.action,
            "confirmation_required": true,
            "plan_token": plan.token,
            "expires_at": plan.expires_at,
            "action": plan.action,
            "summary": plan.summary,
            "hosts": plan.hosts,
            "next_step": format!("call the same command with --plan-token {}", plan.token),
        }));
    } else {
        println!("plan: {}", plan.summary);
        println!("host: {}", plan.hosts.join(", "));
        println!("plan token: {}", plan.token);
        println!("expires: {}", plan.expires_at);
        println!("repeat with --plan-token {} to execute", plan.token);
    }
}

fn print_response(cli: &crate::Cli, action: &str, response: &Response) {
    if cli.json {
        print_json(&json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": action,
            "workflow": response,
        }));
    } else if let Some(lease) = &response.lease {
        println!(
            "{}: {} ({})",
            response.host, lease.state, response.machine_id
        );
    } else {
        println!("{}: no workflow lease", response.host);
    }
}

fn print_json(value: &Value) {
    // Keep stdout a single contract value. No private request material reaches
    // this function: workflow contexts are public by protocol definition.
    println!("{value}");
}

fn record_success(action: &str, host: &Host, argv: Vec<String>) {
    crate::record(
        &AuditEntry::new(Face::Cli, action)
            .on(&host.name)
            .hosts(vec![host.name.clone()])
            .argv(argv),
    );
}

fn record_copy_outcome(action: &str, host: &Host, argv: Vec<String>, ok: bool) {
    if ok {
        record_success(action, host, argv);
        return;
    }
    crate::record(
        &AuditEntry::new(Face::Cli, action)
            .on(&host.name)
            .hosts(vec![host.name.clone()])
            .argv(argv)
            .summary(Summary {
                total: 1,
                failed: 1,
                ..Summary::default()
            }),
    );
}

fn safe_argv<const N: usize>(parts: [&str; N]) -> Vec<String> {
    parts.into_iter().map(str::to_owned).collect()
}

fn submit_safe_argv(stage: &str, external_work: bool) -> Vec<String> {
    let mut argv = vec![
        "--lease".to_owned(),
        "<public-context>".to_owned(),
        "--stage".to_owned(),
        stage.to_owned(),
    ];
    if external_work {
        argv.push("--external-work".to_owned());
    }
    argv.extend(["--argv".to_owned(), "<private>".to_owned()]);
    argv
}

#[cfg(test)]
mod tests {
    use super::{
        CONTROL_FILE_BYTES, DEFAULT_COPY_TIMEOUT, WorkflowCommand, after_gate, ensure_context_host,
        ensure_stage_id, ensure_ttl_seconds, read_json_file, submit_safe_argv,
        workflow_copy_timeout,
    };
    use clap::Parser;
    use std::fs;

    #[test]
    fn a_failure_after_the_gate_never_claims_nothing_ran() {
        use spacedeck::contract::{ErrorCode, ExitCode};
        use spacedeck::workflow::WorkflowError;
        // The plan token is spent by then, so an `Invalid` that would be exit
        // 2 before the gate is an internal total failure after it.
        let e = after_gate(WorkflowError::Invalid("late".to_owned()));
        assert_eq!(e.exit, ExitCode::TotalFailure);
        assert_eq!(e.code, Some(ErrorCode::Internal));
        // A failure that was already exit 3 keeps its own class.
        let e = after_gate(WorkflowError::Timeout);
        assert_eq!(e.exit, ExitCode::TotalFailure);
        assert_eq!(e.code, Some(ErrorCode::Unreachable));
    }

    fn host(name: &str) -> spacedeck::inventory::Host {
        spacedeck::inventory::Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        }
    }

    fn context(host: &str) -> spacedeck::workflow::Context {
        spacedeck::workflow::Context {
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

    #[test]
    fn parser_requires_exact_workflow_host_and_exposes_read_query() {
        let cli = crate::Cli::try_parse_from([
            "spacedeck",
            "--json",
            "workflow",
            "query",
            "--on",
            "edge",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Some(crate::Command::Workflow(WorkflowCommand::Query(_)))
        ));
    }

    #[test]
    fn parser_keeps_submit_argv_after_separator() {
        let cli = crate::Cli::try_parse_from([
            "spacedeck",
            "workflow",
            "submit",
            "--on",
            "edge",
            "--lease",
            "lease.json",
            "--stage",
            "bootstrap",
            "--",
            "python3",
            "-c",
            "print(1)",
        ])
        .unwrap();
        let Some(crate::Command::Workflow(WorkflowCommand::Submit(args))) = cli.command else {
            panic!("expected workflow submit");
        };
        assert!(!args.external_work);
        assert_eq!(args.command, ["python3", "-c", "print(1)"]);
    }

    #[test]
    fn parser_accepts_external_work_policy_before_submit_argv() {
        let cli = crate::Cli::try_parse_from([
            "spacedeck",
            "workflow",
            "submit",
            "--on",
            "edge",
            "--lease",
            "lease.json",
            "--stage",
            "build",
            "--external-work",
            "--",
            "docker",
            "build",
            ".",
        ])
        .unwrap();
        let Some(crate::Command::Workflow(WorkflowCommand::Submit(args))) = cli.command else {
            panic!("expected workflow submit");
        };
        assert!(args.external_work);
        assert_eq!(args.command, ["docker", "build", "."]);
    }

    #[test]
    fn external_work_is_bound_in_safe_audit_argv() {
        assert_eq!(
            submit_safe_argv("build", false),
            [
                "--lease",
                "<public-context>",
                "--stage",
                "build",
                "--argv",
                "<private>"
            ]
        );
        assert_eq!(
            submit_safe_argv("build", true),
            [
                "--lease",
                "<public-context>",
                "--stage",
                "build",
                "--external-work",
                "--argv",
                "<private>"
            ]
        );
    }

    #[test]
    fn stage_ids_are_bounded_and_shell_safe() {
        assert!(ensure_stage_id("bootstrap.python").is_ok());
        assert!(ensure_stage_id("../escape").is_err());
        assert!(ensure_stage_id(&"x".repeat(129)).is_err());
    }

    #[test]
    fn invalid_ttl_is_refused_before_the_gate() {
        assert!(ensure_ttl_seconds(29).is_err());
        assert!(ensure_ttl_seconds(30).is_ok());
        assert!(ensure_ttl_seconds(3600).is_ok());
        assert!(ensure_ttl_seconds(3601).is_err());
    }

    #[test]
    fn workflow_copy_has_a_bounded_default_timeout() {
        assert_eq!(
            workflow_copy_timeout(&spacedeck::Config::default()),
            DEFAULT_COPY_TIMEOUT
        );
    }

    #[test]
    fn mismatched_context_is_refused_before_transport() {
        let error = ensure_context_host(&host("edge"), &context("other")).unwrap_err();
        assert!(error.contains("differs from the selected inventory host"));
    }

    #[test]
    fn plan_only_gate_mints_without_a_transport() {
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-workflow-plan-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = spacedeck::plan::PlanStore::at(&dir);
        let selected = host("edge");
        let names = vec![selected.name.clone()];
        let gate = spacedeck::plan::Gate {
            face: spacedeck::audit::Face::Cli,
            action: "workflow renew",
            token: None,
            summary: "renew workflow ownership",
            on: &selected.name,
            argv: vec!["--lease".to_owned(), "<public-context>".to_owned()],
            hosts: &names,
            payload: serde_json::json!({"ttl_seconds": 300}),
            plan_only: true,
        };
        let result = spacedeck::plan::check(&store, &gate, 2, spacedeck::plan::now_secs()).unwrap();
        assert!(matches!(result, spacedeck::plan::Gated::Confirm { .. }));
        assert!(dir.exists());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn request_files_are_bounded_before_json_parse() {
        let path = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-workflow-test-{}", std::process::id()));
        fs::write(&path, vec![b' '; CONTROL_FILE_BYTES + 1]).unwrap();
        let result = read_json_file::<serde_json::Value>(&path, "request");
        let _ = fs::remove_file(&path);
        let error = result.unwrap_err();
        assert!(error.contains("65536-byte input limit"));
    }
}
