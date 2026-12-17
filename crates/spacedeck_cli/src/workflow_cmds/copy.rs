use std::fs;
use std::time::Duration;

use serde_json::{Value, json};

use spacedeck::contract::ExitCode;
use spacedeck::inventory::Host;
use spacedeck::workflow::Context;

use crate::error::CliError;

use super::args::WorkflowCopyArgs;
use super::{guard, output};
use spacedeck::contract::ErrorCode;
use spacedeck::sync::{SyncCancellation, SyncProfile, Transfer, TransferOutcome};
use spacedeck::{contract, paths, schedule, sync, workflow};
use std::slice;
use tokio::time;

/// Default bound for a guarded source transfer when config leaves the command
/// timeout disabled.
pub const DEFAULT_COPY_TIMEOUT: Duration = Duration::from_secs(45 * 60);

/// Copies an immutable source directory through the guarded rsync path.
pub(super) async fn copy(cli: &crate::Cli, args: &WorkflowCopyArgs) -> Result<ExitCode, CliError> {
    let source_path = checked_copy_source(args)?;
    let (config, host, context) = copy_target(cli, args)?;
    let transfer = prepare_workflow_copy(
        &host,
        &context,
        &args.stage,
        &source_path,
        &args.destination,
    )?;
    let transport = crate::transport(&config, false);
    let action = "workflow copy";
    if !guard::gate(
        cli,
        &config,
        &transport,
        &host,
        action,
        "copy one immutable workflow source directory",
        copy_argv(args),
        copy_payload(args, &context, &transfer),
        args.plan,
        args.plan_token.as_deref(),
    )? {
        return Ok(ExitCode::Success);
    }
    let timeout = workflow_copy_timeout(&config);
    let outcome = run_workflow_copy(action, &host, args, &transfer, timeout).await?;
    Ok(finish_workflow_copy(
        cli, action, &host, args, &context, &outcome,
    ))
}

/// The copy's source snapshot, home-expanded, once the stage, source and
/// destination have been checked.
fn checked_copy_source(args: &WorkflowCopyArgs) -> Result<String, CliError> {
    guard::ensure_stage_id(&args.stage)?;
    let source_path = expand_home(&args.source);
    ensure_snapshot_dir(&source_path)?;
    if args.destination.is_empty() || args.destination.contains('\0') {
        return Err(
            "workflow copy destination must be non-empty and contain no NUL"
                .to_owned()
                .into(),
        );
    }
    Ok(source_path)
}

/// The configuration, the one host the copy targets, and the lease context
/// bound to it, refused outside the host's window.
fn copy_target(
    cli: &crate::Cli,
    args: &WorkflowCopyArgs,
) -> Result<(spacedeck::Config, Host, Context), CliError> {
    let (config, host, context) = guard::leased_target(cli, &args.on, &args.lease)?;
    // The transfer itself refuses too; this keeps the refusal's code.
    if let Some(refusal) = schedule::window_refusal_now(slice::from_ref(&host)) {
        return Err(CliError::classified(refusal, ErrorCode::NoEligibleHost));
    }
    Ok((config, host, context))
}

/// The copy's argv as the plan and the trail show it, with the lease and the
/// source redacted.
fn copy_argv(args: &WorkflowCopyArgs) -> Vec<String> {
    output::safe_argv([
        "--lease",
        "<public-context>",
        "--stage",
        &args.stage,
        "--source",
        "<snapshot>",
        "--destination",
        &args.destination,
    ])
}

/// What the copy's approval binds: the context, the stage, both paths and the
/// transfer it would run.
fn copy_payload(args: &WorkflowCopyArgs, context: &Context, transfer: &Transfer) -> Value {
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
    })
}

/// Runs the approved transfer, recording a failed outcome when it could not
/// finish.
async fn run_workflow_copy(
    action: &str,
    host: &Host,
    args: &WorkflowCopyArgs,
    transfer: &Transfer,
    timeout: Duration,
) -> Result<TransferOutcome, CliError> {
    match execute_workflow_copy(transfer, timeout).await {
        Ok(outcome) => Ok(outcome),
        Err(error) => {
            output::record_copy_outcome(action, host, copy_argv(args), false);
            // The transfer had started; a failure here is never exit 2.
            Err(CliError::total_failure(error))
        }
    }
}

fn prepare_workflow_copy(
    host: &Host,
    context: &Context,
    stage: &str,
    source: &str,
    destination: &str,
) -> Result<Transfer, String> {
    let profile = SyncProfile::copy(&host.name, vec![source.to_owned()], destination);
    // `SyncProfile::copy` has delete disabled.  This is the only extra rsync
    // argument: the target-side workflow controller owns the remote command.
    profile
        .validate("workflow copy")
        .map_err(|error| error.to_string())?;
    let mut transfer = profile
        .transfer_for_host("workflow copy", host, false)
        .map_err(|error| error.to_string())?;
    if host.local {
        transfer.argv = workflow::guarded_argv_for_directory(
            context,
            stage,
            &transfer.destination,
            &transfer.argv,
        )
        .map_err(|error| error.to_string())?;
        transfer.mark_local_parent_guarded();
    } else {
        let guarded_path = workflow::rsync_path_for_directory(context, stage, destination)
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
    outcome: &TransferOutcome,
) -> ExitCode {
    let ok = outcome.ok();
    output::record_copy_outcome(
        action,
        host,
        output::safe_argv([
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
        output::print_json(&json!({
            "schema": contract::SCHEMA,
            "ok": ok,
            "command": action,
            "host": host.name,
            "status": if ok { "completed" } else { "failed" },
            "exit": outcome.exit,
            "truncated": outcome.truncated,
            "workflow": context,
        }));
    } else if ok {
        outln!(
            "{}: workflow copy completed (exit {})",
            host.name,
            outcome.exit
        );
    } else {
        outln!(
            "{}: workflow copy failed (exit {})",
            host.name,
            outcome.exit
        );
    }
    if ok {
        ExitCode::Success
    } else {
        ExitCode::TotalFailure
    }
}

pub(super) fn workflow_copy_timeout(config: &spacedeck::Config) -> Duration {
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
    transfer: &Transfer,
    timeout: Duration,
) -> Result<TransferOutcome, String> {
    let cancellation = SyncCancellation::new();
    let operation = sync::execute_all_with_cancel(slice::from_ref(transfer), &[], 1, &cancellation);
    tokio::pin!(operation);
    if let Ok(result) = time::timeout(timeout, &mut operation).await {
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
    paths::expand_tilde(path)
}
