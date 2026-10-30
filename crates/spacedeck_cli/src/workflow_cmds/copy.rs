use std::fs;
use std::time::Duration;

use serde_json::json;

use spacedeck::contract::ExitCode;
use spacedeck::inventory::Host;
use spacedeck::workflow::Context;

use crate::error::CliError;

use super::args::WorkflowCopyArgs;
use super::guard::{ensure_context_host, ensure_stage_id, gate, read_context, singleton_host};
use super::output::{print_json, record_copy_outcome, safe_argv};

/// Default bound for a guarded source transfer when config leaves the command
/// timeout disabled.
pub const DEFAULT_COPY_TIMEOUT: Duration = Duration::from_secs(45 * 60);

/// Copies an immutable source directory through the guarded rsync path.
pub(super) async fn copy(cli: &crate::Cli, args: &WorkflowCopyArgs) -> Result<ExitCode, CliError> {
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
    // The transfer itself refuses too; this keeps the refusal's code.
    if let Some(refusal) = spacedeck::schedule::window_refusal_now(std::slice::from_ref(&host)) {
        return Err(CliError::classified(
            refusal,
            spacedeck::contract::ErrorCode::NoEligibleHost,
        ));
    }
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
