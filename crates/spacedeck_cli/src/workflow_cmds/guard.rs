use std::fs;
use std::io::Read as _;
use std::path::Path;

use serde_json::Value;

use spacedeck::audit::Face;
use spacedeck::contract::ExitCode;
use spacedeck::inventory::Host;
use spacedeck::transport::Transport;
use spacedeck::workflow::Context;

use crate::error::CliError;

use super::output;
use serde::de::DeserializeOwned;
use spacedeck::contract::ErrorCode;
use spacedeck::plan::{Gated, PlanStore};
use spacedeck::{inventory, plan, workflow};
use std::slice;

/// Maximum bytes accepted from a private acquire request or public lease file.
pub const CONTROL_FILE_BYTES: usize = 64 * 1024;

/// Ensures `--on` names one configured host, without host-set expansion.
pub(super) fn singleton_host(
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
        inventory::no_exec_refusal(slice::from_ref(host)).map_or(Ok(()), Err)?;
    }
    Ok(host.clone())
}

/// The configuration, the one host `on` names, and the lease context read from
/// `lease`, refused unless the context is bound to that host.
pub(super) fn leased_target(
    cli: &crate::Cli,
    on: &str,
    lease: &Path,
) -> Result<(spacedeck::Config, Host, Context), CliError> {
    let (config, inventory) = crate::load(cli)?;
    let host = singleton_host(cli, &inventory, on, true)?;
    let context: Context = read_context(lease)?;
    ensure_context_host(&host, &context)?;
    Ok((config, host, context))
}

pub(super) fn ensure_context_host(host: &Host, context: &Context) -> Result<(), String> {
    context.validate().map_err(|error| error.to_string())?;
    if context.host != host.name || context.state_base != host.state_root {
        return Err(
            "workflow lease host or state base differs from the selected inventory host".to_owned(),
        );
    }
    Ok(())
}

pub(super) fn ensure_stage_id(stage: &str) -> Result<(), String> {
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

pub(super) fn ensure_ttl_seconds(seconds: u32) -> Result<(), String> {
    if !(workflow::MIN_TTL_SECONDS..=workflow::MAX_TTL_SECONDS).contains(&seconds) {
        return Err(format!(
            "ttl_seconds must be {}..{}",
            workflow::MIN_TTL_SECONDS,
            workflow::MAX_TTL_SECONDS
        ));
    }
    Ok(())
}

pub(super) fn read_context(path: &Path) -> Result<Context, String> {
    let context: Context = read_json_file(path, "workflow lease")?;
    context.validate().map_err(|error| error.to_string())?;
    Ok(context)
}

pub(super) fn read_json_file<T>(path: &Path, label: &str) -> Result<T, String>
where
    T: DeserializeOwned,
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
pub(super) fn after_gate(error: impl Into<CliError>) -> CliError {
    let error = error.into();
    if error.exit == ExitCode::Usage {
        // A usage-class error here means the gate accepted the request, then
        // its local or target-side execution path rejected it. The token is
        // spent, so classify that failure as internal total failure.
        error
            .with_exit(ExitCode::TotalFailure)
            .with_code(ErrorCode::Internal)
    } else {
        error
    }
}

/// Applies the shared plan/confirm rail. `false` means a public plan was
/// printed and the caller must stop before target mutation.
#[allow(clippy::too_many_arguments)]
pub(super) fn gate(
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
    let store = PlanStore::discover().ok_or_else(|| {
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
    match plan::check(
        &store,
        &request,
        config.limits.autoconfirm_max_hosts,
        plan::now_secs(),
    )? {
        Gated::Proceed { entry } => {
            if let Some(entry) = entry {
                crate::record(&entry);
            }
            Ok(true)
        }
        Gated::Confirm { entry, plan } => {
            crate::record(&entry);
            output::print_plan(cli, &plan);
            Ok(false)
        }
    }
}
