use base64::Engine as _;
use serde_json::{Value, json};

use super::{Acquire, Context, Lease, Response, SCHEMA, Stage, WorkflowError};
use crate::inventory::Host;
use crate::render::WireCommand;
use crate::transport::{ExecOutcome, Transport};
use crate::{render, sync};
use base64::engine::general_purpose;
use serde::Serialize;
use std::collections::BTreeSet;
use std::time::Duration;
use tokio::time;

const TARGET: &str = include_str!("../workflow_target.py");
const CONTROL_BYTES: usize = 64 * 1024;
const RESPONSE_BYTES: usize = 1024 * 1024;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(45);

fn value<T: Serialize>(input: &T) -> Result<Value, WorkflowError> {
    serde_json::to_value(input).map_err(|error| WorkflowError::Invalid(error.to_string()))
}

fn check_host(host: &Host, context: &Context) -> Result<(), WorkflowError> {
    context.validate()?;
    if host.name != context.host || host.state_root != context.state_base {
        return Err(WorkflowError::Invalid(
            "context host or state base differs from the selected inventory host".into(),
        ));
    }
    Ok(())
}

async fn request(
    transport: &dyn Transport,
    host: &Host,
    action: &str,
    fields: Value,
) -> Result<Response, WorkflowError> {
    super::identifier(&host.name, "host")?;
    let input = control_input(host, action, fields)?;
    let command = control_command(transport, host).await?;
    let result = time::timeout(
        CONTROL_TIMEOUT,
        transport.exec(host, &command, Some(&input)),
    )
    .await
    .map_err(|_| WorkflowError::Timeout)??;
    if result.truncated || result.stdout.len() > RESPONSE_BYTES {
        return Err(WorkflowError::Protocol(
            "truncated or oversized response".into(),
        ));
    }
    if result.exit != Some(0) {
        return Err(failed_request(&result));
    }
    validate_response(host, &result.stdout)
}

/// Renders the target helper invocation for `host`'s wire, within budget.
async fn control_command(transport: &dyn Transport, host: &Host) -> Result<String, WorkflowError> {
    let script = format!("exec python3 -c {} control", render::sh_quote(TARGET));
    if script.len() > render::SCRIPT_CEILING {
        return Err(WorkflowError::Invalid(
            "target helper exceeds wire budget".into(),
        ));
    }
    let wire = transport
        .wire_command_for(host, &WireCommand::default())
        .await?;
    let command = wire.render(&script);
    if command.len() > render::WIRE_ARG_CEILING {
        return Err(WorkflowError::Invalid(
            "target command exceeds wire budget".into(),
        ));
    }
    Ok(command)
}

/// Encodes the bounded control request: `fields` plus the action and the
/// selected host's attribution.
fn control_input(host: &Host, action: &str, mut fields: Value) -> Result<Vec<u8>, WorkflowError> {
    let map = fields
        .as_object_mut()
        .ok_or_else(|| WorkflowError::Invalid("request must be an object".into()))?;
    map.insert("action".into(), json!(action));
    map.insert("host".into(), json!(host.name));
    if let Some(base) = &host.state_root {
        map.insert("state_base".into(), json!(base));
    } else {
        map.remove("state_base");
    }
    let input =
        serde_json::to_vec(&fields).map_err(|error| WorkflowError::Invalid(error.to_string()))?;
    if input.len() > CONTROL_BYTES {
        return Err(WorkflowError::Invalid(
            "control request is too large".into(),
        ));
    }
    Ok(input)
}

/// The error a nonzero helper exit stands for: the target's own typed
/// refusal when it sent one, otherwise a protocol error.
fn failed_request(result: &ExecOutcome) -> WorkflowError {
    #[derive(serde::Deserialize)]
    struct Failure {
        schema: String,
        ok: bool,
        error: FailureDetail,
    }
    #[derive(serde::Deserialize)]
    struct FailureDetail {
        code: String,
        message: String,
    }
    if let Ok(failure) = serde_json::from_str::<Failure>(&result.stdout)
        && failure.schema == SCHEMA
        && !failure.ok
    {
        return WorkflowError::Refused {
            code: failure.error.code,
            message: failure.error.message,
        };
    }
    WorkflowError::Protocol(format!(
        "target helper exit {:?}; Linux Python 3.9+ workflow support is required",
        result.exit
    ))
}

fn validate_response(host: &Host, stdout: &str) -> Result<Response, WorkflowError> {
    let mut response: Response =
        serde_json::from_str(stdout).map_err(|error| WorkflowError::Protocol(error.to_string()))?;
    if response.schema != SCHEMA || !response.ok || response.host != host.name {
        return Err(WorkflowError::Protocol(
            "schema, success or host mismatch".into(),
        ));
    }
    super::identifier(&response.machine_id, "machine_id")
        .map_err(|error| WorkflowError::Protocol(error.to_string()))?;
    super::identifier(&response.boot_id, "boot_id")
        .map_err(|error| WorkflowError::Protocol(error.to_string()))?;
    if let Some(lease) = &mut response.lease {
        validate_lease(host, &response.machine_id, lease)?;
    }
    Ok(response)
}

/// Checks a response lease's attribution, bounds and stages against the
/// selected host, after pinning its state base to the inventory's.
fn validate_lease(host: &Host, machine_id: &str, lease: &mut Lease) -> Result<(), WorkflowError> {
    lease.context.state_base.clone_from(&host.state_root);
    lease
        .context
        .validate()
        .map_err(|error| WorkflowError::Protocol(error.to_string()))?;
    if !lease_attribution_in_bounds(host, machine_id, lease) {
        return Err(WorkflowError::Protocol(
            "invalid lease attribution or bounds".into(),
        ));
    }
    let mut stages = BTreeSet::new();
    for stage in &lease.stages {
        validate_stage(stage, &mut stages)?;
    }
    Ok(())
}

/// Whether a lease names this host and machine and has a known state, a
/// positive finite expiry and a bounded stage list.
fn lease_attribution_in_bounds(host: &Host, machine_id: &str, lease: &Lease) -> bool {
    !(lease.context.host != host.name
        || lease.context.machine_id != machine_id
        || !lease.expires_at.is_finite()
        || lease.expires_at <= 0.0
        || lease.stages.len() > 128
        || !matches!(
            lease.state.as_str(),
            "active" | "uncertain" | "fencing" | "fenced" | "released"
        ))
}

/// Checks one lease stage's identity, uniqueness, state and result.
fn validate_stage<'a>(
    stage: &'a Stage,
    seen: &mut BTreeSet<&'a String>,
) -> Result<(), WorkflowError> {
    super::identifier(&stage.stage_id, "stage_id")
        .map_err(|error| WorkflowError::Protocol(error.to_string()))?;
    if !seen.insert(&stage.stage_id)
        || !matches!(
            stage.state.as_str(),
            "launching" | "running" | "uncertain" | "completed" | "failed" | "fenced"
        )
        || stage.exit.is_some_and(|code| !(0..=255).contains(&code))
        || stage.pgid == Some(0)
    {
        return Err(WorkflowError::Protocol(
            "invalid stage identity, state or result".into(),
        ));
    }
    if let Some(boot) = &stage.boot_id {
        super::identifier(boot, "stage boot_id")
            .map_err(|error| WorkflowError::Protocol(error.to_string()))?;
    }
    Ok(())
}

/// Reads current ownership without creating target state.
///
/// # Errors
/// Returns a transport, protocol or capability error without inferring absence.
pub async fn query(transport: &dyn Transport, host: &Host) -> Result<Response, WorkflowError> {
    request(transport, host, "query", json!({})).await
}

/// Atomically acquires target workflow ownership or reconciles an exact retry.
///
/// # Errors
/// Refuses conflicting, expired or uncertain ownership and invalid inputs.
pub async fn acquire(
    transport: &dyn Transport,
    host: &Host,
    input: &Acquire,
) -> Result<Response, WorkflowError> {
    input.validate()?;
    let response = request(transport, host, "acquire", value(input)?).await?;
    let lease = response
        .lease
        .as_ref()
        .ok_or_else(|| WorkflowError::Protocol("acquisition returned no lease".into()))?;
    let context = &lease.context;
    if lease.state != "active"
        || response.machine_id != input.machine_id
        || response.boot_id != input.boot_id
        || context.machine_id != input.machine_id
        || context.boot_id != input.boot_id
        || context.owner != input.owner
        || context.operation_id != input.operation_id
        || context.attempt_id != input.attempt_id
        || context.source_digest != input.source_digest
        || context.parameters_digest != input.parameters_digest
    {
        return Err(WorkflowError::Protocol(
            "acquisition binding mismatch".into(),
        ));
    }
    Ok(response)
}

/// Renews the matching owner's idle lease.
///
/// # Errors
/// Stale identity, expired authority and failed target evidence are refused.
pub async fn renew(
    transport: &dyn Transport,
    host: &Host,
    context: &Context,
    ttl_seconds: u32,
) -> Result<Response, WorkflowError> {
    check_host(host, context)?;
    super::ttl(ttl_seconds)?;
    let mut fields = value(context)?;
    fields["ttl_seconds"] = json!(ttl_seconds);
    let response = request(transport, host, "renew", fields).await?;
    check_transition(&response, context, "active", false)?;
    Ok(response)
}

/// Revokes the generation and requires target proof before permitting replacement.
///
/// # Errors
/// Uncertain or still-running writers retain ownership; no numeric PID is signalled.
pub async fn fence(
    transport: &dyn Transport,
    host: &Host,
    context: &Context,
) -> Result<Response, WorkflowError> {
    check_host(host, context)?;
    let response = request(transport, host, "fence", value(context)?).await?;
    check_transition(&response, context, "fenced", true)?;
    Ok(response)
}

/// Releases matching ownership after every guarded stage has finished.
///
/// # Errors
/// Running or uncertain stages prevent release.
pub async fn release(
    transport: &dyn Transport,
    host: &Host,
    context: &Context,
) -> Result<Response, WorkflowError> {
    check_host(host, context)?;
    let response = request(transport, host, "release", value(context)?).await?;
    check_transition(&response, context, "released", false)?;
    Ok(response)
}

fn check_transition(
    response: &Response,
    context: &Context,
    state: &str,
    fenced: bool,
) -> Result<(), WorkflowError> {
    let lease = response
        .lease
        .as_ref()
        .ok_or_else(|| WorkflowError::Protocol("transition returned no lease".into()))?;
    let mut expected = context.clone();
    if fenced {
        expected.generation = expected
            .generation
            .checked_add(1)
            .ok_or_else(|| WorkflowError::Invalid("fencing generation exhausted".into()))?;
    }
    if lease.state != state || lease.context != expected {
        return Err(WorkflowError::Protocol(
            "transition binding or state mismatch".into(),
        ));
    }
    if !fenced && response.boot_id != context.boot_id {
        return Err(WorkflowError::Protocol("transition boot mismatch".into()));
    }
    Ok(())
}

fn guard_context(
    context: &Context,
    stage_id: &str,
    external_work: bool,
) -> Result<String, WorkflowError> {
    context.validate()?;
    super::identifier(stage_id, "stage_id")?;
    let mut fields = value(context)?;
    fields["stage_id"] = json!(stage_id);
    fields["external_work"] = json!(external_work);
    let bytes =
        serde_json::to_vec(&fields).map_err(|error| WorkflowError::Invalid(error.to_string()))?;
    Ok(general_purpose::STANDARD.encode(bytes))
}

/// Wraps argv in the same target ownership guard used by transfer servers.
///
/// Payload input and output are preserved. Private environment values stay
/// in the caller's existing channel-data environment protocol.
///
/// # Errors
/// Invalid context, stage identity, empty argv or NUL arguments are refused.
pub fn guarded_argv(
    context: &Context,
    stage_id: &str,
    argv: &[String],
) -> Result<Vec<String>, WorkflowError> {
    guarded_argv_with_external_work(context, stage_id, argv, false)
}

/// Wraps argv with an explicit external-work completion policy.
///
/// `true` tells the target that successful payload exit and descendant
/// quiescence are insufficient to establish daemon completion. The flag is
/// part of the target stage's replay identity, so changing it cannot
/// reuse an earlier stage marker.
///
/// # Errors
/// Invalid context, stage identity, empty argv or NUL arguments are refused.
pub fn guarded_argv_with_external_work(
    context: &Context,
    stage_id: &str,
    argv: &[String],
    external_work: bool,
) -> Result<Vec<String>, WorkflowError> {
    if argv.is_empty() || argv.iter().any(|argument| argument.contains('\0')) {
        return Err(WorkflowError::Invalid("invalid guarded argv".into()));
    }
    let mut result = vec![
        "python3".into(),
        "-c".into(),
        TARGET.into(),
        "guard".into(),
        guard_context(context, stage_id, external_work)?,
        "--".into(),
    ];
    result.extend_from_slice(argv);
    Ok(result)
}

/// Wraps a local `rsync` argv with workflow ownership and guarded parent
/// creation.
///
/// Local rsync has no remote `--rsync-path` hook. This seam keeps its
/// destination-parent `mkdir -p` inside the target-owned stage controller,
/// after lease, generation and replay checks. The returned argv still
/// starts with the workflow helper, so callers must mark the transfer's
/// local parent as guard-owned before executing it.
///
/// # Errors
/// Invalid context, stage identity, destination, empty argv, or NUL
/// arguments are refused.
pub fn guarded_argv_for_directory(
    context: &Context,
    stage_id: &str,
    destination: &str,
    rsync_argv: &[String],
) -> Result<Vec<String>, WorkflowError> {
    if rsync_argv.is_empty() {
        return Err(WorkflowError::Invalid(
            "workflow directory guard requires rsync argv".into(),
        ));
    }
    if sync::is_dry_run(rsync_argv) {
        return guarded_argv(context, stage_id, rsync_argv);
    }
    let directory_command = super::local_rsync_parent_prepare(destination)?;
    let mut payload = vec![
        "sh".to_owned(),
        "-c".to_owned(),
        directory_command,
        "spacedeck-workflow".to_owned(),
    ];
    payload.extend(rsync_argv.iter().cloned());
    guarded_argv(context, stage_id, &payload)
}

/// A login-shell-safe `rsync --rsync-path` command with target supervision.
///
/// Rsync appends its server argv; the explicit shell name preserves the
/// first argument as `$1`. The controller receives binary stdin unchanged.
///
/// # Errors
/// Invalid context or a rendered command exceeding the wire budget is refused.
pub fn rsync_path(context: &Context, stage_id: &str) -> Result<String, WorkflowError> {
    render_rsync_path(context, stage_id, "rsync \"$@\"")
}

/// Guards destination-parent creation and rsync as one snapshot-copy stage.
///
/// Missing destination parents are created only after authority validation.
/// `~` and `~/` refer to the target home; other paths are passed literally.
///
/// # Errors
/// Empty, NUL-containing and named-user tilde paths are refused, as are
/// invalid contexts and commands exceeding the wire budget.
pub fn rsync_path_for_directory(
    context: &Context,
    stage_id: &str,
    destination: &str,
) -> Result<String, WorkflowError> {
    let payload = super::rsync_parent_payload(destination, "spacedeck-workflow-rsync")?;
    render_rsync_path(context, stage_id, &payload)
}

fn render_rsync_path(
    context: &Context,
    stage_id: &str,
    payload: &str,
) -> Result<String, WorkflowError> {
    // Rsync is a process-only transfer stage. It must never inherit the
    // external-work policy used by daemon-backed provisioning stages.
    let encoded = guard_context(context, stage_id, false)?;
    let script = format!(
        "exec python3 -c {} guard {} -- {payload}",
        render::sh_quote(TARGET),
        render::sh_quote(&encoded)
    );
    let result = format!(
        "{} spacedeck-workflow",
        WireCommand::default().render(&script)
    );
    if result.len() > render::WIRE_ARG_CEILING {
        return Err(WorkflowError::Invalid(
            "rsync guard exceeds wire budget".into(),
        ));
    }
    Ok(result)
}
