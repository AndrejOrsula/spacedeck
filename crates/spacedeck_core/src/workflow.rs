//! Target-owned workflow authority, independent of GPU capacity.
//!
//! A workflow lease covers transfers as well as detached payloads. Expiry is
//! not evidence that a previous writer stopped. Target-side fencing keeps
//! admission closed until the launch-owned controllers have stopped their
//! supervised descendants. Ordinary jobs and sync profiles remain independent.

use serde::{Deserialize, Serialize};

use crate::render::sh_quote;

/// The explicit capability and target record protocol.
pub const SCHEMA: &str = "spacedeck/workflow-v1";
/// Smallest permitted idle lease duration, in seconds.
pub const MIN_TTL_SECONDS: u32 = 30;
/// Largest permitted idle lease duration, in seconds.
pub const MAX_TTL_SECONDS: u32 = 3600;
/// Default idle lease duration. Active target supervision maintains ownership.
pub const DEFAULT_TTL_SECONDS: u32 = 300;

/// Public ownership context carried by every guarded workflow stage.
///
/// These identifiers are coordination data, not authentication credentials.
/// Raw idempotency tokens and their private fingerprints are not exposed here.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Context {
    /// Exact inventory identity selected by the caller.
    pub host: String,
    /// Explicit target state base, if configured; machine identity is appended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_base: Option<String>,
    /// Target machine identity, checked again on the target.
    pub machine_id: String,
    /// Boot under which ownership was acquired.
    pub boot_id: String,
    /// Target-generated lease identity.
    pub lease_id: String,
    /// Collision-resistant owner identity, stable across reconnection.
    pub owner: String,
    /// Stable operation identity.
    pub operation_id: String,
    /// Identity of this attempt, distinct from the operation.
    pub attempt_id: String,
    /// SHA-256 of the attributable source snapshot.
    pub source_digest: String,
    /// SHA-256 of the effective non-secret workflow parameters.
    pub parameters_digest: String,
    /// Target fencing generation; an older generation cannot start work.
    pub generation: u64,
}

/// Private acquisition inputs. Send through channel data, never process argv.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Serialize, Deserialize)]
pub struct Acquire {
    /// Machine identity returned by the read-only query.
    pub machine_id: String,
    /// Boot identity returned by the read-only query.
    pub boot_id: String,
    /// Collision-resistant owner identity.
    pub owner: String,
    /// Stable operation identity.
    pub operation_id: String,
    /// Identity of this acquisition attempt.
    pub attempt_id: String,
    /// SHA-256 of the attributable source snapshot.
    pub source_digest: String,
    /// SHA-256 of effective non-secret parameters.
    pub parameters_digest: String,
    /// Private SHA-256 fingerprint binding token reuse to this operation.
    pub token_digest: String,
    /// Idle duration, between [`MIN_TTL_SECONDS`] and [`MAX_TTL_SECONDS`].
    #[serde(default = "default_ttl")]
    pub ttl_seconds: u32,
}

impl std::fmt::Debug for Acquire {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Acquire")
            .field("operation_id", &self.operation_id)
            .field("attempt_id", &self.attempt_id)
            .finish_non_exhaustive()
    }
}

const fn default_ttl() -> u32 {
    DEFAULT_TTL_SECONDS
}

/// Public stage attribution, excluding private payload/retry material.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stage {
    /// Stable stage identity, used to reconcile an ambiguous response.
    pub stage_id: String,
    /// Whether this stage delegated completion to an external daemon.
    ///
    /// `None` preserves the distinction for records written before the
    /// external-work policy existed. An unknown policy cannot be treated as
    /// process-only by a caller deciding whether the stage is complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_work: Option<bool>,
    /// Target lifecycle state.
    pub state: String,
    /// Payload exit status once established.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit: Option<i32>,
    /// Recorded mutation process group, when launch acknowledged it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pgid: Option<u32>,
    /// Boot in which the stage was launched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_id: Option<String>,
}

/// The target's public lease record.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lease {
    /// Authority that subsequent stages must present.
    #[serde(flatten)]
    pub context: Context,
    /// Active, uncertain, fencing, fenced, or released.
    pub state: String,
    /// Informational target wall-clock expiry, in Unix seconds.
    ///
    /// Enforcement uses the target's boot-scoped monotonic clock.
    pub expires_at: f64,
    /// Bounded stage journal; absence of completion never proves quiescence.
    pub stages: Vec<Stage>,
}

/// Structured target response, shared by the CLI and MCP.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Response {
    /// Must be [`SCHEMA`]; unsupported targets are refused.
    pub schema: String,
    /// Explicit target success.
    pub ok: bool,
    /// Exact requested inventory identity.
    pub host: String,
    /// Current target machine identity.
    pub machine_id: String,
    /// Current target boot identity, possibly newer than the stored lease.
    pub boot_id: String,
    /// Target-side protocol capabilities.
    ///
    /// Older targets omit this field; an empty vector is therefore the
    /// compatibility value and is omitted when writing a response.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
    /// Existing ownership, or absence proven by the read-only query.
    #[serde(deserialize_with = "required_lease")]
    pub lease: Option<Lease>,
}

fn required_lease<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Lease>, D::Error> {
    Option::<Lease>::deserialize(deserializer)
}

/// Why workflow ownership could not be established or used.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowError {
    /// Invalid inputs are refused before network or target mutation.
    #[error("invalid workflow request: {0}")]
    Invalid(String),
    /// A target explicitly refused the operation. Faces report it as a refused
    /// request (`invalid_arguments`, MCP `invalid_params`) unless the code names
    /// the target's own state or platform, which is `internal`.
    #[error("workflow refused: {code}: {message}")]
    Refused {
        /// Stable target error code.
        code: String,
        /// Actionable description, without private request data.
        message: String,
    },
    /// Missing, malformed, truncated, or incompatible target evidence.
    #[error("incompatible workflow response: {0}")]
    Protocol(String),
    /// The target did not provide a response within the bounded control wait.
    #[error("workflow control timed out; query ownership before retrying")]
    Timeout,
    /// A transport failure can leave an already-delivered operation uncertain.
    #[cfg(feature = "system")]
    #[error(transparent)]
    Transport(#[from] crate::transport::TransportError),
}

/// Target refusal codes that report the target's own state or platform —
/// damaged or unsafe records, failed I/O, a timeout on a local lock, or
/// evidence it could not settle — rather than a request it declined.
/// `missing_state` is not one: the lease or lock the request names does not
/// exist, which is the request's problem as `not_found` is elsewhere.
const TARGET_FAULT_CODES: &[&str] = &[
    "corrupt_state",
    "external_work_uncertain",
    "fence_timeout",
    "invalid_json",
    "launch_uncertain",
    "lock_timeout",
    "record_too_large",
    "state_io",
    "token_history_full",
    "token_history_missing",
    "uncertain",
    "unsafe_root",
    "unsupported_platform",
];

impl WorkflowError {
    /// Whether this is a target refusal caused by the target's state or
    /// platform rather than by the request.
    ///
    /// Faces report these as internal failures: a caller cannot fix them by
    /// changing its arguments. Every other refusal — a busy target, a stale
    /// lease, an invalid request, or a code this client does not know — stays
    /// a refusal of the request.
    #[must_use]
    pub fn is_target_fault(&self) -> bool {
        matches!(self, Self::Refused { code, .. } if TARGET_FAULT_CODES.contains(&code.as_str()))
    }
}

fn identifier(value: &str, field: &str) -> Result<(), WorkflowError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    {
        return Err(WorkflowError::Invalid(format!(
            "{field} must contain 1..128 ASCII letters, digits, dots, underscores or hyphens"
        )));
    }
    Ok(())
}

fn digest(value: &str, field: &str) -> Result<(), WorkflowError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(WorkflowError::Invalid(format!(
            "{field} must be a lowercase SHA-256 digest"
        )));
    }
    Ok(())
}

fn ttl(seconds: u32) -> Result<(), WorkflowError> {
    if !(MIN_TTL_SECONDS..=MAX_TTL_SECONDS).contains(&seconds) {
        return Err(WorkflowError::Invalid(format!(
            "ttl_seconds must be {MIN_TTL_SECONDS}..{MAX_TTL_SECONDS}"
        )));
    }
    Ok(())
}

/// Renders the unguarded remote command used by a sync push to create the
/// destination's missing parents before rsync starts.
///
/// The final destination component is deliberately absent from `mkdir -p`;
/// rsync remains responsible for its file-versus-directory and trailing-slash
/// semantics. Only bare `~` and `~/...` are expanded against the target home.
/// The command is model-only and therefore available to the WASM-clean sync
/// planner as well as the native workflow guard.
///
/// # Errors
/// Empty, NUL-containing and named-user tilde paths are refused.
pub fn rsync_path_for_directory_command(destination: &str) -> Result<String, WorkflowError> {
    let prepare = rsync_parent_prepare(destination)?;
    // Rsync appends its server argv after this command. Supplying an explicit
    // `$0` keeps the first server argument intact without asking the login
    // shell to expand a second `"$@"`; the inner POSIX shell receives all
    // appended rsync arguments directly.
    Ok(format!("sh -c {} spacedeck-rsync", sh_quote(&prepare)))
}

#[cfg(feature = "system")]
fn rsync_parent_payload(destination: &str, argv0: &str) -> Result<String, WorkflowError> {
    let prepare = rsync_parent_prepare(destination)?;
    Ok(format!("sh -c {} {argv0} \"$@\"", sh_quote(&prepare)))
}

fn rsync_parent_prepare(destination: &str) -> Result<String, WorkflowError> {
    let parent = rsync_parent_path(destination)?;
    let prepare = format!(
        "set -eu\nparent={}\ncase \"$parent\" in\n'~') parent=\"$HOME\" ;;\n'~/'*) parent=\"$HOME/${{parent#\\~/}}\" ;;\nesac\nmkdir -p -- \"$parent\"\nexec rsync \"$@\"",
        sh_quote(parent)
    );
    Ok(prepare)
}

/// Renders the local equivalent used inside a target-owned workflow guard.
///
/// The command receives the complete rsync argv after its shell `$0` marker,
/// so the parent is created only once the guard has validated the lease.
#[cfg(feature = "system")]
fn local_rsync_parent_prepare(destination: &str) -> Result<String, WorkflowError> {
    let parent = rsync_parent_path(destination)?;
    let prepare = format!(
        "set -eu\nparent={}\ncase \"$parent\" in\n'~') parent=\"$HOME\" ;;\n'~/'*) parent=\"$HOME/${{parent#\\~/}}\" ;;\nesac\nmkdir -p -- \"$parent\"\nexec \"$@\"",
        sh_quote(parent)
    );
    Ok(prepare)
}

fn rsync_parent_path(destination: &str) -> Result<&str, WorkflowError> {
    if destination.is_empty()
        || destination.contains('\0')
        || (destination.starts_with('~') && destination != "~" && !destination.starts_with("~/"))
    {
        return Err(WorkflowError::Invalid(
            "directory destination must be non-empty, contain no NUL, and use only ~ or ~/ home expansion"
                .into(),
        ));
    }
    // Derive a POSIX parent without shell command substitution, which strips
    // trailing newlines. Leave destination creation to rsync so its source
    // trailing-slash rules remain unchanged.
    Ok(destination
        .trim_end_matches('/')
        .rsplit_once('/')
        .map_or(
            ".",
            |(parent, _)| if parent.is_empty() { "/" } else { parent },
        ))
}

impl Acquire {
    /// Validates every acquisition field before contacting the target.
    ///
    /// # Errors
    /// Returns [`WorkflowError::Invalid`] for unsupported values.
    pub fn validate(&self) -> Result<(), WorkflowError> {
        for (name, value) in [
            ("machine_id", &self.machine_id),
            ("boot_id", &self.boot_id),
            ("owner", &self.owner),
            ("operation_id", &self.operation_id),
            ("attempt_id", &self.attempt_id),
        ] {
            identifier(value, name)?;
        }
        digest(&self.source_digest, "source_digest")?;
        digest(&self.parameters_digest, "parameters_digest")?;
        digest(&self.token_digest, "token_digest")?;
        ttl(self.ttl_seconds)
    }
}

impl Context {
    /// Validates the public ownership context before executing a stage.
    ///
    /// # Errors
    /// Returns [`WorkflowError::Invalid`] for unsupported values.
    pub fn validate(&self) -> Result<(), WorkflowError> {
        for (name, value) in [
            ("host", &self.host),
            ("machine_id", &self.machine_id),
            ("boot_id", &self.boot_id),
            ("lease_id", &self.lease_id),
            ("owner", &self.owner),
            ("operation_id", &self.operation_id),
            ("attempt_id", &self.attempt_id),
        ] {
            identifier(value, name)?;
        }
        digest(&self.source_digest, "source_digest")?;
        digest(&self.parameters_digest, "parameters_digest")?;
        if self.generation == 0 {
            return Err(WorkflowError::Invalid("generation must be positive".into()));
        }
        if self
            .state_base
            .as_ref()
            .is_some_and(|base| base.is_empty() || base.contains('\0') || base.len() > 4096)
        {
            return Err(WorkflowError::Invalid("invalid state_base".into()));
        }
        Ok(())
    }
}

#[cfg(feature = "system")]
mod native {
    use base64::Engine as _;
    use serde_json::{Value, json};

    use super::{Acquire, Context, Response, SCHEMA, WorkflowError};
    use crate::inventory::Host;
    use crate::render::{WireCommand, sh_quote};
    use crate::transport::Transport;

    const TARGET: &str = include_str!("workflow_target.py");
    const CONTROL_BYTES: usize = 64 * 1024;
    const RESPONSE_BYTES: usize = 1024 * 1024;
    const CONTROL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(45);

    fn value<T: serde::Serialize>(input: &T) -> Result<Value, WorkflowError> {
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
        mut fields: Value,
    ) -> Result<Response, WorkflowError> {
        super::identifier(&host.name, "host")?;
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
        let input = serde_json::to_vec(&fields)
            .map_err(|error| WorkflowError::Invalid(error.to_string()))?;
        if input.len() > CONTROL_BYTES {
            return Err(WorkflowError::Invalid(
                "control request is too large".into(),
            ));
        }
        let script = format!("exec python3 -c {} control", sh_quote(TARGET));
        if script.len() > crate::render::SCRIPT_CEILING {
            return Err(WorkflowError::Invalid(
                "target helper exceeds wire budget".into(),
            ));
        }
        let wire = transport
            .wire_command_for(host, &WireCommand::default())
            .await?;
        let command = wire.render(&script);
        if command.len() > crate::render::WIRE_ARG_CEILING {
            return Err(WorkflowError::Invalid(
                "target command exceeds wire budget".into(),
            ));
        }
        let result = tokio::time::timeout(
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
                return Err(WorkflowError::Refused {
                    code: failure.error.code,
                    message: failure.error.message,
                });
            }
            return Err(WorkflowError::Protocol(format!(
                "target helper exit {:?}; Linux Python 3.9+ workflow support is required",
                result.exit
            )));
        }
        validate_response(host, &result.stdout)
    }

    fn validate_response(host: &Host, stdout: &str) -> Result<Response, WorkflowError> {
        let mut response: Response = serde_json::from_str(stdout)
            .map_err(|error| WorkflowError::Protocol(error.to_string()))?;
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
            lease.context.state_base.clone_from(&host.state_root);
            lease
                .context
                .validate()
                .map_err(|error| WorkflowError::Protocol(error.to_string()))?;
            if lease.context.host != host.name
                || lease.context.machine_id != response.machine_id
                || !lease.expires_at.is_finite()
                || lease.expires_at <= 0.0
                || lease.stages.len() > 128
                || !matches!(
                    lease.state.as_str(),
                    "active" | "uncertain" | "fencing" | "fenced" | "released"
                )
            {
                return Err(WorkflowError::Protocol(
                    "invalid lease attribution or bounds".into(),
                ));
            }
            let mut stages = std::collections::BTreeSet::new();
            for stage in &lease.stages {
                super::identifier(&stage.stage_id, "stage_id")
                    .map_err(|error| WorkflowError::Protocol(error.to_string()))?;
                if !stages.insert(&stage.stage_id)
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
            }
        }
        Ok(response)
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
        let bytes = serde_json::to_vec(&fields)
            .map_err(|error| WorkflowError::Invalid(error.to_string()))?;
        Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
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
        if crate::sync::is_dry_run(rsync_argv) {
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
            sh_quote(TARGET),
            sh_quote(&encoded)
        );
        let result = format!(
            "{} spacedeck-workflow",
            WireCommand::default().render(&script)
        );
        if result.len() > crate::render::WIRE_ARG_CEILING {
            return Err(WorkflowError::Invalid(
                "rsync guard exceeds wire budget".into(),
            ));
        }
        Ok(result)
    }
}

#[cfg(feature = "system")]
pub use native::{
    acquire, fence, guarded_argv, guarded_argv_for_directory, guarded_argv_with_external_work,
    query, release, renew, rsync_path, rsync_path_for_directory,
};

#[cfg(test)]
mod tests {
    use super::TARGET_FAULT_CODES;
    use std::collections::BTreeSet;

    /// Codes the target refuses with because of the request or a competing
    /// holder, which therefore stay `invalid_arguments` on every face.
    const REQUEST_FAULT_CODES: &[&str] = &[
        "authority_mismatch",
        "busy",
        "expired",
        "identity_mismatch",
        "invalid_request",
        "invalid_ttl",
        "missing_state",
        "no_lease",
        "stage_conflict",
        "stage_in_progress",
        "stage_limit",
        "token_conflict",
    ];

    /// Every quoted literal in `text`.
    fn literals(text: &str) -> impl Iterator<Item = &str> {
        text.split('"').skip(1).step_by(2)
    }

    /// The codes the target script can refuse with: each literal first
    /// argument of `fail` or `Failure`, and each code `parse_json` is given.
    fn emitted_codes() -> BTreeSet<&'static str> {
        let source: &'static str = include_str!("workflow_target.py");
        let mut codes = BTreeSet::new();
        for (call, argument) in [("fail(", 0), ("Failure(", 0), ("parse_json(", 1)] {
            for (at, _) in source.match_indices(call) {
                let preceding = &source[..at];
                if preceding.ends_with("def ") || preceding.ends_with("class ") {
                    continue;
                }
                let rest = &source[at + call.len()..];
                let args = &rest[..rest.find(')').unwrap_or(rest.len())];
                let Some(chosen) = args.split(", ").nth(argument) else {
                    continue;
                };
                codes.extend(literals(chosen));
            }
        }
        codes
    }

    /// A code the target script gains has to be classified on purpose: a
    /// target fault the client calls the caller's error sends an operator to
    /// fix a request that was never wrong, and the reverse hides a bad request
    /// behind `internal`.
    #[test]
    fn every_code_the_target_refuses_with_is_classified_exactly_once() {
        let emitted = emitted_codes();
        let target: BTreeSet<_> = TARGET_FAULT_CODES.iter().copied().collect();
        let request: BTreeSet<_> = REQUEST_FAULT_CODES.iter().copied().collect();
        assert!(target.is_disjoint(&request), "{target:?} {request:?}");
        let classified: BTreeSet<_> = target.union(&request).copied().collect();
        assert_eq!(emitted, classified, "target codes and their classification");
    }
}
