use serde::{Deserialize, Serialize};

use super::WorkflowError;
use serde::Deserializer;
use std::fmt;
use std::fmt::{Debug, Formatter};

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

impl Debug for Acquire {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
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

fn required_lease<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Lease>, D::Error> {
    Option::<Lease>::deserialize(deserializer)
}

pub(super) fn identifier(value: &str, field: &str) -> Result<(), WorkflowError> {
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

pub(super) fn ttl(seconds: u32) -> Result<(), WorkflowError> {
    if !(MIN_TTL_SECONDS..=MAX_TTL_SECONDS).contains(&seconds) {
        return Err(WorkflowError::Invalid(format!(
            "ttl_seconds must be {MIN_TTL_SECONDS}..{MAX_TTL_SECONDS}"
        )));
    }
    Ok(())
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
