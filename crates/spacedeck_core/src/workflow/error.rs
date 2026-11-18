#[cfg(feature = "system")]
use crate::transport::TransportError;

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
    Transport(#[from] TransportError),
}

/// Target refusal codes that report the target's own state or platform —
/// damaged or unsafe records, failed I/O, a timeout on a local lock, or
/// evidence it could not settle — rather than a request it declined.
/// `missing_state` is not one: the lease or lock the request names does not
/// exist, which is the request's problem as `not_found` is elsewhere.
pub(super) const TARGET_FAULT_CODES: &[&str] = &[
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
