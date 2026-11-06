//! The command line's error class.
//!
//! Every command returns `Result<ExitCode, CliError>`. The error carries what
//! the process exit code and the `--json` error envelope need: the sentence
//! for a person, the exit class, and — when the failing operation named one —
//! the machine-readable [`ErrorCode`], the host and whether a retry could
//! help. A plain `String` still converts, and converts to exit 2: an error
//! nobody has classified is a usage error, never a silent success.

use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::exec::ExecError;
use spacedeck::hostset::HostSetError;
use spacedeck::jobs::{CancelError, JobClientError};
use spacedeck::ops::{FleetError, FleetErrorKind};
use spacedeck::plan::{GateError, PlanError};
use spacedeck::schedule::PrepareError;
use spacedeck::session::SessionError;
use spacedeck::token::MigrationError;
use spacedeck::token_migration::LegacyScanError;
use spacedeck::transport::TransportError;
use spacedeck::wake::WakeError;
use spacedeck::workflow::WorkflowError;

/// A command-line failure with its class.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliError {
    /// The sentence a person reads; also the envelope's `error` field.
    pub message: String,
    /// The process exit code.
    pub exit: ExitCode,
    /// The machine-readable classification, when the operation named one.
    pub code: Option<ErrorCode>,
    /// The host the failure is about, when there is exactly one.
    pub host: Option<String>,
    /// Whether the same call could succeed later, when the operation knows.
    pub retryable: Option<bool>,
    /// The hosts a placement refusal set aside, each with its reason;
    /// empty for every other failure.
    pub excluded: Vec<spacedeck::schedule::Exclusion>,
}

impl CliError {
    /// A usage or configuration error: nothing was executed (exit 2).
    pub fn usage(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            exit: ExitCode::Usage,
            code: None,
            host: None,
            retryable: None,
            excluded: Vec::new(),
        }
    }

    /// Attaches a machine-readable classification.
    pub fn with_code(mut self, code: ErrorCode) -> Self {
        self.code = Some(code);
        self
    }

    /// Names the one host the failure is about.
    pub fn with_host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    /// Records whether a retry could help.
    pub fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable = Some(retryable);
        self
    }

    /// Carries the hosts a placement refusal set aside, for the envelope.
    pub fn with_excluded(mut self, excluded: Vec<spacedeck::schedule::Exclusion>) -> Self {
        self.excluded = excluded;
        self
    }

    /// Sets the exit class.
    pub fn with_exit(mut self, exit: ExitCode) -> Self {
        self.exit = exit;
        self
    }

    /// A failure after work started on every target it was asked about (exit 3).
    pub fn total_failure(message: impl Into<String>) -> Self {
        Self::usage(message).with_exit(ExitCode::TotalFailure)
    }

    /// What was asked for is not there (exit 2, `not_found`).
    ///
    /// A job, manifest, profile or session that does not exist is the
    /// caller's error, the way the MCP `invalid_params` and HTTP 404 faces
    /// already classify it; nothing ran on its behalf.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::usage(message).with_code(ErrorCode::NotFound)
    }
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl From<String> for CliError {
    fn from(message: String) -> Self {
        Self::usage(message)
    }
}

impl From<&str> for CliError {
    fn from(message: &str) -> Self {
        Self::usage(message)
    }
}

impl From<TransportError> for CliError {
    /// The host answered or did not; either way something was attempted, so
    /// this is never exit 2.
    fn from(error: TransportError) -> Self {
        let retryable = error.is_retryable();
        let host = error.host().to_owned();
        Self::total_failure(error.to_string())
            .with_code(ErrorCode::Unreachable)
            .with_host(host)
            .with_retryable(retryable)
    }
}

/// The exit class a code implies on its own.
///
/// The usage-class codes all describe a refusal before anything ran — a
/// name that is not in the inventory, a manifest that does not parse, a plan
/// token that was not accepted, a job or session that is not there, a set
/// whose every host is reserved, a host that is not the machine its entry
/// pins — so they are exit 2. Everything else names something that went wrong after work
/// started, or on a host, and is exit 3.
#[must_use]
pub(crate) fn exit_for(code: ErrorCode) -> ExitCode {
    match code {
        ErrorCode::InvalidArguments
        | ErrorCode::InvalidManifest
        | ErrorCode::InvalidHostSet
        | ErrorCode::UnknownHost
        | ErrorCode::UnknownGroup
        | ErrorCode::MatchedNothing
        | ErrorCode::TooManyHosts
        | ErrorCode::NoExec
        | ErrorCode::NoEligibleHost
        | ErrorCode::IdentityMismatch
        | ErrorCode::PlanRequired
        | ErrorCode::PlanRefused
        | ErrorCode::NotFound => ExitCode::Usage,
        ErrorCode::Unreachable | ErrorCode::Internal => ExitCode::TotalFailure,
    }
}

impl CliError {
    /// A failure classified by its code alone: the exit follows [`exit_for`].
    pub(crate) fn classified(message: impl Into<String>, code: ErrorCode) -> Self {
        Self::usage(message)
            .with_exit(exit_for(code))
            .with_code(code)
    }
}

impl From<JobClientError> for CliError {
    fn from(error: JobClientError) -> Self {
        match error {
            // Keep the session layer's typed cause intact. The generic
            // JobClient classification used to turn malformed pane data into
            // an unreachable host and discard the host carried by the cause.
            JobClientError::Session(session) => Self::from(session),
            error @ JobClientError::AcknowledgedRunProgress { .. } => {
                let code = ErrorCode::from(&error);
                let host = error.host().map(str::to_owned);
                let mut classified = Self::total_failure(error.to_string())
                    .with_code(code)
                    .with_retryable(false);
                if let Some(host) = host {
                    classified = classified.with_host(host);
                }
                classified
            }
            error @ JobClientError::PartialGangLaunch { .. } => {
                // Earlier ranks may still be live after a later rank fails.
                // Preserve the launch failure's class and host, but never
                // describe a partially acknowledged gang as safe to retry.
                let source = match &error {
                    JobClientError::PartialGangLaunch { source, .. } => source.as_ref(),
                    other => other,
                };
                let code = ErrorCode::from(source);
                let host = source.host().map(str::to_owned);
                let mut classified = Self::total_failure(error.to_string())
                    .with_code(code)
                    .with_retryable(false);
                if let Some(host) = host {
                    classified = classified.with_host(host);
                }
                classified
            }
            error => {
                let code = ErrorCode::from(&error);
                let exit = exit_for(code);
                let (host, retryable) = host_and_retryability(&error);
                Self {
                    message: error.to_string(),
                    exit,
                    code: Some(code),
                    host,
                    retryable,
                    excluded: Vec::new(),
                }
            }
        }
    }
}

/// The host and retryability the generic [`JobClientError`] classification
/// reports, each `None` when the error does not state it.
fn host_and_retryability(error: &JobClientError) -> (Option<String>, Option<bool>) {
    match error {
        JobClientError::Transport(t) => (Some(t.host().to_owned()), Some(t.is_retryable())),
        // A target answered and the remote command failed, or the host is not
        // the machine the inventory describes and asking again reaches the
        // same machine. Keep the host and make the nonretryable
        // outcome explicit.
        JobClientError::RemoteFailed { host, .. }
        | JobClientError::IdentityMismatch { host, .. } => (Some(host.clone()), Some(false)),
        // The rank's host was closed before any rank started; a retry
        // succeeds only once its window opens.
        JobClientError::GangHostClosed { host, .. } => (Some(host.clone()), None),
        _ => (None, None),
    }
}

impl From<&HostSetError> for CliError {
    /// Resolution happens before anything is sent, so every variant is exit 2;
    /// the code says which kind of mistake the expression was.
    ///
    /// An unknown host gains this face's own answers, which the core leaves
    /// out because the served faces have neither: where a host that
    /// is really wanted goes, and the override. The inventory comes first.
    /// With no close name, the override used to be the only advice, which
    /// sent a newcomer who had mistyped nothing past the allowlist rather
    /// than to it.
    fn from(error: &HostSetError) -> Self {
        let out = Self::classified(error.to_string(), ErrorCode::from(error));
        match error {
            HostSetError::UnknownHost { host, hint } => {
                let mut message = out.message.clone();
                if hint.is_empty() {
                    let _ = std::fmt::Write::write_fmt(
                        &mut message,
                        format_args!(
                            "; to allow it, add a [hosts.{host:?}] block to the inventory \
                             (`spacedeck config init` proposes them from ~/.ssh/config)"
                        ),
                    );
                }
                message.push_str("; or ");
                message.push_str(spacedeck::hostset::UNKNOWN_HOST_OVERRIDE_HINT);
                Self { message, ..out }.with_host(host.clone())
            }
            _ => out,
        }
    }
}

impl From<HostSetError> for CliError {
    fn from(error: HostSetError) -> Self {
        Self::from(&error)
    }
}

impl From<PrepareError> for CliError {
    fn from(error: PrepareError) -> Self {
        Self::classified(error.to_string(), ErrorCode::from(&error))
    }
}

impl From<CancelError> for CliError {
    fn from(error: CancelError) -> Self {
        Self::classified(error.to_string(), ErrorCode::from(&error))
    }
}

impl From<GateError> for CliError {
    /// A refused token stops the call before it runs: exit 2, `plan_refused`.
    fn from(error: GateError) -> Self {
        Self::classified(error.to_string(), ErrorCode::from(&error))
    }
}

impl From<PlanError> for CliError {
    /// A token that is unknown, spent, expired or mismatched is a refusal
    /// (exit 2); a store that cannot be read or written is not the caller's
    /// fault (exit 3).
    fn from(error: PlanError) -> Self {
        let code = match error {
            PlanError::Io { .. } => ErrorCode::Internal,
            _ => ErrorCode::PlanRefused,
        };
        Self::classified(error.to_string(), code)
    }
}

impl From<ExecError> for CliError {
    /// Every variant stops the fan-out before it starts, so all are exit 2.
    fn from(error: ExecError) -> Self {
        let code = match error {
            ExecError::Render(_) => ErrorCode::InvalidArguments,
            ExecError::NoHosts => ErrorCode::MatchedNothing,
            ExecError::TooManyHosts { .. } => ErrorCode::TooManyHosts,
        };
        Self::classified(error.to_string(), code)
    }
}

impl From<WakeError> for CliError {
    /// Local targets, missing or malformed `mac` values are refused before
    /// any packet is sent (exit 2), as is a target or relay outside its host
    /// window. Relay failures happen after contact and name the relay
    /// when the core has one.
    fn from(error: WakeError) -> Self {
        match error {
            WakeError::LocalTarget { .. } | WakeError::NoMac { .. } | WakeError::BadMac { .. } => {
                Self::classified(error.to_string(), ErrorCode::InvalidArguments)
            }
            WakeError::WindowClosed(_) => {
                Self::classified(error.to_string(), ErrorCode::NoEligibleHost)
            }
            WakeError::Unreachable { ref host, .. } | WakeError::NoSender { ref host } => {
                let host = host.clone();
                Self::classified(error.to_string(), ErrorCode::Unreachable).with_host(host)
            }
            WakeError::Relay(_) => Self::classified(error.to_string(), ErrorCode::Unreachable),
        }
    }
}

impl From<WorkflowError> for CliError {
    /// An invalid request is refused before the target is contacted (exit 2);
    /// everything else involved the target and is exit 3. A target refusal
    /// keeps `invalid_arguments` unless the target reported its own fault
    /// ([`WorkflowError::is_target_fault`]), which is `internal`.
    fn from(error: WorkflowError) -> Self {
        match error {
            WorkflowError::Invalid(_) => {
                Self::classified(error.to_string(), ErrorCode::InvalidArguments)
            }
            WorkflowError::Refused { .. } if error.is_target_fault() => {
                Self::classified(error.to_string(), ErrorCode::Internal)
            }
            WorkflowError::Refused { .. } => {
                Self::total_failure(error.to_string()).with_code(ErrorCode::InvalidArguments)
            }
            WorkflowError::Protocol(_) => Self::classified(error.to_string(), ErrorCode::Internal),
            WorkflowError::Timeout => {
                Self::classified(error.to_string(), ErrorCode::Unreachable).with_retryable(false)
            }
            WorkflowError::Transport(transport) => Self::from(transport),
        }
    }
}

impl From<SessionError> for CliError {
    /// A malformed target or name, or a session that is not there, is the
    /// caller's error (exit 2, the latter as `not_found`); a pane that cannot
    /// be read was found out by asking (exit 3).
    fn from(error: SessionError) -> Self {
        let code = ErrorCode::from(&error);
        match error {
            SessionError::MalformedTarget { .. }
            | SessionError::EmptyName
            | SessionError::MalformedName { .. }
            | SessionError::ZellijOptionLikeName { .. }
            | SessionError::NotLocal { .. } => Self::classified(error.to_string(), code),
            SessionError::Transport { source, .. } => Self::from(source),
            SessionError::NoSuchSession { ref host, .. } => {
                let host = host.clone();
                Self::classified(error.to_string(), code).with_host(host)
            }
            SessionError::MalformedPeek { ref host, .. } => {
                let host = host.clone();
                Self::classified(error.to_string(), code)
                    .with_host(host)
                    .with_retryable(false)
            }
        }
    }
}

impl From<FleetError> for CliError {
    /// The seam's own classification, carried over: a refusal ran nothing
    /// (exit 2), and everything else reached the fleet (exit 3).
    fn from(error: FleetError) -> Self {
        let code = match error.kind {
            FleetErrorKind::Refused => ErrorCode::InvalidArguments,
            FleetErrorKind::Transport => ErrorCode::Unreachable,
            FleetErrorKind::NotFound => ErrorCode::NotFound,
            FleetErrorKind::Unsupported | FleetErrorKind::Other => ErrorCode::Internal,
        };
        let mut out = Self::classified(error.message, code).with_retryable(error.retryable);
        out.host = error.host;
        out
    }
}

impl From<LegacyScanError> for CliError {
    /// The declared set is checked before any authority is contacted (exit
    /// 2); an authority that could not be read was contacted (exit 3).
    fn from(error: LegacyScanError) -> Self {
        match error {
            LegacyScanError::AuthorityUnavailable { ref authority, .. } => {
                let host = authority.clone();
                Self::classified(error.to_string(), ErrorCode::Unreachable)
                    .with_host(host)
                    .with_retryable(true)
            }
            LegacyScanError::ReadFailed { ref authority, .. }
            | LegacyScanError::OutputTruncated { ref authority }
            | LegacyScanError::MissingTokenRoot { ref authority } => {
                let host = authority.clone();
                Self::classified(error.to_string(), ErrorCode::Unreachable).with_host(host)
            }
            _ => Self::classified(error.to_string(), ErrorCode::InvalidArguments),
        }
    }
}

impl From<MigrationError> for CliError {
    /// Planning refuses on what was declared or scanned; nothing is cut over.
    fn from(error: MigrationError) -> Self {
        Self::classified(error.to_string(), ErrorCode::InvalidArguments)
    }
}

#[cfg(test)]
#[path = "error/tests.rs"]
mod tests;
