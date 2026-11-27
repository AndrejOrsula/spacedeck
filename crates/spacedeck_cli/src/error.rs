//! CLI errors and their exit classes.
//!
//! `CliError` carries the message, exit class, optional [`ErrorCode`], host,
//! retryability and excluded placement hosts. A plain `String` converts to a
//! usage error (exit 2).

use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::exec::ExecError;
use spacedeck::hostset;
use spacedeck::hostset::HostSetError;
use spacedeck::jobs::{CancelError, JobClientError};
use spacedeck::ops::{FleetError, FleetErrorKind};
use spacedeck::plan::{GateError, PlanError};
use spacedeck::schedule::{Exclusion, PrepareError};
use spacedeck::session::SessionError;
use spacedeck::token::MigrationError;
use spacedeck::token_migration::LegacyScanError;
use spacedeck::transport::TransportError;
use spacedeck::wake::WakeError;
use spacedeck::workflow::WorkflowError;
use std::fmt;
use std::fmt::{Display, Formatter, Write};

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
    pub excluded: Vec<Exclusion>,
}

impl CliError {
    /// A usage or configuration error: nothing was executed (exit 2).
    pub fn usage(message: String) -> Self {
        Self {
            message,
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
    pub fn with_host(mut self, host: String) -> Self {
        self.host = Some(host);
        self
    }

    /// Records whether a retry could help.
    pub fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable = Some(retryable);
        self
    }

    /// Carries hosts excluded from a placement and their reasons.
    pub fn with_excluded(mut self, excluded: Vec<Exclusion>) -> Self {
        self.excluded = excluded;
        self
    }

    /// Sets the exit class.
    pub fn with_exit(mut self, exit: ExitCode) -> Self {
        self.exit = exit;
        self
    }

    /// A failure after work started on every target it was asked about (exit 3).
    pub fn total_failure(message: String) -> Self {
        Self::usage(message).with_exit(ExitCode::TotalFailure)
    }

    /// What was asked for is not there (exit 2, `not_found`).
    ///
    /// Missing job, manifest, profile or session (exit 2, `not_found`).
    pub fn not_found(message: String) -> Self {
        Self::usage(message).with_code(ErrorCode::NotFound)
    }
}

impl Display for CliError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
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
        Self::usage(message.to_owned())
    }
}

impl From<TransportError> for CliError {
    /// A transport failure after an attempt (exit 3).
    fn from(error: TransportError) -> Self {
        let retryable = error.is_retryable();
        let host = error.host().to_owned();
        Self::total_failure(error.to_string())
            .with_code(ErrorCode::Unreachable)
            .with_host(host)
            .with_retryable(retryable)
    }
}

/// Maps refusal codes to exit 2 and `Unreachable` or `Internal` to exit 3.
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
    pub(crate) fn classified(message: String, code: ErrorCode) -> Self {
        Self::usage(message)
            .with_exit(exit_for(code))
            .with_code(code)
    }
}

impl From<JobClientError> for CliError {
    fn from(error: JobClientError) -> Self {
        match error {
            // Preserve the typed cause; generic job classification would mark
            // malformed pane data unreachable and lose its host.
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
                // Earlier ranks may still be live; retain the failure's class
                // and host, and never mark a partial launch retryable.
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
        // A remote command failed or identity mismatch will recur on the same
        // machine; retain the host and mark it nonretryable.
        JobClientError::RemoteFailed { host, .. }
        | JobClientError::IdentityMismatch { host, .. } => (Some(host.clone()), Some(false)),
        // The rank was closed before launch; retryability depends on its window.
        JobClientError::GangHostClosed { host, .. } => (Some(host.clone()), None),
        _ => (None, None),
    }
}

impl From<&HostSetError> for CliError {
    /// Resolution errors are exit 2. For an unknown host, the CLI adds
    /// inventory guidance when there is no close-name hint, then its
    /// CLI-only override; core messages stay face-neutral.
    fn from(error: &HostSetError) -> Self {
        let out = Self::classified(error.to_string(), ErrorCode::from(error));
        match error {
            HostSetError::UnknownHost { host, hint } => {
                let mut message = out.message.clone();
                if hint.is_empty() {
                    let _ = Write::write_fmt(
                        &mut message,
                        format_args!(
                            "; to allow it, add a [hosts.{host:?}] block to the inventory \
                             (`spacedeck config init` proposes them from ~/.ssh/config)"
                        ),
                    );
                }
                message.push_str("; or ");
                message.push_str(hostset::UNKNOWN_HOST_OVERRIDE_HINT);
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
    /// Unknown, spent, expired or mismatched tokens are exit 2; store I/O
    /// failures are exit 3.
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
    /// Local targets, invalid `mac` values and closed host windows are refused
    /// before sending (exit 2). Contact failures are exit 3 and name the host
    /// or relay when available.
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
    /// Requests refused before contact are exit 2. Target refusals are exit 3
    /// with `invalid_arguments`, unless a target fault maps to `internal`
    /// ([`WorkflowError::is_target_fault`]).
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
    /// Malformed targets/names and missing sessions are exit 2 (`not_found`
    /// for missing sessions); pane read errors follow contact and are exit 3.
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
    /// Preserve fleet classification: refusals and missing resources are exit
    /// 2; transport and other fleet failures are exit 3.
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
    /// The declared set is checked before contact (exit 2); scan failures
    /// follow contact (exit 3).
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
