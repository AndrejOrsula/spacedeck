//! Failure classification: typed core errors as CLI exit codes, codes and JSON failure fields.

use super::{Printer, drain};
use crate::error::CliError;
use spacedeck::contract;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::jobs::{CancelError, JobClientError};
use spacedeck::ops::{FleetError, GangWatchError};
use spacedeck::run::RunId;
use spacedeck::schedule::{CoordinatedResumeError, PrepareError, ResumeError, SubmitError};
use spacedeck::sync::SyncError;
use spacedeck::transport::TransportError;
use std::path::Path;

/// A job lookup that failed, keeping the kind and the host the core decided.
///
/// A transport failure is never exit 2 even though no job was touched: the
/// fleet was asked and did not answer, and an agent must not read that as
/// "nothing was executed, retry freely".
pub(super) fn classify_fleet(error: FleetError) -> CliError {
    use spacedeck::ops::FleetErrorKind as K;

    let FleetError {
        host,
        kind,
        retryable,
        message,
    } = error;
    let error = match kind {
        K::Transport => CliError::total_failure(message)
            .with_code(ErrorCode::Unreachable)
            .with_retryable(retryable),
        K::NotFound => CliError::not_found(message),
        // A refusal is malformed input the seam turned down before asking a
        // host — a job id that cannot be one, say — and the design gives every
        // such refusal `invalid_arguments` rather than a bare sentence.
        K::Refused => CliError::usage(message).with_code(ErrorCode::InvalidArguments),
        K::Unsupported | K::Other => CliError::usage(message),
    };
    match host {
        Some(host) => error.with_host(host),
        None => error,
    }
}

/// A manifest that could not be prepared: the file or the inventory is wrong,
/// and nothing has run.
pub(super) fn classify_prepare(path: &Path, error: &PrepareError) -> CliError {
    CliError::classified(prepare_message(path, error), ErrorCode::from(error))
}

/// A cancel selector that does not make sense as asked.
pub(super) fn classify_cancel_selector(error: &CancelError) -> CliError {
    CliError::classified(error.to_string(), ErrorCode::from(error))
}

/// A matrix claim that failed before any hook or launch.
///
/// The claim is the first thing that touches a target, so a refusal from it
/// is still "nothing was executed" — but a store that may have landed, or a
/// client error that names a host, is not.
pub(super) fn classify_submit(error: &SubmitError) -> CliError {
    use spacedeck::schedule::SubmitError as E;

    let message = error.to_string();
    match error {
        E::RunCoordinationRequired
        | E::RunIdNotSelectable
        | E::RunCapIncrease { .. }
        | E::RunProgressUnknown { .. } => CliError::classified(message, ErrorCode::from(error)),
        E::RunSelection(inner) => {
            CliError::classified(inner.to_string(), ErrorCode::from(inner.as_ref()))
        }
        E::Client(inner) => CliError::from(inner.clone()),
        // Another client holds the token right now; the same call later can
        // succeed and nothing was placed here.
        E::TokenPending { .. } => CliError::usage(message).with_retryable(true),
        // The gang fitted and lost its reservations to the run's other
        // members; the claim and manifest store already ran.
        E::GangReservationRefused => CliError::total_failure(message)
            .with_code(ErrorCode::Internal)
            .with_retryable(true),
        // The shared code, which the served faces send too.
        E::TokenConflict { .. } | E::Fingerprint(_) => {
            CliError::usage(message).with_code(ErrorCode::from(error))
        }
        // Admission is decided after the claim and the manifest store, so a
        // gang that does not fit has still executed something.
        E::GangAdmission(_)
        | E::ManifestStore { .. }
        | E::ManifestStoreIndeterminate { .. }
        | E::TokenExecutionUnknown { .. } => CliError::total_failure(message),
        E::PreLaunchHook { .. } => CliError::total_failure(message).with_code(ErrorCode::Internal),
    }
}

/// A resume that could not find or read what it was asked to continue.
pub(super) fn classify_resume(error: ResumeError, on: &str) -> CliError {
    use spacedeck::schedule::ResumeError as E;

    match error {
        E::AmbiguousRuns { name, run_ids } => CliError::usage(format!(
            "manifest {name:?} has multiple coordinated runs; select one with --run-id: {}",
            run_ids
                .iter()
                .map(RunId::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        ))
        .with_code(ErrorCode::InvalidArguments),
        E::UnknownRun { name, run_id } => CliError::not_found(format!(
            "coordinated run {} for manifest {name:?} does not exist",
            run_id.as_str()
        )),
        E::RunCapIncrease {
            run_id,
            persisted,
            requested,
        } => CliError::usage(format!(
            "coordinated run {} has immutable max_parallel {persisted}; requested {requested}",
            run_id.as_str()
        ))
        .with_code(ErrorCode::InvalidArguments),
        E::NotStored { name } => CliError::not_found(format!(
            "no stored manifest {name:?} on any host matching {on}; submit it once with \
             `spacedeck submit` and it will be resumable afterwards"
        )),
        E::Client(inner) => CliError::from(inner),
        unreachable @ E::Unreachable { .. } => classify_unreachable_resume(&unreachable),
        unreadable @ E::UnreadableRecord { .. } => classify_unreadable_resume(&unreadable),
        recorded => classify_recorded_resume(recorded),
    }
}

/// A resume refused by what the stored records or the inventory say: legacy
/// state, a stored manifest, a host set, or a narrowing that left nothing.
fn classify_recorded_resume(error: ResumeError) -> CliError {
    use spacedeck::schedule::ResumeError as E;

    match error {
        stored @ E::Stored { .. } => {
            CliError::classified(stored.to_string(), ErrorCode::InvalidManifest)
        }
        hosts @ E::Hosts(_) => CliError::classified(hosts.to_string(), ErrorCode::InvalidHostSet),
        // `--on` resolved, but left a job still to place with no host of its
        // own set: a usage error naming nothing, never a wider placement.
        // Legacy placement refusals take their code from the error the same way.
        other => CliError::classified(other.to_string(), ErrorCode::from(&other)),
    }
}

/// The fleet was asked and could not be read completely: a
/// transport-class failure, never a usage error.
fn classify_unreachable_resume(unreachable: &ResumeError) -> CliError {
    let mut out =
        CliError::total_failure(unreachable.to_string()).with_code(ErrorCode::from(unreachable));
    if let Some(host) = unreachable.host() {
        out = out.with_host(host.to_owned());
    }
    // Always a bool, by the rule `cancel` follows: true only when
    // every unanswered host's failure is retryable, and a failure
    // whose retryability is unknown counts as not retryable.
    out.with_retryable(unreachable.retryable().unwrap_or(false))
}

/// A host answered with a record nobody can read. Nothing was placed, and the
/// fleet was asked, so exit 3 as for `unreachable`; the code is `internal`
/// because no argument was wrong and no host was down, and it is not retryable
/// because a broken record does not mend itself.
fn classify_unreadable_resume(unreadable: &ResumeError) -> CliError {
    let mut out = CliError::total_failure(unreadable.to_string())
        .with_code(ErrorCode::from(unreadable))
        .with_retryable(false);
    if let Some(host) = unreadable.host() {
        out = out.with_host(host.to_owned());
    }
    out
}

/// Classifies a refusal after a coordinated run has been selected.
pub(super) fn classify_coordinated_resume(error: CoordinatedResumeError) -> CliError {
    use spacedeck::schedule::CoordinatedResumeError as E;

    match error {
        E::Client(inner) => CliError::from(inner),
        identity @ E::Identity { .. } => {
            CliError::classified(identity.to_string(), ErrorCode::InvalidManifest)
        }
        cap @ E::CapIncrease { .. } => {
            CliError::usage(cap.to_string()).with_code(ErrorCode::InvalidArguments)
        }
    }
}

/// A gang watch that could not take its first snapshot.
pub(super) fn classify_gang_watch(error: GangWatchError) -> CliError {
    use spacedeck::ops::GangWatchError as E;

    let message = error.to_string();
    match error {
        E::Polling(inner) => CliError::from(inner),
        E::NoCoordinatedRun { gang_id } => CliError::classified(
            format!(
                "gang {gang_id:?} has no coordinated run record; legacy state is inspection-only"
            ),
            ErrorCode::InvalidManifest,
        ),
        E::AmbiguousRuns { gang_id, run_ids } => CliError::usage(format!(
            "gang {gang_id:?} has multiple coordinated runs; select one with --run-id: {}",
            run_ids
                .iter()
                .map(RunId::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        ))
        .with_code(ErrorCode::InvalidArguments),
        E::NotFound { .. } | E::EmptyMembership { .. } => CliError::not_found(message),
        E::Manifest(_) | E::Gang(_) => CliError::classified(message, ErrorCode::InvalidManifest),
        // The fleet's records did not prove the world size, so the watch
        // fails closed; that is a fleet that was asked, never a usage error.
        // A host that did not answer at all arrives as `Polling` above.
        E::MembershipUncertain { .. } => {
            CliError::total_failure(message).with_code(ErrorCode::Unreachable)
        }
        E::Observer(_) => CliError::total_failure(message),
    }
}

/// A sync that failed, classified by whether a transfer could have started.
///
/// The profile and endpoint errors are configuration read before `rsync` is
/// spawned: exit 2. Anything from the run itself may follow a transfer that
/// already moved bytes on another host, so it is exit 3 whatever it says.
pub(super) fn classify_sync(error: &SyncError) -> CliError {
    use spacedeck::sync::SyncError as E;

    let message = error.to_string();
    match error {
        // Named apart from the other configuration errors because the
        // contract (04, `docs/automation.md`) promises `not_found` for a
        // profile that is not there, as it does for a job or a replay record,
        // and every other face already answers it that way.
        E::NoSuchProfile { .. } => CliError::not_found(message),
        E::Incomplete { .. }
        | E::MalformedEndpoint { .. }
        | E::UnknownVariable { .. }
        | E::VerifyOnPush { .. }
        | E::DeleteIntoSharedPath { .. }
        | E::FetchIntoSharedPath { .. }
        | E::UnsafeRemotePath { .. }
        | E::MkpathNamedUserTilde { .. }
        | E::MkpathRsyncPathOverride { .. }
        | E::MkpathInvalidDestination { .. }
        | E::RsyncArgsOptionTerminator { .. }
        | E::LocalPathInvalid { .. }
        | E::LocalPathOverlap { .. }
        | E::LocalPathResolution { .. }
        | E::EmptyCommand { .. } => CliError::usage(message).with_code(ErrorCode::InvalidArguments),
        // Refused before rsync starts, as `run` refuses the host.
        E::HostWindowClosed { host, .. } => {
            CliError::classified(message, ErrorCode::NoEligibleHost).with_host(host.clone())
        }
        E::NotRunnable { .. }
        | E::DestinationCreate { .. }
        | E::Cancelled { .. }
        | E::CallbackFailed { .. } => CliError::total_failure(message),
    }
}

/// Reports a drain that could not continue, with the exit code its stage
/// deserves.
///
/// CLI reference's exit table and `docs/automation.md` both give 2 the meaning "nothing
/// was executed", which is what an agent reads before deciding whether a retry
/// is free. A transport failure that arrives after three jobs are on hosts has
/// executed something, so it exits 3 — and the message still goes out on the
/// channel the verb was speaking on.
pub(super) fn drain_failure(
    cli: &crate::Cli,
    command: &str,
    observer: &Printer,
    error: &JobClientError,
    claimed: bool,
) -> ExitCode {
    let indeterminate = submission_error_is_indeterminate(error);
    let classified = CliError::from(error.clone());
    drain_failure_classified(
        cli,
        command,
        observer,
        &classified,
        &error.to_string(),
        indeterminate,
        claimed,
    )
}

/// Reports a drain refusal after its source error has been mapped to the CLI
/// contract. Coordinated resume errors share the same stage accounting.
pub(super) fn drain_failure_classified(
    cli: &crate::Cli,
    command: &str,
    observer: &Printer,
    classified: &CliError,
    message: &str,
    indeterminate: bool,
    claimed: bool,
) -> ExitCode {
    let code = if indeterminate {
        // A lost launch or authority acknowledgement may have left work (or
        // its lease) on a target even when no observer callback arrived. It is
        // never safe to describe that as "nothing executed" or invite a free
        // retry with exit code 2.
        ExitCode::TotalFailure
    } else if claimed {
        observer.after_claim(classified.exit)
    } else {
        observer.failure_code(classified.exit)
    };
    if cli.json {
        let mut body = failure_summary(
            command,
            classified,
            observer.anything_placed(),
            indeterminate,
        );
        drain::attach_run_id(&mut body, observer.run_id.as_deref());
        println!("{body}");
    } else {
        if let Some(run_id) = observer.run_id.as_deref() {
            eprintln!("run {run_id}");
        }
        eprintln!("spacedeck: {message}");
        if indeterminate {
            eprintln!(
                "  execution or durable progress may differ; reconcile target state before retrying"
            );
        } else if observer.anything_placed() {
            eprintln!(
                "  jobs were already placed before this failure; \
                 `spacedeck jobs` says what is on the fleet"
            );
        }
    }
    code
}

/// Whether a typed submit/drain error leaves target state unknown.
///
/// The observer only hears about a placement after the target acknowledges it.
/// A lost launch or lease/authority response can therefore precede the first
/// callback and still have changed the fleet. Keep this test at the CLI boundary
/// so an exit code never infers safety from an empty progress counter.
pub(super) fn submission_error_is_indeterminate(error: &JobClientError) -> bool {
    match error {
        JobClientError::LaunchIndeterminate { .. }
        | JobClientError::GangCleanupUnresolved { .. }
        | JobClientError::TenantLeaseIndeterminate { .. }
        | JobClientError::TokenAuthorityUnavailable { .. }
        | JobClientError::TokenProtocol { .. }
        | JobClientError::SubmissionRecordProtocol { .. }
        | JobClientError::SubmissionRecordUnavailable { .. }
        | JobClientError::SubmissionRecordConflict { .. }
        | JobClientError::PartialGangLaunch { .. }
        | JobClientError::AcknowledgedRunProgress { .. }
        | JobClientError::Transport(TransportError::TimedOut { .. }) => true,
        JobClientError::RemoteFailed { exit, stderr, .. } => {
            *exit < 0 || stderr.contains("response exceeded the output ceiling")
        }
        _ => false,
    }
}

/// The closing `summary` line of a stream whose verb failed.
///
/// The class travels with the sentence: `code`, `host` and `retryable` are
/// added when the typed error knows them and left out when it does not, so a
/// reader that branches on the code sees exactly what the error envelope of
/// the non-streaming verbs would have said.
pub(super) fn failure_summary(
    command: &str,
    error: &CliError,
    placed_before_failure: bool,
    indeterminate: bool,
) -> serde_json::Value {
    let mut body = serde_json::json!({
        "schema": contract::SCHEMA,
        "type": "summary",
        "ok": false,
        "command": command,
        "error": error.message,
        "placed_before_failure": placed_before_failure,
        "indeterminate": indeterminate,
    });
    attach_class(&mut body, error);
    body
}

/// Adds the additive fields to a JSON object, each only when known.
pub(super) fn attach_class(body: &mut serde_json::Value, error: &CliError) {
    let Some(map) = body.as_object_mut() else {
        return;
    };
    if let Some(code) = error.code {
        map.insert("code".to_owned(), serde_json::json!(code));
    }
    if let Some(host) = &error.host {
        map.insert("host".to_owned(), serde_json::json!(host));
    }
    if let Some(retryable) = error.retryable {
        map.insert("retryable".to_owned(), serde_json::json!(retryable));
    }
}

/// Names the file a manifest failure came from, where naming it helps.
///
/// A parse or expansion failure is about the file the operator just pointed at;
/// a host-set failure is about the inventory, and prefixing it with a path
/// would send the reader to the wrong place.
pub(super) fn prepare_message(path: &Path, error: &PrepareError) -> String {
    use spacedeck::schedule::PrepareError;

    match error {
        PrepareError::Parse(message) | PrepareError::Expand(message) => {
            format!("{}: {message}", path.display())
        }
        PrepareError::Hosts(message) => message.clone(),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
