//! Job lookup: finding the host that holds a job, and resolving ids and id prefixes.

use crate::error::CliError;
use spacedeck::contract::ExitCode;
use spacedeck::job::{JOB_ID_PREFIX, JobId, JobStatus, PollReport};
use spacedeck::jobs::{JobClient, JobClientError};
use spacedeck::launch::PollScope;
use spacedeck::ops::{
    FleetError, FleetErrorKind, JobLookup, JobLookupEvidence, JobLookupFailure, ReadBounds,
};
use spacedeck::{Host, contract, ops, transport};

/// Finds the host holding a job's paper trail.
///
/// The search is `spacedeck::ops::lookup_job`, which every face uses and which
/// keeps the hosts' order — so the host that answers for a job is still the
/// first one in the inventory that has it. This copy walked the fleet one host
/// at a time on the theory that the first or second usually answers; the case
/// that theory misses is a switched-off machine early in the inventory, which
/// costs its whole `connect_timeout` before the next is tried.
pub(super) async fn locate<'h>(
    client: &JobClient<'_>,
    hosts: &'h [Host],
    id: &JobId,
    bounds: ReadBounds,
) -> JobLookup<'h> {
    ops::lookup_job(client, hosts, id, bounds).await
}

pub(super) fn lookup_unavailable(
    cli: &crate::Cli,
    id: &JobId,
    evidence: &JobLookupEvidence,
) -> ExitCode {
    if cli.json {
        let command = cli.command.as_ref().map_or("job", crate::Command::name);
        println!("{}", lookup_unavailable_body(command, id, evidence));
    } else {
        eprintln!(
            "spacedeck: {}",
            evidence.unavailable_error(id.as_str()).message
        );
    }
    ExitCode::TotalFailure
}

/// The dispatch envelope with the lookup evidence added.
///
/// The search's `kind` and the per-host failures are what a caller reconciles
/// from, and neither has a place in the plain error envelope. `code`, `host`
/// and `retryable` are the additive fields, present only when known.
fn lookup_unavailable_body(
    command: &str,
    id: &JobId,
    evidence: &JobLookupEvidence,
) -> serde_json::Value {
    let error = evidence.unavailable_error(id.as_str());
    let kind = error.kind;
    let classified = CliError::from(error);
    let mut body = serde_json::json!({
        "schema": contract::SCHEMA,
        "ok": false,
        "command": command,
        "kind": kind,
        "error": classified.message,
        "lookup": evidence,
    });
    super::classify::attach_class(&mut body, &classified);
    body
}

fn parse_id(raw: &str) -> Result<JobId, FleetError> {
    JobId::parse(raw).map_err(|error| FleetError::new(FleetErrorKind::Refused, error.to_string()))
}

/// The text after an `sd-`, matched in either case, or all of it.
fn strip_id_prefix(raw: &str) -> &str {
    match raw.get(..JOB_ID_PREFIX.len()) {
        Some(head) if head.eq_ignore_ascii_case(JOB_ID_PREFIX) => &raw[JOB_ID_PREFIX.len()..],
        _ => raw,
    }
}

/// A whole id typed in any case, with or without its `sd-`.
///
/// The canonical form is rebuilt and then handed to the strict parser, so the
/// id that can become a path component on a target is still one
/// [`JobId::parse`] accepted — only the spelling is forgiven, because
/// Crockford base32 does not distinguish case.
pub(super) fn whole_id(raw: &str) -> Option<JobId> {
    let body = strip_id_prefix(raw);
    if body.len() != 26 || !body.is_ascii() {
        return None;
    }
    JobId::parse(&format!("{JOB_ID_PREFIX}{}", body.to_ascii_uppercase())).ok()
}

/// The Crockford body of an id, as a prefix an operator might have typed.
///
/// Accepts the id with or without its `sd-`, and in either case, because the
/// text being matched came off a screen and a person retyping twenty-six
/// characters of base32 will not shift-hold through all of them. Returns
/// `None` when the text could not be the start of any id, which is the case
/// that deserves the strict parser's error rather than a fruitless fleet scan.
///
/// "Could be the start of an id" is the ULID alphabet: Crockford base32, which
/// has no `I`, `L`, `O` or `U`, and a first character of `0`–`7`, because 26
/// base32 characters hold 130 bits and a ULID is 128. Accepting any capital
/// letter let `job nonsense` scan the whole fleet and, with a host down,
/// answer `retryable: true` for an id that no retry could ever find.
fn normalize_id_prefix(raw: &str) -> Option<String> {
    // ASCII only: Unicode case mapping turns `ſ` into `S`, which then scanned
    // the fleet for text that was never an id.
    let body = strip_id_prefix(raw);
    if !body.is_ascii() {
        return None;
    }
    let body = body.to_ascii_uppercase();
    let crockford = |b: u8| {
        (b.is_ascii_digit() || b.is_ascii_uppercase()) && !matches!(b, b'I' | b'L' | b'O' | b'U')
    };
    let plausible = !body.is_empty()
        && body.len() < 26
        && body.bytes().all(crockford)
        && body
            .as_bytes()
            .first()
            .is_some_and(|b| (b'0'..=b'7').contains(b));
    plausible.then_some(body)
}

/// Turns what the operator typed into the job it names.
///
/// A whole id is used as it stands and costs nothing. Anything shorter is
/// treated as a prefix and resolved against the jobs the fleet actually holds,
/// so **the id that becomes a path component on a target is always one a target
/// handed back**, never text off a command line. That is the reason
/// [`JobId::parse`] stays strict and this is a separate step rather than a
/// looser parser: the traversal defence it provides is not something a
/// convenience should be allowed to spend.
///
/// The scan is [`PollScope::All`], because the job somebody wants the log of
/// has usually finished, and it is O(jobs) on each host — the cost the design keeps
/// out of the default listing. It is paid only by someone who typed a prefix,
/// and never by a caller who gave a whole id. Each host's scan runs under
/// `bounds.deadline`: a host that stalls after the handshake is an
/// unanswered host, so the prefix is refused as incomplete rather than the
/// command hanging on it.
///
/// An ambiguous prefix is refused with every candidate named. Picking the
/// newest would be defensible right up to the first time it cancels the wrong
/// job.
pub(super) async fn resolve_job_id(
    cli: &crate::Cli,
    client: &JobClient<'_>,
    hosts: &[Host],
    raw: &str,
    scope_expression: &str,
    bounds: ReadBounds,
) -> Result<JobId, FleetError> {
    if let Some(id) = JobId::parse(raw).ok().or_else(|| whole_id(raw)) {
        return Ok(id);
    }
    let Some(prefix) = normalize_id_prefix(raw) else {
        // Text that could not begin any id gets the strict parser's sentence,
        // because it is the same mistake: `../etc` is not a short job id, it
        // is not a job id at all, and a fleet scan for it would find nothing
        // slowly.
        return parse_id(raw);
    };

    let reports = super::for_each_host(hosts, bounds.concurrency, move |host| async move {
        transport::within(
            &host.name,
            bounds.deadline,
            client.poll_scoped(host, &[], PollScope::All),
        )
        .await
    })
    .await;

    resolve_prefix_matches(cli, hosts, reports, &prefix, scope_expression)
}

/// One job whose id starts with the typed prefix, as a host reported it.
#[derive(Debug)]
struct PrefixMatch {
    /// The inventory name of the host holding the job.
    host: String,
    /// The job's whole id.
    id: JobId,
    /// The job's status, reconciled against the host's boot id.
    status: JobStatus,
    /// Why the job's supervisor liveness could not be read, when it could not.
    liveness_error: Option<String>,
}

/// Finishes a prefix lookup after every host poll has answered.
///
/// A prefix is safe to use only when the scan is complete. One visible match
/// does not prove uniqueness if another host failed to answer, and allowing it
/// through is especially dangerous for `cancel`: the unseen host may carry a
/// second job with the same prefix. Keep the poll failures as the same bounded
/// typed evidence used by full-id lookup, then turn the incomplete result into
/// a transport error with explicit complete-id guidance.
fn resolve_prefix_matches(
    cli: &crate::Cli,
    hosts: &[Host],
    reports: Vec<Result<PollReport, JobClientError>>,
    prefix: &str,
    scope_expression: &str,
) -> Result<JobId, FleetError> {
    let (evidence, mut matches) = collect_prefix_matches(hosts, reports, prefix);

    if evidence.failed > 0 {
        return Err(incomplete_prefix_error(&evidence, prefix, scope_expression));
    }

    // Sorted so an ambiguous prefix lists its candidates oldest first, which
    // is the order the ids themselves are in and the order `jobs` prints.
    matches.sort_by(|a, b| a.id.cmp(&b.id));
    select_prefix_match(cli, matches, prefix, scope_expression)
}

/// Reconciles answered host reports and records bounded poll-failure evidence.
fn collect_prefix_matches(
    hosts: &[Host],
    reports: Vec<Result<PollReport, JobClientError>>,
    prefix: &str,
) -> (JobLookupEvidence, Vec<PrefixMatch>) {
    let mut evidence = JobLookupEvidence {
        queried: hosts.len(),
        ..JobLookupEvidence::default()
    };

    let mut matches: Vec<PrefixMatch> = Vec::new();
    for (host, report) in hosts.iter().zip(reports) {
        let report = match report {
            Ok(report) => {
                evidence.answered = evidence.answered.saturating_add(1);
                report
            }
            Err(error) => {
                record_prefix_lookup_failure(&mut evidence, host, error);
                continue;
            }
        };
        for observation in report.jobs {
            let body = observation
                .id
                .as_str()
                .strip_prefix(JOB_ID_PREFIX)
                .unwrap_or_default();
            if body.starts_with(prefix) {
                let status = observation.reconcile(&report.boot_id);
                matches.push(PrefixMatch {
                    host: host.name.clone(),
                    id: observation.id,
                    status,
                    liveness_error: observation.liveness_error,
                });
            }
        }
    }

    (evidence, matches)
}

/// Builds the refusal for a prefix scan that did not hear from every host.
fn incomplete_prefix_error(
    evidence: &JobLookupEvidence,
    prefix: &str,
    scope_expression: &str,
) -> FleetError {
    let id = format!("{JOB_ID_PREFIX}{prefix}");
    let unavailable = evidence.unavailable_error(&id);
    let message = format!(
        "cannot safely resolve job prefix {id} on {scope_expression}: {}; use a complete job id, or retry after every host answers",
        unavailable.message
    );
    let mut error = FleetError::transport(message, unavailable.retryable);
    if let Some(host) = unavailable.host {
        error = error.on_host(host);
    }
    error
}

/// Resolves the sorted matches or returns the existing no-match/ambiguity error.
fn select_prefix_match(
    cli: &crate::Cli,
    mut matches: Vec<PrefixMatch>,
    prefix: &str,
    scope_expression: &str,
) -> Result<JobId, FleetError> {
    match matches.len() {
        0 => Err(FleetError::not_found(format!(
            "no job on {scope_expression} has an id starting {JOB_ID_PREFIX}{prefix}"
        ))),
        1 => {
            let PrefixMatch { host, id, .. } = matches.remove(0);
            // On stderr, and only for a person: a machine reader gets the
            // whole id in the result and has no use for this, while a person
            // is about to see an id they did not type and should be told it
            // is the one they asked for.
            if !cli.json {
                eprintln!("{JOB_ID_PREFIX}{prefix} is {id} on {host}");
            }
            Ok(id)
        }
        _ => Err(FleetError::refused(ambiguous(prefix, &matches))),
    }
}

/// Adds one failed prefix poll without retaining unbounded remote text.
fn record_prefix_lookup_failure(
    evidence: &mut JobLookupEvidence,
    host: &Host,
    error: JobClientError,
) {
    evidence.failed = evidence.failed.saturating_add(1);
    if evidence.failures.len() >= ops::MAX_JOB_LOOKUP_FAILURES {
        evidence.omitted_failures = evidence.omitted_failures.saturating_add(1);
        return;
    }

    let (retryable, mut message) = match error {
        JobClientError::Transport(error) => (error.is_retryable(), error.to_string()),
        error => (false, error.to_string()),
    };
    let truncated = truncate_lookup_failure_message(&mut message);
    evidence.failures.push(JobLookupFailure {
        host: host.name.clone(),
        kind: FleetErrorKind::Transport,
        retryable,
        message,
        truncated,
    });
}

/// Truncates one prefix lookup diagnostic at the shared byte ceiling.
fn truncate_lookup_failure_message(message: &mut String) -> bool {
    let ceiling = ops::MAX_JOB_LOOKUP_FAILURE_MESSAGE_BYTES;
    if message.len() <= ceiling {
        return false;
    }
    let mut end = ceiling;
    while end > 0 && !message.is_char_boundary(end) {
        end -= 1;
    }
    message.truncate(end);
    true
}

/// What to say when a prefix names more than one job.
///
/// Capped, because the prefix that goes wrong is the short one, and the short
/// one over a fifty-point sweep matches fifty jobs — a screen of them buries
/// the sentence saying what to do about it. The first few are enough to see
/// which character would tell them apart.
fn ambiguous(prefix: &str, matches: &[PrefixMatch]) -> String {
    use std::fmt::Write as _;

    /// How many candidates are worth showing before the count says the rest.
    const SHOWN: usize = 8;

    let width = matches
        .iter()
        .take(SHOWN)
        .map(|candidate| candidate.host.len())
        .max()
        .unwrap_or(0);
    let mut message = format!("{JOB_ID_PREFIX}{prefix} names {} jobs:", matches.len());
    for PrefixMatch {
        host,
        id,
        status,
        liveness_error,
    } in matches.iter().take(SHOWN)
    {
        let diagnostic = liveness_error.as_deref().map_or_else(String::new, |error| {
            format!("  [liveness unknown: {error}]")
        });
        let _ = write!(message, "\n  {id}  {host:<width$}  {status}{diagnostic}");
    }
    if let Some(rest) = matches.len().checked_sub(SHOWN).filter(|n| *n > 0) {
        let _ = write!(message, "\n  ...and {rest} more");
    }
    message.push_str("\ngive enough of an id to tell them apart");
    message
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
