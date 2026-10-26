//! `spacedeck cancel`: selector resolution, cancellation and its per-job report.

use super::CancelArgs;
use super::classify::{attach_class, classify_cancel_selector, classify_fleet};
use super::lookup::{resolve_job_id, whole_id};
use crate::error::CliError;
use spacedeck::Host;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::job::JobId;
use spacedeck::jobs::{CancelOutcome, JobClient};

/// Whether an error returned while asking a target to cancel is ambiguous.
///
/// A timeout, post-spawn transport failure or target-side non-zero response
/// can happen after the controller received SIGTERM. The process group may
/// therefore be stopping even though this client has no result line. Transport
/// failures that prove the command never started remain ordinary errors.
fn cancel_error_is_indeterminate(error: &spacedeck::jobs::JobClientError) -> bool {
    match error {
        spacedeck::jobs::JobClientError::Transport(
            spacedeck::transport::TransportError::TimedOut { .. }
            | spacedeck::transport::TransportError::PostSpawnFailed { .. },
        ) => true,
        spacedeck::jobs::JobClientError::RemoteFailed { operation, .. }
            if operation == "cancel" =>
        {
            true
        }
        _ => false,
    }
}

/// `spacedeck cancel`.
///
/// # Errors
///
/// When the job cannot be found.
pub async fn cancel(
    cli: &crate::Cli,
    args: &CancelArgs,
    hosts: &[Host],
    bounds: spacedeck::ops::ReadBounds,
) -> Result<ExitCode, CliError> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    // Resolve the selector into a list of (host, job) first, whichever form it
    // took. Everything after this point is the same for one job and for fifty.
    let (targets, unanswered) = resolve_cancel_targets(cli, &client, args, hosts, bounds).await?;
    // What a single-id selector actually resolved to. A prefix is the operator's
    // shorthand; the sentence that reads a cancel back should name the job that
    // would stop, not the six characters that found it.
    let named = args
        .id
        .as_ref()
        .and_then(|_| targets.first())
        .map(|(_, id)| id);
    if targets.is_empty() {
        // "Nothing to cancel" is only true of a fleet that was asked in full.
        // With a host unanswered the jobs the selector names may be running
        // there, and exit 2 would tell the caller the name was wrong.
        if !unanswered.is_empty() {
            return Err(unreachable_cancel_error(
                &selector_description(args, named),
                &unanswered,
            ));
        }
        return Err(CliError::not_found(format!(
            "nothing to cancel: {} matched no running job on {}",
            selector_description(args, named),
            args.on
        )));
    }

    if args.plan {
        print_cancel_plan(cli, args, &targets, &unanswered, named);
        // A plan that could not see every host is not the whole plan, and a
        // script that reads exit 0 as "this is everything that would stop"
        // would be wrong.
        return Ok(if unanswered.is_empty() {
            ExitCode::Success
        } else {
            ExitCode::PartialFailure
        });
    }

    let results = cancel_targets(&client, &targets, args.grace, bounds.concurrency).await?;
    print_cancel_results(cli, &results, &unanswered);
    Ok(cancel_exit_code(&results, unanswered.len()))
}

/// A host a cancel selector could not be resolved on, with its typed error.
///
/// Kept beside the targets rather than dropped: a host that did not answer
/// the poll may be running exactly the jobs the selector names.
#[derive(Debug, Clone)]
struct UnansweredHost {
    host: String,
    /// Always `unreachable`, exit 3, naming this host.
    error: CliError,
}

impl UnansweredHost {
    fn new(host: &Host, error: spacedeck::jobs::JobClientError) -> Self {
        // The poll was attempted, so whatever the engine said it is the
        // fleet that failed to answer, never the caller's mistake: the class
        // is `unreachable` even for an answer that did not parse. Retryability
        // comes from the transport when it was the transport.
        let error = CliError::from(error)
            .with_code(ErrorCode::Unreachable)
            .with_exit(ExitCode::TotalFailure)
            .with_host(host.name.clone());
        Self {
            host: host.name.clone(),
            error,
        }
    }
}

/// The refusal for a selector that found nothing while some host did not
/// answer: `unreachable`, exit 3, naming every host that could not be asked.
///
/// `host` is set only when exactly one host did not answer, and `retryable`
/// is true only when every such host's failure is: asking again helps only if
/// it can help on each of them. The first host's flag alone told a caller to
/// retry a fleet where another host had failed for good, and the MCP and HTTP
/// faces already folded it this way.
fn unreachable_cancel_error(selector: &str, unanswered: &[UnansweredHost]) -> CliError {
    let names: Vec<&str> = unanswered.iter().map(|u| u.host.as_str()).collect();
    let first = unanswered.first().map(|u| &u.error);
    let cause = first.map_or_else(String::new, |error| format!(" ({error})"));
    let mut out = CliError::total_failure(format!(
        "cannot tell what to cancel for {selector}: {} host(s) could not be asked, and jobs \
         it names may still be running there: {}{cause}",
        names.len(),
        names.join(", "),
    ))
    .with_code(ErrorCode::Unreachable);
    if let [only] = unanswered {
        out = out.with_host(only.host.clone());
    }
    if !unanswered.is_empty() {
        out = out.with_retryable(all_retryable(unanswered));
    }
    out
}

/// Whether asking every unanswered host again could succeed.
///
/// True only when each host's own failure is retryable; a host whose
/// retryability is not known counts as not retryable, so the answer is always
/// a bool, as the server faces send it.
fn all_retryable(unanswered: &[UnansweredHost]) -> bool {
    unanswered
        .iter()
        .all(|u| u.error.retryable.unwrap_or(false))
}

struct CancelResult {
    host: String,
    id: JobId,
    /// What the target said, or `None` when it could not be asked.
    outcome: Option<CancelOutcome>,
    /// The typed failure, for an indeterminate answer or none at all.
    error: Option<CliError>,
}

impl CancelResult {
    /// The job is definitely no longer running.
    ///
    /// The one rule for a row's `ok` and for exit 4: `stale-boot`,
    /// `no-process-group`, `no-such-job`, `unkillable` and `indeterminate`
    /// are not a stop this call saw.
    fn stopped(&self) -> bool {
        matches!(
            self.outcome,
            Some(CancelOutcome::Terminated | CancelOutcome::Killed | CancelOutcome::AlreadyGone)
        )
    }

    /// Nothing definite came back: the target may or may not be stopping.
    fn indeterminate(&self) -> bool {
        matches!(self.outcome, Some(CancelOutcome::Indeterminate))
    }

    /// The target never answered the cancel at all.
    fn unanswered(&self) -> bool {
        self.outcome.is_none()
    }

    /// The word and the sentence a row prints.
    fn describe(&self) -> (&'static str, &'static str) {
        self.outcome.map_or(
            (
                "failed",
                "the host could not be asked to cancel, so the job may still be running",
            ),
            describe,
        )
    }
}

fn print_cancel_plan(
    cli: &crate::Cli,
    args: &CancelArgs,
    targets: &[(&Host, JobId)],
    unanswered: &[UnansweredHost],
    named: Option<&JobId>,
) {
    // `--plan` on every mutating verb, which `cancel` did not have — stopping
    // fifty jobs is exactly the sort of thing worth reading back before doing.
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": unanswered.is_empty(),
                "command": "cancel",
                "plan": {
                    "selector": selector_description(args, named),
                    "grace_secs": args.grace,
                    "jobs": targets.iter().map(|(host, id)| serde_json::json!({
                        "host": host.name,
                        "job_id": id,
                    })).collect::<Vec<_>>(),
                    // The hosts this plan could not see, so "would cancel 3"
                    // is never read as every job the selector names.
                    "unreachable": unanswered.iter().map(unanswered_plan_row).collect::<Vec<_>>(),
                },
            })
        );
    } else {
        println!(
            "would cancel {} job(s) for {}, {}s grace:",
            targets.len(),
            selector_description(args, named),
            args.grace
        );
        for (host, id) in targets {
            println!("  {id}  {}", host.name);
        }
        if !unanswered.is_empty() {
            println!(
                "could not ask {} host(s), where jobs it names may also be running:",
                unanswered.len()
            );
            for u in unanswered {
                println!("  {}: {}", u.host, u.error);
            }
        }
    }
}

/// One unanswered host in a `--plan` body.
fn unanswered_plan_row(unanswered: &UnansweredHost) -> serde_json::Value {
    serde_json::json!({
        "host": unanswered.host,
        "error": unanswered.error.message,
        // A bool, as the server's plan row is: unknown is not retryable.
        "retryable": unanswered.error.retryable.unwrap_or(false),
    })
}

async fn cancel_targets(
    client: &JobClient<'_>,
    targets: &[(&Host, JobId)],
    grace: u32,
    concurrency: usize,
) -> Result<Vec<CancelResult>, CliError> {
    // Every target is asked, whatever the one before it answered: a row per
    // job is what the caller reads, and a failure on the second host must not
    // discard what the first one already did. Hosts are asked at
    // once and one host's jobs one after another: each cancel can wait out
    // its grace on the target, so a series over the fleet took the sum.
    let runs = spacedeck::fanout::host_runs(
        targets
            .iter()
            .map(|(host, id)| (host.name.as_str(), id.as_str())),
    );
    let mut asks = Vec::with_capacity(runs.len());
    for run in runs {
        asks.push(async move {
            let mut answers = Vec::with_capacity(run.len());
            for index in run {
                let (host, id) = &targets[index];
                answers.push((index, cancel_one(client, host, id, grace).await));
            }
            answers
        });
    }
    Ok(spacedeck::fanout::in_given_order(
        spacedeck::fanout::buffered(asks, concurrency).await,
    ))
}

async fn cancel_one(client: &JobClient<'_>, host: &Host, id: &JobId, grace: u32) -> CancelResult {
    let (outcome, error) = match client.cancel(host, id, grace).await {
        Ok(outcome) => (Some(outcome), None),
        Err(error) if cancel_error_is_indeterminate(&error) => {
            // Keep the typed error long enough to classify it. A timeout
            // or target-side cancel failure may have arrived after SIGTERM
            // was accepted, so converting it to the generic dispatch error
            // would incorrectly return usage code 2.
            (Some(CancelOutcome::Indeterminate), Some(error.into()))
        }
        Err(error) => (None, Some(error.into())),
    };
    CancelResult {
        host: host.name.clone(),
        id: id.clone(),
        outcome,
        error,
    }
}

/// The `--json` row for one asked target.
fn cancel_result_row(result: &CancelResult) -> serde_json::Value {
    let (word, explanation) = result.describe();
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        // The rule the exit code uses, so a row never says `ok` while
        // counting towards exit 1: `stale-boot` and `no-process-group`
        // signalled nothing and printed `ok: true` beside a partial exit.
        // The MCP, HTTP and cockpit answers use the same rule.
        "ok": result.stopped(),
        "command": "cancel",
        "job_id": result.id,
        "host": result.host,
        "result": word,
        "detail": result.error.as_ref().map_or_else(
            || explanation.to_owned(),
            |error| format!("{explanation}: {error}"),
        ),
        "indeterminate": result.indeterminate(),
    });
    if let Some(error) = &result.error {
        // The row already names its host; the class and retryability are
        // what a reader deciding on a retry needs.
        let mut class = error.clone();
        class.host = None;
        attach_class(&mut body, &class);
    }
    body
}

fn print_cancel_results(cli: &crate::Cli, results: &[CancelResult], unanswered: &[UnansweredHost]) {
    if cli.json {
        for result in results {
            println!("{}", cancel_result_row(result));
        }
        for u in unanswered {
            println!("{}", unanswered_cancel_row(u));
        }
    } else {
        for result in results {
            let (word, explanation) = result.describe();
            if let Some(error) = &result.error {
                println!(
                    "{} on {}: {word} — {explanation}: {error}",
                    result.id, result.host
                );
            } else {
                println!("{} on {}: {word} — {explanation}", result.id, result.host);
            }
        }
        for u in unanswered {
            println!(
                "{}: {UNANSWERED_WORD} — {UNANSWERED_EXPLANATION}: {}",
                u.host, u.error
            );
        }
    }
}

/// The `result` word of a row for a host the selector could not be resolved on.
const UNANSWERED_WORD: &str = "unreachable";

/// What such a row means for the jobs it could not name.
const UNANSWERED_EXPLANATION: &str = "the host could not be asked which jobs to cancel, so jobs the selector names may still be running there";

/// The `--json` row for a host the selector could not be resolved on.
///
/// The same shape as a target's row, so a reader iterating rows needs no
/// second schema: `job_id` is null because no job was named there, `result`
/// is `unreachable`, and the class is attached as a failed target's is.
fn unanswered_cancel_row(unanswered: &UnansweredHost) -> serde_json::Value {
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": false,
        "command": "cancel",
        "job_id": serde_json::Value::Null,
        "host": unanswered.host,
        "result": UNANSWERED_WORD,
        "detail": format!("{UNANSWERED_EXPLANATION}: {}", unanswered.error),
        "indeterminate": false,
    });
    let mut class = unanswered.error.clone();
    class.host = None;
    attach_class(&mut body, &class);
    body
}

/// The exit code of a cancel that asked its targets, given how many hosts the
/// selector could not be resolved on.
fn cancel_exit_code(results: &[CancelResult], unanswered: usize) -> ExitCode {
    // One stubborn job among fifty is a partial failure, not a clean stop: a
    // script that treats the whole thing as cancelled would move on while a
    // GPU is still held. A host that could not be asked is the same: jobs the
    // selector names may still run there, so every reached target stopping is
    // still partial.
    let stopped = results.iter().filter(|result| result.stopped()).count();
    let unresolved = results
        .iter()
        .filter(|result| result.indeterminate() || result.unanswered())
        .count();
    if stopped == results.len() && unanswered == 0 {
        ExitCode::Cancelled
    } else if unresolved == results.len() {
        // No target gave a definite cancellation result, or none could be
        // asked. This was an accepted cancel attempt with unknown state, not a
        // usage error and not a safe retry. Code 3 is the only process result
        // that carries that fact.
        ExitCode::TotalFailure
    } else {
        ExitCode::PartialFailure
    }
}

/// How the selector reads back, for a message that names what was asked for.
fn selector_description(args: &CancelArgs, resolved: Option<&JobId>) -> String {
    // The resolved id when there is one, so a prefix reads back as the job it
    // named rather than as itself.
    if let Some(id) = resolved {
        return format!("job {id}");
    }
    if let Some(id) = &args.id {
        // A whole id typed in another case reads back canonically, as `job`
        // echoes it, even when no host answered to resolve it.
        return match whole_id(id) {
            Some(canonical) => format!("job {canonical}"),
            None => format!("job {id}"),
        };
    }
    if let Some(manifest) = &args.manifest {
        return format!("manifest {manifest:?}");
    }
    if let Some(gang) = &args.gang {
        return format!("gang {gang:?}");
    }
    // The flag itself, because both callers put this into a sentence: "…
    // matched no running job on @all" and "would cancel 3 job(s) for …". The
    // prose form produced "every running job of yours matched no running job",
    // which says nothing twice and reads as a bug.
    "--all-mine".to_owned()
}

/// Turns whichever selector was given into the jobs it names.
///
/// The rule itself is [`spacedeck::jobs::resolve_cancel`]; what stays here
/// is the command line's own two additions: a prefix is resolved to a full id
/// before anything is drawn, so the confirmation names the job that would
/// actually stop, and `--all-mine` warns about a configured `state_root` that
/// another account could share.
async fn resolve_cancel_targets<'h>(
    cli: &crate::Cli,
    client: &JobClient<'_>,
    args: &CancelArgs,
    hosts: &'h [Host],
    bounds: spacedeck::ops::ReadBounds,
) -> Result<(Vec<(&'h Host, JobId)>, Vec<UnansweredHost>), CliError> {
    let selector = match &args.id {
        Some(raw) => spacedeck::jobs::CancelSelector::Job(
            resolve_job_id(cli, client, hosts, raw, &args.on, bounds)
                .await
                .map_err(classify_fleet)?,
        ),
        None => spacedeck::jobs::CancelSelector::from_parts(
            None,
            args.manifest.as_deref(),
            args.gang.as_deref(),
            args.all_mine,
        )
        .map_err(|e| classify_cancel_selector(&e))?,
    };

    if args.all_mine {
        let shared: Vec<&str> = hosts
            .iter()
            .filter(|h| h.state_root.is_some())
            .map(|h| h.name.as_str())
            .collect();
        if !shared.is_empty() {
            eprintln!(
                "warning: --all-mine assumes the job tree is under your own $HOME, and these \
                 hosts have a configured state_root that another account could share: {}",
                shared.join(", ")
            );
            eprintln!("         name the manifest or the gang instead if that is a shared path.");
        }
    }

    let resolution = spacedeck::jobs::resolve_cancel(client, hosts, &selector, bounds).await;
    let unanswered = resolution
        .unreachable
        .into_iter()
        .map(|(host, error)| UnansweredHost::new(host, error))
        .collect();
    Ok((resolution.targets, unanswered))
}

fn describe(outcome: CancelOutcome) -> (&'static str, &'static str) {
    match outcome {
        CancelOutcome::Terminated => ("terminated", "the process group ended after SIGTERM"),
        CancelOutcome::Killed => ("killed", "the process group needed SIGKILL"),
        CancelOutcome::Unkillable => (
            "unkillable",
            "the group survived SIGKILL, so its slot is deliberately still held",
        ),
        CancelOutcome::AlreadyGone => ("already-gone", "the job had already ended"),
        CancelOutcome::StaleBoot => (
            "stale-boot",
            "the host rebooted since launch, so nothing was signalled; the job is lost",
        ),
        CancelOutcome::NoProcessGroup => (
            "no-process-group",
            "the job never recorded a process group, so there is nothing to signal",
        ),
        CancelOutcome::NoSuchJob => ("no-such-job", "no job directory on that host"),
        CancelOutcome::Indeterminate => (
            "indeterminate",
            "the controller did not confirm cancellation, so the job and its slot need reconciliation",
        ),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
