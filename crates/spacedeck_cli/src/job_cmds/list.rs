//! `spacedeck jobs`: the fleet-wide job listing.

use super::JobsArgs;
use crate::error::CliError;
use spacedeck::Host;
use spacedeck::contract::ExitCode;
use spacedeck::jobs::JobClient;

/// Collects other users' jobs across the host set, with the count of home
/// directories that could not be read.
///
/// Each host's read is bounded by `deadline`, the listing's own per-host bound:
/// the listing before it could not hang on a wedged host, and this read then
/// did. A host whose read times out is skipped exactly as one whose read
/// failed. The read is a scan with no effect, so abandoning it is safe.
async fn foreign_rows(
    client: &JobClient<'_>,
    hosts: &[Host],
    wanted: bool,
    concurrency: usize,
    deadline: std::time::Duration,
) -> ForeignScan {
    let mut scan = ForeignScan::default();
    if !wanted {
        return scan;
    }
    let found = super::for_each_host(hosts, concurrency, move |host| async move {
        spacedeck::transport::within(&host.name, deadline, client.foreign_jobs(host)).await
    })
    .await;
    for (host, result) in hosts.iter().zip(found) {
        match result {
            Ok((jobs, refused)) => {
                scan.denied += refused;
                for job in jobs {
                    scan.rows.push((host.name.clone(), job));
                }
            }
            // Kept, and named by every output: an unanswered scan must not
            // read as "nobody else runs anything here".
            Err(error) => scan.unread.push((host.name.clone(), error.to_string())),
        }
    }
    scan
}

/// Other users' jobs, the homes that refused a read, and the hosts whose
/// scan did not answer with why.
#[derive(Debug, Default)]
struct ForeignScan {
    rows: Vec<(String, spacedeck::launch::ForeignJob)>,
    denied: u32,
    unread: Vec<(String, String)>,
}

pub async fn list(
    cli: &crate::Cli,
    args: &JobsArgs,
    hosts: &[Host],
    retention_days: u32,
    concurrency: usize,
    authority: Option<&spacedeck::token::TokenAuthority>,
    inventory: &[Host],
) -> Result<ExitCode, CliError> {
    if !args.watch {
        return list_once(
            cli,
            args,
            hosts,
            retention_days,
            concurrency,
            authority,
            inventory,
        )
        .await;
    }
    let interval = crate::parse_duration(&args.interval)
        .map_err(|e| crate::invalid_arguments(format!("--interval {}: {e}", args.interval)))?;
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    loop {
        tokio::select! {
            // Ctrl-C is how a watch ends, so it is an outcome rather than a
            // death: the default disposition would kill the process mid-stream,
            // leaving an NDJSON reader without the closing summary it waits for
            // and the shell reporting 130 rather than the 4 that the CLI spec's table
            // calls "cancelled by user/signal".
            () = async {
                // A tick that fails is said, not swallowed: a watch that loops
                // silently over a broken transport looks like a fleet with no
                // jobs. It keeps going, because the next tick may answer.
                if let Err(message) = list_once(
                    cli,
                    args,
                    hosts,
                    retention_days,
                    concurrency,
                    authority,
                    inventory,
                )
                .await
                {
                    eprintln!("spacedeck: {message}");
                }
                tokio::time::sleep(interval).await;
            } => {}
            _ = &mut ctrl_c => {
                close_stream(cli, hosts.len());
                return Ok(ExitCode::Cancelled);
            }
        }
    }
}

async fn list_once(
    cli: &crate::Cli,
    args: &JobsArgs,
    hosts: &[Host],
    retention_days: u32,
    concurrency: usize,
    authority: Option<&spacedeck::token::TokenAuthority>,
    inventory: &[Host],
) -> Result<ExitCode, CliError> {
    // The configuration `transport_for` would load anyway: one read gives the
    // transport and the per-host listing deadline.
    let (config, _) = crate::load(cli)?;
    let transport = crate::transport(&config, false);
    let client = JobClient::new(&transport);

    // The fan-out, the reconciliation, the order and the retention sweep are
    // one function in the core now, because four faces had four copies of them
    // and two had already diverged. The architecture's "collected on next contact"
    // is part of the listing rather than of this face, so an operator who never
    // opens a terminal collects too.
    let scope = if args.all {
        spacedeck::launch::PollScope::All
    } else {
        spacedeck::launch::PollScope::Active
    };
    let listing = spacedeck::listing::list_jobs_within(
        &client,
        hosts,
        scope,
        concurrency,
        listing_retention(args, retention_days),
        authority,
        inventory,
        config.defaults.telemetry_timeout,
    )
    .await;
    for host in &listing.prune_failed {
        // stderr, so a `--json` consumer's stdout keeps exactly the shape its
        // schema promises. A prune that has been failing on one host for a
        // month means the window that bounds a forwarded secret's life at rest
        // does not exist there, and nothing said so.
        // Failed, or still running at the listing deadline: either way the
        // window was not enforced there by this listing.
        eprintln!("warning: could not finish pruning finished job directories on {host}");
    }
    let rows = listing.rows;
    let unreachable = listing.unreachable;
    let client = &client;

    let ForeignScan {
        rows: foreign,
        denied: denied_total,
        unread: foreign_unread,
    } = foreign_rows(
        client,
        hosts,
        args.all_users,
        concurrency,
        config.defaults.telemetry_timeout,
    )
    .await;

    for (host, error) in &foreign_unread {
        eprintln!("warning: could not read other users' jobs on {host}: {error}");
    }

    // A query that succeeded exits 0 whatever the jobs did: otherwise an agent
    // cannot tell "the query failed" from "a job failed", and a payload's own
    // exit code would collide with spacedeck's usage code. A listing that
    // reached no host at all did not succeed.
    let code = if unreachable.len() == hosts.len() && !hosts.is_empty() {
        ExitCode::TotalFailure
    } else {
        ExitCode::Success
    };

    if cli.json {
        let jobs: Vec<_> = rows
            .iter()
            .map(spacedeck::listing::JobRecord::to_json)
            .collect();
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                // The body agrees with the exit code, the rule `Envelope::new`
                // gives `status`, `ping` and `run`: exit 3 beside `ok: true`
                // told a reader of the body that an empty list was complete.
                // Some hosts unreachable is still a listing, named
                // in `unreachable` and counted in `summary.unreachable`.
                "ok": code == ExitCode::Success,
                "command": "jobs",
                "results": jobs,
                "foreign": foreign.iter().map(|(host, job)| serde_json::json!({
                    "host": host,
                    "owner": job.owner,
                    "job_id": job.job_id,
                    "status": job.status,
                })).collect::<Vec<_>>(),
                // Hosts whose scan of other users' jobs did not answer, with
                // why; not "nobody else runs anything here".
                "foreign_unread": foreign_unread.iter().map(|(host, error)| serde_json::json!({
                    "host": host,
                    "error": error,
                })).collect::<Vec<_>>(),
                // The hosts this listing could not see, each with why, in
                // `cancel --plan`'s unanswered row: a count alone
                // said a listing was incomplete and not where to look. The
                // row is core's, so `GET /api/v1/jobs` sends the same one.
                "unreachable": unreachable
                    .iter()
                    .map(spacedeck::listing::UnreachableHost::to_json)
                    .collect::<Vec<_>>(),
                "summary": {
                    "total": rows.len(),
                    "unreachable": unreachable.len(),
                    "foreign": foreign.len(),
                    "foreign_unread": foreign_unread.len(),
                    "homes_unreadable": denied_total,
                },
            })
        );
    } else {
        print_job_listing(
            args,
            &rows,
            &foreign,
            denied_total,
            &unreachable,
            hosts.len(),
        );
    }

    Ok(code)
}

fn listing_retention(args: &JobsArgs, retention_days: u32) -> spacedeck::listing::Retention {
    if args.no_prune {
        spacedeck::listing::Retention::Skip
    } else {
        spacedeck::listing::Retention::Days(retention_days)
    }
}

/// The wall clock, in milliseconds since the Unix epoch.
///
/// A job id carries the moment it was minted, so dating a listing needs a
/// `now` and nothing else — no round trip, and no per-job read of the kind
/// This avoids a per-job read.
fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// One age cell: the span, or a dash when the id does not say.
fn age_column(seconds: Option<u64>) -> String {
    seconds.map_or_else(|| "-".to_owned(), spacedeck::job::short_span)
}

/// The human form of a job listing: the rows, then every way the listing may
/// be incomplete, each said out loud.
fn print_job_listing(
    args: &JobsArgs,
    rows: &[spacedeck::listing::JobRecord],
    foreign: &[(String, spacedeck::launch::ForeignJob)],
    denied_total: u32,
    unreachable: &[spacedeck::listing::UnreachableHost],
    host_count: usize,
) {
    let lines = job_listing_lines(
        args.all,
        rows,
        foreign,
        denied_total,
        unreachable,
        host_count,
        now_unix_ms(),
    );
    for line in lines {
        println!("{line}");
    }
}

/// [`print_job_listing`]'s lines, aged against `now_ms`.
fn job_listing_lines(
    all: bool,
    rows: &[spacedeck::listing::JobRecord],
    foreign: &[(String, spacedeck::launch::ForeignJob)],
    denied_total: u32,
    unreachable: &[spacedeck::listing::UnreachableHost],
    host_count: usize,
    now_ms: u64,
) -> Vec<String> {
    let mut lines = Vec::new();
    // No host answered, so there is no empty answer to report: "no active
    // jobs" above "4 of 4 host(s) unreachable" asserted something nobody
    // could have observed. The unreachable lines below are the whole report.
    let nothing_answered = host_count > 0 && unreachable.len() >= host_count;
    if rows.is_empty() && !nothing_answered {
        // A job that has finished has left the active index, so somebody
        // who just watched a drain succeed and then typed `jobs` is told
        // "no jobs" about the very thing they ran. The default is right —
        // reading every job directory on every host to answer the common
        // question would be the wrong trade — but it is only right if the
        // empty answer says what it did not look at.
        lines.push(if all {
            "no jobs".to_owned()
        } else {
            "no active jobs (finished ones are listed by `jobs --all`)".to_owned()
        });
    }
    lines.extend(job_table_lines(rows, foreign, now_ms));
    if denied_total > 0 {
        // Said out loud, because "no other users" and "I could not read
        // their home directories" look identical otherwise.
        lines.push(format!(
            "{denied_total} home director{} could not be read; other users may have jobs here",
            if denied_total == 1 { "y" } else { "ies" }
        ));
    }
    // Likewise for the hosts that answered nothing. The JSON form has
    // carried this count from the start; the human one said "no active
    // jobs" over a fleet with four hosts down, which reads as an idle
    // fleet rather than a half-visible one, and a job on a rebooting host
    // simply disappears from the list.
    lines.extend(unreachable_lines(unreachable, host_count));
    lines
}

/// The table of a listing: a header, this user's jobs, then other users'.
fn job_table_lines(
    rows: &[spacedeck::listing::JobRecord],
    foreign: &[(String, spacedeck::launch::ForeignJob)],
    now_ms: u64,
) -> Vec<String> {
    let mut lines = Vec::new();
    if !rows.is_empty() || !foreign.is_empty() {
        // A header, as every other table this tool prints has. Without one,
        // the third column of a job listing is a status only because the
        // reader already knew, and the age column below would be a bare
        // number with nothing saying what it counts.
        lines.push(format!(
            "{:<29}  {:<12}  {:<10}  {:>4}  TAG",
            "JOB ID", "HOST", "STATUS", "AGE"
        ));
    }
    for row in rows {
        lines.push(format!(
            "{:<29}  {:<12}  {:<10}  {:>4}  {}",
            row.job_id.to_string(),
            row.host,
            row.status.to_string(),
            age_column(row.job_id.age_seconds(now_ms)),
            row.tag.as_deref().unwrap_or("-")
        ));
        if let Some(error) = row.liveness_error.as_deref() {
            lines.push(format!("  liveness unknown: {error}"));
        }
    }
    for (host, job) in foreign {
        // Another user's id is text this client has never validated, so it is
        // dated only when it decodes as one of ours. A foreign job tree may
        // hold anything.
        let age = spacedeck::job::JobId::parse(&job.job_id)
            .ok()
            .and_then(|id| id.age_seconds(now_ms));
        lines.push(format!(
            "{:<29}  {host:<12}  {:<10}  {:>4}  (user {})",
            job.job_id,
            job.status,
            age_column(age),
            job.owner
        ));
    }
    lines
}

/// The hosts a listing could not poll: the count, then each host with its
/// reason, as `cancel --plan` lists the hosts it could not ask.
fn unreachable_lines(
    unreachable: &[spacedeck::listing::UnreachableHost],
    host_count: usize,
) -> Vec<String> {
    if unreachable.is_empty() {
        return Vec::new();
    }
    let mut lines = vec![format!(
        "{} of {host_count} host(s) unreachable; their jobs are not listed",
        unreachable.len()
    )];
    for host in unreachable {
        lines.push(format!("  {}: {}", host.host, host.error));
    }
    lines
}

/// Writes the `summary` line that closes an NDJSON stream.
///
/// Every stream is documented as "closed by a final `summary`", and the two
/// watches that ran until Ctrl-C closed with nothing at all — the signal's
/// default disposition killed the process mid-stream, so a reader saw the
/// output stop and had no way to tell that from a broken pipe.
fn close_stream(cli: &crate::Cli, total: usize) {
    if !cli.json {
        return;
    }
    println!(
        "{}",
        serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "type": "summary",
            "ok": false,
            "summary": { "total": total, "cancelled": total },
        })
    );
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
