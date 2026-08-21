//! The job verbs: `submit`, `jobs`, `job`, `logs`, `tail`, `cancel`.
//!
//! These share one awkward fact that shapes the whole module: a job id does not
//! say where the job is. The paper trail lives on the host that ran it, so
//! a client that did not submit the job — a laptop, a phone, an agent — finds it
//! by asking the fleet. That is one poll per host, and it is why every verb here
//! takes `--on` even when it operates on a single job: narrowing the search is
//! the difference between one round trip and forty.

use clap::Args;
use spacedeck::contract::ExitCode;
use spacedeck::job::{JobId, JobStatus};
use spacedeck::jobs::{CancelOutcome, JobClient};
use spacedeck::manifest::{Command as ManifestCommand, Manifest};
use spacedeck::schedule::{self, DrainObserver, DrainOptions, JobOutcome};
use spacedeck::Host;

/// Arguments for `submit`.
// Flags are bools by nature; grouping them would only move the fields down a
// level.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Args)]
pub struct SubmitArgs {
    /// Path to the manifest.
    #[arg(value_name = "MANIFEST")]
    pub manifest: std::path::PathBuf,

    /// Run the queue to completion instead of placing what fits and returning.
    ///
    /// The drain runs in *this* process: jobs already launched survive
    /// its death, but the queue pauses. Run it inside a session on an always-on
    /// host, and use `resume` to pick it back up.
    #[arg(long)]
    pub drain: bool,

    /// Print the placement plan and exit without contacting any host.
    #[arg(long)]
    pub plan: bool,

    /// Place onto hosts probed `degraded`, accepting a weaker cancel guarantee.
    #[arg(long)]
    pub allow_degraded: bool,

    /// Most jobs from this manifest running at once.
    #[arg(long, value_name = "N")]
    pub max_parallel: Option<usize>,

    /// Host-set expression, overriding the manifest's `on`.
    #[arg(long, value_name = "SET")]
    pub on: Option<String>,

    /// Idempotency token: submitting twice with the same one submits once.
    ///
    /// The token's record lives on a target, not here, because the case it
    /// exists for is a client that died between launching and recording.
    /// A repeat reports what the first submit produced and changes
    /// nothing.
    #[arg(long, value_name = "TOKEN")]
    pub token: Option<String>,
}

/// Arguments for `jobs`.
#[derive(Debug, Args)]
pub struct JobsArgs {
    /// Host-set expression. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    pub on: String,

    /// Include jobs that have already finished.
    ///
    /// Off by default because finished jobs leave the active index, so listing
    /// them means reading job directories rather than one index per host.
    #[arg(long)]
    pub all: bool,

    /// Also list jobs belonging to other UNIX users on each host.
    ///
    /// The slot lease is per user, so on a machine shared under separate
    /// accounts two people can hold a lease on the same GPU and both be right.
    /// This is the human answer to "who else is on this box"; the mechanical
    /// one is `strict_gpu`.
    #[arg(long)]
    pub all_users: bool,
}

/// Arguments for the verbs that name one job.
#[derive(Debug, Args)]
pub struct JobArgs {
    /// The job id.
    #[arg(value_name = "ID")]
    pub id: String,

    /// Host-set expression to search. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    pub on: String,
}

/// Arguments for `logs` and `tail`.
#[derive(Debug, Args)]
pub struct LogArgs {
    /// The job id.
    #[arg(value_name = "ID")]
    pub id: String,

    /// Host-set expression to search. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    pub on: String,

    /// Read the error stream instead of the output stream.
    #[arg(long)]
    pub stderr: bool,

    /// Start at this byte offset.
    #[arg(long, value_name = "BYTES", default_value_t = 0)]
    pub offset: u64,

    /// Keep reading until the job ends.
    #[arg(long)]
    pub follow: bool,
}

/// Arguments for `cancel`.
#[derive(Debug, Args)]
pub struct CancelArgs {
    /// The job id.
    #[arg(value_name = "ID")]
    pub id: String,

    /// Host-set expression to search. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    pub on: String,

    /// Seconds to wait after `SIGTERM` before escalating to `SIGKILL`.
    #[arg(long, value_name = "SECS", default_value_t = spacedeck::launch::DEFAULT_KILL_GRACE_SECS)]
    pub grace: u32,
}

/// How much of a log one call reads.
const LOG_CHUNK_BYTES: u64 = 256 * 1024;

/// Finds the host holding a job's paper trail.
///
/// Sequential rather than concurrent on purpose: the common case is a fleet
/// where the first or second host answers, and firing a probe at forty machines
/// to find one job is a worse trade than a few extra milliseconds.
async fn locate<'h>(
    client: &JobClient<'_>,
    hosts: &'h [Host],
    id: &JobId,
) -> Option<(&'h Host, JobStatus)> {
    for host in hosts {
        if let Ok(report) = client.poll(host, std::slice::from_ref(id)).await {
            if let Some(observation) = report.jobs.iter().find(|j| &j.id == id) {
                return Some((host, observation.reconcile(&report.boot_id)));
            }
        }
    }
    None
}

fn parse_id(raw: &str) -> Result<JobId, String> {
    JobId::parse(raw).map_err(|e| e.to_string())
}

/// Prints a drain's progress as it happens.
struct Printer {
    json: bool,
}

impl DrainObserver for Printer {
    fn placed(&self, outcome: &JobOutcome) {
        if self.json {
            println!(
                "{}",
                serde_json::json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "type": "job_placed",
                    "job_id": outcome.id,
                    "host": outcome.host,
                    "tag": outcome.tag,
                })
            );
        } else {
            println!(
                "placed  {}  {}  {}",
                outcome.id,
                outcome.host,
                outcome.tag.as_deref().unwrap_or("-")
            );
        }
    }

    fn finished(&self, outcome: &JobOutcome) {
        if self.json {
            println!(
                "{}",
                serde_json::json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "type": "job_finished",
                    "job_id": outcome.id,
                    "host": outcome.host,
                    "tag": outcome.tag,
                    "status": outcome.status.to_string(),
                })
            );
        } else {
            println!(
                "done    {}  {}  {}",
                outcome.id, outcome.host, outcome.status
            );
        }
    }
}

/// Claims a submit's idempotency token, if it has one.
///
/// Returns `Some(code)` when the caller should stop — the token was already
/// used, which is an idempotent success rather than a failure: what was asked
/// for has happened.
async fn claim(
    cli: &crate::Cli,
    client: &JobClient<'_>,
    hosts: &[Host],
    token: &str,
    owner: &str,
) -> Result<Option<ExitCode>, String> {
    use spacedeck::token::TokenClaim;

    match client
        .claim_token_fleetwide(hosts, token, owner)
        .await
        .map_err(|e| e.to_string())?
    {
        TokenClaim::Won => Ok(None),
        TokenClaim::Lost { owner } => {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({
                        "schema": spacedeck::contract::SCHEMA,
                        "ok": true,
                        "command": "submit",
                        "idempotent": true,
                        "token": token,
                        "owner": owner,
                    })
                );
            } else {
                println!("token {token} was already used by {owner}; nothing submitted");
            }
            Ok(Some(ExitCode::Success))
        }
        // Someone is between the two `mkdir`s. Retrying is right; guessing is
        // not, because the answer arrives within a round trip.
        TokenClaim::Pending => Err(format!(
            "token {token} is being claimed by another client right now; retry in a moment"
        )),
    }
}

/// `spacedeck submit`.
///
/// # Errors
///
/// Any manifest, inventory or transport failure, as a message for the caller to
/// print.
pub async fn submit(
    cli: &crate::Cli,
    args: &SubmitArgs,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
    limits: &spacedeck::inventory::Limits,
) -> Result<ExitCode, String> {
    let text = std::fs::read_to_string(&args.manifest)
        .map_err(|e| format!("could not read {}: {e}", args.manifest.display()))?;
    let manifest =
        Manifest::from_toml(&text).map_err(|e| format!("{}: {e}", args.manifest.display()))?;
    let expression = args
        .on
        .clone()
        .unwrap_or_else(|| manifest.manifest.on.clone());

    if manifest.manifest.kind == spacedeck::manifest::ManifestKind::Gang {
        let hosts = hosts_for(&expression)?;
        return submit_gang(cli, args, &manifest, &text, &hosts, hosts_for).await;
    }

    let planned = manifest
        .expand(limits.max_jobs_per_manifest)
        .map_err(|e| format!("{}: {e}", args.manifest.display()))?;
    let hosts = hosts_for(&expression)?;

    if args.plan {
        plan(cli.json, &manifest, &planned, &hosts, &expression);
        return Ok(ExitCode::Success);
    }

    // A manifest may lower the configured cap but never raise it: a
    // blast-radius limit that a submitted file can widen is not a limit.
    let max_parallel = args
        .max_parallel
        .or(manifest.manifest.max_parallel)
        .unwrap_or(limits.max_running_per_manifest)
        .min(limits.max_running_per_manifest);

    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let observer = Printer { json: cli.json };

    if let Some(token) = &args.token {
        if let Some(code) = claim(cli, &client, &hosts, token, &manifest.manifest.name).await? {
            return Ok(code);
        }
    }

    // Store the manifest where `resume` can find it. Best effort on purpose: a
    // submit that works must not fail because the host holding the record is
    // down, and the only thing lost is resuming from a machine that has never
    // seen the file.
    if let Some(home) = spacedeck::token::home(&manifest.manifest.name, &hosts) {
        if client
            .store_manifest(home, &manifest.manifest.name, &text)
            .await
            .is_err()
            && !cli.json
        {
            eprintln!(
                "spacedeck: could not store the manifest on {}; `resume` will need the file",
                home.name
            );
        }
    }

    if !args.drain {
        // Without --drain, place what fits right now and return. The jobs run
        // on regardless; only the queue needs a live client.
        let options = DrainOptions {
            max_parallel,
            allow_degraded: args.allow_degraded,
            log_cap_bytes: manifest
                .manifest
                .log_cap_bytes
                .unwrap_or(spacedeck::launch::DEFAULT_LOG_CAP_BYTES),
            poll_interval: schedule::ACTIVE_POLL_INTERVAL,
            max_placements: Some(max_parallel),
            wait_for_completion: false,
        };
        let report = schedule::drain(&client, &hosts, &manifest, &planned, &options, &observer)
            .await
            .map_err(|e| e.to_string())?;
        summarise(cli.json, &report, planned.len());
        return Ok(if report.unplaced.is_empty() {
            ExitCode::Success
        } else {
            ExitCode::PartialFailure
        });
    }

    let options = DrainOptions {
        max_parallel,
        allow_degraded: args.allow_degraded,
        log_cap_bytes: manifest
            .manifest
            .log_cap_bytes
            .unwrap_or(spacedeck::launch::DEFAULT_LOG_CAP_BYTES),
        poll_interval: schedule::ACTIVE_POLL_INTERVAL,
        max_placements: None,
        wait_for_completion: true,
    };
    let report = schedule::drain(&client, &hosts, &manifest, &planned, &options, &observer)
        .await
        .map_err(|e| e.to_string())?;
    summarise(cli.json, &report, planned.len());

    Ok(if report.failed() > 0 || !report.unplaced.is_empty() {
        ExitCode::PartialFailure
    } else {
        ExitCode::Success
    })
}

fn plan(
    json: bool,
    manifest: &Manifest,
    planned: &[spacedeck::PlannedJob],
    hosts: &[Host],
    expression: &str,
) {
    let shell_form = manifest
        .job
        .command
        .as_ref()
        .is_some_and(ManifestCommand::is_shell);
    if json {
        let jobs: Vec<_> = planned
            .iter()
            .map(|job| {
                serde_json::json!({
                    "index": job.index,
                    "axes": job.axes,
                    "slots": job.slots,
                    "require": job.require,
                })
            })
            .collect();
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "submit",
                "plan": true,
                "manifest": manifest.manifest.name,
                "on": expression,
                "shell_form": shell_form,
                "candidates": hosts.iter().map(|h| &h.name).collect::<Vec<_>>(),
                "jobs": jobs,
            })
        );
        return;
    }

    println!(
        "manifest {} — {} job(s) on {} candidate host(s) matching {expression}",
        manifest.manifest.name,
        planned.len(),
        hosts.len()
    );
    if shell_form {
        // Named in the plan because it is the one form where a parameter value
        // reaches a shell as syntax rather than as data.
        println!(
            "  note: this manifest uses the string command form, which the remote shell parses"
        );
    }
    for job in planned {
        let axes = if job.axes.is_empty() {
            "-".to_owned()
        } else {
            job.axes
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        println!("  [{:>3}] {axes}  slots={}", job.index, job.slots);
    }
    let eligible: Vec<&str> = hosts
        .iter()
        .filter(|h| {
            manifest
                .manifest
                .require
                .iter()
                .all(|tag| h.tags.iter().any(|t| t == tag))
        })
        .map(|h| h.name.as_str())
        .collect();
    println!("  candidates: {}", eligible.join(", "));
    if eligible.is_empty() {
        println!("  nothing matches the required tags, so nothing would be placed");
    }
}

fn summarise(json: bool, report: &schedule::DrainReport, total: usize) {
    if json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": report.failed() == 0 && report.unplaced.is_empty(),
                "command": "submit",
                "summary": {
                    "total": total,
                    "placed": report.finished.len() + report.running.len(),
                    "ok": report.succeeded(),
                    "failed": report.failed(),
                    "running": report.running.len(),
                    "unplaced": report.unplaced.len(),
                },
                "unplaced": report.unplaced.iter().map(|(index, reason)| {
                    serde_json::json!({ "index": index, "reason": reason })
                }).collect::<Vec<_>>(),
            })
        );
        return;
    }
    println!(
        "{} of {total} placed; {} succeeded, {} failed, {} still running",
        report.finished.len() + report.running.len(),
        report.succeeded(),
        report.failed(),
        report.running.len()
    );
    for (index, reason) in &report.unplaced {
        println!("  job {index} was not placed: {reason}");
    }
}

/// Collects other users' jobs across the host set, with the count of home
/// directories that could not be read.
async fn foreign_rows(
    client: &JobClient<'_>,
    hosts: &[Host],
    wanted: bool,
) -> (Vec<(String, spacedeck::launch::ForeignJob)>, u32) {
    let mut foreign = Vec::new();
    let mut denied = 0u32;
    if !wanted {
        return (foreign, denied);
    }
    for host in hosts {
        if let Ok((jobs, refused)) = client.foreign_jobs(host).await {
            denied += refused;
            for job in jobs {
                foreign.push((host.name.clone(), job));
            }
        }
    }
    (foreign, denied)
}

/// `spacedeck jobs`.
///
/// # Errors
///
/// Inventory or transport failures.
pub async fn list(cli: &crate::Cli, args: &JobsArgs, hosts: &[Host]) -> Result<ExitCode, String> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    let mut rows = Vec::new();
    let mut unreachable = 0usize;
    for host in hosts {
        let scope = if args.all {
            spacedeck::launch::PollScope::All
        } else {
            spacedeck::launch::PollScope::Active
        };
        match client.poll_scoped(host, &[], scope).await {
            Ok(report) => {
                for observation in &report.jobs {
                    let status = observation.reconcile(&report.boot_id);
                    if !args.all && status.is_terminal() {
                        continue;
                    }
                    // The label comes from the poll line. Reading `meta.json`
                    // for it, which is what this did, cost one round trip per
                    // job — sixteen jobs on a *loopback* host took 1.10 s
                    // against a 0.15 s baseline, and the whole point is
                    // that a host costs the same whatever it is running.
                    rows.push((
                        host.name.clone(),
                        observation.id.clone(),
                        observation.tag.clone(),
                        status,
                    ));
                }
            }
            Err(_) => unreachable += 1,
        }
    }
    rows.sort_by(|a, b| a.1.cmp(&b.1));

    let (foreign, denied_total) = foreign_rows(&client, hosts, args.all_users).await;

    if cli.json {
        let jobs: Vec<_> = rows
            .iter()
            .map(|(host, id, tag, status)| {
                serde_json::json!({
                    "job_id": id,
                    "host": host,
                    "tag": tag,
                    "status": status.to_string(),
                })
            })
            .collect();
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "jobs",
                "results": jobs,
                "foreign": foreign.iter().map(|(host, job)| serde_json::json!({
                    "host": host,
                    "owner": job.owner,
                    "job_id": job.job_id,
                    "status": job.status,
                })).collect::<Vec<_>>(),
                "summary": {
                    "total": rows.len(),
                    "unreachable": unreachable,
                    "foreign": foreign.len(),
                    "homes_unreadable": denied_total,
                },
            })
        );
    } else {
        if rows.is_empty() {
            println!("no jobs");
        }
        for (host, id, tag, status) in &rows {
            println!(
                "{id}  {host:<12}  {:<10}  {}",
                status.to_string(),
                tag.as_deref().unwrap_or("-")
            );
        }
        for (host, job) in &foreign {
            println!(
                "{}  {host:<12}  {:<10}  (user {})",
                job.job_id, job.status, job.owner
            );
        }
        if denied_total > 0 {
            // Said out loud, because "no other users" and "I could not read
            // their home directories" look identical otherwise.
            println!(
                "{denied_total} home director{} could not be read; other users may have jobs here",
                if denied_total == 1 { "y" } else { "ies" }
            );
        }
    }

    // A query that succeeded exits 0 whatever the jobs did: otherwise an agent
    // cannot tell "the query failed" from "a job failed", and a payload's own
    // exit code would collide with spacedeck's usage code.
    Ok(if unreachable == hosts.len() && !hosts.is_empty() {
        ExitCode::TotalFailure
    } else {
        ExitCode::Success
    })
}

/// `spacedeck job <id>`.
///
/// # Errors
///
/// When the job cannot be found on any host in the set.
pub async fn show(cli: &crate::Cli, args: &JobArgs, hosts: &[Host]) -> Result<ExitCode, String> {
    let id = parse_id(&args.id)?;
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    let Some((host, status)) = locate(&client, hosts, &id).await else {
        return Err(format!("no job {id} on any host matching {}", args.on));
    };
    let meta = client.meta(host, &id).await.ok();

    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "job",
                "job_id": id,
                "host": host.name,
                "status": status.to_string(),
                "meta": meta,
            })
        );
    } else {
        println!("job    {id}");
        println!("host   {}", host.name);
        println!("status {status}");
        if let Some(meta) = &meta {
            if let Some(tag) = &meta.tag {
                println!("tag    {tag}");
            }
            if let Some(manifest) = &meta.manifest_id {
                println!("from   {manifest}");
            }
            if !meta.axes.is_empty() {
                let axes = meta
                    .axes
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join(" ");
                println!("axes   {axes}");
            }
            println!("since  {}", meta.submitted_at);
        }
    }
    Ok(ExitCode::Success)
}

/// `spacedeck logs` and `spacedeck tail`.
///
/// # Errors
///
/// When the job cannot be found, or a read fails.
pub async fn logs(cli: &crate::Cli, args: &LogArgs, hosts: &[Host]) -> Result<ExitCode, String> {
    let id = parse_id(&args.id)?;
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    let Some((host, mut status)) = locate(&client, hosts, &id).await else {
        return Err(format!("no job {id} on any host matching {}", args.on));
    };

    let mut offset = args.offset;
    let mut generation = None;
    loop {
        let slice = client
            .log(host, &id, args.stderr, offset, LOG_CHUNK_BYTES)
            .await
            .map_err(|e| e.to_string())?;

        // A changed generation means the log was trimmed at its cap or the
        // payload truncated its own file, so the offset means nothing any more.
        // Saying so beats returning bytes from the middle of a line.
        if generation.is_some_and(|g| g != slice.generation) {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({
                        "schema": spacedeck::contract::SCHEMA,
                        "type": "log_rotated",
                        "job_id": id,
                        "generation": slice.generation,
                    })
                );
            } else {
                eprintln!("spacedeck: the log was trimmed; restarting from the beginning");
            }
            offset = 0;
            generation = Some(slice.generation);
            continue;
        }
        generation = Some(slice.generation);

        if !slice.data.is_empty() {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({
                        "schema": spacedeck::contract::SCHEMA,
                        "type": "line",
                        "job_id": id,
                        "stream": if args.stderr { "stderr" } else { "stdout" },
                        "text": slice.text(),
                        "next_offset": slice.next_offset,
                        "generation": slice.generation,
                    })
                );
            } else {
                print!("{}", slice.text());
                let _ = std::io::Write::flush(&mut std::io::stdout());
            }
        }
        let progressed = slice.next_offset > offset;
        offset = slice.next_offset;
        // One read covers `LOG_CHUNK_BYTES`, so a log larger than that needs
        // several. Whether being behind is a reason to read again depends on
        // who is asking.
        let behind = progressed && offset < slice.size;

        if !args.follow {
            // A human typing `logs <id>` means the log, not its first quarter
            // megabyte. This used to stop after one chunk, printing 256 KiB of
            // a 1.7 MB log — ending mid-line, with no message and exit zero.
            //
            // `--json` keeps returning one slice per call: that is the shape
            // documented for agents, which pass `next_offset` back and pay only
            // for new bytes. Draining here would be a second, different answer
            // to the same request.
            if cli.json || !behind {
                break;
            }
            continue;
        }
        if status.is_terminal() && !progressed {
            break;
        }
        // No pause while there is a backlog: sleeping between chunks made
        // attaching to a long-running job's log take a second per 256 KiB.
        if behind {
            continue;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        status = client
            .status(host, &id)
            .await
            .unwrap_or_else(|_| status.clone());
    }
    Ok(ExitCode::Success)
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
) -> Result<ExitCode, String> {
    let id = parse_id(&args.id)?;
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    let Some((host, _)) = locate(&client, hosts, &id).await else {
        return Err(format!("no job {id} on any host matching {}", args.on));
    };
    let outcome = client
        .cancel(host, &id, args.grace)
        .await
        .map_err(|e| e.to_string())?;

    let (word, explanation) = describe(outcome);
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": !matches!(outcome, CancelOutcome::Unkillable | CancelOutcome::NoSuchJob),
                "command": "cancel",
                "job_id": id,
                "host": host.name,
                "result": word,
                "detail": explanation,
            })
        );
    } else {
        println!("{id} on {}: {word} — {explanation}", host.name);
    }

    Ok(match outcome {
        CancelOutcome::Terminated | CancelOutcome::Killed | CancelOutcome::AlreadyGone => {
            ExitCode::Cancelled
        }
        // Everything else is a cancel that did not happen — an unkillable
        // group, a rebooted host, a job that never started, a job that is not
        // there. Partial failure, so a script can tell it from a clean stop.
        CancelOutcome::Unkillable
        | CancelOutcome::NoSuchJob
        | CancelOutcome::StaleBoot
        | CancelOutcome::NoProcessGroup => ExitCode::PartialFailure,
    })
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
    }
}

/// Arguments for `sync`.
#[derive(Debug, Args)]
pub struct SyncArgs {
    /// Profile name, as declared under `[sync.<name>]`.
    #[arg(value_name = "PROFILE")]
    pub profile: String,

    /// Host-set expression, overriding the profile's own endpoint.
    #[arg(long, value_name = "SET")]
    pub on: Option<String>,

    /// Show the `rsync` invocations and what they would move, without moving
    /// anything.
    #[arg(long)]
    pub plan: bool,

    /// Re-sync whenever a watched source changes. Push profiles only.
    #[arg(long)]
    pub watch: bool,
}

/// `spacedeck sync`.
///
/// # Errors
///
/// A missing or malformed profile, or a failure to start `rsync`.
pub async fn sync(
    cli: &crate::Cli,
    args: &SyncArgs,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<ExitCode, String> {
    use spacedeck::sync::{self, Direction};

    let profile = sync::lookup(&config.sync, &args.profile).map_err(|e| e.to_string())?;
    profile.validate(&args.profile).map_err(|e| e.to_string())?;

    let expression = match &args.on {
        Some(on) => on.clone(),
        None => profile.host_set(&args.profile).map_err(|e| e.to_string())?,
    };
    let hosts = hosts_for(&expression)?;
    if hosts.is_empty() {
        return Err(format!("{expression} matched no hosts"));
    }

    if args.watch {
        if profile.direction != Direction::Push {
            // A pull watch would mean watching a remote filesystem, which needs
            // something running there — and nothing runs on a target.
            return Err(
                "--watch works on push profiles only: watching a remote tree would need an agent on it"
                    .to_owned(),
            );
        }
        let paths: Vec<std::path::PathBuf> = profile
            .sources
            .iter()
            .map(|s| std::path::PathBuf::from(expand_tilde(s)))
            .collect();
        if !cli.json {
            println!(
                "watching {} path(s) for {} host(s); Ctrl-C to stop",
                paths.len(),
                hosts.len()
            );
        }
        return sync::watch(&paths, || async {
            let _ = run_profile(cli, &args.profile, profile, &hosts, false).await;
        })
        .await
        .map(|()| ExitCode::Success)
        .map_err(|e| e.to_string());
    }

    run_profile(cli, &args.profile, profile, &hosts, args.plan).await
}

/// Expands a leading `~` against `$HOME`.
///
/// Only for paths the *watcher* opens directly: everything handed to `rsync`
/// keeps its tilde, because `rsync` and the remote shell expand their own.
fn expand_tilde(path: &str) -> String {
    match path.strip_prefix("~/") {
        Some(rest) => match std::env::var("HOME") {
            Ok(home) => format!("{home}/{rest}"),
            Err(_) => path.to_owned(),
        },
        None => path.to_owned(),
    }
}

async fn run_profile(
    cli: &crate::Cli,
    name: &str,
    profile: &spacedeck::sync::SyncProfile,
    hosts: &[Host],
    plan_only: bool,
) -> Result<ExitCode, String> {
    let mut transfers = Vec::with_capacity(hosts.len());
    for host in hosts {
        transfers.push(
            profile
                .transfer(name, &host.name, &host.addr, plan_only)
                .map_err(|e| e.to_string())?,
        );
    }

    if plan_only && cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "sync",
                "plan": true,
                "profile": name,
                "direction": profile.direction.to_string(),
                "transfers": transfers.iter().map(|t| serde_json::json!({
                    "host": t.host,
                    "argv": t.argv,
                    "destination": t.destination,
                })).collect::<Vec<_>>(),
            })
        );
        return Ok(ExitCode::Success);
    }
    if plan_only {
        println!(
            "sync {name} ({}) on {} host(s)",
            profile.direction,
            hosts.len()
        );
        for transfer in &transfers {
            println!("  {}: {}", transfer.host, transfer.argv.join(" "));
        }
        println!("  --plan passes --dry-run to rsync, so nothing above moved any bytes");
    }

    // A dry run still executes: `rsync --dry-run` is what produces the list of
    // what *would* change, and printing the argv without running it would only
    // repeat the profile back at the user.
    let mut outcomes = Vec::with_capacity(transfers.len());
    for transfer in &transfers {
        outcomes.push(
            spacedeck::sync::execute(transfer, &profile.verify)
                .await
                .map_err(|e| e.to_string())?,
        );
    }

    let failed = outcomes.iter().filter(|o| !o.ok()).count();
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": failed == 0,
                "command": "sync",
                "profile": name,
                "results": outcomes.iter().map(|o| serde_json::json!({
                    "host": o.host,
                    "exit": o.exit,
                    "files": o.files_transferred(),
                    "verify_exit": o.verify_exit,
                    "stderr": o.stderr.trim(),
                })).collect::<Vec<_>>(),
                "summary": {
                    "total": outcomes.len(),
                    "ok": outcomes.len() - failed,
                    "failed": failed,
                },
            })
        );
    } else {
        for outcome in &outcomes {
            if outcome.ok() {
                let files = outcome
                    .files_transferred()
                    .map_or_else(|| "?".to_owned(), |n| n.to_string());
                println!("{}: {files} file(s)", outcome.host);
            } else {
                println!(
                    "{}: rsync exited {} {}",
                    outcome.host,
                    outcome.exit,
                    outcome.stderr.trim()
                );
            }
        }
    }

    Ok(if failed == 0 {
        ExitCode::Success
    } else if failed == outcomes.len() {
        ExitCode::TotalFailure
    } else {
        ExitCode::PartialFailure
    })
}

/// Arguments for `resume`.
#[derive(Debug, Args)]
pub struct ResumeArgs {
    /// The manifest's name, as its `[manifest] name` gives it.
    #[arg(value_name = "MANIFEST-ID")]
    pub manifest_id: String,

    /// Host-set expression to search and place on. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    pub on: String,

    /// Show what would be re-queued, and exit.
    #[arg(long)]
    pub plan: bool,

    /// Place onto hosts probed `degraded`.
    #[arg(long)]
    pub allow_degraded: bool,

    /// Most jobs from this manifest running at once.
    #[arg(long, value_name = "N")]
    pub max_parallel: Option<usize>,
}

/// `spacedeck resume`.
///
/// Re-adopts a half-drained manifest. The manifest's own text and every job it
/// produced live on targets, so this works from a machine that has never
/// seen the file — which is the point: a laptop starts a sweep, the laptop
/// closes, and the always-on host picks it up.
///
/// # Errors
///
/// When the manifest cannot be found anywhere on the host set.
pub async fn resume(
    cli: &crate::Cli,
    args: &ResumeArgs,
    hosts: &[Host],
    limits: &spacedeck::inventory::Limits,
) -> Result<ExitCode, String> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    let Some((found_on, text)) = client
        .find_manifest(hosts, &args.manifest_id)
        .await
        .map_err(|e| e.to_string())?
    else {
        return Err(format!(
            "no stored manifest {:?} on any host matching {}; submit it once with \
             `spacedeck submit` and it will be resumable afterwards",
            args.manifest_id, args.on
        ));
    };
    let manifest = Manifest::from_toml(&text)
        .map_err(|e| format!("the manifest stored on {found_on} no longer parses: {e}"))?;
    let planned = manifest
        .expand(limits.max_jobs_per_manifest)
        .map_err(|e| e.to_string())?;

    let existing = client
        .jobs_of_manifest(hosts, &args.manifest_id)
        .await
        .map_err(|e| e.to_string())?;

    // A matrix point is identified by its axis values: the cartesian product
    // makes each combination unique, so two jobs with the same axes are the
    // same point. Anything already launched — running, finished, or lost — is
    // not re-queued; a `lost` job is a decision for `submit` to make again, not
    // something resume should silently duplicate.
    let done: std::collections::HashSet<String> = existing
        .iter()
        .map(|(_, meta, _)| axes_key(&meta.axes))
        .collect();
    let remaining: Vec<spacedeck::PlannedJob> = planned
        .iter()
        .filter(|job| !done.contains(&axes_key(&job.axes)))
        .cloned()
        .collect();

    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "resume",
                "manifest": args.manifest_id,
                "found_on": found_on,
                "total": planned.len(),
                "already_placed": existing.len(),
                "remaining": remaining.len(),
                "plan": args.plan,
            })
        );
    } else {
        println!(
            "manifest {} (read from {found_on}): {} job(s), {} already placed, {} to go",
            args.manifest_id,
            planned.len(),
            existing.len(),
            remaining.len()
        );
        for (host, meta, status) in &existing {
            println!(
                "  have  {}  {host:<12}  {status}  {}",
                meta.job_id,
                meta.tag.as_deref().unwrap_or("-")
            );
        }
    }

    if args.plan || remaining.is_empty() {
        if remaining.is_empty() && !cli.json {
            println!("nothing left to place");
        }
        return Ok(ExitCode::Success);
    }

    let max_parallel = args
        .max_parallel
        .or(manifest.manifest.max_parallel)
        .unwrap_or(limits.max_running_per_manifest)
        .min(limits.max_running_per_manifest);
    let options = DrainOptions {
        max_parallel,
        allow_degraded: args.allow_degraded,
        log_cap_bytes: manifest
            .manifest
            .log_cap_bytes
            .unwrap_or(spacedeck::launch::DEFAULT_LOG_CAP_BYTES),
        poll_interval: schedule::ACTIVE_POLL_INTERVAL,
        max_placements: None,
        wait_for_completion: true,
    };
    let observer = Printer { json: cli.json };
    let report = schedule::drain(&client, hosts, &manifest, &remaining, &options, &observer)
        .await
        .map_err(|e| e.to_string())?;
    summarise(cli.json, &report, remaining.len());

    Ok(if report.failed() > 0 || !report.unplaced.is_empty() {
        ExitCode::PartialFailure
    } else {
        ExitCode::Success
    })
}

/// A stable key for one matrix point.
fn axes_key(axes: &std::collections::BTreeMap<String, String>) -> String {
    axes.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("\u{1f}")
}

/// Prints the rank-to-host map and the peer addresses before anything launches.
///
/// The peer map is printed *before* launch on purpose. A wrong peer address
/// does not fail — the gang starts and hangs at rendezvous, and the design guarantees
/// spacedeck cannot see why — so this is the last moment anyone can notice.
fn show_admission(
    cli: &crate::Cli,
    manifest: &Manifest,
    plan: &spacedeck::gang::GangPlan,
    admission: &spacedeck::gang::Admission,
) {
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "submit",
                "kind": "gang",
                "gang": manifest.manifest.name,
                "world_size": admission.world_size,
                "asked_for": plan.workers,
                "coord": format!("{}:{}", admission.coord_addr, admission.coord_port),
                "peers": admission.peers,
                "assignments": admission.assignments.iter().map(|a| serde_json::json!({
                    "rank": a.rank,
                    "host": a.host,
                    "local_rank": a.local_rank,
                    "slots": a.slots,
                })).collect::<Vec<_>>(),
            })
        );
        return;
    }
    println!(
        "gang {} — {} rank(s) admitted of {} asked for",
        manifest.manifest.name, admission.world_size, plan.workers
    );
    for assignment in &admission.assignments {
        println!(
            "  rank {:>2} -> {:<12} local_rank={} slots={}",
            assignment.rank, assignment.host, assignment.local_rank, assignment.slots
        );
    }
    println!("  coord {}:{}", admission.coord_addr, admission.coord_port);
    println!("  peers {}", admission.peers.join(", "));
}

/// `spacedeck submit` for a gang manifest.
///
/// Admission is all-or-nothing, so this is a different shape from the matrix
/// path: place every rank or place none, then launch what was admitted with its
/// rendezvous environment.
async fn submit_gang(
    cli: &crate::Cli,
    args: &SubmitArgs,
    manifest: &Manifest,
    args_manifest_text: &str,
    hosts: &[Host],
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<ExitCode, String> {
    use spacedeck::gang::{GangPlan, OnWorkerExit};

    let plan = GangPlan::from_manifest(manifest).map_err(|e| e.to_string())?;
    manifest
        .validate()
        .map_err(|e| format!("{}: {e}", args.manifest.display()))?;

    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    // Capacity comes from the hosts, exactly as it does for a matrix.
    let mut candidates = Vec::with_capacity(hosts.len());
    for host in hosts {
        // An unreachable host contributes no capacity rather than failing
        // the admission: it is simply not a candidate this round.
        let free = client.occupancy(host).await.map_or(0, |o| o.free());
        candidates.push((host.clone(), free));
    }

    // Host-set resolution stays in the CLI; the planner only ever asks whether
    // a given host satisfies a given expression.
    let satisfies = |expression: &str, host: &Host| {
        hosts_for(expression).is_ok_and(|matched| matched.iter().any(|h| h.name == host.name))
    };
    let admission = plan
        .admit(&candidates, &satisfies)
        .map_err(|e| e.to_string())?;

    show_admission(cli, manifest, &plan, &admission);
    if args.plan {
        return Ok(ExitCode::Success);
    }

    // Store the manifest before launching, not after: `watch` needs it to
    // supervise, and a gang launched with a `kill` policy that nothing can
    // supervise is the failure this whole path exists to avoid.
    if let Some(home) = spacedeck::token::home(&manifest.manifest.name, hosts) {
        if client
            .store_manifest(home, &manifest.manifest.name, args_manifest_text)
            .await
            .is_err()
            && !cli.json
        {
            eprintln!(
                "spacedeck: could not store the manifest on {}; `watch` will not find this gang",
                home.name
            );
        }
    }

    let launched = client
        .launch_gang(
            hosts,
            &plan,
            &admission,
            &manifest.manifest.name,
            manifest
                .manifest
                .log_cap_bytes
                .unwrap_or(spacedeck::launch::DEFAULT_LOG_CAP_BYTES),
            args.allow_degraded,
        )
        .await
        .map_err(|e| e.to_string())?;

    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "submit",
                "kind": "gang",
                "gang": manifest.manifest.name,
                "launched": launched.iter().map(|(rank, host, id)| serde_json::json!({
                    "rank": rank, "host": host, "job_id": id,
                })).collect::<Vec<_>>(),
                "supervised": args.drain,
                "note": if plan.on_worker_exit == OnWorkerExit::Kill && !args.drain {
                    "on_worker_exit = \"kill\" needs a live client; run `spacedeck watch` \
                     or this gang is unsupervised"
                } else {
                    ""
                },
            })
        );
    } else {
        for (rank, host, id) in &launched {
            println!("placed  rank {rank}  {host}  {id}");
        }
        if plan.on_worker_exit == OnWorkerExit::Kill && !args.drain {
            // Stated rather than implied: with nobody polling, there is nobody
            // to notice a worker dying at 2 a.m. and nobody to act.
            println!(
                "warning: on_worker_exit = \"kill\" needs a live client to enforce it. \
                 This gang is unsupervised until someone runs `spacedeck watch {}`.",
                manifest.manifest.name
            );
        }
    }
    Ok(ExitCode::Success)
}

/// Arguments for `watch`.
#[derive(Debug, Args)]
pub struct WatchArgs {
    /// The gang's name, as its `[manifest] name` gives it.
    #[arg(value_name = "GANG-ID")]
    pub gang_id: String,

    /// Host-set expression to search. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    pub on: String,

    /// Seconds between polls.
    #[arg(long, value_name = "SECS", default_value_t = 2)]
    pub interval: u64,
}

/// Prints what happened to the workers that ended, and what the policy will do.
fn report_deaths(
    cli: &crate::Cli,
    gang_id: &str,
    dead: &[&(String, spacedeck::JobMeta, spacedeck::job::JobStatus)],
    policy: spacedeck::gang::OnWorkerExit,
) {
    use spacedeck::gang::OnWorkerExit;

    for (host, meta, status) in dead {
        let event = match policy {
            OnWorkerExit::Kill => "worker_exited (killing the gang)",
            OnWorkerExit::Notify => "worker_exited (survivors left running)",
            OnWorkerExit::Ignore => "worker_exited (ignored)",
        };
        if cli.json {
            println!(
                "{}",
                serde_json::json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "type": "worker_exited",
                    "gang_id": gang_id,
                    "job_id": meta.job_id,
                    "host": host,
                    "rank": meta.axes.get("rank"),
                    "status": status.to_string(),
                    "policy": format!("{policy:?}"),
                })
            );
        } else {
            println!(
                "{event}: rank {} on {host} is {status}",
                meta.axes.get("rank").map_or("?", String::as_str)
            );
        }
    }
}

/// `spacedeck watch` — attaches supervision to a running gang.
///
/// Supervision is client-attached, and that is a limitation rather than an
/// implementation detail. The design forbids a health RPC into the application and
/// The design forbids a daemon on the target, so with nobody polling there is nobody
/// to notice a worker dying at 2 a.m. and nobody to act on it. `on_worker_exit`
/// means "while someone is watching", and this is the someone.
///
/// # Errors
///
/// When the gang cannot be found on any host in the set.
pub async fn watch(cli: &crate::Cli, args: &WatchArgs, hosts: &[Host]) -> Result<ExitCode, String> {
    use spacedeck::gang::{GangPlan, OnWorkerExit};

    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    let Some((found_on, text)) = client
        .find_manifest(hosts, &args.gang_id)
        .await
        .map_err(|e| e.to_string())?
    else {
        return Err(format!(
            "no stored manifest {:?} on any host matching {}",
            args.gang_id, args.on
        ));
    };
    let manifest = Manifest::from_toml(&text).map_err(|e| e.to_string())?;
    let plan = GangPlan::from_manifest(&manifest).map_err(|e| e.to_string())?;

    if !cli.json {
        println!(
            "watching gang {} (read from {found_on}); policy on_worker_exit = {:?}",
            args.gang_id, plan.on_worker_exit
        );
    }

    let interval = std::time::Duration::from_secs(args.interval.max(1));
    loop {
        let members = client
            .jobs_of_manifest(hosts, &args.gang_id)
            .await
            .map_err(|e| e.to_string())?;
        if members.is_empty() {
            return Err(format!(
                "gang {} has no jobs on that host set",
                args.gang_id
            ));
        }

        let dead: Vec<_> = members
            .iter()
            .filter(|(_, _, status)| status.is_terminal())
            .collect();
        let alive = members.len() - dead.len();

        if dead.is_empty() {
            tokio::time::sleep(interval).await;
            continue;
        }

        report_deaths(cli, &args.gang_id, &dead, plan.on_worker_exit);

        match plan.on_worker_exit {
            OnWorkerExit::Kill => {
                // A gang whose members are all finished is a gang that
                // succeeded, not one to kill. The policy is about a worker
                // dying *while others still run*.
                if alive == 0 {
                    if !cli.json {
                        println!("gang {} is complete", args.gang_id);
                    }
                    return Ok(ExitCode::Success);
                }
                for (host_name, meta, status) in &members {
                    if status.is_terminal() {
                        continue;
                    }
                    if let Some(host) = hosts.iter().find(|h| &h.name == host_name) {
                        let _ = client
                            .cancel(
                                host,
                                &meta.job_id,
                                spacedeck::launch::DEFAULT_KILL_GRACE_SECS,
                            )
                            .await;
                    }
                }
                if !cli.json {
                    println!("gang {} failed: {} survivor(s) killed", args.gang_id, alive);
                }
                return Ok(ExitCode::PartialFailure);
            }
            OnWorkerExit::Notify | OnWorkerExit::Ignore => {
                if alive == 0 {
                    return Ok(if members.iter().all(|(_, _, s)| s.is_success()) {
                        ExitCode::Success
                    } else {
                        ExitCode::PartialFailure
                    });
                }
                tokio::time::sleep(interval).await;
            }
        }
    }
}
