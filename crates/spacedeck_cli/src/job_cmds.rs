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
use spacedeck::job::{JobId, JobStatus, JOB_ID_PREFIX};
use spacedeck::jobs::{CancelOutcome, JobClient};
use spacedeck::manifest::{Command as ManifestCommand, Manifest};
use spacedeck::schedule::{self, DrainObserver, JobOutcome};
use spacedeck::Host;

/// Arguments for `submit`.
// Flags are bools by nature; grouping them would only move the fields down a
// level.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Args)]
pub struct SubmitArgs {
    /// Path to the manifest, or `-` to read it from standard input.
    ///
    /// An agent composing a manifest had to write a file first; `-` is the
    /// shape every other tool uses for the same thing.
    #[arg(value_name = "MANIFEST")]
    pub manifest: std::path::PathBuf,

    /// Narrow or replace one matrix axis: `--set seed=3`, `--set algo=ppo,sac`.
    ///
    /// "5 seeds × 3 algorithms", then "seed 3 again", without editing the
    /// file. Axes only: `--on` already moves placement, and everything else a
    /// manifest says is the manifest's. An axis the manifest does not have is
    /// refused by name — an override that silently added one would run the
    /// sweep you were narrowing away from.
    #[arg(long = "set", value_name = "AXIS=VALUES")]
    pub set: Vec<String>,

    /// Run the queue to completion instead of placing what fits and returning.
    ///
    /// The drain runs in *this* process: jobs already launched survive
    /// its death, but the queue pauses. Run it inside a session on an always-on
    /// host, and use `resume` to pick it back up.
    #[arg(long)]
    pub drain: bool,

    /// Print the placement plan and exit without launching anything.
    ///
    /// A matrix manifest contacts no host: placement is recomputed at drain
    /// time anyway, so the plan is what the inventory says. A **gang** does
    /// contact them, because admission is all-or-nothing up front and the
    /// answer depends on how many slots are actually free — a plan drawn from
    /// declared capacity would promise an admission that then fails.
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

    /// The record this submit replays, set by `history --replay` and by
    /// nothing on the command line.
    #[arg(skip)]
    pub replay_of: Option<String>,
}

/// Reads a manifest from a path, or from standard input for `-`.
///
/// # Errors
///
/// The message a caller prints, naming the path or the stream.
fn read_manifest(path: &std::path::Path) -> Result<String, String> {
    if path == std::path::Path::new("-") {
        use std::io::Read as _;
        let mut text = String::new();
        std::io::stdin()
            .read_to_string(&mut text)
            .map_err(|e| format!("could not read the manifest from standard input: {e}"))?;
        return Ok(text);
    }
    std::fs::read_to_string(path).map_err(|e| format!("could not read {}: {e}", path.display()))
}

/// Parses `--set axis=v1,v2` into the overrides core applies.
///
/// Values are typed the way TOML would have typed them — `3` is an integer and
/// `ppo` is a string — so that a narrowed run plans the same points the file
/// would have planned with those values written in it.
///
/// # Errors
///
/// A message naming the argument, for anything without an `=` or with an empty
/// axis name.
fn parse_axis_overrides(
    sets: &[String],
) -> Result<Vec<(String, Vec<spacedeck::manifest::AxisValue>)>, String> {
    use spacedeck::manifest::AxisValue;

    let mut overrides = Vec::with_capacity(sets.len());
    for raw in sets {
        let Some((axis, values)) = raw.split_once('=') else {
            return Err(format!(
                "--set {raw:?} is not `axis=value`; several values are a comma-separated list"
            ));
        };
        let axis = axis.trim();
        if axis.is_empty() {
            return Err(format!("--set {raw:?} names no axis"));
        }
        let parsed: Vec<AxisValue> = values
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                if let Ok(number) = value.parse::<i64>() {
                    return AxisValue::Int(number);
                }
                if let Ok(number) = value.parse::<f64>() {
                    return AxisValue::Float(number);
                }
                match value {
                    "true" => AxisValue::Bool(true),
                    "false" => AxisValue::Bool(false),
                    other => AxisValue::Str(other.to_owned()),
                }
            })
            .collect();
        if parsed.is_empty() {
            return Err(format!(
                "--set {raw:?} has no values; an axis with no points plans no jobs"
            ));
        }
        overrides.push((axis.to_owned(), parsed));
    }
    Ok(overrides)
}

/// Arguments for `jobs`.
#[derive(Debug, Args)]
pub struct JobsArgs {
    /// Host-set expression. Defaults to `@all`.
    #[arg(long = "on", value_name = "SET", default_value = "@all")]
    pub on_flag: String,

    /// The host set as the first word instead of `--on`: `spacedeck jobs @work`.
    #[arg(value_name = "SET", conflicts_with = "on_flag")]
    pub set: Option<String>,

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

    /// Keep listing until interrupted.
    ///
    /// `status` has had this since the sampler landed; `jobs` did not, so
    /// following a drain from a second terminal meant a `watch` loop around the
    /// verb — which re-resolves the inventory and reopens a connection every
    /// tick. Same flag, same interval, same NDJSON-per-tick shape under
    /// `--json`.
    #[arg(long)]
    pub watch: bool,

    /// How long to wait between ticks of `--watch`.
    #[arg(long, value_name = "DURATION", default_value = "5s")]
    pub interval: String,
}

impl JobsArgs {
    /// The host set, however the line spelled it.
    pub fn on(&self) -> &str {
        self.set.as_deref().unwrap_or(&self.on_flag)
    }
}

/// Arguments for the verbs that name one job.
#[derive(Debug, Args)]
pub struct JobArgs {
    /// The job id, or enough of its start to name one job.
    ///
    /// A prefix is matched against the jobs the fleet holds, so `sd-01M1EG`
    /// works where the whole twenty-nine characters were the only accepted
    /// spelling. The `sd-` is optional and case does not matter. A prefix
    /// costs a walk of every retained job on every host in the set; a whole id
    /// costs nothing.
    #[arg(value_name = "ID")]
    pub id: String,

    /// Host-set expression to search. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    pub on: String,
}

/// Arguments for `logs` and `tail`.
#[derive(Debug, Args)]
pub struct LogArgs {
    /// The job id, or enough of its start to name one job.
    ///
    /// A prefix is matched against the jobs the fleet holds, so `sd-01M1EG`
    /// works where the whole twenty-nine characters were the only accepted
    /// spelling. The `sd-` is optional and case does not matter. A prefix
    /// costs a walk of every retained job on every host in the set; a whole id
    /// costs nothing.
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
///
/// One selector, and exactly one. A sweep is fifty jobs and a gang is however
/// many ranks were admitted, so `cancel <id>` alone meant stopping either of
/// them one invocation at a time — which is both tedious and, for a gang,
/// wrong: the ranks are co-scheduled and a deliberate teardown should name the
/// whole thing.
#[derive(Debug, Args)]
#[command(group(clap::ArgGroup::new("selector").required(true).args(
    ["id", "manifest", "gang", "all_mine"]
)))]
pub struct CancelArgs {
    /// The job id, or enough of its start to name one job.
    ///
    /// A prefix is matched against the jobs the fleet holds, so `sd-01M1EG`
    /// works where the whole twenty-nine characters were the only accepted
    /// spelling. The `sd-` is optional and case does not matter. A prefix
    /// costs a walk of every retained job on every host in the set; a whole id
    /// costs nothing.
    #[arg(value_name = "ID")]
    pub id: Option<String>,

    /// Every job of one manifest.
    #[arg(long, value_name = "MANIFEST_ID")]
    pub manifest: Option<String>,

    /// Every rank of one gang.
    #[arg(long, value_name = "GANG_ID")]
    pub gang: Option<String>,

    /// Every job of yours that is still running.
    ///
    /// "Yours" is not a filter but a fact about where the state lives: the job
    /// tree is under your own `$HOME` on each host, so another operator's jobs
    /// are not reachable from here at all. `jobs --all-users` is what sees
    /// theirs, and it cannot stop them either.
    ///
    /// That reasoning holds for the default location and only for it. A
    /// configured `state_root` — the escape hatch, whose stated use is
    /// pointing the tree at local scratch on an NFS-home fleet — is one path
    /// two accounts can share, and then "everything under it is mine" stops
    /// being true. This warns when it is about to sweep such a host rather
    /// than repeating the claim.
    #[arg(long)]
    pub all_mine: bool,

    /// Host-set expression to search. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    pub on: String,

    /// Seconds to wait after `SIGTERM` before escalating to `SIGKILL`.
    #[arg(long, value_name = "SECS", default_value_t = spacedeck::launch::DEFAULT_KILL_GRACE_SECS)]
    pub grace: u32,

    /// List what would be stopped, and stop nothing.
    #[arg(long)]
    pub plan: bool,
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

/// The Crockford body of an id, as a prefix an operator might have typed.
///
/// Accepts the id with or without its `sd-`, and in either case, because the
/// text being matched came off a screen and a person retyping twenty-six
/// characters of base32 will not shift-hold through all of them. Returns
/// `None` when the text could not be the start of any id, which is the case
/// that deserves the strict parser's error rather than a fruitless fleet scan.
fn as_id_prefix(raw: &str) -> Option<String> {
    let body = raw
        .strip_prefix(JOB_ID_PREFIX)
        .unwrap_or(raw)
        .to_uppercase();
    let plausible = !body.is_empty()
        && body.len() < 26
        && body
            .bytes()
            .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase());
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
/// and never by a caller who gave a whole id.
///
/// An ambiguous prefix is refused with every candidate named. Picking the
/// newest would be defensible right up to the first time it cancels the wrong
/// job.
async fn resolve_job_id(
    cli: &crate::Cli,
    client: &JobClient<'_>,
    hosts: &[Host],
    raw: &str,
    scope_expression: &str,
) -> Result<JobId, String> {
    if let Ok(id) = JobId::parse(raw) {
        return Ok(id);
    }
    let Some(prefix) = as_id_prefix(raw) else {
        // Text that could not begin any id gets the strict parser's sentence,
        // because it is the same mistake: `../etc` is not a short job id, it
        // is not a job id at all, and a fleet scan for it would find nothing
        // slowly.
        return Err(parse_id(raw)
            .err()
            .map_or_else(|| format!("{raw:?} is not a job id"), |e| e.clone()));
    };

    let reports = for_each_host(hosts, DEFAULT_PROBE_CONCURRENCY, move |host| async move {
        client
            .poll_scoped(host, &[], spacedeck::launch::PollScope::All)
            .await
    })
    .await;

    let mut matches: Vec<(String, JobId, JobStatus)> = Vec::new();
    let mut unreachable = 0usize;
    for (host, report) in hosts.iter().zip(reports) {
        let Ok(report) = report else {
            unreachable += 1;
            continue;
        };
        for observation in &report.jobs {
            let body = observation
                .id
                .as_str()
                .strip_prefix(JOB_ID_PREFIX)
                .unwrap_or_default();
            if body.starts_with(&prefix) {
                matches.push((
                    host.name.clone(),
                    observation.id.clone(),
                    observation.reconcile(&report.boot_id),
                ));
            }
        }
    }

    // Sorted so an ambiguous prefix lists its candidates oldest first, which
    // is the order the ids themselves are in and the order `jobs` prints.
    matches.sort_by(|a, b| a.1.cmp(&b.1));

    match matches.len() {
        0 => {
            // The unreachable count belongs in this sentence: "no such job"
            // and "the host holding it did not answer" are different facts and
            // only one of them means the operator mistyped something.
            let gap = if unreachable > 0 {
                format!(
                    "; {unreachable} of {} host(s) did not answer, so this is not the whole fleet",
                    hosts.len()
                )
            } else {
                String::new()
            };
            Err(format!(
                "no job on {scope_expression} has an id starting {JOB_ID_PREFIX}{prefix}{gap}"
            ))
        }
        1 => {
            let (host, id, _) = matches.remove(0);
            // On stderr, and only for a person: a machine reader gets the
            // whole id in the result and has no use for this, while a person
            // is about to see an id they did not type and should be told it
            // is the one they asked for.
            if !cli.json {
                eprintln!("{JOB_ID_PREFIX}{prefix} is {id} on {host}");
            }
            Ok(id)
        }
        _ => Err(ambiguous(&prefix, &matches)),
    }
}

/// What to say when a prefix names more than one job.
///
/// Capped, because the prefix that goes wrong is the short one, and the short
/// one over a fifty-point sweep matches fifty jobs — a screen of them buries
/// the sentence saying what to do about it. The first few are enough to see
/// which character would tell them apart.
fn ambiguous(prefix: &str, matches: &[(String, JobId, JobStatus)]) -> String {
    use std::fmt::Write as _;

    /// How many candidates are worth showing before the count says the rest.
    const SHOWN: usize = 8;

    let width = matches
        .iter()
        .take(SHOWN)
        .map(|(host, _, _)| host.len())
        .max()
        .unwrap_or(0);
    let mut message = format!("{JOB_ID_PREFIX}{prefix} names {} jobs:", matches.len());
    for (host, id, status) in matches.iter().take(SHOWN) {
        let _ = write!(message, "\n  {id}  {host:<width$}  {status}");
    }
    if let Some(rest) = matches.len().checked_sub(SHOWN).filter(|n| *n > 0) {
        let _ = write!(message, "\n  ...and {rest} more");
    }
    message.push_str("\ngive enough of an id to tell them apart");
    message
}

/// Reports a drain that could not continue, with the exit code its stage
/// deserves.
///
/// CLI reference's exit table and `docs/automation.md` both give 2 the meaning "nothing
/// was executed", which is what an agent reads before deciding whether a retry
/// is free. A transport failure that arrives after three jobs are on hosts has
/// executed something, so it exits 3 — and the message still goes out on the
/// channel the verb was speaking on.
fn drain_failure(cli: &crate::Cli, command: &str, observer: &Printer, message: &str) -> ExitCode {
    let code = observer.failure_code();
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "summary",
                "ok": false,
                "command": command,
                "error": message,
                "placed_before_failure": observer.anything_placed(),
            })
        );
    } else {
        eprintln!("spacedeck: {message}");
        if observer.anything_placed() {
            eprintln!(
                "  jobs were already placed before this failure; \
                 `spacedeck jobs` says what is on the fleet"
            );
        }
    }
    code
}

/// Prints a drain's progress as it happens.
struct Printer {
    json: bool,
    /// How many jobs this drain has placed on a host.
    ///
    /// The exit code depends on it. The CLI spec's table gives 2 to "nothing was
    /// executed", which is the promise `docs/automation.md` makes to callers
    /// deciding whether a retry is safe; a drain that dies after placing three
    /// jobs has executed something, so its failure is 3 and never 2.
    placed: std::sync::atomic::AtomicUsize,
}

impl Printer {
    /// Whether anything reached a host during this drain.
    fn anything_placed(&self) -> bool {
        self.placed.load(std::sync::atomic::Ordering::Relaxed) > 0
    }

    /// The exit code for a drain that failed outright.
    ///
    /// Never [`ExitCode::Usage`]: a failure the caller could have avoided by
    /// spelling the command differently is what 2 means, and by this point the
    /// command was accepted and acted on.
    fn failure_code(&self) -> ExitCode {
        if self.anything_placed() {
            ExitCode::TotalFailure
        } else {
            ExitCode::Usage
        }
    }
}

impl DrainObserver for Printer {
    fn placed(&self, outcome: &JobOutcome) {
        self.placed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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

/// The observer a drain gets: the printer, wrapped by the core recorder that
/// writes the ledger line and fires `job_done`.
fn recorder<'a>(
    printer: &'a Printer,
    manifest: &str,
    config: &spacedeck::Config,
    warn: &'a (dyn Fn(&str) + Send + Sync),
) -> spacedeck::schedule::Recorder<'a> {
    spacedeck::schedule::Recorder::for_manifest(manifest)
        .with_job_done(config.hooks.job_done.clone())
        .with_inner(printer)
        .reporting_to(warn)
}

/// Where the recorder's ledger and hook failures go.
fn warn_to_stderr(message: &str) {
    eprintln!("spacedeck: {message}");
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
    config: &spacedeck::Config,
) -> Result<(ExitCode, Placement), String> {
    let text = read_manifest(&args.manifest)?;
    let axes = parse_axis_overrides(&args.set)?;

    // A gang is a different verb wearing the same file: it does not expand,
    // does not drain, and does not go through the queue at all.
    let manifest =
        Manifest::from_toml(&text).map_err(|e| format!("{}: {e}", args.manifest.display()))?;
    if manifest.manifest.kind == spacedeck::manifest::ManifestKind::Gang {
        return submit_the_gang(cli, args, &manifest, &text, hosts_for, config).await;
    }

    // Read, override, expand, resolve — all of it in core, including the
    // rule that an `--on` override lands on the manifest before expansion.
    let prepared = spacedeck::schedule::prepare_submit_with(
        &text,
        args.on.as_deref(),
        &axes,
        args.max_parallel,
        &config.limits,
        hosts_for,
    )
    .map_err(|e| prepare_message(&args.manifest, &e))?;

    let placement = Placement::of(&prepared.expression, &prepared.hosts);
    if args.plan {
        plan(
            cli.json,
            &prepared.manifest,
            &prepared.planned,
            &prepared.hosts,
            &prepared.expression,
            config,
        );
        return Ok((ExitCode::Success, placement));
    }

    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let printer = Printer {
        json: cli.json,
        placed: std::sync::atomic::AtomicUsize::new(0),
    };
    let observer = recorder(
        &printer,
        &prepared.manifest.manifest.name,
        config,
        &warn_to_stderr,
    );
    let options = submit_options(config, args.token.clone(), args.allow_degraded, args.drain);

    let claimed = spacedeck::schedule::claim_store_and_prune(&client, &prepared, &options)
        .await
        .map_err(|e| e.to_string())?;
    if let Some(owner) = claimed.already_done {
        report_idempotent(cli, args.token.as_deref().unwrap_or_default(), &owner);
        return Ok((ExitCode::Success, placement));
    }
    if claimed.stored_on.is_none() && !cli.json {
        eprintln!(
            "spacedeck: could not store the manifest on any host; `resume` will need the file"
        );
    }
    for failure in &claimed.prune_failed {
        // stderr, so a `--json` consumer's stdout keeps exactly the shape its
        // schema promises.
        eprintln!(
            "warning: could not prune finished job directories on {}: {}",
            failure.host, failure.error
        );
    }

    // Fatal if it fails, unlike `sync_after`: the whole point of
    // `sync_before = ["push-code"]` is that the jobs run against what was just
    // pushed, so a manifest whose push failed must not be placed.
    run_sync_hooks(
        cli,
        config,
        hosts_for,
        &prepared.manifest.manifest.sync_before,
        "sync_before",
        true,
    )
    .await?;

    let drained = drain_until_interrupted(spacedeck::schedule::drain_prepared(
        &client, &prepared, &options, &observer,
    ))
    .await;
    let report = match drained {
        Some(Ok(report)) => report,
        Some(Err(error)) => {
            return Ok((
                drain_failure(cli, "submit", &printer, &error.to_string()),
                placement,
            ))
        }
        None => {
            return Ok((
                interrupted(cli, "submit", &printer, &prepared.manifest.manifest.name),
                placement,
            ))
        }
    };
    summarise(
        cli.json,
        "submit",
        &report,
        prepared.planned.len(),
        &prune_failed_names(&claimed.prune_failed),
    );

    after_the_drain(cli, config, hosts_for, &prepared, args.drain).await;
    Ok((drain_exit_code(&report), placement))
}

/// The `sync_after` half of a submit, which only a `--drain` can reach.
async fn after_the_drain(
    cli: &crate::Cli,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
    prepared: &spacedeck::schedule::Prepared,
    drained: bool,
) {
    let hooks = &prepared.manifest.manifest.sync_after;
    if drained {
        // After the last job reaches a terminal state, which is exactly where a
        // `--drain` returns. Reported, not fatal, and specifically never a
        // usage error: by this point the jobs have run, and 2 is reserved for
        // "nothing was executed". A `sync_after` that could not fetch
        // results leaves the drain's own outcome as the exit code.
        if let Err(error) = run_sync_hooks(cli, config, hosts_for, hooks, "sync_after", false).await
        {
            eprintln!("spacedeck: sync_after: {error}");
        }
    } else if !hooks.is_empty() && !cli.json {
        // Said rather than left to be noticed. `sync_after` fires when the last
        // job reaches a terminal state, and this path returns with the queue
        // live, so it cannot fire here — but a manifest that declares one was
        // written by somebody expecting their results to be fetched.
        println!(
            "  sync_after ({}) runs when the queue finishes: `submit --drain`, or `resume`",
            hooks.join(", ")
        );
    }
}

/// `submit` of a gang manifest, which shares only the file format.
async fn submit_the_gang(
    cli: &crate::Cli,
    args: &SubmitArgs,
    manifest: &Manifest,
    text: &str,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
    config: &spacedeck::Config,
) -> Result<(ExitCode, Placement), String> {
    let expression = args
        .on
        .clone()
        .unwrap_or_else(|| manifest.manifest.on.clone());
    let hosts = hosts_for(&expression)?;
    let placement = Placement::of(&expression, &hosts);
    let code = submit_gang(cli, args, manifest, text, &hosts, hosts_for, config).await?;
    Ok((code, placement))
}

/// Runs a drain until it finishes or Ctrl-C, whichever comes first.
///
/// A drain is the longest-running thing this program does — a manifest with
/// `--drain` holds the terminal until the last job ends — and Ctrl-C used to
/// take the default disposition: the process died mid-line, printed no closing
/// summary, and left the operator to work out from the fleet what had been
/// placed. The jobs themselves are detached and survive either way, so
/// what is interrupted is the *queue*, and `resume` picks it up.
///
/// `Ok(None)` means the operator interrupted it.
async fn drain_until_interrupted(
    drain: impl std::future::Future<
        Output = Result<spacedeck::schedule::DrainReport, spacedeck::jobs::JobClientError>,
    >,
) -> Option<Result<spacedeck::schedule::DrainReport, spacedeck::jobs::JobClientError>> {
    tokio::select! {
        report = drain => Some(report),
        _ = tokio::signal::ctrl_c() => None,
    }
}

/// What an interrupted drain says on the way out.
///
/// The count is what reached a host, because that is the number that decides
/// what `resume` has left to do — and, under the design, the exit code: something was
/// executed, so this is 4 and never 2.
fn interrupted(cli: &crate::Cli, verb: &str, printer: &Printer, manifest: &str) -> ExitCode {
    let placed = printer.placed.load(std::sync::atomic::Ordering::Relaxed);
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": false,
                "command": verb,
                "type": "summary",
                "interrupted": true,
                "placed": placed,
                "manifest": manifest,
            })
        );
    } else {
        println!(
            "interrupted: {placed} job(s) were placed and are still running; \
             `spacedeck resume {manifest}` picks the queue up"
        );
    }
    ExitCode::Cancelled
}

/// The deployment's half of a submit's options, which is the same for `submit`
/// and `resume`.
fn submit_options(
    config: &spacedeck::Config,
    token: Option<String>,
    allow_degraded: bool,
    drain_to_completion: bool,
) -> spacedeck::schedule::SubmitOptions {
    spacedeck::schedule::SubmitOptions {
        token,
        allow_degraded,
        drain_to_completion,
        retention_days: config.defaults.job_retention_days,
        concurrency: config.defaults.max_concurrent,
        env_passthrough: config.defaults.env_passthrough.clone(),
        max_tenants: Some(config.limits.max_tenants),
        sampler: Some(std::sync::Arc::new(
            spacedeck::telemetry::Sampler::new(config.defaults.sampler_ttl).with_ring(
                spacedeck::ring::Ring::discover(config.defaults.ring_samples),
            ),
        )),
    }
}

/// Names the file a manifest failure came from, where naming it helps.
///
/// A parse or expansion failure is about the file the operator just pointed at;
/// a host-set failure is about the inventory, and prefixing it with a path
/// would send the reader to the wrong place.
fn prepare_message(path: &std::path::Path, error: &spacedeck::schedule::PrepareError) -> String {
    use spacedeck::schedule::PrepareError;

    match error {
        PrepareError::Parse(message) | PrepareError::Expand(message) => {
            format!("{}: {message}", path.display())
        }
        PrepareError::Hosts(message) => message.clone(),
    }
}

/// The hosts a prune failed on, for the closing summary's `prune_failed` key.
fn prune_failed_names(failures: &[spacedeck::schedule::PruneFailure]) -> Vec<String> {
    failures.iter().map(|f| f.host.clone()).collect()
}

/// Says that an idempotency token had already been spent, and by whom.
fn report_idempotent(cli: &crate::Cli, token: &str, owner: &str) {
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
}

/// Prints the jobs a resume found already on the fleet.
///
/// Its own function only because `resume` reached the line limit; the listing
/// is what makes a resume readable — it says what it is *not* going to do.
fn print_already_placed(existing: &[(String, spacedeck::job::JobMeta, spacedeck::job::JobStatus)]) {
    for (host, meta, status) in existing {
        println!(
            "  have  {}  {host:<12}  {status}  {}",
            meta.job_id,
            meta.tag.as_deref().unwrap_or("-")
        );
    }
}

/// What a mutating verb resolved before it acted, for the audit trail.
///
/// `submit` and `sync` used to record `hosts: []`. The audit log therefore
/// could not answer "which machines did manifest X place work on" — for the
/// single most consequential action there is, the one that puts long-running
/// work on other people's machines — and analysing the log for real fleet
/// activity had to fall back to guessing from job state. `run` recorded its
/// host set from the start; these two now do the same.
#[derive(Debug, Clone, Default)]
pub struct Placement {
    /// The host-set expression that was actually used, override included.
    pub on: String,
    /// The inventory names it resolved to.
    pub hosts: Vec<String>,
}

impl Placement {
    fn of(on: &str, hosts: &[Host]) -> Self {
        Self {
            on: on.to_owned(),
            hosts: hosts.iter().map(|h| h.name.clone()).collect(),
        }
    }
}

/// Drops finished job directories older than the retention window.
///
/// The architecture says they are "garbage-collected on next contact", and a submit is the
/// most natural contact there is: it is the moment this client is about to add
/// to what the host is holding. Doing it here also means the cost is paid by
/// the operation that creates the growth, rather than by a poll that only
/// wanted to read.
///
/// Best effort throughout — a host that cannot be reached keeps its
/// directories until it can be, and a submit must not fail because a tidy-up
/// did — but never silent. Each job directory holds the mode-0600 `env` file
/// that carries the job's secrets, so the retention window is what bounds a
/// forwarded secret's life at rest; a prune that has been failing on one host
/// for a month means that bound does not exist there, and nothing said so.
///
/// Returns the hosts whose prune failed, so the caller can put them in its
/// envelope as well as on stderr.
async fn prune_old_jobs(
    client: &JobClient<'_>,
    hosts: &[Host],
    days: u32,
    concurrency: usize,
) -> Vec<String> {
    if days == 0 {
        return Vec::new();
    }
    let outcomes = for_each_host(hosts, concurrency, move |host| async move {
        client.prune(host, days).await
    })
    .await;
    let mut failed = Vec::new();
    for (host, outcome) in hosts.iter().zip(outcomes) {
        if let Err(error) = outcome {
            // stderr, so a `--json` consumer's stdout keeps exactly the shape
            // its schema promises.
            eprintln!(
                "warning: could not prune finished job directories on {}: {error}",
                host.name
            );
            failed.push(host.name.clone());
        }
    }
    failed
}

/// How many hosts a probe keeps in flight.
///
/// Re-exported from the core alongside the fan-out it bounds.
pub(crate) use spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY;

/// Runs `task` against every host, with a bound on how many are in flight.
///
/// Re-exported from the core so the CLI and the server share one fan-out. It
/// used to live here, which is why the server never got it.
pub(crate) use spacedeck::fanout::for_each_host;

/// The `--plan` envelope for a matrix manifest.
///
/// Split out from the prose form because the two say the same things in two
/// languages and neither is short.
fn plan_json(
    manifest: &Manifest,
    planned: &[spacedeck::PlannedJob],
    hosts: &[Host],
    expression: &str,
    shell_form: bool,
    unknown: &[&String],
) {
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
            "prefer": manifest.manifest.prefer.map(|p| p.to_string()),
            // The hooks move files before and after the jobs, so a plan
            // that omits them is not "exactly what would happen".
            "sync_before": manifest.manifest.sync_before,
            "sync_after": manifest.manifest.sync_after,
            "unknown_sync_profiles": unknown,
            "jobs": jobs,
        })
    );
}

fn plan(
    json: bool,
    manifest: &Manifest,
    planned: &[spacedeck::PlannedJob],
    hosts: &[Host],
    expression: &str,
    config: &spacedeck::Config,
) {
    let shell_form = manifest
        .job
        .command
        .as_ref()
        .is_some_and(ManifestCommand::is_shell);
    // A hook naming a profile this config does not define stops the submit when
    // it is reached, so a plan that lists it as though it would run promises
    // something that cannot happen. `--plan` is the one output whose whole
    // value is that it is exactly what would occur.
    let unknown: Vec<&String> = manifest
        .manifest
        .sync_before
        .iter()
        .chain(&manifest.manifest.sync_after)
        .filter(|name| spacedeck::sync::lookup(&config.sync, name).is_err())
        .collect();
    if json {
        plan_json(manifest, planned, hosts, expression, shell_form, &unknown);
        return;
    }

    println!(
        "manifest {} — {} job(s) on {} candidate host(s) matching {expression}",
        manifest.manifest.name,
        planned.len(),
        hosts.len()
    );
    // Before the jobs, because that is when it happens — and because a
    // `sync_before` that fails stops the submit, so it is the first thing that
    // can go wrong. `--plan` promises "exactly what would happen"; a plan that
    // omits a file transfer to every host does not keep that promise.
    if !manifest.manifest.sync_before.is_empty() {
        println!(
            "  first, sync: {} (and the submit stops if one fails)",
            manifest.manifest.sync_before.join(", ")
        );
    }
    if !manifest.manifest.sync_after.is_empty() {
        println!(
            "  afterwards, sync: {}",
            manifest.manifest.sync_after.join(", ")
        );
    }
    if !unknown.is_empty() {
        let names: Vec<&str> = unknown.iter().map(|n| n.as_str()).collect();
        println!(
            "  but this configuration defines no sync profile named {}, so the submit stops \
             when it reaches that hook",
            names.join(", ")
        );
    }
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
    match manifest.manifest.prefer {
        Some(spacedeck::Prefer::Coolest) => println!(
            "  prefer: coolest — among equally free hosts, the one whose hottest GPU is \
             coolest; least-loaded where no GPU reports a temperature"
        ),
        Some(prefer) => println!("  prefer: {prefer} — among equally free hosts only"),
        None => {}
    }
}

/// Closes a drain: the last line of the stream `submit` and `resume` emit.
///
/// `command` is a parameter because this used to say `"submit"` whatever had
/// called it, so a `resume` that placed jobs closed by announcing itself as a
/// different verb — and an agent dispatching on that field would have filed the
/// result under the wrong command.
///
/// It carries `type: "summary"` because the lines before it are placement
/// events, and the design says a stream is "one object per line, each with a `type`,
/// closed by a final `summary`". Without the field the closing line was the one
/// object in the stream that did not answer to the rule describing it.
/// Says what `resume` found before it decides whether to drain.
///
/// The counts are an accounting — "N jobs, M already placed, K to go" — so
/// `already_placed` is how many of *this manifest's points* are covered and not
/// how many job directories exist. It used to be the directories, and a
/// manifest submitted twice therefore read as "1 job(s), 2 already placed, 0 to
/// go". The raw count is still worth having, as `job_dirs`, and every directory
/// is still listed.
fn report_resume_state(
    cli: &crate::Cli,
    args: &ResumeArgs,
    found_on: &str,
    total: usize,
    existing: &[(String, spacedeck::job::JobMeta, spacedeck::job::JobStatus)],
    remaining: usize,
) {
    let covered = total - remaining;

    // This line is the head of a stream when a drain follows it and the whole
    // answer when one does not — `--plan`, or nothing left to place. It carries
    // a `type` in the first case for the same reason the closing summary does:
    // a reader splitting the stream by line needs every line to answer to the
    // same rule.
    let will_drain = !args.plan && remaining > 0;
    if cli.json {
        let mut body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "resume",
            "manifest": args.manifest_id,
            "found_on": found_on,
            "total": total,
            "already_placed": covered,
            "job_dirs": existing.len(),
            "remaining": remaining,
            "plan": args.plan,
        });
        if will_drain {
            if let Some(map) = body.as_object_mut() {
                map.insert("type".to_owned(), serde_json::json!("manifest"));
            }
        }
        println!("{body}");
        return;
    }

    println!(
        "manifest {} (read from {found_on}): {total} job(s), {covered} already placed, \
         {remaining} to go",
        args.manifest_id
    );
    if existing.len() != covered {
        println!(
            "  {} job director(ies) exist for those {covered} point(s)",
            existing.len()
        );
    }
    print_already_placed(existing);
}

/// A drain's exit code, per the CLI spec's table.
///
/// Every one of these used to answer `PartialFailure` or `Success` and nothing
/// else, so a submit where *every* job failed — or where every one went
/// unplaced because the whole fleet was unreachable — reported "some hosts or
/// jobs failed". The same fleet under `run` reports 3. An agent switching on
/// the code was told something worked when nothing had.
///
/// A job still running is not a failure: `submit` without `--drain` returns
/// with the queue live, and that is its success case.
fn drain_exit_code(report: &schedule::DrainReport) -> ExitCode {
    let good = report.succeeded() + report.running.len();
    let bad = report.failed() + report.unplaced.len();
    if bad == 0 {
        ExitCode::Success
    } else if good == 0 {
        ExitCode::TotalFailure
    } else {
        ExitCode::PartialFailure
    }
}

fn summary_body(
    command: &str,
    report: &schedule::DrainReport,
    total: usize,
    prune_failed: &[String],
) -> serde_json::Value {
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "type": "summary",
        "ok": report.failed() == 0 && report.unplaced.is_empty(),
        "command": command,
        "summary": {
            "total": total,
            "placed": report.finished.len() + report.running.len(),
            "ok": report.succeeded(),
            "failed": report.failed(),
            "running": report.running.len(),
            "unplaced": report.unplaced.len(),
            // What is left when the caller did not ask for a drain and the
            // concurrency cap was reached. Without it a submit of three points
            // with `max_parallel = 1` reported `total: 3, placed: 1,
            // unplaced: 0` and left the missing two to be inferred — the same
            // arithmetic that did not add up in `resume`.
            "pending": total
                .saturating_sub(report.finished.len() + report.running.len())
                .saturating_sub(report.unplaced.len()),
        },
        "unplaced": report.unplaced.iter().map(|(index, reason)| {
            serde_json::json!({ "index": index, "reason": reason })
        }).collect::<Vec<_>>(),
    });
    // Additive, and only when there is something to say: a key that is absent
    // on every ordinary run cannot break a reader that does not know it, and a
    // reader that does know it learns that this fleet's retention window is
    // not being enforced everywhere it claims to be.
    if !prune_failed.is_empty() {
        if let Some(map) = body.as_object_mut() {
            map.insert("prune_failed".to_owned(), serde_json::json!(prune_failed));
        }
    }
    body
}

fn summarise(
    json: bool,
    command: &str,
    report: &schedule::DrainReport,
    total: usize,
    prune_failed: &[String],
) {
    if json {
        println!("{}", summary_body(command, report, total, prune_failed));
        return;
    }
    let placed = report.finished.len() + report.running.len();
    println!(
        "{placed} of {total} placed; {} succeeded, {} failed, {} still running",
        report.succeeded(),
        report.failed(),
        report.running.len()
    );
    let pending = total
        .saturating_sub(placed)
        .saturating_sub(report.unplaced.len());
    if pending > 0 {
        println!("  {pending} not placed yet; `spacedeck resume <manifest-id>` runs the rest");
    }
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
    concurrency: usize,
) -> (Vec<(String, spacedeck::launch::ForeignJob)>, u32) {
    let mut foreign = Vec::new();
    let mut denied = 0u32;
    if !wanted {
        return (foreign, denied);
    }
    let found = for_each_host(hosts, concurrency, move |host| async move {
        client.foreign_jobs(host).await
    })
    .await;
    for (host, result) in hosts.iter().zip(found) {
        if let Ok((jobs, refused)) = result {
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
/// One row of `spacedeck jobs`, built entirely from the poll line.
///
/// A tuple until the manifest and gang ids went in, at which point four
/// anonymous fields became six and `a.1` stopped being readable.
struct JobListRow {
    host: String,
    id: spacedeck::job::JobId,
    tag: Option<String>,
    manifest: Option<String>,
    gang: Option<String>,
    status: spacedeck::job::JobStatus,
}

impl JobListRow {
    /// The row as `jobs --json` sends it, and as `/api/v1/jobs` sends the same
    /// one — the two faces answered with different field sets until now.
    fn as_json(&self) -> serde_json::Value {
        serde_json::json!({
            "job_id": self.id,
            "host": self.host,
            "tag": self.tag,
            "manifest_id": self.manifest,
            "gang_id": self.gang,
            "status": self.status.to_string(),
        })
    }
}

pub async fn list(
    cli: &crate::Cli,
    args: &JobsArgs,
    hosts: &[Host],
    retention_days: u32,
    concurrency: usize,
) -> Result<ExitCode, String> {
    if !args.watch {
        return list_once(cli, args, hosts, retention_days, concurrency).await;
    }
    let interval = crate::parse_duration(&args.interval)
        .map_err(|e| format!("--interval {}: {e}", args.interval))?;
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
                if let Err(message) = list_once(cli, args, hosts, retention_days, concurrency).await {
                    eprintln!("spacedeck: {message}");
                }
                tokio::time::sleep(interval).await;
            } => {}
            _ = tokio::signal::ctrl_c() => {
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
) -> Result<ExitCode, String> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    // The architecture says job dirs past the retention window are collected "on next
    // contact", and only `submit` collected them. A fleet somebody has stopped
    // submitting to is exactly the fleet where dirs pile up — and each one
    // holds the mode-0600 `env` file, so the window that is supposed to bound a
    // forwarded secret's life at rest bounded nothing there.
    //
    // Here rather than in the drain's poll loop, which runs every few seconds:
    // this is the listing a person types, and one extra round trip on it is
    // affordable where one per poll is not.
    let _ = prune_old_jobs(&client, hosts, retention_days, concurrency).await;

    let scope = if args.all {
        spacedeck::launch::PollScope::All
    } else {
        spacedeck::launch::PollScope::Active
    };
    let client = &client;
    let reports = for_each_host(hosts, concurrency, move |host| async move {
        client.poll_scoped(host, &[], scope).await
    })
    .await;

    let mut rows = Vec::new();
    let mut unreachable = 0usize;
    for (host, report) in hosts.iter().zip(reports) {
        match report {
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
                    rows.push(JobListRow {
                        host: host.name.clone(),
                        id: observation.id.clone(),
                        tag: observation.tag.clone(),
                        // Both are on the poll line already, so they cost
                        // nothing here — and the HTTP face has been returning
                        // them all along, so an agent could group jobs by
                        // manifest over the network and not from a shell.
                        manifest: observation.manifest.clone(),
                        gang: observation.gang.clone(),
                        status,
                    });
                }
            }
            Err(_) => unreachable += 1,
        }
    }
    rows.sort_by(|a, b| a.id.cmp(&b.id));

    let (foreign, denied_total) = foreign_rows(client, hosts, args.all_users, concurrency).await;

    if cli.json {
        let jobs: Vec<_> = rows.iter().map(JobListRow::as_json).collect();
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
        print_job_listing(
            args,
            &rows,
            &foreign,
            denied_total,
            unreachable,
            hosts.len(),
        );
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

/// The wall clock, in milliseconds since the Unix epoch.
///
/// A job id carries the moment it was minted, so dating a listing needs a
/// `now` and nothing else — no round trip, and no per-job read of the kind
/// The design exists to avoid.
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
    rows: &[JobListRow],
    foreign: &[(String, spacedeck::launch::ForeignJob)],
    denied_total: u32,
    unreachable: usize,
    host_count: usize,
) {
    if rows.is_empty() {
        // A job that has finished has left the active index, so somebody
        // who just watched a drain succeed and then typed `jobs` is told
        // "no jobs" about the very thing they ran. The default is right —
        // reading every job directory on every host to answer the common
        // question would be the wrong trade — but it is only right if the
        // empty answer says what it did not look at.
        if args.all {
            println!("no jobs");
        } else {
            println!("no active jobs (finished ones are listed by `jobs --all`)");
        }
    }
    if !rows.is_empty() || !foreign.is_empty() {
        // A header, as every other table this tool prints has. Without one,
        // the third column of a job listing is a status only because the
        // reader already knew, and the age column below would be a bare
        // number with nothing saying what it counts.
        println!(
            "{:<29}  {:<12}  {:<10}  {:>4}  TAG",
            "JOB ID", "HOST", "STATUS", "AGE"
        );
    }
    let now_ms = now_unix_ms();
    for row in rows {
        println!(
            "{:<29}  {:<12}  {:<10}  {:>4}  {}",
            row.id.to_string(),
            row.host,
            row.status.to_string(),
            age_column(row.id.age_seconds(now_ms)),
            row.tag.as_deref().unwrap_or("-")
        );
    }
    for (host, job) in foreign {
        // Another user's id is text this client has never validated, so it is
        // dated only when it decodes as one of ours. A foreign job tree may
        // hold anything.
        let age = spacedeck::job::JobId::parse(&job.job_id)
            .ok()
            .and_then(|id| id.age_seconds(now_ms));
        println!(
            "{:<29}  {host:<12}  {:<10}  {:>4}  (user {})",
            job.job_id,
            job.status,
            age_column(age),
            job.owner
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
    // Likewise for the hosts that answered nothing. The JSON form has
    // carried this count from the start; the human one said "no active
    // jobs" over a fleet with four hosts down, which reads as an idle
    // fleet rather than a half-visible one, and a job on a rebooting host
    // simply disappears from the list.
    if unreachable > 0 {
        println!("{unreachable} of {host_count} host(s) unreachable; their jobs are not listed");
    }
}

/// `spacedeck job <id>`.
///
/// # Errors
///
/// When the job cannot be found on any host in the set.
pub async fn show(cli: &crate::Cli, args: &JobArgs, hosts: &[Host]) -> Result<ExitCode, String> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let id = resolve_job_id(cli, &client, hosts, &args.id, &args.on).await?;

    let Some((host, status)) = locate(&client, hosts, &id).await else {
        return Err(format!("no job {id} on any host matching {}", args.on));
    };
    let meta = client.meta(host, &id).await.ok();
    // Everything the supervisor wrote at exit. The architecture says the result line is
    // surfaced here; it was written on the target and read by nobody.
    let outcome = client.outcome(host, &id).await.unwrap_or_default();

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
                "result_line": outcome.result_line,
                "started_at": outcome.started_at,
                "ended_at": outcome.ended_at,
                "meta": meta,
            })
        );
    } else {
        println!("job    {id}");
        println!("host   {}", host.name);
        println!("status {status}");
        if let Some(started) = &outcome.started_at {
            println!("began  {started}");
        }
        if let Some(ended) = &outcome.ended_at {
            println!("ended  {ended}");
        }
        if let Some(line) = &outcome.result_line {
            // The convention, never the contents: spacedeck does not parse it.
            println!("result {line}");
        }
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
/// Whether a following reader needs to ask the target how the job is doing.
///
/// `--follow` used to issue two execs a tick: one for the log and one for the
/// status, twice a second, per follower. A job that is producing output is a
/// job that is running — the bytes are the evidence — so the status is worth a
/// round trip only once the log has gone quiet, which is also the moment it
/// decides whether to stop. The architecture is a single
/// long-lived channel and that is still the right end state (`.md` §15,
/// T3); this halves the cost of the loop that exists, in the place the loop is.
fn status_worth_reading(progressed: bool) -> bool {
    !progressed
}

/// When the job cannot be found, or a read fails.
pub async fn logs(cli: &crate::Cli, args: &LogArgs, hosts: &[Host]) -> Result<ExitCode, String> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let id = resolve_job_id(cli, &client, hosts, &args.id, &args.on).await?;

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
        tokio::select! {
            () = tokio::time::sleep(std::time::Duration::from_millis(500)) => {}
            _ = tokio::signal::ctrl_c() => {
                close_stream(cli, 1);
                return Ok(ExitCode::Cancelled);
            }
        }
        if status_worth_reading(progressed) {
            status = client
                .status(host, &id)
                .await
                .unwrap_or_else(|_| status.clone());
        }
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
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    // Resolve the selector into a list of (host, job) first, whichever form it
    // took. Everything after this point is the same for one job and for fifty.
    let targets = resolve_cancel_targets(cli, &client, args, hosts).await?;
    // What a single-id selector actually resolved to. A prefix is the operator's
    // shorthand; the sentence that reads a cancel back should name the job that
    // would stop, not the six characters that found it.
    let named = args
        .id
        .as_ref()
        .and_then(|_| targets.first())
        .map(|(_, id)| id);
    if targets.is_empty() {
        return Err(format!(
            "nothing to cancel: {} matched no running job on {}",
            selector_description(args, named),
            args.on
        ));
    }

    if args.plan {
        // `--plan` on every mutating verb, which `cancel` did not have —
        // stopping fifty jobs is exactly the sort of thing worth reading back
        // before doing.
        if cli.json {
            println!(
                "{}",
                serde_json::json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "ok": true,
                    "command": "cancel",
                    "plan": {
                        "selector": selector_description(args, named),
                        "grace_secs": args.grace,
                        "jobs": targets.iter().map(|(host, id)| serde_json::json!({
                            "host": host.name,
                            "job_id": id,
                        })).collect::<Vec<_>>(),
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
            for (host, id) in &targets {
                println!("  {id}  {}", host.name);
            }
        }
        return Ok(ExitCode::Success);
    }

    let mut results = Vec::new();
    for (host, id) in &targets {
        let outcome = client
            .cancel(host, id, args.grace)
            .await
            .map_err(|e| e.to_string())?;
        results.push((host.name.clone(), id.clone(), outcome));
    }

    if cli.json {
        for (host, id, outcome) in &results {
            let (word, explanation) = describe(*outcome);
            println!(
                "{}",
                serde_json::json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "ok": !matches!(outcome, CancelOutcome::Unkillable | CancelOutcome::NoSuchJob),
                    "command": "cancel",
                    "job_id": id,
                    "host": host,
                    "result": word,
                    "detail": explanation,
                })
            );
        }
    } else {
        for (host, id, outcome) in &results {
            let (word, explanation) = describe(*outcome);
            println!("{id} on {host}: {word} — {explanation}");
        }
    }

    // One stubborn job among fifty is a partial failure, not a clean stop: a
    // script that treats the whole thing as cancelled would move on while a
    // GPU is still held.
    let stopped = results
        .iter()
        .filter(|(_, _, outcome)| {
            matches!(
                outcome,
                CancelOutcome::Terminated | CancelOutcome::Killed | CancelOutcome::AlreadyGone
            )
        })
        .count();
    Ok(if stopped == results.len() {
        ExitCode::Cancelled
    } else {
        ExitCode::PartialFailure
    })
}

/// How the selector reads back, for a message that names what was asked for.
fn selector_description(args: &CancelArgs, resolved: Option<&JobId>) -> String {
    // The resolved id when there is one, so a prefix reads back as the job it
    // named rather than as itself.
    if let Some(id) = resolved {
        return format!("job {id}");
    }
    if let Some(id) = &args.id {
        return format!("job {id}");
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
) -> Result<Vec<(&'h Host, JobId)>, String> {
    let selector = match &args.id {
        Some(raw) => spacedeck::jobs::CancelSelector::Job(
            resolve_job_id(cli, client, hosts, raw, &args.on).await?,
        ),
        None => spacedeck::jobs::CancelSelector::from_parts(
            None,
            args.manifest.as_deref(),
            args.gang.as_deref(),
            args.all_mine,
        )
        .map_err(|e| e.to_string())?,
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

    Ok(spacedeck::jobs::resolve_cancel(client, hosts, &selector).await)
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

/// Arguments for `copy`.
#[derive(Debug, Args)]
pub struct CopyArgs {
    /// Host-set expression: where the files go.
    #[arg(value_name = "SET")]
    pub on: String,

    /// One or more local sources, then the remote destination directory.
    ///
    /// The last path is the destination, which is `cp` and `scp`'s order and
    /// `rsync`'s: a shape nobody has to look up.
    #[arg(value_name = "SRC... DEST", required = true, num_args = 2..)]
    pub paths: Vec<String>,

    /// Patterns to skip, as `rsync` spells them.
    #[arg(long, value_name = "PATTERN")]
    pub exclude: Vec<String>,

    /// Show the `rsync` invocations and what they would move, without moving
    /// anything.
    #[arg(long)]
    pub plan: bool,
}

/// Arguments for `fetch`.
#[derive(Debug, Args)]
pub struct FetchArgs {
    /// Host-set expression: where the files come from.
    #[arg(value_name = "SET")]
    pub on: String,

    /// The path on each host.
    #[arg(value_name = "REMOTE")]
    pub remote: String,

    /// Local destination. Put `{host}` in it to keep the hosts apart.
    #[arg(value_name = "INTO")]
    pub into: String,

    /// Patterns to skip, as `rsync` spells them.
    #[arg(long, value_name = "PATTERN")]
    pub exclude: Vec<String>,

    /// Show the `rsync` invocations and what they would move, without moving
    /// anything.
    #[arg(long)]
    pub plan: bool,
}

/// `spacedeck copy`: a push with no profile behind it.
///
/// # Errors
///
/// A malformed destination, an unresolvable host set, or a failure to start
/// `rsync`.
pub async fn copy(
    cli: &crate::Cli,
    args: &CopyArgs,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<(ExitCode, Placement), String> {
    // `num_args = 2..` guarantees both halves exist, so the split cannot fail;
    // it is written as a split rather than an index so that it stays true if
    // the argument shape ever changes.
    let (destination, sources) = args
        .paths
        .split_last()
        .ok_or_else(|| "copy needs at least one source and a destination".to_owned())?;
    let mut profile = spacedeck::sync::SyncProfile::copy(&args.on, sources.to_vec(), destination);
    profile.exclude.clone_from(&args.exclude);
    transfer_once(
        cli, "copy", &profile, &args.on, args.plan, config, hosts_for,
    )
    .await
}

/// `spacedeck fetch`: a pull with no profile behind it.
///
/// # Errors
///
/// As [`copy`], plus a destination that several hosts would share.
pub async fn fetch(
    cli: &crate::Cli,
    args: &FetchArgs,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<(ExitCode, Placement), String> {
    let mut profile = spacedeck::sync::SyncProfile::fetch(&args.on, &args.remote, &args.into);
    profile.exclude.clone_from(&args.exclude);
    transfer_once(
        cli, "fetch", &profile, &args.on, args.plan, config, hosts_for,
    )
    .await
}

/// The half `copy` and `fetch` share: resolve, check, run.
///
/// A one-off goes through the same `run_profile` a named profile does, which is
/// what keeps `copy` from being a second transfer implementation with its own
/// bugs.
async fn transfer_once(
    cli: &crate::Cli,
    verb: &str,
    profile: &spacedeck::sync::SyncProfile,
    expression: &str,
    plan: bool,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<(ExitCode, Placement), String> {
    profile.validate(verb).map_err(|e| e.to_string())?;
    let hosts = hosts_for(expression)?;
    if hosts.is_empty() {
        return Err(format!("{expression} matched no hosts"));
    }
    // Before the transfer and before the plan alike: a plan of a fetch that
    // cannot be run is not a useful thing to print.
    profile
        .check_one_destination_per_host(hosts.len())
        .map_err(|e| e.to_string())?;
    let placement = Placement::of(expression, &hosts);
    let code = run_profile(
        cli,
        verb,
        verb,
        profile,
        &hosts,
        plan,
        config.defaults.max_concurrent,
    )
    .await?;
    Ok((code, placement))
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
) -> Result<(ExitCode, Placement), String> {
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
    let placement = Placement::of(&expression, &hosts);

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
        // Ctrl-C is how a watch ends, so it is an outcome rather than a
        // death: without this the default disposition killed the process, no
        // closing `summary` was written, and the exit code was the shell's 130
        // rather than the 4 that the CLI spec's table calls "cancelled by user/signal".
        let code = tokio::select! {
            result = sync::watch(&paths, || async {
                let _ = run_profile(cli, "sync", &args.profile, profile, &hosts, false, config.defaults.max_concurrent).await;
            }) => result.map(|()| ExitCode::Success).map_err(|e| e.to_string()),
            _ = tokio::signal::ctrl_c() => {
                close_stream(cli, hosts.len());
                Ok(ExitCode::Cancelled)
            }
        }?;
        return Ok((code, placement));
    }

    let code = run_profile(
        cli,
        "sync",
        &args.profile,
        profile,
        &hosts,
        args.plan,
        config.defaults.max_concurrent,
    )
    .await?;
    Ok((code, placement))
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

/// Expands a leading `~` against `$HOME`.
///
/// For paths the *watcher* opens directly. This used to say that everything
/// handed to `rsync` keeps its tilde "because `rsync` and the remote shell
/// expand their own", and only the second half of that was true: the remote
/// shell rsync starts does expand `edge:~/ws`, but rsync itself expands
/// nothing, and spacedeck spawns it without a shell. A local path therefore has
/// to arrive expanded, which `SyncProfile::transfer` now does.
fn expand_tilde(path: &str) -> String {
    match path.strip_prefix("~/") {
        Some(rest) => match std::env::var("HOME") {
            Ok(home) => format!("{home}/{rest}"),
            Err(_) => path.to_owned(),
        },
        None => path.to_owned(),
    }
}

/// Runs a manifest's `sync_before` or `sync_after` profiles.
///
/// These keys were parsed, defaulted and read by nothing. A manifest saying
/// `sync_before = ["push-code"]` was accepted without complaint and pushed no
/// code, so the sweep ran against whatever source happened to be on each host —
/// which is the worst shape a failure can take here, because every job succeeds
/// and every result is from the wrong revision.
///
/// A failing `sync_before` **stops the submit**. Placing work that was supposed
/// to run against freshly-pushed code, against code that was not pushed, is the
/// exact outcome the key exists to prevent. A failing `sync_after` is reported
/// and does not fail the run: the jobs have already finished, and their results
/// are on the fleet whether or not they were collected.
async fn run_sync_hooks(
    cli: &crate::Cli,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
    names: &[String],
    when: &str,
    fatal: bool,
) -> Result<(), String> {
    for name in names {
        let profile =
            spacedeck::sync::lookup(&config.sync, name).map_err(|e| format!("{when}: {e}"))?;
        profile.validate(name).map_err(|e| format!("{when}: {e}"))?;
        let expression = profile.host_set(name).map_err(|e| format!("{when}: {e}"))?;
        let hosts = hosts_for(&expression)?;
        if hosts.is_empty() {
            let message = format!("{when}: profile {name:?} matched no hosts ({expression})");
            if fatal {
                return Err(message);
            }
            eprintln!("spacedeck: {message}");
            continue;
        }
        if !cli.json {
            println!("{when}: sync {name} on {} host(s)", hosts.len());
        }
        let code = run_profile(
            cli,
            "sync",
            name,
            profile,
            &hosts,
            false,
            config.defaults.max_concurrent,
        )
        .await?;
        if code != ExitCode::Success {
            let message = format!("{when}: profile {name:?} did not complete");
            if fatal {
                return Err(message);
            }
            eprintln!("spacedeck: {message}");
        }
    }
    Ok(())
}

async fn run_profile(
    cli: &crate::Cli,
    // The verb that is running, which is `sync` for a profile and `copy` or
    // `fetch` for a one-off. A `--json` consumer reads it as `command`, and
    // reporting every transfer as a `sync` would make the one-offs invisible in
    // exactly the output written for a machine.
    verb: &str,
    name: &str,
    profile: &spacedeck::sync::SyncProfile,
    hosts: &[Host],
    plan_only: bool,
    max_concurrent: usize,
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
                "command": verb,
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
        let heading = if name == verb {
            verb.to_owned()
        } else {
            format!("{verb} {name}")
        };
        println!(
            "{heading} ({}) on {} host(s)",
            profile.direction,
            hosts.len()
        );
        for transfer in &transfers {
            println!(
                "  {}: {}",
                transfer.host,
                spacedeck::render::sh_display(&transfer.argv)
            );
        }
        println!("  --plan passes --dry-run to rsync, so nothing above moved any bytes");
    }

    // A dry run still executes: `rsync --dry-run` is what produces the list of
    // what *would* change, and printing the argv without running it would only
    // repeat the profile back at the user.
    let outcomes = spacedeck::sync::execute_all(&transfers, &profile.verify, max_concurrent)
        .await
        .map_err(|e| e.to_string())?;

    // A source that is not there is separated from a transfer that went wrong.
    // It is only a fault when it is *every* host, which is what a mistyped
    // path in the profile looks like and what a fleet that has simply not run
    // the workload yet does not.
    let absent = outcomes.iter().filter(|o| o.source_absent()).count();
    let all_absent = absent > 0 && absent == outcomes.len();
    let failed = outcomes
        .iter()
        .filter(|o| !o.ok() && (all_absent || !o.source_absent()))
        .count();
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
                    "source_absent": absent,
                },
            })
        );
    } else {
        report_transfers(&outcomes, all_absent);
    }

    Ok(if failed == 0 {
        ExitCode::Success
    } else if failed == outcomes.len() {
        ExitCode::TotalFailure
    } else {
        ExitCode::PartialFailure
    })
}

/// Prints one line per transfer, human-facing.
///
/// `all_absent` decides how a missing source reads: on one host among several
/// it is an idle machine, and on every host it is a profile pointing at a path
/// that does not exist anywhere — so the second case keeps rsync's own words
/// rather than being softened into "nothing there yet".
fn report_transfers(outcomes: &[spacedeck::sync::TransferOutcome], all_absent: bool) {
    // Parsed at most once, and only if some host's failure turns out to be a
    // name rather than a machine. A fan-out where every host is off would
    // otherwise re-read and re-parse `~/.ssh/config` once per host to print a
    // hint that depends on none of them.
    let mut ssh_config: Option<(std::path::PathBuf, spacedeck::ssh::SshConfigFile)> = None;
    for outcome in outcomes {
        if outcome.ok() {
            let files = outcome
                .files_transferred()
                .map_or_else(|| "?".to_owned(), |n| n.to_string());
            println!("{}: {files} file(s)", outcome.host);
        } else if outcome.source_absent() && !all_absent {
            println!("{}: nothing there yet", outcome.host);
        } else if outcome.unreachable() {
            // One line, like every other verb gives for a machine that is off.
            println!("{}: {}", outcome.host, outcome.unreachable_reason());
            // Except when the failure was a name, not a machine. Then the fact
            // worth printing is that spacedeck's own host table has an answer
            // and rsync's does not, which is otherwise invisible: `run` reaches
            // the host, `sync` does not, and ssh's message blames the name.
            if let Some(alias) = outcome.alias_unresolved() {
                let (path, ssh) = ssh_config.get_or_insert_with(|| {
                    let path = spacedeck::ssh::user_config_path();
                    let parsed = spacedeck::ssh::SshConfigFile::load(&path);
                    (path, parsed)
                });
                if let Some(hint) = spacedeck::sync::alias_resolution_hint(alias, ssh, path) {
                    println!("{}: {hint}", outcome.host);
                }
            }
        } else {
            println!(
                "{}: rsync exited {} {}",
                outcome.host,
                outcome.exit,
                outcome.stderr.trim()
            );
        }
    }
    if all_absent {
        println!(
            "every host is missing the source, which is what a wrong path in the \
             profile looks like rather than an idle fleet"
        );
    }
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
    config: &spacedeck::Config,
    // `Sync` because core holds this across an await while it looks for the
    // stored manifest.
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, String> + Sync),
) -> Result<ExitCode, String> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    // Find, parse, expand, subtract what is already on the fleet, resolve —
    // all of it in core, so a resume from the cockpit decides the same
    // things this one does.
    let found = spacedeck::schedule::find_resumption(
        &client,
        hosts,
        &args.manifest_id,
        args.max_parallel,
        &config.limits,
        hosts_for,
    )
    .await
    .map_err(|e| match e {
        spacedeck::schedule::ResumeError::NotStored { name } => format!(
            "no stored manifest {name:?} on any host matching {}; submit it once with \
             `spacedeck submit` and it will be resumable afterwards",
            args.on
        ),
        other => other.to_string(),
    })?;

    report_resume_state(
        cli,
        args,
        &found.found_on,
        found.planned.len(),
        &found.existing,
        found.remaining.len(),
    );

    if args.plan || found.remaining.is_empty() {
        if found.remaining.is_empty() && !cli.json {
            println!("nothing left to place");
        }
        return Ok(ExitCode::Success);
    }

    let printer = Printer {
        json: cli.json,
        placed: std::sync::atomic::AtomicUsize::new(0),
    };
    let observer = recorder(
        &printer,
        &found.manifest.manifest.name,
        config,
        &warn_to_stderr,
    );
    // A resume drains to completion: it exists to finish a queue.
    let options = submit_options(config, None, args.allow_degraded, true);
    let drained = drain_until_interrupted(spacedeck::schedule::resume_manifest(
        &client, &found, &options, &observer,
    ))
    .await;
    let report = match drained {
        Some(Ok(report)) => report,
        Some(Err(error)) => return Ok(drain_failure(cli, "resume", &printer, &error.to_string())),
        None => {
            return Ok(interrupted(
                cli,
                "resume",
                &printer,
                &found.manifest.manifest.name,
            ))
        }
    };
    // `resume` does not prune: it is picking up a queue somebody else's submit
    // already tidied for.
    summarise(cli.json, "resume", &report, found.remaining.len(), &[]);

    // `resume` drains to completion, so this *is* where the last job reaches a
    // terminal state — and it ran nowhere else. A manifest submitted without
    // `--drain` and finished here therefore never collected its results: the
    // key was parsed, the jobs ran, and `sync_after = ["pull-logs"]` did
    // nothing at all. Non-fatal for the same reason it is under `--drain`: the
    // work is done and on the fleet whether or not fetching it worked, and 2 is
    // reserved for "nothing was executed".
    if let Err(error) = run_sync_hooks(
        cli,
        config,
        hosts_for,
        &found.manifest.manifest.sync_after,
        "sync_after",
        false,
    )
    .await
    {
        eprintln!("spacedeck: sync_after: {error}");
    }

    Ok(drain_exit_code(&report))
}

/// A stable key for one matrix point.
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
                "sync_before": manifest.manifest.sync_before,
                "sync_after": manifest.manifest.sync_after,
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
    // The matrix plan has always named these, and `--plan` promises "exactly
    // what would happen": a plan that omits a file transfer to every host does
    // not keep that promise.
    if !manifest.manifest.sync_before.is_empty() {
        println!(
            "  first, sync: {} (and the submit stops if one fails)",
            manifest.manifest.sync_before.join(", ")
        );
    }
    if !manifest.manifest.sync_after.is_empty() {
        println!(
            "  afterwards, sync: {} (when --drain sees the last rank finish)",
            manifest.manifest.sync_after.join(", ")
        );
    }
}

/// `spacedeck submit` for a gang manifest.
///
/// Admission is all-or-nothing, so this is a different shape from the matrix
/// path: place every rank or place none, then launch what was admitted with its
/// rendezvous environment.
/// An admission refusal, with the network's share of the blame attached.
fn admission_failure(refusal: &str, unreachable: &[&str], total: usize) -> String {
    if unreachable.is_empty() {
        return refusal.to_owned();
    }
    format!(
        "{refusal}\n  {} of {total} candidate host(s) could not be reached and so counted as \
         having no free slots: {}. That is a network answer, not a capacity one.",
        unreachable.len(),
        unreachable.join(", ")
    )
}

/// Says when an admission succeeded against less than the whole fleet.
///
/// Placement would have differed had those hosts answered, which matters most
/// under `--plan`: the reader is about to decide something from this map.
fn warn_about_unreachable(cli: &crate::Cli, unreachable: &[&str]) {
    if unreachable.is_empty() || cli.json {
        return;
    }
    eprintln!(
        "warning: {} candidate host(s) could not be reached and contributed no capacity: {}",
        unreachable.len(),
        unreachable.join(", ")
    );
}

/// Free capacity per host, and the hosts that could not be asked.
///
/// An unreachable host contributes no capacity rather than failing the
/// admission: it is simply not a candidate this round. Which is right, and is
/// not the same thing as a host that answered and had no room — so the two are
/// kept apart, because "only 0 of 2 ranks could be placed" read as a verdict on
/// the gang when it was a verdict on the network.
async fn gang_candidates<'h>(
    client: &JobClient<'_>,
    hosts: &'h [Host],
) -> (Vec<(Host, u32)>, Vec<&'h str>) {
    let mut candidates = Vec::with_capacity(hosts.len());
    let mut unreachable = Vec::new();
    let seen = for_each_host(hosts, DEFAULT_PROBE_CONCURRENCY, move |host| async move {
        client.occupancy(host).await
    })
    .await;
    for (host, occupancy) in hosts.iter().zip(seen) {
        let free = if let Ok(occupancy) = occupancy {
            occupancy.free()
        } else {
            unreachable.push(host.name.as_str());
            0
        };
        candidates.push((host.clone(), free));
    }
    (candidates, unreachable)
}

async fn submit_gang(
    cli: &crate::Cli,
    args: &SubmitArgs,
    manifest: &Manifest,
    args_manifest_text: &str,
    hosts: &[Host],
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
    config: &spacedeck::Config,
) -> Result<ExitCode, String> {
    use spacedeck::gang::{GangPlan, OnWorkerExit};

    let plan = GangPlan::from_manifest(manifest).map_err(|e| e.to_string())?;
    manifest
        .validate()
        .map_err(|e| format!("{}: {e}", args.manifest.display()))?;

    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    // The sync hooks are documented for manifests, not for matrices — the CLI spec says
    // `sync_after` fires "after the last job reaches a terminal state, which is
    // a `submit --drain` returning". The gang path read neither key, so a gang
    // manifest naming them was accepted, said nothing about them in `--plan`,
    // and ran neither. That is the failure the CLI spec calls out by name when it refuses
    // `sync_each_after`: "a key that is accepted and ignored is the mistake the
    // other two made."
    if !args.plan {
        run_sync_hooks(
            cli,
            config,
            hosts_for,
            &manifest.manifest.sync_before,
            "sync_before",
            true,
        )
        .await?;
    }

    let (candidates, unreachable) = gang_candidates(&client, hosts).await;

    // Host-set resolution stays in the CLI; the planner only ever asks whether
    // a given host satisfies a given expression.
    let satisfies = |expression: &str, host: &Host| {
        hosts_for(expression).is_ok_and(|matched| matched.iter().any(|h| h.name == host.name))
    };
    let admission = plan
        .admit(&candidates, &satisfies)
        .map_err(|e| admission_failure(&e.to_string(), &unreachable, hosts.len()))?;
    warn_about_unreachable(cli, &unreachable);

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
            &spacedeck::jobs::GangLaunchOptions {
                log_cap_bytes: manifest
                    .manifest
                    .log_cap_bytes
                    .unwrap_or(spacedeck::launch::DEFAULT_LOG_CAP_BYTES),
                allow_degraded: args.allow_degraded,
                env_passthrough: config.defaults.env_passthrough.clone(),
                max_tenants: Some(config.limits.max_tenants),
            },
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

    if !args.drain {
        return Ok(ExitCode::Success);
    }
    supervise_gang(cli, args, manifest, hosts, hosts_for, config).await
}

/// Supervises a launched gang until it settles, then runs its `sync_after`.
///
/// `--drain` used to return having done nothing but launch, while reporting
/// `"supervised": true` and — worse — suppressing the unsupervised warning,
/// because that warning is printed only when `--drain` was *not* passed. So the
/// one caller who had asked for supervision was the one caller never told there
/// was none.
async fn supervise_gang(
    cli: &crate::Cli,
    args: &SubmitArgs,
    manifest: &Manifest,
    hosts: &[Host],
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
    config: &spacedeck::Config,
) -> Result<ExitCode, String> {
    let watch_args = WatchArgs {
        gang_id: manifest.manifest.name.clone(),
        on: args
            .on
            .clone()
            .unwrap_or_else(|| manifest.manifest.on.clone()),
        interval: DEFAULT_GANG_WATCH_INTERVAL_SECS,
    };
    let code = watch(cli, &watch_args, hosts).await?;

    // The last rank has reached a terminal state, which is where `sync_after`
    // is documented to fire. Not fatal: the ranks have run and their results
    // are on the fleet whether or not collecting them worked.
    // Reported, not fatal, and specifically never a usage error: by this point
    // the jobs have run, and 2 is reserved for "nothing was executed". A
    // `sync_after` that could not fetch results leaves the drain's own outcome
    // as the exit code.
    if let Err(error) = run_sync_hooks(
        cli,
        config,
        hosts_for,
        &manifest.manifest.sync_after,
        "sync_after",
        false,
    )
    .await
    {
        eprintln!("spacedeck: sync_after: {error}");
    }

    Ok(code)
}

/// How often a `submit --drain` polls the gang it is supervising.
///
/// The same default `spacedeck watch` uses, because it is the same loop.
const DEFAULT_GANG_WATCH_INTERVAL_SECS: u64 = 2;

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
/// Waits out one poll interval, or closes the stream and stops.
///
/// A gang watch is left running for hours and ended with Ctrl-C, which is the
/// ordinary way it ends. Taking the signal's default disposition killed it
/// mid-stream and reported the shell's 130 where the CLI spec's table says 4.
///
/// Stops every rank that is still running, best effort.
///
/// Best effort because a host that cannot be reached now is one whose rank is
/// unreachable anyway, and reporting that as the gang's failure would say the
/// wrong thing about which part went wrong.
async fn kill_survivors(
    client: &JobClient<'_>,
    hosts: &[Host],
    members: &[(String, spacedeck::JobMeta, spacedeck::job::JobStatus)],
) {
    for (host_name, meta, status) in members {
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
}

/// Returns `false` when the watch was interrupted, having closed the stream.
async fn sleep_or_cancel(
    cli: &crate::Cli,
    gang_id: &str,
    total: usize,
    interval: std::time::Duration,
) -> bool {
    tokio::select! {
        () = tokio::time::sleep(interval) => true,
        _ = tokio::signal::ctrl_c() => {
            if !cli.json {
                eprintln!("spacedeck: stopped watching {gang_id}; the gang is still running");
            }
            close_gang_stream(cli, gang_id, total, "cancelled", false);
            false
        }
    }
}

/// The `summary` that closes a `watch`.
///
/// Every terminal path had one under `--json`: none. The verb emits
/// `worker_exited` events, so it is a stream, and the design says a stream is "closed
/// by a final `summary`" — a reader got the events and then silence, which is
/// what a broken pipe looks like too.
fn close_gang_stream(cli: &crate::Cli, gang_id: &str, total: usize, outcome: &str, ok: bool) {
    if !cli.json {
        return;
    }
    println!(
        "{}",
        serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "type": "summary",
            "ok": ok,
            "gang_id": gang_id,
            "outcome": outcome,
            "summary": { "total": total },
        })
    );
}

/// The label a worker's exit is announced under.
///
/// The `Kill` policy only kills when somebody is still running: a gang whose
/// members have all finished succeeded rather than needing killing, which the
/// caller already decides. This line is printed *first*, though, so a gang
/// where every rank exited zero announced "killing the gang" once per rank and
/// then said it was complete — alarming, and untrue.
fn death_event(policy: spacedeck::gang::OnWorkerExit, survivors: usize) -> &'static str {
    use spacedeck::gang::OnWorkerExit;

    match policy {
        OnWorkerExit::Kill if survivors > 0 => "worker_exited (killing the gang)",
        OnWorkerExit::Kill => "worker_exited",
        OnWorkerExit::Notify => "worker_exited (survivors left running)",
        OnWorkerExit::Ignore => "worker_exited (ignored)",
    }
}

fn report_deaths(
    cli: &crate::Cli,
    gang_id: &str,
    dead: &[&(String, spacedeck::JobMeta, spacedeck::job::JobStatus)],
    policy: spacedeck::gang::OnWorkerExit,
    survivors: usize,
) {
    for (host, meta, status) in dead {
        let event = death_event(policy, survivors);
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
    // A matrix manifest reaching here is somebody following the CLI spec's CLI tree,
    // which advertised `watch <manifest-id>|<gang-id>`. Supervision is a gang
    // idea — `on_worker_exit` is a gang key and matrix jobs are independent by
    // construction — so the refusal names what to use instead rather than
    // reporting that "gang planning" failed, which is an internal concept to
    // somebody who just typed `spacedeck watch`.
    let plan = GangPlan::from_manifest(&manifest).map_err(|e| {
        format!(
            "{e}\n  supervision is a gang idea: on_worker_exit decides what happens to the \
             other ranks when one dies, and a matrix manifest's jobs do not depend on each \
             other. Follow those with `spacedeck jobs --on {}` and `spacedeck tail <id>`.",
            args.on
        )
    })?;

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
            if !sleep_or_cancel(cli, &args.gang_id, members.len(), interval).await {
                return Ok(ExitCode::Cancelled);
            }
            continue;
        }

        report_deaths(cli, &args.gang_id, &dead, plan.on_worker_exit, alive);

        match plan.on_worker_exit {
            OnWorkerExit::Kill => {
                // A gang whose members are all finished is a gang that
                // succeeded, not one to kill. The policy is about a worker
                // dying *while others still run*.
                if alive == 0 {
                    if !cli.json {
                        println!("gang {} is complete", args.gang_id);
                    }
                    close_gang_stream(cli, &args.gang_id, members.len(), "complete", true);
                    return Ok(ExitCode::Success);
                }
                kill_survivors(&client, hosts, &members).await;
                if !cli.json {
                    println!("gang {} failed: {} survivor(s) killed", args.gang_id, alive);
                }
                close_gang_stream(cli, &args.gang_id, members.len(), "killed", false);
                return Ok(ExitCode::PartialFailure);
            }
            OnWorkerExit::Notify | OnWorkerExit::Ignore => {
                if alive == 0 {
                    let all_ok = members.iter().all(|(_, _, s)| s.is_success());
                    close_gang_stream(
                        cli,
                        &args.gang_id,
                        members.len(),
                        if all_ok {
                            "complete"
                        } else {
                            "finished_with_failures"
                        },
                        all_ok,
                    );
                    return Ok(if all_ok {
                        ExitCode::Success
                    } else {
                        ExitCode::PartialFailure
                    });
                }
                if !sleep_or_cancel(cli, &args.gang_id, members.len(), interval).await {
                    return Ok(ExitCode::Cancelled);
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{death_event, status_worth_reading};

    #[test]
    fn a_log_that_is_still_arriving_is_its_own_proof_the_job_is_running() {
        // `--follow` issued two execs a tick — the log and the status — twice a
        // second, per follower. Bytes arriving are evidence the job is alive;
        // the status is worth asking for once they stop, which is also when the
        // loop has to decide whether to stop.
        assert!(!status_worth_reading(true));
        assert!(status_worth_reading(false));
    }

    use spacedeck::gang::OnWorkerExit;
    use spacedeck::schedule::resolve_job_host_sets;

    fn printer() -> super::Printer {
        super::Printer {
            json: false,
            placed: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    #[test]
    fn a_drain_that_fails_before_any_placement_is_a_usage_error() {
        // 2 means "nothing was executed", which is what an agent reads before
        // deciding a retry is free. Nothing has reached a host yet, so it is
        // true here and this is the one stage where 2 is right.
        let observer = printer();
        assert_eq!(i32::from(observer.failure_code()), 2);
    }

    #[test]
    fn a_drain_that_fails_after_a_placement_is_a_total_failure_and_never_a_usage_error() {
        use spacedeck::job::{JobId, JobStatus};
        use spacedeck::schedule::DrainObserver as _;

        let observer = printer();
        observer.placed(&spacedeck::schedule::JobOutcome {
            index: 0,
            id: JobId::mint(),
            host: "queue1".to_owned(),
            tag: None,
            status: JobStatus::Running,
            slots: 1,
            placed_at_unix_ms: 0,
        });
        // Something ran. Whatever went wrong next, the caller must not be told
        // that a retry costs nothing.
        assert_eq!(i32::from(observer.failure_code()), 3);
    }

    #[test]
    fn a_prefix_is_taken_however_it_was_typed() {
        // All four spellings of the same eight characters, because the text is
        // being retyped off a screen.
        for text in ["01M1EGR1", "01m1egr1", "sd-01M1EGR1", "sd-01m1egr1"] {
            assert_eq!(
                super::as_id_prefix(text).as_deref(),
                Some("01M1EGR1"),
                "{text}"
            );
        }
    }

    #[test]
    fn text_that_could_not_start_an_id_is_not_treated_as_a_prefix() {
        // Each of these has to reach the strict parser's error rather than a
        // fleet scan that will find nothing: a traversal attempt is the case
        // `JobId::parse` exists for, and "" would otherwise match every job.
        for text in ["", "sd-", "../etc", "sd-../..", "01M1-EGR1", "01m1 egr1"] {
            assert_eq!(super::as_id_prefix(text), None, "{text}");
        }

        // A whole id is not a prefix either — it is handled before this, and
        // admitting it here would turn the one free lookup into a fleet scan.
        assert_eq!(super::as_id_prefix("sd-01M1EGR1YHKYJP90VW9KK3DS2K"), None);
    }

    #[test]
    fn an_ambiguous_prefix_names_candidates_without_filling_the_screen() {
        let matches: Vec<(String, spacedeck::job::JobId, spacedeck::job::JobStatus)> = (0..21)
            .map(|n| {
                // Six characters of shared prefix, then twenty that differ.
                let id =
                    spacedeck::job::JobId::parse(&format!("sd-01M1FH{:0>20}", format!("{n:X}")))
                        .unwrap();
                (
                    "fieldnode".to_owned(),
                    id,
                    spacedeck::job::JobStatus::Exited(0),
                )
            })
            .collect();

        let message = super::ambiguous("01M1FH", &matches);
        assert!(message.starts_with("sd-01M1FH names 21 jobs:"), "{message}");
        assert_eq!(
            message.lines().filter(|l| l.starts_with("  sd-")).count(),
            8,
            "a fifty-point sweep must not answer with fifty lines"
        );
        assert!(message.contains("...and 13 more"), "{message}");
        assert!(
            message.ends_with("give enough of an id to tell them apart"),
            "the sentence saying what to do is the last thing read"
        );
    }

    #[test]
    fn an_age_cell_says_unknown_rather_than_guessing() {
        assert_eq!(super::age_column(Some(0)), "0s");
        assert_eq!(super::age_column(Some(3600)), "1h");
        assert_eq!(super::age_column(None), "-");
    }

    // A gang where every rank exited zero used to announce "killing the gang"
    // once per rank, and then say it was complete.
    #[test]
    fn a_gang_with_nobody_left_to_kill_does_not_announce_a_kill() {
        assert_eq!(death_event(OnWorkerExit::Kill, 0), "worker_exited");
    }

    #[test]
    fn a_worker_dying_while_others_run_still_announces_the_kill() {
        assert_eq!(
            death_event(OnWorkerExit::Kill, 1),
            "worker_exited (killing the gang)"
        );
    }

    #[test]
    fn the_other_policies_say_what_they_do() {
        assert_eq!(
            death_event(OnWorkerExit::Notify, 2),
            "worker_exited (survivors left running)"
        );
        assert_eq!(
            death_event(OnWorkerExit::Ignore, 2),
            "worker_exited (ignored)"
        );
    }

    use super::*;

    fn test_host(name: &str) -> Host {
        Host {
            name: name.to_string(),
            addr: name.to_string(),
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        }
    }

    /// `--on` moves placement, and the candidate list is exactly what it names.
    ///
    /// The bug this pins: `submit --on fieldnode` against a manifest saying
    /// `on = "edge"` ran the job on `edge` and printed `fieldnode` among the
    /// candidates. Overriding the *host lookup* alone is not enough, because
    /// `expand` copies `manifest.on` onto every planned job and the scheduler
    /// filters candidates by that copy. The override has to reach the manifest
    /// before expansion, which is what `submit` now does.
    #[test]
    fn an_on_override_moves_placement_and_the_candidate_list() {
        let text = r#"
[manifest]
name = "ontest"
on = "edge"

[job]
command = ["true"]
"#;
        let mut manifest = Manifest::from_toml(text).expect("manifest parses");
        assert_eq!(manifest.manifest.on, "edge");

        // What `submit` does with `--on fieldnode`.
        manifest.manifest.on = "fieldnode".to_string();
        let planned = manifest.expand(64).expect("expands");
        assert_eq!(planned.len(), 1);
        assert_eq!(
            planned[0].on, "fieldnode",
            "the planned job carries the override, so the scheduler's filter agrees with it"
        );

        let fieldnode = vec![test_host("fieldnode")];
        let (hosts, sets) =
            resolve_job_host_sets(&planned, &fieldnode, "fieldnode", &|expression| {
                panic!("no second resolution should be needed, got {expression}")
            })
            .expect("resolves");
        assert_eq!(
            hosts.iter().map(|h| h.name.as_str()).collect::<Vec<_>>(),
            vec!["fieldnode"],
            "the candidate pool is the override's hosts, not the union with the file's"
        );
        assert_eq!(
            sets["fieldnode"].iter().collect::<Vec<_>>(),
            vec!["fieldnode"]
        );
    }

    /// A `[job]` block's own `on` survives the manifest-level override.
    ///
    /// `--on` documents itself as overriding *the manifest's* host set. A job
    /// that names its own machine is a narrower statement, and the candidate
    /// pool is honestly the union — the job really can land there.
    #[test]
    fn a_job_level_on_is_not_overridden_and_widens_the_pool_honestly() {
        let text = r#"
[manifest]
name = "ontest"
on = "edge"

[job]
on = "worker01"
command = ["true"]
"#;
        let mut manifest = Manifest::from_toml(text).expect("manifest parses");
        manifest.manifest.on = "fieldnode".to_string();
        let planned = manifest.expand(64).expect("expands");
        assert_eq!(planned[0].on, "worker01");

        let fieldnode = vec![test_host("fieldnode")];
        let (hosts, _) = resolve_job_host_sets(&planned, &fieldnode, "fieldnode", &|expression| {
            assert_eq!(expression, "worker01");
            Ok(vec![test_host("worker01")])
        })
        .expect("resolves");
        let mut names = hosts.iter().map(|h| h.name.as_str()).collect::<Vec<_>>();
        names.sort_unstable();
        assert_eq!(names, vec!["fieldnode", "worker01"]);
    }

    fn empty_report() -> schedule::DrainReport {
        schedule::DrainReport {
            finished: Vec::new(),
            running: Vec::new(),
            unplaced: Vec::new(),
        }
    }

    fn report(
        succeeded: usize,
        failed: usize,
        running: usize,
        unplaced: usize,
    ) -> schedule::DrainReport {
        let outcome = |status: spacedeck::job::JobStatus| spacedeck::schedule::JobOutcome {
            index: 0,
            id: spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap(),
            host: "here".to_owned(),
            tag: None,
            status,
            slots: 1,
            placed_at_unix_ms: 0,
        };
        let mut finished = Vec::new();
        for _ in 0..succeeded {
            finished.push(outcome(spacedeck::job::JobStatus::Exited(0)));
        }
        for _ in 0..failed {
            finished.push(outcome(spacedeck::job::JobStatus::Exited(1)));
        }
        schedule::DrainReport {
            finished,
            running: (0..running)
                .map(|_| outcome(spacedeck::job::JobStatus::Running))
                .collect(),
            unplaced: (0..unplaced)
                .map(|i| (i, "no candidate host".to_owned()))
                .collect(),
        }
    }

    #[test]
    fn a_selector_reads_as_a_sentence_whichever_form_it_took() {
        let base = || CancelArgs {
            id: None,
            manifest: None,
            gang: None,
            all_mine: false,
            on: "@all".to_owned(),
            grace: 10,
            plan: false,
        };
        for (args, expected) in [
            (
                CancelArgs {
                    manifest: Some("sweep".to_owned()),
                    ..base()
                },
                r#"manifest "sweep""#,
            ),
            (
                CancelArgs {
                    all_mine: true,
                    ..base()
                },
                "--all-mine",
            ),
        ] {
            let sentence = format!(
                "nothing to cancel: {} matched no running job on {}",
                selector_description(&args, None),
                args.on
            );
            assert!(sentence.contains(expected), "{sentence}");
            assert!(
                !sentence.contains("job of yours matched no running job"),
                "{sentence}"
            );
        }

        // A prefix reads back as the job it named. The operator typed six
        // characters; what would stop is a whole job, and that is what the
        // sentence they confirm has to say.
        let typed = CancelArgs {
            id: Some("01M1EGR1".to_owned()),
            ..base()
        };
        let resolved = spacedeck::job::JobId::parse("sd-01M1EGR1YHKYJP90VW9KK3DS2K").unwrap();
        assert_eq!(
            selector_description(&typed, Some(&resolved)),
            "job sd-01M1EGR1YHKYJP90VW9KK3DS2K"
        );
        // And with nothing resolved it still says what was asked for.
        assert_eq!(selector_description(&typed, None), "job 01M1EGR1");
    }

    #[test]
    fn a_drain_where_everything_failed_is_a_total_failure() {
        // The CLI spec's table: 1 is "some hosts or jobs failed", 3 is "every target
        // failed". A drain answered 1 whatever happened, so a submit whose
        // every job failed — or whose every job went unplaced because the fleet
        // was unreachable — told an agent that something had worked.
        assert_eq!(drain_exit_code(&report(0, 3, 0, 0)), ExitCode::TotalFailure);
        assert_eq!(drain_exit_code(&report(0, 0, 0, 3)), ExitCode::TotalFailure);
        assert_eq!(
            drain_exit_code(&report(1, 2, 0, 0)),
            ExitCode::PartialFailure
        );
        assert_eq!(drain_exit_code(&report(3, 0, 0, 0)), ExitCode::Success);
    }

    #[test]
    fn a_job_still_running_is_not_a_failure() {
        // `submit` without `--drain` returns with the queue live, and that is
        // its success case rather than a fleet that ate the work.
        assert_eq!(drain_exit_code(&report(0, 0, 3, 0)), ExitCode::Success);
        assert_eq!(
            drain_exit_code(&report(0, 1, 2, 0)),
            ExitCode::PartialFailure
        );
    }

    #[test]
    fn a_drain_closes_under_the_verb_that_ran_it() {
        // The closer hardcoded "submit" whatever had called it, so `resume`
        // finished by filing its own result under a different command.
        assert_eq!(
            summary_body("resume", &empty_report(), 0, &[])["command"],
            "resume"
        );
        assert_eq!(
            summary_body("submit", &empty_report(), 0, &[])["command"],
            "submit"
        );
    }

    #[test]
    fn a_drain_closes_with_a_typed_summary() {
        // The spec says a stream is "one object per line, each with a `type`, closed by a
        // final `summary`". The placement events had a type and the closing
        // line did not, so the one line a reader waits for was the one that did
        // not answer to the rule.
        assert_eq!(
            summary_body("submit", &empty_report(), 0, &[])["type"],
            "summary"
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod resume_tests {
    // Moved into core with the design; the tests that pin the rule stay here, where the
    // fixtures they need already live.
    use spacedeck::schedule::{axes_key, remaining_after};

    use std::collections::BTreeMap;

    fn axes(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn planned(index: usize, pairs: &[(&str, &str)]) -> spacedeck::PlannedJob {
        spacedeck::PlannedJob {
            index,
            axes: axes(pairs),
            slots: 1,
            require: Vec::new(),
            on: "@all".to_owned(),
        }
    }

    fn launched(
        pairs: &[(&str, &str)],
        status: spacedeck::job::JobStatus,
    ) -> (String, spacedeck::JobMeta, spacedeck::job::JobStatus) {
        let meta = spacedeck::JobMeta {
            schema: "spacedeck.job/1".to_owned(),
            job_id: spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap(),
            manifest_id: Some("sweep".to_owned()),
            gang_id: None,
            rank: None,
            tag: None,
            host: "edge".to_owned(),
            owner: "alice".to_owned(),
            submitted_at: "2026-08-31T00:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 1 << 20,
            axes: axes(pairs),
        };
        ("edge".to_owned(), meta, status)
    }

    /// The points, spelled the way a manifest author would recognise them —
    /// asserting on `axes_key`'s own output would only restate its format.
    fn keys(jobs: &[spacedeck::PlannedJob]) -> Vec<String> {
        jobs.iter()
            .map(|j| {
                j.axes
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .collect()
    }

    #[test]
    fn a_resume_places_only_the_points_that_were_never_launched() {
        let plan = [
            planned(0, &[("seed", "1")]),
            planned(1, &[("seed", "2")]),
            planned(2, &[("seed", "3")]),
        ];
        let existing = [launched(
            &[("seed", "2")],
            spacedeck::job::JobStatus::Exited(0),
        )];

        let remaining = remaining_after(&plan, &existing);

        assert_eq!(keys(&remaining), vec!["seed=1", "seed=3"]);
    }

    #[test]
    fn a_lost_job_is_not_quietly_started_again_beside_itself() {
        // The case this rule exists for: the host rebooted mid-run, so the job
        // is `lost` rather than failed. Something ran, and it may have written
        // half a checkpoint. Re-running that point is a decision a person makes
        // with `submit`, not one a resume makes silently.
        let plan = [planned(0, &[("seed", "1")]), planned(1, &[("seed", "2")])];
        let existing = [launched(&[("seed", "1")], spacedeck::job::JobStatus::Lost)];

        let remaining = remaining_after(&plan, &existing);

        assert_eq!(keys(&remaining), vec!["seed=2"], "a lost point is launched");
    }

    #[test]
    fn a_running_job_is_not_duplicated_by_a_second_resume() {
        // Two resumes of the same manifest — an impatient second invocation, or
        // a cron that overlaps itself — must not double the fleet's work.
        let plan = [planned(0, &[("seed", "1")]), planned(1, &[("seed", "2")])];
        let existing = [
            launched(&[("seed", "1")], spacedeck::job::JobStatus::Running),
            launched(&[("seed", "2")], spacedeck::job::JobStatus::Running),
        ];

        assert!(remaining_after(&plan, &existing).is_empty());
    }

    #[test]
    fn a_nonzero_exit_is_left_alone_rather_than_retried() {
        // Resume fills gaps; it is not a retry. A failure that resume re-ran
        // would loop forever on a command that cannot succeed.
        let plan = [planned(0, &[("seed", "1")])];
        let existing = [launched(
            &[("seed", "1")],
            spacedeck::job::JobStatus::Exited(1),
        )];

        assert!(remaining_after(&plan, &existing).is_empty());
    }

    #[test]
    fn a_point_matches_by_axis_values_and_not_by_index() {
        // The index is a position in an expansion, and an expansion reorders
        // whenever the manifest's axis lists are edited. Matching on it would
        // make an edited manifest resume the wrong points. Same axes, different
        // index, is still the same point.
        let plan = [planned(7, &[("lr", "0.1"), ("seed", "1")])];
        let existing = [launched(
            &[("seed", "1"), ("lr", "0.1")],
            spacedeck::job::JobStatus::Exited(0),
        )];

        assert!(
            remaining_after(&plan, &existing).is_empty(),
            "axis order and index are not part of a point's identity"
        );
    }

    #[test]
    fn a_manifest_with_no_axes_has_exactly_one_point() {
        // A single-job manifest expands to one point whose axes are empty, so
        // the empty key has to compare equal to itself — otherwise a resume of
        // a plain `submit` would launch it a second time.
        let plan = [planned(0, &[])];
        let existing = [launched(&[], spacedeck::job::JobStatus::Exited(0))];

        assert!(remaining_after(&plan, &existing).is_empty());
    }

    #[test]
    fn an_axis_value_containing_the_separator_cannot_forge_another_point() {
        // `axes_key` joins with US (U+001F) precisely because a value may
        // contain anything a manifest author typed. Two different points must
        // not collide into one key, which would drop a job from the plan.
        let a = planned(0, &[("a", "x\u{1f}b=y"), ("b", "z")]);
        let b = planned(1, &[("a", "x"), ("b", "y\u{1f}b=z")]);
        assert_ne!(axes_key(&a.axes), axes_key(&b.axes));

        let remaining = remaining_after(
            &[a, b.clone()],
            &[launched(
                &[("a", "x\u{1f}b=y"), ("b", "z")],
                spacedeck::job::JobStatus::Exited(0),
            )],
        );
        assert_eq!(keys(&remaining), keys(&[b]));
    }
}
