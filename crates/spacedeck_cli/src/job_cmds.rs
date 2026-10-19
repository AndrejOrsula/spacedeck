//! The job verbs: `submit`, `jobs`, `job`, `logs`, `tail`, `cancel`.
//!
//! These share one awkward fact that shapes the whole module: a job id does not
//! say where the job is. The paper trail lives on the host that ran it, so
//! a client that did not submit the job — a laptop, a phone, an agent — finds it
//! by asking the fleet. That is one poll per host, and it is why every verb here
//! takes `--on` even when it operates on a single job: narrowing the search is
//! the difference between one round trip and forty.

use crate::error::CliError;
use clap::Args;
use spacedeck::Host;
use spacedeck::contract::{ErrorCode, ExitCode, Stream, Summary};
use spacedeck::job::{JOB_ID_PREFIX, JobId, JobStatus};
use spacedeck::jobs::{
    CancelOutcome, JobClient, JobClientError, LogFollowEnd, LogFollowRecord, LogFollowReport,
};
use spacedeck::manifest::{Command as ManifestCommand, Manifest};
use spacedeck::ops::run_gang_watch;
use spacedeck::recovery::CapacityPolicy;
use spacedeck::schedule::{self, DrainObserver, JobOutcome};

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
    /// A matrix manifest with a disk/session placement policy contacts its hosts
    /// for current capacity and telemetry. Other matrix plans use only inventory.
    /// A **gang** does
    /// contact them, because admission is all-or-nothing up front and the
    /// answer depends on how many slots are actually free — a plan drawn from
    /// declared capacity would promise an admission that then fails.
    #[arg(long)]
    pub plan: bool,

    /// Place onto hosts probed `degraded`, accepting a weaker cancel guarantee.
    #[arg(long)]
    pub allow_degraded: bool,

    /// Maximum jobs this coordinated run may hold at once; callers share this cap.
    #[arg(long, value_name = "N")]
    pub max_parallel: Option<usize>,

    /// Host-set expression, overriding the manifest's `on`.
    #[arg(long, value_name = "SET")]
    pub on: Option<String>,

    /// Idempotency token: submitting twice with the same one submits once.
    ///
    /// The token's record lives on a target, not here, because the case it
    /// exists for is a client that died between launching and recording.
    /// A repeat recovers the same run and its results, and may place
    /// remaining work within its shared cap. It does not replay completed
    /// members or completed hooks.
    #[arg(long, value_name = "TOKEN")]
    pub token: Option<String>,

    /// The record this submit replays, set by `history --replay` and by
    /// nothing on the command line.
    #[arg(skip)]
    pub replay_of: Option<String>,
}

/// A job lookup that failed, keeping the kind and the host the core decided.
///
/// A transport failure is never exit 2 even though no job was touched: the
/// fleet was asked and did not answer, and an agent must not read that as
/// "nothing was executed, retry freely".
fn classify_fleet(error: spacedeck::ops::FleetError) -> CliError {
    use spacedeck::ops::FleetErrorKind as K;

    let spacedeck::ops::FleetError {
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
fn classify_prepare(path: &std::path::Path, error: &spacedeck::schedule::PrepareError) -> CliError {
    CliError::classified(prepare_message(path, error), ErrorCode::from(error))
}

/// A cancel selector that does not make sense as asked.
fn classify_cancel_selector(error: &spacedeck::jobs::CancelError) -> CliError {
    CliError::classified(error.to_string(), ErrorCode::from(error))
}

/// A matrix claim that failed before any hook or launch.
///
/// The claim is the first thing that touches a target, so a refusal from it
/// is still "nothing was executed" — but a store that may have landed, or a
/// client error that names a host, is not.
fn classify_submit(error: &spacedeck::schedule::SubmitError) -> CliError {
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
fn classify_resume(error: spacedeck::schedule::ResumeError, on: &str) -> CliError {
    use spacedeck::schedule::ResumeError as E;

    match error {
        E::AmbiguousRuns { name, run_ids } => CliError::usage(format!(
            "manifest {name:?} has multiple coordinated runs; select one with --run-id: {}",
            run_ids
                .iter()
                .map(spacedeck::run::RunId::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        ))
        .with_code(ErrorCode::InvalidArguments),
        E::UnknownRun { name, run_id } => CliError::not_found(format!(
            "coordinated run {} for manifest {name:?} does not exist",
            run_id.as_str()
        )),
        legacy @ E::LegacyPlacementRefused { .. } => {
            CliError::classified(legacy.to_string(), ErrorCode::from(&legacy))
        }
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
        stored @ E::Stored { .. } => {
            CliError::classified(stored.to_string(), ErrorCode::InvalidManifest)
        }
        hosts @ E::Hosts(_) => CliError::classified(hosts.to_string(), ErrorCode::InvalidHostSet),
        // `--on` resolved, but left a job still to place with no host of its
        // own set: a usage error naming nothing, never a wider placement.
        narrowed @ E::NarrowedAway { .. } => {
            CliError::classified(narrowed.to_string(), ErrorCode::from(&narrowed))
        }
        // The fleet was asked and could not be read completely: a
        // transport-class failure, never a usage error.
        unreachable @ E::Unreachable { .. } => {
            let mut out = CliError::total_failure(unreachable.to_string())
                .with_code(ErrorCode::from(&unreachable));
            if let Some(host) = unreachable.host() {
                out = out.with_host(host);
            }
            // Always a bool, by the rule `cancel` follows: true only when
            // every unanswered host's failure is retryable, and a failure
            // whose retryability is unknown counts as not retryable.
            out.with_retryable(unreachable.retryable().unwrap_or(false))
        }
        // A host answered with a record nobody can read. Nothing was placed,
        // and the fleet was asked, so exit 3 as for `unreachable`; the code is
        // `internal` because no argument was wrong and no host was down, and
        // it is not retryable because a broken record does not mend itself.
        unreadable @ E::UnreadableRecord { .. } => {
            let mut out = CliError::total_failure(unreadable.to_string())
                .with_code(ErrorCode::from(&unreadable))
                .with_retryable(false);
            if let Some(host) = unreadable.host() {
                out = out.with_host(host);
            }
            out
        }
    }
}

/// Classifies a refusal after a coordinated run has been selected.
fn classify_coordinated_resume(error: spacedeck::schedule::CoordinatedResumeError) -> CliError {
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
fn classify_gang_watch(error: spacedeck::ops::GangWatchError) -> CliError {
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
                .map(spacedeck::run::RunId::as_str)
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
fn classify_sync(error: &spacedeck::sync::SyncError) -> CliError {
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
        E::NotRunnable { .. }
        | E::DestinationCreate { .. }
        | E::Cancelled { .. }
        | E::CallbackFailed { .. } => CliError::total_failure(message),
    }
}

/// Reads a manifest from a path, or from standard input for `-`.
///
/// # Errors
///
/// The message a caller prints, naming the path or the stream.
///
/// A file that is not there is `not_found`, as the contract says of a
/// manifest; any other read failure is `invalid_arguments`.
fn read_manifest(path: &std::path::Path) -> Result<String, CliError> {
    if path == std::path::Path::new("-") {
        use std::io::Read as _;
        let mut text = String::new();
        std::io::stdin().read_to_string(&mut text).map_err(|e| {
            CliError::usage(format!(
                "could not read the manifest from standard input: {e}"
            ))
            .with_code(ErrorCode::InvalidArguments)
        })?;
        return Ok(text);
    }
    std::fs::read_to_string(path).map_err(|e| {
        let message = format!("could not read {}: {e}", path.display());
        if e.kind() == std::io::ErrorKind::NotFound {
            CliError::not_found(message)
        } else {
            CliError::usage(message).with_code(ErrorCode::InvalidArguments)
        }
    })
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
#[allow(clippy::struct_excessive_bools, reason = "independent clap switches")]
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

    /// Do not prune old finished job directories while listing.
    ///
    /// This is for read-only planning and inspection paths that must not
    /// mutate target retention. Ordinary `jobs` keeps the configured retention
    /// sweep.
    #[arg(long)]
    pub no_prune: bool,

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

    /// How long to wait after `SIGTERM` before escalating to `SIGKILL`: a
    /// duration such as `10s`, or bare seconds.
    #[arg(
        long,
        value_name = "DURATION",
        default_value_t = spacedeck::launch::DEFAULT_KILL_GRACE_SECS,
        value_parser = crate::parse_whole_seconds_u32
    )]
    pub grace: u32,

    /// List what would be stopped, and stop nothing.
    #[arg(long)]
    pub plan: bool,
}

/// How much of a log one call reads.
const LOG_CHUNK_BYTES: u64 = spacedeck::jobs::LOG_FOLLOW_CHUNK_BYTES;

/// Finds the host holding a job's paper trail.
///
/// The search is `spacedeck::ops::lookup_job`, which every face uses and which
/// keeps the hosts' order — so the host that answers for a job is still the
/// first one in the inventory that has it. This copy walked the fleet one host
/// at a time on the theory that the first or second usually answers; the case
/// that theory misses is a switched-off machine early in the inventory, which
/// costs its whole `connect_timeout` before the next is tried.
async fn locate<'h>(
    client: &JobClient<'_>,
    hosts: &'h [Host],
    id: &JobId,
    bounds: spacedeck::ops::ReadBounds,
) -> spacedeck::ops::JobLookup<'h> {
    spacedeck::ops::lookup_job(client, hosts, id, bounds).await
}

fn lookup_unavailable(
    cli: &crate::Cli,
    id: &JobId,
    evidence: &spacedeck::ops::JobLookupEvidence,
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
    evidence: &spacedeck::ops::JobLookupEvidence,
) -> serde_json::Value {
    let error = evidence.unavailable_error(id.as_str());
    let kind = error.kind;
    let classified = CliError::from(error);
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": false,
        "command": command,
        "kind": kind,
        "error": classified.message,
        "lookup": evidence,
    });
    attach_class(&mut body, &classified);
    body
}

fn parse_id(raw: &str) -> Result<JobId, spacedeck::ops::FleetError> {
    JobId::parse(raw).map_err(|error| {
        spacedeck::ops::FleetError::new(spacedeck::ops::FleetErrorKind::Refused, error.to_string())
    })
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
fn whole_id(raw: &str) -> Option<JobId> {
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
fn as_id_prefix(raw: &str) -> Option<String> {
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
async fn resolve_job_id(
    cli: &crate::Cli,
    client: &JobClient<'_>,
    hosts: &[Host],
    raw: &str,
    scope_expression: &str,
    bounds: spacedeck::ops::ReadBounds,
) -> Result<JobId, spacedeck::ops::FleetError> {
    if let Some(id) = JobId::parse(raw).ok().or_else(|| whole_id(raw)) {
        return Ok(id);
    }
    let Some(prefix) = as_id_prefix(raw) else {
        // Text that could not begin any id gets the strict parser's sentence,
        // because it is the same mistake: `../etc` is not a short job id, it
        // is not a job id at all, and a fleet scan for it would find nothing
        // slowly.
        return parse_id(raw);
    };

    let reports = for_each_host(hosts, bounds.concurrency, move |host| async move {
        spacedeck::transport::within(
            &host.name,
            bounds.deadline,
            client.poll_scoped(host, &[], spacedeck::launch::PollScope::All),
        )
        .await
    })
    .await;

    resolve_prefix_matches(cli, hosts, reports, &prefix, scope_expression)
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
    reports: Vec<Result<spacedeck::job::PollReport, JobClientError>>,
    prefix: &str,
    scope_expression: &str,
) -> Result<JobId, spacedeck::ops::FleetError> {
    let mut evidence = spacedeck::ops::JobLookupEvidence {
        queried: hosts.len(),
        ..spacedeck::ops::JobLookupEvidence::default()
    };

    let mut matches: Vec<(String, JobId, JobStatus, Option<String>)> = Vec::new();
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
        for observation in &report.jobs {
            let body = observation
                .id
                .as_str()
                .strip_prefix(JOB_ID_PREFIX)
                .unwrap_or_default();
            if body.starts_with(prefix) {
                matches.push((
                    host.name.clone(),
                    observation.id.clone(),
                    observation.reconcile(&report.boot_id),
                    observation.liveness_error.clone(),
                ));
            }
        }
    }

    if evidence.failed > 0 {
        let id = format!("{JOB_ID_PREFIX}{prefix}");
        let unavailable = evidence.unavailable_error(&id);
        let message = format!(
            "cannot safely resolve job prefix {id} on {scope_expression}: {}; use a complete job id, or retry after every host answers",
            unavailable.message
        );
        let mut error = spacedeck::ops::FleetError::transport(message, unavailable.retryable);
        if let Some(host) = unavailable.host {
            error = error.on_host(host);
        }
        return Err(error);
    }

    // Sorted so an ambiguous prefix lists its candidates oldest first, which
    // is the order the ids themselves are in and the order `jobs` prints.
    matches.sort_by(|a, b| a.1.cmp(&b.1));

    match matches.len() {
        0 => Err(spacedeck::ops::FleetError::not_found(format!(
            "no job on {scope_expression} has an id starting {JOB_ID_PREFIX}{prefix}"
        ))),
        1 => {
            let (host, id, _, _) = matches.remove(0);
            // On stderr, and only for a person: a machine reader gets the
            // whole id in the result and has no use for this, while a person
            // is about to see an id they did not type and should be told it
            // is the one they asked for.
            if !cli.json {
                eprintln!("{JOB_ID_PREFIX}{prefix} is {id} on {host}");
            }
            Ok(id)
        }
        _ => Err(spacedeck::ops::FleetError::refused(ambiguous(
            prefix, &matches,
        ))),
    }
}

/// Adds one failed prefix poll without retaining unbounded remote text.
fn record_prefix_lookup_failure(
    evidence: &mut spacedeck::ops::JobLookupEvidence,
    host: &Host,
    error: JobClientError,
) {
    evidence.failed = evidence.failed.saturating_add(1);
    if evidence.failures.len() >= spacedeck::ops::MAX_JOB_LOOKUP_FAILURES {
        evidence.omitted_failures = evidence.omitted_failures.saturating_add(1);
        return;
    }

    let (retryable, mut message) = match error {
        JobClientError::Transport(error) => (error.is_retryable(), error.to_string()),
        error => (false, error.to_string()),
    };
    let truncated = truncate_lookup_failure_message(&mut message);
    evidence.failures.push(spacedeck::ops::JobLookupFailure {
        host: host.name.clone(),
        kind: spacedeck::ops::FleetErrorKind::Transport,
        retryable,
        message,
        truncated,
    });
}

/// Truncates one prefix lookup diagnostic at the shared byte ceiling.
fn truncate_lookup_failure_message(message: &mut String) -> bool {
    let ceiling = spacedeck::ops::MAX_JOB_LOOKUP_FAILURE_MESSAGE_BYTES;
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
fn ambiguous(prefix: &str, matches: &[(String, JobId, JobStatus, Option<String>)]) -> String {
    use std::fmt::Write as _;

    /// How many candidates are worth showing before the count says the rest.
    const SHOWN: usize = 8;

    let width = matches
        .iter()
        .take(SHOWN)
        .map(|(host, _, _, _)| host.len())
        .max()
        .unwrap_or(0);
    let mut message = format!("{JOB_ID_PREFIX}{prefix} names {} jobs:", matches.len());
    for (host, id, status, liveness_error) in matches.iter().take(SHOWN) {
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

/// Reports a drain that could not continue, with the exit code its stage
/// deserves.
///
/// CLI reference's exit table and `docs/automation.md` both give 2 the meaning "nothing
/// was executed", which is what an agent reads before deciding whether a retry
/// is free. A transport failure that arrives after three jobs are on hosts has
/// executed something, so it exits 3 — and the message still goes out on the
/// channel the verb was speaking on.
fn drain_failure(
    cli: &crate::Cli,
    command: &str,
    observer: &Printer,
    error: &spacedeck::jobs::JobClientError,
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
fn drain_failure_classified(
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
        attach_run_id(&mut body, observer.run_id.as_deref());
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
fn submission_error_is_indeterminate(error: &spacedeck::jobs::JobClientError) -> bool {
    match error {
        spacedeck::jobs::JobClientError::LaunchIndeterminate { .. }
        | spacedeck::jobs::JobClientError::GangCleanupUnresolved { .. }
        | spacedeck::jobs::JobClientError::TenantLeaseIndeterminate { .. }
        | spacedeck::jobs::JobClientError::TokenAuthorityUnavailable { .. }
        | spacedeck::jobs::JobClientError::TokenProtocol { .. }
        | spacedeck::jobs::JobClientError::SubmissionRecordProtocol { .. }
        | spacedeck::jobs::JobClientError::SubmissionRecordUnavailable { .. }
        | spacedeck::jobs::JobClientError::SubmissionRecordConflict { .. }
        | spacedeck::jobs::JobClientError::PartialGangLaunch { .. }
        | spacedeck::jobs::JobClientError::AcknowledgedRunProgress { .. }
        | spacedeck::jobs::JobClientError::Transport(
            spacedeck::transport::TransportError::TimedOut { .. },
        ) => true,
        spacedeck::jobs::JobClientError::RemoteFailed { exit, stderr, .. } => {
            *exit < 0 || stderr.contains("response exceeded the output ceiling")
        }
        _ => false,
    }
}

/// Whether a shared submit error leaves target state unknown.
fn submit_error_is_indeterminate(error: &spacedeck::schedule::SubmitError) -> bool {
    match error {
        spacedeck::schedule::SubmitError::Client(error) => submission_error_is_indeterminate(error),
        spacedeck::schedule::SubmitError::ManifestStoreIndeterminate { .. }
        | spacedeck::schedule::SubmitError::TokenExecutionUnknown { .. }
        | spacedeck::schedule::SubmitError::PreLaunchHook { .. }
        | spacedeck::schedule::SubmitError::RunProgressUnknown { .. } => true,
        spacedeck::schedule::SubmitError::RunCoordinationRequired
        | spacedeck::schedule::SubmitError::RunSelection(_)
        | spacedeck::schedule::SubmitError::RunIdNotSelectable
        | spacedeck::schedule::SubmitError::RunCapIncrease { .. }
        | spacedeck::schedule::SubmitError::ManifestStore { .. }
        | spacedeck::schedule::SubmitError::TokenPending { .. }
        | spacedeck::schedule::SubmitError::TokenConflict { .. }
        | spacedeck::schedule::SubmitError::GangAdmission(_)
        | spacedeck::schedule::SubmitError::GangReservationRefused
        | spacedeck::schedule::SubmitError::Fingerprint(_) => false,
    }
}

/// Whether an error returned while asking a target to cancel is ambiguous.
///
/// A timeout or a target-side non-zero response can happen after the controller
/// received SIGTERM. The process group may therefore be stopping even though
/// this client has no result line. Transport failures that prove the command
/// never started remain ordinary errors.
fn cancel_error_is_indeterminate(error: &spacedeck::jobs::JobClientError) -> bool {
    match error {
        spacedeck::jobs::JobClientError::Transport(
            spacedeck::transport::TransportError::TimedOut { .. },
        ) => true,
        spacedeck::jobs::JobClientError::RemoteFailed { operation, .. }
            if operation == "cancel" =>
        {
            true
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
fn failure_summary(
    command: &str,
    error: &CliError,
    placed_before_failure: bool,
    indeterminate: bool,
) -> serde_json::Value {
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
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
fn attach_class(body: &mut serde_json::Value, error: &CliError) {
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

/// Prints a drain's progress as it happens.
struct Printer {
    json: bool,
    /// Durable manifest lineage, when this is a coordinated submission.
    run_id: Option<String>,
    /// How many jobs this drain has placed on a host.
    ///
    /// The exit code depends on it. The CLI spec's table gives 2 to "nothing was
    /// executed", which is the promise `docs/automation.md` makes to callers
    /// deciding whether a retry is safe; a drain that dies after placing three
    /// jobs has executed something, so its failure is never 2.
    placed: std::sync::atomic::AtomicUsize,
}

impl Printer {
    /// Whether anything reached a host during this drain.
    fn anything_placed(&self) -> bool {
        self.placed.load(std::sync::atomic::Ordering::Relaxed) > 0
    }

    /// The exit code for a drain that failed outright, given the class the
    /// typed error carries on its own.
    ///
    /// Jobs already on hosts make the failure partial (1): they run on. With
    /// nothing placed the error speaks for itself — a transport failure is 3,
    /// a refusal 2 — except that a `submit` has claimed its token and stored
    /// its manifest by the time a drain starts, so [`Printer::after_claim`]
    /// turns 2 into 3 there.
    fn failure_code(&self, error_exit: ExitCode) -> ExitCode {
        if self.anything_placed() {
            ExitCode::PartialFailure
        } else {
            error_exit
        }
    }

    /// [`Printer::failure_code`] for a submit whose claim has already run:
    /// never [`ExitCode::Usage`], because something was executed.
    fn after_claim(&self, error_exit: ExitCode) -> ExitCode {
        match self.failure_code(error_exit) {
            ExitCode::Usage => ExitCode::TotalFailure,
            code => code,
        }
    }
}

impl DrainObserver for Printer {
    fn held(&self, reason: &str) {
        if self.json {
            let mut body = serde_json::json!({"schema": spacedeck::contract::SCHEMA, "type": "held", "reason": reason});
            attach_run_id(&mut body, self.run_id.as_deref());
            println!("{body}");
        } else {
            eprintln!("held: {reason}");
        }
    }

    fn waiting(&self, index: usize, reason: &str) {
        if self.json {
            let mut body = serde_json::json!({"schema": spacedeck::contract::SCHEMA, "type": "waiting", "index": index, "reason": reason});
            attach_run_id(&mut body, self.run_id.as_deref());
            println!("{body}");
        } else {
            eprintln!("waiting [{index}]: {reason}");
        }
    }

    fn placed(&self, outcome: &JobOutcome) {
        self.placed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.json {
            let mut body = serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "job_placed",
                "job_id": outcome.id,
                "host": outcome.host,
                "tag": outcome.tag,
            });
            attach_run_id(&mut body, self.run_id.as_deref());
            println!("{body}");
        } else {
            eprintln!(
                "placed  {}  {}  {}",
                outcome.id,
                outcome.host,
                outcome.tag.as_deref().unwrap_or("-")
            );
        }
    }

    fn finished(&self, outcome: &JobOutcome) {
        if self.json {
            let mut body = serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "job_finished",
                "job_id": outcome.id,
                "host": outcome.host,
                "tag": outcome.tag,
                "status": outcome.status.to_string(),
            });
            attach_run_id(&mut body, self.run_id.as_deref());
            println!("{body}");
        } else {
            eprintln!(
                "done    {}  {}  {}",
                outcome.id, outcome.host, outcome.status
            );
        }
    }
}

/// Adds the coordinated lineage to successful output without changing legacy
/// command shapes that do not have one.
fn attach_run_id(body: &mut serde_json::Value, run_id: Option<&str>) {
    if let (Some(run_id), Some(map)) = (run_id, body.as_object_mut()) {
        map.insert("run_id".to_owned(), serde_json::json!(run_id));
    }
}

/// The observer a drain gets: the printer, wrapped by the core recorder that
/// writes the explicitly selected ledger and fires `job_done`.
fn recorder<'a>(
    printer: &'a Printer,
    ledger: Option<spacedeck::ledger::Ledger>,
    manifest: &str,
    config: &spacedeck::Config,
    warn: &'a (dyn Fn(&str) + Send + Sync),
) -> spacedeck::schedule::Recorder<'a> {
    spacedeck::schedule::Recorder::for_manifest(manifest)
        .with_ledger(ledger)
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
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
    config: &spacedeck::Config,
    inventory: &[Host],
) -> Result<(ExitCode, Placement), CliError> {
    let text = read_manifest(&args.manifest)?;
    let axes = parse_axis_overrides(&args.set)?;

    // Read, override, expand, resolve and dispatch by kind — all in core.
    // A gang stays a gang all the way to target-side admission; it
    // never reaches the matrix expander or this face's old launch path.
    //
    // The core carries a resolver failure as its sentence only, which this
    // face used to classify as `invalid_host_set` whatever the resolver had
    // said — so `%gpu matched no hosts` was `matched_nothing` on `run` and
    // `invalid_host_set` on `submit` (one code per refusal). The
    // resolver's own classified error is kept here and used when the
    // sentence the core returns is that one.
    let resolver_error = std::cell::RefCell::new(None::<CliError>);
    let remembering = |expression: &str| {
        hosts_for(expression).map_err(|error| {
            let message = error.message.clone();
            *resolver_error.borrow_mut() = Some(error);
            message
        })
    };
    let prepared = spacedeck::schedule::prepare_submission_with(
        &text,
        args.on.as_deref(),
        &axes,
        args.max_parallel,
        &config.limits,
        &remembering,
    )
    .map_err(|e| match (&e, resolver_error.take()) {
        (spacedeck::schedule::PrepareError::Hosts(message), Some(original))
            if message.contains(&original.message) && original.code.is_some() =>
        {
            CliError {
                message: prepare_message(&args.manifest, &e),
                ..original
            }
        }
        _ => classify_prepare(&args.manifest, &e),
    })?;

    let placement = Placement::of(prepared.manifest().manifest.on.as_str(), prepared.hosts());
    let mut options = submit_options(config, args.token.clone(), args.allow_degraded, args.drain);
    let run_id = spacedeck::schedule::submission_run_id(&prepared, &options)
        .map_err(|error| classify_submit(&error))?;
    options.run_id = Some(run_id.clone());
    if args.plan {
        plan_submission(cli, &prepared, config, &run_id).await?;
        return Ok((ExitCode::Success, placement));
    }

    let authority = config.token_authority.as_ref().ok_or_else(|| {
        classify_submit(&spacedeck::schedule::SubmitError::RunCoordinationRequired)
    })?;

    let transport = crate::transport_for(cli)?;
    let client = JobClient::with_authority(&transport, authority.clone());
    let context = SubmitContext {
        cli,
        args,
        hosts_for,
        config,
        inventory,
        ledger: spacedeck::ledger::Ledger::discover(),
    };

    match &prepared {
        spacedeck::schedule::PreparedSubmission::Matrix(matrix) => {
            Box::pin(submit_matrix(
                &context, matrix, &prepared, &client, &options, authority, &run_id,
            ))
            .await
        }
        spacedeck::schedule::PreparedSubmission::Gang(gang) => {
            submit_gang_shared(
                &context, gang, &prepared, &client, &options, authority, &run_id,
            )
            .await
        }
    }
}

/// Plans either manifest kind through the same preparation seam as execution.
///
/// Ordinary matrix planning is local; disk/session policies sample current
/// capacity and telemetry. Gang planning asks current occupancy because a
/// declared slot count cannot prove an all-or-nothing admission.
async fn plan_submission(
    cli: &crate::Cli,
    prepared: &spacedeck::schedule::PreparedSubmission,
    config: &spacedeck::Config,
    run_id: &spacedeck::run::RunId,
) -> Result<(), CliError> {
    match prepared {
        spacedeck::schedule::PreparedSubmission::Matrix(prepared) => {
            let policy_plan = if prepared.manifest.manifest.policy().is_active() {
                let transport = crate::transport_for(cli)?;
                let client = JobClient::new(&transport);
                Some(matrix_policy_plan(&client, prepared, config).await)
            } else {
                None
            };
            plan(
                cli.json,
                &prepared.manifest,
                &prepared.planned,
                &prepared.hosts,
                &prepared.expression,
                config,
                run_id.as_str(),
                policy_plan.as_ref(),
            )?;
        }
        spacedeck::schedule::PreparedSubmission::Gang(prepared) => {
            let transport = crate::transport_for(cli)?;
            let client = JobClient::new(&transport);
            let (candidates, unreachable, capacity_policies) =
                gang_candidates(&client, &prepared.hosts, config.defaults.max_concurrent).await;
            let constrained = |expression: &str, host: &Host| {
                prepared
                    .host_sets
                    .get(expression)
                    .is_some_and(|names| names.contains(&host.name))
            };
            let admission = prepared
                .plan
                .admit_with_limits(
                    &candidates,
                    &constrained,
                    &prepared.limits,
                    Some(prepared.max_parallel),
                )
                .map_err(|error| {
                    admission_failure(&error.to_string(), &unreachable, prepared.hosts.len())
                })?;
            warn_about_unreachable(cli, &unreachable);
            show_admission(
                cli,
                &prepared.manifest,
                &prepared.plan,
                &admission,
                Some(&capacity_policies),
                true,
                Some(run_id.as_str()),
            )?;
        }
    }
    Ok(())
}

/// Reports idempotency and retention warnings after a matrix claim.
fn report_manifest_storage(
    cli: &crate::Cli,
    stored_on: Option<&str>,
    prune_failed: &[spacedeck::schedule::PruneFailure],
) {
    if stored_on.is_none() && !cli.json {
        eprintln!(
            "spacedeck: could not store the manifest on any host; `resume` will need the file"
        );
    }
    for failure in prune_failed {
        // stderr, so a `--json` consumer's stdout keeps exactly the shape its
        // schema promises.
        eprintln!(
            "warning: could not prune finished job directories on {}: {}",
            failure.host, failure.error
        );
    }
}

/// Executes an ordinary matrix after preparation.
///
/// The claim/store half remains separate so `sync_before` runs after the
/// recoverable manifest is published and a replay runs no hook or launch.
async fn submit_matrix(
    context: &SubmitContext<'_>,
    prepared: &spacedeck::schedule::Prepared,
    submission: &spacedeck::schedule::PreparedSubmission,
    client: &JobClient<'_>,
    options: &spacedeck::schedule::SubmitOptions,
    authority: &spacedeck::token::TokenAuthority,
    run_id: &spacedeck::run::RunId,
) -> Result<(ExitCode, Placement), CliError> {
    let printer = Printer {
        json: context.cli.json,
        run_id: Some(run_id.as_str().to_owned()),
        placed: std::sync::atomic::AtomicUsize::new(0),
    };
    let observer = recorder(
        &printer,
        context.ledger.clone(),
        &prepared.manifest.manifest.name,
        context.config,
        &warn_to_stderr,
    );
    let submitted = Box::pin(drain_until_interrupted(
        spacedeck::schedule::submit_prepared_with_run_authority_and_hook(
            client,
            submission,
            options,
            authority,
            context.inventory,
            &observer,
            || async {
                run_sync_hooks(
                    context.cli,
                    context.config,
                    context.hosts_for,
                    &prepared.manifest.manifest.sync_before,
                    "sync_before",
                    true,
                )
                .await
                .map_err(|error| spacedeck::schedule::SubmitError::PreLaunchHook {
                    detail: error.message,
                })
            },
        ),
    ))
    .await;
    let code = match submitted {
        None => interrupted(
            context.cli,
            "submit",
            &printer,
            &prepared.manifest.manifest.name,
        ),
        Some(Err(error)) => report_matrix_submit_failure(context.cli, &printer, &error),
        Some(Ok(submitted)) => {
            if submitted.run_id != *run_id {
                return Err(CliError::total_failure(
                    "coordinated submit returned a different run identity than its plan",
                )
                .with_code(ErrorCode::Internal));
            }
            match submitted.outcome {
                spacedeck::schedule::SubmittedSubmission::AlreadyDone { owner } => {
                    report_idempotent(
                        context.cli,
                        context.args.token.as_deref().unwrap_or_default(),
                        &owner,
                        Some(submitted.run_id.as_str()),
                    );
                    ExitCode::Success
                }
                spacedeck::schedule::SubmittedSubmission::Matrix(report) => {
                    report_manifest_storage(
                        context.cli,
                        report.stored_on.as_deref(),
                        &report.prune_failed,
                    );
                    summarise(
                        context.cli.json,
                        "submit",
                        &report.report,
                        prepared.planned.len(),
                        &prune_failed_names(&report.prune_failed),
                        Some(submitted.run_id.as_str()),
                    );
                    after_the_drain(context, prepared, context.args.drain).await;
                    drain_exit_code(&report.report)
                }
                spacedeck::schedule::SubmittedSubmission::Gang(_) => {
                    return Err(CliError::total_failure(
                        "core returned a gang result for a matrix manifest; refusing to interpret it",
                    )
                    .with_code(ErrorCode::Internal));
                }
            }
        }
    };
    Ok((code, Placement::of(&prepared.expression, &prepared.hosts)))
}

fn report_matrix_submit_failure(
    cli: &crate::Cli,
    printer: &Printer,
    error: &spacedeck::schedule::SubmitError,
) -> ExitCode {
    if let spacedeck::schedule::SubmitError::Client(error) = error {
        return drain_failure(cli, "submit", printer, error, true);
    }
    let indeterminate = submit_error_is_indeterminate(error);
    let classified = classify_submit(error);
    if cli.json {
        let mut body = failure_summary(
            "submit",
            &classified,
            printer.anything_placed(),
            indeterminate,
        );
        attach_run_id(&mut body, printer.run_id.as_deref());
        println!("{body}");
    } else {
        if let Some(run_id) = printer.run_id.as_deref() {
            eprintln!("run {run_id}");
        }
        eprintln!("spacedeck: {error}");
        if indeterminate {
            eprintln!(
                "  execution or durable progress may differ; reconcile target state before retrying"
            );
        }
    }
    if indeterminate {
        ExitCode::TotalFailure
    } else {
        // A token refusal comes back before the claim and is the one exit 2
        // this seam still has; anything after the claim executed something.
        printer.failure_code(classified.exit)
    }
}

/// The `sync_after` half of a submit, which only a `--drain` can reach.
async fn after_the_drain(
    context: &SubmitContext<'_>,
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
        if let Err(error) = run_sync_hooks(
            context.cli,
            context.config,
            context.hosts_for,
            hooks,
            "sync_after",
            false,
        )
        .await
        {
            eprintln!("spacedeck: sync_after: {error}");
        }
    } else if !hooks.is_empty() && !context.cli.json {
        // Said rather than left to be noticed. `sync_after` fires when the last
        // job reaches a terminal state, and this path returns with the queue
        // live, so it cannot fire here — but a manifest that declares one was
        // written by somebody expecting their results to be fetched.
        eprintln!(
            "  sync_after ({}) runs when the queue finishes: `submit --drain`, or `resume`",
            hooks.join(", ")
        );
    }
}

/// Executes a gang through the shared core submission seam.
///
/// The core owns token claiming, manifest publication, caps-aware admission,
/// stable per-rank ids and launch/unwind. The CLI keeps only hooks, output and
/// optional client-attached supervision here.
async fn submit_gang_shared(
    context: &SubmitContext<'_>,
    prepared: &spacedeck::schedule::PreparedGang,
    submission: &spacedeck::schedule::PreparedSubmission,
    client: &JobClient<'_>,
    options: &spacedeck::schedule::SubmitOptions,
    authority: &spacedeck::token::TokenAuthority,
    run_id: &spacedeck::run::RunId,
) -> Result<(ExitCode, Placement), CliError> {
    let observer = GangObserver::default();
    let submitted = spacedeck::schedule::submit_prepared_with_run_authority_and_hook(
        client,
        submission,
        options,
        authority,
        context.inventory,
        &observer,
        || gang_before_launch(context, prepared),
    )
    .await;
    let submitted = match submitted {
        Ok(submitted) => submitted,
        Err(error) => {
            return Ok(report_gang_failure(
                context,
                prepared,
                &observer,
                run_id.as_str(),
                &error,
            ));
        }
    };

    if submitted.run_id != *run_id {
        return Err(CliError::total_failure(
            "coordinated submit returned a different run identity than its plan",
        )
        .with_code(ErrorCode::Internal));
    }
    match submitted.outcome {
        spacedeck::schedule::SubmittedSubmission::AlreadyDone { owner } => {
            report_idempotent(
                context.cli,
                context.args.token.as_deref().unwrap_or_default(),
                &owner,
                Some(submitted.run_id.as_str()),
            );
            Ok((
                ExitCode::Success,
                Placement::of(&prepared.expression, &prepared.hosts),
            ))
        }
        // The claim has run by now, so this is never "nothing was executed".
        spacedeck::schedule::SubmittedSubmission::Matrix(_) => Err(CliError::total_failure(
            "core returned a matrix result for a gang manifest; refusing to interpret it",
        )
        .with_code(ErrorCode::Internal)),
        spacedeck::schedule::SubmittedSubmission::Gang(report) => {
            finish_gang_submission(context, prepared, *report, authority, &submitted.run_id).await
        }
    }
}

/// Runs the pre-launch sync hook with the scheduler's error boundary.
async fn gang_before_launch(
    context: &SubmitContext<'_>,
    prepared: &spacedeck::schedule::PreparedGang,
) -> Result<(), spacedeck::schedule::SubmitError> {
    run_sync_hooks(
        context.cli,
        context.config,
        context.hosts_for,
        &prepared.manifest.manifest.sync_before,
        "sync_before",
        true,
    )
    .await
    .map_err(|error| spacedeck::schedule::SubmitError::PreLaunchHook {
        detail: error.message,
    })
}

/// Converts a failed gang submission into the CLI's stable exit/report shape.
fn report_gang_failure(
    context: &SubmitContext<'_>,
    prepared: &spacedeck::schedule::PreparedGang,
    observer: &GangObserver,
    run_id: &str,
    error: &spacedeck::schedule::SubmitError,
) -> (ExitCode, Placement) {
    let indeterminate = submit_error_is_indeterminate(error);
    let placed = observer.anything_placed();
    let classified = classify_submit(error);
    let code = if indeterminate || placed {
        // A gang is all-or-nothing: a rank that was placed is unwound by the
        // core before this reports, so a failure with ranks placed is total.
        ExitCode::TotalFailure
    } else {
        // Before the claim the error's own class stands (a token refusal is
        // exit 2); after it, something was executed and 2 is never true.
        classified.exit
    };
    if context.cli.json {
        let mut body = failure_summary("submit", &classified, placed, indeterminate);
        if let Some(map) = body.as_object_mut() {
            map.insert("kind".to_owned(), serde_json::json!("gang"));
            map.insert("run_id".to_owned(), serde_json::json!(run_id));
        }
        println!("{body}");
    } else {
        eprintln!("run {run_id}");
        eprintln!("spacedeck: {error}");
        if indeterminate {
            eprintln!(
                "  execution or durable progress may differ; reconcile target state before retrying"
            );
        }
    }
    (code, Placement::of(&prepared.expression, &prepared.hosts))
}

/// Presents a successful gang admission and optionally supervises its ranks.
async fn finish_gang_submission(
    context: &SubmitContext<'_>,
    prepared: &spacedeck::schedule::PreparedGang,
    report: spacedeck::schedule::GangSubmitReport,
    authority: &spacedeck::token::TokenAuthority,
    run_id: &spacedeck::run::RunId,
) -> Result<(ExitCode, Placement), CliError> {
    show_admission(
        context.cli,
        &prepared.manifest,
        &prepared.plan,
        &report.admission,
        None,
        false,
        Some(run_id.as_str()),
    )?;
    warn_prune_failures(&report.prune_failed);

    if context.cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "submit",
                "kind": "gang",
                "gang": prepared.manifest.manifest.name,
                "run_id": run_id.as_str(),
                "launched": report.launched.iter().map(|(rank, host, id)| serde_json::json!({
                    "rank": rank, "host": host, "job_id": id,
                })).collect::<Vec<_>>(),
                "supervised": context.args.drain,
                "note": if prepared.plan.on_worker_exit == spacedeck::gang::OnWorkerExit::Kill && !context.args.drain {
                    "on_worker_exit = \"kill\" needs a live client; run `spacedeck watch` or this gang is unsupervised"
                } else {
                    ""
                },
            })
        );
    } else {
        // The rank rows are the gang's only human result; the supervision
        // warning below is guidance for what to do next.
        for (rank, host, id) in &report.launched {
            println!("placed  rank {rank}  {host}  {id}");
        }
        if prepared.plan.on_worker_exit == spacedeck::gang::OnWorkerExit::Kill
            && !context.args.drain
        {
            eprintln!(
                "warning: on_worker_exit = \"kill\" needs a live client to enforce it. \
                 This gang is unsupervised until someone runs `spacedeck watch {}`.",
                prepared.manifest.manifest.name
            );
        }
    }

    let code = if context.args.drain {
        supervise_gang(
            context,
            &prepared.manifest,
            &prepared.hosts,
            authority,
            run_id,
        )
        .await?
    } else {
        ExitCode::Success
    };
    Ok((code, Placement::of(&prepared.expression, &prepared.hosts)))
}

/// Tracks gang rank placement without changing the gang's output shape.
#[derive(Default)]
struct GangObserver {
    placed: std::sync::atomic::AtomicUsize,
}

impl GangObserver {
    fn placed_count(&self) -> usize {
        self.placed.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn anything_placed(&self) -> bool {
        self.placed_count() > 0
    }
}

impl DrainObserver for GangObserver {
    fn placed(&self, _outcome: &JobOutcome) {
        self.placed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

fn warn_prune_failures(failures: &[spacedeck::schedule::PruneFailure]) {
    for failure in failures {
        eprintln!(
            "warning: could not prune finished job directories on {}: {}",
            failure.host, failure.error
        );
    }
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
async fn drain_until_interrupted<T, E>(
    drain: impl std::future::Future<Output = Result<T, E>>,
) -> Option<Result<T, E>> {
    tokio::select! {
        report = drain => Some(report),
        _ = tokio::signal::ctrl_c() => None,
    }
}

/// What an interrupted drain says on the way out.
///
/// The count records placements observed before interruption. An in-flight
/// target acknowledgement can precede its observer callback, so resume must
/// reconcile durable state rather than infer remaining work from this count.
/// Under the design, interruption is exit 4 rather than an unconfirmed total refusal.
fn interrupted(cli: &crate::Cli, verb: &str, printer: &Printer, manifest: &str) -> ExitCode {
    let placed = printer.placed.load(std::sync::atomic::Ordering::Relaxed);
    if cli.json {
        let mut body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": false,
            "command": verb,
            "type": "summary",
            "interrupted": true,
            "placed": placed,
            "manifest": manifest,
        });
        attach_run_id(&mut body, printer.run_id.as_deref());
        println!("{body}");
    } else {
        if let Some(run_id) = printer.run_id.as_deref() {
            println!("run {run_id}");
        }
        // The count is the returned outcome; the resume command is guidance.
        println!("interrupted: {placed} job(s) were placed and are still running");
        eprintln!("  `spacedeck resume {manifest}` picks the queue up");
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
        run_id: None,
        allow_degraded,
        drain_to_completion,
        retention_days: config.defaults.job_retention_days,
        concurrency: config.defaults.max_concurrent,
        env_passthrough: config.defaults.env_passthrough.clone(),
        max_tenants: Some(config.limits.max_tenants),
        sampler: Some(std::sync::Arc::new(
            spacedeck::telemetry::Sampler::new(config.defaults.sampler_ttl)
                .with_deadline(config.defaults.telemetry_timeout)
                .with_ring(
                    spacedeck::ring::Ring::discover(config.defaults.ring_samples)
                        .map(|ring| ring.with_sampled_by("cli")),
                )
                .with_blocking_admission(crate::blocking_reads().clone()),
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
fn report_idempotent(cli: &crate::Cli, token: &str, owner: &str, run_id: Option<&str>) {
    if cli.json {
        let mut body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "submit",
            "idempotent": true,
            "token": token,
            "owner": owner,
        });
        attach_run_id(&mut body, run_id);
        println!("{body}");
    } else {
        if let Some(run_id) = run_id {
            println!("run {run_id}");
        }
        println!("token {token} was already used by {owner}; nothing submitted");
    }
}

/// Prints the jobs a resume found already on the fleet.
///
/// Its own function only because `resume` reached the line limit; the listing
/// is what makes a resume readable — it says what it is *not* going to do.
fn print_already_placed(
    existing: &[(String, spacedeck::job::JobMeta, spacedeck::job::JobStatus)],
    liveness_errors: &std::collections::BTreeMap<(String, JobId), String>,
) {
    for (host, meta, status) in existing {
        println!(
            "  have  {}  {host:<12}  {status}  {}",
            meta.job_id,
            meta.tag.as_deref().unwrap_or("-")
        );
        if let Some(error) = liveness_errors.get(&(host.clone(), meta.job_id.clone())) {
            println!("        liveness unknown: {error}");
        }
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

/// Shared inputs for the two submission kinds.
///
/// Keeping the face inputs together makes the matrix and gang execution seams
/// explicit without letting either seam grow a long positional argument list.
struct SubmitContext<'a> {
    cli: &'a crate::Cli,
    args: &'a SubmitArgs,
    hosts_for: &'a dyn Fn(&str) -> Result<Vec<Host>, CliError>,
    config: &'a spacedeck::Config,
    inventory: &'a [Host],
    ledger: Option<spacedeck::ledger::Ledger>,
}

/// Shared inputs for coordinated and inspection-only resume paths.
struct ResumeContext<'a, 'client> {
    cli: &'a crate::Cli,
    args: &'a ResumeArgs,
    client: &'a JobClient<'client>,
    config: &'a spacedeck::Config,
    inventory: &'a [Host],
    hosts_for: &'a (dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
}

/// A resolver as the core's preparation seams take it: the sentence alone.
///
/// The core resolves host sets through `Result<Vec<Host>, String>` and wraps
/// the sentence in its own `PrepareError::Hosts`, which this face classifies
/// as `invalid_host_set` before anything runs; the code and host the resolver
/// carried are kept on every path that stays in this module.
#[cfg(test)]
fn core_resolver(
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> impl Fn(&str) -> Result<Vec<Host>, String> + '_ {
    move |expression| hosts_for(expression).map_err(|error| error.message)
}

/// Runs `task` against every host, with a bound on how many are in flight.
///
/// Re-exported from the core so the CLI and the server share one fan-out. It
/// used to live here, which is why the server never got it.
pub(crate) use spacedeck::fanout::for_each_host;

/// Classifies a failed command-preview render as invalid manifest input.
fn preview_error(error: &spacedeck::manifest::ManifestError) -> CliError {
    CliError::classified(
        format!("cannot render manifest command preview: {error}"),
        ErrorCode::InvalidManifest,
    )
}

fn preview_json(preview: &spacedeck::manifest::JobPreview) -> serde_json::Value {
    serde_json::json!(preview)
}

/// Live evidence for a policy matrix plan. Rankings start at the initial cursor.
struct MatrixPolicyPlan {
    rankings: Vec<(usize, Vec<String>)>,
    excluded: Vec<schedule::Exclusion>,
}

async fn matrix_policy_plan(
    client: &JobClient<'_>,
    prepared: &schedule::Prepared,
    config: &spacedeck::Config,
) -> MatrixPolicyPlan {
    let options = submit_options(config, None, false, false);
    let room = schedule::read_placement(client, &prepared.hosts, options.sampler.as_deref()).await;
    let (admitted, mut excluded) =
        schedule::admit(&room, &prepared.manifest.manifest.policy(), |_| None);
    for host in &prepared.hosts {
        if !room
            .iter()
            .any(|candidate| candidate.host.name == host.name)
        {
            excluded.push(schedule::Exclusion {
                host: host.name.clone(),
                reason: "no telemetry sample".to_owned(),
            });
        }
    }
    let rankings = prepared
        .planned
        .iter()
        .map(|job| {
            let mut remaining: Vec<_> = admitted
                .iter()
                .filter(|candidate| {
                    prepared
                        .host_sets
                        .get(&job.on)
                        .is_none_or(|names| names.contains(&candidate.host.name))
                })
                .cloned()
                .collect();
            let mut names = Vec::new();
            while let Some(host) =
                schedule::choose(job, &remaining, &mut 0, prepared.manifest.manifest.prefer)
            {
                names.push(host.name.clone());
                remaining.retain(|candidate| candidate.host.name != host.name);
            }
            (job.index, names)
        })
        .collect();
    MatrixPolicyPlan { rankings, excluded }
}

fn policy_plan_json(manifest: &Manifest, evidence: Option<&MatrixPolicyPlan>) -> serde_json::Value {
    let mut body = serde_json::Map::new();
    if let Some(window) = &manifest.manifest.window {
        let now = jiff::Timestamp::now();
        body.insert(
            "window".to_owned(),
            serde_json::json!({
                "tz": window.tz, "open": window.open, "close": window.close,
                "is_open": window.contains(now).ok(),
                "verdict": window.verdict(now).unwrap_or_else(|error| error.to_string()),
            }),
        );
    }
    if let Some(size) = &manifest.manifest.min_disk_avail {
        body.insert("min_disk_avail".to_owned(), serde_json::json!(size));
    }
    if let Some(unattended) = &manifest.manifest.unattended {
        body.insert("unattended".to_owned(), serde_json::json!(unattended));
    }
    if let Some(evidence) = evidence {
        body.insert(
            "excluded".to_owned(),
            serde_json::json!(
                evidence
                    .excluded
                    .iter()
                    .map(|e| serde_json::json!({"host": e.host, "reason": e.reason}))
                    .collect::<Vec<_>>()
            ),
        );
        body.insert(
            "ranked_candidates".to_owned(),
            serde_json::json!(
                evidence
                    .rankings
                    .iter()
                    .map(|(index, hosts)| serde_json::json!({"index": index, "hosts": hosts}))
                    .collect::<Vec<_>>()
            ),
        );
    }
    serde_json::Value::Object(body)
}

/// The `--plan` envelope for a matrix manifest.
///
/// Split out from the prose form because the two say the same things in two
/// languages and neither is short.
#[allow(clippy::too_many_arguments)]
fn plan_json(
    manifest: &Manifest,
    previews: &[spacedeck::manifest::JobPreview],
    hosts: &[Host],
    expression: &str,
    shell_form: bool,
    unknown: &[&String],
    run_id: &str,
    policy_plan: Option<&MatrixPolicyPlan>,
) {
    let jobs: Vec<_> = previews.iter().map(preview_json).collect();
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": true,
        "command": "submit",
        "plan": true,
        "manifest": manifest.manifest.name,
        "run_id": run_id,
        "run_id_status": "proposed",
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
    });
    if let (Some(body), Some(policy)) = (
        body.as_object_mut(),
        policy_plan_json(manifest, policy_plan).as_object(),
    ) {
        body.extend(policy.clone());
    }
    println!("{body}");
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn plan(
    json: bool,
    manifest: &Manifest,
    planned: &[spacedeck::PlannedJob],
    hosts: &[Host],
    expression: &str,
    config: &spacedeck::Config,
    run_id: &str,
    policy_plan: Option<&MatrixPolicyPlan>,
) -> Result<(), CliError> {
    let previews = spacedeck::manifest::preview_matrix(manifest, planned)
        .map_err(|error| preview_error(&error))?;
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
        plan_json(
            manifest,
            &previews,
            hosts,
            expression,
            shell_form,
            &unknown,
            run_id,
            policy_plan,
        );
        return Ok(());
    }

    println!(
        "manifest {} — {} job(s) on {} candidate host(s) matching {expression}",
        manifest.manifest.name,
        planned.len(),
        hosts.len()
    );
    println!("  proposed run {run_id}");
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
    if !previews.is_empty() {
        println!("  commands:");
        let mut commands = String::new();
        spacedeck::manifest::append_command_previews(&mut commands, &previews);
        print!("{commands}");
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
    if let Some(window) = &manifest.manifest.window {
        println!(
            "  window: {}",
            window
                .verdict(jiff::Timestamp::now())
                .unwrap_or_else(|error| error.to_string())
        );
    }
    if let Some(size) = &manifest.manifest.min_disk_avail {
        println!("  min_disk_avail: {size}");
    }
    if let Some(unattended) = &manifest.manifest.unattended {
        println!("  unattended: idle_hours = {}", unattended.idle_hours);
    }
    if let Some(evidence) = policy_plan {
        for excluded in &evidence.excluded {
            println!("  excluded {}: {}", excluded.host, excluded.reason);
        }
        for (index, names) in &evidence.rankings {
            println!("  ranked [{index}]: {}", names.join(", "));
        }
    }
    match manifest.manifest.prefer {
        Some(spacedeck::Prefer::Coolest) => println!(
            "  prefer: coolest — among equally free hosts, the one whose hottest GPU is \
             coolest; least-loaded where no GPU reports a temperature"
        ),
        Some(prefer) => println!("  prefer: {prefer} — among equally free hosts only"),
        None => {}
    }
    Ok(())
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
    found: &spacedeck::schedule::Resumption,
    run_id: Option<&str>,
) -> Result<(), CliError> {
    let total = found.planned.len();
    let remaining = found.remaining.len();
    let existing = &found.existing;
    let found_on = &found.found_on;
    let covered = total - remaining;

    // This line is the head of a stream when a drain follows it and the whole
    // answer when one does not — `--plan`, or nothing left to place. It carries
    // a `type` in the first case for the same reason the closing summary does:
    // a reader splitting the stream by line needs every line to answer to the
    // same rule.
    let will_drain = !args.plan && remaining > 0;
    if cli.json {
        println!("{}", resume_head_json(args, found, will_drain, run_id)?);
        return Ok(());
    }

    if let Some(run_id) = run_id {
        println!("run {run_id}");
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
    print_already_placed(existing, &found.liveness_errors);
    warn_unread_excluded(&found.unread_excluded);
    if !found.remaining.is_empty() {
        let previews = spacedeck::manifest::preview_matrix(&found.manifest, &found.remaining)
            .map_err(|error| preview_error(&error))?;
        println!("  remaining commands:");
        let mut commands = String::new();
        spacedeck::manifest::append_command_previews(&mut commands, &previews);
        print!("{commands}");
    }
    Ok(())
}

/// The `--json` line `resume` prints before it decides whether to drain.
///
/// `candidates` is where the rest may go, after the narrowing's intersection,
/// and `unread_excluded` the hosts the narrowing left out that did not answer,
/// whose points were not counted. `type` is present only when a drain
/// follows, making the line the head of a stream.
fn resume_head_json(
    args: &ResumeArgs,
    found: &spacedeck::schedule::Resumption,
    will_drain: bool,
    run_id: Option<&str>,
) -> Result<serde_json::Value, CliError> {
    let total = found.planned.len();
    let remaining = found.remaining.len();
    let previews = spacedeck::manifest::preview_matrix(&found.manifest, &found.remaining)
        .map_err(|error| preview_error(&error))?;
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": true,
        "command": "resume",
        "manifest": args.manifest_id,
        "found_on": found.found_on,
        "total": total,
        "already_placed": total - remaining,
        "job_dirs": found.existing.len(),
        "remaining": remaining,
        "plan": args.plan,
        "candidates": found.hosts.iter().map(|host| host.name.as_str()).collect::<Vec<_>>(),
        "unread_excluded": found.unread_excluded,
        "jobs": previews.iter().map(preview_json).collect::<Vec<_>>(),
    });
    if !found.liveness_errors.is_empty() {
        let diagnostics: Vec<_> = found
            .liveness_errors
            .iter()
            .map(|((host, job_id), error)| {
                serde_json::json!({
                    "host": host,
                    "job_id": job_id,
                    "liveness_error": error,
                })
            })
            .collect();
        body["liveness_errors"] = serde_json::json!(diagnostics);
    }
    if will_drain && let Some(map) = body.as_object_mut() {
        map.insert("type".to_owned(), serde_json::json!("manifest"));
    }
    attach_run_id(&mut body, run_id);
    Ok(body)
}

/// Names the hosts a narrowed resume could not read and left out by choice.
///
/// On stderr, like every other warning, and printed even under `--plan`: the
/// points those hosts may still run were not counted, so the operator reading
/// the plan is the one who has to know.
fn warn_unread_excluded(hosts: &[String]) {
    if hosts.is_empty() {
        return;
    }
    eprintln!(
        "warning: {} host(s) outside --on did not answer and were not read: {}. Any point \
         still on them was not counted and may be placed again inside --on.",
        hosts.len(),
        hosts.join(", ")
    );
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
    run_id: Option<&str>,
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
    if !prune_failed.is_empty()
        && let Some(map) = body.as_object_mut()
    {
        map.insert("prune_failed".to_owned(), serde_json::json!(prune_failed));
    }
    attach_run_id(&mut body, run_id);
    body
}

fn summarise(
    json: bool,
    command: &str,
    report: &schedule::DrainReport,
    total: usize,
    prune_failed: &[String],
    run_id: Option<&str>,
) {
    if json {
        let body = summary_body(command, report, total, prune_failed, run_id);
        println!("{body}");
        return;
    }
    if let Some(run_id) = run_id {
        println!("run {run_id}");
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
) -> (Vec<(String, spacedeck::launch::ForeignJob)>, u32) {
    let mut foreign = Vec::new();
    let mut denied = 0u32;
    if !wanted {
        return (foreign, denied);
    }
    let found = for_each_host(hosts, concurrency, move |host| async move {
        spacedeck::transport::within(&host.name, deadline, client.foreign_jobs(host)).await
    })
    .await;
    for (host, result) in hosts.iter().zip(found) {
        match result {
            Ok((jobs, refused)) => {
                denied += refused;
                for job in jobs {
                    foreign.push((host.name.clone(), job));
                }
            }
            // On stderr, like the prune warning, so `--json` stays one
            // document: an unanswered scan must not read as "nobody else runs
            // anything here".
            Err(error) => eprintln!(
                "warning: could not read other users' jobs on {}: {error}",
                host.name
            ),
        }
    }
    (foreign, denied)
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

    let (foreign, denied_total) = foreign_rows(
        client,
        hosts,
        args.all_users,
        concurrency,
        config.defaults.telemetry_timeout,
    )
    .await;

    // A query that succeeded exits 0 whatever the jobs did: otherwise an agent
    // cannot tell "the query failed" from "a job failed", and a payload's own
    // exit code would collide with spacedeck's usage code. A listing that
    // reached no host at all did not succeed.
    let code = if unreachable == hosts.len() && !hosts.is_empty() {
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
                // Some hosts unreachable is still a listing, counted
                // in `summary.unreachable`.
                "ok": code == ExitCode::Success,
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
    rows: &[spacedeck::listing::JobRecord],
    foreign: &[(String, spacedeck::launch::ForeignJob)],
    denied_total: u32,
    unreachable: usize,
    host_count: usize,
) {
    // No host answered, so there is no empty answer to report: "no active
    // jobs" above "4 of 4 host(s) unreachable" asserted something nobody
    // could have observed. The unreachable line below is the whole report.
    let nothing_answered = host_count > 0 && unreachable >= host_count;
    if rows.is_empty() && !nothing_answered {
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
            row.job_id.to_string(),
            row.host,
            row.status.to_string(),
            age_column(row.job_id.age_seconds(now_ms)),
            row.tag.as_deref().unwrap_or("-")
        );
        if let Some(error) = row.liveness_error.as_deref() {
            println!("  liveness unknown: {error}");
        }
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
pub async fn show(
    cli: &crate::Cli,
    args: &JobArgs,
    hosts: &[Host],
    bounds: spacedeck::ops::ReadBounds,
    ring: Option<spacedeck::ring::Ring>,
) -> Result<ExitCode, CliError> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let id = resolve_job_id(cli, &client, hosts, &args.id, &args.on, bounds)
        .await
        .map_err(classify_fleet)?;

    let (host, status, liveness_error) = match locate(&client, hosts, &id, bounds).await {
        spacedeck::ops::JobLookup::Found { location, .. } => {
            (location.host, location.status, location.liveness_error)
        }
        spacedeck::ops::JobLookup::NotFound { .. } => {
            return Err(CliError::not_found(format!(
                "no job {id} on any host matching {}",
                args.on
            )));
        }
        spacedeck::ops::JobLookup::Unavailable { evidence } => {
            return Ok(lookup_unavailable(cli, &id, &evidence));
        }
    };
    // The record and the result line share the lookup's deadline: a
    // host that answered the poll and then stalled is reported unreachable
    // rather than holding the command. Within the deadline a record that
    // cannot be read stays absent and a missing outcome stays empty.
    let reads = async {
        let meta = client.meta(host, &id).await.ok();
        // Everything the supervisor wrote at exit. The architecture says the result line is
        // surfaced here; it was written on the target and read by nobody. The
        // lifecycle journal rides on the same exec, so the found host
        // pays one round trip for all of it and the others pay nothing more.
        let outcome = client.outcome(host, &id).await.unwrap_or_default();
        Ok::<_, JobClientError>((meta, outcome))
    };
    let (meta, outcome) = spacedeck::transport::within(&host.name, bounds.deadline, reads).await?;
    // Historical context is a local read of the answering face's selected
    // ring. Keep it behind the same bounded blocking admission as sampler
    // writes; a diagnostic read must never occupy an async runtime worker or
    // turn a ring failure into a changed job state.
    let telemetry_context = read_telemetry_context(
        ring,
        &host.name,
        outcome.started_at.as_deref(),
        outcome.ended_at.as_deref(),
    )
    .await;

    let detail = JobDetailView {
        id: &id,
        host: &host.name,
        status: &status,
        liveness_error: liveness_error.as_deref(),
        outcome: &outcome,
        meta: meta.as_ref(),
        telemetry_context: Some(&telemetry_context),
    };
    if cli.json {
        println!("{}", detail.json());
    } else {
        for line in detail.text_lines() {
            println!("{line}");
        }
    }
    Ok(ExitCode::Success)
}

/// The tail of the lifecycle journal a `job` answer shows: the end of a job
/// is what a post-mortem asks about, so the order of `cancel_requested`,
/// `term_sent`, `kill_sent`, `killed` is what survives the cut. The same
/// bound the cockpit uses, so the two faces agree on what "the tail" is.
const LIFECYCLE_ROWS: usize = 12;

/// Everything `spacedeck job <id>` has to say about one job, from one host.
///
/// Separate from the printing so a test can pin the answer without a
/// terminal: the JSON body and the text lines are built from the same facts
/// and differ only in shape.
struct JobDetailView<'a> {
    id: &'a JobId,
    host: &'a str,
    status: &'a JobStatus,
    liveness_error: Option<&'a str>,
    outcome: &'a spacedeck::launch::JobOutcomeRecord,
    meta: Option<&'a spacedeck::job::JobMeta>,
    telemetry_context: Option<&'a spacedeck::job_diagnostics::TelemetryContext>,
}

impl JobDetailView<'_> {
    /// The `--json` answer.
    ///
    /// `events` and `events_skipped` are additive and absent when
    /// there is nothing to say, so a job from before the journal existed
    /// serialises exactly as it always did. The names are the server's, so
    /// one reader serves both faces.
    fn json(&self) -> serde_json::Value {
        let mut body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "job",
            "job_id": self.id,
            "host": self.host,
            "status": self.status.to_string(),
            "result_line": self.outcome.result_line,
            "started_at": self.outcome.started_at,
            "ended_at": self.outcome.ended_at,
            "meta": self.meta,
        });
        if let Some(error) = self.liveness_error {
            body["liveness_error"] = serde_json::json!(error);
        }
        let journal = &self.outcome.events;
        if !journal.events.is_empty() {
            body["events"] = serde_json::json!(journal.events);
        }
        if journal.skipped > 0 {
            body["events_skipped"] = serde_json::json!(journal.skipped);
        }
        if let Some(context) = self.telemetry_context {
            body["telemetry_context"] = serde_json::json!(context);
        }
        if let Some(tail) = &self.outcome.stderr_tail {
            body["stderr_tail"] = serde_json::json!(tail);
        }
        if self.outcome.stderr_tail_truncated {
            body["stderr_tail_truncated"] = serde_json::json!(true);
        }
        body
    }

    /// The human answer, one line per fact, the journal last.
    fn text_lines(&self) -> Vec<String> {
        let mut lines = vec![
            format!("job    {}", self.id),
            format!("host   {}", self.host),
            format!("status {}", self.status),
        ];
        if let Some(error) = self.liveness_error {
            lines.push(format!("liveness unknown: {error}"));
        }
        if let Some(started) = &self.outcome.started_at {
            lines.push(format!("began  {started}"));
        }
        if let Some(ended) = &self.outcome.ended_at {
            lines.push(format!("ended  {ended}"));
        }
        if let Some(line) = &self.outcome.result_line {
            // The convention, never the contents: spacedeck does not parse it.
            lines.push(format!("result {line}"));
        }
        if let Some(meta) = self.meta {
            if let Some(tag) = &meta.tag {
                lines.push(format!("tag    {tag}"));
            }
            if let Some(manifest) = &meta.manifest_id {
                lines.push(format!("from   {manifest}"));
            }
            if !meta.axes.is_empty() {
                let axes = meta
                    .axes
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join(" ");
                lines.push(format!("axes   {axes}"));
            }
            lines.push(format!("since  {}", meta.submitted_at));
        }
        lines.extend(lifecycle_lines(&self.outcome.events));
        if let Some(context) = self.telemetry_context {
            lines.extend(context.text_lines());
        }
        if let Some(tail) = &self.outcome.stderr_tail {
            lines.push("stderr tail".to_owned());
            if tail.is_empty() {
                lines.push("  (empty)".to_owned());
            } else {
                lines.extend(tail.lines().map(|line| format!("  {line}")));
            }
            if self.outcome.stderr_tail_truncated {
                lines.push("stderr tail truncated".to_owned());
            }
        }
        lines
    }
}

/// Reads the CLI's selected ring without probing a target for fresh data.
async fn read_telemetry_context(
    ring: Option<spacedeck::ring::Ring>,
    host: &str,
    started_at: Option<&str>,
    ended_at: Option<&str>,
) -> spacedeck::job_diagnostics::TelemetryContext {
    let host = host.to_owned();
    let started_at = started_at.map(str::to_owned);
    let ended_at = ended_at.map(str::to_owned);
    let now_ms = spacedeck::ring::now_unix_ms();
    crate::blocking_reads()
        .run(move || {
            spacedeck::job_diagnostics::from_ring(
                ring.as_ref(),
                &host,
                started_at.as_deref(),
                ended_at.as_deref(),
                now_ms,
                "cli",
            )
        })
        .await
        .unwrap_or_else(|error| {
            spacedeck::job_diagnostics::TelemetryContext::unavailable("cli", error)
        })
}

/// The `events` section of a job detail: a header saying how much
/// there is, then the last [`LIFECYCLE_ROWS`] entries in file order.
///
/// Nothing when the target wrote nothing, so a job from before the journal
/// existed looks as it always did. A schema the writer spelled differently
/// from the one this build knows is shown beside the event rather than hidden.
fn lifecycle_lines(journal: &spacedeck::job::LifecycleJournal) -> Vec<String> {
    use std::fmt::Write as _;

    if journal.events.is_empty() && journal.skipped == 0 {
        return Vec::new();
    }
    let mut lines = Vec::with_capacity(LIFECYCLE_ROWS + 1);
    let mut header = format!("events      {} recorded", journal.events.len());
    if journal.skipped > 0 {
        let _ = write!(header, ", {} unreadable", journal.skipped);
    }
    let hidden = journal.events.len().saturating_sub(LIFECYCLE_ROWS);
    if hidden > 0 {
        let _ = write!(header, ", last {LIFECYCLE_ROWS} shown");
    }
    lines.push(header);
    for event in journal.events.iter().skip(hidden) {
        if event.schema == spacedeck::job::LIFECYCLE_EVENT_SCHEMA {
            lines.push(format!("  {}", event.event));
        } else {
            lines.push(format!("  {} ({})", event.event, event.schema));
        }
    }
    lines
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
/// long-lived channel where supported; this bounds the cost of its polling
/// fallback without interpreting an idle stream as proof of completion.
fn status_worth_reading(progressed: bool) -> bool {
    !progressed
}

/// Build the status fields a log close record needs.
///
/// A log read is a successful query even when the job itself exited non-zero;
/// `tail` and `logs` keep exit 0 for that case. The job state is carried in
/// `status` and `termination`, while the nested summary describes the query's
/// one host. This keeps the long-standing distinction between a failed job and
/// a failed CLI read observable to machines.
fn log_status(
    status: &JobStatus,
    query_ok: bool,
    termination: Option<&str>,
) -> crate::output::JobStatusForOutput {
    let summary = match (query_ok, termination) {
        (true, _) => Summary {
            total: 1,
            ok: 1,
            ..Summary::default()
        },
        (false, Some("cancelled")) => Summary {
            total: 1,
            cancelled: 1,
            ..Summary::default()
        },
        (false, _) => Summary {
            total: 1,
            failed: 1,
            ..Summary::default()
        },
    };
    crate::output::JobStatusForOutput {
        value: status.to_string(),
        terminal: status.is_terminal(),
        summary,
    }
}

/// The output boundary used by log readers.
///
/// Keeping terminal I/O behind this tiny adapter lets the follow state machine
/// be exercised with the same typed records it emits in production. The CLI
/// still owns the default terminal sink; tests can retain every record and
/// assert the reconnect contract without scraping process output.
trait LogSink: Send + Sync {
    fn event(&self, event: &crate::output::LogEvent);
    fn line(&self, text: &str);
    fn diagnostic(&self, text: &str);
}

struct TerminalLogSink;

impl LogSink for TerminalLogSink {
    fn event(&self, event: &crate::output::LogEvent) {
        crate::output::log_event(event);
    }

    fn line(&self, text: &str) {
        print!("{text}");
        let _ = std::io::Write::flush(&mut std::io::stdout());
    }

    fn diagnostic(&self, text: &str) {
        eprintln!("spacedeck: {text}");
    }
}

static TERMINAL_LOG_SINK: TerminalLogSink = TerminalLogSink;

/// The immutable presentation context shared by every log read path.
struct LogView<'a> {
    cli: &'a crate::Cli,
    id: &'a JobId,
    host: &'a Host,
    stream: Stream,
    stderr: bool,
    sink: &'a dyn LogSink,
    /// The single-read deadline each finite log or status read runs
    /// under; zero, the default, is unbounded. The long-lived follow channel
    /// is not a single read and is not covered by it.
    read_deadline: std::time::Duration,
}

impl<'a> LogView<'a> {
    fn new(cli: &'a crate::Cli, id: &'a JobId, host: &'a Host, stderr: bool) -> Self {
        Self::with_sink(cli, id, host, stderr, &TERMINAL_LOG_SINK)
    }

    fn with_sink(
        cli: &'a crate::Cli,
        id: &'a JobId,
        host: &'a Host,
        stderr: bool,
        sink: &'a dyn LogSink,
    ) -> Self {
        Self {
            cli,
            id,
            host,
            stream: if stderr {
                Stream::Stderr
            } else {
                Stream::Stdout
            },
            stderr,
            sink,
            read_deadline: std::time::Duration::ZERO,
        }
    }

    /// The same view with every finite read bounded by `deadline`.
    fn bounded(mut self, deadline: std::time::Duration) -> Self {
        self.read_deadline = deadline;
        self
    }

    /// One log slice from `offset`, under the view's read deadline.
    async fn read_slice(
        &self,
        client: &JobClient<'_>,
        offset: u64,
    ) -> Result<spacedeck::job::LogSlice, JobClientError> {
        let read = client.log(self.host, self.id, self.stderr, offset, LOG_CHUNK_BYTES);
        spacedeck::transport::within(&self.host.name, self.read_deadline, read).await
    }

    /// The job's status, under the view's read deadline.
    async fn read_status(&self, client: &JobClient<'_>) -> Result<JobStatus, JobClientError> {
        let read = client.status(self.host, self.id);
        spacedeck::transport::within(&self.host.name, self.read_deadline, read).await
    }

    /// Emit one closing record. Every JSON read path calls this exactly once.
    fn close(
        &self,
        status: &JobStatus,
        cursor: &LogCursor,
        eof: bool,
        termination: Option<String>,
        error: Option<&CliError>,
    ) {
        if !self.cli.json {
            return;
        }
        let query_ok = error.is_none() && termination.as_deref() != Some("cancelled");
        let status = log_status(status, query_ok, termination.as_deref());
        let mut event = crate::output::LogEvent::summary(
            &self.id.to_string(),
            &self.host.name,
            self.stream,
            query_ok,
            eof,
            &status,
            cursor.offset,
            cursor.generation.unwrap_or_default(),
            termination,
            error.map(|error| error.message.clone()),
        );
        // The class travels with the sentence: the row already names
        // the host, so `code` and `retryable` are what the summary adds.
        if let Some(error) = error {
            event = event.with_class(error);
        }
        self.sink.event(&event);
    }

    /// Tell a machine-readable follower which read path is active.
    fn mode(&self, mode: &str, reason: Option<&str>) {
        if self.cli.json {
            let event =
                crate::output::LogEvent::mode(&self.id.to_string(), &self.host.name, mode, reason);
            self.sink.event(&event);
        } else if let Some(reason) = reason {
            self.sink
                .diagnostic(&format!("log follow mode: {mode} ({reason})"));
        } else {
            self.sink.diagnostic(&format!("log follow mode: {mode}"));
        }
    }

    fn rotated(&self, generation: u64) {
        if self.cli.json {
            let event =
                crate::output::LogEvent::rotated(&self.id.to_string(), &self.host.name, generation);
            self.sink.event(&event);
        } else {
            self.sink
                .diagnostic("the log was trimmed; restarting from the beginning");
        }
    }

    fn line(&self, slice: &spacedeck::job::LogSlice) {
        if self.cli.json {
            let event = crate::output::LogEvent::line(
                &self.id.to_string(),
                &self.host.name,
                self.stream,
                slice.text().into_owned(),
                slice.next_offset,
                slice.generation,
            );
            self.sink.event(&event);
        } else {
            self.sink.line(&slice.text());
        }
    }
}

/// Mutable cursor shared by stream and bounded polling reads.
#[derive(Debug, Clone, Default)]
struct LogCursor {
    offset: u64,
    generation: Option<u64>,
    emitted: bool,
    reached_end: bool,
}

impl LogCursor {
    fn new(offset: u64, json: bool) -> Self {
        Self {
            offset,
            emitted: json,
            ..Self::default()
        }
    }
}

/// Render one record from a long-lived follow stream.
fn render_follow_record(view: &LogView<'_>, record: LogFollowRecord, cursor: &mut LogCursor) {
    let slice = record.slice;
    if cursor.generation.is_some_and(|old| old != slice.generation) {
        view.rotated(slice.generation);
        cursor.emitted = true;
        cursor.offset = 0;
    }
    cursor.generation = Some(slice.generation);
    if !slice.data.is_empty() {
        view.line(&slice);
        cursor.emitted = true;
    }
    cursor.offset = slice.next_offset;
    cursor.reached_end |= record.status.is_terminal() && slice.next_offset >= slice.size;
}

#[derive(Debug, Clone, Copy)]
enum PolledSlice {
    Rotated,
    Stable {
        progressed: bool,
        behind: bool,
        at_end: bool,
    },
}

impl PolledSlice {
    fn rotated(self) -> bool {
        matches!(self, Self::Rotated)
    }

    fn progressed(self) -> bool {
        match self {
            Self::Rotated => false,
            Self::Stable { progressed, .. } => progressed,
        }
    }

    fn behind(self) -> bool {
        match self {
            Self::Rotated => false,
            Self::Stable { behind, .. } => behind,
        }
    }

    fn at_end(self) -> bool {
        match self {
            Self::Rotated => false,
            Self::Stable { at_end, .. } => at_end,
        }
    }
}

/// Render one bounded read, discarding its bytes when a rotation is detected.
fn render_polled_slice(
    view: &LogView<'_>,
    slice: &spacedeck::job::LogSlice,
    cursor: &mut LogCursor,
) -> PolledSlice {
    if cursor.generation.is_some_and(|old| old != slice.generation) {
        view.rotated(slice.generation);
        cursor.emitted = true;
        cursor.offset = 0;
        cursor.generation = Some(slice.generation);
        return PolledSlice::Rotated;
    }
    cursor.generation = Some(slice.generation);
    let progressed = slice.next_offset > cursor.offset;
    if !slice.data.is_empty() {
        view.line(slice);
        cursor.emitted = true;
    }
    cursor.offset = slice.next_offset;
    PolledSlice::Stable {
        progressed,
        behind: progressed && cursor.offset < slice.size,
        at_end: cursor.offset >= slice.size,
    }
}

/// Polling follow used after a long-lived channel is unavailable or lost.
///
/// The cursor and generation come from the stream parser, so a reconnect reads
/// each acknowledged byte at most once and starts from byte zero after a
/// rotation. The status read remains conditional on a quiet slice, preserving
/// the bounded one-log-exec tick cost of the existing fallback.
async fn follow_logs_polling(
    view: &LogView<'_>,
    client: &JobClient<'_>,
    mut status: JobStatus,
    mut cursor: LogCursor,
) -> Result<ExitCode, CliError> {
    // The mode record has already started the JSON stream, even if no log byte
    // has arrived yet. A later read failure therefore closes with a summary.
    loop {
        let slice = match view.read_slice(client, cursor.offset).await {
            Ok(slice) => slice,
            Err(error) => {
                if cursor.emitted {
                    view.close(
                        &status,
                        &cursor,
                        false,
                        Some("error".to_owned()),
                        Some(&CliError::from(error)),
                    );
                    return Ok(ExitCode::TotalFailure);
                }
                return Err(error.into());
            }
        };

        let polled = render_polled_slice(view, &slice, &mut cursor);
        if polled.rotated() {
            continue;
        }

        if status.is_terminal() && !polled.progressed() {
            view.close(
                &status,
                &cursor,
                polled.at_end(),
                Some(status.to_string()),
                None,
            );
            return Ok(ExitCode::Success);
        }
        if polled.behind() {
            continue;
        }
        tokio::select! {
            () = tokio::time::sleep(std::time::Duration::from_millis(500)) => {}
            _ = tokio::signal::ctrl_c() => {
                view.close(&status, &cursor, false, Some("cancelled".to_owned()), None);
                return Ok(ExitCode::Cancelled);
            }
        }
        if status_worth_reading(polled.progressed()) {
            status = view
                .read_status(client)
                .await
                .unwrap_or_else(|_| status.clone());
        }
    }
}

/// Consume a long-lived channel until it ends or the user cancels it.
async fn consume_log_stream(
    view: &LogView<'_>,
    client: &JobClient<'_>,
    status: &mut JobStatus,
    cursor: &mut LogCursor,
) -> Result<Option<LogFollowReport>, JobClientError> {
    let (records, mut incoming) = tokio::sync::mpsc::channel(32);
    let follow = client.log_follow(
        view.host,
        view.id,
        view.stderr,
        cursor.offset,
        LOG_CHUNK_BYTES,
        records,
    );
    tokio::pin!(follow);
    let report = loop {
        tokio::select! {
            result = &mut follow => {
                // The core future drains its transport queue before returning;
                // drain the consumer queue too, so the last frame is rendered
                // before interpreting the channel disposition.
                while let Ok(record) = incoming.try_recv() {
                    *status = record.status.clone();
                    render_follow_record(view, record, cursor);
                }
                break result;
            }
            record = incoming.recv() => {
                let Some(record) = record else {
                    break follow.await;
                };
                *status = record.status.clone();
                render_follow_record(view, record, cursor);
            }
            _ = tokio::signal::ctrl_c() => {
                view.close(status, cursor, false, Some("cancelled".to_owned()), None);
                return Ok(None);
            }
        }
    };
    report.map(Some)
}

/// Prefer the long-lived channel, then resume by offset through polling when
/// the channel is unsupported or disconnected.
async fn follow_logs_stream(
    view: &LogView<'_>,
    client: &JobClient<'_>,
    mut status: JobStatus,
    mut cursor: LogCursor,
) -> Result<ExitCode, CliError> {
    // The mode record itself is part of the stream and keeps all later errors
    // inside the single NDJSON protocol.
    view.mode("streaming", None);
    let report = match consume_log_stream(view, client, &mut status, &mut cursor).await {
        Ok(Some(report)) => report,
        Ok(None) => return Ok(ExitCode::Cancelled),
        Err(error) => {
            if cursor.emitted {
                view.close(
                    &status,
                    &cursor,
                    false,
                    Some("error".to_owned()),
                    Some(&CliError::from(error)),
                );
                return Ok(ExitCode::TotalFailure);
            }
            return Err(error.into());
        }
    };

    match report {
        LogFollowReport {
            end: LogFollowEnd::Terminal(final_status),
            next_offset,
            generation: final_generation,
        } => {
            status = final_status;
            cursor.offset = next_offset;
            cursor.generation = Some(final_generation);
            view.close(
                &status,
                &cursor,
                cursor.reached_end,
                Some(status.to_string()),
                None,
            );
            Ok(ExitCode::Success)
        }
        LogFollowReport {
            end: LogFollowEnd::Disconnected { reason },
            next_offset,
            generation: final_generation,
        } => {
            cursor.offset = next_offset;
            cursor.generation = (final_generation != 0).then_some(final_generation);
            view.mode("polling_fallback", Some(&reason));
            follow_logs_polling(view, client, status, cursor).await
        }
        LogFollowReport {
            end: LogFollowEnd::ConsumerClosed,
            ..
        } => {
            // The receiver is already closed, so no summary can reach the
            // consumer. The core has stopped the transport; reconnecting
            // would only create work nobody can observe.
            Ok(ExitCode::Success)
        }
    }
}

/// Read a finite log, draining the human view and returning one JSON slice.
async fn read_logs(
    view: &LogView<'_>,
    client: &JobClient<'_>,
    status: JobStatus,
    mut cursor: LogCursor,
) -> Result<ExitCode, CliError> {
    loop {
        let slice = match view.read_slice(client, cursor.offset).await {
            Ok(slice) => slice,
            Err(error) => {
                if cursor.emitted {
                    view.close(
                        &status,
                        &cursor,
                        false,
                        Some("error".to_owned()),
                        Some(&CliError::from(error)),
                    );
                    return Ok(ExitCode::TotalFailure);
                }
                return Err(error.into());
            }
        };

        let polled = render_polled_slice(view, &slice, &mut cursor);
        if polled.rotated() {
            continue;
        }
        // JSON keeps the existing one-slice-per-call contract. Humans get the
        // entire finite log, reading another bounded slice only while bytes
        // remain behind the cursor.
        if view.cli.json || !polled.behind() {
            view.close(&status, &cursor, !polled.behind(), None, None);
            break;
        }
    }
    Ok(ExitCode::Success)
}

/// When the job cannot be found, or a read fails.
pub async fn logs(
    cli: &crate::Cli,
    args: &LogArgs,
    hosts: &[Host],
    bounds: spacedeck::ops::ReadBounds,
) -> Result<ExitCode, CliError> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let id = resolve_job_id(cli, &client, hosts, &args.id, &args.on, bounds)
        .await
        .map_err(classify_fleet)?;

    let (host, status) = match locate(&client, hosts, &id, bounds).await {
        spacedeck::ops::JobLookup::Found { location, .. } => (location.host, location.status),
        spacedeck::ops::JobLookup::NotFound { .. } => {
            return Err(CliError::not_found(format!(
                "no job {id} on any host matching {}",
                args.on
            )));
        }
        spacedeck::ops::JobLookup::Unavailable { evidence } => {
            return Ok(lookup_unavailable(cli, &id, &evidence));
        }
    };

    let view = LogView::new(cli, &id, host, args.stderr).bounded(bounds.deadline);
    if args.follow {
        let cursor = LogCursor::new(args.offset, cli.json);
        return follow_logs_stream(&view, &client, status, cursor).await;
    }
    read_logs(&view, &client, status, LogCursor::new(args.offset, false)).await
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

/// Arguments for `sync`.
#[derive(Debug, Args)]
pub struct SyncArgs {
    /// Profile name, as declared under `[sync.<name>]`.
    #[arg(value_name = "PROFILE")]
    pub profile: String,

    /// Host-set expression, overriding the profile's own endpoint.
    #[arg(long, value_name = "SET")]
    pub on: Option<String>,

    /// Show the `rsync --dry-run` invocations, without moving anything.
    ///
    /// A local source that does not exist is named, because the real run
    /// would fail on it.
    #[arg(long)]
    pub plan: bool,

    /// Re-sync whenever a watched source changes. Push profiles only.
    #[arg(long)]
    pub watch: bool,
}

/// Arguments for `copy`.
#[derive(Debug, Args)]
pub struct CopyArgs {
    /// Host-set expression: where the files go. Or the first word, as in
    /// `spacedeck copy @work ./model.bin ~/models`.
    #[arg(long = "on", value_name = "SET")]
    pub on_flag: Option<String>,

    /// The host set unless `--on` named it, then one or more local sources,
    /// then the remote destination directory.
    ///
    /// The last path is the destination, which is `cp` and `scp`'s order and
    /// `rsync`'s: a shape nobody has to look up. One positional list rather
    /// than a set and a list, because the set is optional here: two
    /// positionals would have handed the first source to the set whenever
    /// `--on` was given.
    #[arg(value_names = ["[SET] SRC...", "DEST"], required = true, num_args = 2..)]
    pub words: Vec<String>,

    /// Patterns to skip, as `rsync` spells them.
    #[arg(long, value_name = "PATTERN")]
    pub exclude: Vec<String>,

    /// Show the `rsync --dry-run` invocations, without moving anything.
    ///
    /// A local source that does not exist is named, because the real run
    /// would fail on it.
    #[arg(long)]
    pub plan: bool,

    /// Create missing parents of a remote push destination.
    #[arg(long)]
    pub mkpath: bool,
}

impl CopyArgs {
    /// The host set, and the sources followed by the destination.
    ///
    /// # Errors
    ///
    /// `invalid_arguments` when the line names no source or no destination.
    pub fn target(&self) -> Result<(&str, &[String]), CliError> {
        let (on, paths) = split_set(self.on_flag.as_deref(), &self.words)?;
        if paths.len() < 2 {
            return Err(CliError::usage(format!(
                "copy needs at least one source and a destination after the host set `{on}`, \
                 as in `spacedeck copy {on} ./file ~/dest`"
            ))
            .with_code(ErrorCode::InvalidArguments));
        }
        Ok((on, paths))
    }
}

/// Arguments for `fetch`.
#[derive(Debug, Args)]
pub struct FetchArgs {
    /// Host-set expression: where the files come from. Or the first word,
    /// as in `spacedeck fetch @work ~/runs/log.txt ./logs/{host}`.
    #[arg(long = "on", value_name = "SET")]
    pub on_flag: Option<String>,

    /// The host set unless `--on` named it, the path on each host, and the
    /// local destination. Put `{host}` in the destination to keep the hosts
    /// apart.
    #[arg(value_names = ["[SET] REMOTE", "INTO"], required = true, num_args = 2..=3)]
    pub words: Vec<String>,

    /// Patterns to skip, as `rsync` spells them.
    #[arg(long, value_name = "PATTERN")]
    pub exclude: Vec<String>,

    /// Show the `rsync --dry-run` invocations, without moving anything.
    ///
    /// A local source that does not exist is named, because the real run
    /// would fail on it.
    #[arg(long)]
    pub plan: bool,
}

impl FetchArgs {
    /// The host set, the remote path, and the local destination.
    ///
    /// # Errors
    ///
    /// `invalid_arguments` when the words do not make those three.
    pub fn target(&self) -> Result<(&str, &str, &str), CliError> {
        match split_set(self.on_flag.as_deref(), &self.words)? {
            (on, [remote, into]) => Ok((on, remote, into)),
            (on, _) => Err(CliError::usage(format!(
                "fetch takes the host set, one remote path and one local destination, as in \
                 `spacedeck fetch {on} ~/runs/out.log ./logs/{{host}}`"
            ))
            .with_code(ErrorCode::InvalidArguments)),
        }
    }
}

/// The set from `--on` or from the first word, and the words after it.
///
/// Shared by `copy` and `fetch`, the two verbs whose set is optional in
/// front of a positional list, so "every verb that takes a set takes it both
/// ways" is true of them as well.
fn split_set<'a>(
    on_flag: Option<&'a str>,
    words: &'a [String],
) -> Result<(&'a str, &'a [String]), CliError> {
    if let Some(on) = on_flag {
        return Ok((on, words));
    }
    match words.split_first() {
        Some((on, rest)) => Ok((on.as_str(), rest)),
        None => Err(
            CliError::usage("a host set is required, as `--on <SET>` or the first word")
                .with_code(ErrorCode::InvalidArguments),
        ),
    }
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
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> Result<(ExitCode, Placement), CliError> {
    let (on, paths) = args.target()?;
    // `target` guarantees both halves exist, so the split cannot fail; it is
    // written as a split rather than an index so that it stays true if the
    // argument shape ever changes.
    let (destination, sources) = paths
        .split_last()
        .ok_or_else(|| "copy needs at least one source and a destination".to_owned())?;
    let mut profile = spacedeck::sync::SyncProfile::copy(on, sources.to_vec(), destination);
    profile.exclude.clone_from(&args.exclude);
    profile.mkpath = args.mkpath;
    transfer_once(cli, "copy", &profile, on, args.plan, config, hosts_for).await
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
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> Result<(ExitCode, Placement), CliError> {
    let (on, remote, into) = args.target()?;
    let mut profile = spacedeck::sync::SyncProfile::fetch(on, remote, into);
    profile.exclude.clone_from(&args.exclude);
    transfer_once(cli, "fetch", &profile, on, args.plan, config, hosts_for).await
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
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> Result<(ExitCode, Placement), CliError> {
    profile.validate(verb).map_err(|e| classify_sync(&e))?;
    let hosts = hosts_for(expression)?;
    if hosts.is_empty() {
        return Err(CliError::usage(format!("{expression} matched no hosts"))
            .with_code(ErrorCode::MatchedNothing));
    }
    // Before the transfer and before the plan alike: a plan of a fetch that
    // cannot be run is not a useful thing to print.
    profile
        .check_one_destination_per_host(hosts.len())
        .map_err(|e| classify_sync(&e))?;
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
#[allow(clippy::too_many_lines)]
pub async fn sync(
    cli: &crate::Cli,
    args: &SyncArgs,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> Result<(ExitCode, Placement), CliError> {
    use spacedeck::sync::{self, Direction};

    let profile = sync::lookup(&config.sync, &args.profile).map_err(|e| classify_sync(&e))?;
    profile
        .validate(&args.profile)
        .map_err(|e| classify_sync(&e))?;

    let profile_expression = profile
        .host_set(&args.profile)
        .map_err(|e| classify_sync(&e))?;
    let expression = args.on.as_deref().unwrap_or(&profile_expression).to_owned();
    let profile_hosts = hosts_for(&profile_expression)?;
    let hosts = match &args.on {
        Some(on) => {
            let requested_hosts = hosts_for(on)?;
            profile_hosts
                .into_iter()
                .filter(|host| {
                    requested_hosts
                        .iter()
                        .any(|selected| selected.name == host.name)
                })
                .collect::<Vec<_>>()
        }
        None => profile_hosts,
    };
    if hosts.is_empty() {
        return Err(CliError::usage(match &args.on {
            Some(on) => format!(
                "{on} matched no hosts in sync profile {:?} ({profile_expression})",
                args.profile
            ),
            None => format!("{profile_expression} matched no hosts"),
        })
        .with_code(ErrorCode::MatchedNothing));
    }
    let placement = Placement::of(&expression, &hosts);

    if args.watch {
        if profile.direction != Direction::Push {
            // A pull watch would mean watching a remote filesystem, which needs
            // something running there — and nothing runs on a target.
            return Err(CliError::usage(
                "--watch works on push profiles only: watching a remote tree would need an agent on it",
            ));
        }
        // `--plan` is a one-shot dry run. Starting the watcher first would
        // turn a read-only request into an unbounded transfer loop and would
        // ignore the caller's explicit plan flag on every callback.
        if args.plan {
            let code = run_profile(
                cli,
                "sync",
                &args.profile,
                profile,
                &hosts,
                true,
                config.defaults.max_concurrent,
            )
            .await?;
            return Ok((code, placement));
        }
        let paths: Vec<std::path::PathBuf> = profile
            .sources
            .iter()
            .map(|s| std::path::PathBuf::from(expand_tilde(s)))
            .collect();
        if !cli.json {
            eprintln!(
                "watching {} path(s) for {} host(s); Ctrl-C to stop",
                paths.len(),
                hosts.len()
            );
        }
        // Ctrl-C is how a watch ends, so it is an outcome rather than a
        // death: without this the default disposition killed the process, no
        // closing `summary` was written, and the exit code was the shell's 130
        // rather than the 4 that the CLI spec's table calls "cancelled by user/signal".
        let cancellation = sync::SyncCancellation::new();
        let callback_cancellation = cancellation.clone();
        let callback_hosts = hosts.clone();
        let mut watch = Box::pin(sync::watch_with_cancel(&paths, &cancellation, move || {
            let callback_cancellation = callback_cancellation.clone();
            let callback_hosts = callback_hosts.clone();
            async move {
                let code = run_profile_with_cancel(
                    cli,
                    "sync",
                    &args.profile,
                    profile,
                    &callback_hosts,
                    false,
                    config.defaults.max_concurrent,
                    &callback_cancellation,
                )
                .await?;
                if code == ExitCode::Success {
                    Ok(())
                } else {
                    Err(sync::SyncError::CallbackFailed {
                        message: format!(
                            "sync callback returned {} ({})",
                            code.name(),
                            i32::from(code)
                        ),
                    })
                }
            }
        }));
        let (interrupted, result) = tokio::select! {
            result = &mut watch => (false, result),
            signal = tokio::signal::ctrl_c() => {
                let signal_error = signal.err().map(|error| sync::SyncError::NotRunnable {
                    message: format!("could not listen for Ctrl-C: {error}"),
                });
                cancellation.cancel();
                let result = watch.await;
                (true, signal_error.map_or(result, Err))
            }
        };
        if interrupted {
            match result {
                Ok(()) => {
                    close_sync_stream(cli, hosts.len(), "cancelled", false, false);
                    return Ok((ExitCode::Cancelled, placement));
                }
                Err(sync::SyncError::Cancelled {
                    remote_state_unknown,
                }) => {
                    close_sync_stream(cli, hosts.len(), "cancelled", false, remote_state_unknown);
                    return Ok((ExitCode::Cancelled, placement));
                }
                // The watch has been running: whatever ended it, work may
                // have moved bytes already, so this is never exit 2 — and the
                // stream its callbacks wrote closes with a `summary`.
                Err(error) => {
                    let error = CliError::total_failure(error.to_string());
                    return Ok((watch_failed(cli, hosts.len(), &error), placement));
                }
            }
        }
        if let Err(error) = result {
            let error = CliError::total_failure(error.to_string());
            return Ok((watch_failed(cli, hosts.len(), &error), placement));
        }
        return Ok((ExitCode::Success, placement));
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

/// Closes a sync watch's NDJSON stream after its watcher and callback have
/// both stopped. The caller awaits the watch future before reaching here, so
/// no transfer can write after the terminal summary.
fn close_sync_stream(
    cli: &crate::Cli,
    total: usize,
    outcome: &str,
    ok: bool,
    remote_state_unknown: bool,
) {
    close_sync_stream_with(cli, total, outcome, ok, remote_state_unknown, None);
}

/// [`close_sync_stream`], with the error that ended the watch when one did.
fn close_sync_stream_with(
    cli: &crate::Cli,
    total: usize,
    outcome: &str,
    ok: bool,
    remote_state_unknown: bool,
    error: Option<&CliError>,
) {
    if !cli.json {
        return;
    }
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "type": "summary",
        "ok": ok,
        "outcome": outcome,
        "remote_state_unknown": remote_state_unknown,
        "summary": {
            "total": total,
            "cancelled": if outcome == "cancelled" { total } else { 0 },
        },
    });
    if let Some(error) = error {
        if let Some(map) = body.as_object_mut() {
            map.insert("error".to_owned(), serde_json::json!(error.message));
        }
        attach_class(&mut body, error);
    }
    println!("{body}");
}

/// Ends a `sync --watch` that its watcher or a callback failed.
///
/// The callbacks have been writing to the NDJSON stream, so the failure closes
/// it with a `summary` line and the exit code says what the class says;
/// returning the error to `dispatch` would print a second, non-stream
/// envelope and leave the stream open.
fn watch_failed(cli: &crate::Cli, total: usize, error: &CliError) -> ExitCode {
    close_sync_stream_with(cli, total, "error", false, false, Some(error));
    if !cli.json {
        eprintln!("spacedeck: {}", error.message);
    }
    error.exit
}

/// Expands a leading `~` against `$HOME`.
///
/// For paths the *watcher* opens directly. This used to say that everything
/// handed to `rsync` keeps its tilde "because `rsync` and the remote shell
/// expand their own", and only the second half of that was true: the remote
/// shell rsync starts does expand `edge:~/ws`, but rsync itself expands
/// nothing, and spacedeck spawns it without a shell. A local path therefore has
/// to arrive expanded, which `SyncProfile::transfer_for_host` now does.
fn expand_tilde(path: &str) -> String {
    let rest = if path == "~" {
        Some("")
    } else {
        path.strip_prefix("~/")
    };
    match rest {
        Some(rest) => match std::env::var("HOME") {
            Ok(home) if rest.is_empty() => home,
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
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
    names: &[String],
    when: &str,
    fatal: bool,
) -> Result<(), CliError> {
    let hook_error = |error: spacedeck::sync::SyncError| {
        let mut classified = classify_sync(&error);
        classified.message = format!("{when}: {error}");
        classified
    };
    for name in names {
        let profile = spacedeck::sync::lookup(&config.sync, name).map_err(hook_error)?;
        profile.validate(name).map_err(hook_error)?;
        let expression = profile.host_set(name).map_err(hook_error)?;
        let hosts = hosts_for(&expression)?;
        if hosts.is_empty() {
            let message = format!("{when}: profile {name:?} matched no hosts ({expression})");
            if fatal {
                return Err(CliError::usage(message).with_code(ErrorCode::MatchedNothing));
            }
            eprintln!("spacedeck: {message}");
            continue;
        }
        if !cli.json {
            eprintln!("{when}: sync {name} on {} host(s)", hosts.len());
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
                // The transfers ran and some or all of them failed, which is
                // the exit `run_profile` already chose; it is never 2.
                return Err(CliError::total_failure(message).with_exit(code));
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
) -> Result<ExitCode, CliError> {
    let cancellation = spacedeck::sync::SyncCancellation::new();
    run_profile_with_cancel(
        cli,
        verb,
        name,
        profile,
        hosts,
        plan_only,
        max_concurrent,
        &cancellation,
    )
    .await
    .map_err(|e| classify_sync(&e))
}

/// Prints what `--plan` would transfer, and names a local source that is not
/// there.
fn print_transfer_plan(
    cli: &crate::Cli,
    verb: &str,
    name: &str,
    profile: &spacedeck::sync::SyncProfile,
    transfers: &[spacedeck::sync::Transfer],
) {
    // A push reads its sources from this machine, so the plan can check them
    // without contacting anyone. It used to exit 0 over a mistyped source and
    // leave the failure to the real run.
    let missing_sources: Vec<&str> = if profile.direction == spacedeck::sync::Direction::Push {
        profile
            .sources
            .iter()
            .map(String::as_str)
            .filter(|source| !std::path::Path::new(source).exists())
            .collect()
    } else {
        Vec::new()
    };

    if cli.json {
        let transfers = transfers
            .iter()
            .map(|transfer| {
                let (argv, argv_redacted) = safe_transfer_argv(profile, transfer, true);
                let mut body = serde_json::json!({
                    "host": transfer.host,
                    "argv": argv,
                    "destination": transfer.destination,
                    "mkpath": transfer.mkpath,
                });
                if argv_redacted {
                    body["argv_redacted"] = serde_json::json!(true);
                }
                body
            })
            .collect::<Vec<_>>();
        let mut body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": verb,
            "plan": true,
            "profile": name,
            "direction": profile.direction.to_string(),
            "mkpath": profile.mkpath,
            "transfers": transfers,
        });
        // Additive, and present only when there is something to say.
        if !missing_sources.is_empty() {
            body["missing_sources"] = serde_json::json!(missing_sources);
        }
        println!("{body}");
        return;
    }
    println!("{}", profile.plan_summary(name, transfers));
    println!(
        "  --plan ran nothing; these are rsync --dry-run invocations, and the real \
         transfer is the same line without --dry-run"
    );
    for source in &missing_sources {
        eprintln!("warning: local source {source} does not exist; the transfer would fail");
    }
}

/// Keeps the historical `argv` field useful without exposing profile escape
/// hatches or the generated remote-parent wrapper in a public plan.
fn safe_transfer_argv(
    profile: &spacedeck::sync::SyncProfile,
    transfer: &spacedeck::sync::Transfer,
    dry_run: bool,
) -> (Vec<String>, bool) {
    let mut argv = transfer.argv.clone();
    let path_count = match profile.direction {
        spacedeck::sync::Direction::Push => profile.sources.len().checked_add(1),
        spacedeck::sync::Direction::Pull => Some(2),
    };
    let Some(path_count) = path_count else {
        return (vec!["<redacted-transfer-argv>".to_owned()], true);
    };
    let Some(suffix_count) = path_count.checked_add(1) else {
        return (vec!["<redacted-transfer-argv>".to_owned()], true);
    };
    let Some(separator) = argv
        .len()
        .checked_sub(suffix_count)
        .filter(|index| argv.get(*index).is_some_and(|argument| argument == "--"))
    else {
        // A malformed transfer must never fall back to its opaque argv: the
        // caller may have put a secret in an option or a path-like argument.
        return (vec!["<redacted-transfer-argv>".to_owned()], true);
    };
    let mut option_end = separator;
    let mut redacted = false;

    // The wrapper is generated by core after profile options. Replace the
    // whole token, including its shell payload, so a path or private value
    // cannot escape through the plan's compatibility `argv` field.
    let wrapper_expected =
        profile.mkpath && profile.direction == spacedeck::sync::Direction::Push && !dry_run;
    if wrapper_expected {
        if option_end > 0
            && argv
                .get(option_end.saturating_sub(1))
                .is_some_and(|argument| argument.starts_with("--rsync-path="))
        {
            "<redacted-rsync-path>".clone_into(&mut argv[option_end - 1]);
            option_end -= 1;
            redacted = true;
        } else {
            return (vec!["<redacted-transfer-argv>".to_owned()], true);
        }
    }

    // `rsync_args` are appended as an opaque escape hatch immediately before
    // the final path separator. Preserve their count for review while hiding
    // every configured token, including split option values.
    let private_count = profile.rsync_args.len();
    if private_count > 0 {
        let Some(private_start) = option_end.checked_sub(private_count) else {
            return (vec!["<redacted-transfer-argv>".to_owned()], true);
        };
        if argv[private_start..option_end] != profile.rsync_args {
            return (vec!["<redacted-transfer-argv>".to_owned()], true);
        }
        for argument in &mut argv[private_start..option_end] {
            "<redacted-rsync-arg>".clone_into(argument);
        }
        redacted = true;
    }
    (argv, redacted)
}

/// Runs a profile while sharing the watch cancellation token with every
/// process in the callback. Errors stay typed until the CLI boundary so a
/// callback cannot turn a failed transfer into a healthy watch.
#[allow(clippy::too_many_arguments)]
async fn run_profile_with_cancel(
    cli: &crate::Cli,
    verb: &str,
    name: &str,
    profile: &spacedeck::sync::SyncProfile,
    hosts: &[Host],
    plan_only: bool,
    max_concurrent: usize,
    cancellation: &spacedeck::sync::SyncCancellation,
) -> Result<ExitCode, spacedeck::sync::SyncError> {
    let mut transfers = Vec::with_capacity(hosts.len());
    for host in hosts {
        transfers.push(profile.transfer_for_host(name, host, plan_only)?);
    }

    if plan_only {
        print_transfer_plan(cli, verb, name, profile, &transfers);
        return Ok(ExitCode::Success);
    }

    let outcomes = spacedeck::sync::execute_all_with_cancel(
        &transfers,
        &profile.verify,
        max_concurrent,
        cancellation,
    )
    .await?;

    // A source that is not there is separated from a transfer that went wrong.
    // It is only a fault when it is *every* host, which is what a mistyped
    // path in the profile looks like and what a fleet that has simply not run
    // the workload yet does not.
    let absent = outcomes.iter().filter(|o| o.source_absent()).count();
    let all_absent = spacedeck::sync::every_source_absent(&outcomes);
    let failed = outcomes
        .iter()
        .filter(|o| o.fails_fan_out(all_absent))
        .count();
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": failed == 0,
                "command": verb,
                "profile": name,
                "output_truncated": outcomes
                    .iter()
                    .any(spacedeck::sync::TransferOutcome::output_truncated),
                "results": outcomes.iter().map(|o| serde_json::json!({
                    "host": o.host,
                    "exit": o.exit,
                    "files": o.files_transferred(),
                    "verify_exit": o.verify_exit,
                    "stderr": o.stderr.trim(),
                    "truncated": o.output_truncated(),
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
        let truncated = if outcome.output_truncated() {
            " [output truncated]"
        } else {
            ""
        };
        if outcome.ok() {
            let files = outcome
                .files_transferred()
                .map_or_else(|| "?".to_owned(), |n| n.to_string());
            println!("{}: {files} file(s){truncated}", outcome.host);
        } else if outcome.source_absent() && !all_absent {
            println!("{}: nothing there yet{truncated}", outcome.host);
        } else if outcome.unreachable() {
            // One line, like every other verb gives for a machine that is off.
            println!(
                "{}: {}{truncated}",
                outcome.host,
                outcome.unreachable_reason()
            );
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
                "{}: rsync exited {} {}{}",
                outcome.host,
                outcome.exit,
                outcome.stderr.trim(),
                truncated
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

    /// Select this exact coordinated run, even when it is the only match;
    /// unknown explicit IDs never fall back to name lookup.
    /// Omit for a unique coordinated match. Legacy state remains `--plan` only.
    #[arg(long, value_name = "RUN-ID")]
    pub run_id: Option<String>,

    /// Narrow matrix placement to SET intersected with each original host
    /// constraint; never widen. Gang supervision keeps the selected run's
    /// full membership. Uncertain held permits remain counted when SET omits
    /// their pinned host.
    ///
    /// Coordinated runs load their immutable snapshot from the configured
    /// authority. Legacy name-path state remains available to `resume --plan`
    /// within the selected host set, but cannot authorize placement.
    #[arg(long, value_name = "SET")]
    pub on: Option<String>,

    /// Show what would be re-queued, and exit.
    #[arg(long)]
    pub plan: bool,

    /// Place onto hosts probed `degraded`.
    #[arg(long)]
    pub allow_degraded: bool,

    /// Per-caller ceiling for new placements. May lower, never raise, the
    /// run's persisted shared cap; a lower value does not change other callers' cap.
    #[arg(long, value_name = "N")]
    pub max_parallel: Option<usize>,
}

impl ResumeArgs {
    /// Where the stored manifest is searched for: the narrowing when one was
    /// given, otherwise `@all`.
    ///
    /// Only the search defaults. Absent `--on` is no narrowing at all, so the
    /// placement stays the stored manifest's own `on`: a default of `@all`
    /// passed on as a narrowing replaced that `on`, and a plain resume of an
    /// `on = "@queues"` sweep placed on every exec host.
    #[must_use]
    pub fn search_expression(&self) -> &str {
        self.on.as_deref().unwrap_or("@all")
    }

    /// Parses the optional canonical coordinator identity before any contact.
    fn coordinated_run_id(&self) -> Result<Option<spacedeck::run::RunId>, CliError> {
        self.run_id
            .as_deref()
            .map(spacedeck::run::RunId::parse)
            .transpose()
            .map_err(|error| {
                CliError::usage(format!("invalid --run-id: {error}"))
                    .with_code(ErrorCode::InvalidArguments)
            })
    }
}

/// Re-adopts an already stored gang without inventing replacement ranks.
///
/// Gang admission is co-scheduled: a resumed gang cannot safely add a rank to
/// the running world, and launching the whole plan again would duplicate every
/// rank. Reusing the existing `watch` supervision loop keeps rank identities,
/// rendezvous facts and lifecycle state intact.
fn report_gang_resume_plan(
    cli: &crate::Cli,
    manifest: &Manifest,
    run_id: Option<&spacedeck::run::RunId>,
    existing: &[(String, spacedeck::job::JobMeta, JobStatus, Option<String>)],
    unread_excluded: &[String],
) {
    if cli.json {
        let mut body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "resume",
            "kind": "gang",
            "manifest": manifest.manifest.name,
            "plan": true,
            "ranks": existing.iter().map(|(host, meta, status, liveness_error)| {
                let mut row = serde_json::json!({
                    "rank": meta.rank.or_else(|| meta.axes.get("rank").and_then(|rank| rank.parse().ok())),
                    "host": host,
                    "job_id": meta.job_id,
                    "status": status.to_string(),
                });
                if let Some(error) = liveness_error.as_deref() {
                    row["liveness_error"] = serde_json::json!(error);
                }
                row
            }).collect::<Vec<_>>(),
            "unread_excluded": unread_excluded,
            "note": "resume re-attaches supervision; it does not add ranks to a co-scheduled gang",
        });
        attach_run_id(&mut body, run_id.map(spacedeck::run::RunId::as_str));
        println!("{body}");
    } else {
        if let Some(run_id) = run_id {
            println!("run {}", run_id.as_str());
        }
        println!(
            "gang {} — resume would re-attach supervision to {} retained rank(s)",
            manifest.manifest.name,
            existing.len()
        );
        for (host, meta, status, liveness_error) in existing {
            println!(
                "  rank {:>2}  {host:<12}  {}  {status}",
                meta.rank
                    .or_else(|| meta.axes.get("rank").and_then(|rank| rank.parse().ok()))
                    .map_or_else(|| "?".to_owned(), |rank| rank.to_string()),
                meta.job_id
            );
            if let Some(error) = liveness_error.as_deref() {
                println!("    liveness unknown: {error}");
            }
        }
    }
}

async fn resume_gang(
    context: &ResumeContext<'_, '_>,
    authority: Option<&spacedeck::token::TokenAuthority>,
    selected_run: Option<&spacedeck::run::RunRecord>,
    manifest: &Manifest,
    hosts: &[Host],
) -> Result<ExitCode, CliError> {
    let ResumeContext {
        cli,
        args,
        client,
        config,
        inventory,
        hosts_for,
    } = context;
    let run_id = selected_run.map(|record| &record.run_id);
    let plan = spacedeck::gang::GangPlan::from_manifest(manifest)
        .map_err(|e| CliError::classified(e.to_string(), ErrorCode::InvalidManifest))?;
    let GangRead {
        ranks: existing,
        read_hosts: _read_hosts,
        unread_excluded,
    } = read_gang_ranks(
        client,
        &args.manifest_id,
        manifest,
        &plan,
        hosts,
        args.on.as_deref(),
        hosts_for,
        config.defaults.max_concurrent.max(1),
        selected_run,
    )
    .await?;
    warn_gang_unread_excluded(&unread_excluded);
    if args.plan {
        report_gang_resume_plan(cli, manifest, run_id, &existing, &unread_excluded);
        return Ok(ExitCode::Success);
    }

    let Some(run_id) = run_id else {
        return Err(CliError::classified(
            format!(
                "manifest {:?} has no coordinated run record; legacy state is inspection-only",
                args.manifest_id
            ),
            ErrorCode::InvalidManifest,
        ));
    };
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "manifest",
                "ok": true,
                "command": "resume",
                "kind": "gang",
                "manifest": manifest.manifest.name,
                "run_id": run_id.as_str(),
            })
        );
    } else {
        println!("run {}", run_id.as_str());
    }

    let watch_args = WatchArgs {
        gang_id: args.manifest_id.clone(),
        run_id: Some(run_id.as_str().to_owned()),
        // A resumed gang is supervised as its complete original world; resume's
        // `--on` narrows discovery only and cannot narrow gang membership.
        on: "@all".to_owned(),
        interval: DEFAULT_GANG_WATCH_INTERVAL_SECS,
    };
    // Supervision polls every host that was read and answered, not only
    // `--on`: a narrowing selects nothing for a gang, which places no rank, so
    // handing `watch` the narrowed set hid every rank outside it and a live
    // rank looked missing. A host left out as gone for good is not
    // passed on, because `watch` reads strictly and would refuse on it.
    let authority = authority
        .or(config.token_authority.as_ref())
        .ok_or_else(|| {
            classify_submit(&spacedeck::schedule::SubmitError::RunCoordinationRequired)
        })?;
    let code = watch_selected(
        cli,
        &watch_args,
        client,
        authority,
        inventory,
        inventory,
        run_id,
        spacedeck::ops::ReadBounds::of(config),
    )
    .await?;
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

/// What a gang resume read: the retained ranks, the hosts that were read
/// and answered, and the unanswered hosts an explicit `--on` left out.
struct GangRead {
    /// `(host, meta, status, liveness_error)` for every retained rank.
    ranks: Vec<(String, spacedeck::job::JobMeta, JobStatus, Option<String>)>,
    /// Every host read, minus [`GangRead::unread_excluded`]: where `watch`
    /// looks for the manifest and the ranks.
    read_hosts: Vec<Host>,
    /// Read hosts outside `--on` that did not answer, sorted by name.
    unread_excluded: Vec<String>,
}

/// Reads a stored gang's retained ranks on every host a rank could have been
/// placed on, completely or refused.
///
/// The read set is the stored gang's `on`, each rank's own `on`, and the
/// search hosts (`--on` plus the token authority). Reading only the search
/// hosts let `resume G --on a` of a gang stored with `on = "a,b"` miss every
/// rank on `b`: with none on `a` it advised submitting again with a new
/// `--token`, a duplicate launch, and otherwise it planned and watched a
/// partial gang. The stored `on` must still resolve — a gang whose placement
/// set cannot be named cannot be read completely, so it is refused as a
/// host-set error rather than read on less. A rank's own `on` that no longer
/// resolves adds nothing, as for a matrix job.
///
/// For legacy inspection, `--on` never narrows the read. An unanswered host
/// is tolerated only when `--on` is given and leaves it out, and is then named
/// in [`GangRead::unread_excluded`], by the rule a matrix resume follows.
/// Coordinated placement additionally filters retained jobs through the exact
/// selected run's member and permit identities.
#[allow(clippy::too_many_arguments)]
async fn read_gang_ranks(
    client: &JobClient<'_>,
    manifest_id: &str,
    manifest: &Manifest,
    plan: &spacedeck::gang::GangPlan,
    search_hosts: &[Host],
    narrowing: Option<&str>,
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
    concurrency: usize,
    selected_run: Option<&spacedeck::run::RunRecord>,
) -> Result<GangRead, CliError> {
    let narrowed: Option<std::collections::BTreeSet<String>> = narrowing
        .map(|expression| {
            hosts_for(expression).map(|hosts| hosts.into_iter().map(|host| host.name).collect())
        })
        .transpose()?;
    let mut read_hosts = hosts_for(&manifest.manifest.on)?;
    let rank_ons: std::collections::BTreeSet<&str> = plan
        .ranks
        .iter()
        .filter_map(|rank| rank.on.as_deref())
        .collect();
    let extra = rank_ons
        .into_iter()
        .filter_map(|on| hosts_for(on).ok())
        .flatten()
        .chain(search_hosts.iter().cloned())
        .collect::<Vec<_>>();
    for host in extra {
        if !read_hosts.iter().any(|h| h.name == host.name) {
            read_hosts.push(host);
        }
    }
    let mut read = client
        .jobs_of_manifest_counted(&read_hosts, manifest_id, concurrency)
        .await;
    if let Some(record) = selected_run {
        read.jobs.retain(|(host, meta, _)| {
            let Some(rank) = meta.rank.or_else(|| {
                meta.axes
                    .get("rank")
                    .and_then(|value| value.parse::<u32>().ok())
            }) else {
                return false;
            };
            let member_id = format!("gang-rank:{rank}");
            record.members.iter().any(|member| member.id == member_id)
                && record.permits.iter().any(|permit| {
                    permit.member_id == member_id
                        && permit.job_id == meta.job_id.as_str()
                        && permit.host == host.as_str()
                })
                && meta.run_id.as_ref() == Some(&record.run_id)
        });
        let retained_jobs: std::collections::BTreeSet<_> = read
            .jobs
            .iter()
            .map(|(host, meta, _)| (host.clone(), meta.job_id.clone()))
            .collect();
        read.liveness_errors
            .retain(|identity, _| retained_jobs.contains(identity));
    }
    let (ranks, unread_excluded) = retained_gang_ranks(
        manifest_id,
        narrowing.unwrap_or("@all"),
        read,
        narrowed.as_ref(),
    )?;
    read_hosts.retain(|host| !unread_excluded.contains(&host.name));
    Ok(GangRead {
        ranks,
        read_hosts,
        unread_excluded,
    })
}

/// The retained ranks of a gang being resumed, read completely or refused,
/// and the unanswered hosts the narrowing left out.
///
/// A host that could not be read may hold ranks of this gang, so an
/// unanswered host is `unreachable` naming the hosts, unless an
/// explicit narrowing (`narrowed`) leaves it out; then it is returned, sorted,
/// for the answer to name. The advice to submit again with a new `--token` is
/// a duplicate launch if a rank is still running somewhere nobody read, so it
/// is given only when every host answered and none holds a rank.
fn retained_gang_ranks(
    manifest_id: &str,
    on: &str,
    mut read: spacedeck::jobs::ManifestJobs,
    narrowed: Option<&std::collections::BTreeSet<String>>,
) -> Result<GangRanks, CliError> {
    let mut unread_excluded = Vec::new();
    if let Some(narrowed) = narrowed {
        read.unreachable.retain(|(host, _)| {
            let inside = narrowed.contains(host);
            if !inside {
                unread_excluded.push(host.clone());
            }
            inside
        });
    }
    unread_excluded.sort();
    // An unanswered host first, then an unreadable record: either may hide a
    // rank, and neither is "no ranks".
    if let Some(error) = spacedeck::schedule::ResumeError::incomplete_read(manifest_id, &mut read) {
        return Err(classify_resume(error, on));
    }
    let liveness_errors = read.liveness_errors;
    let jobs: Vec<(String, spacedeck::job::JobMeta, JobStatus, Option<String>)> = read
        .jobs
        .into_iter()
        .map(|(host, meta, status)| {
            let liveness_error = liveness_errors
                .get(&(host.clone(), meta.job_id.clone()))
                .cloned();
            (host, meta, status, liveness_error)
        })
        .collect();
    if jobs.is_empty() {
        if !unread_excluded.is_empty() {
            return Err(CliError::not_found(format!(
                "gang {manifest_id} has no retained ranks on the hosts that answered; \
                 {} outside --on did not answer and were not read, and may still hold ranks",
                unread_excluded.join(", ")
            )));
        }
        return Err(CliError::not_found(format!(
            "gang {manifest_id} has no retained ranks to resume; submit it again with a new --token"
        )));
    }
    Ok((jobs, unread_excluded))
}

/// Retained ranks and the unanswered hosts a narrowing left out.
type GangRanks = (
    Vec<(String, spacedeck::job::JobMeta, JobStatus, Option<String>)>,
    Vec<String>,
);

/// Names the hosts a narrowed gang resume could not read and left out by
/// choice, on stderr and under `--plan` too.
fn warn_gang_unread_excluded(hosts: &[String]) {
    if hosts.is_empty() {
        return;
    }
    eprintln!(
        "warning: {} host(s) outside --on did not answer and were not read: {}. A rank still \
         on them was not found and is not supervised.",
        hosts.len(),
        hosts.join(", ")
    );
}

/// The refusal for a resume that could not read every host: `unreachable`,
/// exit 3, naming the hosts, retryable only when every host's error is.
///
/// Built through [`spacedeck::schedule::ResumeError::Unreachable`] so the
/// sentence and the class are the ones a matrix resume refuses with.
fn unanswered_resume(
    manifest_id: &str,
    on: &str,
    unanswered: Vec<(String, spacedeck::jobs::JobClientError)>,
) -> CliError {
    match spacedeck::schedule::ResumeError::unreachable(manifest_id, unanswered) {
        Some(error) => classify_resume(error, on),
        // Not reachable from the callers, which only build this for a
        // non-empty list; a refusal is still the safe answer.
        None => CliError::total_failure(format!(
            "cannot resume manifest {manifest_id:?}: the hosts matching {on} could not be read"
        ))
        .with_code(ErrorCode::Unreachable),
    }
}

/// Adds the stable token authority to the resume lookup scope when needed.
fn resume_search_hosts(
    hosts: &[Host],
    config: &spacedeck::Config,
    inventory: &[Host],
) -> Vec<Host> {
    let mut search_hosts = hosts.to_vec();
    if let Some(authority) = config.token_authority.as_ref()
        && let Ok(authority_host) = authority.host(inventory)
        && !search_hosts
            .iter()
            .any(|host| host.name == authority_host.name)
    {
        search_hosts.push(authority_host.clone());
    }
    search_hosts
}

/// What the stored manifest means for resume's kind-specific path.
enum StoredResume {
    /// Not found, or a matrix: both are `find_resumption`'s to answer.
    NotGang,
    Gang(Box<Manifest>),
}

/// Finds and parses the stored manifest before matrix recovery is attempted.
///
/// The search is the counted one: a manifest not found while some host did not
/// answer may be a gang stored on that host, and treating it as missing would
/// hand a gang to the matrix path's own search. An unanswered search is
/// refused here as `unreachable`, naming the hosts, whichever kind it was.
async fn find_stored_resume(
    client: &JobClient<'_>,
    search_hosts: &[Host],
    manifest_id: &str,
    on: &str,
) -> Result<StoredResume, CliError> {
    let (found_on, text) = match client
        .find_manifest_counted(search_hosts, manifest_id)
        .await
    {
        spacedeck::jobs::ManifestSearch::Found { host, text } => (host, text),
        spacedeck::jobs::ManifestSearch::Missing => return Ok(StoredResume::NotGang),
        spacedeck::jobs::ManifestSearch::Unanswered(unanswered) => {
            return Err(unanswered_resume(manifest_id, on, unanswered));
        }
    };
    let stored = Manifest::from_toml(&text).map_err(|e| {
        CliError::classified(
            format!("manifest stored on {found_on} is invalid: {e}"),
            ErrorCode::InvalidManifest,
        )
    })?;
    if stored.manifest.kind == spacedeck::manifest::ManifestKind::Gang {
        Ok(StoredResume::Gang(Box::new(stored)))
    } else {
        Ok(StoredResume::NotGang)
    }
}

/// Finds the matrix points left by a stored submission and decides whether to
/// print a plan or drain them.
async fn resume_matrix(
    context: &ResumeContext<'_, '_>,
    authority: &spacedeck::token::TokenAuthority,
    run_id: &spacedeck::run::RunId,
    ledger: Option<spacedeck::ledger::Ledger>,
) -> Result<ExitCode, CliError> {
    let ResumeContext {
        cli,
        args,
        client,
        config,
        inventory,
        hosts_for,
    } = context;
    // Find, parse, expand, subtract what is already on the fleet, resolve —
    // all of it in core, so a resume from the cockpit decides the same
    // things this one does. `--on` goes in as the narrowing of the manifest
    // core actually loads: it intersects each job's own host set and never
    // replaces it.
    let resolve = |expression: &str| hosts_for(expression).map_err(|error| error.message);
    let found = spacedeck::schedule::find_coordinated_resumption(
        client,
        authority,
        inventory,
        &args.manifest_id,
        Some(run_id),
        args.max_parallel,
        &config.limits,
        &resolve,
        config.defaults.max_concurrent.max(1),
        args.on.as_deref(),
    )
    .await
    .map_err(|e| classify_resume(e, args.search_expression()))?;

    report_resume_state(cli, args, &found.inner, Some(found.run_id.as_str()))?;

    if args.plan || found.inner.remaining.is_empty() {
        if found.inner.remaining.is_empty() && !cli.json {
            println!("nothing left to place");
        }
        return Ok(ExitCode::Success);
    }

    Box::pin(drain_resume(context, authority, &found, ledger)).await
}

/// Drains the points a matrix resume found, then runs its post-drain hook.
async fn drain_resume(
    context: &ResumeContext<'_, '_>,
    authority: &spacedeck::token::TokenAuthority,
    found: &spacedeck::schedule::CoordinatedResumption,
    ledger: Option<spacedeck::ledger::Ledger>,
) -> Result<ExitCode, CliError> {
    let ResumeContext {
        cli,
        args,
        client,
        config,
        inventory,
        hosts_for,
    } = context;
    let printer = Printer {
        json: cli.json,
        run_id: Some(found.run_id.as_str().to_owned()),
        placed: std::sync::atomic::AtomicUsize::new(0),
    };
    let observer = recorder(
        &printer,
        ledger,
        &found.inner.manifest.manifest.name,
        config,
        &warn_to_stderr,
    );
    // A resume drains to completion: it exists to finish a queue.
    let mut options = submit_options(config, None, args.allow_degraded, true);
    options.run_id = Some(found.run_id.clone());
    let drained = Box::pin(drain_until_interrupted(
        spacedeck::schedule::resume_coordinated_manifest(
            client, found, &options, authority, inventory, &observer,
        ),
    ))
    .await;
    let report = match drained {
        Some(Ok(report)) => report,
        Some(Err(error)) => {
            let indeterminate = match &error {
                spacedeck::schedule::CoordinatedResumeError::Client(inner) => {
                    submission_error_is_indeterminate(inner)
                }
                spacedeck::schedule::CoordinatedResumeError::Identity { .. }
                | spacedeck::schedule::CoordinatedResumeError::CapIncrease { .. } => false,
            };
            let classified = classify_coordinated_resume(error);
            let message = classified.message.clone();
            return Ok(drain_failure_classified(
                cli,
                "resume",
                &printer,
                &classified,
                &message,
                indeterminate,
                false,
            ));
        }
        None => {
            return Ok(interrupted(
                cli,
                "resume",
                &printer,
                &found.inner.manifest.manifest.name,
            ));
        }
    };
    // `resume` does not prune: it is picking up a queue somebody else's submit
    // already tidied for.
    summarise(
        cli.json,
        "resume",
        &report.report,
        found.inner.remaining.len(),
        &[],
        Some(report.run_id.as_str()),
    );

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
        &found.inner.manifest.manifest.sync_after,
        "sync_after",
        false,
    )
    .await
    {
        eprintln!("spacedeck: sync_after: {error}");
    }

    Ok(drain_exit_code(&report.report))
}

/// Keeps legacy manifest reads available for a read-only plan. Such state has
/// no run identity and can never authorize placement or gang reattachment.
async fn resume_legacy_plan(
    cli: &crate::Cli,
    args: &ResumeArgs,
    client: &JobClient<'_>,
    config: &spacedeck::Config,
    search_hosts: &[Host],
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
) -> Result<ExitCode, CliError> {
    if !args.plan || args.run_id.is_some() {
        return Err(CliError::classified(
            format!(
                "manifest {:?} has no coordinated run record; legacy state is inspection-only",
                args.manifest_id
            ),
            ErrorCode::InvalidManifest,
        ));
    }
    if let StoredResume::Gang(stored) = find_stored_resume(
        client,
        search_hosts,
        &args.manifest_id,
        args.search_expression(),
    )
    .await?
    {
        let context = ResumeContext {
            cli,
            args,
            client,
            config,
            inventory: search_hosts,
            hosts_for,
        };
        return resume_gang(&context, None, None, stored.as_ref(), search_hosts).await;
    }

    let resolve = |expression: &str| hosts_for(expression).map_err(|error| error.message);
    let found = spacedeck::schedule::find_resumption(
        client,
        search_hosts,
        &args.manifest_id,
        args.max_parallel,
        &config.limits,
        &resolve,
        config.defaults.max_concurrent.max(1),
        args.on.as_deref(),
    )
    .await
    .map_err(|error| classify_resume(error, args.search_expression()))?;
    report_resume_state(cli, args, &found, None)?;
    if found.remaining.is_empty() && !cli.json {
        println!("nothing left to place");
    }
    Ok(ExitCode::Success)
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
    inventory: &[Host],
    // `Sync` because core holds this across an await while it looks for the
    // stored manifest.
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
) -> Result<ExitCode, CliError> {
    let requested_run_id = args.coordinated_run_id()?;
    if config.token_authority.is_none() && (!args.plan || requested_run_id.is_some()) {
        return Err(classify_submit(
            &spacedeck::schedule::SubmitError::RunCoordinationRequired,
        ));
    }
    let transport = crate::transport_for(cli)?;
    let client = match config.token_authority.clone() {
        Some(authority) => JobClient::with_authority(&transport, authority),
        None => JobClient::new(&transport),
    };

    // A stable authority may hold the only manifest copy even when the
    // original submit was narrowed with `--on`. Include it in the lookup
    // scope, while core still resolves the stored manifest's own placement
    // expression for what a matrix resume may launch.
    let search_hosts = resume_search_hosts(hosts, config, inventory);

    let Some(authority) = config.token_authority.as_ref() else {
        return resume_legacy_plan(cli, args, &client, config, &search_hosts, hosts_for).await;
    };
    let selected = match spacedeck::schedule::select_coordinated_run(
        &client,
        authority,
        inventory,
        &args.manifest_id,
        requested_run_id.as_ref(),
    )
    .await
    {
        Ok(selected) => selected,
        Err(spacedeck::schedule::ResumeError::LegacyPlacementRefused { .. })
            if args.plan && requested_run_id.is_none() =>
        {
            return resume_legacy_plan(cli, args, &client, config, &search_hosts, hosts_for).await;
        }
        Err(error) => return Err(classify_resume(error, args.search_expression())),
    };

    let selected_run_id = selected.record.run_id.clone();
    let context = ResumeContext {
        cli,
        args,
        client: &client,
        config,
        inventory,
        hosts_for,
    };
    match selected.record.kind {
        spacedeck::manifest::ManifestKind::Gang => {
            let text = std::str::from_utf8(&selected.snapshot).map_err(|error| {
                CliError::classified(
                    format!("coordinated run snapshot is not UTF-8 TOML: {error}"),
                    ErrorCode::InvalidManifest,
                )
            })?;
            let manifest = Manifest::from_toml(text).map_err(|error| {
                CliError::classified(
                    format!("coordinated run snapshot is invalid: {error}"),
                    ErrorCode::InvalidManifest,
                )
            })?;
            if manifest.manifest.name != args.manifest_id
                || manifest.manifest.kind != spacedeck::manifest::ManifestKind::Gang
            {
                return Err(CliError::classified(
                    "coordinated run snapshot does not match its manifest selector",
                    ErrorCode::InvalidManifest,
                ));
            }
            resume_gang(
                &context,
                Some(authority),
                Some(&selected.record),
                &manifest,
                &search_hosts,
            )
            .await
        }
        spacedeck::manifest::ManifestKind::Matrix => {
            let ledger = (!args.plan)
                .then(spacedeck::ledger::Ledger::discover)
                .flatten();
            Box::pin(resume_matrix(&context, authority, &selected_run_id, ledger)).await
        }
    }
}

/// A fresh capacity policy observed while preparing a gang plan.
///
/// This stays a presentation sidecar. Admission still receives the existing
/// `(Host, free_slots)` tuples, and execution's core report remains unchanged.
#[derive(Debug, Clone)]
struct CapacityObservation {
    host: String,
    policy: CapacityPolicy,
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
    capacity_policies: Option<&[CapacityObservation]>,
    is_plan: bool,
    run_id: Option<&str>,
) -> Result<(), CliError> {
    let previews = plan
        .command_previews()
        .map_err(|error| preview_error(&error))?;
    // Reuse the core's endpoint formatter so an IPv6 peer is shown as
    // `[addr]:port`, exactly as the launched ranks receive it.
    let coord = admission
        .rendezvous(&manifest.manifest.name, 0, None)
        .get("coord")
        .cloned()
        .unwrap_or_else(|| format!("{}:{}", admission.coord_addr, admission.coord_port));
    if cli.json {
        let mut body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "submit",
            "kind": "gang",
            "gang": manifest.manifest.name,
            "run_id": run_id,
            "world_size": admission.world_size,
            "asked_for": plan.workers,
            "coord": coord,
            "peers": admission.peers,
            "assignments": admission.assignments.iter().map(|a| serde_json::json!({
                "rank": a.rank,
                "host": a.host,
                "local_rank": a.local_rank,
                "slots": a.slots,
            })).collect::<Vec<_>>(),
            "jobs": previews.iter().map(preview_json).collect::<Vec<_>>(),
            "sync_before": manifest.manifest.sync_before,
            "sync_after": manifest.manifest.sync_after,
        });
        if is_plan {
            body["plan"] = serde_json::json!(true);
            body["run_id_status"] = serde_json::json!("proposed");
        }
        if let Some(policies) = capacity_policies {
            body["capacity_policies"] = serde_json::json!(
                policies
                    .iter()
                    .map(|observation| serde_json::json!({
                        "host": &observation.host,
                        "policy": &observation.policy,
                    }))
                    .collect::<Vec<_>>()
            );
        }
        println!("{body}");
        return Ok(());
    }
    if let Some(run_id) = run_id {
        if is_plan {
            println!("proposed run {run_id}");
        } else {
            println!("run {run_id}");
        }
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
    if let Some(policies) = capacity_policies {
        for observation in policies {
            println!("  {}", capacity_observation_line(observation));
        }
    }
    println!("  coord {coord}");
    println!("  peers {}", admission.peers.join(", "));
    if !previews.is_empty() {
        println!("  commands:");
        let mut commands = String::new();
        spacedeck::manifest::append_command_previews(&mut commands, &previews);
        print!("{commands}");
    }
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
    Ok(())
}

/// Formats one plan-time capacity observation without classifying it in the
/// CLI. The recovery module owns the state; this line only exposes its facts,
/// including an unknown diagnostic and an explicit-slot warning.
fn capacity_observation_line(observation: &CapacityObservation) -> String {
    let state = serde_json::to_value(observation.policy.recovery.state)
        .ok()
        .and_then(|value| value.as_str().map(ToOwned::to_owned))
        .unwrap_or_else(|| {
            format!("{:?}", &observation.policy.recovery.state).to_ascii_lowercase()
        });
    let mut line = format!(
        "capacity {} slots={}/{} recovery={state}",
        observation.host, observation.policy.effective, observation.policy.configured
    );
    if let Some(warning) = observation.policy.warning.as_deref() {
        line.push_str("; warning: ");
        line.push_str(warning);
    }
    if let Some(error) = observation.policy.recovery.error.as_deref() {
        line.push_str("; diagnostic: ");
        line.push_str(error);
    }
    let reasons: Vec<&str> = observation
        .policy
        .recovery
        .cards
        .iter()
        .flat_map(|card| card.reasons.iter().map(String::as_str))
        .collect();
    if !reasons.is_empty() {
        line.push_str("; recovery detail: ");
        line.push_str(&reasons.join(", "));
    }
    line
}

/// An admission refusal, with the network's share of the blame attached.
///
/// When *no* candidate answered, the refusal is not about the manifest at all,
/// and it is classified as the transport failure it is: exit 3,
/// `code: unreachable`, `retryable: true`, and `host` when there was exactly
/// one. Exit 2 told an agent to change its input while the sentence said the
/// network was to blame. With some hosts answering the placement is a real
/// capacity answer from the ones that did, and stays the usage refusal.
fn admission_failure(refusal: &str, unreachable: &[&str], total: usize) -> CliError {
    if unreachable.is_empty() {
        return CliError::usage(refusal);
    }
    let message = format!(
        "{refusal}\n  {} of {total} candidate host(s) could not be reached and so counted as \
         having no free slots: {}. That is a network answer, not a capacity one.",
        unreachable.len(),
        unreachable.join(", ")
    );
    if unreachable.len() < total {
        return CliError::usage(message);
    }
    let error = CliError::total_failure(message)
        .with_code(ErrorCode::Unreachable)
        .with_retryable(true);
    match unreachable {
        [host] => error.with_host(*host),
        _ => error,
    }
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
    concurrency: usize,
) -> (Vec<(Host, u32)>, Vec<&'h str>, Vec<CapacityObservation>) {
    let mut candidates = Vec::with_capacity(hosts.len());
    let mut unreachable = Vec::new();
    let mut capacity_policies = Vec::new();
    let seen = for_each_host(hosts, concurrency, move |host| async move {
        client.occupancy(host).await
    })
    .await;
    for (host, occupancy) in hosts.iter().zip(seen) {
        let free = if let Ok(occupancy) = occupancy {
            if let Some(policy) = occupancy.capacity_policy.clone() {
                capacity_policies.push(CapacityObservation {
                    host: host.name.clone(),
                    policy,
                });
            }
            occupancy.free()
        } else {
            unreachable.push(host.name.as_str());
            0
        };
        candidates.push((host.clone(), free));
    }
    (candidates, unreachable, capacity_policies)
}

/// Supervises a launched gang until it settles, then runs its `sync_after`.
///
/// `--drain` used to return having done nothing but launch, while reporting
/// `"supervised": true` and — worse — suppressing the unsupervised warning,
/// because that warning is printed only when `--drain` was *not* passed. So the
/// one caller who had asked for supervision was the one caller never told there
/// was none.
async fn supervise_gang(
    context: &SubmitContext<'_>,
    manifest: &Manifest,
    selected_hosts: &[Host],
    authority: &spacedeck::token::TokenAuthority,
    run_id: &spacedeck::run::RunId,
) -> Result<ExitCode, CliError> {
    let watch_args = WatchArgs {
        gang_id: manifest.manifest.name.clone(),
        run_id: Some(run_id.as_str().to_owned()),
        on: context
            .args
            .on
            .clone()
            .unwrap_or_else(|| manifest.manifest.on.clone()),
        interval: DEFAULT_GANG_WATCH_INTERVAL_SECS,
    };
    let transport = crate::transport_for(context.cli)?;
    let client = JobClient::with_authority(&transport, authority.clone());
    let code = watch_selected(
        context.cli,
        &watch_args,
        &client,
        authority,
        context.inventory,
        selected_hosts,
        run_id,
        spacedeck::ops::ReadBounds::of(context.config),
    )
    .await?;

    // The last rank has reached a terminal state, which is where `sync_after`
    // is documented to fire. Not fatal: the ranks have run and their results
    // are on the fleet whether or not collecting them worked.
    // Reported, not fatal, and specifically never a usage error: by this point
    // the jobs have run, and 2 is reserved for "nothing was executed". A
    // `sync_after` that could not fetch results leaves the drain's own outcome
    // as the exit code.
    if let Err(error) = run_sync_hooks(
        context.cli,
        context.config,
        context.hosts_for,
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

/// Stable machine-readable records emitted by `watch --json`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum GangWatchEvent {
    /// One retained worker reached a terminal status.
    WorkerExited {
        /// Public contract version.
        schema: String,
        /// Watched gang identity.
        gang_id: String,
        /// Worker identity.
        job_id: String,
        /// Host retaining the worker.
        host: String,
        /// Rank, retaining the existing optional string representation.
        rank: Option<String>,
        /// Target status in its stable display representation.
        status: String,
        /// Manifest policy, retaining the existing capitalized spelling.
        policy: String,
    },
    /// Final record for an attached watch.
    Summary {
        /// Public contract version.
        schema: String,
        /// Whether every observed rank completed successfully.
        ok: bool,
        /// Watched gang identity.
        gang_id: String,
        /// Completion or detachment reason.
        outcome: String,
        /// Number of ranks covered by the watch.
        summary: GangWatchSummary,
    },
}

/// Rank count in the existing gang-watch summary contract.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct GangWatchSummary {
    /// Number of retained members in the watch snapshot.
    total: usize,
}

/// Arguments for `watch`.
#[derive(Debug, Args)]
pub struct WatchArgs {
    /// The stored gang identity returned by submission.
    #[arg(value_name = "GANG-ID")]
    pub gang_id: String,

    /// Select one coordinated run when a manifest name has several lineages.
    #[arg(long = "run-id", value_name = "RUN_ID")]
    pub run_id: Option<String>,

    /// Host-set expression to search. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    pub on: String,

    /// Time between polls: a duration such as `2s`, or bare seconds.
    #[arg(
        long,
        value_name = "DURATION",
        default_value_t = 2,
        value_parser = crate::parse_whole_seconds
    )]
    pub interval: u64,
}

impl WatchArgs {
    fn coordinated_run_id(&self) -> Result<Option<spacedeck::run::RunId>, CliError> {
        self.run_id
            .as_deref()
            .map(spacedeck::run::RunId::parse)
            .transpose()
            .map_err(|error| {
                CliError::usage(format!("invalid --run-id: {error}"))
                    .with_code(ErrorCode::InvalidArguments)
            })
    }
}

/// The `summary` that closes a `watch`.
///
/// Every terminal path had one under `--json`: none. The verb emits
/// `worker_exited` events, so it is a stream, and the design says a stream is "closed
/// by a final `summary`" — a reader got the events and then silence, which is
/// what a broken pipe looks like too.
fn close_gang_stream(
    cli: &crate::Cli,
    gang_id: &str,
    total: usize,
    outcome: &str,
    ok: bool,
    run_id: Option<&str>,
) {
    if !cli.json {
        return;
    }
    let event = GangWatchEvent::Summary {
        schema: spacedeck::contract::SCHEMA.to_owned(),
        ok,
        gang_id: gang_id.to_owned(),
        outcome: outcome.to_owned(),
        summary: GangWatchSummary { total },
    };
    let mut body = serde_json::json!(event);
    attach_run_id(&mut body, run_id);
    println!("{body}");
}

/// The label a worker's exit is announced under.
///
/// The `Kill` policy only requests cancellation when somebody is still running.
/// A worker event alone does not prove that cancellation happened; core emits
/// the policy and cancellation outcomes separately. A fully finished gang still
/// retains any nonzero worker result in its final summary.
fn death_event(policy: spacedeck::gang::OnWorkerExit, survivors: usize) -> &'static str {
    use spacedeck::gang::OnWorkerExit;

    match policy {
        OnWorkerExit::Kill if survivors > 0 => "worker_exited (killing the gang)",
        OnWorkerExit::Kill => "worker_exited",
        OnWorkerExit::Notify => "worker_exited (survivors left running)",
        OnWorkerExit::Ignore => "worker_exited (ignored)",
    }
}

/// Projects a core worker event into the existing CLI record.
fn report_worker_exit(
    cli: &crate::Cli,
    gang_id: &str,
    worker: spacedeck::ops::WatchWorkerExit,
    policy: spacedeck::ops::WatchPolicy,
    run_id: Option<&str>,
) {
    if cli.json {
        let event = GangWatchEvent::WorkerExited {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            gang_id: gang_id.to_owned(),
            job_id: worker.job_id,
            host: worker.host,
            rank: worker.rank.map(|rank| rank.to_string()),
            status: worker.status,
            policy: format!("{policy:?}"),
        };
        let mut body = serde_json::json!(event);
        attach_run_id(&mut body, run_id);
        println!("{body}");
    } else {
        let policy = match policy {
            spacedeck::ops::WatchPolicy::Kill => spacedeck::gang::OnWorkerExit::Kill,
            spacedeck::ops::WatchPolicy::Notify => spacedeck::gang::OnWorkerExit::Notify,
            spacedeck::ops::WatchPolicy::Ignore => spacedeck::gang::OnWorkerExit::Ignore,
        };
        println!(
            "{}: rank {} on {} is {}",
            death_event(policy, 0),
            worker
                .rank
                .map_or_else(|| "?".to_owned(), |rank| rank.to_string()),
            worker.host,
            worker.status,
        );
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
pub async fn watch(
    cli: &crate::Cli,
    args: &WatchArgs,
    selected_hosts: &[Host],
    config: &spacedeck::Config,
    inventory: &[Host],
) -> Result<ExitCode, CliError> {
    let requested_run_id = args.coordinated_run_id()?;
    let authority = config.token_authority.as_ref().ok_or_else(|| {
        classify_submit(&spacedeck::schedule::SubmitError::RunCoordinationRequired)
    })?;
    let transport = crate::transport_for(cli)?;
    let client = JobClient::with_authority(&transport, authority.clone());
    // Selection and snapshot are reads before supervision starts, each under
    // the configured deadline.
    let bounds = spacedeck::ops::ReadBounds::of(config);
    let selected = match spacedeck::transport::within(
        &authority.locator,
        bounds.deadline,
        spacedeck::schedule::select_coordinated_run(
            &client,
            authority,
            inventory,
            &args.gang_id,
            requested_run_id.as_ref(),
        ),
    )
    .await
    {
        Ok(selected) => selected,
        Err(spacedeck::schedule::ResumeError::LegacyPlacementRefused { .. })
            if requested_run_id.is_none() =>
        {
            let spec = spacedeck::ops::GangWatchSpec {
                gang_id: args.gang_id.clone(),
                run_id: None,
                on: args.on.clone(),
                interval_secs: args.interval.max(1),
                grace_secs: spacedeck::launch::DEFAULT_KILL_GRACE_SECS,
            };
            let snapshot =
                spacedeck::ops::snapshot_gang_watch(&client, selected_hosts, &spec, bounds)
                    .await
                    .map_err(classify_gang_watch)?;
            return watch_snapshot(cli, args, selected_hosts, &client, snapshot).await;
        }
        Err(error) => return Err(classify_resume(error, &args.on)),
    };
    if selected.record.kind != spacedeck::manifest::ManifestKind::Gang {
        return Err(CliError::classified(
            format!("manifest {:?} is not a gang run", args.gang_id),
            ErrorCode::InvalidManifest,
        ));
    }
    if !cli.json {
        println!("run {}", selected.record.run_id.as_str());
    }
    watch_selected(
        cli,
        args,
        &client,
        authority,
        inventory,
        selected_hosts,
        &selected.record.run_id,
        bounds,
    )
    .await
}

/// Starts supervision from one selected coordinated run.
#[allow(clippy::too_many_arguments)]
async fn watch_selected(
    cli: &crate::Cli,
    args: &WatchArgs,
    client: &JobClient<'_>,
    authority: &spacedeck::token::TokenAuthority,
    inventory: &[Host],
    selected_hosts: &[Host],
    run_id: &spacedeck::run::RunId,
    bounds: spacedeck::ops::ReadBounds,
) -> Result<ExitCode, CliError> {
    let spec = spacedeck::ops::GangWatchSpec {
        gang_id: args.gang_id.clone(),
        run_id: Some(run_id.clone()),
        on: args.on.clone(),
        interval_secs: args.interval.max(1),
        grace_secs: spacedeck::launch::DEFAULT_KILL_GRACE_SECS,
    };
    let snapshot = spacedeck::ops::snapshot_gang_watch_with_authority(
        client,
        authority,
        inventory,
        selected_hosts,
        &spec,
        bounds,
    )
    .await
    .map_err(classify_gang_watch)?;
    watch_snapshot(cli, args, selected_hosts, client, snapshot).await
}

/// Runs a core-validated fixed-membership watch snapshot.
async fn watch_snapshot(
    cli: &crate::Cli,
    args: &WatchArgs,
    hosts: &[Host],
    client: &JobClient<'_>,
    snapshot: spacedeck::ops::GangWatchSnapshot,
) -> Result<ExitCode, CliError> {
    use spacedeck::ops::WatchLifecycle;

    // Keep output identity independent of the snapshot moved into the watch
    // future. The closure needs this stable borrow for its full polling life.
    let selected_run_id = snapshot.run_id.clone();
    let run_id = selected_run_id.as_ref().map(spacedeck::run::RunId::as_str);
    let total = snapshot.members.len();
    let policy = snapshot.policy;
    let (cancel, mut cancelled) = tokio::sync::watch::channel(false);
    let mut requested_cancellation = false;
    let mut uncertain_cancellation = false;
    let result = {
        let operation = run_gang_watch(
            client,
            hosts.to_vec(),
            snapshot,
            std::time::Duration::from_secs(args.interval.max(1)),
            &mut cancelled,
            |event| {
                if let Some(worker) = event.worker_exit {
                    report_worker_exit(cli, &args.gang_id, worker, policy, run_id);
                } else if !cli.json {
                    println!("{}", event.text);
                }
                requested_cancellation |= event.survivor_cancellation.is_some();
                uncertain_cancellation |= matches!(
                    event.kind.as_str(),
                    "cancellation_error" | "cancellation_indeterminate" | "survivor_uncancelled"
                );
                Ok(())
            },
        );
        tokio::pin!(operation);
        tokio::select! {
            result = &mut operation => result,
            _ = tokio::signal::ctrl_c() => {
                let _ = cancel.send(true);
                operation.await
            }
        }
    };
    let (outcome, code) = match result {
        Ok(result) => match result.lifecycle {
            WatchLifecycle::Completed => ("complete", ExitCode::Success),
            WatchLifecycle::Detached | WatchLifecycle::Cancelled => {
                ("cancelled", ExitCode::Cancelled)
            }
            _ if uncertain_cancellation => ("cancellation_incomplete", ExitCode::PartialFailure),
            _ if requested_cancellation => ("cancellation_completed", ExitCode::PartialFailure),
            _ => ("finished_with_failures", ExitCode::PartialFailure),
        },
        Err(error) => {
            eprintln!("spacedeck: {error}");
            ("polling_failed", ExitCode::PartialFailure)
        }
    };
    close_gang_stream(
        cli,
        &args.gang_id,
        total,
        outcome,
        code == ExitCode::Success,
        run_id,
    );
    Ok(code)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{
        CancelOutcome, classify_resume, classify_submit, death_event, status_worth_reading,
    };
    use clap::Parser as _;

    #[test]
    fn coordinated_resume_selector_failures_keep_typed_cli_classes() {
        let id = spacedeck::run::RunId::parse("a".repeat(64)).expect("canonical run id");
        let ambiguous = classify_resume(
            spacedeck::schedule::ResumeError::AmbiguousRuns {
                name: "sweep".to_owned(),
                run_ids: vec![
                    id.clone(),
                    spacedeck::run::RunId::parse("b".repeat(64)).expect("second run id"),
                ],
            },
            "@all",
        );
        assert_eq!(ambiguous.exit, spacedeck::contract::ExitCode::Usage);
        assert_eq!(
            ambiguous.code,
            Some(spacedeck::contract::ErrorCode::InvalidArguments)
        );
        assert!(ambiguous.message.contains("--run-id"));

        let unknown = classify_resume(
            spacedeck::schedule::ResumeError::UnknownRun {
                name: "sweep".to_owned(),
                run_id: id,
            },
            "@all",
        );
        assert_eq!(unknown.exit, spacedeck::contract::ExitCode::Usage);
        assert_eq!(unknown.code, Some(spacedeck::contract::ErrorCode::NotFound));

        let legacy = classify_resume(
            spacedeck::schedule::ResumeError::LegacyPlacementRefused {
                name: "sweep".to_owned(),
            },
            "@all",
        );
        assert_eq!(legacy.exit, spacedeck::contract::ExitCode::Usage);
        assert_eq!(
            legacy.code,
            Some(spacedeck::contract::ErrorCode::InvalidArguments)
        );
    }

    #[test]
    fn submit_run_selection_errors_use_core_error_codes() {
        let error = classify_submit(&spacedeck::schedule::SubmitError::RunSelection(Box::new(
            spacedeck::schedule::ResumeError::UnknownRun {
                name: "sweep".to_owned(),
                run_id: spacedeck::run::RunId::parse("a".repeat(64)).expect("canonical run id"),
            },
        )));
        assert_eq!(error.exit, spacedeck::contract::ExitCode::Usage);
        assert_eq!(error.code, Some(spacedeck::contract::ErrorCode::NotFound));
    }

    /// A token owned by a different submission carries the shared code the
    /// served faces send; one another client is claiming stays retryable.
    #[test]
    fn submit_token_errors_carry_the_shared_classification() {
        let conflict = classify_submit(&spacedeck::schedule::SubmitError::TokenConflict {
            token: "t".to_owned(),
            owner: "o".to_owned(),
        });
        assert_eq!(conflict.exit, spacedeck::contract::ExitCode::Usage);
        assert_eq!(
            conflict.code,
            Some(spacedeck::contract::ErrorCode::InvalidArguments)
        );

        let pending = classify_submit(&spacedeck::schedule::SubmitError::TokenPending {
            token: "t".to_owned(),
        });
        assert_eq!(pending.exit, spacedeck::contract::ExitCode::Usage);
        assert_eq!(pending.retryable, Some(true));
    }

    #[test]
    fn resume_run_id_is_optional_and_requires_canonical_lowercase_hex() {
        let omitted = crate::Cli::try_parse_from(["spacedeck", "resume", "sweep"])
            .expect("resume without a selector remains valid");
        let Some(crate::Command::Resume(args)) = omitted.command else {
            panic!("expected resume command");
        };
        assert_eq!(args.coordinated_run_id().unwrap(), None);

        let selected = crate::Cli::try_parse_from([
            "spacedeck",
            "resume",
            "sweep",
            "--run-id",
            &"a".repeat(64),
        ])
        .expect("canonical selector parses");
        let Some(crate::Command::Resume(args)) = selected.command else {
            panic!("expected resume command");
        };
        assert_eq!(
            args.coordinated_run_id().unwrap().unwrap().as_str(),
            "a".repeat(64)
        );

        let malformed = crate::Cli::try_parse_from([
            "spacedeck",
            "resume",
            "sweep",
            "--run-id",
            &"A".repeat(64),
        ])
        .expect("clap preserves selector for typed validation");
        let Some(crate::Command::Resume(args)) = malformed.command else {
            panic!("expected resume command");
        };
        let error = args
            .coordinated_run_id()
            .expect_err("uppercase is noncanonical");
        assert_eq!(
            error.code,
            Some(spacedeck::contract::ErrorCode::InvalidArguments)
        );
    }

    #[test]
    fn watch_run_id_is_optional_and_uses_the_same_canonical_selector() {
        let omitted = crate::Cli::try_parse_from(["spacedeck", "watch", "gang"])
            .expect("watch without a selector remains valid");
        let Some(crate::Command::Watch(args)) = omitted.command else {
            panic!("expected watch command");
        };
        assert_eq!(args.coordinated_run_id().unwrap(), None);

        let malformed =
            crate::Cli::try_parse_from(["spacedeck", "watch", "gang", "--run-id", &"A".repeat(64)])
                .expect("clap preserves selector for typed validation");
        let Some(crate::Command::Watch(args)) = malformed.command else {
            panic!("expected watch command");
        };
        let error = args
            .coordinated_run_id()
            .expect_err("uppercase is noncanonical");
        assert_eq!(
            error.code,
            Some(spacedeck::contract::ErrorCode::InvalidArguments)
        );
    }

    #[test]
    fn gang_capacity_plan_line_keeps_explicit_warning_and_unknown_diagnostic() {
        let observation = super::CapacityObservation {
            host: "gpu".to_owned(),
            policy: spacedeck::recovery::CapacityPolicy {
                configured: 2,
                effective: 2,
                recovery: spacedeck::recovery::GpuRecovery {
                    state: spacedeck::recovery::RecoveryState::Unknown,
                    cards: Vec::new(),
                    error: Some("recovery probe failed".to_owned()),
                },
                warning: Some("explicit slots remain configured".to_owned()),
            },
        };
        let line = super::capacity_observation_line(&observation);
        assert!(line.contains("slots=2/2"), "{line}");
        assert!(line.contains("recovery=unknown"), "{line}");
        assert!(
            line.contains("warning: explicit slots remain configured"),
            "{line}"
        );
        assert!(line.contains("diagnostic: recovery probe failed"), "{line}");
    }

    #[test]
    fn jobs_default_to_configured_retention() {
        let cli = crate::Cli::try_parse_from(["spacedeck", "jobs"]).unwrap();
        let Some(crate::Command::Jobs(args)) = cli.command else {
            panic!("expected jobs command");
        };
        assert!(!args.no_prune);
        assert_eq!(
            super::listing_retention(&args, 14),
            spacedeck::listing::Retention::Days(14)
        );
    }

    /// `resume` without `--on` is no narrowing, so core places inside
    /// the stored manifest's own `on`. The flag used to default to `@all` and
    /// was passed on as a narrowing that replaced that `on`, so a plain
    /// resume of an `on = "@queues"` sweep placed on every exec host. Only the
    /// manifest search still defaults to `@all`.
    #[test]
    fn resume_without_on_is_no_narrowing_and_searches_everywhere() {
        let cli = crate::Cli::try_parse_from(["spacedeck", "--json", "resume", "sweep", "--plan"])
            .unwrap();
        let Some(crate::Command::Resume(args)) = cli.command else {
            panic!("expected resume command");
        };
        assert_eq!(args.on, None);
        assert_eq!(args.search_expression(), "@all");

        let cli =
            crate::Cli::try_parse_from(["spacedeck", "resume", "sweep", "--on", "queue1"]).unwrap();
        let Some(crate::Command::Resume(args)) = cli.command else {
            panic!("expected resume command");
        };
        assert_eq!(args.on.as_deref(), Some("queue1"));
        assert_eq!(args.search_expression(), "queue1");
    }

    #[test]
    fn jobs_no_prune_selects_the_skip_retention_seam() {
        let cli = crate::Cli::try_parse_from(["spacedeck", "jobs", "--no-prune"]).unwrap();
        let Some(crate::Command::Jobs(args)) = cli.command else {
            panic!("expected jobs command");
        };
        assert!(args.no_prune);
        assert_eq!(
            super::listing_retention(&args, 14),
            spacedeck::listing::Retention::Skip
        );
    }

    #[test]
    fn gang_watch_typed_records_preserve_the_existing_json_fields() {
        let worker = super::GangWatchEvent::WorkerExited {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            gang_id: "gang".to_owned(),
            job_id: "worker".to_owned(),
            host: "node".to_owned(),
            rank: Some("0".to_owned()),
            status: "finished(0)".to_owned(),
            policy: "Kill".to_owned(),
        };
        assert_eq!(
            serde_json::to_value(worker).unwrap(),
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "worker_exited", "gang_id": "gang", "job_id": "worker",
                "host": "node", "rank": "0", "status": "finished(0)", "policy": "Kill"
            })
        );
        let summary = super::GangWatchEvent::Summary {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            ok: false,
            gang_id: "gang".to_owned(),
            outcome: "cancelled".to_owned(),
            summary: super::GangWatchSummary { total: 2 },
        };
        assert_eq!(
            serde_json::to_value(summary).unwrap(),
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "summary", "ok": false, "gang_id": "gang",
                "outcome": "cancelled", "summary": { "total": 2 }
            })
        );
    }

    #[test]
    fn a_log_that_is_still_arriving_is_its_own_proof_the_job_is_running() {
        // `--follow` issued two execs a tick — the log and the status — twice a
        // second, per follower. Bytes arriving are evidence the job is alive;
        // the status is worth asking for once they stop, which is also when the
        // loop has to decide whether to stop.
        assert!(!status_worth_reading(true));
        assert!(status_worth_reading(false));
    }

    #[test]
    fn a_log_generation_change_restarts_rendering_at_zero() {
        let cli = crate::Cli {
            config: None,
            json: false,
            unsafe_any_host: false,
            command: None,
            implicit_tui: false,
        };
        let host = spacedeck::Host {
            name: "edge".to_owned(),
            addr: "edge".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        };
        let id = spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap();
        let view = super::LogView::new(&cli, &id, &host, false);
        let mut cursor = super::LogCursor::new(9, false);
        let record =
            |generation, data: &[u8], next_offset, size| spacedeck::jobs::LogFollowRecord {
                slice: spacedeck::job::LogSlice {
                    data: data.to_vec(),
                    next_offset,
                    size,
                    generation,
                },
                status: spacedeck::job::JobStatus::Running,
            };

        super::render_follow_record(&view, record(1, b"new", 3, 3), &mut cursor);
        assert_eq!(cursor.generation, Some(1));
        assert_eq!(cursor.offset, 3);
        assert!(cursor.emitted);

        super::render_follow_record(&view, record(2, b"", 0, 0), &mut cursor);
        assert_eq!(cursor.generation, Some(2));
        assert_eq!(cursor.offset, 0);
    }

    use spacedeck::gang::OnWorkerExit;
    use spacedeck::schedule::resolve_job_host_sets;

    /// A transport that records the largest number of concurrent host calls.
    ///
    /// The read paths use the same client and therefore need a real client
    /// seam here: testing `for_each_host` alone would still let a caller pass
    /// the default bound by mistake. The first call per host is the capability
    /// probe; the second is the empty poll used by `locate`.
    struct CountingTransport {
        active: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        maximum: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        calls: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
    }

    impl spacedeck::transport::Transport for CountingTransport {
        fn exec<'a>(
            &'a self,
            host: &'a spacedeck::Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> spacedeck::transport::BoxFuture<
            'a,
            Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
        > {
            let host_name = host.name.clone();
            let first = {
                let mut calls = self.calls.lock().expect("counting transport lock");
                let count = calls.entry(host_name.clone()).or_default();
                let first = *count == 0;
                *count += 1;
                first
            };
            let active = std::sync::Arc::clone(&self.active);
            let maximum = std::sync::Arc::clone(&self.maximum);
            Box::pin(async move {
                let current = active.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                maximum.fetch_max(current, std::sync::atomic::Ordering::Relaxed);
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                active.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                let stdout = if first {
                    format!(
                        "uname=Linux x86_64\nhost={host_name}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={host_name}\nboot_id=boot-{host_name}\nhome=/tmp\n"
                    )
                } else {
                    format!("boot_id\tboot-{host_name}\npoll_complete\t0\n")
                };
                Ok(spacedeck::transport::ExecOutcome {
                    exit: Some(0),
                    stdout,
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn a_read_lookup_uses_the_configured_host_concurrency() {
        let active = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let maximum = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let transport = CountingTransport {
            active,
            maximum: std::sync::Arc::clone(&maximum),
            calls: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        };
        let hosts: Vec<_> = (0..4)
            .map(|index| spacedeck::Host {
                name: format!("host-{index}"),
                addr: format!("host-{index}"),
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 1,
                slots_explicit: false,
                strict_gpu: false,
                path: None,
                state_root: None,
                mac: None,
            })
            .collect();
        let client = spacedeck::jobs::JobClient::new(&transport);
        let id =
            spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").expect("test job id");

        assert!(!matches!(
            super::locate(
                &client,
                &hosts,
                &id,
                spacedeck::ops::ReadBounds::new(1, std::time::Duration::ZERO)
            )
            .await,
            spacedeck::ops::JobLookup::Found { .. }
        ));
        assert_eq!(maximum.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    fn prefix_report(ids: &[&str]) -> spacedeck::job::PollReport {
        spacedeck::job::PollReport {
            boot_id: "boot".to_owned(),
            jobs: ids
                .iter()
                .map(|raw| spacedeck::job::JobObservation {
                    id: spacedeck::job::JobId::parse(raw).expect("test job id"),
                    status: spacedeck::job::JobStatus::Running,
                    run_id: None,
                    run_id_error: None,
                    liveness_error: None,
                    pgid: None,
                    group_alive: true,
                    supervisor_alive: true,
                    start_key: None,
                    tag: None,
                    manifest: None,
                    gang: None,
                    tenant: false,
                })
                .collect(),
        }
    }

    fn prefix_cli(json: bool) -> crate::Cli {
        crate::Cli {
            config: None,
            json,
            unsafe_any_host: false,
            command: None,
            implicit_tui: false,
        }
    }

    #[test]
    fn an_incomplete_prefix_scan_cannot_authorize_a_cancel_from_one_visible_match() {
        let id = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
        let hosts = [
            spacedeck::Host {
                name: "down".to_owned(),
                addr: "down".to_owned(),
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 1,
                slots_explicit: false,
                strict_gpu: false,
                path: None,
                state_root: None,
                mac: None,
            },
            spacedeck::Host {
                name: "answer".to_owned(),
                addr: "answer".to_owned(),
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 1,
                slots_explicit: false,
                strict_gpu: false,
                path: None,
                state_root: None,
                mac: None,
            },
        ];
        let reports = vec![
            Err(spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::Unreachable {
                    host: "down".to_owned(),
                    message: "simulated unreachable host".to_owned(),
                },
            )),
            Ok(prefix_report(&[id])),
        ];

        let error =
            super::resolve_prefix_matches(&prefix_cli(false), &hosts, reports, "01M0Q9", "@all")
                .expect_err("one visible match cannot prove a prefix is unique");

        assert_eq!(error.kind, spacedeck::ops::FleetErrorKind::Transport);
        assert_eq!(error.host.as_deref(), Some("down"));
        assert!(error.retryable);
        assert!(error.message.contains("1 of 2 host poll(s) failed"));
        assert!(error.message.contains("down"));
        assert!(error.message.contains("use a complete job id"));
    }

    #[test]
    fn complete_prefix_scans_keep_unique_resolution_and_ambiguity_refusal() {
        let first = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
        let second = "sd-01M0Q9KG24AKFRJAP7M14T8P40";
        let hosts = [
            spacedeck::Host {
                name: "first".to_owned(),
                addr: "first".to_owned(),
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 1,
                slots_explicit: false,
                strict_gpu: false,
                path: None,
                state_root: None,
                mac: None,
            },
            spacedeck::Host {
                name: "second".to_owned(),
                addr: "second".to_owned(),
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 1,
                slots_explicit: false,
                strict_gpu: false,
                path: None,
                state_root: None,
                mac: None,
            },
        ];

        let unique = super::resolve_prefix_matches(
            &prefix_cli(true),
            &hosts[..1],
            vec![Ok(prefix_report(&[first]))],
            "01M0Q9",
            "@all",
        )
        .expect("a complete scan with one match resolves");
        assert_eq!(unique.as_str(), first);

        let ambiguous = super::resolve_prefix_matches(
            &prefix_cli(true),
            &hosts,
            vec![Ok(prefix_report(&[first])), Ok(prefix_report(&[second]))],
            "01M0Q9KG24AKFRJAP7M14T8",
            "@all",
        )
        .expect_err("a complete scan with two matches remains ambiguous");
        assert_eq!(ambiguous.kind, spacedeck::ops::FleetErrorKind::Refused);
        assert!(ambiguous.message.contains(first));
        assert!(ambiguous.message.contains(second));
        assert!(ambiguous.message.contains("give enough of an id"));
    }

    fn printer() -> super::Printer {
        super::Printer {
            json: false,
            run_id: None,
            placed: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    #[test]
    fn a_drain_that_fails_before_any_placement_exits_as_its_error_says() {
        // With nothing on a host the typed error's own class stands: a fleet
        // that did not answer is 3, a refusal is 2.
        let observer = printer();
        assert_eq!(i32::from(observer.failure_code(ExitCode::TotalFailure)), 3);
        assert_eq!(i32::from(observer.failure_code(ExitCode::Usage)), 2);
    }

    #[test]
    fn a_submit_that_fails_after_its_claim_never_exits_two() {
        // The token is claimed and the manifest stored before a drain starts,
        // so "nothing was executed" is false even with no job placed.
        let observer = printer();
        assert_eq!(i32::from(observer.after_claim(ExitCode::Usage)), 3);
        assert_eq!(i32::from(observer.after_claim(ExitCode::TotalFailure)), 3);
    }

    #[test]
    fn a_drain_that_fails_after_a_placement_is_partial_and_never_a_usage_error() {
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
        // Something ran and runs on. Whatever went wrong next, the caller
        // must not be told that a retry costs nothing, nor that everything
        // failed.
        assert_eq!(i32::from(observer.failure_code(ExitCode::Usage)), 1);
        assert_eq!(i32::from(observer.after_claim(ExitCode::Usage)), 1);
    }

    fn unreachable_edge() -> JobClientError {
        JobClientError::Transport(spacedeck::transport::TransportError::Unreachable {
            host: "edge".to_owned(),
            message: "connection refused".to_owned(),
        })
    }

    #[test]
    fn a_failure_summary_carries_the_error_class_when_it_is_known() {
        // The closing `summary` of a drain that failed says what the error
        // envelope of a non-streaming verb would: code, host, retryability.
        let body = failure_summary("submit", &CliError::from(unreachable_edge()), false, false);
        assert_eq!(body["type"], "summary");
        assert_eq!(body["ok"], false);
        assert_eq!(body["command"], "submit");
        assert_eq!(body["code"], "unreachable");
        assert_eq!(body["host"], "edge");
        assert_eq!(body["retryable"], true);
        assert_eq!(body["placed_before_failure"], false);

        // Unknown is absent, never null.
        let plain = failure_summary("resume", &CliError::usage("no class"), true, false);
        assert!(plain.get("code").is_none(), "{plain}");
        assert!(plain.get("host").is_none(), "{plain}");
        assert!(plain.get("retryable").is_none(), "{plain}");
        assert_eq!(plain["placed_before_failure"], true);
    }

    #[test]
    fn coordinated_prelaunch_errors_keep_claim_and_uncertainty_reporting() {
        let run_id = spacedeck::run::RunId::parse("a".repeat(64)).expect("canonical run id");
        let errors = [
            spacedeck::schedule::SubmitError::PreLaunchHook {
                detail: "sync_before: no sync profile \"push-code\"".to_owned(),
            },
            spacedeck::schedule::SubmitError::RunProgressUnknown {
                run_id,
                detail: "the durable hook completion is unknown".to_owned(),
            },
            spacedeck::schedule::SubmitError::TokenExecutionUnknown {
                token: "test-token".to_owned(),
                owner: "run-owner".to_owned(),
                detail: "no execution proof".to_owned(),
            },
        ];
        let cli = crate::Cli {
            config: None,
            json: false,
            unsafe_any_host: false,
            command: None,
            implicit_tui: false,
        };

        for error in errors {
            let classified = classify_submit(&error);
            let indeterminate = super::submit_error_is_indeterminate(&error);
            let body = failure_summary("submit", &classified, false, indeterminate);
            assert_eq!(classified.exit, ExitCode::TotalFailure, "{error}");
            assert_eq!(
                super::report_matrix_submit_failure(&cli, &printer(), &error),
                ExitCode::TotalFailure,
                "{error}"
            );
            if matches!(
                error,
                spacedeck::schedule::SubmitError::PreLaunchHook { .. }
                    | spacedeck::schedule::SubmitError::RunProgressUnknown { .. }
            ) {
                assert_eq!(classified.code, Some(ErrorCode::Internal), "{error}");
            }
            assert!(indeterminate, "{error}");
            assert_eq!(body["ok"], false, "{error}");
            assert_eq!(body["indeterminate"], true, "{error}");
        }
    }

    #[test]
    fn an_unavailable_lookup_names_its_host_only_when_it_has_one() {
        let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
        let one = spacedeck::ops::JobLookupEvidence {
            queried: 1,
            answered: 0,
            failed: 1,
            failures: vec![spacedeck::ops::JobLookupFailure {
                host: "ghost".to_owned(),
                kind: spacedeck::ops::FleetErrorKind::Transport,
                retryable: true,
                message: "connection refused".to_owned(),
                truncated: false,
            }],
            omitted_failures: 0,
        };
        let body = lookup_unavailable_body("job", &id, &one);
        assert_eq!(body["ok"], false);
        assert_eq!(body["code"], "unreachable");
        assert_eq!(body["kind"], "transport");
        assert_eq!(body["host"], "ghost");
        assert_eq!(body["retryable"], true);
        assert_eq!(body["lookup"]["failed"], 1);

        let none = spacedeck::ops::JobLookupEvidence {
            queried: 2,
            answered: 0,
            failed: 2,
            failures: Vec::new(),
            omitted_failures: 2,
        };
        let body = lookup_unavailable_body("logs", &id, &none);
        assert_eq!(body["code"], "unreachable");
        assert!(body.get("host").is_none(), "{body}");
        assert_eq!(body["retryable"], false);
    }

    #[test]
    fn an_indeterminate_cancel_is_reported_as_unconfirmed() {
        let (word, detail) = super::describe(CancelOutcome::Indeterminate);
        assert_eq!(word, "indeterminate");
        assert!(detail.contains("did not confirm cancellation"));
    }

    #[test]
    fn ambiguous_submit_errors_never_use_the_nothing_executed_code() {
        let launch = spacedeck::jobs::JobClientError::LaunchIndeterminate {
            id: "sd-01M0Q9KG24AKFRJAP7M14T8P3F".to_owned(),
            host: "edge".to_owned(),
            reason: "ack lost".to_owned(),
        };
        assert!(super::submission_error_is_indeterminate(&launch));
        let cleanup = spacedeck::jobs::JobClientError::GangCleanupUnresolved {
            submission_id: "submission-a".to_owned(),
            source: Box::new(spacedeck::jobs::JobClientError::NoCapacity {
                host: "edge".to_owned(),
                wanted: 1,
            }),
            unresolved: 1,
            first_job_id: "sd-01M0Q9KG24AKFRJAP7M14T8P3F".to_owned(),
            reason: "cancellation returned Unkillable".to_owned(),
        };
        assert!(super::submission_error_is_indeterminate(&cleanup));
        for progress in [
            spacedeck::jobs::JobClientError::SubmissionRecordUnavailable {
                host: "authority".to_owned(),
                message: "progress acknowledgement lost".to_owned(),
            },
            spacedeck::jobs::JobClientError::SubmissionRecordConflict {
                host: "authority".to_owned(),
                expected: "before".to_owned(),
                actual: "after".to_owned(),
            },
        ] {
            assert!(super::submission_error_is_indeterminate(&progress));
        }
        assert!(!super::submission_error_is_indeterminate(
            &spacedeck::jobs::JobClientError::NoCapacity {
                host: "edge".to_owned(),
                wanted: 1,
            }
        ));
    }

    #[test]
    fn acknowledged_run_progress_loss_is_indeterminate_before_observer_placement() {
        let run_id = spacedeck::run::RunId::parse("c".repeat(64)).expect("canonical run id");
        let job_id = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
        let error = spacedeck::jobs::JobClientError::AcknowledgedRunProgress {
            run_id: run_id.clone(),
            member_id: "member-7".to_owned(),
            job_id: job_id.to_owned(),
            host: "acknowledged-target".to_owned(),
            source: Box::new(spacedeck::jobs::JobClientError::RunSidecarUnavailable {
                host: "authority-store".to_owned(),
                message: "write acknowledgement was lost".to_owned(),
            }),
        };

        assert_eq!(error.host(), Some("authority-store"));

        let classified = super::CliError::from(error.clone());
        assert_eq!(classified.exit, spacedeck::contract::ExitCode::TotalFailure);
        assert_eq!(
            classified.code,
            Some(spacedeck::contract::ErrorCode::Internal)
        );
        assert_eq!(classified.host.as_deref(), Some("authority-store"));
        assert_eq!(classified.retryable, Some(false));
        for context in [run_id.as_str(), "member-7", job_id, "acknowledged-target"] {
            assert!(
                classified.message.contains(context),
                "classified error lost context {context:?}: {}",
                classified.message
            );
        }
        let indeterminate = super::submission_error_is_indeterminate(&error);
        assert!(
            indeterminate,
            "acknowledged target work makes progress loss indeterminate"
        );
        let summary = super::failure_summary("submit", &classified, false, indeterminate);
        assert_eq!(summary["indeterminate"], true);
        assert_eq!(summary["placed_before_failure"], false);
        assert_eq!(summary["host"], "authority-store");
        assert_eq!(summary["retryable"], false);
        assert_eq!(summary["error"], classified.message);
    }

    #[test]
    fn partial_gang_failure_keeps_acknowledged_observer_count_and_is_not_retryable() {
        use spacedeck::schedule::DrainObserver as _;

        let error = spacedeck::jobs::JobClientError::PartialGangLaunch {
            submission_id: "submission-a".to_owned(),
            acknowledged: vec![spacedeck::jobs::GangRankAcknowledgement {
                rank: 0,
                host: "alpha".to_owned(),
                job_id: spacedeck::job::JobId::mint(),
                origin: spacedeck::jobs::SubmitOrigin::Created,
            }],
            source: Box::new(spacedeck::jobs::JobClientError::RemoteFailed {
                operation: "launch gang rank".to_owned(),
                host: "beta".to_owned(),
                exit: 23,
                stderr: "rank launch refused".to_owned(),
            }),
        };
        let classified = super::CliError::from(error.clone());
        let observer = super::GangObserver::default();
        observer.placed(&spacedeck::schedule::JobOutcome {
            index: 0,
            id: spacedeck::job::JobId::mint(),
            host: "alpha".to_owned(),
            tag: None,
            status: spacedeck::job::JobStatus::Running,
            slots: 1,
            placed_at_unix_ms: 0,
        });

        let indeterminate = super::submission_error_is_indeterminate(&error);
        let summary = super::failure_summary(
            "submit",
            &classified,
            observer.anything_placed(),
            indeterminate,
        );
        assert_eq!(observer.placed_count(), 1);
        assert_eq!(classified.exit, spacedeck::contract::ExitCode::TotalFailure);
        assert_eq!(
            classified.code,
            Some(spacedeck::contract::ErrorCode::Internal)
        );
        assert_eq!(classified.host.as_deref(), Some("beta"));
        assert_eq!(classified.retryable, Some(false));
        assert!(indeterminate);
        assert_eq!(summary["ok"], false);
        assert_eq!(summary["placed_before_failure"], true);
        assert_eq!(summary["indeterminate"], true);
        assert_eq!(summary["code"], "internal");
        assert_eq!(summary["host"], "beta");
        assert_eq!(summary["retryable"], false);
        assert!(summary["error"].as_str().unwrap().contains("submission-a"));
        assert!(
            summary["error"]
                .as_str()
                .unwrap()
                .contains("rank launch refused")
        );
    }

    #[test]
    fn ambiguous_cancel_errors_are_explicitly_classified() {
        let timeout = spacedeck::jobs::JobClientError::Transport(
            spacedeck::transport::TransportError::TimedOut {
                host: "edge".to_owned(),
                timeout_ms: 1_000,
            },
        );
        assert!(super::cancel_error_is_indeterminate(&timeout));
        assert!(!super::cancel_error_is_indeterminate(
            &spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::AuthFailed {
                    host: "edge".to_owned(),
                    message: "no key".to_owned(),
                }
            )
        ));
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
        // Neither can text outside the ULID alphabet or past its first
        // character's range, which used to cost a fleet scan and, with a host
        // down, a `retryable` answer for an id no retry could find.
        for text in [
            "",
            "sd-",
            "../etc",
            "sd-../..",
            "01M1-EGR1",
            "01m1 egr1",
            "nonsense",
            "sd-ILOU",
            "01MI",
            "8ZZZ",
        ] {
            assert_eq!(super::as_id_prefix(text), None, "{text}");
        }

        // A whole id is not a prefix either — it is handled before this, and
        // admitting it here would turn the one free lookup into a fleet scan.
        assert_eq!(super::as_id_prefix("sd-01M1EGR1YHKYJP90VW9KK3DS2K"), None);
    }

    #[test]
    fn a_job_id_is_read_in_either_case() {
        // `logs --help` says the `sd-` is optional and case does not matter;
        // `SD-01j` and a lowercased whole id were refused as "not a job id".
        // Crockford base32 is case-insensitive, so both name what they look
        // like.
        assert_eq!(super::as_id_prefix("SD-01j").as_deref(), Some("01J"));
        let whole = "sd-01M1EGR1YHKYJP90VW9KK3DS2K";
        for text in [
            whole.to_owned(),
            whole.to_lowercase(),
            whole[3..].to_owned(),
            whole.to_uppercase(),
        ] {
            assert_eq!(
                super::whole_id(&text).map(|id| id.to_string()).as_deref(),
                Some(whole),
                "{text}"
            );
        }
        // Case folding is ASCII only: U+017F LATIN SMALL LETTER LONG S
        // uppercases to `S` under Unicode rules and scanned the fleet.
        assert_eq!(super::as_id_prefix("01\u{17f}"), None);
        for text in [
            "../etc",
            "sd-01M1EGR1YHKYJP90VW9KK3DS2",
            "sd-01M1EGR1YHKYJP90VW9KK3DS2KX",
        ] {
            assert!(super::whole_id(text).is_none(), "{text}");
        }
    }

    #[test]
    fn an_ambiguous_prefix_names_candidates_without_filling_the_screen() {
        let matches: Vec<(
            String,
            spacedeck::job::JobId,
            spacedeck::job::JobStatus,
            Option<String>,
        )> = (0..21)
            .map(|n| {
                // Six characters of shared prefix, then twenty that differ.
                let id =
                    spacedeck::job::JobId::parse(&format!("sd-01M1FH{:0>20}", format!("{n:X}")))
                        .unwrap();
                (
                    "fieldnode".to_owned(),
                    id,
                    spacedeck::job::JobStatus::Exited(0),
                    None,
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
    fn an_ambiguous_prefix_names_a_candidate_liveness_diagnostic() {
        let id = spacedeck::job::JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
        let matches = vec![(
            "edge".to_owned(),
            id,
            spacedeck::job::JobStatus::Running,
            Some("supervisor_liveness_unknown".to_owned()),
        )];
        let message = super::ambiguous("01M0Q9", &matches);
        assert!(
            message.contains("liveness unknown: supervisor_liveness_unknown"),
            "{message}"
        );
    }

    #[test]
    fn an_age_cell_says_unknown_rather_than_guessing() {
        assert_eq!(super::age_column(Some(0)), "0s");
        assert_eq!(super::age_column(Some(3600)), "1h");
        assert_eq!(super::age_column(None), "-");
    }

    #[test]
    fn job_listing_json_omits_old_optional_diagnostics_and_carries_unknown_liveness() {
        let id = spacedeck::job::JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
        let healthy = spacedeck::listing::JobRecord {
            host: "edge".to_owned(),
            job_id: id.clone(),
            tag: None,
            manifest_id: None,
            run_id: None,
            run_id_error: None,
            gang_id: None,
            status: spacedeck::job::JobStatus::Running,
            liveness_error: None,
        };
        let body = healthy.to_json();
        assert!(body.get("liveness_error").is_none(), "{body}");

        let uncertain = spacedeck::listing::JobRecord {
            liveness_error: Some("process_group_liveness_unknown".to_owned()),
            ..healthy
        };
        let body = uncertain.to_json();
        assert_eq!(body["liveness_error"], "process_group_liveness_unknown");
        assert_eq!(body["status"], "running");

        let coordinated = spacedeck::listing::JobRecord {
            run_id: Some(spacedeck::run::RunId::parse("c".repeat(64)).expect("fixture run id")),
            run_id_error: Some("run_id_mismatch".to_owned()),
            ..uncertain
        };
        let body = coordinated.to_json();
        assert_eq!(body["run_id"], "c".repeat(64));
        assert_eq!(body["run_id_error"], "run_id_mismatch");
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
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        }
    }

    #[cfg(unix)]
    fn private_cli_fixture_root(label: &str) -> std::path::PathBuf {
        use std::os::unix::fs::DirBuilderExt as _;
        use std::os::unix::fs::PermissionsExt as _;

        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

        let temporary = std::env::temp_dir();
        assert!(temporary.is_absolute(), "temporary root must be absolute");
        for _ in 0..64 {
            let nonce = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |duration| duration.as_nanos());
            let sequence = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let root = temporary.join(format!(
                "spacedeck-cli-{label}-{}-{nonce}-{sequence}",
                std::process::id()
            ));
            let mut builder = std::fs::DirBuilder::new();
            builder.mode(0o700);
            match builder.create(&root) {
                Ok(()) => {
                    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
                        .expect("restrict exclusive fixture root");
                    assert!(root.is_absolute(), "fixture root must be absolute");
                    let metadata = std::fs::metadata(&root).expect("fixture root metadata");
                    assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
                    return root;
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => panic!("create exclusive fixture root: {error}"),
            }
        }
        panic!("could not allocate a unique private fixture root");
    }

    #[cfg(unix)]
    fn assert_private_fixture_dir(path: &std::path::Path) {
        use std::os::unix::fs::PermissionsExt as _;

        assert!(path.is_absolute(), "fixture state root must be absolute");
        let metadata = std::fs::metadata(path).expect("fixture state root metadata");
        assert!(metadata.is_dir(), "fixture state root must be a directory");
        assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
    }

    #[cfg(unix)]
    async fn wait_for_fixture_run_member_quiescence(
        client: &spacedeck::jobs::JobClient<'_>,
        host: &Host,
        run: &spacedeck::run::RunRecord,
    ) {
        assert_eq!(run.members.len(), 1, "fixture run must have one member");
        assert_eq!(
            run.permits.len(),
            1,
            "fixture run must have one member permit"
        );
        let permit = &run.permits[0];
        assert_eq!(
            permit.member_id, run.members[0].id,
            "fixture permit must identify the complete member set"
        );
        assert_eq!(permit.host, host.name, "fixture permit host must be pinned");
        let job_id = spacedeck::job::JobId::parse(&permit.job_id)
            .expect("fixture permit contains a canonical job id");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            // All already enumerates retained jobs; extra IDs would duplicate
            // their rows. Filter the complete decoded report by the permit's
            // exact ID so another member cannot establish quiescence.
            let report = client
                .poll_scoped(host, &[], spacedeck::launch::PollScope::All)
                .await
                .expect("poll exact fixture run member for cleanup proof");
            let members: Vec<_> = report
                .jobs
                .iter()
                .filter(|observation| observation.id == job_id)
                .collect();
            assert!(
                members.len() <= 1,
                "exact permit id has duplicate observations"
            );
            if let Some(member) = members.first()
                && member.run_id.as_ref() == Some(&run.run_id)
                && member.run_id_error.is_none()
                && member.manifest.as_deref() == Some(run.manifest_id.as_str())
                && member.liveness_error.is_none()
                && member.status.is_terminal()
                && !member.group_alive
                && !member.supervisor_alive
                && member.reconcile(&report.boot_id).is_terminal()
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!(
            "retain private fixture root until exact run member is terminal and diagnostic-free"
        );
    }

    #[cfg(unix)]
    fn local_fixture_host_transport() -> spacedeck::local::HostTransport {
        spacedeck::local::HostTransport::from_ssh(spacedeck::ssh::SshTransport::new(
            spacedeck::ssh::SshConfigFile::default(),
            "fixture-user".to_owned(),
        ))
    }

    #[cfg(unix)]
    fn assert_local_fixture_identity(transport: &spacedeck::local::HostTransport, host: &Host) {
        let identity = spacedeck::transport::Transport::approval_identity(transport, host)
            .expect("local fixture approval identity");
        assert_eq!(identity["backend"], "local");
    }

    const FOLLOW_JOB_ID: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";

    /// A job directory on a local state root holding `events.jsonl`, read
    /// back through the same `outcome` call `job <id>` makes.
    ///
    /// Returns the record and the root to remove afterwards.
    #[cfg(unix)]
    async fn stored_job_outcome(
        label: &str,
        journal: Option<&str>,
    ) -> (
        spacedeck::launch::JobOutcomeRecord,
        JobId,
        std::path::PathBuf,
    ) {
        let root = std::env::temp_dir().join(format!(
            "spacedeck-cli-job-events-{label}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("test root");
        let mut host = test_host("local");
        host.state_root = Some(root.join("state").to_string_lossy().into_owned());
        let id = JobId::parse(FOLLOW_JOB_ID).expect("fixture id");

        let transport = spacedeck::transport::LocalTransport::new();
        let client = JobClient::new(&transport);
        let context = client.context(&host).await.expect("local context");
        let dir = std::path::PathBuf::from(context.state_root.job_dir(&id));
        std::fs::create_dir_all(&dir).expect("job dir");
        std::fs::write(dir.join("status"), "exited:0\n").expect("status");
        std::fs::write(dir.join("result_line"), "loss=0.5\n").expect("result");
        if let Some(text) = journal {
            std::fs::write(dir.join("events.jsonl"), text).expect("journal");
        }
        let outcome = client.outcome(&host, &id).await.expect("outcome");
        (outcome, id, root)
    }

    fn journal_fixture() -> String {
        let foreign = "sd-01M0Q9KG24AKFRJAP7M14T8P3E";
        [
            format!(
                r#"{{"schema":"spacedeck/lifecycle-v1","event":"supervisor_started","job_id":"{FOLLOW_JOB_ID}"}}"#
            ),
            "this is not json".to_owned(),
            format!(
                r#"{{"schema":"spacedeck/lifecycle-v1","event":"payload_started","job_id":"{FOLLOW_JOB_ID}"}}"#
            ),
            format!(
                r#"{{"schema":"spacedeck/lifecycle-v1","event":"killed","job_id":"{foreign}"}}"#
            ),
            format!(
                r#"{{"schema":"spacedeck/lifecycle-v1","event":"payload_exited","job_id":"{FOLLOW_JOB_ID}"}}"#
            ),
        ]
        .join("\n")
            + "\n"
    }

    /// Part 2: `job <id>` carries the journal the outcome read, in
    /// order, with the unreadable count beside it, under the server's names.
    #[cfg(unix)]
    #[tokio::test]
    async fn job_answer_carries_the_lifecycle_journal_in_order() {
        let (outcome, id, root) = stored_job_outcome("journal", Some(&journal_fixture())).await;
        let status = JobStatus::Exited(0);
        let view = JobDetailView {
            id: &id,
            host: "local",
            status: &status,
            liveness_error: None,
            outcome: &outcome,
            meta: None,
            telemetry_context: None,
        };

        let body = view.json();
        assert_eq!(body["status"], "exited:0");
        assert_eq!(body["result_line"], "loss=0.5");
        let events = body["events"].as_array().expect("events array");
        assert_eq!(
            events
                .iter()
                .map(|e| e["event"].as_str().unwrap_or_default())
                .collect::<Vec<_>>(),
            ["supervisor_started", "payload_started", "payload_exited"]
        );
        assert!(
            events
                .iter()
                .all(|e| e["schema"] == spacedeck::job::LIFECYCLE_EVENT_SCHEMA),
            "every line carries its schema: {events:?}"
        );
        assert_eq!(body["events_skipped"], 2);

        let text = view.text_lines();
        assert_eq!(text[0], format!("job    {FOLLOW_JOB_ID}"));
        assert_eq!(text[2], "status exited:0");
        assert_eq!(text[3], "result loss=0.5");
        assert_eq!(
            &text[4..],
            [
                "events      3 recorded, 2 unreadable",
                "  supervisor_started",
                "  payload_started",
                "  payload_exited",
            ]
        );

        let _ = std::fs::remove_dir_all(root);
    }

    /// A job from before the journal existed answers exactly as it always
    /// did: no `events` key, no `events` line.
    #[cfg(unix)]
    #[tokio::test]
    async fn job_answer_says_nothing_about_an_empty_journal() {
        let (outcome, id, root) = stored_job_outcome("empty", None).await;
        let status = JobStatus::Exited(0);
        let view = JobDetailView {
            id: &id,
            host: "local",
            status: &status,
            liveness_error: None,
            outcome: &outcome,
            meta: None,
            telemetry_context: None,
        };

        let body = view.json();
        assert!(body.get("events").is_none(), "{body}");
        assert!(body.get("events_skipped").is_none(), "{body}");
        let text = view.text_lines();
        assert!(
            text.iter().all(|line| !line.starts_with("events")),
            "{text:?}"
        );
        assert_eq!(text.last().map(String::as_str), Some("result loss=0.5"));

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn job_detail_carries_liveness_unknown_without_rewriting_status() {
        let id = JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
        let status = JobStatus::Running;
        let outcome = spacedeck::launch::JobOutcomeRecord::default();
        let view = JobDetailView {
            id: &id,
            host: "local",
            status: &status,
            liveness_error: Some("missing_process_group_id"),
            outcome: &outcome,
            meta: None,
            telemetry_context: None,
        };

        let body = view.json();
        assert_eq!(body["status"], "running");
        assert_eq!(body["liveness_error"], "missing_process_group_id");
        let lines = view.text_lines();
        assert!(
            lines
                .iter()
                .any(|line| line == "liveness unknown: missing_process_group_id"),
            "{lines:?}"
        );
    }

    #[test]
    fn job_detail_adds_diagnostic_context_and_bounded_stderr_without_changing_status() {
        let id = JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
        let status = JobStatus::Exited(17);
        let context =
            spacedeck::job_diagnostics::TelemetryContext::unavailable("cli", "ring unavailable");
        let outcome = spacedeck::launch::JobOutcomeRecord {
            stderr_tail: Some("first\nsecond\n".to_owned()),
            stderr_tail_truncated: true,
            ..spacedeck::launch::JobOutcomeRecord::default()
        };
        let view = JobDetailView {
            id: &id,
            host: "local",
            status: &status,
            liveness_error: None,
            outcome: &outcome,
            meta: None,
            telemetry_context: Some(&context),
        };

        let body = view.json();
        assert_eq!(body["status"], "exited:17");
        assert_eq!(
            body["telemetry_context"],
            serde_json::to_value(&context).expect("context serialises")
        );
        assert_eq!(body["stderr_tail"], "first\nsecond\n");
        assert_eq!(body["stderr_tail_truncated"], true);

        let lines = view.text_lines();
        assert!(lines.iter().any(|line| line.contains("ring unavailable")));
        assert!(lines.iter().any(|line| line == "stderr tail"));
        assert!(lines.iter().any(|line| line == "  first"));
        assert!(lines.iter().any(|line| line == "stderr tail truncated"));
    }

    /// The tail is bounded the way the cockpit bounds it: the header says how
    /// many are hidden and the last twelve keep their order.
    #[test]
    fn a_long_journal_shows_its_last_twelve_events() {
        let journal = spacedeck::job::LifecycleJournal {
            events: (0..LIFECYCLE_ROWS + 3)
                .map(|n| spacedeck::job::LifecycleEvent {
                    event: format!("event_{n}"),
                    schema: spacedeck::job::LIFECYCLE_EVENT_SCHEMA.to_owned(),
                })
                .collect(),
            skipped: 0,
        };
        let lines = lifecycle_lines(&journal);
        assert_eq!(
            lines[0],
            format!(
                "events      {} recorded, last {LIFECYCLE_ROWS} shown",
                LIFECYCLE_ROWS + 3
            )
        );
        assert_eq!(lines.len() - 1, LIFECYCLE_ROWS);
        assert_eq!(lines[1], "  event_3");
        assert_eq!(
            lines[LIFECYCLE_ROWS],
            format!("  event_{}", LIFECYCLE_ROWS + 2)
        );

        let foreign = spacedeck::job::LifecycleJournal {
            events: vec![spacedeck::job::LifecycleEvent {
                event: "killed".to_owned(),
                schema: "spacedeck/lifecycle-v9".to_owned(),
            }],
            skipped: 0,
        };
        assert_eq!(
            lifecycle_lines(&foreign),
            [
                "events      1 recorded",
                "  killed (spacedeck/lifecycle-v9)"
            ]
        );
    }

    #[derive(Default)]
    struct CapturedLogSink {
        events: std::sync::Mutex<Vec<crate::output::LogEvent>>,
        lines: std::sync::Mutex<Vec<String>>,
        diagnostics: std::sync::Mutex<Vec<String>>,
    }

    impl super::LogSink for CapturedLogSink {
        fn event(&self, event: &crate::output::LogEvent) {
            self.events
                .lock()
                .expect("captured log events lock")
                .push(event.clone());
        }

        fn line(&self, text: &str) {
            self.lines
                .lock()
                .expect("captured log lines lock")
                .push(text.to_owned());
        }

        fn diagnostic(&self, text: &str) {
            self.diagnostics
                .lock()
                .expect("captured log diagnostics lock")
                .push(text.to_owned());
        }
    }

    /// A target that drops the long-lived channel after one framed prefix.
    ///
    /// Subsequent bounded reads model a rotation followed by a terminal log.
    /// The call order is deliberately strict: it catches an extra status read,
    /// a duplicated reconnect, or a skipped slice while exercising the real
    /// `JobClient` adapter and its wire parsers.
    struct ReconnectingLogTransport {
        calls: std::sync::Arc<std::sync::Mutex<usize>>,
    }

    impl ReconnectingLogTransport {
        fn next_call(&self) -> usize {
            let mut calls = self.calls.lock().expect("reconnecting log calls lock");
            let call = *calls;
            *calls += 1;
            call
        }
    }

    impl spacedeck::transport::Transport for ReconnectingLogTransport {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> spacedeck::transport::BoxFuture<
            'a,
            Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
        > {
            let call = self.next_call();
            let stdout = match call {
                // Capability probe, before any log operation.
                0 => format!(
                    "uname=Linux x86_64\nhost={}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={}\nboot_id=boot-{}\nhome=/tmp\n",
                    host.name, host.name, host.name
                ),
                // Resume after the dropped channel at byte offset three.
                1 => "generation=1\nsize=6\ndata=ZGVm\n".to_owned(),
                // Call 2 announces rotation; call 4 requests a status check;
                // call 6 is the empty slice after terminal status is observed.
                2 | 4 | 6 => "generation=2\nsize=3\ndata=\n".to_owned(),
                3 => "generation=2\nsize=3\ndata=WFla\n".to_owned(),
                5 => format!(
                    "boot_id\tboot-{}\njob\t{}\texited:0\t\tno,no\t\t\t\tno\t\tliveness=ok\npoll_complete\t1\n",
                    host.name, FOLLOW_JOB_ID
                ),

                _ => panic!("unexpected reconnecting log exec {call}"),
            };
            Box::pin(async move {
                Ok(spacedeck::transport::ExecOutcome {
                    exit: Some(0),
                    stdout,
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }

        fn exec_streaming<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
            sender: tokio::sync::mpsc::Sender<spacedeck::transport::Chunk>,
        ) -> spacedeck::transport::BoxFuture<
            'a,
            Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
        > {
            Box::pin(async move {
                let _ = sender
                    .send(spacedeck::transport::Chunk {
                        stream: Stream::Stdout,
                        text: "slice\t1\t6\t0\trunning\tYWJj\n".to_owned(),
                    })
                    .await;
                Ok(spacedeck::transport::ExecOutcome {
                    // No exit status is the transport evidence that selects
                    // the bounded polling fallback.
                    exit: None,
                    stdout: String::new(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn a_log_follow_reconnects_by_cursor_without_duplicate_bytes() {
        let cli = crate::Cli {
            config: None,
            json: true,
            unsafe_any_host: false,
            command: None,
            implicit_tui: false,
        };
        let host = test_host("edge");
        let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
        let sink = CapturedLogSink::default();
        let view = super::LogView::with_sink(&cli, &id, &host, false, &sink);
        let transport = ReconnectingLogTransport {
            calls: std::sync::Arc::new(std::sync::Mutex::new(0)),
        };
        let client = spacedeck::jobs::JobClient::new(&transport);

        let result = super::follow_logs_stream(
            &view,
            &client,
            JobStatus::Running,
            super::LogCursor::new(0, true),
        )
        .await;
        assert_eq!(result, Ok(ExitCode::Success));
        assert_eq!(
            *transport.calls.lock().expect("reconnecting log calls lock"),
            7,
            "probe, resumed data/rotation/final slices, quiet read, and status poll"
        );

        let events = sink.events.lock().expect("captured log events lock");
        let values: Vec<_> = events
            .iter()
            .map(|event| serde_json::to_value(event).expect("log event json"))
            .collect();
        assert_eq!(values.len(), 7, "one mode, lines, rotation, and summary");
        assert_eq!(values[0]["type"], "log_mode");
        assert_eq!(values[0]["mode"], "streaming");
        assert_eq!(values[1]["type"], "line");
        assert_eq!(values[1]["text"], "abc");
        assert_eq!(values[1]["next_offset"], 3);
        assert_eq!(values[1]["generation"], 1);
        assert_eq!(values[2]["type"], "log_mode");
        assert_eq!(values[2]["mode"], "polling_fallback");
        assert_eq!(
            values[2]["reason"],
            "long-lived log channel closed without an exit status"
        );
        assert_eq!(values[3]["type"], "line");
        assert_eq!(values[3]["text"], "def");
        assert_eq!(values[3]["next_offset"], 6);
        assert_eq!(values[3]["generation"], 1);
        assert_eq!(values[4]["type"], "log_rotated");
        assert_eq!(values[4]["generation"], 2);
        assert_eq!(values[5]["type"], "line");
        assert_eq!(values[5]["text"], "XYZ");
        assert_eq!(values[5]["next_offset"], 3);
        assert_eq!(values[5]["generation"], 2);
        assert_eq!(values[6]["type"], "summary");
        assert_eq!(values[6]["ok"], true);
        assert_eq!(values[6]["eof"], true);
        assert_eq!(values[6]["terminal"], true);
        assert_eq!(values[6]["termination"], "exited:0");
        assert_eq!(values[6]["next_offset"], 3);
        assert_eq!(values[6]["generation"], 2);
        assert_eq!(
            values
                .iter()
                .filter(|value| value["type"] == "summary")
                .count(),
            1
        );

        // The fallback receives exactly the bytes after the stream prefix; a
        // fresh read from zero would produce `abc` a second time.
        let text: String = values
            .iter()
            .filter_map(|value| value["text"].as_str())
            .collect();
        assert_eq!(text, "abcdefXYZ");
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
        let run_id = "d".repeat(64);
        let resume = summary_body("resume", &empty_report(), 0, &[], Some(&run_id));
        assert_eq!(resume["command"], "resume");
        assert_eq!(resume["run_id"], run_id);
        assert_eq!(
            summary_body("submit", &empty_report(), 0, &[], None)["command"],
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
            summary_body("submit", &empty_report(), 0, &[], None)["type"],
            "summary"
        );
    }

    /// Installed by a child process so this process never holds a writable
    /// descriptor on the executable: another thread's `fork` could inherit it,
    /// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
    /// the real tool instead.
    #[cfg(unix)]
    fn install_executable(path: impl AsRef<std::path::Path>, text: impl AsRef<[u8]>) {
        let path = path.as_ref();
        let mut staging = path.as_os_str().to_owned();
        staging.push(".src");
        let staging = std::path::PathBuf::from(staging);
        std::fs::write(&staging, text)
            .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
        let installed = std::process::Command::new("/usr/bin/install")
            .args(["-m", "700"])
            .arg(&staging)
            .arg(path)
            .output()
            .unwrap_or_else(|error| panic!("install {}: {error}", path.display()));
        assert!(
            installed.status.success(),
            "install {}: {}",
            path.display(),
            String::from_utf8_lossy(&installed.stderr)
        );
        std::fs::remove_file(&staging)
            .unwrap_or_else(|error| panic!("remove {}: {error}", staging.display()));
    }

    /// A completed authority record is the replay boundary for the whole
    /// matrix operation. The hook sits inside that boundary: it runs after the
    /// first claim and before the first launch, then never runs again when the
    /// same token is submitted a second time.
    #[cfg(unix)]
    #[allow(
        clippy::too_many_lines,
        reason = "the fixture keeps target state, hook, and replay assertions together"
    )]
    #[tokio::test]
    async fn an_authority_matrix_replay_runs_the_hook_and_job_once() {
        let root = private_cli_fixture_root("authority-matrix-replay");
        let state_root = root.join("state");
        let source = root.join("source");
        let destination = root.join("destination");
        std::fs::create_dir_all(&source).expect("source directory");
        std::fs::create_dir_all(&destination).expect("destination directory");
        std::fs::write(source.join("payload"), "payload").expect("source payload");

        let hook_marker = root.join("hook-runs");
        let launch_marker = root.join("launch-runs");
        let fake_ssh = root.join("fake-ssh");
        let hook_marker_text = hook_marker.to_string_lossy();
        assert!(
            !hook_marker_text.contains('\''),
            "temporary test path must be shell-safe"
        );
        install_executable(
            &fake_ssh,
            format!(
                "#!/bin/sh\nprintf 'hook\\n' >> '{}'\nshift 2\nexec /usr/bin/rsync \"$@\"\n",
                hook_marker.display()
            ),
        );

        let mut target = test_host("authority");
        target.local = true;
        target.state_root = Some(state_root.to_string_lossy().into_owned());
        let sync_host = test_host("sync");
        let inventory = vec![target.clone(), sync_host.clone()];
        let hosts_for = |expression: &str| -> Result<Vec<Host>, CliError> {
            match expression {
                "authority" => Ok(vec![target.clone()]),
                "sync" => Ok(vec![sync_host.clone()]),
                _ => Err(CliError::usage(format!(
                    "unknown test host set {expression:?}"
                ))),
            }
        };

        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .expect("machine id")
            .trim()
            .to_owned();
        let authority =
            spacedeck::token::TokenAuthority::new("authority", machine_id, "cli-matrix-replay")
                .expect("authority");
        let mut config = spacedeck::Config {
            token_authority: Some(authority.clone()),
            ..spacedeck::Config::default()
        };
        config.defaults.max_concurrent = 1;
        config.defaults.job_retention_days = 0;
        config.sync.insert(
            "push-code".to_owned(),
            spacedeck::sync::SyncProfile {
                compress: None,
                direction: spacedeck::sync::Direction::Push,
                sources: vec![source.to_string_lossy().into_owned()],
                to: Some(format!("sync:{}", destination.display())),
                from: None,
                into: None,
                include: Vec::new(),
                exclude: Vec::new(),
                prune_empty_dirs: false,
                mkpath: false,
                delete: false,
                verify: Vec::new(),
                rsync_args: vec![format!("--rsh={}", fake_ssh.display())],
            },
        );

        let manifest_text = format!(
            "[manifest]\nname = \"matrix-replay\"\non = \"authority\"\nsync_before = [\"push-code\"]\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf x >> '{}'\"]\n",
            launch_marker.display()
        );
        let prepared = match spacedeck::schedule::prepare_submission(
            &manifest_text,
            None,
            None,
            &config.limits,
            &core_resolver(&hosts_for),
        )
        .expect("prepared matrix")
        {
            spacedeck::schedule::PreparedSubmission::Matrix(prepared) => prepared,
            spacedeck::schedule::PreparedSubmission::Gang(_) => {
                panic!("test manifest must prepare as a matrix")
            }
        };
        let cli = crate::Cli {
            config: None,
            json: false,
            unsafe_any_host: false,
            command: None,
            implicit_tui: false,
        };
        let args = SubmitArgs {
            manifest: std::path::PathBuf::from("matrix-replay.toml"),
            set: Vec::new(),
            drain: true,
            plan: false,
            allow_degraded: false,
            max_parallel: None,
            on: None,
            token: Some("replay-token".to_owned()),
            replay_of: None,
        };
        let context = SubmitContext {
            cli: &cli,
            args: &args,
            hosts_for: &hosts_for,
            config: &config,
            inventory: &inventory,
            ledger: Some(spacedeck::ledger::Ledger::at(root.join("ledger.jsonl"))),
        };
        let submission = spacedeck::schedule::PreparedSubmission::Matrix(prepared.clone());
        let mut options = spacedeck::schedule::SubmitOptions {
            token: args.token.clone(),
            run_id: None,
            allow_degraded: false,
            drain_to_completion: true,
            retention_days: 0,
            concurrency: 1,
            env_passthrough: Vec::new(),
            max_tenants: Some(config.limits.max_tenants),
            sampler: None,
        };
        let run_id = spacedeck::schedule::submission_run_id(&submission, &options)
            .expect("stable coordinated run id");
        options.run_id = Some(run_id.clone());
        assert!(target.local, "authority host must use local routing");
        assert!(prepared.hosts.iter().all(|host| host.local));
        assert!(state_root.is_absolute());
        let transport = local_fixture_host_transport();
        assert_local_fixture_identity(&transport, &target);
        let client = spacedeck::jobs::JobClient::with_authority(&transport, authority.clone());

        let first = Box::pin(submit_matrix(
            &context,
            &prepared,
            &submission,
            &client,
            &options,
            &authority,
            &run_id,
        ))
        .await
        .expect("first authority-backed submit");
        assert_eq!(first.0, ExitCode::Success);

        let second = Box::pin(submit_matrix(
            &context,
            &prepared,
            &submission,
            &client,
            &options,
            &authority,
            &run_id,
        ))
        .await
        .expect("replayed authority-backed submit");
        assert_eq!(second.0, ExitCode::Success);

        let hook_runs = std::fs::read_to_string(&hook_marker)
            .expect("pre-launch hook marker")
            .lines()
            .count();
        assert_eq!(hook_runs, 1, "the completed token replay reran the hook");
        assert_eq!(
            std::fs::read_to_string(&launch_marker).expect("job launch marker"),
            "x",
            "the completed token replay launched the matrix job again"
        );
        assert_private_fixture_dir(&state_root);
        let ledger = context.ledger.as_ref().expect("fixture ledger");
        let entries = ledger
            .read(
                spacedeck::ring::now_unix_ms(),
                spacedeck::ledger::DEFAULT_DAYS,
            )
            .expect("recorded completion");
        assert_eq!(
            entries.len(),
            1,
            "replay must not duplicate the ledger entry"
        );

        let selected = spacedeck::schedule::select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "matrix-replay",
            Some(&run_id),
        )
        .await
        .expect("select completed matrix fixture run");
        assert_eq!(selected.record.run_id, run_id);
        wait_for_fixture_run_member_quiescence(&client, &target, &selected.record).await;

        std::fs::remove_dir_all(&root).expect("remove completed matrix fixture root");
        assert!(!root.exists(), "matrix fixture root remains after cleanup");
    }

    /// A `sync_before` that fails runs after the claim stored the manifest,
    /// so the submit exits 3 and places nothing: never 2, because a retry is
    /// not free.
    #[cfg(unix)]
    #[allow(
        clippy::too_many_lines,
        reason = "the fixture keeps target state, hook and claim assertions together"
    )]
    #[tokio::test]
    async fn a_matrix_whose_hook_fails_after_the_claim_exits_three_and_places_nothing() {
        let root = private_cli_fixture_root("matrix-hook-failure");
        let state_root = root.join("state");
        let source = root.join("source");
        std::fs::create_dir_all(&source).expect("source directory");
        std::fs::write(source.join("payload"), "payload").expect("source payload");
        let launch_marker = root.join("launch-runs");

        let mut target = test_host("local");
        target.local = true;
        target.state_root = Some(state_root.to_string_lossy().into_owned());
        let sync_host = test_host("sync");
        let inventory = vec![target.clone(), sync_host.clone()];
        let hosts_for = |expression: &str| -> Result<Vec<Host>, CliError> {
            match expression {
                "local" => Ok(vec![target.clone()]),
                "sync" => Ok(vec![sync_host.clone()]),
                _ => Err(CliError::usage(format!(
                    "unknown test host set {expression:?}"
                ))),
            }
        };

        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .expect("machine id")
            .trim()
            .to_owned();
        let authority =
            spacedeck::token::TokenAuthority::new("local", machine_id, "cli-matrix-hook-failure")
                .expect("authority");
        let mut config = spacedeck::Config {
            token_authority: Some(authority.clone()),
            ..spacedeck::Config::default()
        };
        config.defaults.max_concurrent = 1;
        config.defaults.job_retention_days = 0;
        config.sync.insert(
            "push-code".to_owned(),
            spacedeck::sync::SyncProfile {
                compress: None,
                direction: spacedeck::sync::Direction::Push,
                sources: vec![source.to_string_lossy().into_owned()],
                to: Some(format!("sync:{}", root.join("destination").display())),
                from: None,
                into: None,
                include: Vec::new(),
                exclude: Vec::new(),
                prune_empty_dirs: false,
                mkpath: false,
                delete: false,
                verify: Vec::new(),
                // A remote shell that always fails: the push cannot complete.
                rsync_args: vec!["--rsh=/bin/false".to_owned()],
            },
        );

        let manifest_text = format!(
            "[manifest]\nname = \"matrix-hook-failure\"\non = \"local\"\nsync_before = [\"push-code\"]\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf x >> '{}'\"]\n",
            launch_marker.display()
        );
        let prepared = match spacedeck::schedule::prepare_submission(
            &manifest_text,
            None,
            None,
            &config.limits,
            &core_resolver(&hosts_for),
        )
        .expect("prepared matrix")
        {
            spacedeck::schedule::PreparedSubmission::Matrix(prepared) => prepared,
            spacedeck::schedule::PreparedSubmission::Gang(_) => {
                panic!("test manifest must prepare as a matrix")
            }
        };
        let cli = crate::Cli {
            config: None,
            json: true,
            unsafe_any_host: false,
            command: None,
            implicit_tui: false,
        };
        let args = SubmitArgs {
            manifest: std::path::PathBuf::from("matrix-hook-failure.toml"),
            set: Vec::new(),
            drain: true,
            plan: false,
            allow_degraded: false,
            max_parallel: None,
            on: None,
            token: None,
            replay_of: None,
        };
        let context = SubmitContext {
            cli: &cli,
            args: &args,
            hosts_for: &hosts_for,
            config: &config,
            inventory: &inventory,
            ledger: Some(spacedeck::ledger::Ledger::at(root.join("ledger.jsonl"))),
        };
        let submission = spacedeck::schedule::PreparedSubmission::Matrix(prepared.clone());
        let mut options = submit_options(&config, args.token.clone(), false, true);
        let run_id = spacedeck::schedule::submission_run_id(&submission, &options)
            .expect("independent coordinated run id");
        options.run_id = Some(run_id.clone());
        assert!(target.local, "authority host must use local routing");
        assert!(prepared.hosts.iter().all(|host| host.local));
        assert!(state_root.is_absolute());
        let transport = local_fixture_host_transport();
        assert_local_fixture_identity(&transport, &target);
        let client = spacedeck::jobs::JobClient::with_authority(&transport, authority.clone());

        let (code, _) = Box::pin(submit_matrix(
            &context,
            &prepared,
            &submission,
            &client,
            &options,
            &authority,
            &run_id,
        ))
        .await
        .expect("a failed hook after run claim is reported on the stream, not returned");
        assert_eq!(code, ExitCode::TotalFailure);
        assert!(
            !launch_marker.exists(),
            "no job may be placed when its sync_before did not complete"
        );
        // The run identity was committed before the hook: it remains
        // selectable even though no target job was launched.
        let selected = spacedeck::schedule::select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "matrix-hook-failure",
            Some(&run_id),
        )
        .await
        .expect("run sidecar survives prelaunch hook failure");
        assert_eq!(selected.record.run_id, run_id);
        assert_private_fixture_dir(&state_root);

        std::fs::remove_dir_all(&root).expect("remove unlaunched matrix fixture root");
        assert!(!root.exists(), "matrix fixture root remains after cleanup");
    }

    /// B06: the CLI gang path shares the durable submission record with the
    /// server faces. The same gang manifest submitted twice with one `--token`
    /// at a configured authority launches each rank exactly once, and the
    /// retry comes back as the idempotent answer rather than a second launch.
    #[cfg(unix)]
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn a_cli_gang_retry_with_one_token_launches_each_rank_once() {
        let root = private_cli_fixture_root("gang-token-retry");
        let state_root = root.join("state");
        let launch_marker = root.join("launch-runs");

        let mut target = test_host("authority");
        target.local = true;
        target.peer_addr = Some("127.0.0.1".to_owned());
        target.state_root = Some(state_root.to_string_lossy().into_owned());
        let inventory = vec![target.clone()];
        let hosts_for = |expression: &str| -> Result<Vec<Host>, CliError> {
            if expression == "authority" {
                Ok(inventory.clone())
            } else {
                Err(CliError::usage(format!(
                    "unknown test host set {expression:?}"
                )))
            }
        };

        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .expect("machine id")
            .trim()
            .to_owned();
        let authority =
            spacedeck::token::TokenAuthority::new("authority", machine_id, "cli-gang-retry")
                .expect("authority");
        let mut config = spacedeck::Config {
            token_authority: Some(authority.clone()),
            ..spacedeck::Config::default()
        };
        config.defaults.max_concurrent = 1;
        config.defaults.job_retention_days = 0;

        let manifest_text = format!(
            "[manifest]\nname = \"gang-retry\"\nkind = \"gang\"\non = \"authority\"\nworkers = 1\ncoord_port = 29511\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf x >> '{}'\"]\n",
            launch_marker.display()
        );
        let prepared = match spacedeck::schedule::prepare_submission(
            &manifest_text,
            None,
            None,
            &config.limits,
            &core_resolver(&hosts_for),
        )
        .expect("prepared gang")
        {
            spacedeck::schedule::PreparedSubmission::Gang(prepared) => prepared,
            spacedeck::schedule::PreparedSubmission::Matrix(_) => {
                panic!("test manifest must prepare as a gang")
            }
        };
        let cli = crate::Cli {
            config: None,
            json: false,
            unsafe_any_host: false,
            command: None,
            implicit_tui: false,
        };
        let args = SubmitArgs {
            manifest: std::path::PathBuf::from("gang-retry.toml"),
            set: Vec::new(),
            drain: false,
            plan: false,
            allow_degraded: false,
            max_parallel: None,
            on: None,
            token: Some("gang-retry-token".to_owned()),
            replay_of: None,
        };
        let context = SubmitContext {
            cli: &cli,
            args: &args,
            hosts_for: &hosts_for,
            config: &config,
            inventory: &inventory,
            ledger: Some(spacedeck::ledger::Ledger::at(root.join("ledger.jsonl"))),
        };
        let submission = spacedeck::schedule::PreparedSubmission::Gang(prepared.clone());
        let mut options = spacedeck::schedule::SubmitOptions {
            token: args.token.clone(),
            run_id: None,
            allow_degraded: false,
            drain_to_completion: false,
            retention_days: 0,
            concurrency: 1,
            env_passthrough: Vec::new(),
            max_tenants: Some(config.limits.max_tenants),
            sampler: None,
        };
        let run_id = spacedeck::schedule::submission_run_id(&submission, &options)
            .expect("stable coordinated run id");
        options.run_id = Some(run_id.clone());
        assert!(target.local, "authority host must use local routing");
        assert!(prepared.hosts.iter().all(|host| host.local));
        assert!(state_root.is_absolute());
        let transport = local_fixture_host_transport();
        assert_local_fixture_identity(&transport, &target);
        let client = spacedeck::jobs::JobClient::with_authority(&transport, authority.clone());

        let first = submit_gang_shared(
            &context,
            &prepared,
            &submission,
            &client,
            &options,
            &authority,
            &run_id,
        )
        .await
        .expect("first authority-backed gang submit");
        assert_eq!(first.0, ExitCode::Success);

        let observer = GangObserver::default();
        let second = spacedeck::schedule::submit_prepared_with_run_authority(
            &client,
            &submission,
            &options,
            &authority,
            &inventory,
            &observer,
        )
        .await
        .expect("replayed authority-backed gang submit");
        match second.outcome {
            spacedeck::schedule::SubmittedSubmission::AlreadyDone { owner } => {
                assert_eq!(owner.len(), 64, "{owner}");
                assert!(
                    owner.bytes().all(|byte| byte.is_ascii_hexdigit()),
                    "{owner}"
                );
            }
            other => panic!("the token retry must answer AlreadyDone, got {other:?}"),
        }
        assert_eq!(
            observer.placed_count(),
            0,
            "the token retry placed a gang rank again"
        );

        // The rank's command appends one byte per launch; a retry that
        // launched again would leave two.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if !std::fs::read_to_string(&launch_marker)
                .unwrap_or_default()
                .is_empty()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let launches = std::fs::read_to_string(&launch_marker).unwrap_or_default();
        assert_eq!(
            launches, "x",
            "rank 0 must launch exactly once across the retry"
        );

        let selected = spacedeck::schedule::select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "gang-retry",
            Some(&run_id),
        )
        .await
        .expect("select completed gang fixture run");
        assert_eq!(selected.record.run_id, run_id);
        wait_for_fixture_run_member_quiescence(&client, &target, &selected.record).await;
        assert_private_fixture_dir(&state_root);
        std::fs::remove_dir_all(&root).expect("remove quiescent gang fixture root");
        assert!(!root.exists(), "gang fixture root remains after cleanup");
    }

    /// A host that refuses every connection. The first exec a client makes
    /// is the capability probe, so nothing gets as far as a script.
    struct RefusingTransport;

    impl spacedeck::transport::Transport for RefusingTransport {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> spacedeck::transport::BoxFuture<
            'a,
            Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
        > {
            Box::pin(async move {
                Err(spacedeck::transport::TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "connection refused".to_owned(),
                })
            })
        }
    }

    #[tokio::test]
    async fn a_cancel_that_cannot_reach_its_host_names_it_and_never_exits_two() {
        let transport = RefusingTransport;
        let client = JobClient::new(&transport);
        let host = test_host("edge");
        let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");

        let results = cancel_targets(&client, &[(&host, id)], 5, 4)
            .await
            .expect("a failed target is a row, not the end of the loop");
        assert_eq!(results.len(), 1);
        assert!(results[0].unanswered());
        let error = results[0]
            .error
            .as_ref()
            .expect("an unreachable host cannot confirm a cancel");

        assert_eq!(error.exit, ExitCode::TotalFailure);
        assert_eq!(error.code, Some(ErrorCode::Unreachable));
        assert_eq!(error.host.as_deref(), Some("edge"));
        assert_eq!(error.retryable, Some(true));
        assert!(error.message.contains("connection refused"), "{error}");
        assert_eq!(cancel_exit_code(&results, 0), ExitCode::TotalFailure);
    }

    /// Answers every host's capability probe, then answers `fine`'s poll with
    /// no jobs and never answers `wedged`'s.
    struct WedgedPollTransport {
        calls: std::sync::Mutex<std::collections::HashMap<String, usize>>,
    }

    impl spacedeck::transport::Transport for WedgedPollTransport {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> spacedeck::transport::BoxFuture<
            'a,
            Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
        > {
            let first = {
                let mut calls = self.calls.lock().expect("wedged poll transport lock");
                let count = calls.entry(host.name.clone()).or_default();
                *count += 1;
                *count == 1
            };
            let stdout = if first {
                format!(
                    "uname=Linux x86_64\nhost={0}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={0}\nboot_id=boot-{0}\nhome=/tmp\n",
                    host.name
                )
            } else if host.name == "wedged" {
                return Box::pin(std::future::pending());
            } else {
                "boot_id\tboot-fine\npoll_complete\t0\n".to_owned()
            };
            Box::pin(async move {
                Ok(spacedeck::transport::ExecOutcome {
                    exit: Some(0),
                    stdout,
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn a_prefix_lookup_refuses_a_scan_a_wedged_host_never_finished() {
        // The prefix scan awaited every host with no deadline, so one
        // host that went quiet after its handshake hung `logs`, `job` and
        // `cancel` given a short id. It is now an unanswered host, and the
        // incomplete scan refuses the prefix as an unreachable host does.
        let transport = WedgedPollTransport {
            calls: std::sync::Mutex::new(std::collections::HashMap::new()),
        };
        let client = JobClient::new(&transport);
        let hosts = [test_host("fine"), test_host("wedged")];
        let bounds = spacedeck::ops::ReadBounds::new(2, std::time::Duration::from_millis(200));

        let error = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            super::resolve_job_id(
                &prefix_cli(false),
                &client,
                &hosts,
                "01M0Q9",
                "@all",
                bounds,
            ),
        )
        .await
        .expect("the prefix scan is bounded by the read deadline")
        .expect_err("a scan one host never finished cannot prove a prefix unique");

        assert_eq!(error.kind, spacedeck::ops::FleetErrorKind::Transport);
        assert_eq!(error.host.as_deref(), Some("wedged"));
        assert!(error.retryable);
        assert!(
            error.message.contains("use a complete job id"),
            "{}",
            error.message
        );
    }

    /// Answers every host's capability probe, then answers `fine`'s foreign
    /// read with one job and never answers `wedged`'s.
    struct WedgedForeignTransport {
        calls: std::sync::Mutex<std::collections::HashMap<String, usize>>,
        wedged_reads: std::sync::atomic::AtomicUsize,
    }

    impl spacedeck::transport::Transport for WedgedForeignTransport {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> spacedeck::transport::BoxFuture<
            'a,
            Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
        > {
            let first = {
                let mut calls = self.calls.lock().expect("wedged foreign transport lock");
                let count = calls.entry(host.name.clone()).or_default();
                *count += 1;
                *count == 1
            };
            let stdout = if first {
                format!(
                    "uname=Linux x86_64\nhost={0}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={0}\nboot_id=boot-{0}\nhome=/tmp\n",
                    host.name
                )
            } else if host.name == "wedged" {
                self.wedged_reads
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return Box::pin(std::future::pending());
            } else {
                "foreign\talice\tsd-alice\trunning\ndenied\t1\n".to_owned()
            };
            Box::pin(async move {
                Ok(spacedeck::transport::ExecOutcome {
                    exit: Some(0),
                    stdout,
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn an_all_users_listing_bounds_a_wedged_hosts_foreign_read() {
        // `jobs --all-users` bounded the listing per host and then awaited the
        // foreign read with no deadline, so one wedged host still hung the
        // command. The timed-out host is dropped as a failed read is, and the
        // answering host's foreign rows are kept.
        let transport = WedgedForeignTransport {
            calls: std::sync::Mutex::new(std::collections::HashMap::new()),
            wedged_reads: std::sync::atomic::AtomicUsize::new(0),
        };
        let client = JobClient::new(&transport);
        let hosts = [test_host("fine"), test_host("wedged")];

        let (foreign, denied) = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            super::foreign_rows(
                &client,
                &hosts,
                true,
                2,
                std::time::Duration::from_millis(200),
            ),
        )
        .await
        .expect("the per-host deadline must end the foreign read");

        assert_eq!(
            transport
                .wedged_reads
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(denied, 1);
        assert_eq!(foreign.len(), 1, "{foreign:?}");
        assert_eq!(foreign[0].0, "fine");
        assert_eq!(foreign[0].1.owner, "alice");
        assert_eq!(foreign[0].1.job_id, "sd-alice");
    }

    /// Answers `up` like an idle target whose job directory is gone, and
    /// refuses every call for `down`. With `meet`, each cancel waits there
    /// until as many hosts have reached their own.
    struct SplitCancelTransport {
        calls: std::sync::Mutex<std::collections::HashMap<String, usize>>,
        meet: Option<tokio::sync::Barrier>,
    }

    impl spacedeck::transport::Transport for SplitCancelTransport {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> spacedeck::transport::BoxFuture<
            'a,
            Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
        > {
            let call = {
                let mut calls = self.calls.lock().expect("split transport lock");
                let count = calls.entry(host.name.clone()).or_default();
                *count += 1;
                *count
            };
            Box::pin(async move {
                if host.name == "down" {
                    return Err(spacedeck::transport::TransportError::Unreachable {
                        host: host.name.clone(),
                        message: "connection refused".to_owned(),
                    });
                }
                // Probe, then `meta.json` (absent, as the read script reports
                // it: exit 72 with its marker on stderr), then the identity
                // probe, then the cancel itself.
                if call == 2 {
                    return Ok(spacedeck::transport::ExecOutcome {
                        exit: Some(72),
                        stdout: String::new(),
                        stderr: "spacedeck-meta=absent\n".to_owned(),
                        truncated: false,
                    });
                }
                if call == 4
                    && let Some(meet) = &self.meet
                {
                    meet.wait().await;
                }
                let stdout = match call {
                    1 => format!(
                        "uname=Linux x86_64\nhost={0}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={0}\nboot_id=boot-{0}\nhome=/tmp\n",
                        host.name
                    ),
                    3 => "result=absent\n".to_owned(),
                    _ => "result=already_gone\n".to_owned(),
                };
                Ok(spacedeck::transport::ExecOutcome {
                    exit: Some(0),
                    stdout,
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn a_cancel_that_fails_on_its_second_target_keeps_the_first_row_and_is_partial() {
        let transport = SplitCancelTransport {
            calls: std::sync::Mutex::new(std::collections::HashMap::new()),
            meet: None,
        };
        let client = JobClient::new(&transport);
        let up = test_host("up");
        let down = test_host("down");
        let first = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
        let second = JobId::mint();

        let results = cancel_targets(&client, &[(&up, first), (&down, second)], 5, 4)
            .await
            .expect("every target is asked and answered as a row");

        assert_eq!(results.len(), 2, "both rows are kept");
        assert_eq!(results[0].host, "up");
        assert!(results[0].stopped(), "{:?}", results[0].outcome);
        assert!(results[0].error.is_none());
        assert_eq!(results[1].host, "down");
        assert!(results[1].unanswered());
        let error = results[1]
            .error
            .as_ref()
            .expect("the refused target's error");
        assert_eq!(error.code, Some(ErrorCode::Unreachable));
        assert_eq!(error.host.as_deref(), Some("down"));
        assert_eq!(results[1].describe().0, "failed");
        assert_eq!(cancel_exit_code(&results, 0), ExitCode::PartialFailure);
    }

    // A cancel waits out its grace on the target, so a series over the fleet
    // took the sum of every wait. Each host's cancel here waits until the
    // other's has arrived too, which a serial loop never lets happen: it
    // would hang, and the timeout turns that into a failure.
    #[tokio::test]
    async fn a_multi_host_cancel_asks_the_hosts_at_once_and_keeps_the_rows_in_order() {
        let transport = SplitCancelTransport {
            calls: std::sync::Mutex::new(std::collections::HashMap::new()),
            meet: Some(tokio::sync::Barrier::new(2)),
        };
        let client = JobClient::new(&transport);
        let first = test_host("first");
        let second = test_host("second");
        let a = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
        let b = JobId::mint();

        let results = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            cancel_targets(&client, &[(&first, a.clone()), (&second, b.clone())], 5, 4),
        )
        .await
        .expect("both hosts were asked at once")
        .expect("every target is answered as a row");

        let rows: Vec<_> = results.iter().map(|r| (r.host.as_str(), &r.id)).collect();
        assert_eq!(rows, vec![("first", &a), ("second", &b)]);
        let outcomes: Vec<_> = results.iter().map(|r| &r.outcome).collect();
        assert!(results.iter().all(CancelResult::stopped), "{outcomes:?}");
    }

    #[test]
    fn a_gang_resume_that_could_not_read_a_host_refuses_without_advising_a_new_token() {
        // A rank may still run on the host that did not answer, so
        // "submit it again with a new --token" would be a duplicate launch.
        let unreachable = |host: &str| {
            (
                host.to_owned(),
                spacedeck::jobs::JobClientError::Transport(
                    spacedeck::transport::TransportError::Unreachable {
                        host: host.to_owned(),
                        message: "connection refused".to_owned(),
                    },
                ),
            )
        };
        let read = spacedeck::jobs::ManifestJobs {
            unreachable: vec![unreachable("queue2"), unreachable("queue1")],
            ..spacedeck::jobs::ManifestJobs::default()
        };
        let error = retained_gang_ranks("llm", "@queues", read, None).expect_err("incomplete read");
        assert_eq!(error.exit, ExitCode::TotalFailure);
        assert_eq!(error.code, Some(ErrorCode::Unreachable));
        assert_eq!(error.host, None, "two hosts, so no one host");
        assert_eq!(error.retryable, Some(true));
        assert!(
            error.message.contains("queue1") && error.message.contains("queue2"),
            "{error}"
        );
        assert!(!error.message.contains("--token"), "{error}");

        let read = spacedeck::jobs::ManifestJobs {
            unreachable: vec![unreachable("queue1")],
            ..spacedeck::jobs::ManifestJobs::default()
        };
        let error = retained_gang_ranks("llm", "@queues", read, None).expect_err("incomplete read");
        assert_eq!(error.host.as_deref(), Some("queue1"));

        // Every host answered and none holds a rank: the caller's error, and
        // only now is a fresh submission the advice.
        let error = retained_gang_ranks(
            "llm",
            "@queues",
            spacedeck::jobs::ManifestJobs::default(),
            None,
        )
        .expect_err("no ranks");
        assert_eq!(error.exit, ExitCode::Usage);
        assert_eq!(error.code, Some(ErrorCode::NotFound));
        assert!(error.message.contains("--token"), "{error}");
    }

    /// A gang stored with `on = "a,b"`, its only retained rank on `b`, and
    /// resumed with `--on a`. the ranks are read on every host of the
    /// stored `on`, not only on `--on`, so the rank on `b` is found (never
    /// "submit it again with a new --token") and `b` is handed to supervision;
    /// an unanswered `b` refuses without `--on` and is named when `--on a`
    /// leaves it out; a stored `on` that no longer resolves is refused rather
    /// than read on less.
    #[cfg(unix)]
    #[allow(
        clippy::too_many_lines,
        reason = "one fixture walks the read, the refusal, the exclusion and the host-set error"
    )]
    #[tokio::test]
    async fn a_gang_resume_narrowed_with_on_still_reads_every_host_of_the_stored_on() {
        let root = std::env::temp_dir().join(format!(
            "spacedeck-cli-gang-resume-read-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let mut a = test_host("a");
        a.state_root = Some(root.join("a").to_string_lossy().into_owned());
        let mut b = test_host("b");
        b.state_root = Some(root.join("b").to_string_lossy().into_owned());
        let pool = vec![a.clone(), b.clone()];
        let resolve = move |expression: &str| -> Result<Vec<Host>, CliError> {
            expression
                .split(',')
                .map(|name| {
                    pool.iter()
                        .find(|host| host.name == name.trim())
                        .cloned()
                        .ok_or_else(|| {
                            CliError::classified(
                                format!("unknown host {name:?}"),
                                ErrorCode::InvalidHostSet,
                            )
                        })
                })
                .collect()
        };
        let text = "[manifest]\nname = \"g\"\nkind = \"gang\"\non = \"a,b\"\nworkers = 1\n\
                    coord_port = 29512\n\n[job]\ncommand = [\"true\"]\n";
        let manifest = Manifest::from_toml(text).expect("gang manifest");
        let plan = spacedeck::gang::GangPlan::from_manifest(&manifest).expect("gang plan");

        let transport = spacedeck::transport::LocalTransport::new();
        let client = JobClient::new(&transport);
        let rank = client
            .submit(
                &b,
                &spacedeck::jobs::SubmitRequest {
                    command: spacedeck::manifest::RenderedCommand::Argv(vec!["true".to_owned()]),
                    manifest_id: Some("g".to_owned()),
                    log_cap_bytes: 0,
                    ..spacedeck::jobs::SubmitRequest::default()
                },
            )
            .await
            .expect("rank placed on b");

        let search = vec![a.clone()];
        let read = read_gang_ranks(
            &client,
            "g",
            &manifest,
            &plan,
            &search,
            Some("a"),
            &resolve,
            2,
            None,
        )
        .await
        .expect("the rank on b is read");
        assert_eq!(read.ranks.len(), 1);
        assert_eq!(read.ranks[0].0, "b");
        assert_eq!(read.ranks[0].1.job_id, rank);
        assert!(read.unread_excluded.is_empty());
        let watched: Vec<_> = read.read_hosts.iter().map(|h| h.name.as_str()).collect();
        assert_eq!(watched, vec!["a", "b"], "supervision sees every rank host");

        // `b` down: refused without a narrowing and inside one, never "no ranks".
        let down = spacedeck::transport::LocalTransport::new().with_unreachable("b");
        let down_client = JobClient::new(&down);
        for narrowing in [None, Some("a,b")] {
            let Err(error) = read_gang_ranks(
                &down_client,
                "g",
                &manifest,
                &plan,
                &search,
                narrowing,
                &resolve,
                2,
                None,
            )
            .await
            else {
                panic!("{narrowing:?}: an unanswered b refuses");
            };
            assert_eq!(error.code, Some(ErrorCode::Unreachable), "{narrowing:?}");
            assert_eq!(error.host.as_deref(), Some("b"));
            assert!(!error.message.contains("--token"), "{error}");
        }
        // `--on a` leaves `b` out: named, and with no rank read it is still
        // not the fresh-submission advice.
        let Err(error) = read_gang_ranks(
            &down_client,
            "g",
            &manifest,
            &plan,
            &search,
            Some("a"),
            &resolve,
            2,
            None,
        )
        .await
        else {
            panic!("no rank on the hosts that answered");
        };
        assert_eq!(error.code, Some(ErrorCode::NotFound));
        assert!(
            error.message.contains('b') && !error.message.contains("--token"),
            "{error}"
        );
        let (ranks, excluded) = retained_gang_ranks(
            "g",
            "a",
            spacedeck::jobs::ManifestJobs {
                jobs: read
                    .ranks
                    .iter()
                    .map(|(host, meta, status, _)| (host.clone(), meta.clone(), status.clone()))
                    .collect(),
                unreachable: vec![(
                    "b".to_owned(),
                    spacedeck::jobs::JobClientError::Transport(
                        spacedeck::transport::TransportError::Unreachable {
                            host: "b".to_owned(),
                            message: "connection refused".to_owned(),
                        },
                    ),
                )],
                ..spacedeck::jobs::ManifestJobs::default()
            },
            Some(&std::iter::once("a".to_owned()).collect()),
        )
        .expect("b left out by --on");
        assert_eq!(ranks.len(), 1);
        assert_eq!(excluded, vec!["b".to_owned()]);

        // The stored `on` no longer resolves: refused, not read on less.
        let gone = Manifest::from_toml(&text.replace("on = \"a,b\"", "on = \"a,c\""))
            .expect("gang manifest");
        let Err(error) = read_gang_ranks(
            &client,
            "g",
            &gone,
            &plan,
            &search,
            Some("a"),
            &resolve,
            2,
            None,
        )
        .await
        else {
            panic!("an unresolvable stored on refuses");
        };
        assert_eq!(error.code, Some(ErrorCode::InvalidHostSet));

        let _ = std::fs::remove_dir_all(root);
    }

    /// The resume `--json` head names the hosts `--on` left out unread, so an
    /// agent reading only stdout learns its points were not counted.
    #[test]
    fn a_resume_json_head_carries_unread_excluded() {
        let manifest = Manifest::from_toml(
            "[manifest]\nname = \"sweep\"\non = \"a,b\"\n\n[matrix]\nseed = [0, 1]\n\n\
             [job]\ncommand = [\"true\"]\n",
        )
        .expect("matrix manifest");
        let planned = manifest.expand(16).expect("expands");
        let diagnostic_id = JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
        let liveness_errors = std::collections::BTreeMap::from([(
            ("a".to_owned(), diagnostic_id.clone()),
            "process_group_liveness_unknown".to_owned(),
        )]);
        let found = spacedeck::schedule::Resumption {
            found_on: "a".to_owned(),
            max_parallel: 1,
            remaining: planned.clone(),
            planned,
            manifest,
            existing: Vec::new(),
            liveness_errors,
            hosts: vec![test_host("a")],
            observation_hosts: vec![test_host("a"), test_host("b")],
            host_sets: std::collections::BTreeMap::new(),
            unread_excluded: vec!["b".to_owned()],
        };
        let cli = crate::Cli::try_parse_from(["spacedeck", "resume", "sweep", "--on", "a"])
            .expect("resume args");
        let Some(crate::Command::Resume(args)) = cli.command else {
            panic!("expected resume command");
        };
        let run_id = "a".repeat(64);
        let head = resume_head_json(&args, &found, true, Some(&run_id)).expect("resume preview");
        assert_eq!(head["unread_excluded"], serde_json::json!(["b"]));
        assert_eq!(head["run_id"], run_id);
        assert_eq!(head["candidates"], serde_json::json!(["a"]));
        assert_eq!(head["type"], "manifest");
        assert_eq!(head["remaining"], 2);
        assert_eq!(head["jobs"].as_array().map(Vec::len), Some(2));
        assert_eq!(head["jobs"][0]["command"], serde_json::json!(["true"]));
        assert!(head["jobs"][0].get("env").is_none());
        assert_eq!(
            head["liveness_errors"],
            serde_json::json!([{
                "host": "a",
                "job_id": diagnostic_id,
                "liveness_error": "process_group_liveness_unknown",
            }])
        );

        let found = spacedeck::schedule::Resumption {
            unread_excluded: Vec::new(),
            ..found
        };
        let head = resume_head_json(&args, &found, false, None).expect("resume preview");
        assert_eq!(head["unread_excluded"], serde_json::json!([]));
        assert!(head.get("type").is_none());
    }

    /// One host that will not come back by itself makes the whole refusal not
    /// retryable: the first host's answer is not everyone's.
    #[test]
    fn a_gang_resume_is_retryable_only_when_every_unread_host_is() {
        let refused = spacedeck::jobs::JobClientError::Transport(
            spacedeck::transport::TransportError::AuthFailed {
                host: "queue2".to_owned(),
                message: "permission denied".to_owned(),
            },
        );
        let down = spacedeck::jobs::JobClientError::Transport(
            spacedeck::transport::TransportError::Unreachable {
                host: "queue1".to_owned(),
                message: "connection refused".to_owned(),
            },
        );
        let read = spacedeck::jobs::ManifestJobs {
            unreachable: vec![("queue2".to_owned(), refused), ("queue1".to_owned(), down)],
            ..spacedeck::jobs::ManifestJobs::default()
        };
        let error = retained_gang_ranks("llm", "@queues", read, None).expect_err("incomplete read");
        assert_eq!(error.code, Some(ErrorCode::Unreachable));
        assert_eq!(error.retryable, Some(false), "{error}");
    }

    /// A resume refusal whose hosts failed for reasons the transport did not
    /// classify still says `retryable`, as `false`: the rule `cancel` follows,
    /// so a caller reads one field the same way on both verbs.
    #[test]
    fn a_resume_refusal_of_unknown_retryability_is_not_retryable() {
        let read = spacedeck::jobs::ManifestJobs {
            unreachable: vec![(
                "queue1".to_owned(),
                spacedeck::jobs::JobClientError::NoSuchJob {
                    id: FOLLOW_JOB_ID.to_owned(),
                    host: "queue1".to_owned(),
                    message: "no such job".to_owned(),
                },
            )],
            ..spacedeck::jobs::ManifestJobs::default()
        };
        let error = retained_gang_ranks("llm", "@queues", read, None).expect_err("incomplete read");
        assert_eq!(error.code, Some(ErrorCode::Unreachable));
        assert_eq!(error.retryable, Some(false), "{error}");
    }

    /// A rank host that answered with a record nobody can read refuses the
    /// resume, but as an unreadable record naming the directory — not as a
    /// host that is down, and not retryable.
    #[test]
    fn a_gang_resume_over_an_unreadable_record_names_the_directory() {
        let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
        let read = spacedeck::jobs::ManifestJobs {
            unreadable: vec![spacedeck::jobs::UnreadableJob {
                host: "queue1".to_owned(),
                job_id: id.clone(),
                path: format!("/home/me/.local/state/spacedeck/m/jobs/{id}"),
                error: spacedeck::jobs::JobClientError::CorruptMetadata {
                    id: id.to_string(),
                    host: "queue1".to_owned(),
                    message: "expected value".to_owned(),
                },
            }],
            ..spacedeck::jobs::ManifestJobs::default()
        };
        let error =
            retained_gang_ranks("llm", "@queues", read, None).expect_err("unreadable record");
        assert_eq!(error.exit, ExitCode::TotalFailure);
        assert_eq!(error.code, Some(ErrorCode::Internal));
        assert_eq!(error.retryable, Some(false));
        assert_eq!(error.host.as_deref(), Some("queue1"));
        assert!(
            error.message.contains(&format!(
                "meta.json in /home/me/.local/state/spacedeck/m/jobs/{id}"
            )),
            "{error}"
        );
        assert!(!error.message.contains("--token"), "{error}");
    }

    #[test]
    fn a_gang_resume_carries_the_manifest_liveness_sidecar_to_its_rows() {
        let id = JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
        let meta = spacedeck::JobMeta {
            schema: "spacedeck.job/1".to_owned(),
            run_id: None,
            job_id: id.clone(),
            manifest_id: Some("llm".to_owned()),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
            gang_id: Some("llm".to_owned()),
            rank: Some(0),
            tag: None,
            host: "queue1".to_owned(),
            owner: "alice".to_owned(),
            submitted_at: "2026-09-20T00:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 1 << 20,
            axes: std::collections::BTreeMap::new(),
        };
        let mut liveness_errors = std::collections::BTreeMap::new();
        liveness_errors.insert(
            ("queue1".to_owned(), id.clone()),
            "supervisor_liveness_unknown".to_owned(),
        );
        let read = spacedeck::jobs::ManifestJobs {
            jobs: vec![("queue1".to_owned(), meta, JobStatus::Running)],
            liveness_errors,
            ..spacedeck::jobs::ManifestJobs::default()
        };

        let (rows, excluded) =
            super::retained_gang_ranks("llm", "@all", read, None).expect("complete retained read");
        assert!(excluded.is_empty());
        assert_eq!(rows[0].0, "queue1");
        assert_eq!(rows[0].1.job_id, id);
        assert_eq!(rows[0].2, JobStatus::Running);
        assert_eq!(rows[0].3.as_deref(), Some("supervisor_liveness_unknown"));
    }

    #[tokio::test]
    async fn a_cancel_that_stopped_every_reached_job_is_partial_while_a_host_went_unasked() {
        // Every target stopping is exit 4 only when every host was
        // asked. A host whose poll failed may run jobs the selector names, so
        // the cancel is partial and the host gets its own `unreachable` row.
        let transport = SplitCancelTransport {
            calls: std::sync::Mutex::new(std::collections::HashMap::new()),
            meet: None,
        };
        let client = JobClient::new(&transport);
        let up = test_host("up");
        let down = test_host("down");
        let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");

        let results = cancel_targets(&client, &[(&up, id)], 5, 4)
            .await
            .expect("the reached target answers");
        assert!(results[0].stopped(), "{:?}", results[0].outcome);
        assert_eq!(cancel_exit_code(&results, 0), ExitCode::Cancelled);

        let unanswered = vec![UnansweredHost::new(
            &down,
            spacedeck::jobs::JobClientError::Transport(
                spacedeck::transport::TransportError::Unreachable {
                    host: "down".to_owned(),
                    message: "connection refused".to_owned(),
                },
            ),
        )];
        assert_eq!(
            cancel_exit_code(&results, unanswered.len()),
            ExitCode::PartialFailure
        );

        let row = unanswered_cancel_row(&unanswered[0]);
        assert_eq!(row["ok"], false, "{row}");
        assert_eq!(row["command"], "cancel", "{row}");
        assert_eq!(row["host"], "down", "{row}");
        assert!(row["job_id"].is_null(), "{row}");
        assert_eq!(row["result"], "unreachable", "{row}");
        assert_eq!(row["code"], "unreachable", "{row}");
        assert_eq!(row["retryable"], true, "{row}");
        assert_eq!(row["indeterminate"], false, "{row}");
        assert!(
            row["detail"]
                .as_str()
                .unwrap_or_default()
                .contains("connection refused"),
            "{row}"
        );

        // Nothing reached at all: the refusal is `unreachable`, never
        // `not_found`, and names its one host.
        let refusal = unreachable_cancel_error("manifest \"sweep\"", &unanswered);
        assert_eq!(refusal.exit, ExitCode::TotalFailure);
        assert_eq!(refusal.code, Some(ErrorCode::Unreachable));
        assert_eq!(refusal.host.as_deref(), Some("down"));
        assert_eq!(refusal.retryable, Some(true));
        assert!(refusal.message.contains("down"), "{refusal}");
    }

    /// A row's `ok` and the exit code are one verdict: `stale-boot` and
    /// `no-process-group` rows used to print `ok: true` while making the exit
    /// 1, so a reader of the rows and a reader of the exit code disagreed.
    #[test]
    fn every_cancel_row_is_ok_exactly_when_the_exit_code_counts_it_stopped() {
        let all = [
            CancelOutcome::Terminated,
            CancelOutcome::Killed,
            CancelOutcome::Unkillable,
            CancelOutcome::AlreadyGone,
            CancelOutcome::StaleBoot,
            CancelOutcome::NoProcessGroup,
            CancelOutcome::NoSuchJob,
            CancelOutcome::Indeterminate,
        ];
        let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
        for outcome in all {
            let results = [CancelResult {
                host: "up".to_owned(),
                id: id.clone(),
                outcome: Some(outcome),
                error: None,
            }];
            let row = cancel_result_row(&results[0]);
            let clean = cancel_exit_code(&results, 0) == ExitCode::Cancelled;
            assert_eq!(row["ok"], clean, "{outcome:?}: {row}");
        }
        let unanswered = CancelResult {
            host: "down".to_owned(),
            id,
            outcome: None,
            error: None,
        };
        assert_eq!(cancel_result_row(&unanswered)["ok"], false);
    }

    /// Retryable only when every unanswered host's failure is, and always a
    /// bool — the rule the server faces already used.
    #[test]
    fn unanswered_hosts_are_retryable_only_when_every_one_is() {
        let refused = |name: &str| {
            UnansweredHost::new(
                &test_host(name),
                spacedeck::jobs::JobClientError::Transport(
                    spacedeck::transport::TransportError::Unreachable {
                        host: name.to_owned(),
                        message: "connection refused".to_owned(),
                    },
                ),
            )
        };
        let denied = |name: &str| {
            UnansweredHost::new(
                &test_host(name),
                spacedeck::jobs::JobClientError::Transport(
                    spacedeck::transport::TransportError::AuthFailed {
                        host: name.to_owned(),
                        message: "permission denied".to_owned(),
                    },
                ),
            )
        };

        // The first host (by name) is retryable and the second is not: the
        // first host's flag alone said "retry".
        let mixed = vec![refused("a-down"), denied("b-locked")];
        let error = unreachable_cancel_error("manifest \"sweep\"", &mixed);
        assert_eq!(error.retryable, Some(false));
        assert_eq!(error.host, None);
        assert_eq!(unanswered_plan_row(&mixed[0])["retryable"], true);
        assert_eq!(unanswered_plan_row(&mixed[1])["retryable"], false);

        let every = vec![refused("a-down"), refused("b-down")];
        let error = unreachable_cancel_error("manifest \"sweep\"", &every);
        assert_eq!(error.retryable, Some(true));

        // A failure whose retryability is unknown is not retryable, and the
        // plan row still says so as a bool rather than null.
        let unknown = UnansweredHost::new(
            &test_host("odd"),
            spacedeck::jobs::JobClientError::NoSuchJob {
                id: FOLLOW_JOB_ID.to_owned(),
                host: "odd".to_owned(),
                message: "no job directory on this host".to_owned(),
            },
        );
        let row = unanswered_plan_row(&unknown);
        assert_eq!(row["retryable"], false, "{row}");
        let error = unreachable_cancel_error("manifest \"sweep\"", &[refused("a"), unknown]);
        assert_eq!(error.retryable, Some(false));
    }

    #[tokio::test]
    async fn a_log_read_that_cannot_reach_its_host_is_a_transport_failure_not_a_usage_error() {
        let transport = RefusingTransport;
        let client = JobClient::new(&transport);
        let host = test_host("edge");
        let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
        let cli = crate::Cli {
            config: None,
            json: true,
            unsafe_any_host: false,
            command: None,
            implicit_tui: false,
        };
        let sink = CapturedLogSink::default();
        let view = LogView::with_sink(&cli, &id, &host, false, &sink);

        // The cursor a plain `logs` read starts from: nothing emitted yet.
        let error = read_logs(&view, &client, JobStatus::Running, LogCursor::new(0, false))
            .await
            .expect_err("no byte was read, so the failure is the error itself");

        assert_eq!(error.exit, ExitCode::TotalFailure);
        assert_eq!(error.code, Some(ErrorCode::Unreachable));
        assert_eq!(error.host.as_deref(), Some("edge"));
        assert_eq!(error.retryable, Some(true));
    }

    #[test]
    fn a_job_that_is_not_there_is_not_found_with_its_code() {
        let missing = JobClientError::NoSuchJob {
            id: FOLLOW_JOB_ID.to_owned(),
            host: "edge".to_owned(),
            message: "no job directory on this host".to_owned(),
        };

        // The seam `watch` reads its snapshot through, and the same
        // `From<JobClientError>` every reader and the cancel loop use.
        let error = classify_gang_watch(spacedeck::ops::GangWatchError::Polling(missing));

        // Amended a job that is not there is the caller's error, exit 2
        // with the `not_found` code that says why.
        assert_eq!(error.exit, ExitCode::Usage);
        assert_eq!(error.code, Some(ErrorCode::NotFound));
        assert_eq!(error.host, None);
        assert_eq!(error.retryable, None);
    }

    #[test]
    fn an_incomplete_prefix_scan_is_a_fleet_failure_with_its_host_and_never_exits_two() {
        let error = classify_fleet(
            spacedeck::ops::FleetError::transport("cannot safely resolve job prefix", true)
                .on_host("down"),
        );
        assert_eq!(error.exit, ExitCode::TotalFailure);
        assert_eq!(error.code, Some(ErrorCode::Unreachable));
        assert_eq!(error.host.as_deref(), Some("down"));
        assert_eq!(error.retryable, Some(true));

        let refused = classify_fleet(spacedeck::ops::FleetError::refused("ambiguous"));
        assert_eq!(refused.exit, ExitCode::Usage);
        // Every refusal carries a code, and malformed input is this one.
        assert_eq!(refused.code, Some(ErrorCode::InvalidArguments));

        let missing = classify_fleet(spacedeck::ops::FleetError::not_found("no job"));
        assert_eq!(missing.exit, ExitCode::Usage);
        assert_eq!(missing.code, Some(ErrorCode::NotFound));
    }

    #[test]
    fn a_manifest_that_cannot_be_prepared_is_a_usage_error_with_its_code() {
        let path = std::path::Path::new("train.toml");
        let parse = classify_prepare(
            path,
            &spacedeck::schedule::PrepareError::Parse("bad toml".to_owned()),
        );
        assert_eq!(parse.exit, ExitCode::Usage);
        assert_eq!(parse.code, Some(ErrorCode::InvalidManifest));
        assert_eq!(
            parse.message,
            prepare_message(
                path,
                &spacedeck::schedule::PrepareError::Parse("bad toml".to_owned())
            )
        );

        let hosts = classify_prepare(
            path,
            &spacedeck::schedule::PrepareError::Hosts("unknown host".to_owned()),
        );
        assert_eq!(hosts.exit, ExitCode::Usage);
        assert_eq!(hosts.code, Some(ErrorCode::InvalidHostSet));
    }

    #[test]
    fn command_preview_json_resolves_axes_and_shell_form_without_private_fields() {
        let manifest = Manifest::from_toml(
            r#"
[manifest]
name = "preview-matrix"
on = "edge"
[matrix]
algo = ["ppo"]
[job]
cwd = "/private/work"
env = { SECRET = "do-not-project" }
command = "run --algo {algo} --id {job_id} --host {host}"
"#,
        )
        .expect("matrix manifest");
        let planned = manifest.expand(8).expect("matrix expansion");
        let previews =
            spacedeck::manifest::preview_matrix(&manifest, &planned).expect("command preview");
        let body = preview_json(&previews[0]);

        assert_eq!(body["axes"]["algo"], "ppo");
        assert_eq!(
            body["command"],
            "run --algo ppo --id {job_id} --host {host}"
        );
        assert!(body.get("env").is_none(), "secret environment leaked");
        assert!(body.get("cwd").is_none(), "working directory leaked");
        assert!(body.get("brace_escapes").is_none());
    }

    #[test]
    fn gang_command_preview_keeps_rank_and_rendezvous_symbolic() {
        let manifest = Manifest::from_toml(
            r#"
[manifest]
name = "preview-gang"
kind = "gang"
on = "edge"
workers = 2
require = ["gpu"]
[job]
env = { SECRET = "do-not-project" }
command = ["train", "{rank}", "{role}", "{host}", "{job_id}", "{coord}", "{{.ID}}"]
"#,
        )
        .expect("gang manifest");
        let plan = spacedeck::gang::GangPlan::from_manifest(&manifest).expect("gang plan");
        let previews = plan.command_previews().expect("gang previews");
        let body = preview_json(&previews[1]);

        assert_eq!(body["rank"], 1);
        assert_eq!(body["require"], serde_json::json!(["gpu"]));
        assert_eq!(
            body["command"],
            serde_json::json!([
                "train", "1", "worker", "{host}", "{job_id}", "{coord}", "{.ID}"
            ])
        );
        assert_eq!(body["brace_escapes"], true);
        assert!(body.get("env").is_none(), "secret environment leaked");
    }

    #[test]
    fn copy_mkpath_is_a_one_off_flag_and_fetch_keeps_default() {
        let cli = crate::Cli::try_parse_from([
            "spacedeck",
            "copy",
            "--mkpath",
            "edge",
            "source",
            "destination",
        ])
        .expect("copy arguments");
        let Some(crate::Command::Copy(args)) = cli.command else {
            panic!("expected copy command");
        };
        assert!(args.mkpath);

        let cli = crate::Cli::try_parse_from(["spacedeck", "fetch", "edge", "remote", "local"])
            .expect("fetch arguments");
        let Some(crate::Command::Fetch(args)) = cli.command else {
            panic!("expected fetch command");
        };
        assert!(!args.plan);
    }

    #[test]
    fn transfer_plan_redacts_private_options_and_mkpath_wrapper() {
        let mut profile = spacedeck::sync::SyncProfile::copy(
            "edge",
            vec!["/private/source".to_owned()],
            "~/nested/destination",
        );
        profile.mkpath = true;
        profile.rsync_args = vec!["--rsh".to_owned(), "PRIVATE_OPTION_VALUE".to_owned()];
        let transfer = profile
            .transfer("copy", "edge", "edge.example", false)
            .expect("transfer");

        let (argv, redacted) = safe_transfer_argv(&profile, &transfer, false);
        assert!(redacted);
        assert!(
            argv.iter()
                .any(|argument| argument == "<redacted-rsync-arg>")
        );
        assert!(
            argv.iter()
                .any(|argument| argument == "<redacted-rsync-path>")
        );
        let rendered = argv.join(" ");
        assert!(!rendered.contains("PRIVATE_OPTION_VALUE"));
        assert!(!rendered.contains("--rsync-path"));

        let summary = profile.plan_summary("copy", &[transfer]);
        assert!(summary.contains("configured mkpath=on"));
        assert!(!summary.contains("PRIVATE_OPTION_VALUE"));
        assert!(!summary.contains("--rsync-path"));
    }

    #[test]
    fn transfer_plan_redacts_private_options_when_source_is_separator_token() {
        let mut profile = spacedeck::sync::SyncProfile::copy(
            "edge",
            vec!["--".to_owned()],
            "~/nested/destination",
        );
        profile.rsync_args = vec!["--rsh".to_owned(), "PRIVATE_OPTION_VALUE".to_owned()];
        let transfer = profile
            .transfer("copy", "edge", "edge.example", true)
            .expect("transfer");

        let (argv, redacted) = safe_transfer_argv(&profile, &transfer, true);
        assert!(redacted);
        assert!(!argv.join(" ").contains("PRIVATE_OPTION_VALUE"));
        assert!(
            argv.iter()
                .any(|argument| argument == "<redacted-rsync-arg>")
        );
        assert_eq!(argv[argv.len() - 3], "--");
        assert_eq!(argv[argv.len() - 2], "--");
    }

    #[test]
    fn transfer_plan_fails_closed_for_malformed_argv() {
        let profile =
            spacedeck::sync::SyncProfile::copy("edge", vec!["source".to_owned()], "~/destination");
        let mut transfer = profile
            .transfer("copy", "edge", "edge.example", true)
            .expect("transfer");
        transfer.argv.pop();

        let (argv, redacted) = safe_transfer_argv(&profile, &transfer, true);
        assert!(redacted);
        assert_eq!(argv, vec!["<redacted-transfer-argv>"]);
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
            run_id: None,
            job_id: spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap(),
            manifest_id: Some("sweep".to_owned()),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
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
