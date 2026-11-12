//! Clap argument types for job commands.

use crate::error::CliError;
use clap::Args;
use spacedeck::contract::ErrorCode;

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

    /// List what the sync would delete on each host, without moving anything.
    ///
    /// Runs the dry run that `--plan` prints and reports the paths rsync
    /// would remove. No hook or verify command runs. A host whose list may be
    /// incomplete fails rather than showing a short one.
    #[arg(long, conflicts_with_all = ["plan", "watch"])]
    pub preview: bool,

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
    pub(super) fn coordinated_run_id(&self) -> Result<Option<spacedeck::run::RunId>, CliError> {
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
    pub(super) fn coordinated_run_id(&self) -> Result<Option<spacedeck::run::RunId>, CliError> {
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
