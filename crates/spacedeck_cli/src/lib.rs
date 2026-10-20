//! The `spacedeck` binary, as a library.
//!
//! Every command has a `--json` twin emitting the same serde types the core API
//! uses, and no command ever prompts when stdout is not a terminal.
//!
//! # Why this is a library and not only a binary
//!
//! The generated CLI reference (`docs/reference/cli.md`) walks the *real*
//! command line through [`clap::CommandFactory`], which needs [`Cli`] to be a
//! reachable type. A binary crate exposes no types, so the only alternative
//! would be scraping recursive `--help` text — a parser for output that was
//! written to be read, not parsed. The library target is what buys the page its
//! source of truth; `src/main.rs` is the thin shim that calls [`run`].
//!
//! Besides [`run`], [`Cli`] and the [`schema`], [`parse_from`] is public, so the
//! documentation tests read an example exactly as the binary does. [`Cli`]'s fields are private, so the argument
//! structs stay crate-internal even though clap builds a `Command` from them.

mod completions;
mod config_file;
mod doctor;
#[cfg(test)]
mod documented_examples;
mod error;
mod job_cmds;
mod migration_cmds;
mod output;
mod qr;
pub mod schema;
mod session_cmds;
mod workflow_cmds;

use std::process::ExitCode as ProcessExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use error::CliError;
use spacedeck::audit::{AuditEntry, AuditLog, AuditLookupError, Face};
use spacedeck::capability;
use spacedeck::contract::{Envelope, ExitCode, HostResult, Summary};
// `exec::run` is reached through its module rather than imported bare: this
// crate's own entry point is `run`, and a bare import would shadow it.
use spacedeck::exec::{self, RunOptions, run_streamed};
use spacedeck::hostset::{Allowlist, Usage};
use spacedeck::local::HostTransport;
use spacedeck::ssh::{HostKeyPolicy, SshTransport};
use spacedeck::telemetry::Sampler;
use spacedeck::transport::Transport;
use spacedeck::{Inventory, Script, WireCommand};
use tokio::sync::mpsc;

/// Command deck for a personal compute fleet.
// Global flags are bools by nature; grouping them into a struct would only
// move the same fields one level down.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Parser)]
#[command(
    name = "spacedeck",
    version,
    about = "Command deck for a personal compute fleet: run, queue, sync and watch over SSH, \
             with nothing installed on the hosts",
    long_about = None,
    after_help = "Start with `spacedeck config init`, which proposes an inventory from \
                  ~/.ssh/config; the inventory is also the allowlist. Then `spacedeck ping @all \
                  --accept-new` for first contact, and `spacedeck <verb> --help` for any verb."
)]
pub struct Cli {
    /// Path to the configuration file.
    ///
    /// Defaults to `$SPACEDECK_CONFIG`, then `~/.config/spacedeck/config.toml`.
    #[arg(long, global = true, value_name = "PATH")]
    config: Option<std::path::PathBuf>,

    /// Emit machine-readable output.
    #[arg(long, global = true)]
    json: bool,

    /// Operate on hosts that are not in the inventory.
    ///
    /// The inventory is the allowlist, so this widens the blast radius past
    /// what the configuration sanctions. Deliberately absent from the MCP face.
    #[arg(long, global = true)]
    unsafe_any_host: bool,

    /// The verb. Absent means the cockpit, on a terminal.
    ///
    /// A tool that has a cockpit and prints its own `--help` when run bare is a
    /// tool a newcomer has to be told about. With a TTY, `spacedeck` opens the
    /// cockpit; without one — a pipe, a script, CI — it prints help exactly as
    /// before, because a program whose no-argument behaviour depends on a
    /// terminal must not surprise a script.
    #[command(subcommand)]
    command: Option<Command>,

    /// Whether the cockpit was opened by a bare `spacedeck` rather than named.
    ///
    /// Not a flag: nothing sets it from the command line. It exists because
    /// the bare invocation *becomes* `Command::Tui` before dispatch, and the
    /// read-path counter was therefore recording every "spacedeck" typed at a
    /// terminal as a deliberate use of the cockpit — which is precisely the
    /// number used to decide what the cockpit is worth.
    #[arg(skip)]
    implicit_tui: bool,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Fleet snapshot: reachability, load, capacity.
    // The two verbs share one argument struct, so each hides the flags that
    // belong to the other: `status --help` listed `--idle`, `--procs` and
    // `--idle-threshold`, each of which it then refused.
    #[command(
        mut_arg("idle", |a| a.hide(true)),
        mut_arg("procs", |a| a.hide(true)),
        mut_arg("idle_threshold", |a| a.hide(true))
    )]
    Status(StatusArgs),
    /// GPU-focused view of the same data. GPU-less hosts are simply absent.
    ///
    /// A host that could not be reached is not one of them: the probe
    /// established nothing about it, so it is listed as unreachable and counted
    /// in the exit code rather than quietly dropped.
    #[command(mut_arg("last", |a| a.hide(true)))]
    Gpus(StatusArgs),
    /// Run a command on a set of hosts.
    Run(RunArgs),
    /// Check transport-level reachability, and nothing else.
    Ping(PingArgs),
    /// Queue a manifest's jobs onto the fleet.
    Submit(job_cmds::SubmitArgs),
    /// List jobs across the fleet.
    Jobs(job_cmds::JobsArgs),
    /// Show one job.
    Job(job_cmds::JobArgs),
    /// Print a job's log.
    Logs(job_cmds::LogArgs),
    /// Follow a job's log.
    Tail(job_cmds::LogArgs),
    /// Stop a job.
    Cancel(job_cmds::CancelArgs),
    /// Run a named sync profile.
    Sync(job_cmds::SyncArgs),
    /// Send local files to a host set, without a profile.
    Copy(job_cmds::CopyArgs),
    /// Bring a path back from each host, without a profile.
    Fetch(job_cmds::FetchArgs),
    /// Re-adopt a half-drained manifest.
    Resume(job_cmds::ResumeArgs),
    /// Serve the MCP tool interface to callers.
    Mcp(McpArgs),
    /// Open the terminal cockpit.
    Tui(TuiArgs),
    /// Serve the HTTP API and the web cockpit.
    Serve(ServeArgs),
    /// Attach supervision to a running gang.
    Watch(job_cmds::WatchArgs),
    /// Acquire and use target-owned host workflow leases.
    #[command(subcommand)]
    Workflow(workflow_cmds::WorkflowCommand),
    /// List the terminal sessions on each host.
    Sessions(session_cmds::SessionsArgs),
    /// Read a session's visible pane without attaching to it.
    Peek(session_cmds::PeekArgs),
    /// Follow a session's pane, printing it when it changes.
    #[command(name = "watch-session")]
    WatchSession(session_cmds::WatchSessionArgs),
    /// Print the command that attaches a terminal to a session.
    Attach(session_cmds::AttachArgs),
    /// Open an interactive shell on one host, or print its `ssh` argv with `--json`.
    ///
    /// Without `--json` this process becomes `ssh`, whether or not standard
    /// input is a terminal, so the exit code is `ssh`'s own — the remote
    /// shell's, or 255 when `ssh` could not connect — and not one of
    /// spacedeck's 0–4. Under `--json` nothing runs.
    Shell(session_cmds::ShellArgs),
    /// What was run against the fleet, newest first.
    History(HistoryArgs),
    /// Which verbs have been used lately, if counting is enabled.
    Usage(UsageArgs),
    /// Slot-hours per manifest, actor or host, as the drain client saw them.
    Ledger(LedgerArgs),
    /// Explain this machine: configuration, state, agent, trail, hosts.
    Doctor(doctor::DoctorArgs),
    /// Send the wake-on-LAN packet to hosts that have a `mac`.
    Wake(WakeArgs),
    /// Describe this command line as one JSON document.
    ///
    /// Every verb with its arguments, flags, defaults and possible values;
    /// which of the two machine-readable shapes each verb prints and the JSON
    /// Schema of those shapes; the exit codes; and one example per verb. Read
    /// it once instead of `--help` many times. The same document is the MCP
    /// resource `spacedeck://schema` and `GET /api/v1/schema` on `serve`.
    Schema,
    /// Inspect and validate the configuration.
    #[command(subcommand)]
    Config(ConfigCommand),
    /// List or revoke the plan tokens waiting to be confirmed.
    #[command(subcommand)]
    Plans(PlansCommand),
    /// Print a shell's tab-completion script.
    Completions(CompletionsArgs),
}

/// `spacedeck history`.
///
/// Reads the audit log rather than keeping a second file. Everything a history
/// would record is already there — the verb, the host set, the argv, the time,
/// the face it came from — and the design guarantees no secret is, because values
/// that must not be readable travel as channel data and never enter argv.
#[derive(Debug, Args)]
// Flags, which is what a command line is made of: the lint is about a struct
// whose state has become a set of booleans, and this one is an argument list.
#[allow(clippy::struct_excessive_bools)]
struct HistoryArgs {
    /// How many records to show.
    #[arg(long, default_value_t = 20, value_name = "N")]
    limit: usize,

    /// Only records naming this host.
    ///
    /// Matches the hosts an action actually reached, not the expression that
    /// was typed: `--host fieldnode` finds a `run --on @work` that included it.
    #[arg(long, value_name = "HOST")]
    host: Option<String>,

    /// Only this verb.
    #[arg(long, value_name = "VERB")]
    action: Option<String>,

    /// Include actions that were only planned.
    ///
    /// Off by default: recall is for what ran. Knowing that somebody looked is
    /// part of the audit trail and is rarely part of the question "what did I
    /// run".
    #[arg(long)]
    plans: bool,

    /// Every actor, not only this one.
    #[arg(long)]
    all_actors: bool,

    /// Re-run one record, by its id or a unique prefix of it.
    ///
    /// A `run` record re-runs with the same command, working directory and
    /// environment names, against the same host set unless `--on` moves it;
    /// a `submit` record re-reads the manifest path it recorded and refuses
    /// when the file has changed since. A record whose script came in as a
    /// body (`--script inline`, the MCP and HTTP faces) is refused, because
    /// the body was never recorded and must not be. The replay is recorded
    /// with `replay_of` naming the original.
    #[arg(long, value_name = "ID")]
    replay: Option<String>,

    /// Host-set expression for the replay, in place of the record's.
    #[arg(long, value_name = "SET", requires = "replay")]
    on: Option<String>,

    /// Show what the replay would run, and exit.
    #[arg(long, requires = "replay")]
    plan: bool,

    /// Delete records older than the window, and the same for the ledger and
    /// the usage counter.
    ///
    /// The trail is a record and not a control, so nothing prunes it
    /// unasked and there is no `[audit] retention_days` key: deleting the
    /// trail is a verb typed on purpose. Prints what it would remove and
    /// changes nothing until `--yes`.
    #[arg(long, conflicts_with = "replay")]
    prune: bool,

    /// How far back to keep, as a duration such as `90d`, `12h` or `30m`.
    #[arg(long, value_name = "SPAN", default_value = "90d", requires = "prune")]
    older_than: String,

    /// Actually delete, rather than saying what would be deleted.
    #[arg(long, requires = "prune")]
    yes: bool,
}

/// `spacedeck usage`.
///
/// The read-path counter, read back. It answers "which verbs did I use in the
/// last month" from `~/.local/state/spacedeck/usage.tsv`, a file that is only
/// written when `[usage] enabled = true` and that holds a date, a face and a
/// verb per line and nothing else — no arguments, no hosts. Deleting it loses
/// nothing but the counts.
#[derive(Debug, Args)]
struct UsageArgs {
    /// How many days back to count, today included.
    #[arg(long, default_value_t = 30, value_name = "N")]
    days: u32,
}

/// `spacedeck completions <shell>`.
#[derive(Debug, Args)]
struct CompletionsArgs {
    /// The shell to generate for.
    ///
    /// Install it where the shell looks. For fish that is
    /// `~/.config/fish/completions/spacedeck.fish`; for bash, source the output
    /// from `~/.bashrc`; for zsh, write it to a file named `_spacedeck` on
    /// `$fpath`.
    #[arg(value_name = "SHELL")]
    shell: clap_complete::Shell,
}

impl Command {
    /// The verb, as the `command` field of an envelope spells it.
    fn name(&self) -> &'static str {
        match self {
            Self::Status(_) => "status",
            Self::Gpus(_) => "gpus",
            Self::Run(_) => "run",
            Self::Ping(_) => "ping",
            Self::Submit(_) => "submit",
            Self::Jobs(_) => "jobs",
            Self::Job(_) => "job",
            Self::Logs(_) => "logs",
            Self::Tail(_) => "tail",
            Self::Cancel(_) => "cancel",
            Self::Sync(_) => "sync",
            Self::Copy(_) => "copy",
            Self::Fetch(_) => "fetch",
            Self::Resume(_) => "resume",
            Self::Mcp(_) => "mcp",
            Self::Tui(_) => "tui",
            Self::Serve(_) => "serve",
            Self::Watch(_) => "watch",
            Self::Workflow(sub) => match sub {
                workflow_cmds::WorkflowCommand::Query(_) => "workflow query",
                workflow_cmds::WorkflowCommand::Acquire(_) => "workflow acquire",
                workflow_cmds::WorkflowCommand::Renew(_) => "workflow renew",
                workflow_cmds::WorkflowCommand::Fence(_) => "workflow fence",
                workflow_cmds::WorkflowCommand::Release(_) => "workflow release",
                workflow_cmds::WorkflowCommand::Submit(_) => "workflow submit",
                workflow_cmds::WorkflowCommand::Copy(_) => "workflow copy",
            },
            Self::Sessions(_) => "sessions",
            Self::Peek(_) => "peek",
            Self::WatchSession(_) => "watch-session",
            Self::Attach(_) => "attach",
            Self::Shell(_) => "shell",
            Self::History(_) => "history",
            Self::Usage(_) => "usage",
            Self::Ledger(_) => "ledger",
            Self::Doctor(_) => "doctor",
            Self::Wake(_) => "wake",
            Self::Schema => "schema",
            Self::Config(sub) => match sub {
                ConfigCommand::Check { .. } => "config check",
                ConfigCommand::Sets => "config sets",
                ConfigCommand::Profiles => "config profiles",
                ConfigCommand::Hosts { .. } => "config hosts",
                ConfigCommand::Print => "config print",
                ConfigCommand::Init { .. } => "config init",
                ConfigCommand::TokenMigrationPlan(_) => "config token-migration-plan",
            },
            Self::Plans(sub) => match sub {
                PlansCommand::List => "plans list",
                PlansCommand::Revoke { .. } => "plans revoke",
            },
            Self::Completions(_) => "completions",
        }
    }
}

/// `spacedeck plans`.
///
/// The plan store had a `pending` and a `revoke` and no way to reach either.
/// The MCP spec says a token "can be revoked", which was true of the library and of
/// nobody operating the system: a human who read a plan they did not like could
/// wait out its TTL or go deleting files under `~/.local/state`. Both of those
/// are the answer you give when there is no command.
#[derive(Debug, Subcommand)]
enum PlansCommand {
    /// Show the tokens that could still be confirmed.
    List,
    /// Refuse a token from here on.
    Revoke {
        /// The token, as the plan reported it.
        token: String,
    },
}

// Command-line flags are bools by nature; grouping them would only move the
// same fields one level down.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Args)]
struct RunArgs {
    /// Host-set expression, such as `@work`, `queue[1-10]` or `%gpu!edge`.
    ///
    /// A flag, or the first word: `spacedeck run @work uptime` and
    /// `spacedeck run --on @work -- uptime` are the same command.
    #[arg(long, value_name = "SET")]
    on: Option<String>,

    /// Emit one NDJSON object per line as output arrives, rather than folding
    /// at the end.
    #[arg(long, conflicts_with = "collect")]
    stream: bool,

    /// Gather all output and fold identical answers together. The default.
    #[arg(long)]
    collect: bool,

    /// Print every host's output separately instead of folding identical ones.
    #[arg(long, conflicts_with = "diff")]
    no_fold: bool,

    /// Show every answer as a diff against the fleet's majority answer.
    ///
    /// The reference is the largest fold, ties going to the one that exited 0;
    /// every other fold is a unified diff against it under its rangeset. The
    /// drift verb: `run --diff @work -- cat /etc/os-release` prints the host
    /// that differs and nothing else. Under `--json` the envelope carries
    /// `reference` and `diffs`.
    #[arg(long, conflicts_with = "stream")]
    diff: bool,

    /// Give up on a host after this long, e.g. `30s`.
    #[arg(long, value_name = "DURATION")]
    timeout: Option<String>,

    /// Retry a host that was unreachable this many times.
    #[arg(long, default_value_t = 0)]
    retries: u32,

    /// Most hosts to operate on at once.
    #[arg(long, value_name = "N")]
    max_concurrent: Option<usize>,

    /// Show what would run, and exit.
    ///
    /// The plan prints the command's argv verbatim. Credentials included as
    /// command arguments are therefore visible in the plan and process list;
    /// carry them by name with `--env NAME` instead. That sends the value over
    /// stdin, keeps it out of argv, and records only the variable name.
    #[arg(long)]
    plan: bool,

    /// Spend a plan token minted by another face.
    ///
    /// A plan is the confirmation rail the MCP and HTTP faces put in front of
    /// a wide call: the first call answers with a summary and a token, and the
    /// second executes it. The token names the hosts and the arguments it
    /// approved, so it authorises *that* call and no other, and it is spent
    /// whether or not it is accepted.
    ///
    /// Not `--token`, which is taken: that is `submit`'s fleet-wide
    /// idempotency key, a different thing that must not be overloaded.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    plan_token: Option<String>,

    /// Run on one host chosen from the set instead of on all of them.
    ///
    /// The choice is a matrix job's placement for one slot. A weekday
    /// reservation and a pinned identity come first, then `--window`,
    /// `--min-disk-avail` and `--unattended-idle-hours`, then a free slot;
    /// among the hosts left, the one with the fewest free slots wins,
    /// `--prefer` breaking a tie and then the host name. The chosen host and
    /// every excluded one are named on stderr, and under `--json` in the
    /// envelope's `placement`. With no host admitted nothing runs, and the
    /// refusal is `no_eligible_host` with the exclusions. `run` holds no slot
    /// lease, so two picks at once can choose the same host; work that must
    /// not share one belongs in a matrix `submit`.
    #[arg(long, conflicts_with = "diff")]
    pick: bool,

    /// With `--pick`, a daily window the pick must fall in, as
    /// `TZ,HH:MM,HH:MM`: `Europe/Paris,22:00,06:00` opens at 22:00 and
    /// closes at 06:00 local time. Outside it every host is excluded and none
    /// is contacted.
    #[arg(long, value_name = "TZ,OPEN,CLOSE", requires = "pick")]
    window: Option<String>,

    /// With `--pick`, the free disk space a host needs where the command
    /// runs (`--cwd`, else the home directory), as `200G` or `512M`.
    #[arg(long, value_name = "SIZE", requires = "pick")]
    min_disk_avail: Option<String>,

    /// With `--pick`, exclude a host where another account's interactive
    /// session has been idle for less than N hours; `0` excludes a host with
    /// any such session.
    #[arg(long, value_name = "N", requires = "pick")]
    unattended_idle_hours: Option<u32>,

    /// With `--pick`, which of equally free hosts to take.
    #[arg(
        long,
        value_name = "PREFER",
        requires = "pick",
        value_parser = ["most-disk", "least-loaded", "coolest", "fewest-jobs"]
    )]
    prefer: Option<String>,

    /// Directory to enter on the target before running the command.
    ///
    /// Manifests have had this since the job engine landed; `run` did not, so
    /// the everyday case needed an `sh -c 'cd … && …'` wrapper — which is the
    /// shell-string form the design exists to make unnecessary, reintroduced by
    /// hand.
    ///
    /// The path is quoted, so a `~` is not expanded: an unexpanded tilde fails
    /// loudly, whereas an unquoted path containing a space fails silently and
    /// strangely. Write `$HOME/...` inside a payload, or an absolute path here.
    #[arg(long, value_name = "DIR")]
    cwd: Option<String>,

    /// A local shell script to run on every host, in place of a command.
    ///
    /// `-` reads it from standard input. The text is embedded in the rendered
    /// remote command, so the script body can appear in process arguments.
    /// Pass secrets with `--env` rather than embedding them in the script.
    /// The script runs under `set -e`, so its first failing line is its exit
    /// status. Nothing is copied to the target: a script that needs files
    /// there is a `sync` profile followed by a `run`. The same ceiling as a
    /// command applies, 64 KiB, because the wire carries the whole rendered
    /// script inside one argument.
    ///
    /// With `--script` the line carries the host set and nothing after it.
    #[arg(long, value_name = "FILE")]
    script: Option<std::path::PathBuf>,

    /// Carry a variable from this environment to the job, by name.
    ///
    /// `--env TOKEN` sends the value of `$TOKEN` as it is here. The value
    /// travels as channel data on standard input and is exported by a prologue
    /// on the target, so it appears in no argv on either machine — the
    /// remote command line is world-readable `/proc/<pid>/cmdline`, and this is
    /// the flag that stays out of it.
    ///
    /// Repeatable. A name that is not set here is refused rather than sent
    /// empty: a job running with a silently absent credential is the failure
    /// this flag exists to avoid.
    ///
    /// The payload's own stdin is consumed by the prologue, so a command that
    /// reads from stdin should not be combined with this.
    #[arg(long = "env", value_name = "NAME")]
    env: Vec<String>,

    /// The host set and then the command, or only the command when `--on`
    /// named the set. Argv is preserved exactly from the first command word
    /// on. `run`'s own flags may come before the set or between the set and
    /// the command (`run @work --diff -- cat /etc/os-release`); a command whose
    /// first word starts with a dash goes after `--`, as in
    /// `run @work -- --version`.
    #[arg(
        value_name = "ARGV",
        trailing_var_arg = true,
        allow_hyphen_values = true,
        required_unless_present = "script",
        num_args = 0..
    )]
    argv: Vec<String>,

    /// The record this run replays, set by `history --replay` and by nothing
    /// on the command line.
    #[arg(skip)]
    replay_of: Option<String>,

    /// Why the words of this line cannot be a `run`, when only the raw line
    /// could tell: set by [`parse_from`], never by clap.
    #[arg(skip)]
    line_refusal: Option<String>,

    /// Whether a `--` came before the command on a `--on` line, where clap
    /// swallows it: set by [`parse_from`], never by clap.
    #[arg(skip)]
    separated: bool,
}

impl RunArgs {
    /// Whether an explicit `--` came before the command, after which no
    /// trailing spacedeck flag is noted: that line already said the words are
    /// the command's, and "put it before the command" would be wrong advice.
    /// The note goes to stderr in both modes: `--json` callers are exactly the
    /// callers the automation guide addresses, and stderr cannot corrupt the one
    /// document on stdout.
    fn is_separated(&self) -> bool {
        self.separated || (self.on.is_none() && self.argv.get(1).is_some_and(|w| w == "--"))
    }

    /// The `--pick` options, or `None` without `--pick`. A malformed value is
    /// `invalid_arguments`, refused before any host is contacted.
    fn pick_options(&self) -> Result<Option<spacedeck::schedule::PickOptions>, CliError> {
        use spacedeck::manifest::{PlacementPolicy, Prefer, Unattended};

        if !self.pick {
            return Ok(None);
        }
        let window = self
            .window
            .as_deref()
            .map(parse_window)
            .transpose()
            .map_err(invalid_arguments)?;
        let min_disk_kib = self
            .min_disk_avail
            .as_deref()
            .map(|raw| {
                spacedeck::manifest::parse_size_kib(raw).ok_or_else(|| {
                    format!("--min-disk-avail {raw:?} is not a size such as 200G or 512M")
                })
            })
            .transpose()
            .map_err(invalid_arguments)?;
        let prefer = self.prefer.as_deref().map(|raw| match raw {
            "least-loaded" => Prefer::LeastLoaded,
            "coolest" => Prefer::Coolest,
            "fewest-jobs" => Prefer::FewestJobs,
            // clap admits only the four names.
            _ => Prefer::MostDisk,
        });
        Ok(Some(spacedeck::schedule::PickOptions {
            window,
            policy: PlacementPolicy {
                min_disk_kib,
                unattended: self
                    .unattended_idle_hours
                    .map(|idle_hours| Unattended { idle_hours }),
            },
            prefer,
            cwd: self.cwd.clone(),
        }))
    }

    /// The host set and the command, however the line spelled them.
    fn target(&self) -> Result<(&str, &[String]), String> {
        if let Some(refusal) = &self.line_refusal {
            return Err(refusal.clone());
        }
        if let Some(on) = &self.on {
            return Ok((on, &self.argv));
        }
        // `required = true` with `num_args = 1..` means clap has already
        // refused an empty list.
        let Some((set, argv)) = self.argv.split_first() else {
            return Err("nothing to run".to_owned());
        };
        // A set that starts with a dash is a flag `run` does not have — most
        // often a typo such as `--stram`. Taken as a host name it was refused
        // with advice to pass `--unsafe-any-host`, and with that flag it was
        // dialled as `--stram:22`.
        if set.starts_with('-') {
            return Err(format!(
                "{set:?} is not a flag `run` knows, and a host set cannot start with a dash; \
                 see `spacedeck run --help` for the flags"
            ));
        }
        // clap swallows a `--` only when it comes before the first word; after
        // the set it is one more word, and here it means what it always means.
        let argv = match argv.first() {
            Some(word) if word == "--" => &argv[1..],
            // `parse_from` has already lifted every `run` flag that followed
            // the set, so a dash here is a word spacedeck does not know. Sent
            // on, a misspelt `--dif` would reach the remote shell, which is
            // exactly what closes: a command that starts with a
            // dash says so with `--`.
            Some(word) if word.starts_with('-') => {
                return Err(dash_command_refusal(word, set));
            }
            _ => argv,
        };
        if argv.is_empty() && self.script.is_none() {
            let example = if set.starts_with(['@', '%']) || set.contains('[') {
                set
            } else {
                // A bare word may itself have been meant as the command
                // (`run uptime`), and echoing it back as both halves read as
                // `spacedeck run uptime uptime`.
                "<set>"
            };
            return Err(format!(
                "nothing to run: `{set}` names the hosts, and the command comes after it, \
                 as in `spacedeck run {example} uptime`"
            ));
        }
        Ok((set, argv))
    }

    /// The payload: the script's text, or the command words.
    fn payload(&self, command: &[String]) -> Result<Script, String> {
        let Some(path) = &self.script else {
            return Ok(Script::new(command.to_vec()));
        };
        if !command.is_empty() {
            return Err(format!(
                "a script and a command are two things to run; `--script {}` takes the host \
                 set and nothing after it (got `{}`)",
                path.display(),
                command.join(" ")
            ));
        }
        let text = if path.as_os_str() == "-" {
            let mut text = String::new();
            std::io::Read::read_to_string(&mut std::io::stdin(), &mut text)
                .map_err(|e| format!("could not read the script from standard input: {e}"))?;
            text
        } else {
            std::fs::read_to_string(path)
                .map_err(|e| format!("could not read {}: {e}", path.display()))?
        };
        if let Some(why) = spacedeck::render::body_refusal(&text) {
            let source = if path.as_os_str() == "-" {
                "standard input".to_owned()
            } else {
                path.display().to_string()
            };
            return Err(format!("{source}: {why}"));
        }
        Ok(Script::from_body(text))
    }

    /// What the audit record and the plan call the payload.
    fn recorded_argv(&self, command: &[String]) -> Vec<String> {
        match &self.script {
            Some(path) => vec!["--script".to_owned(), path.display().to_string()],
            None => command.to_vec(),
        }
    }
}

/// Arguments for `tui`.
#[derive(Debug, Args, Default)]
struct TuiArgs {
    /// Drive a remote `spacedeck serve` over HTTP instead of connecting by SSH.
    ///
    /// For a machine that has the token but not the keys — a laptop on the
    /// wrong network, a second operator, a phone.
    #[arg(long, value_name = "URL")]
    remote: Option<String>,

    /// Bearer token for `--remote`. Prefer `SPACEDECK_SERVE_TOKEN`.
    ///
    /// Given both ways with different values, this is refused rather than
    /// guessed: the variable may hold a local server's token.
    #[arg(long, value_name = "TOKEN")]
    token: Option<String>,
}

/// Arguments for `serve`.
#[derive(Debug, Args)]
struct ServeArgs {
    /// Address to listen on. A tailnet address is the intended home.
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:7878")]
    addr: String,

    /// Bearer token every request must carry.
    ///
    /// Prefer `SPACEDECK_SERVE_TOKEN`: an argument is visible in
    /// `/proc/<pid>/cmdline` to every other user on the machine. Both
    /// given with different values is refused, not resolved.
    #[arg(long, value_name = "TOKEN")]
    token: Option<String>,

    /// A second token that opens the reads and nothing else.
    ///
    /// Prefer `SPACEDECK_SERVE_READONLY_TOKEN`, for the reason above. This is
    /// the token to give a phone: it authorises the `GET` routes,
    /// `resources/read` and the tools that declare themselves read-only, and
    /// every mutating route and tool refuses it with a reason. The audit trail
    /// names which token acted, so a record can be told from the operator's.
    #[arg(long, value_name = "TOKEN")]
    readonly_token: Option<String>,

    /// Directory holding the browser cockpit bundle.
    ///
    /// Build one with `cargo dev build-cockpit`. Without it the page says so
    /// and points at `tui --remote`, which is the same views over the same API.
    #[arg(long, value_name = "DIR")]
    cockpit: Option<std::path::PathBuf>,

    /// Bind to a public address anyway.
    ///
    /// This listener reaches every host in the inventory, so binding it to the
    /// world is a decision that has to be made out loud.
    #[arg(long)]
    allow_public_bind: bool,
}

/// Arguments for `mcp`.
#[derive(Debug, Args)]
struct McpArgs {
    /// Speak MCP over stdin and stdout. Currently the only transport.
    ///
    /// There is deliberately no `--http` here: one HTTP listener, and it lives
    /// in `serve`.
    #[arg(long)]
    stdio: bool,
}

// Flags are bools by nature here, and grouping them would only move the
// argument names a level down from where clap reads them.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Args)]
struct StatusArgs {
    /// Host-set expression. Defaults to `@all`.
    #[arg(long = "on", value_name = "SET", default_value = "@all")]
    on_flag: String,

    /// The host set as the first word instead of `--on`, such as `@work`.
    #[arg(value_name = "SET", conflicts_with = "on_flag")]
    set: Option<String>,

    /// Show only hosts that look like placement candidates.
    #[arg(long)]
    free: bool,

    /// Keep sampling, emitting NDJSON until interrupted.
    ///
    /// An interval shorter than `defaults.sampler_ttl` is served from the
    /// sampler cache rather than re-probing, and each object carries how old
    /// its measurement is.
    #[arg(long)]
    watch: bool,

    /// How long to wait between ticks of `--watch`.
    #[arg(long, value_name = "DURATION", default_value = "5s")]
    interval: String,

    /// List the GPUs that stayed idle through this window, e.g. `24h`.
    ///
    /// `gpus` only. Read from the telemetry ring under the state directory,
    /// which every `status`, `gpus` and cockpit refresh appends to; no host is
    /// contacted. A card is idle when every sample that saw it in the window
    /// was at or under `--idle-threshold`, and each row says how many samples
    /// that was — there is no daemon, so the window is only as dense as the
    /// sweeps that were run.
    #[arg(long, value_name = "DURATION", conflicts_with_all = ["watch", "free", "last"])]
    idle: Option<String>,

    /// Name the processes holding each GPU: pid, user, command and memory.
    ///
    /// `gpus` only. Read from the same sweep as the table above — one
    /// `nvidia-smi --query-compute-apps` and one `ps` per host, in the probe
    /// that was already running — so it costs no extra round trip. Includes
    /// processes spacedeck did not start, which is the point: `strict_gpu`
    /// refuses a slot when a foreign process holds the card, and this is how
    /// to see whose it is. A host with no GPU prints nothing.
    #[arg(long, conflicts_with_all = ["idle", "last"])]
    procs: bool,

    /// Utilisation at or under this percentage counts as idle.
    #[arg(long, value_name = "PCT", default_value_t = spacedeck::ring::DEFAULT_IDLE_THRESHOLD)]
    idle_threshold: u32,

    /// Print the last sweep's one-line summary from the ring, without asking
    /// the fleet.
    ///
    /// `status` only. For a prompt: `▲16 ▼2 ●3` — hosts up, hosts down, GPUs
    /// busy — and nothing at all when the last sweep is older than ten
    /// minutes, so a stale number is never shown as a current one.
    #[arg(long, conflicts_with_all = ["watch", "free"])]
    last: bool,
}

/// `spacedeck wake`.
///
/// The magic packet is broadcast from this machine, and — where this machine
/// is not on the target's LAN, a tailnet carrying no broadcast — relayed
/// through peers named with `--via`, as a payload over the ordinary `run`
/// path. The peer's sender is `python3`, which the first-contact probe
/// records; a peer without it is refused by name.
///
/// Waking is the half spacedeck can do without `sudo`. Enabling wake-on-LAN
/// on a NIC and putting a host to sleep both need it on the target, so they
/// are the operator's, as `run` lines:
/// `spacedeck run relay01 -- sudo ethtool -s eno1 wol g` and
/// `spacedeck run relay01 -- sudo systemctl suspend`. Then `ping relay01
/// --wait 90s` says when it is back.
#[derive(Debug, Args)]
struct WakeArgs {
    /// Host-set expression naming the hosts to wake. Each needs a `mac`.
    #[arg(value_name = "SET", required_unless_present = "on")]
    set: Option<String>,

    /// The same host set as a flag, as every other set-taking verb takes it.
    #[arg(long, value_name = "SET", conflicts_with = "set")]
    on: Option<String>,

    /// Hosts to relay the packet through, as a host-set expression, when
    /// this machine is not on the targets' LAN.
    ///
    /// Each relay runs a `python3` one-liner that broadcasts the packet on
    /// its own network; a relay without `python3` is refused by name. Relays
    /// are checked in order, each within the connect timeout, before any
    /// packet is sent: the first unusable relay stops the wake with nothing
    /// sent.
    #[arg(long, value_name = "SET")]
    via: Option<String>,
}

/// `spacedeck ledger`.
///
/// Slot-hours per manifest, actor or host, from the lines the drain client
/// wrote as it saw each job end. A job nobody watched to its end has no line.
#[derive(Debug, Args)]
struct LedgerArgs {
    /// How many days back to total, today included.
    #[arg(long, default_value_t = spacedeck::ledger::DEFAULT_DAYS, value_name = "N")]
    days: u32,

    /// What to total by.
    #[arg(long, value_enum, default_value_t = LedgerBy::Manifest)]
    by: LedgerBy,

    /// List every line instead of totalling them.
    #[arg(long)]
    jobs: bool,
}

/// The keys `ledger` totals by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum LedgerBy {
    /// Per manifest name.
    Manifest,
    /// Per submitting user.
    Actor,
    /// Per target host.
    Host,
}

impl StatusArgs {
    /// The host set, however the line spelled it.
    fn on(&self) -> &str {
        self.set.as_deref().unwrap_or(&self.on_flag)
    }
}

#[derive(Debug, Args)]
struct PingArgs {
    /// Host-set expression. Defaults to `@all`.
    #[arg(long = "on", value_name = "SET", default_value = "@all")]
    on_flag: String,

    /// The host set as the first word instead of `--on`: `spacedeck ping @queues`.
    #[arg(value_name = "SET", conflicts_with = "on_flag")]
    set: Option<String>,

    /// Accept and record the key of a host that has none yet.
    ///
    /// A host whose key *changed* is still refused.
    #[arg(long)]
    accept_new: bool,

    /// Keep trying until every host answers or this long has passed, e.g.
    /// `90s`; for a host that was just woken or rebooted.
    ///
    /// Rounds are five seconds apart. The exit code is the last round's, so
    /// a host still down when the time is up is still a failure.
    #[arg(long, value_name = "DURATION")]
    wait: Option<String>,
}

impl PingArgs {
    /// The host set, however the line spelled it.
    fn on(&self) -> &str {
        self.set.as_deref().unwrap_or(&self.on_flag)
    }
}

#[derive(Debug, Subcommand)]
enum ConfigCommand {
    /// Validate the configuration and report what it describes.
    Check {
        /// Skip first-contact capability probing and only check the file.
        ///
        /// Probing needs the hosts; this is what to use offline.
        #[arg(long)]
        no_probe: bool,
    },
    /// List every host-set expression this configuration accepts.
    ///
    /// Host names, `@groups` and `%tags`, one per line — what `--on` will take.
    /// Written for tab completion to read, and useful on its own for the
    /// question "what groups do I have again?".
    Sets,
    /// List the sync profile names.
    Profiles,
    /// List the inventory hosts.
    Hosts {
        /// Host-set expression to filter by.
        #[arg(long, value_name = "SET", default_value = "@all")]
        on: String,
        /// The host set as the first word instead of `--on`: `spacedeck config hosts @work`.
        #[arg(value_name = "SET", conflicts_with = "on")]
        set: Option<String>,
    },
    /// Print the configuration as spacedeck understands it.
    Print,
    /// Propose an inventory from `~/.ssh/config`.
    Init {
        /// Where to read SSH configuration from.
        #[arg(long, value_name = "PATH")]
        ssh_config: Option<std::path::PathBuf>,

        /// Write the proposal to the configuration path instead of printing it.
        ///
        /// Refuses to overwrite an existing file. The design asks for onboarding that
        /// takes minutes, and "print this and work out where it goes yourself"
        /// is the step people get wrong; clobbering a curated inventory is the
        /// mistake that would make it worse.
        #[arg(long)]
        write: bool,
    },
    /// Scan the complete legacy token authority set and print a read-only migration plan.
    TokenMigrationPlan(migration_cmds::MigrationArgs),
}

/// Parses the command line, runs the command, and returns the process's exit
/// code.
///
/// This is `main` in everything but name: it owns the runtime and the exit-code
/// mapping so that `src/main.rs` can be a single call.
#[must_use]
pub fn run() -> ProcessExitCode {
    let mut cli = match parse_from(std::env::args_os()) {
        Ok(cli) => cli,
        Err(error) => error.exit(),
    };
    if cli.command.is_none() {
        // Both ends: a cockpit whose keys arrive from a pipe reads nothing and
        // never quits, and `echo | spacedeck` is a script asking for help.
        if std::io::IsTerminal::is_terminal(&std::io::stdout())
            && std::io::IsTerminal::is_terminal(&std::io::stdin())
        {
            cli.command = Some(Command::Tui(TuiArgs::default()));
            cli.implicit_tui = true;
        } else {
            // The pre-cockpit behaviour, kept for everything that is not a
            // person at a terminal.
            let _ = <Cli as clap::CommandFactory>::command().print_help();
            return ProcessExitCode::from(0);
        }
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("spacedeck: could not start the async runtime: {e}");
            return ProcessExitCode::from(2);
        }
    };
    let code = runtime.block_on(dispatch(cli));
    ProcessExitCode::from(u8::try_from(i32::from(code)).unwrap_or(2))
}

/// Parses a command line, reading `run`'s own flags wherever the design lets them be.
///
/// `run` takes its host set as the first word, and the command as the words
/// after it, with `trailing_var_arg` so the command's argv is preserved
/// exactly. That made every spacedeck flag written after the set part of the
/// remote command: the documented drift example `run @work --diff -- cat …`
/// sent `--diff --` to the hosts, and `run nas --json uptime` gave an agent
/// prose while the fleet ran `--json uptime`. Every other verb accepts a
/// trailing `--json`, so the placement was a trap rather than a convention.
///
/// The design is the rule: the words between the set and the command that
/// are `run`'s own flags (with their values) are spacedeck's, and the command
/// starts at the first word that is not one of them, or after `--`. The
/// line is re-parsed with those flags moved before the set, so clap applies
/// every conflict, value parser and error exactly as it would have there.
/// A word that starts with a dash and is not a `run` flag is left in place,
/// where `RunArgs::target` refuses it, because a command beginning with a
/// dash is written after `--`.
///
/// `--on` is not lifted: with a set already given it would name a second one.
///
/// # Errors
///
/// clap's own error for the line, which the caller prints and exits with.
pub fn parse_from<I, T>(raw: I) -> Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let raw: Vec<std::ffi::OsString> = raw.into_iter().map(Into::into).collect();
    let cli = Cli::try_parse_from(&raw)?;
    let Some(Command::Run(args)) = &cli.command else {
        return Ok(cli);
    };
    let refusal = unseparated_dash_after_on(&raw, args);
    let separated_on = args.on.is_some() && word_before_command(&raw, args) == Some("--");
    let mut cli = match hoisted_run_line(&raw, args) {
        Some(Hoisted {
            line,
            value_took_command,
        }) => {
            let mut cli = Cli::try_parse_from(line)?;
            if let Some(Command::Run(args)) = &cli.command {
                // Only a refusal when that value left nothing to run: `run nas
                // --timeout uptime` read `uptime` as the timeout.
                let empty = args.argv.len() <= 1 && args.script.is_none();
                if let (true, Some((flag, value))) = (empty, value_took_command) {
                    let refusal = format!(
                        "{flag} took {value:?} as its value, so nothing is left to run; give \
                         {flag} its value first, as in `spacedeck run {} {flag} 30s {value}`",
                        args.argv.first().map_or("<set>", String::as_str)
                    );
                    if let Some(Command::Run(args)) = &mut cli.command {
                        args.line_refusal = Some(refusal);
                    }
                }
            }
            cli
        }
        None => cli,
    };
    if let Some(Command::Run(args)) = &mut cli.command {
        if let Some(refusal) = refusal {
            args.line_refusal = Some(refusal);
        }
        args.separated |= separated_on;
    }
    Ok(cli)
}

/// For a `run` line, the command it would send, or why it is refused.
///
/// `None` for every other verb. Public, and hidden from the API docs, so the
/// documentation test can check an example the way the binary reads it —
/// flags lifted and a dash command refused — instead of re-deriving the rule.
///
/// # Errors
///
/// The refusal [`RunArgs::target`] would give.
#[doc(hidden)]
#[must_use]
pub fn run_payload(cli: &Cli) -> Option<Result<Vec<String>, String>> {
    match &cli.command {
        Some(Command::Run(args)) => Some(args.target().map(|(_, command)| command.to_vec())),
        _ => None,
    }
}

/// `run --on <set> --dif uptime`: the refusal for a dash command with no `--`.
///
/// clap swallows the `--` in `run --on nas -- --dif`, so after parsing the two
/// lines have the same `argv` and only the raw line can tell them apart: the
/// word just before the command is `--` or it is not. Without this, the `--on`
/// spelling sent a misspelt flag to the hosts that the first-word spelling
/// refuses.
fn unseparated_dash_after_on(raw: &[std::ffi::OsString], args: &RunArgs) -> Option<String> {
    let on = args.on.as_deref()?;
    let first = args.argv.first().filter(|word| word.starts_with('-'))?;
    if word_before_command(raw, args) == Some("--") {
        return None;
    }
    Some(dash_command_refusal(first, on))
}

/// The raw word just before `run`'s trailing words, when it is text.
fn word_before_command<'a>(raw: &'a [std::ffi::OsString], args: &RunArgs) -> Option<&'a str> {
    raw.len()
        .checked_sub(args.argv.len() + 1)
        .and_then(|index| raw.get(index))
        .and_then(|word| word.to_str())
}

/// The sentence for a word that starts with a dash where the command begins.
fn dash_command_refusal(word: &str, set: &str) -> String {
    if word == "--on" || word.starts_with("--on=") {
        return format!("--on names the host set, and `{set}` already did; drop one of them");
    }
    format!(
        "{word:?} is not a flag `run` knows; a command that starts with a dash goes \
         after `--`, as in `spacedeck run {set} -- {word}`"
    )
}

/// A `run` line with its flags lifted in front of the set.
struct Hoisted {
    /// The rewritten command line.
    line: Vec<std::ffi::OsString>,
    /// The value-taking flag, and the value, when that value was the last word.
    value_took_command: Option<(String, String)>,
}

/// The command line with `run`'s flags moved from after the set to before it,
/// or `None` when there are none there to move.
fn hoisted_run_line(raw: &[std::ffi::OsString], args: &RunArgs) -> Option<Hoisted> {
    if args.on.is_some() {
        return None;
    }
    let (set, rest) = args.argv.split_first()?;
    if set.starts_with('-') {
        return None;
    }
    let flags = run_flag_words(rest);
    let taken = flags.last().map_or(0, |flag| flag.end);
    if taken == 0 {
        return None;
    }
    // `argv` is the tail of the raw line: `trailing_var_arg` takes every word
    // to the end. Anything else — a word that did not survive as UTF-8, say —
    // is left for the original parse to answer.
    let prefix_len = raw.len().checked_sub(args.argv.len())?;
    let (prefix, tail) = raw.split_at(prefix_len);
    if tail
        .iter()
        .zip(&args.argv)
        .any(|(raw, word)| raw.to_str() != Some(word.as_str()))
    {
        return None;
    }
    let mut line = prefix.to_vec();
    // `run -- nas --json uptime`: clap swallowed the `--` before the set, and
    // the lifted flags must not land after it.
    if line.last().is_some_and(|word| word == "--") {
        line.pop();
    }
    for flag in &flags {
        let words = &rest[flag.start..flag.end];
        // A switch given on both sides (`run --json nas --json uptime`) is
        // one request, and clap would refuse the second copy.
        if !flag.takes_value && words.len() == 1 && line.iter().any(|w| w == words[0].as_str()) {
            continue;
        }
        line.extend(words.iter().map(Into::into));
    }
    line.push(set.into());
    line.extend(rest[taken..].iter().map(Into::into));
    let value_took_command = flags
        .last()
        .filter(|flag| flag.takes_value && flag.end - flag.start == 2 && flag.end == rest.len())
        .map(|flag| (rest[flag.start].clone(), rest[flag.start + 1].clone()));
    Some(Hoisted {
        line,
        value_took_command,
    })
}

/// One `run` flag found after the set: the words it spans in the slice.
struct FlagWords {
    start: usize,
    end: usize,
    takes_value: bool,
}

/// The leading words of `words` that are `run`'s own flags and their values.
///
/// Read from clap's own description of `run` and of the global flags, so a flag
/// added to [`RunArgs`] is recognised here without a second list to forget.
fn run_flag_words(words: &[String]) -> Vec<FlagWords> {
    use clap::CommandFactory as _;

    let mut root = Cli::command();
    root.build();
    let Some(run) = root.find_subcommand("run") else {
        return Vec::new();
    };
    // (long name, short name, takes a value), for every flag but `--on`.
    let flags: Vec<(Option<&str>, Option<char>, bool)> = run
        .get_arguments()
        .chain(root.get_arguments().filter(|arg| arg.is_global_set()))
        .filter(|arg| !arg.is_positional() && arg.get_id() != "on")
        .map(|arg| {
            (
                arg.get_long(),
                arg.get_short(),
                arg.get_action().takes_values(),
            )
        })
        .collect();
    let mut found = Vec::new();
    let mut index = 0;
    while let Some(word) = words.get(index) {
        let takes_value = if let Some(long) = word.strip_prefix("--") {
            let (name, inline) = match long.split_once('=') {
                Some((name, _)) => (name, true),
                None => (long, false),
            };
            match flags
                .iter()
                .find(|(l, _, _)| !name.is_empty() && *l == Some(name))
            {
                Some((_, _, takes)) => *takes && !inline,
                None => break,
            }
        } else if let Some(short) = word.strip_prefix('-') {
            let mut chars = short.chars();
            match (chars.next(), chars.next()) {
                (Some(c), None) => match flags.iter().find(|(_, s, _)| *s == Some(c)) {
                    Some((_, _, takes)) => *takes,
                    None => break,
                },
                _ => break,
            }
        } else {
            break;
        };
        let end = (index + if takes_value { 2 } else { 1 }).min(words.len());
        found.push(FlagWords {
            start: index,
            end,
            takes_value,
        });
        index = end;
    }
    found
}

/// The `--json` failure envelope for `error` from `command`.
fn json_failure(command: &str, error: &CliError) -> serde_json::Value {
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": false,
        // Named here as well as on the success envelope. An agent that
        // switches on `command` had it whenever things went right and lost it
        // exactly when they did not, which is the case worth being able to
        // attribute.
        "command": command,
        "error": error.message,
    });
    if let Some(code) = error.code {
        body["code"] = serde_json::json!(code);
    }
    if let Some(host) = &error.host {
        body["host"] = serde_json::json!(host);
    }
    if let Some(retryable) = error.retryable {
        body["retryable"] = serde_json::json!(retryable);
    }
    // Additive, and only on a placement refusal.
    if !error.excluded.is_empty() {
        body["excluded"] = serde_json::json!(error.excluded);
    }
    body
}

/// Runs the command and turns its failure into the process's answer.
///
/// The exit code is the error's own class, and the `--json` envelope carries
/// the classification the MCP and HTTP faces already send — `code`, `host`,
/// `retryable` — each omitted when the failing operation did not name one.
/// The sentence is unchanged either way.
async fn dispatch(cli: Cli) -> ExitCode {
    match Box::pin(run_command(&cli)).await {
        Ok(code) => code,
        Err(error) => {
            if cli.json {
                let command = cli.command.as_ref().map_or("spacedeck", Command::name);
                println!("{}", json_failure(command, &error));
            } else {
                eprintln!("spacedeck: {}", error.message);
            }
            error.exit
        }
    }
}

/// What the read-path counter should record for this invocation, if anything.
///
/// Two rules, both of them about not counting something as a choice nobody
/// made. `status --last` is what a shell prompt runs on every Enter, so
/// counting it would rank `status` by how often a terminal was used.
/// A bare `spacedeck` on a terminal *becomes*
/// `Command::Tui` before dispatch, so counting it by the command's name made
/// every such invocation read as a deliberate use of the cockpit — the exact
/// number the re-rank consults to decide what the cockpit is worth.
fn counted_verb<'a>(cli: &'a Cli, command: &'a Command) -> Option<&'a str> {
    if matches!(command, Command::Status(args) if args.last) {
        return None;
    }
    Some(if cli.implicit_tui {
        "tui-implicit"
    } else {
        command.name()
    })
}

async fn run_command(cli: &Cli) -> Result<ExitCode, CliError> {
    // `run()` fills this in before dispatch, so `None` here means the caller
    // built a `Cli` by hand and left it out.
    let Some(command) = &cli.command else {
        return Err("no command".to_owned().into());
    };
    if let Some(verb) = counted_verb(cli, command) {
        note_usage(cli, verb);
    }
    match command {
        Command::Status(args) => cmd_status(cli, args, false).await,
        Command::Gpus(args) => cmd_status(cli, args, true).await,
        Command::Run(args) => cmd_run(cli, args).await,
        Command::Ping(args) => cmd_ping(cli, args).await,
        Command::Submit(args) => Box::pin(cmd_submit(cli, args)).await,
        Command::Jobs(args) => {
            let (config, inventory) = load(cli)?;
            let hosts = resolved_hosts(cli, args.on(), &inventory, &config, Usage::ReadOnly)?;
            cmd_jobs(cli, args, &hosts, &config, inventory.hosts()).await
        }
        Command::Job(args) => cmd_job(cli, args).await,
        Command::Logs(args) => {
            let (config, _) = load(cli)?;
            let hosts = hosts_matching(cli, &args.on)?;
            job_cmds::logs(cli, args, &hosts, spacedeck::ops::ReadBounds::of(&config)).await
        }
        Command::Tail(args) => cmd_tail(cli, args).await,
        Command::Cancel(args) => {
            let (config, _) = load(cli)?;
            let hosts = hosts_matching(cli, &args.on)?;
            let code = job_cmds::cancel(cli, args, &hosts, spacedeck::ops::ReadBounds::of(&config))
                .await?;
            record_action(
                "cancel",
                &args.on,
                &hosts,
                vec![cancel_selector(args)],
                args.plan,
            );
            Ok(code)
        }
        Command::Resume(args) => run_resume_command(cli, args).await,
        Command::Mcp(args) => cmd_mcp(cli, args).await,
        Command::Tui(args) => cmd_tui(cli, args).await,
        Command::Serve(args) => cmd_serve(cli, args).await,
        Command::Watch(args) => {
            let (config, inventory) = load(cli)?;
            let hosts = resolved_hosts(cli, &args.on, &inventory, &config, Usage::ReadOnly)?;
            let code = job_cmds::watch(cli, args, &hosts, &config, inventory.hosts()).await?;
            record_action("watch", &args.on, &hosts, vec![args.gang_id.clone()], false);
            Ok(code)
        }
        Command::Workflow(command) => workflow_cmds::run(cli, command).await,
        Command::Sessions(_) | Command::Peek(_) | Command::WatchSession(_) | Command::Attach(_) => {
            run_session_command(cli).await
        }
        Command::Sync(args) => {
            let (config, _) = load(cli)?;
            let resolve = read_resolver(cli);
            let (code, placement) = job_cmds::sync(cli, args, &config, &resolve).await?;
            // The profile's own endpoint when no `--on` narrowed it, which is
            // what actually received the transfer. Recording `<profile>` and no
            // hosts made a `sync` indistinguishable in the trail from one that
            // matched nothing.
            record_names(
                "sync",
                &placement.on,
                &placement.hosts,
                vec![args.profile.clone()],
                args.plan,
            );
            Ok(code)
        }
        Command::Copy(args) => cmd_copy(cli, args).await,
        Command::Fetch(args) => cmd_fetch(cli, args).await,
        Command::Shell(_) => run_session_command(cli).await,
        Command::History(args) => cmd_history_or_replay(cli, args).await,
        Command::Usage(args) => cmd_usage(cli, args).await,
        Command::Ledger(args) => cmd_ledger(cli, args).await,
        Command::Doctor(args) => doctor::run(cli, args).await,
        Command::Wake(args) => cmd_wake(cli, args).await,
        Command::Schema => cmd_schema(),
        Command::Config(sub) => cmd_config(cli, sub).await,
        Command::Plans(sub) => cmd_plans(cli, sub).await,
        // Deliberately does not load the inventory: a shell sources this at
        // startup, and a login must not fail because a config file is being
        // edited.
        Command::Completions(args) => {
            completions::emit(&mut <Cli as clap::CommandFactory>::command(), args.shell);
            Ok(ExitCode::Success)
        }
    }
}

/// Dispatches resume with its resolved scope and records the completed action.
async fn run_resume_command(cli: &Cli, args: &job_cmds::ResumeArgs) -> Result<ExitCode, CliError> {
    let (config, inventory) = load(cli)?;
    let hosts = exec_hosts_matching(cli, args.search_expression())?;
    let resolve = exec_resolver(cli);
    let code = Box::pin(job_cmds::resume(
        cli,
        args,
        &hosts,
        &config,
        inventory.hosts(),
        &resolve,
    ))
    .await?;
    record_action(
        "resume",
        args.search_expression(),
        &hosts,
        vec![args.manifest_id.clone()],
        args.plan,
    );
    Ok(code)
}

async fn cmd_job(cli: &Cli, args: &job_cmds::JobArgs) -> Result<ExitCode, CliError> {
    let (config, _) = load(cli)?;
    let hosts = hosts_matching(cli, &args.on)?;
    job_cmds::show(
        cli,
        args,
        &hosts,
        spacedeck::ops::ReadBounds::of(&config),
        spacedeck::ring::Ring::discover(config.defaults.ring_samples),
    )
    .await
}

/// Refuses `--unsafe-any-host` on a verb that serves another face.
///
/// The flag is global, so clap accepted it on `mcp` and `serve`, where it did
/// nothing: the served faces have no allowlist override, by design, and a
/// server started with it looked as if it had one. Refused as a usage error
/// before anything is bound.
fn refuse_unsafe_any_host(cli: &Cli, verb: &str) -> Result<(), CliError> {
    if cli.unsafe_any_host {
        return Err(CliError::usage(format!(
            "--unsafe-any-host does not apply to `{verb}`: the faces it serves have no \
             allowlist override, so every host they touch must be in the inventory"
        ))
        .with_code(spacedeck::contract::ErrorCode::InvalidArguments));
    }
    Ok(())
}

async fn cmd_mcp(cli: &Cli, args: &McpArgs) -> Result<ExitCode, CliError> {
    refuse_unsafe_any_host(cli, "mcp")?;
    if !args.stdio {
        return Err(
            "pass --stdio; it is currently the only transport, and HTTP lives in `serve`"
                .to_owned()
                .into(),
        );
    }
    let (config, inventory) = load(cli)?;
    let transport = transport(&config, false);
    let plans = spacedeck::plan::PlanStore::discover()
        .ok_or_else(|| "no home directory, so there is nowhere to keep plan tokens".to_owned())?;
    let usage = spacedeck::usage::UsageCounter::if_enabled(&config.usage);
    let server = spacedeck_server::Spacedeck::new(
        config,
        inventory,
        transport,
        plans,
        spacedeck::audit::AuditLog::discover(),
        usage,
    )
    .with_schema(schema_value()?);
    // stdout is the protocol channel from here on, so nothing else may print to
    // it — a stray line makes the transport unparseable to the client.
    // The server was running by the time this fails, so it is not a usage
    // error: exit 3, never 2.
    spacedeck_server::serve_stdio(server)
        .await
        .map_err(|e| CliError::total_failure(format!("the MCP server stopped: {e}")))?;
    Ok(ExitCode::Success)
}

/// `spacedeck schema`.
///
/// Loads nothing: the document describes the binary, not a fleet, and it must
/// answer on a machine that has no inventory yet.
fn cmd_schema() -> Result<ExitCode, CliError> {
    let text = serde_json::to_string_pretty(&schema::current())
        .map_err(|e| format!("could not render the schema: {e}"))?;
    println!("{text}");
    Ok(ExitCode::Success)
}

/// The schema document as the server faces carry it.
///
/// Built here rather than in the server crate because the document is a walk
/// of this crate's `Cli`, and the server crate is a dependency of this one;
/// the faces hold the value and never the walk.
fn schema_value() -> Result<serde_json::Value, String> {
    serde_json::to_value(schema::current()).map_err(|e| format!("could not render the schema: {e}"))
}

async fn cmd_tui(cli: &Cli, args: &TuiArgs) -> Result<ExitCode, CliError> {
    use std::io::IsTerminal as _;

    // Settled before anything else, the terminal check included: two different
    // tokens are a usage error whatever else is wrong, and nothing may be sent
    // with either of them until the caller says which one was meant.
    let remote_token = match &args.remote {
        Some(_) => resolve_secret(
            "SPACEDECK_SERVE_TOKEN",
            std::env::var("SPACEDECK_SERVE_TOKEN").ok(),
            "--token",
            args.token.as_deref(),
        )?,
        None => None,
    };

    if !std::io::stdout().is_terminal() {
        // A cockpit needs a terminal, and the alternative is writing escape
        // sequences into somebody's pipe.
        return Err("the cockpit needs a terminal; stdout is not one"
            .to_owned()
            .into());
    }

    // The same view code either way: only where the data comes from changes,
    // which is the whole reason the data source is a trait.
    // Suspend unless the native path says otherwise: a browser-facing remote
    // cockpit has no zellij to ask for a pane.
    let mut placement = spacedeck_tui::Placement::Suspend;
    // `NO_COLOR` wins over the configuration wherever the cockpit runs, which
    // includes `--remote`: it is a statement about this terminal.
    let mut theme = spacedeck_tui::resolve_theme(spacedeck::inventory::Theme::default());
    let ops: Box<dyn spacedeck_tui::FleetOps> = if let Some(url) = &args.remote {
        let token = remote_token.ok_or_else(|| {
            "a bearer token is required for --remote: set SPACEDECK_SERVE_TOKEN".to_owned()
        })?;
        // The profiles come from the *server*, which is the machine whose
        // fleet this is driving. Reading the local configuration instead —
        // which is what this did — showed a laptop its own profiles while it
        // acted on somebody else's hosts, and a profile's host set only means
        // anything against the inventory it was written for.
        let ops = spacedeck_tui::HttpOps::new(url, &token)?;
        let profiles = ops.fetch_sync_profiles().await.unwrap_or_default();
        Box::new(ops.with_profiles(profiles))
    } else {
        let (config, inventory) = load(cli)?;
        let transport = transport(&config, false);
        // The path the CLI already resolved, handed over rather than
        // rediscovered: `--config`, `$SPACEDECK_CONFIG` and the XDG default
        // were settled once, and two answers to "which file is this" is one
        // too many when one of them decides where a host gets written.
        let path = config_file::path(cli.config.as_deref()).ok();
        let open_in = config.tui.open_in;
        placement = spacedeck_tui::resolve_placement(open_in);
        theme = spacedeck_tui::resolve_theme(config.tui.theme);
        Box::new(
            spacedeck_tui::NativeOps::new(config, inventory, transport)?.with_config_path(path),
        )
    };

    spacedeck_tui::run(ops, placement, theme)
        .await
        .map_err(|e| CliError::total_failure(format!("the cockpit stopped: {e}")))?;
    Ok(ExitCode::Success)
}

async fn cmd_serve(cli: &Cli, args: &ServeArgs) -> Result<ExitCode, CliError> {
    refuse_unsafe_any_host(cli, "serve")?;
    let addr: std::net::SocketAddr = args
        .addr
        .parse()
        .map_err(|e| format!("could not read {:?} as an address: {e}", args.addr))?;
    // The environment is the preferred way in: an argument is visible in
    // `/proc/<pid>/cmdline` to every other user on the machine, which is the
    // same failure class the design keeps secrets out of argv for. Both given and
    // different is refused rather than resolved.
    let token = resolve_secret(
        "SPACEDECK_SERVE_TOKEN",
        std::env::var("SPACEDECK_SERVE_TOKEN").ok(),
        "--token",
        args.token.as_deref(),
    )?
    .unwrap_or_default();
    // The second token, which opens the reads and nothing else. The same
    // string for both would be a read-only token that authorises everything,
    // which is the one configuration nobody means.
    let readonly_token = resolve_secret(
        "SPACEDECK_SERVE_READONLY_TOKEN",
        std::env::var("SPACEDECK_SERVE_READONLY_TOKEN").ok(),
        "--readonly-token",
        args.readonly_token.as_deref(),
    )?
    .filter(|t| !t.is_empty());
    if readonly_token.as_deref() == Some(token.as_str()) {
        return Err(
            "the read-only token is the same string as the full one, so it would authorise \
             everything; use a different value or drop it"
                .to_owned()
                .into(),
        );
    }
    let (config, inventory) = load(cli)?;
    let transport = transport(&config, false);
    let plans = spacedeck::plan::PlanStore::discover()
        .ok_or_else(|| "no home directory, so there is nowhere to keep plan tokens".to_owned())?;
    let usage = spacedeck::usage::UsageCounter::if_enabled(&config.usage);
    let deck = spacedeck_server::Spacedeck::new(
        config,
        inventory,
        transport,
        plans,
        spacedeck::audit::AuditLog::discover(),
        usage,
    )
    .with_schema(schema_value()?);

    let options = spacedeck_server::ServeOptions {
        addr,
        token,
        readonly_token,
        allow_public_bind: args.allow_public_bind,
        cockpit_dir: args.cockpit.clone(),
    };
    // Checked before the banner, not after it: a missing token and a public
    // bind both stop the listener, and both used to be reported underneath a
    // line saying the server was already serving.
    spacedeck_server::check_servable(&options).map_err(|e| e.to_string())?;

    if !cli.json {
        eprintln!("spacedeck: serving on http://{addr}");
        // Precise about which requests. The cockpit bundle and `/health` are
        // deliberately open — a browser has to load the bundle before it can
        // send anything — and somebody putting this behind a proxy needs to
        // know that rather than infer it from "every request".
        eprintln!("           every API request needs `Authorization: Bearer <token>`");
        eprintln!("           the cockpit bundle and /health are served without one");
        // Where the browser cockpit is and how a token gets into it, without
        // the token: this banner lands in terminal scrollback and unit logs.
        // Nothing else said the page takes `?token=` or has a token field.
        //
        // Only a URL that opens the cockpit: a directory without `cockpit.js`
        // serves the fallback page, and a wildcard address is not one a phone
        // can open — both used to be printed as the cockpit's address.
        if let Some(dir) = &options.cockpit_dir {
            if !dir.join("cockpit.js").is_file() {
                eprintln!(
                    "           no cockpit.js in {}: the page will say the bundle did not load",
                    dir.display()
                );
            } else if addr.ip().is_unspecified() {
                eprintln!(
                    "           cockpit: http://<this machine's address>:{}/ (paste the token \
                     under Browser controls, or add ?token=<token> once)",
                    addr.port()
                );
            } else {
                eprintln!(
                    "           cockpit: http://{addr}/ (paste the token under Browser controls, \
                     or open http://{addr}/?token=<token> once)"
                );
            }
        }
        if options.readonly_token.is_some() {
            eprintln!(
                "           a second token is configured: it reads the fleet and cannot run \
                 on it"
            );
        }
        // The phone's way in: scan, open, install. Only on a terminal, where
        // the blocks render; in a log they would be noise.
        if std::io::IsTerminal::is_terminal(&std::io::stderr())
            && let Some(code) = qr::render(&format!("http://{addr}/"))
        {
            eprintln!("{code}");
        }
    }
    // Every `ServeError` is refused before the listener is up — no token, a
    // public bind, a port that cannot be bound — so this stays a usage error:
    // nothing was served.
    spacedeck_server::serve_http(deck, options)
        .await
        .map_err(|e| e.to_string())?;
    Ok(ExitCode::Success)
}

/// Resolves a secret that can come from an environment variable or a flag.
///
/// An empty variable counts as unset, so `SPACEDECK_SERVE_TOKEN=` in a shell
/// profile does not shadow the flag. Given both ways with the same value, that
/// value; given both ways with different values, a usage error that names the
/// variable and the flag and prints neither value. The environment
/// used to win silently, and `tui --remote URL --token T` then sent the local
/// server's mutating token to the server `T` was meant for. Refusing is the
/// only answer that is right in both directions: whichever one the caller
/// meant, the other was not a mistake this program can see.
fn resolve_secret(
    env_name: &str,
    env: Option<String>,
    flag_name: &str,
    flag: Option<&str>,
) -> Result<Option<String>, CliError> {
    match (env.filter(|value| !value.is_empty()), flag) {
        (Some(env), Some(flag)) if env != flag => Err(CliError::usage(format!(
            "{env_name} and {flag_name} are both set and differ; unset {env_name} or drop \
             {flag_name} so it is clear which one is meant"
        ))),
        (Some(env), _) => Ok(Some(env)),
        (None, flag) => Ok(flag.map(str::to_owned)),
    }
}

/// Resolves a host-set expression against the configured inventory.
///
/// Read-only: the caller is describing or querying these hosts, so a host
/// tagged `no-exec` comes back like any other. [`exec_hosts_matching`] is the
/// one for verbs that run something.
fn hosts_matching(cli: &Cli, expression: &str) -> Result<Vec<spacedeck::Host>, CliError> {
    let (config, inventory) = load(cli)?;
    resolved_hosts(cli, expression, &inventory, &config, Usage::ReadOnly)
}

/// [`spacedeck::hostset::resolve_hosts`] with this invocation's allowlist.
///
/// The rules — matched nothing, the cap, the `no-exec` refusal, and the host a
/// `--unsafe-any-host` name stands for — all live in core. This is only
/// the place `--unsafe-any-host` is read.
fn resolved_hosts(
    cli: &Cli,
    expression: &str,
    inventory: &Inventory,
    config: &spacedeck::Config,
    usage: Usage,
) -> Result<Vec<spacedeck::Host>, CliError> {
    // The typed refusal, not its sentence: `unknown_host` and
    // `matched_nothing` call for different actions.
    spacedeck::hostset::resolve_hosts(expression, inventory, allowlist(cli), &config.limits, usage)
        .map_err(CliError::from)
}

/// Resolves a host set for a verb that will run something on every host in it.
///
/// The extra step over [`hosts_matching`] is the `no-exec` refusal. Queries
/// about jobs, telemetry and sync keep seeing tagged hosts — the tag says
/// "do not run things here", not "pretend this machine does not exist".
fn exec_hosts_matching(cli: &Cli, expression: &str) -> Result<Vec<spacedeck::Host>, CliError> {
    let (config, inventory) = load(cli)?;
    resolved_hosts(cli, expression, &inventory, &config, Usage::Exec)
}

/// [`hosts_matching`] as the job verbs take it: a resolver whose failure
/// keeps its class, so a host-set refusal reached through the job module
/// still carries its `code` and host into the envelope.
fn read_resolver(cli: &Cli) -> impl Fn(&str) -> Result<Vec<spacedeck::Host>, CliError> + '_ {
    move |expression| hosts_matching(cli, expression)
}

/// [`exec_hosts_matching`] as the job verbs take it; see [`read_resolver`].
fn exec_resolver(cli: &Cli) -> impl Fn(&str) -> Result<Vec<spacedeck::Host>, CliError> + '_ {
    move |expression| exec_hosts_matching(cli, expression)
}

/// The transport the job verbs use.
///
/// A free function rather than a method because the job module has no reason to
/// know about the configuration file, only about how to reach a host.
fn transport_for(cli: &Cli) -> Result<HostTransport, CliError> {
    let (config, _) = load(cli)?;
    Ok(transport(&config, false))
}

/// `spacedeck jobs`, split out only to keep `run_command` a table of one-liners.
async fn cmd_jobs(
    cli: &Cli,
    args: &job_cmds::JobsArgs,
    hosts: &[spacedeck::Host],
    config: &spacedeck::Config,
    inventory: &[spacedeck::Host],
) -> Result<ExitCode, CliError> {
    job_cmds::list(
        cli,
        args,
        hosts,
        config.defaults.job_retention_days,
        config.defaults.max_concurrent,
        config.token_authority.as_ref(),
        inventory,
    )
    .await
}

async fn cmd_submit(cli: &Cli, args: &job_cmds::SubmitArgs) -> Result<ExitCode, CliError> {
    let (config, inventory) = load(cli)?;
    let resolve = exec_resolver(cli);
    let (code, placement) = Box::pin(job_cmds::submit(
        cli,
        args,
        &resolve,
        &config,
        inventory.hosts(),
    ))
    .await?;
    // The resolved host set, not `<manifest>` and an empty list. `submit` is
    // the most consequential mutating action there is — it places long-running
    // work on machines — and the trail could not say which machines.
    // The digest of what was read, so a replay can tell whether the file it
    // is about to read is the one this record describes.
    let digest = std::fs::read_to_string(&args.manifest)
        .ok()
        .map(|text| spacedeck::token::digest(&text));
    let mut entry = AuditEntry::new(Face::Cli, "submit")
        .on(&placement.on)
        .hosts(placement.hosts.clone())
        .argv(vec![args.manifest.display().to_string()])
        .digest(digest)
        .replay_of(args.replay_of.clone());
    if args.plan {
        entry = entry.plan_only();
    }
    record(&entry);
    Ok(code)
}

/// Reads the `~/.ssh/config` that `config init` imports from.
///
/// A missing file gets its own message for the same reason a missing inventory
/// does. The missing-inventory message sends a first-time user straight to
/// `config init`, so this is the second thing they see and the first that can
/// strand them: a bare `No such file or directory` says nothing about there
/// being another way to get an inventory.
fn read_ssh_config(cli: &Cli, path: &std::path::Path) -> Result<String, CliError> {
    std::fs::read_to_string(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            CliError::not_found(format!(
                "no {} to import from\n\n\
                 `config init` proposes an inventory by reading ~/.ssh/config, \
                 and there is not one here.\n\n\
                 To import from an ssh config kept somewhere else:\n\
                 \x20   spacedeck config init --ssh-config <PATH>\n\n\
                 Or write {} by hand — one block per host:\n\
                 \x20   [hosts.\"discovery\"]\n\
                 \x20   addr = \"discovery\"\n\
                 \x20   tags = []",
                path.display(),
                config_file::path(cli.config.as_deref())
                    .unwrap_or_default()
                    .display(),
            ))
        } else {
            CliError::usage(format!("could not read {}: {e}", path.display()))
                .with_code(spacedeck::contract::ErrorCode::InvalidArguments)
        }
    })
}

/// Loads the inventory, or explains why it could not.
///
/// A missing file is separated from every other read error because it is the
/// one a first-time user hits, and it is not really an error: there is nothing
/// wrong except that onboarding has not happened yet. The design asks for that to take
/// minutes, and a bare `No such file or directory` is a dead end — the reader
/// has no way to learn from it that `config init` exists, let alone that
/// `--write` is the flag that puts the proposal where the next command will
/// look for it.
///
/// Classified: a missing inventory is `not_found`, and a file that
/// cannot be read or does not parse is `invalid_arguments` — the configuration
/// is the operator's input, and nothing ran. Both are exit 2, as before.
fn load(cli: &Cli) -> Result<(spacedeck::Config, Inventory), CliError> {
    use spacedeck::contract::ErrorCode;

    let path = config_file::path(cli.config.as_deref())
        .map_err(|e| CliError::usage(e).with_code(ErrorCode::InvalidArguments))?;
    let text = read_config_once(&path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            CliError::not_found(missing_inventory_hint(cli.config.as_deref(), &path))
        } else {
            CliError::usage(format!("could not read {}: {e}", path.display()))
                .with_code(ErrorCode::InvalidArguments)
        }
    })?;
    Inventory::from_toml(&text).map_err(|e| {
        CliError::usage(format!("{}: {e}", path.display())).with_code(ErrorCode::InvalidArguments)
    })
}

/// What a missing inventory says, with commands that act on the same file.
///
/// The `--config` the failing command was given is repeated in both suggested
/// commands. Without it, `config init --write` writes the *default* path — a
/// second, unintended inventory that then becomes the allowlist for every
/// invocation without `--config`, while the file the user asked about stays
/// missing.
fn missing_inventory_hint(explicit: Option<&std::path::Path>, path: &std::path::Path) -> String {
    let config_flag = explicit
        .map(|p| format!(" --config {}", shell_word(&p.display().to_string())))
        .unwrap_or_default();
    format!(
        "no inventory at {}\n\n\
         spacedeck needs one before it can do anything: it is also the allowlist, \
         so a host that is not named there is a host spacedeck refuses to touch.\n\n\
         To propose one from ~/.ssh/config and read it before it takes effect:\n\
         \x20   spacedeck{config_flag} config init\n\n\
         To write that proposal straight to {}:\n\
         \x20   spacedeck{config_flag} config init --write",
        path.display(),
        path.display(),
    )
}

/// A word quoted for a POSIX shell only when it needs to be, so the common
/// path stays readable in a hint and an odd one still pastes correctly.
fn shell_word(word: &str) -> String {
    if !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "/._-+:@%,=".contains(c))
    {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', "'\\''"))
    }
}

/// Reads the configuration file once per process, whatever asks.
///
/// `load` is called from most verbs more than once on the way to an answer —
/// once for the configuration, once more inside host-set resolution, once for
/// the read-path counter — and each call used to open the file again. Three
/// reads of one small file cost nothing measurable; what they cost is
/// coherence: a file saved between two of them gave one command two
/// configurations, and a path that can be read only once (a pipe, a process
/// substitution) gave the second read nothing. One invocation now sees one
/// configuration, the one that was there when it started.
///
/// Per path, not blindly: a test that builds two `Cli`s by hand with two
/// files gets two reads, as it should.
fn read_config_once(path: &std::path::Path) -> std::io::Result<String> {
    static CACHE: std::sync::Mutex<Option<(std::path::PathBuf, String)>> =
        std::sync::Mutex::new(None);
    if let Ok(guard) = CACHE.lock()
        && let Some((cached, text)) = guard.as_ref()
        && cached == path
    {
        return Ok(text.clone());
    }
    let text = std::fs::read_to_string(path)?;
    if let Ok(mut guard) = CACHE.lock() {
        *guard = Some((path.to_path_buf(), text.clone()));
    }
    Ok(text)
}

fn allowlist(cli: &Cli) -> Allowlist {
    if cli.unsafe_any_host {
        Allowlist::Bypassed
    } else {
        Allowlist::Enforced
    }
}

/// Reads a duration flag: `30s`, `500ms`, `2m`, `1h`, or a bare number of
/// seconds.
///
/// Bare seconds as well as a unit, because the command line used to
/// spell durations two ways: `watch --interval` and `cancel --grace` took `2`
/// and refused `2s`, while `jobs --interval`, `run --timeout` and `ping --wait`
/// took `2s` and refused `2`. Accepting both is only a widening. The
/// configuration file keeps the core's stricter reading.
pub(crate) fn parse_duration(raw: &str) -> Result<Duration, String> {
    if let Ok(secs) = raw.trim().parse::<u64>() {
        return Ok(Duration::from_secs(secs));
    }
    config_file::parse_duration(raw)
        .ok_or_else(|| format!("could not read {raw:?} as a duration; try \"30s\" or \"500ms\""))
}

/// A malformed flag value, classified as the design asks of every refusal.
pub(crate) fn invalid_arguments(message: String) -> CliError {
    CliError::usage(message).with_code(spacedeck::contract::ErrorCode::InvalidArguments)
}

/// Refuses a bare number for a duration flag that is not written in seconds.
///
/// [`parse_duration`] reads `90` as ninety seconds, which is right for a
/// timeout and a grace period and wrong for a flag whose default and examples
/// are days or hours: there, a missing unit is a mistake, and guessing seconds
/// turns it into a much smaller window than was meant. `0` has no unit to get
/// wrong and is left to the parser.
fn refuse_bare_number(flag: &str, raw: &str, suggested_unit: &str) -> Result<(), String> {
    let trimmed = raw.trim();
    match trimmed.parse::<u64>() {
        Ok(n) if n > 0 => Err(format!(
            "{flag} {trimmed} has no unit; write {trimmed}{suggested_unit}, or another unit \
             such as 12h or 30m"
        )),
        _ => Ok(()),
    }
}

/// A span said with its unit spelt out, for a sentence about deleting things.
fn spoken_span(duration: Duration) -> String {
    let secs = duration.as_secs();
    let (n, unit) = match secs {
        s if s != 0 && s % 86_400 == 0 => (s / 86_400, "day"),
        s if s != 0 && s % 3_600 == 0 => (s / 3_600, "hour"),
        s if s != 0 && s % 60 == 0 => (s / 60, "minute"),
        s => (s, "second"),
    };
    format!("{n} {unit}{}", if n == 1 { "" } else { "s" })
}

/// A duration flag stored as whole seconds, such as `cancel --grace`.
///
/// A fraction rounds up: a grace or an interval shorter than asked for is the
/// surprising direction.
pub(crate) fn parse_whole_seconds(raw: &str) -> Result<u64, String> {
    let duration = parse_duration(raw)?;
    Ok(duration.as_secs() + u64::from(duration.subsec_nanos() > 0))
}

/// [`parse_whole_seconds`], for a flag held as `u32`.
pub(crate) fn parse_whole_seconds_u32(raw: &str) -> Result<u32, String> {
    let secs = parse_whole_seconds(raw)?;
    u32::try_from(secs).map_err(|_| format!("{raw:?} is longer than {} seconds", u32::MAX))
}

fn transport(config: &spacedeck::Config, accept_new: bool) -> HostTransport {
    let user = config
        .defaults
        .user
        .clone()
        .or_else(|| std::env::var("USER").ok())
        .unwrap_or_else(|| "root".to_owned());
    let policy = if accept_new {
        HostKeyPolicy::AcceptNew
    } else {
        HostKeyPolicy::Strict
    };
    HostTransport::from_ssh(
        SshTransport::from_user_config(user)
            .with_host_key_policy(policy)
            .with_connect_timeout(config.defaults.connect_timeout)
            .with_handshake_timeout(config.defaults.handshake_timeout),
    )
}

/// `run --plan`: what would run, where, and the exact wire command — then the
/// record that says it was only planned.
#[allow(clippy::too_many_arguments)]
fn plan_run(
    cli: &Cli,
    args: &RunArgs,
    expression: &str,
    hosts: &[spacedeck::inventory::Host],
    aside: &output::SetAside,
    script: &Script,
    wire: &WireCommand,
    recorded: &[String],
) -> Result<ExitCode, CliError> {
    let rendered = wire
        .render_script(script)
        .map_err(|e| format!("could not render the command: {e}"))?;
    output::plan(
        cli.json,
        hosts,
        aside,
        recorded,
        script.body.as_deref(),
        &rendered,
    );
    record(&run_entry(args, expression, hosts, recorded).plan_only());
    Ok(ExitCode::Success)
}

/// Spends a plan token against this `run`, or says why it cannot be spent.
///
/// The exact script and effective options are shared with execution. No file or
/// environment input is read again while spending an approval.
async fn spend_plan_token(
    token: &str,
    expression: &str,
    hosts: &[spacedeck::Host],
    config: &spacedeck::Config,
    script: &Script,
    options: &RunOptions,
    transport: &dyn Transport,
) -> Result<(), CliError> {
    let Some(store) = spacedeck::plan::PlanStore::discover() else {
        return Err(CliError::usage(
            "there is no plan store on this machine, so there is no token to spend",
        ));
    };
    let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
    let identities = hosts
        .iter()
        .map(|host| spacedeck::transport::Transport::approval_identity(transport, host))
        .collect::<Result<Vec<_>, _>>()?;
    let payload =
        spacedeck::plan::RunApproval::new(script, options, &config.limits, &identities).payload();
    let argv = script.argv.clone();
    let approved_token = token.to_owned();
    let expression = expression.to_owned();
    let autoconfirm = config.limits.autoconfirm_max_hosts;
    let gated = blocking_reads()
        .run(move || {
            let request = spacedeck::plan::Gate {
                face: Face::Cli,
                action: "run",
                token: Some(&approved_token),
                summary: "",
                on: &expression,
                argv,
                hosts: &names,
                payload,
                plan_only: false,
            };
            spacedeck::plan::check(&store, &request, autoconfirm, spacedeck::plan::now_secs())
        })
        .await??;
    match gated {
        spacedeck::plan::Gated::Proceed { entry } => {
            if let Some(entry) = entry {
                record(&entry);
            }
            Ok(())
        }
        // Unreachable with a token in hand — `check` only mints when none was
        // given — and a refusal rather than a silent execution if it ever is.
        spacedeck::plan::Gated::Confirm { .. } => Err(CliError::classified(
            format!("plan token {token:?} was not accepted"),
            spacedeck::contract::ErrorCode::PlanRefused,
        )),
    }
}

/// The audit record of a `run`, with everything a replay needs: the argv,
/// the working directory, the environment names, the script's path.
fn run_entry(
    args: &RunArgs,
    expression: &str,
    hosts: &[spacedeck::inventory::Host],
    recorded: &[String],
) -> AuditEntry {
    let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
    let script = args
        .script
        .as_ref()
        .filter(|p| p.as_os_str() != "-")
        .map(|p| p.display().to_string());
    AuditEntry::for_run(spacedeck::audit::RunRecord {
        face: Face::Cli,
        on: expression,
        hosts: &names,
        argv: recorded,
        cwd: args.cwd.as_deref(),
        env: &args.env,
        script: script.as_deref(),
        replay_of: args.replay_of.as_deref(),
    })
    .picked(args.pick)
}

/// Sets aside the hosts a weekday reservation keeps out of a broad `run`:
/// the rest run, the skipped ones are named on stderr — a plan
/// lists them in its own output instead — and in the JSON, and a set with
/// nothing left refuses with `no_eligible_host` rather than running nowhere.
fn unreserved_hosts(
    hosts: Vec<spacedeck::Host>,
    expression: &str,
    plan: bool,
) -> Result<(Vec<spacedeck::Host>, output::SetAside), CliError> {
    let (hosts, reserved) = spacedeck::schedule::split_by_reservation_now(hosts, expression);
    if hosts.is_empty() {
        return Err(CliError::classified(
            spacedeck::schedule::reserved_refusal(expression, &reserved),
            spacedeck::contract::ErrorCode::NoEligibleHost,
        )
        .with_excluded(reserved));
    }
    let aside = output::SetAside {
        reserved,
        placement: None,
    };
    if !plan {
        for line in aside.lines() {
            eprintln!("{line}");
        }
    }
    Ok((hosts, aside))
}

/// The hosts a `run` executes on and what it set aside: the `--pick` choice,
/// else the set less its weekday reservations.
async fn run_targets(
    config: &spacedeck::Config,
    transport: &HostTransport,
    hosts: Vec<spacedeck::Host>,
    expression: &str,
    args: &RunArgs,
) -> Result<(Vec<spacedeck::Host>, output::SetAside), CliError> {
    match args.pick_options()? {
        Some(options) => {
            picked_host(config, transport, hosts, expression, &options, args.plan).await
        }
        None => unreserved_hosts(hosts, expression, args.plan),
    }
}

/// Chooses the one host a `run --pick` executes on, through the
/// matrix placement path, and names it and every exclusion on stderr unless
/// this is a plan, which lists them itself. With no host admitted nothing
/// runs: the refusal is `no_eligible_host` with the exclusions.
async fn picked_host(
    config: &spacedeck::Config,
    transport: &HostTransport,
    hosts: Vec<spacedeck::Host>,
    expression: &str,
    options: &spacedeck::schedule::PickOptions,
    plan: bool,
) -> Result<(Vec<spacedeck::Host>, output::SetAside), CliError> {
    let client = spacedeck::jobs::JobClient::new(transport);
    let sampler = job_cmds::placement_sampler(config);
    let pick = Box::pin(spacedeck::schedule::pick_host(
        &client,
        &hosts,
        expression,
        options,
        Some(&sampler),
        jiff::Timestamp::now(),
    ))
    .await;
    let Some(chosen) = pick
        .chosen
        .as_deref()
        .and_then(|name| hosts.into_iter().find(|host| host.name == name))
    else {
        return Err(CliError::classified(
            pick.refusal(expression),
            spacedeck::contract::ErrorCode::NoEligibleHost,
        )
        .with_excluded(pick.excluded));
    };
    if !plan {
        eprintln!("picked {}", chosen.name);
    }
    let aside = output::SetAside {
        reserved: Vec::new(),
        placement: Some(pick),
    };
    if !plan {
        for line in aside.lines() {
            eprintln!("{line}");
        }
    }
    Ok((vec![chosen], aside))
}

/// Reads `--window TZ,HH:MM,HH:MM` into the manifest's window, checked as a
/// manifest's would be: a loadable timezone and distinct strict times.
fn parse_window(raw: &str) -> Result<spacedeck::manifest::Window, String> {
    let parts: Vec<&str> = raw.split(',').map(str::trim).collect();
    let [tz, open, close] = parts.as_slice() else {
        return Err(format!(
            "--window {raw:?} is not TZ,HH:MM,HH:MM, as in Europe/Paris,22:00,06:00"
        ));
    };
    let window = spacedeck::manifest::Window {
        tz: (*tz).to_owned(),
        open: (*open).to_owned(),
        close: (*close).to_owned(),
    };
    window
        .contains(jiff::Timestamp::now())
        .map_err(|error| format!("--window {raw:?}: {error}"))?;
    Ok(window)
}

async fn cmd_run(cli: &Cli, args: &RunArgs) -> Result<ExitCode, CliError> {
    // Before the inventory: a misplaced flag is a mistake in the line, and
    // it should be named even where no inventory exists yet.
    let (expression, command) = args.target().map_err(|message| {
        CliError::usage(message).with_code(spacedeck::contract::ErrorCode::InvalidArguments)
    })?;
    if !args.is_separated() {
        note_trailing_spacedeck_flags(command);
    }
    let (config, inventory) = load(cli)?;
    let hosts = resolved_hosts(cli, expression, &inventory, &config, Usage::Exec)?;
    // Read before `--plan` returns, so a plan does not approve a timeout the
    // real run would refuse.
    let timeout = args
        .timeout
        .as_deref()
        .map(parse_duration)
        .transpose()
        .map_err(invalid_arguments)?;

    let script = run_script(args, command)?;
    let recorded = args.recorded_argv(command);
    let wire = WireCommand::default();
    let transport = transport(&config, false);
    // Every malformed flag is refused first, so a pick contacts no host for
    // a line that could not run.
    let (hosts, aside) = run_targets(&config, &transport, hosts, expression, args).await?;

    if args.plan {
        return plan_run(
            cli, args, expression, &hosts, &aside, &script, &wire, &recorded,
        );
    }

    // The face's own overrides on top of the shared defaults, which is the
    // only part of this that is the command line's.
    let options = RunOptions {
        max_concurrent: args
            .max_concurrent
            .unwrap_or(config.defaults.max_concurrent),
        timeout: timeout.unwrap_or(config.defaults.command_timeout),
        retries: args.retries,
        ..RunOptions::for_commands(&config.defaults)
    };

    if let Some(token) = &args.plan_token {
        spend_plan_token(
            token, expression, &hosts, &config, &script, &options, &transport,
        )
        .await?;
    }

    // `--stream` is defined as the NDJSON shape: a single envelope
    // cannot express a stream without buffering until completion, which is the
    // one thing stream mode exists to avoid.
    let results = if args.stream {
        let (tx, mut rx) = mpsc::channel(256);
        let printer = tokio::spawn(async move {
            while let Some(event) = rx.recv().await {
                output::stream_event(&event);
            }
        });
        // Ctrl-C closes the stream rather than killing the process mid-line.
        // Without this the signal's default disposition applied: a reader saw
        // the output stop with no closing `summary` — indistinguishable from a
        // broken pipe — and the shell reported 130 where the CLI spec's table says 4.
        let streamed = tokio::select! {
            result = run_streamed(&transport, &hosts, &script, &wire, &options, tx) => Some(result),
            _ = tokio::signal::ctrl_c() => None,
        };
        // Either way the sender is gone by now, so the printer has drained.
        // Awaiting it before writing anything else keeps the closing line last.
        let _ = printer.await;

        // Ctrl-C now stops the fleet as well as the stream. Closing the channel
        // signals nothing to the far side, so for a long time this printed a
        // `cancelled` summary over commands that ran on to completion.
        if streamed.is_none() {
            cancel_remote_payloads(&transport, &hosts, &options).await;
        }

        let (summary, code) = if let Some(result) = streamed {
            let results = result?;
            let summary = Summary::of(&results);
            (summary, summary.exit_code())
        } else {
            let summary = Summary {
                total: hosts.len(),
                cancelled: hosts.len(),
                ..Summary::default()
            };
            output::stream_event(&spacedeck::contract::StreamEvent::summary(summary));
            (summary, ExitCode::Cancelled)
        };
        // This branch returned before reaching the audit call below, so a
        // `run --stream` left no record while the same command without the flag
        // left one — a hole of exactly the shape 03 forbids.
        record(&run_entry(args, expression, &hosts, &recorded).summary(summary));
        return Ok(code);
    } else {
        // The same rail as `--stream`, which had it and this did not: without a
        // handler the signal's default disposition killed the client where the CLI spec's
        // table says 4, and left the fleet running whatever it had started.
        let finished = tokio::select! {
            result = exec::run(&transport, &hosts, &script, &wire, &options) => Some(result),
            _ = tokio::signal::ctrl_c() => None,
        };
        let Some(result) = finished else {
            cancel_remote_payloads(&transport, &hosts, &options).await;
            let summary = Summary {
                total: hosts.len(),
                cancelled: hosts.len(),
                ..Summary::default()
            };
            record(&run_entry(args, expression, &hosts, &recorded).summary(summary));
            return Ok(ExitCode::Cancelled);
        };
        result?
    };

    let summary = Summary::of(&results);
    record(&run_entry(args, expression, &hosts, &recorded).summary(summary));
    let code = summary.exit_code();
    if args.diff {
        output::diff(cli.json, &results);
    } else {
        report(cli, "run", results, args.no_fold, &aside);
    }
    Ok(code)
}

/// The payload `run` sends: the command or script, its `--cwd`, and the
/// `--env` values carried beside it. Every refusal is `invalid_arguments`.
fn run_script(args: &RunArgs, command: &[String]) -> Result<Script, CliError> {
    let mut script = args.payload(command).map_err(invalid_arguments)?;
    if let Some(cwd) = &args.cwd {
        script = script.with_cwd(cwd);
    }
    // Refused rather than sent empty. A job that runs with a credential
    // silently absent produces a failure several minutes away from its cause,
    // which is the whole thing this flag is for. The lookup is the core's, so
    // the reading and the refusal cannot drift apart between faces — and it is
    // also where the generated environment reference stops looking, since a
    // name that comes from the operator is not part of the documented
    // interface.
    let carried = spacedeck::env::carried(&args.env)
        .map_err(|missing| {
            format!(
                "--env {}: not set in this environment, so there is nothing to carry",
                missing.join(", ")
            )
        })
        .map_err(invalid_arguments)?;
    for (name, value) in carried {
        script = script.with_secret_env(&name, value);
    }
    Ok(script)
}

/// Says on stderr when a spacedeck flag was written after the command word.
///
/// Those words belong to the remote command — that is the contract, and
/// `run nas grep --json x` must stay exactly what it says — but since that change
/// lifts flags written between the set and the command, `run nas uptime
/// --plan` is easy to read as a plan, and it runs. Only `--plan`, `--json` and
/// `--stream` are named: the three whose absence changes what happens here
/// rather than what the output looks like. The first word is the command
/// itself, which the line chose on purpose.
fn note_trailing_spacedeck_flags(command: &[String]) {
    let Some((first, rest)) = command.split_first() else {
        return;
    };
    for word in rest {
        if matches!(word.as_str(), "--plan" | "--json" | "--stream") {
            eprintln!(
                "note: {word} after the command word {first:?} is part of the remote command; \
                 to make it spacedeck's, put it before the command"
            );
        }
    }
}

/// Stops what a cancelled fan-out started, and says what happened.
///
/// Exit 4 has always meant `cancelled`; until that change it meant only that *this
/// process* had stopped listening. The sentence is on stderr because stdout
/// belongs to the results, and it names the count rather than the hosts: on a
/// fleet-wide cancel the list is the fleet.
fn cmd_run_cancel_note(killed: usize, total: usize) {
    if killed == total {
        eprintln!("cancelled: the remote process was stopped on {killed} host(s)");
    } else {
        eprintln!(
            "cancelled: the remote process was stopped on {killed} of {total} host(s); \
             on the rest it could not be confirmed — `spacedeck run <set> \
             'pgrep -a <program>'` says what is still there"
        );
    }
}

/// The cancel half of [`cmd_run_cancel_note`]: kill, then say.
async fn cancel_remote_payloads(
    transport: &dyn spacedeck::transport::Transport,
    hosts: &[spacedeck::Host],
    options: &RunOptions,
) {
    let Some(token) = &options.supervision else {
        return;
    };
    let killed = exec::cancel_supervised(transport, hosts, token, exec::DEFAULT_KILL_GRACE).await;
    cmd_run_cancel_note(killed.len(), hosts.len());
}

/// One gate for CLI state scans and sampler persistence, including concurrent
/// library invocations in the same process.
fn blocking_reads() -> &'static spacedeck::telemetry::BlockingAdmission {
    static ADMISSION: std::sync::OnceLock<spacedeck::telemetry::BlockingAdmission> =
        std::sync::OnceLock::new();
    ADMISSION.get_or_init(|| {
        spacedeck::telemetry::BlockingAdmission::new(spacedeck::telemetry::DEFAULT_BLOCKING_READS)
    })
}

async fn cmd_status(cli: &Cli, args: &StatusArgs, gpus_only: bool) -> Result<ExitCode, CliError> {
    let (config, inventory) = load(cli)?;
    if args.last {
        if gpus_only {
            return Err(
                "--last belongs to `status`; `gpus --idle` is the ring's other reader"
                    .to_owned()
                    .into(),
            );
        }
        return status_last(cli, &config).await;
    }
    let hosts = resolved_hosts(cli, args.on(), &inventory, &config, Usage::ReadOnly)?;
    if let Some(window) = &args.idle {
        if !gpus_only {
            return Err(
                "--idle belongs to `gpus`; `status --last` is the ring's other reader"
                    .to_owned()
                    .into(),
            );
        }
        return gpus_idle(cli, args, &hosts, &config, window).await;
    }

    let transport = transport(&config, false);
    let sampler = Sampler::new(config.defaults.sampler_ttl)
        .with_deadline(config.defaults.telemetry_timeout)
        .with_ring(
            spacedeck::ring::Ring::discover(config.defaults.ring_samples)
                .map(|ring| ring.with_sampled_by("cli")),
        )
        .with_blocking_admission(blocking_reads().clone());

    if args.watch {
        return watch_status(&sampler, &transport, &hosts, &config, args, gpus_only).await;
    }

    // Sweep duration follows the slowest host or its connection timeout.
    //
    // So the human table prints each row as its host answers. Streaming is
    // safe here only because every column is a fixed width, so a row never
    // depends on a later one to know how wide to be. It is deliberately not
    // done when a filter has to see the whole sweep first, and never for
    // `--json`, whose array stays in the fleet's order.
    if args.procs && !gpus_only {
        return Err(
            "--procs belongs to `gpus`: it is a table of the processes holding each card"
                .to_owned()
                .into(),
        );
    }
    let view = output::View {
        gpus_only,
        procs: args.procs,
    };
    let streaming = !cli.json && !args.free;
    if streaming {
        output::print_header(gpus_only);
    }
    let mut taken = sampler
        .sample_each(
            &transport,
            &hosts,
            config.defaults.max_concurrent,
            |sample| {
                // The same rule the buffered path applies below: in the GPU
                // view a host with no cards is absent, but an unreachable one
                // established nothing and stays.
                if streaming && !(gpus_only && sample.reachable && sample.gpus.is_empty()) {
                    output::print_row(sample, view);
                }
            },
        )
        .await;

    // Reachability is a fact about the sweep, not about the rows a filter kept.
    // Scoring the filtered list instead is how `gpus` over a fleet that was
    // entirely down came to print "no hosts matched" and exit 0 — the same
    // answer a healthy fleet of CPU boxes gives — and how `--free` would score
    // a sweep with one host down and two merely busy as a total failure.
    let swept = output::Sweep::of(&taken);

    if gpus_only {
        // A host without GPUs is absent rather than an error, but the
        // probe has to have established that much. An unreachable host
        // established nothing, so it stays and says so.
        taken.retain(|s| !s.reachable || !s.gpus.is_empty());
    }
    if args.free {
        retain_placement_candidates(
            &transport,
            &hosts,
            &mut taken,
            config.defaults.max_concurrent,
        )
        .await;
    }

    if streaming {
        // The rows are already on screen; only the "no hosts matched" line,
        // which cannot be known until the sweep ends, is still owed.
        if taken.is_empty() {
            output::empty_sweep(swept);
        }
    } else {
        output::status(cli.json, &taken, view, swept);
    }
    Ok(swept.exit_code())
}

/// `status --last`: the last sweep's summary, when it is fresh.
///
/// Ten minutes is the freshness rule, applied here rather than by the reader:
/// a prompt that printed a two-day-old `▲16` would be lying in the place a
/// person looks most.
async fn status_last(cli: &Cli, config: &spacedeck::Config) -> Result<ExitCode, CliError> {
    const FRESH_MS: u64 = 10 * 60 * 1000;
    let summary = match spacedeck::ring::Ring::discover(config.defaults.ring_samples) {
        Some(ring) => {
            blocking_reads()
                .run(move || {
                    ring.read_summary_result().map_err(|error| {
                        format!(
                            "could not read telemetry summary in {}: {error}",
                            ring.dir().display()
                        )
                    })
                })
                .await??
        }
        None => None,
    }
    .filter(|s| spacedeck::ring::now_unix_ms().saturating_sub(s.at) <= FRESH_MS);
    output::last(cli.json, summary.as_ref());
    Ok(ExitCode::Success)
}

/// `gpus --idle`: the cards the ring saw idle through the window.
async fn gpus_idle(
    cli: &Cli,
    args: &StatusArgs,
    hosts: &[spacedeck::Host],
    config: &spacedeck::Config,
    window: &str,
) -> Result<ExitCode, CliError> {
    // Written in hours or days (`24h`), so a bare number is a missing unit,
    // not twenty-four seconds.
    refuse_bare_number("--idle", window, "h").map_err(invalid_arguments)?;
    let window = parse_duration(window).map_err(invalid_arguments)?;
    let Some(ring) = spacedeck::ring::Ring::discover(config.defaults.ring_samples) else {
        return Err(
            "the telemetry ring is off (`defaults.ring_samples = 0`) or there is no state \
             directory, so there is nothing to judge idleness from"
                .to_owned()
                .into(),
        );
    };
    let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
    let threshold = args.idle_threshold;
    let (ring, report) = blocking_reads()
        .run(move || {
            let report = spacedeck::ring::idle_over_result(
                &ring,
                &names,
                u64::try_from(window.as_millis()).unwrap_or(u64::MAX),
                threshold,
                spacedeck::ring::now_unix_ms(),
            )
            .map_err(|error| {
                format!(
                    "could not read telemetry in {}: {error}",
                    ring.dir().display()
                )
            })?;
            Ok::<_, String>((ring, report))
        })
        .await??;
    // Idleness is a claim about what the ring saw. A host whose file has lost
    // lines saw less than it says, and the reader is told which file.
    note_skipped_lines(report.skipped, ring.dir());
    output::idle_counted(
        cli.json,
        &report.hosts,
        window,
        args.idle_threshold,
        report.skipped,
    );
    Ok(ExitCode::Success)
}

/// Says on stderr that a state file has lines nothing could parse.
///
/// Not an error: the verb's answer is still the best one available from what
/// is readable, and a `--json` consumer's envelope must not change shape
/// because a file was damaged. But it is never silent — the whole purpose of
/// these files is to be the trail, and a trail that shortens without saying so
/// is worse than one that is missing.
fn note_skipped_lines(skipped: usize, path: &std::path::Path) {
    if skipped > 0 {
        eprintln!(
            "note: {skipped} unreadable line(s) in {} were skipped; \
             the totals below are short by that much",
            path.display()
        );
    }
}

/// `spacedeck ledger`.
async fn cmd_ledger(cli: &Cli, args: &LedgerArgs) -> Result<ExitCode, CliError> {
    let ledger = spacedeck::ledger::Ledger::discover().ok_or_else(|| {
        "no state directory: neither an absolute $XDG_STATE_HOME nor an absolute $HOME is set"
            .to_owned()
    })?;
    let now = spacedeck::ring::now_unix_ms();
    let days = args.days;
    let (ledger, read) = blocking_reads()
        .run(move || {
            let read = ledger
                .read_counted(now, days)
                .map_err(|e| trail_read_error(ledger.path(), &e))?;
            Ok::<_, String>((ledger, read))
        })
        .await??;
    // A dropped line makes every total below quietly smaller, so it is said
    // out loud rather than absorbed. On stderr, so the `--json` envelope keeps
    // its shape and a pipeline is unaffected.
    note_skipped_lines(read.skipped, ledger.path());
    let entries = read.entries;
    let by = match args.by {
        LedgerBy::Manifest => spacedeck::ledger::By::Manifest,
        LedgerBy::Actor => spacedeck::ledger::By::Actor,
        LedgerBy::Host => spacedeck::ledger::By::Host,
    };
    output::ledger_counted(
        cli.json,
        &entries,
        by,
        args.days,
        args.jobs,
        ledger.path(),
        read.skipped,
    );
    Ok(ExitCode::Success)
}

/// Narrows a telemetry sweep to the hosts a job could actually be placed on.
///
/// The MCP spec calls `status --free` and `gpus --free` the CLI twins of the MCP
/// `free_slots` tool, and they were not twins: `free_slots` reads slot leases
/// from the targets, while `--free` asked only `HostSample::looks_free`, whose
/// own documentation says it "cannot see a slot lease". So a host whose every
/// slot was leased but whose cards happened to be idle at that instant was
/// reported as free by one and as full by the other — and the one that says
/// full is the one placement believes.
///
/// Both conditions now, because they answer different questions and a candidate
/// needs both to be true: a lease is what placement consults, and the telemetry
/// check is what notices a colleague's work that holds no lease at all.
///
/// A host that could not be asked is not a candidate. Reporting one as free on
/// the strength of not knowing is the shape of wrong answer that gets a job
/// placed onto a busy card.
async fn retain_placement_candidates(
    transport: &dyn spacedeck::transport::Transport,
    hosts: &[spacedeck::Host],
    taken: &mut Vec<spacedeck::telemetry::HostSample>,
    max_concurrent: usize,
) {
    use std::collections::BTreeMap;

    let client = spacedeck::jobs::JobClient::new(transport);
    // Fanned out in the core: serially, this made `--free` cost a round trip
    // per host on top of the sweep it filters, which is the one place a filter
    // should not be the slowest part of the command.
    let occupancies = spacedeck::ops::capacity(&client, hosts, max_concurrent.max(1)).await;
    let free: BTreeMap<String, u32> = occupancies
        .iter()
        .map(|host| (host.host.clone(), host.free()))
        .collect();
    // The occupancy read is the capacity read that decides placement. It
    // refreshes recovery even when the telemetry sample came from the ordinary
    // TTL cache, so carry its policy into the sample before the shared
    // candidate check or any face serialises it.
    for sample in taken.iter_mut() {
        if let Some(capacity) = occupancies.iter().find(|host| host.host == sample.host) {
            // `HostSample::slots` deliberately remains configured; the policy
            // carries the effective value and its diagnostic. Clear an older
            // sample policy when this compatibility response has no policy or
            // when the fresh occupancy read was unreachable.
            sample.capacity_policy = capacity
                .occupancy
                .as_ref()
                .ok()
                .and_then(|occupancy| occupancy.capacity_policy.clone().map(Box::new));
        }
    }
    taken.retain(|sample| {
        spacedeck::telemetry::HostSample::looks_free(sample)
            && free.get(&sample.host).copied().unwrap_or(0) > 0
    });
}

/// Samples on a timer, emitting NDJSON until interrupted.
///
/// `--watch` is a streaming verb, so it emits the NDJSON shape whether
/// or not `--json` was passed: there is no envelope that could describe a
/// stream without buffering it to completion, which is the one thing a watch
/// must not do.
///
/// Interruption is the only way a watch ends, and the CLI spec's exit table calls that
/// `cancelled`, so that is what it returns. The last tick's own counts go in
/// the closing `summary`, which is where a reader can see whether the fleet was
/// healthy when they stopped looking.
async fn watch_status(
    sampler: &Sampler,
    transport: &dyn spacedeck::transport::Transport,
    hosts: &[spacedeck::Host],
    config: &spacedeck::Config,
    args: &StatusArgs,
    gpus_only: bool,
) -> Result<ExitCode, CliError> {
    let interval = parse_duration(&args.interval).map_err(invalid_arguments)?;
    // The loop has exactly one exit, and it is Ctrl-C. Nothing else ends a
    // watch, which is why there is no "how did the last tick score" to return:
    // the answer is always "you stopped it", and the tick's own numbers go in
    // the closing summary where a reader can see them.
    //
    // Zeroed rather than uninitialised because the interrupt may arrive during
    // the very first sweep, and a watch stopped then still closes with a
    // summary rather than dying by signal.
    let mut counts = spacedeck::contract::Summary::default();

    // One handler for the whole watch, not one per branch. `tokio::signal::ctrl_c`
    // registers a fresh stream each time it is called, and a signal delivered
    // while no stream is being polled is dropped — so two calls per iteration
    // left a gap between the sweep and the sleep in which Ctrl-C did nothing
    // at all. Measured: a watch interrupted in that window ran on until it was
    // killed.
    let interrupted = tokio::signal::ctrl_c();
    tokio::pin!(interrupted);

    loop {
        let tick_began = tokio::time::Instant::now();
        // `--free` is the one filter that cannot answer per-host: it reads
        // slot leases across the fleet after the sweep, so its rows have to
        // wait for all of them. Everything else emits the moment a host
        // answers, which on a fleet with a machine down is half a second
        // sooner than the tick ends.
        let streaming = !args.free;
        // Ctrl-C is listened for *during* the sweep as well as between ticks.
        // It used to be handled only in the sleep, so an interrupt while the
        // fleet was being polled — which is most of a tick on a fleet with a
        // machine down, because a sweep takes as long as `connect_timeout` —
        // took the signal's default disposition: the process died without the
        // closing summary and without exit 4, and a script could not tell that
        // from a crash.
        let tick = async {
            let mut taken = sampler
                .sample_each(transport, hosts, config.defaults.max_concurrent, |sample| {
                    if streaming && !(gpus_only && sample.reachable && sample.gpus.is_empty()) {
                        output::stream_event(&spacedeck::contract::StreamEvent::sample(
                            sample.clone(),
                        ));
                    }
                })
                .await;
            let swept = output::Sweep::of(&taken);
            if gpus_only {
                taken.retain(|s| !s.reachable || !s.gpus.is_empty());
            }
            if args.free {
                retain_placement_candidates(
                    transport,
                    hosts,
                    &mut taken,
                    config.defaults.max_concurrent,
                )
                .await;
                for sample in &taken {
                    output::stream_event(&spacedeck::contract::StreamEvent::sample(sample.clone()));
                }
            }
            swept
        };
        let swept = tokio::select! {
            swept = tick => swept,
            _ = &mut interrupted => break,
        };

        // The closing summary reports the last tick, not the host count. It
        // used to say `total: hosts.len(), ok: hosts.len()` — every host
        // succeeded, whatever the tick had actually found — so a watch over a
        // fleet with three machines down closed by claiming all five were fine,
        // and contradicted the exit code computed from the same numbers one
        // line above.
        //
        // The tick means the sweep and not the rows that survived `--free` or
        // the GPU-less filter, for the same reason the one-shot exit code does:
        // a filter that kept nothing has not made the fleet healthy.
        counts = spacedeck::contract::Summary {
            total: swept.total,
            ok: swept.total - swept.unreachable,
            unreachable: swept.unreachable,
            ..spacedeck::contract::Summary::default()
        };

        // A watch starts its next sweep after the current one completes, so slower hosts can stretch the sample interval.
        //
        // A sweep slower than the interval means the fleet cannot be polled
        // that fast; the next one starts immediately rather than trying to
        // catch up, because sampling is not work that can be batched and a
        // backlog of them would only ever report staler numbers.
        let remaining = interval.saturating_sub(tick_began.elapsed());
        tokio::select! {
            () = tokio::time::sleep(remaining) => {}
            _ = &mut interrupted => break,
        }
    }

    output::stream_event(&spacedeck::contract::StreamEvent::summary(counts));
    // The CLI spec's exit table says 4 is "cancelled by user/signal". A watch used to
    // return whatever its last tick scored, so a script could not tell "the
    // fleet is healthy" from "I stopped looking" — and the two are the same
    // number whenever the fleet happens to be fine.
    Ok(ExitCode::Cancelled)
}

async fn cmd_ping(cli: &Cli, args: &PingArgs) -> Result<ExitCode, CliError> {
    let (config, inventory) = load(cli)?;
    let hosts = resolved_hosts(cli, args.on(), &inventory, &config, Usage::ReadOnly)?;

    let transport = transport(&config, args.accept_new);
    let deadline = match &args.wait {
        Some(raw) => Some(
            std::time::Instant::now()
                .checked_add(parse_duration(raw).map_err(invalid_arguments)?)
                .ok_or_else(|| {
                    format!("wait duration {raw:?} exceeds the supported deadline range")
                })?,
        ),
        None => None,
    };
    // One handler for the whole wait, pinned before the first probe, as
    // `watch_status` does. `tokio::signal::ctrl_c` registers a fresh stream
    // each time it is called, and a signal delivered while no stream is being
    // polled is dropped — so a handler created per round inside the sleep
    // left every probe uncovered: Ctrl-C during the first round's probe took
    // the signal's default disposition (dead by signal, no envelope), and in
    // later rounds the earlier-installed handler swallowed it and the wait
    // ran on. Only `--wait` listens: a one-shot `ping` keeps the default
    // disposition like every other one-shot verb.
    let interrupted = async {
        // A handler that could not be installed leaves the default
        // disposition in place rather than cancelling the wait at once.
        if deadline.is_some() && tokio::signal::ctrl_c().await.is_ok() {
            return;
        }
        std::future::pending::<()>().await;
    };
    tokio::pin!(interrupted);
    // What the last completed round saw, for an interrupt during a probe:
    // empty when the first round never finished.
    let mut last: Vec<HostResult> = Vec::new();
    let results = loop {
        // One probe for every face. The CLI renders the core's rows
        // into its own envelope and nothing else.
        let round = async {
            spacedeck::ops::ping_all(
                &transport,
                &hosts,
                config.defaults.max_concurrent.max(1),
                config.defaults.connect_timeout,
            )
            .await
            .into_iter()
            .map(ping_row)
            .collect::<Vec<HostResult>>()
        };
        let results = tokio::select! {
            results = round => results,
            () = &mut interrupted => {
                // Stopped looking: report what the last round saw, and say so
                // in the exit code rather than pretending the round was final.
                output::ping(cli.json, &last);
                return Ok(ExitCode::Cancelled);
            }
        };
        let all_up = results
            .iter()
            .all(|r| r.status == spacedeck::contract::HostStatus::Ok);
        let Some(until) = deadline.filter(|_| !all_up) else {
            break results;
        };
        // The pause never reaches past the deadline, so the wait overshoots
        // by at most the last probe, never by a whole round.
        let now = std::time::Instant::now();
        if now >= until {
            break results;
        }
        let pause = until.saturating_duration_since(now).min(PING_WAIT_ROUND);
        if !cli.json {
            let down: Vec<&str> = results
                .iter()
                .filter(|r| r.status != spacedeck::contract::HostStatus::Ok)
                .map(|r| r.host.as_str())
                .collect();
            eprintln!("waiting for {}", down.join(", "));
        }
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            () = &mut interrupted => {
                output::ping(cli.json, &results);
                return Ok(ExitCode::Cancelled);
            }
        }
        if std::time::Instant::now() >= until {
            break results;
        }
        last = results;
    };

    // ping's whole purpose is to answer "can I reach these", so the exit code
    // has to carry that answer. Returning Success unconditionally made `ping`
    // useless to a script or an agent: a fleet that was entirely down still
    // reported success.
    let code = Summary::of(&results).exit_code();
    output::ping(cli.json, &results);
    Ok(code)
}

/// How long `ping --wait` pauses between rounds, at most.
const PING_WAIT_ROUND: Duration = Duration::from_secs(5);

/// One core ping row as the CLI's `results[]` row.
///
/// A host that answered is `ok` with the exit its probe returned. One that did
/// not is sorted the way `exec::transport_error_result` sorts a `run` row: on
/// whether the command ran, never on `retryable`. A probe that ran and
/// returned a failure is `failed`; every transport failure — never reached,
/// authentication refused, no channel, no answer within the bound — is
/// `unreachable`, whatever the transport says about a retry. Sorting on
/// `retryable` made the same host `unreachable` (exit 3) to `run` and `failed`
/// (exit 1) to `ping` when its authentication was refused. The row carries
/// the transport's verdict as `retryable` and its sentence as `error`.
fn ping_row(report: spacedeck::ops::PingReport) -> HostResult {
    let duration_ms = u64::try_from(report.elapsed_ms).unwrap_or(u64::MAX);
    if report.ok {
        return HostResult::ok(report.host, 0, String::new(), duration_ms);
    }
    let mut row =
        HostResult::unreachable(report.host, report.error.unwrap_or_default(), duration_ms);
    if report.ran {
        row.status = spacedeck::contract::HostStatus::Failed;
    }
    row.retryable = report.retryable;
    row
}

/// `tail` is `logs --follow` with the flag implied, which is the distinction
/// the CLI tree draws between them.
async fn cmd_tail(cli: &Cli, args: &job_cmds::LogArgs) -> Result<ExitCode, CliError> {
    let (config, _) = load(cli)?;
    let hosts = hosts_matching(cli, &args.on)?;
    let followed = job_cmds::LogArgs {
        id: args.id.clone(),
        on: args.on.clone(),
        stderr: args.stderr,
        offset: args.offset,
        follow: true,
    };
    job_cmds::logs(
        cli,
        &followed,
        &hosts,
        spacedeck::ops::ReadBounds::of(&config),
    )
    .await
}

/// `spacedeck wake`.
async fn cmd_wake(cli: &Cli, args: &WakeArgs) -> Result<ExitCode, CliError> {
    // clap requires one of the two, and refuses both.
    let set = args
        .on
        .as_deref()
        .or(args.set.as_deref())
        .ok_or_else(|| "wake needs a host set, as `--on <SET>` or the first word".to_owned())?;
    let (config, _) = load(cli)?;
    let hosts = hosts_matching(cli, set)?;
    // Every target and relay is checked before anything is sent: half a fleet
    // woken is a surprise, not a result, so refusal names the hosts it could
    // not use. A local target is refused even with `--via`; a local relay may
    // deliver a packet for a different target.
    let peers = match &args.via {
        Some(via) => Some(exec_hosts_matching(cli, via)?),
        None => None,
    };
    // Core packet construction rejects local inventory targets before MAC
    // validation, regardless of whether a relay was named. Local hosts remain
    // valid in the relay set because they are not included in `hosts`.
    let packets = spacedeck::wake::packets_for(&hosts)?;

    // The relays are asked what they can run before anything is sent, the
    // local broadcast included. Target validation and packet construction
    // are complete, so a relay that cannot be used is a post-contact failure,
    // never exit 2; `WakeError` classifies those variants.
    let transport = peers.as_ref().map(|_| transport(&config, false));
    let options = RunOptions::for_contact(&config.defaults);
    let relays = match (&transport, &peers) {
        (Some(transport), Some(peers)) => {
            Some(spacedeck::wake::check_relays(transport, peers, &options).await?)
        }
        _ => None,
    };

    // Keep the ordinary local broadcast in the report even when a relay is
    // also named. It is harmless when this machine is off the target LAN, and
    // preserves the direct attempt alongside the explicit relay route.
    let local = spacedeck::wake::send_locally(&packets);

    // Packets have left this machine whatever the relays do, so the trail
    // records the wake before the relays are asked, and an interrupt or a
    // relay failure cannot leave the sent packets unrecorded.
    record(
        &AuditEntry::new(Face::Cli, "wake")
            .on(set)
            .hosts(hosts.iter().map(|h| h.name.clone()))
            .argv(
                args.via
                    .iter()
                    .flat_map(|v| ["--via".to_owned(), v.clone()]),
            ),
    );

    // And through the relays, when named.
    let relayed = match (&transport, &relays) {
        (Some(transport), Some(relays)) => relays.send(transport, &packets, &options).await?,
        _ => Vec::new(),
    };

    // The relays are a fan-out and score like one: 3 when none could relay,
    // 1 when some could not, 0 otherwise. Without `--via` the local broadcast
    // is the only route, so it is scored instead: a packet that never left
    // this machine is not a success.
    let code = if relayed.is_empty() {
        spacedeck::wake::local_summary(&local).exit_code()
    } else {
        Summary::of(&relayed).exit_code()
    };
    output::wake(cli.json, set, &local, &relayed, code == ExitCode::Success);
    Ok(code)
}

/// `spacedeck plans`.
///
/// Local plan scans use the same bounded blocking gate as other state reads.
async fn cmd_plans(cli: &Cli, sub: &PlansCommand) -> Result<ExitCode, CliError> {
    use spacedeck::plan::{PlanStore, now_secs};

    let store = PlanStore::discover().ok_or_else(|| {
        "no state directory: neither an absolute $XDG_STATE_HOME nor an absolute $HOME is set"
            .to_owned()
    })?;

    match sub {
        PlansCommand::List => {
            // `pending` drops expired tokens as it reads, so listing is also
            // the garbage collection — there is no daemon to run a timer in.
            let (store, plans) = blocking_reads()
                .run(move || {
                    let plans = store.pending(now_secs())?;
                    Ok::<_, spacedeck::plan::PlanError>((store, plans))
                })
                .await??;
            output::plans(cli.json, &plans, store.path());
            Ok(ExitCode::Success)
        }
        PlansCommand::Revoke { token } => {
            let revoked_token = token.clone();
            blocking_reads()
                .run(move || store.revoke(&revoked_token))
                .await??;
            // Revoking is a mutating action — it changes what an agent holding
            // that token is able to do — and the architecture says every one of those leaves
            // a record. It touches no host, so there is no host set to name.
            record(&AuditEntry::new(Face::Cli, "plans revoke").argv(["revoke"]));
            if cli.json {
                output::envelope(&serde_json::json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "ok": true,
                    "command": "plans revoke",
                    "token": token,
                    "revoked": true,
                }));
            } else {
                println!("revoked {token}");
            }
            Ok(ExitCode::Success)
        }
    }
}

async fn cmd_config(cli: &Cli, sub: &ConfigCommand) -> Result<ExitCode, CliError> {
    match sub {
        ConfigCommand::TokenMigrationPlan(args) => migration_cmds::run(cli, args).await,
        ConfigCommand::Check { no_probe } => {
            let (config, inventory) = load(cli)?;
            let probed = if *no_probe {
                Vec::new()
            } else {
                let hosts: Vec<spacedeck::Host> = inventory
                    .hosts()
                    .iter()
                    .filter(|h| !h.is_no_exec())
                    .cloned()
                    .collect();
                let transport = transport(&config, false);
                capability::probe_all(&transport, &hosts, config.defaults.max_concurrent).await
            };
            // The worst finding is the exit code, as `doctor` does: a check
            // that exits 0 over an unreachable fleet is a listing, not a check.
            let verdict = output::check(cli.json, &config, &inventory, &probed, *no_probe);
            Ok(verdict.exit_code())
        }
        ConfigCommand::Sets => {
            let (_, inventory) = load(cli)?;
            output::host_sets(cli.json, &inventory);
            Ok(ExitCode::Success)
        }
        ConfigCommand::Profiles => config_profiles(cli),
        ConfigCommand::Hosts { on, set } => {
            let (config, inventory) = load(cli)?;
            let on = set.as_deref().unwrap_or(on);
            let hosts = resolved_hosts(cli, on, &inventory, &config, Usage::ReadOnly)?;
            output::hosts(cli.json, &hosts);
            Ok(ExitCode::Success)
        }
        ConfigCommand::Print => config_print(cli),
        ConfigCommand::Init { ssh_config, write } => {
            let path = ssh_config
                .clone()
                .unwrap_or_else(config_file::default_ssh_config);
            // Read once for the friendly missing-file message, then loaded as
            // the transport loads it, so `Include` is followed.
            read_ssh_config(cli, &path)?;
            let loaded = config_file::load_ssh_config(&path).unwrap_or_default();
            let proposal = spacedeck::propose::propose_from_config(&loaded);

            let written = if *write {
                Some(write_proposal(cli, &proposal.rendered)?)
            } else {
                None
            };

            if cli.json {
                // `--json` returns the envelope every other command returns.
                // This one used to print raw TOML under the flag, so an agent
                // following the first paragraph of `docs/automation.md` — "every
                // command takes `--json`, and there are exactly two shapes" —
                // got a parse error from the one command it would run first.
                println!(
                    "{}",
                    serde_json::json!({
                        "schema": spacedeck::contract::SCHEMA,
                        "ok": true,
                        "command": "config init",
                        "source": path.display().to_string(),
                        "written_to": written.as_ref().map(|p: &std::path::PathBuf| p.display().to_string()),
                        "proposal": proposal.rendered,
                        "summary": {
                            "accepted": proposal.accepted,
                            "skipped": proposal.skipped,
                        },
                    })
                );
                return Ok(ExitCode::Success);
            }

            match &written {
                // The path is the completed write's answer; the import counts
                // below are advisory narration.
                Some(path) => println!("spacedeck: wrote {}", path.display()),
                None => print!("{}", proposal.rendered),
            }
            eprintln!(
                "spacedeck: proposed {} host(s); {} entry/entries were left commented out \
                 because an uncurated import would put them inside @all",
                proposal.accepted, proposal.skipped
            );
            Ok(ExitCode::Success)
        }
    }
}

/// `spacedeck config profiles`.
fn config_profiles(cli: &Cli) -> Result<ExitCode, CliError> {
    let (config, _) = load(cli)?;
    if cli.json {
        // The envelope every other `config` listing answers with. Bare
        // names under `--json` were not JSON, and no profiles at all
        // was zero bytes — which a parser reads as an error.
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "config profiles",
                "profiles": config.sync.keys().collect::<Vec<_>>(),
            })
        );
        return Ok(ExitCode::Success);
    }
    for name in config.sync.keys() {
        println!("{name}");
    }
    Ok(ExitCode::Success)
}

/// `spacedeck config print`.
fn config_print(cli: &Cli) -> Result<ExitCode, CliError> {
    let (config, _) = load(cli)?;
    let text = toml::to_string_pretty(&config)
        .map_err(|e| format!("could not render the configuration: {e}"))?;
    if cli.json {
        // Wrapped in the envelope the schema and `docs/reference/cli.md`
        // always described (`schema`, `ok`, `command`), with the
        // configuration under `config`. It used to be the bare object,
        // the one `config` verb an agent could not read by the rule
        // that every `--json` answer carries those three keys.
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "config print",
            "config": serde_json::to_value(&config)
                .map_err(|e| format!("could not render the configuration: {e}"))?,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&body)
                .map_err(|e| format!("could not render the configuration: {e}"))?
        );
    } else {
        print!("{text}");
    }
    Ok(ExitCode::Success)
}

/// Writes a proposed inventory, refusing to overwrite one that exists.
///
/// A curated inventory is the product of reading every entry and deciding what
/// each host is; replacing it with a fresh import is destroying exactly that
/// work. So this creates and never truncates, and says what to do instead.
///
/// # Errors
///
/// When the path is taken, or the write fails.
fn write_proposal(cli: &Cli, rendered: &str) -> Result<std::path::PathBuf, CliError> {
    let path = config_file::path(cli.config.as_deref())?;
    let _lock = spacedeck::statedir::StateLock::acquire(&path)
        .map_err(|error| format!("could not lock {}: {error}", path.display()))?;
    spacedeck::statedir::publish_private_noclobber(&path, rendered.as_bytes()).map_err(
        |error| {
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                CliError::usage(format!(
                    "{} already exists; `config init` will not overwrite a curated inventory. \
                     Print it instead and merge what you want: `spacedeck config init`",
                    path.display()
                ))
                .with_code(spacedeck::contract::ErrorCode::InvalidArguments)
            } else {
                CliError::usage(format!("could not write {}: {error}", path.display()))
            }
        },
    )?;
    Ok(path)
}

/// The four session verbs, which share one property worth grouping them
/// for: they are read-only, so they use the plain resolver.
///
/// A host tagged `no-exec` is somewhere not to *run* things, not somewhere to
/// pretend nobody is working.
async fn run_session_command(cli: &Cli) -> Result<ExitCode, CliError> {
    let Some(command) = &cli.command else {
        return Err("no command".to_owned().into());
    };
    match command {
        Command::Sessions(args) => {
            let hosts = hosts_matching(cli, args.on())?;
            session_cmds::list(cli, args, &hosts).await
        }
        Command::Peek(args) => {
            let hosts = hosts_matching(cli, "@all")?;
            session_cmds::peek(cli, args, &hosts).await
        }
        Command::WatchSession(args) => {
            let hosts = hosts_matching(cli, "@all")?;
            session_cmds::watch_session(cli, args, &hosts).await
        }
        Command::Shell(args) => {
            // The host by name, not `@all` searched for it: `@all` excludes
            // `no-exec` hosts by construction, and that tag marks a host as
            // somewhere not to *fan a command out to*, which is a statement
            // about automation. A person deliberately opening a login on a
            // shared node is the case the tag is not about, and refusing it
            // would be the tag meaning something it does not say. Naming the
            // host resolves it whatever its tags, through the ordinary
            // (non-exec) resolver.
            let hosts = hosts_matching(cli, &args.host)?;
            session_cmds::shell(cli, args, &hosts)
        }
        Command::Attach(args) => {
            let hosts = hosts_matching(cli, "@all")?;
            session_cmds::attach(cli, args, &hosts).await
        }
        // Total rather than `unreachable!`: the dispatch above is the only
        // caller today, and a panic reached by editing one match arm is a
        // worse way to find that out than a message.
        other => Err(CliError::classified(
            format!("internal: {other:?} is not a session verb; this is a dispatch bug"),
            spacedeck::contract::ErrorCode::Internal,
        )),
    }
}

/// Records one mutating action on the CLI face.
///
/// The architecture says "every mutating action appends to
/// `~/.local/state/spacedeck/audit.jsonl`", and only `run` and `submit` did —
/// so a `cancel` that killed a six-hour job left no trace, while the *same*
/// cancel issued over MCP left one. An audit trail with holes in it is worse
/// than none, because its silence reads as "nothing happened".
///
/// A `--plan` is recorded too, marked as such: knowing that somebody looked is
/// part of the trail, and `AuditEntry::plan_only` exists to say it without
/// implying anything ran.
fn record_action(action: &str, on: &str, hosts: &[spacedeck::Host], argv: Vec<String>, plan: bool) {
    let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
    record_names(action, on, &names, argv, plan);
}

/// The same, for a caller that already resolved names rather than hosts.
/// `spacedeck copy`: a one-off push.
async fn cmd_copy(cli: &Cli, args: &job_cmds::CopyArgs) -> Result<ExitCode, CliError> {
    let (config, _) = load(cli)?;
    let resolve = read_resolver(cli);
    let (code, placement) = job_cmds::copy(cli, args, &config, &resolve).await?;
    // The paths, because that is the whole of what a one-off was: a record
    // naming only the host set would leave the trail unable to say what moved
    //
    record_names(
        "copy",
        &placement.on,
        &placement.hosts,
        args.target()
            .map(|(_, paths)| paths.to_vec())
            .unwrap_or_default(),
        args.plan,
    );
    Ok(code)
}

/// `spacedeck fetch`: a one-off pull.
async fn cmd_fetch(cli: &Cli, args: &job_cmds::FetchArgs) -> Result<ExitCode, CliError> {
    let (config, _) = load(cli)?;
    let resolve = read_resolver(cli);
    let (code, placement) = job_cmds::fetch(cli, args, &config, &resolve).await?;
    record_names(
        "fetch",
        &placement.on,
        &placement.hosts,
        args.target()
            .map(|(_, remote, into)| vec![remote.to_owned(), into.to_owned()])
            .unwrap_or_default(),
        args.plan,
    );
    Ok(code)
}

fn record_names(action: &str, on: &str, hosts: &[String], argv: Vec<String>, plan: bool) {
    let mut entry = AuditEntry::new(Face::Cli, action)
        .on(on)
        .hosts(hosts.to_vec())
        .argv(argv);
    if plan {
        entry = entry.plan_only();
    }
    record(&entry);
}

/// The cancel selector, as one argv element for the audit trail.
fn cancel_selector(args: &job_cmds::CancelArgs) -> String {
    if let Some(id) = &args.id {
        return id.clone();
    }
    if let Some(manifest) = &args.manifest {
        return format!("--manifest {manifest}");
    }
    if let Some(gang) = &args.gang {
        return format!("--gang {gang}");
    }
    "--all-mine".to_owned()
}

/// Appends one audit record, reporting a failure without aborting.
///
/// The action has already happened by the time this runs. Swallowing an audit
/// failure silently is what makes an audit trail untrustworthy, so it is said
/// out loud — but it is not a reason to fail a command that succeeded.
/// `spacedeck history` — the audit log, read back as recall.
///
/// Deliberately *not* a second state file. Everything a shell-style history
/// would keep is already in `~/.local/state/spacedeck/audit.jsonl`, one line
/// per mutating action, and a parallel store would drift from it within a week.
/// The cockpit's `Up` recall and the MCP `history` tool read the same records.
///
/// # Errors
///
/// An audit log that exists and cannot be read. A log that does not exist is an
/// empty history, not a failure: a fleet nobody has mutated yet has none.
/// `history`, or `history --replay`.
async fn cmd_history_or_replay(cli: &Cli, args: &HistoryArgs) -> Result<ExitCode, CliError> {
    if args.prune {
        return cmd_prune(cli, args).await;
    }
    match &args.replay {
        Some(id) => cmd_replay(cli, args, id).await,
        None => cmd_history(cli, args).await,
    }
}

/// `spacedeck history --prune`: the three state files that grow without end.
///
/// The trail, the ledger and the usage counter, in one pass. They are bounded
/// together because they are bounded for the same reason — every one of them
/// gains a line per action and none of them ever lost one — and because an
/// operator who has decided to forget the last quarter has decided it about
/// the machine rather than about one file.
async fn cmd_prune(cli: &Cli, args: &HistoryArgs) -> Result<ExitCode, CliError> {
    let window = parse_prune_window(&args.older_than).map_err(invalid_arguments)?;
    let now_ms = spacedeck::ring::now_unix_ms();
    let older_than_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
    let dry_run = !args.yes;

    let files = blocking_reads()
        .run(move || {
            let mut files = Vec::new();
            if let Some(log) = AuditLog::discover() {
                let report = log
                    .prune(older_than_ms, now_ms, dry_run)
                    .map_err(|e| format!("could not prune {}: {e}", log.path().display()))?;
                files.push(("audit", log.path().to_path_buf(), report));
            }
            if let Some(ledger) = spacedeck::ledger::Ledger::discover() {
                let report = ledger
                    .prune(older_than_ms, now_ms, dry_run)
                    .map_err(|e| format!("could not prune {}: {e}", ledger.path().display()))?;
                files.push(("ledger", ledger.path().to_path_buf(), report));
            }
            if let Some(counter) = spacedeck::usage::UsageCounter::discover() {
                // Dated to the day, so the window is a date rather than an instant.
                let since =
                    spacedeck::audit::rfc3339_utc(now_ms.saturating_sub(older_than_ms) / 1000)
                        [..10]
                        .to_owned();
                let report = counter
                    .prune(&since, dry_run)
                    .map_err(|e| format!("could not prune {}: {e}", counter.path().display()))?;
                files.push(("usage", counter.path().to_path_buf(), report));
            }

            Ok::<_, String>(files)
        })
        .await??;
    let removed: usize = files.iter().map(|(_, _, r)| r.removed).sum();
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "history",
                "pruned": args.yes,
                "older_than": args.older_than,
                "files": files.iter().map(|(name, path, report)| serde_json::json!({
                    "file": name,
                    "path": path,
                    "removed": report.removed,
                    "kept": report.kept,
                    "unreadable": report.unreadable,
                    "bytes_before": report.bytes_before,
                })).collect::<Vec<_>>(),
                "removed": removed,
            })
        );
        return Ok(ExitCode::Success);
    }
    for (name, path, report) in &files {
        println!(
            "{name:<7} {:>6} to remove, {:>6} kept  {}",
            report.removed,
            report.kept,
            path.display()
        );
        if report.unreadable > 0 {
            eprintln!(
                "spacedeck: {} line(s) in {} could not be read and were kept; a line this \
                 release cannot parse may be one a newer release writes",
                report.unreadable,
                path.display()
            );
        }
    }
    // The window with its unit spelt out, whatever was typed: this sentence
    // is the only thing between a dry run and `--yes`.
    let span = spoken_span(window);
    if args.yes {
        println!("removed {removed} record(s) older than {span}");
    } else {
        println!("nothing was deleted: {removed} record(s) older than {span} would be. Add --yes.");
    }
    Ok(ExitCode::Success)
}

/// Why the trail or the ledger could not be read, and the way back when it
/// has outgrown the read budget: the prune streams, so it is not bound by it.
fn trail_read_error(path: &std::path::Path, error: &std::io::Error) -> String {
    let hint = if spacedeck::statedir::is_read_budget_error(error) {
        "; `spacedeck history --prune --older-than SPAN --yes` removes older records"
    } else {
        ""
    };
    format!("could not read {}: {error}{hint}", path.display())
}

/// A prune window, which may be given in days.
///
/// `parse_duration` knows `ms`, `s`, `m` and `h`, which are the units a
/// timeout is written in. A retention window is written in days, and refusing
/// `90d` here because the timeout parser has never needed it would be the
/// tool's problem showing through.
///
/// A bare number is refused, never read as seconds. The flag's
/// default is `90d`, so `--older-than 90 --yes` reads as ninety days and, once
/// the command line took bare seconds, deleted every record older than a
/// minute and a half.
fn parse_prune_window(raw: &str) -> Result<Duration, String> {
    refuse_bare_number("--older-than", raw, "d")?;
    if let Some(days) = raw.trim().strip_suffix('d') {
        let days: u64 = days
            .parse()
            .map_err(|_| format!("could not read {raw:?} as a number of days"))?;
        // Saturating rather than multiplying: `--older-than 999999999999999d`
        // is a typo, and a typo should be a window nothing is older than
        // rather than an arithmetic overflow panic.
        return Ok(Duration::from_secs(days.saturating_mul(86_400)));
    }
    parse_duration(raw)
}

/// `history --replay <id>`: the record, through the same verb it came from.
async fn cmd_replay(cli: &Cli, args: &HistoryArgs, id: &str) -> Result<ExitCode, CliError> {
    let Some(log) = AuditLog::discover() else {
        return Err("no home directory, so there is no audit log to read"
            .to_owned()
            .into());
    };
    let actor = if args.all_actors {
        String::new()
    } else {
        spacedeck::audit::current_actor()
    };
    let record_id = id.to_owned();
    let entry = &blocking_reads()
        .run(move || spacedeck::audit::find_record(&log, &record_id, &actor))
        .await?
        .map_err(|error| {
            // A record that is not there is `not_found` (exit 2),
            // while an ambiguous prefix or an unreadable log stay usage
            // errors with the `invalid_arguments` code.
            let message = error.to_string();
            match error {
                AuditLookupError::NotFound { .. } => CliError::not_found(message),
                AuditLookupError::Ambiguous { .. } | AuditLookupError::Read { .. } => {
                    CliError::usage(message)
                        .with_code(spacedeck::contract::ErrorCode::InvalidArguments)
                }
            }
        })?;
    match spacedeck::audit::replay_of(entry)? {
        spacedeck::audit::Replay::Run {
            on,
            argv,
            cwd,
            env,
            script,
        } => {
            let run = RunArgs {
                on: Some(args.on.clone().unwrap_or(on)),
                stream: false,
                collect: false,
                no_fold: false,
                diff: false,
                timeout: None,
                retries: 0,
                max_concurrent: None,
                plan: args.plan,
                // A replay is not a confirmation: the token that authorised
                // the original call was spent then and there.
                plan_token: None,
                // A picked record replays on the host it chose, which
                // `replay_of` has already put in `on`.
                pick: false,
                window: None,
                min_disk_avail: None,
                unattended_idle_hours: None,
                prefer: None,
                cwd,
                script,
                env,
                argv,
                replay_of: Some(entry.id.clone()),
                // The record holds argv, not a line: a recorded command that
                // starts with a dash was separated when it was typed.
                line_refusal: None,
                // A replay runs recorded argv; there is no line to advise on.
                separated: true,
            };
            cmd_run(cli, &run).await
        }
        spacedeck::audit::Replay::Submit {
            on,
            manifest,
            digest,
        } => {
            let text = std::fs::read_to_string(&manifest)
                .map_err(|e| format!("could not read {}: {e}", manifest.display()))?;
            if spacedeck::token::digest(&text) != digest {
                return Err(format!(
                    "{} has changed since record {} submitted it; submit it afresh rather than \
                     replaying a record of a different file",
                    manifest.display(),
                    entry.id
                )
                .into());
            }
            let submit = job_cmds::SubmitArgs {
                manifest,
                // A replay repeats what ran, and what ran is the manifest the
                // record names: narrowing it here would replay something else.
                set: Vec::new(),
                drain: false,
                plan: args.plan,
                allow_degraded: false,
                max_parallel: None,
                on: args.on.clone().or(on),
                token: None,
                replay_of: Some(entry.id.clone()),
            };
            Box::pin(cmd_submit(cli, &submit)).await
        }
    }
}

async fn cmd_history(cli: &Cli, args: &HistoryArgs) -> Result<ExitCode, CliError> {
    let Some(log) = AuditLog::discover() else {
        return Err("no home directory, so there is no audit log to read"
            .to_owned()
            .into());
    };
    let actor = spacedeck::audit::current_actor();
    let limit = args.limit;
    let plans = args.plans;
    let all_actors = args.all_actors;
    let action = args.action.clone();
    let host = args.host.clone();
    let (log, read) = blocking_reads()
        .run(move || {
            let read = log
                .read_counted(limit, &|entry| {
                    if !plans && entry.plan_only {
                        return false;
                    }
                    if !all_actors && !actor.is_empty() && entry.actor != actor {
                        return false;
                    }
                    if let Some(action) = &action
                        && &entry.action != action
                    {
                        return false;
                    }
                    if let Some(host) = &host
                        && !entry.hosts.iter().any(|h| h == host)
                    {
                        return false;
                    }
                    true
                })
                .map_err(|e| trail_read_error(log.path(), &e))?;
            Ok::<_, String>((log, read))
        })
        .await??;
    note_skipped_lines(read.skipped, log.path());
    let entries = read.entries;

    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "history",
                "records": entries,
                "skipped": read.skipped,
            })
        );
        return Ok(ExitCode::Success);
    }

    if entries.is_empty() {
        // A sentence rather than silence: an empty table and a filter that
        // matched nothing look identical, and the second is the likely one.
        println!("no matching history in {}", log.path().display());
        return Ok(ExitCode::Success);
    }
    for entry in &entries {
        let plan = if entry.plan_only { " (plan)" } else { "" };
        let replay = entry
            .replay_of
            .as_deref()
            .map_or_else(String::new, |of| format!(" (replay of {of})"));
        println!(
            "{:<18} {}  {:<8} {:<14} {}{plan}{replay}",
            if entry.id.is_empty() { "-" } else { &entry.id },
            entry.at,
            entry.action,
            entry.on.as_deref().unwrap_or("-"),
            spacedeck::render::sh_display(&entry.argv),
        );
    }
    Ok(ExitCode::Success)
}

/// Counts this invocation's verb, when the configuration asks for it.
///
/// The read-path counter. The configuration is parsed a
/// second time for one boolean, which is a small file read per invocation and
/// nothing on the wire; a command that has no configuration to read — or one
/// that is being edited at the moment — must run exactly as it did before, so
/// a failure here is a silent no. Nothing is written unless `[usage]
/// enabled = true`, and a counter that could not count is not something the
/// person typing a command needs to hear about.
fn note_usage(cli: &Cli, verb: &str) {
    let Ok((config, _)) = load(cli) else {
        return;
    };
    if let Some(counter) = spacedeck::usage::UsageCounter::if_enabled(&config.usage) {
        let _ = counter.note(Face::Cli, verb);
    }
}

/// `spacedeck usage` — the read-path counter, read back.
///
/// # Errors
///
/// A counter file that exists and cannot be read. A file that does not exist
/// is an empty answer, and the answer says whether counting is on.
async fn cmd_usage(cli: &Cli, args: &UsageArgs) -> Result<ExitCode, CliError> {
    let Some(counter) = spacedeck::usage::UsageCounter::discover() else {
        return Err("no home directory, so there is no usage file to read"
            .to_owned()
            .into());
    };
    let enabled = load(cli).is_ok_and(|(config, _)| config.usage.enabled);
    let days = args.days;
    let (counter, tally) = blocking_reads()
        .run(move || {
            let tally = counter
                .tally(days)
                .map_err(|e| format!("could not read {}: {e}", counter.path().display()))?;
            Ok::<_, String>((counter, tally))
        })
        .await??;

    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "usage",
                "enabled": enabled,
                "path": counter.path(),
                "days": args.days,
                "since": tally.since,
                "total": tally.total,
                "skipped": tally.skipped,
                "verbs": tally.verbs,
            })
        );
        return Ok(ExitCode::Success);
    }

    if !enabled {
        println!(
            "usage counting is off. To count which verbs are used, add to the configuration:\n    [usage]\n    enabled = true\n"
        );
    }
    if tally.total == 0 {
        println!(
            "no verbs counted since {} in {}",
            tally.since,
            counter.path().display()
        );
        return Ok(ExitCode::Success);
    }
    // Most used first; the map is alphabetical because that is what a JSON
    // reader wants, and a person wants the ranking.
    let mut verbs: Vec<(&String, &spacedeck::usage::VerbCount)> = tally.verbs.iter().collect();
    verbs.sort_by(|a, b| b.1.total.cmp(&a.1.total).then_with(|| a.0.cmp(b.0)));
    println!("{:<18} {:>6}  {:<10}  FACES", "VERB", "USES", "LAST");
    for (verb, count) in verbs {
        let faces: Vec<String> = count
            .by_face
            .iter()
            .map(|(face, n)| format!("{face} {n}"))
            .collect();
        println!(
            "{verb:<18} {:>6}  {:<10}  {}",
            count.total,
            count.last,
            faces.join(", ")
        );
    }
    let skipped = if tally.skipped > 0 {
        format!(", {} unreadable line(s) skipped", tally.skipped)
    } else {
        String::new()
    };
    println!(
        "
{} use(s) since {} in {}{skipped}. `rm` the file to forget them.",
        tally.total,
        tally.since,
        counter.path().display()
    );
    Ok(ExitCode::Success)
}

fn record(entry: &AuditEntry) {
    let Some(log) = AuditLog::discover() else {
        return;
    };
    if let Err(e) = log.append(entry) {
        eprintln!("spacedeck: could not write the audit record: {e}");
    }
}

/// Prints `run`'s results, with the hosts a weekday reservation kept out
/// as an additive `reserved` array in the envelope, and a `--pick`
/// choice as an additive `placement` object — each absent when
/// there is none, so every earlier document is unchanged. Prose has them on
/// stderr already.
fn report(
    cli: &Cli,
    command: &str,
    results: Vec<HostResult>,
    no_fold: bool,
    aside: &output::SetAside,
) {
    if cli.json {
        let envelope = Envelope::new(command, results);
        let text = serde_json::to_value(&envelope).and_then(|mut body| {
            aside.annotate(&mut body);
            serde_json::to_string(&body)
        });
        match text {
            Ok(text) => println!("{text}"),
            Err(e) => eprintln!("spacedeck: could not serialise the result: {e}"),
        }
    } else {
        output::human(&results, no_fold);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{HostKeyPolicy, cancel_selector, parse_duration, parse_prune_window, transport};

    /// The `--json` failure envelope carries `retryable` exactly as the error
    /// recorded it, and omits the key when the failure did not say.
    #[test]
    fn the_json_failure_envelope_carries_retryability_as_recorded() {
        use super::{error::CliError, json_failure};
        use spacedeck::contract::ErrorCode;
        let base = || {
            CliError::total_failure("edge is down")
                .with_code(ErrorCode::Unreachable)
                .with_host("edge")
        };

        for retryable in [true, false] {
            let body = json_failure("status", &base().with_retryable(retryable));
            assert_eq!(body["ok"], false);
            assert_eq!(body["command"], "status");
            assert_eq!(body["error"], "edge is down");
            assert_eq!(body["code"], "unreachable");
            assert_eq!(body["host"], "edge");
            assert_eq!(body["retryable"], retryable);
        }

        let body = json_failure("status", &base());
        assert!(body.get("retryable").is_none(), "{body}");
    }

    /// A secret given two ways is resolved only when both agree, and a
    /// refusal never repeats either value.
    #[test]
    fn a_secret_given_by_environment_and_flag_resolves_only_when_they_agree() {
        use super::resolve_secret;
        use spacedeck::contract::ExitCode;
        let resolve = |env: Option<&str>, flag: Option<&str>| {
            resolve_secret(
                "SPACEDECK_SERVE_TOKEN",
                env.map(str::to_owned),
                "--token",
                flag,
            )
        };

        assert_eq!(resolve(None, None).unwrap(), None);
        assert_eq!(resolve(Some(""), None).unwrap(), None);
        assert_eq!(resolve(Some("env"), None).unwrap().as_deref(), Some("env"));
        assert_eq!(
            resolve(None, Some("flag")).unwrap().as_deref(),
            Some("flag")
        );
        // An empty variable is unset, so it neither wins nor conflicts.
        assert_eq!(
            resolve(Some(""), Some("flag")).unwrap().as_deref(),
            Some("flag")
        );
        assert_eq!(
            resolve(Some("same"), Some("same")).unwrap().as_deref(),
            Some("same")
        );

        let error = resolve(Some("ENV-SECRET"), Some("FLAG-SECRET")).unwrap_err();
        assert_eq!(error.exit, ExitCode::Usage, "{error:?}");
        assert!(error.message.contains("SPACEDECK_SERVE_TOKEN"), "{error:?}");
        assert!(error.message.contains("--token"), "{error:?}");
        assert!(error.message.contains("differ"), "{error:?}");
        assert!(!error.message.contains("ENV-SECRET"), "{error:?}");
        assert!(!error.message.contains("FLAG-SECRET"), "{error:?}");
    }

    /// A `ping` row is sorted on whether the probe ran, as a `run` row
    /// is, and `retryable` stays data on the row.
    #[test]
    fn a_ping_row_is_sorted_on_whether_the_probe_ran_not_on_retryable() {
        use spacedeck::contract::HostStatus;
        use spacedeck::ops::{FleetErrorKind, PingReport};
        let failed = |ran: bool, retryable: bool| PingReport {
            host: "h".to_owned(),
            ok: false,
            ran,
            elapsed_ms: 7,
            kind: Some(FleetErrorKind::Transport),
            retryable: Some(retryable),
            error: Some("why".to_owned()),
        };

        // Authentication refused: not retryable, never ran — `unreachable`,
        // as `run` says of the same host (exit 3, not exit 1).
        let row = super::ping_row(failed(false, false));
        assert_eq!(row.status, HostStatus::Unreachable, "{row:?}");
        assert_eq!(row.retryable, Some(false), "{row:?}");
        assert_eq!(row.error.as_deref(), Some("why"), "{row:?}");
        assert_eq!(row.duration_ms, 7, "{row:?}");

        // Never reached, or no answer within the bound: retryable, never ran.
        let row = super::ping_row(failed(false, true));
        assert_eq!(row.status, HostStatus::Unreachable, "{row:?}");
        assert_eq!(row.retryable, Some(true), "{row:?}");

        // The probe ran and returned a failure: `failed`, whatever the
        // transport would say about a retry.
        for retryable in [false, true] {
            let row = super::ping_row(failed(true, retryable));
            assert_eq!(row.status, HostStatus::Failed, "{row:?}");
            assert_eq!(row.retryable, Some(retryable), "{row:?}");
        }

        let row = super::ping_row(PingReport {
            host: "h".to_owned(),
            ok: true,
            ran: true,
            elapsed_ms: u128::MAX,
            kind: None,
            retryable: None,
            error: None,
        });
        assert_eq!(row.status, HostStatus::Ok, "{row:?}");
        assert_eq!(row.exit, Some(0), "{row:?}");
        assert_eq!(row.retryable, None, "{row:?}");
        assert_eq!(row.duration_ms, u64::MAX, "{row:?}");
    }

    #[test]
    fn inventory_creation_is_private_complete_and_never_overwrites() {
        use clap::Parser as _;
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-config-publication-{}",
            std::process::id()
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("config.toml");
        let cli = super::Cli::parse_from([
            "spacedeck",
            "--config",
            path.to_str().unwrap(),
            "config",
            "check",
        ]);
        let original = "[hosts.original]\naddr = \"10.254.0.2\"\n";
        super::write_proposal(&cli, original).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        assert!(
            super::write_proposal(&cli, "replacement")
                .unwrap_err()
                .message
                .contains("already exists")
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn inventory_creation_reports_persistence_failure_without_a_partial_file() {
        use clap::Parser as _;

        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-config-publication-failure-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let parent = dir.join("parent-file");
        std::fs::write(&parent, b"this is not a directory").unwrap();
        let path = parent.join("config.toml");
        let cli = super::Cli::parse_from([
            "spacedeck",
            "--config",
            path.to_str().unwrap(),
            "config",
            "check",
        ]);

        let error = super::write_proposal(&cli, "[hosts.h1]\naddr = \"h1\"\n").unwrap_err();
        assert!(error.message.contains("could not lock"), "{error}");
        assert!(
            !path.exists(),
            "a failed persistence attempt created a file"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn cancel_args() -> crate::job_cmds::CancelArgs {
        crate::job_cmds::CancelArgs {
            id: None,
            manifest: None,
            gang: None,
            all_mine: false,
            on: "@all".to_owned(),
            grace: 3,
            plan: false,
        }
    }

    #[test]
    fn a_duration_that_cannot_be_read_says_what_would_have_worked() {
        assert_eq!(
            parse_duration("30s").unwrap(),
            super::Duration::from_secs(30)
        );
        assert_eq!(
            parse_duration("500ms").unwrap(),
            super::Duration::from_millis(500)
        );
        let refusal = parse_duration("soon").unwrap_err();
        // Both halves matter: the input, so the person sees what was read, and
        // an example, so they do not have to find the syntax elsewhere.
        assert!(refusal.contains("\"soon\""), "{refusal}");
        assert!(refusal.contains("30s"), "{refusal}");
    }

    #[test]
    fn a_prune_window_reads_days_and_falls_back_to_the_ordinary_syntax() {
        assert_eq!(
            parse_prune_window("7d").unwrap(),
            super::Duration::from_secs(7 * 86_400)
        );
        assert_eq!(
            parse_prune_window("90s").unwrap(),
            super::Duration::from_secs(90)
        );
        assert!(parse_prune_window("7 days").is_err());
    }

    #[test]
    fn an_absurd_number_of_days_is_a_window_and_not_a_panic() {
        // `999999999999999d * 86_400` overflows a u64, which in a debug build
        // is a panic rather than a refusal — from a typo, on a verb whose
        // whole job is deleting old records.
        let window = parse_prune_window("999999999999999d").unwrap();
        assert_eq!(window, super::Duration::from_secs(u64::MAX));
    }

    #[test]
    fn the_cancel_selector_names_the_narrowest_thing_that_was_asked_for() {
        // What the audit record and the refusal both quote. Clap guarantees
        // exactly one of these is set, so what is being pinned is the naming
        // and the order, which the sweep's warning text depends on.
        let mut args = cancel_args();
        args.all_mine = true;
        assert_eq!(cancel_selector(&args), "--all-mine");
        args.gang = Some("g-1".to_owned());
        assert_eq!(cancel_selector(&args), "--gang g-1");
        args.manifest = Some("m-1".to_owned());
        assert_eq!(cancel_selector(&args), "--manifest m-1");
        args.id = Some("sd-01M0".to_owned());
        assert_eq!(cancel_selector(&args), "sd-01M0");
    }

    #[test]
    fn accept_new_is_the_only_thing_that_relaxes_the_host_key_policy() {
        // The flag's whole meaning is this mapping, and nothing tested it: the
        // six host-key tests in the core are about the wording of the refusal,
        // and the live one is `#[ignore]`d. A `--accept-new` that silently did
        // nothing would look exactly like a fleet whose keys are already on
        // file, which is the ordinary case on the machine that develops this.
        let (config, _) = spacedeck::Inventory::from_toml("[hosts.h1]\naddr = \"h1\"\n").unwrap();

        assert_eq!(
            transport(&config, false).ssh().host_key_policy(),
            HostKeyPolicy::Strict,
            "the default must refuse a host nobody has connected to"
        );
        assert_eq!(
            transport(&config, true).ssh().host_key_policy(),
            HostKeyPolicy::AcceptNew
        );
    }
}
