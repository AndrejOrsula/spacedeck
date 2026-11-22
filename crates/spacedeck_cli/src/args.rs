//! Command-line argument types and normalization helpers.

use crate::job_cmds;
use crate::session_cmds::{AttachArgs, PeekArgs, SessionsArgs, ShellArgs, WatchSessionArgs};
use clap::{Args, Parser, Subcommand};

use super::doctor::DoctorArgs;
use super::error::CliError;
use super::migration_cmds::MigrationArgs;
use super::workflow_cmds::WorkflowCommand;
use clap_complete::Shell;
use spacedeck::schedule::PickOptions;
use spacedeck::{Script, manifest, render};
use spacedeck_server::http::McpOrigin;
use std::io::Read;
use std::path::PathBuf;
use std::{fs, io};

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
    pub(super) config: Option<PathBuf>,

    /// Emit machine-readable output.
    #[arg(long, global = true)]
    pub(super) json: bool,

    /// Operate on hosts that are not in the inventory.
    ///
    /// The inventory is the allowlist, so this widens the blast radius past
    /// what the configuration sanctions. Deliberately absent from the MCP face.
    #[arg(long, global = true)]
    pub(super) unsafe_any_host: bool,

    /// The verb. Absent means the cockpit, on a terminal.
    ///
    /// A tool that has a cockpit and prints its own `--help` when run bare is a
    /// tool a newcomer has to be told about. With a TTY, `spacedeck` opens the
    /// cockpit; without one — a pipe, a script, CI — it prints help exactly as
    /// before, because a program whose no-argument behaviour depends on a
    /// terminal must not surprise a script.
    #[command(subcommand)]
    pub(super) command: Option<Command>,

    /// Whether the cockpit was opened by a bare `spacedeck` rather than named.
    ///
    /// Not a flag: nothing sets it from the command line. It exists because
    /// the bare invocation *becomes* `Command::Tui` before dispatch, and the
    /// read-path counter was therefore recording every "spacedeck" typed at a
    /// terminal as a deliberate use of the cockpit — which is precisely the
    /// number used to decide what the cockpit is worth.
    #[arg(skip)]
    pub(super) implicit_tui: bool,
}

#[derive(Debug, Subcommand)]
pub(super) enum Command {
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
    Workflow(WorkflowCommand),
    /// List the terminal sessions on each host.
    Sessions(SessionsArgs),
    /// Read a session's visible pane without attaching to it.
    Peek(PeekArgs),
    /// Follow a session's pane, printing it when it changes.
    #[command(name = "watch-session")]
    WatchSession(WatchSessionArgs),
    /// Print the command that attaches a terminal to a session.
    Attach(AttachArgs),
    /// Open an interactive shell on one host, or print its `ssh` argv with `--json`.
    ///
    /// Without `--json` this process becomes `ssh`, whether or not standard
    /// input is a terminal, so the exit code is `ssh`'s own — the remote
    /// shell's, or 255 when `ssh` could not connect — and not one of
    /// spacedeck's 0–4. Under `--json` nothing runs.
    Shell(ShellArgs),
    /// What was run against the fleet, newest first.
    History(HistoryArgs),
    /// Which verbs have been used lately, if counting is enabled.
    Usage(UsageArgs),
    /// Slot-hours per manifest, actor or host, as the drain client saw them.
    Ledger(LedgerArgs),
    /// Explain this machine: configuration, state, agent, trail, hosts.
    Doctor(DoctorArgs),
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
pub(super) struct HistoryArgs {
    /// How many records to show.
    #[arg(long, default_value_t = 20, value_name = "N")]
    pub(super) limit: usize,

    /// Only records naming this host.
    ///
    /// Matches the hosts an action actually reached, not the expression that
    /// was typed: `--host fieldnode` finds a `run --on @work` that included it.
    #[arg(long, value_name = "HOST")]
    pub(super) host: Option<String>,

    /// Only this verb.
    #[arg(long, value_name = "VERB")]
    pub(super) action: Option<String>,

    /// Include actions that were only planned.
    ///
    /// Off by default: recall is for what ran. Knowing that somebody looked is
    /// part of the audit trail and is rarely part of the question "what did I
    /// run".
    #[arg(long)]
    pub(super) plans: bool,

    /// Every actor, not only this one.
    #[arg(long)]
    pub(super) all_actors: bool,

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
    pub(super) replay: Option<String>,

    /// Host-set expression for the replay, in place of the record's.
    #[arg(long, value_name = "SET", requires = "replay")]
    pub(super) on: Option<String>,

    /// Show what the replay would run, and exit.
    #[arg(long, requires = "replay")]
    pub(super) plan: bool,

    /// Delete records older than the window, and the same for the ledger and
    /// the usage counter.
    ///
    /// The trail is a record and not a control, so nothing prunes it
    /// unasked and there is no `[audit] retention_days` key: deleting the
    /// trail is a verb typed on purpose. Prints what it would remove and
    /// changes nothing until `--yes`.
    #[arg(long, conflicts_with = "replay")]
    pub(super) prune: bool,

    /// How far back to keep, as a duration such as `90d`, `12h` or `30m`.
    #[arg(long, value_name = "SPAN", default_value = "90d", requires = "prune")]
    pub(super) older_than: String,

    /// Actually delete, rather than saying what would be deleted.
    #[arg(long, requires = "prune")]
    pub(super) yes: bool,
}

/// `spacedeck usage`.
///
/// The read-path counter, read back. It answers "which verbs did I use in the
/// last month" from `~/.local/state/spacedeck/usage.tsv`, a file that is only
/// written when `[usage] enabled = true` and that holds a date, a face and a
/// verb per line and nothing else — no arguments, no hosts. Deleting it loses
/// nothing but the counts.
#[derive(Debug, Args)]
pub(super) struct UsageArgs {
    /// How many days back to count, today included.
    #[arg(long, default_value_t = 30, value_name = "N")]
    pub(super) days: u32,
}

/// `spacedeck completions <shell>`.
#[derive(Debug, Args)]
pub(super) struct CompletionsArgs {
    /// The shell to generate for.
    ///
    /// Install it where the shell looks. For fish that is
    /// `~/.config/fish/completions/spacedeck.fish`; for bash, source the output
    /// from `~/.bashrc`; for zsh, write it to a file named `_spacedeck` on
    /// `$fpath`.
    #[arg(value_name = "SHELL")]
    pub(super) shell: Shell,
}

impl Command {
    /// The verb, as the `command` field of an envelope spells it.
    pub(super) fn name(&self) -> &'static str {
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
                WorkflowCommand::Query(_) => "workflow query",
                WorkflowCommand::Acquire(_) => "workflow acquire",
                WorkflowCommand::Renew(_) => "workflow renew",
                WorkflowCommand::Fence(_) => "workflow fence",
                WorkflowCommand::Release(_) => "workflow release",
                WorkflowCommand::Submit(_) => "workflow submit",
                WorkflowCommand::Copy(_) => "workflow copy",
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
pub(super) enum PlansCommand {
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
pub(super) struct RunArgs {
    /// Host-set expression, such as `@work`, `queue[1-10]` or `%gpu!edge`.
    ///
    /// A flag, or the first word: `spacedeck run @work uptime` and
    /// `spacedeck run --on @work -- uptime` are the same command.
    #[arg(long, value_name = "SET")]
    pub(super) on: Option<String>,

    /// Emit one NDJSON object per line as output arrives, rather than folding
    /// at the end.
    #[arg(long, conflicts_with = "collect")]
    pub(super) stream: bool,

    /// Gather all output and fold identical answers together. The default.
    #[arg(long)]
    pub(super) collect: bool,

    /// Print every host's output separately instead of folding identical ones.
    #[arg(long, conflicts_with = "diff")]
    pub(super) no_fold: bool,

    /// Show every answer as a diff against the fleet's majority answer.
    ///
    /// The reference is the largest fold, ties going to the one that exited 0;
    /// every other fold is a unified diff against it under its rangeset. The
    /// drift verb: `run --diff @work -- cat /etc/os-release` prints the host
    /// that differs and nothing else. Under `--json` the envelope carries
    /// `reference` and `diffs`.
    #[arg(long, conflicts_with = "stream")]
    pub(super) diff: bool,

    /// Give up on a host after this long, e.g. `30s`.
    #[arg(long, value_name = "DURATION")]
    pub(super) timeout: Option<String>,

    /// Retry a host that was unreachable this many times.
    #[arg(long, default_value_t = 0)]
    pub(super) retries: u32,

    /// Most hosts to operate on at once.
    #[arg(long, value_name = "N")]
    pub(super) max_concurrent: Option<usize>,

    /// Show what would run, and exit.
    ///
    /// The plan prints the command's argv verbatim. Credentials included as
    /// command arguments are therefore visible in the plan and process list;
    /// carry them by name with `--env NAME` instead. That sends the value over
    /// stdin, keeps it out of argv, and records only the variable name.
    #[arg(long)]
    pub(super) plan: bool,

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
    pub(super) plan_token: Option<String>,

    /// Run on one host chosen from the set instead of on all of them.
    ///
    /// The choice is a matrix job's placement for one slot. A weekday
    /// reservation and `--window` come first, then a pinned identity, then
    /// `--min-disk-avail` and `--unattended-idle-hours`, then a free slot;
    /// among the hosts left, the one with the fewest free slots wins,
    /// `--prefer` breaking a tie and then the host name. The chosen host and
    /// every excluded one are named on stderr, and under `--json` in the
    /// envelope's `placement`. With no host admitted nothing runs, and the
    /// refusal is `no_eligible_host` with the exclusions. `run` holds no slot
    /// lease, so two picks at once can choose the same host; work that must
    /// not share one belongs in a matrix `submit`.
    #[arg(long, conflicts_with = "diff")]
    pub(super) pick: bool,

    /// With `--pick`, a daily window the pick must fall in, as
    /// `TZ,HH:MM,HH:MM`: `Europe/Paris,22:00,06:00` opens at 22:00 and
    /// closes at 06:00 local time. Outside it every host is excluded and none
    /// is contacted.
    #[arg(long, value_name = "TZ,OPEN,CLOSE", requires = "pick")]
    pub(super) window: Option<String>,

    /// With `--pick`, the free disk space a host needs where the command
    /// runs (`--cwd`, else the home directory), as `200G` or `512M`.
    #[arg(long, value_name = "SIZE", requires = "pick")]
    pub(super) min_disk_avail: Option<String>,

    /// With `--pick`, exclude a host where another account's interactive
    /// session has been idle for less than N hours; `0` excludes a host with
    /// any such session.
    #[arg(long, value_name = "N", requires = "pick")]
    pub(super) unattended_idle_hours: Option<u32>,

    /// With `--pick`, which of equally free hosts to take.
    #[arg(
        long,
        value_name = "PREFER",
        requires = "pick",
        value_parser = ["most-disk", "least-loaded", "coolest", "fewest-jobs"]
    )]
    pub(super) prefer: Option<String>,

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
    pub(super) cwd: Option<String>,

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
    pub(super) script: Option<PathBuf>,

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
    pub(super) env: Vec<String>,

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
    pub(super) argv: Vec<String>,

    /// The record this run replays, set by `history --replay` and by nothing
    /// on the command line.
    #[arg(skip)]
    pub(super) replay_of: Option<String>,

    /// Why the words of this line cannot be a `run`, when only the raw line
    /// could tell: set by [`super::parse_from`], never by clap.
    #[arg(skip)]
    pub(super) line_refusal: Option<String>,

    /// Whether a `--` came before the command on a `--on` line, where clap
    /// swallows it: set by [`super::parse_from`], never by clap.
    #[arg(skip)]
    pub(super) separated: bool,
}

impl RunArgs {
    /// Whether an explicit `--` came before the command, after which no
    /// trailing spacedeck flag is noted: that line already said the words are
    /// the command's, and "put it before the command" would be wrong advice.
    /// The note goes to stderr in both modes: `--json` callers are exactly the
    /// callers the automation guide addresses, and stderr cannot corrupt the one
    /// document on stdout.
    pub(super) fn is_separated(&self) -> bool {
        self.separated || (self.on.is_none() && self.argv.get(1).is_some_and(|w| w == "--"))
    }

    /// The `--pick` options, or `None` without `--pick`. A malformed value is
    /// `invalid_arguments`, refused before any host is contacted.
    pub(super) fn pick_options(&self) -> Result<Option<PickOptions>, CliError> {
        use spacedeck::manifest::{PlacementPolicy, Prefer, Unattended};

        if !self.pick {
            return Ok(None);
        }
        let window = self
            .window
            .as_deref()
            .map(super::parse_window)
            .transpose()
            .map_err(super::invalid_arguments)?;
        let min_disk_kib = self
            .min_disk_avail
            .as_deref()
            .map(|raw| {
                manifest::parse_size_kib(raw).ok_or_else(|| {
                    format!("--min-disk-avail {raw:?} is not a size such as 200G or 512M")
                })
            })
            .transpose()
            .map_err(super::invalid_arguments)?;
        let prefer = self.prefer.as_deref().map(|raw| match raw {
            "least-loaded" => Prefer::LeastLoaded,
            "coolest" => Prefer::Coolest,
            "fewest-jobs" => Prefer::FewestJobs,
            // clap admits only the four names.
            _ => Prefer::MostDisk,
        });
        Ok(Some(PickOptions {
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
    pub(super) fn target(&self) -> Result<(&str, &[String]), String> {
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
        let argv = command_after_set(argv, set)?;
        if argv.is_empty() && self.script.is_none() {
            return Err(nothing_to_run(set));
        }
        Ok((set, argv))
    }

    /// The payload: the script's text, or the command words.
    pub(super) fn payload(&self, command: &[String]) -> Result<Script, String> {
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
            Read::read_to_string(&mut io::stdin(), &mut text)
                .map_err(|e| format!("could not read the script from standard input: {e}"))?;
            text
        } else {
            fs::read_to_string(path)
                .map_err(|e| format!("could not read {}: {e}", path.display()))?
        };
        if let Some(why) = render::body_refusal(&text) {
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
    pub(super) fn recorded_argv(&self, command: &[String]) -> Vec<String> {
        match &self.script {
            Some(path) => vec!["--script".to_owned(), path.display().to_string()],
            None => command.to_vec(),
        }
    }
}

/// The command words after the set, without the `--` that may separate them,
/// refusing an unseparated word that starts with a dash.
fn command_after_set<'a>(argv: &'a [String], set: &str) -> Result<&'a [String], String> {
    // clap swallows a `--` only when it comes before the first word; after
    // the set it is one more word, and here it means what it always means.
    Ok(match argv.first() {
        Some(word) if word == "--" => &argv[1..],
        // `parse_from` has already lifted every `run` flag that followed
        // the set, so a dash here is a word spacedeck does not know. Sent
        // on, a misspelt `--dif` would reach the remote shell, which is
        // exactly what closes: a command that starts with a
        // dash says so with `--`.
        Some(word) if word.starts_with('-') => {
            return Err(super::dash_command_refusal(word, set));
        }
        _ => argv,
    })
}

/// The refusal for a set with no command after it.
fn nothing_to_run(set: &str) -> String {
    let example = if set.starts_with(['@', '%']) || set.contains('[') {
        set
    } else {
        // A bare word may itself have been meant as the command
        // (`run uptime`), and echoing it back as both halves read as
        // `spacedeck run uptime uptime`.
        "<set>"
    };
    format!(
        "nothing to run: `{set}` names the hosts, and the command comes after it, \
         as in `spacedeck run {example} uptime`"
    )
}

/// Arguments for `tui`.
#[derive(Debug, Args, Default)]
pub(super) struct TuiArgs {
    /// Drive a remote `spacedeck serve` over HTTP instead of connecting by SSH.
    ///
    /// For a machine that has the token but not the keys — a laptop on the
    /// wrong network, a second operator, a phone.
    #[arg(long, value_name = "URL")]
    pub(super) remote: Option<String>,

    /// Bearer token for `--remote`. Prefer `SPACEDECK_SERVE_TOKEN`.
    ///
    /// Given both ways with different values, this is refused rather than
    /// guessed: the variable may hold a local server's token.
    #[arg(long, value_name = "TOKEN")]
    pub(super) token: Option<String>,
}

/// Arguments for `serve`.
#[derive(Debug, Args)]
pub(super) struct ServeArgs {
    /// Address to listen on. A tailnet address is the intended home.
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:7878")]
    pub(super) addr: String,

    /// Bearer token every request must carry.
    ///
    /// Prefer `SPACEDECK_SERVE_TOKEN`: an argument is visible in
    /// `/proc/<pid>/cmdline` to every other user on the machine. Both
    /// given with different values is refused, not resolved.
    #[arg(long, value_name = "TOKEN")]
    pub(super) token: Option<String>,

    /// A second token that opens the reads and nothing else.
    ///
    /// Prefer `SPACEDECK_SERVE_READONLY_TOKEN`, for the reason above. This is
    /// the token to give a phone: it authorises the `GET` routes,
    /// `resources/read` and the tools that declare themselves read-only, and
    /// every mutating route and tool refuses it with a reason. The audit trail
    /// names which token acted, so a record can be told from the operator's.
    #[arg(long, value_name = "TOKEN")]
    pub(super) readonly_token: Option<String>,

    /// Directory holding the browser cockpit bundle.
    ///
    /// Build one with `cargo dev build-cockpit`. Without it the page says so
    /// and points at `tui --remote`, which is the same views over the same API.
    #[arg(long, value_name = "DIR")]
    pub(super) cockpit: Option<PathBuf>,

    /// A browser origin admitted to `/mcp` beside this server's own.
    ///
    /// A request to `/mcp` that names an `Origin` is refused unless that
    /// origin is the address the request was sent to. Behind a proxy that
    /// rewrites `Host`, the page's origin is the proxy's public name: declare
    /// it here, as in `https://deck.example`. Repeat for more than one. A
    /// client that sends no `Origin`, as the MCP SDKs do, needs none.
    #[arg(long = "mcp-origin", value_name = "ORIGIN")]
    pub(super) mcp_origins: Vec<McpOrigin>,

    /// Bind to a public address anyway.
    ///
    /// This listener reaches every host in the inventory, so binding it to the
    /// world is a decision that has to be made out loud.
    #[arg(long)]
    pub(super) allow_public_bind: bool,
}

/// Arguments for `mcp`.
#[derive(Debug, Args)]
pub(super) struct McpArgs {
    /// Speak MCP over stdin and stdout. Currently the only transport.
    ///
    /// There is deliberately no `--http` here: one HTTP listener, and it lives
    /// in `serve`.
    #[arg(long)]
    pub(super) stdio: bool,
}

// Flags are bools by nature here, and grouping them would only move the
// argument names a level down from where clap reads them.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Args)]
pub(super) struct StatusArgs {
    /// Host-set expression. Defaults to `@all`.
    #[arg(long = "on", value_name = "SET", default_value = "@all")]
    pub(super) on_flag: String,

    /// The host set as the first word instead of `--on`, such as `@work`.
    #[arg(value_name = "SET", conflicts_with = "on_flag")]
    pub(super) set: Option<String>,

    /// Show only hosts that look like placement candidates.
    #[arg(long)]
    pub(super) free: bool,

    /// Keep sampling, emitting NDJSON until interrupted.
    ///
    /// An interval shorter than `defaults.sampler_ttl` is served from the
    /// sampler cache rather than re-probing, and each object carries how old
    /// its measurement is.
    #[arg(long)]
    pub(super) watch: bool,

    /// How long to wait between ticks of `--watch`.
    #[arg(long, value_name = "DURATION", default_value = "5s")]
    pub(super) interval: String,

    /// List the GPUs that stayed idle through this window, e.g. `24h`.
    ///
    /// `gpus` only. Read from the telemetry ring under the state directory,
    /// which every `status`, `gpus` and cockpit refresh appends to; no host is
    /// contacted. A card is idle when every sample that saw it in the window
    /// was at or under `--idle-threshold`, and each row says how many samples
    /// that was — there is no daemon, so the window is only as dense as the
    /// sweeps that were run.
    #[arg(long, value_name = "DURATION", conflicts_with_all = ["watch", "free", "last"])]
    pub(super) idle: Option<String>,

    /// Name the processes holding each GPU: pid, user, command and memory.
    ///
    /// `gpus` only. Read from the same sweep as the table above — one
    /// `nvidia-smi --query-compute-apps` and one `ps` per host, in the probe
    /// that was already running — so it costs no extra round trip. Includes
    /// processes spacedeck did not start, which is the point: `strict_gpu`
    /// refuses a slot when a foreign process holds the card, and this is how
    /// to see whose it is. A host with no GPU prints nothing.
    #[arg(long, conflicts_with_all = ["idle", "last"])]
    pub(super) procs: bool,

    /// Utilisation at or under this percentage counts as idle.
    #[arg(long, value_name = "PCT", default_value_t = spacedeck::ring::DEFAULT_IDLE_THRESHOLD)]
    pub(super) idle_threshold: u32,

    /// Print the last sweep's one-line summary from the ring, without asking
    /// the fleet.
    ///
    /// `status` only. For a prompt: `▲16 ▼2 ●3` — hosts up, hosts down, GPUs
    /// busy — and nothing at all when the last sweep is older than ten
    /// minutes, so a stale number is never shown as a current one.
    #[arg(long, conflicts_with_all = ["watch", "free"])]
    pub(super) last: bool,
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
pub(super) struct WakeArgs {
    /// Host-set expression naming the hosts to wake. Each needs a `mac`.
    #[arg(value_name = "SET", required_unless_present = "on")]
    pub(super) set: Option<String>,

    /// The same host set as a flag, as every other set-taking verb takes it.
    #[arg(long, value_name = "SET", conflicts_with = "set")]
    pub(super) on: Option<String>,

    /// Hosts to relay the packet through, as a host-set expression, when
    /// this machine is not on the targets' LAN.
    ///
    /// Each relay runs a `python3` one-liner that broadcasts the packet on
    /// its own network; a relay without `python3` is refused by name. Relays
    /// are checked in order, each within the connect timeout, before any
    /// packet is sent: the first unusable relay stops the wake with nothing
    /// sent.
    #[arg(long, value_name = "SET")]
    pub(super) via: Option<String>,
}

/// `spacedeck ledger`.
///
/// Slot-hours per manifest, actor or host, from the lines the drain client
/// wrote as it saw each job end. A job nobody watched to its end has no line.
#[derive(Debug, Args)]
pub(super) struct LedgerArgs {
    /// How many days back to total, today included.
    #[arg(long, default_value_t = spacedeck::ledger::DEFAULT_DAYS, value_name = "N")]
    pub(super) days: u32,

    /// What to total by.
    #[arg(long, value_enum, default_value_t = LedgerBy::Manifest)]
    pub(super) by: LedgerBy,

    /// List every line instead of totalling them.
    #[arg(long)]
    pub(super) jobs: bool,
}

/// The keys `ledger` totals by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(super) enum LedgerBy {
    /// Per manifest name.
    Manifest,
    /// Per submitting user.
    Actor,
    /// Per target host.
    Host,
}

impl StatusArgs {
    /// The host set, however the line spelled it.
    pub(super) fn on(&self) -> &str {
        self.set.as_deref().unwrap_or(&self.on_flag)
    }
}

#[derive(Debug, Args)]
pub(super) struct PingArgs {
    /// Host-set expression. Defaults to `@all`.
    #[arg(long = "on", value_name = "SET", default_value = "@all")]
    pub(super) on_flag: String,

    /// The host set as the first word instead of `--on`: `spacedeck ping @queues`.
    #[arg(value_name = "SET", conflicts_with = "on_flag")]
    pub(super) set: Option<String>,

    /// Accept and record the key of a host that has none yet.
    ///
    /// A host whose key *changed* is still refused.
    #[arg(long)]
    pub(super) accept_new: bool,

    /// Keep trying until every host answers or this long has passed, e.g.
    /// `90s`; for a host that was just woken or rebooted.
    ///
    /// Rounds are five seconds apart. The exit code is the last round's, so
    /// a host still down when the time is up is still a failure.
    #[arg(long, value_name = "DURATION")]
    pub(super) wait: Option<String>,
}

impl PingArgs {
    /// The host set, however the line spelled it.
    pub(super) fn on(&self) -> &str {
        self.set.as_deref().unwrap_or(&self.on_flag)
    }
}

#[derive(Debug, Subcommand)]
pub(super) enum ConfigCommand {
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
        ssh_config: Option<PathBuf>,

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
    TokenMigrationPlan(MigrationArgs),
}
