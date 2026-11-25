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
    about = "Run jobs, transfer files and monitor SSH hosts",
    long_about = None,
    before_help = "First host\n  \
                  spacedeck config init                 # review allowed hosts\n  \
                  spacedeck config init --write\n  \
                  spacedeck config hosts                # choose an alias for lab\n  \
                  spacedeck ping lab --accept-new\n  \
                  spacedeck run lab -- uptime"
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

    /// Include hosts outside the inventory, bypassing its allowlist.
    #[arg(long, global = true)]
    pub(super) unsafe_any_host: bool,

    /// The command. Bare `spacedeck` opens the cockpit on a terminal; otherwise it prints help.
    #[command(subcommand)]
    pub(super) command: Option<Command>,

    /// Whether `spacedeck` opened the cockpit implicitly; set by dispatch, not the CLI.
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
    /// GPU view; hosts without GPUs are omitted. Unreachable hosts remain listed and affect the exit code.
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
    /// Open an SSH shell on one host.
    ///
    /// `--json` prints the `ssh` argv without running it.
    /// Without `--json`, this process becomes `ssh` and returns its exit code (255 on connection failure).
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
    /// Print every verb's arguments, defaults, output schemas, exit codes and example as JSON.
    ///
    /// Also available as MCP resource `spacedeck://schema` and `GET /api/v1/schema` on `serve`.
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
/// Read the verb, hosts, argv, timestamp and interface. Managed environment values stay private.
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
    /// Match hosts actually reached, not the typed set expression.
    #[arg(long, value_name = "HOST")]
    pub(super) host: Option<String>,

    /// Only this verb.
    #[arg(long, value_name = "VERB")]
    pub(super) action: Option<String>,

    /// Include planned actions (omitted by default).
    #[arg(long)]
    pub(super) plans: bool,

    /// Every actor, not only this one.
    #[arg(long)]
    pub(super) all_actors: bool,

    /// Replay a record by ID or unique prefix. `run` keeps its command, cwd, env names and host set
    /// unless `--on` changes it. `submit` rereads its manifest and refuses if it changed. Inline
    /// script bodies cannot be replayed because they are not recorded; replay records name the source.
    #[arg(long, value_name = "ID")]
    pub(super) replay: Option<String>,

    /// Host-set expression for the replay, in place of the record's.
    #[arg(long, value_name = "SET", requires = "replay")]
    pub(super) on: Option<String>,

    /// Show what the replay would run, and exit.
    #[arg(long, requires = "replay")]
    pub(super) plan: bool,

    /// Prune old history, ledger and usage records. Shows the plan; deletes only with `--yes`.
    #[arg(long, conflicts_with = "replay")]
    pub(super) prune: bool,

    /// How far back to keep, as a duration such as `90d`, `12h` or `30m`.
    #[arg(long, value_name = "SPAN", default_value = "90d", requires = "prune")]
    pub(super) older_than: String,

    /// Perform the deletion.
    #[arg(long, requires = "prune")]
    pub(super) yes: bool,
}

/// Show recent verb counts. Counting requires `[usage] enabled = true`; records contain no arguments or hosts.
#[derive(Debug, Args)]
pub(super) struct UsageArgs {
    /// How many days back to count, today included.
    #[arg(long, default_value_t = 30, value_name = "N")]
    pub(super) days: u32,
}

/// `spacedeck completions <shell>`.
#[derive(Debug, Args)]
pub(super) struct CompletionsArgs {
    /// Shell to generate completions for.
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

/// List or revoke pending plan tokens.
#[derive(Debug, Subcommand)]
pub(super) enum PlansCommand {
    /// List tokens that can still be confirmed.
    List,
    /// Revoke a token.
    Revoke {
        /// Token ID from the plan.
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

    /// Diff each answer against the largest identical-output group; ties favor exit code 0.
    /// Prints differing hosts; JSON includes `reference` and `diffs`.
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
    /// Prints argv verbatim. Credentials in argv are visible in the plan and process list.
    /// Use `--env NAME` to send values over stdin and record only their names.
    #[arg(long)]
    pub(super) plan: bool,

    /// Spend an MCP or HTTP plan token approving this exact host set and call; it is consumed even
    /// when rejected. This differs from `submit --token`, the fleet-wide idempotency key.
    #[arg(long, value_name = "TOKEN", conflicts_with = "plan")]
    pub(super) plan_token: Option<String>,

    /// Choose one admitted host and run there; no eligible host means nothing runs. Reports the
    /// choice and exclusions on stderr and in JSON `placement`. Applies reservation/window,
    /// identity, disk/idle and slot filters in that order; fewest free slots wins, with `--prefer`
    /// and host name breaking ties. Picks hold no slot lease, so concurrent runs may choose the
    /// same host; use matrix `submit` when slots must be exclusive.
    #[arg(long, conflicts_with = "diff")]
    pub(super) pick: bool,

    /// With `--pick`, daily local-time window `TZ,OPEN,CLOSE`; outside it no host is contacted.
    #[arg(long, value_name = "TZ,OPEN,CLOSE", requires = "pick")]
    pub(super) window: Option<String>,

    /// With `--pick`, minimum free space at `--cwd` or the home directory, e.g. `200G` or `512M`.
    #[arg(long, value_name = "SIZE", requires = "pick")]
    pub(super) min_disk_avail: Option<String>,

    /// With `--pick`, exclude hosts with another account's interactive session idle under N hours; `0` excludes any.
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

    /// Directory on the target before the command. `~` is not expanded; use an absolute path or `$HOME/...` in the payload.
    #[arg(long, value_name = "DIR")]
    pub(super) cwd: Option<String>,

    /// Run a local script on each host instead of a command; `-` reads stdin. The body may appear
    /// in process arguments, so pass secrets with `--env`. Runs under `set -e`; maximum size 64 KiB.
    /// Files are not copied: use `sync` before `run`. With `--script`, provide only the host set.
    #[arg(long, value_name = "FILE")]
    pub(super) script: Option<PathBuf>,

    /// Send and export a local environment variable by name over stdin, keeping its value out of argv.
    /// Repeatable; unset names are refused. Payload stdin is consumed, so do not use with stdin-reading commands.
    #[arg(long = "env", value_name = "NAME")]
    pub(super) env: Vec<String>,

    /// Host set then command, or command alone with `--on`. Run flags may precede the set or follow
    /// it before `--`; put a command beginning with `-` after `--`. Command argv is preserved.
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

/// Open the cockpit, optionally through a remote `serve` API.
#[derive(Debug, Args, Default)]
pub(super) struct TuiArgs {
    /// Remote `serve` URL; use when this machine has the token but not SSH access.
    #[arg(long, value_name = "URL")]
    pub(super) remote: Option<String>,

    /// Bearer token for `--remote`; prefer `SPACEDECK_SERVE_TOKEN`. Conflicting values are refused.
    #[arg(long, value_name = "TOKEN")]
    pub(super) token: Option<String>,
}

/// Serve the HTTP API and web cockpit.
#[derive(Debug, Args)]
pub(super) struct ServeArgs {
    /// Listen address. Defaults to loopback; use a tailnet address for remote access.
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:7878")]
    pub(super) addr: String,

    /// Required bearer token. Prefer `SPACEDECK_SERVE_TOKEN`; command-line values are visible in `/proc/<pid>/cmdline`.
    /// Conflicting values are refused.
    #[arg(long, value_name = "TOKEN")]
    pub(super) token: Option<String>,

    /// Read-only bearer token. Allows GET routes, `resources/read` and read-only tools; mutations are refused.
    /// Prefer `SPACEDECK_SERVE_READONLY_TOKEN` because command-line values are visible in process lists.
    #[arg(long, value_name = "TOKEN")]
    pub(super) readonly_token: Option<String>,

    /// Browser cockpit bundle directory (build with `cargo dev build-cockpit`).
    #[arg(long, value_name = "DIR")]
    pub(super) cockpit: Option<PathBuf>,

    /// Allow this browser origin at `/mcp` (repeatable), e.g. `https://deck.example` behind a proxy.
    /// Other origins are refused; clients that omit `Origin` need no entry.
    #[arg(long = "mcp-origin", value_name = "ORIGIN")]
    pub(super) mcp_origins: Vec<McpOrigin>,

    /// Allow public binding. This listener can reach every inventory host.
    #[arg(long)]
    pub(super) allow_public_bind: bool,
}

/// Serve the MCP tool interface over stdio.
#[derive(Debug, Args)]
pub(super) struct McpArgs {
    /// Use stdin/stdout transport (currently the only transport).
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
    /// Shorter intervals may use cached samples; each NDJSON object reports sample age.
    #[arg(long)]
    pub(super) watch: bool,

    /// How long to wait between ticks of `--watch`.
    #[arg(long, value_name = "DURATION", default_value = "5s")]
    pub(super) interval: String,

    /// `gpus` only. Show cards whose recorded samples stayed at or below `--idle-threshold` for this window, e.g. `24h`.
    /// Reads local telemetry; no hosts are contacted. Results depend on how often sweeps ran.
    #[arg(long, value_name = "DURATION", conflicts_with_all = ["watch", "free", "last"])]
    pub(super) idle: Option<String>,

    /// Name the processes holding each GPU: pid, user, command and memory.
    ///
    /// `gpus` only. Show pid, user, command and memory for all GPU processes, including processes spacedeck did not start.
    /// Uses the existing sweep; hosts without GPUs print nothing.
    #[arg(long, conflicts_with_all = ["idle", "last"])]
    pub(super) procs: bool,

    /// Utilisation at or under this percentage counts as idle.
    #[arg(long, value_name = "PCT", default_value_t = spacedeck::ring::DEFAULT_IDLE_THRESHOLD)]
    pub(super) idle_threshold: u32,

    /// `status` only. Print last sweep's `▲UP ▼DOWN ●BUSY` summary; omit it when older than ten minutes.
    #[arg(long, conflicts_with_all = ["watch", "free"])]
    pub(super) last: bool,
}

/// Send wake-on-LAN packets locally or through `--via` relays. Enable wake-on-LAN and suspend with target-side commands.
#[derive(Debug, Args)]
pub(super) struct WakeArgs {
    /// Host-set expression naming the hosts to wake. Each needs a `mac`.
    #[arg(value_name = "SET", required_unless_present = "on")]
    pub(super) set: Option<String>,

    /// Host set as a flag.
    #[arg(long, value_name = "SET", conflicts_with = "set")]
    pub(super) on: Option<String>,

    /// Relay set when this machine is not on the targets' LAN. Relays need `python3` and are checked in order;
    /// the first unavailable relay stops the command before any packet is sent.
    #[arg(long, value_name = "SET")]
    pub(super) via: Option<String>,
}

/// Total observed job slot-hours by manifest, actor or host.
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

    /// Retry until all hosts answer or the duration expires, e.g. `90s`. Rounds are five seconds apart;
    /// the final round's exit code is returned.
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
        /// Check the file only; skip host capability probes.
        #[arg(long)]
        no_probe: bool,
    },
    /// List accepted host names, `@groups` and `%tags`, one per line.
    Sets,
    /// List the sync profile names.
    Profiles,
    /// List the inventory hosts.
    Hosts {
        /// Host-set expression to filter by.
        #[arg(long, value_name = "SET", default_value = "@all")]
        on: String,
        /// Host set as the first word instead of `--on`.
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

        /// Write to the config path; refuse to overwrite an existing file.
        #[arg(long)]
        write: bool,
    },
    /// Scan legacy token authorities and print a read-only migration plan.
    TokenMigrationPlan(MigrationArgs),
}
