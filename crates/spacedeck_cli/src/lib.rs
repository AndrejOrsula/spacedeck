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
//! Nothing else here is public. [`Cli`]'s fields are private, so the argument
//! structs stay crate-internal even though clap builds a `Command` from them.

mod config_file;
mod job_cmds;
mod output;
mod session_cmds;

use std::process::ExitCode as ProcessExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use spacedeck::audit::{AuditEntry, AuditLog, Face};
use spacedeck::capability;
use spacedeck::contract::{Envelope, ExitCode, HostResult, Summary};
// `exec::run` is reached through its module rather than imported bare: this
// crate's own entry point is `run`, and a bare import would shadow it.
use spacedeck::exec::{self, run_streamed, RunOptions};
use spacedeck::hostset::Allowlist;
use spacedeck::ssh::{HostKeyPolicy, SshTransport};
use spacedeck::telemetry::Sampler;
use spacedeck::{HostSet, Inventory, Script, WireCommand};
use tokio::sync::mpsc;

/// Command deck for a personal compute fleet.
// Global flags are bools by nature; grouping them into a struct would only
// move the same fields one level down.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Parser)]
#[command(name = "spacedeck", version, about, long_about = None)]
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

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Fleet snapshot: reachability, load, capacity.
    Status(StatusArgs),
    /// GPU-focused view of the same data. GPU-less hosts are simply absent.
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
    /// List the terminal sessions on each host.
    Sessions(session_cmds::SessionsArgs),
    /// Read a session's visible pane without attaching to it.
    Peek(session_cmds::PeekArgs),
    /// Follow a session's pane, printing it when it changes.
    #[command(name = "watch-session")]
    WatchSession(session_cmds::WatchSessionArgs),
    /// Print the command that attaches a terminal to a session.
    Attach(session_cmds::AttachArgs),
    /// Inspect and validate the configuration.
    #[command(subcommand)]
    Config(ConfigCommand),
}

// Command-line flags are bools by nature; grouping them would only move the
// same fields one level down.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Args)]
struct RunArgs {
    /// Host-set expression, such as `@work`, `queue[1-10]` or `%gpu!edge`.
    #[arg(long, value_name = "SET")]
    on: String,

    /// Emit one NDJSON object per line as output arrives, rather than folding
    /// at the end.
    #[arg(long, conflicts_with = "collect")]
    stream: bool,

    /// Gather all output and fold identical answers together. The default.
    #[arg(long)]
    collect: bool,

    /// Print every host's output separately instead of folding identical ones.
    #[arg(long)]
    no_fold: bool,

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
    #[arg(long)]
    plan: bool,

    /// The command, after `--`. Its argv is preserved exactly.
    #[arg(last = true, required = true, num_args = 1..)]
    argv: Vec<String>,
}

/// Arguments for `tui`.
#[derive(Debug, Args)]
struct TuiArgs {
    /// Drive a remote `spacedeck serve` over HTTP instead of connecting by SSH.
    ///
    /// For a machine that has the token but not the keys — a laptop on the
    /// wrong network, a second operator, a phone.
    #[arg(long, value_name = "URL")]
    remote: Option<String>,

    /// Bearer token for `--remote`. Prefer `SPACEDECK_SERVE_TOKEN`.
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
    /// `/proc/<pid>/cmdline` to every other user on the machine.
    #[arg(long, value_name = "TOKEN")]
    token: Option<String>,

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

#[derive(Debug, Args)]
struct StatusArgs {
    /// Host-set expression. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    on: String,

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
}

#[derive(Debug, Args)]
struct PingArgs {
    /// Host-set expression. Defaults to `@all`.
    #[arg(long, value_name = "SET", default_value = "@all")]
    on: String,

    /// Accept and record the key of a host that has none yet.
    ///
    /// A host whose key *changed* is still refused.
    #[arg(long)]
    accept_new: bool,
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
    /// List the inventory hosts.
    Hosts {
        /// Host-set expression to filter by.
        #[arg(long, value_name = "SET", default_value = "@all")]
        on: String,
    },
    /// Print the configuration as spacedeck understands it.
    Print,
    /// Propose an inventory from `~/.ssh/config`.
    Init {
        /// Where to read SSH configuration from.
        #[arg(long, value_name = "PATH")]
        ssh_config: Option<std::path::PathBuf>,
    },
}

/// Parses the command line, runs the command, and returns the process's exit
/// code.
///
/// This is `main` in everything but name: it owns the runtime and the exit-code
/// mapping so that `src/main.rs` can be a single call.
#[must_use]
pub fn run() -> ProcessExitCode {
    let cli = Cli::parse();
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

async fn dispatch(cli: Cli) -> ExitCode {
    match run_command(&cli).await {
        Ok(code) => code,
        Err(message) => {
            if cli.json {
                let body = serde_json::json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "ok": false,
                    "error": message,
                });
                println!("{body}");
            } else {
                eprintln!("spacedeck: {message}");
            }
            ExitCode::Usage
        }
    }
}

async fn run_command(cli: &Cli) -> Result<ExitCode, String> {
    match &cli.command {
        Command::Status(args) => cmd_status(cli, args, false).await,
        Command::Gpus(args) => cmd_status(cli, args, true).await,
        Command::Run(args) => cmd_run(cli, args).await,
        Command::Ping(args) => cmd_ping(cli, args).await,
        Command::Submit(args) => cmd_submit(cli, args).await,
        Command::Jobs(args) => {
            let hosts = hosts_matching(cli, &args.on)?;
            job_cmds::list(cli, args, &hosts).await
        }
        Command::Job(args) => {
            let hosts = hosts_matching(cli, &args.on)?;
            job_cmds::show(cli, args, &hosts).await
        }
        Command::Logs(args) => {
            let hosts = hosts_matching(cli, &args.on)?;
            job_cmds::logs(cli, args, &hosts).await
        }
        Command::Tail(args) => {
            let hosts = hosts_matching(cli, &args.on)?;
            // `tail` is `logs --follow` with the flag implied, which is the
            // distinction the CLI tree draws between them.
            let followed = job_cmds::LogArgs {
                id: args.id.clone(),
                on: args.on.clone(),
                stderr: args.stderr,
                offset: args.offset,
                follow: true,
            };
            job_cmds::logs(cli, &followed, &hosts).await
        }
        Command::Cancel(args) => {
            let hosts = hosts_matching(cli, &args.on)?;
            job_cmds::cancel(cli, args, &hosts).await
        }
        Command::Resume(args) => {
            let (config, _) = load(cli)?;
            let hosts = exec_hosts_matching(cli, &args.on)?;
            job_cmds::resume(cli, args, &hosts, &config.limits).await
        }
        Command::Mcp(args) => cmd_mcp(cli, args).await,
        Command::Tui(args) => cmd_tui(cli, args).await,
        Command::Serve(args) => cmd_serve(cli, args).await,
        Command::Watch(args) => {
            let hosts = hosts_matching(cli, &args.on)?;
            job_cmds::watch(cli, args, &hosts).await
        }
        // The session verbs are read-only, so they use the plain resolver: a
        // host tagged `no-exec` is somewhere not to *run* things, not somewhere
        // to pretend nobody is working.
        Command::Sessions(args) => {
            let hosts = hosts_matching(cli, &args.on)?;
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
        Command::Attach(args) => {
            let hosts = hosts_matching(cli, "@all")?;
            session_cmds::attach(cli, args, &hosts).await
        }
        Command::Sync(args) => {
            let (config, _) = load(cli)?;
            let resolve = |expression: &str| hosts_matching(cli, expression);
            job_cmds::sync(cli, args, &config, &resolve).await
        }
        Command::Config(sub) => cmd_config(cli, sub).await,
    }
}

async fn cmd_mcp(cli: &Cli, args: &McpArgs) -> Result<ExitCode, String> {
    if !args.stdio {
        return Err(
            "pass --stdio; it is currently the only transport, and HTTP lives in `serve`"
                .to_owned(),
        );
    }
    let (config, inventory) = load(cli)?;
    let transport = transport(&config, false);
    let plans = spacedeck::plan::PlanStore::discover()
        .ok_or_else(|| "no home directory, so there is nowhere to keep plan tokens".to_owned())?;
    let server = spacedeck_server::Spacedeck::new(config, inventory, transport, plans);
    // stdout is the protocol channel from here on, so nothing else may print to
    // it — a stray line makes the transport unparseable to the client.
    spacedeck_server::serve_stdio(server)
        .await
        .map_err(|e| format!("the MCP server stopped: {e}"))?;
    Ok(ExitCode::Success)
}

async fn cmd_tui(cli: &Cli, args: &TuiArgs) -> Result<ExitCode, String> {
    use std::io::IsTerminal as _;

    if !std::io::stdout().is_terminal() {
        // A cockpit needs a terminal, and the alternative is writing escape
        // sequences into somebody's pipe.
        return Err("the cockpit needs a terminal; stdout is not one".to_owned());
    }

    // The same view code either way: only where the data comes from changes,
    // which is the whole reason the data source is a trait.
    let ops: Box<dyn spacedeck_tui::FleetOps> = if let Some(url) = &args.remote {
        let token = std::env::var("SPACEDECK_SERVE_TOKEN")
            .ok()
            .filter(|t| !t.is_empty())
            .or_else(|| args.token.clone())
            .ok_or_else(|| {
                "a bearer token is required for --remote: set SPACEDECK_SERVE_TOKEN".to_owned()
            })?;
        // The profiles come from the local configuration when there is one; the
        // API does not serve them yet, and an empty tab that says so beats a
        // tab that silently claims there are none.
        let profiles = load(cli).map_or_else(
            |_| Vec::new(),
            |(config, _)| {
                config
                    .sync
                    .iter()
                    .map(|(name, profile)| spacedeck_tui::SyncRow {
                        name: name.clone(),
                        direction: profile.direction.to_string(),
                        host_set: profile.host_set(name).unwrap_or_else(|_| "?".to_owned()),
                    })
                    .collect()
            },
        );
        Box::new(spacedeck_tui::HttpOps::new(url, &token)?.with_profiles(profiles))
    } else {
        let (config, inventory) = load(cli)?;
        let transport = transport(&config, false);
        Box::new(spacedeck_tui::NativeOps::new(config, inventory, transport)?)
    };

    spacedeck_tui::run(ops)
        .await
        .map_err(|e| format!("the cockpit stopped: {e}"))?;
    Ok(ExitCode::Success)
}

async fn cmd_serve(cli: &Cli, args: &ServeArgs) -> Result<ExitCode, String> {
    let addr: std::net::SocketAddr = args
        .addr
        .parse()
        .map_err(|e| format!("could not read {:?} as an address: {e}", args.addr))?;
    // The environment first, the flag as a fallback: an argument is visible in
    // `/proc/<pid>/cmdline` to every other user on the machine, which is the
    // same failure class the design keeps secrets out of argv for.
    let token = std::env::var("SPACEDECK_SERVE_TOKEN")
        .ok()
        .filter(|t| !t.is_empty())
        .or_else(|| args.token.clone())
        .unwrap_or_default();
    let (config, inventory) = load(cli)?;
    let transport = transport(&config, false);
    let plans = spacedeck::plan::PlanStore::discover()
        .ok_or_else(|| "no home directory, so there is nowhere to keep plan tokens".to_owned())?;
    let deck = spacedeck_server::Spacedeck::new(config, inventory, transport, plans);

    if !cli.json {
        println!("spacedeck: serving on http://{addr}");
        println!("           every request needs `Authorization: Bearer <token>`");
    }
    spacedeck_server::serve_http(
        deck,
        spacedeck_server::ServeOptions {
            addr,
            token,
            allow_public_bind: args.allow_public_bind,
            cockpit_dir: args.cockpit.clone(),
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(ExitCode::Success)
}

/// Resolves a host-set expression against the configured inventory.
fn hosts_matching(cli: &Cli, expression: &str) -> Result<Vec<spacedeck::Host>, String> {
    let (config, inventory) = load(cli)?;
    let set =
        HostSet::resolve(expression, &inventory, allowlist(cli)).map_err(|e| e.to_string())?;
    resolve_hosts(&set, &inventory, &config)
}

/// Resolves a host set for a verb that will run something on every host in it.
///
/// The extra step over [`hosts_matching`] is the `no-exec` refusal. Queries
/// about jobs, telemetry and sync keep seeing tagged hosts — the tag says
/// "do not run things here", not "pretend this machine does not exist".
fn exec_hosts_matching(cli: &Cli, expression: &str) -> Result<Vec<spacedeck::Host>, String> {
    let hosts = hosts_matching(cli, expression)?;
    if let Some(refusal) = spacedeck::inventory::no_exec_refusal(&hosts) {
        return Err(refusal);
    }
    Ok(hosts)
}

/// The transport the job verbs use.
///
/// A free function rather than a method because the job module has no reason to
/// know about the configuration file, only about how to reach a host.
fn transport_for(cli: &Cli) -> Result<SshTransport, String> {
    let (config, _) = load(cli)?;
    Ok(transport(&config, false))
}

async fn cmd_submit(cli: &Cli, args: &job_cmds::SubmitArgs) -> Result<ExitCode, String> {
    let (config, _) = load(cli)?;
    let limits = config.limits.clone();
    let resolve = |expression: &str| exec_hosts_matching(cli, expression);
    let code = job_cmds::submit(cli, args, &resolve, &limits).await?;
    record(
        &AuditEntry::new(Face::Cli, "submit")
            .on(args.on.as_deref().unwrap_or("<manifest>"))
            .argv(vec![args.manifest.display().to_string()]),
    );
    Ok(code)
}

/// Loads the inventory, or explains why it could not.
fn load(cli: &Cli) -> Result<(spacedeck::Config, Inventory), String> {
    let path = config_file::path(cli.config.as_deref())?;
    let text = std::fs::read_to_string(&path)
        .map_err(|e| format!("could not read {}: {e}", path.display()))?;
    Inventory::from_toml(&text).map_err(|e| format!("{}: {e}", path.display()))
}

fn allowlist(cli: &Cli) -> Allowlist {
    if cli.unsafe_any_host {
        Allowlist::Bypassed
    } else {
        Allowlist::Enforced
    }
}

fn parse_duration(raw: &str) -> Result<Duration, String> {
    config_file::parse_duration(raw)
        .ok_or_else(|| format!("could not read {raw:?} as a duration; try \"30s\" or \"500ms\""))
}

fn transport(config: &spacedeck::Config, accept_new: bool) -> SshTransport {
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
    SshTransport::from_user_config(user)
        .with_host_key_policy(policy)
        .with_connect_timeout(config.defaults.connect_timeout)
}

async fn cmd_run(cli: &Cli, args: &RunArgs) -> Result<ExitCode, String> {
    let (config, inventory) = load(cli)?;
    let set = HostSet::resolve(&args.on, &inventory, allowlist(cli)).map_err(|e| e.to_string())?;
    let hosts = resolve_hosts(&set, &inventory, &config)?;
    if let Some(refusal) = spacedeck::inventory::no_exec_refusal(&hosts) {
        return Err(refusal);
    }

    let script = Script::new(args.argv.clone());
    let wire = WireCommand::default();

    if args.plan {
        let rendered = wire
            .render_script(&script)
            .map_err(|e| format!("could not render the command: {e}"))?;
        output::plan(cli.json, &hosts, &args.argv, &rendered);
        record(
            &AuditEntry::new(Face::Cli, "run")
                .on(&args.on)
                .hosts(hosts.iter().map(|h| h.name.clone()))
                .argv(args.argv.clone())
                .plan_only(),
        );
        return Ok(ExitCode::Success);
    }

    let options = RunOptions {
        max_concurrent: args
            .max_concurrent
            .unwrap_or(config.defaults.max_concurrent),
        timeout: match &args.timeout {
            Some(raw) => parse_duration(raw)?,
            None => config.defaults.command_timeout,
        },
        retries: args.retries,
        ..RunOptions::default()
    };

    let transport = transport(&config, false);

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
        let results = run_streamed(&transport, &hosts, &script, &wire, &options, tx)
            .await
            .map_err(|e| e.to_string())?;
        let _ = printer.await;
        return Ok(Summary::of(&results).exit_code());
    } else {
        exec::run(&transport, &hosts, &script, &wire, &options)
            .await
            .map_err(|e| e.to_string())?
    };

    let summary = Summary::of(&results);
    record(
        &AuditEntry::new(Face::Cli, "run")
            .on(&args.on)
            .hosts(hosts.iter().map(|h| h.name.clone()))
            .argv(args.argv.clone())
            .summary(summary),
    );
    let code = summary.exit_code();
    report(cli, "run", results, args.no_fold);
    Ok(code)
}

async fn cmd_status(cli: &Cli, args: &StatusArgs, gpus_only: bool) -> Result<ExitCode, String> {
    let (config, inventory) = load(cli)?;
    let set = HostSet::resolve(&args.on, &inventory, allowlist(cli)).map_err(|e| e.to_string())?;
    let hosts = resolve_hosts(&set, &inventory, &config)?;

    let transport = transport(&config, false);
    let sampler = Sampler::new(config.defaults.sampler_ttl);

    if args.watch {
        return watch_status(&sampler, &transport, &hosts, &config, args, gpus_only).await;
    }

    let mut taken = sampler
        .sample(&transport, &hosts, config.defaults.max_concurrent)
        .await;

    if gpus_only {
        // A host without GPUs is absent rather than an error.
        taken.retain(|s| !s.gpus.is_empty());
    }
    if args.free {
        taken.retain(spacedeck::telemetry::HostSample::looks_free);
    }

    let unreachable = taken.iter().filter(|s| !s.reachable).count();
    output::status(cli.json, &taken, gpus_only);

    Ok(if taken.is_empty() {
        ExitCode::Success
    } else if unreachable == taken.len() {
        ExitCode::TotalFailure
    } else if unreachable > 0 {
        ExitCode::PartialFailure
    } else {
        ExitCode::Success
    })
}

/// Samples on a timer, emitting NDJSON until interrupted.
///
/// `--watch` is a streaming verb, so it emits the NDJSON shape whether
/// or not `--json` was passed: there is no envelope that could describe a
/// stream without buffering it to completion, which is the one thing a watch
/// must not do.
///
/// Interruption is normal completion here, not a cancellation: the exit code
/// reports the last tick's reachability, the same classification the one-shot
/// form would give.
async fn watch_status(
    sampler: &Sampler,
    transport: &dyn spacedeck::transport::Transport,
    hosts: &[spacedeck::Host],
    config: &spacedeck::Config,
    args: &StatusArgs,
    gpus_only: bool,
) -> Result<ExitCode, String> {
    let interval = parse_duration(&args.interval)?;
    let mut last;

    loop {
        let mut taken = sampler
            .sample(transport, hosts, config.defaults.max_concurrent)
            .await;
        if gpus_only {
            taken.retain(|s| !s.gpus.is_empty());
        }
        if args.free {
            taken.retain(spacedeck::telemetry::HostSample::looks_free);
        }

        for sample in &taken {
            output::stream_event(&spacedeck::contract::StreamEvent::sample(sample.clone()));
        }

        let unreachable = taken.iter().filter(|s| !s.reachable).count();
        last = if taken.is_empty() || unreachable == 0 {
            ExitCode::Success
        } else if unreachable == taken.len() {
            ExitCode::TotalFailure
        } else {
            ExitCode::PartialFailure
        };

        tokio::select! {
            () = tokio::time::sleep(interval) => {}
            _ = tokio::signal::ctrl_c() => break,
        }
    }

    output::stream_event(&spacedeck::contract::StreamEvent::summary(
        spacedeck::contract::Summary {
            total: hosts.len(),
            ok: hosts.len(),
            ..spacedeck::contract::Summary::default()
        },
    ));
    Ok(last)
}

async fn cmd_ping(cli: &Cli, args: &PingArgs) -> Result<ExitCode, String> {
    let (config, inventory) = load(cli)?;
    let set = HostSet::resolve(&args.on, &inventory, allowlist(cli)).map_err(|e| e.to_string())?;
    let hosts = resolve_hosts(&set, &inventory, &config)?;

    let transport = transport(&config, args.accept_new);
    let options = RunOptions {
        max_concurrent: config.defaults.max_concurrent,
        timeout: config.defaults.connect_timeout,
        ..RunOptions::default()
    };
    // `true` is the cheapest thing that proves a session opened and a command
    // ran; ping is deliberately transport-level only.
    let results = exec::run(
        &transport,
        &hosts,
        &Script::new(["true"]),
        &WireCommand::default(),
        &options,
    )
    .await
    .map_err(|e| e.to_string())?;

    // ping's whole purpose is to answer "can I reach these", so the exit code
    // has to carry that answer. Returning Success unconditionally made `ping`
    // useless to a script or an agent: a fleet that was entirely down still
    // reported success.
    let code = Summary::of(&results).exit_code();
    report(cli, "ping", results, true);
    Ok(code)
}

async fn cmd_config(cli: &Cli, sub: &ConfigCommand) -> Result<ExitCode, String> {
    match sub {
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
            output::check(cli.json, &config, &inventory, &probed);
            Ok(ExitCode::Success)
        }
        ConfigCommand::Hosts { on } => {
            let (config, inventory) = load(cli)?;
            let set =
                HostSet::resolve(on, &inventory, allowlist(cli)).map_err(|e| e.to_string())?;
            let hosts = resolve_hosts(&set, &inventory, &config)?;
            output::hosts(cli.json, &hosts);
            Ok(ExitCode::Success)
        }
        ConfigCommand::Print => {
            let (config, _) = load(cli)?;
            let text = toml::to_string_pretty(&config)
                .map_err(|e| format!("could not render the configuration: {e}"))?;
            if cli.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&config)
                        .map_err(|e| format!("could not render the configuration: {e}"))?
                );
            } else {
                print!("{text}");
            }
            Ok(ExitCode::Success)
        }
        ConfigCommand::Init { ssh_config } => {
            let path = ssh_config
                .clone()
                .unwrap_or_else(config_file::default_ssh_config);
            let text = std::fs::read_to_string(&path)
                .map_err(|e| format!("could not read {}: {e}", path.display()))?;
            let proposal = config_file::propose_inventory(&text);
            print!("{}", proposal.rendered);
            eprintln!(
                "spacedeck: proposed {} host(s); {} entry/entries were left commented out \
                 because an uncurated import would put them inside @all",
                proposal.accepted, proposal.skipped
            );
            Ok(ExitCode::Success)
        }
    }
}

/// Maps resolved names onto inventory hosts, honouring the blast-radius cap.
fn resolve_hosts(
    set: &HostSet,
    inventory: &Inventory,
    config: &spacedeck::Config,
) -> Result<Vec<spacedeck::Host>, String> {
    if set.is_empty() {
        return Err("the host set matched no hosts".to_owned());
    }
    if set.len() > config.limits.max_hosts_per_op {
        // The core owns this message. Writing a second one here is how the two
        // drift, and the variant was otherwise dead code.
        return Err(spacedeck::exec::ExecError::TooManyHosts {
            count: set.len(),
            cap: config.limits.max_hosts_per_op,
        }
        .to_string());
    }
    Ok(set
        .hosts()
        .iter()
        .map(|name| {
            inventory
                .get(name)
                .cloned()
                .unwrap_or_else(|| spacedeck::Host {
                    name: name.clone(),
                    addr: name.clone(),
                    peer_addr: None,
                    tags: Vec::new(),
                    gpus: 0,
                    slots: 1,
                    strict_gpu: false,
                    path: None,
                    state_root: None,
                })
        })
        .collect())
}

/// Appends one audit record, reporting a failure without aborting.
///
/// The action has already happened by the time this runs. Swallowing an audit
/// failure silently is what makes an audit trail untrustworthy, so it is said
/// out loud — but it is not a reason to fail a command that succeeded.
fn record(entry: &AuditEntry) {
    let Some(log) = AuditLog::discover() else {
        return;
    };
    if let Err(e) = log.append(entry) {
        eprintln!("spacedeck: could not write the audit record: {e}");
    }
}

fn report(cli: &Cli, command: &str, results: Vec<HostResult>, no_fold: bool) {
    if cli.json {
        let envelope = Envelope::new(command, results);
        match serde_json::to_string(&envelope) {
            Ok(text) => println!("{text}"),
            Err(e) => eprintln!("spacedeck: could not serialise the result: {e}"),
        }
    } else {
        output::human(&results, no_fold);
    }
}
