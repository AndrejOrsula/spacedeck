//! CLI command dispatch and command implementations.

use std::time::Duration;

use super::args::{
    Cli, Command, ConfigCommand, HistoryArgs, LedgerArgs, LedgerBy, McpArgs, PingArgs,
    PlansCommand, RunArgs, ServeArgs, StatusArgs, TuiArgs, UsageArgs, WakeArgs,
};
use super::error::CliError;
use super::output::{SetAside, Sweep};
use super::session_cmds::{AttachArgs, PeekArgs, SessionsArgs, ShellArgs, WatchSessionArgs};
use super::{
    completions, config_file, doctor, job_cmds, migration_cmds, output, qr, schema, session_cmds,
    workflow_cmds,
};
use clap::CommandFactory;
use jiff::Timestamp;
use spacedeck::audit::{AuditEntry, AuditLog, AuditLookupError, Face, Replay};
use spacedeck::contract::{
    Envelope, ErrorCode, ExitCode, HostResult, HostStatus, StreamEvent, StreamRefusal, Summary,
};
use spacedeck::exec::RunOptions;
use spacedeck::hostset::{Allowlist, Usage};
use spacedeck::inventory::{Host, Theme};
use spacedeck::ledger::{By, Ledger};
use spacedeck::local::HostTransport;
use spacedeck::manifest::Window;
use spacedeck::ops::{PingReport, ReadBounds};
use spacedeck::plan::{Gated, PlanError, PlanStore};
use spacedeck::ring::Ring;
use spacedeck::schedule::{PickOptions, ReservationSplit};
use spacedeck::ssh::{HostKeyPolicy, SshTransport};
use spacedeck::statedir::{PruneReport, StateLock};
use spacedeck::telemetry::{BlockingAdmission, HostSample, Sampler};
use spacedeck::transport::Transport;
use spacedeck::usage::{UsageCounter, VerbCount};
use spacedeck::wake::{CheckedRelays, Packet};
use spacedeck::{
    Inventory, Script, WireCommand, audit, capability, contract, env as spacedeck_env, exec,
    hostset, ops, plan, propose, render, ring, schedule, ssh, statedir, telemetry, token, wake,
};
use spacedeck_server::{ServeOptions, Spacedeck};
use std::io::{ErrorKind, IsTerminal};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::{env, fs, future, io, time as std_time};
use tokio::sync::mpsc;
use tokio::{signal, time};

/// The `--json` failure envelope for `error` from `command`.
pub(super) fn json_failure(command: &str, error: &CliError) -> serde_json::Value {
    let mut body = serde_json::json!({
        "schema": contract::SCHEMA,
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
pub(super) async fn dispatch(cli: Cli) -> ExitCode {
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
        Command::Jobs(args) => run_jobs_command(cli, args).await,
        Command::Job(args) => cmd_job(cli, args).await,
        Command::Logs(args) => run_logs_command(cli, args).await,
        Command::Tail(args) => cmd_tail(cli, args).await,
        Command::Cancel(args) => run_cancel_command(cli, args).await,
        Command::Resume(args) => run_resume_command(cli, args).await,
        Command::Mcp(args) => cmd_mcp(cli, args).await,
        Command::Tui(args) => cmd_tui(cli, args).await,
        Command::Serve(args) => cmd_serve(cli, args).await,
        Command::Watch(args) => run_watch_command(cli, args).await,
        Command::Workflow(command) => workflow_cmds::run(cli, command).await,
        Command::Sessions(_) | Command::Peek(_) | Command::WatchSession(_) | Command::Attach(_) => {
            run_session_command(cli).await
        }
        Command::Sync(args) => run_sync_command(cli, args).await,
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
            completions::emit(&mut <Cli as CommandFactory>::command(), args.shell);
            Ok(ExitCode::Success)
        }
    }
}

/// `jobs`, over the read-only resolution of its `--on`.
async fn run_jobs_command(cli: &Cli, args: &job_cmds::JobsArgs) -> Result<ExitCode, CliError> {
    let (config, inventory) = load(cli)?;
    let hosts = resolved_hosts(cli, args.on(), &inventory, &config, Usage::ReadOnly)?;
    cmd_jobs(cli, args, &hosts, &config, inventory.hosts()).await
}

/// `logs`, over the hosts its `--on` matches.
async fn run_logs_command(cli: &Cli, args: &job_cmds::LogArgs) -> Result<ExitCode, CliError> {
    let (config, _) = load(cli)?;
    let hosts = hosts_matching(cli, &args.on)?;
    job_cmds::logs(cli, args, &hosts, ReadBounds::of(&config)).await
}

/// `cancel`, recorded in the trail once it has answered.
async fn run_cancel_command(cli: &Cli, args: &job_cmds::CancelArgs) -> Result<ExitCode, CliError> {
    let (config, _) = load(cli)?;
    let hosts = hosts_matching(cli, &args.on)?;
    let code = job_cmds::cancel(cli, args, &hosts, ReadBounds::of(&config)).await?;
    record_action(
        "cancel",
        &args.on,
        &hosts,
        vec![cancel_selector(args)],
        args.plan,
    );
    Ok(code)
}

/// `watch`, recorded in the trail once it has answered.
async fn run_watch_command(cli: &Cli, args: &job_cmds::WatchArgs) -> Result<ExitCode, CliError> {
    let (config, inventory) = load(cli)?;
    let hosts = resolved_hosts(cli, &args.on, &inventory, &config, Usage::ReadOnly)?;
    let code = job_cmds::watch(cli, args, &hosts, &config, inventory.hosts()).await?;
    record_action("watch", &args.on, &hosts, vec![args.gang_id.clone()], false);
    Ok(code)
}

/// `sync`, recorded in the trail with the placement it actually used.
async fn run_sync_command(cli: &Cli, args: &job_cmds::SyncArgs) -> Result<ExitCode, CliError> {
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
        // A preview contacted the hosts, so it is not a plan; its flag
        // keeps the record from reading as a transfer.
        if args.preview {
            vec![args.profile.clone(), "--preview".to_owned()]
        } else {
            vec![args.profile.clone()]
        },
        args.plan,
    );
    Ok(code)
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
        ReadBounds::of(&config),
        Ring::discover(config.defaults.ring_samples),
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
        .with_code(ErrorCode::InvalidArguments));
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
    let plans = PlanStore::discover()
        .ok_or_else(|| "no home directory, so there is nowhere to keep plan tokens".to_owned())?;
    let usage = UsageCounter::if_enabled(&config.usage);
    let server = spacedeck_server::Spacedeck::new(
        config,
        inventory,
        transport,
        plans,
        audit::AuditLog::discover(),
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
    let remote_token = tui_remote_token(args)?;

    if !io::stdout().is_terminal() {
        // A cockpit needs a terminal, and the alternative is writing escape
        // sequences into somebody's pipe.
        return Err("the cockpit needs a terminal; stdout is not one"
            .to_owned()
            .into());
    }

    let (ops, placement, theme) = tui_runtime(cli, args, remote_token).await?;
    spacedeck_tui::run(ops, placement, theme)
        .await
        .map_err(|e| CliError::total_failure(format!("the cockpit stopped: {e}")))?;
    Ok(ExitCode::Success)
}

fn tui_remote_token(args: &TuiArgs) -> Result<Option<String>, CliError> {
    match &args.remote {
        Some(_) => resolve_secret(
            "SPACEDECK_SERVE_TOKEN",
            env::var("SPACEDECK_SERVE_TOKEN").ok(),
            "--token",
            args.token.as_deref(),
        ),
        None => Ok(None),
    }
}

async fn tui_runtime(
    cli: &Cli,
    args: &TuiArgs,
    remote_token: Option<String>,
) -> Result<
    (
        Box<dyn spacedeck_tui::FleetOps>,
        spacedeck_tui::Placement,
        Theme,
    ),
    CliError,
> {
    // The same view code either way: only where the data comes from changes,
    // which is the whole reason the data source is a trait.
    // Suspend unless the native path says otherwise: a browser-facing remote
    // cockpit has no zellij to ask for a pane.
    let placement = spacedeck_tui::Placement::Suspend;
    // `NO_COLOR` wins over the configuration wherever the cockpit runs, which
    // includes `--remote`: it is a statement about this terminal.
    let Some(url) = &args.remote else {
        return local_tui_runtime(cli);
    };
    let token = remote_token.ok_or_else(|| {
        "a bearer token is required for --remote: set SPACEDECK_SERVE_TOKEN".to_owned()
    })?;
    // The profiles come from the *server*, which is the machine whose
    // fleet this is driving. Reading the local configuration instead —
    // which is what this did — showed a laptop its own profiles while it
    // acted on somebody else's hosts, and a profile's host set only means
    // anything against the inventory it was written for.
    let ops = spacedeck_tui::HttpOps::try_new(url, &token)?;
    let profiles = ops.fetch_sync_profiles().await.unwrap_or_default();
    let ops: Box<dyn spacedeck_tui::FleetOps> = Box::new(ops.with_profiles(profiles));
    let theme = spacedeck_tui::resolve_theme(Theme::default());
    Ok((ops, placement, theme))
}

fn local_tui_runtime(
    cli: &Cli,
) -> Result<
    (
        Box<dyn spacedeck_tui::FleetOps>,
        spacedeck_tui::Placement,
        Theme,
    ),
    CliError,
> {
    let (config, inventory) = load(cli)?;
    let transport = transport(&config, false);
    // The path the CLI already resolved, handed over rather than
    // rediscovered: `--config`, `$SPACEDECK_CONFIG` and the XDG default
    // were settled once, and two answers to "which file is this" is one
    // too many when one of them decides where a host gets written.
    let path = config_file::path(cli.config.as_deref()).ok();
    let placement = spacedeck_tui::resolve_placement(config.tui.open_in);
    let theme = spacedeck_tui::resolve_theme(config.tui.theme);
    let ops: Box<dyn spacedeck_tui::FleetOps> = Box::new(
        spacedeck_tui::NativeOps::try_new(config, inventory, transport)?.with_config_path(path),
    );
    Ok((ops, placement, theme))
}

async fn cmd_serve(cli: &Cli, args: &ServeArgs) -> Result<ExitCode, CliError> {
    refuse_unsafe_any_host(cli, "serve")?;
    let options = serve_options(args)?;
    let addr = options.addr;
    // Checked before the configuration loads and before the banner: a
    // missing or doubled token and a public bind all stop the listener, and
    // they used to be reported underneath a line saying it was serving.
    spacedeck_server::check_servable(&options).map_err(|e| e.to_string())?;
    let deck = serving_deck(cli)?;

    if !cli.json {
        print_serve_banner(addr, &options);
    }
    // Every `ServeError` is refused before the listener is up — no token, a
    // public bind, a port that cannot be bound — so this stays a usage error:
    // nothing was served.
    spacedeck_server::serve_http(deck, options)
        .await
        .map_err(|e| e.to_string())?;
    Ok(ExitCode::Success)
}

/// Prints the banner on standard error, with the address as a QR code when
/// standard error is a terminal.
fn print_serve_banner(addr: SocketAddr, options: &ServeOptions) {
    for line in serve_banner(addr, options) {
        eprintln!("{line}");
    }
    // The phone's way in: scan, open, install. Only on a terminal, where
    // the blocks render; in a log they would be noise.
    if IsTerminal::is_terminal(&io::stderr())
        && let Some(code) = qr::render(&format!("http://{addr}/"))
    {
        eprintln!("{code}");
    }
}

/// The deck `serve` answers from: the configuration, its plan store and the
/// schema it publishes.
fn serving_deck(cli: &Cli) -> Result<Spacedeck, CliError> {
    let (config, inventory) = load(cli)?;
    let transport = transport(&config, false);
    let plans = PlanStore::discover()
        .ok_or_else(|| "no home directory, so there is nowhere to keep plan tokens".to_owned())?;
    let usage = UsageCounter::if_enabled(&config.usage);
    Ok(Spacedeck::new(
        config,
        inventory,
        transport,
        plans,
        audit::AuditLog::discover(),
        usage,
    )
    .with_schema(schema_value()?))
}

/// The listener's options, from the flags and the token variables.
fn serve_options(args: &ServeArgs) -> Result<ServeOptions, CliError> {
    let addr: SocketAddr = args
        .addr
        .parse()
        .map_err(|e| format!("could not read {:?} as an address: {e}", args.addr))?;
    // The environment is the preferred way in: an argument is visible in
    // `/proc/<pid>/cmdline` to every other user on the machine, which is the
    // same failure class the design keeps secrets out of argv for. Both given and
    // different is refused rather than resolved.
    let token = resolve_secret(
        "SPACEDECK_SERVE_TOKEN",
        env::var("SPACEDECK_SERVE_TOKEN").ok(),
        "--token",
        args.token.as_deref(),
    )?
    .unwrap_or_default();
    // The second token, which opens the reads and nothing else. The same
    // string for both is refused by `check_servable` below.
    let readonly_token = resolve_secret(
        "SPACEDECK_SERVE_READONLY_TOKEN",
        env::var("SPACEDECK_SERVE_READONLY_TOKEN").ok(),
        "--readonly-token",
        args.readonly_token.as_deref(),
    )?
    .filter(|t| !t.is_empty());
    Ok(ServeOptions {
        addr,
        token,
        readonly_token,
        allow_public_bind: args.allow_public_bind,
        cockpit_dir: args.cockpit.clone(),
        mcp_origins: args.mcp_origins.clone(),
    })
}

/// The lines `serve` prints on standard error before it listens.
fn serve_banner(addr: SocketAddr, options: &ServeOptions) -> Vec<String> {
    let mut lines = vec![
        format!("spacedeck: serving on http://{addr}"),
        // Precise about which requests. The cockpit bundle and `/health` are
        // deliberately open — a browser has to load the bundle before it can
        // send anything — and somebody putting this behind a proxy needs to
        // know that rather than infer it from "every request".
        "           every API request needs `Authorization: Bearer <token>`".to_owned(),
        "           the cockpit bundle and /health are served without one".to_owned(),
    ];
    // Where the browser cockpit is and how a token gets into it, without
    // the token: this banner lands in terminal scrollback and unit logs.
    // Nothing else said the page takes `?token=` or has a token field.
    if let Some(dir) = &options.cockpit_dir {
        lines.push(cockpit_banner_line(addr, dir));
    }
    if options.readonly_token.is_some() {
        lines.push(
            "           a second token is configured: it reads the fleet and cannot run \
             on it"
                .to_owned(),
        );
    }
    lines
}

/// Where the banner says the cockpit is.
///
/// Only a URL that opens the cockpit: a directory without `cockpit.js`
/// serves the fallback page, and a wildcard address is not one a phone
/// can open — both used to be printed as the cockpit's address.
fn cockpit_banner_line(addr: SocketAddr, dir: &Path) -> String {
    if !dir.join("cockpit.js").is_file() {
        format!(
            "           no cockpit.js in {}: the page will say the bundle did not load",
            dir.display()
        )
    } else if addr.ip().is_unspecified() {
        format!(
            "           cockpit: http://<this machine's address>:{}/ (paste the token \
             under Browser controls, or add ?token=<token> once)",
            addr.port()
        )
    } else {
        format!(
            "           cockpit: http://{addr}/ (paste the token under Browser controls, \
             or open http://{addr}/?token=<token> once)"
        )
    }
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
pub(super) fn resolve_secret(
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
    hostset::resolve_hosts(expression, inventory, allowlist(cli), &config.limits, usage)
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
pub(super) fn transport_for(cli: &Cli) -> Result<HostTransport, CliError> {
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
    let digest = fs::read_to_string(&args.manifest)
        .ok()
        .map(|text| token::digest(&text));
    let mut entry = AuditEntry::new(Face::Cli, "submit")
        .on(&placement.on)
        .hosts(placement.hosts)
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
fn read_ssh_config(cli: &Cli, path: &Path) -> Result<String, CliError> {
    fs::read_to_string(path).map_err(|e| {
        if e.kind() == ErrorKind::NotFound {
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
                .with_code(ErrorCode::InvalidArguments)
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
pub(super) fn load(cli: &Cli) -> Result<(spacedeck::Config, Inventory), CliError> {
    use spacedeck::contract::ErrorCode;

    let path = config_file::path(cli.config.as_deref())
        .map_err(|e| CliError::usage(e).with_code(ErrorCode::InvalidArguments))?;
    let text = read_config_once(&path).map_err(|e| {
        if e.kind() == ErrorKind::NotFound {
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
fn missing_inventory_hint(explicit: Option<&Path>, path: &Path) -> String {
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
fn read_config_once(path: &Path) -> io::Result<String> {
    static CACHE: Mutex<Option<(PathBuf, String)>> = Mutex::new(None);
    if let Ok(guard) = CACHE.lock()
        && let Some((cached, text)) = guard.as_ref()
        && cached == path
    {
        return Ok(text.clone());
    }
    let text = fs::read_to_string(path)?;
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
    CliError::usage(message).with_code(ErrorCode::InvalidArguments)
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

pub(super) fn transport(config: &spacedeck::Config, accept_new: bool) -> HostTransport {
    let user = config
        .defaults
        .user
        .clone()
        .or_else(|| env::var("USER").ok())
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
    hosts: &[Host],
    aside: &SetAside,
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
#[allow(clippy::too_many_arguments)]
async fn spend_plan_token(
    token: &str,
    expression: &str,
    hosts: &[spacedeck::Host],
    config: &spacedeck::Config,
    script: &Script,
    options: &RunOptions,
    pick: Option<&PickOptions>,
    transport: &dyn Transport,
) -> Result<(), CliError> {
    let Some(store) = PlanStore::discover() else {
        return Err(CliError::usage(
            "there is no plan store on this machine, so there is no token to spend".to_owned(),
        ));
    };
    let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
    let identities: Vec<_> = hosts
        .iter()
        .map(|host| Transport::approval_identity(transport, host))
        .collect::<Result<_, _>>()?;
    // The pick's policy is bound as on the MCP and HTTP faces, so a
    // token minted for a picked run there is spendable here and nowhere else.
    let payload = spacedeck::plan::RunApproval::new(script, options, &config.limits, &identities)
        .with_pick(pick)
        .payload();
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
            plan::check(&store, &request, autoconfirm, plan::now_secs())
        })
        .await??;
    match gated {
        Gated::Proceed { entry } => {
            if let Some(entry) = entry {
                record(&entry.picked(pick.is_some()));
            }
            Ok(())
        }
        // Unreachable with a token in hand — `check` only mints when none was
        // given — and a refusal rather than a silent execution if it ever is.
        Gated::Confirm { .. } => Err(CliError::classified(
            format!("plan token {token:?} was not accepted"),
            ErrorCode::PlanRefused,
        )),
    }
}

/// The audit record of a `run`, with everything a replay needs: the argv,
/// the working directory, the environment names, the script's path.
fn run_entry(args: &RunArgs, expression: &str, hosts: &[Host], recorded: &[String]) -> AuditEntry {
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
) -> Result<(Vec<spacedeck::Host>, SetAside), CliError> {
    let ReservationSplit {
        kept: hosts,
        excluded: reserved,
    } = schedule::split_by_reservation_now(hosts, expression);
    if hosts.is_empty() {
        return Err(CliError::classified(
            schedule::reserved_refusal(expression, &reserved),
            ErrorCode::NoEligibleHost,
        )
        .with_excluded(reserved));
    }
    let aside = SetAside {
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
    pick: Option<&PickOptions>,
    plan: bool,
) -> Result<(Vec<spacedeck::Host>, SetAside), CliError> {
    match pick {
        Some(options) => picked_host(config, transport, hosts, expression, options, plan).await,
        None => unreserved_hosts(hosts, expression, plan),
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
    options: &PickOptions,
    plan: bool,
) -> Result<(Vec<spacedeck::Host>, SetAside), CliError> {
    let client = spacedeck::jobs::JobClient::new(transport);
    let sampler = job_cmds::placement_sampler(config);
    let pick = Box::pin(schedule::pick_host(
        &client,
        &hosts,
        expression,
        options,
        Some(&sampler),
        Timestamp::now(),
    ))
    .await;
    let Some(chosen) = pick
        .chosen
        .as_deref()
        .and_then(|name| hosts.into_iter().find(|host| host.name == name))
    else {
        return Err(
            CliError::classified(pick.refusal(expression), ErrorCode::NoEligibleHost)
                .with_excluded(pick.excluded),
        );
    };
    if !plan {
        eprintln!("picked {}", chosen.name);
    }
    let aside = SetAside {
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
pub(super) fn parse_window(raw: &str) -> Result<Window, String> {
    let parts: Vec<&str> = raw.split(',').map(str::trim).collect();
    let [tz, open, close] = parts.as_slice() else {
        return Err(format!(
            "--window {raw:?} is not TZ,HH:MM,HH:MM, as in Europe/Paris,22:00,06:00"
        ));
    };
    let window = Window {
        tz: (*tz).to_owned(),
        open: (*open).to_owned(),
        close: (*close).to_owned(),
        all_day: Vec::new(),
    };
    window
        .contains(Timestamp::now())
        .map_err(|error| format!("--window {raw:?}: {error}"))?;
    Ok(window)
}

#[allow(clippy::too_many_lines)]
async fn cmd_run(cli: &Cli, args: &RunArgs) -> Result<ExitCode, CliError> {
    let (expression, command) = run_target(args)?;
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
    let pick = args.pick_options()?;
    let (hosts, aside) = run_targets(
        &config,
        &transport,
        hosts,
        expression,
        pick.as_ref(),
        args.plan,
    )
    .await?;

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
    let run = RunLine {
        args,
        expression,
        script: &script,
        wire: &wire,
        options: &options,
        transport: &transport,
        recorded: &recorded,
    };

    execute_run(cli, &run, hosts, &aside, &config, pick.as_ref()).await
}

/// Spends `--plan-token` when one was given, then runs the line streamed or
/// collected.
async fn execute_run(
    cli: &Cli,
    run: &RunLine<'_>,
    hosts: Vec<Host>,
    aside: &SetAside,
    config: &spacedeck::Config,
    pick: Option<&PickOptions>,
) -> Result<ExitCode, CliError> {
    if let Some(token) = &run.args.plan_token {
        spend_plan_token(
            token,
            run.expression,
            &hosts,
            config,
            run.script,
            run.options,
            pick,
            run.transport,
        )
        .await?;
    }

    // `--stream` is defined as the NDJSON shape: a single envelope
    // cannot express a stream without buffering until completion, which is the
    // one thing stream mode exists to avoid.
    if run.args.stream {
        run_streamed(run, &hosts, aside).await
    } else {
        run_collected(cli, run, hosts, aside).await
    }
}

/// What one `run` sends, and where its record comes from, once it is past
/// `--plan`.
struct RunLine<'a> {
    /// The parsed command line.
    args: &'a RunArgs,
    /// The host expression the command line named.
    expression: &'a str,
    /// The payload.
    script: &'a Script,
    /// How the payload is rendered for the wire.
    wire: &'a WireCommand,
    /// The fan-out options.
    options: &'a RunOptions,
    /// The transport the fan-out uses.
    transport: &'a HostTransport,
    /// The argv the audit record keeps.
    recorded: &'a [String],
}

/// The target expression and command of `run`, with a trailing spacedeck flag
/// noted when the command was not separated by `--`.
fn run_target(args: &RunArgs) -> Result<(&str, &[String]), CliError> {
    // Before the inventory: a misplaced flag is a mistake in the line, and
    // it should be named even where no inventory exists yet.
    let (expression, command) = args
        .target()
        .map_err(|message| CliError::usage(message).with_code(ErrorCode::InvalidArguments))?;
    if !args.is_separated() {
        note_trailing_spacedeck_flags(command);
    }
    Ok((expression, command))
}

/// `run --stream`: one NDJSON event per line, closed by one `summary`.
async fn run_streamed(
    run: &RunLine<'_>,
    hosts: &[Host],
    aside: &SetAside,
) -> Result<ExitCode, CliError> {
    let RunLine {
        args,
        expression,
        script,
        wire,
        options,
        transport,
        recorded,
    } = *run;
    // A pick's choice is the stream's first object, written before the
    // printer starts, so no line event can precede it.
    let placed = aside
        .placement_event()
        .inspect(output::stream_event)
        .is_some();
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
        result = exec::run_streamed(transport, hosts, script, wire, options, tx) => Some(result),
        _ = signal::ctrl_c() => None,
    };
    // Either way the sender is gone by now, so the printer has drained.
    // Awaiting it before writing anything else keeps the closing line last.
    let _ = printer.await;

    // Ctrl-C now stops the fleet as well as the stream. Closing the channel
    // signals nothing to the far side, so for a long time this printed a
    // `cancelled` summary over commands that ran on to completion.
    if streamed.is_none() {
        cancel_remote_payloads(transport, hosts, options).await;
    }

    let (summary, code) = if let Some(result) = streamed {
        let results = match result {
            Ok(results) => results,
            // A preflight refusal (the render, the stdin payload) stops the
            // fan-out before any host starts. Without a pick nothing has been
            // written yet and the refusal answers as everywhere else; after a
            // pick's `placement` the stream has begun, so it closes as every
            // stream does, with one failed `summary` that carries the
            // refusal's sentence and class, and the sentence also
            // goes to stderr for a person.
            Err(error) if placed => {
                let error = CliError::from(error);
                let summary = Summary {
                    total: hosts.len(),
                    ..Summary::default()
                };
                let refusal = StreamRefusal {
                    error: error.message.clone(),
                    code: error.code,
                    host: error.host.clone(),
                    retryable: error.retryable,
                };
                output::stream_event(&StreamEvent::refused_summary(summary, refusal));
                eprintln!("spacedeck: {}", error.message);
                return Ok(error.exit);
            }
            Err(error) => return Err(error.into()),
        };
        let summary = Summary::of(&results);
        (summary, summary.exit_code())
    } else {
        let summary = Summary {
            total: hosts.len(),
            cancelled: hosts.len(),
            ..Summary::default()
        };
        output::stream_event(&StreamEvent::summary(summary));
        (summary, ExitCode::Cancelled)
    };
    // This branch returned before reaching the audit call below, so a
    // `run --stream` left no record while the same command without the flag
    // left one — a hole of exactly the shape 03 forbids.
    record(&run_entry(args, expression, hosts, recorded).summary(summary));
    Ok(code)
}

/// `run` without `--stream`: one envelope, or the folded human table, once
/// every host has answered.
async fn run_collected(
    cli: &Cli,
    run: &RunLine<'_>,
    hosts: Vec<Host>,
    aside: &SetAside,
) -> Result<ExitCode, CliError> {
    let RunLine {
        args,
        expression,
        script,
        wire,
        options,
        transport,
        recorded,
    } = *run;
    // The same rail as `--stream`, which had it and this did not: without a
    // handler the signal's default disposition killed the client where the CLI spec's
    // table says 4, and left the fleet running whatever it had started.
    let finished = tokio::select! {
        result = exec::run(transport, &hosts, script, wire, options) => Some(result),
        _ = signal::ctrl_c() => None,
    };
    let Some(result) = finished else {
        cancel_remote_payloads(transport, &hosts, options).await;
        let summary = Summary {
            total: hosts.len(),
            cancelled: hosts.len(),
            ..Summary::default()
        };
        record(&run_entry(args, expression, &hosts, recorded).summary(summary));
        return Ok(ExitCode::Cancelled);
    };
    let results = result?;

    let summary = Summary::of(&results);
    record(&run_entry(args, expression, &hosts, recorded).summary(summary));
    let code = summary.exit_code();
    if args.diff {
        output::diff(cli.json, &results);
    } else {
        report(cli, "run", results, args.no_fold, aside);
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
    let carried = spacedeck_env::carried(&args.env)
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
    transport: &dyn Transport,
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
pub(super) fn blocking_reads() -> &'static BlockingAdmission {
    static ADMISSION: OnceLock<BlockingAdmission> = OnceLock::new();
    ADMISSION.get_or_init(|| BlockingAdmission::new(telemetry::DEFAULT_BLOCKING_READS))
}

async fn cmd_status(cli: &Cli, args: &StatusArgs, gpus_only: bool) -> Result<ExitCode, CliError> {
    let (config, inventory) = load(cli)?;
    if args.last {
        return status_last_of(cli, &config, gpus_only).await;
    }
    let hosts = resolved_hosts(cli, args.on(), &inventory, &config, Usage::ReadOnly)?;
    if let Some(window) = &args.idle {
        return gpus_idle_of(cli, args, &hosts, &config, window, gpus_only).await;
    }

    let transport = transport(&config, false);
    let sampler = Sampler::new(config.defaults.sampler_ttl)
        .with_deadline(config.defaults.telemetry_timeout)
        .with_ring(
            Ring::discover(config.defaults.ring_samples).map(|ring| ring.with_sampled_by("cli")),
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
    sweep_status(cli, args, gpus_only, &sampler, &transport, &hosts, &config).await
}

/// `status --last`, refused under `gpus`.
async fn status_last_of(
    cli: &Cli,
    config: &spacedeck::Config,
    gpus_only: bool,
) -> Result<ExitCode, CliError> {
    if gpus_only {
        return Err(
            "--last belongs to `status`; `gpus --idle` is the ring's other reader"
                .to_owned()
                .into(),
        );
    }
    status_last(cli, config).await
}

/// `gpus --idle`, refused under `status`.
async fn gpus_idle_of(
    cli: &Cli,
    args: &StatusArgs,
    hosts: &[spacedeck::Host],
    config: &spacedeck::Config,
    window: &str,
    gpus_only: bool,
) -> Result<ExitCode, CliError> {
    if !gpus_only {
        return Err(
            "--idle belongs to `gpus`; `status --last` is the ring's other reader"
                .to_owned()
                .into(),
        );
    }
    gpus_idle(cli, args, hosts, config, window).await
}

/// One `status` or `gpus` sweep, printed as it arrives or once it is whole.
async fn sweep_status(
    cli: &Cli,
    args: &StatusArgs,
    gpus_only: bool,
    sampler: &Sampler,
    transport: &HostTransport,
    hosts: &[spacedeck::Host],
    config: &spacedeck::Config,
) -> Result<ExitCode, CliError> {
    let view = output::View {
        gpus_only,
        procs: args.procs,
    };
    let streaming = !cli.json && !args.free;
    if streaming {
        output::print_header(gpus_only);
    }
    let mut taken = sampler
        .sample_each(transport, hosts, config.defaults.max_concurrent, |sample| {
            // The same rule the buffered path applies below: in the GPU
            // view a host with no cards is absent, but an unreachable one
            // established nothing and stays.
            if streaming && !(gpus_only && sample.reachable && sample.gpus.is_empty()) {
                output::print_row(sample, view);
            }
        })
        .await;

    // Reachability is a fact about the sweep, not about the rows a filter kept.
    // Scoring the filtered list instead is how `gpus` over a fleet that was
    // entirely down came to print "no hosts matched" and exit 0 — the same
    // answer a healthy fleet of CPU boxes gives — and how `--free` would score
    // a sweep with one host down and two merely busy as a total failure.
    let swept = Sweep::of(&taken);
    filter_swept(args, gpus_only, transport, hosts, &mut taken, config).await;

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

/// Drops the sampled rows the view does not show: hosts without cards under
/// `gpus`, and hosts that cannot take a placement under `--free`.
async fn filter_swept(
    args: &StatusArgs,
    gpus_only: bool,
    transport: &dyn Transport,
    hosts: &[spacedeck::Host],
    taken: &mut Vec<HostSample>,
    config: &spacedeck::Config,
) {
    if gpus_only {
        // A host without GPUs is absent rather than an error, but the
        // probe has to have established that much. An unreachable host
        // established nothing, so it stays and says so.
        taken.retain(|s| !s.reachable || !s.gpus.is_empty());
    }
    if args.free {
        retain_placement_candidates(transport, hosts, taken, config.defaults.max_concurrent).await;
    }
}

/// `status --last`: the last sweep's summary, when it is fresh.
///
/// Ten minutes is the freshness rule, applied here rather than by the reader:
/// a prompt that printed a two-day-old `▲16` would be lying in the place a
/// person looks most.
async fn status_last(cli: &Cli, config: &spacedeck::Config) -> Result<ExitCode, CliError> {
    const FRESH_MS: u64 = 10 * 60 * 1000;
    let summary = match Ring::discover(config.defaults.ring_samples) {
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
    .filter(|s| ring::now_unix_ms().saturating_sub(s.at) <= FRESH_MS);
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
    let Some(ring) = Ring::discover(config.defaults.ring_samples) else {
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
            let report = ring::idle_over_result(
                &ring,
                &names,
                u64::try_from(window.as_millis()).unwrap_or(u64::MAX),
                threshold,
                ring::now_unix_ms(),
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
fn note_skipped_lines(skipped: usize, path: &Path) {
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
    let ledger = Ledger::discover().ok_or_else(|| {
        "no state directory: neither an absolute $XDG_STATE_HOME nor an absolute $HOME is set"
            .to_owned()
    })?;
    let now = ring::now_unix_ms();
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
        LedgerBy::Manifest => By::Manifest,
        LedgerBy::Actor => By::Actor,
        LedgerBy::Host => By::Host,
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
    transport: &dyn Transport,
    hosts: &[spacedeck::Host],
    taken: &mut Vec<HostSample>,
    max_concurrent: usize,
) {
    use std::collections::BTreeMap;

    let client = spacedeck::jobs::JobClient::new(transport);
    // Fanned out in the core: serially, this made `--free` cost a round trip
    // per host on top of the sweep it filters, which is the one place a filter
    // should not be the slowest part of the command.
    let occupancies = ops::capacity(&client, hosts, max_concurrent.max(1)).await;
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
        HostSample::looks_free(sample) && free.get(&sample.host).copied().unwrap_or(0) > 0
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
    transport: &dyn Transport,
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
    let mut counts = Summary::default();

    // One handler for the whole watch, not one per branch. `tokio::signal::ctrl_c`
    // registers a fresh stream each time it is called, and a signal delivered
    // while no stream is being polled is dropped — so two calls per iteration
    // left a gap between the sweep and the sleep in which Ctrl-C did nothing
    // at all. Measured: a watch interrupted in that window ran on until it was
    // killed.
    let interrupted = signal::ctrl_c();
    tokio::pin!(interrupted);

    loop {
        let tick_began = time::Instant::now();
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
        let tick = watch_tick(
            sampler, transport, hosts, config, args, gpus_only, streaming,
        );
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
        counts = Summary {
            total: swept.total,
            ok: swept.total - swept.unreachable,
            unreachable: swept.unreachable,
            ..Summary::default()
        };

        // A watch starts its next sweep after the current one completes, so slower hosts can stretch the sample interval.
        //
        // A sweep slower than the interval means the fleet cannot be polled
        // that fast; the next one starts immediately rather than trying to
        // catch up, because sampling is not work that can be batched and a
        // backlog of them would only ever report staler numbers.
        let remaining = interval.saturating_sub(tick_began.elapsed());
        tokio::select! {
            () = time::sleep(remaining) => {}
            _ = &mut interrupted => break,
        }
    }

    output::stream_event(&StreamEvent::summary(counts));
    // The CLI spec's exit table says 4 is "cancelled by user/signal". A watch used to
    // return whatever its last tick scored, so a script could not tell "the
    // fleet is healthy" from "I stopped looking" — and the two are the same
    // number whenever the fleet happens to be fine.
    Ok(ExitCode::Cancelled)
}

/// One tick of a status watch: a sweep streamed as it arrives, or, under
/// `--free`, once the placement filter has seen all of it.
async fn watch_tick(
    sampler: &Sampler,
    transport: &dyn Transport,
    hosts: &[spacedeck::Host],
    config: &spacedeck::Config,
    args: &StatusArgs,
    gpus_only: bool,
    streaming: bool,
) -> Sweep {
    let mut taken = sampler
        .sample_each(transport, hosts, config.defaults.max_concurrent, |sample| {
            if streaming && !(gpus_only && sample.reachable && sample.gpus.is_empty()) {
                output::stream_event(&StreamEvent::sample(sample.clone()));
            }
        })
        .await;
    let swept = Sweep::of(&taken);
    filter_swept(args, gpus_only, transport, hosts, &mut taken, config).await;
    if args.free {
        for sample in &taken {
            output::stream_event(&StreamEvent::sample(sample.clone()));
        }
    }
    swept
}

async fn cmd_ping(cli: &Cli, args: &PingArgs) -> Result<ExitCode, CliError> {
    let (config, inventory) = load(cli)?;
    let hosts = resolved_hosts(cli, args.on(), &inventory, &config, Usage::ReadOnly)?;

    let transport = transport(&config, args.accept_new);
    let deadline = ping_deadline(args)?;
    // One handler for the whole wait, pinned before the first probe, as
    // `watch_status` does. `tokio::signal::ctrl_c` registers a fresh stream
    // each time it is called, and a signal delivered while no stream is being
    // polled is dropped — so a handler created per round inside the sleep
    // left every probe uncovered: Ctrl-C during the first round's probe took
    // the signal's default disposition (dead by signal, no envelope), and in
    // later rounds the earlier-installed handler swallowed it and the wait
    // ran on. Only `--wait` listens: a one-shot `ping` keeps the default
    // disposition like every other one-shot verb.
    let interrupted = ping_interrupted(deadline.is_some());
    tokio::pin!(interrupted);
    // What the last completed round saw, for an interrupt during a probe:
    // empty when the first round never finished.
    let mut last: Vec<HostResult> = Vec::new();
    let results = loop {
        // One probe for every face. The CLI renders the core's rows
        // into its own envelope and nothing else.
        let round = async {
            ops::ping_all(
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
        let all_up = results.iter().all(|r| r.status == HostStatus::Ok);
        let Some(until) = deadline.filter(|_| !all_up) else {
            break results;
        };
        // The pause never reaches past the deadline, so the wait overshoots
        // by at most the last probe, never by a whole round.
        let now = std_time::Instant::now();
        if now >= until {
            break results;
        }
        let pause = until.saturating_duration_since(now).min(PING_WAIT_ROUND);
        note_waiting(cli, &results);
        tokio::select! {
            () = time::sleep(pause) => {}
            () = &mut interrupted => {
                output::ping(cli.json, &results);
                return Ok(ExitCode::Cancelled);
            }
        }
        if std_time::Instant::now() >= until {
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

/// When `ping --wait` gives up, or `None` for a one-shot `ping`.
fn ping_deadline(args: &PingArgs) -> Result<Option<std_time::Instant>, CliError> {
    Ok(match &args.wait {
        Some(raw) => Some(
            std_time::Instant::now()
                .checked_add(parse_duration(raw).map_err(invalid_arguments)?)
                .ok_or_else(|| {
                    format!("wait duration {raw:?} exceeds the supported deadline range")
                })?,
        ),
        None => None,
    })
}

/// Completes on Ctrl-C while `waiting`, and never otherwise.
async fn ping_interrupted(waiting: bool) {
    // A handler that could not be installed leaves the default
    // disposition in place rather than cancelling the wait at once.
    if waiting && signal::ctrl_c().await.is_ok() {
        return;
    }
    future::pending::<()>().await;
}

/// Names the hosts a `ping --wait` round is still waiting for, for a person.
fn note_waiting(cli: &Cli, results: &[HostResult]) {
    if !cli.json {
        let down: Vec<&str> = results
            .iter()
            .filter(|r| r.status != HostStatus::Ok)
            .map(|r| r.host.as_str())
            .collect();
        eprintln!("waiting for {}", down.join(", "));
    }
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
pub(super) fn ping_row(report: PingReport) -> HostResult {
    let duration_ms = u64::try_from(report.elapsed_ms).unwrap_or(u64::MAX);
    if report.ok {
        return HostResult::ok(report.host, 0, String::new(), duration_ms);
    }
    let mut row =
        HostResult::unreachable(report.host, report.error.unwrap_or_default(), duration_ms);
    if report.ran {
        row.status = HostStatus::Failed;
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
    job_cmds::logs(cli, &followed, &hosts, ReadBounds::of(&config)).await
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
    let peers = wake_relays(cli, args)?;
    // Core packet construction rejects local inventory targets before MAC
    // validation, regardless of whether a relay was named. Local hosts remain
    // valid in the relay set because they are not included in `hosts`.
    let packets = wake::packets_for(&hosts)?;

    // The relays are asked what they can run before anything is sent, the
    // local broadcast included. Target validation and packet construction
    // are complete, so a relay that cannot be used is a post-contact failure,
    // never exit 2; `WakeError` classifies those variants.
    let transport = peers.as_ref().map(|_| transport(&config, false));
    let options = RunOptions::for_contact(&config.defaults);
    let relays = checked_relays(transport.as_ref(), peers.as_ref(), &options).await?;

    // Keep the ordinary local broadcast in the report even when a relay is
    // also named. It is harmless when this machine is off the target LAN, and
    // preserves the direct attempt alongside the explicit relay route.
    let local = wake::send_locally(&packets);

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
    let relayed = relay_packets(transport.as_ref(), relays.as_ref(), &packets, &options).await?;

    // The relays are a fan-out and score like one: 3 when none could relay,
    // 1 when some could not, 0 otherwise. Without `--via` the local broadcast
    // is the only route, so it is scored instead: a packet that never left
    // this machine is not a success.
    let code = if relayed.is_empty() {
        wake::local_summary(&local).exit_code()
    } else {
        Summary::of(&relayed).exit_code()
    };
    output::wake(cli.json, set, &local, &relayed, code == ExitCode::Success);
    Ok(code)
}

/// The relays `wake --via` names, resolved for execution.
fn wake_relays(cli: &Cli, args: &WakeArgs) -> Result<Option<Vec<Host>>, CliError> {
    Ok(match &args.via {
        Some(via) => Some(exec_hosts_matching(cli, via)?),
        None => None,
    })
}

/// The relays, once each has been asked whether it can send a packet.
async fn checked_relays<'a>(
    transport: Option<&HostTransport>,
    peers: Option<&'a Vec<Host>>,
    options: &RunOptions,
) -> Result<Option<CheckedRelays<'a>>, CliError> {
    Ok(match (transport, peers) {
        (Some(transport), Some(peers)) => {
            Some(wake::check_relays(transport, peers, options).await?)
        }
        _ => None,
    })
}

/// The packets sent through the relays, when any were named.
async fn relay_packets(
    transport: Option<&HostTransport>,
    relays: Option<&CheckedRelays<'_>>,
    packets: &[Packet],
    options: &RunOptions,
) -> Result<Vec<HostResult>, CliError> {
    Ok(match (transport, relays) {
        (Some(transport), Some(relays)) => relays.send(transport, packets, options).await?,
        _ => Vec::new(),
    })
}

/// `spacedeck plans`.
///
/// Local plan scans use the same bounded blocking gate as other state reads.
async fn cmd_plans(cli: &Cli, sub: &PlansCommand) -> Result<ExitCode, CliError> {
    use spacedeck::plan::PlanStore;

    let store = PlanStore::discover().ok_or_else(|| {
        "no state directory: neither an absolute $XDG_STATE_HOME nor an absolute $HOME is set"
            .to_owned()
    })?;

    match sub {
        PlansCommand::List => plans_list(cli, store).await,
        PlansCommand::Revoke { token } => plans_revoke(cli, store, token).await,
    }
}

/// `spacedeck plans list`.
async fn plans_list(cli: &Cli, store: PlanStore) -> Result<ExitCode, CliError> {
    use spacedeck::plan;

    // `pending` drops expired tokens as it reads, so listing is also
    // the garbage collection — there is no daemon to run a timer in.
    let (store, plans) = blocking_reads()
        .run(move || {
            let plans = store.pending(plan::now_secs())?;
            Ok::<_, PlanError>((store, plans))
        })
        .await??;
    output::plans(cli.json, &plans, store.path());
    Ok(ExitCode::Success)
}

/// `spacedeck plans revoke`.
async fn plans_revoke(cli: &Cli, store: PlanStore, token: &str) -> Result<ExitCode, CliError> {
    let revoked_token = token.to_owned();
    blocking_reads()
        .run(move || store.revoke(&revoked_token))
        .await??;
    // Revoking is a mutating action — it changes what an agent holding
    // that token is able to do — and the architecture says every one of those leaves
    // a record. It touches no host, so there is no host set to name.
    record(&AuditEntry::new(Face::Cli, "plans revoke").argv(["revoke"]));
    if cli.json {
        output::envelope(&serde_json::json!({
            "schema": contract::SCHEMA,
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

async fn cmd_config(cli: &Cli, sub: &ConfigCommand) -> Result<ExitCode, CliError> {
    match sub {
        ConfigCommand::TokenMigrationPlan(args) => migration_cmds::run(cli, args).await,
        ConfigCommand::Check { no_probe } => config_check(cli, *no_probe).await,
        ConfigCommand::Sets => config_sets(cli),
        ConfigCommand::Profiles => config_profiles(cli),
        ConfigCommand::Hosts { on, set } => config_hosts(cli, on, set.as_deref()),
        ConfigCommand::Print => config_print(cli),
        ConfigCommand::Init { ssh_config, write } => {
            config_init(cli, ssh_config.as_deref(), *write)
        }
    }
}

/// `spacedeck config check`.
async fn config_check(cli: &Cli, no_probe: bool) -> Result<ExitCode, CliError> {
    let (config, inventory) = load(cli)?;
    let probed = if no_probe {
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
    let verdict = output::check(cli.json, &config, &inventory, &probed, no_probe);
    Ok(verdict.exit_code())
}

/// `spacedeck config sets`.
fn config_sets(cli: &Cli) -> Result<ExitCode, CliError> {
    let (_, inventory) = load(cli)?;
    output::host_sets(cli.json, &inventory);
    Ok(ExitCode::Success)
}

/// `spacedeck config hosts`.
fn config_hosts(cli: &Cli, on: &str, set: Option<&str>) -> Result<ExitCode, CliError> {
    let (config, inventory) = load(cli)?;
    let on = set.unwrap_or(on);
    let hosts = resolved_hosts(cli, on, &inventory, &config, Usage::ReadOnly)?;
    output::hosts(cli.json, &hosts);
    Ok(ExitCode::Success)
}

/// `spacedeck config init`.
fn config_init(cli: &Cli, ssh_config: Option<&Path>, write: bool) -> Result<ExitCode, CliError> {
    let Some(path) = ssh_config
        .map(Path::to_path_buf)
        .or_else(ssh::user_config_path)
    else {
        return Err(CliError::not_found(
            "no ~/.ssh/config to import from: HOME is not set to an absolute path\n\n\
             To import from an ssh config kept somewhere else:\n\
             \x20   spacedeck config init --ssh-config <PATH>"
                .to_owned(),
        ));
    };
    // Read once for the friendly missing-file message, then loaded as
    // the transport loads it, so `Include` is followed.
    read_ssh_config(cli, &path)?;
    let loaded = config_file::load_ssh_config(&path).unwrap_or_default();
    let proposal = propose::propose_from_config(&loaded);

    let written = if write {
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
                "schema": contract::SCHEMA,
                "ok": true,
                "command": "config init",
                "source": path.display().to_string(),
                "written_to": written.as_ref().map(|p: &PathBuf| p.display().to_string()),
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
                "schema": contract::SCHEMA,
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
            "schema": contract::SCHEMA,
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
pub(super) fn write_proposal(cli: &Cli, rendered: &str) -> Result<PathBuf, CliError> {
    let path = config_file::path(cli.config.as_deref())?;
    let _lock = StateLock::acquire(&path)
        .map_err(|error| format!("could not lock {}: {error}", path.display()))?;
    statedir::publish_private_noclobber(&path, rendered.as_bytes()).map_err(|error| {
        if error.kind() == ErrorKind::AlreadyExists {
            CliError::usage(format!(
                "{} already exists; `config init` will not overwrite a curated inventory. \
                     Print it instead and merge what you want: `spacedeck config init`",
                path.display()
            ))
            .with_code(ErrorCode::InvalidArguments)
        } else {
            CliError::usage(format!("could not write {}: {error}", path.display()))
        }
    })?;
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
        Command::Sessions(args) => sessions_list(cli, args).await,
        Command::Peek(args) => session_peek(cli, args).await,
        Command::WatchSession(args) => session_watch(cli, args).await,
        Command::Shell(args) => session_shell(cli, args),
        Command::Attach(args) => session_attach(cli, args).await,
        // Total rather than `unreachable!`: the dispatch above is the only
        // caller today, and a panic reached by editing one match arm is a
        // worse way to find that out than a message.
        other => Err(CliError::classified(
            format!("internal: {other:?} is not a session verb; this is a dispatch bug"),
            ErrorCode::Internal,
        )),
    }
}

/// `spacedeck sessions`.
async fn sessions_list(cli: &Cli, args: &SessionsArgs) -> Result<ExitCode, CliError> {
    let hosts = hosts_matching(cli, args.on())?;
    session_cmds::list(cli, args, &hosts).await
}

/// `spacedeck peek`.
async fn session_peek(cli: &Cli, args: &PeekArgs) -> Result<ExitCode, CliError> {
    let hosts = hosts_matching(cli, "@all")?;
    session_cmds::peek(cli, args, &hosts).await
}

/// `spacedeck watch-session`.
async fn session_watch(cli: &Cli, args: &WatchSessionArgs) -> Result<ExitCode, CliError> {
    let hosts = hosts_matching(cli, "@all")?;
    session_cmds::watch_session(cli, args, &hosts).await
}

/// `spacedeck shell`.
fn session_shell(cli: &Cli, args: &ShellArgs) -> Result<ExitCode, CliError> {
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

/// `spacedeck attach`.
async fn session_attach(cli: &Cli, args: &AttachArgs) -> Result<ExitCode, CliError> {
    let hosts = hosts_matching(cli, "@all")?;
    session_cmds::attach(cli, args, &hosts).await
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
pub(super) fn cancel_selector(args: &job_cmds::CancelArgs) -> String {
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
    let now_ms = ring::now_unix_ms();
    let older_than_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
    let dry_run = !args.yes;

    let files = blocking_reads()
        .run(move || prune_stores(older_than_ms, now_ms, dry_run))
        .await??;
    let removed: usize = files.iter().map(|(_, _, r)| r.removed).sum();
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": contract::SCHEMA,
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
    print_prune(args, window, &files, removed);
    Ok(ExitCode::Success)
}

/// One pruned (or, on a dry run, measured) local store: its name, its path and
/// what the prune found.
type PrunedFile = (&'static str, PathBuf, PruneReport);

/// Prunes the audit trail, the ledger and the usage counts, each when present.
fn prune_stores(older_than_ms: u64, now_ms: u64, dry_run: bool) -> Result<Vec<PrunedFile>, String> {
    let mut files = Vec::new();
    if let Some(log) = AuditLog::discover() {
        let report = log
            .prune(older_than_ms, now_ms, dry_run)
            .map_err(|e| format!("could not prune {}: {e}", log.path().display()))?;
        files.push(("audit", log.path().to_path_buf(), report));
    }
    if let Some(ledger) = Ledger::discover() {
        let report = ledger
            .prune(older_than_ms, now_ms, dry_run)
            .map_err(|e| format!("could not prune {}: {e}", ledger.path().display()))?;
        files.push(("ledger", ledger.path().to_path_buf(), report));
    }
    if let Some(counter) = UsageCounter::discover() {
        // Dated to the day, so the window is a date rather than an instant.
        let since =
            audit::rfc3339_utc(now_ms.saturating_sub(older_than_ms) / 1000)[..10].to_owned();
        let report = counter
            .prune(&since, dry_run)
            .map_err(|e| format!("could not prune {}: {e}", counter.path().display()))?;
        files.push(("usage", counter.path().to_path_buf(), report));
    }

    Ok(files)
}

/// The human answer to `history --prune`: a row per store, then what was or
/// would be removed.
fn print_prune(args: &HistoryArgs, window: Duration, files: &[PrunedFile], removed: usize) {
    for (name, path, report) in files {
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
}

/// Why the trail or the ledger could not be read, and the way back when it
/// has outgrown the read budget: the prune streams, so it is not bound by it.
fn trail_read_error(path: &Path, error: &io::Error) -> String {
    let hint = if statedir::is_read_budget_error(error) {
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
pub(super) fn parse_prune_window(raw: &str) -> Result<Duration, String> {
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
    let entry = &replay_record(args, id).await?;
    match audit::replay_of(entry)? {
        Replay::Run {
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
        Replay::Submit {
            on,
            manifest,
            digest,
        } => Box::pin(replay_submit(cli, args, entry, on, manifest, &digest)).await,
    }
}

/// The audit record `history <id>` names, looked up among this actor's
/// records unless `--all-actors` widens the search.
async fn replay_record(args: &HistoryArgs, id: &str) -> Result<AuditEntry, CliError> {
    let Some(log) = AuditLog::discover() else {
        return Err("no home directory, so there is no audit log to read"
            .to_owned()
            .into());
    };
    let actor = if args.all_actors {
        String::new()
    } else {
        audit::current_actor()
    };
    let record_id = id.to_owned();
    blocking_reads()
        .run(move || audit::find_record(&log, &record_id, &actor))
        .await?
        .map_err(|error| {
            // A record that is not there is `not_found` (exit 2),
            // while an ambiguous prefix or an unreadable log stay usage
            // errors with the `invalid_arguments` code.
            let message = error.to_string();
            match error {
                AuditLookupError::NotFound { .. } => CliError::not_found(message),
                AuditLookupError::Ambiguous { .. } | AuditLookupError::Read { .. } => {
                    CliError::usage(message).with_code(ErrorCode::InvalidArguments)
                }
            }
        })
}

/// Replays a recorded `submit`, refusing a manifest that has changed since.
async fn replay_submit(
    cli: &Cli,
    args: &HistoryArgs,
    entry: &AuditEntry,
    on: Option<String>,
    manifest: PathBuf,
    digest: &str,
) -> Result<ExitCode, CliError> {
    let text = fs::read_to_string(&manifest)
        .map_err(|e| format!("could not read {}: {e}", manifest.display()))?;
    if token::digest(&text) != digest {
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

async fn cmd_history(cli: &Cli, args: &HistoryArgs) -> Result<ExitCode, CliError> {
    let Some(log) = AuditLog::discover() else {
        return Err("no home directory, so there is no audit log to read"
            .to_owned()
            .into());
    };
    let actor = audit::current_actor();
    let limit = args.limit;
    let plans = args.plans;
    let all_actors = args.all_actors;
    let action = args.action.clone();
    let host = args.host.clone();
    let (log, read) = blocking_reads()
        .run(move || {
            let read = log
                .read_counted(limit, &|entry| {
                    history_shows(entry, plans, all_actors, &actor)
                        && history_matches(entry, action.as_deref(), host.as_deref())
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
                "schema": contract::SCHEMA,
                "ok": true,
                "command": "history",
                "records": entries,
                "skipped": read.skipped,
            })
        );
        return Ok(ExitCode::Success);
    }

    print_history(log.path(), &entries);
    Ok(ExitCode::Success)
}

/// Whether `history` shows `entry` at all: plans only with `--plans`, and
/// other actors' records only with `--all-actors`.
fn history_shows(entry: &AuditEntry, plans: bool, all_actors: bool, actor: &str) -> bool {
    if !plans && entry.plan_only {
        return false;
    }
    if !all_actors && !actor.is_empty() && entry.actor != actor {
        return false;
    }
    true
}

/// Whether `entry` passes `history --action` and `--host`, when given.
fn history_matches(entry: &AuditEntry, action: Option<&str>, host: Option<&str>) -> bool {
    if let Some(action) = action
        && entry.action != action
    {
        return false;
    }
    if let Some(host) = host
        && !entry.hosts.iter().any(|h| h == host)
    {
        return false;
    }
    true
}

/// The human `history` table, or the sentence that says it is empty.
fn print_history(log: &Path, entries: &[AuditEntry]) {
    if entries.is_empty() {
        // A sentence rather than silence: an empty table and a filter that
        // matched nothing look identical, and the second is the likely one.
        println!("no matching history in {}", log.display());
        return;
    }
    for entry in entries {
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
            render::sh_display(&entry.argv),
        );
    }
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
    if let Some(counter) = UsageCounter::if_enabled(&config.usage) {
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
    let Some(counter) = UsageCounter::discover() else {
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
                "schema": contract::SCHEMA,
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
    let mut verbs: Vec<(&String, &VerbCount)> = tally.verbs.iter().collect();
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

pub(super) fn record(entry: &AuditEntry) {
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
fn report(cli: &Cli, command: &str, results: Vec<HostResult>, no_fold: bool, aside: &SetAside) {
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
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use super::{ServeOptions, serve_banner, tui_runtime};
    use crate::{Cli, Command};
    use clap::Parser as _;
    use spacedeck::inventory::Theme;
    use spacedeck_test_support as fixtures;
    use spacedeck_tui::Placement;
    use std::fs;

    /// The banner names the address, which requests need the token, where
    /// the cockpit opens, and that a second token only reads.
    #[test]
    fn the_serve_banner_says_where_the_cockpit_is_and_what_each_token_may_do() {
        let root = fixtures::scratch("serve-banner");
        let built = root.join("built");
        fs::create_dir_all(&built).expect("create the built cockpit directory");
        fs::write(built.join("cockpit.js"), "").expect("write the cockpit bundle");
        let empty = root.join("empty");
        fs::create_dir_all(&empty).expect("create the empty cockpit directory");
        let options = |cockpit_dir, readonly_token| ServeOptions {
            addr: "127.0.0.1:7878".parse().expect("loopback address"),
            token: "mutating".to_owned(),
            readonly_token,
            allow_public_bind: false,
            cockpit_dir,
            mcp_origins: Vec::new(),
        };

        let plain = options(None, None);
        let lines = serve_banner(plain.addr, &plain);
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert_eq!(lines[0], "spacedeck: serving on http://127.0.0.1:7878");
        assert!(
            lines.iter().all(|line| !line.contains("mutating")),
            "{lines:?}"
        );

        let served = options(Some(built.clone()), Some("reader".to_owned()));
        let lines = serve_banner(served.addr, &served);
        assert_eq!(lines.len(), 5, "{lines:?}");
        assert!(
            lines[3].contains("cockpit: http://127.0.0.1:7878/ (paste"),
            "{lines:?}"
        );
        assert!(
            lines[4].contains("it reads the fleet and cannot run"),
            "{lines:?}"
        );
        assert!(
            lines.iter().all(|line| !line.contains("reader")),
            "{lines:?}"
        );

        let wildcard = "0.0.0.0:7878".parse().expect("wildcard address");
        let lines = serve_banner(wildcard, &options(Some(built), None));
        assert!(
            lines[3].contains("cockpit: http://<this machine's address>:7878/"),
            "{lines:?}"
        );

        let missing = options(Some(empty.clone()), None);
        let lines = serve_banner(missing.addr, &missing);
        assert_eq!(
            lines[3],
            format!(
                "           no cockpit.js in {}: the page will say the bundle did not load",
                empty.display()
            )
        );
    }

    #[tokio::test]
    async fn tui_startup_builds_the_local_cockpit_from_its_configuration() {
        let root = fixtures::scratch("tui-runtime");
        let config = root.join("spacedeck.toml");
        fs::write(
            &config,
            r#"
[hosts.alpha]
local = true

[tui]
open_in = "suspend"
theme = "mono"

[sync.private]
direction = "push"
sources = ["/unused-source"]
to = "alpha:/unused-destination"
"#,
        )
        .expect("write the cockpit's fixture config");
        let cli = Cli::parse_from([
            "spacedeck",
            "--config",
            config.to_str().expect("config path"),
            "tui",
        ]);
        let Some(Command::Tui(args)) = &cli.command else {
            panic!("expected parsed tui arguments");
        };
        let (ops, placement, theme) = tui_runtime(&cli, args, None)
            .await
            .expect("start a local cockpit with these arguments");
        let profiles = ops.sync_profiles();
        assert_eq!(profiles.len(), 1);
        assert_eq!(profiles[0].name, "private");
        assert_eq!(profiles[0].host_set, "alpha");
        assert_eq!(placement, Placement::Suspend);
        assert_eq!(theme, Theme::Mono);
        fs::remove_dir_all(&root).expect("remove the cockpit fixture");
        assert!(!root.exists());
    }
}
