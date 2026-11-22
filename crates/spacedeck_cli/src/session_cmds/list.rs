//! Listing interactive sessions.

use clap::Args;
use spacedeck::contract::ExitCode;
use spacedeck::inventory::Host;
use spacedeck::jobs::JobClient;
use spacedeck::session::Session;

use crate::error::CliError;
use spacedeck::{contract, ops};

/// Arguments for `sessions`.
#[derive(Debug, Args)]
pub struct SessionsArgs {
    /// Host-set expression. Defaults to `@all`.
    #[arg(long = "on", value_name = "SET", default_value = "@all")]
    pub on_flag: String,

    /// The host set as the first word instead of `--on`: `spacedeck sessions @work`.
    #[arg(value_name = "SET", conflicts_with = "on_flag")]
    pub set: Option<String>,

    /// Include sessions that have already exited.
    ///
    /// zellij keeps an exited session listed so it can be resurrected, and
    /// they accumulate: on the reference fleet 151 of 154 rows were dead ones,
    /// which buries the two a person is actually looking for. `jobs` already
    /// answers about the running fleet and names `--all` for the rest; this is
    /// the same bargain.
    #[arg(long)]
    pub all: bool,
}

impl SessionsArgs {
    /// The host set, however the line spelled it.
    pub fn on(&self) -> &str {
        self.set.as_deref().unwrap_or(&self.on_flag)
    }
}

/// The exit code of a `sessions` listing over `hosts` hosts, `unreachable` of
/// which could not be asked.
///
/// Exit 3 only when the listing reached no host, the rule `jobs` uses and the CLI spec
/// and `automation.md` state. A host that answered "no sessions" is an answer:
/// this used to exit 3 whenever any host was down and nothing was listed, so
/// one idle host beside one switched-off host read as a listing that failed
/// outright, while `jobs` over the same fleet exited 0 and counted the down
/// host in `summary.unreachable`.
pub(super) const fn sessions_exit_code(hosts: usize, unreachable: usize) -> ExitCode {
    if hosts > 0 && unreachable >= hosts {
        ExitCode::TotalFailure
    } else {
        ExitCode::Success
    }
}

/// `spacedeck sessions`.
///
/// # Errors
///
/// Inventory or transport failures.
pub async fn list(
    cli: &crate::Cli,
    args: &SessionsArgs,
    hosts: &[Host],
) -> Result<ExitCode, CliError> {
    let (config, _) = crate::load(cli)?;
    let transport = crate::transport(&config, false);
    let client = JobClient::new(&transport);

    // The sweep is the core's, and it fans out there: one host at a time made
    // this linear in the fleet, and a host that is switched off put its whole
    // `connect_timeout` in series with the rest — `sessions` over six machines
    // with one down took 3.8s. The order of the results is unchanged, because
    // the fan-out keeps the hosts' order. Each host's read is bounded by the
    // read-sweep deadline, so one wedged multiplexer is an unreachable host
    // rather than a listing that never ends.
    let sweep = ops::sessions(
        &client,
        hosts,
        config.defaults.max_concurrent.max(1),
        config.defaults.telemetry_timeout,
    )
    .await;
    let rows: Vec<(String, Session)> = sweep
        .sightings
        .into_iter()
        .filter(|sighting| args.all || !sighting.session.exited)
        .map(|sighting| (sighting.host, sighting.session))
        .collect();
    let unreachable = sweep.unreachable;
    // Counted whether or not they are shown, so the footer can say what was
    // left out rather than letting a filtered view read as an empty fleet.
    let hidden = sweep.exited;
    let code = sessions_exit_code(hosts.len(), unreachable);

    if cli.json {
        println!(
            "{}",
            sessions_json(&rows, code, args.all, hidden, unreachable)
        );
    } else {
        print_sessions(&rows, code, args.all, hidden, unreachable);
    }
    Ok(code)
}

/// The `--json` answer to `sessions`.
fn sessions_json(
    rows: &[(String, Session)],
    code: ExitCode,
    all: bool,
    hidden: usize,
    unreachable: usize,
) -> serde_json::Value {
    serde_json::json!({
        "schema": contract::SCHEMA,
        // The body agrees with the exit code, as `jobs` and the
        // `Envelope` verbs do: no host answered is not an
        // empty, complete listing.
        "ok": code == ExitCode::Success,
        "command": "sessions",
        "results": rows.iter().map(|(host, s)| serde_json::json!({
            "host": host,
            "backend": s.backend.as_str(),
            "name": s.name,
            "created_unix": s.created_unix,
            "attached": s.attached,
            "windows": s.windows,
            "exited": s.exited,
        })).collect::<Vec<_>>(),
        "summary": {
            "total": rows.len(),
            "exited_hidden": if all { 0 } else { hidden },
            "unreachable": unreachable,
        },
    })
}

/// The human `sessions` listing, with what it left out on stderr.
fn print_sessions(
    rows: &[(String, Session)],
    code: ExitCode,
    all: bool,
    hidden: usize,
    unreachable: usize,
) {
    // As for `jobs`: when no host answered there is no empty listing to
    // report, only the unreachable line below.
    if rows.is_empty() && code == ExitCode::Success {
        println!("{}", no_sessions_line(hidden, all));
    }
    for (host, s) in rows {
        println!("{}", session_row(host, s));
    }
    print_sessions_footer(rows.is_empty(), all, hidden, unreachable);
}

/// What `sessions` says when it lists nothing from hosts that answered.
pub(super) fn no_sessions_line(hidden: usize, all: bool) -> String {
    // Saying a bare "no sessions" to somebody who has just left a
    // zellij session behind is telling them the wrong thing: the
    // sessions are there, they have exited, and the flag that shows
    // them has to be named where the absence is reported.
    if hidden > 0 && !all {
        format!("no live sessions ({hidden} exited; --all shows them)")
    } else {
        "no sessions".to_owned()
    }
}

/// One `sessions` row: target, backend, state and window count.
pub(super) fn session_row(host: &str, s: &Session) -> String {
    // An exited session is listed by zellij so it can be resurrected.
    // Printing it the same as a live one is how a fleet looks busy
    // when it is idle.
    let state = if s.exited {
        "exited"
    } else if s.attached {
        "attached"
    } else {
        "detached"
    };
    let windows = s.windows.map_or_else(|| "-".to_owned(), |n| n.to_string());
    // Padded as one field. Padding only the session name left the
    // columns ragged, because the host in front of it varies in width.
    let target = format!("{host}/{}", s.name);
    format!(
        "{target:<32}  {:<7}  {state:<8}  {windows:>3} window(s)",
        s.backend.as_str()
    )
}

/// The stderr lines naming the sessions and hosts a listing left out.
fn print_sessions_footer(listed_none: bool, all: bool, hidden: usize, unreachable: usize) {
    if hidden > 0 && !all && !listed_none {
        eprintln!("{hidden} exited session(s) hidden; --all shows them");
    }
    if unreachable > 0 {
        eprintln!("{unreachable} host(s) unreachable; their sessions are not listed");
    }
}
