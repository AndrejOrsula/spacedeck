//! The session verbs: `sessions`, `peek`, `watch-session`, `attach`.
//!
//! Sessions are a person's interactive presence on a machine; jobs are detached
//! work with a paper trail. The verb names keep them apart on purpose —
//! `watch-session` follows a pane, `watch` supervises a gang, and the architecture asks for
//! two names because they are two things.
//!
//! Everything here is read-only except `attach`, which does not act at all: it
//! prints the command a person would have typed, or spawns it when asked. That
//! is the one place spacedeck hands a terminal to something else and stops
//! being in charge of it.

use std::io::Write as _;
use std::time::Duration;

use clap::Args;
use spacedeck::inventory::Host;
use spacedeck::jobs::JobClient;
use spacedeck::session::{self, Backend, Session};

use crate::ExitCode;

/// How much of a pane one peek returns, in lines.
const DEFAULT_PEEK_LINES: u32 = 200;

/// How often `watch-session` re-reads a pane.
const WATCH_INTERVAL: Duration = Duration::from_secs(1);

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

/// Arguments for `peek`.
#[derive(Debug, Args)]
pub struct PeekArgs {
    /// The session, as `<host>/<session>`.
    #[arg(value_name = "HOST/SESSION")]
    pub target: String,

    /// How many lines of the pane to return.
    #[arg(long, value_name = "N", default_value_t = DEFAULT_PEEK_LINES)]
    pub lines: u32,

    /// Which multiplexer, when a host has the same name in both.
    ///
    /// Rarely needed: the session is found by listing, and a name that is
    /// unambiguous needs no help.
    #[arg(long, value_name = "NAME")]
    pub backend: Option<String>,
}

/// Arguments for `watch-session`.
#[derive(Debug, Args)]
pub struct WatchSessionArgs {
    /// The session, as `<host>/<session>`.
    #[arg(value_name = "HOST/SESSION")]
    pub target: String,

    /// How many lines of the pane to return.
    #[arg(long, value_name = "N", default_value_t = DEFAULT_PEEK_LINES)]
    pub lines: u32,

    /// Which multiplexer, when a host has the same name in both.
    #[arg(long, value_name = "NAME")]
    pub backend: Option<String>,
}

/// Arguments for `attach`.
#[derive(Debug, Args)]
pub struct AttachArgs {
    /// The session, as `<host>` or `<host>/<session>`.
    #[arg(value_name = "HOST[/SESSION]")]
    pub target: String,

    /// Run the printed command instead of printing it.
    #[arg(long)]
    pub exec: bool,
}

/// Arguments for `shell`.
#[derive(Debug, Args)]
pub struct ShellArgs {
    /// The host, by its inventory name.
    #[arg(value_name = "HOST")]
    pub host: String,
}

/// `spacedeck shell <host>` — an interactive login, the CLI twin of the
/// cockpit's `s`.
///
/// The cockpit gained the ability to open a shell before the CLI had a verb for
/// it, which is the parity rule broken in the direction nobody checks: every
/// face is supposed to give the same answer, and for a while one face could do
/// something no other could. Both call
/// [`SshTransport::shell_argv`](spacedeck::ssh::SshTransport::shell_argv), so
/// they cannot drift.
///
/// It contacts nothing first. Reaching a machine that is down is exactly when
/// somebody wants a shell on it, and a reachability check here would refuse the
/// case the verb is for. It also does *not* honour `tui.open_in`: a CLI verb
/// that opened a pane somewhere else would surprise a shell user, and placement
/// belongs to the cockpit.
///
/// `--json` prints the argv and runs nothing, because a caller asking for JSON
/// has no terminal to hand over.
///
/// # Errors
///
/// A host that is not in the inventory, or an `ssh` that could not be started.
pub fn shell(cli: &crate::Cli, args: &ShellArgs, hosts: &[Host]) -> Result<ExitCode, String> {
    let host = hosts.iter().find(|h| h.name == args.host).ok_or_else(|| {
        format!(
            "{} is not in the host set; `spacedeck config hosts` lists what is",
            args.host
        )
    })?;
    let transport = crate::transport_for(cli)?;
    let line = transport.shell_argv(host);

    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "shell",
                "host": host.name,
                "argv": line,
                "executed": false,
            })
        );
        return Ok(ExitCode::Success);
    }

    // Replaces this process, so the login owns the terminal outright. Anything
    // less — a child, a pipe — is how an interactive session ends up with a
    // mangled TTY on exit.
    let error = exec_replacing(&line);
    Err(format!("could not run {}: {error}", line.join(" ")))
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
) -> Result<ExitCode, String> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    // One host at a time made this linear in the fleet, and a host that is
    // switched off put its whole `connect_timeout` in series with the rest:
    // `sessions` over six machines with one down took 3.8s. The order of the
    // results is unchanged, because the fan-out keeps the hosts' order.
    let client = &client;
    let found = crate::job_cmds::for_each_host(
        hosts,
        crate::job_cmds::DEFAULT_PROBE_CONCURRENCY,
        move |host| async move { client.sessions(host).await },
    )
    .await;

    let mut rows: Vec<(String, Session)> = Vec::new();
    let mut unreachable = 0usize;
    // Counted whether or not they are shown, so the footer can say what was
    // left out rather than letting a filtered view read as an empty fleet.
    let mut hidden = 0usize;
    for (host, result) in hosts.iter().zip(found) {
        match result {
            Ok(sessions) => {
                for session in sessions {
                    if session.exited {
                        hidden += 1;
                        if !args.all {
                            continue;
                        }
                    }
                    rows.push((host.name.clone(), session));
                }
            }
            Err(_) => unreachable += 1,
        }
    }

    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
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
                    "exited_hidden": if args.all { 0 } else { hidden },
                    "unreachable": unreachable,
                },
            })
        );
    } else {
        if rows.is_empty() {
            // Saying a bare "no sessions" to somebody who has just left a
            // zellij session behind is telling them the wrong thing: the
            // sessions are there, they have exited, and the flag that shows
            // them has to be named where the absence is reported.
            if hidden > 0 && !args.all {
                println!("no live sessions ({hidden} exited; --all shows them)");
            } else {
                println!("no sessions");
            }
        }
        for (host, s) in &rows {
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
            println!(
                "{target:<32}  {:<7}  {state:<8}  {windows:>3} window(s)",
                s.backend.as_str()
            );
        }
        if hidden > 0 && !args.all && !rows.is_empty() {
            println!("{hidden} exited session(s) hidden; --all shows them");
        }
        if unreachable > 0 {
            println!("{unreachable} host(s) unreachable; their sessions are not listed");
        }
    }
    // `hidden` counts here as something found. Otherwise a fleet where the one
    // reachable host holds only exited sessions would newly report total
    // failure purely because the default view filtered its rows away.
    Ok(if unreachable > 0 && rows.is_empty() && hidden == 0 {
        ExitCode::TotalFailure
    } else {
        ExitCode::Success
    })
}

/// Finds the host and backend a named session lives on.
///
/// The listing is what resolves it, rather than the caller being made to say
/// which multiplexer: a person knows the name of the thing they left running,
/// not which tool is holding it.
async fn locate(
    client: &JobClient<'_>,
    hosts: &[Host],
    host_name: &str,
    session_name: &str,
    hint: Option<Backend>,
) -> Result<(Host, Backend), String> {
    let host = hosts
        .iter()
        .find(|h| h.name == host_name)
        .ok_or_else(|| format!("{host_name} is not in the host set"))?;
    let sessions = client.sessions(host).await.map_err(|e| e.to_string())?;
    let found = sessions
        .iter()
        .filter(|s| s.name == session_name)
        .find(|s| hint.is_none_or(|want| s.backend == want));
    match found {
        Some(session) => Ok((host.clone(), session.backend)),
        None => Err(session::SessionError::NoSuchSession {
            name: session_name.to_owned(),
            host: host_name.to_owned(),
        }
        .to_string()),
    }
}

fn backend_hint(raw: Option<&str>) -> Result<Option<Backend>, String> {
    match raw {
        None => Ok(None),
        Some(text) => Backend::parse(text)
            .map(Some)
            .ok_or_else(|| format!("{text:?} is not a known session backend")),
    }
}

/// `spacedeck peek`.
///
/// # Errors
///
/// A malformed target, an unknown session, or a transport failure.
pub async fn peek(cli: &crate::Cli, args: &PeekArgs, hosts: &[Host]) -> Result<ExitCode, String> {
    let (host_name, session_name) =
        session::split_target(&args.target).map_err(|e| e.to_string())?;
    let hint = backend_hint(args.backend.as_deref())?;
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let (host, backend) = locate(&client, hosts, host_name, session_name, hint).await?;

    let pane = client
        .peek(&host, backend, session_name, args.lines)
        .await
        .map_err(|e| e.to_string())?;
    emit(cli, host_name, session_name, backend, &pane);
    Ok(ExitCode::Success)
}

/// `spacedeck watch-session`.
///
/// Re-reads the pane and prints it when it has changed. A pane is a screen
/// rather than a log — it is rewritten in place — so there is no offset to
/// advance and no way to send "the new part". Printing only on a change is what
/// keeps that from being a flood.
///
/// # Errors
///
/// As [`peek`].
pub async fn watch_session(
    cli: &crate::Cli,
    args: &WatchSessionArgs,
    hosts: &[Host],
) -> Result<ExitCode, String> {
    let (host_name, session_name) =
        session::split_target(&args.target).map_err(|e| e.to_string())?;
    let hint = backend_hint(args.backend.as_deref())?;
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let (host, backend) = locate(&client, hosts, host_name, session_name, hint).await?;

    let mut last: Option<Vec<u8>> = None;
    loop {
        match client.peek(&host, backend, session_name, args.lines).await {
            Ok(pane) => {
                if last.as_ref() != Some(&pane) {
                    emit(cli, host_name, session_name, backend, &pane);
                    last = Some(pane);
                }
            }
            // A session that ends is the ordinary end of a watch, not an error
            // to shout about — but it does end the watch, because there is
            // nothing left to read.
            Err(error) => {
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "schema": spacedeck::contract::SCHEMA,
                            "type": "summary",
                            "ok": false,
                            "error": error.to_string(),
                        })
                    );
                } else {
                    eprintln!("spacedeck: {error}");
                }
                return Ok(ExitCode::PartialFailure);
            }
        }
        // Ctrl-C is the ordinary way a watch ends, and it has to close the
        // stream rather than have the process shot mid-line. The other three
        // streaming verbs were fixed for this; this one is a fourth and was
        // missed, so it exited 130 with no closing `summary` — a reader saw the
        // output stop and could not tell that from a broken pipe.
        tokio::select! {
            () = tokio::time::sleep(WATCH_INTERVAL) => {}
            _ = tokio::signal::ctrl_c() => {
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "schema": spacedeck::contract::SCHEMA,
                            "type": "summary",
                            "ok": false,
                            "summary": { "total": 1, "cancelled": 1 },
                        })
                    );
                }
                return Ok(ExitCode::Cancelled);
            }
        }
    }
}

/// Prints one pane, as NDJSON or as the bytes themselves.
///
/// The human form writes the raw bytes to stdout rather than a lossy string: a
/// pane is escape sequences and box drawing, and rewriting it as UTF-8 with
/// replacement characters turns a readable screen into rubble.
fn emit(cli: &crate::Cli, host: &str, name: &str, backend: Backend, pane: &[u8]) {
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "pane",
                "host": host,
                "session": name,
                "backend": backend.as_str(),
                "text": String::from_utf8_lossy(pane),
            })
        );
    } else if pane.is_empty() {
        // A pane can genuinely be blank — a fresh shell that has printed
        // nothing dumps zero bytes, and zellij says so too. Printing nothing at
        // all and exiting zero is the same picture as a peek that silently
        // failed, so the emptiness is stated rather than left to be inferred.
        // On stderr, so a caller piping the pane somewhere still gets only it.
        eprintln!("spacedeck: {host}/{name} has an empty pane");
    } else {
        let mut out = std::io::stdout();
        let _ = out.write_all(pane);
        let _ = out.write_all(b"\n");
        let _ = out.flush();
    }
}

/// `spacedeck attach`.
///
/// Prints the command rather than performing it. Attaching hands a terminal to
/// an interactive client, which is the one thing spacedeck does not own end to
/// end: the printed line works whether or not this process has a TTY, it
/// can be copied into a different terminal, and it does not pretend a fleet
/// tool can multiplex a TTY it was never given. `--exec` spawns it for the
/// common case where the caller does have one.
///
/// # Errors
///
/// A malformed target, an unknown session, or a transport failure.
pub async fn attach(
    cli: &crate::Cli,
    args: &AttachArgs,
    hosts: &[Host],
) -> Result<ExitCode, String> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);

    // `<host>` alone means "whatever is there", which is the ordinary way a
    // person reaches for a machine they left something running on.
    let (host_name, wanted) = match args.target.split_once('/') {
        Some((host, session)) => (host, Some(session)),
        None => (args.target.as_str(), None),
    };
    let host = hosts
        .iter()
        .find(|h| h.name == host_name)
        .ok_or_else(|| format!("{host_name} is not in the host set"))?;

    let sessions = client.sessions(host).await.map_err(|e| e.to_string())?;
    // An exited session is not somewhere to attach; offering it would produce a
    // command that fails for a reason the listing already knew.
    let attachable: Vec<&Session> = sessions.iter().filter(|s| !s.exited).collect();
    let chosen = match wanted {
        Some(name) => attachable.iter().find(|s| s.name == name).copied(),
        None => attachable.first().copied(),
    };
    let Some(target) = chosen else {
        return Err(match wanted {
            Some(name) => session::SessionError::NoSuchSession {
                name: name.to_owned(),
                host: host_name.to_owned(),
            }
            .to_string(),
            None => format!("no live session on {host_name}"),
        });
    };

    // The user spacedeck itself would connect as, stated when `ssh` would not
    // arrive at the same one. Without this the printed line logs in as whoever
    // pastes it, whose $HOME holds none of the sessions just listed.
    let resolved = transport.resolve(host);
    let local = std::env::var("USER").unwrap_or_default();
    let user = (resolved.user != local).then(|| resolved.user.clone());
    let line = session::attach_command(target.backend, &host.addr, &target.name, user.as_deref());
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": true,
                "command": "attach",
                "host": host_name,
                "session": target.name,
                "backend": target.backend.as_str(),
                "argv": line,
                "executed": args.exec,
            })
        );
    } else if !args.exec {
        // Rendered so it can be pasted: a session or host name with a space in
        // it would otherwise print as two arguments.
        println!("{}", spacedeck::render::sh_display(&line));
    }

    if args.exec {
        // Replaces this process, so the interactive client owns the terminal
        // outright. Anything less — a child, a pipe — is how an attach ends up
        // with a mangled TTY on exit.
        let error = exec_replacing(&line);
        return Err(format!("could not run {}: {error}", line.join(" ")));
    }
    Ok(ExitCode::Success)
}

#[cfg(unix)]
fn exec_replacing(argv: &[String]) -> std::io::Error {
    use std::os::unix::process::CommandExt as _;

    std::process::Command::new(&argv[0]).args(&argv[1..]).exec()
}

#[cfg(not(unix))]
fn exec_replacing(argv: &[String]) -> std::io::Error {
    match std::process::Command::new(&argv[0])
        .args(&argv[1..])
        .status()
    {
        Ok(_) => std::io::Error::other("the attach client exited"),
        Err(error) => error,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::backend_hint;
    use spacedeck::session::Backend;

    /// The hint is optional, and a name that is not a backend is refused rather
    /// than ignored: a typo that silently meant "look everywhere" would peek at
    /// the wrong multiplexer and report the session missing.
    #[test]
    fn a_backend_hint_is_optional_and_a_typo_is_refused() {
        assert_eq!(backend_hint(None).unwrap(), None);
        assert_eq!(backend_hint(Some("tmux")).unwrap(), Some(Backend::Tmux));
        assert_eq!(backend_hint(Some("zellij")).unwrap(), Some(Backend::Zellij));
        let error = backend_hint(Some("screeen")).unwrap_err();
        assert!(error.contains("screeen"), "{error}");
        assert!(error.contains("not a known session backend"), "{error}");
    }
}
