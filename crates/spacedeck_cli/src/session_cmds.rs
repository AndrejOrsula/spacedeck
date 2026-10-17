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
use spacedeck::contract::ErrorCode;
use spacedeck::inventory::Host;
use spacedeck::jobs::JobClient;
use spacedeck::session::{self, Backend, Session};

use crate::ExitCode;
use crate::error::CliError;

/// How much of a pane one peek returns, in lines.
const DEFAULT_PEEK_LINES: u32 = 200;

/// How often `watch-session` re-reads a pane.
const WATCH_INTERVAL: Duration = Duration::from_secs(1);

/// One machine-readable record from `watch-session`.
//
// This stream is deliberately separate from the executor's
// [`spacedeck::contract::StreamEvent`]: a
// pane is a snapshot that is rewritten in place, not a line from a process
// stream. A read-error summary carries the existing `error` plus its known
// typed metadata; cancellation retains the small `total`/`cancelled`
// summary that the command has always emitted.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum WatchSessionEvent {
    /// The current contents of the focused pane.
    Pane {
        /// Schema identifier.
        schema: String,
        /// Host that owns the session.
        host: String,
        /// Session whose pane was read.
        session: String,
        /// Multiplexer that supplied the pane.
        backend: String,
        /// Pane contents, decoded with replacement characters when needed.
        text: String,
    },
    /// The watch ended, either because the read failed or because the caller
    /// cancelled it.
    Summary {
        /// Schema identifier.
        schema: String,
        /// Whether the watch ended successfully.
        ok: bool,
        /// Error that ended the watch, when one was reported.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// Machine-readable error classification, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<ErrorCode>,
        /// Host named by the failure, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        host: Option<String>,
        /// Whether retrying the failed read could help, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retryable: Option<bool>,
        /// Cancellation counts, when Ctrl-C ended the watch.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<WatchSessionSummary>,
    },
}

/// The cancellation summary retained by `watch-session`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
pub(crate) struct WatchSessionSummary {
    /// One watched session was cancelled.
    total: usize,
    /// Number of watched sessions cancelled by the caller.
    #[serde(default, skip_serializing_if = "is_zero")]
    cancelled: usize,
}

// `serde`'s `skip_serializing_if` callback takes a borrow, even for `Copy`
// fields; keep that required signature local to this predicate.
#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(value: &usize) -> bool {
    *value == 0
}

impl WatchSessionEvent {
    /// Builds a pane record with the public schema identifier.
    fn pane(host: &str, session: &str, backend: Backend, pane: &[u8]) -> Self {
        Self::Pane {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            host: host.to_owned(),
            session: session.to_owned(),
            backend: backend.as_str().to_owned(),
            text: String::from_utf8_lossy(pane).into_owned(),
        }
    }

    /// Builds the read-error close record.
    fn error(error: CliError) -> Self {
        Self::Summary {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            ok: false,
            error: Some(error.message),
            code: error.code,
            host: error.host,
            retryable: error.retryable,
            summary: None,
        }
    }

    /// Builds the Ctrl-C close record.
    fn cancelled() -> Self {
        Self::Summary {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            ok: false,
            error: None,
            code: None,
            host: None,
            retryable: None,
            summary: Some(WatchSessionSummary {
                total: 1,
                cancelled: 1,
            }),
        }
    }
}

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
/// they cannot drift. Local inventory hosts are refused before a transport is
/// built: a shell verb means an SSH login and must not silently execute against
/// the caller's account.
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
pub fn shell(cli: &crate::Cli, args: &ShellArgs, hosts: &[Host]) -> Result<ExitCode, CliError> {
    let host = hosts
        .iter()
        .find(|h| h.name == args.host)
        .ok_or_else(|| not_in_host_set(&args.host))?;
    if host.local {
        return Err(CliError::usage(format!(
            "shell cannot target local host {}; use a local terminal directly",
            host.name
        ))
        .with_code(spacedeck::contract::ErrorCode::InvalidArguments));
    }
    let transport = crate::transport_for(cli)?;
    let ssh = transport.ssh();
    let line = ssh.shell_argv(host);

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
    Err(CliError::total_failure(format!(
        "could not run {}: {error}",
        line.join(" ")
    )))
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
const fn sessions_exit_code(hosts: usize, unreachable: usize) -> ExitCode {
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
    let sweep = spacedeck::ops::sessions(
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
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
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
                    "exited_hidden": if args.all { 0 } else { hidden },
                    "unreachable": unreachable,
                },
            })
        );
    } else {
        // As for `jobs`: when no host answered there is no empty listing to
        // report, only the unreachable line below.
        if rows.is_empty() && code == ExitCode::Success {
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
            eprintln!("{hidden} exited session(s) hidden; --all shows them");
        }
        if unreachable > 0 {
            eprintln!("{unreachable} host(s) unreachable; their sessions are not listed");
        }
    }
    Ok(code)
}

/// The refusal for a session target whose host half names no host here.
///
/// Classified as `unknown_host` with the host, as `shell` and the host-set
/// resolver already answered for the same mistake: the session verbs
/// used to say it with no code at all.
fn not_in_host_set(host: &str) -> CliError {
    CliError::usage(format!(
        "{host} is not in the host set; `spacedeck config hosts` lists what is"
    ))
    .with_code(spacedeck::contract::ErrorCode::UnknownHost)
    .with_host(host)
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
) -> Result<(Host, Backend), CliError> {
    let host = hosts
        .iter()
        .find(|h| h.name == host_name)
        .ok_or_else(|| not_in_host_set(host_name))?;
    // The seam's own class, not its sentence: a session that is not there
    // is `not_found` on that host — the caller's error, exit 2.
    let backend = spacedeck::ops::locate_session(client, host, session_name, hint).await?;
    Ok((host.clone(), backend))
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
pub async fn peek(cli: &crate::Cli, args: &PeekArgs, hosts: &[Host]) -> Result<ExitCode, CliError> {
    let (host_name, session_name) = session::split_target(&args.target)?;
    let hint = backend_hint(args.backend.as_deref())?;
    let (config, _) = crate::load(cli)?;
    let transport = crate::transport(&config, false);
    let client = JobClient::new(&transport);

    // One deadline over the lookup and the pane read, as the core's
    // `peek_session` applies for the other faces: a host whose multiplexer
    // never answers is a typed timeout, not a command that never returns.
    let (backend, pane) =
        spacedeck::transport::within(host_name, config.defaults.telemetry_timeout, async {
            let (host, backend) = locate(&client, hosts, host_name, session_name, hint).await?;
            let pane = client
                .peek(&host, backend, session_name, args.lines)
                .await?;
            Ok::<_, CliError>((backend, pane))
        })
        .await?;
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
) -> Result<ExitCode, CliError> {
    let (host_name, session_name) = session::split_target(&args.target)?;
    let hint = backend_hint(args.backend.as_deref())?;
    let (config, _) = crate::load(cli)?;
    let transport = crate::transport(&config, false);
    let client = JobClient::new(&transport);
    // Each read — the lookup, then every pane — is bounded as `peek` is, so a
    // host that stops answering ends the watch with its timeout instead of
    // holding it silently.
    let deadline = config.defaults.telemetry_timeout;
    // Keep one listener for the whole watch. Creating it inside the interval
    // leaves lookup and pane reads with the signal's default disposition, and
    // recreating it each round leaves a gap in which Ctrl-C is lost.
    let interrupted = tokio::signal::ctrl_c();
    tokio::pin!(interrupted);

    let (host, backend) = tokio::select! {
        biased;
        _ = &mut interrupted => {
            if cli.json {
                emit_json(&WatchSessionEvent::cancelled());
            }
            return Ok(ExitCode::Cancelled);
        }
        result = spacedeck::transport::within(
            host_name,
            deadline,
            locate(&client, hosts, host_name, session_name, hint),
        ) => result?,
    };

    let mut last: Option<Vec<u8>> = None;
    loop {
        let result = tokio::select! {
            biased;
            _ = &mut interrupted => {
                if cli.json {
                    emit_json(&WatchSessionEvent::cancelled());
                }
                return Ok(ExitCode::Cancelled);
            }
            result = spacedeck::transport::within(
                host_name,
                deadline,
                client.peek(&host, backend, session_name, args.lines),
            ) => result,
        };
        match result {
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
                let error = CliError::from(error);
                if cli.json {
                    emit_json(&WatchSessionEvent::error(error));
                } else {
                    eprintln!("spacedeck: {error}");
                }
                // Retain the watch's existing warning exit after successful
                // lookup; its closing metadata uses the same class as peek.
                return Ok(ExitCode::PartialFailure);
            }
        }
        tokio::select! {
            biased;
            _ = &mut interrupted => {
                if cli.json {
                    emit_json(&WatchSessionEvent::cancelled());
                }
                return Ok(ExitCode::Cancelled);
            }
            () = tokio::time::sleep(WATCH_INTERVAL) => {}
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
        emit_json(&WatchSessionEvent::pane(host, name, backend, pane));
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

/// Prints one watch-session event as one NDJSON record.
fn emit_json(event: &WatchSessionEvent) {
    match serde_json::to_string(&event) {
        Ok(text) => println!("{text}"),
        Err(error) => eprintln!("spacedeck: could not serialise a watch-session event: {error}"),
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
) -> Result<ExitCode, CliError> {
    let (config, _) = crate::load(cli)?;
    let transport = crate::transport(&config, false);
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
        .ok_or_else(|| not_in_host_set(host_name))?;

    // Bounded as `sessions` bounds each host: a wedged multiplexer is a typed
    // timeout rather than an attach that never prints its command.
    let sessions = spacedeck::transport::within(
        host_name,
        config.defaults.telemetry_timeout,
        client.sessions(host),
    )
    .await?;
    // An exited session is not somewhere to attach; offering it would produce a
    // command that fails for a reason the listing already knew.
    let attachable: Vec<&Session> = sessions.iter().filter(|s| !s.exited).collect();
    let chosen = match wanted {
        Some(name) => attachable.iter().find(|s| s.name == name).copied(),
        None => attachable.first().copied(),
    };
    let Some(target) = chosen else {
        // The host answered and has no such session: `not_found`, naming the
        // host. Nothing ran, so it is the caller's error — exit 2.
        return Err(match wanted {
            Some(name) => CliError::from(session::SessionError::NoSuchSession {
                name: name.to_owned(),
                host: host_name.to_owned(),
            }),
            None => {
                CliError::not_found(format!("no live session on {host_name}")).with_host(host_name)
            }
        });
    };

    // The user spacedeck itself would connect as, stated when `ssh` would not
    // arrive at the same one. Without this the printed line logs in as whoever
    // pastes it, whose $HOME holds none of the sessions just listed.
    let line = if host.local {
        session::local_attach_argv(&transport, host, target.backend, &target.name).await?
    } else {
        let ssh = transport.ssh();
        let resolved = ssh.resolve(host);
        let local = std::env::var("USER").unwrap_or_default();
        let user = (resolved.user != local).then(|| resolved.user.clone());
        session::attach_command(target.backend, &host.addr, &target.name, user.as_deref())?
    };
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
        // Rendered so it can be pasted into the person's own shell, which may
        // be fish rather than sh: the remote element carries quotes and, for
        // some names, backslashes, exactly where the two grammars differ.
        println!("{}", session::attach_display(&line));
    }

    if args.exec {
        // Replaces this process, so the interactive client owns the terminal
        // outright. Anything less — a child, a pipe — is how an attach ends up
        // with a mangled TTY on exit.
        let error = if host.local {
            match exec_replacing_local(&transport, host, &line) {
                Ok(error) => error,
                Err(error) => return Err(CliError::from(error)),
            }
        } else {
            exec_replacing(&line)
        };
        return Err(CliError::total_failure(format!(
            "could not run {}: {error}",
            session::attach_display(&line)
        )));
    }
    Ok(ExitCode::Success)
}

#[cfg(unix)]
fn exec_replacing(argv: &[String]) -> std::io::Error {
    use std::os::unix::process::CommandExt as _;

    std::process::Command::new(&argv[0]).args(&argv[1..]).exec()
}

/// Replaces this process with a local attach command under the same sanitized
/// environment used while discovering local sessions.
#[cfg(unix)]
fn exec_replacing_local(
    transport: &spacedeck::local::HostTransport,
    host: &Host,
    argv: &[String],
) -> Result<std::io::Error, spacedeck::transport::TransportError> {
    use std::os::unix::process::CommandExt as _;

    let mut command = transport.local_command(host, argv)?;
    Ok(command.exec())
}

#[cfg(not(unix))]
fn exec_replacing_local(
    transport: &spacedeck::local::HostTransport,
    host: &Host,
    argv: &[String],
) -> Result<std::io::Error, spacedeck::transport::TransportError> {
    let _ = (transport, argv);
    Err(spacedeck::transport::TransportError::ExecFailed {
        host: host.name.clone(),
        message: "local session attach is unsupported on this platform".to_owned(),
    })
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
    use super::{WatchSessionEvent, backend_hint, sessions_exit_code};
    use crate::ExitCode;
    use crate::error::CliError;
    use spacedeck::jobs::JobClientError;
    use spacedeck::session::Backend;
    use spacedeck::transport::TransportError;

    /// And the `jobs` rule: only a listing that reached no host failed.
    /// A host that answered with nothing is an answer, even beside one that
    /// could not be asked.
    #[test]
    fn a_sessions_listing_fails_only_when_it_reached_no_host() {
        assert_eq!(sessions_exit_code(2, 2), ExitCode::TotalFailure);
        assert_eq!(sessions_exit_code(1, 1), ExitCode::TotalFailure);
        // One host answered "no sessions", one was down: partial, still 0,
        // with the down host counted in `summary.unreachable`.
        assert_eq!(sessions_exit_code(2, 1), ExitCode::Success);
        assert_eq!(sessions_exit_code(2, 0), ExitCode::Success);
        assert_eq!(sessions_exit_code(0, 0), ExitCode::Success);
    }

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

    #[test]
    fn pane_event_preserves_the_existing_wire_fields_and_bytes_as_text() {
        let event = WatchSessionEvent::pane("edge", "dev", Backend::Zellij, b"ok\n\xff");
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "pane",
                "host": "edge",
                "session": "dev",
                "backend": "zellij",
                "text": "ok\n�",
            })
        );

        let wire = serde_json::to_string(&event).unwrap();
        assert!(!wire.contains('\n'), "pane events are one NDJSON record");
        assert_eq!(
            serde_json::from_str::<WatchSessionEvent>(&wire).unwrap(),
            event
        );
    }

    #[test]
    fn read_error_summary_preserves_error_without_a_synthetic_counts_object() {
        let event = WatchSessionEvent::error(CliError::usage("session ended"));
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "summary",
                "ok": false,
                "error": "session ended",
            })
        );
        assert!(value.get("summary").is_none());
        let wire = serde_json::to_string(&event).unwrap();
        assert!(
            !wire.contains('\n'),
            "error summaries are one NDJSON record"
        );
        assert_eq!(
            serde_json::from_str::<WatchSessionEvent>(&wire).unwrap(),
            event
        );
    }

    #[test]
    fn read_error_summary_preserves_transport_host_and_source_retryability() {
        for (source, retryable) in [
            (
                TransportError::Unreachable {
                    host: "edge".to_owned(),
                    message: "offline".to_owned(),
                },
                true,
            ),
            (
                TransportError::AuthFailed {
                    host: "edge".to_owned(),
                    message: "refused".to_owned(),
                },
                false,
            ),
        ] {
            let message = source.to_string();
            let event = WatchSessionEvent::error(CliError::from(JobClientError::Transport(source)));
            assert_eq!(
                serde_json::to_value(&event).unwrap(),
                serde_json::json!({
                    "schema": spacedeck::contract::SCHEMA,
                    "type": "summary",
                    "ok": false,
                    "error": message,
                    "code": "unreachable",
                    "host": "edge",
                    "retryable": retryable,
                })
            );
            let wire = serde_json::to_string(&event).unwrap();
            assert_eq!(
                serde_json::from_str::<WatchSessionEvent>(&wire).unwrap(),
                event
            );
        }
    }

    #[test]
    fn legacy_watch_summaries_decode_without_inventing_error_metadata() {
        for value in [
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "summary",
                "ok": false,
                "error": "session ended",
            }),
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "summary",
                "ok": false,
                "summary": { "total": 1, "cancelled": 1 },
            }),
        ] {
            let event = serde_json::from_value::<WatchSessionEvent>(value.clone()).unwrap();
            assert_eq!(serde_json::to_value(event).unwrap(), value);
        }
    }

    #[test]
    fn cancellation_summary_preserves_the_existing_counts_object() {
        let event = WatchSessionEvent::cancelled();
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "summary",
                "ok": false,
                "summary": { "total": 1, "cancelled": 1 },
            })
        );
        assert!(value.get("error").is_none());
        let wire = serde_json::to_string(&event).unwrap();
        assert!(
            !wire.contains('\n'),
            "cancellation summaries are one NDJSON record"
        );
        assert_eq!(
            serde_json::from_str::<WatchSessionEvent>(&wire).unwrap(),
            event
        );
    }
}
