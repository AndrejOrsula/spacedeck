//! Peek and watch-session commands and their wire event types.

use std::io::Write as _;
use std::time::Duration;

use clap::Args;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::inventory::Host;
use spacedeck::jobs::JobClient;
use spacedeck::session::{self, Backend};

use super::shared::{backend_hint, locate};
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
    pub(super) fn pane(host: &str, session: &str, backend: Backend, pane: &[u8]) -> Self {
        Self::Pane {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            host: host.to_owned(),
            session: session.to_owned(),
            backend: backend.as_str().to_owned(),
            text: String::from_utf8_lossy(pane).into_owned(),
        }
    }

    /// Builds the read-error close record.
    pub(super) fn error(error: CliError) -> Self {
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
    pub(super) fn cancelled() -> Self {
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
                let exit = error.exit;
                if cli.json {
                    emit_json(&WatchSessionEvent::error(error));
                } else {
                    eprintln!("spacedeck: {error}");
                }
                return Ok(exit);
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
