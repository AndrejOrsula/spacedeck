//! Drain reporting shared by `submit` and `resume`: interruption, exit code and closing summary.

use super::Printer;
use spacedeck::contract::ExitCode;
use spacedeck::ledger::Ledger;
use spacedeck::schedule::Recorder;
use spacedeck::{contract, schedule};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic;
use std::task::Waker;
use tokio::signal;

/// Adds the coordinated lineage to successful output without changing legacy
/// command shapes that do not have one.
pub(super) fn attach_run_id(body: &mut serde_json::Value, run_id: Option<&str>) {
    if let (Some(run_id), Some(map)) = (run_id, body.as_object_mut()) {
        map.insert("run_id".to_owned(), serde_json::json!(run_id));
    }
}

/// The observer a drain gets: the printer, wrapped by the core recorder that
/// writes the explicitly selected ledger and fires `job_done`.
pub(super) fn recorder<'a>(
    printer: &'a Printer,
    ledger: Option<Ledger>,
    manifest: &str,
    config: &spacedeck::Config,
    warn: &'a (dyn Fn(&str) + Send + Sync),
) -> Recorder<'a> {
    spacedeck::schedule::Recorder::for_manifest(manifest)
        .with_ledger(ledger)
        .with_job_done(config.hooks.job_done.clone())
        .with_inner(printer)
        .reporting_to(warn)
}

/// Where the recorder's ledger and hook failures go.
pub(super) fn warn_to_stderr(message: &str) {
    eprintln!("spacedeck: {message}");
}

/// Runs a drain until it finishes or Ctrl-C, whichever comes first.
///
/// A drain is the longest-running thing this program does — a manifest with
/// `--drain` holds the terminal until the last job ends — and Ctrl-C used to
/// take the default disposition: the process died mid-line, printed no closing
/// summary, and left the operator to work out from the fleet what had been
/// placed. The jobs themselves are detached and survive either way, so
/// what is interrupted is the *queue*, and `resume` picks it up.
///
/// `Ok(None)` means the operator interrupted it.
pub(super) async fn drain_until_interrupted<T, E>(
    drain: impl Future<Output = Result<T, E>>,
) -> Option<Result<T, E>> {
    // Listening before the drain is first polled, so before its first launch.
    let mut interrupt = Interrupt::listen();
    tokio::select! {
        report = drain => Some(report),
        () = interrupt.received() => None,
    }
}

/// Waits for Ctrl-C: `tokio::signal::ctrl_c()`, boxed so it can be held.
type CtrlC = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;

/// One Ctrl-C listener for the whole of a command, listening from the moment
/// it is made.
///
/// `tokio::signal::ctrl_c` is an `async fn`: it installs the handler and
/// subscribes only when first polled, and until a handler is installed
/// Ctrl-C keeps the default disposition and kills the process. Tokio also
/// delivers a signal only to the listeners that exist when it arrives, so one
/// that lands between dropping a `ctrl_c()` and polling the next is lost. A
/// gang `submit --drain` first listened in its watch, after the launch and
/// the `launched` record, so an interrupt in between killed it by signal,
/// with no closing summary and no exit 4.
pub(super) struct Interrupt(Option<CtrlC>);

impl Interrupt {
    /// Installs the handler and subscribes now, before the caller's next step.
    pub(super) fn listen() -> Self {
        let mut ctrl_c: CtrlC = Box::pin(signal::ctrl_c());
        // The first poll is what registers. Only a handler that could not be
        // installed finishes it, and that counts as received, as it did for
        // every `select!` on `ctrl_c()` this replaces.
        let waker = Waker::noop();
        let registered = ctrl_c
            .as_mut()
            .poll(&mut std::task::Context::from_waker(waker))
            .is_pending();
        Self(registered.then_some(ctrl_c))
    }

    /// Resolves at the first Ctrl-C since [`Self::listen`], at once if it has
    /// already arrived. Cancel-safe: dropped unfinished, it keeps listening.
    pub(super) async fn received(&mut self) {
        if let Some(ctrl_c) = self.0.as_mut() {
            let _ = ctrl_c.as_mut().await;
            self.0 = None;
        }
    }
}

/// What an interrupted drain says on the way out.
///
/// The count records placements observed before interruption. An in-flight
/// target acknowledgement can precede its observer callback, so resume must
/// reconcile durable state rather than infer remaining work from this count.
/// Under the design, interruption is exit 4 rather than an unconfirmed total refusal.
pub(super) fn interrupted(
    cli: &crate::Cli,
    verb: &str,
    printer: &Printer,
    manifest: &str,
) -> ExitCode {
    let placed = printer.placed.load(atomic::Ordering::Relaxed);
    if cli.json {
        let mut body = serde_json::json!({
            "schema": contract::SCHEMA,
            "ok": false,
            "command": verb,
            "type": "summary",
            "interrupted": true,
            "placed": placed,
            "manifest": manifest,
        });
        attach_run_id(&mut body, printer.run_id.as_deref());
        println!("{body}");
    } else {
        if let Some(run_id) = printer.run_id.as_deref() {
            println!("run {run_id}");
        }
        // The count is the returned outcome; the resume command is guidance.
        println!("interrupted: {placed} job(s) were placed and are still running");
        eprintln!("  `spacedeck resume {manifest}` picks the queue up");
    }
    ExitCode::Cancelled
}

/// A drain's exit code, per the CLI spec's table.
///
/// Every one of these used to answer `PartialFailure` or `Success` and nothing
/// else, so a submit where *every* job failed — or where every one went
/// unplaced because the whole fleet was unreachable — reported "some hosts or
/// jobs failed". The same fleet under `run` reports 3. An agent switching on
/// the code was told something worked when nothing had.
///
/// A job still running is not a failure: `submit` without `--drain` returns
/// with the queue live, and that is its success case.
pub(super) fn drain_exit_code(report: &schedule::DrainReport) -> ExitCode {
    let good = report.succeeded() + report.running.len();
    let bad = report.failed() + report.unplaced.len();
    if bad == 0 {
        ExitCode::Success
    } else if good == 0 {
        ExitCode::TotalFailure
    } else {
        ExitCode::PartialFailure
    }
}

fn summary_body(
    command: &str,
    report: &schedule::DrainReport,
    total: usize,
    prune_failed: &[String],
    run_id: Option<&str>,
) -> serde_json::Value {
    let mut body = serde_json::json!({
        "schema": contract::SCHEMA,
        "type": "summary",
        "ok": report.failed() == 0 && report.unplaced.is_empty(),
        "command": command,
        "summary": {
            "total": total,
            "placed": report.finished.len() + report.running.len(),
            "ok": report.succeeded(),
            "failed": report.failed(),
            "running": report.running.len(),
            "unplaced": report.unplaced.len(),
            // What is left when the caller did not ask for a drain and the
            // concurrency cap was reached. Without it a submit of three points
            // with `max_parallel = 1` reported `total: 3, placed: 1,
            // unplaced: 0` and left the missing two to be inferred — the same
            // arithmetic that did not add up in `resume`.
            "pending": total
                .saturating_sub(report.finished.len() + report.running.len())
                .saturating_sub(report.unplaced.len()),
        },
        "unplaced": report.unplaced.iter().map(|(index, reason)| {
            serde_json::json!({ "index": index, "reason": reason })
        }).collect::<Vec<_>>(),
    });
    // Additive, and only when there is something to say: a key that is absent
    // on every ordinary run cannot break a reader that does not know it, and a
    // reader that does know it learns that this fleet's retention window is
    // not being enforced everywhere it claims to be.
    if !prune_failed.is_empty()
        && let Some(map) = body.as_object_mut()
    {
        map.insert("prune_failed".to_owned(), serde_json::json!(prune_failed));
    }
    attach_run_id(&mut body, run_id);
    body
}

pub(super) fn summarise(
    json: bool,
    command: &str,
    report: &schedule::DrainReport,
    total: usize,
    prune_failed: &[String],
    run_id: Option<&str>,
) {
    if json {
        let body = summary_body(command, report, total, prune_failed, run_id);
        println!("{body}");
        return;
    }
    if let Some(run_id) = run_id {
        println!("run {run_id}");
    }
    let placed = report.finished.len() + report.running.len();
    println!(
        "{placed} of {total} placed; {} succeeded, {} failed, {} still running",
        report.succeeded(),
        report.failed(),
        report.running.len()
    );
    let pending = total
        .saturating_sub(placed)
        .saturating_sub(report.unplaced.len());
    if pending > 0 {
        println!("  {pending} pending. Run `spacedeck resume <manifest-id>` to place the rest.");
    }
    for (index, reason) in &report.unplaced {
        println!("  job {index} was not placed: {reason}");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
