//! Human-facing rendering. The machine-facing shapes live in
//! [`spacedeck::contract`] and are printed verbatim.

use spacedeck::capability::{HostCapabilities, JobSupport};
use spacedeck::contract::{
    Envelope, ErrorCode, HostResult, HostStatus, SCHEMA, Stream, StreamEvent,
    Summary as ResultSummary, fold_results,
};
use spacedeck::doctor::{Check, Verdict, worst};
use spacedeck::telemetry::{GpuMemoryStatus, GpuSample, HostSample};
use spacedeck::{Config, Host, Inventory};

/// One machine-readable record from `logs` or `tail`.
//
// These records are deliberately separate from [`StreamEvent`]. A log slice
// carries byte offsets and a generation, while a streamed `run` line does not;
// pretending that the two shapes are interchangeable made the old log output
// undocumented and made an empty finite read indistinguishable from silence.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum LogEvent {
    /// A chunk of log text. `text` retains the existing byte-offset fields.
    Line {
        /// Schema identifier.
        schema: String,
        /// Job whose log was read.
        job_id: String,
        /// Host holding the job.
        host: String,
        /// Stream selected by `--stderr`.
        stream: Stream,
        /// UTF-8 text from this slice.
        text: String,
        /// Byte offset to use for the next read.
        next_offset: u64,
        /// Log generation at this read.
        generation: u64,
    },
    /// The target trimmed or replaced the log between reads.
    #[serde(rename = "log_rotated")]
    LogRotated {
        /// Schema identifier.
        schema: String,
        /// Job whose log was read.
        job_id: String,
        /// Host holding the job.
        host: String,
        /// New log generation.
        generation: u64,
    },
    /// The follow implementation currently serving the log.
    #[serde(rename = "log_mode")]
    Mode {
        /// Schema identifier.
        schema: String,
        /// Job whose log is being followed.
        job_id: String,
        /// Host holding the job.
        host: String,
        /// Active implementation, such as `streaming` or
        /// `polling_fallback`.
        mode: String,
        /// Why the implementation changed, when it fell back.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// The finite read or follow ended, including an empty log.
    Summary {
        /// Schema identifier.
        schema: String,
        /// Job whose log was read.
        job_id: String,
        /// Host holding the job.
        host: String,
        /// Stream selected by `--stderr`.
        stream: Stream,
        /// Whether the log query itself succeeded.
        ok: bool,
        /// True when this record closes a read at the current file end.
        eof: bool,
        /// Whether the job had reached a terminal state when this was read.
        terminal: bool,
        /// Current job state, retained as text for stable CLI output.
        status: String,
        /// Terminal reason, or the reason a reader stopped early.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        termination: Option<String>,
        /// Byte offset reached by the reader.
        next_offset: u64,
        /// Log generation at the final read.
        generation: u64,
        /// Counts for the one host queried, matching the result contract.
        summary: ResultSummary,
        /// Read error, when the stream had already emitted records.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// The read error's class, when the failing operation named one: the
        /// same `code` the error envelope carries.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<ErrorCode>,
        /// Whether the same read could succeed later, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retryable: Option<bool>,
    },
}

impl LogEvent {
    /// Stamp a log event with the current public schema identifier.
    pub(crate) fn line(
        job_id: &str,
        host: &str,
        stream: Stream,
        text: String,
        next_offset: u64,
        generation: u64,
    ) -> Self {
        Self::Line {
            schema: SCHEMA.to_owned(),
            job_id: job_id.to_owned(),
            host: host.to_owned(),
            stream,
            text,
            next_offset,
            generation,
        }
    }

    /// Stamp a rotation notification with the current public schema identifier.
    pub(crate) fn rotated(job_id: &str, host: &str, generation: u64) -> Self {
        Self::LogRotated {
            schema: SCHEMA.to_owned(),
            job_id: job_id.to_owned(),
            host: host.to_owned(),
            generation,
        }
    }

    /// Build a record naming the implementation serving a log follow.
    pub(crate) fn mode(job_id: &str, host: &str, mode: &str, reason: Option<&str>) -> Self {
        Self::Mode {
            schema: SCHEMA.to_owned(),
            job_id: job_id.to_owned(),
            host: host.to_owned(),
            mode: mode.to_owned(),
            reason: reason.map(ToOwned::to_owned),
        }
    }

    /// Build a closing record for a finite read, terminal follow, cancellation
    /// or an error after data was already delivered.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn summary(
        job_id: &str,
        host: &str,
        stream: Stream,
        ok: bool,
        eof: bool,
        status: &JobStatusForOutput,
        next_offset: u64,
        generation: u64,
        termination: Option<String>,
        error: Option<String>,
    ) -> Self {
        let mut counts = status.summary;
        if termination.as_deref() == Some("cancelled") {
            // Cancellation stops the query while the job may still be
            // running. Keep that lifecycle state in `status`, but classify
            // this one-host CLI operation as cancelled in its result counts.
            counts.total = counts.total.max(1);
            counts.ok = 0;
            counts.failed = 0;
            counts.unreachable = 0;
            counts.cancelled = counts.cancelled.max(1);
        }
        Self::Summary {
            schema: SCHEMA.to_owned(),
            job_id: job_id.to_owned(),
            host: host.to_owned(),
            stream,
            ok,
            eof,
            terminal: status.terminal,
            status: status.value.clone(),
            termination,
            next_offset,
            generation,
            summary: counts,
            error,
            code: None,
            retryable: None,
        }
    }

    /// Puts the class of a read failure on a closing record, so the stream's
    /// last line says what the error envelope would have.
    ///
    /// Only a `Summary` has somewhere to put it; any other record is returned
    /// unchanged. The job follow attaches this when its read error is a
    /// classified `CliError`; a summary that closes cleanly never carries it.
    #[allow(dead_code)]
    pub(crate) fn with_class(mut self, class: &crate::error::CliError) -> Self {
        if let Self::Summary {
            code, retryable, ..
        } = &mut self
        {
            *code = class.code;
            *retryable = class.retryable;
        }
        self
    }
}

/// The small status bundle needed while rendering a log close record.
///
/// Keeping this presentation type local avoids making the core job status
/// enum part of the CLI log wire shape; its string form remains additive and
/// stable even as the core gains richer lifecycle states.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JobStatusForOutput {
    /// Display form of the core job status.
    pub(crate) value: String,
    /// Whether the status is terminal.
    pub(crate) terminal: bool,
    /// The query's one-host result counts.
    pub(crate) summary: ResultSummary,
}

/// Print one log record as one NDJSON line.
pub(crate) fn log_event(event: &LogEvent) {
    match serde_json::to_string(event) {
        Ok(text) => println!("{text}"),
        Err(error) => eprintln!("spacedeck: could not serialise a log event: {error}"),
    }
}

/// Prints per-host results, folding identical answers unless told not to.
pub fn human(results: &[HostResult], no_fold: bool) {
    if no_fold {
        for r in results {
            print_one(&r.host, r);
        }
    } else {
        // Only hosts that actually ran take part in folding. An unreachable
        // host has no output, and folding it in would print a row of hosts with
        // nothing after the colon — which reads as "they answered with
        // silence" rather than "they never answered".
        let ran: Vec<HostResult> = results
            .iter()
            .filter(|r| r.status != HostStatus::Unreachable)
            .cloned()
            .collect();
        for fold in fold_results(&ran) {
            let label = fold.label();
            let body = fold.output.trim_end_matches('\n');
            let errors = fold.stderr.trim_end_matches('\n');
            if body.is_empty() && errors.is_empty() {
                println!("{label}:");
            } else {
                for line in body.lines() {
                    println!("{label}: {line}");
                }
            }
            // On stderr, so a pipeline reading stdout still gets only output,
            // and a person watching the terminal still gets told why.
            for line in errors.lines() {
                eprintln!("{label}: {line}");
            }
        }
        // Reasons never fold: why a host was unreachable is specific to it.
        for r in results {
            if r.status == HostStatus::Unreachable
                && let Some(err) = &r.error
            {
                eprintln!("{}: {err}", r.host);
            }
        }
    }

    // A host that failed *silently* is named here, because nothing else names
    // it. Folding keeps two hosts apart when their exit codes differ, so
    // `echo same` succeeding on one and failing on the other prints two
    // identical lines and a summary saying "1 ok, 1 failed" — a count, with no
    // way to tell which host it counted. A host that wrote to stderr has
    // already identified itself, and repeating it would bury the message it
    // gave. On stderr, like every other diagnostic here.
    for line in silent_failures(results) {
        eprintln!("{line}");
    }

    let summary = ResultSummary::of(results);
    eprintln!(
        "{} host(s): {} ok, {} failed, {} unreachable",
        summary.total, summary.ok, summary.failed, summary.unreachable
    );
}

/// Prints ping's answer rows separately from run's payload renderer.
///
/// Ping has no payload stream to protect: an unreachable host and its reason
/// are the query answer, so both belong on stdout. The summary remains
/// narration on stderr. Machine mode uses the same envelope bytes as the
/// generic report path.
pub fn ping(json: bool, results: &[HostResult]) {
    if json {
        let envelope = Envelope::new("ping", results.to_vec());
        match serde_json::to_string(&envelope) {
            Ok(text) => println!("{text}"),
            Err(error) => eprintln!("spacedeck: could not serialise the result: {error}"),
        }
        return;
    }

    for result in results {
        let (output, diagnostics) = one_host_lines(&result.host, result);
        for line in output {
            println!("{line}");
        }
        if result.status == HostStatus::Unreachable {
            for line in diagnostics {
                println!("{line}");
            }
        } else {
            for line in diagnostics {
                eprintln!("{line}");
            }
        }
    }
    let summary = ResultSummary::of(results);
    eprintln!(
        "{} host(s): {} ok, {} failed, {} unreachable",
        summary.total, summary.ok, summary.failed, summary.unreachable
    );
}

/// `run --diff`: the majority answer named, every other answer as a diff.
///
/// Only hosts that ran take part, as in [`human`]; an unreachable host has no
/// answer to compare and is reported by name on stderr, as it is there.
pub fn diff(json: bool, results: &[HostResult]) {
    let ran: Vec<HostResult> = results
        .iter()
        .filter(|r| r.status != HostStatus::Unreachable)
        .cloned()
        .collect();
    let report = spacedeck::diff::diff_folds(&fold_results(&ran));

    if json {
        // The envelope, with the report beside the results: `reference` and
        // `diffs` are additive keys on the `run` envelope.
        let envelope = spacedeck::contract::Envelope::new("run", results.to_vec());
        let mut body = serde_json::to_value(&envelope).unwrap_or_default();
        if let serde_json::Value::Object(map) = &mut body {
            let (reference, diffs) = report.as_ref().map_or(
                (
                    serde_json::Value::Null,
                    serde_json::Value::Array(Vec::new()),
                ),
                |report| {
                    (
                        serde_json::to_value(&report.reference).unwrap_or_default(),
                        serde_json::to_value(&report.diffs).unwrap_or_default(),
                    )
                },
            );
            map.insert("reference".to_owned(), reference);
            map.insert("diffs".to_owned(), diffs);
        }
        println!("{body}");
        return;
    }

    if let Some(report) = &report {
        let hosts = report.reference.hosts.len();
        println!(
            "{}: reference ({hosts} host(s){})",
            report.reference.label,
            report
                .reference
                .exit
                .map_or_else(String::new, |e| format!(", exit {e}"))
        );
        for diff in &report.diffs {
            print!("{}", diff.unified);
            if diff.hunks == 0 {
                // Same stdout, separate fold: the reason is the exit or stderr.
                println!(
                    "{}: same output, exit {}",
                    diff.label,
                    diff.exit.map_or_else(|| "-".to_owned(), |e| e.to_string())
                );
            }
            for line in diff.stderr.trim_end_matches('\n').lines() {
                eprintln!("{}: {line}", diff.label);
            }
        }
        if report.diffs.is_empty() {
            eprintln!("no differences");
        }
    }
    for r in results {
        if r.status == HostStatus::Unreachable
            && let Some(err) = &r.error
        {
            eprintln!("{}: {err}", r.host);
        }
    }
    for line in silent_failures(results) {
        eprintln!("{line}");
    }
    let summary = ResultSummary::of(results);
    eprintln!(
        "{} host(s): {} ok, {} failed, {} unreachable",
        summary.total, summary.ok, summary.failed, summary.unreachable
    );
}

/// `gpus --idle`, including malformed ring records in machine output.
pub fn idle_counted(
    json: bool,
    rows: &[spacedeck::ring::IdleHost],
    window: std::time::Duration,
    threshold: u32,
    skipped: usize,
) {
    if json {
        envelope(&serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "gpus",
            "window_s": window.as_secs(),
            "idle_threshold_pct": threshold,
            "skipped": skipped,
            "results": rows.iter().map(|row| serde_json::json!({
                "host": row.host,
                "samples": row.samples,
                "idle": row.idle,
            })).collect::<Vec<_>>(),
        }));
        return;
    }
    let mut any = false;
    println!(
        "{:<16} {:>4} {:>8} {:>8}  window",
        "host", "gpu", "samples", "max"
    );
    for row in rows {
        for gpu in &row.idle {
            any = true;
            println!(
                "{:<16} {:>4} {:>8} {:>7}%  {}s at or under {threshold}%",
                row.host,
                gpu.index,
                gpu.samples,
                gpu.max_util,
                window.as_secs(),
            );
        }
    }
    if !any {
        let sampled = rows.iter().filter(|r| r.samples > 0).count();
        println!(
            "no idle GPU in the window: {sampled} of {} host(s) have samples in it",
            rows.len()
        );
    }
}

/// `status --last`.
pub fn last(json: bool, summary: Option<&spacedeck::ring::SweepSummary>) {
    if json {
        envelope(&serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "status",
            "last": summary,
        }));
        return;
    }
    if let Some(summary) = summary {
        println!("{}", summary.glyphs());
    }
}

/// `spacedeck ledger`, including malformed records in machine output.
pub fn ledger_counted(
    json: bool,
    entries: &[spacedeck::ledger::LedgerEntry],
    by: spacedeck::ledger::By,
    days: u32,
    jobs: bool,
    path: &std::path::Path,
    skipped: usize,
) {
    let rows = spacedeck::ledger::tally(entries, by);
    if json {
        envelope(&serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "ledger",
            "days": days,
            "skipped": skipped,
            "by": match by {
                spacedeck::ledger::By::Manifest => "manifest",
                spacedeck::ledger::By::Actor => "actor",
                spacedeck::ledger::By::Host => "host",
            },
            "totals": rows,
            "jobs": if jobs { serde_json::to_value(entries).unwrap_or_default() } else { serde_json::Value::Null },
        }));
        return;
    }
    if entries.is_empty() {
        println!(
            "no job was seen ending in the last {days} day(s) ({})",
            path.display()
        );
        return;
    }
    if jobs {
        println!(
            "{:<24} {:<28} {:<14} {:<12} {:>5} {:>8} {:>10}",
            "at", "job", "host", "status", "slots", "wall", "slot-h"
        );
        for entry in entries {
            println!(
                "{:<24} {:<28} {:<14} {:<12} {:>5} {:>7}s {:>10.2}",
                entry.at,
                entry.job_id,
                entry.host,
                entry.status,
                entry.slots,
                entry.wall_s,
                entry.slot_hours
            );
        }
        return;
    }
    println!(
        "{:<28} {:>5} {:>5} {:>10}  last {days} day(s)",
        match by {
            spacedeck::ledger::By::Manifest => "manifest",
            spacedeck::ledger::By::Actor => "actor",
            spacedeck::ledger::By::Host => "host",
        },
        "jobs",
        "ok",
        "slot-h"
    );
    for row in rows {
        println!(
            "{:<28} {:>5} {:>5} {:>10.2}",
            row.key, row.jobs, row.succeeded, row.slot_hours
        );
    }
}

/// `spacedeck wake`: what was broadcast from here, what was relayed.
pub fn wake(
    json: bool,
    set: &str,
    local: &[(String, Option<String>)],
    relayed: &[HostResult],
    ok: bool,
) {
    if json {
        envelope(&serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": ok,
            "command": "wake",
            "woken": local.iter().map(|(name, error)| serde_json::json!({
                "host": name,
                "broadcast": error.is_none(),
                "error": error,
            })).collect::<Vec<_>>(),
            "via": relayed,
        }));
        return;
    }
    for (name, error) in local {
        match error {
            None => println!("{name}: magic packet broadcast from here"),
            Some(e) => println!("{name}: could not broadcast from here: {e}"),
        }
    }
    for r in relayed {
        match r.status {
            HostStatus::Ok => println!("{}: relayed", r.host),
            _ => println!(
                "{}: relay failed: {}",
                r.host,
                r.error
                    .clone()
                    .unwrap_or_else(|| r.stderr.trim().to_owned())
            ),
        }
    }
    eprintln!(
        "wake sends and cannot confirm; `spacedeck ping {set} --wait 90s` says when they answer"
    );
}

/// Names the hosts that failed without saying anything.
///
/// Folding keeps two hosts apart when their exit codes differ, so a command
/// that succeeds on one host and fails on another with the same output prints
/// two identical lines and a summary reading "1 ok, 1 failed" — a count, with
/// no way to tell which host it counted. A host that wrote to stderr has
/// already identified itself, and repeating it would bury the message it gave.
fn silent_failures(results: &[HostResult]) -> Vec<String> {
    results
        .iter()
        .filter(|r| r.status == HostStatus::Failed && r.stderr.trim().is_empty())
        .map(|r| match r.exit {
            Some(code) => format!("{}: exited {code}", r.host),
            None => format!("{}: failed", r.host),
        })
        .collect()
}

fn print_one(label: &str, r: &HostResult) {
    let (out, err) = one_host_lines(label, r);
    for line in out {
        println!("{line}");
    }
    for line in err {
        eprintln!("{line}");
    }
}

/// One host's rendering, as `(stdout, stderr)` lines.
///
/// Split out from the printing so the empty case can be tested: a host that
/// ran and said nothing still has to appear. `--no-fold` used to drop it
/// entirely, so the flag that means "show me every host separately" showed
/// *fewer* hosts than folding did, and `ping` — which runs `true` and so has
/// no output by construction — never named a single machine it had reached.
fn one_host_lines(label: &str, r: &HostResult) -> (Vec<String>, Vec<String>) {
    let out: Vec<String> = r
        .stdout
        .trim_end_matches('\n')
        .lines()
        .map(|line| format!("{label}: {line}"))
        .collect();
    let mut err: Vec<String> = r
        .stderr
        .trim_end_matches('\n')
        .lines()
        .map(|line| format!("{label}: {line}"))
        .collect();
    if let Some(e) = &r.error {
        err.push(format!("{label}: {e}"));
    }
    if out.is_empty() && err.is_empty() {
        // The same bare label the folded branch prints for empty output, so
        // the two renderings of the same result agree on which hosts exist.
        return (vec![format!("{label}:")], err);
    }
    (out, err)
}

/// Prints one NDJSON event.
pub fn stream_event(event: &StreamEvent) {
    match serde_json::to_string(event) {
        Ok(text) => println!("{text}"),
        Err(e) => eprintln!("spacedeck: could not serialise an event: {e}"),
    }
}

/// The hosts a `run` set aside before it executed: the weekday reservations
/// a broad set skipped, or the `--pick` choice with every host it
/// did not choose.
#[derive(Debug, Default)]
pub struct SetAside {
    /// Hosts a reservation kept out of a broad set, without `--pick`.
    pub reserved: Vec<spacedeck::schedule::Exclusion>,
    /// The `--pick` choice and its exclusions.
    pub placement: Option<spacedeck::schedule::Pick>,
}

impl SetAside {
    /// Adds the additive keys to a run envelope or plan: `reserved` when a
    /// host was skipped, `placement` when one was picked; neither otherwise.
    pub fn annotate(&self, body: &mut serde_json::Value) {
        if !self.reserved.is_empty() {
            body["reserved"] = serde_json::json!(self.reserved);
        }
        if let Some(placement) = &self.placement {
            body["placement"] = serde_json::json!(placement);
        }
    }

    /// One line per host set aside, as `run` names them on stderr and a
    /// plan lists them under its hosts.
    pub fn lines(&self) -> Vec<String> {
        let skipped = self
            .reserved
            .iter()
            .map(|e| format!("skipped {}: {}", e.host, e.reason));
        let excluded = self
            .placement
            .iter()
            .flat_map(|pick| &pick.excluded)
            .map(|e| format!("excluded {}: {}", e.host, e.reason));
        skipped.chain(excluded).collect()
    }
}

/// Prints what a run would do, without doing it.
pub fn plan(
    json: bool,
    hosts: &[Host],
    aside: &SetAside,
    argv: &[String],
    script: Option<&str>,
    rendered: &str,
) {
    if json {
        let mut plan = serde_json::json!({
            "hosts": hosts.iter().map(|h| &h.name).collect::<Vec<_>>(),
            "argv": argv,
            "wire_command": rendered,
        });
        aside.annotate(&mut plan);
        if let Some(script) = script {
            plan["script"] = serde_json::json!({
                "lines": script.lines().count(),
                "bytes": script.len(),
                "text": script,
            });
        }
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "run",
            "plan": plan,
        });
        println!("{body}");
        return;
    }
    println!("would run on {} host(s):", hosts.len());
    for h in hosts {
        println!("  {} ({})", h.name, h.addr);
    }
    for line in aside.lines() {
        println!("  {line}");
    }
    if let Some(script) = script {
        let source = argv
            .get(1)
            .filter(|path| *path != "-")
            .map_or("standard input", String::as_str);
        println!(
            "script ({} line(s), {} bytes, from {source}):",
            script.lines().count(),
            script.len(),
        );
        for line in script.lines() {
            println!("  {line}");
        }
    } else {
        println!("argv (each element is one argument, never re-split):");
        for (i, a) in argv.iter().enumerate() {
            println!("  [{i}] {a:?}");
        }
    }
    println!("wire command:\n  {rendered}");
}

/// Says what `env_passthrough` will and will not carry.
///
/// The architecture promises both of these are said here rather than discovered from a job
/// that ran for six hours and logged nowhere: which names are not set on this
/// machine, and that a forwarded value is plaintext at rest on the target.
fn report_env_passthrough(config: &Config) {
    if config.defaults.env_passthrough.is_empty() {
        return;
    }

    println!(
        "\nenv_passthrough: {}",
        config.defaults.env_passthrough.join(", ")
    );
    // The architecture promises both of these are said here rather than discovered from a
    // job that ran for six hours and logged nowhere.
    let missing = spacedeck::env::missing(&config.defaults.env_passthrough);
    if missing.is_empty() {
        println!("      all set in this environment.");
    } else {
        println!(
            "      not set here, so jobs will run without them: {}",
            missing.join(", ")
        );
    }
    println!(
        "      a forwarded value is plaintext at rest in the job directory for the \
         retention window,"
    );
    println!(
        "      so keep the state directory out of every sync profile — and note that a \
         shared $HOME puts it on the wire."
    );
}

/// Reports what the configuration describes and what is doubtful about it.
///
/// Returns the worst of its findings as a [`Verdict`], which is the exit code:
/// a cap below the fleet size, an `addr` that drifts from
/// `~/.ssh/config`, a probe that failed or found the inventory wrong are each
/// `warn`; a host without `peer_addr` is the note it has always been. The
/// inventory parsed, or this would not have been reached, so the one `fail`
/// is an `addr` written as `host:port`, which no network can make reachable as
/// written. Under `--no-probe` only the local comparisons count, and the
/// report says so.
pub fn check(
    json: bool,
    config: &Config,
    inventory: &Inventory,
    probed: &[HostCapabilities],
    no_probe: bool,
) -> Verdict {
    let hosts = inventory.hosts();
    let gpu_hosts = hosts.iter().filter(|h| h.gpus > 0).count();
    let no_exec = hosts.iter().filter(|h| h.is_no_exec()).count();
    let total_slots: u32 = hosts.iter().map(|h| h.slots).sum();
    let groups: Vec<&str> = inventory.group_names().collect();
    let missing_peer: Vec<&str> = hosts
        .iter()
        .filter(|h| h.peer_addr.is_none() && !h.is_no_exec())
        .map(|h| h.name.as_str())
        .collect();
    let missing_local_peer: Vec<&str> = hosts
        .iter()
        .filter(|h| h.local && h.peer_addr.is_none() && !h.is_no_exec())
        .map(|h| h.name.as_str())
        .collect();
    let missing_remote_peer: Vec<&str> = hosts
        .iter()
        .filter(|h| !h.local && h.peer_addr.is_none() && !h.is_no_exec())
        .map(|h| h.name.as_str())
        .collect();

    let checks = check_findings(config, inventory, probed, &missing_peer, no_probe);
    let verdict = worst(&checks);

    if json {
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            // As `doctor` scores it: the envelope and the exit code agree.
            "ok": verdict == Verdict::Ok,
            "command": "config check",
            "inventory": {
                "hosts": hosts.len(),
                "gpu_hosts": gpu_hosts,
                "no_exec_hosts": no_exec,
                "total_slots": total_slots,
                "groups": groups,
                "hosts_without_peer_addr": missing_peer,
                "local_hosts_without_peer_addr": missing_local_peer,
                "remote_hosts_without_peer_addr": missing_remote_peer,
            },
            "limits": config.limits,
            "probed": probed,
            // Additive: every finding the verdict was scored from, as
            // `doctor` lists its checks, so a `warn` says why.
            "checks": checks,
            // Additive: the same verdict the exit code carries, so a reader
            // of the envelope does not have to re-derive it from the
            // findings.
            "verdict": verdict,
        });
        println!("{body}");
        return verdict;
    }

    println!("inventory: {} host(s), {total_slots} slot(s)", hosts.len());
    println!("  with GPUs:  {gpu_hosts}");
    println!("  no-exec:    {no_exec} (visible to sync, refused by run/submit)");
    println!(
        "  groups:     {}",
        if groups.is_empty() {
            "none".to_owned()
        } else {
            groups.join(", ")
        }
    );
    if hosts.len() > config.limits.max_hosts_per_op {
        println!(
            "\nwarning: limits.max_hosts_per_op = {} is below the fleet size of {}, so @all \
             will be refused by default",
            config.limits.max_hosts_per_op,
            hosts.len()
        );
    }
    report_missing_peer_addresses(&missing_remote_peer, &missing_local_peer);

    report_env_passthrough(config);

    // Before the probe branch, deliberately. This compares two files and needs
    // no host, so it still answers under `--no-probe` — which is the state an
    // inventory is usually in when it is wrong.
    for (host, note) in addr_port_mistakes(inventory) {
        println!("\nerror: {host}: {note}");
    }
    if inventory.hosts().iter().any(|host| !host.local) {
        for note in unreadable_includes() {
            println!("\nwarning: {note}");
        }
    }
    report_addr_drift(inventory);
    if let Some(finding) = telemetry_deadline_finding(config, inventory) {
        println!("\nwarning: {}", finding.detail);
    }

    if probed.is_empty() {
        println!("\ncapabilities: not probed (--no-probe). Job support is unknown until they are.");
        println!("state roots: unknown until capabilities are probed.");
        return verdict;
    }

    report_capabilities(inventory, probed);
    if let Some(finding) = alias_root_finding(inventory, probed) {
        println!("\n{}: {}", finding.verdict, finding.detail);
    }
    verdict
}

fn report_missing_peer_addresses(missing_remote_peer: &[&str], missing_local_peer: &[&str]) {
    if !missing_remote_peer.is_empty() {
        println!(
            "\nnote: {} host(s) have no peer_addr, so gang rendezvous would fall back to addr: {}",
            missing_remote_peer.len(),
            // Folded as `run` folds hosts: 150 imported nodes were one
            // unbroken line in lexicographic order, `node1, node10, node100`.
            spacedeck::contract::fold_hosts(
                &missing_remote_peer
                    .iter()
                    .map(|h| (*h).to_owned())
                    .collect::<Vec<_>>()
            )
        );
        println!(
            "      addr says how this client connects; peers may need a different route entirely."
        );
    }
    if !missing_local_peer.is_empty() {
        println!(
            "\nnote: {} local host(s) have no peer_addr; gang peers require an explicit peer_addr: {}",
            missing_local_peer.len(),
            spacedeck::contract::fold_hosts(
                &missing_local_peer
                    .iter()
                    .map(|h| (*h).to_owned())
                    .collect::<Vec<_>>()
            )
        );
    }
}

/// Every finding `check` prints, as a verdict each: the report's exit code
/// is the worst of them, the way `doctor` scores its lines.
fn check_findings(
    config: &Config,
    inventory: &Inventory,
    probed: &[HostCapabilities],
    missing_peer: &[&str],
    no_probe: bool,
) -> Vec<Check> {
    let hosts = inventory.hosts();
    let mut checks = Vec::new();
    if hosts.len() > config.limits.max_hosts_per_op {
        checks.push(Check::warn(
            "limits",
            format!(
                "max_hosts_per_op = {} is below the fleet size of {}",
                config.limits.max_hosts_per_op,
                hosts.len()
            ),
        ));
    }
    let missing_local_peer = missing_peer
        .iter()
        .filter(|name| inventory.get(name).is_some_and(|host| host.local))
        .count();
    let missing_remote_peer = missing_peer.len().saturating_sub(missing_local_peer);
    if !missing_peer.is_empty() {
        // A note, not a warning, as the text has always said: `peer_addr` is
        // optional for SSH hosts, while local gang peers need an explicit
        // route. Either way, merely not using gangs must not exit 1.
        let detail = if missing_local_peer > 0 && missing_remote_peer > 0 {
            format!(
                "{missing_remote_peer} SSH host(s) fall back to addr; {missing_local_peer} local host(s) require an explicit peer_addr"
            )
        } else if missing_local_peer > 0 {
            format!(
                "{missing_local_peer} local host(s) have no peer_addr; local gang peers require an explicit peer_addr"
            )
        } else {
            format!(
                "{missing_remote_peer} SSH host(s) have no peer_addr; gang rendezvous falls back to addr"
            )
        };
        checks.push(Check::ok("peer_addr", detail));
    }
    for (host, note) in addr_port_mistakes(inventory) {
        checks.push(Check::fail(&format!("addr {host}"), note));
    }
    if inventory.hosts().iter().any(|host| !host.local) {
        for note in unreadable_includes() {
            checks.push(Check::warn("ssh include", note));
        }
    }
    for (host, note) in addr_drifts(inventory) {
        checks.push(Check::warn(&format!("addr {host}"), note));
    }
    if no_probe {
        checks.push(Check::ok(
            "state roots",
            "not probed (`--no-probe`); alias consistency is unknown",
        ));
    } else {
        checks.extend(alias_root_finding(inventory, probed));
    }
    checks.extend(telemetry_deadline_finding(config, inventory));
    if no_probe {
        checks.push(Check::ok("hosts", "not probed (`--no-probe`)"));
    }
    for entry in probed {
        // The core's own line for the host — `warn` when it could not be
        // reached or lacks something — plus what the inventory gets wrong.
        checks.push(spacedeck::doctor::host_check(entry));
        for drift in inventory
            .get(&entry.host)
            .zip(entry.capabilities.as_ref())
            .map(|(host, caps)| inventory_drift(host, caps))
            .unwrap_or_default()
        {
            checks.push(Check::warn(&format!("inventory {}", entry.host), drift));
        }
    }
    checks
}

/// Compares host-scoped state roots for aliases that measured the same target.
///
/// A probe-free or partially answered check stays unknown after all successful
/// machine-ID facts have been compared; it never manufactures a clean answer
/// from inventory aliases alone. A measured conflict remains a failure even
/// when another alias is unanswered.
fn alias_root_finding(inventory: &Inventory, probed: &[HostCapabilities]) -> Option<Check> {
    if probed.is_empty() {
        return None;
    }
    let expected = inventory
        .hosts()
        .iter()
        .filter(|host| !host.is_no_exec())
        .count();
    let measured: Vec<_> = inventory
        .hosts()
        .iter()
        .filter(|host| !host.is_no_exec())
        .filter_map(|host| {
            probed
                .iter()
                .find(|entry| entry.host == host.name && entry.capabilities.is_some())
                .map(|entry| (host, entry))
        })
        .collect();
    let measured_count = measured.len();

    // Validate every usable machine-id fact before deciding that an answer is
    // merely incomplete. A third alias can be unreachable while two measured
    // aliases already prove that their derived roots conflict.
    let known: Vec<_> = measured
        .iter()
        .filter_map(|(host, entry)| {
            let capabilities = entry.capabilities.as_ref()?;
            capabilities
                .machine_id
                .as_deref()
                .filter(|machine_id| !machine_id.trim().is_empty())
                .map(|_| (*host, capabilities))
        })
        .collect();
    if let Err(error) = spacedeck::alias_root::validate_alias_roots(known) {
        return Some(Check::fail("state roots", error.to_string()));
    }

    if let Some((host, _)) = measured.iter().find(|(_, entry)| {
        entry
            .capabilities
            .as_ref()
            .and_then(|capabilities| capabilities.machine_id.as_deref())
            .is_none_or(|machine_id| machine_id.trim().is_empty())
    }) {
        return Some(Check::ok(
            "state roots",
            format!("unknown: {:?} has no measured machine id", host.name),
        ));
    }
    if measured_count < expected {
        Some(Check::ok(
            "state roots",
            "unknown until every eligible host answers a capability probe",
        ))
    } else {
        Some(Check::ok(
            "state roots",
            "measured aliases derive consistent roots",
        ))
    }
}

/// Whether `defaults.telemetry_timeout` can hold a cold connection, with
/// the hosts `~/.ssh/config` sends through a `ProxyJump` doubling the floor.
///
/// An unreadable SSH configuration names no jump, as for `addr_drifts`: the
/// direct floor still applies.
fn telemetry_deadline_finding(config: &Config, inventory: &Inventory) -> Option<Check> {
    if inventory.hosts().iter().all(|host| host.local) {
        return None;
    }
    let path = crate::config_file::default_ssh_config();
    let ssh = crate::config_file::load_ssh_config(&path).unwrap_or_default();
    spacedeck::doctor::telemetry_deadline_check(
        &config.defaults,
        &jumped_hosts(inventory.hosts(), &ssh),
    )
}

/// The inventory names of hosts whose SSH configuration names a `ProxyJump`.
fn jumped_hosts(hosts: &[spacedeck::Host], ssh: &spacedeck::ssh::SshConfigFile) -> Vec<String> {
    hosts
        .iter()
        .filter(|host| !host.local)
        .filter(|host| ssh.resolve(&host.addr, "").proxy_jump.is_some())
        .map(|host| host.name.clone())
        .collect()
}

/// Where an inventory `addr` and `~/.ssh/config` disagree, per host.
fn addr_drifts(inventory: &Inventory) -> Vec<(String, String)> {
    let path = crate::config_file::default_ssh_config();
    let Some(ssh) = crate::config_file::load_ssh_config(&path) else {
        return Vec::new();
    };
    inventory
        .hosts()
        .iter()
        .filter(|host| !host.local)
        .filter(|host| addr_port(&host.addr).is_none())
        .filter_map(|host| addr_drift(host, &ssh).map(|note| (host.name.clone(), note)))
        .collect()
}

/// One sentence per `Include` in `~/.ssh/config` that could not be followed.
///
/// The check reads the file leniently so every other alias is still known,
/// but the transport loads it strictly and refuses every host while any
/// include is unreadable. Without this line `config check --no-probe` was
/// clean over a configuration on which every `ping` then failed.
fn unreadable_includes() -> Vec<String> {
    spacedeck::doctor::ssh_include_checks(&crate::config_file::default_ssh_config())
        .into_iter()
        .map(|check| check.detail)
        .collect()
}

/// Hosts whose `addr` carries a `:port`, which the inventory cannot express.
///
/// `addr` is handed to SSH as a name, and there is no `port` key: the port is
/// `~/.ssh/config`'s to say. So `addr = "192.0.2.1:2222"` passed every check and
/// then failed at connect time as an address lookup for the whole string on
/// port 22. Scored `fail`: the host cannot be reached as written, whatever the
/// network does.
fn addr_port_mistakes(inventory: &Inventory) -> Vec<(String, String)> {
    inventory
        .hosts()
        .iter()
        .filter(|host| !host.local)
        .filter_map(|host| {
            let (name, port) = addr_port(&host.addr)?;
            Some((
                host.name.clone(),
                format!(
                    "addr = {:?} carries a port, and addr is only a host name or alias; \
                     spacedeck would dial it on port 22. Put the port in ~/.ssh/config \
                     (`Host {}` / `HostName {name}` / `Port {port}`) and set addr = {:?}",
                    host.addr, host.name, host.name
                ),
            ))
        })
        .collect()
}

/// The host and port of an `addr` written as `host:port` or `[v6]:port`.
///
/// A bare IPv6 literal has colons and no port, and is not one.
fn addr_port(addr: &str) -> Option<(&str, &str)> {
    let unzoned = addr.split_once('%').map_or(addr, |(ip, _)| ip);
    if unzoned.parse::<std::net::IpAddr>().is_ok() {
        return None;
    }
    let (host, port) = if let Some(inner) = addr.strip_prefix('[') {
        let (host, rest) = inner.split_once(']')?;
        (host, rest.strip_prefix(':')?)
    } else {
        if addr.matches(':').count() != 1 {
            return None;
        }
        addr.split_once(':')?
    };
    (!host.is_empty() && !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()))
        .then_some((host, port))
}

/// Says where an inventory `addr` and `~/.ssh/config` disagree.
///
/// Before the capabilities section, and without needing one: this compares two
/// files, so it works on a fleet that cannot be reached at all — which is the
/// state an inventory is usually in when it is wrong.
fn report_addr_drift(inventory: &Inventory) {
    let drift = addr_drifts(inventory);
    if drift.is_empty() {
        return;
    }
    println!(
        "\nagainst {}:",
        crate::config_file::default_ssh_config().display()
    );
    for (host, note) in drift {
        println!("  ! {host}: {note}");
    }
}

/// The per-host capability listing, and where the inventory disagrees with it.
fn report_capabilities(inventory: &Inventory, probed: &[HostCapabilities]) {
    println!("\ncapabilities (first contact):");
    for entry in probed {
        match (&entry.capabilities, &entry.jobs) {
            (Some(caps), Some(jobs)) => {
                let label = match jobs {
                    JobSupport::Supported => "jobs: supported",
                    JobSupport::Degraded => "jobs: degraded",
                    JobSupport::Unsupported => "jobs: unsupported",
                };
                println!(
                    "  {:<16} {:<22} {label}{}",
                    entry.host,
                    caps.uname,
                    caps.gpu_tool
                        .as_deref()
                        .filter(|g| *g != "none")
                        .map(|g| format!("  gpu: {g}"))
                        .unwrap_or_default()
                );
            }
            _ => println!(
                "  {:<16} unreachable: {}",
                entry.host,
                entry.error.as_deref().unwrap_or("unknown reason")
            ),
        }
        for warning in &entry.warnings {
            println!("      - {warning}");
        }
        for drift in inventory
            .get(&entry.host)
            .zip(entry.capabilities.as_ref())
            .map(|(host, caps)| inventory_drift(host, caps))
            .unwrap_or_default()
        {
            println!("      ! {drift}");
        }
    }
}

/// Where an inventory `addr` disagrees with `~/.ssh/config`.
///
/// 04 makes `~/.ssh/config` authoritative for *how* to connect — an alias
/// carries the `User`, `Port`, `IdentityFile` and `ProxyJump` a host needs —
/// and an inventory `addr` is the name handed to it. Two ways that goes wrong,
/// both of which have happened here by hand:
///
///   * **The addr is the alias's `HostName` rather than the alias.** It
///     connects, so nothing looks broken, and every setting the alias carried
///     is silently dropped. `fieldnode-1` was written where `fieldnode` was
///     meant, and the alias's `User` and `Port` went with it.
///   * **The addr is a bare name that matches nothing.** No alias, no dots, so
///     it goes to the resolver as typed and fails at connect time with a
///     message about DNS rather than about a typo.
///
/// No network. This compares two files, which is why it runs under `--no-probe`
/// too — the case it exists for is a fleet you cannot reach yet.
fn addr_drift(host: &spacedeck::Host, ssh: &spacedeck::ssh::SshConfigFile) -> Option<String> {
    let addr = host.addr.as_str();
    let is_alias = ssh
        .entries
        .iter()
        .any(|entry| entry.patterns.iter().any(|p| p == addr));
    if is_alias {
        return None;
    }

    // The alias whose `HostName` this addr is. Wildcard patterns are skipped:
    // `Host *-cluster` is a set of settings rather than a name to connect to.
    let shadowed = ssh.entries.iter().find(|entry| {
        entry.hostname.as_deref() == Some(addr)
            && entry.patterns.iter().any(|p| !p.contains('*') && p != addr)
    });
    if let Some(entry) = shadowed {
        let alias = entry
            .patterns
            .iter()
            .find(|p| !p.contains('*'))
            .cloned()
            .unwrap_or_default();
        return Some(format!(
            "addr = {addr:?} is what ~/.ssh/config resolves {alias:?} to; using {alias:?} \
             instead keeps that block's User, Port and ProxyJump"
        ));
    }

    // A dotted name or an address is something a resolver can be asked about.
    // A bare word is not, unless ssh_config knows it.
    // An IPv6 link-local address carries its interface as a zone,
    // `fe80::1%eth0`, which `IpAddr` does not parse and ssh accepts.
    let unzoned = addr.split_once('%').map_or(addr, |(ip, _)| ip);
    let resolvable = addr.contains('.') || unzoned.parse::<std::net::IpAddr>().is_ok();
    if resolvable {
        return None;
    }
    Some(format!(
        "addr = {addr:?} is neither an ~/.ssh/config alias nor a resolvable name, so it \
         reaches DNS exactly as typed"
    ))
}

/// Where the inventory disagrees with the machine it describes.
///
/// The architecture says capacity "remains client-side belief" — the slot mutex enforces
/// exclusivity per index, so a client claiming `slots/3` on a one-GPU host is
/// permitted — and then names `config check` as "what keeps inventories
/// honest". It was not: the check printed the inventory's own numbers back,
/// which is a listing rather than a check. These are the comparisons it can
/// actually make.
///
/// Reported rather than refused. An inventory is edited by a person who may
/// know something the probe does not — a card that is about to be fitted, a
/// host being reinstalled — and this is a check they asked to run.
fn inventory_drift(
    host: &spacedeck::Host,
    caps: &spacedeck::capability::Capabilities,
) -> Vec<String> {
    let mut out = Vec::new();
    let readable = caps
        .gpu_tool
        .as_deref()
        .is_some_and(spacedeck::telemetry::gpu_tool_is_readable);

    match caps.gpu_count {
        Some(found) => {
            if host.gpus != found {
                out.push(format!(
                    "inventory says gpus = {}, the host reports {found}",
                    host.gpus
                ));
            }
            // The hazard the architecture names by example. More slots than cards is not
            // wrong by itself — several jobs can share a card, and a GPU-less
            // host uses slots as plain concurrency — but on a host that has
            // GPUs it is worth saying out loud.
            if found > 0 && host.slots > found {
                out.push(format!(
                    "inventory says slots = {}, which is more than the {found} GPU(s) here; jobs will share cards",
                    host.slots
                ));
            }
        }
        None if host.gpus > 0 && !readable => {
            // Absent because the vendor tool is one spacedeck cannot query, or
            // because there is no tool at all. Saying "you claim GPUs and I
            // found none" would be wrong in the first case.
            out.push(format!(
                "inventory says gpus = {}, and this host's GPUs cannot be counted from here",
                host.gpus
            ));
        }
        None => {}
    }
    out
}

/// Lists inventory hosts.
pub fn hosts(json: bool, hosts: &[Host]) {
    if json {
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "config hosts",
            "hosts": hosts,
        });
        println!("{body}");
        return;
    }
    for h in hosts {
        let tags = if h.tags.is_empty() {
            String::new()
        } else {
            format!("  [{}]", h.tags.join(","))
        };
        println!(
            "{:<16} {:<28} slots={} gpus={}{}",
            h.name, h.addr, h.slots, h.gpus, tags
        );
    }
}

/// What a telemetry sweep found, before any filter narrowed it.
///
/// `status --free` and `gpus` both show a subset of what they asked, and the
/// exit code has to describe the asking rather than the subset: "no host passed
/// the filter" and "no host answered" are different answers and the CLI spec's exit table
/// gives them different codes.
#[derive(Clone, Copy)]
pub struct Sweep {
    /// Hosts the sweep touched.
    pub total: usize,
    /// How many of them could not be reached.
    pub unreachable: usize,
}

impl Sweep {
    /// Counts a sweep before it is filtered.
    pub fn of(samples: &[HostSample]) -> Self {
        Self {
            total: samples.len(),
            unreachable: samples.iter().filter(|s| !s.reachable).count(),
        }
    }

    /// The sweep's exit code, per the CLI spec's table.
    pub fn exit_code(self) -> spacedeck::contract::ExitCode {
        use spacedeck::contract::ExitCode;
        if self.unreachable == 0 {
            ExitCode::Success
        } else if self.unreachable == self.total {
            ExitCode::TotalFailure
        } else {
            ExitCode::PartialFailure
        }
    }
}

/// Prints one JSON envelope.
pub fn envelope(body: &serde_json::Value) {
    println!("{body}");
}

/// Renders the plan tokens still waiting to be confirmed.
///
/// The token is printed in full because revoking one means typing it back, and
/// the summary is printed because a token is not the thing a person recognises
/// — "run rm -rf on 8 hosts" is.
pub fn plans(json: bool, plans: &[spacedeck::plan::Plan], store: &std::path::Path) {
    let now = spacedeck::plan::now_secs();
    if json {
        envelope(&serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "plans list",
            "store": store.display().to_string(),
            "plans": plans.iter().map(|plan| serde_json::json!({
                "token": plan.token,
                "action": plan.action,
                "summary": plan.summary,
                "hosts": plan.hosts,
                "minted_at": plan.minted_at,
                "expires_at": plan.expires_at,
                "expires_in_secs": plan.expires_at.saturating_sub(now),
            })).collect::<Vec<_>>(),
            "summary": { "total": plans.len() },
        }));
        return;
    }

    if plans.is_empty() {
        println!("no plan is waiting to be confirmed ({})", store.display());
        return;
    }
    for plan in plans {
        println!(
            "{}  {}  expires in {}s",
            plan.token,
            plan.action,
            plan.expires_at.saturating_sub(now)
        );
        println!("  {}", plan.summary);
    }
    println!(
        "{} plan(s) in {}; revoke one with `spacedeck plans revoke <token>`",
        plans.len(),
        store.display()
    );
}

/// Renders the fleet snapshot, or its GPU-focused twin.
pub fn status(json: bool, samples: &[HostSample], view: View, swept: Sweep) {
    let gpus_only = view.gpus_only;
    if json {
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": swept.unreachable == 0,
            "command": if gpus_only { "gpus" } else { "status" },
            "hosts": samples,
            "summary": {
                // The sweep, not the rows: a filter that kept nothing must not
                // report a fleet of zero hosts, all of them fine.
                "total": swept.total,
                "reachable": swept.total - swept.unreachable,
                "unreachable": swept.unreachable,
                "shown": samples.len(),
            }
        });
        println!("{body}");
        return;
    }

    if samples.is_empty() {
        empty_sweep(swept);
        return;
    }

    print_header(gpus_only);
    for sample in samples {
        print_row(sample, view);
    }
}

/// Which table is being printed, and how much of it.
///
/// One value rather than two booleans threaded through four call sites: the
/// second one arrived with `gpus --procs` and a third would arrive the same
/// way.
#[derive(Debug, Clone, Copy)]
pub struct View {
    /// The GPU table rather than the host table.
    pub gpus_only: bool,
    /// Name the compute processes under each card.
    pub procs: bool,
}

/// What a sweep that kept no rows has to say for itself.
///
/// Separated so the streaming path can say it too: those rows are printed as
/// they arrive, so by the end there is nothing left to render except this, and
/// it cannot be known until the sweep is over.
pub fn empty_sweep(swept: Sweep) {
    if swept.unreachable > 0 {
        println!(
            "no hosts matched ({} of {} unreachable)",
            swept.unreachable, swept.total
        );
    } else {
        println!("no hosts matched");
    }
}

/// The column header for whichever view is being rendered.
///
/// Public so a caller that streams rows as hosts answer can print it before
/// the first one arrives — which is the point of streaming: the table's shape
/// is known immediately and only its contents are waiting on the network.
pub fn print_header(gpus_only: bool) {
    if gpus_only {
        println!(
            "HOST           #   GPU                            MEMORY   UTIL  TEMP  SLOTS(E/C)  RECOVERY   PROCS"
        );
    } else {
        println!(
            "HOST           REACH            LOAD    MEM  DISKFREE  SLOTS(E/C)  RECOVERY   GPU"
        );
    }
}

/// The processes holding one card, under its row.
///
/// Indented rather than columnar: these are a detail of the row above, and a
/// process list that lined up with the GPU table would read as more cards.
/// A card with nothing on it prints nothing at all, which is what makes
/// `--procs` safe to leave on.
fn print_gpu_processes(s: &HostSample, index: u32) {
    for process in s.processes.iter().filter(|p| p.gpu == Some(index)) {
        println!(
            "                 pid {:<8} {:<10} {:>8}  {}",
            process.pid,
            process.user.as_deref().unwrap_or("?"),
            process
                .memory_mb
                .map_or_else(|| "?".to_owned(), |mb| format!("{mb} MiB")),
            truncate(&process.command, 40),
        );
    }
}

/// Formats one card's memory cell without turning an unavailable measurement
/// into a partial-looking numeric pair.
fn gpu_memory_cell(gpu: &GpuSample) -> String {
    match gpu.memory_status() {
        GpuMemoryStatus::Supported => match (gpu.memory_used_mb, gpu.memory_total_mb) {
            (Some(used), Some(total)) => format!("{used:>4}/{total:<5}"),
            // Keep this boundary defensive if a malformed value is ever
            // assembled outside the parser or decoded from a future wire.
            _ => "unknown".to_owned(),
        },
        GpuMemoryStatus::Unsupported => "n/a".to_owned(),
        GpuMemoryStatus::Unknown => "unknown".to_owned(),
    }
}

/// The aggregate recovery state as a stable human label.
///
/// The policy is core-owned; the CLI only projects the already-classified
/// state. Serialising the enum here keeps its wire spelling (`healthy`,
/// `unhealthy`, `unsupported`, `unknown`) aligned with JSON while the fallback
/// keeps old or future enum implementations readable.
fn recovery_state_label(sample: &HostSample) -> String {
    let Some(policy) = sample.capacity_policy.as_ref() else {
        return "unobserved".to_owned();
    };
    serde_json::to_value(policy.recovery.state)
        .ok()
        .and_then(|value| value.as_str().map(ToOwned::to_owned))
        .unwrap_or_else(|| format!("{:?}", &policy.recovery.state).to_ascii_lowercase())
}

/// The slot count to show in a capacity face.
///
/// `HostSample::slots` remains the configured value for compatibility. Once a
/// policy is present, show effective/configured together so a suppressed
/// GPU-derived capacity cannot be mistaken for an inventory edit.
fn capacity_slot_label(sample: &HostSample) -> String {
    sample.capacity_policy.as_ref().map_or_else(
        || sample.slots.to_string(),
        |policy| format!("{}/{}", policy.effective, policy.configured),
    )
}

/// Policy diagnostics that a human table must keep reachable.
///
/// An explicit override can leave the numeric effective capacity unchanged and
/// still needs its warning. Unknown recovery carries a separate error when the
/// bounded probe could not classify its output; keep that evidence beside the
/// state instead of collapsing it into `unhealthy`.
fn capacity_diagnostic(sample: &HostSample) -> Option<String> {
    let policy = sample.capacity_policy.as_ref()?;
    let mut notes = Vec::new();
    if let Some(warning) = policy.warning.as_deref() {
        notes.push(format!("warning: {warning}"));
    }
    if let Some(error) = policy.recovery.error.as_deref() {
        notes.push(format!(
            "recovery {}: {error}",
            recovery_state_label(sample)
        ));
    }
    let reasons: Vec<&str> = policy
        .recovery
        .cards
        .iter()
        .flat_map(|card| card.reasons.iter().map(String::as_str))
        .collect();
    if !reasons.is_empty() {
        notes.push(format!(
            "recovery {} detail: {}",
            recovery_state_label(sample),
            reasons.join(", ")
        ));
    }
    (!notes.is_empty()).then(|| notes.join("; "))
}

/// Prints one policy diagnostic under a host row.
fn print_capacity_diagnostic(sample: &HostSample) {
    if let Some(note) = capacity_diagnostic(sample) {
        println!("                 {note}");
    }
}

/// Renders one GPU row in the human `gpus` table.
fn gpu_row(s: &HostSample, gpu: &GpuSample) -> String {
    format!(
        "{:<14} {:<3} {:<26} {:>10} {:>5}% {:>4}C  {:>5}  {:<10}  {}",
        s.host,
        gpu.index,
        truncate(&gpu.name, 26),
        gpu_memory_cell(gpu),
        if gpu.utilization_unknown {
            "?".to_owned()
        } else {
            gpu.utilization_pct.to_string()
        },
        if gpu.temperature_unknown {
            "?".to_owned()
        } else {
            gpu.temperature_c.to_string()
        },
        capacity_slot_label(s),
        recovery_state_label(s),
        gpu_process_count(s)
    )
}

/// The compute-process count, or `?` when the host could not say.
fn gpu_process_count(s: &HostSample) -> String {
    if s.gpu_processes_error.is_some() {
        "?".to_owned()
    } else {
        s.gpu_processes.to_string()
    }
}

/// One host's row, in either view.
///
/// Every column is a fixed width, which is what makes streaming safe: no row
/// depends on a later one to know how wide to be, so printing them as they
/// land produces exactly the table that printing them at the end would.
pub fn print_row(s: &HostSample, view: View) {
    let gpus_only = view.gpus_only;
    if !s.reachable {
        // Kept in the GPU view deliberately: nothing was established about
        // this host, so it is not one of the GPU-less hosts the view omits.
        println!(
            "{:<14} {:<12} {}",
            s.host,
            "unreachable",
            s.error.as_deref().unwrap_or("")
        );
        return;
    }

    if gpus_only {
        for gpu in &s.gpus {
            println!("{}", gpu_row(s, gpu));
            if view.procs {
                print_gpu_processes(s, gpu.index);
            }
        }
        print_capacity_diagnostic(s);
        return;
    }

    let load = s
        .load
        .map_or_else(|| "-".to_owned(), |l| format!("{:.2}", l[0]));
    let mem = s
        .memory_used_pct()
        .map_or_else(|| "-".to_owned(), |p| format!("{p}%"));
    let disk = s
        .disk_available_kb
        .map_or_else(|| "-".to_owned(), human_kib);
    let gpu = if s.gpus.is_empty() && s.gpu_processes_error.is_some() {
        "? proc".to_owned()
    } else if s.gpus.is_empty() {
        "-".to_owned()
    } else {
        format!(
            "{}x {} ({} proc)",
            s.gpus.len(),
            truncate(&s.gpus[0].name, 20),
            gpu_process_count(s)
        )
    };
    let age = if s.age_ms > 0 {
        format!(" (cached {}ms)", s.age_ms)
    } else {
        String::new()
    };
    println!(
        "{:<14} {:<12} {:>8} {:>6} {:>9} {:>6}  {:<10}  {gpu}{age}",
        s.host,
        "ok",
        load,
        mem,
        disk,
        capacity_slot_label(s),
        recovery_state_label(s)
    );
    print_capacity_diagnostic(s);
}

fn truncate(text: &str, width: usize) -> String {
    if text.chars().count() <= width {
        return text.to_owned();
    }
    text.chars()
        .take(width.saturating_sub(1))
        .collect::<String>()
        + "…"
}

/// Renders kibibytes the way an operator reads them.
fn human_kib(kb: u64) -> String {
    const UNITS: [(&str, u64); 4] = [
        ("T", 1024 * 1024 * 1024),
        ("G", 1024 * 1024),
        ("M", 1024),
        ("K", 1),
    ];
    for (suffix, factor) in UNITS {
        if kb >= factor {
            #[allow(clippy::cast_precision_loss)]
            let value = kb as f64 / factor as f64;
            return format!("{value:.0}{suffix}");
        }
    }
    format!("{kb}K")
}

/// Prints every host-set expression the inventory accepts, one per line.
///
/// Plain lines rather than a table, and no `--json` variant: the caller is a
/// shell completion, and the format that suits it is the format `for h in $(…)`
/// also wants. Sorted within each kind and deduplicated, because a tag on
/// twenty hosts is one thing to type.
pub fn host_sets(json: bool, inventory: &Inventory) {
    let mut names: Vec<&str> = inventory.hosts().iter().map(|h| h.name.as_str()).collect();
    names.sort_unstable();
    let mut groups: Vec<&str> = inventory.group_names().collect();
    groups.sort_unstable();
    // `@all` is accepted everywhere a set is, and is the set a first contact
    // uses, but it is implicit rather than written under `[groups]`, so the
    // listing and the completions built on it never offered it.
    if !groups.contains(&"all") {
        groups.insert(0, "all");
    }
    let mut tags: Vec<&str> = inventory
        .hosts()
        .iter()
        .flat_map(|h| h.tags.iter().map(String::as_str))
        .collect();
    tags.sort_unstable();
    tags.dedup();

    if json {
        // Bare names, without the sigils the text form carries: a client that
        // wants an expression adds `@` or `%` itself, and one that wants to
        // look a name up does not have to strip them first.
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "config sets",
            "hosts": names,
            "groups": groups,
            "tags": tags,
        });
        println!("{body}");
        return;
    }
    for name in names {
        println!("{name}");
    }
    for group in groups {
        println!("@{group}");
    }
    for tag in tags {
        println!("%{tag}");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{JobStatusForOutput, LogEvent, inventory_drift, one_host_lines};
    use spacedeck::capability::{Capabilities, HostCapabilities};
    use spacedeck::contract::{HostResult, HostStatus, Stream, Summary};
    use spacedeck::doctor::Verdict;
    use spacedeck::telemetry::{GpuSample, HostSample};

    fn result(stdout: &str, stderr: &str, error: Option<&str>) -> HostResult {
        HostResult {
            host: "h".to_owned(),
            status: if error.is_some() {
                HostStatus::Unreachable
            } else {
                HostStatus::Ok
            },
            exit: Some(0),
            stdout: stdout.to_owned(),
            stderr: stderr.to_owned(),
            error: error.map(ToOwned::to_owned),
            duration_ms: 0,
            retryable: None,
        }
    }

    // `ping` runs `true`, so every host it reaches has empty output. Dropping
    // those rows made a successful ping name nothing at all.
    #[test]
    fn a_host_that_failed_silently_is_named_with_its_code() {
        let mut failed = result("same\n", "", None);
        failed.host = "worker01".to_owned();
        failed.status = HostStatus::Failed;
        failed.exit = Some(1);
        let mut fine = result("same\n", "", None);
        fine.host = "fieldnode".to_owned();
        // Identical output, so the two rows on screen are indistinguishable.
        assert_eq!(
            super::silent_failures(&[fine, failed]),
            vec!["worker01: exited 1".to_owned()]
        );
    }

    #[test]
    fn a_host_that_explained_itself_is_not_named_twice() {
        let mut noisy = result("", "command not found\n", None);
        noisy.status = HostStatus::Failed;
        noisy.exit = Some(127);
        assert!(super::silent_failures(&[noisy]).is_empty());
    }

    fn capability_probe(host: &str, machine_id: Option<&str>) -> HostCapabilities {
        let mut capabilities = Capabilities::parse("uname=Linux x86_64\nhome=/home/user\n");
        capabilities.machine_id = machine_id.map(ToOwned::to_owned);
        HostCapabilities {
            host: host.to_owned(),
            capabilities: Some(capabilities),
            jobs: None,
            warnings: Vec::new(),
            error: None,
        }
    }

    #[test]
    fn alias_root_conflict_wins_over_an_unanswered_host() {
        let (_, inventory) = spacedeck::Inventory::from_toml(
            "[hosts.a]\naddr = \"a\"\nstate_root = \"/scratch/a\"\n\
             [hosts.b]\naddr = \"b\"\nstate_root = \"/scratch/b\"\n\
             [hosts.c]\naddr = \"c\"\n",
        )
        .unwrap();
        let probes = vec![
            capability_probe("a", Some("machine-a")),
            capability_probe("b", Some("machine-a")),
        ];

        let finding = super::alias_root_finding(&inventory, &probes).unwrap();
        assert_eq!(finding.verdict, Verdict::Fail);
        assert!(finding.detail.contains("differing derived state roots"));
    }

    #[test]
    fn missing_machine_id_stays_unknown_after_known_roots_are_checked() {
        let (_, inventory) = spacedeck::Inventory::from_toml("[hosts.a]\naddr = \"a\"\n").unwrap();
        let finding =
            super::alias_root_finding(&inventory, &[capability_probe("a", None)]).unwrap();

        assert_eq!(finding.verdict, Verdict::Ok);
        assert!(finding.detail.contains("no measured machine id"));
    }

    #[test]
    fn a_fleet_that_worked_says_nothing_extra() {
        assert!(super::silent_failures(&[result("out\n", "", None)]).is_empty());
    }

    #[test]
    fn a_host_that_ran_and_said_nothing_still_appears() {
        let (out, err) = one_host_lines("h", &result("", "", None));
        assert_eq!(out, vec!["h:".to_owned()]);
        assert!(err.is_empty(), "{err:?}");
    }

    #[test]
    fn log_line_is_ndjson_shaped_and_keeps_offset_fields() {
        let event = LogEvent::line(
            "sd-01TEST",
            "edge",
            Stream::Stdout,
            "héllo".to_owned(),
            7,
            3,
        );
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["schema"], spacedeck::contract::SCHEMA);
        assert_eq!(value["type"], "line");
        assert_eq!(value["job_id"], "sd-01TEST");
        assert_eq!(value["host"], "edge");
        assert_eq!(value["stream"], "stdout");
        assert_eq!(value["text"], "héllo");
        assert_eq!(value["next_offset"], 7);
        assert_eq!(value["generation"], 3);
        let wire = serde_json::to_string(&event).unwrap();
        assert!(!wire.contains('\n'));
        let _: LogEvent = serde_json::from_str(&wire).unwrap();
    }

    #[test]
    fn log_mode_is_part_of_the_declared_ndjson_shape() {
        let event = LogEvent::mode(
            "sd-01TEST",
            "edge",
            "polling_fallback",
            Some("stream disconnected"),
        );
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["type"], "log_mode");
        assert_eq!(value["mode"], "polling_fallback");
        assert_eq!(value["reason"], "stream disconnected");
        let _: LogEvent = serde_json::from_value(value).unwrap();

        let value =
            serde_json::to_value(LogEvent::mode("sd-01TEST", "edge", "streaming", None)).unwrap();
        assert!(value.get("reason").is_none());
    }

    #[test]
    fn log_summary_makes_empty_eof_and_termination_observable() {
        let status = JobStatusForOutput {
            value: "exited:0".to_owned(),
            terminal: true,
            summary: Summary {
                total: 1,
                ok: 1,
                ..Summary::default()
            },
        };
        let event = LogEvent::summary(
            "sd-01TEST",
            "edge",
            Stream::Stdout,
            true,
            true,
            &status,
            0,
            3,
            Some("exited:0".to_owned()),
            None,
        );
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["type"], "summary");
        assert_eq!(value["host"], "edge");
        assert_eq!(value["eof"], true);
        assert_eq!(value["terminal"], true);
        assert_eq!(value["status"], "exited:0");
        assert_eq!(value["termination"], "exited:0");
        assert_eq!(value["next_offset"], 0);
        assert_eq!(value["summary"]["total"], 1);
        assert_eq!(value["summary"]["ok"], 1);
        assert!(value.get("error").is_none());
    }

    #[test]
    fn log_summary_cancellation_is_not_a_terminal_job_status() {
        let status = JobStatusForOutput {
            value: "running".to_owned(),
            terminal: false,
            summary: Summary {
                total: 1,
                ..Summary::default()
            },
        };
        let event = LogEvent::summary(
            "sd-01TEST",
            "edge",
            Stream::Stderr,
            false,
            false,
            &status,
            12,
            3,
            Some("cancelled".to_owned()),
            None,
        );
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["ok"], false);
        assert_eq!(value["eof"], false);
        assert_eq!(value["terminal"], false);
        assert_eq!(value["status"], "running");
        assert_eq!(value["termination"], "cancelled");
        assert_eq!(value["stream"], "stderr");
        assert_eq!(value["summary"]["cancelled"], 1);
    }

    #[test]
    fn log_summary_carries_the_class_of_its_read_error_when_it_has_one() {
        let status = JobStatusForOutput {
            value: "running".to_owned(),
            terminal: false,
            summary: Summary {
                total: 1,
                unreachable: 1,
                ..Summary::default()
            },
        };
        let clean = LogEvent::summary(
            "sd-01TEST",
            "edge",
            Stream::Stdout,
            true,
            true,
            &status,
            0,
            1,
            None,
            None,
        );
        let value = serde_json::to_value(&clean).unwrap();
        assert!(value.get("code").is_none(), "{value}");
        assert!(value.get("retryable").is_none(), "{value}");

        let error = crate::error::CliError::from(spacedeck::transport::TransportError::TimedOut {
            host: "edge".into(),
            timeout_ms: 1000,
        });
        let failed = LogEvent::summary(
            "sd-01TEST",
            "edge",
            Stream::Stdout,
            false,
            false,
            &status,
            0,
            1,
            Some("read failed".to_owned()),
            Some(error.message.clone()),
        )
        .with_class(&error);
        let value = serde_json::to_value(&failed).unwrap();
        assert_eq!(value["ok"], false);
        assert_eq!(value["host"], "edge");
        assert_eq!(value["code"], "unreachable");
        assert_eq!(value["retryable"], false);
    }

    #[test]
    fn output_is_prefixed_and_errors_go_to_the_error_half() {
        let (out, err) = one_host_lines("h", &result("a\nb\n", "warn\n", None));
        assert_eq!(out, vec!["h: a".to_owned(), "h: b".to_owned()]);
        assert_eq!(err, vec!["h: warn".to_owned()]);
    }

    #[test]
    fn an_unreachable_host_reports_its_reason_and_no_bare_label() {
        let (out, err) = one_host_lines("h", &result("", "", Some("no answer")));
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(err, vec!["h: no answer".to_owned()]);
    }

    fn gpu_fixture(row: &str) -> HostSample {
        HostSample::parse(&host(1, 1), &format!("gpu={row}\ngpu_procs=0\n"))
    }

    #[test]
    fn gpu_memory_human_rows_keep_numeric_format_and_json_status() {
        let numeric = gpu_fixture("0, NVIDIA RTX, 24564, 7242, 38, 52");
        let gpu = &numeric.gpus[0];
        assert_eq!(super::gpu_memory_cell(gpu), "7242/24564");
        assert!(super::gpu_row(&numeric, gpu).contains("7242/24564"));
        let numeric_json = serde_json::to_value(&numeric).unwrap();
        assert_eq!(numeric_json["gpus"][0]["memory"], "supported");

        // The old formatter padded each side of the slash independently.
        let short = gpu_fixture("0, NVIDIA RTX, 2, 1, 0, 30");
        assert_eq!(super::gpu_memory_cell(&short.gpus[0]), "   1/2    ");

        let gb10 = gpu_fixture("0, NVIDIA GB10, [N/A], [N/A], 0, 28");
        let gb10_row = super::gpu_row(&gb10, &gb10.gpus[0]);
        assert!(gb10_row.contains("n/a"), "{gb10_row}");
        assert!(!gb10_row.contains("[N/A]"), "{gb10_row}");
        let gb10_json = serde_json::to_value(&gb10).unwrap();
        assert_eq!(gb10_json["gpus"][0]["memory"], "unsupported");
    }

    #[test]
    fn an_unreported_gpu_figure_prints_a_question_mark_not_zero() {
        let blind = gpu_fixture("0, NVIDIA A100, 81920, 1024, [N/A], [N/A]");
        let row = super::gpu_row(&blind, &blind.gpus[0]);
        assert!(row.contains("    ?%    ?C"), "{row}");
        let json = serde_json::to_value(&blind).unwrap();
        assert_eq!(json["gpus"][0]["temperature_unknown"], true);
        let known = gpu_fixture("0, NVIDIA RTX, 24564, 7242, 38, 52");
        assert!(super::gpu_row(&known, &known.gpus[0]).contains("   38%   52C"));
    }

    #[test]
    fn gpu_memory_garbled_and_mixed_rows_are_unknown_without_partial_numbers() {
        for row in [
            "0, NVIDIA RTX, broken, 512, 0, 30",
            "0, NVIDIA RTX, [N/A], 512, 0, 30",
        ] {
            let sample = gpu_fixture(row);
            let rendered = super::gpu_row(&sample, &sample.gpus[0]);
            assert!(rendered.contains("unknown"), "{rendered}");
            assert!(
                !rendered.contains("512"),
                "partial memory leaked: {rendered}"
            );
            let json = serde_json::to_value(&sample).unwrap();
            assert_eq!(json["gpus"][0]["memory"], "unknown");
            assert_eq!(json["gpus"][0]["memory_used_mb"], 512);
        }
    }

    #[test]
    fn old_gpu_wire_status_is_supported_only_for_two_numeric_cells() {
        let numeric = gpu_fixture("0, NVIDIA RTX, 24564, 7242, 38, 52");
        let mut old_wire = serde_json::to_value(&numeric.gpus[0]).unwrap();
        old_wire
            .as_object_mut()
            .expect("GPU JSON object")
            .remove("memory");
        let old_gpu: GpuSample = serde_json::from_value(old_wire).unwrap();
        assert_eq!(super::gpu_memory_cell(&old_gpu), "7242/24564");

        let partial = gpu_fixture("0, NVIDIA RTX, broken, 512, 0, 30");
        let mut old_partial = serde_json::to_value(&partial.gpus[0]).unwrap();
        old_partial
            .as_object_mut()
            .expect("GPU JSON object")
            .remove("memory");
        let old_partial: GpuSample = serde_json::from_value(old_partial).unwrap();
        assert_eq!(super::gpu_memory_cell(&old_partial), "unknown");
    }

    #[test]
    fn capacity_policy_projection_keeps_effective_slots_and_explicit_warning() {
        let mut sample = gpu_fixture("0, NVIDIA RTX, 24564, 7242, 38, 52");
        sample.capacity_policy = Some(Box::new(spacedeck::recovery::CapacityPolicy {
            configured: 1,
            effective: 1,
            recovery: spacedeck::recovery::GpuRecovery {
                state: spacedeck::recovery::RecoveryState::Unhealthy,
                cards: Vec::new(),
                error: None,
            },
            warning: Some("explicit slots remain configured".to_owned()),
        }));

        assert_eq!(super::capacity_slot_label(&sample), "1/1");
        assert_eq!(super::recovery_state_label(&sample), "unhealthy");
        assert_eq!(
            super::capacity_diagnostic(&sample).as_deref(),
            Some("warning: explicit slots remain configured")
        );
        let json = serde_json::to_value(&sample).unwrap();
        assert_eq!(json["capacity_policy"]["configured"], 1);
        assert_eq!(json["capacity_policy"]["effective"], 1);
        assert_eq!(json["capacity_policy"]["recovery"]["state"], "unhealthy");
    }

    #[test]
    fn unknown_capacity_diagnostic_is_not_hidden_by_normal_capacity() {
        let mut sample = gpu_fixture("0, NVIDIA RTX, 24564, 7242, 38, 52");
        sample.capacity_policy = Some(Box::new(spacedeck::recovery::CapacityPolicy {
            configured: 1,
            effective: 1,
            recovery: spacedeck::recovery::GpuRecovery {
                state: spacedeck::recovery::RecoveryState::Unknown,
                cards: vec![spacedeck::recovery::RecoveryCard {
                    id: "GPU-0".to_owned(),
                    state: spacedeck::recovery::RecoveryState::Unknown,
                    reasons: vec!["remapped_rows.pending was unknown".to_owned()],
                }],
                error: Some("recovery CSV output was malformed".to_owned()),
            },
            warning: None,
        }));

        assert_eq!(super::capacity_slot_label(&sample), "1/1");
        let diagnostic = super::capacity_diagnostic(&sample).unwrap();
        assert!(diagnostic.contains("recovery unknown"), "{diagnostic}");
        assert!(diagnostic.contains("malformed"), "{diagnostic}");
        assert!(
            diagnostic.contains("remapped_rows.pending was unknown"),
            "{diagnostic}"
        );
    }

    fn host(gpus: u32, slots: u32) -> spacedeck::Host {
        spacedeck::Host {
            name: "h".to_owned(),
            addr: "h".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus,
            slots,
            slots_explicit: slots != if gpus > 0 { gpus } else { 1 },
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        }
    }

    fn caps(tool: Option<&str>, count: Option<u32>) -> spacedeck::capability::Capabilities {
        let mut c = spacedeck::capability::Capabilities::parse("uname=Linux x86_64\nnproc=8\n");
        c.gpu_tool = tool.map(ToOwned::to_owned);
        c.gpu_count = count;
        c
    }

    const SSH: &str = "\
Host fieldnode
    HostName fieldnode-1
    User alice
    Port 2222

Host edge
    HostName edge

Host *-cluster
    User bob
    Port 8022
";

    fn with_addr(addr: &str) -> spacedeck::Host {
        let mut h = host(0, 1);
        h.addr = addr.to_owned();
        h
    }

    #[test]
    fn an_alias_is_what_an_addr_should_be() {
        let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
        assert!(super::addr_drift(&with_addr("fieldnode"), &ssh).is_none());
        assert!(super::addr_drift(&with_addr("edge"), &ssh).is_none());
        // A dotted name or an address is something a resolver can answer for,
        // whether or not ssh_config has heard of it.
        assert!(super::addr_drift(&with_addr("nas.example.invalid"), &ssh).is_none());
        assert!(super::addr_drift(&with_addr("192.0.2.1"), &ssh).is_none());
    }

    #[test]
    fn only_hosts_whose_ssh_configuration_names_a_jump_are_jumped() {
        let ssh = spacedeck::ssh::SshConfigFile::parse(
            "Host gpu-*\n    ProxyJump bastion\n\nHost bastion\n    HostName 10.254.0.2\n",
        );
        let mut behind = with_addr("gpu-1");
        behind.name = "gpu1".to_owned();
        let direct = with_addr("edge");
        assert_eq!(super::jumped_hosts(&[behind, direct], &ssh), vec!["gpu1"]);
    }

    #[test]
    fn writing_the_hostname_instead_of_the_alias_loses_the_alias() {
        // The mistake made here by hand: `fieldnode-1` connects, so nothing
        // looks broken, and the alias's User and Port go quietly missing.
        let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
        let note = super::addr_drift(&with_addr("fieldnode-1"), &ssh).unwrap();
        assert!(note.contains("fieldnode"), "{note}");
        assert!(note.contains("User, Port and ProxyJump"), "{note}");
    }

    #[test]
    fn a_bare_name_that_matches_nothing_is_named_as_such() {
        let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
        let note = super::addr_drift(&with_addr("typo"), &ssh).unwrap();
        assert!(note.contains("reaches DNS exactly as typed"), "{note}");
    }

    #[test]
    fn a_wildcard_block_is_settings_rather_than_a_name() {
        // `Host *-cluster` carries a User and a Port for a family of aliases.
        // It is not something to suggest connecting to.
        let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
        let note = super::addr_drift(&with_addr("hpc1-cluster"), &ssh);
        assert!(
            note.is_some_and(|n| n.contains("reaches DNS")),
            "a wildcard must not be offered as an alias to use"
        );
    }

    #[test]
    fn an_inventory_that_matches_the_machine_says_nothing() {
        assert!(inventory_drift(&host(2, 2), &caps(Some("nvidia"), Some(2))).is_empty());
        // A GPU-less host uses slots as plain concurrency, so four slots and no
        // cards is an ordinary configuration rather than a discrepancy.
        assert!(inventory_drift(&host(0, 4), &caps(Some("none"), Some(0))).is_empty());
    }

    #[test]
    fn a_stale_gpu_count_is_named() {
        let drift = inventory_drift(&host(4, 4), &caps(Some("nvidia"), Some(1)));
        assert!(drift.iter().any(|d| d.contains("gpus = 4")), "{drift:?}");
        assert!(drift.iter().any(|d| d.contains("reports 1")), "{drift:?}");
    }

    #[test]
    fn more_slots_than_cards_is_the_hazard_03_names_by_example() {
        // "a client with a stale inventory claiming `slots/3` on a 1-GPU host
        // is permitted" — the mutex enforces exclusivity per index and has no
        // opinion about how many indices there are.
        let drift = inventory_drift(&host(1, 3), &caps(Some("nvidia"), Some(1)));
        assert!(drift.iter().any(|d| d.contains("slots = 3")), "{drift:?}");
        assert!(drift.iter().any(|d| d.contains("share cards")), "{drift:?}");
    }

    #[test]
    fn a_vendor_we_cannot_count_is_not_reported_as_zero_gpus() {
        // The difference between "you claim GPUs and there are none" and "you
        // claim GPUs and I cannot count them" is the whole reason the probe
        // reports the tool separately from the number.
        let drift = inventory_drift(&host(2, 2), &caps(Some("rocm"), None));
        assert_eq!(drift.len(), 1, "{drift:?}");
        assert!(drift[0].contains("cannot be counted"), "{drift:?}");
    }
}
