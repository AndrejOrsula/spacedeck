//! The machine-readable output contracts.
//!
//! Schema stability is a promise, so these types are the contract rather than a
//! rendering of it: `--json` output *is* these serde types, which is what stops
//! a separate "machine format" from drifting away from the core API.
//!
//! There are deliberately two shapes, because one cannot cover both cases:
//!
//! * Commands that finish emit a single [`Envelope`].
//! * Commands that stream — `run --stream`, `tail --follow`, `status --watch` —
//!   emit **NDJSON**: one [`StreamEvent`] per line, each carrying a `type`
//!   discriminator, closed by a final `summary` event holding the same fields
//!   the envelope would have had. A single envelope cannot express a stream
//!   without buffering until completion, which defeats the point of streaming.
//!
//! Both shapes carry the `schema` key, and evolution within v1 is additive only.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// The schema identifier stamped on every machine-readable object.
pub const SCHEMA: &str = "spacedeck/v1";

/// How one host's participation in a fan-out ended.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostStatus {
    /// The command ran and exited zero.
    Ok,
    /// The command ran and exited non-zero.
    Failed,
    /// The host could not be reached, or authentication failed.
    ///
    /// Deliberately its own class rather than a kind of failure: a network blip
    /// and a failing command call for different responses, and telemetry treats
    /// reachability as a fact rather than an error.
    Unreachable,
    /// The operation was cancelled before this host finished.
    Cancelled,
}

/// One host's result within a fan-out.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostResult {
    /// Inventory name of the host.
    pub host: String,
    /// Outcome class.
    pub status: HostStatus,
    /// The remote command's exit code, when it ran at all.
    ///
    /// This is the *payload's* code, and it is data. It never becomes
    /// spacedeck's own exit code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit: Option<i32>,
    /// Captured standard output.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stdout: String,
    /// Captured standard error.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stderr: String,
    /// Wall-clock duration of this host's operation.
    pub duration_ms: u64,
    /// Why the host is unreachable, or why the operation failed before running.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl HostResult {
    /// Builds a successful result.
    #[must_use]
    pub fn ok(host: impl Into<String>, exit: i32, stdout: String, duration_ms: u64) -> Self {
        Self {
            host: host.into(),
            status: if exit == 0 {
                HostStatus::Ok
            } else {
                HostStatus::Failed
            },
            exit: Some(exit),
            stdout,
            stderr: String::new(),
            duration_ms,
            error: None,
        }
    }

    /// Builds an unreachable result.
    #[must_use]
    pub fn unreachable(
        host: impl Into<String>,
        error: impl Into<String>,
        duration_ms: u64,
    ) -> Self {
        Self {
            host: host.into(),
            status: HostStatus::Unreachable,
            exit: None,
            stdout: String::new(),
            stderr: String::new(),
            duration_ms,
            error: Some(error.into()),
        }
    }
}

/// Counts across a fan-out.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Summary {
    /// Hosts addressed.
    pub total: usize,
    /// Hosts that succeeded.
    pub ok: usize,
    /// Hosts whose command failed.
    pub failed: usize,
    /// Hosts that could not be reached.
    pub unreachable: usize,
    /// Hosts cancelled before finishing.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub cancelled: usize,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(n: &usize) -> bool {
    *n == 0
}

impl Summary {
    /// Counts a slice of results.
    #[must_use]
    pub fn of(results: &[HostResult]) -> Self {
        let mut s = Self {
            total: results.len(),
            ..Self::default()
        };
        for r in results {
            match r.status {
                HostStatus::Ok => s.ok += 1,
                HostStatus::Failed => s.failed += 1,
                HostStatus::Unreachable => s.unreachable += 1,
                HostStatus::Cancelled => s.cancelled += 1,
            }
        }
        s
    }

    /// Classifies the fan-out into spacedeck's stable exit-code contract.
    ///
    /// This classifies *spacedeck's* outcome, never the payload's. A job that
    /// legitimately exits 2, or optimizer's exit 42 meaning "pruned", must not be
    /// confusable with spacedeck's own usage error.
    #[must_use]
    pub fn exit_code(&self) -> ExitCode {
        if self.cancelled > 0 {
            return ExitCode::Cancelled;
        }
        if self.total == 0 {
            // An expression that resolves to no hosts executed nothing, which
            // is a usage problem rather than a silent success.
            return ExitCode::Usage;
        }
        if self.ok == self.total {
            ExitCode::Success
        } else if self.ok == 0 {
            ExitCode::TotalFailure
        } else {
            ExitCode::PartialFailure
        }
    }
}

/// A machine-readable classification of a refusal.
///
/// The exit code classifies the fan-out and nothing else, so an agent deciding
/// what to do about a refusal had only the English sentence to go on — and a
/// sentence is not an interface: "host \"sprak1\" is not in the inventory (did
/// you mean \"queue1\"?)" and "the host set matched no hosts" call for
/// different actions and differ only in prose. The MCP face sends one in an
/// error's `data`, and the HTTP face as `code` in the failure envelope; the
/// command line's `--json` failures still carry the sentence alone, because
/// most of them are written for a person and inventing a classification for
/// each would be guessing.
///
/// The wire form is the variant name in `snake_case`, which a test pins.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// A host named by the expression is not in the inventory.
    UnknownHost,
    /// A group named by the expression is not defined.
    UnknownGroup,
    /// The expression parsed but named nothing.
    MatchedNothing,
    /// The expression named more hosts than `limits.max_hosts_per_op`.
    TooManyHosts,
    /// A host in the set is tagged `no-exec` and the verb runs something.
    NoExec,
    /// The host-set expression does not parse.
    InvalidHostSet,
    /// The manifest does not parse, or does not expand.
    InvalidManifest,
    /// The arguments are wrong: missing, contradictory, or unparseable.
    InvalidArguments,
    /// The call needs a plan token it did not carry.
    PlanRequired,
    /// The plan token was unknown, spent, expired, or minted for another call.
    PlanRefused,
    /// What was asked for is not there: a job, a manifest, a profile.
    NotFound,
    /// A host could not be reached, or the command could not be run on it.
    Unreachable,
    /// Something went wrong that is not the caller's fault.
    Internal,
}

impl ErrorCode {
    /// The wire form: the variant name in `snake_case`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnknownHost => "unknown_host",
            Self::UnknownGroup => "unknown_group",
            Self::MatchedNothing => "matched_nothing",
            Self::TooManyHosts => "too_many_hosts",
            Self::NoExec => "no_exec",
            Self::InvalidHostSet => "invalid_host_set",
            Self::InvalidManifest => "invalid_manifest",
            Self::InvalidArguments => "invalid_arguments",
            Self::PlanRequired => "plan_required",
            Self::PlanRefused => "plan_refused",
            Self::NotFound => "not_found",
            Self::Unreachable => "unreachable",
            Self::Internal => "internal",
        }
    }
}

impl std::str::FromStr for ErrorCode {
    type Err = ();

    /// Reads a code back from its wire form.
    ///
    /// The inverse of [`ErrorCode::as_str`], for a face that receives a
    /// refusal as text — the HTTP face wraps the MCP face's tools, so a code
    /// that crossed that boundary as a string has to survive the crossing
    /// rather than flatten to "something went wrong".
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        [
            Self::UnknownHost,
            Self::UnknownGroup,
            Self::MatchedNothing,
            Self::TooManyHosts,
            Self::NoExec,
            Self::InvalidHostSet,
            Self::InvalidManifest,
            Self::InvalidArguments,
            Self::PlanRequired,
            Self::PlanRefused,
            Self::NotFound,
            Self::Unreachable,
            Self::Internal,
        ]
        .into_iter()
        .find(|code| code.as_str() == text)
        .ok_or(())
    }
}

impl std::fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<&crate::hostset::HostSetError> for ErrorCode {
    fn from(error: &crate::hostset::HostSetError) -> Self {
        use crate::hostset::HostSetError as E;

        match error {
            E::UnknownHost { .. } => Self::UnknownHost,
            E::UnknownGroup { .. } => Self::UnknownGroup,
            E::MatchedNothing { .. } => Self::MatchedNothing,
            E::TooManyHosts { .. } => Self::TooManyHosts,
            E::NoExec { .. } => Self::NoExec,
            E::Empty | E::UnclosedBracket { .. } | E::InvalidRange { .. } | E::TooLarge { .. } => {
                Self::InvalidHostSet
            }
        }
    }
}

#[cfg(feature = "system")]
impl From<&crate::plan::GateError> for ErrorCode {
    fn from(_: &crate::plan::GateError) -> Self {
        Self::PlanRefused
    }
}

// The four below name types that only exist with `system`: a cancel, a
// manifest and a job client are all things a browser build has no way to
// perform. The codes themselves are not gated — a face that receives one of
// these over HTTP still reads it by name.
#[cfg(feature = "system")]
impl From<&crate::jobs::CancelError> for ErrorCode {
    fn from(_: &crate::jobs::CancelError) -> Self {
        Self::InvalidArguments
    }
}

#[cfg(feature = "system")]
impl From<&crate::schedule::PrepareError> for ErrorCode {
    fn from(error: &crate::schedule::PrepareError) -> Self {
        use crate::schedule::PrepareError as E;

        match error {
            E::Parse(_) | E::Expand(_) => Self::InvalidManifest,
            // A host-set failure from a manifest is about the inventory, not
            // about the file, and the code should send a reader to the same
            // place the message does.
            E::Hosts(_) => Self::InvalidHostSet,
        }
    }
}

#[cfg(feature = "system")]
impl From<&crate::jobs::JobClientError> for ErrorCode {
    fn from(error: &crate::jobs::JobClientError) -> Self {
        use crate::jobs::JobClientError as E;

        match error {
            E::Transport(_) | E::Session(_) => Self::Unreachable,
            E::NoSuchJob { .. } => Self::NotFound,
            _ => Self::Internal,
        }
    }
}

/// spacedeck's stable process exit codes.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum ExitCode {
    /// Success on all targets.
    Success = 0,
    /// Some hosts or jobs failed.
    PartialFailure = 1,
    /// Usage or configuration error; nothing was executed.
    Usage = 2,
    /// All targets failed or were unreachable.
    TotalFailure = 3,
    /// Cancelled by the user or a signal.
    Cancelled = 4,
}

impl ExitCode {
    /// Every code, in numeric order.
    ///
    /// The table `spacedeck schema` carries, and the one `docs/automation.md`
    /// transcribes; a test keeps the two agreeing.
    pub const ALL: [Self; 5] = [
        Self::Success,
        Self::PartialFailure,
        Self::Usage,
        Self::TotalFailure,
        Self::Cancelled,
    ];

    /// The code's name, as the schema document spells it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::PartialFailure => "partial_failure",
            Self::Usage => "usage",
            Self::TotalFailure => "total_failure",
            Self::Cancelled => "cancelled",
        }
    }

    /// One line saying what the code classifies.
    ///
    /// It classifies spacedeck's outcome and never the payload's: a job that
    /// exits 2 is a field in the results, not this process's code.
    #[must_use]
    pub fn meaning(self) -> &'static str {
        match self {
            Self::Success => "everything succeeded",
            Self::PartialFailure => "partial failure: some hosts or jobs failed",
            Self::Usage => "usage or configuration error; nothing ran",
            Self::TotalFailure => "total failure: every target failed or was unreachable",
            Self::Cancelled => "cancelled by the user or a signal",
        }
    }
}

impl From<ExitCode> for i32 {
    fn from(code: ExitCode) -> Self {
        code as Self
    }
}

/// The result envelope emitted by commands that terminate.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    /// Schema identifier; always [`SCHEMA`] within v1.
    pub schema: String,
    /// Whether every host succeeded.
    pub ok: bool,
    /// The verb that produced this envelope.
    pub command: String,
    /// Per-host results, in host-set order.
    pub results: Vec<HostResult>,
    /// Counts.
    pub summary: Summary,
}

impl Envelope {
    /// Builds an envelope from a command name and its results.
    #[must_use]
    pub fn new(command: impl Into<String>, results: Vec<HostResult>) -> Self {
        let summary = Summary::of(&results);
        Self {
            schema: SCHEMA.to_owned(),
            ok: summary.exit_code() == ExitCode::Success,
            command: command.into(),
            results,
            summary,
        }
    }
}

/// One line of an NDJSON stream.
///
/// The `type` discriminator is the first thing a consumer reads, and the
/// variants are additive within v1.
///
/// Not `Eq`: a telemetry sample carries load averages, and floats have no
/// total equality.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamEvent {
    /// One line of output from one host.
    Line {
        /// Schema identifier.
        schema: String,
        /// Host that produced the line.
        host: String,
        /// Which stream it came from.
        stream: Stream,
        /// The line, without its trailing newline.
        text: String,
    },
    /// A host finished.
    HostDone {
        /// Schema identifier.
        schema: String,
        /// The host.
        host: String,
        /// Its exit code, when it ran.
        #[serde(skip_serializing_if = "Option::is_none")]
        exit: Option<i32>,
        /// Outcome class.
        status: HostStatus,
        /// Wall-clock duration.
        duration_ms: u64,
    },
    /// One host's telemetry at one tick of `status --watch`.
    Sample {
        /// Schema identifier.
        schema: String,
        /// The measurement.
        sample: crate::telemetry::HostSample,
    },
    /// The final object of every stream.
    Summary {
        /// Schema identifier.
        schema: String,
        /// Whether every host succeeded.
        ok: bool,
        /// Counts, identical to the envelope's.
        summary: Summary,
    },
}

impl StreamEvent {
    /// Builds a [`StreamEvent::Line`].
    #[must_use]
    pub fn line(host: impl Into<String>, stream: Stream, text: impl Into<String>) -> Self {
        Self::Line {
            schema: SCHEMA.to_owned(),
            host: host.into(),
            stream,
            text: text.into(),
        }
    }

    /// Builds a [`StreamEvent::HostDone`] from a finished result.
    #[must_use]
    pub fn host_done(result: &HostResult) -> Self {
        Self::HostDone {
            schema: SCHEMA.to_owned(),
            host: result.host.clone(),
            exit: result.exit,
            status: result.status,
            duration_ms: result.duration_ms,
        }
    }

    /// Builds a [`StreamEvent::Sample`].
    #[must_use]
    pub fn sample(sample: crate::telemetry::HostSample) -> Self {
        Self::Sample {
            schema: SCHEMA.to_owned(),
            sample,
        }
    }

    /// Builds the closing [`StreamEvent::Summary`].
    #[must_use]
    pub fn summary(summary: Summary) -> Self {
        Self::Summary {
            schema: SCHEMA.to_owned(),
            ok: summary.exit_code() == ExitCode::Success,
            summary,
        }
    }
}

/// Which of a process's output streams a line came from.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stream {
    /// Standard output.
    Stdout,
    /// Standard error.
    Stderr,
}

/// A group of hosts that produced byte-identical output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fold {
    /// The hosts, in first-seen order.
    pub hosts: Vec<String>,
    /// The shared standard output.
    pub output: String,
    /// The shared standard error.
    ///
    /// Part of the fold key rather than dropped: a failing command says why on
    /// stderr, and two hosts that failed differently are not one answer.
    pub stderr: String,
    /// The shared exit code.
    pub exit: Option<i32>,
}

impl Fold {
    /// The hosts rendered as a rangeset, clush-style.
    #[must_use]
    pub fn label(&self) -> String {
        fold_hosts(&self.hosts)
    }
}

/// Groups results by identical output and exit code.
///
/// Folding is what makes a 10-host `uname -m` one line instead of ten, and it
/// is why the fleet stays readable as it grows.
///
/// Stderr is part of the key. It was not at first, and the result was that a
/// command failing across the fleet printed the host names, a colon, and
/// nothing — the diagnosis was in the JSON shape and nowhere a person could
/// see it. Folding hosts whose stderr differs would be worse than dropping it:
/// it would present several distinct failures as one.
#[must_use]
pub fn fold_results(results: &[HostResult]) -> Vec<Fold> {
    type Key = (String, String, Option<i32>);
    let mut order: Vec<Key> = Vec::new();
    let mut groups: BTreeMap<Key, Vec<String>> = BTreeMap::new();
    for r in results {
        let key = (r.stdout.clone(), r.stderr.clone(), r.exit);
        if !groups.contains_key(&key) {
            order.push(key.clone());
        }
        groups.entry(key).or_default().push(r.host.clone());
    }
    order
        .into_iter()
        .map(|key| Fold {
            hosts: groups.get(&key).cloned().unwrap_or_default(),
            output: key.0,
            stderr: key.1,
            exit: key.2,
        })
        .collect()
}

/// Renders a list of host names as a rangeset — the inverse of expansion.
///
/// `queue1 queue2 queue3 queue6` becomes `queue[1-3,6]`. Names without a
/// numeric suffix are emitted as they are, so the function degrades to a plain
/// comma list rather than mangling anything it does not understand.
#[must_use]
pub fn fold_hosts(hosts: &[String]) -> String {
    // (prefix, digit width) -> numbers, preserving first-seen prefix order.
    let mut order: Vec<String> = Vec::new();
    let mut groups: BTreeMap<String, (usize, Vec<u64>)> = BTreeMap::new();
    let mut literals: Vec<String> = Vec::new();

    for host in hosts {
        let digits = host.len() - host.trim_end_matches(|c: char| c.is_ascii_digit()).len();
        if digits == 0 {
            // A repeated name must not be printed twice. Callers normally hand
            // in a de-duplicated HostSet, but folding is public and should not
            // rely on someone else having been careful.
            if !literals.contains(host) {
                literals.push(host.clone());
                order.push(host.clone());
            }
            continue;
        }
        let (prefix, number) = host.split_at(host.len() - digits);
        let Ok(value) = number.parse::<u64>() else {
            if !literals.contains(host) {
                literals.push(host.clone());
                order.push(host.clone());
            }
            continue;
        };
        // Padded and unpadded names are different families: `node08` must not
        // fold together with `node8`.
        let width = if number.starts_with('0') {
            number.len()
        } else {
            0
        };
        let key = format!("{prefix}\u{0}{width}");
        if !groups.contains_key(&key) {
            order.push(key.clone());
        }
        groups
            .entry(key)
            .or_insert((width, Vec::new()))
            .1
            .push(value);
    }

    let mut parts: Vec<String> = Vec::new();
    for key in order {
        if let Some((width, numbers)) = groups.remove(&key) {
            let prefix = key.split('\u{0}').next().unwrap_or_default().to_owned();
            let mut numbers = numbers;
            numbers.sort_unstable();
            numbers.dedup();
            if numbers.len() == 1 {
                let n = numbers[0];
                parts.push(format!("{prefix}{n:0width$}"));
            } else {
                parts.push(format!("{prefix}[{}]", ranges_of(&numbers, width)));
            }
        } else if literals.contains(&key) {
            parts.push(key);
        }
    }
    parts.join(",")
}

/// Collapses a sorted list of numbers into `a-b,c` notation.
fn ranges_of(numbers: &[u64], width: usize) -> String {
    let mut out: Vec<String> = Vec::new();
    let mut idx = 0;
    while idx < numbers.len() {
        let start = numbers[idx];
        let mut end = start;
        while idx + 1 < numbers.len() && numbers[idx + 1] == end + 1 {
            idx += 1;
            end = numbers[idx];
        }
        if start == end {
            out.push(format!("{start:0width$}"));
        } else {
            out.push(format!("{start:0width$}-{end:0width$}"));
        }
        idx += 1;
    }
    out.join(",")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn results() -> Vec<HostResult> {
        vec![
            HostResult::ok("queue1", 0, "aarch64\n".to_owned(), 100),
            HostResult::ok("queue2", 0, "aarch64\n".to_owned(), 110),
            HostResult::ok("queue3", 0, "aarch64\n".to_owned(), 120),
            HostResult::ok("edge", 0, "x86_64\n".to_owned(), 90),
        ]
    }

    #[test]
    fn identical_output_folds_into_one_row_per_distinct_answer() {
        let folds = fold_results(&results());
        assert_eq!(folds.len(), 2);
        assert_eq!(folds[0].label(), "queue[1-3]");
        assert_eq!(folds[0].output, "aarch64\n");
        assert_eq!(folds[1].label(), "edge");
    }

    #[test]
    fn hosts_that_failed_differently_do_not_fold_into_one_answer() {
        // Both wrote nothing to stdout and exited 127, which is all the fold
        // key used to look at — so these arrived as one row with nothing after
        // the colon, and the reason was visible only through `--json`.
        let mut a = HostResult::ok("edge", 127, String::new(), 10);
        a.status = HostStatus::Failed;
        a.stderr = "sh: nvidia-smi: not found\n".to_owned();
        let mut b = HostResult::ok("relay01", 127, String::new(), 10);
        b.status = HostStatus::Failed;
        b.stderr = "sh: rocm-smi: not found\n".to_owned();

        let folds = fold_results(&[a, b]);
        assert_eq!(folds.len(), 2, "{folds:#?}");
        assert_eq!(folds[0].stderr, "sh: nvidia-smi: not found\n");
        assert_eq!(folds[1].stderr, "sh: rocm-smi: not found\n");
    }

    #[test]
    fn folding_host_names_produces_rangeset_notation() {
        let hosts: Vec<String> = ["queue1", "queue2", "queue3", "queue6"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        assert_eq!(fold_hosts(&hosts), "queue[1-3,6]");
    }

    #[test]
    fn folding_keeps_padded_and_unpadded_names_apart() {
        let hosts: Vec<String> = ["node08", "node09", "node8"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        assert_eq!(fold_hosts(&hosts), "node[08-09],node8");
    }

    #[test]
    fn folding_leaves_a_name_without_digits_alone() {
        let hosts: Vec<String> = ["edge", "relay01"].into_iter().map(str::to_owned).collect();
        assert_eq!(fold_hosts(&hosts), "edge,relay01");
    }

    #[test]
    fn a_repeated_name_folds_to_one_entry() {
        let hosts = vec!["edge".to_owned(), "edge".to_owned(), "relay01".to_owned()];
        assert_eq!(fold_hosts(&hosts), "edge,relay01");
    }

    #[test]
    fn a_single_host_does_not_grow_brackets() {
        assert_eq!(fold_hosts(&["queue1".to_owned()]), "queue1");
    }

    #[test]
    fn folding_round_trips_through_expansion() {
        let hosts: Vec<String> = (1..=10).map(|n| format!("queue{n}")).collect();
        let folded = fold_hosts(&hosts);
        assert_eq!(folded, "queue[1-10]");
        assert_eq!(crate::hostset::expand_rangeset(&folded).unwrap(), hosts);
    }

    #[test]
    fn the_exit_code_classifies_the_fan_out_not_the_payload() {
        let all_ok = Summary::of(&results());
        assert_eq!(all_ok.exit_code(), ExitCode::Success);

        let mixed = Summary::of(&[
            HostResult::ok("a", 0, String::new(), 1),
            HostResult::ok("b", 42, String::new(), 1),
        ]);
        assert_eq!(mixed.exit_code(), ExitCode::PartialFailure);

        let all_bad = Summary::of(&[HostResult::ok("a", 1, String::new(), 1)]);
        assert_eq!(all_bad.exit_code(), ExitCode::TotalFailure);
    }

    #[test]
    fn unreachable_hosts_are_their_own_class() {
        let all_unreachable = Summary::of(&[
            HostResult::unreachable("a", "timed out", 1),
            HostResult::unreachable("b", "timed out", 1),
        ]);
        assert_eq!(all_unreachable.unreachable, 2);
        assert_eq!(all_unreachable.exit_code(), ExitCode::TotalFailure);

        let some_unreachable = Summary::of(&[
            HostResult::ok("a", 0, String::new(), 1),
            HostResult::unreachable("b", "timed out", 1),
        ]);
        assert_eq!(some_unreachable.exit_code(), ExitCode::PartialFailure);
    }

    #[test]
    fn an_expression_matching_no_hosts_is_a_usage_error_rather_than_a_success() {
        assert_eq!(Summary::default().exit_code(), ExitCode::Usage);
    }

    // ---- golden shapes ----------------------------------------------

    #[test]
    fn the_result_envelope_matches_its_documented_shape() {
        let envelope = Envelope::new(
            "run",
            vec![HostResult::ok("queue1", 0, "aarch64\n".to_owned(), 412)],
        );
        let json = serde_json::to_value(&envelope).unwrap();
        let expected = serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "command": "run",
            "results": [{
                "host": "queue1",
                "status": "ok",
                "exit": 0,
                "stdout": "aarch64\n",
                "duration_ms": 412
            }],
            "summary": { "total": 1, "ok": 1, "failed": 0, "unreachable": 0 }
        });
        assert_eq!(json, expected);
    }

    #[test]
    fn the_stream_events_match_their_documented_shapes() {
        let line = StreamEvent::line("queue1", Stream::Stdout, "epoch 3");
        assert_eq!(
            serde_json::to_value(&line).unwrap(),
            serde_json::json!({
                "schema": "spacedeck/v1",
                "type": "line",
                "host": "queue1",
                "stream": "stdout",
                "text": "epoch 3"
            })
        );

        let done = StreamEvent::host_done(&HostResult::ok("queue1", 0, String::new(), 412));
        assert_eq!(
            serde_json::to_value(&done).unwrap(),
            serde_json::json!({
                "schema": "spacedeck/v1",
                "type": "host_done",
                "host": "queue1",
                "exit": 0,
                "status": "ok",
                "duration_ms": 412
            })
        );

        let summary = StreamEvent::summary(Summary {
            total: 8,
            ok: 8,
            ..Summary::default()
        });
        assert_eq!(
            serde_json::to_value(&summary).unwrap(),
            serde_json::json!({
                "schema": "spacedeck/v1",
                "type": "summary",
                "ok": true,
                "summary": { "total": 8, "ok": 8, "failed": 0, "unreachable": 0 }
            })
        );
    }

    #[test]
    fn every_object_in_both_shapes_carries_the_schema_key() {
        let envelope = serde_json::to_value(Envelope::new("run", results())).unwrap();
        assert_eq!(envelope["schema"], SCHEMA);
        for event in [
            StreamEvent::line("a", Stream::Stderr, "x"),
            StreamEvent::host_done(&HostResult::ok("a", 0, String::new(), 1)),
            StreamEvent::sample(crate::telemetry::HostSample::default()),
            StreamEvent::summary(Summary::default()),
        ] {
            assert_eq!(serde_json::to_value(&event).unwrap()["schema"], SCHEMA);
        }
    }

    #[test]
    fn the_envelope_survives_a_round_trip_through_json() {
        let envelope = Envelope::new("run", results());
        let text = serde_json::to_string(&envelope).unwrap();
        let back: Envelope = serde_json::from_str(&text).unwrap();
        assert_eq!(back, envelope);
    }

    /// The wire form and the accessor are the same string, for every code.
    ///
    /// The generated page computes `snake_case(ident)`, serde renames by the
    /// same rule, and `as_str` is written out by hand; this is what stops the
    /// three from drifting apart, which would leave the documented code and
    /// the sent code different words for the same refusal.
    #[test]
    fn every_refusal_code_serialises_as_the_string_it_reports() {
        use ErrorCode::{
            Internal, InvalidArguments, InvalidHostSet, InvalidManifest, MatchedNothing, NoExec,
            NotFound, PlanRefused, PlanRequired, TooManyHosts, UnknownGroup, UnknownHost,
            Unreachable,
        };

        // Every variant, listed so that adding one without a thought here does
        // not compile.
        let all = [
            UnknownHost,
            UnknownGroup,
            MatchedNothing,
            TooManyHosts,
            NoExec,
            InvalidHostSet,
            InvalidManifest,
            InvalidArguments,
            PlanRequired,
            PlanRefused,
            NotFound,
            Unreachable,
            Internal,
        ];
        for code in all {
            let wire = serde_json::to_string(&code).unwrap();
            assert_eq!(
                wire,
                format!("\"{}\"", code.as_str()),
                "{code:?} serialises as {wire} but reports {}",
                code.as_str()
            );
            assert_eq!(code.to_string(), code.as_str());
        }
    }

    /// The mapping that matters most: four different things to do about a host
    /// set, and they used to differ only in prose.
    #[test]
    fn a_host_set_refusal_carries_which_kind_it_was() {
        use crate::hostset::HostSetError as E;

        let cases = [
            (
                E::UnknownHost {
                    host: "sprak1".to_owned(),
                    hint: String::new(),
                },
                ErrorCode::UnknownHost,
            ),
            (
                E::MatchedNothing {
                    expression: "%gpu".to_owned(),
                },
                ErrorCode::MatchedNothing,
            ),
            (
                E::TooManyHosts { count: 9, cap: 4 },
                ErrorCode::TooManyHosts,
            ),
            (
                E::NoExec {
                    refusal: "login is tagged no-exec".to_owned(),
                },
                ErrorCode::NoExec,
            ),
            (E::Empty, ErrorCode::InvalidHostSet),
        ];
        for (error, expected) in cases {
            assert_eq!(ErrorCode::from(&error), expected, "{error}");
        }
    }
}
