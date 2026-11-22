//! Cockpit state, and every transition it can make.
//!
//! Deliberately free of both ratatui and any transport: the state machine is
//! plain data, so a test can drive it with key presses and assert on what it
//! became without a terminal or a fleet. Rendering reads this and nothing else.
//!
//! # The key grammar
//!
//! `q ? / : y r Tab BackTab` and the digits mean the same thing in every view —
//! *except while a text field has focus*, which is the whole reason focus is
//! explicit here. The first version of the Run view routed every printable
//! character into whichever field was selected, so `?`, `/`, `j` and `k` were
//! silently unavailable on one screen out of five and nothing said so. Now a
//! field is entered with `i` and left with `Esc`, the status line always says
//! which state it is in, and the global keys are global exactly when no field
//! is open.
//!
//! `?` is the contract in the other direction: a key that is not in the help
//! overlay does nothing. Where a letter recurs across views it keeps that
//! view's sense, and the overlay says which.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fmt::{Debug, Formatter, Write as _};
use std::time::Duration;

use crate::ops::{
    CancelRequest, CancelUnreachable, CapacityRow, CheckRow, ConfigHostRow, HistoryRow, JobDetail,
    JobListing, JobRow, LedgerRow, Listing, LiveRun, LogChunk, OpsError, PlanRow, ResumeRequest,
    RunRow, SessionListing, SessionRow, SetRow, SubmitRequest, SyncAnswer, SyncRequest, SyncRow,
    Trends, WakeRequest, WatchControlId, WatchEvent, WatchKind, WatchLifecycle, WatchStartRequest,
};
use spacedeck::contract::{HostResult, StreamEvent, Summary};
use spacedeck::diff::UnifiedDiff;
use spacedeck::env::SecretEnvironment;
use spacedeck::inventory::Theme;
use spacedeck::job::JobId;
use spacedeck::manifest::JobPreview;
use spacedeck::recovery::{CapacityPolicy, RecoveryState};
use spacedeck::session::Backend;
use spacedeck::telemetry::{GpuMemoryStatus, GpuSample, HostSample};
use spacedeck::{contract, diff, hostset, job, manifest};
use std::cmp::Reverse;
use std::collections::hash_map::DefaultHasher;
use std::mem;
use std::ops::Deref;
use std::sync::Mutex;
#[cfg(test)]
use std::sync::atomic;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::mpsc::TryRecvError;

/// Renders one GPU memory reading for both the table and host detail pane.
///
/// Numeric formatting stays compatible with the old table. Capability states
/// remain explicit when a card has no usable numeric pair.
pub(crate) fn format_gpu_memory(gpu: &GpuSample) -> String {
    match gpu.memory_status() {
        GpuMemoryStatus::Supported => match (gpu.memory_used_mb, gpu.memory_total_mb) {
            (Some(used), Some(total)) if used % 1024 == 0 && total % 1024 == 0 => {
                format!("{}/{}GiB", used / 1024, total / 1024)
            }
            (Some(used), Some(total)) => format!("{used}/{total}MiB"),
            // The shared status helper should never classify a partial pair as
            // supported. Keep this fail-closed if a future model changes.
            _ => "unknown".to_owned(),
        },
        GpuMemoryStatus::Unsupported => "n/a".to_owned(),
        GpuMemoryStatus::Unknown => "unknown".to_owned(),
    }
}

/// The recovery state as a stable human label.
pub(crate) const fn recovery_state_label(state: RecoveryState) -> &'static str {
    match state {
        RecoveryState::Healthy => "healthy",
        RecoveryState::Unhealthy => "unhealthy",
        RecoveryState::Unsupported => "unsupported",
        RecoveryState::Unknown => "unknown",
    }
}

/// One-line capacity truth for Fleet rows and the narrow selected-host fact.
pub(crate) fn capacity_policy_summary(policy: &CapacityPolicy) -> String {
    let mut text = format!(
        "effective {}/{}; recovery {}",
        policy.effective,
        policy.configured,
        recovery_state_label(policy.recovery.state)
    );
    if let Some(warning) = policy
        .warning
        .as_deref()
        .filter(|warning| !warning.trim().is_empty())
    {
        text.push_str("; warning ");
        text.push_str(warning);
    }
    if let Some(error) = policy
        .recovery
        .error
        .as_deref()
        .filter(|error| !error.trim().is_empty())
    {
        text.push_str("; error ");
        text.push_str(error);
    }
    text
}

/// Scrollable detail lines for one policy, including every card fact.
pub(crate) fn capacity_policy_lines(policy: &CapacityPolicy) -> Vec<String> {
    let mut lines = vec![format!("capacity {}", capacity_policy_summary(policy))];
    if let Some(warning) = policy
        .warning
        .as_deref()
        .filter(|warning| !warning.trim().is_empty())
    {
        lines.push(format!("recovery warning {warning}"));
    }
    if let Some(error) = policy
        .recovery
        .error
        .as_deref()
        .filter(|error| !error.trim().is_empty())
    {
        lines.push(format!("recovery error {error}"));
    }
    for (position, card) in policy.recovery.cards.iter().enumerate() {
        lines.push(format!(
            "recovery card {} {} state {}",
            position + 1,
            card.id,
            recovery_state_label(card.state)
        ));
        lines.extend(
            card.reasons
                .iter()
                .map(|reason| format!("  reason {reason}")),
        );
    }
    lines
}

/// The seven screens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum View {
    /// Host grid: reachability, load, memory, disk, GPU.
    #[default]
    Fleet,
    /// Queue, active and recent jobs.
    Jobs,
    /// One job's output, tailed by offset.
    Logs,
    /// Interactive fan-out.
    Run,
    /// Sync profiles.
    Sync,
    /// Terminal sessions across the fleet.
    Sessions,
    /// The configuration, as the cockpit reads it.
    Config,
}

impl View {
    /// Every view, in tab order.
    pub const ALL: [Self; 7] = [
        Self::Fleet,
        Self::Jobs,
        Self::Logs,
        Self::Run,
        Self::Sync,
        Self::Sessions,
        Self::Config,
    ];

    /// The tab label.
    #[must_use]
    pub fn title(self) -> &'static str {
        match self {
            Self::Fleet => "Fleet",
            Self::Jobs => "Jobs",
            Self::Logs => "Logs",
            Self::Run => "Run",
            Self::Sync => "Sync",
            Self::Sessions => "Sessions",
            Self::Config => "Config",
        }
    }

    /// The next view, wrapping.
    #[must_use]
    pub fn next(self) -> Self {
        let index = Self::ALL.iter().position(|v| *v == self).unwrap_or(0);
        Self::ALL[(index + 1) % Self::ALL.len()]
    }

    /// The previous view, wrapping.
    #[must_use]
    pub fn previous(self) -> Self {
        let index = Self::ALL.iter().position(|v| *v == self).unwrap_or(0);
        Self::ALL[(index + Self::ALL.len() - 1) % Self::ALL.len()]
    }
}

/// Where the cockpit puts something that needs a terminal of its own.
///
/// Resolved once at start-up from `tui.open_in` and `$ZELLIJ`, so the state
/// machine carries a decision rather than an environment lookup — which is what
/// keeps every binding testable without a multiplexer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Placement {
    /// Hand this terminal over and take it back on exit.
    #[default]
    Suspend,
    /// A new zellij pane beside the cockpit.
    Pane,
    /// A new zellij tab.
    Tab,
    /// A floating zellij pane.
    Floating,
    /// Replace the cockpit's own pane until the program exits.
    ///
    /// For editors, and only for editors: `E` and `e` need a return point, and
    /// a pane that closes when `$EDITOR` exits is what makes "on return" mean
    /// something. Outside zellij this behaves as [`Self::Suspend`].
    InPlace,
}

/// What the cockpit wants done, after a key press.
///
/// The event loop performs these; the state machine only ever *asks*. Keeping
/// the two apart is what makes every key binding testable without a fleet.
#[derive(Clone, PartialEq, Eq)]
pub enum Effect {
    /// Nothing to do.
    None,
    /// Leave.
    Quit,
    /// Re-read the fleet snapshot.
    RefreshFleet,
    /// Re-read the job table.
    RefreshJobs,
    /// Re-read the session list.
    RefreshSessions,
    /// Read more of the selected job's log.
    FetchLogs,
    /// Run the typed command on the typed host set.
    Run {
        /// The host-set expression.
        host_set: String,
        /// The command, split on whitespace.
        command: Vec<String>,
        /// Directory to enter first, if one was typed.
        cwd: Option<String>,
        /// Native names or browser-private NAME=value entries.
        env: Vec<String>,
    },
    /// Re-send a run the remote face's gate held, with the token it minted.
    ///
    /// Raised by a confirmation the operator answered here, so the second call
    /// carries the approval the first one was asked for.
    ConfirmRun {
        /// The host-set expression, as the held call named it.
        host_set: String,
        /// The command, unchanged: a token is bound to these arguments.
        command: Vec<String>,
        /// The directory submitted with the held request.
        cwd: Option<String>,
        /// Native names or browser-private entries submitted with the held request.
        env: Vec<String>,
        /// The token the face minted for exactly this call.
        plan_token: String,
    },
    /// Stop the selected job.
    Cancel {
        /// Which job.
        job: String,
    },
    /// Hand a terminal to a program, wherever the placement says.
    ///
    /// Generalises the original `OpenShell`. The cockpit only *asks*: taking
    /// the terminal, or asking zellij for a pane, belongs to the event loop,
    /// which is the only thing holding either — and resolving *what* to run
    /// belongs there too, because an ssh target comes from the inventory and
    /// `$EDITOR` comes from the environment, neither of which the state machine
    /// has or should have.
    Exec {
        /// What to open.
        what: ExecTarget,
        /// Where it should appear.
        how: Placement,
    },
    /// Show a plan and wait for `y` before doing the thing behind it.
    Confirm {
        /// What a person reads before approving.
        plan: String,
        /// What happens if they do.
        then: Box<Effect>,
    },
    /// Put a string on the system clipboard.
    Yank(String),
    /// Check one host's reachability.
    Ping {
        /// Which host.
        host: String,
    },
    /// Read free capacity per host.
    FreeSlots,
    /// Read which cards the ring saw idle.
    IdleGpus,
    /// Wake one host that is off.
    Wake {
        /// Which host.
        host: String,
    },
    /// Read the ledger's totals.
    Ledger,
    /// Read this machine's own self-check.
    Checks,
    /// Read one host's capability probe.
    HostDetail {
        /// Which host.
        host: String,
    },
    /// Read one job's full record.
    JobDetail {
        /// Which job.
        job: String,
    },
    /// Read the audit log back as history.
    History,
    /// Read one session's visible pane.
    Peek {
        /// Which host.
        host: String,
        /// Which session.
        session: String,
        /// Which multiplexer the selected session row named.
        backend: Backend,
    },
    /// Plan or run a sync profile.
    Sync {
        /// Which profile.
        profile: String,
        /// A host set narrowing it, if one was typed.
        on: Option<String>,
        /// Whether to plan rather than transfer.
        plan: bool,
    },
    /// Plan or start the selected profile's attached backend watch.
    WatchStart {
        /// Which configured profile to watch.
        profile: String,
        /// A host set narrowing the profile, if one was typed.
        on: Option<String>,
        /// Whether to ask for a preview rather than start the watcher.
        plan: bool,
    },
    /// Plan or start supervision for a selected stored gang.
    WatchGangStart {
        /// Stored gang or manifest identity.
        gang_id: String,
        /// Exact coordinated run to supervise, when selected from a job row.
        run_id: Option<String>,
        /// Host-set expression used to locate every admitted rank.
        on: String,
        /// Whether to ask for a preview rather than attach supervision.
        plan: bool,
    },
    /// Renew the selected backend watch lease.
    WatchHeartbeat,
    /// Read the selected backend watch state and bounded events.
    WatchStatus,
    /// Stop or detach the selected backend watch.
    WatchStop,
    /// Plan or queue a manifest.
    Submit {
        /// The manifest file.
        manifest: String,
        /// The idempotency token.
        token: String,
        /// A host set narrowing it, if one was typed.
        on: Option<String>,
        /// Whether to plan rather than queue.
        plan: bool,
    },
    /// Re-adopt a half-drained manifest.
    Resume {
        /// The manifest id.
        manifest: String,
        /// An optional coordinated run identity.
        run_id: Option<String>,
        /// An optional search or placement host-set narrowing.
        on: Option<String>,
    },
    /// Read the pending plan tokens.
    Plans,
    /// Withdraw a plan token.
    RevokePlan {
        /// The token.
        token: String,
    },
    /// Preview the inventory block an alias would produce.
    ProposeHost {
        /// The `~/.ssh/config` alias.
        alias: String,
    },
    /// Write a proposed host into the inventory.
    ///
    /// The one effect that widens an allowlist, which is why it can only be
    /// reached through a confirmation naming the host.
    WriteHost {
        /// The alias.
        alias: String,
    },
}

/// Debug view of environment entries that keeps browser values out of logs.
struct RedactedEnvironment<'a>(&'a [String]);

impl Debug for RedactedEnvironment<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let entries: Vec<_> = self
            .0
            .iter()
            .map(|entry| {
                entry
                    .split_once('=')
                    .map_or_else(|| entry.clone(), |(name, _)| format!("{name}=[redacted]"))
            })
            .collect();
        formatter.debug_list().entries(entries).finish()
    }
}

/// Debug view of free-form Run input. The face is not part of a selection
/// snapshot, so malformed or in-progress text is always masked.
struct RedactedEnvironmentText<'a>(&'a str);

impl Debug for RedactedEnvironmentText<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let text = if self.0.trim().is_empty() {
            String::new()
        } else if self.0.split_whitespace().any(|entry| entry.contains('=')) {
            display_run_environment(Face::Browser, self.0)
        } else {
            "[redacted]".to_owned()
        };
        formatter.write_str(&format!("{text:?}"))
    }
}

impl Debug for Effect {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => formatter.write_str("None"),
            Self::Quit => formatter.write_str("Quit"),
            Self::RefreshFleet
            | Self::RefreshJobs
            | Self::RefreshSessions
            | Self::FetchLogs
            | Self::FreeSlots
            | Self::IdleGpus => formatter.write_str(self.refresh_name()),
            Self::Ledger
            | Self::Checks
            | Self::History
            | Self::WatchHeartbeat
            | Self::WatchStatus
            | Self::WatchStop
            | Self::Plans => formatter.write_str(self.report_name()),
            Self::Run { .. }
            | Self::ConfirmRun { .. }
            | Self::Submit { .. }
            | Self::Resume { .. }
            | Self::RevokePlan { .. } => self.fmt_launch(formatter),
            Self::Cancel { .. }
            | Self::Ping { .. }
            | Self::Wake { .. }
            | Self::HostDetail { .. }
            | Self::JobDetail { .. }
            | Self::ProposeHost { .. }
            | Self::WriteHost { .. } => self.fmt_target(formatter),
            Self::Exec { .. }
            | Self::Confirm { .. }
            | Self::Yank(_)
            | Self::Peek { .. }
            | Self::Sync { .. }
            | Self::WatchStart { .. }
            | Self::WatchGangStart { .. } => self.fmt_plain(formatter),
        }
    }
}

impl Effect {
    /// The name of a field-less effect that polls the fleet; `fmt` sends no
    /// other variant here.
    fn refresh_name(&self) -> &'static str {
        match self {
            Self::RefreshFleet => "RefreshFleet",
            Self::RefreshJobs => "RefreshJobs",
            Self::RefreshSessions => "RefreshSessions",
            Self::FetchLogs => "FetchLogs",
            Self::FreeSlots => "FreeSlots",
            Self::IdleGpus => "IdleGpus",
            _ => "",
        }
    }

    /// The name of a field-less effect that reads a report or drives the
    /// watch; `fmt` sends no other variant here.
    fn report_name(&self) -> &'static str {
        match self {
            Self::Ledger => "Ledger",
            Self::Checks => "Checks",
            Self::History => "History",
            Self::WatchHeartbeat => "WatchHeartbeat",
            Self::WatchStatus => "WatchStatus",
            Self::WatchStop => "WatchStop",
            Self::Plans => "Plans",
            _ => "",
        }
    }

    /// Formats an effect that launches work or spends a plan, with its private
    /// fields redacted; `fmt` sends no other variant here.
    fn fmt_launch(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Run {
                host_set,
                command,
                cwd,
                env,
            } => formatter
                .debug_struct("Run")
                .field("host_set", host_set)
                .field("command", command)
                .field("cwd", &cwd.as_ref().map(|_| "[redacted]"))
                .field("env", &RedactedEnvironment(env))
                .finish(),
            Self::ConfirmRun {
                host_set,
                command,
                cwd,
                env,
                plan_token: _plan_token,
            } => formatter
                .debug_struct("ConfirmRun")
                .field("host_set", host_set)
                .field("command", command)
                .field("cwd", &cwd.as_ref().map(|_| "[redacted]"))
                .field("env", &RedactedEnvironment(env))
                .field("plan_token", &"[redacted]")
                .finish(),
            Self::Submit {
                manifest: _,
                token: _,
                on,
                plan,
            } => formatter
                .debug_struct("Submit")
                .field("manifest", &"[redacted]")
                .field("token", &"[redacted]")
                .field("on", on)
                .field("plan", plan)
                .finish(),
            Self::Resume {
                manifest,
                run_id,
                on,
            } => formatter
                .debug_struct("Resume")
                .field("manifest", manifest)
                .field("run_id", run_id)
                .field("on", on)
                .finish(),
            Self::RevokePlan { token: _token } => formatter
                .debug_struct("RevokePlan")
                .field("token", &"[redacted]")
                .finish(),
            _ => Ok(()),
        }
    }

    /// Formats an effect that names one job, host or alias; `fmt` sends no
    /// other variant here.
    fn fmt_target(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancel { job } => formatter.debug_struct("Cancel").field("job", job).finish(),
            Self::Ping { host } => formatter.debug_struct("Ping").field("host", host).finish(),
            Self::Wake { host } => formatter.debug_struct("Wake").field("host", host).finish(),
            Self::HostDetail { host } => formatter
                .debug_struct("HostDetail")
                .field("host", host)
                .finish(),
            Self::JobDetail { job } => formatter
                .debug_struct("JobDetail")
                .field("job", job)
                .finish(),
            Self::ProposeHost { alias } => formatter
                .debug_struct("ProposeHost")
                .field("alias", alias)
                .finish(),
            Self::WriteHost { alias } => formatter
                .debug_struct("WriteHost")
                .field("alias", alias)
                .finish(),
            _ => Ok(()),
        }
    }

    /// Formats one of the remaining effects, whose fields print as they are;
    /// `fmt` sends no other variant here.
    fn fmt_plain(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exec { what, how } => formatter
                .debug_struct("Exec")
                .field("what", what)
                .field("how", how)
                .finish(),
            Self::Confirm { plan, then } => formatter
                .debug_struct("Confirm")
                .field("plan", plan)
                .field("then", then)
                .finish(),
            Self::Yank(text) => formatter.debug_tuple("Yank").field(text).finish(),
            Self::Peek {
                host,
                session,
                backend,
            } => formatter
                .debug_struct("Peek")
                .field("host", host)
                .field("session", session)
                .field("backend", backend)
                .finish(),
            Self::Sync { profile, on, plan } => formatter
                .debug_struct("Sync")
                .field("profile", profile)
                .field("on", on)
                .field("plan", plan)
                .finish(),
            Self::WatchStart { profile, on, plan } => formatter
                .debug_struct("WatchStart")
                .field("profile", profile)
                .field("on", on)
                .field("plan", plan)
                .finish(),
            Self::WatchGangStart {
                gang_id,
                run_id,
                on,
                plan,
            } => formatter
                .debug_struct("WatchGangStart")
                .field("gang_id", gang_id)
                .field("run_id", run_id)
                .field("on", on)
                .field("plan", plan)
                .finish(),
            _ => Ok(()),
        }
    }
}

/// What the cockpit is asking for a terminal for.
///
/// A named intent rather than an argv, so the state machine stays free of the
/// inventory, the environment and the filesystem — and so a test can assert
/// that `s` asked for a shell on the host under the cursor without knowing how
/// this machine spells `ssh`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecTarget {
    /// An interactive login on a host.
    Shell {
        /// The inventory name.
        host: String,
    },
    /// A terminal attached to a remote session.
    Attach {
        /// The inventory name.
        host: String,
        /// The session name.
        session: String,
        /// The multiplexer the session was listed under, as the sessions view
        /// spells it (`tmux`, `zellij`). Carried rather than re-discovered: the
        /// row already knows, and attaching every session with zellij is how
        /// `a` on a tmux row failed on the target.
        backend: String,
    },
    /// `$EDITOR` on the configuration file.
    EditConfig,
    /// `$EDITOR` on a manifest.
    EditManifest {
        /// The path, as the picker offered it.
        path: String,
    },
    /// `$EDITOR` on the accumulated log text, written to a temporary file.
    ///
    /// Paging, search and copy for free, instead of building a pager inside a
    /// cockpit that already has an editor a keystroke away.
    EditLog {
        /// The job the text belongs to.
        job: String,
        /// The text itself, as the cockpit has it.
        text: String,
    },
    /// A selected folded run result, written to a temporary file.
    ///
    /// Run output is deliberately separate from a job log. A run may have no
    /// job id and several hosts may share one folded answer, so reusing the log
    /// intent would make an editor label and future copy action ambiguous.
    EditOutput {
        /// The folded hosts that produced the answer.
        hosts: String,
        /// The answer text.
        text: String,
    },
}

/// Which of the Run view's fields is selected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RunField {
    /// The host-set expression.
    #[default]
    Hosts,
    /// The command.
    Command,
    /// The remote working directory.
    Cwd,
    /// Native environment names or browser-private `NAME=value` assignments.
    Env,
}

/// The browser's run field carries values directly; native clients carry
/// names that are resolved by their own process. Keep the browser grammar
/// small and deterministic: this is quote removal, never shell evaluation.
pub const BROWSER_ENV_INVALID: &str =
    "invalid browser environment: use shell-quoted NAME=value assignments";

/// Parses browser Run input into canonical, private NAME=value entries.
///
/// Single and double quotes group whitespace. Backslashes are literal inside
/// single quotes; inside double quotes they escape only backslash, double
/// quote, dollar, backtick or newline. Outside quotes they escape any character.
/// Escaped newlines are removed. Dollar signs, command substitutions and other
/// shell syntax remain literal text. Validation uses the shared private
/// environment type, so its entry and byte limits apply before an HTTP request
/// is made. Errors intentionally carry no assignment text.
///
/// # Errors
///
/// Returns [`BROWSER_ENV_INVALID`] when quoting is malformed, an assignment
/// is not a portable environment entry, a name is duplicated, or the shared
/// private input limits are exceeded.
pub fn parse_browser_environment(input: &str) -> Result<Vec<String>, &'static str> {
    let chars: Vec<char> = input.chars().collect();
    let mut index = 0;
    let mut assignments = Vec::new();

    while index < chars.len() {
        while chars
            .get(index)
            .is_some_and(|character| character.is_whitespace())
        {
            index += 1;
        }
        if index == chars.len() {
            break;
        }

        let name = browser_environment_name(&chars, &mut index)?;
        let value = browser_environment_value(&chars, &mut index)?;
        assignments.push((name, value));
    }

    if SecretEnvironment::new(assignments.clone()).is_err() {
        return Err(BROWSER_ENV_INVALID);
    }
    Ok(assignments
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect())
}

/// Reads the name of the assignment starting at `index` and steps past its
/// `=`.
fn browser_environment_name(chars: &[char], index: &mut usize) -> Result<String, &'static str> {
    let name_start = *index;
    while *index < chars.len() && chars[*index] != '=' && !chars[*index].is_whitespace() {
        *index += 1;
    }
    if *index == name_start || chars.get(*index) != Some(&'=') {
        return Err(BROWSER_ENV_INVALID);
    }
    let name: String = chars[name_start..*index].iter().collect();
    *index += 1;
    Ok(name)
}

/// Reads the value starting at `index` up to the first unquoted whitespace,
/// removing its quotes and escapes.
fn browser_environment_value(chars: &[char], index: &mut usize) -> Result<String, &'static str> {
    let mut value = String::new();
    let mut quote = None;
    while *index < chars.len() {
        let character = chars[*index];
        match quote {
            Some(delimiter) if character == delimiter => {
                quote = None;
                *index += 1;
            }
            Some('"') | None if character == '\\' => {
                *index += browser_environment_escape(chars, *index, quote.is_some(), &mut value)?;
            }
            None if character.is_whitespace() => break,
            None if matches!(character, '\'' | '"') => {
                quote = Some(character);
                *index += 1;
            }
            Some(_) | None => {
                value.push(character);
                *index += 1;
            }
        }
    }
    if quote.is_some() {
        return Err(BROWSER_ENV_INVALID);
    }
    Ok(value)
}

/// Applies the backslash at `index` to `value` and returns how many characters
/// it consumed.
fn browser_environment_escape(
    chars: &[char],
    index: usize,
    quoted: bool,
    value: &mut String,
) -> Result<usize, &'static str> {
    let Some(next) = chars.get(index + 1).copied() else {
        return Err(BROWSER_ENV_INVALID);
    };
    if quoted && !matches!(next, '\\' | '"' | '$' | '`' | '\n') {
        value.push('\\');
        Ok(1)
    } else {
        if next != '\n' {
            value.push(next);
        }
        Ok(2)
    }
}

/// Redacts browser environment values for the Run form while leaving native
/// name-only input readable.
#[must_use]
pub fn display_run_environment(face: Face, input: &str) -> String {
    if face != Face::Browser {
        return input.to_owned();
    }
    if input.trim().is_empty() {
        return String::new();
    }
    match parse_browser_environment(input) {
        Ok(assignments) => assignments
            .into_iter()
            .map(|assignment| {
                assignment.split_once('=').map_or_else(
                    || "[private environment]".to_owned(),
                    |(name, _)| format!("{name}=[redacted]"),
                )
            })
            .collect::<Vec<_>>()
            .join(" "),
        Err(_) => "[invalid private environment]".to_owned(),
    }
}

impl RunField {
    /// Every field, in cycle order.
    pub const ALL: [Self; 4] = [Self::Hosts, Self::Command, Self::Cwd, Self::Env];

    /// The field's label.
    #[must_use]
    pub fn title(self) -> &'static str {
        match self {
            Self::Hosts => "hosts",
            Self::Command => "command",
            Self::Cwd => "cwd",
            Self::Env => "env",
        }
    }

    /// The next field, wrapping.
    #[must_use]
    pub fn next(self) -> Self {
        let index = Self::ALL.iter().position(|f| *f == self).unwrap_or(0);
        Self::ALL[(index + 1) % Self::ALL.len()]
    }
}

/// What a text field being edited is for.
///
/// One mechanism for `/`, `:` and every typed field, so "the global keys apply
/// unless a field has focus" is one rule with one implementation rather than a
/// special case per screen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InputKind {
    /// Filter the current table by substring.
    Filter,
    /// The `:` command line.
    Command,
    /// One of the Run view's fields.
    Run(RunField),
    /// A host set narrowing the selected sync profile.
    SyncOn,
    /// The submit modal's idempotency token.
    SubmitToken,
    /// Inline manifest text in the submit modal.
    SubmitText,
    /// Search within the accumulated log text.
    LogSearch,
}

/// A text field with focus.
#[derive(Clone, PartialEq, Eq)]
pub struct Input {
    /// What it is for.
    pub kind: InputKind,
    /// What has been typed.
    pub buffer: String,
}

impl Debug for Input {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("Input");
        debug.field("kind", &self.kind);
        if matches!(
            &self.kind,
            InputKind::Run(RunField::Cwd | RunField::Env)
                | InputKind::SubmitToken
                | InputKind::SubmitText
        ) {
            debug.field("buffer", &"[redacted]");
        } else {
            debug.field("buffer", &self.buffer);
        }
        debug.finish()
    }
}

/// Something drawn over the current view.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Overlay {
    /// Nothing.
    #[default]
    None,
    /// Every binding for the current view.
    Help,
    /// A plan, waiting for `y`.
    Confirm {
        /// What a person reads.
        plan: String,
        /// What happens if they approve.
        then: Box<Effect>,
    },
    /// A read-only pane of labelled facts.
    Detail {
        /// What it is about.
        title: String,
        /// The lines.
        body: Vec<String>,
    },
    /// The submit modal: a manifest picker, a token, and a plan.
    Submit,
}

/// Snapshot of the interactive run form's inputs and active field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunFormIdentity {
    /// Target host-set expression.
    pub hosts: String,
    /// Command text.
    pub command: String,
    /// Optional working directory.
    pub cwd: String,
    /// Environment specification text.
    pub env: String,
    /// Currently focused run-form field.
    pub field: RunField,
}

/// Snapshot of the submit modal's selected manifest and mutable options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitFormIdentity {
    /// Selected manifest cursor index.
    pub manifest_cursor: usize,
    /// Token entered in the submit modal.
    pub token: String,
    /// Whether the submit flow asks the backend to drain to completion.
    pub drain: bool,
}

/// The selection a request was started against.
///
/// A response can arrive after a cursor move, filter edit or view switch. The
/// shared native and browser executors use this value to reject such a
/// response before it can replace state belonging to a newer selection.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct SelectionIdentity {
    /// The visible screen.
    pub view: View,
    /// The active table filter.
    pub filter: String,
    /// The selected host, when the screen has one.
    pub host: Option<String>,
    /// The selected job, when the screen has one.
    pub job: Option<String>,
    /// The selected session, by host and name.
    pub session: Option<(String, String)>,
    /// The selected sync profile.
    pub profile: Option<String>,
    /// The selected sync profile's host-set narrowing.
    pub sync_on: Option<String>,
    /// The selected pending plan token.
    pub plan: Option<String>,
    /// The backend watch operation currently owned by this cockpit.
    pub watch_operation: Option<String>,
    /// The job whose log is open.
    pub log_job: Option<String>,
    /// The selected log stream.
    pub log_stderr: bool,
    /// The selected row indices. IDs are preferred, but the index protects
    /// against two equal display values in a filtered fixture.
    pub host_cursor: usize,
    /// The selected job row index.
    pub job_cursor: usize,
    /// The selected session row index.
    pub session_cursor: usize,
    /// The selected profile row index.
    pub profile_cursor: usize,
    /// The selected result row index.
    pub result_cursor: usize,
    /// The selected configuration row index.
    pub config_cursor: usize,
    /// The configuration pane.
    pub config_pane: usize,
    /// Whether the jobs view includes finished rows.
    pub jobs_all: bool,
    /// The complete run form, when the run view is active.
    pub run_form: Option<RunFormIdentity>,
    /// The submit modal's selected manifest and mutable options, when the jobs
    /// view is active.
    pub submit_form: Option<SubmitFormIdentity>,
    /// Whether the submit modal uses inline text rather than a file.
    pub submit_text_mode: bool,
    /// Inline manifest text currently being edited.
    pub submit_text: String,
    /// The text field currently being edited, including its uncommitted text.
    ///
    /// A plan started before a host-set or command edit must not be accepted
    /// after the edit merely because the committed selection stayed put.
    pub input: Option<Input>,
    /// The overlay mode currently covering the view.
    pub overlay: OverlayKind,
}

/// Debug wrapper that redacts sensitive fields of a [`RunFormIdentity`].
struct RedactedRunForm<'a>(&'a RunFormIdentity);

impl Debug for RedactedRunForm<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let RunFormIdentity {
            hosts,
            command,
            cwd,
            env,
            field,
        } = self.0;
        formatter
            .debug_tuple("RunForm")
            .field(hosts)
            .field(command)
            .field(&if cwd.is_empty() { "" } else { "[redacted]" })
            .field(&RedactedEnvironmentText(env))
            .field(field)
            .finish()
    }
}

impl Debug for SelectionIdentity {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let submit_form_present = self.submit_form.is_some();
        let input_kind = self.input.as_ref().and_then(|input| match &input.kind {
            InputKind::SubmitToken | InputKind::SubmitText => None,
            kind => Some(kind),
        });
        let mut debug = formatter.debug_struct("SelectionIdentity");
        debug
            .field("view", &self.view)
            .field("filter", &self.filter)
            .field("host", &self.host)
            .field("job", &self.job)
            .field("session", &self.session)
            .field("profile", &self.profile)
            .field("sync_on", &self.sync_on)
            .field("plan_present", &self.plan.is_some())
            .field("watch_operation", &self.watch_operation)
            .field("log_job", &self.log_job)
            .field("log_stderr", &self.log_stderr)
            .field("host_cursor", &self.host_cursor)
            .field("job_cursor", &self.job_cursor)
            .field("session_cursor", &self.session_cursor)
            .field("profile_cursor", &self.profile_cursor)
            .field("result_cursor", &self.result_cursor)
            .field("config_cursor", &self.config_cursor)
            .field("config_pane", &self.config_pane)
            .field("jobs_all", &self.jobs_all)
            .field("run_form", &self.run_form.as_ref().map(RedactedRunForm))
            .field("submit_form_present", &submit_form_present)
            .field("submit_text_mode", &self.submit_text_mode)
            .field("submit_text_present", &!self.submit_text.is_empty())
            .field("input_kind", &input_kind)
            .field("overlay", &self.overlay)
            .finish()
    }
}

impl SelectionIdentity {
    fn clear_private_run(&mut self) {
        if let Some(run_form) = self.run_form.as_mut() {
            run_form.cwd.clear();
            run_form.env.clear();
        }
        if self.input.as_ref().is_some_and(|input| {
            matches!(&input.kind, InputKind::Run(RunField::Cwd | RunField::Env))
        }) {
            self.input = None;
        }
    }

    fn clear_private(&mut self) {
        self.clear_private_run();
        if let Some(submit_form) = self.submit_form.as_mut() {
            submit_form.token.clear();
        }
        self.submit_text.clear();
        if self.input.as_ref().is_some_and(|input| {
            matches!(&input.kind, InputKind::SubmitToken | InputKind::SubmitText)
        }) {
            self.input = None;
        }
    }
}

/// The part of an overlay that belongs in a request identity.
///
/// Overlay bodies can contain a large result or detail payload. Request
/// fencing only needs to know whether the interaction mode changed, so this
/// compact discriminant avoids copying that payload into every ticket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverlayKind {
    /// No overlay covers the view.
    #[default]
    None,
    /// The key help pane.
    Help,
    /// A confirmation plan.
    Confirm,
    /// A read-only detail pane.
    Detail,
    /// The submit form.
    Submit,
}

/// A request class with independent in-flight ownership.
///
/// Read refreshes and one user action can overlap. Keeping their ownership by
/// class prevents an old fleet sweep from clearing an action marker or
/// replacing a newer detail request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum RequestKind {
    /// Periodic refresh for the visible list.
    Sweep,
    /// A user initiated operation that can change state.
    Action,
    /// Fleet listing or telemetry.
    Fleet,
    /// Job listing.
    Jobs,
    /// Log slice.
    Logs,
    /// Session listing or peek.
    Sessions,
    /// Detail, history or plans read.
    Detail,
    /// Profile listing.
    Profiles,
}

/// Whether a tracked request can change state on the fleet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestAccess {
    /// A read-only query or plan preview.
    ReadOnly,
    /// A request that may mutate state on the fleet.
    Mutating,
}

/// Outcome of a finished request with respect to mutation fencing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestCompletion {
    /// A mutating request completed on the fleet, advancing the mutation generation.
    MutationCompleted,
    /// A read-only request, or a mutation that did not complete.
    Unchanged,
}

/// The identity captured when an operation starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestTicket {
    /// Monotonic id within one cockpit.
    pub id: u64,
    /// The independently tracked request class.
    pub kind: RequestKind,
    /// The selection snapshot used by the request.
    pub selection: SelectionIdentity,
    /// Selection generation at start.
    pub selection_generation: u64,
    /// Completed mutation generation at start.
    pub mutation_generation: u64,
    /// Whether completion invalidates reads that started earlier.
    pub mutating: bool,
}

impl RequestTicket {
    /// Drops private form fields while retaining this fence's identity.
    pub fn clear_private(&mut self) {
        self.selection.clear_private();
    }
}

/// Shared request fences for native and browser executors.
#[derive(Debug, Default)]
pub struct RequestState {
    next_id: u64,
    active: BTreeMap<RequestKind, RequestTicket>,
    last_selection: Option<SelectionIdentity>,
    selection_generation: u64,
    mutation_generation: u64,
}

impl RequestState {
    fn clear_private_run(&mut self) {
        if let Some(selection) = self.last_selection.as_mut() {
            selection.clear_private_run();
        }
        for ticket in self.active.values_mut() {
            ticket.selection.clear_private_run();
        }
    }

    /// Drops private fields from retained selection fences without changing
    /// request ownership or generations.
    fn clear_private(&mut self) {
        if let Some(selection) = self.last_selection.as_mut() {
            selection.clear_private();
        }
        for ticket in self.active.values_mut() {
            ticket.clear_private();
        }
    }
}

impl RequestState {
    /// Records the selection currently visible to the face.
    ///
    /// Request starts call this implicitly, but a selection can move while a
    /// request is waiting and then move back before its answer arrives. The
    /// generation must remember that trip, or an old answer could look current
    /// merely because the cursor happens to be back on the same row.
    pub fn observe(&mut self, selection: SelectionIdentity) {
        if self.last_selection.as_ref() != Some(&selection) {
            self.selection_generation = self.selection_generation.saturating_add(1);
            self.last_selection = Some(selection);
        }
    }

    /// Starts one request and replaces an older request of the same class.
    pub fn begin(
        &mut self,
        selection: SelectionIdentity,
        kind: RequestKind,
        access: RequestAccess,
    ) -> RequestTicket {
        self.observe(selection.clone());
        self.next_id = self.next_id.saturating_add(1);
        let ticket = RequestTicket {
            id: self.next_id,
            kind,
            selection,
            selection_generation: self.selection_generation,
            mutation_generation: self.mutation_generation,
            mutating: access == RequestAccess::Mutating,
        };
        self.active.insert(kind, ticket.clone());
        ticket
    }

    /// Whether a response still owns its class and selection.
    #[must_use]
    pub fn accepts(&self, ticket: &RequestTicket, selection: &SelectionIdentity) -> bool {
        self.active
            .get(&ticket.kind)
            .is_some_and(|active| active.id == ticket.id)
            && ticket.selection == *selection
            && ticket.selection_generation == self.selection_generation
            && ticket.mutation_generation == self.mutation_generation
    }

    /// Finishes a request. Returns false when a newer request already owns it.
    pub fn finish(&mut self, ticket: &RequestTicket, completion: RequestCompletion) -> bool {
        let owned = self
            .active
            .get(&ticket.kind)
            .is_some_and(|active| active.id == ticket.id);
        if !owned {
            return false;
        }
        self.active.remove(&ticket.kind);
        if completion == RequestCompletion::MutationCompleted && ticket.mutating {
            self.mutation_generation = self.mutation_generation.saturating_add(1);
        }
        true
    }

    /// Whether any request is outstanding.
    #[must_use]
    pub fn busy(&self) -> bool {
        !self.active.is_empty()
    }

    /// Whether an outstanding request may change something on the fleet.
    ///
    /// What quitting has to warn about: leaving while a read is in flight
    /// loses a read, while leaving during a mutation leaves its outcome
    /// unknown and its audit entry unwritten.
    #[must_use]
    pub fn mutation_in_flight(&self) -> bool {
        self.active.values().any(|ticket| ticket.mutating)
    }

    /// Number of the last completed mutation.
    #[must_use]
    pub fn mutation_generation(&self) -> u64 {
        self.mutation_generation
    }

    /// Number of the current selection observation.
    #[must_use]
    pub fn selection_generation(&self) -> u64 {
        self.selection_generation
    }

    /// Active request classes, useful for a status or diagnostics view.
    #[must_use]
    pub fn active_kinds(&self) -> BTreeSet<RequestKind> {
        self.active.keys().copied().collect()
    }
}

/// A server minted confirmation attached to a visible plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfirmationMeta {
    /// One shot token, when the backend supplied one.
    pub plan_token: Option<String>,
    /// Unix seconds when the token expires.
    pub expires_at: Option<u64>,
    /// Action the token authorises.
    pub action: Option<String>,
}

/// The exact typed request represented by the confirmation on screen.
///
/// A plan token is bound to the request that produced it. Keeping that request
/// beside the overlay lets either face confirm the canonical request instead of
/// reconstructing one from display strings after the operator presses `y`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingPlan {
    /// A manifest submission waiting for confirmation.
    Submit(SubmitRequest),
    /// A manifest resume waiting for confirmation.
    Resume(ResumeRequest),
    /// A sync profile waiting for confirmation.
    Sync(SyncRequest),
    /// A job cancellation waiting for confirmation.
    Cancel(CancelRequest),
    /// A host wake request waiting for confirmation.
    Wake(WakeRequest),
    /// A backend watch start waiting for confirmation.
    Watch(WatchStartRequest),
}

/// Which face the cockpit is running in.
///
/// The key grammar is shared, but leaving is not: a terminal has a process to
/// quit and Ctrl-C to abandon a request, while a browser tab has neither —
/// closing it leaves and does not stop a request already on the server.
/// The help overlay and the `q` sentence must say what is true on the
/// face they are drawn on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Face {
    /// The terminal cockpit, native or `--remote`.
    #[default]
    Terminal,
    /// The browser cockpit.
    Browser,
}

/// `q` in a browser tab, where there is nothing to quit.
pub const BROWSER_QUIT: &str = "nothing to quit in a browser tab: close the tab to leave";

/// `q` in a browser tab while a request that changes something is out.
pub const BROWSER_QUIT_IN_FLIGHT: &str = "a request that changes something is still out: \
     its answer will show here; closing the tab does not stop it on the server";

/// A typed plan as a person reads it: the backend's summary and the hosts.
///
/// Not the plan's `next_step`: that is the server's instruction to callers
/// ("call wake again with `plan_token`"), and the overlay a person reads it in
/// already says `y` goes ahead. One helper for every face, so the terminal,
/// `tui --remote` and the browser show the same plan.
#[must_use]
pub fn plan_text(summary: &str, hosts: &[String]) -> String {
    format!(
        "{summary}\n\nhost(s): {}",
        if hosts.is_empty() {
            "(none)".to_owned()
        } else {
            hosts.join(", ")
        }
    )
}

/// Renders a plan with its optional safe command matrix.
#[must_use]
pub fn plan_text_with_jobs(summary: &str, hosts: &[String], jobs: &[JobPreview]) -> String {
    let mut text = plan_text(summary, hosts);
    // Server summaries already carry these lines for the wire contract. The
    // structured field lets an older or native adapter supply them when its
    // summary does not; never render the same command matrix twice.
    let mut commands = String::new();
    manifest::append_command_previews(&mut commands, jobs);
    if !commands.is_empty() && !summary.contains(commands.trim_end()) {
        text.push_str("\n\n");
        text.push_str(&commands);
    }
    text
}

/// A run's closing status line, as every face writes it.
///
/// The CLI's counts, then how many answers folded. Shared by the live stream,
/// the whole-run path of `tui --remote` and the browser, which used to write
/// three different sentences for the same outcome.
#[must_use]
pub fn run_closing_line(summary: &Summary, distinct: usize) -> String {
    let cancelled = if summary.cancelled == 0 {
        String::new()
    } else {
        format!(", {} cancelled", summary.cancelled)
    };
    format!(
        "{} host(s): {} ok, {} failed, {} unreachable{cancelled} — {distinct} distinct answer(s)",
        summary.total, summary.ok, summary.failed, summary.unreachable
    )
}

/// The concrete hosts a fold label names (`hang,node[1-3]`).
fn label_hosts(label: &str) -> Vec<String> {
    // The commas inside brackets belong to a range.
    let mut depth = 0usize;
    label
        .split(|character| {
            match character {
                '[' => depth += 1,
                ']' => depth = depth.saturating_sub(1),
                _ => {}
            }
            character == ',' && depth == 0
        })
        .flat_map(|part| hostset::expand_rangeset(part).unwrap_or_else(|_| vec![part.to_owned()]))
        .collect()
}

/// Why one host of a run did not answer with an exit code.
///
/// Kept beside the folded rows rather than inside [`RunRow`]: the row is the
/// shape every data source already builds, and what the cockpit needs to add
/// is a per-host fact the live stream carries — so a host that was
/// never reached reads as `unreachable` and its reason, not as a run that
/// printed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostOutcome {
    /// The outcome class the stream reported.
    pub status: contract::HostStatus,
    /// The reason, when the source sent one.
    pub error: Option<String>,
}

/// The word a run row shows for a host outcome class.
#[must_use]
pub fn status_word(status: contract::HostStatus) -> &'static str {
    use spacedeck::contract::HostStatus;
    match status {
        HostStatus::Ok => "ok",
        HostStatus::Failed => "failed",
        HostStatus::Unreachable => "unreachable",
        HostStatus::Cancelled => "cancelled",
    }
}

/// The verbs the `:` line accepts, with the arguments each one takes.
///
/// The one list both the unknown-verb refusal and `:help` print, so the
/// sentence that says what the line accepts cannot drift from the parser.
pub const COMMAND_VERBS: [(&str, &str); 16] = [
    (
        "run",
        "run <set> -- <cmd…>  [--on <set>] [--cwd <dir>] [--env <NAME>]",
    ),
    ("status", "re-read the fleet"),
    ("gpus", "re-read the fleet"),
    ("ping", "ping [<host>]"),
    ("jobs", "re-read the job table"),
    ("job", "job <id>: one job's record"),
    ("cancel", "cancel <id>, after confirming"),
    ("sessions", "re-read the session list"),
    ("history", "re-read the audit history"),
    ("sync", "sync <profile> [--on <set>]: plan it"),
    (
        "resume",
        "resume <manifest-id> [--run-id <id>] [--on <set>]: plan it",
    ),
    ("shell", "shell <host>"),
    ("submit", "submit <file> [--on <set>]: plan it"),
    ("config", "re-read the configuration and plan tokens"),
    ("plans", "re-read the pending plan tokens"),
    ("help", "this list"),
];

/// Whether the submit modal requests a plan preview or executes an approved submit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubmitMode {
    /// Ask the backend for a plan preview.
    Plan,
    /// Execute the submission.
    Execute,
}

/// Parsed arguments for the command-line run escape hatch.
struct ParsedRun {
    /// Target host-set expression.
    host_set: String,
    /// Command and arguments to execute.
    command: Vec<String>,
    /// Optional working directory override.
    cwd: Option<String>,
    /// Environment variable overrides.
    env: Vec<String>,
}

/// Raw run arguments split at `--` before applying host-set shorthand.
struct RunArguments {
    /// An explicit `--on` host set, if present.
    host_set: Option<String>,
    /// Whether the host set came from the explicit option.
    explicit_on: bool,
    /// Optional working directory override.
    cwd: Option<String>,
    /// Environment variable overrides.
    env: Vec<String>,
    /// Positional words before `--`.
    positional: Vec<String>,
    /// Command words after `--`.
    command: Vec<String>,
}

/// Events removed from the live stream in one UI drain.
#[derive(Default)]
struct DrainedLiveEvents {
    /// Events read before the channel emptied or closed.
    batch: Vec<StreamEvent>,
    /// Whether the receiver disconnected during this drain.
    closed: bool,
}

/// Bytes of a followed log the cockpit keeps in memory.
///
/// A job's log may be hundreds of MiB before its own cap trims it, and the
/// line index costs a word per line on top. Past this, the oldest half goes;
/// the whole log stays on the host for `spacedeck logs`.
pub const LOG_RETAINED_BYTES: usize = 8 * 1024 * 1024;

/// A job log's accumulated text, indexed by source line.
///
/// The log view is redrawn on every tick whether or not a byte arrived, and
/// the buffer it draws grows while the job runs, up to [`LOG_RETAINED_BYTES`].
/// Splitting the whole text into lines on each draw made an idle cockpit's
/// cost proportional to the log's size: a multi-megabyte log was re-scanned every frame to show
/// twenty lines of it. Here the line index is extended as bytes are appended,
/// so a draw reads exactly the lines it shows, and search hits are cached
/// against the text and the term they were computed for.
///
/// The text is private so that nothing can change it behind the index. Lines
/// mean what [`str::lines`] means — split at `\n`, one `\r` before a `\n`
/// dropped, no empty line after a final newline — because navigation and
/// rendering count the same lines, and a test holds the two together.
#[derive(Default)]
pub struct LogBuffer {
    /// The text itself.
    text: String,
    /// Byte offset of every `\n` in `text`, ascending.
    newlines: Vec<usize>,
    /// Bumped by every change other than an append.
    ///
    /// An append only adds lines (and may extend the last one), so cached
    /// search hits stay valid for everything before it. Anything else —
    /// clearing for another job or stream, starting over after a trim — makes
    /// every cached line number meaningless.
    epoch: u64,
    /// Search hits, derived lazily by the first draw or navigation that needs
    /// them. Behind a lock because drawing holds only `&App`; it is never
    /// contended. A healthy lock reuses cached hits and scans only appended
    /// text; a poisoned lock bypasses the cache and scans the current buffer.
    search: Mutex<SearchCache>,
    /// Lines handed out, by index or by a search scan: the work a draw does.
    #[cfg(test)]
    touched: AtomicUsize,
}

/// The source lines matching one search term, as of some prefix of the text.
#[derive(Default)]
struct SearchCache {
    /// The buffer epoch the hits belong to.
    epoch: u64,
    /// The term as typed, compared to decide whether the hits still apply.
    term: String,
    /// The term lowercased once, as every line comparison wants it.
    needle: String,
    /// How many bytes of the text were scanned; equal to the text's length
    /// means the hits are current and a draw does no scanning at all.
    scanned: usize,
    /// How many newline-terminated lines were scanned. Those never change
    /// under an append; the unterminated last line can, so it is rescanned.
    complete: usize,
    /// Matching line indices, ascending.
    hits: Vec<usize>,
    /// Whether the last hit is the unterminated last line, which the next
    /// append may change and which is therefore withdrawn before rescanning.
    tail_hit: bool,
}

impl LogBuffer {
    /// The text as one string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Appends text, indexing only the bytes appended.
    pub fn push_str(&mut self, more: &str) {
        let base = self.text.len();
        self.newlines.extend(
            more.bytes()
                .enumerate()
                .filter(|(_, byte)| *byte == b'\n')
                .map(|(offset, _)| base + offset),
        );
        self.text.push_str(more);
    }

    /// Once the text outgrows `limit` bytes, drops leading text so that about
    /// half the limit remains, starting what is left with `marker`.
    ///
    /// The cut falls just after a newline when one is in the dropped half, so
    /// whole lines go. Halving makes the copy amortised: the next trim waits
    /// for another half-limit of appends. Returns how many source lines ended
    /// in the dropped text, so a caller can move a line cursor to the line it
    /// pointed at, or `None` when nothing changed. `marker` must be one line
    /// ending in `\n`.
    pub fn trim_front(&mut self, limit: usize, marker: &str) -> Option<usize> {
        if self.text.len() <= limit {
            return None;
        }
        let at_least = self.text.len() - limit / 2;
        let first = self
            .newlines
            .partition_point(|&newline| newline + 1 < at_least);
        let (cut, removed) = if let Some(&newline) = self.newlines.get(first) {
            (newline + 1, first + 1)
        } else {
            let mut cut = at_least;
            while !self.text.is_char_boundary(cut) {
                cut += 1;
            }
            (cut, first)
        };
        let mut text = String::with_capacity(marker.len() + self.text.len() - cut);
        text.push_str(marker);
        text.push_str(&self.text[cut..]);
        self.clear();
        self.push_str(&text);
        Some(removed)
    }

    /// Empties the buffer and invalidates every derived line number.
    pub fn clear(&mut self) {
        self.text.clear();
        self.newlines.clear();
        self.epoch = self.epoch.wrapping_add(1);
    }

    /// How many source lines the text holds.
    #[must_use]
    pub fn line_count(&self) -> usize {
        let tail = self.newlines.last().map_or(0, |newline| newline + 1);
        self.newlines.len() + usize::from(tail < self.text.len())
    }

    /// Source line `index`, zero based.
    #[must_use]
    pub fn line(&self, index: usize) -> Option<&str> {
        let start = match index.checked_sub(1) {
            None => 0,
            Some(previous) => self.newlines.get(previous)? + 1,
        };
        let line = match self.newlines.get(index) {
            Some(&newline) => {
                let line = &self.text[start..newline];
                line.strip_suffix('\r').unwrap_or(line)
            }
            None if start < self.text.len() => &self.text[start..],
            None => return None,
        };
        #[cfg(test)]
        self.touched.fetch_add(1, atomic::Ordering::Relaxed);
        Some(line)
    }

    /// Calls `with` on the ascending indices of the lines containing `term`,
    /// case-insensitively.
    ///
    /// Only text appended since the last call is scanned, and nothing at all
    /// when the text and term are unchanged, so an idle redraw of a searched
    /// log costs what the visible lines cost.
    pub fn with_matches<R>(&self, term: &str, with: impl FnOnce(&[usize]) -> R) -> R {
        let Ok(mut cache) = self.search.lock() else {
            let needle = term.to_lowercase();
            let hits: Vec<_> = (0..self.line_count())
                .filter(|&index| {
                    self.line(index)
                        .is_some_and(|line| line.to_lowercase().contains(&needle))
                })
                .collect();
            return with(&hits);
        };
        if cache.epoch != self.epoch || cache.term != term {
            *cache = SearchCache {
                epoch: self.epoch,
                term: term.to_owned(),
                needle: term.to_lowercase(),
                ..SearchCache::default()
            };
        }
        if cache.scanned != self.text.len() {
            if mem::take(&mut cache.tail_hit) {
                cache.hits.pop();
            }
            for index in cache.complete..self.line_count() {
                let matched = self
                    .line(index)
                    .is_some_and(|line| line.to_lowercase().contains(&cache.needle));
                if matched {
                    cache.hits.push(index);
                }
                if index < self.newlines.len() {
                    cache.complete = index + 1;
                } else {
                    cache.tail_hit = matched;
                }
            }
            cache.scanned = self.text.len();
        }
        with(&cache.hits)
    }

    /// Lines handed out so far, by index or by a search scan.
    #[cfg(test)]
    pub(crate) fn touched(&self) -> usize {
        self.touched.load(atomic::Ordering::Relaxed)
    }
}

impl Deref for LogBuffer {
    type Target = str;

    fn deref(&self) -> &str {
        &self.text
    }
}

impl From<&str> for LogBuffer {
    fn from(text: &str) -> Self {
        let mut buffer = Self::default();
        buffer.push_str(text);
        buffer
    }
}

impl From<String> for LogBuffer {
    fn from(text: String) -> Self {
        Self {
            newlines: text
                .bytes()
                .enumerate()
                .filter(|(_, byte)| *byte == b'\n')
                .map(|(offset, _)| offset)
                .collect(),
            text,
            ..Self::default()
        }
    }
}

impl PartialEq<&str> for LogBuffer {
    fn eq(&self, other: &&str) -> bool {
        self.text == *other
    }
}

impl Debug for LogBuffer {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Debug::fmt(&self.text, f)
    }
}

/// The unified diff last drawn between two marked run result rows.
///
/// Drawing holds only `&App`, hence the mutex. The key is the whole input of
/// [`spacedeck::diff::unified`], so any change to either row, however it was
/// made, recomputes the diff; an unchanged pair is drawn again from here.
#[derive(Debug)]
pub(crate) struct DiffCache {
    /// The host set label of the 'from' row.
    from_hosts: String,
    /// The host set label of the 'to' row.
    to_hosts: String,
    /// The output of the 'from' row.
    from_output: String,
    /// The output of the 'to' row.
    to_output: String,
    /// The formatted unified diff text.
    text: String,
    /// The number of hunks in the diff.
    hunks: usize,
}

/// The fleet, job and session rows the cursors select, by identity.
struct SelectedRows {
    host: Option<String>,
    job: Option<(String, String)>,
    session: Option<(String, String)>,
}

/// The whole cockpit.
// Each flag is an independent thing an operator toggled — follow, stderr,
// GPU-only, free-slots, group-by-manifest, all-jobs, busy, quit. Folding them
// into two-variant enums would rename them without changing anything, and
// folding them into a state machine would claim a relationship between "am I
// following this log" and "is a request outstanding" that does not exist.
#[allow(clippy::struct_excessive_bools)]
#[derive(Default)]
pub struct App {
    /// Which screen is showing.
    pub view: View,
    /// What is drawn over it.
    pub overlay: Overlay,
    /// The text field with focus, if any.
    pub input: Option<Input>,
    /// The substring filter applied to the current view's table.
    pub filter: String,
    /// The last fleet snapshot.
    pub hosts: Vec<HostSample>,
    /// The trend behind each host, from the telemetry ring: activity per
    /// point, oldest first, `None` where the host was down.
    pub trends: Trends,
    /// Free capacity and the fresh policy per host, once `f` has asked for it.
    pub free_slots: BTreeMap<String, CapacityRow>,
    /// Whether the fleet table shows the free-slots column.
    pub show_free: bool,
    /// How many of each host's cards the ring saw idle, once it has answered.
    ///
    /// A mark beside the trend rather than a column of its own: what an
    /// operator wants at a glance is "is there anything free here", and the
    /// count answers it in one character's width.
    pub idle_gpus: BTreeMap<String, usize>,
    /// Whether the fleet table shows only hosts with GPUs.
    pub gpus_only: bool,
    /// Which column the fleet table sorts by.
    pub sort_by: usize,
    /// Whether rows with identical telemetry are expanded to one host each.
    ///
    /// The cursor always remains indexed by concrete hosts, so folding is a
    /// presentation choice and never changes which host an action targets.
    pub fleet_unfolded: bool,
    /// The wall clock, in milliseconds since the Unix epoch, as the face
    /// driving this app last knew it.
    ///
    /// Supplied rather than read here: a job id carries the moment it was
    /// minted, so dating the job table needs only a `now` — and this crate
    /// compiles for `wasm32-unknown-unknown`, where reading the clock through
    /// [`std::time::SystemTime::now`] panics. `None` means no face has said,
    /// and the age column renders a dash rather than a number measured from
    /// the epoch.
    pub now_ms: Option<u64>,
    /// The last job table.
    pub jobs: Vec<JobRow>,
    /// Whether the job table includes finished jobs.
    pub jobs_all: bool,
    /// Whether the job table is grouped by manifest.
    pub group_by_manifest: bool,
    /// The configured sync profiles.
    pub profiles: Vec<SyncRow>,
    /// Selected sync profile.
    pub profile_cursor: usize,
    /// Optional host-set narrowing for the selected sync profile.
    pub sync_on: Option<String>,
    /// Profiles the cockpit is watching, by name.
    ///
    /// Kept for compatibility with older callers. New code must use a backend
    /// watch operation and report its lifecycle through `sync_state`; this
    /// list is never changed by the shared key handler.
    pub watching: Vec<String>,
    /// Last known backend state per sync profile.
    pub sync_state: BTreeMap<String, String>,
    /// Public operation identity of the active sync watch, if any.
    pub watch_operation: Option<String>,
    /// Private caller identity retained for watch control requests.
    pub watch_control_id: Option<WatchControlId>,
    /// Kind of the active watch.
    pub watch_kind: Option<WatchKind>,
    /// Last lifecycle reported by the backend.
    pub watch_lifecycle: Option<WatchLifecycle>,
    /// Safe summary returned at admission.
    pub watch_summary: Option<String>,
    /// Gang identity of the active watch, when it supervises a gang.
    pub watch_gang_id: Option<String>,
    /// Coordinated run identity of the active gang watch, when available.
    pub watch_run_id: Option<String>,
    /// Bounded progress events returned by the backend.
    pub watch_events: Vec<WatchEvent>,
    /// Number of events discarded by the backend's bounded history.
    pub watch_dropped_events: u64,
    /// The last fan-out's folded answers.
    pub run_results: Vec<RunRow>,
    /// A run in progress, arriving line by line.
    pub live: Option<LiveRun>,
    /// Each host's answer so far, while a live run is in progress.
    pub live_partial: BTreeMap<String, HostResult>,
    /// Hosts of the live run that have sent their `host_done`.
    pub live_done: BTreeSet<String>,
    /// How many hosts the live run was started on, when the executor knows.
    pub live_hosts: Option<usize>,
    /// Rows marked for the side-by-side diff.
    pub diff_marks: Vec<usize>,
    /// The diff view's last computed diff, keyed by its two rows.
    pub(crate) diff_cache: Mutex<Option<DiffCache>>,
    /// How many times the diff was computed; used by tests to verify caching.
    #[cfg(test)]
    pub(crate) diff_evaluations: AtomicUsize,
    /// Selected row in the results table.
    pub result_cursor: usize,
    /// Previous commands, newest first, read from the audit log.
    pub history: Vec<HistoryRow>,
    /// How far back `Up` has walked through them.
    pub history_cursor: Option<usize>,
    /// The last command that was run, for `!`.
    pub last_run: Option<(String, Vec<String>)>,
    /// Working directory carried by the last run, for an exact `!` replay.
    last_run_cwd: Option<String>,
    /// Native names or browser-private assignments carried by the last run.
    last_run_env: Vec<String>,
    /// Sessions across the fleet.
    pub sessions: Vec<SessionRow>,
    /// Selected session.
    pub session_cursor: usize,
    /// Whether the data source can read the inventory.
    ///
    /// False over HTTP, where the inventory belongs to the machine holding the
    /// keys. The Config view says so rather than drawing an empty table.
    pub inventory_is_readable: bool,
    /// The inventory as configured.
    pub config_hosts: Vec<ConfigHostRow>,
    /// Groups and tags.
    pub config_sets: Vec<SetRow>,
    /// Pending plan tokens.
    pub config_plans: Vec<PlanRow>,
    /// What this machine says about itself, under the Config view's tables.
    pub checks: Vec<CheckRow>,
    /// The ledger's totals, once `L` has asked for them.
    pub ledger: Vec<LedgerRow>,
    /// `~/.ssh/config` aliases not yet in the inventory.
    pub candidates: Vec<String>,
    /// Which pane of the Config view is showing.
    pub config_pane: usize,
    /// Selected row within the Config pane.
    pub config_cursor: usize,
    /// Selected row in the jobs view.
    pub job_cursor: usize,
    /// Selected row in the fleet view.
    pub host_cursor: usize,
    /// The job whose log is showing.
    pub log_job: Option<String>,
    /// That log's accumulated text, indexed by line.
    pub log_text: LogBuffer,
    /// Where to read the log from next.
    pub log_offset: u64,
    /// The generation the accumulated text belongs to.
    pub log_generation: u64,
    /// Whether the log view shows stderr instead of stdout.
    pub log_stderr: bool,
    /// The current search term within the log.
    pub log_search: String,
    /// Whether the log view follows new output.
    pub follow: bool,
    /// The run view's fields.
    pub run_hosts: String,
    /// The run view's command field.
    pub run_command: String,
    /// The run view's working-directory field.
    pub run_cwd: String,
    /// The run view's native environment-name or browser-private assignment field.
    pub run_env: String,
    /// Which run field is selected.
    pub run_field: RunField,
    /// Manifests the submit modal can offer.
    pub manifests: Vec<String>,
    /// Selected manifest.
    pub manifest_cursor: usize,
    /// The submit modal's token.
    pub submit_token: String,
    /// A nonce identifying this cockpit session, for submit tokens.
    pub session_nonce: String,
    /// The message on the status line.
    pub status: String,
    /// Whether a request is outstanding.
    pub busy: bool,
    /// Whether the status line is reporting a failure.
    ///
    /// The status line is the one place a cockpit failure is reported — no
    /// dialog, by design — and "16 host(s), all reachable" and "the server
    /// refused the token" used to be drawn in the same colour. A failure is
    /// also a *word*, so the mono theme loses nothing; this only lets the
    /// other themes make it visibly one.
    pub alarm: bool,
    /// Where a shell, an attach or an editor should open.
    pub placement: Placement,
    /// The colour scheme.
    ///
    /// Colour is never the only carrier of state here: a job's status is a
    /// word, an unreachable host says "unreachable", an exited session says
    /// "exited". `mono` therefore loses decoration and no information, which is
    /// what makes it usable on e-ink and over a phone's ssh client.
    pub theme: Theme,
    /// Above how many hosts a mutating action asks first.
    pub autoconfirm_max_hosts: usize,
    /// Set for exactly one effect, by a confirmation that was approved.
    ///
    /// A one-shot, because the obvious shortcut is not one: raising
    /// `autoconfirm_max_hosts` to the count that was just approved would make
    /// every *later* run of that width skip the gate for the rest of the
    /// session, which is the rail quietly removing itself after being used
    /// once. This is consumed by the effect it was set for and nothing else.
    pub confirmed: bool,
    /// The session and backend `enter` last peeked at, so `w` can re-peek it.
    pub last_peek: Option<(String, String, Backend)>,
    /// Request fences shared by native and browser executors.
    pub request_state: RequestState,
    /// Unix milliseconds at which the next scheduled refresh is due.
    pub refresh_deadline_ms: Option<u64>,
    /// Refresh interval shown by the status line, in milliseconds.
    pub refresh_interval_ms: u64,
    /// Current line anchor in the log, zero based.
    pub log_cursor: usize,
    /// Remote path for the selected log, when the backend reports one.
    pub log_remote_path: Option<String>,
    /// Result line associated with the selected job, when known.
    pub log_result_line: Option<String>,
    /// Whether the submit flow asks the backend to drain to completion.
    ///
    /// The existing `FleetOps` compatibility method has no drain argument;
    /// the field keeps the user's choice visible until the typed backend seam
    /// carries it. The executor must not claim that a non supporting backend
    /// drained anything.
    pub submit_drain: bool,
    /// Whether the submit modal is editing inline text instead of a native file.
    pub submit_text_mode: bool,
    /// Inline manifest text held by the submit modal.
    pub submit_text: String,
    /// Lines returned by a typed submit plan, ready to display in the modal.
    pub submit_plan_lines: Vec<String>,
    /// Token returned by a typed submit plan.
    pub submit_plan_token: Option<String>,
    /// Expiry returned by a typed submit plan, as Unix seconds.
    pub submit_plan_expires_at: Option<u64>,
    /// Server-owned metadata for the confirmation currently on screen.
    pub confirmation: Option<ConfirmationMeta>,
    /// The canonical typed request retained for the confirmation on screen.
    ///
    /// This is consumed by the executor after `y`; it is never serialized or
    /// sent to the renderer. A changed native manifest therefore keeps its
    /// content identity from the preview, and an HTTP token stays bound to the
    /// exact request it authorizes.
    pub pending_plan: Option<PendingPlan>,
    /// First wrapped line shown by the confirmation preview.
    ///
    /// The renderer applies this to the current modal viewport. Keeping the
    /// requested offset here lets arrow and pager keys work without coupling
    /// the state machine to a terminal size.
    pub confirmation_scroll: usize,
    /// The request owning a live native run, while its stream is being folded.
    ///
    /// A live stream has no awaitable future to sit in the event loop's action
    /// slot. Keeping its ticket here gives it the same mutation fence as a
    /// one shot run, and prevents another action from clearing its busy state.
    live_ticket: Option<RequestTicket>,
    /// Set when the cockpit should exit.
    pub quit: bool,
    /// The face this cockpit is drawn on; set once by the face at start.
    pub face: Face,
    /// Set by a `q` pressed while a mutation was in flight, so that a second
    /// `q` is what leaves.
    ///
    /// Quitting mid-mutation used to exit 0 without a word while the remote
    /// side might still be changing things — the very case the Ctrl-C
    /// abandonment sentence exists for.
    pub quit_armed: bool,
    /// Whether the quit that ended the cockpit abandoned a mutation, so the
    /// face can repeat the warning where it survives the closed screen.
    pub quit_abandoned: bool,
    /// The last failure, kept on the status line until the next key press.
    ///
    /// A refresh that lands a second later writes its summary to `status`;
    /// before this, that summary replaced the only explanation of a refused
    /// action before a slow reader (or a phone below the fold) had seen it.
    pub failure: Option<String>,
    /// Per host, why the last run's hosts that did not run failed.
    pub run_outcomes: BTreeMap<String, HostOutcome>,
    /// Whether closing the help overlay returns to the submit modal it was
    /// opened from, so `?` inside the modal is a look, not an exit.
    pub help_returns_to_submit: bool,
    /// First line of the help or detail overlay on screen.
    ///
    /// Reset when the overlay closes, and deliberately not when a detail is
    /// replaced: a watched peek re-reads under the same scroll position.
    pub help_scroll: usize,
    /// Why a view's listing could not be read, while nothing replaced it.
    ///
    /// An empty table under a failed read is not "no jobs": it is "could not
    /// ask", and the placeholder has to say which.
    pub load_errors: BTreeMap<View, String>,
    /// Whether any fleet snapshot has arrived.
    pub fleet_loaded: bool,
    /// Whether any job listing has arrived.
    pub jobs_loaded: bool,
    /// Whether any session listing has arrived.
    pub sessions_loaded: bool,
    /// Hosts that did not answer the last job listing.
    pub jobs_unreachable: usize,
    /// Which hosts those were and why, when the data source named them.
    /// Empty from a server that sends only the count.
    pub jobs_unreachable_hosts: Vec<CancelUnreachable>,
    /// Hosts whose retained jobs could not be pruned by the last successful
    /// jobs listing. A `View::Jobs` entry in [`Self::load_errors`] means these
    /// warnings describe the last successful listing and are stale.
    pub jobs_retention_warnings: Vec<String>,
    /// Hosts that did not answer the last session listing.
    pub sessions_unreachable: usize,
    /// Which hosts those were and why, when the data source named them.
    /// Empty from a server that sends only the count.
    pub sessions_unreachable_hosts: Vec<CancelUnreachable>,
    /// The inventory's host names, when the data source can read them, so the
    /// first frame lists the fleet as probing rather than as nothing.
    pub expected_hosts: Vec<String>,
    /// The last completed transfer per sync profile, for its state column
    /// and `d`.
    pub sync_results: BTreeMap<String, SyncAnswer>,
    /// Whether an open session peek is re-read on the refresh interval.
    ///
    /// Its own flag, not `follow`: pausing a peek used to pause the log
    /// follow on another tab, because both keys toggled one boolean.
    pub repeek: bool,
}

impl Debug for App {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let counts = (
            self.hosts.len(),
            self.jobs.len(),
            self.sessions.len(),
            self.profiles.len(),
            self.run_results.len(),
        );
        let cursors = (
            self.host_cursor,
            self.job_cursor,
            self.session_cursor,
            self.profile_cursor,
            self.result_cursor,
            self.config_cursor,
        );
        let overlay = match &self.overlay {
            Overlay::None => OverlayKind::None,
            Overlay::Help => OverlayKind::Help,
            Overlay::Confirm { .. } => OverlayKind::Confirm,
            Overlay::Detail { .. } => OverlayKind::Detail,
            Overlay::Submit => OverlayKind::Submit,
        };
        let input_kind = self.input.as_ref().and_then(|input| match &input.kind {
            InputKind::SubmitToken | InputKind::SubmitText => None,
            kind => Some(kind),
        });
        let confirmation = self
            .confirmation
            .as_ref()
            .map(|meta| (meta.action.as_deref(), meta.expires_at));
        formatter
            .debug_struct("App")
            .field("view", &self.view)
            .field("face", &self.face)
            .field("overlay", &overlay)
            .field("counts", &counts)
            .field("cursors", &cursors)
            .field("run_hosts", &self.run_hosts)
            .field(
                "run_command_args",
                &self.run_command.split_whitespace().count(),
            )
            .field("run_env", &RedactedEnvironmentText(&self.run_env))
            .field("last_run_env", &RedactedEnvironment(&self.last_run_env))
            .field("run_field", &self.run_field)
            .field("input_kind", &input_kind)
            .field("busy", &self.busy)
            .field("request_state", &self.request_state)
            .field("confirmation", &confirmation)
            .field("pending_plan", &self.pending_plan.is_some())
            .field("submit_plan", &self.submit_plan_token.is_some())
            .field("live", &self.live.is_some())
            .field("quit", &self.quit)
            .finish_non_exhaustive()
    }
}

/// The status line for a jobs listing.
///
/// Says how much of the fleet the numbers cover. "3 job(s), 1 active" over a
/// fleet with two hosts down is not the whole truth, and the cockpit is the
/// face least able to show the omission any other way: the CLI prints an
/// `unreachable` summary and the HTTP API carries the count, so the count has
/// to reach the one line an operator reads.
#[must_use]
pub fn jobs_summary(listing: &Listing<JobRow>) -> String {
    let active = listing
        .rows
        .iter()
        .filter(|j| !j.status.is_terminal())
        .count();
    let total = listing.rows.len();
    with_gap(
        format!("{total} job(s), {active} active"),
        listing.unreachable,
    )
}

/// The status line for a sessions listing.
#[must_use]
pub fn sessions_summary(listing: &Listing<SessionRow>) -> String {
    let live = listing.rows.iter().filter(|s| !s.exited).count();
    let total = listing.rows.len();
    with_gap(
        format!("{total} session(s), {live} live"),
        listing.unreachable,
    )
}

fn with_gap(summary: String, unreachable: usize) -> String {
    if unreachable == 0 {
        summary
    } else {
        format!("{summary} — {unreachable} host(s) unreachable, not counted")
    }
}

impl App {
    /// A cockpit showing the fleet, with nothing loaded yet.
    #[must_use]
    pub fn new(profiles: Vec<SyncRow>) -> Self {
        Self {
            profiles,
            run_hosts: "@all".to_owned(),
            follow: true,
            autoconfirm_max_hosts: 2,
            refresh_interval_ms: 5_000,
            // True until a data source says otherwise, which only the HTTP one
            // does: the cockpit's ordinary case is the machine holding the keys.
            inventory_is_readable: true,
            status: "loading".to_owned(),
            repeek: true,
            ..Self::default()
        }
    }

    /// Reports a failure on the status line.
    ///
    /// The failure stays on screen until the next key press, whatever a
    /// refresh writes to `status` in the meantime.
    pub fn fail(&mut self, message: impl Into<String>) {
        let message = message.into();
        self.failure = Some(message.clone());
        self.status = message;
        self.alarm = true;
    }

    /// Clears browser-private Run state and any input buffer holding it.
    ///
    /// Native replay keeps its name-only context. Browser values have already
    /// crossed the private wire boundary, so dismissal, logout and completion
    /// must drop every local copy, including the replay fields.
    pub fn clear_private_run_state(&mut self) {
        self.request_state.clear_private();
        self.run_cwd.clear();
        self.run_env.clear();
        self.last_run_cwd = None;
        self.last_run_env.clear();
        if self.input.as_ref().is_some_and(|input| {
            matches!(
                &input.kind,
                InputKind::Run(RunField::Cwd | RunField::Env)
                    | InputKind::SubmitToken
                    | InputKind::SubmitText
            )
        }) {
            self.input = None;
        }
    }

    /// Clears a completed Run form only when it still contains the request's
    /// original private fields. A newer edit remains available to the person.
    /// The caller must also fence the private edit generation to distinguish
    /// a newer re-entry of the same values. Submit input remains untouched.
    pub fn clear_private_run_form_if_matches(
        &mut self,
        expected_cwd: &str,
        expected_env: &str,
        expected_input: Option<&Input>,
    ) -> bool {
        if self.run_cwd != expected_cwd
            || self.run_env != expected_env
            || self.input.as_ref() != expected_input
        {
            return false;
        }
        self.request_state.clear_private_run();
        self.run_cwd.clear();
        self.run_env.clear();
        if self.input.as_ref().is_some_and(|input| {
            matches!(&input.kind, InputKind::Run(RunField::Cwd | RunField::Env))
        }) {
            self.input = None;
        }
        true
    }

    /// Clears an old replay only while it still identifies the completed Run.
    pub fn clear_private_run_replay_if_matches(
        &mut self,
        expected_cwd: Option<&str>,
        expected_env: &[String],
    ) {
        if self.last_run_cwd.as_deref() == expected_cwd && self.last_run_env == expected_env {
            self.last_run_cwd = None;
            self.last_run_env.clear();
        }
    }

    /// Records that a view's listing could not be read.
    ///
    /// The failure goes on the status line as any other, and is also kept
    /// against the view so an empty table can say it could not ask rather
    /// than that there is nothing.
    ///
    /// A failure the operator has not yet seen stays the kept failure: a
    /// background refresh that fails every interval (a fleet with every host
    /// down) used to replace a refused submit's reason within one interval.
    /// The refresh error then shows after it as `now: …`, and against its view.
    pub fn load_failed(&mut self, view: View, message: impl Into<String>) {
        let message = message.into();
        self.load_errors.insert(view, message.clone());
        if self.failure.is_some() {
            self.status = message;
            self.alarm = true;
        } else {
            self.fail(message);
        }
    }

    /// Whether a mutation, a live run included, is outstanding.
    #[must_use]
    pub fn mutation_in_flight(&self) -> bool {
        self.live.is_some() || self.request_state.mutation_in_flight()
    }

    /// Whether the visible view re-reads itself on the refresh timer.
    ///
    /// The countdown is shown only where it means something: on Run, Sync or
    /// Config it used to count down to a refresh that never happens there.
    #[must_use]
    pub fn view_refreshes(&self) -> bool {
        match self.view {
            View::Fleet | View::Jobs | View::Sessions => true,
            View::Logs => self.follow && self.log_job.is_some(),
            View::Run | View::Sync | View::Config => false,
        }
    }

    /// Captures the current selection for a request fence.
    #[must_use]
    pub fn selection_identity(&self) -> SelectionIdentity {
        // A fleet refresh and a jobs refresh may overlap. Including every
        // cursor in every identity made the fleet answer stale as soon as the
        // jobs answer populated a previously empty hidden table. Keep row
        // identity scoped to the view that owns it, while retaining the form
        // and interaction state that can change what an in-flight action
        // means.
        let mut identity = SelectionIdentity {
            view: self.view,
            filter: self.filter.clone(),
            input: self.input.clone(),
            overlay: match self.overlay {
                Overlay::None => OverlayKind::None,
                Overlay::Help => OverlayKind::Help,
                Overlay::Confirm { .. } => OverlayKind::Confirm,
                Overlay::Detail { .. } => OverlayKind::Detail,
                Overlay::Submit => OverlayKind::Submit,
            },
            ..SelectionIdentity::default()
        };
        self.add_view_selection_identity(&mut identity);
        identity
    }

    /// Adds only the row identity owned by the currently visible view.
    fn add_view_selection_identity(&self, identity: &mut SelectionIdentity) {
        match self.view {
            View::Fleet => self.add_fleet_selection_identity(identity),
            View::Jobs => self.add_jobs_selection_identity(identity),
            View::Logs => self.add_logs_selection_identity(identity),
            View::Run => self.add_run_selection_identity(identity),
            View::Sync => self.add_sync_selection_identity(identity),
            View::Sessions => self.add_sessions_selection_identity(identity),
            View::Config => self.add_config_selection_identity(identity),
        }
    }

    /// Adds the currently selected fleet host and cursor.
    fn add_fleet_selection_identity(&self, identity: &mut SelectionIdentity) {
        identity.host = self.selected_host().map(|host| host.host.clone());
        identity.host_cursor = self.host_cursor;
    }

    /// Adds the selected job and submit form state.
    fn add_jobs_selection_identity(&self, identity: &mut SelectionIdentity) {
        identity.job = self.selected_job().map(|job| job.id.clone());
        identity.job_cursor = self.job_cursor;
        identity.jobs_all = self.jobs_all;
        identity.submit_form =
            matches!(self.overlay, Overlay::Submit).then(|| SubmitFormIdentity {
                manifest_cursor: self.manifest_cursor,
                token: self.submit_token.clone(),
                drain: self.submit_drain,
            });
        identity.submit_text_mode = self.submit_text_mode;
        identity.submit_text.clone_from(&self.submit_text);
    }

    /// Adds the selected job log and stderr mode.
    fn add_logs_selection_identity(&self, identity: &mut SelectionIdentity) {
        identity.log_job.clone_from(&self.log_job);
        identity.log_stderr = self.log_stderr;
    }

    /// Adds the run form and result cursor.
    fn add_run_selection_identity(&self, identity: &mut SelectionIdentity) {
        identity.result_cursor = self.result_cursor;
        identity.run_form = Some(RunFormIdentity {
            hosts: self.run_hosts.clone(),
            command: self.run_command.clone(),
            cwd: self.run_cwd.clone(),
            env: self.run_env.clone(),
            field: self.run_field,
        });
    }

    /// Adds the selected sync profile and watch options.
    fn add_sync_selection_identity(&self, identity: &mut SelectionIdentity) {
        identity.profile = self.selected_profile().map(|profile| profile.name.clone());
        identity.profile_cursor = self.profile_cursor;
        identity.sync_on.clone_from(&self.sync_on);
        identity.watch_operation.clone_from(&self.watch_operation);
    }

    /// Adds the selected terminal session and cursor.
    fn add_sessions_selection_identity(&self, identity: &mut SelectionIdentity) {
        identity.session = self
            .selected_session()
            .map(|session| (session.host.clone(), session.name.clone()));
        identity.session_cursor = self.session_cursor;
    }

    /// Adds the selected configuration plan and pane.
    fn add_config_selection_identity(&self, identity: &mut SelectionIdentity) {
        identity.plan = self
            .config_plans
            .get(self.config_cursor)
            .map(|plan| plan.token.clone());
        identity.config_cursor = self.config_cursor;
        identity.config_pane = self.config_pane;
    }

    /// Starts a request and synchronises the compatibility busy marker.
    pub fn begin_request(&mut self, kind: RequestKind, access: RequestAccess) -> RequestTicket {
        let ticket = self
            .request_state
            .begin(self.selection_identity(), kind, access);
        self.busy = true;
        ticket
    }

    /// Records a selection change even when no request starts at that key.
    ///
    /// This is what makes a move away and back distinguishable from no move at
    /// all while an older answer is in flight.
    pub fn observe_selection(&mut self) {
        self.request_state.observe(self.selection_identity());
    }

    /// Checks that a response still belongs to the current request and view.
    #[must_use]
    pub fn accepts_request(&self, ticket: &RequestTicket) -> bool {
        self.request_state
            .accepts(ticket, &self.selection_identity())
    }

    /// Completes a request and invalidates older reads after a mutation.
    pub fn finish_request(
        &mut self,
        ticket: &RequestTicket,
        completion: RequestCompletion,
    ) -> bool {
        self.observe_selection();
        let accepted = self.request_state.finish(ticket, completion);
        self.busy = self.request_state.busy() || self.live.is_some();
        accepted
    }

    /// Whether any tracked request or live stream is outstanding.
    #[must_use]
    pub fn requests_busy(&self) -> bool {
        self.request_state.busy() || self.live.is_some() || self.busy
    }

    /// Schedules the next data refresh from a supplied clock.
    pub fn schedule_refresh(&mut self, now_ms: u64, interval: Duration) {
        self.now_ms = Some(now_ms);
        let millis = u64::try_from(interval.as_millis()).unwrap_or(u64::MAX);
        self.refresh_interval_ms = millis;
        self.refresh_deadline_ms = Some(now_ms.saturating_add(millis));
    }

    /// Returns seconds until the next refresh, rounded up for display.
    #[must_use]
    pub fn refresh_countdown_secs(&self) -> Option<u64> {
        let now = self.now_ms?;
        let due = self.refresh_deadline_ms?;
        let remaining = due.saturating_sub(now);
        Some(remaining.saturating_add(999) / 1000)
    }

    /// Adds a typed server plan to the submit modal.
    pub fn show_submit_plan(
        &mut self,
        lines: Vec<String>,
        token: Option<String>,
        expires_at: Option<u64>,
    ) {
        self.submit_plan_lines = lines;
        self.submit_plan_token.clone_from(&token);
        self.submit_plan_expires_at = expires_at;
        self.confirmation = Some(ConfirmationMeta {
            plan_token: token,
            expires_at,
            action: Some("submit".to_owned()),
        });
    }

    /// Retains the canonical request that a typed plan authorizes.
    pub fn set_pending_plan(&mut self, plan: PendingPlan) {
        self.pending_plan = Some(plan);
    }

    /// Takes a retained submit request, when the pending plan has that kind.
    pub fn take_pending_submit(&mut self) -> Option<SubmitRequest> {
        match self.pending_plan.take() {
            Some(PendingPlan::Submit(request)) => Some(request),
            Some(other) => {
                self.pending_plan = Some(other);
                None
            }
            None => None,
        }
    }

    /// Takes a retained resume request, when the pending plan has that kind.
    pub fn take_pending_resume(&mut self) -> Option<ResumeRequest> {
        match self.pending_plan.take() {
            Some(PendingPlan::Resume(request)) => Some(request),
            Some(other) => {
                self.pending_plan = Some(other);
                None
            }
            None => None,
        }
    }

    /// Takes a retained sync request, when the pending plan has that kind.
    pub fn take_pending_sync(&mut self) -> Option<SyncRequest> {
        match self.pending_plan.take() {
            Some(PendingPlan::Sync(request)) => Some(request),
            Some(other) => {
                self.pending_plan = Some(other);
                None
            }
            None => None,
        }
    }

    /// Takes a retained cancellation request, when the pending plan has that kind.
    pub fn take_pending_cancel(&mut self) -> Option<CancelRequest> {
        match self.pending_plan.take() {
            Some(PendingPlan::Cancel(request)) => Some(request),
            Some(other) => {
                self.pending_plan = Some(other);
                None
            }
            None => None,
        }
    }

    /// Takes a retained wake request, when the pending plan has that kind.
    pub fn take_pending_wake(&mut self) -> Option<WakeRequest> {
        match self.pending_plan.take() {
            Some(PendingPlan::Wake(request)) => Some(request),
            Some(other) => {
                self.pending_plan = Some(other);
                None
            }
            None => None,
        }
    }

    /// Takes a retained watch request, when the pending plan has that kind.
    pub fn take_pending_watch(&mut self) -> Option<WatchStartRequest> {
        match self.pending_plan.take() {
            Some(PendingPlan::Watch(request)) => Some(request),
            Some(other) => {
                self.pending_plan = Some(other);
                None
            }
            None => None,
        }
    }

    /// Installs a confirmation returned by a typed backend.
    pub fn show_confirmation(
        &mut self,
        plan: String,
        then: Effect,
        plan_token: Option<String>,
        expires_at: Option<u64>,
        action: Option<String>,
    ) {
        self.confirmation_scroll = 0;
        // Whatever was being waited for ("asking for a wake plan") has come.
        if self.failure.is_none() {
            self.status.clear();
        }
        self.overlay = Overlay::Confirm {
            plan,
            then: Box::new(then),
        };
        self.confirmation = Some(ConfirmationMeta {
            plan_token,
            expires_at,
            action,
        });
    }

    fn clear_confirmation(&mut self) {
        self.overlay = Overlay::None;
        self.confirmation = None;
        self.confirmation_scroll = 0;
        self.pending_plan = None;
        self.submit_plan_lines.clear();
        self.submit_plan_token = None;
        self.submit_plan_expires_at = None;
    }

    /// Takes the plan shown by the confirmation, including non-submit plans.
    fn take_confirmation_plan_revoke(&mut self) -> Effect {
        let token = self
            .confirmation
            .as_ref()
            .and_then(|confirmation| confirmation.plan_token.clone())
            .or_else(|| self.submit_plan_token.clone());
        self.submit_plan_token = None;
        token.map_or(Effect::None, |token| Effect::RevokePlan { token })
    }

    /// Dismisses the modal while retaining its canonical request for the
    /// executor that is about to send the approved effect.
    fn dismiss_confirmation(&mut self) {
        self.overlay = Overlay::None;
        self.confirmation = None;
        self.confirmation_scroll = 0;
    }

    /// Whether the visible confirmation is past its server-issued lifetime.
    ///
    /// Browser adapters use this before dispatching a key so every retained
    /// private copy is cleared even when the key itself would otherwise look
    /// like an approval or a scroll command.
    #[must_use]
    pub fn confirmation_expired(&self) -> bool {
        self.confirmation
            .as_ref()
            .and_then(|meta| meta.expires_at)
            .zip(self.now_ms)
            .is_some_and(|(expires, now)| now / 1000 >= expires)
    }

    /// The job under the cursor.
    #[must_use]
    pub fn selected_job(&self) -> Option<&JobRow> {
        self.visible_jobs().get(self.job_cursor).copied()
    }

    /// The host under the cursor, in the fleet view.
    #[must_use]
    pub fn selected_host(&self) -> Option<&HostSample> {
        self.visible_hosts().get(self.host_cursor).copied()
    }

    /// The session under the cursor.
    #[must_use]
    pub fn selected_session(&self) -> Option<&SessionRow> {
        self.visible_sessions().get(self.session_cursor).copied()
    }

    /// The sync profile under the cursor.
    #[must_use]
    pub fn selected_profile(&self) -> Option<&SyncRow> {
        self.profiles.get(self.profile_cursor)
    }

    /// The hosts the filter leaves visible.
    #[must_use]
    pub fn visible_hosts(&self) -> Vec<&HostSample> {
        let mut rows: Vec<&HostSample> = self
            .hosts
            .iter()
            .filter(|h| !self.gpus_only || !h.gpus.is_empty())
            .filter(|h| self.matches(&h.host))
            .collect();
        // Sorting is a local view choice, never a re-read: an operator sorting
        // by load must not cause a fan-out.
        match self.sort_by {
            1 => rows.sort_by_key(|h| (h.reachable, h.host.clone())),
            2 => rows.sort_by(|a, b| {
                let load = |h: &HostSample| h.load.map_or(0.0, |l| l[0]);
                load(b).total_cmp(&load(a))
            }),
            3 => rows.sort_by_key(|h| Reverse(h.gpus.len())),
            _ => rows.sort_by(|a, b| a.host.cmp(&b.host)),
        }
        rows
    }

    /// The jobs the filter leaves visible.
    #[must_use]
    pub fn visible_jobs(&self) -> Vec<&JobRow> {
        // No local "is it finished" filter: `a` changes what the *backend* is
        // asked for, because a job that has finished has left the active index
        // and hiding it here would mean the table quietly disagreed with what
        // was fetched.
        self.jobs
            .iter()
            .filter(|j| {
                self.matches(&j.id)
                    || self.matches(&j.host)
                    || j.tag.as_deref().is_some_and(|t| self.matches(t))
                    || j.manifest.as_deref().is_some_and(|m| self.matches(m))
                    || j.gang.as_deref().is_some_and(|gang| self.matches(gang))
                    || self.matches(&j.status.to_string())
            })
            .collect()
    }

    /// The sessions the filter leaves visible.
    #[must_use]
    pub fn visible_sessions(&self) -> Vec<&SessionRow> {
        self.sessions
            .iter()
            .filter(|s| self.matches(&s.host) || self.matches(&s.name))
            .collect()
    }

    /// Whether a string passes the current filter.
    fn matches(&self, text: &str) -> bool {
        self.filter.is_empty() || text.to_lowercase().contains(&self.filter.to_lowercase())
    }

    /// Applies a key press, returning what the event loop should do.
    ///
    /// A confirmation is kept here rather than handed out: the modal is state,
    /// and a state machine that returned "please ask" without recording that it
    /// had asked would depend on the event loop to close the loop — so a test
    /// driving keys alone would see the next keystroke fall through to the view
    /// underneath. `y` is what turns it back into an effect.
    pub fn on_key(&mut self, key: Key) -> Effect {
        self.alarm = false;
        // A key press is the acknowledgement a kept failure waits for.
        self.failure = None;
        // Only an immediately repeated `q` confirms a quit; anything else
        // pressed in between takes the warning back.
        let quit_armed = mem::take(&mut self.quit_armed);
        if quit_armed && key != Key::Char('q') {
            // The warning is taken back, so its sentence goes too.
            self.status.clear();
        }
        let effect = match self.dispatch(key, quit_armed) {
            Effect::Confirm { plan, then } => {
                self.confirmation = None;
                self.confirmation_scroll = 0;
                self.overlay = Overlay::Confirm { plan, then };
                Effect::None
            }
            other => other,
        };
        self.observe_selection();
        effect
    }

    fn dispatch(&mut self, key: Key, quit_armed: bool) -> Effect {
        // A text field owns every printable key while it has focus, and nothing
        // else does. This is the one place that decides it.
        if self.input.is_some() {
            return self.type_into_field(key);
        }
        if !matches!(self.overlay, Overlay::None) {
            return self.overlay_key(key);
        }
        match key {
            Key::Char('q') if self.face == Face::Browser => {
                self.fail(if self.mutation_in_flight() {
                    BROWSER_QUIT_IN_FLIGHT
                } else {
                    BROWSER_QUIT
                });
                Effect::None
            }
            Key::Char('q') => {
                if self.mutation_in_flight() && !quit_armed {
                    self.quit_armed = true;
                    self.fail(
                        "an action is still running: q again quits and leaves its outcome \
                         unknown; ctrl-c abandons it and stays",
                    );
                    return Effect::None;
                }
                self.quit_abandoned = self.mutation_in_flight();
                self.quit = true;
                Effect::Quit
            }
            Key::Esc => {
                // Esc clears and closes; it never quits. Quitting on Esc made
                // "close the overlay, then press Esc once more to be sure" a
                // way out of the cockpit, because the first Esc closed the
                // overlay and the second found nothing left to close.
                if self.filter.is_empty() {
                    match self.face {
                        Face::Terminal => "nothing to close — q quits",
                        Face::Browser => "nothing to close",
                    }
                    .clone_into(&mut self.status);
                    return Effect::None;
                }
                self.filter.clear();
                self.clamp_cursors();
                Effect::None
            }
            Key::Char('?') => {
                self.help_scroll = 0;
                self.overlay = Overlay::Help;
                Effect::None
            }
            // Only the tables that have rows to hide take a filter. On Run,
            // Sync and Config `/` used to open a field that filtered nothing
            // and said so nowhere.
            Key::Char('/') if matches!(self.view, View::Run | View::Sync | View::Config) => {
                Effect::None
            }
            Key::Char('/') => {
                self.input = Some(Input {
                    kind: if self.view == View::Logs {
                        InputKind::LogSearch
                    } else {
                        InputKind::Filter
                    },
                    buffer: String::new(),
                });
                Effect::None
            }
            Key::Char(':') => {
                self.input = Some(Input {
                    kind: InputKind::Command,
                    buffer: String::new(),
                });
                Effect::None
            }
            Key::Char('y') => match self.yankable() {
                Some(text) => {
                    self.status = format!("copied {text}");
                    Effect::Yank(text)
                }
                None => Effect::None,
            },
            Key::Tab => self.switch_view(self.view.next()),
            Key::BackTab => self.switch_view(self.view.previous()),
            Key::Char(digit @ '1'..='7') => {
                let index = digit as usize - '1' as usize;
                self.switch_view(View::ALL[index])
            }
            Key::Down | Key::Char('j') => {
                self.move_cursor(1);
                Effect::None
            }
            Key::Up | Key::Char('k') => {
                self.move_cursor(-1);
                Effect::None
            }
            Key::Char('r') if self.view == View::Sync && self.watch_operation.is_none() => {
                // Said rather than silently ignored: `r` is listed on every
                // view, and on this one there is nothing behind it to re-read.
                "sync profiles are read from the configuration at start; nothing to re-read"
                    .clone_into(&mut self.status);
                Effect::None
            }
            Key::Char('r') => self.on_enter_view(),
            Key::Enter => self.on_enter(),
            _ => self.view_key(key),
        }
    }

    /// The per-view bindings, reached only when no field and no overlay has
    /// focus.
    fn view_key(&mut self, key: Key) -> Effect {
        match self.view {
            View::Fleet => self.fleet_key(key),
            View::Jobs => self.jobs_key(key),
            View::Logs => self.logs_key(key),
            View::Run => self.run_key(key),
            View::Sync => self.sync_key(key),
            View::Sessions => self.sessions_key(key),
            View::Config => self.config_key(key),
        }
    }

    fn fleet_key(&mut self, key: Key) -> Effect {
        match key {
            // `s` only on a host that answered: handing the terminal to an ssh
            // that is about to time out is a worse answer than a status line
            // saying the host is down.
            Key::Char('s') => match self.selected_host() {
                Some(host) if host.reachable => Effect::Exec {
                    what: ExecTarget::Shell {
                        host: host.host.clone(),
                    },
                    how: self.placement,
                },
                Some(host) => {
                    self.status = format!("{} is unreachable", host.host);
                    Effect::None
                }
                None => Effect::None,
            },
            Key::Char('S') => {
                let Some(host) = self.selected_host().map(|h| h.host.clone()) else {
                    return Effect::None;
                };
                self.filter = host;
                self.view = View::Sessions;
                self.session_cursor = 0;
                Effect::RefreshSessions
            }
            Key::Char('x') => {
                let Some(host) = self.selected_host().map(|h| h.host.clone()) else {
                    return Effect::None;
                };
                self.run_hosts = host;
                self.view = View::Run;
                self.run_field = RunField::Command;
                "host set pre-filled; i to type, enter to run".clone_into(&mut self.status);
                Effect::None
            }
            Key::Char('p') => match self.selected_host() {
                Some(host) => Effect::Ping {
                    host: host.host.clone(),
                },
                None => Effect::None,
            },
            Key::Char('g') => {
                self.gpus_only = !self.gpus_only;
                self.clamp_cursors();
                if self.gpus_only {
                    "GPU hosts only"
                } else {
                    "every host"
                }
                .clone_into(&mut self.status);
                Effect::None
            }
            Key::Char('f') => {
                self.show_free = !self.show_free;
                if self.show_free {
                    Effect::FreeSlots
                } else {
                    Effect::None
                }
            }
            Key::Char('o') => {
                self.sort_by = (self.sort_by + 1) % 4;
                Effect::None
            }
            Key::Char('u') => {
                self.fleet_unfolded = !self.fleet_unfolded;
                if self.fleet_unfolded {
                    "fleet rows unfolded"
                } else {
                    "identical fleet rows folded"
                }
                .clone_into(&mut self.status);
                Effect::None
            }
            // Confirmed whatever the count, as `c` is: a key pressed
            // on the wrong row must not put a packet on the wire. The
            // confirmation is the backend's plan rather than a sentence made
            // up here: the executor sends this first as a plan request, so a
            // host without a `mac` is refused before anything asks "wake it?",
            // and the plan names the concrete host even under a folded row.
            Key::Char('W') => match self.selected_host().map(|h| h.host.clone()) {
                Some(host) => {
                    self.pending_plan = None;
                    self.status = format!("asking for a wake plan for {host}");
                    Effect::Wake { host }
                }
                None => Effect::None,
            },
            Key::Char('i') => Effect::IdleGpus,
            _ => Effect::None,
        }
    }

    fn jobs_key(&mut self, key: Key) -> Effect {
        match key {
            Key::Char('d') => match self.selected_job() {
                Some(job) => Effect::JobDetail {
                    job: job.id.clone(),
                },
                None => Effect::None,
            },
            // Confirm on any count, unlike the other verbs. MCP autoconfirms a
            // single-host cancel and is right to: a tool call is a deliberate
            // act. A `c` pressed in the wrong view is not, and a table row is a
            // far cheaper thing to hit by accident than a tool invocation.
            Key::Char('c') => match self.selected_job() {
                Some(job) => Effect::Confirm {
                    plan: format!("cancel {} on {}", job.id, job.host),
                    then: Box::new(Effect::Cancel {
                        job: job.id.clone(),
                    }),
                },
                None => Effect::None,
            },
            Key::Char('w') => {
                let Some(job) = self.selected_job() else {
                    "select a gang job to watch".clone_into(&mut self.status);
                    return Effect::None;
                };
                let Some(gang_id) = job.gang.clone() else {
                    "selected job has no gang to watch".clone_into(&mut self.status);
                    return Effect::None;
                };
                let run_id = job.run_id.clone();
                if self.watch_operation.is_some()
                    && self.watch_lifecycle.is_some_and(WatchLifecycle::attached)
                {
                    if self.watch_kind == Some(WatchKind::Gang)
                        && self.watch_gang_id.as_deref() == Some(gang_id.as_str())
                        && self.watch_run_id == run_id
                    {
                        return Effect::WatchStop;
                    }
                    "another watch is active; stop it before watching this gang"
                        .clone_into(&mut self.status);
                    return Effect::None;
                }
                self.clear_watch_state();
                Effect::WatchGangStart {
                    gang_id,
                    run_id,
                    on: "@all".to_owned(),
                    plan: true,
                }
            }
            // The ledger, as a panel under the table. A toggle for the same
            // reason the self-check is one.
            Key::Char('L') => {
                if self.ledger.is_empty() {
                    Effect::Ledger
                } else {
                    self.ledger.clear();
                    Effect::None
                }
            }
            Key::Char('R') => self.resume_selected_job(),
            Key::Char('a') => {
                self.jobs_all = !self.jobs_all;
                self.clamp_cursors();
                if self.jobs_all {
                    "every job, finished ones included"
                } else {
                    "active jobs only"
                }
                .clone_into(&mut self.status);
                Effect::RefreshJobs
            }
            Key::Char('m') => {
                self.group_by_manifest = !self.group_by_manifest;
                Effect::None
            }
            Key::Char('n') => {
                self.overlay = Overlay::Submit;
                self.manifest_cursor = 0;
                self.submit_plan_lines.clear();
                self.submit_plan_token = None;
                self.submit_plan_expires_at = None;
                self.confirmation = None;
                self.pending_plan = None;
                // Refresh the audit-backed ordering while the picker opens.
                // The native file list is already present, so a history
                // failure can leave it usable; a stale history read must not
                // block the modal itself.
                Effect::History
            }
            _ => Effect::None,
        }
    }

    /// Plans a resume for the selected job's manifest and coordinated run.
    ///
    /// Keeping this action separate keeps `jobs_key` focused on dispatch while
    /// preserving the selected row's immutable target through confirmation.
    fn resume_selected_job(&mut self) -> Effect {
        let Some(job) = self.selected_job() else {
            "select a job with a manifest before resuming it".clone_into(&mut self.status);
            return Effect::None;
        };
        let Some(manifest) = job.manifest.clone() else {
            "this job names no manifest, so there is nothing to resume"
                .clone_into(&mut self.status);
            return Effect::None;
        };
        let Some(run_id) = job.run_id.clone() else {
            "selected job has no coordinated run ID; choose a coordinated run explicitly before resuming"
                .clone_into(&mut self.status);
            return Effect::None;
        };
        let plan = format!("resume manifest {manifest} run {run_id}: place whatever is left");
        Effect::Confirm {
            plan,
            then: Box::new(Effect::Resume {
                manifest,
                run_id: Some(run_id),
                on: None,
            }),
        }
    }

    /// Clears a watch handle and its private control identity, for logout or
    /// before a fresh plan. This does not request backend cleanup; the caller
    /// must capture the handle and request that separately when needed.
    pub fn clear_watch_state(&mut self) {
        self.watch_operation = None;
        self.watch_control_id = None;
        self.watch_kind = None;
        self.watch_gang_id = None;
        self.watch_run_id = None;
        self.watch_lifecycle = None;
        self.watch_summary = None;
        self.watch_events.clear();
        self.watch_dropped_events = 0;
    }

    fn logs_key(&mut self, key: Key) -> Effect {
        match key {
            // `less`'s useful navigation is line based here. Search moves to
            // the next matching source line and wraps, while g/G give an
            // explicit start/end anchor and stop follow mode.
            Key::Char('n') => self.next_log_match(1),
            Key::Char('N') => self.next_log_match(-1),
            Key::Char('g') => {
                self.follow = false;
                self.log_cursor = 0;
                "log start".clone_into(&mut self.status);
                Effect::None
            }
            Key::Char('G') => {
                self.follow = false;
                self.log_cursor = self.log_text.line_count().saturating_sub(1);
                "log end".clone_into(&mut self.status);
                Effect::None
            }
            Key::Char('f') => {
                self.follow = !self.follow;
                if self.follow {
                    self.log_cursor = self.log_text.line_count().saturating_sub(1);
                }
                if self.follow { "following" } else { "paused" }.clone_into(&mut self.status);
                Effect::None
            }
            Key::Char('e') => {
                // Two streams, never "both": stdout and stderr are captured
                // into separate files, so there is no ordering between
                // them and an interleaving would be a fiction.
                self.log_stderr = !self.log_stderr;
                self.log_text.clear();
                self.log_offset = 0;
                self.log_cursor = 0;
                if self.log_stderr { "stderr" } else { "stdout" }.clone_into(&mut self.status);
                Effect::FetchLogs
            }
            Key::Char('E') => match &self.log_job {
                Some(job) => Effect::Exec {
                    what: ExecTarget::EditLog {
                        job: job.clone(),
                        text: self.log_text.as_str().to_owned(),
                    },
                    // An editor needs a return point, so it replaces the
                    // cockpit's pane rather than appearing beside it.
                    how: Placement::InPlace,
                },
                None => Effect::None,
            },
            Key::Char('Y') => {
                if let Some(path) = &self.log_remote_path {
                    self.status = format!("copied remote path {path}");
                    Effect::Yank(path.clone())
                } else {
                    "remote log path unavailable; lowercase y copies the job id"
                        .clone_into(&mut self.status);
                    Effect::None
                }
            }
            _ => Effect::None,
        }
    }

    /// Moves to the next or previous search hit, with a visible empty-search
    /// explanation instead of treating every line as a match.
    fn next_log_match(&mut self, direction: isize) -> Effect {
        if self.log_search.is_empty() {
            "search first with /".clone_into(&mut self.status);
            return Effect::None;
        }
        let current = self.log_cursor;
        // Hits are ascending and unique, so the cursor's place among them is a
        // binary search: `Ok` when it is a hit, `Err` at the first hit after
        // it otherwise. Forward takes the first hit after the cursor, backward
        // the last one before it, and either wraps.
        let found = self.log_text.with_matches(&self.log_search, |hits| {
            if hits.is_empty() {
                return None;
            }
            let place = hits.binary_search(&current);
            let position = if direction >= 0 {
                match place {
                    Ok(at) if at + 1 < hits.len() => at + 1,
                    Err(at) if at < hits.len() => at,
                    _ => 0,
                }
            } else {
                match place {
                    Ok(at) | Err(at) if at > 0 => at - 1,
                    _ => hits.len() - 1,
                }
            };
            Some((hits[position], position, hits.len()))
        });
        let Some((next, position, total)) = found else {
            self.status = format!("no line matches {:?}", self.log_search);
            return Effect::None;
        };
        self.follow = false;
        self.log_cursor = next;
        self.status = format!("match {} of {}", position + 1, total);
        Effect::None
    }

    fn run_key(&mut self, key: Key) -> Effect {
        match key {
            Key::Char('i') => {
                self.open_field(InputKind::Run(self.run_field));
                Effect::None
            }
            Key::Char('!') => {
                let Some((host_set, command)) = self.last_run.clone() else {
                    "nothing has been run yet".clone_into(&mut self.status);
                    return Effect::None;
                };
                self.plan_run_with_options(
                    host_set,
                    command,
                    self.last_run_cwd.clone(),
                    self.last_run_env.clone(),
                )
            }
            Key::Char('D') => {
                let cursor = self.result_cursor;
                if self.diff_marks.contains(&cursor) {
                    self.diff_marks.retain(|m| *m != cursor);
                } else {
                    self.diff_marks.push(cursor);
                    // Two, because the question this answers is "why is this
                    // host different from that one".
                    if self.diff_marks.len() > 2 {
                        self.diff_marks.remove(0);
                    }
                }
                self.status = format!("{} row(s) marked for diff", self.diff_marks.len());
                Effect::None
            }
            Key::Char('d') => match self.run_results.get(self.result_cursor) {
                Some(result) => {
                    let mut body = vec![
                        format!("hosts       {}", result.hosts),
                        format!(
                            "exit        {}",
                            result
                                .exit
                                .map_or_else(|| "-".to_owned(), |exit| exit.to_string())
                        ),
                    ];
                    if let Some(outcome) = self.row_outcome(result) {
                        body.push(format!("status      {}", status_word(outcome.status)));
                        if let Some(error) = &outcome.error {
                            body.push(format!("reason      {error}"));
                        }
                    }
                    body.push(String::new());
                    body.push(result.output.clone());
                    self.overlay = Overlay::Detail {
                        title: "run result".to_owned(),
                        body,
                    };
                    Effect::None
                }
                None => Effect::None,
            },
            Key::Char('o') => {
                if let Some(result) = self.run_results.get(self.result_cursor) {
                    Effect::Exec {
                        what: ExecTarget::EditOutput {
                            hosts: result.hosts.clone(),
                            text: result.output.clone(),
                        },
                        how: Placement::InPlace,
                    }
                } else {
                    "no result selected".clone_into(&mut self.status);
                    Effect::None
                }
            }
            _ => Effect::None,
        }
    }

    fn sync_key(&mut self, key: Key) -> Effect {
        match key {
            Key::Char('w') => match self.selected_profile().map(|p| p.name.clone()) {
                Some(name) => {
                    if self.watch_operation.is_some()
                        && self.watch_lifecycle.is_some_and(|lifecycle| {
                            matches!(
                                lifecycle,
                                WatchLifecycle::Starting
                                    | WatchLifecycle::Running
                                    | WatchLifecycle::Stopping
                            )
                        })
                    {
                        Effect::WatchStop
                    } else {
                        // A terminal operation is retained for status until a
                        // new start. Clear its control handle before minting a
                        // fresh caller identity so a completed watch cannot be
                        // accidentally revived by a retry.
                        self.clear_watch_state();
                        Effect::WatchStart {
                            profile: name,
                            on: self.sync_on.clone(),
                            plan: true,
                        }
                    }
                }
                None => Effect::None,
            },
            Key::Char('o') => {
                self.open_field(InputKind::SyncOn);
                Effect::None
            }
            Key::Char('d') => {
                let Some(profile) = self.selected_profile().map(|p| p.name.clone()) else {
                    return Effect::None;
                };
                let Some(answer) = self.sync_results.get(&profile) else {
                    self.status = format!("{profile} has not been run in this cockpit yet");
                    return Effect::None;
                };
                let mut body = vec![
                    format!("profile     {}", answer.profile),
                    format!("direction   {}", answer.direction),
                    format!(
                        "outcome     {}/{} host(s) ok, {} failed",
                        answer.summary.ok, answer.summary.total, answer.summary.failed
                    ),
                    String::new(),
                ];
                for result in &answer.results {
                    let files = result
                        .files
                        .map_or_else(String::new, |files| format!(", {files} file(s)"));
                    let cut = if result.truncated {
                        ", output truncated"
                    } else {
                        ""
                    };
                    body.push(format!(
                        "{:<16} {} (rsync exit {}){files}{cut}",
                        result.host,
                        if result.ok { "ok" } else { "failed" },
                        result.exit
                    ));
                }
                self.overlay = Overlay::Detail {
                    title: format!("last sync of {profile}"),
                    body,
                };
                Effect::None
            }
            _ => Effect::None,
        }
    }

    fn sessions_key(&mut self, key: Key) -> Effect {
        match key {
            Key::Char('d') => match self.selected_session() {
                Some(session) => {
                    self.overlay = Overlay::Detail {
                        title: format!("{}/{}", session.host, session.name),
                        body: vec![
                            format!("host        {}", session.host),
                            format!("session     {}", session.name),
                            format!("backend     {}", session.backend),
                            format!(
                                "state       {}",
                                if session.exited { "exited" } else { "live" }
                            ),
                            if session.exited {
                                "attach      unavailable: session has exited".to_owned()
                            } else {
                                "attach      a opens the native terminal seam".to_owned()
                            },
                        ],
                    };
                    Effect::None
                }
                None => Effect::None,
            },
            Key::Char('a') => match self.selected_session() {
                Some(session) if session.exited => {
                    self.status =
                        format!("{} has exited; there is nothing to attach to", session.name);
                    Effect::None
                }
                Some(session) => Effect::Exec {
                    what: ExecTarget::Attach {
                        host: session.host.clone(),
                        session: session.name.clone(),
                        backend: session.backend.clone(),
                    },
                    how: self.placement,
                },
                None => Effect::None,
            },
            Key::Char('w') => {
                self.repeek = !self.repeek;
                if self.repeek {
                    "re-peeking on the refresh interval"
                } else {
                    "paused"
                }
                .clone_into(&mut self.status);
                Effect::None
            }
            _ => Effect::None,
        }
    }

    fn config_key(&mut self, key: Key) -> Effect {
        match key {
            Key::Char('h') => {
                self.config_pane = 0;
                self.config_cursor = 0;
                Effect::None
            }
            Key::Char('s') => {
                self.config_pane = 1;
                self.config_cursor = 0;
                Effect::None
            }
            Key::Char('p') => {
                self.config_pane = 2;
                self.config_cursor = 0;
                Effect::Plans
            }
            Key::Char('n') => {
                self.config_pane = 3;
                self.config_cursor = 0;
                Effect::None
            }
            Key::Char('e') => Effect::Exec {
                what: ExecTarget::EditConfig,
                how: Placement::InPlace,
            },
            // `doctor`'s report, under whichever table is showing. A toggle,
            // because it is a panel and not a pane: the answer is read once
            // and then wants its rows back.
            Key::Char('d') => {
                if self.checks.is_empty() {
                    Effect::Checks
                } else {
                    self.checks.clear();
                    Effect::None
                }
            }
            Key::Char('x') if self.config_pane == 2 => {
                match self.config_plans.get(self.config_cursor) {
                    Some(plan) => Effect::RevokePlan {
                        token: plan.token.clone(),
                    },
                    None => Effect::None,
                }
            }
            Key::Char('x') => {
                "x revokes a plan token: p shows the plans pane first".clone_into(&mut self.status);
                Effect::None
            }
            _ => Effect::None,
        }
    }

    /// A key while an overlay is up.
    fn overlay_key(&mut self, key: Key) -> Effect {
        if self.confirmation_expired() {
            let revoke = self.take_confirmation_plan_revoke();
            self.clear_confirmation();
            "confirmation expired — request a fresh plan".clone_into(&mut self.status);
            return revoke;
        }
        match &self.overlay {
            Overlay::Confirm { then, .. } => match key {
                Key::Char('y') => {
                    let effect = (**then).clone();
                    self.dismiss_confirmation();
                    // Only a run takes the one-shot. Setting it for every
                    // confirmation left it armed after a confirmed cancel or
                    // sync, and the next wide run went without asking — the
                    // rail removed by a keystroke on a different view.
                    self.confirmed = matches!(effect, Effect::Run { .. });
                    effect
                }
                _ => self.scroll_or_decline_confirmation(key),
            },
            Overlay::Submit => self.submit_key(key),
            Overlay::Help | Overlay::Detail { .. } => self.scroll_or_close_overlay(key),
            Overlay::None => Effect::None,
        }
    }

    /// A key other than `y` while a confirmation is up: scroll it or decline.
    fn scroll_or_decline_confirmation(&mut self, key: Key) -> Effect {
        match key {
            Key::Up | Key::Char('k') => {
                self.confirmation_scroll = self.confirmation_scroll.saturating_sub(1);
                Effect::None
            }
            Key::Down | Key::Char('j') => {
                self.confirmation_scroll = self.confirmation_scroll.saturating_add(1);
                Effect::None
            }
            // Page movement keeps a long Run preview reviewable on a
            // short terminal without making the approval modal depend
            // on the renderer's current dimensions.
            Key::Char('u') => {
                self.confirmation_scroll = self.confirmation_scroll.saturating_sub(8);
                Effect::None
            }
            Key::Char('d') => {
                self.confirmation_scroll = self.confirmation_scroll.saturating_add(8);
                Effect::None
            }
            // Anything that is not `y` or an explicit scroll command is
            // a no. A modal where several keys mean yes is a modal
            // that gets dismissed by accident.
            //
            // A no also revokes the plan on screen: its token would
            // otherwise stay spendable until it expired, an approval
            // the operator just declined. The token is the one shown
            // with this overlay, so no other plan can be revoked.
            _ => {
                let token = self
                    .confirmation
                    .as_ref()
                    .and_then(|confirmation| confirmation.plan_token.clone());
                self.clear_confirmation();
                "cancelled".clone_into(&mut self.status);
                token.map_or(Effect::None, |token| Effect::RevokePlan { token })
            }
        }
    }

    /// A key while the help or a detail overlay is up.
    ///
    /// The help and detail overlays scroll, because on a short terminal
    /// the view's own keys (or a verb list, or a peek) are the rows that
    /// did not fit. Every other key closes them and is consumed doing
    /// so: a key that closed the overlay and then also acted on the view
    /// underneath is how `?` `Esc` `Esc` used to quit.
    fn scroll_or_close_overlay(&mut self, key: Key) -> Effect {
        match key {
            Key::Down | Key::Char('j') => {
                self.help_scroll = self.help_scroll.saturating_add(1);
            }
            Key::Up | Key::Char('k') => {
                self.help_scroll = self.help_scroll.saturating_sub(1);
            }
            Key::Char('d') => self.help_scroll = self.help_scroll.saturating_add(8),
            Key::Char('u') => self.help_scroll = self.help_scroll.saturating_sub(8),
            _ => {
                self.help_scroll = 0;
                self.overlay = if mem::take(&mut self.help_returns_to_submit) {
                    Overlay::Submit
                } else {
                    Overlay::None
                };
            }
        }
        Effect::None
    }

    fn submit_key(&mut self, key: Key) -> Effect {
        self.submit_key_overlay(key)
            .or_else(|| self.submit_key_navigation(key))
            .or_else(|| self.submit_key_form(key))
            .or_else(|| self.submit_key_options(key))
            .or_else(|| self.submit_key_edit_manifest(key))
            .or_else(|| self.submit_key_execute(key))
            .unwrap_or(Effect::None)
    }

    /// Handles help and dismissal keys in the submit modal.
    fn submit_key_overlay(&mut self, key: Key) -> Option<Effect> {
        match key {
            Key::Char('?') => {
                self.help_scroll = 0;
                self.help_returns_to_submit = true;
                self.overlay = Overlay::Help;
                Some(Effect::None)
            }
            Key::Esc | Key::Char('q') => {
                // Closing the picker also abandons the canonical request and
                // token that a previous preview retained. Keeping either one
                // would let a later Enter consume approval for a manifest the
                // operator no longer has on screen.
                let revoke = self.take_submit_plan_revoke();
                self.clear_confirmation();
                Some(revoke)
            }
            _ => None,
        }
    }

    /// Moves the selected manifest in the submit modal.
    fn submit_key_navigation(&mut self, key: Key) -> Option<Effect> {
        match key {
            Key::Down | Key::Char('j') => {
                let len = self.manifests.len();
                if len > 0 {
                    let cursor = (self.manifest_cursor + 1).min(len - 1);
                    if cursor != self.manifest_cursor {
                        self.manifest_cursor = cursor;
                        return Some(self.invalidate_submit_plan());
                    }
                }
                Some(Effect::None)
            }
            Key::Up | Key::Char('k') => {
                let cursor = self.manifest_cursor.saturating_sub(1);
                if cursor != self.manifest_cursor {
                    self.manifest_cursor = cursor;
                    return Some(self.invalidate_submit_plan());
                }
                Some(Effect::None)
            }
            _ => None,
        }
    }

    /// Opens the submit token or inline manifest field.
    fn submit_key_form(&mut self, key: Key) -> Option<Effect> {
        match key {
            Key::Char('t') => {
                self.open_field(InputKind::SubmitToken);
                Some(Effect::None)
            }
            Key::Char('i') if self.submit_text_mode => {
                self.open_field(InputKind::SubmitText);
                Some(Effect::None)
            }
            _ => None,
        }
    }

    /// Toggles inline manifest and drain options.
    fn submit_key_options(&mut self, key: Key) -> Option<Effect> {
        match key {
            Key::Char('m') => {
                self.submit_text_mode = !self.submit_text_mode;
                self.submit_token.clear();
                let revoke = self.invalidate_submit_plan();
                if self.submit_text_mode {
                    "inline manifest mode; i to edit TOML"
                } else {
                    "file manifest mode; choose a configured file"
                }
                .clone_into(&mut self.status);
                Some(revoke)
            }
            Key::Char('d') => {
                self.submit_drain = !self.submit_drain;
                let revoke = self.invalidate_submit_plan();
                if self.submit_drain {
                    "submit drain enabled; backend must keep the operation attached"
                } else {
                    "submit drain disabled"
                }
                .clone_into(&mut self.status);
                Some(revoke)
            }
            _ => None,
        }
    }

    /// Opens the selected manifest in the configured editor.
    fn submit_key_edit_manifest(&mut self, key: Key) -> Option<Effect> {
        if key != Key::Char('e') {
            return None;
        }
        Some(match self.manifests.get(self.manifest_cursor) {
            Some(path) => Effect::Exec {
                what: ExecTarget::EditManifest { path: path.clone() },
                how: Placement::InPlace,
            },
            None => Effect::None,
        })
    }

    /// Plans or requests submission after Enter.
    fn submit_key_execute(&mut self, key: Key) -> Option<Effect> {
        match key {
            Key::Char('p') => Some(self.submit_effect(SubmitMode::Plan)),
            Key::Enter => {
                let effect = self.submit_effect(SubmitMode::Execute);
                Some(match effect {
                    Effect::None => Effect::None,
                    other => Effect::Confirm {
                        plan: format!(
                            "submit {} with token {}\n\ny asks the backend for its plan; \
                             y again on that plan queues the jobs",
                            if self.submit_text_mode {
                                "inline manifest"
                            } else {
                                self.manifests
                                    .get(self.manifest_cursor)
                                    .map_or("?", String::as_str)
                            },
                            self.submit_token
                        ),
                        then: Box::new(other),
                    },
                })
            }
            _ => None,
        }
    }

    /// Builds the `Effect::Submit` or reports missing manifest state for the submit modal.
    fn submit_effect(&mut self, mode: SubmitMode) -> Effect {
        let manifest = if self.submit_text_mode {
            if self.submit_text.trim().is_empty() {
                "inline manifest is empty — i to edit it".clone_into(&mut self.status);
                return Effect::None;
            }
            self.submit_text.clone()
        } else {
            let Some(manifest) = self.manifests.get(self.manifest_cursor).cloned() else {
                "no manifest selected".clone_into(&mut self.status);
                return Effect::None;
            };
            manifest
        };
        if self.submit_token.is_empty() {
            self.submit_token = self.default_token(&manifest);
        }
        Effect::Submit {
            manifest,
            token: self.submit_token.clone(),
            on: None,
            plan: matches!(mode, SubmitMode::Plan),
        }
    }

    /// Drops a submit preview whenever a request input changes.
    ///
    /// The server token authorises the exact manifest, host selection and
    /// drain choice that produced it. Keeping a preview after a picker move or
    /// option edit would make the modal look current while `y` spent approval
    /// for a different request.
    fn take_submit_plan_revoke(&mut self) -> Effect {
        self.submit_plan_token
            .take()
            .map_or(Effect::None, |token| Effect::RevokePlan { token })
    }

    fn invalidate_submit_plan(&mut self) -> Effect {
        let revoke = self.take_submit_plan_revoke();
        self.submit_plan_lines.clear();
        self.submit_plan_expires_at = None;
        self.confirmation = None;
        self.pending_plan = None;
        revoke
    }

    /// The token a submit gets unless it is edited.
    ///
    /// `<manifest>-<cockpit session nonce>`. Within one cockpit session a retry
    /// after a dropped connection is therefore the same submission; a
    /// new cockpit, or a deliberate edit, is a new one. A content hash alone
    /// would be wrong the other way — the same sweep re-run tomorrow would be
    /// refused as a duplicate — which is the same trap the provisioning
    /// workflow met from the other side and answered with an active-job check
    /// rather than a token that never changes.
    fn default_token(&self, manifest: &str) -> String {
        if self.submit_text_mode {
            use std::hash::{Hash, Hasher};
            let mut hasher = DefaultHasher::new();
            manifest.hash(&mut hasher);
            return format!("inline-{:016x}-{}", hasher.finish(), self.session_nonce);
        }
        let stem = manifest.rsplit('/').next().unwrap_or(manifest);
        format!("{stem}-{}", self.session_nonce)
    }

    fn open_field(&mut self, kind: InputKind) {
        let buffer = match &kind {
            InputKind::Run(RunField::Hosts) => self.run_hosts.clone(),
            InputKind::Run(RunField::Command) => self.run_command.clone(),
            InputKind::Run(RunField::Cwd) => self.run_cwd.clone(),
            InputKind::Run(RunField::Env) => self.run_env.clone(),
            InputKind::SyncOn => self.sync_on.clone().unwrap_or_default(),
            InputKind::SubmitToken => self.submit_token.clone(),
            InputKind::SubmitText => self.submit_text.clone(),
            _ => String::new(),
        };
        // The status line's prompt already says how to leave the field (and,
        // for inline TOML, that Enter is a newline); repeating it here made
        // the same sentence appear twice on one line.
        self.status.clear();
        self.input = Some(Input { kind, buffer });
    }

    fn type_into_field(&mut self, key: Key) -> Effect {
        if key == Key::Tab {
            let kind = self.input.as_ref().map(|input| input.kind.clone());
            if matches!(kind, Some(InputKind::Run(RunField::Hosts))) && self.complete_run_hosts() {
                return Effect::None;
            }
            if matches!(kind, Some(InputKind::Command)) {
                self.complete_verb();
                return Effect::None;
            }
        }
        // Inline TOML is multi-line by nature (`[[job]]` tables), so Enter is
        // a newline there and Esc is how the field is left — the text is
        // already committed as it is typed. A modifier chord for the newline
        // (Alt-Enter, Ctrl-J) was the alternative, and the worse one: the
        // cockpit's key vocabulary carries no modifiers so the terminal and
        // browser builds stay identical, several terminals swallow Alt-Enter,
        // and Ctrl-J *is* Enter on a terminal not in raw mode.
        if key == Key::Enter
            && matches!(
                self.input.as_ref().map(|input| &input.kind),
                Some(InputKind::SubmitText)
            )
        {
            if let Some(input) = self.input.as_mut() {
                input.buffer.push('\n');
            }
            return self.commit_live();
        }
        let Some(input) = self.input.as_mut() else {
            return Effect::None;
        };
        match key {
            Key::Esc => {
                self.input = None;
                self.history_cursor = None;
                "field left — ? for the bindings".clone_into(&mut self.status);
                Effect::None
            }
            Key::Char(c) => {
                if matches!(&input.kind, InputKind::Run(RunField::Hosts)) && input.buffer == "@all"
                {
                    input.buffer.clear();
                }
                input.buffer.push(c);
                self.commit_live()
            }
            Key::Backspace => {
                input.buffer.pop();
                self.commit_live()
            }
            Key::Up => self.recall(-1),
            Key::Down => self.recall(1),
            Key::Tab => {
                // In a Run field, Tab moves to the next field rather than the
                // next view: inside a form, the form's meaning wins.
                if let InputKind::Run(field) = input.kind.clone() {
                    self.commit_field();
                    self.run_field = field.next();
                    self.open_field(InputKind::Run(self.run_field));
                }
                Effect::None
            }
            Key::Enter => self.commit_field(),
            // Shift-Tab is the only key left, and inside a field it means
            // nothing: the fields have an order and `Tab` walks it.
            Key::BackTab => Effect::None,
        }
    }

    /// Completes the verb on the `:` line from [`COMMAND_VERBS`].
    ///
    /// A unique prefix is completed in place; several are listed on the status
    /// line; none says what the line accepts, which is the question a Tab on a
    /// command line is really asking.
    fn complete_verb(&mut self) {
        let Some(input) = self.input.as_mut() else {
            return;
        };
        if input.buffer.contains(char::is_whitespace) {
            "tab completes the verb only".clone_into(&mut self.status);
            return;
        }
        let prefix = input.buffer.clone();
        let matches: Vec<&str> = COMMAND_VERBS
            .iter()
            .map(|(verb, _)| *verb)
            .filter(|verb| verb.starts_with(prefix.as_str()))
            .collect();
        match matches.as_slice() {
            [] => {
                self.status = format!("no verb starts with {prefix:?}; :help lists them");
            }
            [only] => {
                input.buffer = format!("{only} ");
            }
            several => self.status = format!("verbs: {}", several.join(" ")),
        }
    }

    /// Completes one host-set token from the inventory vocabulary already held
    /// by the Config view. A unique match is accepted in place; multiple
    /// matches stay in the field and are listed on the status line so the
    /// operator can type another character before leaving the form.
    fn complete_run_hosts(&mut self) -> bool {
        let Some(input) = self.input.as_ref() else {
            return false;
        };
        if !matches!(&input.kind, InputKind::Run(RunField::Hosts)) {
            return false;
        }
        let buffer = input.buffer.clone();
        // Past the whole separator: Unicode whitespace such as an em space is
        // more than one byte, and slicing one byte past its start panicked.
        let start = buffer
            .char_indices()
            .rev()
            .find(|(_, character)| character.is_whitespace())
            .map_or(0, |(index, character)| index + character.len_utf8());
        let token = &buffer[start..];
        if !matches!(token.as_bytes().first(), Some(b'@' | b'%')) {
            return false;
        }
        let candidates: Vec<&str> = self
            .config_sets
            .iter()
            .map(|set| set.name.as_str())
            .filter(|name| name.starts_with(token))
            .collect();
        match candidates.as_slice() {
            [only] if *only != token => {
                if let Some(input) = self.input.as_mut() {
                    input.buffer = format!("{}{}", &buffer[..start], only);
                }
                self.status = format!("completed host set {only}");
                true
            }
            [] | [_] => false,
            many => {
                self.status = format!("matches: {}", many.join(" "));
                true
            }
        }
    }

    /// Applies a filter or a log search while it is being typed.
    fn commit_live(&mut self) -> Effect {
        let Some(input) = &self.input else {
            return Effect::None;
        };
        match &input.kind {
            InputKind::Filter => {
                self.filter.clone_from(&input.buffer);
                self.clamp_cursors();
            }
            InputKind::LogSearch => self.log_search.clone_from(&input.buffer),
            InputKind::SubmitText => {
                self.submit_text.clone_from(&input.buffer);
                self.submit_token.clear();
                return self.invalidate_submit_plan();
            }
            InputKind::SubmitToken => {
                if self.submit_token != input.buffer {
                    self.submit_token.clone_from(&input.buffer);
                    return self.invalidate_submit_plan();
                }
            }
            _ => return Effect::None,
        }
        Effect::None
    }

    /// Finishes editing a field and does whatever it was for.
    fn commit_field(&mut self) -> Effect {
        let Some(input) = self.input.take() else {
            return Effect::None;
        };
        self.history_cursor = None;
        match input.kind {
            InputKind::Filter => {
                self.filter = input.buffer;
                self.clamp_cursors();
                Effect::None
            }
            InputKind::LogSearch => {
                self.log_search = input.buffer;
                Effect::None
            }
            InputKind::Command => self.run_command_line(&input.buffer),
            InputKind::Run(field) => {
                match field {
                    RunField::Hosts => self.run_hosts = input.buffer,
                    RunField::Command => self.run_command = input.buffer,
                    RunField::Cwd => self.run_cwd = input.buffer,
                    RunField::Env => self.run_env = input.buffer,
                }
                "field left — enter to run, ? for the bindings".clone_into(&mut self.status);
                Effect::None
            }
            InputKind::SyncOn => {
                let Some(profile) = self.selected_profile().map(|p| p.name.clone()) else {
                    return Effect::None;
                };
                let on = (!input.buffer.trim().is_empty()).then(|| input.buffer.trim().to_owned());
                self.sync_on.clone_from(&on);
                Effect::Sync {
                    profile,
                    on,
                    plan: true,
                }
            }
            InputKind::SubmitToken => {
                if self.submit_token != input.buffer {
                    self.submit_token = input.buffer;
                    return self.invalidate_submit_plan();
                }
                Effect::None
            }
            InputKind::SubmitText => {
                self.submit_text = input.buffer;
                self.submit_token.clear();
                self.invalidate_submit_plan()
            }
        }
    }

    /// Walks the command history while the command field has focus.
    fn recall(&mut self, delta: isize) -> Effect {
        if !matches!(
            self.input.as_ref().map(|i| &i.kind),
            Some(InputKind::Run(RunField::Command))
        ) {
            return Effect::None;
        }
        let runs: Vec<&HistoryRow> = self
            .history
            .iter()
            .filter(|h| h.action == "run" && !h.argv.is_empty())
            .collect();
        if runs.is_empty() {
            "no history yet".clone_into(&mut self.status);
            return Effect::None;
        }
        let next = match self.history_cursor {
            None if delta < 0 => 0,
            None => return Effect::None,
            Some(current) => {
                let moved = isize::try_from(current).unwrap_or(0) - delta;
                let clamped = moved.clamp(0, isize::try_from(runs.len() - 1).unwrap_or(0));
                usize::try_from(clamped).unwrap_or(0)
            }
        };
        self.history_cursor = Some(next);
        if let Some(input) = self.input.as_mut() {
            input.buffer = runs[next].argv.join(" ");
        }
        Effect::None
    }

    /// `--on <set>` from a command line, if it was given.
    fn on_option(argv: &[String]) -> Result<Option<String>, String> {
        let mut on = None;
        let mut index = 1;
        while index < argv.len() {
            if argv[index] == "--" {
                break;
            }
            if argv[index] == "--on" {
                let Some(value) = argv.get(index + 1) else {
                    return Err("--on needs a value".to_owned());
                };
                if value.starts_with('-') {
                    return Err("--on needs a value".to_owned());
                }
                on = Some(value.clone());
                index += 2;
            } else {
                index += 1;
            }
        }
        Ok(on)
    }

    /// `--run-id <id>` from a command line, if it was given.
    fn run_id_option(argv: &[String]) -> Result<Option<String>, String> {
        let mut run_id = None;
        let mut index = 1;
        while index < argv.len() {
            if argv[index] == "--" {
                break;
            }
            if argv[index] == "--run-id" {
                let Some(value) = argv.get(index + 1) else {
                    return Err("--run-id needs a value".to_owned());
                };
                if value.starts_with('-') || value.is_empty() {
                    return Err("--run-id needs a value".to_owned());
                }
                if run_id.replace(value.clone()).is_some() {
                    return Err("--run-id may only be given once".to_owned());
                }
                index += 2;
            } else {
                index += 1;
            }
        }
        Ok(run_id)
    }

    /// The first argument that is neither a flag nor a flag's value.
    ///
    /// Deliberately tiny: this parses the handful of shapes the cockpit's `:`
    /// line accepts, and refuses anything else by name. A second copy of
    /// `clap` here would be a second opinion about what a verb means, which is
    /// the one thing `:` exists to avoid.
    ///
    fn positional(argv: &[String]) -> Option<String> {
        let mut skip = false;
        for arg in argv.iter().skip(1) {
            if skip {
                skip = false;
                continue;
            }
            if arg == "--" {
                return None;
            }
            if arg.starts_with('-') {
                skip = matches!(arg.as_str(), "--on" | "--run-id");
                continue;
            }
            return Some(arg.clone());
        }
        None
    }

    /// The first word beyond `allowed` positionals, if one was typed.
    ///
    /// Walks the same shapes as [`Self::positional`]: flags are skipped, and
    /// `--on` and `--run-id` take their value with them. `--` is itself an
    /// extra word, because no positional verb reads anything after it.
    fn extra_positional(argv: &[String], allowed: usize) -> Option<&String> {
        let mut skip = false;
        let mut seen = 0;
        for arg in argv.iter().skip(1) {
            if skip {
                skip = false;
                continue;
            }
            if arg == "--" {
                return Some(arg);
            }
            if arg.starts_with('-') {
                skip = matches!(arg.as_str(), "--on" | "--run-id");
                continue;
            }
            seen += 1;
            if seen > allowed {
                return Some(arg);
            }
        }
        None
    }

    /// Parses the options that affect a `run` request in the `:` line.
    ///
    /// The cockpit deliberately keeps this parser smaller than clap, but the
    /// fields that change where or with what environment a command runs must
    /// still mean the same thing as the native form. Options are read only
    /// before `--`; everything after it is command argv and is preserved as
    /// typed. A host set may be the first positional word, matching the CLI's
    /// `run @work -- uptime` shorthand.
    fn parse_run(argv: &[String]) -> Result<ParsedRun, String> {
        Self::resolve_run_arguments(Self::collect_run_arguments(argv)?)
    }

    /// Reads run options and keeps words on each side of `--` separate.
    fn collect_run_arguments(argv: &[String]) -> Result<RunArguments, String> {
        let mut arguments = RunArguments {
            host_set: None,
            explicit_on: false,
            cwd: None,
            env: Vec::new(),
            positional: Vec::new(),
            command: Vec::new(),
        };
        let mut command_mode = false;
        let mut index = 1;

        while index < argv.len() {
            let argument = &argv[index];
            if command_mode {
                arguments.command.push(argument.clone());
                index += 1;
                continue;
            }
            if argument == "--" {
                command_mode = true;
                index += 1;
                continue;
            }
            Self::record_run_argument(&mut arguments, argv, argument, &mut index)?;
        }

        Ok(arguments)
    }

    /// Records one pre-separator option or positional run argument.
    fn record_run_argument(
        arguments: &mut RunArguments,
        argv: &[String],
        argument: &str,
        index: &mut usize,
    ) -> Result<(), String> {
        let value = |name: &str, index: &mut usize| {
            argv.get(index.saturating_add(1))
                .cloned()
                .ok_or_else(|| format!("{name} needs a value"))
        };
        match argument {
            "--on" => {
                arguments.host_set = Some(value("--on", index)?);
                arguments.explicit_on = true;
                *index += 2;
            }
            "--cwd" => {
                arguments.cwd = Some(value("--cwd", index)?);
                *index += 2;
            }
            "--env" => {
                arguments.env.push(value("--env", index)?);
                *index += 2;
            }
            flag if flag.starts_with('-') => {
                return Err(format!("run option {flag} is unavailable in the cockpit"));
            }
            _ => {
                arguments.positional.push(argument.to_owned());
                *index += 1;
            }
        }
        Ok(())
    }

    /// Applies the CLI's positional host-set shorthand and validates a command.
    fn resolve_run_arguments(mut arguments: RunArguments) -> Result<ParsedRun, String> {
        if arguments.command.is_empty() {
            if arguments.explicit_on {
                arguments.command = arguments.positional;
            } else {
                let Some((set, rest)) = arguments.positional.split_first() else {
                    return Err("run needs a command after `--`".to_owned());
                };
                arguments.host_set = Some(set.clone());
                arguments.command = rest.to_vec();
            }
        } else if !arguments.positional.is_empty() {
            // Positional words before `--` are the CLI shorthand's host set;
            // accepting more than one would silently change command argv.
            if arguments.explicit_on || arguments.positional.len() > 1 {
                return Err("run has positional words before `--`".to_owned());
            }
            arguments.host_set = Some(arguments.positional[0].clone());
        }

        if arguments.command.is_empty() {
            return Err("run needs a command after `--`".to_owned());
        }
        Ok(ParsedRun {
            host_set: arguments.host_set.unwrap_or_else(|| "@all".to_owned()),
            command: arguments.command,
            cwd: arguments.cwd,
            env: arguments.env,
        })
    }

    /// Runs a line typed on the `:` command line.
    ///
    /// The escape hatch that makes "the cockpit supports every use case" true
    /// without a screen per verb. Two classes are refused rather than run:
    /// process modes, which would try to start a second cockpit or a server
    /// inside this one, and `--unsafe-any-host`, which widens the allowlist and
    /// has no MCP tool either, for the same reason.
    fn run_command_line(&mut self, line: &str) -> Effect {
        let argv: Vec<String> = line.split_whitespace().map(ToOwned::to_owned).collect();
        let Some(verb) = argv.first() else {
            return Effect::None;
        };
        if matches!(verb.as_str(), "tui" | "serve" | "mcp") {
            self.status =
                format!("{verb} is a process mode, not something to run inside the cockpit");
            return Effect::None;
        }
        if argv.iter().any(|a| a == "--unsafe-any-host") {
            "--unsafe-any-host has no binding here: the inventory is the allowlist"
                .clone_into(&mut self.status);
            return Effect::None;
        }
        if matches!(verb.as_str(), "help" | "?") {
            // There is one list, so a topic would be ignored; say so, as the
            // other no-argument verbs do.
            if let Some(extra) = argv.get(1) {
                self.status = format!(
                    "{verb} takes no arguments; unexpected {extra}; :help lists every verb"
                );
                return Effect::None;
            }
            self.overlay = Overlay::Detail {
                title: ": verbs".to_owned(),
                body: COMMAND_VERBS
                    .iter()
                    .map(|(verb, usage)| format!("{verb:<9} {usage}"))
                    .chain([
                        String::new(),
                        "anything else runs from a shell: spacedeck --help".to_owned(),
                    ])
                    .collect(),
            };
            return Effect::None;
        }
        match Self::parse_command(&argv) {
            // The parser has no placement to give, so `:shell` comes back
            // asking to suspend; `s` on the same host would ask for the
            // configured pane. One host, one place it opens.
            Ok(Effect::Exec { what, .. }) => Effect::Exec {
                what,
                how: self.placement,
            },
            Ok(effect) => effect,
            Err(message) => {
                self.status = message;
                Effect::None
            }
        }
    }

    /// Turns a `:` line into the effect its CLI twin would produce.
    ///
    /// A function on the parsed argv rather than a shell-out, so the test that
    /// asserts the two faces agree is a test on this and needs no fleet. The
    /// verbs here are exactly the ones the seam has a method for; anything else
    /// is refused by name rather than silently ignored, because a command line
    /// that accepts a word and does nothing is worse than one that does not
    /// accept it.
    ///
    /// # Errors
    ///
    /// The sentence to put on the status line.
    pub fn parse_command(argv: &[String]) -> Result<Effect, String> {
        let verb = argv.first().map(String::as_str).unwrap_or_default();
        Self::validate_command_arguments(argv, verb)?;
        Self::parse_command_verb(argv, verb)
    }

    /// Refuses unsupported flags and extra positionals before dispatch.
    fn validate_command_arguments(argv: &[String], verb: &str) -> Result<(), String> {
        Self::validate_command_flags(argv, verb)?;
        Self::validate_no_argument_command(argv, verb)?;
        Self::validate_positional_arity(argv, verb)
    }

    /// Rejects flags that this cockpit command line does not implement.
    fn validate_command_flags(argv: &[String], verb: &str) -> Result<(), String> {
        // A flag the cockpit does not act on is refused by name. `jobs --all`
        // and `status --json` used to be accepted and silently mean the plain
        // verb, which is a command line agreeing to something it then ignores.
        if verb != "run" {
            let takes_on = matches!(verb, "resume" | "sync" | "submit");
            let takes_run_id = verb == "resume";
            if let Some(flag) = argv
                .iter()
                .skip(1)
                .take_while(|arg| arg.as_str() != "--")
                .find(|arg| {
                    arg.starts_with('-')
                        && !(takes_on && arg.as_str() == "--on")
                        && !(takes_run_id && arg.as_str() == "--run-id")
                })
            {
                return Err(format!(
                    "{verb} {flag} is not available on the cockpit's command line; \
                     :help lists what is"
                ));
            }
        }
        Ok(())
    }

    /// Rejects arguments for commands that accept no arguments.
    fn validate_no_argument_command(argv: &[String], verb: &str) -> Result<(), String> {
        if matches!(
            verb,
            "status" | "gpus" | "jobs" | "sessions" | "history" | "config" | "plans"
        ) && let Some(extra) = argv.get(1)
        {
            return Err(format!(
                "{verb} takes no arguments; unexpected {extra}; :help lists what is"
            ));
        }
        Ok(())
    }

    /// Rejects positionals beyond each command's documented arity.
    fn validate_positional_arity(argv: &[String], verb: &str) -> Result<(), String> {
        // Each positional verb takes exactly the words `:help` documents.
        // `:cancel <id> typo` used to confirm a cancel of `<id>` and drop the
        // typo, which is the same silent acceptance the no-argument verbs
        // refuse above.
        let arity = match verb {
            "ping" => Some("at most one argument"),
            "job" | "cancel" | "sync" | "resume" | "shell" | "submit" => Some("one argument"),
            _ => None,
        };
        if let Some(arity) = arity
            && let Some(extra) = Self::extra_positional(argv, 1)
        {
            return Err(format!(
                "{verb} takes {arity}; unexpected {extra}; :help lists what is"
            ));
        }
        Ok(())
    }

    /// Dispatches a validated command to its verb-specific parser.
    fn parse_command_verb(argv: &[String], verb: &str) -> Result<Effect, String> {
        match verb {
            "run" => Self::parse_run_command(argv),
            "status" | "gpus" | "jobs" | "sessions" | "history" | "config" | "plans" => {
                Ok(Self::parse_simple_command(verb))
            }
            "ping" => Ok(Self::parse_ping_command(argv)),
            "job" | "cancel" => Self::parse_job_command(verb, argv),
            "sync" | "resume" | "submit" => Self::parse_planned_command(verb, argv),
            "shell" => Self::parse_shell_command(argv),
            "" => Ok(Effect::None),
            other => Err(Self::unknown_command_message(other)),
        }
    }

    /// Parses the run verb into its transport-neutral effect.
    fn parse_run_command(argv: &[String]) -> Result<Effect, String> {
        let ParsedRun {
            host_set,
            command,
            cwd,
            env,
        } = Self::parse_run(argv)?;
        Ok(Effect::Run {
            host_set,
            command,
            cwd,
            env,
        })
    }

    /// Parses verbs whose effects need no positional argument.
    fn parse_simple_command(verb: &str) -> Effect {
        match verb {
            "status" | "gpus" => Effect::RefreshFleet,
            "jobs" => Effect::RefreshJobs,
            "sessions" => Effect::RefreshSessions,
            "history" => Effect::History,
            "config" | "plans" => Effect::Plans,
            _ => Effect::None,
        }
    }

    /// Parses a ping with an optional host.
    fn parse_ping_command(argv: &[String]) -> Effect {
        Self::positional(argv).map_or(Effect::RefreshFleet, |host| Effect::Ping { host })
    }

    /// Parses a job lookup or a confirmation-gated cancellation.
    fn parse_job_command(verb: &str, argv: &[String]) -> Result<Effect, String> {
        let Some(job) = Self::positional(argv) else {
            return Err(if verb == "job" {
                "job needs an id".to_owned()
            } else {
                "cancel needs a job id".to_owned()
            });
        };
        let job = Self::parse_job_id(job)?;
        if verb == "job" {
            return Ok(Effect::JobDetail { job });
        }
        Ok(Effect::Confirm {
            plan: format!("cancel {job}"),
            then: Box::new(Effect::Cancel { job }),
        })
    }

    /// Parses a job identifier before it can reach the backend.
    fn parse_job_id(text: String) -> Result<String, String> {
        // A word that cannot be a job id is refused before a host
        // is asked, and before a confirmation offers to cancel it.
        JobId::parse(&text)
            .map(|_| text)
            .map_err(|error| error.to_string())
    }

    /// Parses sync, resume and submit while preserving their plan-first rail.
    fn parse_planned_command(verb: &str, argv: &[String]) -> Result<Effect, String> {
        match verb {
            "sync" => Self::parse_sync_command(argv),
            "resume" => Self::parse_resume_command(argv),
            "submit" => Self::parse_submit_command(argv),
            _ => Ok(Effect::None),
        }
    }

    /// Parses a sync profile and its host narrowing.
    fn parse_sync_command(argv: &[String]) -> Result<Effect, String> {
        let Some(profile) = Self::positional(argv) else {
            return Err("sync needs a profile".to_owned());
        };
        Ok(Effect::Sync {
            profile,
            on: Self::on_option(argv)?,
            // Always a plan first, whatever was typed: `:` is a faster way to
            // reach a verb, not a way around the rail in front of it.
            plan: true,
        })
    }

    /// Parses a manifest resume and optional coordinated-run identity.
    fn parse_resume_command(argv: &[String]) -> Result<Effect, String> {
        let on = Self::on_option(argv)?;
        let run_id = Self::run_id_option(argv)?;
        let Some(manifest) = Self::positional(argv) else {
            return Err("resume needs a manifest id".to_owned());
        };
        Ok(Effect::Resume {
            manifest,
            run_id,
            on,
        })
    }

    /// Parses a manifest submission as a plan-only request.
    fn parse_submit_command(argv: &[String]) -> Result<Effect, String> {
        let Some(manifest) = Self::positional(argv) else {
            return Err("submit needs a manifest file".to_owned());
        };
        Ok(Effect::Submit {
            manifest,
            token: String::new(),
            on: Self::on_option(argv)?,
            plan: true,
        })
    }

    /// Parses a shell target, leaving placement to the command-line adapter.
    fn parse_shell_command(argv: &[String]) -> Result<Effect, String> {
        let Some(host) = Self::positional(argv) else {
            return Err("shell needs a host".to_owned());
        };
        Ok(Effect::Exec {
            what: ExecTarget::Shell { host },
            how: Placement::Suspend,
        })
    }

    /// Builds the refusal text for an unsupported command verb.
    fn unknown_command_message(verb: &str) -> String {
        format!(
            "{verb} is not a verb the cockpit can run (it runs {}); :help explains each",
            COMMAND_VERBS
                .iter()
                .map(|(verb, _)| *verb)
                .collect::<Vec<_>>()
                .join(" ")
        )
    }

    /// The natural identifier of the selected row, for `y`.
    fn yankable(&self) -> Option<String> {
        match self.view {
            View::Fleet => self.selected_host().map(|h| h.host.clone()),
            View::Jobs => self.selected_job().map(|j| j.id.clone()),
            View::Logs => self.log_job.clone(),
            View::Sync => self.selected_profile().map(|p| p.name.clone()),
            View::Sessions => self
                .selected_session()
                .map(|s| format!("{}/{}", s.host, s.name)),
            View::Config => match self.config_pane {
                1 => self
                    .config_sets
                    .get(self.config_cursor)
                    .map(|set| set.name.clone()),
                2 => self
                    .config_plans
                    .get(self.config_cursor)
                    .map(|plan| plan.token.clone()),
                3 => self.candidates.get(self.config_cursor).cloned(),
                _ => self
                    .config_hosts
                    .get(self.config_cursor)
                    .map(|host| host.name.clone()),
            },
            View::Run => self
                .run_results
                .get(self.result_cursor)
                .map(|r| r.output.clone()),
        }
    }

    /// Moves to another view and loads it.
    fn switch_view(&mut self, view: View) -> Effect {
        // A filter is about the table it was typed on, so carrying it into
        // another view would hide rows for a reason that is no longer on
        // screen. `S` sets it deliberately after switching.
        self.filter.clear();
        // Likewise the status line: "0 session(s), 0 live" read on the Config
        // tab is a sentence about a table that is not on screen.
        if self.view != view {
            self.status.clear();
        }
        self.view = view;
        self.on_enter_view()
    }

    /// What entering or refreshing a view should load.
    ///
    /// `r` comes here too, and keeps the filter: refreshing a filtered table
    /// used to unfilter it.
    fn on_enter_view(&mut self) -> Effect {
        match self.view {
            View::Fleet => Effect::RefreshFleet,
            View::Jobs => Effect::RefreshJobs,
            View::Sessions => Effect::RefreshSessions,
            View::Logs => {
                if self.log_job.is_some() {
                    Effect::FetchLogs
                } else {
                    "no job selected — pick one on the Jobs tab and press Enter"
                        .clone_into(&mut self.status);
                    Effect::None
                }
            }
            View::Run => Effect::History,
            View::Config => Effect::Plans,
            View::Sync if self.watch_operation.is_some() => Effect::WatchStatus,
            View::Sync => Effect::None,
        }
    }

    fn on_enter(&mut self) -> Effect {
        match self.view {
            View::Fleet => self.detail_selected_host(),
            View::Jobs => self.open_selected_job_log(),
            View::Run => {
                let command: Vec<String> = self
                    .run_command
                    .split_whitespace()
                    .map(ToOwned::to_owned)
                    .collect();
                if command.is_empty() {
                    "type a command first — i opens the field".clone_into(&mut self.status);
                    return Effect::None;
                }
                let hosts = self.run_hosts.clone();
                self.plan_run(hosts, command)
            }
            View::Sync => self.plan_selected_sync(),
            View::Sessions => self.peek_selected_session(),
            View::Config => self.propose_selected_candidate(),
            View::Logs => Effect::None,
        }
    }

    /// Enter on the Fleet view: asks for the selected host's detail.
    fn detail_selected_host(&self) -> Effect {
        match self.selected_host() {
            Some(host) => Effect::HostDetail {
                host: host.host.clone(),
            },
            None => Effect::None,
        }
    }

    /// Enter on the Sync view: plans the selected profile.
    fn plan_selected_sync(&self) -> Effect {
        match self.selected_profile().map(|p| p.name.clone()) {
            // Plan first, always. A push profile with a typo in `exclude`
            // is how a `.git/` lands on five hosts, and the dry run is the
            // only thing between the two.
            Some(profile) => Effect::Sync {
                profile,
                on: self.sync_on.clone(),
                plan: true,
            },
            None => Effect::None,
        }
    }

    /// Enter on the Jobs view: opens the selected job's log.
    fn open_selected_job_log(&mut self) -> Effect {
        match self.selected_job() {
            Some(job) => {
                let id = job.id.clone();
                // A different job means a different log, so the accumulated
                // text and the offset both start over — appending the new
                // job's output to the old job's is the obvious bug here.
                if self.log_job.as_deref() != Some(id.as_str()) {
                    self.log_text.clear();
                    self.log_offset = 0;
                    self.log_generation = 0;
                    self.log_cursor = 0;
                    self.log_remote_path = None;
                    self.log_result_line = None;
                }
                self.log_job = Some(id);
                self.view = View::Logs;
                Effect::FetchLogs
            }
            None => Effect::None,
        }
    }

    /// Enter on the Sessions view: peeks at the selected session.
    fn peek_selected_session(&mut self) -> Effect {
        match self.selected_session() {
            Some(session) => {
                if let Some(backend) = Backend::parse(&session.backend) {
                    Effect::Peek {
                        host: session.host.clone(),
                        session: session.name.clone(),
                        backend,
                    }
                } else {
                    self.status = format!(
                        "{} has an unknown session backend {:?}",
                        session.name, session.backend
                    );
                    Effect::None
                }
            }
            None => Effect::None,
        }
    }

    /// Enter on the Config view: proposes the selected SSH-config candidate.
    fn propose_selected_candidate(&self) -> Effect {
        if self.config_pane == 3 {
            match self.candidates.get(self.config_cursor).cloned() {
                Some(alias) => Effect::ProposeHost { alias },
                None => Effect::None,
            }
        } else {
            Effect::None
        }
    }

    /// Wraps a run in a confirmation when it would touch more hosts than the
    /// autoconfirm limit allows.
    ///
    /// This is the cockpit joining the safety rail the CLI and the
    /// MCP face already share. `resolved` is filled in by the event loop when
    /// the backend can resolve without a round trip; when it cannot, the plan
    /// names the expression, which is still a plan.
    fn plan_run(&mut self, host_set: String, command: Vec<String>) -> Effect {
        let cwd = (!self.run_cwd.trim().is_empty()).then(|| self.run_cwd.trim().to_owned());
        let env = if self.face == Face::Browser {
            match parse_browser_environment(&self.run_env) {
                Ok(env) => env,
                Err(error) => {
                    self.fail(error);
                    return Effect::None;
                }
            }
        } else {
            self.run_env
                .split_whitespace()
                .map(ToOwned::to_owned)
                .collect()
        };
        self.plan_run_with_options(host_set, command, cwd, env)
    }

    fn plan_run_with_options(
        &mut self,
        host_set: String,
        command: Vec<String>,
        cwd: Option<String>,
        env: Vec<String>,
    ) -> Effect {
        self.last_run = Some((host_set.clone(), command.clone()));
        self.last_run_cwd.clone_from(&cwd);
        self.last_run_env.clone_from(&env);
        Effect::Run {
            host_set,
            command,
            cwd,
            env,
        }
    }

    /// Puts a plan in front of an effect, if the host count warrants one.
    ///
    /// Called by the event loop, which is where host resolution lives.
    #[must_use]
    pub fn gate(&self, hosts: &[String], summary: &str, effect: Effect) -> Effect {
        if hosts.len() <= self.autoconfirm_max_hosts {
            return effect;
        }
        Effect::Confirm {
            plan: format!("{summary}\n\n{} host(s): {}", hosts.len(), hosts.join(", ")),
            then: Box::new(effect),
        }
    }

    fn move_cursor(&mut self, delta: isize) {
        let len = match self.view {
            View::Jobs => self.visible_jobs().len(),
            View::Fleet => self.visible_hosts().len(),
            View::Sessions => self.visible_sessions().len(),
            View::Sync => self.profiles.len(),
            View::Run => self.run_results.len(),
            View::Config => self.config_len(),
            View::Logs => {
                // A log scrolls by source line, which pauses follow: reading
                // back through output must not be yanked to the tail by the
                // next chunk.
                let last = self.log_text.line_count().saturating_sub(1);
                let next = isize::try_from(self.log_cursor).unwrap_or(0) + delta;
                self.log_cursor =
                    usize::try_from(next.clamp(0, isize::try_from(last).unwrap_or(0))).unwrap_or(0);
                self.follow = false;
                return;
            }
        };
        let cursor = match self.view {
            View::Jobs => &mut self.job_cursor,
            View::Fleet => &mut self.host_cursor,
            View::Sessions => &mut self.session_cursor,
            View::Sync => &mut self.profile_cursor,
            View::Run => &mut self.result_cursor,
            View::Config => &mut self.config_cursor,
            View::Logs => return,
        };
        if len == 0 {
            *cursor = 0;
            return;
        }
        // Saturating rather than wrapping: a list that jumps from the bottom to
        // the top on one keypress is how an operator cancels the wrong job.
        let next = isize::try_from(*cursor).unwrap_or(0) + delta;
        let clamped = next.clamp(0, isize::try_from(len - 1).unwrap_or(0));
        let next_cursor = usize::try_from(clamped).unwrap_or(0);
        let moved = *cursor != next_cursor;
        *cursor = next_cursor;
        if self.view == View::Sync && moved {
            self.sync_on = None;
        }
    }

    fn config_len(&self) -> usize {
        match self.config_pane {
            1 => self.config_sets.len(),
            2 => self.config_plans.len(),
            3 => self.candidates.len(),
            _ => self.config_hosts.len(),
        }
    }

    /// Keeps every cursor inside its list.
    fn clamp_cursors(&mut self) {
        self.host_cursor = self
            .host_cursor
            .min(self.visible_hosts().len().saturating_sub(1));
        self.job_cursor = self
            .job_cursor
            .min(self.visible_jobs().len().saturating_sub(1));
        self.session_cursor = self
            .session_cursor
            .min(self.visible_sessions().len().saturating_sub(1));
        self.profile_cursor = self
            .profile_cursor
            .min(self.profiles.len().saturating_sub(1));
        self.result_cursor = self
            .result_cursor
            .min(self.run_results.len().saturating_sub(1));
        self.config_cursor = self.config_cursor.min(self.config_len().saturating_sub(1));
    }

    /// Switches focus between the run view's fields.
    pub fn toggle_run_field(&mut self) {
        self.run_field = self.run_field.next();
        if self.input.is_some() {
            self.open_field(InputKind::Run(self.run_field));
        }
    }

    /// Every binding the current view accepts, for the help overlay.
    ///
    /// The single source for both the overlay and the test that asserts the
    /// overlay is complete. A key that is not here does nothing, and that is
    /// the contract `?` exists to state.
    // One table, top to bottom, because a reader checking it against `on_key`
    // wants it in one place; splitting it per view would scatter the contract.
    #[allow(clippy::too_many_lines)]
    #[must_use]
    pub fn bindings(&self) -> Vec<(&'static str, &'static str)> {
        // A row with an empty key is a section heading.
        let mut out = vec![
            ("1-7 / tab", "switch view"),
            ("shift-tab", "previous view"),
            (
                "j k / up down",
                if self.view == View::Logs {
                    "scroll the log (pauses follow)"
                } else {
                    "move the cursor"
                },
            ),
            (
                "r",
                match self.view {
                    View::Fleet => "re-read the fleet",
                    View::Jobs => "re-read the job table",
                    View::Logs => "re-read the log",
                    View::Run => "re-read the command history",
                    View::Sync => "re-read the watch status, when one runs",
                    View::Sessions => "re-read the sessions",
                    View::Config => "re-read plans and the inventory",
                },
            ),
        ];
        match self.view {
            View::Fleet | View::Jobs | View::Sessions => {
                out.push(("/", "filter this table"));
            }
            View::Logs => out.push(("/", "search within the log")),
            View::Run | View::Sync | View::Config => {}
        }
        out.extend([
            ("esc", "clear the filter, leave a field (never quits)"),
            (":", "run a cockpit verb (:help lists them)"),
            (
                "y",
                if self.view == View::Run {
                    "copy the selected output"
                } else {
                    "copy the selected row's identifier"
                },
            ),
            ("?", "this overlay"),
        ]);
        match self.face {
            Face::Terminal => out.extend([
                ("q", "quit; asks again while an action runs"),
                ("ctrl-c", "abandon a running action; quit when idle"),
            ]),
            Face::Browser => out.push((
                "q",
                "nothing to quit: closing the tab leaves, and does not stop a request",
            )),
        }
        out.extend(match self.view {
            View::Fleet => vec![
                ("", "Fleet"),
                ("enter", "host detail: capabilities, GPUs, jobs"),
                ("s", "interactive shell on this host"),
                ("S", "sessions on this host"),
                ("x", "run, with this host pre-filled"),
                ("p", "ping this host"),
                ("g", "GPU hosts only"),
                ("f", "free-slots column"),
                ("u", "fold/unfold identical host rows"),
                ("i", "mark the hosts whose cards stayed idle"),
                ("W", "wake this host: plan, then y"),
                ("o", "sort by the next column"),
            ],
            View::Jobs => vec![
                ("", "Jobs"),
                ("enter", "this job's log"),
                ("d", "job detail, including result_line"),
                ("c", "cancel, after confirming"),
                ("w", "start/stop the selected gang watch"),
                ("R", "resume this job's manifest"),
                ("a", "include finished jobs"),
                ("m", "group by manifest"),
                ("L", "the ledger: what this fleet's work cost"),
                ("n", "submit a manifest"),
                ("", "in the submit modal"),
                ("j k", "choose a manifest file"),
                ("m", "file / inline TOML"),
                ("i", "edit inline TOML: enter new line, esc done"),
                ("t", "edit the idempotency token"),
                ("d", "drain on/off"),
                ("e", "open the manifest file in $EDITOR"),
                ("p", "plan it"),
                ("enter", "queue it, after its plan"),
                ("esc / q", "close the modal"),
            ],
            View::Logs => vec![
                ("", "Logs"),
                ("f", "follow"),
                ("e", "stdout / stderr"),
                ("n / N", "next / previous search match"),
                ("g / G", "log start / end"),
                ("Y", "copy the remote log path, when available"),
                ("E", "open the log in $EDITOR"),
            ],
            View::Run => vec![
                ("", "Run"),
                ("i", "type into the selected field"),
                ("enter", "run; while typing, leave the field"),
                ("tab", "while typing: next field, or complete @set"),
                ("^t", "select the next field"),
                ("up", "while typing a command: recall history"),
                ("!", "re-run the last command"),
                ("d", "selected result detail"),
                ("o", "open selected output in $EDITOR"),
                ("D", "mark a row for the diff"),
            ],
            View::Sync => vec![
                ("", "Sync"),
                ("enter", "plan this profile, then y to run it"),
                ("d", "the last run of this profile, per host"),
                ("o", "narrow it to a host set"),
                ("w", "start or stop the backend sync watch"),
            ],
            View::Sessions => vec![
                ("", "Sessions"),
                ("enter", "peek at this session"),
                ("d", "session detail and attach status"),
                ("a", "attach to it"),
                ("w", "re-peek on the refresh interval"),
            ],
            View::Config => vec![
                ("", "Config"),
                ("h s p n", "hosts / sets / plans / new host"),
                ("enter", "on new host: preview this alias's block"),
                ("x", "on plans: revoke the selected token"),
                ("e", "open config.toml in $EDITOR"),
                ("d", "this machine's own self-check"),
            ],
        });
        out.extend([
            ("", "in a confirmation"),
            ("y", "go ahead"),
            ("j k / u d", "scroll / page the plan"),
            ("other keys", "cancel"),
            ("", "in this overlay"),
            ("j k / u d", "scroll / page"),
            ("other keys", "close"),
        ]);
        out
    }

    /// Folds a fetched log slice into the accumulated text.
    ///
    /// A changed generation means the log was trimmed at its cap or the payload
    /// truncated its own file, so the accumulated text and the offset both mean
    /// nothing. A divider says so and the text starts over: splicing new bytes
    /// onto stale ones renders a log that never existed.
    pub fn absorb_logs(&mut self, chunk: &LogChunk) {
        if !self.prepare_log_chunk(chunk) {
            return;
        }
        self.log_generation = chunk.generation;
        self.log_text.push_str(&chunk.text);
        self.log_offset = chunk.next_offset;
        if let Some(removed) = self.log_text.trim_front(
            LOG_RETAINED_BYTES,
            "── earlier output is no longer kept here ──\n",
        ) {
            // The marker took the place of the dropped lines: a cursor on one
            // of them lands on it, any other keeps its line.
            self.log_cursor = self
                .log_cursor
                .checked_sub(removed)
                .map_or(0, |line| line + 1);
            "earlier log output was dropped to bound memory; `spacedeck logs` has it all"
                .clone_into(&mut self.status);
        }
        if self.follow {
            self.log_cursor = self.log_text.line_count().saturating_sub(1);
        }
    }

    /// Starts a new log generation or rejects a replayed chunk.
    fn prepare_log_chunk(&mut self, chunk: &LogChunk) -> bool {
        let generation_changed = chunk.generation != self.log_generation;
        let offset_regressed = !generation_changed && chunk.next_offset < self.log_offset;
        let had_previous_state =
            self.log_generation != 0 || self.log_offset != 0 || !self.log_text.is_empty();
        if generation_changed || offset_regressed {
            self.log_text.clear();
            self.log_offset = 0;
            self.log_cursor = 0;
            if had_previous_state {
                self.log_text
                    .push_str("── the log was trimmed or the job relaunched ──\n");
                "the log was trimmed; showing it from the start".clone_into(&mut self.status);
            }
        } else if chunk.next_offset <= self.log_offset && !chunk.text.is_empty() {
            // Reconnects may replay the last request. Without a starting
            // offset in the compact answer, a non advancing nonempty chunk is
            // the safe duplicate signal; appending it would show bytes twice.
            "duplicate log chunk ignored; waiting for a new offset".clone_into(&mut self.status);
            return false;
        }
        true
    }

    /// Starts folding a live run's events as they arrive.
    pub fn begin_live_run(&mut self, events: LiveRun) {
        self.live_ticket = Some(self.begin_request(RequestKind::Action, RequestAccess::Mutating));
        self.live = Some(events);
        self.live_partial.clear();
        self.live_done.clear();
        self.live_hosts = None;
        self.run_outcomes.clear();
        self.run_results.clear();
        self.diff_marks.clear();
        self.result_cursor = 0;
    }

    /// Drains whatever the live run has sent since the last frame.
    ///
    /// Between frames rather than awaited, for the reason every other refresh
    /// is: a cockpit that waits for the slowest host is one that has stopped
    /// drawing. A closed channel with no summary is a run that died with its
    /// task, and the rows stay as they were.
    ///
    /// All events drained in one call are absorbed first, then refolded once
    /// at the end of the drain rather than per event, saving repeated
    /// cloning and refolding of all accumulated host output.
    pub fn drain_live(&mut self) {
        if self.live.is_none() {
            return;
        }
        let drained = self.drain_live_events();
        let mut done = false;
        for event in &drained.batch {
            if self.record_stream_event(event) {
                done = true;
                break;
            }
        }
        if !done && !drained.batch.is_empty() {
            self.refold_live();
            self.update_live_running_status();
        }
        if done || drained.closed {
            self.finish_live_stream(done, drained.closed);
        }
    }

    /// Reads currently queued events without waiting for a producer.
    fn drain_live_events(&self) -> DrainedLiveEvents {
        let Some(events) = &self.live else {
            return DrainedLiveEvents::default();
        };
        let mut drained = DrainedLiveEvents::default();
        loop {
            match events.try_recv() {
                Ok(event) => drained.batch.push(event),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    drained.closed = true;
                    break;
                }
            }
        }
        drained
    }

    /// Closes a completed or disconnected stream and settles its request ticket.
    fn finish_live_stream(&mut self, done: bool, closed: bool) {
        self.live = None;
        if let Some(ticket) = self.live_ticket.take() {
            // A closing summary means the mutation completed. A dropped
            // stream leaves the outcome unknown, so no completed mutation
            // generation is claimed; the status below tells the operator
            // that the remote side may still have work in flight.
            let completion = if done {
                RequestCompletion::MutationCompleted
            } else {
                RequestCompletion::Unchanged
            };
            self.finish_request(&ticket, completion);
        }
        if closed && !done {
            self.fail("run stream disconnected before its summary");
        }
    }

    /// Drops a live stream whose remote outcome is unknown.
    pub fn abandon_live_run(&mut self) {
        self.live = None;
        if let Some(ticket) = self.live_ticket.take() {
            self.finish_request(&ticket, RequestCompletion::Unchanged);
        }
    }

    /// Keeps the outcome of a host that did not run to an exit status, and
    /// drops the one an earlier event left for a host that did.
    fn record_host_outcome(
        &mut self,
        host: &str,
        status: contract::HostStatus,
        exited: bool,
        error: Option<&String>,
    ) {
        use spacedeck::contract::HostStatus;
        if matches!(status, HostStatus::Unreachable | HostStatus::Cancelled)
            || (status == HostStatus::Failed && !exited)
        {
            self.run_outcomes.insert(
                host.to_owned(),
                HostOutcome {
                    status,
                    error: error.cloned(),
                },
            );
        } else {
            self.run_outcomes.remove(host);
        }
    }

    /// Shows a run's closing line, as a failure when any host did not succeed.
    fn show_run_closing(&mut self, summary: &Summary, line: String) {
        if summary.failed > 0 || summary.unreachable > 0 || summary.cancelled > 0 {
            self.fail(line);
        } else {
            self.status = line;
        }
    }

    /// Records one event into the live run accumulators without refolding
    /// or status formatting. Returns `true` if this was the closing summary.
    fn record_stream_event(&mut self, event: &StreamEvent) -> bool {
        use spacedeck::contract::{HostResult, HostStatus, Stream, StreamEvent};
        match event {
            StreamEvent::Line {
                host, stream, text, ..
            } => {
                let partial = self
                    .live_partial
                    .entry(host.clone())
                    .or_insert_with(|| HostResult {
                        host: host.clone(),
                        status: HostStatus::Ok,
                        exit: None,
                        stdout: String::new(),
                        stderr: String::new(),
                        duration_ms: 0,
                        error: None,
                        retryable: None,
                    });
                let target = match stream {
                    Stream::Stdout => &mut partial.stdout,
                    Stream::Stderr => &mut partial.stderr,
                };
                target.push_str(text);
                target.push('\n');
            }
            StreamEvent::HostDone {
                host,
                exit,
                status,
                duration_ms,
                error,
                retryable,
                ..
            } => {
                let partial = self
                    .live_partial
                    .entry(host.clone())
                    .or_insert_with(|| HostResult::ok(host.clone(), 0, String::new(), 0));
                partial.exit = *exit;
                partial.status = *status;
                partial.duration_ms = *duration_ms;
                partial.error.clone_from(error);
                partial.retryable = *retryable;
                self.live_done.insert(host.clone());
                self.record_host_outcome(host, *status, exit.is_some(), error.as_ref());
            }
            StreamEvent::Placement { .. } | StreamEvent::Sample { .. } => {}
            StreamEvent::Summary { summary, .. } => {
                self.refold_live();
                // The CLI's closing line, so a run that reached nobody does
                // not read as "1 distinct answer(s)".
                let line = run_closing_line(summary, self.run_results.len());
                self.show_run_closing(summary, line);
                return true;
            }
        }
        false
    }

    /// Updates the live running status line.
    fn update_live_running_status(&mut self) {
        // Hosts without a `host_done`, not rows without an exit: a host that
        // finished unreachable has no exit and is done, and a host that has
        // sent nothing yet has no row and is not.
        let running = self.live_hosts.map_or_else(
            || {
                self.live_partial
                    .keys()
                    .filter(|host| !self.live_done.contains(*host))
                    .count()
            },
            |total| total.saturating_sub(self.live_done.len()),
        );
        self.status = match self.live_hosts {
            Some(total) => format!(
                "running: {running} of {total} host(s) still answering, {} done",
                self.live_done.len()
            ),
            None => format!("running: {running} host(s) still answering"),
        };
    }

    /// Folds one event of a live run into the partial answers, and says
    /// whether it was the closing summary.
    ///
    /// The fold is the same one the finished view uses, applied to what each
    /// host has said so far: hosts that agree so far share a row, and a host
    /// still running keeps `exit` empty, which the table shows as `-`.
    pub fn absorb_stream_event(&mut self, event: &StreamEvent) -> bool {
        let done = self.record_stream_event(event);
        if !done {
            self.refold_live();
            self.update_live_running_status();
        }
        done
    }

    /// The partial answers, folded as the finished view folds.
    fn refold_live(&mut self) {
        // Folded within one outcome at a time. The core fold compares output
        // and exit only, so a host still running, a host never reached and a
        // host reached with a different reason would otherwise share a row —
        // all three have no exit and no output.
        let mut groups: Vec<(Option<HostOutcome>, Vec<HostResult>)> = Vec::new();
        for result in self.live_partial.values() {
            let outcome = self.run_outcomes.get(&result.host).cloned();
            match groups.iter_mut().find(|(key, _)| *key == outcome) {
                Some((_, members)) => members.push(result.clone()),
                None => groups.push((outcome, vec![result.clone()])),
            }
        }
        self.run_results = groups
            .iter()
            .flat_map(|(_, members)| contract::fold_results(members))
            .map(|fold| RunRow {
                hosts: fold.label(),
                exit: fold.exit,
                output: fold.output,
            })
            .collect();
        self.result_cursor = self
            .result_cursor
            .min(self.run_results.len().saturating_sub(1));
    }

    /// Folds a finished run's rows and the hosts among them that did not run.
    ///
    /// Shared by every executor whose run comes back whole — native
    /// `tui --remote`, and the browser — so an unreachable host reads as
    /// `unreachable` and its reason there too, not as an empty row, and the
    /// status line says how many hosts did not run rather than only how many
    /// answers folded. `outcomes` is what
    /// [`crate::ops::FleetOps::take_run_outcomes`] handed over for this run.
    pub fn absorb_run_rows(&mut self, rows: Vec<RunRow>, outcomes: &[HostResult]) {
        use spacedeck::contract::HostStatus;
        self.run_outcomes = outcomes
            .iter()
            .map(|outcome| {
                (
                    outcome.host.clone(),
                    HostOutcome {
                        status: outcome.status,
                        error: outcome.error.clone(),
                    },
                )
            })
            .collect();
        // The counts the live summary carries, rebuilt from the rows and the
        // hosts that did not run, so both paths close with one sentence.
        let mut summary = Summary::default();
        for row in &rows {
            for host in label_hosts(&row.hosts) {
                summary.total += 1;
                match (self.run_outcomes.get(&host), row.exit) {
                    (Some(outcome), _) => match outcome.status {
                        HostStatus::Unreachable => summary.unreachable += 1,
                        HostStatus::Cancelled => summary.cancelled += 1,
                        HostStatus::Ok | HostStatus::Failed => summary.failed += 1,
                    },
                    (None, Some(0)) => summary.ok += 1,
                    (None, _) => summary.failed += 1,
                }
            }
        }
        let line = run_closing_line(&summary, rows.len());
        self.run_results = rows;
        self.diff_marks.clear();
        self.result_cursor = 0;
        self.show_run_closing(&summary, line);
    }

    /// Calls `with` on the unified diff text and hunk count of `from` and
    /// `to`, computing them only when the pair differs from the last call's.
    pub fn with_diff<R>(
        &self,
        from: &RunRow,
        to: &RunRow,
        with: impl FnOnce(&str, usize) -> R,
    ) -> R {
        let Ok(mut slot) = self.diff_cache.lock() else {
            let UnifiedDiff { text, hunks } =
                diff::unified(&from.output, &to.output, &from.hosts, &to.hosts);
            return with(&text, hunks);
        };
        let cache = match slot.take() {
            Some(cache)
                if cache.from_hosts == from.hosts
                    && cache.to_hosts == to.hosts
                    && cache.from_output == from.output
                    && cache.to_output == to.output =>
            {
                cache
            }
            _ => {
                #[cfg(test)]
                self.diff_evaluations
                    .fetch_add(1, atomic::Ordering::Relaxed);
                let UnifiedDiff { text, hunks } =
                    diff::unified(&from.output, &to.output, &from.hosts, &to.hosts);
                DiffCache {
                    from_hosts: from.hosts.clone(),
                    to_hosts: to.hosts.clone(),
                    from_output: from.output.clone(),
                    to_output: to.output.clone(),
                    text,
                    hunks,
                }
            }
        };
        let answer = with(&cache.text, cache.hunks);
        *slot = Some(cache);
        answer
    }

    /// How many times the unified diff was computed, for test verification.
    #[cfg(test)]
    #[must_use]
    pub fn diff_evaluations(&self) -> usize {
        self.diff_evaluations.load(atomic::Ordering::Relaxed)
    }

    /// The failure every host of a run row shares, if they share one.
    ///
    /// `None` for a row whose hosts ran, and for a row the outcome map does
    /// not cover (a data source that sends no per-host status).
    #[must_use]
    pub fn row_outcome(&self, row: &RunRow) -> Option<&HostOutcome> {
        let hosts = label_hosts(&row.hosts);
        let mut outcomes = hosts.iter().map(|host| self.run_outcomes.get(host));
        let first = outcomes.next()??;
        outcomes
            .all(|outcome| outcome == Some(first))
            .then_some(first)
    }

    /// What the fleet, job and session cursors select, by identity.
    fn selected_rows(&self) -> SelectedRows {
        SelectedRows {
            host: self
                .visible_hosts()
                .get(self.host_cursor)
                .map(|row| row.host.clone()),
            job: self
                .visible_jobs()
                .get(self.job_cursor)
                .map(|row| (row.host.clone(), row.id.clone())),
            session: self
                .visible_sessions()
                .get(self.session_cursor)
                .map(|row| (row.host.clone(), row.name.clone())),
        }
    }

    /// Moves each cursor back onto the row it selected before a refresh, then
    /// keeps every cursor inside its list.
    ///
    /// A refresh can reorder rows (the fleet sorted by load) or insert them
    /// (a new job above the selected one), and a cursor that kept only its
    /// index then selected a different row, which the next action targeted.
    /// A row that has gone leaves its cursor where it was, clamped.
    fn reselect(&mut self, selected: SelectedRows) {
        if let Some(host) = selected.host
            && let Some(index) = self.visible_hosts().iter().position(|row| row.host == host)
        {
            self.host_cursor = index;
        }
        if let Some((host, id)) = selected.job
            && let Some(index) = self
                .visible_jobs()
                .iter()
                .position(|row| row.host == host && row.id == id)
        {
            self.job_cursor = index;
        }
        if let Some((host, name)) = selected.session
            && let Some(index) = self
                .visible_sessions()
                .iter()
                .position(|row| row.host == host && row.name == name)
        {
            self.session_cursor = index;
        }
        self.clamp_cursors();
    }

    /// Records a fleet snapshot, keeping the cursor on its row.
    pub fn absorb_fleet(&mut self, hosts: Vec<HostSample>) {
        let selected = self.selected_rows();
        self.hosts = hosts;
        self.fleet_loaded = true;
        self.load_errors.remove(&View::Fleet);
        self.reselect(selected);
    }

    /// Records a job table, keeping the cursor on its row.
    ///
    /// Rows alone keep the unreachable count and drop the names and retention
    /// warnings of an earlier listing, which no longer describe these rows.
    pub fn absorb_jobs(&mut self, jobs: Vec<JobRow>) {
        let unreachable = self.jobs_unreachable;
        self.absorb_jobs_with_diagnostics(JobListing::from(Listing {
            rows: jobs,
            unreachable,
        }));
    }

    /// Records a job listing with how many hosts it could not ask.
    pub fn absorb_jobs_listing(&mut self, listing: Listing<JobRow>) {
        self.jobs_unreachable = listing.unreachable;
        self.absorb_jobs(listing.rows);
    }

    /// Records a jobs listing and its retention diagnostics as one successful
    /// refresh, keeping the cursor inside the replaced rows.
    ///
    /// Rows, unreachable hosts and retention warnings belong to the same
    /// observation. A failed refresh uses [`Self::load_failed`] instead, which
    /// preserves this last successful result; its `View::Jobs` load error is
    /// the sole indication that the retained warnings are stale.
    pub fn absorb_jobs_with_diagnostics(&mut self, result: JobListing) {
        let selected = self.selected_rows();
        self.jobs = result.listing.rows;
        self.jobs_unreachable = result.listing.unreachable;
        self.jobs_unreachable_hosts = result.unreachable_hosts;
        self.jobs_retention_warnings = result.retention_warnings;
        self.jobs_loaded = true;
        self.load_errors.remove(&View::Jobs);
        self.reselect(selected);
    }

    /// Records a session list, keeping the cursor on its row.
    pub fn absorb_sessions(&mut self, sessions: Vec<SessionRow>) {
        let selected = self.selected_rows();
        self.sessions = sessions;
        self.sessions_loaded = true;
        self.load_errors.remove(&View::Sessions);
        self.reselect(selected);
    }

    /// Records a session listing with how many hosts it could not ask.
    pub fn absorb_sessions_listing(&mut self, listing: Listing<SessionRow>) {
        self.absorb_sessions_with_diagnostics(listing.into());
    }

    /// Records a session listing with the hosts it could not ask, named
    /// when the data source named them. Rows and names belong to the same
    /// observation; a failed refresh uses [`Self::load_failed`] and keeps
    /// both.
    pub fn absorb_sessions_with_diagnostics(&mut self, result: SessionListing) {
        self.sessions_unreachable = result.listing.unreachable;
        self.sessions_unreachable_hosts = result.unreachable_hosts;
        self.absorb_sessions(result.listing.rows);
    }

    /// Records a completed sync transfer: its state column, `d`, and a
    /// status line that is a failure when any host failed.
    pub fn absorb_sync_result(&mut self, answer: SyncAnswer) {
        let summary = &answer.summary;
        let state = if summary.failed == 0 {
            format!("last run ok {}/{}", summary.ok, summary.total)
        } else {
            format!("last run failed {}/{} — d", summary.failed, summary.total)
        };
        let truncated = answer.results.iter().filter(|r| r.truncated).count();
        let cut = if truncated == 0 {
            String::new()
        } else {
            format!(", output truncated for {truncated} host(s)")
        };
        let line = format!(
            "sync {} ({}): {}/{} host(s) ok{}{cut}",
            answer.profile,
            answer.direction,
            summary.ok,
            summary.total,
            if summary.failed == 0 {
                String::new()
            } else {
                let failed: Vec<&str> = answer
                    .results
                    .iter()
                    .filter(|r| !r.ok)
                    .map(|r| r.host.as_str())
                    .collect();
                format!(
                    ", {} failed ({}) — d for each host",
                    summary.failed,
                    failed.join(", ")
                )
            }
        );
        if summary.failed == 0 {
            self.status = line;
        } else {
            self.fail(line);
        }
        self.sync_state.insert(answer.profile.clone(), state);
        self.sync_results.insert(answer.profile.clone(), answer);
    }

    /// Shows a job's full record.
    pub fn show_job_detail(&mut self, detail: &JobDetail) {
        self.log_result_line.clone_from(&detail.result_line);
        self.log_remote_path = detail.extra.iter().find_map(|(label, value)| {
            let key = label.to_ascii_lowercase();
            (key == "log"
                || key == "log path"
                || key == "log_path"
                || key == "remote path"
                || key == "remote_path")
                .then(|| value.clone())
        });
        let mut body = vec![
            format!("host        {}", detail.host),
            format!("status      {}", detail.status),
            format!("tag         {}", detail.tag.as_deref().unwrap_or("-")),
            format!("manifest    {}", detail.manifest.as_deref().unwrap_or("-")),
            format!("run ID      {}", detail.run_id.as_deref().unwrap_or("-")),
            format!("gang        {}", detail.gang.as_deref().unwrap_or("-")),
            format!(
                "exit        {}",
                detail
                    .exit
                    .map_or_else(|| "-".to_owned(), |e| e.to_string())
            ),
            format!("argv        {}", detail.argv.join(" ")),
        ];
        if let Some(error) = detail
            .liveness_error
            .as_deref()
            .filter(|error| !error.trim().is_empty())
        {
            body.push(format!("liveness error {error}"));
        }
        // The ecosystem's result convention, and until now reachable only
        // through `job --json`.
        if let Some(line) = &detail.result_line {
            body.push(format!("result      {line}"));
        }
        for (label, value) in &detail.extra {
            body.push(format!("{label:<11} {value}"));
        }
        body.extend(lifecycle_rows(detail));
        if let Some(context) = &detail.telemetry_context {
            body.extend(context.text_lines());
        }
        if let Some(tail) = &detail.stderr_tail {
            body.push("stderr tail".to_owned());
            if tail.is_empty() {
                body.push("  (empty)".to_owned());
            } else {
                body.extend(tail.lines().map(|line| format!("  {line}")));
            }
            if detail.stderr_tail_truncated {
                body.push("stderr tail truncated".to_owned());
            }
        }
        self.overlay = Overlay::Detail {
            title: detail.id.clone(),
            body,
        };
    }

    /// Shows one host's capability facts beside the latest sampled GPU memory.
    ///
    /// The capability answer and the fleet answer have different provenance:
    /// the former is a host probe, while the latter is the current snapshot
    /// already held by this app. Keep that distinction visible and avoid a
    /// second GPU query merely to fill a detail pane.
    pub fn show_host_detail(&mut self, host: String, facts: Vec<(String, String)>) {
        let mut body = Vec::new();
        let sample = self.hosts.iter().find(|sample| sample.host == host);
        let fresh_policy = self
            .free_slots
            .get(&host)
            .and_then(|row| row.capacity_policy.as_ref());
        if let Some(policy) =
            fresh_policy.or_else(|| sample.and_then(|sample| sample.capacity_policy.as_deref()))
        {
            body.extend(capacity_policy_lines(policy));
        }
        if let Some(sample) = sample
            && !sample.gpus.is_empty()
        {
            body.push("latest Fleet sample".to_owned());
            body.extend(
                sample
                    .gpus
                    .iter()
                    .map(|gpu| format!("gpu{} memory  {}", gpu.index, format_gpu_memory(gpu))),
            );
        }
        body.extend(
            facts
                .into_iter()
                .map(|(label, value)| format!("{label:<16} {value}")),
        );
        self.show_detail(host, body);
    }

    /// Opens a host detail overlay from a host-facts answer, or reports its
    /// failure on the status line.
    pub fn apply_host_detail(
        &mut self,
        host: String,
        result: Result<Vec<(String, String)>, OpsError>,
    ) {
        match result {
            Ok(facts) => self.show_host_detail(host, facts),
            Err(error) => self.fail(error),
        }
    }

    /// Opens a job detail overlay from a job-detail answer, or reports its
    /// failure on the status line.
    pub fn apply_job_detail(&mut self, result: Result<JobDetail, OpsError>) {
        match result {
            Ok(detail) => self.show_job_detail(&detail),
            Err(error) => self.fail(error),
        }
    }

    /// Shows a labelled block of facts.
    pub fn show_detail(&mut self, title: String, body: Vec<String>) {
        self.overlay = Overlay::Detail { title, body };
    }
}

/// How many journal entries a job detail shows.
///
/// The tail, because the end of a job is what a post-mortem asks about: the
/// order of `cancel_requested`, `term_sent`, `kill_sent`, `killed`.
const LIFECYCLE_ROWS: usize = 12;

/// The `events` section of a job detail: a header saying how much
/// there is, then the last [`LIFECYCLE_ROWS`] entries in file order.
///
/// Nothing when the target wrote nothing, so a job from before the journal
/// existed looks as it always did. A schema the writer spelled differently
/// from the one this build knows is shown beside the event rather than hidden.
fn lifecycle_rows(detail: &JobDetail) -> Vec<String> {
    if detail.events.is_empty() && detail.events_skipped == 0 {
        return Vec::new();
    }
    let mut rows = Vec::with_capacity(LIFECYCLE_ROWS + 1);
    let mut header = format!("events      {} recorded", detail.events.len());
    if detail.events_skipped > 0 {
        let _ = write!(header, ", {} unreadable", detail.events_skipped);
    }
    let hidden = detail.events.len().saturating_sub(LIFECYCLE_ROWS);
    if hidden > 0 {
        let _ = write!(header, ", last {LIFECYCLE_ROWS} shown");
    }
    rows.push(header);
    for event in detail.events.iter().skip(hidden) {
        if event.schema == job::LIFECYCLE_EVENT_SCHEMA {
            rows.push(format!("  {}", event.event));
        } else {
            rows.push(format!("  {} ({})", event.event, event.schema));
        }
    }
    rows
}

/// The key presses the cockpit understands.
///
/// A small enum rather than crossterm's own type, so the state machine can be
/// driven from a test — and so a WASM build with a different event source has
/// something to map onto.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    /// A printable character.
    Char(char),
    /// Enter.
    Enter,
    /// Escape.
    Esc,
    /// Tab.
    Tab,
    /// Shift-Tab.
    BackTab,
    /// Backspace.
    Backspace,
    /// Arrow up.
    Up,
    /// Arrow down.
    Down,
}

/// The waits before each retry of a plan revocation that failed retryably.
///
/// A revocation that fails is otherwise left to the plan's 900 s TTL. Retrying
/// is safe because revoking is idempotent (a spent or unknown token is a
/// no-op), and bounded because a server that stays down must not be hammered:
/// three retries over about a minute and a quarter, then the TTL again.
pub const REVOKE_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_secs(2),
    Duration::from_secs(10),
    Duration::from_secs(60),
];

/// Failed attempts per plan token whose revocation is being retried.
///
/// Shared by both cockpits; each schedules the wait it is given with its own
/// clock (an `Instant` in the terminal, a browser timer in the web cockpit).
#[derive(Debug, Default, Clone)]
pub struct RevokeRetries {
    attempts: BTreeMap<String, usize>,
}

impl RevokeRetries {
    /// Records a failed revocation of `token` and returns how long to wait
    /// before trying again, or `None` when the failure is not retryable or
    /// the retries are spent (the plan is then left to its TTL).
    pub fn failed(&mut self, token: &str, retryable: bool) -> Option<Duration> {
        let attempt = self.attempts.get(token).copied().unwrap_or(0);
        match REVOKE_RETRY_DELAYS.get(attempt) {
            Some(delay) if retryable => {
                self.attempts.insert(token.to_owned(), attempt + 1);
                Some(*delay)
            }
            _ => {
                self.attempts.remove(token);
                None
            }
        }
    }

    /// Forgets `token` once its revocation has succeeded.
    pub fn settled(&mut self, token: &str) {
        self.attempts.remove(token);
    }

    /// Whether `token` has a retry outstanding.
    #[must_use]
    pub fn waiting(&self, token: &str) -> bool {
        self.attempts.contains_key(token)
    }

    /// Every token with a retry outstanding, forgotten: for a last attempt on
    /// the way out, when no later retry can run.
    pub fn take_all(&mut self) -> Vec<String> {
        mem::take(&mut self.attempts).into_keys().collect()
    }
}

#[cfg(test)]
#[path = "app/tests.rs"]
mod tests;
