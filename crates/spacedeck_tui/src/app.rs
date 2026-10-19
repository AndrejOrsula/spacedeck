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
use std::fmt::{self, Debug, Write as _};
use std::time::Duration;

use crate::ops::{
    CancelRequest, CapacityRow, ConfigHostRow, HistoryRow, JobDetail, JobListing, JobRow, Listing,
    LogChunk, PlanRow, ResumeRequest, RunRow, SessionRow, SetRow, SubmitRequest, SyncRequest,
    SyncRow, WakeRequest, WatchControlId, WatchEvent, WatchKind, WatchLifecycle, WatchStartRequest,
};
use spacedeck::recovery::{CapacityPolicy, RecoveryState};
use spacedeck::telemetry::{GpuMemoryStatus, GpuSample, HostSample};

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
        backend: spacedeck::session::Backend,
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
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let entries = self
            .0
            .iter()
            .map(|entry| {
                entry
                    .split_once('=')
                    .map_or_else(|| entry.clone(), |(name, _)| format!("{name}=[redacted]"))
            })
            .collect::<Vec<_>>();
        formatter.debug_list().entries(entries).finish()
    }
}

/// Debug view of free-form Run input. The face is not part of a selection
/// snapshot, so malformed or in-progress text is always masked.
struct RedactedEnvironmentText<'a>(&'a str);

impl Debug for RedactedEnvironmentText<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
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
    #[allow(clippy::too_many_lines)]
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => formatter.write_str("None"),
            Self::Quit => formatter.write_str("Quit"),
            Self::RefreshFleet => formatter.write_str("RefreshFleet"),
            Self::RefreshJobs => formatter.write_str("RefreshJobs"),
            Self::RefreshSessions => formatter.write_str("RefreshSessions"),
            Self::FetchLogs => formatter.write_str("FetchLogs"),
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
            Self::Cancel { job } => formatter.debug_struct("Cancel").field("job", job).finish(),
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
            Self::Ping { host } => formatter.debug_struct("Ping").field("host", host).finish(),
            Self::FreeSlots => formatter.write_str("FreeSlots"),
            Self::IdleGpus => formatter.write_str("IdleGpus"),
            Self::Wake { host } => formatter.debug_struct("Wake").field("host", host).finish(),
            Self::Ledger => formatter.write_str("Ledger"),
            Self::Checks => formatter.write_str("Checks"),
            Self::HostDetail { host } => formatter
                .debug_struct("HostDetail")
                .field("host", host)
                .finish(),
            Self::JobDetail { job } => formatter
                .debug_struct("JobDetail")
                .field("job", job)
                .finish(),
            Self::History => formatter.write_str("History"),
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
            Self::WatchHeartbeat => formatter.write_str("WatchHeartbeat"),
            Self::WatchStatus => formatter.write_str("WatchStatus"),
            Self::WatchStop => formatter.write_str("WatchStop"),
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
            Self::Plans => formatter.write_str("Plans"),
            Self::RevokePlan { token: _token } => formatter
                .debug_struct("RevokePlan")
                .field("token", &"[redacted]")
                .finish(),
            Self::ProposeHost { alias } => formatter
                .debug_struct("ProposeHost")
                .field("alias", alias)
                .finish(),
            Self::WriteHost { alias } => formatter
                .debug_struct("WriteHost")
                .field("alias", alias)
                .finish(),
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

        let name_start = index;
        while index < chars.len() && chars[index] != '=' && !chars[index].is_whitespace() {
            index += 1;
        }
        if index == name_start || chars.get(index) != Some(&'=') {
            return Err(BROWSER_ENV_INVALID);
        }
        let name: String = chars[name_start..index].iter().collect();
        index += 1;

        let mut value = String::new();
        let mut quote = None;
        while index < chars.len() {
            let character = chars[index];
            match quote {
                Some(delimiter) if character == delimiter => {
                    quote = None;
                    index += 1;
                }
                Some('"') | None if character == '\\' => {
                    let Some(next) = chars.get(index + 1).copied() else {
                        return Err(BROWSER_ENV_INVALID);
                    };
                    if quote.is_some() && !matches!(next, '\\' | '"' | '$' | '`' | '\n') {
                        value.push('\\');
                        index += 1;
                    } else {
                        if next != '\n' {
                            value.push(next);
                        }
                        index += 2;
                    }
                }
                None if character.is_whitespace() => break,
                None if character == '\'' || character == '"' => {
                    quote = Some(character);
                    index += 1;
                }
                Some(_) | None => {
                    value.push(character);
                    index += 1;
                }
            }
        }
        if quote.is_some() {
            return Err(BROWSER_ENV_INVALID);
        }
        assignments.push((name, value));
    }

    if spacedeck::env::SecretEnvironment::new(assignments.clone()).is_err() {
        return Err(BROWSER_ENV_INVALID);
    }
    Ok(assignments
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect())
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
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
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
    pub run_form: Option<(String, String, String, String, RunField)>,
    /// The submit modal's selected manifest and mutable options, when the jobs
    /// view is active.
    pub submit_form: Option<(usize, String, bool)>,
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

struct RedactedRunForm<'a>(&'a (String, String, String, String, RunField));

impl Debug for RedactedRunForm<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (hosts, command, cwd, environment, field) = self.0;
        formatter
            .debug_tuple("RunForm")
            .field(hosts)
            .field(command)
            .field(&if cwd.is_empty() { "" } else { "[redacted]" })
            .field(&RedactedEnvironmentText(environment))
            .field(field)
            .finish()
    }
}

impl Debug for SelectionIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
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
        if let Some((_, _, cwd, env, _)) = self.run_form.as_mut() {
            cwd.clear();
            env.clear();
        }
        if self.input.as_ref().is_some_and(|input| {
            matches!(&input.kind, InputKind::Run(RunField::Cwd | RunField::Env))
        }) {
            self.input = None;
        }
    }

    fn clear_private(&mut self) {
        self.clear_private_run();
        if let Some((_, token, _)) = self.submit_form.as_mut() {
            token.clear();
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
        mutating: bool,
    ) -> RequestTicket {
        self.observe(selection.clone());
        self.next_id = self.next_id.saturating_add(1);
        let ticket = RequestTicket {
            id: self.next_id,
            kind,
            selection,
            selection_generation: self.selection_generation,
            mutation_generation: self.mutation_generation,
            mutating,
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
    pub fn finish(&mut self, ticket: &RequestTicket, mutation_completed: bool) -> bool {
        let owned = self
            .active
            .get(&ticket.kind)
            .is_some_and(|active| active.id == ticket.id);
        if !owned {
            return false;
        }
        self.active.remove(&ticket.kind);
        if mutation_completed && ticket.mutating {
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
pub fn plan_text_with_jobs(
    summary: &str,
    hosts: &[String],
    jobs: &[spacedeck::manifest::JobPreview],
) -> String {
    let mut text = plan_text(summary, hosts);
    // Server summaries already carry these lines for the wire contract. The
    // structured field lets an older or native adapter supply them when its
    // summary does not; never render the same command matrix twice.
    let mut commands = String::new();
    spacedeck::manifest::append_command_previews(&mut commands, jobs);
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
pub fn run_closing_line(summary: &spacedeck::contract::Summary, distinct: usize) -> String {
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
        .flat_map(|part| {
            spacedeck::hostset::expand_rangeset(part).unwrap_or_else(|_| vec![part.to_owned()])
        })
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
    pub status: spacedeck::contract::HostStatus,
    /// The reason, when the source sent one.
    pub error: Option<String>,
}

/// The word a run row shows for a host outcome class.
#[must_use]
pub fn status_word(status: spacedeck::contract::HostStatus) -> &'static str {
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

/// Parsed arguments for the command-line run escape hatch.
type ParsedRun = (String, Vec<String>, Option<String>, Vec<String>);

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
    /// contended, and a poisoned lock still holds a cache that is checked
    /// against the buffer before it is used.
    search: std::sync::Mutex<SearchCache>,
    /// Lines handed out, by index or by a search scan: the work a draw does.
    #[cfg(test)]
    touched: std::sync::atomic::AtomicUsize,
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
        self.touched
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(line)
    }

    /// Calls `with` on the ascending indices of the lines containing `term`,
    /// case-insensitively.
    ///
    /// Only text appended since the last call is scanned, and nothing at all
    /// when the text and term are unchanged, so an idle redraw of a searched
    /// log costs what the visible lines cost.
    pub fn with_matches<R>(&self, term: &str, with: impl FnOnce(&[usize]) -> R) -> R {
        let mut cache = self
            .search
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cache.epoch != self.epoch || cache.term != term {
            *cache = SearchCache {
                epoch: self.epoch,
                term: term.to_owned(),
                needle: term.to_lowercase(),
                ..SearchCache::default()
            };
        }
        if cache.scanned != self.text.len() {
            if std::mem::take(&mut cache.tail_hit) {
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
        self.touched.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl std::ops::Deref for LogBuffer {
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
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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
    pub trends: crate::ops::Trends,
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
    pub live: Option<crate::ops::LiveRun>,
    /// Each host's answer so far, while a live run is in progress.
    pub live_partial: BTreeMap<String, spacedeck::contract::HostResult>,
    /// Hosts of the live run that have sent their `host_done`.
    pub live_done: BTreeSet<String>,
    /// How many hosts the live run was started on, when the executor knows.
    pub live_hosts: Option<usize>,
    /// Rows marked for the side-by-side diff.
    pub diff_marks: Vec<usize>,
    /// The diff view's last computed diff, keyed by its two rows.
    pub(crate) diff_cache: std::sync::Mutex<Option<DiffCache>>,
    /// How many times the diff was computed; used by tests to verify caching.
    #[cfg(test)]
    pub(crate) diff_evaluations: std::sync::atomic::AtomicUsize,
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
    pub checks: Vec<crate::ops::CheckRow>,
    /// The ledger's totals, once `L` has asked for them.
    pub ledger: Vec<crate::ops::LedgerRow>,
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
    pub theme: spacedeck::inventory::Theme,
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
    pub last_peek: Option<(String, String, spacedeck::session::Backend)>,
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
    /// Hosts whose retained jobs could not be pruned by the last successful
    /// jobs listing. A `View::Jobs` entry in [`Self::load_errors`] means these
    /// warnings describe the last successful listing and are stale.
    pub jobs_retention_warnings: Vec<String>,
    /// Hosts that did not answer the last session listing.
    pub sessions_unreachable: usize,
    /// The inventory's host names, when the data source can read them, so the
    /// first frame lists the fleet as probing rather than as nothing.
    pub expected_hosts: Vec<String>,
    /// The last completed transfer per sync profile, for its state column
    /// and `d`.
    pub sync_results: BTreeMap<String, crate::ops::SyncAnswer>,
    /// Whether an open session peek is re-read on the refresh interval.
    ///
    /// Its own flag, not `follow`: pausing a peek used to pause the log
    /// follow on another tab, because both keys toggled one boolean.
    pub repeek: bool,
}

impl Debug for App {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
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
        match self.view {
            View::Fleet => {
                identity.host = self.selected_host().map(|host| host.host.clone());
                identity.host_cursor = self.host_cursor;
            }
            View::Jobs => {
                identity.job = self.selected_job().map(|job| job.id.clone());
                identity.job_cursor = self.job_cursor;
                identity.jobs_all = self.jobs_all;
                identity.submit_form = matches!(self.overlay, Overlay::Submit).then(|| {
                    (
                        self.manifest_cursor,
                        self.submit_token.clone(),
                        self.submit_drain,
                    )
                });
                identity.submit_text_mode = self.submit_text_mode;
                identity.submit_text.clone_from(&self.submit_text);
            }
            View::Logs => {
                identity.log_job.clone_from(&self.log_job);
                identity.log_stderr = self.log_stderr;
            }
            View::Run => {
                identity.result_cursor = self.result_cursor;
                identity.run_form = Some((
                    self.run_hosts.clone(),
                    self.run_command.clone(),
                    self.run_cwd.clone(),
                    self.run_env.clone(),
                    self.run_field,
                ));
            }
            View::Sync => {
                identity.profile = self.selected_profile().map(|profile| profile.name.clone());
                identity.profile_cursor = self.profile_cursor;
                identity.sync_on.clone_from(&self.sync_on);
                identity.watch_operation.clone_from(&self.watch_operation);
            }
            View::Sessions => {
                identity.session = self
                    .selected_session()
                    .map(|session| (session.host.clone(), session.name.clone()));
                identity.session_cursor = self.session_cursor;
            }
            View::Config => {
                identity.plan = self
                    .config_plans
                    .get(self.config_cursor)
                    .map(|plan| plan.token.clone());
                identity.config_cursor = self.config_cursor;
                identity.config_pane = self.config_pane;
            }
        }
        identity
    }

    /// Starts a request and synchronises the compatibility busy marker.
    pub fn begin_request(&mut self, kind: RequestKind, mutating: bool) -> RequestTicket {
        let ticket = self
            .request_state
            .begin(self.selection_identity(), kind, mutating);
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
    pub fn finish_request(&mut self, ticket: &RequestTicket, mutation_completed: bool) -> bool {
        self.observe_selection();
        let accepted = self.request_state.finish(ticket, mutation_completed);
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
            3 => rows.sort_by_key(|h| std::cmp::Reverse(h.gpus.len())),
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
        let quit_armed = std::mem::take(&mut self.quit_armed);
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
            Overlay::Confirm { then, .. } => {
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
            Overlay::Submit => self.submit_key(key),
            // The help and detail overlays scroll, because on a short terminal
            // the view's own keys (or a verb list, or a peek) are the rows that
            // did not fit. Every other key closes them and is consumed doing
            // so: a key that closed the overlay and then also acted on the view
            // underneath is how `?` `Esc` `Esc` used to quit.
            Overlay::Help | Overlay::Detail { .. } => {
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
                        self.overlay = if std::mem::take(&mut self.help_returns_to_submit) {
                            Overlay::Submit
                        } else {
                            Overlay::None
                        };
                    }
                }
                Effect::None
            }
            Overlay::None => Effect::None,
        }
    }

    fn submit_key(&mut self, key: Key) -> Effect {
        match key {
            Key::Char('?') => {
                self.help_scroll = 0;
                self.help_returns_to_submit = true;
                self.overlay = Overlay::Help;
                Effect::None
            }
            Key::Esc | Key::Char('q') => {
                // Closing the picker also abandons the canonical request and
                // token that a previous preview retained. Keeping either one
                // would let a later Enter consume approval for a manifest the
                // operator no longer has on screen.
                let revoke = self.take_submit_plan_revoke();
                self.clear_confirmation();
                revoke
            }
            Key::Down | Key::Char('j') => {
                let len = self.manifests.len();
                if len > 0 {
                    let cursor = (self.manifest_cursor + 1).min(len - 1);
                    if cursor != self.manifest_cursor {
                        self.manifest_cursor = cursor;
                        return self.invalidate_submit_plan();
                    }
                }
                Effect::None
            }
            Key::Up | Key::Char('k') => {
                let cursor = self.manifest_cursor.saturating_sub(1);
                if cursor != self.manifest_cursor {
                    self.manifest_cursor = cursor;
                    return self.invalidate_submit_plan();
                }
                Effect::None
            }
            Key::Char('t') => {
                self.open_field(InputKind::SubmitToken);
                Effect::None
            }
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
                revoke
            }
            Key::Char('i') if self.submit_text_mode => {
                self.open_field(InputKind::SubmitText);
                Effect::None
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
                revoke
            }
            Key::Char('e') => match self.manifests.get(self.manifest_cursor) {
                Some(path) => Effect::Exec {
                    what: ExecTarget::EditManifest { path: path.clone() },
                    how: Placement::InPlace,
                },
                None => Effect::None,
            },
            Key::Char('p') => self.submit_effect(true),
            Key::Enter => {
                let effect = self.submit_effect(false);
                match effect {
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
                }
            }
            _ => Effect::None,
        }
    }

    fn submit_effect(&mut self, plan: bool) -> Effect {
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
            plan,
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
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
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
        if candidates.is_empty() {
            return false;
        }
        if candidates.len() == 1 && candidates[0] != token {
            if let Some(input) = self.input.as_mut() {
                input.buffer = format!("{}{}", &buffer[..start], candidates[0]);
            }
            self.status = format!("completed host set {}", candidates[0]);
            return true;
        }
        if candidates.len() > 1 {
            self.status = format!("matches: {}", candidates.join(" "));
            return true;
        }
        false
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
        let mut host_set = None;
        let mut explicit_on = false;
        let mut cwd = None;
        let mut env = Vec::new();
        let mut positional = Vec::new();
        let mut command = Vec::new();
        let mut command_mode = false;
        let mut index = 1;

        while index < argv.len() {
            let argument = &argv[index];
            if command_mode {
                command.push(argument.clone());
                index += 1;
                continue;
            }
            if argument == "--" {
                command_mode = true;
                index += 1;
                continue;
            }
            let value = |name: &str, index: &mut usize| {
                argv.get(index.saturating_add(1))
                    .cloned()
                    .ok_or_else(|| format!("{name} needs a value"))
            };
            match argument.as_str() {
                "--on" => {
                    host_set = Some(value("--on", &mut index)?);
                    explicit_on = true;
                    index += 2;
                }
                "--cwd" => {
                    cwd = Some(value("--cwd", &mut index)?);
                    index += 2;
                }
                "--env" => {
                    env.push(value("--env", &mut index)?);
                    index += 2;
                }
                flag if flag.starts_with('-') => {
                    return Err(format!("run option {flag} is unavailable in the cockpit"));
                }
                _ => {
                    positional.push(argument.clone());
                    index += 1;
                }
            }
        }

        if command.is_empty() {
            if explicit_on {
                command = positional;
            } else {
                let Some((set, rest)) = positional.split_first() else {
                    return Err("run needs a command after `--`".to_owned());
                };
                host_set = Some(set.clone());
                command = rest.to_vec();
            }
        } else if !positional.is_empty() {
            // Positional words before `--` are the CLI shorthand's host set;
            // accepting more than one would silently change command argv.
            if explicit_on || positional.len() > 1 {
                return Err("run has positional words before `--`".to_owned());
            }
            host_set = Some(positional[0].clone());
        }

        if command.is_empty() {
            return Err("run needs a command after `--`".to_owned());
        }
        Ok((
            host_set.unwrap_or_else(|| "@all".to_owned()),
            command,
            cwd,
            env,
        ))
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
    #[allow(clippy::too_many_lines)]
    pub fn parse_command(argv: &[String]) -> Result<Effect, String> {
        let verb = argv.first().map(String::as_str).unwrap_or_default();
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
        if matches!(
            verb,
            "status" | "gpus" | "jobs" | "sessions" | "history" | "config" | "plans"
        ) && let Some(extra) = argv.get(1)
        {
            return Err(format!(
                "{verb} takes no arguments; unexpected {extra}; :help lists what is"
            ));
        }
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
        let job_id = |text: String| {
            // A word that cannot be a job id is refused before a host
            // is asked, and before a confirmation offers to cancel it.
            spacedeck::job::JobId::parse(&text)
                .map(|_| text)
                .map_err(|error| error.to_string())
        };
        match verb {
            "run" => {
                let (host_set, command, cwd, env) = Self::parse_run(argv)?;
                Ok(Effect::Run {
                    host_set,
                    command,
                    cwd,
                    env,
                })
            }
            "status" | "gpus" => Ok(Effect::RefreshFleet),
            // `ping` alone re-reads the fleet, as `status` does; with a host
            // it asks that one.
            "ping" => {
                Ok(Self::positional(argv)
                    .map_or(Effect::RefreshFleet, |host| Effect::Ping { host }))
            }
            "jobs" => Ok(Effect::RefreshJobs),
            "job" => Self::positional(argv).map_or_else(
                || Err("job needs an id".to_owned()),
                |job| Ok(Effect::JobDetail { job: job_id(job)? }),
            ),
            "cancel" => Self::positional(argv).map_or_else(
                || Err("cancel needs a job id".to_owned()),
                |job| {
                    let job = job_id(job)?;
                    Ok(Effect::Confirm {
                        plan: format!("cancel {job}"),
                        then: Box::new(Effect::Cancel { job }),
                    })
                },
            ),
            "sessions" => Ok(Effect::RefreshSessions),
            "history" => Ok(Effect::History),
            "sync" => Self::positional(argv).map_or_else(
                || Err("sync needs a profile".to_owned()),
                |profile| {
                    Ok(Effect::Sync {
                        profile,
                        on: Self::on_option(argv)?,
                        // Always a plan first, whatever was typed: `:` is a
                        // faster way to reach a verb, not a way around the rail
                        // in front of it.
                        plan: true,
                    })
                },
            ),
            "resume" => {
                let on = Self::on_option(argv)?;
                let run_id = Self::run_id_option(argv)?;
                Self::positional(argv).map_or_else(
                    || Err("resume needs a manifest id".to_owned()),
                    |manifest| {
                        Ok(Effect::Resume {
                            manifest,
                            run_id,
                            on,
                        })
                    },
                )
            }
            "shell" => Self::positional(argv).map_or_else(
                || Err("shell needs a host".to_owned()),
                |host| {
                    Ok(Effect::Exec {
                        what: ExecTarget::Shell { host },
                        how: Placement::Suspend,
                    })
                },
            ),
            "submit" => Self::positional(argv).map_or_else(
                || Err("submit needs a manifest file".to_owned()),
                |manifest| {
                    Ok(Effect::Submit {
                        manifest,
                        token: String::new(),
                        on: Self::on_option(argv)?,
                        plan: true,
                    })
                },
            ),
            // Both land on the Config view's read, which is where the
            // inventory, the sets and the pending tokens all come from.
            "config" | "plans" => Ok(Effect::Plans),
            "" => Ok(Effect::None),
            other => Err(format!(
                "{other} is not a verb the cockpit can run (it runs {}); :help explains each",
                COMMAND_VERBS
                    .iter()
                    .map(|(verb, _)| *verb)
                    .collect::<Vec<_>>()
                    .join(" ")
            )),
        }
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
            View::Fleet => match self.selected_host() {
                Some(host) => Effect::HostDetail {
                    host: host.host.clone(),
                },
                None => Effect::None,
            },
            View::Jobs => match self.selected_job() {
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
            },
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
            View::Sync => match self.selected_profile().map(|p| p.name.clone()) {
                // Plan first, always. A push profile with a typo in `exclude`
                // is how a `.git/` lands on five hosts, and the dry run is the
                // only thing between the two.
                Some(profile) => Effect::Sync {
                    profile,
                    on: self.sync_on.clone(),
                    plan: true,
                },
                None => Effect::None,
            },
            View::Sessions => match self.selected_session() {
                Some(session) => {
                    if let Some(backend) = spacedeck::session::Backend::parse(&session.backend) {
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
            },
            View::Config => {
                if self.config_pane == 3 {
                    match self.candidates.get(self.config_cursor).cloned() {
                        Some(alias) => Effect::ProposeHost { alias },
                        None => Effect::None,
                    }
                } else {
                    Effect::None
                }
            }
            View::Logs => Effect::None,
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

    /// Starts folding a live run's events as they arrive.
    pub fn begin_live_run(&mut self, events: crate::ops::LiveRun) {
        self.live_ticket = Some(self.begin_request(RequestKind::Action, true));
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
        let Some(events) = &self.live else {
            return;
        };
        let mut done = false;
        let mut closed = false;
        let mut batch = Vec::new();
        loop {
            match events.try_recv() {
                Ok(event) => batch.push(event),
                Err(std::sync::mpsc::TryRecvError::Empty) => break,
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    closed = true;
                    break;
                }
            }
        }
        for event in &batch {
            if self.record_stream_event(event) {
                done = true;
                break;
            }
        }
        if !done && !batch.is_empty() {
            self.refold_live();
            self.update_live_running_status();
        }
        if done || closed {
            self.live = None;
            if let Some(ticket) = self.live_ticket.take() {
                // A closing summary means the mutation completed. A dropped
                // stream leaves the outcome unknown, so no completed mutation
                // generation is claimed; the status below tells the operator
                // that the remote side may still have work in flight.
                self.finish_request(&ticket, done);
            }
            if closed && !done {
                self.fail("run stream disconnected before its summary");
            }
        }
    }

    /// Drops a live stream whose remote outcome is unknown.
    pub fn abandon_live_run(&mut self) {
        self.live = None;
        if let Some(ticket) = self.live_ticket.take() {
            self.finish_request(&ticket, false);
        }
    }

    /// Records one event into the live run accumulators without refolding
    /// or status formatting. Returns `true` if this was the closing summary.
    fn record_stream_event(&mut self, event: &spacedeck::contract::StreamEvent) -> bool {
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
                self.live_done.insert(host.clone());
                if matches!(status, HostStatus::Unreachable | HostStatus::Cancelled)
                    || (*status == HostStatus::Failed && exit.is_none())
                {
                    self.run_outcomes.insert(
                        host.clone(),
                        HostOutcome {
                            status: *status,
                            error: error.clone(),
                        },
                    );
                } else {
                    self.run_outcomes.remove(host);
                }
            }
            StreamEvent::Sample { .. } => {}
            StreamEvent::Summary { summary, .. } => {
                self.refold_live();
                // The CLI's closing line, so a run that reached nobody does
                // not read as "1 distinct answer(s)".
                let line = run_closing_line(summary, self.run_results.len());
                if summary.failed > 0 || summary.unreachable > 0 || summary.cancelled > 0 {
                    self.fail(line);
                } else {
                    self.status = line;
                }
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
    pub fn absorb_stream_event(&mut self, event: &spacedeck::contract::StreamEvent) -> bool {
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
        let mut groups: Vec<(Option<HostOutcome>, Vec<spacedeck::contract::HostResult>)> =
            Vec::new();
        for result in self.live_partial.values() {
            let outcome = self.run_outcomes.get(&result.host).cloned();
            match groups.iter_mut().find(|(key, _)| *key == outcome) {
                Some((_, members)) => members.push(result.clone()),
                None => groups.push((outcome, vec![result.clone()])),
            }
        }
        self.run_results = groups
            .iter()
            .flat_map(|(_, members)| spacedeck::contract::fold_results(members))
            .map(|fold| RunRow {
                hosts: fold.label(),
                exit: fold.exit,
                output: fold.output.clone(),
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
    pub fn absorb_run_rows(
        &mut self,
        rows: Vec<RunRow>,
        outcomes: &[spacedeck::contract::HostResult],
    ) {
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
        let mut summary = spacedeck::contract::Summary::default();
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
        if summary.failed > 0 || summary.unreachable > 0 || summary.cancelled > 0 {
            self.fail(line);
        } else {
            self.status = line;
        }
    }

    /// Calls `with` on the unified diff text and hunk count of `from` and
    /// `to`, computing them only when the pair differs from the last call's.
    pub fn with_diff<R>(
        &self,
        from: &RunRow,
        to: &RunRow,
        with: impl FnOnce(&str, usize) -> R,
    ) -> R {
        let mut slot = self
            .diff_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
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
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let (text, hunks) =
                    spacedeck::diff::unified(&from.output, &to.output, &from.hosts, &to.hosts);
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
        self.diff_evaluations
            .load(std::sync::atomic::Ordering::Relaxed)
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
    pub fn absorb_jobs(&mut self, jobs: Vec<JobRow>) {
        let selected = self.selected_rows();
        self.jobs = jobs;
        self.jobs_retention_warnings.clear();
        self.jobs_loaded = true;
        self.load_errors.remove(&View::Jobs);
        self.reselect(selected);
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
        self.sessions_unreachable = listing.unreachable;
        self.absorb_sessions(listing.rows);
    }

    /// Records a completed sync transfer: its state column, `d`, and a
    /// status line that is a failure when any host failed.
    pub fn absorb_sync_result(&mut self, answer: crate::ops::SyncAnswer) {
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
        if event.schema == spacedeck::job::LIFECYCLE_EVENT_SCHEMA {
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
        std::mem::take(&mut self.attempts).into_keys().collect()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn a_retryable_revocation_failure_is_retried_three_times_then_left_to_its_ttl() {
        let mut retries = RevokeRetries::default();
        let waits: Vec<_> = (0..4).map(|_| retries.failed("plan", true)).collect();
        assert_eq!(
            waits,
            [
                Some(REVOKE_RETRY_DELAYS[0]),
                Some(REVOKE_RETRY_DELAYS[1]),
                Some(REVOKE_RETRY_DELAYS[2]),
                None
            ]
        );
        assert!(!retries.waiting("plan"));
        // A refusal (an expired credential, say) is not retried at all.
        assert_eq!(retries.failed("refused", false), None);
        assert!(!retries.waiting("refused"));
        // Success forgets the count, so a later failure starts afresh.
        assert_eq!(retries.failed("ok", true), Some(REVOKE_RETRY_DELAYS[0]));
        retries.settled("ok");
        assert!(!retries.waiting("ok"));
        assert_eq!(retries.failed("ok", true), Some(REVOKE_RETRY_DELAYS[0]));
        assert_eq!(retries.take_all(), ["ok"]);
        assert!(!retries.waiting("ok"));
    }

    fn job(id: &str) -> JobRow {
        JobRow {
            id: id.to_owned(),
            run_id: None,
            host: "edge".to_owned(),
            tag: None,
            manifest: None,
            gang: None,
            status: spacedeck::job::JobStatus::Running,
            liveness_error: None,
        }
    }

    fn host(name: &str, reachable: bool) -> HostSample {
        HostSample {
            host: name.to_owned(),
            reachable,
            ..HostSample::default()
        }
    }

    fn app() -> App {
        let mut app = App::new(Vec::new());
        app.jobs = vec![job("sd-a"), job("sd-b"), job("sd-c")];
        app
    }

    #[test]
    fn jobs_diagnostics_keep_rows_unreachable_and_liveness_distinct() {
        let mut app = App::new(Vec::new());
        let mut row = job("sd-a");
        row.liveness_error = Some("status probe timed out".to_owned());

        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing {
                rows: vec![row],
                unreachable: 2,
            },
            retention_warnings: vec!["edge".to_owned()],
        });

        assert_eq!(app.jobs.len(), 1);
        assert_eq!(
            app.jobs[0].liveness_error.as_deref(),
            Some("status probe timed out")
        );
        assert_eq!(app.jobs_unreachable, 2);
        assert_eq!(app.jobs_retention_warnings, ["edge"]);
        assert!(!app.load_errors.contains_key(&View::Jobs));
    }

    #[test]
    fn successful_jobs_refresh_replaces_rows_counts_and_warnings() {
        let mut app = App::new(Vec::new());
        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing {
                rows: vec![job("old")],
                unreachable: 3,
            },
            retention_warnings: vec!["edge".to_owned()],
        });
        app.load_failed(View::Jobs, "temporary read failure");

        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing {
                rows: vec![job("new")],
                unreachable: 1,
            },
            retention_warnings: Vec::new(),
        });

        assert_eq!(
            app.jobs
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            ["new"]
        );
        assert_eq!(app.jobs_unreachable, 1);
        assert!(app.jobs_retention_warnings.is_empty());
        assert!(!app.load_errors.contains_key(&View::Jobs));
    }

    #[test]
    fn legacy_jobs_absorption_clears_retention_warnings() {
        let mut app = App::new(Vec::new());
        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing::complete(vec![job("old")]),
            retention_warnings: vec!["edge".to_owned()],
        });

        app.absorb_jobs(vec![job("plain")]);
        assert!(app.jobs_retention_warnings.is_empty());

        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing::complete(vec![job("old")]),
            retention_warnings: vec!["edge".to_owned()],
        });
        app.absorb_jobs_listing(Listing {
            rows: vec![job("listed")],
            unreachable: 4,
        });
        assert!(app.jobs_retention_warnings.is_empty());
        assert_eq!(app.jobs_unreachable, 4);
    }

    #[test]
    fn failed_jobs_refresh_keeps_last_result_and_marks_it_stale_by_load_error() {
        let mut app = App::new(Vec::new());
        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing {
                rows: vec![job("retained")],
                unreachable: 2,
            },
            retention_warnings: vec!["edge".to_owned()],
        });

        app.load_failed(View::Jobs, "jobs service unavailable");

        assert_eq!(
            app.jobs
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            ["retained"]
        );
        assert_eq!(app.jobs_unreachable, 2);
        assert_eq!(app.jobs_retention_warnings, ["edge"]);
        assert_eq!(
            app.load_errors.get(&View::Jobs).map(String::as_str),
            Some("jobs service unavailable")
        );
    }

    #[test]
    fn jobs_diagnostic_absorption_preserves_input_and_in_range_cursor() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.job_cursor = 1;
        app.input = Some(Input {
            kind: InputKind::Filter,
            buffer: "sd-".to_owned(),
        });
        let input = app.input.clone();

        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing::complete(vec![job("sd-a"), job("sd-b"), job("sd-c")]),
            retention_warnings: Vec::new(),
        });

        assert_eq!(app.input, input);
        assert_eq!(app.job_cursor, 1);
    }

    #[test]
    fn browser_environment_parser_removes_quotes_without_evaluating_values() {
        let parsed = parse_browser_environment(
            "TOKEN='secret value' MODE=\"fast $HOME\" LITERAL='$(printf nope)' EMPTY=\"\"",
        );
        assert_eq!(
            parsed.unwrap(),
            vec![
                "TOKEN=secret value",
                "MODE=fast $HOME",
                "LITERAL=$(printf nope)",
                "EMPTY=",
            ]
        );
    }

    #[test]
    fn browser_environment_parser_preserves_literal_backslashes() {
        assert_eq!(
            parse_browser_environment(
                r#"WINDOWS="C:\tmp\dir" REGEX="a\.b" ESCAPED="a\\b\"c\$d\`e" SINGLE='C:\tmp\dir' BARE=a\\b\ c"#,
            )
            .unwrap(),
            vec![
                r"WINDOWS=C:\tmp\dir",
                r"REGEX=a\.b",
                "ESCAPED=a\\b\"c$d`e",
                r"SINGLE=C:\tmp\dir",
                r"BARE=a\b c",
            ]
        );
        assert_eq!(
            parse_browser_environment("CONTINUED=\"one\\\ntwo\" OUTSIDE=one\\\ntwo").unwrap(),
            vec!["CONTINUED=onetwo", "OUTSIDE=onetwo"]
        );
    }

    #[test]
    fn browser_environment_parser_rejects_malformed_input_without_echoing_it() {
        let invalid = "TOKEN='do-not-echo";
        let error = parse_browser_environment(invalid).unwrap_err();
        assert_eq!(error, BROWSER_ENV_INVALID);
        assert!(!error.contains("do-not-echo"));
        assert_eq!(
            parse_browser_environment("TOKEN=one TOKEN=two").unwrap_err(),
            BROWSER_ENV_INVALID
        );
    }

    #[test]
    fn browser_environment_parser_enforces_duplicate_and_private_input_limits() {
        let too_many = (0..=spacedeck::env::MAX_SECRET_ENV_ENTRIES)
            .map(|index| format!("V{index}="))
            .collect::<Vec<_>>()
            .join(" ");
        assert_eq!(
            parse_browser_environment(&too_many),
            Err(BROWSER_ENV_INVALID)
        );

        let too_large = format!("TOKEN={}", "x".repeat(spacedeck::env::MAX_SECRET_ENV_BYTES));
        assert_eq!(
            parse_browser_environment(&too_large),
            Err(BROWSER_ENV_INVALID)
        );
        assert_eq!(
            parse_browser_environment("EMPTY='' EMPTY=second"),
            Err(BROWSER_ENV_INVALID)
        );
        assert_eq!(
            parse_browser_environment("EMPTY= QUOTED=\"\""),
            Ok(vec!["EMPTY=".to_owned(), "QUOTED=".to_owned()])
        );
    }

    #[test]
    fn browser_run_keeps_explicit_values_and_native_run_keeps_names() {
        let mut browser = App::new(Vec::new());
        browser.face = Face::Browser;
        browser.view = View::Run;
        browser.run_command = "printf".to_owned();
        browser.run_env = r"TOKEN='secret value'".to_owned();
        assert_eq!(
            browser.on_key(Key::Enter),
            Effect::Run {
                host_set: "@all".to_owned(),
                command: vec!["printf".to_owned()],
                cwd: None,
                env: vec!["TOKEN=secret value".to_owned()],
            }
        );

        let mut native = App::new(Vec::new());
        native.view = View::Run;
        native.run_command = "printf".to_owned();
        native.run_env = "TOKEN".to_owned();
        assert_eq!(
            native.on_key(Key::Enter),
            Effect::Run {
                host_set: "@all".to_owned(),
                command: vec!["printf".to_owned()],
                cwd: None,
                env: vec!["TOKEN".to_owned()],
            }
        );
    }

    #[test]
    fn browser_environment_display_redacts_values_and_invalid_input() {
        let visible = display_run_environment(Face::Browser, "TOKEN='secret value' MODE=fast");
        assert_eq!(visible, "TOKEN=[redacted] MODE=[redacted]");
        assert!(!visible.contains("secret"));
        assert_eq!(
            display_run_environment(Face::Browser, "TOKEN='secret"),
            "[invalid private environment]"
        );
        assert_eq!(
            display_run_environment(Face::Terminal, "TOKEN MODE"),
            "TOKEN MODE"
        );
    }

    #[test]
    fn browser_environment_debug_redacts_form_and_effect_values() {
        let mut app = App::new(Vec::new());
        app.face = Face::Browser;
        app.run_env = "TOKEN='secret value'".to_owned();
        app.input = Some(Input {
            kind: InputKind::Run(RunField::Env),
            buffer: "TOKEN=secret value".to_owned(),
        });
        let debug = format!("{app:?}");
        assert!(!debug.contains("secret"), "{debug}");
        assert!(debug.contains("TOKEN=[redacted]"), "{debug}");

        app.run_env = "raw-sentinel-secret".to_owned();
        let debug = format!("{app:?}");
        assert!(!debug.contains("raw-sentinel-secret"), "{debug}");
        assert!(debug.contains("[redacted]"), "{debug}");

        let input = Input {
            kind: InputKind::SubmitText,
            buffer: "submit-sentinel".to_owned(),
        };
        let debug = format!("{input:?}");
        assert!(!debug.contains("submit-sentinel"), "{debug}");

        let effect = Effect::Run {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: vec!["TOKEN=secret value".to_owned()],
        };
        let debug = format!("{effect:?}");
        assert!(!debug.contains("secret"), "{debug}");
        assert!(debug.contains("TOKEN=[redacted]"), "{debug}");

        let effect = Effect::ConfirmRun {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
            plan_token: "plan-sentinel".to_owned(),
        };
        let debug = format!("{effect:?}");
        assert!(!debug.contains("plan-sentinel"), "{debug}");
        assert!(debug.contains("[redacted]"), "{debug}");

        let effect = Effect::RevokePlan {
            token: "plan-sentinel".to_owned(),
        };
        let debug = format!("{effect:?}");
        assert!(!debug.contains("plan-sentinel"), "{debug}");
        assert!(debug.contains("[redacted]"), "{debug}");

        let identity = SelectionIdentity {
            run_form: Some((
                "@all".to_owned(),
                "true".to_owned(),
                String::new(),
                "TOKEN='secret value'".to_owned(),
                RunField::Env,
            )),
            plan: Some("plan-sentinel".to_owned()),
            ..SelectionIdentity::default()
        };
        let debug = format!("{identity:?}");
        assert!(!debug.contains("secret"), "{debug}");
        assert!(!debug.contains("plan-sentinel"), "{debug}");
        assert!(debug.contains("TOKEN=[redacted]"), "{debug}");

        let identity = SelectionIdentity {
            run_form: Some((
                "@all".to_owned(),
                "true".to_owned(),
                String::new(),
                "raw-sentinel-secret".to_owned(),
                RunField::Env,
            )),
            ..SelectionIdentity::default()
        };
        let debug = format!("{identity:?}");
        assert!(!debug.contains("raw-sentinel-secret"), "{debug}");
        assert!(debug.contains("[redacted]"), "{debug}");
    }

    #[test]
    fn browser_environment_debug_redacts_cwd_and_inline_submit() {
        let cwd = "cwd-private-sentinel";
        let run = Effect::Run {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: Some(cwd.to_owned()),
            env: Vec::new(),
        };
        let confirm_run = Effect::ConfirmRun {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: Some(cwd.to_owned()),
            env: Vec::new(),
            plan_token: "plan-private-sentinel".to_owned(),
        };
        let confirm_submit = Effect::Confirm {
            plan: "submit 3 jobs".to_owned(),
            then: Box::new(Effect::Submit {
                manifest: "[env]\nTOKEN='submit-private-sentinel'".to_owned(),
                token: "submission-token-sentinel".to_owned(),
                on: None,
                plan: false,
            }),
        };
        let input = Input {
            kind: InputKind::Run(RunField::Cwd),
            buffer: cwd.to_owned(),
        };
        let mut app = App::new(Vec::new());
        app.face = Face::Browser;
        app.view = View::Run;
        app.run_cwd = cwd.to_owned();
        app.input = Some(input.clone());
        let ticket = app.begin_request(RequestKind::Action, true);
        for debug in [
            format!("{run:?}"),
            format!("{confirm_run:?}"),
            format!("{confirm_submit:?}"),
            format!("{input:?}"),
            format!("{ticket:?}"),
            format!("{app:?}"),
        ] {
            for private in [
                cwd,
                "plan-private-sentinel",
                "submit-private-sentinel",
                "submission-token-sentinel",
            ] {
                assert!(!debug.contains(private), "{debug}");
            }
        }
    }

    #[test]
    fn clearing_private_run_state_drops_replay_and_input_copies() {
        let mut app = App::new(Vec::new());
        app.run_cwd = "/private".to_owned();
        app.run_env = "TOKEN=secret".to_owned();
        app.last_run_cwd = Some("/private".to_owned());
        app.last_run_env = vec!["TOKEN=secret".to_owned()];
        app.input = Some(Input {
            kind: InputKind::Run(RunField::Env),
            buffer: "TOKEN=secret".to_owned(),
        });
        app.clear_private_run_state();
        assert!(app.run_cwd.is_empty());
        assert!(app.run_env.is_empty());
        assert!(app.last_run_cwd.is_none());
        assert!(app.last_run_env.is_empty());
        assert!(app.input.is_none());
    }

    #[test]
    fn clearing_stale_run_form_preserves_submit_input_and_fences() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.overlay = Overlay::Submit;
        app.run_env = "TOKEN=old".to_owned();
        app.submit_text = "new draft".to_owned();
        app.submit_token = "new token".to_owned();
        let input = Input {
            kind: InputKind::SubmitText,
            buffer: "new editor text".to_owned(),
        };
        app.input = Some(input.clone());
        let ticket = app.begin_request(RequestKind::Action, false);

        assert!(app.clear_private_run_form_if_matches("", "TOKEN=old", Some(&input)));

        assert!(app.run_env.is_empty());
        assert_eq!(app.input, Some(input.clone()));
        for selection in [
            &app.request_state
                .active
                .get(&RequestKind::Action)
                .unwrap()
                .selection,
            app.request_state.last_selection.as_ref().unwrap(),
        ] {
            assert_eq!(selection.submit_text, "new draft");
            assert_eq!(selection.input, Some(input.clone()));
            assert_eq!(selection.submit_form.as_ref().unwrap().1, "new token");
        }
        assert_eq!(
            app.request_state
                .active
                .get(&RequestKind::Action)
                .unwrap()
                .id,
            ticket.id
        );
    }

    #[test]
    fn clearing_private_run_state_scrubs_request_fences_without_resetting_identity() {
        let mut app = App::new(Vec::new());
        app.view = View::Run;
        app.run_cwd = "/private".to_owned();
        app.run_env = "TOKEN=secret".to_owned();
        app.input = Some(Input {
            kind: InputKind::Run(RunField::Env),
            buffer: "TOKEN=secret".to_owned(),
        });
        let ticket = app.begin_request(RequestKind::Action, true);
        let selection_generation = app.request_state.selection_generation();
        let mutation_generation = app.request_state.mutation_generation();

        app.clear_private_run_state();

        let active = app
            .request_state
            .active
            .get(&RequestKind::Action)
            .expect("the request identity remains active");
        for selection in [
            &active.selection,
            app.request_state
                .last_selection
                .as_ref()
                .expect("the last selection remains fenced"),
        ] {
            assert!(
                selection
                    .run_form
                    .as_ref()
                    .is_some_and(|form| { form.2.is_empty() && form.3.is_empty() })
            );
            assert!(selection.input.is_none());
        }
        assert_eq!(active.id, ticket.id);
        assert_eq!(active.selection_generation, ticket.selection_generation);
        assert_eq!(
            app.request_state.selection_generation(),
            selection_generation
        );
        assert_eq!(app.request_state.mutation_generation(), mutation_generation);
    }

    /// Any declined plan is revoked, not only a wake: the token shown with the
    /// overlay is the one revoked, and a confirmation without a token sends
    /// nothing.
    #[test]
    fn declining_any_tokened_confirmation_revokes_exactly_its_plan() {
        let mut app = App::new(Vec::new());
        app.show_confirmation(
            "cancel job sd-1".to_owned(),
            Effect::Cancel {
                job: "sd-1".to_owned(),
            },
            Some("plan-cancel".to_owned()),
            None,
            Some("cancel".to_owned()),
        );
        assert_eq!(
            app.on_key(Key::Esc),
            Effect::RevokePlan {
                token: "plan-cancel".to_owned()
            }
        );
        assert!(matches!(app.overlay, Overlay::None));
        assert!(app.confirmation.is_none());

        app.show_confirmation(
            "cancel job sd-2".to_owned(),
            Effect::Cancel {
                job: "sd-2".to_owned(),
            },
            None,
            None,
            None,
        );
        assert_eq!(app.on_key(Key::Char('n')), Effect::None);
        assert!(matches!(app.overlay, Overlay::None));
    }

    #[test]
    fn expiring_any_tokened_confirmation_revokes_its_plan() {
        let mut app = App::new(Vec::new());
        app.show_confirmation(
            "resume manifest.toml".to_owned(),
            Effect::Resume {
                manifest: "manifest.toml".to_owned(),
                run_id: None,
                on: None,
            },
            Some("plan-resume".to_owned()),
            Some(10),
            Some("resume".to_owned()),
        );
        app.now_ms = Some(10_000);

        assert_eq!(
            app.on_key(Key::Char('y')),
            Effect::RevokePlan {
                token: "plan-resume".to_owned()
            }
        );
        assert!(matches!(app.overlay, Overlay::None));
        assert!(app.confirmation.is_none());
        assert!(app.pending_plan.is_none());
    }

    /// `W` asks before it sends, whatever the host count.
    ///
    /// The key asks the backend for a plan (the executors send an unapproved
    /// wake as a plan request); the confirmation is that plan, and only `y`
    /// on it raises the wake that sends.
    #[test]
    fn waking_a_host_is_confirmed_first_and_the_key_alone_sends_nothing() {
        let mut app = App::new(Vec::new());
        app.hosts = vec![host("edge", true)];
        app.view = View::Fleet;
        assert_eq!(
            app.on_key(Key::Char('W')),
            Effect::Wake {
                host: "edge".to_owned()
            }
        );
        assert!(app.pending_plan.is_none(), "the key carries no approval");
        // The backend's plan arrives and is shown.
        app.set_pending_plan(PendingPlan::Wake(WakeRequest::new("edge")));
        app.show_confirmation(
            "wake host edge".to_owned(),
            Effect::Wake {
                host: "edge".to_owned(),
            },
            Some("plan-1".to_owned()),
            None,
            Some("wake".to_owned()),
        );
        // Declining sends no wake; it revokes the declined plan, and only it.
        assert_eq!(
            app.on_key(Key::Char('n')),
            Effect::RevokePlan {
                token: "plan-1".to_owned()
            }
        );
        assert!(matches!(app.overlay, Overlay::None));
        assert!(app.pending_plan.is_none());
        assert!(app.confirmation.is_none());
        // Accepting is what raises it, with the plan retained for the executor.
        app.set_pending_plan(PendingPlan::Wake(WakeRequest::new("edge")));
        app.show_confirmation(
            "wake host edge".to_owned(),
            Effect::Wake {
                host: "edge".to_owned(),
            },
            Some("plan-1".to_owned()),
            None,
            Some("wake".to_owned()),
        );
        assert_eq!(
            app.on_key(Key::Char('y')),
            Effect::Wake {
                host: "edge".to_owned()
            }
        );
        assert!(app.pending_plan.is_some());
    }

    /// The two panels are toggles: a second press puts the table back.
    #[test]
    fn the_ledger_and_the_self_check_close_the_way_they_opened() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        assert_eq!(app.on_key(Key::Char('L')), Effect::Ledger);
        app.ledger = vec![crate::ops::LedgerRow {
            key: "sweep".to_owned(),
            jobs: 1,
            slot_hours: 0.5,
        }];
        assert_eq!(app.on_key(Key::Char('L')), Effect::None);
        assert!(app.ledger.is_empty());

        app.view = View::Config;
        assert_eq!(app.on_key(Key::Char('d')), Effect::Checks);
        app.checks = vec![crate::ops::CheckRow {
            name: "state".to_owned(),
            verdict: "ok".to_owned(),
            detail: "somewhere".to_owned(),
        }];
        assert_eq!(app.on_key(Key::Char('d')), Effect::None);
        assert!(app.checks.is_empty());
    }

    #[test]
    fn tab_cycles_through_every_view_and_comes_back() {
        let mut app = app();
        let mut seen = vec![app.view];
        for _ in 0..View::ALL.len() {
            app.on_key(Key::Tab);
            seen.push(app.view);
        }
        assert_eq!(seen.first(), seen.last());
        assert_eq!(seen.len() - 1, View::ALL.len());
    }

    #[test]
    fn number_keys_jump_straight_to_a_view_including_the_two_new_ones() {
        let mut app = app();
        app.on_key(Key::Char('3'));
        assert_eq!(app.view, View::Logs);
        app.on_key(Key::Char('6'));
        assert_eq!(app.view, View::Sessions);
        app.on_key(Key::Char('7'));
        assert_eq!(app.view, View::Config);
        app.on_key(Key::Char('1'));
        assert_eq!(app.view, View::Fleet);
    }

    #[test]
    fn the_cursor_stops_at_the_ends_rather_than_wrapping() {
        // A list that jumps from the bottom to the top on one keypress is how
        // an operator cancels the wrong job.
        let mut app = app();
        app.view = View::Jobs;
        for _ in 0..10 {
            app.on_key(Key::Down);
        }
        assert_eq!(app.job_cursor, 2);
        for _ in 0..10 {
            app.on_key(Key::Up);
        }
        assert_eq!(app.job_cursor, 0);
    }

    /// The global keys are global — including in the Run view, which is the one
    /// place they were not.
    ///
    /// The first cockpit routed every printable character into whichever Run
    /// field had focus, so `?`, `/`, `j` and `k` silently did nothing on one
    /// screen out of five and the status line never said why. Focus is explicit
    /// now: a field is entered with `i`, and until then `q` quits everywhere.
    #[test]
    fn the_global_keys_reach_every_view_when_no_field_has_focus() {
        for view in View::ALL {
            let mut quitter = app();
            quitter.view = view;
            assert_eq!(quitter.on_key(Key::Char('q')), Effect::Quit, "{view:?}");

            let mut helper = app();
            helper.view = view;
            helper.on_key(Key::Char('?'));
            assert_eq!(helper.overlay, Overlay::Help, "{view:?}");
        }
    }

    #[test]
    fn typing_into_a_field_does_not_quit_and_esc_gives_the_keys_back() {
        // The bug this exists for: a cockpit where typing `q` into a command
        // field exits and eats what you were writing.
        let mut app = app();
        app.view = View::Run;
        app.run_field = RunField::Command;
        app.on_key(Key::Char('i'));
        for c in "uname -sq".chars() {
            app.on_key(Key::Char(c));
        }
        assert!(!app.quit);
        assert_eq!(app.input.as_ref().unwrap().buffer, "uname -sq");

        app.on_key(Key::Esc);
        assert!(app.input.is_none());
        // And now `q` means quit again, which is the half that was missing.
        assert_eq!(app.on_key(Key::Char('q')), Effect::Quit);
    }

    #[test]
    fn a_committed_field_lands_in_the_state_it_was_typed_for() {
        let mut app = app();
        app.view = View::Run;
        app.run_field = RunField::Command;
        app.on_key(Key::Char('i'));
        for c in "hostname".chars() {
            app.on_key(Key::Char(c));
        }
        app.on_key(Key::Enter);
        assert_eq!(app.run_command, "hostname");
        assert!(app.input.is_none());
    }

    #[test]
    fn rerun_keeps_the_working_directory_and_environment_from_the_last_run() {
        let mut app = app();
        app.view = View::Run;
        app.run_hosts = "@work".to_owned();
        app.run_command = "python train.py".to_owned();
        app.run_cwd = "/srv/project".to_owned();
        app.run_env = "WANDB_MODE CUDA_VISIBLE_DEVICES".to_owned();
        let first = app.on_key(Key::Enter);
        assert_eq!(
            first,
            Effect::Run {
                host_set: "@work".to_owned(),
                command: vec!["python".to_owned(), "train.py".to_owned()],
                cwd: Some("/srv/project".to_owned()),
                env: vec!["WANDB_MODE".to_owned(), "CUDA_VISIBLE_DEVICES".to_owned()],
            }
        );

        app.run_cwd = "/tmp".to_owned();
        app.run_env = "OTHER".to_owned();
        assert_eq!(app.on_key(Key::Char('!')), first);
    }

    #[test]
    fn submit_picker_edits_invalidate_an_old_preview() {
        let mut app = app();
        app.overlay = Overlay::Submit;
        app.manifests = vec!["a.toml".to_owned(), "b.toml".to_owned()];
        app.submit_plan_lines = vec!["old preview".to_owned()];
        app.submit_plan_token = Some("plan-1".to_owned());
        app.submit_plan_expires_at = Some(42);
        app.set_pending_plan(PendingPlan::Submit(SubmitRequest::file(
            "a.toml", "submit-1",
        )));

        app.on_key(Key::Down);
        assert_eq!(app.manifest_cursor, 1);
        assert!(app.submit_plan_lines.is_empty());
        assert!(app.submit_plan_token.is_none());
        assert!(app.submit_plan_expires_at.is_none());
        assert!(app.pending_plan.is_none());

        app.submit_plan_lines = vec!["another preview".to_owned()];
        app.submit_plan_token = Some("plan-2".to_owned());
        app.set_pending_plan(PendingPlan::Submit(SubmitRequest::file(
            "b.toml", "submit-2",
        )));
        app.submit_drain = false;
        app.on_key(Key::Char('d'));
        assert!(app.submit_plan_lines.is_empty());
        assert!(app.submit_plan_token.is_none());
        assert!(app.pending_plan.is_none());
    }

    #[test]
    fn submit_preview_revokes_once_when_dismissed_or_edited() {
        fn preview() -> App {
            let mut app = app();
            app.overlay = Overlay::Submit;
            app.manifests = vec!["a.toml".to_owned(), "b.toml".to_owned()];
            app.show_submit_plan(
                vec!["preview".to_owned()],
                Some("old-token".to_owned()),
                Some(42),
            );
            app
        }
        let revoke = Effect::RevokePlan {
            token: "old-token".to_owned(),
        };

        for key in [Key::Esc, Key::Char('q'), Key::Char('d'), Key::Down] {
            let mut app = preview();
            assert_eq!(app.on_key(key), revoke);
            assert_eq!(app.on_key(Key::Char('d')), Effect::None);
        }

        let mut app = preview();
        app.on_key(Key::Char('t'));
        assert_eq!(app.on_key(Key::Char('x')), revoke);
        assert_eq!(app.on_key(Key::Backspace), Effect::None);

        let mut app = preview();
        app.on_key(Key::Char('t'));
        assert_eq!(app.on_key(Key::Esc), Effect::None);
        assert_eq!(app.submit_plan_token.as_deref(), Some("old-token"));
    }

    #[test]
    fn submit_preview_is_not_revoked_by_focus_or_consumed_submit() {
        let mut app = app();
        app.overlay = Overlay::Submit;
        app.manifests = vec!["a.toml".to_owned()];
        app.show_submit_plan(
            vec!["preview".to_owned()],
            Some("old-token".to_owned()),
            Some(42),
        );
        app.on_key(Key::Char('t'));
        assert_eq!(app.on_key(Key::Esc), Effect::None);
        assert_eq!(app.submit_plan_token.as_deref(), Some("old-token"));

        // Enter from the plan picker consumes the approval path without
        // revoking the token while it moves into confirmation.
        assert!(matches!(app.on_key(Key::Enter), Effect::None));
        assert_eq!(app.submit_plan_token.as_deref(), Some("old-token"));
        assert!(matches!(
            app.on_key(Key::Char('y')),
            Effect::Submit { plan: false, .. }
        ));
        assert_eq!(app.submit_plan_token.as_deref(), Some("old-token"));
    }

    /// The exact keys a help row names, as the state machine spells them.
    ///
    /// Tokens rather than a substring over the joined key column: the old
    /// check passed `e`, `n`, `t` and `r` because the word "enter" contains
    /// them.
    fn documented_keys(bindings: &[(&str, &str)]) -> Vec<Key> {
        let mut keys = Vec::new();
        for (column, _) in bindings {
            if *column == "/" {
                keys.push(Key::Char('/'));
                continue;
            }
            for token in column
                .split(' ')
                .filter(|token| !token.is_empty() && *token != "/")
            {
                match token {
                    "1-7" => keys.extend(('1'..='7').map(Key::Char)),
                    "tab" => keys.push(Key::Tab),
                    "shift-tab" => keys.push(Key::BackTab),
                    "enter" => keys.push(Key::Enter),
                    "esc" => keys.push(Key::Esc),
                    "up" => keys.push(Key::Up),
                    "down" => keys.push(Key::Down),
                    // Chords the native loop reads before the state machine,
                    // and the words of "other keys".
                    "ctrl-c" | "^t" | "other" | "keys" => {}
                    single if single.chars().count() == 1 => {
                        keys.push(Key::Char(single.chars().next().unwrap()));
                    }
                    other => panic!("help key {other:?} is not a key this test knows"),
                }
            }
        }
        keys
    }

    /// Every key the cockpit can receive: printable ASCII and the named keys.
    fn every_key() -> Vec<Key> {
        (' '..='~')
            .map(Key::Char)
            .chain([
                Key::Enter,
                Key::Esc,
                Key::Tab,
                Key::BackTab,
                Key::Backspace,
                Key::Up,
                Key::Down,
            ])
            .collect()
    }

    /// A cockpit with a row in every table, so a key has something to act on.
    fn populated(view: View) -> App {
        let mut probe = app();
        probe.view = view;
        probe.absorb_fleet(vec![host("edge", true), host("nova", true)]);
        let mut gang = job("sd-g");
        gang.gang = Some("study".to_owned());
        gang.manifest = Some("sweep".to_owned());
        probe.absorb_jobs(vec![gang, job("sd-b")]);
        probe.profiles = vec![SyncRow {
            name: "push-code".to_owned(),
            direction: "push".to_owned(),
            host_set: "@work".to_owned(),
        }];
        probe.absorb_sessions(vec![SessionRow {
            host: "edge".to_owned(),
            name: "main".to_owned(),
            backend: "zellij".to_owned(),
            exited: false,
        }]);
        probe.run_results = vec![
            RunRow {
                hosts: "edge".to_owned(),
                exit: Some(0),
                output: "a".to_owned(),
            },
            RunRow {
                hosts: "nova".to_owned(),
                exit: Some(1),
                output: "b".to_owned(),
            },
        ];
        probe.run_command = "uptime".to_owned();
        probe.last_run = Some(("edge".to_owned(), vec!["uptime".to_owned()]));
        probe.log_job = Some("sd-g".to_owned());
        probe.log_text = "one\ntwo\nthree\n".into();
        probe.log_search = "t".to_owned();
        probe.log_remote_path = Some("/remote/log".to_owned());
        probe.config_plans = vec![PlanRow {
            token: "plan-1".to_owned(),
            action: "sync".to_owned(),
            expires_in: 60,
            summary: "sync".to_owned(),
        }];
        probe.config_pane = if view == View::Config { 2 } else { 0 };
        probe.candidates = vec!["newbox".to_owned()];
        probe.manifests = vec!["a.toml".to_owned(), "b.toml".to_owned()];
        probe.sync_results.insert(
            "push-code".to_owned(),
            crate::ops::Synced {
                schema: "spacedeck/v1".to_owned(),
                ok: true,
                profile: "push-code".to_owned(),
                direction: "push".to_owned(),
                hosts: vec!["edge".to_owned()],
                results: Vec::new(),
                summary: crate::ops::SyncSummary {
                    total: 1,
                    ok: 1,
                    failed: 0,
                },
            },
        );
        probe.status.clear();
        probe.observe_selection();
        probe
    }

    /// Presses `key` and says whether anything at all changed.
    ///
    /// "Anything" is the whole state, compared through its `Debug` form, plus
    /// the effect: a key that only rewrites the status line is still a key
    /// that does something, and has to be in the overlay.
    fn does_something(probe: &mut App, key: Key) -> bool {
        let before = format!("{probe:?}");
        let effect = probe.on_key(key);
        effect != Effect::None || format!("{probe:?}") != before
    }

    /// `?` is the contract: a key that is not in the overlay does nothing.
    ///
    /// Driven rather than eyeballed — every key the cockpit can receive is
    /// pressed in every view, over a table with rows in it, and anything that
    /// changes any state or asks for any effect has to be named in that view's
    /// overlay by its exact key. The same holds inside the submit modal, a
    /// confirmation and the overlay itself. This is the test that stops the
    /// overlay drifting behind `on_key`, which is the only way a help screen
    /// becomes a lie.
    #[test]
    fn every_key_that_does_something_is_in_the_help_overlay() {
        for view in View::ALL {
            let documented = documented_keys(&populated(view).bindings());
            for key in every_key() {
                let mut probe = populated(view);
                if does_something(&mut probe, key) {
                    assert!(
                        documented.contains(&key),
                        "{view:?}: {key:?} does something and is not in the help overlay"
                    );
                }
            }

            // Inside the help overlay: every key either scrolls or closes it,
            // and none of them reaches the view underneath.
            for key in every_key() {
                let mut probe = populated(view);
                probe.on_key(Key::Char('?'));
                let effect = probe.on_key(key);
                assert_eq!(effect, Effect::None, "{view:?}: {key:?} fell through help");
                assert_eq!(probe.view, view, "{view:?}: {key:?} fell through help");
                assert!(!probe.quit, "{view:?}: {key:?} quit from inside help");
            }
        }

        // The submit modal's keys are listed on the Jobs overlay.
        let documented = documented_keys(&populated(View::Jobs).bindings());
        for text_mode in [false, true] {
            for key in every_key() {
                let mut probe = populated(View::Jobs);
                probe.on_key(Key::Char('n'));
                probe.submit_text_mode = text_mode;
                probe.submit_text = "a = 1".to_owned();
                probe.status.clear();
                probe.observe_selection();
                if does_something(&mut probe, key) {
                    assert!(
                        documented.contains(&key),
                        "submit modal (inline {text_mode}): {key:?} is not in the overlay"
                    );
                }
            }
        }

        // A confirmation's keys are listed on every overlay.
        for key in every_key() {
            let mut probe = populated(View::Jobs);
            probe.on_key(Key::Char('c'));
            assert!(matches!(probe.overlay, Overlay::Confirm { .. }));
            probe.status.clear();
            if does_something(&mut probe, key) {
                assert!(
                    documented.contains(&key) || !matches!(probe.overlay, Overlay::Confirm { .. }),
                    "confirmation: {key:?} does something other than cancel, undocumented"
                );
            }
        }
    }

    /// `q` during a mutation warns first, and Esc never quits — in particular
    /// not the second Esc after one that closed an overlay.
    #[test]
    fn quitting_mid_action_asks_again_and_escape_never_quits() {
        let mut app = app();
        app.view = View::Run;
        let _ticket = app.begin_request(RequestKind::Action, true);
        assert_eq!(app.on_key(Key::Char('q')), Effect::None);
        assert!(!app.quit);
        assert!(app.status.contains("still running"), "{}", app.status);
        assert!(app.alarm);
        // Anything in between takes the warning back.
        app.on_key(Key::Char('j'));
        assert_eq!(app.on_key(Key::Char('q')), Effect::None);
        assert_eq!(app.on_key(Key::Char('q')), Effect::Quit);
        assert!(app.quit_abandoned);

        // A read in flight is not worth a second keystroke.
        let mut reading = App::new(Vec::new());
        let _ticket = reading.begin_request(RequestKind::Fleet, false);
        assert_eq!(reading.on_key(Key::Char('q')), Effect::Quit);
        assert!(!reading.quit_abandoned);

        for opener in [Key::Char('?'), Key::Char('n')] {
            let mut app = App::new(Vec::new());
            app.view = View::Jobs;
            app.on_key(opener);
            assert_ne!(app.overlay, Overlay::None);
            assert_eq!(app.on_key(Key::Esc), Effect::None);
            assert_eq!(app.overlay, Overlay::None);
            assert_eq!(app.on_key(Key::Esc), Effect::None);
            assert_eq!(app.on_key(Key::Esc), Effect::None);
            assert!(!app.quit, "{opener:?} then Esc Esc quit the cockpit");
        }
    }

    /// In a browser there is nothing to quit: `q` says so, and the help has
    /// no Ctrl-C row and no "q again quits" (the design amended).
    #[test]
    fn a_browser_face_has_no_quit_and_no_ctrl_c() {
        for view in View::ALL {
            let mut app = populated(view);
            app.face = Face::Browser;
            let bindings = app.bindings();
            assert!(bindings.iter().all(|(key, _)| *key != "ctrl-c"), "{view:?}");
            assert!(
                bindings
                    .iter()
                    .all(|(_, what)| !what.contains("quit;") && !what.contains("ctrl-c")),
                "{view:?}: {bindings:?}"
            );
            assert_eq!(app.on_key(Key::Char('q')), Effect::None);
            assert!(!app.quit);
            assert_eq!(app.status, BROWSER_QUIT);
        }
        let mut app = App::new(Vec::new());
        app.face = Face::Browser;
        let _ticket = app.begin_request(RequestKind::Action, true);
        app.on_key(Key::Char('q'));
        app.on_key(Key::Char('q'));
        assert!(!app.quit);
        assert_eq!(app.status, BROWSER_QUIT_IN_FLIGHT);
        assert!(!app.status.contains("ctrl-c"));

        // The terminal keeps both.
        let terminal = populated(View::Fleet).bindings();
        assert!(terminal.iter().any(|(key, _)| *key == "ctrl-c"));
    }

    /// A browser has nothing to quit, so neither Esc's sentence nor the
    /// footer may advertise `q` quitting there.
    #[test]
    fn a_browser_never_advertises_q_quitting() {
        for view in View::ALL {
            let mut app = populated(view);
            app.face = Face::Browser;
            app.on_key(Key::Esc);
            assert!(!app.status.contains("q quits"), "{view:?}: {}", app.status);
            for width in [40, 80, 120] {
                let footer = crate::view::status_line_text(&app, width);
                assert!(!footer.contains("q: quit"), "{view:?} at {width}: {footer}");
                assert!(!footer.contains("q quits"), "{view:?} at {width}: {footer}");
            }
        }
        let mut terminal = populated(View::Fleet);
        terminal.on_key(Key::Esc);
        assert!(terminal.status.contains("q quits"));
        assert!(crate::view::status_line_text(&terminal, 120).contains("q: quit"));
    }

    /// One closing line for a run, whether it streamed or came back whole:
    /// the whole-run path counts the same classes the live
    /// summary does.
    #[test]
    fn a_whole_run_closes_with_the_same_line_as_a_live_run() {
        use spacedeck::contract::{HostResult, HostStatus, StreamEvent, Summary};
        let mut live = App::new(Vec::new());
        live.absorb_stream_event(&StreamEvent::HostDone {
            schema: "spacedeck/v1".to_owned(),
            host: "a".to_owned(),
            exit: Some(0),
            status: HostStatus::Ok,
            duration_ms: 1,
            error: None,
        });
        live.absorb_stream_event(&StreamEvent::HostDone {
            schema: "spacedeck/v1".to_owned(),
            host: "b".to_owned(),
            exit: None,
            status: HostStatus::Unreachable,
            duration_ms: 1,
            error: Some("down".to_owned()),
        });
        live.absorb_stream_event(&StreamEvent::summary(Summary {
            total: 2,
            ok: 1,
            unreachable: 1,
            ..Summary::default()
        }));

        let mut down = HostResult::ok("b", 0, String::new(), 1);
        down.status = HostStatus::Unreachable;
        down.exit = None;
        down.error = Some("down".to_owned());
        let mut whole = App::new(Vec::new());
        whole.absorb_run_rows(
            vec![
                RunRow {
                    hosts: "a".to_owned(),
                    exit: Some(0),
                    output: String::new(),
                },
                RunRow {
                    hosts: "b".to_owned(),
                    exit: None,
                    output: String::new(),
                },
            ],
            &[down],
        );
        assert_eq!(whole.status, live.status);
        assert_eq!(
            whole.status,
            "2 host(s): 1 ok, 0 failed, 1 unreachable — 2 distinct answer(s)"
        );
        assert!(whole.alarm && live.alarm);
    }

    /// A confirmation a person reads carries no agent instruction:
    /// `next_step` says "call wake again with `plan_token`".
    #[test]
    fn a_plan_shown_to_a_person_has_no_agent_instruction() {
        let text = plan_text("wake host testnet1", &["testnet1".to_owned()]);
        assert!(text.contains("wake host testnet1"), "{text}");
        assert!(text.contains("testnet1"), "{text}");
        assert!(!text.contains("plan_token"), "{text}");
        assert!(plan_text("x", &[]).contains("(none)"));
    }

    /// Inside any overlay `q` never reaches the quit handler: it cancels a
    /// confirmation, and closes help, a detail or the submit modal as Esc
    /// does — on either face.
    #[test]
    fn q_inside_an_overlay_never_quits() {
        for face in [Face::Terminal, Face::Browser] {
            let openers: [(View, &[Key]); 5] = [
                (View::Jobs, &[Key::Char('?')]),
                (View::Jobs, &[Key::Char('c')]),
                (View::Jobs, &[Key::Char('n')]),
                (View::Jobs, &[Key::Char('n'), Key::Char('?')]),
                (View::Sessions, &[Key::Char('d')]),
            ];
            for (view, keys) in openers {
                let mut probe = populated(view);
                probe.face = face;
                for key in keys {
                    probe.on_key(*key);
                }
                assert_ne!(probe.overlay, Overlay::None, "{keys:?}");
                let before = probe.overlay.clone();
                let mut esc = populated(view);
                esc.face = face;
                for key in keys {
                    esc.on_key(*key);
                }
                assert_eq!(
                    probe.on_key(Key::Char('q')),
                    Effect::None,
                    "{face:?} {keys:?}"
                );
                esc.on_key(Key::Esc);
                assert!(!probe.quit, "{face:?} {keys:?} quit from {before:?}");
                assert_eq!(
                    probe.overlay, esc.overlay,
                    "{face:?} {keys:?}: q is not Esc"
                );
                assert_ne!(probe.status, BROWSER_QUIT, "{face:?} {keys:?}");
            }
        }
    }

    /// A failure survives the refresh that lands after it, until a key.
    #[test]
    fn a_failure_stays_on_the_status_line_until_the_next_key() {
        let mut app = App::new(Vec::new());
        app.fail("no mac for localbad");
        // What a refresh does a second later, on both faces.
        app.alarm = false;
        app.status = "5 host(s), 5 unreachable".to_owned();
        app.absorb_fleet(vec![host("localbad", false)]);
        assert_eq!(app.failure.as_deref(), Some("no mac for localbad"));
        app.on_key(Key::Char('j'));
        assert_eq!(app.failure, None);
    }

    /// A failing background refresh does not replace an action's kept
    /// failure; it shows beside it and against its view.
    #[test]
    fn a_failing_refresh_does_not_replace_a_kept_action_failure() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.fail("submit refused: manifest is not valid");
        app.load_failed(View::Jobs, "no host answered the jobs listing");
        assert_eq!(
            app.failure.as_deref(),
            Some("submit refused: manifest is not valid")
        );
        assert_eq!(app.status, "no host answered the jobs listing");
        assert_eq!(
            app.load_errors.get(&View::Jobs).map(String::as_str),
            Some("no host answered the jobs listing")
        );
        // With nothing kept, a refresh failure is itself the failure.
        let mut quiet = App::new(Vec::new());
        quiet.load_failed(View::Fleet, "server gone");
        assert_eq!(quiet.failure.as_deref(), Some("server gone"));
    }

    /// The live count is hosts without a `host_done`, not rows without an
    /// exit.
    #[test]
    fn the_live_count_is_the_hosts_not_yet_done() {
        use spacedeck::contract::{HostStatus, Stream, StreamEvent};
        let mut app = App::new(Vec::new());
        app.live_hosts = Some(4);
        for host in ["a", "b"] {
            app.absorb_stream_event(&StreamEvent::HostDone {
                schema: "spacedeck/v1".to_owned(),
                host: host.to_owned(),
                exit: None,
                status: HostStatus::Unreachable,
                duration_ms: 1,
                error: Some("down".to_owned()),
            });
        }
        app.absorb_stream_event(&StreamEvent::line("c", Stream::Stdout, "hi"));
        assert!(
            app.status
                .starts_with("running: 2 of 4 host(s) still answering"),
            "{}",
            app.status
        );
        // Without a known total, only hosts seen and not done count.
        app.live_hosts = None;
        app.absorb_stream_event(&StreamEvent::line("c", Stream::Stdout, "again"));
        assert!(
            app.status.starts_with("running: 1 host(s)"),
            "{}",
            app.status
        );
    }

    /// `?` inside the submit modal shows the bindings and returns to the
    /// modal, with what was typed intact.
    #[test]
    fn help_from_the_submit_modal_returns_to_it() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.on_key(Key::Char('n'));
        app.on_key(Key::Char('m'));
        app.submit_text = "a = 1".to_owned();
        app.on_key(Key::Char('?'));
        assert_eq!(app.overlay, Overlay::Help);
        app.on_key(Key::Char('j'));
        assert_eq!(app.overlay, Overlay::Help);
        app.on_key(Key::Esc);
        assert_eq!(app.overlay, Overlay::Submit);
        assert_eq!(app.submit_text, "a = 1");
        assert!(app.submit_text_mode);
        // And help opened from the view still closes to the view.
        app.on_key(Key::Esc);
        app.on_key(Key::Char('?'));
        app.on_key(Key::Esc);
        assert_eq!(app.overlay, Overlay::None);
    }

    /// Inline TOML takes a newline, and Esc keeps what was typed.
    #[test]
    fn inline_manifest_text_takes_newlines() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.on_key(Key::Char('n'));
        app.on_key(Key::Char('m'));
        app.on_key(Key::Char('i'));
        for key in "a=1".chars().map(Key::Char) {
            app.on_key(key);
        }
        assert_eq!(app.on_key(Key::Enter), Effect::None);
        assert!(app.input.is_some(), "enter left the field");
        for key in "[[job]]".chars().map(Key::Char) {
            app.on_key(key);
        }
        app.on_key(Key::Esc);
        assert!(app.input.is_none());
        assert_eq!(app.submit_text, "a=1\n[[job]]");
        assert_eq!(app.overlay, Overlay::Submit);
    }

    /// A host that never ran reads as unreachable, with its reason, and the
    /// status line says how the run went rather than how many answers folded.
    #[test]
    fn a_failed_host_in_a_live_run_shows_its_status_and_reason() {
        use spacedeck::contract::{HostStatus, StreamEvent, Summary};
        let mut app = App::new(Vec::new());
        app.view = View::Run;
        let done = StreamEvent::HostDone {
            schema: "spacedeck/v1".to_owned(),
            host: "hang".to_owned(),
            exit: None,
            status: HostStatus::Unreachable,
            duration_ms: 30_000,
            error: Some("could not reach hang: no SSH banner".to_owned()),
        };
        assert!(!app.absorb_stream_event(&done));
        let summary = StreamEvent::summary(Summary {
            total: 1,
            unreachable: 1,
            ..Summary::default()
        });
        assert!(app.absorb_stream_event(&summary));
        assert_eq!(app.run_results.len(), 1);
        let outcome = app.row_outcome(&app.run_results[0]).unwrap();
        assert_eq!(outcome.status, HostStatus::Unreachable);
        assert!(app.status.contains("1 unreachable"), "{}", app.status);
        assert!(!app.status.starts_with("1 distinct"), "{}", app.status);
        assert!(app.alarm);

        app.on_key(Key::Char('d'));
        let Overlay::Detail { body, .. } = &app.overlay else {
            panic!("no detail: {:?}", app.overlay);
        };
        assert!(
            body.iter().any(|line| line.contains("unreachable")),
            "{body:?}"
        );
        assert!(
            body.iter().any(|line| line.contains("no SSH banner")),
            "{body:?}"
        );
    }

    /// Unreachable hosts with different reasons do not fold into one row.
    #[test]
    fn different_failures_do_not_fold_together() {
        use spacedeck::contract::{HostStatus, StreamEvent};
        let mut app = App::new(Vec::new());
        for (host, error) in [("a", "refused"), ("b", "timed out"), ("c", "refused")] {
            app.absorb_stream_event(&StreamEvent::HostDone {
                schema: "spacedeck/v1".to_owned(),
                host: host.to_owned(),
                exit: None,
                status: HostStatus::Unreachable,
                duration_ms: 1,
                error: Some(error.to_owned()),
            });
        }
        assert_eq!(app.run_results.len(), 2, "{:?}", app.run_results);
        for row in &app.run_results {
            let outcome = app.row_outcome(row).unwrap_or_else(|| panic!("{row:?}"));
            assert_eq!(outcome.status, HostStatus::Unreachable);
        }
    }

    /// The `:` line names the verbs it accepts, refuses flags it would ignore,
    /// and refuses a job id that cannot be one before a confirmation.
    #[test]
    fn the_command_line_says_what_it_accepts() {
        let parse = |line: &str| {
            App::parse_command(
                &line
                    .split_whitespace()
                    .map(ToOwned::to_owned)
                    .collect::<Vec<_>>(),
            )
        };
        let unknown = parse("drain foo").unwrap_err();
        assert!(
            unknown.contains("run") && unknown.contains("jobs"),
            "{unknown}"
        );
        assert!(parse("jobs --all").unwrap_err().contains("--all"));
        assert!(parse("status --json").unwrap_err().contains("--json"));
        assert!(parse("cancel nosuchjob").is_err());
        assert!(parse("job nosuchjob").is_err());
        assert!(parse("sync dots --on @lab").is_ok());

        let mut app = App::new(Vec::new());
        app.on_key(Key::Char(':'));
        for key in "help".chars().map(Key::Char) {
            app.on_key(key);
        }
        app.on_key(Key::Enter);
        let Overlay::Detail { body, .. } = &app.overlay else {
            panic!("no verb list: {:?}", app.overlay);
        };
        assert!(
            body.iter().any(|line| line.starts_with("submit")),
            "{body:?}"
        );

        let mut app = App::new(Vec::new());
        app.on_key(Key::Char(':'));
        for key in "help submit".chars().map(Key::Char) {
            app.on_key(key);
        }
        app.on_key(Key::Enter);
        assert_eq!(app.overlay, Overlay::None, "a topic opened the list");
        assert!(app.status.contains("unexpected submit"), "{}", app.status);

        let mut app = App::new(Vec::new());
        app.on_key(Key::Char(':'));
        app.on_key(Key::Char('s'));
        app.on_key(Key::Char('u'));
        app.on_key(Key::Tab);
        assert_eq!(app.input.as_ref().unwrap().buffer, "submit ");

        let mut app = App::new(Vec::new());
        app.on_key(Key::Char(':'));
        for key in "hel".chars().map(Key::Char) {
            app.on_key(key);
        }
        app.on_key(Key::Tab);
        assert_eq!(app.input.as_ref().unwrap().buffer, "help ");
    }

    /// `W` asks the backend for a plan; it does not invent the confirmation.
    #[test]
    fn wake_asks_the_backend_for_its_plan() {
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![host("node1", false), host("node2", false)]);
        app.on_key(Key::Char('j'));
        assert_eq!(
            app.on_key(Key::Char('W')),
            Effect::Wake {
                host: "node2".to_owned()
            }
        );
        assert_eq!(app.overlay, Overlay::None);
    }

    /// `cancel` asks first, on any count.
    ///
    /// MCP autoconfirms a single-host cancel and is right to: a tool call is a
    /// deliberate act. A `c` pressed in the wrong view is not, and a table row
    /// is a far cheaper thing to hit by accident than a tool invocation — so
    /// this is a cockpit-specific guard rather than face parity.
    #[test]
    fn cancel_asks_before_it_kills_and_names_the_job_and_host() {
        let mut app = app();
        app.view = View::Jobs;
        app.job_cursor = 2;
        // The confirmation is state, not an effect handed out: `on_key` keeps
        // it, and `y` is what turns it back into something to do.
        assert_eq!(app.on_key(Key::Char('c')), Effect::None);
        let Overlay::Confirm { plan, then } = app.overlay.clone() else {
            panic!("cancel should ask first, overlay was {:?}", app.overlay);
        };
        assert!(plan.contains("sd-c"), "{plan}");
        assert!(plan.contains("edge"), "{plan}");
        assert_eq!(
            *then,
            Effect::Cancel {
                job: "sd-c".to_owned()
            }
        );
    }

    #[test]
    fn a_confirmation_runs_only_on_y_and_anything_else_cancels() {
        let mut app = app();
        app.view = View::Jobs;
        app.on_key(Key::Char('c'));
        assert_eq!(app.on_key(Key::Char('n')), Effect::None);
        assert_eq!(app.overlay, Overlay::None);
        assert!(app.status.contains("cancelled"), "{}", app.status);

        app.on_key(Key::Char('c'));
        let effect = app.on_key(Key::Char('y'));
        assert!(matches!(effect, Effect::Cancel { .. }), "{effect:?}");
        assert_eq!(app.overlay, Overlay::None);
    }

    #[test]
    fn confirmation_scroll_keys_keep_the_plan_pending_until_y() {
        let mut app = app();
        app.show_confirmation(
            "run with a long public preview".to_owned(),
            Effect::RefreshFleet,
            Some("plan-1".to_owned()),
            Some(9_999),
            Some("run".to_owned()),
        );

        assert_eq!(app.on_key(Key::Down), Effect::None);
        assert_eq!(app.confirmation_scroll, 1);
        assert_eq!(app.on_key(Key::Char('u')), Effect::None);
        assert_eq!(app.confirmation_scroll, 0);
        assert!(matches!(app.overlay, Overlay::Confirm { .. }));
        assert_eq!(app.on_key(Key::Char('d')), Effect::None);
        assert_eq!(app.confirmation_scroll, 8);
        assert_eq!(app.on_key(Key::Char('y')), Effect::RefreshFleet);
        assert_eq!(app.overlay, Overlay::None);
        assert_eq!(app.confirmation_scroll, 0);
    }

    #[test]
    fn a_typed_plan_keeps_its_canonical_request_until_y_is_executed() {
        let mut app = app();
        let mut request = SubmitRequest::text("name = 'sweep'", "submit-1");
        request.run_id = Some("d".repeat(64));
        app.set_pending_plan(PendingPlan::Submit(request.clone()));
        app.show_confirmation(
            "submit sweep\nhosts: edge\nconfirm".to_owned(),
            Effect::Submit {
                manifest: "name = 'sweep'".to_owned(),
                token: "submit-1".to_owned(),
                on: None,
                plan: false,
            },
            Some("plan-1".to_owned()),
            Some(9_999),
            Some("submit".to_owned()),
        );

        assert!(matches!(
            app.on_key(Key::Char('y')),
            Effect::Submit { plan: false, .. }
        ));
        assert_eq!(app.pending_plan, Some(PendingPlan::Submit(request.clone())));
        assert_eq!(app.take_pending_submit(), Some(request));
        assert!(app.pending_plan.is_none());
    }

    #[test]
    fn request_fences_reject_a_response_after_selection_or_mutation_changes() {
        let mut app = app();
        app.view = View::Jobs;
        let read = app.begin_request(RequestKind::Jobs, false);
        app.job_cursor = 1;
        assert!(
            !app.accepts_request(&read),
            "a moved cursor is a new selection"
        );
        assert!(app.finish_request(&read, false));

        let old_read = app.begin_request(RequestKind::Jobs, false);
        let write = app.begin_request(RequestKind::Action, true);
        assert!(app.finish_request(&write, true));
        assert!(
            !app.accepts_request(&old_read),
            "a completed write invalidates reads"
        );
        assert!(app.finish_request(&old_read, false));
        assert!(!app.requests_busy());
    }

    #[test]
    fn request_fences_remember_a_selection_that_moved_away_and_back() {
        let mut app = app();
        app.view = View::Jobs;
        let read = app.begin_request(RequestKind::Jobs, false);

        app.view = View::Fleet;
        app.observe_selection();
        app.view = View::Jobs;
        app.observe_selection();

        assert_eq!(app.job_cursor, read.selection.job_cursor);
        assert!(!app.accepts_request(&read));
        assert!(app.finish_request(&read, false));
    }

    #[test]
    fn request_identity_ignores_hidden_tables() {
        let mut app = app();
        app.view = View::Fleet;
        let read = app.begin_request(RequestKind::Fleet, false);

        // A jobs refresh can populate this hidden table while the fleet sweep
        // is waiting. That data must not make the fleet answer stale.
        app.absorb_jobs(vec![job("sd-hidden")]);
        assert!(app.accepts_request(&read));
        assert!(app.finish_request(&read, false));
    }

    #[test]
    fn submit_picker_escape_discards_the_retained_plan() {
        let mut app = app();
        app.overlay = Overlay::Submit;
        app.submit_plan_lines = vec!["preview".to_owned()];
        app.submit_plan_token = Some("token".to_owned());
        app.submit_plan_expires_at = Some(42);
        app.set_pending_plan(PendingPlan::Submit(SubmitRequest::text(
            "name = 'sweep'",
            "submit",
        )));

        assert_eq!(
            app.on_key(Key::Esc),
            Effect::RevokePlan {
                token: "token".to_owned()
            }
        );
        assert_eq!(app.overlay, Overlay::None);
        assert!(app.pending_plan.is_none());
        assert!(app.submit_plan_lines.is_empty());
        assert!(app.submit_plan_token.is_none());
        assert!(app.submit_plan_expires_at.is_none());
    }

    #[test]
    fn opening_submit_requests_history_for_recent_file_ordering() {
        let mut app = app();
        app.view = View::Jobs;
        app.manifests = vec!["old.toml".to_owned(), "recent.toml".to_owned()];

        assert_eq!(app.on_key(Key::Char('n')), Effect::History);
        assert_eq!(app.overlay, Overlay::Submit);
    }

    #[test]
    fn a_live_run_owns_the_action_slot_until_it_is_abandoned() {
        let mut app = app();
        let (_sender, receiver) = std::sync::mpsc::channel();
        app.begin_live_run(receiver);
        assert!(app.requests_busy());
        app.abandon_live_run();
        assert!(!app.requests_busy());
    }

    #[test]
    fn a_filter_narrows_the_table_and_esc_clears_it_before_it_quits() {
        let mut app = app();
        app.view = View::Jobs;
        app.on_key(Key::Char('/'));
        for c in "sd-b".chars() {
            app.on_key(Key::Char(c));
        }
        app.on_key(Key::Enter);
        assert_eq!(app.visible_jobs().len(), 1);
        assert_eq!(app.visible_jobs()[0].id, "sd-b");

        // Esc clears the filter rather than quitting: a table that is still
        // filtered after Escape hides rows nobody asked it to hide. And with
        // nothing left to clear it still does not quit.
        assert_eq!(app.on_key(Key::Esc), Effect::None);
        assert!(!app.quit);
        assert_eq!(app.visible_jobs().len(), 3);
        assert_eq!(app.on_key(Key::Esc), Effect::None);
        assert!(!app.quit);
    }

    #[test]
    fn the_command_line_refuses_a_process_mode_and_the_unsafe_flag() {
        let mut app = app();
        for line in ["tui", "serve --addr :1", "mcp --stdio"] {
            app.on_key(Key::Char(':'));
            for c in line.chars() {
                app.on_key(Key::Char(c));
            }
            let effect = app.on_key(Key::Enter);
            assert_eq!(effect, Effect::None, "{line}");
            assert!(app.status.contains("process mode"), "{}", app.status);
        }
        // `:` is one of the global keys, so it must still be reachable after a
        // refusal rather than leaving the cockpit in a stuck field.
        assert!(app.input.is_none());

        app.on_key(Key::Char(':'));
        for c in "run --on @all --unsafe-any-host -- true".chars() {
            app.on_key(Key::Char(c));
        }
        assert_eq!(app.on_key(Key::Enter), Effect::None);
        assert!(app.status.contains("allowlist"), "{}", app.status);
    }

    fn parse_command_line(line: &str) -> Result<Effect, String> {
        App::parse_command(
            &line
                .split_whitespace()
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn run_command_line_preserves_cli_argv_fields() {
        let parse = parse_command_line;

        assert_eq!(
            parse("run --on @work -- uptime").unwrap(),
            Effect::Run {
                host_set: "@work".to_owned(),
                command: vec!["uptime".to_owned()],
                cwd: None,
                env: Vec::new(),
            }
        );
        assert_eq!(
            parse("run --on @work --cwd /srv/train --env TOKEN --env DEBUG -- python train.py")
                .unwrap(),
            Effect::Run {
                host_set: "@work".to_owned(),
                command: vec!["python".to_owned(), "train.py".to_owned()],
                cwd: Some("/srv/train".to_owned()),
                env: vec!["TOKEN".to_owned(), "DEBUG".to_owned()],
            }
        );
        assert_eq!(
            parse("run @work --cwd /srv/train -- hostname").unwrap(),
            Effect::Run {
                host_set: "@work".to_owned(),
                command: vec!["hostname".to_owned()],
                cwd: Some("/srv/train".to_owned()),
                env: Vec::new(),
            }
        );
        // `--on` defaults the way the CLI's does.
        assert_eq!(
            parse("run -- df -h").unwrap(),
            Effect::Run {
                host_set: "@all".to_owned(),
                command: vec!["df".to_owned(), "-h".to_owned()],
                cwd: None,
                env: Vec::new(),
            }
        );
    }

    /// A `:` line and its CLI twin reach the same seam method.
    ///
    /// On the parsed argv rather than on a fleet, which is what makes it a test
    /// at all. The point of `:` is that the cockpit supports every use case
    /// without a screen per verb — which is only true if the verbs mean the
    /// same thing here as they do at a shell prompt.
    #[test]
    fn the_command_line_reaches_the_same_seam_the_cli_verb_does() {
        let parse = parse_command_line;
        assert_eq!(parse("status").unwrap(), Effect::RefreshFleet);
        assert_eq!(parse("jobs").unwrap(), Effect::RefreshJobs);
        assert_eq!(
            parse("ping nova").unwrap(),
            Effect::Ping {
                host: "nova".to_owned()
            }
        );
        assert_eq!(
            parse("shell fieldnode").unwrap(),
            Effect::Exec {
                what: ExecTarget::Shell {
                    host: "fieldnode".to_owned()
                },
                how: Placement::Suspend,
            }
        );
        assert_eq!(
            parse("resume sweep").unwrap(),
            Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: None,
                on: None,
            }
        );
        assert_eq!(
            parse("resume sweep --on @work").unwrap(),
            Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: None,
                on: Some("@work".to_owned()),
            }
        );
        let run_id = "0123456789abcdef".repeat(4);
        assert_eq!(
            parse(&format!("resume sweep --run-id {run_id} --on @work")).unwrap(),
            Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: Some(run_id.clone()),
                on: Some("@work".to_owned()),
            }
        );
        assert_eq!(
            parse(&format!("resume --run-id {run_id} sweep")).unwrap(),
            Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: Some(run_id),
                on: None,
            }
        );

        // A rail is not something `:` gets around: sync and submit plan first,
        // and cancel asks, exactly as the bindings do.
        assert!(matches!(
            parse("sync push-code").unwrap(),
            Effect::Sync { plan: true, .. }
        ));
        assert!(matches!(
            parse("submit sweep.toml").unwrap(),
            Effect::Submit { plan: true, .. }
        ));
        assert!(matches!(
            parse("cancel sd-01M1HCZPRJTK0RXK0JM3BKNJQ0").unwrap(),
            Effect::Confirm { .. }
        ));

        // Refused by name rather than accepted and ignored.
        assert!(parse("frobnicate").is_err());
        assert!(parse("run --on @work").is_err(), "no command after --");
        assert!(parse("shell").is_err(), "no host");
        assert!(
            parse("resume sweep --on").is_err(),
            "missing narrowing value"
        );
        assert!(parse("resume sweep --run-id").is_err(), "missing run id");
        assert!(
            parse("resume sweep --run-id first --run-id second").is_err(),
            "duplicate run id"
        );
        assert!(parse("jobs --run-id x").is_err(), "unsupported selector");
        assert!(parse("resume sweep --on @work --unknown").is_err());
    }

    /// An approved confirmation authorises exactly one effect.
    ///
    /// The shortcut this rules out: raising `autoconfirm_max_hosts` to the
    /// count that was just approved is one line, and it removes the rail for
    /// the rest of the session — the second wide run of the evening would go
    /// without asking.
    #[test]
    fn approving_a_plan_authorises_one_effect_and_not_a_wider_threshold() {
        let mut approved = app();
        let before = approved.autoconfirm_max_hosts;

        // A wide run, as the event loop would gate it.
        approved.overlay = Overlay::Confirm {
            plan: "run true on 5 host(s)".to_owned(),
            then: Box::new(Effect::Run {
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            }),
        };
        assert!(matches!(
            approved.on_key(Key::Char('y')),
            Effect::Run { .. }
        ));

        assert!(
            approved.confirmed,
            "the one-shot is set for the effect it approved"
        );
        assert_eq!(
            approved.autoconfirm_max_hosts, before,
            "and the threshold is untouched"
        );

        // Refusing sets nothing.
        let mut refused = app();
        refused.view = View::Jobs;
        refused.on_key(Key::Char('c'));
        refused.on_key(Key::Char('n'));
        assert!(!refused.confirmed);
    }

    #[test]
    fn s_on_a_reachable_host_asks_for_a_shell_on_that_host() {
        let mut app = app();
        app.view = View::Fleet;
        app.absorb_fleet(vec![host("alpha", true), host("edge", true)]);
        app.host_cursor = 1;

        assert_eq!(
            app.on_key(Key::Char('s')),
            Effect::Exec {
                what: ExecTarget::Shell {
                    host: "edge".to_owned()
                },
                how: Placement::Suspend,
            }
        );
    }

    /// `:shell <host>` opens where `s` would: the configured placement, not a
    /// suspend the parser had to guess at.
    #[test]
    fn the_command_line_shell_opens_where_the_cockpit_is_configured_to() {
        let mut app = app();
        app.placement = Placement::Pane;
        assert_eq!(app.on_key(Key::Char(':')), Effect::None);
        for ch in "shell edge".chars() {
            assert_eq!(app.on_key(Key::Char(ch)), Effect::None);
        }
        assert_eq!(
            app.on_key(Key::Enter),
            Effect::Exec {
                what: ExecTarget::Shell {
                    host: "edge".to_owned()
                },
                how: Placement::Pane,
            }
        );
    }

    /// Approving a cancel does not pre-approve the next wide run.
    ///
    /// `y` used to arm the one-shot for every confirmation, so a confirmed
    /// cancel on the Jobs view left it set, and the next run past the
    /// autoconfirm limit went without asking. The rail, removed by a keystroke
    /// on a different view.
    #[test]
    fn approving_a_cancel_leaves_the_run_rail_armed() {
        let mut app = app();
        app.view = View::Jobs;
        app.absorb_jobs(vec![job("j1")]);
        assert_eq!(app.on_key(Key::Char('c')), Effect::None, "asks first");
        assert!(matches!(app.overlay, Overlay::Confirm { .. }));
        assert!(matches!(app.on_key(Key::Char('y')), Effect::Cancel { .. }));
        assert!(
            !app.confirmed,
            "a confirmed cancel must not pre-approve a run"
        );

        // A confirmed run does take it, once.
        app.overlay = Overlay::Confirm {
            plan: "run".to_owned(),
            then: Box::new(Effect::Run {
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            }),
        };
        assert!(matches!(app.on_key(Key::Char('y')), Effect::Run { .. }));
        assert!(app.confirmed);
    }

    #[test]
    fn s_on_an_unreachable_host_says_so_instead_of_opening_a_shell() {
        let mut app = app();
        app.view = View::Fleet;
        app.absorb_fleet(vec![host("nova", false)]);

        assert_eq!(app.on_key(Key::Char('s')), Effect::None);
        assert!(
            app.status.contains("nova") && app.status.contains("unreachable"),
            "status was {:?}",
            app.status
        );
    }

    #[test]
    fn s_outside_the_fleet_view_opens_no_shell() {
        let mut app = app();
        app.view = View::Jobs;
        app.absorb_fleet(vec![host("edge", true)]);
        assert_eq!(app.on_key(Key::Char('s')), Effect::None);
    }

    #[test]
    fn s_with_an_empty_fleet_does_nothing_rather_than_panicking() {
        let mut app = app();
        app.view = View::Fleet;
        assert_eq!(app.on_key(Key::Char('s')), Effect::None);
    }

    #[test]
    fn x_carries_the_host_under_the_cursor_into_the_run_view() {
        let mut app = app();
        app.view = View::Fleet;
        app.absorb_fleet(vec![host("worker01", true)]);
        app.on_key(Key::Char('x'));
        assert_eq!(app.view, View::Run);
        assert_eq!(app.run_hosts, "worker01");
    }

    #[test]
    fn capital_s_shows_the_sessions_on_that_host_and_nothing_else() {
        let mut app = app();
        app.view = View::Fleet;
        app.absorb_fleet(vec![host("fieldnode", true)]);
        assert_eq!(app.on_key(Key::Char('S')), Effect::RefreshSessions);
        assert_eq!(app.view, View::Sessions);
        assert_eq!(app.filter, "fieldnode");
    }

    #[test]
    fn g_on_a_gpu_less_fleet_shows_an_empty_table_and_says_why() {
        let mut app = app();
        app.view = View::Fleet;
        app.absorb_fleet(vec![host("edge", true)]);
        app.on_key(Key::Char('g'));
        assert!(app.visible_hosts().is_empty());
        assert!(app.status.contains("GPU"), "{}", app.status);
        app.on_key(Key::Char('g'));
        assert_eq!(app.visible_hosts().len(), 1);
    }

    #[test]
    fn folding_keeps_the_concrete_host_selection() {
        let mut app = app();
        app.view = View::Fleet;
        app.absorb_fleet(vec![host("queue1", true), host("queue2", true)]);
        app.host_cursor = 1;
        assert!(!app.fleet_unfolded);
        assert_eq!(app.on_key(Key::Char('u')), Effect::None);
        assert!(app.fleet_unfolded);
        assert_eq!(
            app.on_key(Key::Enter),
            Effect::HostDetail {
                host: "queue2".to_owned()
            }
        );
        assert_eq!(app.on_key(Key::Char('u')), Effect::None);
        assert!(!app.fleet_unfolded);
        assert_eq!(
            app.selected_host().map(|host| host.host.as_str()),
            Some("queue2")
        );
    }

    #[test]
    fn attaching_to_an_exited_session_is_refused_with_the_reason() {
        let mut app = app();
        app.view = View::Sessions;
        app.absorb_sessions(vec![SessionRow {
            host: "edge".to_owned(),
            name: "gone".to_owned(),
            backend: "zellij".to_owned(),
            exited: true,
        }]);
        assert_eq!(app.on_key(Key::Char('a')), Effect::None);
        assert!(app.status.contains("exited"), "{}", app.status);
    }

    #[test]
    fn attaching_carries_the_backend_the_session_was_listed_under() {
        let mut app = app();
        app.view = View::Sessions;
        app.absorb_sessions(vec![SessionRow {
            host: "edge".to_owned(),
            name: "run".to_owned(),
            backend: "tmux".to_owned(),
            exited: false,
        }]);
        match app.on_key(Key::Char('a')) {
            Effect::Exec {
                what:
                    ExecTarget::Attach {
                        host,
                        session,
                        backend,
                    },
                ..
            } => {
                assert_eq!((host.as_str(), session.as_str()), ("edge", "run"));
                assert_eq!(backend, "tmux");
            }
            other => panic!("expected an attach, got {other:?}"),
        }
    }

    #[test]
    fn peeking_carries_the_backend_the_session_was_listed_under() {
        let mut app = app();
        app.view = View::Sessions;
        app.absorb_sessions(vec![SessionRow {
            host: "edge".to_owned(),
            name: "run".to_owned(),
            backend: "tmux".to_owned(),
            exited: false,
        }]);

        let effect = app.on_enter();
        assert_eq!(
            format!("{effect:?}"),
            "Peek { host: \"edge\", session: \"run\", backend: Tmux }"
        );
    }

    #[test]
    fn enter_on_a_sync_profile_plans_before_it_transfers() {
        // A push profile with a typo in `exclude` is how a `.git/` lands on
        // five hosts, and the dry run is the only thing between the two.
        let mut app = app();
        app.view = View::Sync;
        app.profiles = vec![SyncRow {
            name: "push-dotfiles".to_owned(),
            direction: "push".to_owned(),
            host_set: "@dotfile-hosts".to_owned(),
        }];
        assert_eq!(
            app.on_key(Key::Enter),
            Effect::Sync {
                profile: "push-dotfiles".to_owned(),
                on: None,
                plan: true
            }
        );
    }

    #[test]
    fn sync_watch_key_starts_and_stops_a_real_backend_operation() {
        let mut app = app();
        app.view = View::Sync;
        app.profiles = vec![SyncRow {
            name: "push-dotfiles".to_owned(),
            direction: "push".to_owned(),
            host_set: "@dotfile-hosts".to_owned(),
        }];
        assert_eq!(
            app.on_key(Key::Char('w')),
            Effect::WatchStart {
                profile: "push-dotfiles".to_owned(),
                on: None,
                plan: true,
            }
        );

        app.watch_operation = Some("watch-1".to_owned());
        app.watch_lifecycle = Some(WatchLifecycle::Running);
        assert_eq!(app.on_key(Key::Char('w')), Effect::WatchStop);
    }

    #[test]
    fn jobs_watch_key_plans_the_selected_gang_and_keeps_its_target() {
        let mut app = app();
        app.view = View::Jobs;
        let run_id = "5".repeat(64);
        let mut selected = job("gang-rank-0");
        selected.gang = Some("study-42".to_owned());
        selected.run_id = Some(run_id.clone());
        let other = job("other-rank-0");
        app.absorb_jobs(vec![selected, other]);

        let effect = app.on_key(Key::Char('w'));
        assert_eq!(
            effect,
            Effect::WatchGangStart {
                gang_id: "study-42".to_owned(),
                run_id: Some(run_id.clone()),
                on: "@all".to_owned(),
                plan: true,
            }
        );

        // The confirmation owns the exact target. A cursor move while the
        // plan is on screen cannot retarget it to another gang.
        app.show_confirmation(
            format!("watch gang study-42 run {run_id}"),
            effect.clone(),
            Some("watch-plan".to_owned()),
            Some(42),
            Some("watch".to_owned()),
        );
        app.job_cursor = 1;
        let Overlay::Confirm { then, .. } = app.overlay.clone() else {
            panic!("gang watch should remain a confirmation")
        };
        assert_eq!(*then, effect);
    }

    #[test]
    fn jobs_watch_key_stops_only_the_matching_active_gang() {
        let mut app = app();
        app.view = View::Jobs;
        let mut first = job("gang-a");
        first.gang = Some("study-a".to_owned());
        let mut second = job("gang-b");
        second.gang = Some("study-b".to_owned());
        app.absorb_jobs(vec![first, second]);
        app.watch_operation = Some("watch-1".to_owned());
        app.watch_kind = Some(WatchKind::Gang);
        app.watch_gang_id = Some("study-a".to_owned());
        app.watch_run_id = None;
        app.watch_lifecycle = Some(WatchLifecycle::Running);

        assert_eq!(app.on_key(Key::Char('w')), Effect::WatchStop);
        app.job_cursor = 1;
        assert_eq!(app.on_key(Key::Char('w')), Effect::None);
        assert!(app.status.contains("another watch"), "{}", app.status);

        app.watch_lifecycle = Some(WatchLifecycle::Unsupervised);
        assert!(matches!(
            app.on_key(Key::Char('w')),
            Effect::WatchGangStart { .. }
        ));
    }

    #[test]
    fn jobs_watch_key_does_not_stop_a_different_run_of_the_same_gang() {
        let mut app = app();
        app.view = View::Jobs;
        let mut selected = job("gang-rank-0");
        selected.gang = Some("study-a".to_owned());
        selected.run_id = Some("a".repeat(64));
        app.absorb_jobs(vec![selected]);
        app.watch_operation = Some("watch-1".to_owned());
        app.watch_kind = Some(WatchKind::Gang);
        app.watch_gang_id = Some("study-a".to_owned());
        app.watch_run_id = Some("b".repeat(64));
        app.watch_lifecycle = Some(WatchLifecycle::Running);

        assert_eq!(app.on_key(Key::Char('w')), Effect::None);
        assert!(app.status.contains("another watch"), "{}", app.status);
    }

    #[test]
    fn jobs_watch_key_keeps_name_only_selection_for_legacy_rows() {
        let mut app = app();
        app.view = View::Jobs;
        let mut selected = job("legacy-rank-0");
        selected.gang = Some("study-legacy".to_owned());
        app.absorb_jobs(vec![selected]);

        assert_eq!(
            app.on_key(Key::Char('w')),
            Effect::WatchGangStart {
                gang_id: "study-legacy".to_owned(),
                run_id: None,
                on: "@all".to_owned(),
                plan: true,
            }
        );
    }

    #[test]
    fn jobs_watch_key_explains_a_non_gang_job() {
        let mut app = app();
        app.view = View::Jobs;
        app.absorb_jobs(vec![job("ordinary")]);
        assert_eq!(app.on_key(Key::Char('w')), Effect::None);
        assert!(app.status.contains("no gang"), "{}", app.status);
    }

    #[test]
    fn resume_is_offered_only_when_the_job_names_a_manifest() {
        let mut app = app();
        app.view = View::Jobs;
        assert_eq!(app.on_key(Key::Char('R')), Effect::None);
        assert!(app.status.contains("manifest"), "{}", app.status);

        let run_id = "a".repeat(64);
        let mut with = job("sd-d");
        with.manifest = Some("sweep".to_owned());
        with.run_id = Some(run_id.clone());
        app.absorb_jobs(vec![with]);
        assert_eq!(app.on_key(Key::Char('R')), Effect::None);
        let Overlay::Confirm { plan, then } = app.overlay.clone() else {
            panic!("resume should ask first, overlay was {:?}", app.overlay);
        };
        assert!(plan.contains(&run_id), "{plan}");
        assert_eq!(
            *then,
            Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: Some(run_id),
                on: None,
            }
        );
    }

    #[test]
    fn jobs_resume_key_refuses_legacy_selection_with_same_name_coordinated_run() {
        let mut app = app();
        app.view = View::Jobs;
        let mut legacy = job("legacy-job");
        legacy.manifest = Some("sweep".to_owned());
        let mut coordinated = job("coordinated-job");
        coordinated.manifest = Some("sweep".to_owned());
        coordinated.run_id = Some("b".repeat(64));
        app.absorb_jobs(vec![legacy, coordinated]);

        assert_eq!(
            app.selected_job().map(|row| row.id.as_str()),
            Some("legacy-job")
        );
        assert_eq!(app.on_key(Key::Char('R')), Effect::None);
        assert!(!matches!(app.overlay, Overlay::Confirm { .. }));
        assert!(app.status.contains("coordinated run ID"), "{}", app.status);
        assert!(app.status.contains("explicitly"), "{}", app.status);
    }

    /// The default submit token changes between cockpits and not within one.
    ///
    /// A content hash alone would be wrong the other way: the same sweep re-run
    /// tomorrow would be refused as a duplicate. A retry after a dropped
    /// connection *within* one session is the case the design is for.
    #[test]
    fn a_submit_token_is_stable_within_a_cockpit_and_new_between_them() {
        let mut first = app();
        first.session_nonce = "aaaa".to_owned();
        first.manifests = vec!["/tmp/sweep.toml".to_owned()];
        first.view = View::Jobs;
        first.on_key(Key::Char('n'));
        first.on_key(Key::Char('p'));
        let one = first.submit_token.clone();
        first.on_key(Key::Char('p'));
        assert_eq!(first.submit_token, one, "same cockpit, same token");
        assert!(one.contains("sweep.toml"), "{one}");

        let mut second = app();
        second.session_nonce = "bbbb".to_owned();
        second.manifests = vec!["/tmp/sweep.toml".to_owned()];
        second.view = View::Jobs;
        second.on_key(Key::Char('n'));
        second.on_key(Key::Char('p'));
        assert_ne!(
            second.submit_token, one,
            "a new cockpit is a new submission"
        );
    }

    #[test]
    fn yank_copies_the_natural_identifier_of_the_selected_row() {
        let mut app = app();
        app.view = View::Jobs;
        app.job_cursor = 1;
        assert_eq!(app.on_key(Key::Char('y')), Effect::Yank("sd-b".to_owned()));

        app.view = View::Fleet;
        app.absorb_fleet(vec![host("nova", false)]);
        assert_eq!(app.on_key(Key::Char('y')), Effect::Yank("nova".to_owned()));
    }

    #[test]
    fn config_yank_copies_the_selected_pane_identifier() {
        let mut app = app();
        app.view = View::Config;
        app.config_hosts = vec![ConfigHostRow {
            name: "host-a".to_owned(),
            addr: "127.0.0.1".to_owned(),
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            no_exec: false,
            probe: None,
        }];
        app.config_sets = vec![SetRow {
            name: "@work".to_owned(),
            kind: "group".to_owned(),
            members: vec!["host-a".to_owned()],
        }];
        app.config_plans = vec![PlanRow {
            token: "plan-token".to_owned(),
            action: "run".to_owned(),
            summary: "run uptime".to_owned(),
            expires_in: 60,
        }];
        app.candidates = vec!["new-host".to_owned()];

        for (pane, expected) in [
            (0, "host-a"),
            (1, "@work"),
            (2, "plan-token"),
            (3, "new-host"),
        ] {
            app.config_pane = pane;
            assert_eq!(
                app.on_key(Key::Char('y')),
                Effect::Yank(expected.to_owned()),
                "pane {pane}"
            );
        }
    }

    #[test]
    fn history_recall_walks_previous_commands_in_the_command_field_only() {
        let mut app = app();
        app.history = vec![
            HistoryRow {
                at: "t2".to_owned(),
                action: "run".to_owned(),
                on: "@work".to_owned(),
                argv: vec!["uptime".to_owned()],
                plan_only: false,
            },
            HistoryRow {
                at: "t1".to_owned(),
                action: "run".to_owned(),
                on: "@work".to_owned(),
                argv: vec!["df".to_owned(), "-h".to_owned()],
                plan_only: false,
            },
        ];
        app.view = View::Run;
        app.run_field = RunField::Command;
        app.on_key(Key::Char('i'));
        app.on_key(Key::Up);
        assert_eq!(app.input.as_ref().unwrap().buffer, "uptime");
        app.on_key(Key::Up);
        assert_eq!(app.input.as_ref().unwrap().buffer, "df -h");
        // And it stops at the oldest rather than wrapping to the newest.
        app.on_key(Key::Up);
        assert_eq!(app.input.as_ref().unwrap().buffer, "df -h");
    }

    #[test]
    fn enter_on_a_job_opens_its_log_and_resets_the_offset() {
        let mut app = app();
        app.view = View::Jobs;
        app.job_cursor = 1;
        app.log_job = Some("sd-a".to_owned());
        app.log_text = "old output".into();
        app.log_offset = 400;

        assert_eq!(app.on_key(Key::Enter), Effect::FetchLogs);
        assert_eq!(app.view, View::Logs);
        assert_eq!(app.log_job.as_deref(), Some("sd-b"));
        assert!(app.log_text.is_empty());
        assert_eq!(app.log_offset, 0);
    }

    #[test]
    fn reopening_the_same_job_keeps_what_was_already_read() {
        let mut app = app();
        app.view = View::Jobs;
        app.log_job = Some("sd-a".to_owned());
        app.log_text = "already here".into();
        app.log_offset = 12;
        app.on_key(Key::Enter);
        assert_eq!(app.log_text, "already here");
        assert_eq!(app.log_offset, 12);
    }

    #[test]
    fn switching_the_log_stream_starts_the_text_over_rather_than_mixing_them() {
        // Two files, captured separately. There is no ordering between
        // them, so appending one to the other would render a log that never
        // existed.
        let mut app = app();
        app.view = View::Logs;
        app.log_job = Some("sd-a".to_owned());
        app.log_text = "stdout line\n".into();
        app.log_offset = 12;
        assert_eq!(app.on_key(Key::Char('e')), Effect::FetchLogs);
        assert!(app.log_stderr);
        assert!(app.log_text.is_empty());
        assert_eq!(app.log_offset, 0);
    }

    #[test]
    fn a_log_slice_appends_and_advances_the_offset() {
        let mut app = app();
        app.absorb_logs(&LogChunk {
            text: "first\n".to_owned(),
            next_offset: 6,
            generation: 0,
        });
        app.absorb_logs(&LogChunk {
            text: "second\n".to_owned(),
            next_offset: 13,
            generation: 0,
        });
        assert_eq!(app.log_text, "first\nsecond\n");
        assert_eq!(app.log_offset, 13);
    }

    #[test]
    fn a_followed_log_keeps_a_bounded_tail_and_its_cursor_line() {
        const MIB: usize = 1024 * 1024;
        // 1 KiB lines, numbered so a cursor's line can be told apart.
        let lines = |from: usize, count: usize| {
            use std::fmt::Write as _;
            let mut text = String::new();
            for n in from..from + count {
                let _ = writeln!(text, "{n:07}{}", "x".repeat(1016));
            }
            text
        };
        let mut app = app();
        app.follow = false;
        let mut offset = 0;
        let mut absorb = |app: &mut App, text: String| {
            offset += u64::try_from(text.len()).unwrap();
            app.absorb_logs(&LogChunk {
                text,
                next_offset: offset,
                generation: 0,
            });
        };
        let below = LOG_RETAINED_BYTES / 1024 - 1024;
        absorb(&mut app, lines(0, below));
        assert_eq!(app.log_text.line_count(), below, "nothing dropped yet");
        // A line near the end survives the trim; line 0 does not.
        app.log_cursor = below - 100;
        let pointed = app.log_text.line(app.log_cursor).unwrap().to_owned();
        absorb(&mut app, lines(below, 2 * 1024));
        assert!(
            app.log_text.len() <= LOG_RETAINED_BYTES,
            "{}",
            app.log_text.len()
        );
        assert!(
            app.log_text.len() >= LOG_RETAINED_BYTES / 2,
            "{}",
            app.log_text.len()
        );
        assert!(
            app.log_text
                .starts_with("── earlier output is no longer kept here ──\n")
        );
        assert!(app.log_text.ends_with(&lines(below + 2 * 1024 - 1, 1)));
        assert!(app.status.contains("dropped"), "{}", app.status);
        assert_eq!(app.log_text.line(app.log_cursor).unwrap(), pointed);
        // Retention never touches the remote offset.
        assert_eq!(
            app.log_offset,
            u64::try_from((below + 2 * 1024) * 1024).unwrap()
        );

        // A cursor on a dropped line lands on the marker.
        app.log_cursor = 1;
        absorb(&mut app, lines(0, LOG_RETAINED_BYTES / 1024));
        assert_eq!(app.log_cursor, 0);
        assert!(
            app.log_text.len() <= LOG_RETAINED_BYTES + MIB,
            "{}",
            app.log_text.len()
        );
    }

    #[test]
    fn a_cursor_on_one_unterminated_line_follows_it_past_the_marker() {
        let mut app = app();
        app.follow = false;
        app.log_cursor = 0;
        let text = "y".repeat(LOG_RETAINED_BYTES + 1);
        app.absorb_logs(&LogChunk {
            next_offset: u64::try_from(text.len()).unwrap(),
            text,
            generation: 0,
        });
        assert!(
            app.log_text
                .starts_with("── earlier output is no longer kept here ──\n")
        );
        assert_eq!(app.log_text.line_count(), 2);
        assert_eq!(app.log_cursor, 1, "the cursor's line is the kept suffix");
    }

    #[test]
    fn trimming_a_log_buffer_cuts_whole_lines_or_whole_characters() {
        let mut buffer = LogBuffer::from("aa\nbb\ncc\ndd\n");
        assert_eq!(buffer.trim_front(64, "M\n"), None);
        assert_eq!(buffer, "aa\nbb\ncc\ndd\n");
        // Twelve bytes over a limit of eight: keep at least four, at a line.
        assert_eq!(buffer.trim_front(8, "M\n"), Some(3));
        assert_eq!(buffer, "M\ndd\n");
        assert_eq!(buffer.line_count(), 2);
        assert_eq!(buffer.line(1), Some("dd"));
        // One long line with no newline to cut at: cut at a character.
        let mut long = LogBuffer::from("ééééééééééé");
        assert_eq!(long.trim_front(20, "M\n"), Some(0));
        assert_eq!(long, "M\nééééé");
        assert_eq!(long.line_count(), 2);
    }

    #[test]
    fn a_rotated_log_draws_a_divider_rather_than_splicing() {
        // Splicing new bytes onto stale ones renders a log that never existed;
        // a silent reset hides that anything happened.
        let mut app = app();
        app.absorb_logs(&LogChunk {
            text: "old\n".to_owned(),
            next_offset: 4,
            generation: 0,
        });
        app.absorb_logs(&LogChunk {
            text: "new\n".to_owned(),
            next_offset: 4,
            generation: 1,
        });
        assert!(app.log_text.contains("trimmed or the job relaunched"));
        assert!(app.log_text.ends_with("new\n"));
        assert!(app.status.contains("trimmed"), "{}", app.status);
    }

    /// The line index and the cached search agree with recomputing from
    /// scratch, however the text arrived.
    ///
    /// The index is built from appended chunks and the search hits are
    /// extended from where the last scan stopped, so the cases that matter
    /// are chunk boundaries: inside a `\r\n`, inside a multibyte character,
    /// and an unterminated last line that a later chunk finishes (and that
    /// may stop or start matching when it does).
    #[test]
    fn the_log_line_index_and_search_cache_match_a_full_rescan() {
        let samples = [
            "",
            "\n",
            "\n\n",
            "a",
            "a\r",
            "a\r\n",
            "\r\n\r\nb",
            "one\ntwo\nthree\n",
            "Match\r\nno\nmaTCH tail",
            "épée ✓ match\n日本語\nmatch🚀",
            "mat\nch\nmatch\r\n\rmatch\r",
        ];
        for text in samples {
            for chunk in 1..=text.len().max(1) {
                let mut buffer = LogBuffer::default();
                let mut piece = String::new();
                for character in text.chars() {
                    piece.push(character);
                    if piece.len() >= chunk {
                        buffer.push_str(&piece);
                        piece.clear();
                        // Searching between appends is what exercises the
                        // incremental path, including the withdrawn tail hit.
                        let _ = buffer.with_matches("match", <[usize]>::len);
                    }
                }
                buffer.push_str(&piece);

                let expected: Vec<&str> = text.lines().collect();
                let indexed: Vec<&str> = (0..buffer.line_count())
                    .map(|index| buffer.line(index).unwrap())
                    .collect();
                assert_eq!(indexed, expected, "{text:?} in chunks of {chunk}");
                assert_eq!(buffer.line(buffer.line_count()), None);
                assert_eq!(buffer, text);

                let hits: Vec<usize> = expected
                    .iter()
                    .enumerate()
                    .filter(|(_, line)| line.to_lowercase().contains("match"))
                    .map(|(index, _)| index)
                    .collect();
                assert_eq!(
                    buffer.with_matches("MATCH", <[usize]>::to_vec),
                    hits,
                    "{text:?} in chunks of {chunk}"
                );
            }
        }

        // A clear invalidates cached hits even when the same term returns.
        let mut buffer = LogBuffer::from("match\nmatch\n");
        assert_eq!(buffer.with_matches("match", <[usize]>::to_vec), [0, 1]);
        buffer.clear();
        buffer.push_str("no\nmatch\n");
        assert_eq!(buffer.with_matches("match", <[usize]>::to_vec), [1]);
        assert_eq!(LogBuffer::from("a\nb".to_owned()).line(1), Some("b"));
    }

    #[test]
    fn log_search_navigation_wraps_and_follow_positions_new_chunks() {
        let mut app = app();
        app.view = View::Logs;
        app.log_job = Some("sd-a".to_owned());
        app.log_text = "zero\nmatch one\ntwo\nmatch two\n".into();
        app.log_search = "match".to_owned();

        assert_eq!(app.on_key(Key::Char('n')), Effect::None);
        assert_eq!(app.log_cursor, 1);
        assert!(!app.follow);
        app.on_key(Key::Char('n'));
        assert_eq!(app.log_cursor, 3);
        app.on_key(Key::Char('n'));
        assert_eq!(app.log_cursor, 1, "next wraps to the first hit");
        app.on_key(Key::Char('N'));
        assert_eq!(app.log_cursor, 3, "previous wraps to the last hit");

        app.on_key(Key::Char('f'));
        assert!(app.follow);
        app.absorb_logs(&LogChunk {
            text: "newest\n".to_owned(),
            next_offset: 42,
            generation: 0,
        });
        assert_eq!(app.log_cursor, 4, "follow anchors the newest line");
    }

    #[test]
    fn an_empty_command_is_refused_rather_than_run() {
        let mut app = app();
        app.view = View::Run;
        app.run_command = "   ".to_owned();
        assert_eq!(app.on_key(Key::Enter), Effect::None);
        assert!(app.status.contains("command"), "{}", app.status);
    }

    #[test]
    fn a_run_carries_the_cwd_and_env_fields_when_they_are_filled_in() {
        let mut app = app();
        app.view = View::Run;
        app.run_hosts = "@work".to_owned();
        app.run_command = "cargo test".to_owned();
        app.run_cwd = "/home/me/ws".to_owned();
        app.run_env = "TOKEN CARGO_HOME".to_owned();
        assert_eq!(
            app.on_key(Key::Enter),
            Effect::Run {
                host_set: "@work".to_owned(),
                command: vec!["cargo".to_owned(), "test".to_owned()],
                cwd: Some("/home/me/ws".to_owned()),
                env: vec!["TOKEN".to_owned(), "CARGO_HOME".to_owned()],
            }
        );
    }

    #[test]
    fn host_set_completion_after_unicode_whitespace_does_not_panic() {
        let mut app = app();
        app.view = View::Run;
        app.config_sets = vec![SetRow {
            name: "@work".to_owned(),
            kind: "group".to_owned(),
            members: vec!["edge".to_owned()],
        }];
        app.run_field = RunField::Hosts;
        app.on_key(Key::Char('i'));
        for character in "edge\u{2003}@w".chars() {
            app.on_key(Key::Char(character));
        }
        app.on_key(Key::Tab);
        assert_eq!(
            app.input.as_ref().map(|input| input.buffer.as_str()),
            Some("edge\u{2003}@work")
        );
    }

    #[test]
    fn a_refresh_that_reorders_rows_keeps_the_selected_row() {
        let mut app = App::new(Vec::new());
        // Sorted by load: edge is second while idle, first once busy.
        app.sort_by = 2;
        app.absorb_fleet(vec![host("ares", true), host("edge", true)]);
        app.host_cursor = 1;
        assert_eq!(app.visible_hosts()[app.host_cursor].host, "edge");
        let mut busy = host("edge", true);
        busy.load = Some([9.0, 0.0, 0.0]);
        app.absorb_fleet(vec![host("ares", true), busy]);
        assert_eq!(app.visible_hosts()[app.host_cursor].host, "edge");

        app.absorb_jobs(vec![job("sd-a"), job("sd-b")]);
        app.job_cursor = 1;
        app.absorb_jobs(vec![job("sd-new"), job("sd-a"), job("sd-b")]);
        assert_eq!(app.visible_jobs()[app.job_cursor].id, "sd-b");

        // A row that has gone leaves the cursor in place, inside the list.
        app.absorb_jobs(vec![job("sd-new")]);
        assert_eq!(app.job_cursor, 0);
    }

    #[test]
    fn run_host_set_tab_completes_the_shared_inventory_vocabulary() {
        let mut app = app();
        app.view = View::Run;
        app.config_sets = vec![
            SetRow {
                name: "@work".to_owned(),
                kind: "group".to_owned(),
                members: vec!["edge".to_owned()],
            },
            SetRow {
                name: "%gpu".to_owned(),
                kind: "tag".to_owned(),
                members: vec!["queue1".to_owned()],
            },
        ];
        app.run_field = RunField::Hosts;
        app.on_key(Key::Char('i'));
        app.on_key(Key::Char('@'));
        app.on_key(Key::Tab);
        assert_eq!(
            app.input.as_ref().map(|input| input.buffer.as_str()),
            Some("@work")
        );
        assert_eq!(app.run_field, RunField::Hosts);
        app.on_key(Key::Tab);
        assert_eq!(app.run_field, RunField::Command);
    }

    #[test]
    fn submit_modal_accepts_inline_manifest_text_and_drain() {
        let mut app = app();
        app.view = View::Jobs;
        app.on_key(Key::Char('n'));
        app.on_key(Key::Char('m'));
        app.on_key(Key::Char('d'));
        app.on_key(Key::Char('i'));
        for character in "name = 'inline'".chars() {
            app.on_key(Key::Char(character));
        }
        // Enter is a newline in inline TOML; Esc leaves the field.
        app.on_key(Key::Esc);
        let effect = app.on_key(Key::Char('p'));
        let Effect::Submit {
            manifest,
            token,
            on,
            plan,
        } = effect
        else {
            panic!("inline submit should produce a typed request");
        };
        assert_eq!(manifest, "name = 'inline'");
        assert!(token.starts_with("inline-"), "{token}");
        assert_eq!(on, None);
        assert!(plan);
        assert!(app.submit_drain);
    }

    #[test]
    fn an_expired_confirmation_cannot_execute_its_effect() {
        let mut app = app();
        app.show_confirmation(
            "cancel sd-a".to_owned(),
            Effect::Cancel {
                job: "sd-a".to_owned(),
            },
            Some("plan-1".to_owned()),
            Some(10),
            Some("cancel".to_owned()),
        );
        app.now_ms = Some(10_000);
        assert_eq!(
            app.on_key(Key::Char('y')),
            Effect::RevokePlan {
                token: "plan-1".to_owned()
            }
        );
        assert_eq!(app.overlay, Overlay::None);
        assert!(app.status.contains("expired"), "{}", app.status);
    }

    #[test]
    fn a_shrinking_job_table_does_not_leave_the_cursor_past_the_end() {
        let mut app = app();
        app.job_cursor = 2;
        app.absorb_jobs(vec![job("sd-a")]);
        assert_eq!(app.job_cursor, 0);
        app.absorb_jobs(Vec::new());
        assert_eq!(app.job_cursor, 0);
        assert!(app.selected_job().is_none());
    }

    #[test]
    fn opening_logs_with_no_job_selected_says_so_rather_than_showing_nothing() {
        let mut app = App::new(Vec::new());
        app.on_key(Key::Char('3'));
        assert_eq!(app.view, View::Logs);
        assert!(app.status.contains("no job selected"), "{}", app.status);
    }

    #[test]
    fn a_gate_asks_only_when_the_host_count_warrants_it() {
        let app = app();
        let effect = Effect::RefreshFleet;
        let two = vec!["a".to_owned(), "b".to_owned()];
        assert_eq!(app.gate(&two, "run", effect.clone()), effect);

        let three = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let gated = app.gate(&three, "run true", effect.clone());
        let Effect::Confirm { plan, then } = gated else {
            panic!("three hosts is past the limit");
        };
        assert!(plan.contains("3 host(s)"), "{plan}");
        assert!(plan.contains("a, b, c"), "{plan}");
        assert_eq!(*then, effect);
    }

    #[test]
    fn adding_a_host_needs_a_keystroke_that_names_it() {
        // Propose, never grant. Nothing enters `@all` from a cursor movement.
        let mut app = app();
        app.view = View::Config;
        app.config_pane = 3;
        app.candidates = vec!["newbox".to_owned()];
        assert_eq!(
            app.on_key(Key::Enter),
            Effect::ProposeHost {
                alias: "newbox".to_owned()
            }
        );
    }

    #[test]
    fn a_live_run_folds_partial_answers_as_they_arrive() {
        use spacedeck::contract::{HostResult, Stream, StreamEvent, Summary};
        let mut app = App::new(Vec::new());
        // Interleaved: queue1 says "a", queue2 says "a", queue1 says "b".
        assert!(!app.absorb_stream_event(&StreamEvent::line("queue1", Stream::Stdout, "a")));
        assert!(!app.absorb_stream_event(&StreamEvent::line("queue2", Stream::Stdout, "a")));
        let rows: Vec<&str> = app.run_results.iter().map(|r| r.hosts.as_str()).collect();
        assert_eq!(rows, vec!["queue[1-2]"], "agreeing so far, one row");
        assert!(!app.absorb_stream_event(&StreamEvent::line("queue1", Stream::Stdout, "b")));
        let rows: Vec<(&str, &str)> = app
            .run_results
            .iter()
            .map(|r| (r.hosts.as_str(), r.output.as_str()))
            .collect();
        assert_eq!(rows, vec![("queue1", "a\nb\n"), ("queue2", "a\n")]);
        assert!(
            app.status.contains("2 host(s) still answering"),
            "{}",
            app.status
        );
        // queue2 catches up and both finish: one row again, exit 0.
        assert!(!app.absorb_stream_event(&StreamEvent::line("queue2", Stream::Stdout, "b")));
        let done = HostResult::ok("queue1", 0, String::new(), 5);
        assert!(!app.absorb_stream_event(&StreamEvent::host_done(&done)));
        let done = HostResult::ok("queue2", 0, String::new(), 6);
        assert!(!app.absorb_stream_event(&StreamEvent::host_done(&done)));
        assert!(app.absorb_stream_event(&StreamEvent::summary(Summary {
            total: 2,
            ok: 2,
            ..Summary::default()
        })));
        assert_eq!(app.run_results.len(), 1);
        assert_eq!(app.run_results[0].hosts, "queue[1-2]");
        assert_eq!(app.run_results[0].exit, Some(0));
        assert_eq!(
            app.status,
            "2 host(s): 2 ok, 0 failed, 0 unreachable — 1 distinct answer(s)"
        );
    }

    #[test]
    fn a_job_detail_shows_the_lifecycle_journal_tail_after_the_facts() {
        use spacedeck::job::LifecycleEvent;

        let event = |name: &str, schema: &str| LifecycleEvent {
            event: name.to_owned(),
            schema: schema.to_owned(),
        };
        let mut app = App::new(Vec::new());
        let detail = JobDetail {
            id: "sd-01JTESTTESTTESTTESTTESTTJA".to_owned(),
            run_id: Some("c".repeat(64)),
            host: "h1".to_owned(),
            status: "killed".to_owned(),
            events: vec![
                event("supervisor_started", spacedeck::job::LIFECYCLE_EVENT_SCHEMA),
                event("cancel_requested", spacedeck::job::LIFECYCLE_EVENT_SCHEMA),
                event("killed", "spacedeck/lifecycle-v9"),
            ],
            events_skipped: 2,
            ..JobDetail::default()
        };
        app.show_job_detail(&detail);
        let Overlay::Detail { body, .. } = &app.overlay else {
            panic!("a job detail is a detail overlay: {:?}", app.overlay);
        };
        // The facts first, then the journal as a labelled section: the status
        // row is untouched by anything the journal says.
        assert_eq!(body[1], "status      killed");
        assert_eq!(body[4], format!("run ID      {}", "c".repeat(64)));
        let start = body
            .iter()
            .position(|row| row.starts_with("events"))
            .expect("an events section");
        assert_eq!(
            &body[start..],
            [
                "events      3 recorded, 2 unreadable",
                "  supervisor_started",
                "  cancel_requested",
                "  killed (spacedeck/lifecycle-v9)",
            ]
        );

        // A long journal shows its tail, and says so.
        let detail = JobDetail {
            events: (0..LIFECYCLE_ROWS + 3)
                .map(|n| event(&format!("e{n}"), spacedeck::job::LIFECYCLE_EVENT_SCHEMA))
                .collect(),
            ..detail
        };
        app.show_job_detail(&detail);
        let Overlay::Detail { body, .. } = &app.overlay else {
            panic!("a job detail is a detail overlay: {:?}", app.overlay);
        };
        let start = body
            .iter()
            .position(|row| row.starts_with("events"))
            .unwrap();
        assert_eq!(
            body[start],
            format!(
                "events      {} recorded, 2 unreadable, last {LIFECYCLE_ROWS} shown",
                LIFECYCLE_ROWS + 3
            )
        );
        assert_eq!(body[start + 1], "  e3");
        assert_eq!(body.len() - start - 1, LIFECYCLE_ROWS);

        // And a job from before the journal existed looks as it always did.
        app.show_job_detail(&JobDetail::default());
        let Overlay::Detail { body, .. } = &app.overlay else {
            panic!("a job detail is a detail overlay: {:?}", app.overlay);
        };
        assert!(
            !body.iter().any(|row| row.starts_with("events")),
            "{body:?}"
        );
    }

    #[test]
    fn a_job_detail_keeps_diagnostics_additive_and_scrollable() {
        let context =
            spacedeck::job_diagnostics::TelemetryContext::unavailable("native", "ring unavailable");
        let mut app = App::new(Vec::new());
        let detail = JobDetail {
            id: "sd-01JDIAGNOSTICDETAIL000000000".to_owned(),
            host: "h1".to_owned(),
            status: "exited:17".to_owned(),
            telemetry_context: Some(context),
            stderr_tail: Some("first\nsecond\n".to_owned()),
            stderr_tail_truncated: true,
            ..JobDetail::default()
        };
        app.show_job_detail(&detail);
        let Overlay::Detail { body, .. } = &app.overlay else {
            panic!(
                "diagnostic job detail is a detail overlay: {:?}",
                app.overlay
            );
        };
        assert_eq!(body[1], "status      exited:17");
        assert!(body.iter().any(|line| line.contains("ring unavailable")));
        assert!(body.iter().any(|line| line == "stderr tail"));
        assert!(body.iter().any(|line| line == "  first"));
        assert!(body.iter().any(|line| line == "stderr tail truncated"));
        assert_eq!(detail.status, "exited:17");
    }

    #[test]
    fn a_job_detail_distinguishes_unavailable_and_empty_stderr_tail() {
        let mut app = App::new(Vec::new());
        let unavailable = JobDetail {
            id: "sd-01JDIAGNOSTICEMPTY0000000000".to_owned(),
            host: "h1".to_owned(),
            status: "exited:0".to_owned(),
            ..JobDetail::default()
        };
        app.show_job_detail(&unavailable);
        let Overlay::Detail { body, .. } = &app.overlay else {
            panic!(
                "unavailable stderr detail is a detail overlay: {:?}",
                app.overlay
            );
        };
        assert!(!body.iter().any(|line| line == "stderr tail"));

        let mut empty = unavailable;
        empty.stderr_tail = Some(String::new());
        app.show_job_detail(&empty);
        let Overlay::Detail { body, .. } = &app.overlay else {
            panic!("empty stderr detail is a detail overlay: {:?}", app.overlay);
        };
        assert!(body.iter().any(|line| line == "stderr tail"));
        assert!(body.iter().any(|line| line == "  (empty)"));
    }

    /// Draining a live run in batches folds results once per drain pass and
    /// preserves observable state identically to absorbing each event individually.
    #[test]
    fn batched_live_drain_matches_sequential_event_absorption() {
        use spacedeck::contract::{HostStatus, Stream, StreamEvent, Summary};
        let events = vec![
            StreamEvent::line("queue1", Stream::Stdout, "alpha"),
            StreamEvent::line("queue2", Stream::Stdout, "alpha"),
            StreamEvent::line("queue1", Stream::Stdout, "beta"),
            StreamEvent::line("queue2", Stream::Stderr, "warning"),
            StreamEvent::HostDone {
                schema: "spacedeck/v1".to_owned(),
                host: "queue1".to_owned(),
                exit: Some(0),
                status: HostStatus::Ok,
                duration_ms: 12,
                error: None,
            },
            StreamEvent::HostDone {
                schema: "spacedeck/v1".to_owned(),
                host: "queue3".to_owned(),
                exit: None,
                status: HostStatus::Unreachable,
                duration_ms: 5,
                error: Some("connection refused".to_owned()),
            },
            StreamEvent::summary(Summary {
                total: 3,
                ok: 1,
                unreachable: 1,
                ..Summary::default()
            }),
        ];

        let mut seq_app = App::new(Vec::new());
        for ev in &events {
            seq_app.absorb_stream_event(ev);
        }

        let mut batch_app = App::new(Vec::new());
        let (tx, rx) = std::sync::mpsc::channel();
        batch_app.begin_live_run(rx);
        for ev in events {
            tx.send(ev).unwrap();
        }
        batch_app.drain_live();

        assert_eq!(batch_app.run_results, seq_app.run_results);
        assert_eq!(batch_app.live_partial, seq_app.live_partial);
        assert_eq!(batch_app.live_done, seq_app.live_done);
        assert_eq!(batch_app.run_outcomes, seq_app.run_outcomes);
        assert_eq!(batch_app.status, seq_app.status);
        assert_eq!(batch_app.failure, seq_app.failure);
        assert_eq!(batch_app.alarm, seq_app.alarm);
        assert_eq!(batch_app.result_cursor, seq_app.result_cursor);
    }

    /// Draining an in-flight batch before a closing summary refolds partial
    /// answers once and updates the running status identically to sequential absorption.
    #[test]
    fn in_flight_live_drain_matches_sequential_event_absorption() {
        use spacedeck::contract::{Stream, StreamEvent};
        let events = vec![
            StreamEvent::line("queue1", Stream::Stdout, "alpha"),
            StreamEvent::line("queue2", Stream::Stdout, "alpha"),
            StreamEvent::line("queue1", Stream::Stdout, "beta"),
        ];

        let mut seq_app = App::new(Vec::new());
        for ev in &events {
            seq_app.absorb_stream_event(ev);
        }

        let mut batch_app = App::new(Vec::new());
        let (tx, rx) = std::sync::mpsc::channel();
        batch_app.begin_live_run(rx);
        for ev in events {
            tx.send(ev).unwrap();
        }
        batch_app.drain_live();

        assert_eq!(batch_app.run_results, seq_app.run_results);
        assert_eq!(batch_app.live_partial, seq_app.live_partial);
        assert_eq!(batch_app.status, seq_app.status);
    }
}
