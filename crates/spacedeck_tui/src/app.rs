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

use std::collections::BTreeMap;

use crate::ops::{
    ConfigHostRow, HistoryRow, JobDetail, JobRow, Listing, LogChunk, PlanRow, RunRow, SessionRow,
    SetRow, SyncRow,
};
use spacedeck::telemetry::HostSample;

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
#[derive(Debug, Clone, PartialEq, Eq)]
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
        /// Names to carry from the client environment.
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
    /// Environment names to carry, space separated.
    Env,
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
    /// Search within the accumulated log text.
    LogSearch,
}

/// A text field with focus.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Input {
    /// What it is for.
    pub kind: InputKind,
    /// What has been typed.
    pub buffer: String,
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

/// The whole cockpit.
// Each flag is an independent thing an operator toggled — follow, stderr,
// GPU-only, free-slots, group-by-manifest, all-jobs, busy, quit. Folding them
// into two-variant enums would rename them without changing anything, and
// folding them into a state machine would claim a relationship between "am I
// following this log" and "is a request outstanding" that does not exist.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Default)]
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
    /// Free capacity per host, once `f` has asked for it.
    pub free_slots: BTreeMap<String, u32>,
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
    /// Profiles the cockpit is watching, by name.
    ///
    /// The watcher lives in this process and ends with it, which the row says.
    pub watching: Vec<String>,
    /// The last fan-out's folded answers.
    pub run_results: Vec<RunRow>,
    /// A run in progress, arriving line by line.
    pub live: Option<crate::ops::LiveRun>,
    /// Each host's answer so far, while a live run is in progress.
    pub live_partial: BTreeMap<String, spacedeck::contract::HostResult>,
    /// Rows marked for the side-by-side diff.
    pub diff_marks: Vec<usize>,
    /// Selected row in the results table.
    pub result_cursor: usize,
    /// Previous commands, newest first, read from the audit log.
    pub history: Vec<HistoryRow>,
    /// How far back `Up` has walked through them.
    pub history_cursor: Option<usize>,
    /// The last command that was run, for `!`.
    pub last_run: Option<(String, Vec<String>)>,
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
    /// That log's accumulated text.
    pub log_text: String,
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
    /// The run view's environment-names field.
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
    /// The session `enter` last peeked at, so `w` has something to re-peek.
    pub last_peek: Option<(String, String)>,
    /// Set when the cockpit should exit.
    pub quit: bool,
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
            // True until a data source says otherwise, which only the HTTP one
            // does: the cockpit's ordinary case is the machine holding the keys.
            inventory_is_readable: true,
            status: "loading".to_owned(),
            ..Self::default()
        }
    }

    /// Reports a failure on the status line.
    pub fn fail(&mut self, message: impl Into<String>) {
        self.status = message.into();
        self.alarm = true;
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
        match self.dispatch(key) {
            Effect::Confirm { plan, then } => {
                self.overlay = Overlay::Confirm { plan, then };
                Effect::None
            }
            other => other,
        }
    }

    fn dispatch(&mut self, key: Key) -> Effect {
        // A text field owns every printable key while it has focus, and nothing
        // else does. This is the one place that decides it.
        if self.input.is_some() {
            return self.type_into_field(key);
        }
        if !matches!(self.overlay, Overlay::None) {
            return self.overlay_key(key);
        }
        match key {
            Key::Char('q') => {
                self.quit = true;
                Effect::Quit
            }
            Key::Esc => {
                // Esc clears the filter before it means anything else: a table
                // that is still filtered after the operator pressed Escape is a
                // table that hides rows nobody asked it to hide.
                if self.filter.is_empty() {
                    self.quit = true;
                    return Effect::Quit;
                }
                self.filter.clear();
                self.clamp_cursors();
                Effect::None
            }
            Key::Char('?') => {
                self.overlay = Overlay::Help;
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
            Key::Tab => {
                self.view = self.view.next();
                self.on_enter_view()
            }
            Key::BackTab => {
                self.view = self.view.previous();
                self.on_enter_view()
            }
            Key::Char(digit @ '1'..='7') => {
                let index = digit as usize - '1' as usize;
                self.view = View::ALL[index];
                self.on_enter_view()
            }
            Key::Down | Key::Char('j') => {
                self.move_cursor(1);
                Effect::None
            }
            Key::Up | Key::Char('k') => {
                self.move_cursor(-1);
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
            // Confirmed whatever the count, as `c` is: a key pressed
            // on the wrong row must not put a packet on the wire.
            Key::Char('W') => match self.selected_host().map(|h| h.host.clone()) {
                Some(host) => Effect::Confirm {
                    plan: format!("wake {host}: send a magic packet to it"),
                    then: Box::new(Effect::Wake { host }),
                },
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
            Key::Char('R') => {
                let Some(manifest) = self.selected_job().and_then(|j| j.manifest.clone()) else {
                    "this job names no manifest, so there is nothing to resume"
                        .clone_into(&mut self.status);
                    return Effect::None;
                };
                Effect::Confirm {
                    plan: format!("resume manifest {manifest}: place whatever is left of it"),
                    then: Box::new(Effect::Resume { manifest }),
                }
            }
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
                Effect::None
            }
            _ => Effect::None,
        }
    }

    fn logs_key(&mut self, key: Key) -> Effect {
        match key {
            Key::Char('f') => {
                self.follow = !self.follow;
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
                if self.log_stderr { "stderr" } else { "stdout" }.clone_into(&mut self.status);
                Effect::FetchLogs
            }
            Key::Char('E') => match &self.log_job {
                Some(job) => Effect::Exec {
                    what: ExecTarget::EditLog {
                        job: job.clone(),
                        text: self.log_text.clone(),
                    },
                    // An editor needs a return point, so it replaces the
                    // cockpit's pane rather than appearing beside it.
                    how: Placement::InPlace,
                },
                None => Effect::None,
            },
            _ => Effect::None,
        }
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
                self.plan_run(host_set, command)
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
            _ => Effect::None,
        }
    }

    fn sync_key(&mut self, key: Key) -> Effect {
        match key {
            Key::Char('w') => match self.selected_profile().map(|p| p.name.clone()) {
                Some(name) => {
                    if let Some(index) = self.watching.iter().position(|w| *w == name) {
                        self.watching.remove(index);
                        self.status = format!("stopped watching {name}");
                    } else {
                        self.watching.push(name.clone());
                        self.status =
                            format!("watching {name}; the watcher ends when the cockpit does");
                    }
                    Effect::None
                }
                None => Effect::None,
            },
            Key::Char('o') => {
                self.open_field(InputKind::SyncOn);
                Effect::None
            }
            _ => Effect::None,
        }
    }

    fn sessions_key(&mut self, key: Key) -> Effect {
        match key {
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
                    },
                    how: self.placement,
                },
                None => Effect::None,
            },
            Key::Char('w') => {
                self.follow = !self.follow;
                if self.follow {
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
            _ => Effect::None,
        }
    }

    /// A key while an overlay is up.
    fn overlay_key(&mut self, key: Key) -> Effect {
        match &self.overlay {
            Overlay::Confirm { then, .. } => {
                if key == Key::Char('y') {
                    let effect = (**then).clone();
                    self.overlay = Overlay::None;
                    // Only a run takes the one-shot. Setting it for every
                    // confirmation left it armed after a confirmed cancel or
                    // sync, and the next wide run went without asking — the
                    // rail removed by a keystroke on a different view.
                    self.confirmed = matches!(effect, Effect::Run { .. });
                    return effect;
                }
                // Anything that is not `y` is a no. A modal where several keys
                // mean yes is a modal that gets dismissed by accident.
                self.overlay = Overlay::None;
                "cancelled".clone_into(&mut self.status);
                Effect::None
            }
            Overlay::Submit => self.submit_key(key),
            Overlay::Help | Overlay::Detail { .. } => {
                self.overlay = Overlay::None;
                Effect::None
            }
            Overlay::None => Effect::None,
        }
    }

    fn submit_key(&mut self, key: Key) -> Effect {
        match key {
            Key::Esc | Key::Char('q') => {
                self.overlay = Overlay::None;
                Effect::None
            }
            Key::Down | Key::Char('j') => {
                let len = self.manifests.len();
                if len > 0 {
                    self.manifest_cursor = (self.manifest_cursor + 1).min(len - 1);
                }
                Effect::None
            }
            Key::Up | Key::Char('k') => {
                self.manifest_cursor = self.manifest_cursor.saturating_sub(1);
                Effect::None
            }
            Key::Char('t') => {
                self.open_field(InputKind::SubmitToken);
                Effect::None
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
                            "submit {} with token {}",
                            self.manifests
                                .get(self.manifest_cursor)
                                .map_or("?", String::as_str),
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
        let Some(manifest) = self.manifests.get(self.manifest_cursor).cloned() else {
            "no manifest selected".clone_into(&mut self.status);
            return Effect::None;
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
        let stem = manifest.rsplit('/').next().unwrap_or(manifest);
        format!("{stem}-{}", self.session_nonce)
    }

    fn open_field(&mut self, kind: InputKind) {
        let buffer = match &kind {
            InputKind::Run(RunField::Hosts) => self.run_hosts.clone(),
            InputKind::Run(RunField::Command) => self.run_command.clone(),
            InputKind::Run(RunField::Cwd) => self.run_cwd.clone(),
            InputKind::Run(RunField::Env) => self.run_env.clone(),
            InputKind::SubmitToken => self.submit_token.clone(),
            _ => String::new(),
        };
        "typing — esc to leave the field".clone_into(&mut self.status);
        self.input = Some(Input { kind, buffer });
    }

    fn type_into_field(&mut self, key: Key) -> Effect {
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
                input.buffer.push(c);
                self.commit_live();
                Effect::None
            }
            Key::Backspace => {
                input.buffer.pop();
                self.commit_live();
                Effect::None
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

    /// Applies a filter or a log search while it is being typed.
    fn commit_live(&mut self) {
        let Some(input) = &self.input else { return };
        match input.kind {
            InputKind::Filter => {
                self.filter.clone_from(&input.buffer);
                self.clamp_cursors();
            }
            InputKind::LogSearch => self.log_search.clone_from(&input.buffer),
            _ => {}
        }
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
                Effect::Sync {
                    profile,
                    on,
                    plan: true,
                }
            }
            InputKind::SubmitToken => {
                self.submit_token = input.buffer;
                Effect::None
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

    /// `--on <set>` from a command line, or the default.
    fn on_of(argv: &[String], default: &str) -> String {
        argv.windows(2)
            .find(|pair| pair[0] == "--on")
            .map_or_else(|| default.to_owned(), |pair| pair[1].clone())
    }

    /// `--on <set>` from a command line, if it was given.
    fn on_option(argv: &[String]) -> Option<String> {
        argv.windows(2)
            .find(|pair| pair[0] == "--on")
            .map(|pair| pair[1].clone())
    }

    /// Everything after a bare `--`, which is the command a verb carries.
    fn after_separator(argv: &[String]) -> Vec<String> {
        argv.iter()
            .position(|a| a == "--")
            .map(|index| argv[index + 1..].to_vec())
            .unwrap_or_default()
    }

    /// The first argument that is neither a flag nor a flag's value.
    ///
    /// Deliberately tiny: this parses the handful of shapes the cockpit's `:`
    /// line accepts, and refuses anything else by name. A second copy of
    /// `clap` here would be a second opinion about what a verb means, which is
    /// the one thing `:` exists to avoid.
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
                skip = arg == "--on";
                continue;
            }
            return Some(arg.clone());
        }
        None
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
        match verb {
            "run" => {
                let command = Self::after_separator(argv);
                if command.is_empty() {
                    return Err("run needs a command after `--`".to_owned());
                }
                Ok(Effect::Run {
                    host_set: Self::on_of(argv, "@all"),
                    command,
                    cwd: None,
                    env: Vec::new(),
                })
            }
            "status" | "gpus" | "ping" if verb != "ping" || Self::positional(argv).is_none() => {
                Ok(Effect::RefreshFleet)
            }
            "ping" => Ok(Effect::Ping {
                host: Self::positional(argv).unwrap_or_default(),
            }),
            "jobs" => Ok(Effect::RefreshJobs),
            "job" => Self::positional(argv).map_or_else(
                || Err("job needs an id".to_owned()),
                |job| Ok(Effect::JobDetail { job }),
            ),
            "cancel" => Self::positional(argv).map_or_else(
                || Err("cancel needs a job id".to_owned()),
                |job| {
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
                        on: Self::on_option(argv),
                        // Always a plan first, whatever was typed: `:` is a
                        // faster way to reach a verb, not a way around the rail
                        // in front of it.
                        plan: true,
                    })
                },
            ),
            "resume" => Self::positional(argv).map_or_else(
                || Err("resume needs a manifest id".to_owned()),
                |manifest| Ok(Effect::Resume { manifest }),
            ),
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
                        on: Self::on_option(argv),
                        plan: true,
                    })
                },
            ),
            // Both land on the Config view's read, which is where the
            // inventory, the sets and the pending tokens all come from.
            "config" | "plans" => Ok(Effect::Plans),
            "" => Ok(Effect::None),
            other => Err(format!(
                "{other} is not a verb the cockpit can run; run it from a shell"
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
            View::Config => self
                .config_hosts
                .get(self.config_cursor)
                .map(|h| h.name.clone()),
            View::Run => self
                .run_results
                .get(self.result_cursor)
                .map(|r| r.output.clone()),
        }
    }

    /// What entering a view should load.
    fn on_enter_view(&mut self) -> Effect {
        // A filter is about the table it was typed on, so carrying it into
        // another view would hide rows for a reason that is no longer on
        // screen. `S` sets it deliberately and immediately after this runs.
        self.filter.clear();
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
                    on: None,
                    plan: true,
                },
                None => Effect::None,
            },
            View::Sessions => match self.selected_session() {
                Some(session) => Effect::Peek {
                    host: session.host.clone(),
                    session: session.name.clone(),
                },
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
        self.last_run = Some((host_set.clone(), command.clone()));
        let cwd = (!self.run_cwd.trim().is_empty()).then(|| self.run_cwd.trim().to_owned());
        let env: Vec<String> = self
            .run_env
            .split_whitespace()
            .map(ToOwned::to_owned)
            .collect();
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
            View::Logs => return,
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
        *cursor = usize::try_from(clamped).unwrap_or(0);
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
    #[must_use]
    pub fn bindings(&self) -> Vec<(&'static str, &'static str)> {
        let mut out = vec![
            ("1-7 / tab", "switch view"),
            ("j k / arrows", "move the cursor"),
            ("r", "refresh this view"),
            ("/", "filter this table (esc clears)"),
            (":", "run any CLI verb"),
            ("y", "copy the selected row's identifier"),
            ("?", "this overlay"),
            ("q", "quit"),
        ];
        out.extend(match self.view {
            View::Fleet => vec![
                ("enter", "host detail: capabilities, GPUs, jobs"),
                ("s", "interactive shell on this host"),
                ("S", "sessions on this host"),
                ("x", "run, with this host pre-filled"),
                ("p", "ping this host"),
                ("g", "GPU hosts only"),
                ("f", "free-slots column"),
                ("i", "mark the hosts whose cards stayed idle"),
                ("W", "wake this host, after confirming"),
                ("o", "sort by the next column"),
            ],
            View::Jobs => vec![
                ("enter", "this job's log"),
                ("d", "job detail, including result_line"),
                ("c", "cancel, after confirming"),
                ("R", "resume this job's manifest"),
                ("a", "include finished jobs"),
                ("m", "group by manifest"),
                ("L", "the ledger: what this fleet's work cost"),
                ("n", "submit a manifest"),
            ],
            View::Logs => vec![
                ("f", "follow"),
                ("e", "stdout / stderr"),
                ("/", "search within the log"),
                ("E", "open the log in $EDITOR"),
            ],
            View::Run => vec![
                ("i", "type into the selected field"),
                ("^t / tab", "next field"),
                ("enter", "run"),
                ("!", "re-run the last command"),
                ("D", "mark a row for the diff"),
                ("up", "recall a previous command, while typing"),
            ],
            View::Sync => vec![
                ("enter", "plan this profile, then y to run it"),
                ("o", "narrow it to a host set"),
                ("w", "watch this profile"),
            ],
            View::Sessions => vec![
                ("enter", "peek at this session"),
                ("a", "attach to it"),
                ("w", "re-peek on the refresh interval"),
            ],
            View::Config => vec![
                ("h s p n", "hosts / sets / plans / new host"),
                ("enter", "preview the block for this alias"),
                ("x", "revoke the selected plan token"),
                ("e", "open config.toml in $EDITOR"),
                ("d", "this machine's own self-check"),
            ],
        });
        out
    }

    /// Folds a fetched log slice into the accumulated text.
    ///
    /// A changed generation means the log was trimmed at its cap or the payload
    /// truncated its own file, so the accumulated text and the offset both mean
    /// nothing. A divider says so and the text starts over: splicing new bytes
    /// onto stale ones renders a log that never existed.
    pub fn absorb_logs(&mut self, chunk: &LogChunk) {
        if chunk.generation != self.log_generation && !self.log_text.is_empty() {
            self.log_text.clear();
            self.log_offset = 0;
            self.log_text
                .push_str("── the log was trimmed or the job relaunched ──\n");
            "the log was trimmed; showing it from the start".clone_into(&mut self.status);
        }
        self.log_generation = chunk.generation;
        self.log_text.push_str(&chunk.text);
        self.log_offset = chunk.next_offset;
    }

    /// Starts folding a live run's events as they arrive.
    pub fn begin_live_run(&mut self, events: crate::ops::LiveRun) {
        self.live = Some(events);
        self.live_partial.clear();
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
            done |= self.absorb_stream_event(event);
        }
        if done || closed {
            self.live = None;
        }
    }

    /// Folds one event of a live run into the partial answers, and says
    /// whether it was the closing summary.
    ///
    /// The fold is the same one the finished view uses, applied to what each
    /// host has said so far: hosts that agree so far share a row, and a host
    /// still running keeps `exit` empty, which the table shows as `-`.
    pub fn absorb_stream_event(&mut self, event: &spacedeck::contract::StreamEvent) -> bool {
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
                ..
            } => {
                let partial = self
                    .live_partial
                    .entry(host.clone())
                    .or_insert_with(|| HostResult::ok(host.clone(), 0, String::new(), 0));
                partial.exit = *exit;
                partial.status = *status;
                partial.duration_ms = *duration_ms;
            }
            StreamEvent::Sample { .. } => {}
            StreamEvent::Summary { .. } => {
                self.refold_live();
                self.status = format!("{} distinct answer(s)", self.run_results.len());
                return true;
            }
        }
        self.refold_live();
        let running = self
            .live_partial
            .values()
            .filter(|r| r.exit.is_none())
            .count();
        self.status = format!("running: {running} host(s) still answering");
        false
    }

    /// The partial answers, folded as the finished view folds.
    fn refold_live(&mut self) {
        let results: Vec<spacedeck::contract::HostResult> =
            self.live_partial.values().cloned().collect();
        self.run_results = spacedeck::contract::fold_results(&results)
            .iter()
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

    /// Records a fleet snapshot, keeping the cursor inside the list.
    pub fn absorb_fleet(&mut self, hosts: Vec<HostSample>) {
        self.hosts = hosts;
        self.clamp_cursors();
    }

    /// Records a job table, keeping the cursor inside the list.
    pub fn absorb_jobs(&mut self, jobs: Vec<JobRow>) {
        self.jobs = jobs;
        self.clamp_cursors();
    }

    /// Records a session list, keeping the cursor inside it.
    pub fn absorb_sessions(&mut self, sessions: Vec<SessionRow>) {
        self.sessions = sessions;
        self.clamp_cursors();
    }

    /// Shows a job's full record.
    pub fn show_job_detail(&mut self, detail: &JobDetail) {
        let mut body = vec![
            format!("host        {}", detail.host),
            format!("status      {}", detail.status),
            format!("tag         {}", detail.tag.as_deref().unwrap_or("-")),
            format!("manifest    {}", detail.manifest.as_deref().unwrap_or("-")),
            format!("gang        {}", detail.gang.as_deref().unwrap_or("-")),
            format!(
                "exit        {}",
                detail
                    .exit
                    .map_or_else(|| "-".to_owned(), |e| e.to_string())
            ),
            format!("argv        {}", detail.argv.join(" ")),
        ];
        // The ecosystem's result convention, and until now reachable only
        // through `job --json`.
        if let Some(line) = &detail.result_line {
            body.push(format!("result      {line}"));
        }
        for (label, value) in &detail.extra {
            body.push(format!("{label:<11} {value}"));
        }
        self.overlay = Overlay::Detail {
            title: detail.id.clone(),
            body,
        };
    }

    /// Shows a labelled block of facts.
    pub fn show_detail(&mut self, title: String, body: Vec<String>) {
        self.overlay = Overlay::Detail { title, body };
    }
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

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn job(id: &str) -> JobRow {
        JobRow {
            id: id.to_owned(),
            host: "edge".to_owned(),
            tag: None,
            manifest: None,
            status: spacedeck::job::JobStatus::Running,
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

    /// `W` asks before it sends, whatever the host count.
    #[test]
    fn waking_a_host_is_confirmed_first_and_the_key_alone_sends_nothing() {
        let mut app = App::new(Vec::new());
        app.hosts = vec![host("edge", true)];
        app.view = View::Fleet;
        // The key raises no effect of its own: it puts the plan on the screen
        // and waits, exactly as `c` does on a job.
        assert_eq!(app.on_key(Key::Char('W')), Effect::None);
        let Overlay::Confirm { plan, then } = app.overlay.clone() else {
            panic!("a wake went out without asking: {:?}", app.overlay);
        };
        assert!(plan.contains("edge"), "{plan}");
        assert_eq!(
            *then,
            Effect::Wake {
                host: "edge".to_owned()
            }
        );
        // Declining sends nothing.
        assert_eq!(app.on_key(Key::Char('n')), Effect::None);
        assert!(matches!(app.overlay, Overlay::None));
        // Accepting is what raises it.
        app.on_key(Key::Char('W'));
        assert_eq!(
            app.on_key(Key::Char('y')),
            Effect::Wake {
                host: "edge".to_owned()
            }
        );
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

    /// `?` is the contract: a key that is not in the overlay does nothing.
    ///
    /// Driven rather than eyeballed — every printable character is pressed in
    /// every view, and anything that has an effect has to be documented. This
    /// is the test that stops the overlay drifting behind `on_key`, which is
    /// the only way a help screen becomes a lie.
    #[test]
    fn every_key_that_does_something_is_in_the_help_overlay() {
        for view in View::ALL {
            let mut reference = app();
            reference.view = view;
            let documented: String = reference
                .bindings()
                .iter()
                .map(|(keys, _)| *keys)
                .collect::<Vec<_>>()
                .join(" ");

            for c in 'a'..='z' {
                let mut probe = app();
                probe.view = view;
                probe.absorb_fleet(vec![host("edge", true)]);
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
                let before = probe.view;
                let effect = probe.on_key(Key::Char(c));
                let did_something = effect != Effect::None
                    || probe.quit
                    || probe.input.is_some()
                    || probe.overlay != Overlay::None
                    || probe.view != before;
                if did_something {
                    assert!(
                        documented.contains(c),
                        "{view:?}: {c:?} does something and is not in the help overlay"
                    );
                }
            }
        }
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
        // filtered after Escape hides rows nobody asked it to hide.
        assert_eq!(app.on_key(Key::Esc), Effect::None);
        assert!(!app.quit);
        assert_eq!(app.visible_jobs().len(), 3);
        assert_eq!(app.on_key(Key::Esc), Effect::Quit);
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

    /// A `:` line and its CLI twin reach the same seam method.
    ///
    /// On the parsed argv rather than on a fleet, which is what makes it a test
    /// at all. The point of `:` is that the cockpit supports every use case
    /// without a screen per verb — which is only true if the verbs mean the
    /// same thing here as they do at a shell prompt.
    #[test]
    fn the_command_line_reaches_the_same_seam_the_cli_verb_does() {
        let parse = |line: &str| {
            App::parse_command(
                &line
                    .split_whitespace()
                    .map(ToOwned::to_owned)
                    .collect::<Vec<_>>(),
            )
        };

        assert_eq!(
            parse("run --on @work -- uptime").unwrap(),
            Effect::Run {
                host_set: "@work".to_owned(),
                command: vec!["uptime".to_owned()],
                cwd: None,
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
        assert_eq!(parse("status").unwrap(), Effect::RefreshFleet);
        assert_eq!(parse("jobs --all").unwrap(), Effect::RefreshJobs);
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
                manifest: "sweep".to_owned()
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
            parse("cancel sd-1").unwrap(),
            Effect::Confirm { .. }
        ));

        // Refused by name rather than accepted and ignored.
        assert!(parse("frobnicate").is_err());
        assert!(parse("run --on @work").is_err(), "no command after --");
        assert!(parse("shell").is_err(), "no host");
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
    fn resume_is_offered_only_when_the_job_names_a_manifest() {
        let mut app = app();
        app.view = View::Jobs;
        assert_eq!(app.on_key(Key::Char('R')), Effect::None);
        assert!(app.status.contains("manifest"), "{}", app.status);

        let mut with = job("sd-d");
        with.manifest = Some("sweep".to_owned());
        app.absorb_jobs(vec![with]);
        assert_eq!(app.on_key(Key::Char('R')), Effect::None);
        let Overlay::Confirm { then, .. } = app.overlay.clone() else {
            panic!("resume should ask first, overlay was {:?}", app.overlay);
        };
        assert_eq!(
            *then,
            Effect::Resume {
                manifest: "sweep".to_owned()
            }
        );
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
        app.log_text = "old output".to_owned();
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
        app.log_text = "already here".to_owned();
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
        app.log_text = "stdout line\n".to_owned();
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
        assert_eq!(app.status, "1 distinct answer(s)");
    }
}
