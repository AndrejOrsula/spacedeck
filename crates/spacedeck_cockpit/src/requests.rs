//! Request slots, selection fences and the browser's request book.

use std::collections::BTreeMap;

use spacedeck_tui::{App, Effect, RequestAccess, View};

use super::MAX_IN_FLIGHT;
use futures::future::AbortHandle;
use spacedeck_tui::app;
use spacedeck_tui::app::{Input, InputKind, Overlay, OverlayKind, RequestKind, RunField};
use spacedeck_tui::ops::WatchControlId;

/// A request class. One request per class is enough to keep a slow browser
/// tab bounded while still allowing a fleet sweep, a job sweep and one detail
/// read to overlap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum RequestSlot {
    Fleet,
    Jobs,
    Logs,
    Sessions,
    Peek,
    HostDetail,
    JobDetail,
    History,
    Plans,
    Ping,
    FreeSlots,
    IdleGpus,
    Ledger,
    Checks,
    Preview,
    Profiles,
    Action,
    RevokePlan,
}

impl RequestSlot {
    const ALL: [Self; 18] = [
        Self::Fleet,
        Self::Jobs,
        Self::Logs,
        Self::Sessions,
        Self::Peek,
        Self::HostDetail,
        Self::JobDetail,
        Self::History,
        Self::Plans,
        Self::Ping,
        Self::FreeSlots,
        Self::IdleGpus,
        Self::Ledger,
        Self::Checks,
        Self::Preview,
        Self::Profiles,
        Self::Action,
        Self::RevokePlan,
    ];
}

/// The view toggles a response was looking at when it was started.
///
/// Keeping them in a compact mask makes the selection fence one value while
/// avoiding a second struct full of independent booleans.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct SelectionFlags(u8);

impl SelectionFlags {
    const LOG_STDERR: u8 = 1 << 0;
    const FOLLOW: u8 = 1 << 1;
    const JOBS_ALL: u8 = 1 << 2;
    const SHOW_FREE: u8 = 1 << 3;
    const GPUS_ONLY: u8 = 1 << 4;
    const GROUP_BY_MANIFEST: u8 = 1 << 5;
    const SUBMIT_DRAIN: u8 = 1 << 6;
    /// The submit modal's inline mode: the manifest is the TOML in the grid.
    pub(super) const SUBMIT_TEXT_MODE: u8 = 1 << 7;

    fn from_app(app: &App) -> Self {
        let mut bits = 0;
        if app.log_stderr {
            bits |= Self::LOG_STDERR;
        }
        if app.follow {
            bits |= Self::FOLLOW;
        }
        if app.jobs_all {
            bits |= Self::JOBS_ALL;
        }
        if app.show_free {
            bits |= Self::SHOW_FREE;
        }
        if app.gpus_only {
            bits |= Self::GPUS_ONLY;
        }
        if app.group_by_manifest {
            bits |= Self::GROUP_BY_MANIFEST;
        }
        if app.submit_drain {
            bits |= Self::SUBMIT_DRAIN;
        }
        if app.submit_text_mode {
            bits |= Self::SUBMIT_TEXT_MODE;
        }
        Self(bits)
    }

    pub(super) fn contains(self, flag: u8) -> bool {
        self.0 & flag != 0
    }
}

/// The selected terminal session's host and name.
#[derive(Clone, PartialEq, Eq)]
struct SessionIdentity {
    /// The host running the session.
    host: String,
    /// The session name on that host.
    name: String,
}

/// The state a response was looking at when it was started.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct SelectionSnapshot {
    view: View,
    filter: String,
    host: Option<String>,
    job: Option<String>,
    session: Option<SessionIdentity>,
    profile: Option<String>,
    sync_on: Option<String>,
    plan: Option<String>,
    pub(super) watch_operation: Option<String>,
    pub(super) watch_control_id: Option<WatchControlId>,
    log_job: Option<String>,
    log_offset: u64,
    log_generation: u64,
    pub(super) flags: SelectionFlags,
    host_cursor: usize,
    job_cursor: usize,
    session_cursor: usize,
    profile_cursor: usize,
    result_cursor: usize,
    config_cursor: usize,
    config_pane: usize,
    manifest_cursor: usize,
    sort_by: usize,
    run_hosts: String,
    run_command: String,
    pub(super) run_cwd: String,
    pub(super) run_env: String,
    pub(super) submit_token: String,
    pub(super) submit_text: String,
    pub(super) input: Option<Input>,
    pub(super) overlay: OverlayKind,
}

impl SelectionSnapshot {
    pub(super) fn from_app(app: &App) -> Self {
        Self {
            view: app.view,
            filter: app.filter.clone(),
            host: app.selected_host().map(|host| host.host.clone()),
            job: app.selected_job().map(|job| job.id.clone()),
            session: app.selected_session().map(|session| SessionIdentity {
                host: session.host.clone(),
                name: session.name.clone(),
            }),
            profile: app.selected_profile().map(|profile| profile.name.clone()),
            sync_on: app.sync_on.clone(),
            plan: app
                .config_plans
                .get(app.config_cursor)
                .map(|plan| plan.token.clone()),
            watch_operation: app.watch_operation.clone(),
            watch_control_id: app.watch_control_id.clone(),
            log_job: app.log_job.clone(),
            log_offset: app.log_offset,
            log_generation: app.log_generation,
            flags: SelectionFlags::from_app(app),
            host_cursor: app.host_cursor,
            job_cursor: app.job_cursor,
            session_cursor: app.session_cursor,
            profile_cursor: app.profile_cursor,
            result_cursor: app.result_cursor,
            config_cursor: app.config_cursor,
            config_pane: app.config_pane,
            manifest_cursor: app.manifest_cursor,
            sort_by: app.sort_by,
            run_hosts: app.run_hosts.clone(),
            run_command: app.run_command.clone(),
            run_cwd: app.run_cwd.clone(),
            run_env: app.run_env.clone(),
            submit_token: app.submit_token.clone(),
            submit_text: app.submit_text.clone(),
            input: app.input.clone(),
            overlay: match app.overlay {
                Overlay::None => OverlayKind::None,
                Overlay::Help => OverlayKind::Help,
                Overlay::Confirm { .. } => OverlayKind::Confirm,
                Overlay::Detail { .. } => OverlayKind::Detail,
                Overlay::Submit => OverlayKind::Submit,
            },
        }
    }

    /// Removes browser-private Run and submit input from a retained fence.
    fn clear_private(&mut self) {
        self.run_cwd.clear();
        self.run_env.clear();
        self.submit_token.clear();
        self.submit_text.clear();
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

    /// The effective private Run values, with an open field's buffer taking
    /// precedence over its committed value. Focus changes alone do not count
    /// as edits; typing away and back to the same text does.
    fn private_run_values(&self) -> (&str, &str) {
        let mut cwd = self.run_cwd.as_str();
        let mut env = self.run_env.as_str();
        if let Some(input) = &self.input {
            match &input.kind {
                InputKind::Run(RunField::Cwd) => {
                    cwd = input.buffer.as_str();
                }
                InputKind::Run(RunField::Env) => {
                    env = input.buffer.as_str();
                }
                _ => {}
            }
        }
        (cwd, env)
    }

    /// Whether the data a slot returns still belongs to the visible request.
    ///
    /// A full app snapshot is too broad for browser requests: a profile list
    /// arriving beside the initial fleet sweep changes the selected profile
    /// field even though it cannot change the fleet answer. Keep the guard
    /// strict for the rows and targets a response can actually replace, while
    /// allowing independent data loads to complete.
    fn matches(&self, slot: RequestSlot, current: &Self) -> bool {
        if slot != RequestSlot::Profiles && !self.interaction_matches(current) {
            return false;
        }
        match slot {
            RequestSlot::Fleet => {
                self.view == current.view
                    && self.filter == current.filter
                    && self.host == current.host
                    && self.host_cursor == current.host_cursor
                    && self.same_flag(current, SelectionFlags::SHOW_FREE)
                    && self.same_flag(current, SelectionFlags::GPUS_ONLY)
                    && self.sort_by == current.sort_by
            }
            RequestSlot::Jobs => {
                self.view == current.view
                    && self.filter == current.filter
                    && self.job == current.job
                    && self.job_cursor == current.job_cursor
                    && self.same_flag(current, SelectionFlags::JOBS_ALL)
                    && self.same_flag(current, SelectionFlags::GROUP_BY_MANIFEST)
            }
            RequestSlot::Logs => {
                self.view == current.view
                    && self.log_job == current.log_job
                    && self.same_flag(current, SelectionFlags::LOG_STDERR)
                    && self.log_offset == current.log_offset
                    && self.log_generation == current.log_generation
                    && self.same_flag(current, SelectionFlags::FOLLOW)
            }
            RequestSlot::Sessions => {
                self.view == current.view
                    && self.filter == current.filter
                    && self.session == current.session
                    && self.session_cursor == current.session_cursor
            }
            RequestSlot::Peek => self.view == current.view && self.session == current.session,
            RequestSlot::HostDetail => {
                self.view == current.view
                    && self.host == current.host
                    && self.host_cursor == current.host_cursor
            }
            RequestSlot::JobDetail => {
                self.view == current.view
                    && self.job == current.job
                    && self.job_cursor == current.job_cursor
            }
            RequestSlot::History => self.view == current.view,
            RequestSlot::Plans => {
                self.view == current.view
                    && self.config_cursor == current.config_cursor
                    && self.config_pane == current.config_pane
            }
            RequestSlot::Ping => {
                self.view == View::Fleet
                    && current.view == View::Fleet
                    && self.host == current.host
                    && self.host_cursor == current.host_cursor
            }
            RequestSlot::FreeSlots => {
                self.view == View::Fleet
                    && current.view == View::Fleet
                    && self.filter == current.filter
                    && self.same_flag(current, SelectionFlags::GPUS_ONLY)
                    && self.same_flag(current, SelectionFlags::SHOW_FREE)
            }
            RequestSlot::IdleGpus => {
                self.view == View::Fleet
                    && current.view == View::Fleet
                    && self.filter == current.filter
                    && self.same_flag(current, SelectionFlags::GPUS_ONLY)
            }
            RequestSlot::Ledger => {
                self.view == View::Jobs
                    && current.view == View::Jobs
                    && self.filter == current.filter
                    && self.same_flag(current, SelectionFlags::JOBS_ALL)
                    && self.same_flag(current, SelectionFlags::GROUP_BY_MANIFEST)
            }
            RequestSlot::Checks => {
                self.view == View::Config
                    && current.view == View::Config
                    && self.config_cursor == current.config_cursor
                    && self.config_pane == current.config_pane
            }
            RequestSlot::Preview | RequestSlot::Action | RequestSlot::RevokePlan => self == current,
            RequestSlot::Profiles => true,
        }
    }

    fn interaction_matches(&self, current: &Self) -> bool {
        self.input == current.input && self.overlay == current.overlay
    }

    fn same_flag(&self, current: &Self, flag: u8) -> bool {
        self.flags.contains(flag) == current.flags.contains(flag)
    }
}

/// A request's generation and selection fence.
#[derive(Clone)]
pub(super) struct RequestTicket {
    pub(super) id: u64,
    pub(super) slot: RequestSlot,
    pub(super) selection: SelectionSnapshot,
    pub(super) selection_generation: u64,
    pub(super) private_generation: u64,
    mutation_generation: u64,
    pub(super) mutation: bool,
    /// The approval consumed by this request, retained if private state is
    /// cleared while the request is in flight.
    pub(super) approved_plan_token: Option<String>,
    /// Bounded watch starts retain their reply so logout can stop the handle.
    pub(super) watch_start: bool,
    /// The shared TUI fence, when this ticket was started by the executor.
    /// Keeping it here makes native and browser completions use the same
    /// selection/mutation contract; the private fields above add the browser's
    /// bounded queue and are directly unit-tested in this crate.
    pub(super) shared: Option<app::RequestTicket>,
}

/// Browser request bookkeeping. It is deliberately separate from `App::busy`:
/// one task completing cannot clear a marker belonging to another task.
pub(super) struct RequestBook {
    next_id: u64,
    pub(super) active: BTreeMap<RequestSlot, RequestTicket>,
    abort_handles: BTreeMap<RequestSlot, AbortHandle>,
    pub(super) deferred: BTreeMap<RequestSlot, Effect>,
    last_selection: Option<SelectionSnapshot>,
    selection_generations: BTreeMap<RequestSlot, u64>,
    pub(super) private_generation: u64,
    mutation_generation: u64,
    pub(super) enabled: bool,
    pub(super) visible: bool,
}

impl RequestBook {
    pub(super) fn new(enabled: bool) -> Self {
        Self {
            next_id: 0,
            active: BTreeMap::new(),
            abort_handles: BTreeMap::new(),
            deferred: BTreeMap::new(),
            last_selection: None,
            selection_generations: BTreeMap::new(),
            private_generation: 0,
            mutation_generation: 0,
            enabled,
            visible: true,
        }
    }

    pub(super) fn observe(&mut self, app: &App) -> SelectionSnapshot {
        let selection = SelectionSnapshot::from_app(app);
        if self
            .last_selection
            .as_ref()
            .is_some_and(|previous| previous.private_run_values() != selection.private_run_values())
        {
            self.private_generation = self.private_generation.saturating_add(1);
        }
        if self.last_selection.as_ref() != Some(&selection) {
            if let Some(previous) = &self.last_selection {
                for slot in RequestSlot::ALL {
                    if !previous.matches(slot, &selection) {
                        let generation = self.selection_generations.entry(slot).or_default();
                        *generation = generation.saturating_add(1);
                    }
                }
                // Preserve a queued read when an unrelated field changed, but
                // discard it when the target identity it captured changed.
                self.deferred
                    .retain(|slot, _| previous.matches(*slot, &selection));
            }
            self.last_selection = Some(selection.clone());
        }
        selection
    }

    pub(super) fn begin(
        &mut self,
        app: &App,
        slot: RequestSlot,
        access: RequestAccess,
    ) -> Option<RequestTicket> {
        let mutation = matches!(access, RequestAccess::Mutating);
        let selection = self.observe(app);
        let reads = self
            .active
            .values()
            .filter(|ticket| !ticket.mutation)
            .count();
        // A revocation is not a read the operator can repeat: it does not
        // wait behind the read cap, only behind another revocation.
        if !self.enabled || (!mutation && slot != RequestSlot::RevokePlan && reads >= MAX_IN_FLIGHT)
        {
            return None;
        }
        if self.active.contains_key(&slot) {
            return None;
        }
        self.next_id = self.next_id.saturating_add(1);
        let ticket = RequestTicket {
            id: self.next_id,
            slot,
            selection,
            selection_generation: self
                .selection_generations
                .get(&slot)
                .copied()
                .unwrap_or_default(),
            private_generation: self.private_generation,
            mutation_generation: self.mutation_generation,
            mutation,
            approved_plan_token: None,
            watch_start: false,
            shared: None,
        };
        self.active.insert(slot, ticket.clone());
        // A visible refresh that satisfies a hidden/timer request consumes its
        // coalesced marker when it starts. Otherwise completion would schedule
        // one extra refresh even though the queued pass already ran.
        self.deferred.remove(&slot);
        Some(ticket)
    }

    pub(super) fn defer(&mut self, effect: Effect) {
        let slot = request_kind(&effect).slot;
        self.deferred.insert(slot, effect);
    }

    pub(super) fn attach_abort(&mut self, ticket: &RequestTicket, handle: AbortHandle) -> bool {
        let Some(current) = self.active.get(&ticket.slot) else {
            return false;
        };
        if current.id != ticket.id {
            return false;
        }
        self.abort_handles.insert(ticket.slot, handle);
        true
    }

    pub(super) fn take_deferred(&mut self) -> Option<Effect> {
        let slot = self.deferred.keys().next().copied()?;
        self.deferred.remove(&slot)
    }

    pub(super) fn finish(&mut self, ticket: &RequestTicket) -> bool {
        let matches = self
            .active
            .get(&ticket.slot)
            .is_some_and(|current| current.id == ticket.id);
        if matches {
            self.active.remove(&ticket.slot);
            self.abort_handles.remove(&ticket.slot);
        }
        matches
    }

    /// Associates the shared TUI fence with a browser request after both
    /// bounded queues have admitted it.
    pub(super) fn attach_shared(
        &mut self,
        ticket: &RequestTicket,
        shared: app::RequestTicket,
    ) -> bool {
        let Some(current) = self.active.get_mut(&ticket.slot) else {
            return false;
        };
        if current.id != ticket.id {
            return false;
        }
        current.shared = Some(shared);
        current.watch_start = ticket.watch_start;
        // Logout and a source swap read the book's copy to revoke it.
        current
            .approved_plan_token
            .clone_from(&ticket.approved_plan_token);
        true
    }

    pub(super) fn is_current(&mut self, app: &App, ticket: &RequestTicket) -> bool {
        let selection = self.observe(app);
        let same_selection = ticket.slot == RequestSlot::Profiles
            || (self
                .selection_generations
                .get(&ticket.slot)
                .copied()
                .unwrap_or_default()
                == ticket.selection_generation
                && ticket.selection.matches(ticket.slot, &selection));
        let same_mutation = self.mutation_generation == ticket.mutation_generation;
        same_selection && same_mutation && self.enabled
    }

    pub(super) fn complete_mutation(&mut self, ticket: &RequestTicket) {
        if ticket.mutation {
            self.mutation_generation = self.mutation_generation.saturating_add(1);
            // Reads waiting behind a mutation observed the pre-mutation state.
            // A fresh refresh is scheduled by the executor after completion;
            // replaying these old requests would reintroduce stale data.
            self.deferred.clear();
        }
    }

    pub(super) fn busy(&self) -> bool {
        !self.active.is_empty()
    }

    pub(super) fn forget(&mut self) -> (Vec<RequestTicket>, Vec<AbortHandle>) {
        self.enabled = false;
        let mut active: Vec<_> = self.active.values().cloned().collect();
        for ticket in &mut active {
            ticket.selection.clear_private();
            ticket.selection.watch_operation = None;
            ticket.selection.watch_control_id = None;
            if let Some(shared) = ticket.shared.as_mut() {
                shared.clear_private();
            }
        }
        let abort_handles = self
            .abort_handles
            .iter()
            .filter(|(slot, _)| {
                // execute_effect bounds these starts independently. Aborting an
                // already sent start loses the only response carrying its handle.
                !self
                    .active
                    .get(slot)
                    .is_some_and(|ticket| ticket.watch_start)
            })
            .map(|(_, handle)| handle.clone())
            .collect();
        self.active.clear();
        self.abort_handles.clear();
        self.deferred.clear();
        self.last_selection = None;
        for generation in self.selection_generations.values_mut() {
            *generation = generation.saturating_add(1);
        }
        (active, abort_handles)
    }

    /// Drops browser-private Run copies held by retry fencing.
    pub(super) fn clear_private(&mut self) {
        self.deferred
            .retain(|_, effect| !effect_contains_private_input(effect));
        for ticket in self.active.values_mut() {
            ticket.selection.clear_private();
            if let Some(shared) = ticket.shared.as_mut() {
                shared.clear_private();
            }
        }
        if let Some(selection) = self.last_selection.as_mut() {
            selection.clear_private();
        }
    }
}

pub(super) fn effect_contains_private_input(effect: &Effect) -> bool {
    match effect {
        Effect::Run { .. } | Effect::ConfirmRun { .. } | Effect::Submit { .. } => true,
        Effect::Confirm { then, .. } => effect_contains_private_input(then),
        _ => false,
    }
}

/// The request slot and access classification for an [`Effect`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RequestKindInfo {
    /// The slot that bounds concurrency for this request.
    pub(super) slot: RequestSlot,
    /// Whether the request can change server-side state.
    pub(super) access: RequestAccess,
}

pub(super) fn request_kind(effect: &Effect) -> RequestKindInfo {
    read_slot(effect)
        .map(read_request)
        .or_else(|| plan_request_kind(effect))
        .or_else(|| mutating_action_kind(effect))
        .unwrap_or(RequestKindInfo {
            slot: RequestSlot::Action,
            access: RequestAccess::ReadOnly,
        })
}
/// The read slot an effect occupies, when it is a plain read.
fn read_slot(effect: &Effect) -> Option<RequestSlot> {
    observation_slot(effect)
        .or_else(|| health_slot(effect))
        .or_else(|| records_slot(effect))
}

/// The slot for live fleet, job and session observations.
fn observation_slot(effect: &Effect) -> Option<RequestSlot> {
    Some(match effect {
        Effect::RefreshFleet => RequestSlot::Fleet,
        Effect::RefreshJobs => RequestSlot::Jobs,
        Effect::FetchLogs => RequestSlot::Logs,
        Effect::RefreshSessions => RequestSlot::Sessions,
        Effect::HostDetail { .. } => RequestSlot::HostDetail,
        Effect::JobDetail { .. } => RequestSlot::JobDetail,
        Effect::Peek { .. } => RequestSlot::Peek,
        _ => return None,
    })
}

/// The slot for health and capacity queries.
fn health_slot(effect: &Effect) -> Option<RequestSlot> {
    Some(match effect {
        Effect::Ping { .. } => RequestSlot::Ping,
        Effect::FreeSlots => RequestSlot::FreeSlots,
        Effect::IdleGpus => RequestSlot::IdleGpus,
        Effect::Checks => RequestSlot::Checks,
        _ => return None,
    })
}

/// The slot for history, ledger and plan bookkeeping.
fn records_slot(effect: &Effect) -> Option<RequestSlot> {
    Some(match effect {
        Effect::History => RequestSlot::History,
        Effect::Plans => RequestSlot::Plans,
        Effect::Ledger => RequestSlot::Ledger,
        Effect::RevokePlan { .. } => RequestSlot::RevokePlan,
        _ => return None,
    })
}

fn plan_request_kind(effect: &Effect) -> Option<RequestKindInfo> {
    let plan = match effect {
        Effect::Sync { plan, .. }
        | Effect::Submit { plan, .. }
        | Effect::WatchStart { plan, .. }
        | Effect::WatchGangStart { plan, .. } => *plan,
        _ => return None,
    };
    Some(if plan {
        read_request(RequestSlot::Preview)
    } else {
        RequestKindInfo {
            slot: RequestSlot::Action,
            access: RequestAccess::Mutating,
        }
    })
}

fn mutating_action_kind(effect: &Effect) -> Option<RequestKindInfo> {
    match effect {
        Effect::Run { .. }
        | Effect::ConfirmRun { .. }
        | Effect::Cancel { .. }
        | Effect::Wake { .. }
        | Effect::WatchStop
        | Effect::Resume { .. } => Some(RequestKindInfo {
            slot: RequestSlot::Action,
            access: RequestAccess::Mutating,
        }),
        _ => None,
    }
}

fn read_request(slot: RequestSlot) -> RequestKindInfo {
    RequestKindInfo {
        slot,
        access: RequestAccess::ReadOnly,
    }
}

pub(super) fn shared_request_kind(slot: RequestSlot) -> RequestKind {
    use spacedeck_tui::app::RequestKind;

    match slot {
        RequestSlot::Fleet => RequestKind::Fleet,
        RequestSlot::Jobs => RequestKind::Jobs,
        RequestSlot::Logs => RequestKind::Logs,
        RequestSlot::Sessions | RequestSlot::Peek => RequestKind::Sessions,
        // Revocation changes server plan bookkeeping only, so it shares Detail
        // fencing and does not clear or refresh the user's Action state.
        RequestSlot::HostDetail
        | RequestSlot::JobDetail
        | RequestSlot::History
        | RequestSlot::Plans
        | RequestSlot::Ping
        | RequestSlot::FreeSlots
        | RequestSlot::IdleGpus
        | RequestSlot::Ledger
        | RequestSlot::Checks
        | RequestSlot::Preview
        | RequestSlot::RevokePlan => RequestKind::Detail,
        RequestSlot::Profiles => RequestKind::Profiles,
        RequestSlot::Action => RequestKind::Action,
    }
}
