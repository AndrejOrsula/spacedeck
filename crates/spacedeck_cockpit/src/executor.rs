//! The browser's effect executor: keys, dispatch, credentials, refresh and revocation.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;

use spacedeck_tui::adapter::Freshness;
use spacedeck_tui::app::{RequestTicket as SharedRequestTicket, RevokeRetries};
use spacedeck_tui::{App, Effect, FleetOps, HttpOps, Key, RequestAccess, RequestCompletion, View};
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;

use super::{
    MAX_QUEUED_REVOKES, NO_TOKEN_STATUS, REFRESH_INTERVAL_MS, REVOKE_QUEUE_DROPPED, TOKEN_KEY,
    TOKEN_REFUSED_SAVED, TOKEN_REFUSED_SAVED_KEPT, TOKEN_REFUSED_UNSAVED, WATCH_CLEANUP_PENDING,
    WATCH_CLEANUP_TIMEOUT_MS, WATCH_CONTROL_ATTRIBUTE,
};
use crate::execute::{BrowserAnswer, EffectContext};
use crate::plans::{PendingPlan, PendingPlans, pending_has_token};
use crate::requests::{
    RequestBook, RequestKindInfo, RequestSlot, RequestTicket, SelectionSnapshot,
};
use crate::{absorb, execute, frame, plans, requests};
#[cfg(all(target_arch = "wasm32", test))]
use futures::channel::oneshot;
use futures::future::{AbortHandle, AbortRegistration, Abortable};
use spacedeck_tui::app;
use spacedeck_tui::app::Overlay;
use spacedeck_tui::ops::{
    OpsError, WatchControlRequest, WatchLifecycle, WatchStartAnswer, WatchStopped,
};
use std::future::{self, Future};
use std::time::Duration;
use web_sys::HtmlElement;

/// The revocation request currently in flight through the request book.
struct InFlightRevoke {
    /// The request book ticket ID for the in-flight revocation.
    ticket_id: u64,
    /// The plan token being revoked.
    token: String,
}

/// The outcome of a finished in-flight revocation.
struct RevocationResult {
    /// The plan token whose revocation finished.
    token: String,
    /// `None` on success, or whether a failure is retryable.
    retryable_failure: Option<bool>,
}

#[derive(Clone, Copy)]
pub(super) enum RefreshMode {
    Force,
    IfDue,
}

/// The browser's effect executor. It owns no terminal and no filesystem; all
/// data comes through `FleetOps` or explicit DOM input.
#[derive(Clone)]
pub(super) struct EffectExecutor {
    app: Rc<RefCell<App>>,
    pub(super) ops: Rc<RefCell<Option<Rc<dyn FleetOps>>>>,
    pub(super) book: Rc<RefCell<RequestBook>>,
    pub(super) pending: Rc<RefCell<PendingPlans>>,
    pub(super) queued_revokes: Rc<RefCell<VecDeque<String>>>,
    revoke_queue_dropped: Rc<Cell<bool>>,
    /// The token of the revocation in flight, so a repeat neither queues
    /// behind it nor is lost when a source swap or logout cancels it.
    in_flight_revoke: Rc<RefCell<Option<InFlightRevoke>>>,
    /// Revocations that failed retryably and wait on a browser timer.
    pub(super) revoke_retries: Rc<RefCell<RevokeRetries>>,
    epoch: Rc<Cell<u64>>,
    /// A typed or URL token the server has not yet accepted.
    ///
    /// Stored on the first successful answer and never before: the URL
    /// convenience used to store whatever it was given, so a wrong token was
    /// replayed on every reload, refused every time, until somebody found the
    /// control that forgets it.
    pub(super) unsaved_token: Rc<RefCell<Option<String>>>,
    /// The token `localStorage` held at load, to fall back on when a typed or
    /// URL token is refused.
    pub(super) saved_token: Rc<RefCell<String>>,
    /// The API base, to rebuild the data source on that fallback.
    pub(super) base: Rc<RefCell<String>>,
    /// A fixed warning for an accepted page token that storage could not save.
    /// Kept with the credential state so later status updates cannot hide it.
    storage_warning: Rc<RefCell<Option<String>>>,
    /// Shared with the painter, which draws a frame only when this is set or
    /// half a second has passed. Set at each point where the page re-enters the
    /// executor — a key, an answer, a tick, a control — rather than beside
    /// each of the many writes to `app` those entries make.
    pub(super) dirty: Rc<Cell<bool>>,
    /// When each view last had a good answer, for the age a failed refresh
    /// reports.
    fresh: Rc<RefCell<Freshness>>,
    #[cfg(all(test, target_arch = "wasm32"))]
    test_completion: Rc<RefCell<Option<oneshot::Sender<()>>>>,
}

/// A watch to stop after the token is forgotten, with the source that can stop it.
type WatchCleanup = (WatchControlRequest, Rc<dyn FleetOps>);

impl EffectExecutor {
    pub(super) fn new(app: Rc<RefCell<App>>, ops: Rc<RefCell<Option<Rc<dyn FleetOps>>>>) -> Self {
        let enabled = ops.borrow().is_some();
        Self {
            app,
            ops,
            book: Rc::new(RefCell::new(RequestBook::new(enabled))),
            pending: Rc::new(RefCell::new(PendingPlans::default())),
            queued_revokes: Rc::new(RefCell::new(VecDeque::new())),
            revoke_queue_dropped: Rc::new(Cell::new(false)),
            in_flight_revoke: Rc::new(RefCell::new(None)),
            revoke_retries: Rc::new(RefCell::new(RevokeRetries::default())),
            epoch: Rc::new(Cell::new(0)),
            unsaved_token: Rc::new(RefCell::new(None)),
            saved_token: Rc::new(RefCell::new(String::new())),
            base: Rc::new(RefCell::new(String::new())),
            storage_warning: Rc::new(RefCell::new(None)),
            dirty: Rc::new(Cell::new(true)),
            fresh: Rc::new(RefCell::new(Freshness::default())),
            #[cfg(all(test, target_arch = "wasm32"))]
            test_completion: Rc::new(RefCell::new(None)),
        }
    }

    /// Asks the painter for a frame: the app may have changed.
    fn mark_dirty(&self) {
        self.dirty.set(true);
    }

    /// Keeps an unsaved token once an answer proves the server accepted it.
    ///
    /// A successful read is that proof; a refusal or a failure proves
    /// nothing, and leaves whatever was stored before untouched.
    pub(super) fn settle_unsaved_token(&self, answer: &BrowserAnswer) -> Option<&'static str> {
        let accepted = matches!(
            answer,
            BrowserAnswer::Fleet(Ok(_), _)
                | BrowserAnswer::Jobs(Ok(_))
                | BrowserAnswer::Profiles(Ok(_))
        );
        if !accepted {
            return None;
        }
        let token = self.unsaved_token.borrow_mut().take()?;
        let storage_problem =
            match web_sys::window().and_then(|window| window.local_storage().ok().flatten()) {
                None => Some("browser storage is unavailable"),
                Some(storage) => match storage.get_item(TOKEN_KEY) {
                    Err(_) => Some("browser storage refused the read"),
                    Ok(_) if storage.set_item(TOKEN_KEY, &token).is_err() => {
                        Some("browser storage refused the write")
                    }
                    Ok(_) => None,
                },
            };
        *self.saved_token.borrow_mut() = token;
        if let Some(problem) = storage_problem {
            *self.storage_warning.borrow_mut() = Some(format!(
                "Token works here, but storage could not save it ({problem}). Enter it again after reload."
            ));
        } else {
            self.clear_storage_warning();
        }
        storage_problem
    }

    /// Removes the warning from state and from any status text that contains it.
    fn clear_storage_warning(&self) {
        let warning = self.storage_warning.borrow_mut().take();
        let Some(warning) = warning else {
            return;
        };
        let mut app = self.app.borrow_mut();
        let status = app.status.replace(&warning, "");
        let status = status.replace("; ;", ";").replace(";;", ";");
        status
            .trim_matches(|character: char| character == ';' || character.is_whitespace())
            .clone_into(&mut app.status);
    }

    /// Keeps the storage warning visible after another browser status update.
    fn apply_storage_warning(&self) {
        let warning = self.storage_warning.borrow().clone();
        let Some(warning) = warning else {
            return;
        };
        let mut app = self.app.borrow_mut();
        if app.status.contains(&warning) {
            return;
        }
        if app.status.is_empty() {
            app.status = warning;
        } else {
            app.status = format!("{}; {warning}", app.status);
        }
    }

    /// A client for the token in use, if the page has one.
    pub(super) fn current_http(&self) -> Option<HttpOps> {
        self.ops.borrow().as_ref()?;
        let token = self
            .unsaved_token
            .borrow()
            .clone()
            .unwrap_or_else(|| self.saved_token.borrow().clone());
        if token.is_empty() {
            return None;
        }
        HttpOps::try_new(&self.base.borrow(), &token).ok()
    }

    /// Returns whether `r` on Sync should retry a failed profile load.
    fn can_retry_failed_profiles(&self, key: Key) -> bool {
        let app = self.app.borrow();
        key == Key::Char('r')
            && app.view == View::Sync
            && app.input.is_none()
            && matches!(app.overlay, Overlay::None)
            && app.watch_operation.is_none()
            && app.load_errors.contains_key(&View::Sync)
    }

    /// `r` on Sync after the profile read failed.
    ///
    /// The profiles are read once, at start, so the shared app says there is
    /// nothing to re-read — true of a list that arrived, but a failed read then
    /// stayed failed until the page was reloaded. Returns whether it asked.
    fn retry_failed_profiles(&self, key: Key) -> bool {
        if !self.can_retry_failed_profiles(key) {
            return false;
        }
        let Some(http) = self.current_http() else {
            return false;
        };
        {
            let mut app = self.app.borrow_mut();
            // The request's own busy mark says it is being read; a sentence
            // here would outlive the answer, which sets no status of its own.
            app.status.clear();
            app.failure = None;
            app.alarm = false;
        }
        self.load_profiles(http);
        self.apply_storage_warning();
        true
    }

    /// Returns whether `key` scrolls a confirmation overlay without dismissing it.
    fn is_confirmation_scroll(key: Key) -> bool {
        matches!(key, Key::Up | Key::Down | Key::Char('j' | 'k' | 'u' | 'd'))
    }

    /// Returns whether `key` discards a pending plan held under `overlay`.
    pub(super) fn key_discards_plan(overlay: &Overlay, key: Key, had_field: bool) -> bool {
        match overlay {
            Overlay::Confirm { .. } => {
                !(key == Key::Char('y') || Self::is_confirmation_scroll(key))
            }
            // A submit plan remains valid only while the modal is untouched.
            // Enter moves it to the ordinary confirmation overlay; every other
            // key edits or dismisses the modal and must discard its token.
            // Leaving a field without typing edits nothing.
            Overlay::Submit => !(key == Key::Enter || (had_field && key == Key::Esc)),
            _ => false,
        }
    }

    /// Returns whether `key` dismisses browser-private inputs under `overlay`.
    pub(super) fn key_dismisses_private(overlay: &Overlay, key: Key, had_field: bool) -> bool {
        match overlay {
            Overlay::Confirm { .. } => {
                !(key == Key::Char('y') || Self::is_confirmation_scroll(key))
            }
            Overlay::Submit => !had_field && matches!(key, Key::Esc | Key::Char('q')),
            _ => false,
        }
    }

    /// Clears discarded or expired plans and private inputs after a key press.
    fn finish_key_plans(&self, discard_plan: bool, dismisses_private: bool, plan_expired: bool) {
        // The shared app revokes the submit plan its own key handling drops.
        // A discarding key it has no revoke for — a fresh preview, the editor,
        // an unbound key — leaves the token here, and the server would keep it
        // spendable until it expired, since a new plan does not supersede it.
        let unrevoked = if discard_plan {
            self.app.borrow_mut().submit_plan_token.take()
        } else {
            None
        };
        if discard_plan || plan_expired {
            self.clear_pending_plans();
        }
        if dismisses_private || plan_expired {
            self.clear_private_inputs();
        }
        if let Some(token) = unrevoked {
            self.dispatch(Effect::RevokePlan { token });
        }
    }

    pub(super) fn key(&self, key: Key) {
        self.mark_dirty();
        if self.retry_failed_profiles(key) {
            return;
        }
        let (overlay, plan_expired, had_field) = {
            let app = self.app.borrow();
            (
                app.overlay.clone(),
                app.confirmation_expired(),
                app.input.is_some(),
            )
        };
        // `q` on a view is the shared app's: in the browser it says a
        // tab has nothing to quit (`app::BROWSER_QUIT*`) and returns no effect.
        // A focused inline field takes Esc and `q` for itself: Esc leaves the
        // field (the terminal keeps the typed TOML) and `q` is a letter. Only
        // a key that reaches the modal itself dismisses it.
        let discard_plan = Self::key_discards_plan(&overlay, key, had_field);
        let effect = self.app.borrow_mut().on_key(key);
        // `App::on_key` observes the shared native fence, but the browser has
        // its own per-slot book. Record even keys that return `Effect::None`:
        // moving away and back before a reply arrives must not make that old
        // reply current again merely because the cursor landed on the same row.
        {
            let mut app = self.app.borrow_mut();
            app.observe_selection();
            self.book.borrow_mut().observe(&app);
        }
        // Scrolling a confirmation keeps it — plan, token and expiry — as the
        // terminal does. Discarding on `j` meant a long plan could not be read
        // and then approved: the `y` after it re-planned or found no plan.
        let dismisses_private = Self::key_dismisses_private(&overlay, key, had_field);
        self.finish_key_plans(discard_plan, dismisses_private, plan_expired);
        self.dispatch(effect);
    }

    fn clear_pending_plans(&self) {
        *self.pending.borrow_mut() = PendingPlans::default();
        let mut app = self.app.borrow_mut();
        app.pending_plan = None;
        app.confirmation = None;
        app.submit_plan_lines.clear();
        app.submit_plan_token = None;
        app.submit_plan_expires_at = None;
    }

    /// Holds a revocation the book refused because another is in flight; the
    /// revoke slot's completion sends the next one.
    ///
    /// Every refused revocation lands here rather than in the book's deferred
    /// reads, which keep one effect per slot, drop it on a selection change
    /// and wait while a modal is open: each would lose a revocation.
    fn queue_revoke(&self, token: String) {
        if self
            .in_flight_revoke
            .borrow()
            .as_ref()
            .is_some_and(|active| active.token == token)
        {
            return;
        }
        let mut queue = self.queued_revokes.borrow_mut();
        if queue.contains(&token) {
            return;
        }
        if queue.len() >= MAX_QUEUED_REVOKES {
            queue.pop_front();
            self.revoke_queue_dropped.set(true);
            REVOKE_QUEUE_DROPPED.clone_into(&mut self.app.borrow_mut().status);
        }
        queue.push_back(token);
    }

    /// Notes how a revocation ended. A retryable failure is queued again
    /// after its wait (and says so); success, a refusal, or spent retries
    /// forget the token, which then expires at its TTL if still live.
    fn record_revocation(&self, token: String, failure: Option<bool>) {
        let Some(retryable) = failure else {
            self.revoke_retries.borrow_mut().settled(&token);
            return;
        };
        let delay = self.revoke_retries.borrow_mut().failed(&token, retryable);
        let Some(delay) = delay else {
            "plan revocation failed; the plan expires on its own"
                .clone_into(&mut self.app.borrow_mut().status);
            return;
        };
        self.app.borrow_mut().status =
            format!("plan revocation failed; retrying in {}s", delay.as_secs());
        let runtime = self.clone();
        let wait_ms = i32::try_from(delay.as_millis()).unwrap_or(i32::MAX);
        wasm_bindgen_futures::spawn_local(async move {
            let _ = execute::browser_timeout(future::pending::<()>(), wait_ms).await;
            // Logout takes every waiting retry for its own last attempt.
            if runtime.revoke_retries.borrow().waiting(&token) {
                runtime.mark_dirty();
                runtime.queue_revoke(token);
                runtime.pump_revokes();
            }
        });
    }

    /// Sends the next queued revocation once the revoke slot is free and a
    /// source can carry it; with no source the queue waits for the next one.
    fn pump_revokes(&self) {
        if self.ops.borrow().is_none()
            || self
                .book
                .borrow()
                .active
                .contains_key(&RequestSlot::RevokePlan)
        {
            return;
        }
        let next = self.queued_revokes.borrow_mut().pop_front();
        if let Some(token) = next {
            self.dispatch(Effect::RevokePlan { token });
        }
    }

    fn approved_plan_token(&self, effect: &Effect) -> Option<String> {
        let pending = self.pending.borrow();
        let token = |plan: Option<&PendingPlan>| match plan {
            Some(PendingPlan::Sync { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Submit { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Resume { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Watch { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Cancel { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Wake { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Run { token, .. }) => Some(token.clone()),
            None => None,
        };
        match effect {
            Effect::ConfirmRun { plan_token, .. } => Some(plan_token.clone()),
            Effect::Submit { plan: false, .. } => token(pending.submit.as_ref()),
            Effect::Resume { .. } => token(pending.resume.as_ref()),
            Effect::Sync { plan: false, .. } => token(pending.sync.as_ref()),
            Effect::Cancel { .. } => token(pending.cancel.as_ref()),
            Effect::Wake { .. } => token(pending.wake.as_ref()),
            Effect::WatchStart { plan: false, .. } | Effect::WatchGangStart { plan: false, .. } => {
                token(pending.watch.as_ref())
            }
            _ => None,
        }
    }

    /// Drops retained private Run/Submit state while preserving other plans.
    ///
    /// Revokes the plans it drops and never the ones it keeps: this runs after
    /// every completed mutation, while another plan may still be on screen
    /// awaiting its `y`, and revoking that one would fail its approval.
    pub(super) fn clear_private_state(&self) {
        let before = plans::held_plan_tokens(&self.app.borrow(), &self.pending.borrow());
        self.wipe_private_state();
        let after = plans::held_plan_tokens(&self.app.borrow(), &self.pending.borrow());
        self.revoke_tokens(
            before
                .into_iter()
                .filter(|token| !after.contains(token))
                .collect(),
            true,
        );
    }

    fn wipe_private_state(&self) {
        {
            let mut pending = self.pending.borrow_mut();
            pending.run = None;
            pending.submit = None;
        }
        self.book.borrow_mut().clear_private();
        {
            let mut app = self.app.borrow_mut();
            app.clear_private_run_state();
            app.submit_text.clear();
            app.submit_token.clear();
            app.submit_plan_lines.clear();
            app.submit_plan_token = None;
            app.submit_plan_expires_at = None;
            if matches!(
                &app.overlay,
                Overlay::Confirm { then, .. }
                    if requests::effect_contains_private_input(then)
            ) {
                app.overlay = Overlay::None;
                app.confirmation = None;
                app.confirmation_scroll = 0;
            }
            if matches!(
                &app.pending_plan,
                Some(spacedeck_tui::PendingPlan::Submit(_))
            ) || app.confirmation.as_ref().is_some_and(|confirmation| {
                matches!(confirmation.action.as_deref(), Some("run" | "submit"))
            }) {
                app.pending_plan = None;
                app.confirmation = None;
            }
        }
    }

    /// Also clears the shell's file and soft-keyboard controls through the
    /// shared logout, dismissal, expiry and completion event.
    pub(super) fn clear_private_inputs(&self) {
        self.clear_private_state();
        if let Some(document) = web_sys::window().and_then(|window| window.document())
            && let Ok(event) = web_sys::Event::new("spacedeck-clear-private")
        {
            let _ = document.dispatch_event(&event);
        }
    }

    /// Logout drops every plan and the source with them, so this is the last
    /// point at which they can be revoked: every held and queued plan goes
    /// through the still-authenticated source.
    fn revoke_held_plans(&self, mut in_flight_approved: Vec<String>) {
        let mut tokens = plans::held_plan_tokens(&self.app.borrow(), &self.pending.borrow());
        tokens.append(&mut in_flight_approved);
        tokens.extend(self.queued_revokes.borrow_mut().drain(..));
        tokens.extend(self.revoke_retries.borrow_mut().take_all());
        // Logout has already aborted it, and the server may never have seen it.
        tokens.extend(
            self.in_flight_revoke
                .borrow_mut()
                .take()
                .map(|revoke| revoke.token),
        );
        // The source goes with the logout, so these are sent once.
        self.revoke_tokens(tokens, false);
    }

    /// Revokes `tokens` directly through the source, outside the request book,
    /// so a wipe or logout that forgets the book still withdraws them.
    ///
    /// With `retry`, for a wipe that keeps its source, each outcome goes to
    /// the shared retry policy as a revocation through the book would, so a
    /// transient failure is sent again rather than left to the TTL.
    fn revoke_tokens(&self, tokens: Vec<String>, retry: bool) {
        let Some((ops, tokens)) = self.prepare_revocations(tokens) else {
            return;
        };
        let runtime = self.clone();
        let epoch = self.epoch.get();
        wasm_bindgen_futures::spawn_local(runtime.send_revocations(ops, tokens, retry, epoch));
    }

    /// Captures the current credential authority and orders each distinct token once.
    fn prepare_revocations(
        &self,
        mut tokens: Vec<String>,
    ) -> Option<(Rc<dyn FleetOps>, Vec<String>)> {
        // No credential authority remains after logout or token refusal.
        let ops = self.ops.borrow().as_ref().cloned()?;
        tokens.sort();
        tokens.dedup();
        (!tokens.is_empty()).then_some((ops, tokens))
    }

    /// Sends a captured batch serially, even if its source is dropped during logout.
    async fn send_revocations(
        self,
        ops: Rc<dyn FleetOps>,
        mut tokens: Vec<String>,
        retry: bool,
        epoch: u64,
    ) {
        for token in tokens.drain(..) {
            let answer =
                execute::browser_timeout(ops.revoke_plan(&token), WATCH_CLEANUP_TIMEOUT_MS).await;
            self.record_direct_revocation(token, answer, retry, epoch);
        }
        self.mark_dirty_if_current(epoch);
    }

    /// Requests repaint only for the credential epoch that issued the work.
    fn mark_dirty_if_current(&self, epoch: u64) {
        if self.epoch.get() == epoch {
            self.mark_dirty();
        }
    }

    /// Feeds direct revocations into the retry policy while their source is current.
    fn record_direct_revocation(
        &self,
        token: String,
        answer: Option<Result<String, OpsError>>,
        retry: bool,
        epoch: u64,
    ) {
        if retry && self.epoch.get() == epoch {
            self.record_revocation(token, Self::direct_revocation_failure(answer));
        }
    }

    /// Treats a missing reply as retryable because the server outcome is unknown.
    fn direct_revocation_failure(answer: Option<Result<String, OpsError>>) -> Option<bool> {
        match answer {
            Some(answer) => answer.err().map(|error| error.retryable),
            None => Some(true),
        }
    }

    /// Clears an old completed Run without touching a newer form edit.
    fn clear_stale_run_private(&self, ticket: &RequestTicket, answer: &BrowserAnswer) {
        let Some(fields) = plans::completed_run_fields(answer) else {
            return;
        };
        let same_private_generation = {
            let app = self.app.borrow();
            let mut book = self.book.borrow_mut();
            book.observe(&app);
            book.private_generation == ticket.private_generation
        };
        let mut app = self.app.borrow_mut();
        if same_private_generation {
            let current_input = app.input.clone();
            app.clear_private_run_form_if_matches(
                &ticket.selection.run_cwd,
                &ticket.selection.run_env,
                current_input.as_ref(),
            );
        }
        app.clear_private_run_replay_if_matches(fields.cwd, fields.env);
    }

    pub(super) fn dispatch(&self, effect: Effect) {
        match effect {
            Effect::None => {}
            Effect::Quit => {
                let mut app = self.app.borrow_mut();
                app.quit = false;
                // Kept until the next key, like a refusal: the refresh that
                // lands a moment later would otherwise replace it unread.
                app.fail(app::BROWSER_QUIT);
            }
            Effect::Confirm { plan, then } => {
                self.app.borrow_mut().overlay = Overlay::Confirm { plan, then };
            }
            Effect::Yank(text) => self.yank(&text),
            Effect::Exec { what, .. } => self.unavailable_exec(what),
            Effect::ProposeHost { .. } | Effect::WriteHost { .. } => {
                "The browser cannot edit server-owned inventory."
                    .clone_into(&mut self.app.borrow_mut().status);
            }
            effect => self.dispatch_request(effect),
        }
        self.apply_storage_warning();
    }

    /// Handles an effect the request book could not begin: a revoke is
    /// queued, a mutation reports the refusal, and a read is deferred.
    fn refuse_request(&self, effect: Effect, access: RequestAccess) {
        self.app.borrow_mut().busy = self.book.borrow().busy();
        if let Effect::RevokePlan { token } = effect {
            self.queue_revoke(token);
        } else if matches!(access, RequestAccess::Mutating) {
            "A request is already pending or the browser queue is full."
                .clone_into(&mut self.app.borrow_mut().status);
        } else {
            // A read may be retried by the completion path. Retain the
            // full effect, including its host/job/session argument, rather
            // than a bare slot that cannot reconstruct the request.
            self.book.borrow_mut().defer(effect);
        }
    }

    fn dispatch_request(&self, effect: Effect) {
        if let Some(task) = self.prepare_dispatch(effect) {
            wasm_bindgen_futures::spawn_local(task);
        }
    }

    /// Admits an effect and captures the state its asynchronous request must use.
    fn prepare_dispatch(&self, effect: Effect) -> Option<impl Future<Output = ()> + use<>> {
        let RequestKindInfo { slot, access } = requests::request_kind(&effect);
        let Some(ops) = self.ops.borrow().as_ref().cloned() else {
            NO_TOKEN_STATUS.clone_into(&mut self.app.borrow_mut().status);
            return None;
        };
        let Some(mut ticket) = self
            .book
            .borrow_mut()
            .begin(&self.app.borrow(), slot, access)
        else {
            self.refuse_request(effect, access);
            return None;
        };
        ticket.approved_plan_token = self.approved_plan_token(&effect);
        let shared = self
            .app
            .borrow_mut()
            .begin_request(requests::shared_request_kind(slot), access);
        ticket.watch_start = matches!(
            effect,
            Effect::WatchStart { .. } | Effect::WatchGangStart { .. }
        );

        let abort_registration = self.attach_request(&mut ticket, shared)?;
        if let Effect::RevokePlan { token } = &effect {
            *self.in_flight_revoke.borrow_mut() = Some(InFlightRevoke {
                ticket_id: ticket.id,
                token: token.clone(),
            });
        }
        let runtime = self.clone();
        let context = {
            let app = self.app.borrow();
            EffectContext {
                all: app.jobs_all,
                log_job: app.log_job.clone(),
                log_offset: app.log_offset,
                log_stderr: app.log_stderr,
                submit_drain: app.submit_drain,
                pending: Rc::clone(&self.pending),
                selection: ticket.selection.clone(),
            }
        };
        let epoch = self.epoch.get();
        Some(runtime.run_dispatched_request(
            ticket,
            ops,
            effect,
            context,
            abort_registration,
            epoch,
        ))
    }

    /// Attaches the shared fence and cancellation handle, releasing admission on failure.
    fn attach_request(
        &self,
        ticket: &mut RequestTicket,
        shared: SharedRequestTicket,
    ) -> Option<AbortRegistration> {
        if !self.book.borrow_mut().attach_shared(ticket, shared.clone()) {
            self.book.borrow_mut().finish(ticket);
            self.app
                .borrow_mut()
                .finish_request(&shared, RequestCompletion::Unchanged);
            return None;
        }
        let (abort_handle, abort_registration) = AbortHandle::new_pair();
        if !self
            .book
            .borrow_mut()
            .attach_abort(ticket, abort_handle.clone())
        {
            abort_handle.abort();
            self.app
                .borrow_mut()
                .finish_request(&shared, RequestCompletion::Unchanged);
            self.book.borrow_mut().finish(ticket);
            return None;
        }
        ticket.shared = Some(shared);
        Some(abort_registration)
    }

    /// Executes an admitted effect and fences its answer against credential changes.
    async fn run_dispatched_request(
        self,
        ticket: RequestTicket,
        ops: Rc<dyn FleetOps>,
        effect: Effect,
        context: EffectContext,
        abort_registration: AbortRegistration,
        epoch: u64,
    ) {
        if self.epoch.get() != epoch {
            return;
        }
        let answer = Abortable::new(
            execute::execute_effect(Rc::clone(&ops), effect, context),
            abort_registration,
        )
        .await;
        let Ok(answer) = answer else {
            return;
        };
        if self.epoch.get() == epoch {
            self.finish(&ticket, answer);
        } else {
            self.cleanup_late_watch(ops, answer);
        }
    }

    /// Stops a watch acknowledged after logout with its old source and identity.
    fn cleanup_late_watch(&self, ops: Rc<dyn FleetOps>, answer: BrowserAnswer) {
        if let BrowserAnswer::WatchStart {
            request,
            result: Ok(WatchStartAnswer::Started(started)),
        } = answer
            && let Ok(control) = WatchControlRequest::new(started.operation_id, request.control_id)
        {
            // Logout already cleared the app. Only this bounded task owns
            // the old source/identity; no stale answer may restore them.
            self.cleanup_watch(ops, control, WATCH_CLEANUP_TIMEOUT_MS);
        }
    }

    pub(super) fn load_profiles(&self, http: HttpOps) {
        if let Some((ticket, abort_registration)) = self.prepare_profiles_request() {
            let epoch = self.epoch.get();
            wasm_bindgen_futures::spawn_local(self.clone().fetch_profiles(
                http,
                ticket,
                abort_registration,
                epoch,
            ));
        }
    }

    /// Reserves a profile read alongside other startup requests.
    fn prepare_profiles_request(&self) -> Option<(RequestTicket, AbortRegistration)> {
        let mut ticket = self.book.borrow_mut().begin(
            &self.app.borrow(),
            RequestSlot::Profiles,
            RequestAccess::ReadOnly,
        )?;
        let shared = self.app.borrow_mut().begin_request(
            requests::shared_request_kind(RequestSlot::Profiles),
            RequestAccess::ReadOnly,
        );
        let abort_registration = self.attach_request(&mut ticket, shared)?;
        Some((ticket, abort_registration))
    }

    /// Fetches profiles once and applies the result only to the same connection.
    async fn fetch_profiles(
        self,
        http: HttpOps,
        ticket: RequestTicket,
        abort_registration: AbortRegistration,
        epoch: u64,
    ) {
        let answer = Abortable::new(http.fetch_sync_profiles(), abort_registration).await;
        if let Ok(result) = answer
            && self.epoch.get() == epoch
        {
            self.finish(&ticket, BrowserAnswer::Profiles(result));
        }
    }

    fn yank(&self, text: &str) {
        if let Some(clipboard) = web_sys::window().map(|window| window.navigator().clipboard()) {
            let _ = clipboard.write_text(text);
        }
        self.app.borrow_mut().status = format!("copied: {text}");
    }

    fn unavailable_exec(&self, target: spacedeck_tui::ExecTarget) {
        let status = match target {
            spacedeck_tui::ExecTarget::Shell { host } => {
                format!("Open a shell on {host} from the terminal cockpit.")
            }
            spacedeck_tui::ExecTarget::Attach { host, session, .. } => {
                format!("Attach to {host}/{session} from the terminal cockpit.")
            }
            spacedeck_tui::ExecTarget::EditConfig
            | spacedeck_tui::ExecTarget::EditManifest { .. }
            | spacedeck_tui::ExecTarget::EditLog { .. }
            | spacedeck_tui::ExecTarget::EditOutput { .. } => {
                "Edit this file on the machine holding it.".to_owned()
            }
        };
        self.app.borrow_mut().status = status;
    }

    pub(super) fn install_browser_controls(&self) {
        let Some(document) = web_sys::window().and_then(|window| window.document()) else {
            return;
        };
        let Some(button) = document.get_element_by_id("forget-token") else {
            return;
        };
        let Ok(button) = button.dyn_into::<HtmlElement>() else {
            return;
        };
        let runtime = self.clone();
        let callback = Closure::wrap(Box::new(move |_event: web_sys::Event| {
            runtime.forget_token();
        }) as Box<dyn FnMut(_)>);
        let _ = button.add_event_listener_with_callback("click", callback.as_ref().unchecked_ref());
        callback.forget();
    }

    /// What a 401 does to the page's token.
    ///
    /// The refusal used to advise "Forget token" even when the refused token
    /// was a typed or URL one shadowing a good saved token — following the
    /// advice deleted the token that worked — and the refused token was sent
    /// again on every refresh. A refused unsaved token now gives way to the
    /// saved one; otherwise the page stops asking until a new token is given.
    pub(super) fn token_refused(&self) {
        self.clear_storage_warning();
        let unsaved = self.unsaved_token.borrow_mut().take();
        let saved = self.saved_token.borrow().clone();
        let fallback = unsaved
            .as_ref()
            .filter(|refused| !saved.is_empty() && **refused != saved)
            .and_then(|_| HttpOps::try_new(&self.base.borrow(), &saved).ok());
        let message = match (&unsaved, &fallback) {
            (Some(_), Some(_)) => TOKEN_REFUSED_SAVED_KEPT,
            (Some(_), None) => TOKEN_REFUSED_UNSAVED,
            (None, _) => TOKEN_REFUSED_SAVED,
        };
        let profiles = fallback
            .as_ref()
            .and_then(|_| HttpOps::try_new(&self.base.borrow(), &saved).ok());
        let has_fallback = fallback.is_some();
        self.replace_source(fallback.map(|ops| Rc::new(ops) as Rc<dyn FleetOps>));
        {
            let mut app = self.app.borrow_mut();
            if !has_fallback {
                app.refresh_deadline_ms = None;
            }
            app.fail(message);
        }
        // The refused token's reads all failed, and the sync profiles are
        // read only once: without asking again with the saved token, Sync
        // would say "no sync profiles configured" for a refusal.
        if let Some(http) = profiles {
            self.load_profiles(http);
            self.refresh_now();
            self.app.borrow_mut().fail(message);
        }
    }

    /// Swaps the data source, fencing out every answer the old one owes.
    ///
    /// Answers already on their way were asked with the old token; they are
    /// aborted and their shared tickets finished, so nothing stays busy and
    /// no second refusal is read as a verdict on the new token.
    pub(super) fn replace_source(&self, ops: Option<Rc<dyn FleetOps>>) {
        self.epoch.set(self.epoch.get().saturating_add(1));
        let (cancelled, abort_handles) = self.book.borrow_mut().forget();
        let approved: Vec<_> = cancelled
            .iter()
            .filter_map(|ticket| ticket.approved_plan_token.clone())
            .collect();
        for handle in abort_handles {
            handle.abort();
        }
        {
            let mut app = self.app.borrow_mut();
            for ticket in cancelled {
                if let Some(shared) = ticket.shared {
                    let _ = app.finish_request(&shared, RequestCompletion::Unchanged);
                }
            }
            app.busy = false;
        }
        self.book.borrow_mut().enabled = ops.is_some();
        *self.ops.borrow_mut() = ops;
        // A revocation the swap cancelled may never have reached the server;
        // it goes first under the new source, ahead of those queued behind it.
        let cancelled_revoke = self.in_flight_revoke.borrow_mut().take();
        if let Some(revoke) = cancelled_revoke {
            let mut queue = self.queued_revokes.borrow_mut();
            if queue.len() < MAX_QUEUED_REVOKES {
                if !queue.contains(&revoke.token) {
                    queue.push_front(revoke.token);
                }
            } else {
                // It is the oldest revocation and may already have reached
                // the old source, so it is the one the bound drops.
                self.revoke_queue_dropped.set(true);
                REVOKE_QUEUE_DROPPED.clone_into(&mut self.app.borrow_mut().status);
            }
        }
        for token in approved {
            self.queue_revoke(token);
        }
        self.pump_revokes();
    }

    pub(super) fn forget_token(&self) {
        self.mark_dirty();
        let (watch, watch_pending) = self.forget_watch_state();
        let storage_error = Self::remove_stored_token();
        self.clear_storage_warning();
        self.epoch.set(self.epoch.get().saturating_add(1));
        let (cancelled, in_flight_approved) = self.cancel_forgotten_requests();
        self.clear_private_inputs();
        Self::remove_watch_control_attribute();
        let (cancelled_count, cancelled_mutation) = Self::cancelled_request_summary(&cancelled);
        self.finish_cancelled_requests(cancelled);
        // The private wipe above revoked the Run and Submit plans it dropped;
        // every other plan is dropped here, with the source that could revoke it.
        self.revoke_held_plans(in_flight_approved);
        *self.pending.borrow_mut() = PendingPlans::default();
        self.unsaved_token.borrow_mut().take();
        self.saved_token.borrow_mut().clear();
        self.ops.borrow_mut().take();
        let message = Self::forgotten_token_message(
            storage_error,
            cancelled_count,
            cancelled_mutation,
            watch.is_some() || watch_pending,
        );
        self.reset_forgotten_app(message);
        if let Some((request, ops)) = watch {
            self.cleanup_watch(ops, request, WATCH_CLEANUP_TIMEOUT_MS);
        }
    }

    fn forget_watch_state(&self) -> (Option<WatchCleanup>, bool) {
        let watch = {
            let app = self.app.borrow();
            app.watch_operation
                .clone()
                .zip(app.watch_control_id.clone())
                .and_then(|(operation, control)| WatchControlRequest::new(operation, control).ok())
                .zip(self.ops.borrow().as_ref().cloned())
        };
        let watch_pending = self
            .book
            .borrow()
            .active
            .values()
            .any(|ticket| ticket.watch_start);
        (watch, watch_pending)
    }

    fn remove_stored_token() -> Option<&'static str> {
        match web_sys::window().and_then(|window| window.local_storage().ok().flatten()) {
            None => Some("browser storage is unavailable"),
            Some(storage) if storage.remove_item(TOKEN_KEY).is_err() => {
                Some("browser storage refused the change")
            }
            Some(_) => None,
        }
    }

    fn cancel_forgotten_requests(&self) -> (Vec<RequestTicket>, Vec<String>) {
        let (cancelled, abort_handles) = self.book.borrow_mut().forget();
        let approved = cancelled
            .iter()
            .filter_map(|ticket| ticket.approved_plan_token.clone())
            .collect();
        for handle in abort_handles {
            handle.abort();
        }
        (cancelled, approved)
    }

    fn remove_watch_control_attribute() {
        if let Some(root) = web_sys::window()
            .and_then(|window| window.document())
            .and_then(|document| document.document_element())
        {
            let _ = root.remove_attribute(WATCH_CONTROL_ATTRIBUTE);
        }
    }

    fn cancelled_request_summary(cancelled: &[RequestTicket]) -> (usize, bool) {
        let count = cancelled
            .iter()
            .filter(|ticket| !ticket.watch_start)
            .count();
        let mutation = cancelled
            .iter()
            .any(|ticket| ticket.mutation && !ticket.watch_start);
        (count, mutation)
    }

    fn finish_cancelled_requests(&self, cancelled: Vec<RequestTicket>) {
        let mut app = self.app.borrow_mut();
        for ticket in cancelled {
            if let Some(shared) = ticket.shared {
                let _ = app.finish_request(&shared, RequestCompletion::Unchanged);
            }
        }
    }

    fn forgotten_token_message(
        storage_error: Option<&str>,
        cancelled_count: usize,
        cancelled_mutation: bool,
        watch_cleanup_pending: bool,
    ) -> String {
        let mut message = if let Some(error) = storage_error {
            format!(
                "Token forgotten on this page. A saved copy may remain ({error}). Clear site data in browser settings."
            )
        } else {
            "Token forgotten. Reload and enter a token to reconnect.".to_owned()
        };
        if cancelled_count > 0 {
            message.push_str(" Active requests cancelled: ");
            message.push_str(&cancelled_count.to_string());
            message.push('.');
            if cancelled_mutation {
                message.push_str(
                    " A sent request may have completed. Its server-side effect is unknown.",
                );
            }
        }
        if watch_cleanup_pending {
            message.push_str(WATCH_CLEANUP_PENDING);
        }
        message
    }

    fn reset_forgotten_app(&self, message: String) {
        let mut app = self.app.borrow_mut();
        app.overlay = Overlay::None;
        app.confirmation = None;
        app.pending_plan = None;
        app.submit_plan_lines.clear();
        app.submit_plan_token = None;
        app.submit_plan_expires_at = None;
        // Selection can move away from the watched profile before logout.
        app.sync_state.clear();
        app.clear_watch_state();
        // Startup aliases the shell's private watch bytes for idempotency.
        // Reconnect reloads the page and obtains a fresh nonce.
        app.session_nonce.clear();
        app.busy = false;
        app.fail(message);
    }

    pub(super) fn cleanup_watch(
        &self,
        ops: Rc<dyn FleetOps>,
        request: WatchControlRequest,
        timeout_ms: i32,
    ) {
        let runtime = self.clone();
        let epoch = self.epoch.get();
        wasm_bindgen_futures::spawn_local(async move {
            let result = execute::browser_timeout(ops.watch_stop(&request), timeout_ms).await;
            runtime.finish_watch_cleanup(epoch, &request, result);
        });
    }

    /// Reports cleanup only while the page is still disconnected in the same epoch.
    fn finish_watch_cleanup(
        &self,
        epoch: u64,
        request: &WatchControlRequest,
        result: Option<Result<WatchStopped, OpsError>>,
    ) {
        if self.epoch.get() != epoch || self.ops.borrow().is_some() {
            return;
        }
        let message = match result {
            Some(Ok(stopped)) if stopped.operation_id == request.operation_id => {
                if stopped.detached {
                    "Watch supervision detached. Jobs remain running."
                } else {
                    "Server acknowledged the watch stop."
                }
            }
            _ => {
                "Could not confirm the watch stopped. Check its status. Heartbeats can keep it active."
            }
        };
        self.mark_dirty();
        let mut app = self.app.borrow_mut();
        let status = format!(
            "{} {message}",
            app.status.replace(WATCH_CLEANUP_PENDING, "")
        );
        app.fail(status);
        drop(app);
        self.apply_storage_warning();
    }

    pub(super) fn install_visibility_refresh(&self) {
        let Some(window) = web_sys::window() else {
            return;
        };
        if let Some(document) = window.document() {
            // `visibilitychange` is not guaranteed to fire for the initial
            // page state. Set the guard before the interval can queue work, so
            // a background tab never starts a request during its first tick.
            self.book.borrow_mut().visible = !document.hidden();
        }
        let runtime = self.clone();
        let callback = Closure::wrap(Box::new(move || {
            runtime.refresh_tick();
        }) as Box<dyn FnMut()>);
        let _ = window.set_interval_with_callback_and_timeout_and_arguments_0(
            callback.as_ref().unchecked_ref(),
            REFRESH_INTERVAL_MS,
        );
        callback.forget();

        let Some(document) = window.document() else {
            return;
        };
        let runtime = self.clone();
        let callback = Closure::wrap(Box::new(move |_event: web_sys::Event| {
            let hidden = web_sys::window()
                .and_then(|window| window.document())
                .is_some_and(|document| document.hidden());
            runtime.visibility_changed(hidden);
        }) as Box<dyn FnMut(_)>);
        let _ = document.add_event_listener_with_callback(
            "visibilitychange",
            callback.as_ref().unchecked_ref(),
        );
        callback.forget();
    }

    fn refresh_tick(&self) {
        self.refresh_due(RefreshMode::IfDue);
    }

    fn refresh_now(&self) {
        self.refresh_due(RefreshMode::Force);
    }

    pub(super) fn schedule_refresh_clock(&self) {
        self.schedule_refresh_clock_at(frame::wall_clock_ms());
    }

    fn schedule_refresh_clock_at(&self, now: Option<u64>) {
        if let Some(now) = now {
            self.app.borrow_mut().schedule_refresh(
                now,
                Duration::from_millis(u64::try_from(REFRESH_INTERVAL_MS).unwrap_or(0)),
            );
        }
    }

    fn visibility_changed(&self, hidden: bool) {
        self.visibility_changed_at(hidden, frame::wall_clock_ms());
    }

    pub(super) fn visibility_changed_at(&self, hidden: bool, now: Option<u64>) {
        let became_visible = {
            let mut book = self.book.borrow_mut();
            let was_visible = book.visible;
            book.visible = !hidden;
            !was_visible && book.visible
        };
        if became_visible {
            self.refresh_due_at(RefreshMode::Force, now);
        }
    }

    pub(super) fn refresh_due(&self, mode: RefreshMode) {
        self.refresh_due_at(mode, frame::wall_clock_ms());
    }

    /// Updates the refresh deadline according to `mode` and returns whether a refresh is due.
    fn refresh_deadline_ready(&self, mode: RefreshMode, now: Option<u64>) -> bool {
        match mode {
            RefreshMode::Force => {
                self.schedule_refresh_clock_at(now);
                true
            }
            RefreshMode::IfDue => {
                if let Some(now) = now {
                    let due = self.app.borrow().refresh_deadline_ms;
                    if due.is_some_and(|deadline| now < deadline) {
                        return false;
                    }
                    self.schedule_refresh_clock_at(Some(now));
                }
                true
            }
        }
    }

    /// Dispatches refresh effects immediately when visible, or defers them while hidden.
    fn dispatch_or_defer_refresh(&self, effect: Effect, watch_effect: Option<Effect>) {
        let visible = self.book.borrow().visible;
        if !visible {
            let mut book = self.book.borrow_mut();
            if book.enabled {
                // One effect per slot. Keeping the complete effect matters for
                // a selected log/session/detail: reconstructing only the slot
                // later loses the job, host or session it was meant to read.
                book.defer(effect);
                if let Some(watch_effect) = watch_effect {
                    book.defer(watch_effect);
                }
            }
            return;
        }
        self.dispatch(effect);
        if let Some(watch_effect) = watch_effect {
            self.dispatch(watch_effect);
        }
    }

    pub(super) fn refresh_due_at(&self, mode: RefreshMode, now: Option<u64>) {
        // The interval and a tab becoming visible both arrive here.
        self.mark_dirty();
        // Nothing to refresh from, and nothing to say beyond the no-token
        // sentence already on the status line: a tick used to replace it.
        let no_source = self.ops.borrow().is_none();
        if no_source || !self.refresh_deadline_ready(mode, now) {
            return;
        }
        let Some(effect) = self.refresh_effect() else {
            return;
        };
        let watch_effect = if matches!(&effect, Effect::RefreshJobs) {
            self.jobs_watch_effect()
        } else {
            None
        };
        self.dispatch_or_defer_refresh(effect, watch_effect);
    }

    /// Returns the refresh effect for an open detail overlay.
    fn detail_refresh_effect(app: &App) -> Option<Effect> {
        // `repeek`, not `follow`: pausing a peek must not pause a log
        // follow on another tab, and the reverse (TUI parity).
        if app.view == View::Sessions && app.repeek {
            app.last_peek
                .as_ref()
                .map(|(host, session, backend)| Effect::Peek {
                    host: host.clone(),
                    session: session.clone(),
                    backend: *backend,
                })
        } else {
            None
        }
    }

    /// Returns the watch heartbeat effect for the Sync view when a watch is active.
    fn sync_watch_refresh_effect(app: &App) -> Option<Effect> {
        if app.watch_operation.is_some()
            && app.watch_lifecycle.is_some_and(|lifecycle| {
                matches!(
                    lifecycle,
                    WatchLifecycle::Starting | WatchLifecycle::Running
                )
            })
        {
            Some(Effect::WatchHeartbeat)
        } else {
            None
        }
    }

    /// Returns the periodic refresh effect for the active top-level view.
    ///
    /// Only reached with no overlay open: [`Self::refresh_effect`] answers
    /// for every overlay first.
    fn view_refresh_effect(app: &App) -> Option<Effect> {
        match app.view {
            View::Fleet => Some(Effect::RefreshFleet),
            View::Jobs => Some(Effect::RefreshJobs),
            View::Logs if app.follow && app.log_job.is_some() => Some(Effect::FetchLogs),
            View::Sessions => Some(Effect::RefreshSessions),
            View::Sync => Self::sync_watch_refresh_effect(app),
            _ => None,
        }
    }

    pub(super) fn refresh_effect(&self) -> Option<Effect> {
        let app = self.app.borrow();
        if app.input.is_some() {
            return None;
        }
        // A plan/submit/help modal owns the operator's attention and its
        // selection. Refreshing underneath it can invalidate the preview or
        // move the selected row before confirmation. A session detail is the
        // one deliberate exception: follow mode uses a fresh peek to update
        // the detail already on screen.
        if matches!(
            app.overlay,
            Overlay::Confirm { .. } | Overlay::Submit | Overlay::Help
        ) {
            return None;
        }
        if matches!(app.overlay, Overlay::Detail { .. }) {
            return Self::detail_refresh_effect(&app);
        }
        Self::view_refresh_effect(&app)
    }

    /// Jobs are the one view whose rows identify a gang watch target. Keep the
    /// table fresh beside the lease heartbeat so a browser does not show a
    /// stale running rank while the server is already reporting progress.
    pub(super) fn jobs_watch_effect(&self) -> Option<Effect> {
        let app = self.app.borrow();
        if app.view != View::Jobs {
            return None;
        }
        if app.watch_operation.is_some()
            && app.watch_lifecycle.is_some_and(WatchLifecycle::attached)
        {
            Some(Effect::WatchHeartbeat)
        } else {
            None
        }
    }

    pub(super) fn finish(&self, ticket: &RequestTicket, answer: BrowserAnswer) {
        // Every answer, from every request this executor starts, re-enters
        // here; even a fenced one finishes tickets and so changes `busy`.
        self.mark_dirty();
        let revocation = self.take_revocation(ticket, &answer);
        // Before any fence: an answer for a row the operator has since left is
        // still the server accepting the token.
        self.settle_unsaved_token(&answer);
        let prior_tokens = plans::held_plan_tokens(&self.app.borrow(), &self.pending.borrow());
        let returned_plan = plans::answer_plan_token(&answer);
        let mutation_completed = ticket.mutation && plans::answer_mutation_completed(&answer);
        let accepted_shared = self.accepts_shared_ticket(ticket);
        let Some((accepted_private, busy)) = self.finish_request_ticket(ticket, mutation_completed)
        else {
            return;
        };
        // A completed mutation keeps its own result even if the operator moved
        // to another view while it was running. Every plan, failure and read
        // still needs both fences to match the state on screen.
        let fences_match = accepted_private && accepted_shared;
        let accepted = fences_match || (ticket.mutation && mutation_completed);
        let approved_needs_revoke = plans::approved_plan_needs_revoke(&answer) || !accepted;
        let private_run_completed = plans::run_private_completed(&answer);
        self.app.borrow_mut().busy = busy;
        if private_run_completed && !fences_match {
            self.clear_stale_run_private(ticket, &answer);
        }
        let refused = self.absorb_answer(ticket, answer, accepted);
        self.process_finished_revocation(ticket, revocation);
        self.revoke_answer_plans(ticket, prior_tokens, approved_needs_revoke, returned_plan);
        self.clear_finished_private_inputs(mutation_completed, private_run_completed, fences_match);
        if refused {
            self.token_refused();
            return;
        }
        self.finish_answer_followup(ticket, accepted, mutation_completed);
    }

    fn accepts_shared_ticket(&self, ticket: &RequestTicket) -> bool {
        // Ask the shared App fence before finishing its ticket. `finish_request`
        // only reports ownership, so calling it without this check would let a
        // stale browser answer through while still looking as if both interfaces
        // used the same selection contract.
        if matches!(ticket.slot, RequestSlot::Profiles) {
            return true;
        }
        ticket.shared.as_ref().is_some_and(|shared| {
            let mut app = self.app.borrow_mut();
            app.observe_selection();
            app.accepts_request(shared)
        })
    }

    fn finish_request_ticket(
        &self,
        ticket: &RequestTicket,
        mutation_completed: bool,
    ) -> Option<(bool, bool)> {
        let result = {
            let mut book = self.book.borrow_mut();
            if book.finish(ticket) {
                if mutation_completed {
                    book.complete_mutation(ticket);
                }
                Some((book.is_current(&self.app.borrow(), ticket), book.busy()))
            } else {
                None
            }
        };
        let Some(result) = result else {
            self.apply_storage_warning();
            return None;
        };
        if let Some(shared) = &ticket.shared {
            let completion = if mutation_completed {
                RequestCompletion::MutationCompleted
            } else {
                RequestCompletion::Unchanged
            };
            let _ = self.app.borrow_mut().finish_request(shared, completion);
        }
        Some(result)
    }

    fn absorb_answer(&self, ticket: &RequestTicket, answer: BrowserAnswer, accepted: bool) -> bool {
        if !accepted {
            return false;
        }
        self.remember_plan(&answer, &ticket.selection);
        absorb::absorb_browser_answer(
            &mut self.app.borrow_mut(),
            &mut self.fresh.borrow_mut(),
            answer,
        );
        self.app.borrow().failure.as_deref() == Some(HttpOps::TOKEN_REFUSED)
    }

    fn process_finished_revocation(
        &self,
        ticket: &RequestTicket,
        revocation: Option<RevocationResult>,
    ) {
        if let Some(revocation) = revocation {
            self.record_revocation(revocation.token, revocation.retryable_failure);
        }
        if ticket.slot == RequestSlot::RevokePlan && self.revoke_queue_dropped.replace(false) {
            REVOKE_QUEUE_DROPPED.clone_into(&mut self.app.borrow_mut().status);
        }
    }

    fn revoke_answer_plans(
        &self,
        ticket: &RequestTicket,
        prior_tokens: Vec<String>,
        approved_needs_revoke: bool,
        returned_plan: Option<String>,
    ) {
        let to_revoke = plans::plan_tokens_to_revoke(
            prior_tokens,
            ticket.approved_plan_token.clone(),
            approved_needs_revoke,
            returned_plan,
        );
        for token in to_revoke {
            if !self.plan_token_is_held(&token) {
                self.dispatch(Effect::RevokePlan { token });
            }
        }
    }

    fn clear_finished_private_inputs(
        &self,
        mutation_completed: bool,
        private_run_completed: bool,
        fences_match: bool,
    ) {
        if mutation_completed && !private_run_completed {
            self.clear_private_inputs();
        }
        if private_run_completed && fences_match {
            self.clear_private_inputs();
        }
    }

    fn finish_answer_followup(
        &self,
        ticket: &RequestTicket,
        accepted: bool,
        mutation_completed: bool,
    ) {
        self.apply_storage_warning();
        // Absorb first. A plan response can install a confirmation overlay;
        // draining a queued refresh before that step would start it underneath
        // the modal and let it replace the plan's state.
        let retry = if accepted && !mutation_completed && self.deferred_allowed() {
            self.book.borrow_mut().take_deferred()
        } else {
            None
        };
        // A mutation changes the data a read started against. Refresh once
        // after the mutation, and once after a timer tick that was coalesced
        // behind an in-flight request. Both paths are bounded by `dispatch`.
        if mutation_completed {
            self.refresh_now();
        } else if let Some(effect) = retry {
            self.dispatch(effect);
        }
        if ticket.slot == RequestSlot::RevokePlan {
            self.pump_revokes();
        }
        #[cfg(all(test, target_arch = "wasm32"))]
        if let Some(sender) = self.test_completion.borrow_mut().take() {
            let _ = sender.send(());
        }
    }

    /// The token and outcome of this ticket's own revocation, if it is the
    /// one in flight: a cancelled one finishing late must not clear the one
    /// re-sent in its place. The outcome is `None` on success, else whether
    /// the failure is retryable.
    fn take_revocation(
        &self,
        ticket: &RequestTicket,
        answer: &BrowserAnswer,
    ) -> Option<RevocationResult> {
        let BrowserAnswer::RevokePlan { result, .. } = answer else {
            return None;
        };
        if ticket.slot != RequestSlot::RevokePlan {
            return None;
        }
        let mut in_flight = self.in_flight_revoke.borrow_mut();
        if in_flight
            .as_ref()
            .is_none_or(|revoke| revoke.ticket_id != ticket.id)
        {
            return None;
        }
        let retryable_failure = result.as_ref().err().map(|error| error.retryable);
        in_flight.take().map(|revoke| RevocationResult {
            token: revoke.token,
            retryable_failure,
        })
    }

    fn plan_token_is_held(&self, token: &str) -> bool {
        let app = self.app.borrow();
        app.submit_plan_token.as_deref() == Some(token)
            || app
                .confirmation
                .as_ref()
                .and_then(|confirmation| confirmation.plan_token.as_deref())
                == Some(token)
            || pending_has_token(&self.pending.borrow(), token)
    }

    fn deferred_allowed(&self) -> bool {
        let visible = self.book.borrow().visible;
        let app = self.app.borrow();
        visible
            && app.input.is_none()
            && !matches!(
                app.overlay,
                Overlay::Confirm { .. } | Overlay::Submit | Overlay::Help
            )
    }

    #[cfg(all(test, target_arch = "wasm32"))]
    pub(super) fn watch_test_completion(&self) -> oneshot::Receiver<()> {
        let (sender, receiver) = oneshot::channel();
        *self.test_completion.borrow_mut() = Some(sender);
        receiver
    }

    fn remember_plan(&self, answer: &BrowserAnswer, selection: &SelectionSnapshot) {
        let mut pending = self.pending.borrow_mut();
        match answer {
            BrowserAnswer::Run { .. } => plans::remember_run_plan(&mut pending, answer, selection),
            BrowserAnswer::Sync { .. } => {
                plans::remember_sync_plan(&mut pending, answer, selection);
            }
            BrowserAnswer::Submit { .. } => {
                plans::remember_submit_plan(&mut pending, answer, selection);
            }
            BrowserAnswer::Resume { .. } => {
                plans::remember_resume_plan(&mut pending, answer, selection);
            }
            BrowserAnswer::WatchStart { .. } => {
                plans::remember_watch_plan(&mut pending, answer, selection);
            }
            BrowserAnswer::Cancel { .. } => {
                plans::remember_cancel_plan(&mut pending, answer, selection);
            }
            BrowserAnswer::Wake { .. } => {
                plans::remember_wake_plan(&mut pending, answer, selection);
            }
            _ => {}
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[allow(clippy::expect_used)]
mod host_tests {
    use super::EffectExecutor;
    use crate::requests::RequestSlot;
    use futures::executor::block_on;
    use spacedeck_tui::ops::{
        CannedOps, OpsError, WatchControlId, WatchControlRequest, WatchLifecycle, WatchStopped,
    };
    use spacedeck_tui::{
        App, Effect, FleetOps, RequestAccess, RequestCompletion, RequestKind, View,
    };
    use std::cell::RefCell;
    use std::rc::Rc;

    #[test]
    fn dispatched_fleet_request_reports_source_failure_and_releases_both_slots() {
        let app = Rc::new(RefCell::new(App::new(Vec::new())));
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
        runtime.dispatch(Effect::RefreshFleet);
        assert_eq!(app.borrow().status, super::NO_TOKEN_STATUS);

        runtime.replace_source(Some(Rc::new(CannedOps {
            failure: Some("fixture fleet failure".to_owned()),
            ..CannedOps::default()
        })));
        let task = runtime
            .prepare_dispatch(Effect::RefreshFleet)
            .expect("fleet request admitted");
        assert!(app.borrow().requests_busy());
        assert!(
            runtime
                .book
                .borrow()
                .active
                .contains_key(&RequestSlot::Fleet)
        );
        block_on(task);
        let app = app.borrow();
        assert!(!app.requests_busy());
        assert!(runtime.book.borrow().active.is_empty());
        assert!(
            app.load_errors
                .get(&View::Fleet)
                .is_some_and(|error| error.contains("fixture fleet failure"))
        );
    }

    #[test]
    fn profile_read_admission_coalesces_duplicate_requests() {
        let app = Rc::new(RefCell::new(App::new(Vec::new())));
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
        runtime.replace_source(Some(Rc::new(CannedOps::default())));
        let (ticket, _) = runtime
            .prepare_profiles_request()
            .expect("profiles admitted");
        assert_eq!(ticket.slot, RequestSlot::Profiles);
        assert!(ticket.shared.is_some());
        assert!(runtime.prepare_profiles_request().is_none());
        assert_eq!(runtime.book.borrow().active.len(), 1);
    }

    #[test]
    fn revocation_batch_keeps_the_source_and_sends_sorted_distinct_tokens() {
        let app = Rc::new(RefCell::new(App::new(Vec::new())));
        let runtime = EffectExecutor::new(app, Rc::new(RefCell::new(None)));
        let tokens = || ["z", "a", "z", "b"].map(str::to_owned).to_vec();
        assert!(runtime.prepare_revocations(tokens()).is_none());

        let ops: Rc<dyn FleetOps> = Rc::new(CannedOps::default());
        runtime.replace_source(Some(Rc::clone(&ops)));
        assert!(runtime.prepare_revocations(Vec::new()).is_none());
        let (source, tokens) = runtime
            .prepare_revocations(tokens())
            .expect("revocations queued");
        assert!(Rc::ptr_eq(&source, &ops));
        assert_eq!(tokens, ["a", "b", "z"]);
    }

    #[test]
    fn direct_revocation_uses_retry_policy_only_for_the_current_source() {
        let app = Rc::new(RefCell::new(App::new(Vec::new())));
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
        let token = || "plan-token".to_owned();
        let refused = || Some(Err(OpsError::refused("no longer authorized")));
        let epoch = runtime.epoch.get();
        let _ = runtime.revoke_retries.borrow_mut().failed(&token(), true);
        let initial = app.borrow().status.clone();
        runtime.record_direct_revocation(token(), refused(), false, epoch);
        runtime.record_direct_revocation(token(), refused(), true, epoch + 1);
        assert_eq!(app.borrow().status, initial);
        assert!(runtime.revoke_retries.borrow().waiting(&token()));

        runtime.record_direct_revocation(token(), refused(), true, epoch);
        assert!(!runtime.revoke_retries.borrow().waiting(&token()));
        assert_eq!(
            app.borrow().status,
            "plan revocation failed; the plan expires on its own"
        );

        let _ = runtime.revoke_retries.borrow_mut().failed(&token(), true);
        runtime.record_direct_revocation(token(), Some(Ok("revoked".to_owned())), true, epoch);
        assert!(!runtime.revoke_retries.borrow().waiting(&token()));
        assert_eq!(EffectExecutor::direct_revocation_failure(None), Some(true));
    }

    #[test]
    fn watch_cleanup_reports_matching_replies_and_fences_reconnected_sources() {
        let app = Rc::new(RefCell::new(App::new(Vec::new())));
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
        let request = WatchControlRequest::new(
            "original-watch",
            WatchControlId::try_new("browser-test-control").expect("valid identity"),
        )
        .expect("valid watch");
        let epoch = runtime.epoch.get();
        for (id, detached, expected) in [
            (
                "original-watch",
                false,
                "Server acknowledged the watch stop.",
            ),
            (
                "original-watch",
                true,
                "Watch supervision detached. Jobs remain running.",
            ),
            (
                "different-watch",
                false,
                "Could not confirm the watch stopped. Check its status. Heartbeats can keep it active.",
            ),
        ] {
            app.borrow_mut().status = format!("Signed out.{}", super::WATCH_CLEANUP_PENDING);
            runtime.dirty.set(false);
            let outcome = Some(Ok(WatchStopped {
                operation_id: id.to_owned(),
                lifecycle: WatchLifecycle::Cancelled,
                detached,
                summary: "fixture stop".to_owned(),
            }));
            runtime.finish_watch_cleanup(epoch, &request, outcome);
            assert_eq!(app.borrow().status, format!("Signed out. {expected}"));
            assert!(runtime.dirty.get());
        }

        runtime.replace_source(Some(Rc::new(CannedOps::default())));
        "reconnected".clone_into(&mut app.borrow_mut().status);
        runtime.dirty.set(false);
        runtime.finish_watch_cleanup(runtime.epoch.get(), &request, None);
        assert_eq!(app.borrow().status, "reconnected");
        assert!(!runtime.dirty.get());
    }

    #[test]
    fn logout_status_reports_storage_failure_and_unknown_mutation_outcome() {
        let status = EffectExecutor::forgotten_token_message(
            Some("browser storage refused the change"),
            2,
            true,
            true,
        );
        assert!(status.starts_with(
            "Token forgotten on this page. A saved copy may remain (browser storage refused the change)."
        ));
        assert!(status.contains("Clear site data in browser settings"));
        assert!(status.contains("Active requests cancelled: 2."));
        assert!(status.contains("server-side effect is unknown"));
        assert!(status.ends_with(super::WATCH_CLEANUP_PENDING));
    }

    #[test]
    fn a_cancelled_browser_request_releases_its_shared_action_slot() {
        let app = Rc::new(RefCell::new(App::new(Vec::new())));
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
        runtime.book.borrow_mut().enabled = true;
        {
            let mut book = runtime.book.borrow_mut();
            let ticket = book
                .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
                .expect("a browser action starts");
            let shared = app
                .borrow_mut()
                .begin_request(RequestKind::Action, RequestAccess::Mutating);
            assert!(book.attach_shared(&ticket, shared));
        }
        let read = app
            .borrow_mut()
            .begin_request(RequestKind::Fleet, RequestAccess::ReadOnly);
        assert!(app.borrow().mutation_in_flight());
        let (cancelled, _) = runtime.cancel_forgotten_requests();
        runtime.finish_cancelled_requests(cancelled);

        let mut app = app.borrow_mut();
        assert!(!app.mutation_in_flight());
        assert!(
            app.accepts_request(&read),
            "unrelated app read remains valid"
        );
        assert!(app.finish_request(&read, RequestCompletion::Unchanged));
        assert!(!app.requests_busy());
    }

    #[test]
    fn replace_source_finishes_cancelled_tickets_and_requeues_revokes() {
        let app = Rc::new(RefCell::new(App::new(Vec::new())));
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
        runtime.book.borrow_mut().enabled = true;
        {
            let mut book = runtime.book.borrow_mut();
            let mut ticket = book
                .begin(&app.borrow(), RequestSlot::Action, RequestAccess::Mutating)
                .expect("action starts");
            ticket.approved_plan_token = Some("approved-tok".to_owned());
            let shared = app
                .borrow_mut()
                .begin_request(RequestKind::Action, RequestAccess::Mutating);
            assert!(book.attach_shared(&ticket, shared));
        }
        *runtime.in_flight_revoke.borrow_mut() = Some(super::InFlightRevoke {
            ticket_id: 99,
            token: "in-flight-tok".to_owned(),
        });

        runtime.replace_source(None);
        assert!(!app.borrow().busy);
        assert!(!app.borrow().mutation_in_flight());
        assert_eq!(
            runtime.queued_revokes.borrow().front().map(String::as_str),
            Some("in-flight-tok")
        );
        assert!(
            runtime
                .queued_revokes
                .borrow()
                .contains(&"approved-tok".to_owned())
        );

        runtime.queued_revokes.borrow_mut().clear();
        for i in 0..super::MAX_QUEUED_REVOKES {
            runtime
                .queued_revokes
                .borrow_mut()
                .push_back(format!("q-{i}"));
        }
        *runtime.in_flight_revoke.borrow_mut() = Some(super::InFlightRevoke {
            ticket_id: 100,
            token: "overflow-tok".to_owned(),
        });
        runtime.replace_source(None);
        assert!(runtime.revoke_queue_dropped.get());
        assert_eq!(app.borrow().status, super::REVOKE_QUEUE_DROPPED);
    }
}
