//! The cockpit's browser tests: storage, the token, keys, frames and answers.

use super::executor::RefreshMode;
use super::{
    BROWSER_MANIFEST, EffectContext, MAX_QUEUED_REVOKES, NO_TOKEN_STATUS, PENDING_TOKEN_ATTRIBUTE,
    REVOKE_QUEUE_DROPPED, RequestSlot, TOKEN_KEY, WATCH_CLEANUP_PENDING, WATCH_CONTROL_ATTRIBUTE,
};
use crate::execute::BrowserAnswer;
use crate::executor::EffectExecutor;
use crate::frame::{EINK_REPAINT_MS, EinkThrottle, FramePacing};
use crate::page::THEME_KEY;
use crate::plans::{
    PendingPlan, PendingPlans, answer_plan_token, held_plan_tokens, pending_has_token,
};
use crate::requests::{RequestTicket, SelectionSnapshot, shared_request_kind};
use crate::{absorb, execute, executor_tests, frame, keys, page};
use futures::channel::oneshot;
use ratzilla::event::{KeyCode, KeyEvent};
use ratzilla::ratatui::Terminal;
use ratzilla::ratatui::backend::TestBackend;
use spacedeck::contract::Summary;
use spacedeck::inventory::Theme;
use spacedeck::job::JobStatus;
use spacedeck::session::Backend;
use spacedeck::telemetry::{GpuSample, HostSample};
use spacedeck_tui::adapter::Freshness;
use spacedeck_tui::app::{Face, Overlay};
use spacedeck_tui::ops::{
    AlreadySubmitted, CancelAnswer, CancelRequest, CannedOps, GangWatchSnapshot, Gated, JobListing,
    JobRow, Listing, LogChunk, OpsError, OpsFuture, Plan, ResumeAnswer, ResumeLivenessError,
    ResumePreview, ResumeRequest, RunAnswer, RunRow, SubmitAnswer, SubmitRequest, SyncRow, Trends,
    WakeAnswer, WakeRequest, WatchControlId, WatchControlRequest, WatchLifecycle, WatchStartAnswer,
    WatchStartRequest, WatchStarted, WatchStopped,
};
use spacedeck_tui::{App, Effect, FleetOps, Key, RequestAccess, View, app, ops, view};
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use wasm_bindgen::JsCast as _;
use wasm_bindgen::closure::Closure;
use wasm_bindgen_futures::JsFuture;
use wasm_bindgen_futures::js_sys::Promise;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use web_sys::{
    Event, EventTarget, HtmlElement, HtmlTextAreaElement, KeyboardEvent, KeyboardEventInit, Storage,
};

mod plans;
mod remote_timeout;

wasm_bindgen_test_configure!(run_in_browser);

#[wasm_bindgen::prelude::wasm_bindgen(inline_js = r#"
        export function captureStorageSetItemDescriptor(storage) {
            const prototype = Object.getPrototypeOf(storage);
            return {
                prototype,
                descriptor: Object.getOwnPropertyDescriptor(prototype, "setItem") ?? null,
            };
        }

        export function failTokenStorageSetItem(storage) {
            const prototype = Object.getPrototypeOf(storage);
            const original = Object.getOwnPropertyDescriptor(prototype, "setItem").value;
            const state = { tokenWriteAttempts: 0 };
            const descriptor = Object.getOwnPropertyDescriptor(prototype, "setItem");
            Object.defineProperty(prototype, "setItem", {
                ...descriptor,
                value: function (key, value) {
                    if (this === storage && key === "spacedeck.token") {
                        state.tokenWriteAttempts += 1;
                        throw new DOMException("storage write refused", "QuotaExceededError");
                    }
                    return original.call(this, key, value);
                },
            });
            return state;
        }

        export function tokenStorageWriteAttempts(state) {
            return state.tokenWriteAttempts;
        }

        export function restoreStorageSetItemDescriptor(storage, descriptor) {
            if (Object.getPrototypeOf(storage) !== descriptor.prototype) {
                return false;
            }
            if (descriptor.descriptor === null) {
                return Reflect.deleteProperty(descriptor.prototype, "setItem");
            }
            Object.defineProperty(descriptor.prototype, "setItem", descriptor.descriptor);
            return true;
        }
    "#)]
extern "C" {
    #[wasm_bindgen::prelude::wasm_bindgen(js_name = captureStorageSetItemDescriptor)]
    fn capture_storage_set_item_descriptor(
        storage: &wasm_bindgen::JsValue,
    ) -> wasm_bindgen::JsValue;
    #[wasm_bindgen::prelude::wasm_bindgen(js_name = failTokenStorageSetItem)]
    fn fail_token_storage_set_item(storage: &wasm_bindgen::JsValue) -> wasm_bindgen::JsValue;
    #[wasm_bindgen::prelude::wasm_bindgen(js_name = tokenStorageWriteAttempts)]
    fn token_storage_write_attempts(state: &wasm_bindgen::JsValue) -> u32;
    #[wasm_bindgen::prelude::wasm_bindgen(js_name = restoreStorageSetItemDescriptor)]
    fn restore_storage_set_item_descriptor(
        storage: &wasm_bindgen::JsValue,
        descriptor: &wasm_bindgen::JsValue,
    ) -> bool;
}

struct LocalStorageSnapshot {
    storage: Storage,
    entries: Vec<(String, String)>,
}

impl LocalStorageSnapshot {
    fn capture(storage: &Storage) -> Self {
        let mut entries = Vec::new();
        for index in 0..storage.length().expect("storage length is readable") {
            let Some(key) = storage.key(index).expect("storage key is readable") else {
                continue;
            };
            if let Some(value) = storage.get_item(&key).expect("storage value is readable") {
                entries.push((key, value));
            }
        }
        Self {
            storage: storage.clone(),
            entries,
        }
    }
}

impl Drop for LocalStorageSnapshot {
    fn drop(&mut self) {
        let _ = self.storage.clear();
        for (key, value) in &self.entries {
            let _ = self.storage.set_item(key, value);
        }
    }
}

struct TokenStorageWriteOverride {
    storage: wasm_bindgen::JsValue,
    descriptor: wasm_bindgen::JsValue,
    state: wasm_bindgen::JsValue,
    active: bool,
}

impl TokenStorageWriteOverride {
    fn install(storage: &Storage) -> Self {
        let storage: wasm_bindgen::JsValue = storage.clone().into();
        let descriptor = capture_storage_set_item_descriptor(&storage);
        let state = fail_token_storage_set_item(&storage);
        Self {
            storage,
            descriptor,
            state,
            active: true,
        }
    }

    fn token_write_attempts(&self) -> u32 {
        token_storage_write_attempts(&self.state)
    }

    fn restore(&mut self) {
        if self.active {
            assert!(restore_storage_set_item_descriptor(
                &self.storage,
                &self.descriptor
            ));
            self.active = false;
        }
    }
}

impl Drop for TokenStorageWriteOverride {
    fn drop(&mut self) {
        if self.active {
            let _ = restore_storage_set_item_descriptor(&self.storage, &self.descriptor);
        }
    }
}

/// The page's storage, cleared: every test below starts from a page that
/// has never been visited.
fn fresh_storage() -> Storage {
    let storage = web_sys::window()
        .expect("a window")
        .local_storage()
        .expect("storage is reachable")
        .expect("storage is enabled");
    storage.clear().expect("a storage that can be cleared");
    storage
}

/// Puts a query string on the page without navigating away from it.
fn set_query(query: &str) {
    let window = web_sys::window().expect("a window");
    let path = window.location().pathname().unwrap_or_else(|_| "/".into());
    window
        .history()
        .expect("history")
        .replace_state_with_url(
            &wasm_bindgen::JsValue::NULL,
            "",
            Some(&format!("{path}{query}")),
        )
        .expect("a same-origin URL");
}

#[wasm_bindgen_test]
fn a_query_string_is_read_by_key_and_not_by_prefix() {
    assert_eq!(page::query_value("?token=abc", "token"), Some("abc"));
    assert_eq!(page::query_value("token=abc", "token"), Some("abc"));
    assert_eq!(
        page::query_value("?theme=eink&token=abc", "token"),
        Some("abc")
    );
    assert_eq!(
        page::query_value("?theme=eink&token=abc", "theme"),
        Some("eink")
    );
    assert_eq!(page::query_value("?theme=", "theme"), Some(""));
    // A key that is a prefix of the one asked for is not it, and neither is
    // one that only appears inside a value.
    assert_eq!(page::query_value("?tokenish=abc", "token"), None);
    assert_eq!(page::query_value("?next=/?token=abc", "token"), None);
    assert_eq!(page::query_value("", "token"), None);
}

/// An executor with no server behind it, over a fresh `App`.
fn tokenless_runtime() -> (Rc<RefCell<App>>, super::EffectExecutor) {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    let app = Rc::new(RefCell::new(initial));
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
    (app, runtime)
}

fn browser_job(id: &str) -> JobRow {
    JobRow {
        id: id.to_owned(),
        run_id: None,
        host: "worker-1".to_owned(),
        tag: None,
        manifest: Some("sweep".to_owned()),
        gang: None,
        status: JobStatus::Running,
        liveness_error: Some("process_group_liveness_unknown".to_owned()),
    }
}

fn jobs_runtime(source: &Rc<RecordingOps>) -> (Rc<RefCell<App>>, EffectExecutor) {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Jobs;
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = Rc::<RecordingOps>::clone(source);
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    (app, runtime)
}

async fn refresh_jobs(runtime: &EffectExecutor) {
    let completed = runtime.watch_test_completion();
    runtime.dispatch(Effect::RefreshJobs);
    completed.await.expect("jobs request completes");
}

async fn refresh_fleet(runtime: &EffectExecutor) {
    let completed = runtime.watch_test_completion();
    runtime.dispatch(Effect::RefreshFleet);
    completed.await.expect("fleet request completes");
}

fn assert_token_storage_warning(app: &App) {
    let status = app.status.to_lowercase();
    assert!(
        status.contains("storage") && status.contains("reload"),
        "accepted token persistence failure must explain that reload will lose it: {}",
        app.status
    );
    for width in [110, 40] {
        let frame = browser_frame_at(app, width, 20);
        let normalized = frame
            .to_lowercase()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            normalized.contains("browser storage")
                && normalized.contains("usable on this page")
                && normalized.contains("lost on reload"),
            "{width}x20 rendered status must explain storage failure and reload loss:\n{frame}"
        );
        for token in [
            "accepted-token",
            "old-stored-token-bytes",
            "replacement-token",
            "second-accepted-token",
        ] {
            assert!(
                !frame.contains(token),
                "{width}x20 frame must not expose token bytes ({token}):\n{frame}"
            );
        }
        wasm_bindgen_test::console_log!("token storage warning {width}x20 frame:\n{frame}");
    }
}

fn stored_browser_token(storage: &Storage) -> Option<String> {
    storage.get_item(TOKEN_KEY).expect("storage reads work")
}

fn browser_frame_at(app: &App, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("test terminal");
    terminal
        .draw(|frame| view::draw(frame, app))
        .expect("test frame");
    let buffer = terminal.backend().buffer().clone();
    (0..buffer.area.height)
        .map(|y| {
            (0..buffer.area.width)
                .map(|x| buffer[(x, y)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn browser_frame(app: &App) -> String {
    browser_frame_at(app, 110, 20)
}

#[derive(Clone)]
struct RecordingOps {
    canned: CannedOps,
    revoked: Rc<RefCell<Vec<String>>>,
    revoke_error: Option<String>,
    stopped: Rc<RefCell<Vec<WatchControlRequest>>>,
    stop_error: Rc<Cell<bool>>,
    stop_detached: Rc<Cell<bool>>,
    stop_release: Rc<RefCell<Option<oneshot::Receiver<()>>>>,
    starts: Rc<RefCell<Vec<WatchStartRequest>>>,
    start_release: Rc<RefCell<Option<oneshot::Receiver<()>>>>,
    start_snapshot: Rc<RefCell<Option<GangWatchSnapshot>>>,
    resumes: Rc<RefCell<Vec<ResumeRequest>>>,
    resume_fails: Rc<Cell<bool>>,
    revoke_transient_failures: Rc<Cell<usize>>,
    fleet_calls: Rc<Cell<usize>>,
    fleet_release: Rc<RefCell<Option<oneshot::Receiver<()>>>>,
    fleet_started: Rc<RefCell<Option<oneshot::Sender<()>>>>,
    jobs_result: Rc<RefCell<Option<Result<JobListing, OpsError>>>>,
    jobs_calls: Rc<Cell<usize>>,
    jobs_release: Rc<RefCell<Option<oneshot::Receiver<()>>>>,
    jobs_started: Rc<RefCell<Option<oneshot::Sender<()>>>>,
}

impl RecordingOps {
    fn new(revoke_error: Option<&str>) -> (Rc<Self>, Rc<RefCell<Vec<String>>>) {
        let revoked = Rc::new(RefCell::new(Vec::new()));
        let stopped = Rc::new(RefCell::new(Vec::new()));
        let resumes = Rc::new(RefCell::new(Vec::new()));
        let canned = CannedOps {
            plans_wakes: false,
            ..CannedOps::default()
        };
        (
            Rc::new(Self {
                canned,
                revoked: Rc::clone(&revoked),
                revoke_error: revoke_error.map(str::to_owned),
                stopped,
                stop_error: Rc::new(Cell::new(false)),
                stop_detached: Rc::new(Cell::new(false)),
                stop_release: Rc::new(RefCell::new(None)),
                starts: Rc::new(RefCell::new(Vec::new())),
                start_release: Rc::new(RefCell::new(None)),
                start_snapshot: Rc::new(RefCell::new(None)),
                resumes,
                resume_fails: Rc::new(Cell::new(false)),
                revoke_transient_failures: Rc::new(Cell::new(0)),
                fleet_calls: Rc::new(Cell::new(0)),
                fleet_release: Rc::new(RefCell::new(None)),
                fleet_started: Rc::new(RefCell::new(None)),
                jobs_result: Rc::new(RefCell::new(None)),
                jobs_calls: Rc::new(Cell::new(0)),
                jobs_release: Rc::new(RefCell::new(None)),
                jobs_started: Rc::new(RefCell::new(None)),
            }),
            revoked,
        )
    }

    fn watch_next_fleet_call(&self) -> oneshot::Receiver<()> {
        let (sender, receiver) = oneshot::channel();
        *self.fleet_started.borrow_mut() = Some(sender);
        receiver
    }
}

impl FleetOps for RecordingOps {
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
        let calls = Rc::clone(&self.fleet_calls);
        let started = self.fleet_started.borrow_mut().take();
        let release = self.fleet_release.borrow_mut().take();
        let canned = &self.canned;
        Box::pin(async move {
            calls.set(calls.get().saturating_add(1));
            if let Some(started) = started {
                let _ = started.send(());
            }
            if let Some(release) = release {
                let _ = release.await;
            }
            canned.fleet().await
        })
    }

    fn jobs(&self, all: bool) -> OpsFuture<'_, Result<ops::Listing<ops::JobRow>, OpsError>> {
        self.canned.jobs(all)
    }

    fn jobs_with_diagnostics(&self, all: bool) -> OpsFuture<'_, Result<JobListing, OpsError>> {
        let result = self.jobs_result.borrow_mut().take();
        let calls = Rc::clone(&self.jobs_calls);
        let started = self.jobs_started.borrow_mut().take();
        let release = self.jobs_release.borrow_mut().take();
        let canned = &self.canned;
        Box::pin(async move {
            calls.set(calls.get().saturating_add(1));
            if let Some(started) = started {
                let _ = started.send(());
            }
            if let Some(release) = release {
                let _ = release.await;
            }
            match result {
                Some(result) => result,
                None => canned.jobs_with_diagnostics(all).await,
            }
        })
    }

    forward_to_canned!(logs);

    fn sync_profiles(&self) -> Vec<SyncRow> {
        self.canned.sync_profiles()
    }

    forward_to_canned!(run);

    forward_to_canned!(cancel);

    fn ssh_target(&self, host: &str) -> Option<String> {
        self.canned.ssh_target(host)
    }

    fn resume<'a>(
        &'a self,
        request: &'a ResumeRequest,
    ) -> OpsFuture<'a, Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>> {
        let request = request.clone();
        let resumes = Rc::clone(&self.resumes);
        let fails = self.resume_fails.get();
        Box::pin(async move {
            resumes.borrow_mut().push(request.clone());
            if fails && !request.plan_only {
                return Err(OpsError::refused("resume failed"));
            }
            if request.plan_only {
                let mut request = request;
                request.run_id.get_or_insert_with(|| "a".repeat(64));
                Ok(Gated::Plan(Plan {
                    token: "resume-plan".to_owned(),
                    expires_at: u64::MAX,
                    action: "resume".to_owned(),
                    summary: "resume narrowed manifest\nLiveness uncertain for retained \
                        job(s):\n  sd-01JQZ000000000000000000000 on work-1: \
                        process_group_liveness_unknown"
                        .to_owned(),
                    hosts: vec!["work-1".to_owned()],
                    next_step: "press y".to_owned(),
                    jobs: None,
                    run_id: request.run_id.clone(),
                    request,
                }))
            } else {
                Ok(Gated::Completed(ResumeAnswer::Preview(ResumePreview {
                    schema: "spacedeck/v1".to_owned(),
                    ok: true,
                    manifest_id: request.manifest_id,
                    run_id: request.run_id.clone(),
                    found_on: "work-1".to_owned(),
                    total: 1,
                    already_placed: 1,
                    remaining: 0,
                    placed_now: 0,
                    unread_excluded: Vec::new(),
                    liveness_errors: vec![ResumeLivenessError {
                        host: "work-1".to_owned(),
                        job_id: "sd-01JQZ000000000000000000000".to_owned(),
                        liveness_error: "process_group_liveness_unknown".to_owned(),
                    }],
                })))
            }
        })
    }

    fn wake<'a>(&'a self, request: &'a WakeRequest) -> OpsFuture<'a, Result<WakeAnswer, OpsError>> {
        self.canned.wake(request)
    }

    fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let token = token.to_owned();
        let revoked = Rc::clone(&self.revoked);
        let error = self.revoke_error.clone();
        let transient = Rc::clone(&self.revoke_transient_failures);
        Box::pin(async move {
            revoked.borrow_mut().push(token.clone());
            if transient.get() > 0 {
                transient.set(transient.get() - 1);
                return Err(OpsError::transport("server unreachable", true));
            }
            match error {
                Some(error) => Err(OpsError::refused(error)),
                None => Ok(format!("revoked {token}")),
            }
        })
    }

    fn watch_start<'a>(
        &'a self,
        request: &'a WatchStartRequest,
    ) -> OpsFuture<'a, Result<WatchStartAnswer, OpsError>> {
        Box::pin(async move {
            self.starts.borrow_mut().push(request.clone());
            if request.plan_only {
                return Ok(WatchStartAnswer::Planned {
                    plan_token: "watch-plan".to_owned(),
                    expires_at: u64::MAX,
                    summary: "start a watch".to_owned(),
                    request: request.clone(),
                });
            }
            let release = self.start_release.borrow_mut().take();
            if let Some(release) = release {
                let _ = release.await;
            }
            Ok(WatchStartAnswer::Started(WatchStarted {
                operation_id: "late-watch".to_owned(),
                kind: request.spec.kind(),
                lifecycle: WatchLifecycle::Running,
                summary: "watch started".to_owned(),
                snapshot: self.start_snapshot.borrow().clone(),
                lease_secs: 30,
            }))
        })
    }

    fn watch_stop<'a>(
        &'a self,
        request: &'a WatchControlRequest,
    ) -> OpsFuture<'a, Result<WatchStopped, OpsError>> {
        let request = request.clone();
        let stopped = Rc::clone(&self.stopped);
        Box::pin(async move {
            stopped.borrow_mut().push(request.clone());
            let release = self.stop_release.borrow_mut().take();
            if let Some(release) = release {
                let _ = release.await;
            }
            if self.stop_error.get() {
                return Err(OpsError::refused("cleanup failed"));
            }
            let detached = self.stop_detached.get();
            Ok(WatchStopped {
                operation_id: request.operation_id,
                lifecycle: if detached {
                    WatchLifecycle::Detached
                } else {
                    WatchLifecycle::Cancelled
                },
                detached,
                summary: "watch stopped".to_owned(),
            })
        })
    }
}

#[wasm_bindgen_test]
fn a_token_in_the_url_is_kept_only_once_the_server_accepts_it() {
    let storage = fresh_storage();
    set_query("?token=correct-horse");

    let credentials = page::page_credentials();
    assert!(!credentials.base.is_empty(), "the page has an origin");
    assert_eq!(credentials.token, "correct-horse");
    assert!(credentials.unsaved);
    let search = web_sys::window()
        .expect("a window")
        .location()
        .search()
        .unwrap_or_default();
    assert!(
        search.is_empty(),
        "a bearer token must not be left in the address bar, where it \
         reaches history, screenshots and the next referrer: {search}"
    );
    assert_eq!(
        storage.get_item(TOKEN_KEY).unwrap(),
        None,
        "a token nobody has accepted yet is not kept"
    );

    let (_, runtime) = tokenless_runtime();
    *runtime.unsaved_token.borrow_mut() = Some(credentials.token.clone());
    // A refusal proves nothing: a wrong token stored here was replayed on
    // every reload until somebody found "Forget token".
    assert!(
        runtime
            .settle_unsaved_token(&BrowserAnswer::Fleet(
                Err(OpsError::refused("the server refused this token",)),
                Trends::default(),
            ))
            .is_none()
    );
    assert_eq!(storage.get_item(TOKEN_KEY).unwrap(), None);
    assert!(
        runtime
            .settle_unsaved_token(&BrowserAnswer::Fleet(Ok(Vec::new()), Trends::default(),))
            .is_none()
    );
    assert_eq!(
        storage.get_item(TOKEN_KEY).unwrap().as_deref(),
        Some("correct-horse"),
        "an accepted token is kept for the next visit"
    );

    // The second visit, with nothing in the URL, is served from storage.
    let again = page::page_credentials();
    assert_eq!(again.token, "correct-horse");
    assert!(!again.unsaved);
}

#[wasm_bindgen_test]
async fn accepted_token_survives_storage_write_failure_for_this_page_and_reports_reload_loss() {
    let window = web_sys::window().expect("a browser window");
    let storage = window
        .local_storage()
        .expect("localStorage access succeeds")
        .expect("localStorage exists");
    let _storage_snapshot = LocalStorageSnapshot::capture(&storage);
    storage
        .set_item(TOKEN_KEY, "old-stored-token-bytes")
        .expect("the old token can be stored before failure injection");
    let mut storage_override = TokenStorageWriteOverride::install(&storage);
    let (source, _) = RecordingOps::new(None);
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    let app = Rc::new(RefCell::new(initial));
    let ops: Rc<dyn FleetOps> = source;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    *runtime.unsaved_token.borrow_mut() = Some("accepted-token".to_owned());
    *runtime.base.borrow_mut() = page::page_credentials().base;

    assert_eq!(
        stored_browser_token(&storage).as_deref(),
        Some("old-stored-token-bytes")
    );
    assert!(super::browser_storage_problem().is_none());

    refresh_fleet(&runtime).await;

    let token_write_attempts = storage_override.token_write_attempts();
    storage_override.restore();
    assert_eq!(token_write_attempts, 1, "token write interceptor hit count");
    assert_eq!(
        stored_browser_token(&storage).as_deref(),
        Some("old-stored-token-bytes")
    );
    assert!(runtime.unsaved_token.borrow().is_none());
    assert!(runtime.saved_token.borrow().as_str() == "accepted-token");
    assert!(runtime.current_http().is_some());
    assert_token_storage_warning(&app.borrow());

    refresh_fleet(&runtime).await;
    assert_token_storage_warning(&app.borrow());

    let completed = runtime.watch_test_completion();
    runtime.dispatch(Effect::RefreshJobs);
    completed.await.expect("successful jobs response completes");
    assert_token_storage_warning(&app.borrow());

    *runtime.unsaved_token.borrow_mut() = Some("replacement-token".to_owned());
    refresh_fleet(&runtime).await;
    assert_eq!(
        stored_browser_token(&storage).as_deref(),
        Some("replacement-token"),
        "a later accepted token is persisted after storage recovers"
    );
    assert!(
        !app.borrow()
            .status
            .contains("browser storage could not save the accepted token"),
        "successful persistence clears the obsolete warning"
    );

    storage_override = TokenStorageWriteOverride::install(&storage);
    *runtime.unsaved_token.borrow_mut() = Some("second-accepted-token".to_owned());
    refresh_fleet(&runtime).await;
    let token_write_attempts = storage_override.token_write_attempts();
    storage_override.restore();
    assert_eq!(
        token_write_attempts, 1,
        "second token write interceptor hit count"
    );
    assert_eq!(
        stored_browser_token(&storage).as_deref(),
        Some("replacement-token"),
        "a refused replacement write leaves the prior stored bytes intact"
    );
    assert_token_storage_warning(&app.borrow());

    runtime.forget_token();
    assert_eq!(
        stored_browser_token(&storage),
        None,
        "forget-token clears the previously stored token bytes"
    );
    assert!(
        !app.borrow()
            .status
            .contains("browser storage could not save the accepted token"),
        "forget-token clears the stale persistence warning"
    );
}

#[wasm_bindgen_test]
fn a_handed_over_token_is_read_by_exactly_one_load() {
    let storage = fresh_storage();
    set_query("");
    let root = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document")
        .document_element()
        .expect("a root element");
    root.set_attribute(PENDING_TOKEN_ATTRIBUTE, "typed-token")
        .expect("the page's hand-off");

    let credentials = page::page_credentials();
    assert_eq!(credentials.token, "typed-token");
    assert!(credentials.unsaved);
    assert_eq!(root.get_attribute(PENDING_TOKEN_ATTRIBUTE), None);
    assert_eq!(storage.get_item(TOKEN_KEY).unwrap(), None);
    assert!(page::page_credentials().token.is_empty());
}

#[wasm_bindgen_test]
fn without_a_token_the_status_keeps_naming_the_token_field() {
    let (app, runtime) = tokenless_runtime();
    let status = super::initial_status(false, None).expect("a first-visit sentence");
    assert_eq!(status, NO_TOKEN_STATUS);
    assert!(status.contains("Browser controls"), "{status}");
    app.borrow_mut().status = status;
    // Two refresh ticks and a keypress that wants the server: the sentence
    // used to become a pointer to a login control that does not exist.
    runtime.refresh_due(RefreshMode::IfDue);
    runtime.refresh_due(RefreshMode::Force);
    runtime.key(Key::Char('r'));
    let app = app.borrow();
    assert_eq!(app.status, NO_TOKEN_STATUS);
    assert_eq!(
        app.refresh_deadline_ms, None,
        "no refresh countdown for a refresh that cannot happen"
    );
}

/// Lets spawned browser futures run to completion.
async fn settle() {
    let promise = Promise::new(&mut |resolve, _| {
        web_sys::window()
            .expect("a window")
            .set_timeout_with_callback_and_timeout_and_arguments_0(&resolve, 50)
            .expect("a timer");
    });
    JsFuture::from(promise).await.expect("the timer fires");
}

async fn drain_microtasks() {
    JsFuture::from(Promise::resolve(&wasm_bindgen::JsValue::UNDEFINED))
        .await
        .expect("the resolved promise completes");
}

#[wasm_bindgen_test]
async fn the_config_view_is_not_busy_after_its_reads_answer() {
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    runtime.dispatch(Effect::RefreshFleet);
    runtime.key(Key::Char('7'));
    settle().await;
    runtime.refresh_due(RefreshMode::Force);
    settle().await;
    let app = app.borrow();
    assert_eq!(app.view, spacedeck_tui::View::Config);
    assert!(!app.requests_busy(), "status: {:?}", app.status);
}

#[wasm_bindgen_test]
async fn hidden_refresh_completion_waits_for_one_visible_recovery() {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    let app = Rc::new(RefCell::new(initial));
    let (ops, _) = RecordingOps::new(None);
    let (release, held) = oneshot::channel();
    *ops.fleet_release.borrow_mut() = Some(held);
    let runtime = super::EffectExecutor::new(
        Rc::clone(&app),
        Rc::new(RefCell::new(Some(Rc::clone(&ops) as Rc<dyn FleetOps>))),
    );

    let started = ops.watch_next_fleet_call();
    runtime.dispatch(Effect::RefreshFleet);
    started.await.expect("the initial read starts");
    assert_eq!(ops.fleet_calls.get(), 1, "the initial read is held");

    runtime.visibility_changed_at(true, Some(10_000));
    for now in [10_000, 15_000, 20_000] {
        runtime.refresh_due_at(RefreshMode::IfDue, Some(now));
    }
    assert_eq!(ops.fleet_calls.get(), 1, "hidden ticks start no reads");

    let completed = runtime.watch_test_completion();
    release.send(()).expect("release the held read");
    completed.await.expect("the held read completes");
    drain_microtasks().await;
    assert_eq!(
        ops.fleet_calls.get(),
        1,
        "completion while hidden must not launch deferred work"
    );

    for now in [25_000, 30_000] {
        runtime.refresh_due_at(RefreshMode::IfDue, Some(now));
    }
    assert_eq!(
        ops.fleet_calls.get(),
        1,
        "hidden ticks without an active request still start no reads"
    );

    let started = ops.watch_next_fleet_call();
    let completed = runtime.watch_test_completion();
    runtime.visibility_changed_at(false, Some(35_000));
    started.await.expect("visible recovery starts");
    completed.await.expect("visible recovery completes");
    drain_microtasks().await;
    assert_eq!(
        ops.fleet_calls.get(),
        2,
        "returning visible starts one current refresh"
    );
}

#[wasm_bindgen_test]
fn a_peek_is_re_read_on_repeek_and_not_on_the_log_follow_flag() {
    let (app, runtime) = tokenless_runtime();
    {
        let mut app = app.borrow_mut();
        app.view = spacedeck_tui::View::Sessions;
        app.show_detail("h1/work".to_owned(), Vec::new());
        app.last_peek = Some(("h1".to_owned(), "work".to_owned(), Backend::Tmux));
        app.follow = true;
        app.repeek = false;
    }
    assert_eq!(runtime.refresh_effect(), None, "a paused peek stays paused");
    {
        let mut app = app.borrow_mut();
        app.follow = false;
        app.repeek = true;
    }
    assert_eq!(
        runtime.refresh_effect(),
        Some(Effect::Peek {
            host: "h1".to_owned(),
            session: "work".to_owned(),
            backend: Backend::Tmux,
        })
    );
}

#[wasm_bindgen_test]
fn a_failed_listing_is_kept_against_its_view_and_a_listing_keeps_its_count() {
    let mut app = App::new(Vec::new());
    absorb::absorb_browser_answer(
        &mut app,
        &mut Freshness::default(),
        BrowserAnswer::Jobs(Err(OpsError::transport(
            "no host answered the jobs listing",
            true,
        ))),
    );
    assert_eq!(
        app.load_errors
            .get(&spacedeck_tui::View::Jobs)
            .map(String::as_str),
        Some("no host answered the jobs listing")
    );
    absorb::absorb_browser_answer(
        &mut app,
        &mut Freshness::default(),
        BrowserAnswer::Jobs(Ok(JobListing {
            listing: Listing {
                rows: Vec::new(),
                unreachable: 2,
            },
            unreachable_hosts: Vec::new(),
            retention_warnings: Vec::new(),
        })),
    );
    assert_eq!(app.jobs_unreachable, 2);
    assert!(!app.load_errors.contains_key(&spacedeck_tui::View::Jobs));
    absorb::absorb_browser_answer(
        &mut app,
        &mut Freshness::default(),
        BrowserAnswer::Fleet(
            Err(OpsError::transport("cannot reach", false)),
            Trends::default(),
        ),
    );
    assert!(app.load_errors.contains_key(&spacedeck_tui::View::Fleet));
}

/// The canned cancel and wake answers the terminal's absorb
/// test reads show the same status line and alarm here.
#[wasm_bindgen_test]
fn cancel_and_wake_answers_show_the_status_both_faces_share() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../spacedeck_tui/tests/fixtures/status_parity.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let answer = match (case.get("cancel"), case.get("wake")) {
            (Some(cancel), None) => BrowserAnswer::Cancel {
                result: Ok(ops::Gated::Completed(
                    serde_json::from_value(cancel.clone()).unwrap(),
                )),
            },
            (None, Some(wake)) => BrowserAnswer::Wake {
                result: Ok(ops::Gated::Completed(
                    serde_json::from_value(wake.clone()).unwrap(),
                )),
            },
            _ => panic!("{name}: a case holds exactly one of cancel or wake"),
        };
        let mut app = App::new(Vec::new());
        absorb::absorb_browser_answer(&mut app, &mut Freshness::default(), answer);
        assert_eq!(app.status, case["status"].as_str().unwrap(), "{name}");
        assert_eq!(app.alarm, case["alarm"].as_bool().unwrap(), "{name}");
    }
}

/// A refresh that fails after a good one says how old the rows
/// still on screen are, as the terminal does; one that never had a good
/// answer says only what failed.
#[wasm_bindgen_test]
fn a_failed_refresh_after_a_good_one_reports_the_age_of_the_rows_shown() {
    let mut app = App::new(Vec::new());
    let mut fresh = Freshness::default();
    let refused = || {
        BrowserAnswer::Jobs(Err(OpsError::transport(
            "no host answered the jobs listing",
            true,
        )))
    };
    absorb::absorb_browser_answer(&mut app, &mut fresh, refused());
    assert_eq!(app.status, "no host answered the jobs listing");
    absorb::absorb_browser_answer(
        &mut app,
        &mut fresh,
        BrowserAnswer::Jobs(Ok(JobListing {
            listing: Listing {
                rows: Vec::new(),
                unreachable: 0,
            },
            unreachable_hosts: Vec::new(),
            retention_warnings: Vec::new(),
        })),
    );
    absorb::absorb_browser_answer(&mut app, &mut fresh, refused());
    assert!(
        app.status
            .starts_with("no host answered the jobs listing — showing data from "),
        "{}",
        app.status
    );
    assert_eq!(
        app.load_errors
            .get(&spacedeck_tui::View::Jobs)
            .map(String::as_str),
        Some(app.status.as_str())
    );
}

#[wasm_bindgen_test]
async fn browser_jobs_refresh_preserves_retention_and_liveness_diagnostics() {
    let (source, _) = RecordingOps::new(None);
    let (app, runtime) = jobs_runtime(&source);
    *source.jobs_result.borrow_mut() = Some(Ok(JobListing {
        listing: Listing {
            rows: vec![browser_job("sd-readable")],
            unreachable: 2,
        },
        unreachable_hosts: Vec::new(),
        retention_warnings: vec!["retention-host".to_owned()],
    }));

    refresh_jobs(&runtime).await;

    {
        let app = app.borrow();
        assert_eq!(source.jobs_calls.get(), 1, "executor uses diagnostic API");
        let [job] = app.jobs.as_slice() else {
            panic!("expected 1 job, got {}", app.jobs.len());
        };
        assert_eq!(job.id, "sd-readable");
        assert_eq!(
            job.liveness_error.as_deref(),
            Some("process_group_liveness_unknown")
        );
        assert_eq!(app.jobs_unreachable, 2);
        assert_eq!(app.jobs_retention_warnings, ["retention-host"]);
        assert!(
            app.status.contains("2 host(s) unreachable"),
            "{}",
            app.status
        );
        assert!(!app.load_errors.contains_key(&View::Jobs));

        let frame = browser_frame(&app);
        assert!(
            frame.contains("retention warning: prune did not finish on retention-host"),
            "{frame}"
        );
        assert!(frame.contains("sd-readable"), "{frame}");
        assert!(frame.contains("2 host(s) unreachable"), "{frame}");
        assert!(frame.contains("process_group_liveness_unknown"), "{frame}");
    }

    *source.jobs_result.borrow_mut() =
        Some(Err(OpsError::transport("jobs backend unavailable", true)));
    refresh_jobs(&runtime).await;
    {
        let app = app.borrow();
        assert_eq!(app.jobs[0].id, "sd-readable", "failed refresh keeps rows");
        assert_eq!(app.jobs_unreachable, 2, "failed refresh keeps last count");
        assert_eq!(app.jobs_retention_warnings, ["retention-host"]);
        // With the age of the rows kept on screen, as the terminal says
        // it.
        let error = app
            .load_errors
            .get(&View::Jobs)
            .cloned()
            .unwrap_or_default();
        assert!(
            error.starts_with("jobs backend unavailable — showing data from "),
            "{error}"
        );
        let frame = browser_frame(&app);
        assert!(
            frame.contains("retention warning (stale; last successful listing)"),
            "{frame}"
        );
        assert!(frame.contains("sd-readable"), "{frame}");
    }

    *source.jobs_result.borrow_mut() = Some(Ok(JobListing {
        listing: Listing::complete(Vec::new()),
        unreachable_hosts: Vec::new(),
        retention_warnings: Vec::new(),
    }));
    refresh_jobs(&runtime).await;
    let app = app.borrow();
    assert!(app.jobs.is_empty());
    assert_eq!(app.jobs_unreachable, 0);
    assert!(
        app.jobs_retention_warnings.is_empty(),
        "success clears warnings"
    );
    assert!(!app.load_errors.contains_key(&View::Jobs));
    assert_eq!(source.jobs_calls.get(), 3);
}

#[wasm_bindgen_test]
async fn a_late_browser_jobs_reply_keeps_its_selection_fence() {
    let (source, _) = RecordingOps::new(None);
    let (app, runtime) = jobs_runtime(&source);
    *source.jobs_result.borrow_mut() = Some(Ok(JobListing {
        listing: Listing {
            rows: vec![browser_job("sd-too-late")],
            unreachable: 1,
        },
        unreachable_hosts: Vec::new(),
        retention_warnings: vec!["late-host".to_owned()],
    }));
    let (started, started_rx) = oneshot::channel();
    *source.jobs_started.borrow_mut() = Some(started);
    let (release, release_rx) = oneshot::channel();
    *source.jobs_release.borrow_mut() = Some(release_rx);

    let completed = runtime.watch_test_completion();
    runtime.dispatch(Effect::RefreshJobs);
    started_rx.await.expect("jobs request reached backend");
    "changed while loading".clone_into(&mut app.borrow_mut().filter);
    release.send(()).expect("release late jobs answer");
    completed.await.expect("fenced jobs request completes");

    let app = app.borrow();
    assert!(app.jobs.is_empty(), "late rows were refused");
    assert!(
        app.jobs_retention_warnings.is_empty(),
        "late warnings were refused"
    );
    assert_eq!(app.jobs_unreachable, 0);
    assert!(!app.jobs_loaded);
    assert!(
        !app.busy,
        "the stale request still releases its busy marker"
    );
}

#[wasm_bindgen_test]
fn a_host_that_did_not_run_reads_as_its_outcome_in_the_run_view() {
    use spacedeck::contract::{HostResult, HostStatus};
    let mut app = App::new(Vec::new());
    let mut down = HostResult::ok("down".to_owned(), 0, String::new(), 1);
    down.status = HostStatus::Unreachable;
    down.exit = None;
    down.error = Some("No route to host".to_owned());
    absorb::absorb_browser_answer(
        &mut app,
        &mut Freshness::default(),
        BrowserAnswer::Run {
            result: Ok(RunAnswer::Rows(vec![
                RunRow {
                    hosts: "up".to_owned(),
                    exit: Some(0),
                    output: String::new(),
                },
                RunRow {
                    hosts: "down".to_owned(),
                    exit: None,
                    output: String::new(),
                },
            ])),
            outcomes: vec![down],
            host_set: "up,down".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
        },
    );
    let down_row = app.run_results[1].clone();
    let outcome = app
        .row_outcome(&down_row)
        .expect("the unreachable row has an outcome");
    assert_eq!(outcome.status, HostStatus::Unreachable);
    assert_eq!(outcome.error.as_deref(), Some("No route to host"));
    assert!(app.row_outcome(&app.run_results[0].clone()).is_none());
    // The shared closing line, counting the host that did not run.
    assert!(
        app.status.contains("1 ok, 0 failed, 1 unreachable"),
        "{}",
        app.status
    );
    assert_eq!(app.failure.as_deref(), Some(app.status.as_str()));
}

#[wasm_bindgen_test]
fn scrolling_a_confirmation_keeps_its_plan_for_the_y_that_follows() {
    let (app, runtime) = tokenless_runtime();
    let selection = {
        let mut app = app.borrow_mut();
        app.show_confirmation(
            "wake 1 host(s): refused".to_owned(),
            Effect::Wake {
                host: "refused".to_owned(),
            },
            Some("plan-token".to_owned()),
            Some(u64::MAX),
            Some("wake".to_owned()),
        );
        app.observe_selection();
        SelectionSnapshot::from_app(&app)
    };
    let mut planned = WakeRequest::new("refused");
    planned.plan_token = Some("plan-token".to_owned());
    runtime.pending.borrow_mut().wake = Some(super::PendingPlan::Wake {
        request: planned,
        selection,
        expires_at: u64::MAX,
    });
    for key in [
        Key::Char('j'),
        Key::Down,
        Key::Char('d'),
        Key::Char('u'),
        Key::Up,
        Key::Char('k'),
    ] {
        runtime.key(key);
    }
    assert!(
        matches!(app.borrow().overlay, Overlay::Confirm { .. }),
        "scrolling keeps the confirmation open"
    );
    assert!(
        app.borrow().confirmation.is_some(),
        "and its token and expiry"
    );
    let current = SelectionSnapshot::from_app(&app.borrow());
    let request = super::wake_request(&runtime.pending, "refused".to_owned(), &current).unwrap();
    assert!(!request.plan_only, "{request:?}");
    assert_eq!(request.plan_token.as_deref(), Some("plan-token"));
}

/// A cancelable `keydown` from `target`, and whether it reached `probe`.
fn press(target: &EventTarget, key: &str, shift: bool, meta: bool) -> (KeyboardEvent, bool) {
    let init = KeyboardEventInit::new();
    init.set_key(key);
    init.set_shift_key(shift);
    init.set_meta_key(meta);
    init.set_bubbles(true);
    init.set_cancelable(true);
    let event = KeyboardEvent::new_with_keyboard_event_init_dict("keydown", &init)
        .expect("a keyboard event");
    let reached = Rc::new(Cell::new(false));
    let seen = Rc::clone(&reached);
    let listener = Closure::wrap(Box::new(move |_event: web_sys::Event| {
        seen.set(true);
    }) as Box<dyn FnMut(_)>);
    target
        .add_event_listener_with_callback("keydown", listener.as_ref().unchecked_ref())
        .expect("a target listener");
    target.dispatch_event(&event).expect("dispatch");
    target
        .remove_event_listener_with_callback("keydown", listener.as_ref().unchecked_ref())
        .expect("remove the target listener");
    (event, reached.get())
}

#[wasm_bindgen_test]
fn tab_stays_with_the_cockpit_and_a_meta_chord_is_not_its_letter() {
    super::install_key_guard().expect("the guard attaches");
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    let grid = document.create_element("div").expect("a grid");
    let panel = document.create_element("details").expect("a panel");
    panel.set_id("browser-controls");
    let field = document.create_element("input").expect("a field");
    panel.append_child(&field).expect("field in panel");
    let body = document.body().expect("a body");
    body.append_child(&grid).expect("grid");
    body.append_child(&panel).expect("panel");

    // Shift-Tab (and Tab) on the cockpit: the browser must not also move
    // focus, or two presses leave focus in the panel and the cockpit deaf.
    for shift in [true, false] {
        let (event, reached) = press(&grid, "Tab", shift, false);
        assert!(event.default_prevented(), "shift={shift}");
        assert!(reached, "the cockpit still sees Tab");
    }
    // Inside the panel, Tab walks the form.
    let (event, _) = press(&field, "Tab", false, false);
    assert!(!event.default_prevented());

    // Cmd-2 is the browser's chord, not view 2; plain 2 still arrives.
    let (_, reached) = press(&grid, "2", false, true);
    assert!(!reached, "a Meta chord reached the cockpit");
    let (event, reached) = press(&grid, "2", false, false);
    assert!(reached && !event.default_prevented());

    grid.remove();
    panel.remove();
}

#[wasm_bindgen_test]
fn r_on_sync_re_reads_profiles_that_failed_to_load() {
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    "good-token".clone_into(&mut runtime.saved_token.borrow_mut());
    "http://127.0.0.1:9".clone_into(&mut runtime.base.borrow_mut());
    {
        let mut app = app.borrow_mut();
        app.face = Face::Browser;
        app.view = spacedeck_tui::View::Sync;
        app.load_failed(
            spacedeck_tui::View::Sync,
            "could not read sync profiles: the server answered 503",
        );
    }
    runtime.key(Key::Char('r'));
    assert!(
        runtime
            .book
            .borrow()
            .active
            .contains_key(&RequestSlot::Profiles),
        "r asks for the profiles again; status: {}",
        app.borrow().status
    );
    assert!(!app.borrow().status.contains("nothing to re-read"));
}

#[wasm_bindgen_test]
async fn a_refused_pasted_token_gives_way_to_the_saved_one_and_a_refused_token_is_not_resent() {
    let refusing = || {
        Rc::new(CannedOps {
            failure: Some(spacedeck_tui::HttpOps::TOKEN_REFUSED.to_owned()),
            ..CannedOps::default()
        }) as Rc<dyn FleetOps>
    };

    // A pasted token over a good saved one.
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let runtime =
        super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(refusing()))));
    *runtime.unsaved_token.borrow_mut() = Some("pasted-bad".to_owned());
    "saved-good".clone_into(&mut runtime.saved_token.borrow_mut());
    "http://127.0.0.1:9".clone_into(&mut runtime.base.borrow_mut());
    runtime.token_refused();
    // Everything the refused token failed to read is asked again with
    // the saved one — the sync profiles above all, which are read once
    // and otherwise stay an empty list that looks like "none configured".
    {
        let book = runtime.book.borrow();
        assert!(
            book.active.contains_key(&RequestSlot::Profiles),
            "profiles re-read"
        );
        assert!(
            book.active.contains_key(&RequestSlot::Fleet),
            "fleet re-read"
        );
    }
    {
        let app = app.borrow();
        assert!(!app.status.contains("Forget"), "{}", app.status);
        assert!(
            app.status.contains("saved token is unchanged"),
            "{}",
            app.status
        );
    }
    assert!(runtime.ops.borrow().is_some(), "the saved token is in use");
    assert!(runtime.unsaved_token.borrow().is_none());

    // No saved token to fall back on: stop asking.
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let runtime =
        super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(refusing()))));
    *runtime.unsaved_token.borrow_mut() = Some("pasted-bad".to_owned());
    runtime.schedule_refresh_clock();
    runtime.dispatch(Effect::RefreshFleet);
    settle().await;
    let status = app.borrow().status.clone();
    assert!(!status.contains("Forget"), "{status}");
    assert!(status.contains("paste the right one"), "{status}");
    assert!(
        runtime.ops.borrow().is_none(),
        "a refused token is not sent again"
    );
    assert_eq!(app.borrow().refresh_deadline_ms, None);
    assert!(!app.borrow().requests_busy());
}

#[wasm_bindgen_test]
fn leaving_the_inline_manifest_field_keeps_the_toml_and_the_page_text() {
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    let wiped = Rc::new(Cell::new(false));
    let seen = Rc::clone(&wiped);
    let listener = Closure::wrap(Box::new(move |_event: web_sys::Event| {
        seen.set(true);
    }) as Box<dyn FnMut(_)>);
    document
        .add_event_listener_with_callback(
            "spacedeck-clear-private",
            listener.as_ref().unchecked_ref(),
        )
        .expect("a wipe listener");

    let (app, runtime) = tokenless_runtime();
    {
        let mut app = app.borrow_mut();
        app.overlay = Overlay::Submit;
        app.submit_text_mode = true;
    }
    runtime.key(Key::Char('i'));
    assert!(app.borrow().input.is_some(), "i opens the inline field");
    for key in [Key::Char('a'), Key::Char('q'), Key::Esc] {
        runtime.key(key);
    }
    {
        let app = app.borrow();
        assert!(app.input.is_none(), "Esc leaves the field");
        assert!(matches!(app.overlay, Overlay::Submit));
        assert_eq!(app.submit_text, "aq", "the typed TOML is kept");
    }
    assert!(
        !wiped.get(),
        "leaving the field must not wipe the page's text box"
    );

    // Esc with no field focused closes the modal, and that does wipe.
    runtime.key(Key::Esc);
    assert!(wiped.get(), "closing the modal clears private inputs");
    document
        .remove_event_listener_with_callback(
            "spacedeck-clear-private",
            listener.as_ref().unchecked_ref(),
        )
        .expect("remove the wipe listener");
}

#[wasm_bindgen_test]
fn q_in_a_browser_tab_says_how_to_leave() {
    let (app, runtime) = tokenless_runtime();
    runtime.key(Key::Char('q'));
    let app = app.borrow();
    assert_eq!(app.status, app::BROWSER_QUIT);
    assert_eq!(app.failure.as_deref(), Some(app::BROWSER_QUIT));
    assert!(!app.quit);
}

#[wasm_bindgen_test]
async fn an_unreachable_server_is_named_without_script_debug_text() {
    let ops = spacedeck_tui::HttpOps::try_new("http://127.0.0.1:9", "t").expect("a base URL");
    let error = ops
        .fleet()
        .await
        .expect_err("nothing listens on the discard port");
    assert!(
        error
            .message
            .starts_with("cannot reach the spacedeck server at http://127.0.0.1:9"),
        "{error}"
    );
    assert!(!error.message.contains("JsValue("), "{error}");
}

#[wasm_bindgen_test]
fn an_eink_frame_the_throttle_holds_back_leaves_the_screen_as_it_was() {
    use ratzilla::ratatui::backend::TestBackend;
    use ratzilla::ratatui::widgets::Paragraph;
    let mut terminal = Terminal::new(TestBackend::new(12, 1)).unwrap();
    let mut pacing = FramePacing {
        eink: Some(EinkThrottle::default()),
        last_draw: None,
    };
    let text = |label: &'static str| {
        move |frame: &mut ratzilla::ratatui::Frame| {
            frame.render_widget(Paragraph::new(label), frame.area());
        }
    };
    assert!(frame::paint(&mut terminal, &mut pacing, 0.0, false, false, text("fleet")).unwrap());
    // One animation frame later. Returning early from inside `draw` used
    // to hand the backend an empty frame, which blanked every cell.
    assert!(
        !frame::paint(
            &mut terminal,
            &mut pacing,
            16.0,
            false,
            false,
            text("other")
        )
        .unwrap()
    );
    terminal.backend().assert_buffer_lines(["fleet       "]);
    // A layout change paints at once; the next admitted frame paints too.
    assert!(
        frame::paint(
            &mut terminal,
            &mut pacing,
            32.0,
            true,
            false,
            text("resized")
        )
        .unwrap()
    );
    terminal.backend().assert_buffer_lines(["resized     "]);
    assert!(
        frame::paint(
            &mut terminal,
            &mut pacing,
            EINK_REPAINT_MS,
            false,
            false,
            text("later")
        )
        .unwrap()
    );
    terminal.backend().assert_buffer_lines(["later       "]);
    // A change the throttle holds back is not a reason to paint early:
    // the e-ink cadence is the same with or without one.
    assert!(
        !frame::paint(
            &mut terminal,
            &mut pacing,
            EINK_REPAINT_MS + 16.0,
            false,
            true,
            text("changed")
        )
        .unwrap()
    );
    terminal.backend().assert_buffer_lines(["later       "]);
}

#[wasm_bindgen_test]
fn taking_the_token_out_of_the_url_leaves_the_theme_in_it() {
    // A QR code onto an e-reader carries both, and the token convenience
    // used to rewrite the URL to the bare path — before the theme was
    // read from it.
    let _ = fresh_storage();
    set_query("?token=correct-horse&theme=eink");

    let token = page::page_credentials().token;
    assert_eq!(token, "correct-horse");
    let search = web_sys::window()
        .expect("a window")
        .location()
        .search()
        .unwrap_or_default();
    assert_eq!(search, "?theme=eink", "{search}");
    assert!(
        page::eink_requested(),
        "the theme survived the token being taken"
    );
}

#[wasm_bindgen_test]
fn a_token_with_an_encoded_space_arrives_with_the_space() {
    let _ = fresh_storage();
    set_query("?token=two%20words");
    assert_eq!(page::page_credentials().token, "two words");
    set_query("");
}

#[wasm_bindgen_test]
fn an_empty_token_parameter_is_scrubbed_too() {
    let _ = fresh_storage();
    set_query("?token=");
    assert!(page::page_credentials().token.is_empty());
    assert!(
        web_sys::window()
            .expect("a window")
            .location()
            .search()
            .unwrap_or_default()
            .is_empty()
    );
    set_query("");
}

#[wasm_bindgen_test]
fn available_browser_storage_is_reported_before_login() {
    let _ = fresh_storage();
    assert_eq!(super::browser_storage_problem(), None);
}

#[wasm_bindgen_test]
fn the_eink_theme_is_asked_for_once_and_remembered_until_it_is_cleared() {
    let storage = fresh_storage();
    set_query("");
    assert!(!page::eink_requested(), "a page nobody asked is not e-ink");

    set_query("?theme=eink");
    assert!(page::eink_requested());
    assert_eq!(
        storage.get_item(THEME_KEY).unwrap().as_deref(),
        Some("eink")
    );

    // Remembered without the parameter, which is the point of storing it.
    set_query("");
    assert!(page::eink_requested());

    // And reversible from the same place it was set.
    set_query("?theme=default");
    assert!(!page::eink_requested());
    assert_eq!(storage.get_item(THEME_KEY).unwrap(), None);
    set_query("");
    assert!(!page::eink_requested());
}

#[wasm_bindgen_test]
fn the_eink_throttle_lets_a_frame_through_every_two_seconds() {
    let mut throttle = EinkThrottle::default();
    // The first frame after the page loads: `performance.now()` is small
    // and the throttle has never painted, so it must not be held back by
    // its own zero.
    assert!(throttle.admits(0.0));
    assert!(!throttle.admits(1.0));
    assert!(!throttle.admits(EINK_REPAINT_MS - 1.0));
    assert!(throttle.admits(EINK_REPAINT_MS));
    // Sixty frames a second for a second: none of them paint.
    let start = EINK_REPAINT_MS;
    for frame in 1..=60 {
        assert!(!throttle.admits(start + f64::from(frame) * 1000.0 / 60.0));
    }
}

#[wasm_bindgen_test]
fn the_keys_the_cockpit_understands_are_the_terminal_build_s() {
    let key = |code| {
        keys::translate(&KeyEvent {
            code,
            ctrl: false,
            alt: false,
            shift: false,
        })
    };
    assert_eq!(key(KeyCode::Char('q')), Some(Key::Char('q')));
    assert_eq!(key(KeyCode::Enter), Some(Key::Enter));
    assert_eq!(key(KeyCode::Esc), Some(Key::Esc));
    assert_eq!(key(KeyCode::Tab), Some(Key::Tab));
    // A chord is not its letter (parity), but AltGr — reported
    // as Ctrl and Alt together — still types its character.
    let chord = |ctrl, alt| {
        keys::translate(&KeyEvent {
            code: KeyCode::Char('w'),
            ctrl,
            alt,
            shift: false,
        })
    };
    assert_eq!(chord(true, false), None);
    assert_eq!(chord(false, true), None);
    assert_eq!(chord(true, true), Some(Key::Char('w')));
    assert_eq!(
        keys::translate(&KeyEvent {
            code: KeyCode::Char('W'),
            ctrl: false,
            alt: false,
            shift: true,
        }),
        Some(Key::Char('W'))
    );
    // Shift-Tab arrives as Tab with `shift` set, and means back.
    assert_eq!(
        keys::translate(&KeyEvent {
            code: KeyCode::Tab,
            ctrl: false,
            alt: false,
            shift: true,
        }),
        Some(Key::BackTab)
    );
    assert_eq!(key(KeyCode::Backspace), Some(Key::Backspace));
    assert_eq!(key(KeyCode::Up), Some(Key::Up));
    assert_eq!(key(KeyCode::Down), Some(Key::Down));
    // Anything else is not passed on rather than passed on as something
    // else: the state machine must not receive a key nobody pressed.
    assert_eq!(key(KeyCode::Delete), None);
}

#[wasm_bindgen_test]
fn the_wall_clock_is_a_time_and_not_a_page_uptime() {
    let now = super::wall_clock_ms().expect("a browser has a performance clock");
    // 2026-01-01, comfortably after any release of this and comfortably
    // more than the milliseconds a page has been open.
    assert!(now > 1_767_225_600_000, "{now}");
}

#[wasm_bindgen_test]
fn watch_identity_requires_the_shell_generated_opaque_value() {
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    let root = document.document_element().expect("a document root");
    let attribute = "data-spacedeck-watch-control";
    let previous = root.get_attribute(attribute);

    root.set_attribute(attribute, "browser-watch-control")
        .expect("valid identity attribute");
    assert!(page::browser_watch_control_id().is_ok());

    root.set_attribute(attribute, "weak")
        .expect("weak identity attribute");
    assert!(
        page::browser_watch_control_id().is_err(),
        "the browser must refuse a predictable watch credential"
    );

    match previous {
        Some(previous) => root
            .set_attribute(attribute, &previous)
            .expect("restore the test page identity"),
        None => root
            .remove_attribute(attribute)
            .expect("remove the test page identity"),
    }
}

#[wasm_bindgen_test]
fn manifest_submission_reads_explicit_text_and_never_a_native_path() {
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    let textarea = document
        .create_element("textarea")
        .expect("a textarea element")
        .dyn_into::<HtmlTextAreaElement>()
        .expect("the textarea type");
    textarea.set_id("manifest-text");
    textarea.set_value("[job]\ncommand = [\"true\"]\n");
    document
        .body()
        .expect("a body")
        .append_child(&textarea)
        .expect("append textarea");

    assert_eq!(
        execute::browser_manifest("/server/private/manifest.toml", false).unwrap(),
        "[job]\ncommand = [\"true\"]\n"
    );
    textarea.remove();
}

#[wasm_bindgen_test]
async fn browser_executor_runs_effects_through_the_ops_seam() {
    let app = App::new(Vec::new());
    let selection = SelectionSnapshot::from_app(&app);
    let pending = Rc::new(RefCell::new(PendingPlans::default()));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let answer = execute::execute_effect(
        Rc::clone(&ops),
        Effect::Run {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
        },
        EffectContext {
            all: false,
            log_job: None,
            log_offset: 0,
            log_stderr: false,
            submit_drain: false,
            pending,
            selection,
        },
    )
    .await;
    let mut app = app;
    absorb::absorb_browser_answer(&mut app, &mut Freshness::default(), answer);
    assert_eq!(app.status, app::run_closing_line(&Summary::default(), 0));
}

#[wasm_bindgen_test]
fn clearing_private_inputs_emits_the_shell_wipe_event() {
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    let observed = Rc::new(Cell::new(false));
    let observed_by_listener = Rc::clone(&observed);
    let callback = Closure::wrap(Box::new(move |_event: web_sys::Event| {
        observed_by_listener.set(true);
    }) as Box<dyn FnMut(_)>);
    document
        .add_event_listener_with_callback(
            "spacedeck-clear-private",
            callback.as_ref().unchecked_ref(),
        )
        .expect("the document accepts the private-input listener");

    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    {
        let mut app = app.borrow_mut();
        "/private/work".clone_into(&mut app.run_cwd);
        "SECRET=value".clone_into(&mut app.run_env);
        "private manifest".clone_into(&mut app.submit_text);
        "private-token".clone_into(&mut app.submit_token);
    }
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
    runtime.clear_private_inputs();

    assert!(observed.get(), "the page shell must receive the wipe event");
    let app = app.borrow();
    assert!(app.run_cwd.is_empty());
    assert!(app.run_env.is_empty());
    assert!(app.submit_text.is_empty());
    assert!(app.submit_token.is_empty());
    document
        .remove_event_listener_with_callback(
            "spacedeck-clear-private",
            callback.as_ref().unchecked_ref(),
        )
        .expect("the document removes the private-input listener");
}

#[wasm_bindgen_test]
fn an_expired_run_plan_wipes_private_form_and_pending_copies() {
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Run;
    initial.now_ms = Some(2_000);
    "TOKEN=private-value".clone_into(&mut initial.run_env);
    let app = Rc::new(RefCell::new(initial));
    let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
    let selection = SelectionSnapshot::from_app(&app.borrow());
    runtime.pending.borrow_mut().run = Some(PendingPlan::Run {
        host_set: "@all".to_owned(),
        command: vec!["true".to_owned()],
        cwd: None,
        env: vec!["TOKEN=private-value".to_owned()],
        token: "expired-plan".to_owned(),
        selection,
        expires_at: 1,
    });
    app.borrow_mut().show_confirmation(
        "run on @all".to_owned(),
        Effect::ConfirmRun {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: vec!["TOKEN=private-value".to_owned()],
            plan_token: "expired-plan".to_owned(),
        },
        Some("expired-plan".to_owned()),
        Some(1),
        Some("run".to_owned()),
    );

    runtime.key(Key::Char('y'));

    let app = app.borrow();
    assert!(app.run_env.is_empty());
    assert!(app.confirmation.is_none());
    assert!(matches!(app.overlay, Overlay::None));
    assert!(runtime.pending.borrow().run.is_none());
}

#[wasm_bindgen_test]
fn browser_environment_adapter_keeps_values_private_and_does_not_lookup_names() {
    let environment = super::browser_environment(&[
        "TOKEN=secret value".to_owned(),
        "LITERAL=$(printf nope)".to_owned(),
    ])
    .expect("canonical browser assignments");
    assert_eq!(
        environment.names().collect::<Vec<_>>(),
        vec!["LITERAL", "TOKEN"]
    );
    let debug = format!("{environment:?}");
    assert!(!debug.contains("secret"));
    assert!(!debug.contains("printf"));

    let error = super::browser_environment(&["TOKEN".to_owned()]).unwrap_err();
    assert_eq!(error.message, spacedeck_tui::BROWSER_ENV_INVALID);
    assert!(!error.message.contains("TOKEN"));
}

#[wasm_bindgen_test]
fn browser_host_detail_answer_uses_latest_fleet_memory_before_capabilities() {
    let mut sample = HostSample {
        host: "dgx-queue-01".to_owned(),
        ..HostSample::default()
    };
    sample.gpus = vec![GpuSample {
        index: 0,
        name: "NVIDIA A100".to_owned(),
        memory_total_mb: Some(8192),
        memory_used_mb: Some(4096),
        memory: None,
        utilization_pct: 0,
        utilization_unknown: false,
        temperature_c: 40,
        temperature_unknown: false,
        uuid: None,
    }];
    let mut app = App::new(Vec::new());
    app.absorb_fleet(vec![sample]);
    absorb::absorb_browser_answer(
        &mut app,
        &mut Freshness::default(),
        BrowserAnswer::HostDetail {
            host: "dgx-queue-01".to_owned(),
            result: Ok(vec![("jobs".to_owned(), "Supported".to_owned())]),
        },
    );
    let Overlay::Detail { body, .. } = app.overlay else {
        panic!("host detail answer did not open a detail overlay");
    };
    assert_eq!(body[0], "latest Fleet sample");
    assert_eq!(body[1], "gpu0 memory  4/8GiB");
    assert!(body[2].starts_with("jobs"), "{body:?}");
}

#[wasm_bindgen_test]
fn the_forget_token_button_forgets_the_token() {
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    let button = document
        .create_element("button")
        .expect("a button")
        .dyn_into::<HtmlElement>()
        .expect("an HTML element");
    button.set_id("forget-token");
    document
        .body()
        .expect("a body")
        .append_child(&button)
        .expect("the button is on the page");
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    "saved-good".clone_into(&mut runtime.saved_token.borrow_mut());

    runtime.install_browser_controls();
    button.click();
    button.remove();

    assert!(
        runtime.ops.borrow().is_none(),
        "the token's source is dropped"
    );
    assert!(runtime.saved_token.borrow().is_empty());
    let status = app.borrow().status.clone();
    assert!(status.contains("token forgotten"), "{status}");
}

#[wasm_bindgen_test]
fn a_refused_pasted_copy_of_the_saved_token_does_not_fall_back_to_it() {
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    *runtime.unsaved_token.borrow_mut() = Some("same-token".to_owned());
    "same-token".clone_into(&mut runtime.saved_token.borrow_mut());
    "http://127.0.0.1:9".clone_into(&mut runtime.base.borrow_mut());

    runtime.token_refused();

    let status = app.borrow().status.clone();
    assert!(status.contains("paste the right one"), "{status}");
    assert!(
        runtime.ops.borrow().is_none(),
        "the refused token is not sent again under its saved name"
    );
    assert_eq!(app.borrow().refresh_deadline_ms, None);
}

#[wasm_bindgen_test]
fn the_refresh_clock_sets_the_first_deadline() {
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
    assert_eq!(app.borrow().refresh_deadline_ms, None);

    runtime.schedule_refresh_clock();

    let app = app.borrow();
    let deadline = app.refresh_deadline_ms.expect("the clock sets a deadline");
    assert!(app.now_ms.is_some_and(|now| deadline > now), "{deadline}");
}

#[wasm_bindgen_test]
fn a_tab_that_becomes_visible_refreshes_at_once() {
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    assert!(!document.hidden(), "the test page is visible");
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    runtime.install_visibility_refresh();
    runtime.book.borrow_mut().visible = false;
    assert!(runtime.book.borrow().active.is_empty());

    document
        .dispatch_event(&Event::new("visibilitychange").expect("an event"))
        .expect("the event is dispatched");

    let book = runtime.book.borrow();
    assert!(book.visible, "the page is visible again");
    assert!(
        !book.active.is_empty(),
        "becoming visible refreshes without waiting for the interval"
    );
}

fn start_shared_ticket(
    app: &Rc<RefCell<App>>,
    runtime: &EffectExecutor,
    slot: RequestSlot,
    access: RequestAccess,
    watch_start: bool,
) -> RequestTicket {
    runtime.book.borrow_mut().enabled = true;
    let mut ticket = runtime
        .book
        .borrow_mut()
        .begin(&app.borrow(), slot, access)
        .expect("ticket starts");
    ticket.watch_start = watch_start;
    let shared = app
        .borrow_mut()
        .begin_request(shared_request_kind(slot), access);
    assert!(
        runtime
            .book
            .borrow_mut()
            .attach_shared(&ticket, shared.clone())
    );
    ticket.shared = Some(shared);
    ticket
}

#[wasm_bindgen_test]
async fn failed_private_run_keeps_its_error_when_approval_cleanup_fails() {
    let (source, revoked) = RecordingOps::new(Some("cleanup failed"));
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.view = View::Run;
    "true".clone_into(&mut initial.run_command);
    "/private/work".clone_into(&mut initial.run_cwd);
    let app = Rc::new(RefCell::new(initial));
    let ops = source as Rc<dyn FleetOps>;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
    let ticket = start_shared_ticket(
        &app,
        &runtime,
        RequestSlot::Action,
        RequestAccess::Mutating,
        false,
    );
    runtime.finish(
        &ticket,
        BrowserAnswer::Run {
            result: Ok(RunAnswer::NeedsConfirmation {
                token: "run-approval".to_owned(),
                expires_at: u64::MAX,
                summary: "run true".to_owned(),
            }),
            outcomes: Vec::new(),
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: Some("/private/work".to_owned()),
            env: Vec::new(),
        },
    );
    assert!(matches!(app.borrow().overlay, Overlay::Confirm { .. }));
    runtime.key(Key::Char('y'));
    settle().await;

    assert_eq!(&*revoked.borrow(), &["run-approval"]);
    let app = app.borrow();
    assert!(!app.requests_busy());
    assert!(app.run_cwd.is_empty());
    assert_eq!(
        app.failure.as_deref(),
        Some("this backend does not support run confirmation with context")
    );
}

#[wasm_bindgen_test]
fn completed_private_run_and_submit_clear_private_inputs() {
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    let wiped = Rc::new(Cell::new(false));
    let observed = Rc::clone(&wiped);
    let listener = Closure::wrap(Box::new(move |_event: Event| {
        observed.set(true);
    }) as Box<dyn FnMut(_)>);
    document
        .add_event_listener_with_callback(
            "spacedeck-clear-private",
            listener.as_ref().unchecked_ref(),
        )
        .expect("wipe listener attaches");

    let mut initial_run = App::new(Vec::new());
    initial_run.face = Face::Browser;
    initial_run.view = View::Run;
    "true".clone_into(&mut initial_run.run_command);
    "/private/work".clone_into(&mut initial_run.run_cwd);
    "TOKEN=secret".clone_into(&mut initial_run.run_env);
    assert!(matches!(initial_run.on_key(Key::Enter), Effect::Run { .. }));
    let run_app = Rc::new(RefCell::new(initial_run));
    let run_runtime = EffectExecutor::new(Rc::clone(&run_app), Rc::new(RefCell::new(None)));
    let run_ticket = start_shared_ticket(
        &run_app,
        &run_runtime,
        RequestSlot::Action,
        RequestAccess::Mutating,
        false,
    );
    run_runtime.finish(
        &run_ticket,
        BrowserAnswer::Run {
            result: Err(OpsError::refused("run failed")),
            outcomes: Vec::new(),
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: Some("/private/work".to_owned()),
            env: vec!["TOKEN=secret".to_owned()],
        },
    );
    assert!(wiped.get(), "finished run emits private wipe event");
    {
        let mut app = run_app.borrow_mut();
        assert!(app.run_cwd.is_empty());
        assert!(app.run_env.is_empty());
        match app.on_key(Key::Char('!')) {
            Effect::Run { cwd, env, .. } => {
                assert!(cwd.is_none());
                assert!(env.is_empty());
            }
            effect => panic!("expected replay effect, got {effect:?}"),
        }
    }

    wiped.set(false);
    let mut initial_submit = App::new(Vec::new());
    initial_submit.face = Face::Browser;
    initial_submit.view = View::Jobs;
    "[job]\ncommand = [\"true\"]\n".clone_into(&mut initial_submit.submit_text);
    "submit-secret".clone_into(&mut initial_submit.submit_token);
    let submit_app = Rc::new(RefCell::new(initial_submit));
    let submit_runtime = EffectExecutor::new(Rc::clone(&submit_app), Rc::new(RefCell::new(None)));
    let submit_ticket = start_shared_ticket(
        &submit_app,
        &submit_runtime,
        RequestSlot::Action,
        RequestAccess::Mutating,
        false,
    );
    submit_app.borrow_mut().view = View::Config;
    submit_runtime.finish(
        &submit_ticket,
        BrowserAnswer::Submit {
            request: SubmitRequest::text("[job]\ncommand = [\"true\"]\n", "submit-secret"),
            result: Ok(Gated::Completed(SubmitAnswer::Already(AlreadySubmitted {
                schema: "1".to_owned(),
                ok: true,
                idempotent: true,
                manifest_id: "manifest-1".to_owned(),
                run_id: None,
                note: "already submitted".to_owned(),
            }))),
        },
    );
    assert!(wiped.get(), "completed submit emits private wipe event");
    assert!(submit_app.borrow().submit_text.is_empty());
    assert!(submit_app.borrow().submit_token.is_empty());

    document
        .remove_event_listener_with_callback(
            "spacedeck-clear-private",
            listener.as_ref().unchecked_ref(),
        )
        .expect("wipe listener removes");
}

#[wasm_bindgen_test]
fn forget_token_summarizes_cancelled_requests_and_clears_shared_busy() {
    let _storage = fresh_storage();

    // Pending watch start alone: count = 0, watch cleanup pending reported, shared ticket finished.
    let (app, runtime) = tokenless_runtime();
    let _ = start_shared_ticket(
        &app,
        &runtime,
        RequestSlot::Action,
        RequestAccess::Mutating,
        true,
    );
    runtime.forget_token();
    {
        let app = app.borrow();
        assert!(!app.status.contains("cancelled"), "{}", app.status);
        assert!(app.status.contains(WATCH_CLEANUP_PENDING), "{}", app.status);
        assert!(!app.requests_busy());
        assert!(!app.mutation_in_flight());
    }

    // One in-flight read: count = 1, mutation = false, shared ticket finished.
    let (app, runtime) = tokenless_runtime();
    let _ = start_shared_ticket(
        &app,
        &runtime,
        RequestSlot::Fleet,
        RequestAccess::ReadOnly,
        false,
    );
    runtime.forget_token();
    {
        let app = app.borrow();
        assert!(
            app.status.contains("; cancelled 1 active request(s)"),
            "{}",
            app.status
        );
        assert!(
            !app.status.contains("server-side effect is unknown"),
            "{}",
            app.status
        );
        assert!(!app.requests_busy());
    }

    // One in-flight non-watch-start mutation: count = 1, mutation = true, shared ticket finished.
    let (app, runtime) = tokenless_runtime();
    let _ = start_shared_ticket(
        &app,
        &runtime,
        RequestSlot::Action,
        RequestAccess::Mutating,
        false,
    );
    runtime.forget_token();
    {
        let app = app.borrow();
        assert!(
            app.status.contains("; cancelled 1 active request(s)"),
            "{}",
            app.status
        );
        assert!(
            app.status.contains("server-side effect is unknown"),
            "{}",
            app.status
        );
        assert!(!app.requests_busy());
        assert!(!app.mutation_in_flight());
    }

    // Active watch without a pending watch_start ticket still notes watch cleanup.
    let (source, _) = RecordingOps::new(None);
    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    initial.watch_operation = Some("watch-op".to_owned());
    initial.watch_control_id =
        Some(WatchControlId::try_new("browser-watch-control").expect("valid control id"));
    let watch_app = Rc::new(RefCell::new(initial));
    let ops = Rc::clone(&source) as Rc<dyn FleetOps>;
    let watch_runtime =
        EffectExecutor::new(Rc::clone(&watch_app), Rc::new(RefCell::new(Some(ops))));
    watch_runtime.forget_token();
    assert!(
        watch_app.borrow().status.contains(WATCH_CLEANUP_PENDING),
        "{}",
        watch_app.borrow().status
    );
}

#[wasm_bindgen_test]
fn initial_app_configures_browser_face_theme_and_status() {
    let _storage = fresh_storage();
    set_query("");
    let root = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document")
        .document_element()
        .expect("a root element");
    let previous = root.get_attribute(WATCH_CONTROL_ATTRIBUTE);
    root.set_attribute(WATCH_CONTROL_ATTRIBUTE, "browser-watch-control")
        .expect("valid watch control attribute");

    let (app, eink) = super::create_initial_app("");
    assert!(!eink);
    {
        let app = app.borrow();
        assert_eq!(app.face, Face::Browser);
        assert_eq!(app.session_nonce, "browser-watch-control");
        assert_ne!(app.theme, Theme::Mono);
        assert_eq!(app.manifests, vec![BROWSER_MANIFEST.to_owned()]);
        assert_eq!(app.status, NO_TOKEN_STATUS);
        assert!(!app.inventory_is_readable);
    }

    set_query("?theme=eink");
    let (eink_app, eink) = super::create_initial_app("valid-token");
    assert!(eink);
    {
        let app = eink_app.borrow();
        assert_eq!(app.theme, Theme::Mono);
        assert_eq!(app.status, "loading");
    }

    let _ = fresh_storage();
    set_query("");
    match previous {
        Some(value) => root
            .set_attribute(WATCH_CONTROL_ATTRIBUTE, &value)
            .expect("restore watch control attribute"),
        None => root
            .remove_attribute(WATCH_CONTROL_ATTRIBUTE)
            .expect("remove watch control attribute"),
    }
}

#[wasm_bindgen_test]
fn create_ops_requires_a_non_empty_token() {
    assert!(
        super::create_ops("http://127.0.0.1:9", "")
            .expect("empty token succeeds")
            .is_none()
    );
    assert!(
        super::create_ops("http://127.0.0.1:9", "valid-token")
            .expect("valid token builds ops")
            .is_some()
    );
}

#[wasm_bindgen_test]
fn eink_theme_sets_root_data_theme_attribute() {
    let root = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document")
        .document_element()
        .expect("a root element");
    let previous = root.get_attribute("data-theme");
    root.remove_attribute("data-theme")
        .expect("clear data-theme");

    super::set_eink_theme();
    assert_eq!(root.get_attribute("data-theme").as_deref(), Some("eink"));

    match previous {
        Some(value) => root
            .set_attribute("data-theme", &value)
            .expect("restore data-theme"),
        None => root
            .remove_attribute("data-theme")
            .expect("remove data-theme"),
    }
}

#[wasm_bindgen_test]
fn initialize_page_opens_controls_without_token_and_starts_requests_with_token() {
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    let controls = document
        .create_element("details")
        .expect("a details element");
    controls.set_id("browser-controls");
    document
        .body()
        .expect("a body")
        .append_child(&controls)
        .expect("controls mounted");

    let (_, tokenless) = tokenless_runtime();
    super::initialize_page(&tokenless, "http://127.0.0.1:9", "")
        .expect("tokenless initialization succeeds");
    assert!(controls.has_attribute("open"));
    controls.remove();

    let mut initial = App::new(Vec::new());
    initial.face = Face::Browser;
    let app = Rc::new(RefCell::new(initial));
    let ops = super::create_ops("http://127.0.0.1:9", "valid-token").expect("ops build");
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(ops)));
    super::initialize_page(&runtime, "http://127.0.0.1:9", "valid-token")
        .expect("authenticated initialization succeeds");
    assert!(app.borrow().refresh_deadline_ms.is_some());
    let book = runtime.book.borrow();
    assert!(book.active.contains_key(&RequestSlot::Profiles));
    assert!(book.active.contains_key(&RequestSlot::Fleet));
}

#[wasm_bindgen_test]
fn keyboard_handlers_forward_keys_to_executor() {
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    let cockpit = document.create_element("div").expect("a cockpit div");
    cockpit.set_id("cockpit");
    let body = document.body().expect("a body");
    body.append_child(&cockpit).expect("cockpit mounted");

    let (mut terminal, _) = super::create_terminal().expect("terminal attaches");
    let (app, runtime) = tokenless_runtime();
    super::install_keyboard_handlers(&mut terminal, runtime).expect("keyboard handlers install");

    let init = KeyboardEventInit::new();
    init.set_key("?");
    init.set_bubbles(true);
    init.set_cancelable(true);
    let event = KeyboardEvent::new_with_keyboard_event_init_dict("keydown", &init)
        .expect("a keyboard event");
    body.dispatch_event(&event).expect("keydown dispatches");

    assert!(matches!(app.borrow().overlay, Overlay::Help));
    cockpit.remove();
}

#[wasm_bindgen_test]
fn keyboard_grid_handles_a_key_once_and_the_document_handles_replacement() {
    let document = web_sys::window()
        .expect("browser window")
        .document()
        .expect("browser document");
    let cockpit = document.create_element("div").expect("cockpit");
    cockpit.set_id("cockpit");
    cockpit
        .set_attribute("style", "width: 640px; height: 240px;")
        .expect("cockpit size");
    document
        .body()
        .expect("body")
        .append_child(&cockpit)
        .expect("mount cockpit");
    let (mut terminal, _) = super::create_terminal().expect("terminal attaches");
    let (app, runtime) = tokenless_runtime();
    terminal.draw(|_| {}).expect("mount terminal grid");
    super::install_keyboard_handlers(&mut terminal, runtime).expect("keyboard handlers install");
    let grid = cockpit
        .query_selector("[tabindex='0']")
        .expect("grid selector")
        .expect("mounted focusable grid");

    assert_eq!(app.borrow().view, View::Fleet);
    let (tab, _) = press(&grid, "Tab", false, false);
    assert!(tab.default_prevented());
    assert_eq!(app.borrow().view, View::Jobs, "grid key processed once");

    grid.remove();
    let replacement = document.create_element("div").expect("replacement grid");
    cockpit
        .append_child(&replacement)
        .expect("mount replacement");
    press(&replacement, "Delete", false, false);
    assert_eq!(app.borrow().view, View::Jobs, "unmapped key is ignored");
    press(&replacement, "Tab", false, false);
    assert_eq!(app.borrow().view, View::Logs, "document receives the key");
    cockpit.remove();
}

#[wasm_bindgen_test]
async fn start_mounts_cockpit_opens_controls_and_applies_eink_theme() {
    let _storage = fresh_storage();
    set_query("?theme=eink");
    let document = web_sys::window()
        .expect("a window")
        .document()
        .expect("a document");
    let root = document.document_element().expect("a root element");
    let previous_theme = root.get_attribute("data-theme");
    root.remove_attribute("data-theme")
        .expect("clear data-theme");

    let cockpit = document.create_element("div").expect("a cockpit div");
    cockpit.set_id("cockpit");
    cockpit
        .set_attribute("style", "width: 640px; height: 240px;")
        .expect("cockpit style");
    let controls = document
        .create_element("details")
        .expect("a details element");
    controls.set_id("browser-controls");
    let body = document.body().expect("a body");
    body.append_child(&cockpit).expect("cockpit mounted");
    body.append_child(&controls).expect("controls mounted");

    super::start().expect("start initializes the cockpit");

    assert!(controls.has_attribute("open"));
    assert_eq!(root.get_attribute("data-theme").as_deref(), Some("eink"));
    for _ in 0..5 {
        settle().await;
        if !cockpit.text_content().unwrap_or_default().trim().is_empty() {
            break;
        }
    }
    assert!(
        !cockpit.text_content().unwrap_or_default().trim().is_empty(),
        "start renders the initial frame into #cockpit"
    );

    cockpit.remove();
    controls.remove();
    match previous_theme {
        Some(value) => root
            .set_attribute("data-theme", &value)
            .expect("restore data-theme"),
        None => root
            .remove_attribute("data-theme")
            .expect("remove data-theme"),
    }
    let _ = fresh_storage();
    set_query("");
}

#[wasm_bindgen_test]
fn browser_manifest_inline_requires_non_empty_text() {
    assert!(execute::browser_manifest("   ", true).is_err());
    executor_tests::assert_inline_manifest_sent_verbatim();
}

#[wasm_bindgen_test]
fn yank_effect_updates_status_with_copied_text() {
    let (app, runtime) = tokenless_runtime();
    runtime.dispatch(Effect::Yank("sd-job-1".to_owned()));
    assert_eq!(app.borrow().status, "copied: sd-job-1");
}
