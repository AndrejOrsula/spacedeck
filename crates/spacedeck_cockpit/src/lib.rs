//! The cockpit, compiled for the browser.
//!
//! This crate is deliberately thin, and its thinness is the feature. Every view
//! and every state transition comes from `spacedeck_tui` unchanged; what is here
//! is a DOM backend, a key-event translation, and the loop that connects them.
//! If this file ever grows a rendering decision, the "one UI codebase, two
//! targets" promise has started to rot and the divergence is the bug.
//!
//! # Where the two targets genuinely differ
//!
//! Three things, all of them consequences of the browser rather than choices:
//!
//! * **The data source.** No SSH from a browser tab, so this uses the REST API
//!   through `spacedeck_tui::HttpOps` — the same implementation `tui --remote`
//!   uses natively.
//! * **Threading.** A browser is single-threaded, so futures are spawned onto
//!   the page's own executor rather than a runtime.
//! * **The event loop.** Rendering happens inside `requestAnimationFrame`
//!   rather than on a poll timer, so pausing a hidden tab is the browser's
//!   decision; whether a frame is drawn at all is a change or half a second passing.
//!
//! # The token
//!
//! Read from `localStorage` under `spacedeck.token`; typed into the page's
//! token field; or taken from the `token` query parameter as a convenience —
//! which the page immediately strips from the URL, because a bearer token
//! sitting in an address bar ends up in history, in a screenshot, and in the
//! referrer of the next link somebody follows. A typed or URL token is written
//! to storage only once the server has accepted it, so a mistyped one is not
//! replayed on every reload until somebody finds "Forget token".

mod absorb;
mod execute;
mod executor;
mod frame;
mod keys;
mod page;
mod plans;
mod requests;

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use ratzilla::ratatui::backend::Backend;
use ratzilla::ratatui::layout::Rect;
use ratzilla::ratatui::{Terminal, TerminalOptions, Viewport};
use ratzilla::{DomBackend, WebRenderer};
use spacedeck_tui::{App, Effect, FleetOps, HttpOps};
use wasm_bindgen::prelude::wasm_bindgen;

#[cfg(test)]
use crate::absorb::absorb_browser_answer;
#[cfg(test)]
use crate::absorb::absorb_watch_status;
#[cfg(test)]
use crate::absorb::plan_text;
#[cfg(test)]
use crate::execute::BrowserAnswer;
#[cfg(all(test, target_arch = "wasm32"))]
use crate::execute::EffectContext;
#[cfg(all(test, target_arch = "wasm32"))]
use crate::execute::browser_environment;
#[cfg(all(test, target_arch = "wasm32"))]
use crate::execute::wake_request;
use crate::executor::EffectExecutor;
#[cfg(test)]
use crate::frame::EINK_REPAINT_MS;
#[cfg(all(test, target_arch = "wasm32"))]
use crate::frame::wall_clock_ms;
use crate::frame::{EinkThrottle, FramePacing, Painter, cockpit_box, run_frames};
use crate::keys::{install_document_key_listener, install_key_guard, translate};
use crate::page::{
    browser_storage_problem, browser_watch_control_id, eink_requested, page_credentials,
};
#[cfg(test)]
use crate::plans::PendingPlan;
#[cfg(test)]
use crate::plans::remember_watch_plan;
#[cfg(test)]
use crate::plans::take_resume_plan;
#[cfg(test)]
use crate::plans::take_watch_plan;
#[cfg(all(test, target_arch = "wasm32"))]
use crate::requests::RequestSlot;
use spacedeck::inventory::Theme;
use spacedeck_tui::app::Face;
use spacedeck_tui::ops::WatchControlId;
use std::panic;
use web_sys::console;

/// Where the token is kept between visits.
const TOKEN_KEY: &str = "spacedeck.token";
/// The root-element attribute through which the page hands over a token that
/// arrived on this load — typed into the token field, or given as `?token=`.
///
/// The page's inline script moves either into it before this module is
/// imported, so the address bar and `sessionStorage` are cleared even when the
/// bundle never starts. Read once and removed; never stored by the page.
const PENDING_TOKEN_ATTRIBUTE: &str = "data-spacedeck-pending-token";
const WATCH_CONTROL_ATTRIBUTE: &str = "data-spacedeck-watch-control";

/// The browser must never let an old refresh pile up behind a slow one.
const MAX_IN_FLIGHT: usize = 4;
/// Revocations refused behind the one in flight wait in order up to this many.
/// Past it the oldest is dropped; the server still expires that plan.
const MAX_QUEUED_REVOKES: usize = 16;
const REVOKE_QUEUE_DROPPED: &str =
    "oldest queued plan revocation dropped; server plan expires automatically";
/// The interval is for data. Rendering has its own e-ink throttle below.
const REFRESH_INTERVAL_MS: i32 = 5_000;
/// A pending start may outlive logout only long enough to collect its handle
/// and stop it. The existing server lease handles an unacknowledged start.
const WATCH_START_TIMEOUT_MS: i32 = 30_000;
/// Bound the lifetime of the authenticated source retained for logout cleanup.
const WATCH_CLEANUP_TIMEOUT_MS: i32 = 5_000;
const WATCH_CLEANUP_PENDING: &str = "; watch cleanup requested (unconfirmed)";
/// The submit picker uses this label until the page supplies explicit text.
const BROWSER_MANIFEST: &str = "browser manifest input";

/// What the status line says for as long as the page has no token.
///
/// One sentence, used at start and whenever an action needs the server, and
/// naming a control the page really has. The start message used to point at
/// `localStorage` — developer tools, which a phone does not have — and the
/// first refresh tick replaced it with a pointer to a "login control" that did
/// not exist.
const NO_TOKEN_STATUS: &str =
    "no token: Alt+K opens Browser controls to paste it, or open this page once with ?token=…";

/// A typed or URL token was refused and the saved token is still good to use.
const TOKEN_REFUSED_SAVED_KEPT: &str = "that token was refused; the saved token is unchanged \
     and still in use: Alt+K opens Browser controls to paste another";
/// A typed or URL token was refused and there is no saved token to fall back on.
const TOKEN_REFUSED_UNSAVED: &str =
    "the server refused that token: Alt+K opens Browser controls to paste the right one";
/// The saved token itself was refused, typically after the server's changed.
const TOKEN_REFUSED_SAVED: &str = "the server refused the saved token: Alt+K opens Browser \
     controls to paste the current one";

/// Starts the cockpit. Called by the page's module script.
///
/// # Errors
///
/// When the page has no document, or the terminal backend cannot attach.
#[wasm_bindgen(start)]
pub fn start() -> Result<(), wasm_bindgen::JsValue> {
    console_error_panic_hook();

    let credentials = page_credentials();
    let base = credentials.base;
    let token = credentials.token;
    let (app, eink) = create_initial_app(&token);
    let ops = Rc::new(RefCell::new(create_ops(&base, &token)?));
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::clone(&ops));
    configure_runtime(
        &runtime,
        credentials.unsaved,
        credentials.saved,
        &token,
        &base,
    );

    let (mut terminal, area) = create_terminal()?;
    install_keyboard_handlers(&mut terminal, runtime.clone())?;

    runtime.install_browser_controls();
    runtime.install_visibility_refresh();
    initialize_page(&runtime, &base, &token)?;
    if eink {
        set_eink_theme();
    }

    run_frames(Painter {
        terminal,
        app,
        dirty: Rc::clone(&runtime.dirty),
        pacing: FramePacing {
            eink: eink.then(EinkThrottle::default),
            last_draw: None,
        },
        fitted_box: cockpit_box().unwrap_or_default(),
        area,
    });
    Ok(())
}

fn create_initial_app(token: &str) -> (Rc<RefCell<App>>, bool) {
    let mut initial_app = App::new(Vec::new());
    let control_id = browser_watch_control_id().ok();
    let eink = eink_requested();
    let status = initial_status(!token.is_empty(), browser_storage_problem());
    configure_initial_app(
        &mut initial_app,
        control_id.as_ref().map(WatchControlId::as_str),
        eink,
        status,
    );
    (Rc::new(RefCell::new(initial_app)), eink)
}

/// Applies the page's startup values to the shared cockpit app.
fn configure_initial_app(
    initial_app: &mut App,
    control_id: Option<&str>,
    eink: bool,
    status: Option<String>,
) {
    initial_app.face = Face::Browser;
    // The browser has no native process id or filesystem from which to derive
    // a session nonce. The shell creates one with WebCrypto before importing
    // this module; reuse it for idempotency tokens and watch ownership.
    if let Some(control_id) = control_id {
        control_id.clone_into(&mut initial_app.session_nonce);
    }
    if eink {
        // No colour roles at all: the e-ink stylesheet draws every cell black
        // on white, and a selected row as white on black. The view already
        // carries every state in words, so nothing is lost with the colour.
        initial_app.theme = Theme::Mono;
    }
    // A browser has no server-side path picker. The page's text/file controls
    // provide bytes explicitly; this label only makes the shared submit modal
    // reachable and is never sent as a path.
    initial_app.manifests = vec![BROWSER_MANIFEST.to_owned()];
    if let Some(message) = status {
        initial_app.status = message;
    }
    initial_app.inventory_is_readable = false;
}

fn create_ops(base: &str, token: &str) -> Result<Option<Rc<dyn FleetOps>>, wasm_bindgen::JsValue> {
    if token.is_empty() {
        Ok(None)
    } else {
        let http = HttpOps::try_new(base, token)
            .map_err(|error| wasm_bindgen::JsValue::from_str(&error))?;
        Ok(Some(Rc::new(http) as Rc<dyn FleetOps>))
    }
}

fn configure_runtime(
    runtime: &EffectExecutor,
    unsaved: bool,
    saved: String,
    token: &str,
    base: &str,
) {
    if unsaved && !token.is_empty() {
        *runtime.unsaved_token.borrow_mut() = Some(token.to_owned());
    }
    *runtime.saved_token.borrow_mut() = saved;
    base.clone_into(&mut runtime.base.borrow_mut());
}

fn create_terminal() -> Result<(Terminal<DomBackend>, Rect), wasm_bindgen::JsValue> {
    let mut backend = DomBackend::new_by_id("cockpit")
        .map_err(|error| wasm_bindgen::JsValue::from_str(&error.to_string()))?;
    // Fix the viewport to the actual grid. The default uses the whole window,
    // which can place the status line below the page on a phone.
    let grid = backend
        .window_size()
        .map_err(|error| wasm_bindgen::JsValue::from_str(&error.to_string()))?
        .columns_rows;
    let area = Rect::new(0, 0, grid.width, grid.height);
    let terminal = Terminal::with_options(
        backend,
        TerminalOptions {
            viewport: Viewport::Fixed(area),
        },
    )
    .map_err(|error| wasm_bindgen::JsValue::from_str(&error.to_string()))?;
    Ok((terminal, area))
}

fn install_keyboard_handlers(
    terminal: &mut Terminal<DomBackend>,
    runtime: EffectExecutor,
) -> Result<(), wasm_bindgen::JsValue> {
    // The document listener covers grid replacement after resize; the flag
    // prevents duplicate handling while the original grid listener remains.
    let key_handled = Rc::new(Cell::new(false));
    let event_runtime = runtime.clone();
    let event_handled = Rc::clone(&key_handled);
    terminal
        .on_key_event(move |event| {
            event_handled.set(true);
            let Some(key) = translate(&event) else {
                return;
            };
            event_runtime.key(key);
        })
        .map_err(|error| wasm_bindgen::JsValue::from_str(&error.to_string()))?;
    install_key_guard()?;
    install_document_key_listener(runtime, key_handled)
}

fn initialize_page(
    runtime: &EffectExecutor,
    base: &str,
    token: &str,
) -> Result<(), wasm_bindgen::JsValue> {
    if token.is_empty() {
        // The field a first visit needs, open rather than folded away.
        open_browser_controls();
    } else {
        // Profiles are stable configuration, fetched once rather than on a timer.
        let http = HttpOps::try_new(base, token)
            .map_err(|error| wasm_bindgen::JsValue::from_str(&error))?;
        runtime.load_profiles(http);
        // Populate the grid before input, then start its refresh clock.
        runtime.schedule_refresh_clock();
        runtime.dispatch(Effect::RefreshFleet);
    }
    Ok(())
}

fn set_eink_theme() {
    if let Some(root) = web_sys::window()
        .and_then(|window| window.document())
        .and_then(|document| document.document_element())
    {
        let _ = root.set_attribute("data-theme", "eink");
    }
}

/// The first status line, before any request has been made.
fn initial_status(has_token: bool, storage_problem: Option<&str>) -> Option<String> {
    match (has_token, storage_problem) {
        (false, Some(problem)) => Some(format!(
            "no token; {problem}; Alt+K opens Browser controls to paste one for this page only"
        )),
        (true, Some(problem)) => Some(format!(
            "token loaded for this page; {problem}; it will not survive a reload"
        )),
        (false, None) => Some(NO_TOKEN_STATUS.to_owned()),
        (true, None) => None,
    }
}

/// Opens the page's control box, which the shell renders folded.
fn open_browser_controls() {
    if let Some(controls) = web_sys::window()
        .and_then(|window| window.document())
        .and_then(|document| document.get_element_by_id("browser-controls"))
    {
        let _ = controls.set_attribute("open", "");
    }
}

/// Sends a Rust panic to the browser console.
///
/// Without this a panic in WASM is an unhelpful `unreachable executed`, which
/// is the single most common reason a browser build is harder to debug than it
/// needs to be.
fn console_error_panic_hook() {
    use std::sync::Once;

    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        panic::set_hook(Box::new(|info| {
            console::error_1(&wasm_bindgen::JsValue::from_str(&info.to_string()));
        }));
    });
}

/// Writes one `FleetOps` method of a test fake as a forward to the fake's
/// `canned` field, for the fakes that change only a few answers.
#[cfg(test)]
macro_rules! forward_to_canned {
    (logs) => {
        fn logs<'a>(
            &'a self,
            job: &'a str,
            offset: u64,
            stderr: bool,
        ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
            self.canned.logs(job, offset, stderr)
        }
    };
    (run) => {
        fn run<'a>(
            &'a self,
            host_set: &'a str,
            command: &'a [String],
            cwd: Option<&'a str>,
            env: &'a [String],
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            self.canned.run(host_set, command, cwd, env)
        }
    };
    (cancel) => {
        fn cancel<'a>(
            &'a self,
            request: &'a CancelRequest,
        ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
            self.canned.cancel(request)
        }
    };
}

// The cockpit's own tests, in a browser, because what is being tested is the
// browser: `localStorage` survives between tests on one page, `location` and
// `history` are what the token convenience manipulates, and `performance` is
// the clock the e-ink throttle and the job table read. Under node none of
// those exist, so a headless Firefox or Chrome is the runner.
//
//     wasm-pack test --headless --firefox -p spacedeck_cockpit
//
// The keypad and the touch mapping the frontend spec describes live in the page this bundle is
// loaded by, which is `crates/spacedeck_server/assets/index.html`; they work by
// dispatching the same `keydown` events a physical keyboard would. The test
// below covers the other browser-only input seam: manifest text is read from
// the explicit textarea and a native-looking path is ignored. The served shell
// keeps its own DOM contract test in the server's HTTP suite.
#[cfg(all(test, target_arch = "wasm32"))]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
mod tests;

/// The parsing this file does, tested where the gate runs it.
///
/// The suite below this one needs a browser; these two functions need only a
/// string, and a pure function tested only in a runner nobody runs in CI is a
/// pure function nobody tests.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
mod parsing_tests;

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
mod executor_tests;
