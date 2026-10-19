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

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use ratzilla::event::{KeyCode, KeyEvent};
use ratzilla::ratatui::backend::Backend;
use ratzilla::ratatui::layout::Rect;
use ratzilla::ratatui::{Frame, Terminal, TerminalOptions, Viewport};
use ratzilla::{DomBackend, WebRenderer};
use spacedeck_tui::{App, Effect, FleetOps, HttpOps, Key, View};
use wasm_bindgen::prelude::wasm_bindgen;
use wasm_bindgen::{JsCast, closure::Closure};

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
    let mut initial_app = App::new(Vec::new());
    initial_app.face = spacedeck_tui::app::Face::Browser;
    // The browser has no native process id or filesystem from which to derive
    // a session nonce. The shell creates one with WebCrypto before importing
    // this module; reuse it for idempotency tokens and watch ownership.
    if let Ok(control_id) = browser_watch_control_id() {
        control_id
            .as_str()
            .clone_into(&mut initial_app.session_nonce);
    }
    let eink = eink_requested();
    if eink {
        // No colour roles at all: the e-ink stylesheet draws every cell black
        // on white, and a selected row as white on black. The view already
        // carries every state in words, so nothing is lost with the colour.
        initial_app.theme = spacedeck::inventory::Theme::Mono;
    }
    let app = Rc::new(RefCell::new(initial_app));
    // A browser has no server-side path picker. The page's text/file controls
    // provide bytes explicitly; this label only makes the shared submit modal
    // reachable and is never sent as a path.
    app.borrow_mut().manifests = vec![BROWSER_MANIFEST.to_owned()];
    if let Some(message) = initial_status(!token.is_empty(), browser_storage_problem()) {
        app.borrow_mut().status = message;
    }

    let ops = Rc::new(RefCell::new(if token.is_empty() {
        None
    } else {
        Some(
            Rc::new(HttpOps::new(&base, &token).map_err(|e| wasm_bindgen::JsValue::from_str(&e))?)
                as Rc<dyn FleetOps>,
        )
    }));
    app.borrow_mut().inventory_is_readable = false;
    let runtime = EffectExecutor::new(Rc::clone(&app), Rc::clone(&ops));
    if credentials.unsaved && !token.is_empty() {
        *runtime.unsaved_token.borrow_mut() = Some(token.clone());
    }
    credentials
        .saved
        .clone_into(&mut runtime.saved_token.borrow_mut());
    base.clone_into(&mut runtime.base.borrow_mut());

    let mut backend = DomBackend::new_by_id("cockpit")
        .map_err(|e| wasm_bindgen::JsValue::from_str(&e.to_string()))?;
    // A fixed viewport the size of the grid the backend actually built. The
    // default full-screen viewport asks the backend for its size, which
    // Ratzilla answers from the window (or, on a phone, the whole screen)
    // divided by a nominal cell — not from the box the grid is in — so the
    // frame was taller than the page and the status line, the one feedback
    // channel, sat below the fold at every size.
    let grid = backend
        .window_size()
        .map_err(|e| wasm_bindgen::JsValue::from_str(&e.to_string()))?
        .columns_rows;
    let area = Rect::new(0, 0, grid.width, grid.height);
    let mut terminal = Terminal::with_options(
        backend,
        TerminalOptions {
            viewport: Viewport::Fixed(area),
        },
    )
    .map_err(|e| wasm_bindgen::JsValue::from_str(&e.to_string()))?;

    // Ratzilla attaches its native listener to the current grid element. The
    // DOM backend replaces that element after a resize, so keep a document
    // listener as a fallback. The shared flag prevents one event from being
    // handled twice while the original grid listener is still attached.
    let key_handled = Rc::new(Cell::new(false));
    {
        let runtime = runtime.clone();
        let key_handled = Rc::clone(&key_handled);
        terminal
            .on_key_event(move |event| {
                key_handled.set(true);
                let Some(key) = translate(&event) else {
                    return;
                };
                runtime.key(key);
            })
            .map_err(|e| wasm_bindgen::JsValue::from_str(&e.to_string()))?;
    }
    install_key_guard()?;
    install_document_key_listener(runtime.clone(), key_handled)?;

    runtime.install_browser_controls();
    runtime.install_visibility_refresh();

    if token.is_empty() {
        // The field a first visit needs, open rather than folded away under a
        // summary nobody has a reason to click yet.
        open_browser_controls();
    } else {
        // The sync profiles, which a browser has no local configuration to
        // read. Fetched once rather than on a timer: a profile list comes from
        // the server's configuration and does not change while it runs.
        let http = HttpOps::new(&base, &token).map_err(|e| wasm_bindgen::JsValue::from_str(&e))?;
        runtime.load_profiles(http);
        // The first load, so the grid is populated before anybody touches a
        // key. No countdown without a token: "refresh in 4s" beside "no token"
        // promised a refresh that could not happen.
        runtime.schedule_refresh_clock();
        runtime.dispatch(Effect::RefreshFleet);
    }

    if eink {
        // Tell the page, so its CSS can drop to pure black on white. The
        // terminal aesthetic is most of the way there already — monospace,
        // high contrast, no animation — which is why the frontend spec names e-readers as a
        // target rather than an accident.
        if let Some(root) = web_sys::window()
            .and_then(|window| window.document())
            .and_then(|document| document.document_element())
        {
            let _ = root.set_attribute("data-theme", "eink");
        }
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

/// The terminal, the state it draws and the pacing of both.
///
/// Its own `requestAnimationFrame` loop rather than Ratzilla's `draw_web`,
/// because `draw_web` calls `Terminal::draw` on every frame whatever the
/// callback does: an e-ink frame the throttle refused was an *empty* frame, and
/// the backend dutifully cleared every cell sixteen milliseconds after each
/// paint. Skipping `draw` itself is the only way to leave the screen alone —
/// and outside the e-ink mode it is also how a still cockpit stops rebuilding
/// its whole view sixty times a second.
struct Painter {
    terminal: Terminal<DomBackend>,
    app: Rc<RefCell<App>>,
    /// Set by everything that changes `app` from outside a frame: keys,
    /// applied answers, refresh ticks, the page's controls.
    dirty: Rc<Cell<bool>>,
    /// The e-ink throttle, or the change gate outside that mode.
    pacing: FramePacing,
    /// The grid box's CSS size when the viewport was last fitted to it.
    fitted_box: (f64, f64),
    /// The viewport, in cells, as last fitted.
    area: Rect,
}

impl Painter {
    fn frame(&mut self) {
        let refit = self.refit();
        let now = web_sys::window()
            .and_then(|w| w.performance())
            .map_or(0.0, |p| p.now());
        let app = &self.app;
        // Taken before the draw and given back if the frame is held back, so
        // a change the e-ink throttle defers is still drawn when it admits.
        let dirty = self.dirty.replace(false);
        let drawn = paint(
            &mut self.terminal,
            &mut self.pacing,
            now,
            refit,
            dirty,
            |frame| {
                // The browser's clock, so the job table dates its rows exactly
                // as the terminal cockpit does.
                app.borrow_mut().now_ms = wall_clock_ms();
                spacedeck_tui::view::draw(frame, &app.borrow());
            },
        );
        if dirty && !matches!(drawn, Ok(true)) {
            self.dirty.set(true);
        }
    }

    /// Follows the grid box when the page's layout changes it.
    ///
    /// The box moves without a window resize — the control panel opening, a
    /// phone rotating its keypad in — and the backend rebuilds its cells only
    /// on a `resize` event. So a changed box announces one, and the viewport is
    /// set to the size the backend will build, which is computed the way the
    /// backend computes it: the box divided by a measured cell.
    fn refit(&mut self) -> bool {
        let Some(size) = cockpit_box() else {
            return false;
        };
        if size == self.fitted_box {
            return false;
        }
        self.fitted_box = size;
        let Some(cell) = measure_cell() else {
            return false;
        };
        self.area = cells_in(size, cell);
        if let Some(window) = web_sys::window()
            && let Ok(event) = web_sys::Event::new("resize")
        {
            let _ = window.dispatch_event(&event);
        }
        // Even at the same cell count: the backend rebuilds a blank grid, and
        // only a reset of the terminal's buffers makes the next frame repaint
        // every cell into it.
        let _ = self.terminal.resize(self.area);
        true
    }
}

/// Draws one frame unless the pacing holds it back.
///
/// Returns whether a frame was drawn. `forced` is a layout change, which must
/// be painted at once whatever the throttle says: the backend has just rebuilt
/// an empty grid. `dirty` is a change to the app since the last draw.
fn paint<B: Backend>(
    terminal: &mut Terminal<B>,
    pacing: &mut FramePacing,
    now: f64,
    forced: bool,
    dirty: bool,
    render: impl FnOnce(&mut Frame),
) -> Result<bool, B::Error> {
    if !pacing.admits(now, forced, dirty) {
        return Ok(false);
    }
    terminal.draw(render)?;
    Ok(true)
}

/// A frame callback that can schedule itself again.
type FrameCallback = Rc<RefCell<Option<Closure<dyn FnMut()>>>>;

/// Hands frames to the painter, for the life of the page.
///
/// Outside the e-ink mode every animation frame is offered and the change gate
/// decides what is drawn. The e-ink mode paints once every two seconds, so
/// asking for sixty frames a second only kept an e-reader's JS thread awake to
/// refuse them: after each frame it sleeps on a timer until its next
/// permitted paint, and a window resize, which rebuilds the backend's grid
/// blank, wakes it at once. A change to the app waits for the next paint, as
/// it always has in that mode.
fn run_frames(mut painter: Painter) {
    let schedule = Rc::new(RefCell::new(FrameSchedule::default()));
    let callback: FrameCallback = Rc::new(RefCell::new(None));
    let request: Rc<dyn Fn()> = {
        let callback = Rc::clone(&callback);
        let schedule = Rc::clone(&schedule);
        Rc::new(move || {
            if !schedule.borrow_mut().want_frame() {
                return;
            }
            let asked = match (web_sys::window(), callback.borrow().as_ref()) {
                (Some(window), Some(closure)) => window
                    .request_animation_frame(closure.as_ref().unchecked_ref())
                    .is_ok(),
                _ => false,
            };
            if !asked {
                schedule.borrow_mut().frame_done();
            }
        })
    };
    let timer: Closure<dyn FnMut()> = {
        let schedule = Rc::clone(&schedule);
        let request = Rc::clone(&request);
        Closure::wrap(Box::new(move || {
            schedule.borrow_mut().timer_done();
            request();
        }) as Box<dyn FnMut()>)
    };
    let eink = painter.pacing.eink.is_some();
    {
        let schedule = Rc::clone(&schedule);
        let request = Rc::clone(&request);
        *callback.borrow_mut() = Some(Closure::wrap(Box::new(move || {
            schedule.borrow_mut().frame_done();
            painter.frame();
            let Some(throttle) = painter.pacing.eink.as_ref() else {
                request();
                return;
            };
            let now = web_sys::window()
                .and_then(|w| w.performance())
                .map_or(0.0, |p| p.now());
            let Some(wait) = schedule.borrow_mut().eink_timer(now, throttle) else {
                return;
            };
            let set = web_sys::window().is_some_and(|window| {
                window
                    .set_timeout_with_callback_and_timeout_and_arguments_0(
                        timer.as_ref().unchecked_ref(),
                        wait,
                    )
                    .is_ok()
            });
            if !set {
                // No timer: the next frame keeps the loop alive.
                schedule.borrow_mut().timer_done();
                request();
            }
        }) as Box<dyn FnMut()>));
    }
    if eink && let Some(window) = web_sys::window() {
        let request = Rc::clone(&request);
        let on_resize = Closure::wrap(Box::new(move || request()) as Box<dyn FnMut()>);
        let _ =
            window.add_event_listener_with_callback("resize", on_resize.as_ref().unchecked_ref());
        on_resize.forget();
    }
    request();
}

/// What the frame loop is already waiting on, so it never asks twice.
///
/// A resize can wake the e-ink loop while its timer is pending, and a timer
/// can fire while a frame is outstanding; without this each would start a
/// second chain of frames or timers.
#[derive(Debug, Default)]
struct FrameSchedule {
    frame_requested: bool,
    timer_pending: bool,
}

impl FrameSchedule {
    /// Whether to ask for an animation frame: not while one is outstanding.
    fn want_frame(&mut self) -> bool {
        !std::mem::replace(&mut self.frame_requested, true)
    }

    /// The outstanding frame ran, or asking for it failed.
    fn frame_done(&mut self) {
        self.frame_requested = false;
    }

    /// After an e-ink frame at `now`, the milliseconds to sleep before the
    /// next one, unless a timer is already set.
    fn eink_timer(&mut self, now: f64, throttle: &EinkThrottle) -> Option<i32> {
        (!std::mem::replace(&mut self.timer_pending, true)).then(|| throttle.wait_ms(now))
    }

    /// The pending timer fired, or setting it failed.
    fn timer_done(&mut self) {
        self.timer_pending = false;
    }
}

/// The grid box's size in CSS pixels, when the page has one.
fn cockpit_box() -> Option<(f64, f64)> {
    let rect = web_sys::window()?
        .document()?
        .get_element_by_id("cockpit")?
        .get_bounding_client_rect();
    Some((rect.width(), rect.height()))
}

/// One cell's size, measured the way the DOM backend measures it.
///
/// The same probe — a `pre` with `line-height: normal` and a one-`ch` span —
/// inside the same parent, so the viewport and the backend's grid agree on the
/// cell count; a disagreement is a frame written past the grid's last cell.
fn measure_cell() -> Option<(f64, f64)> {
    let document = web_sys::window()?.document()?;
    let parent = document.get_element_by_id("cockpit")?;
    let pre = document.create_element("pre").ok()?;
    pre.set_attribute(
        "style",
        "margin: 0; padding: 0; border: 0; line-height: normal;",
    )
    .ok()?;
    let span = document.create_element("span").ok()?;
    span.set_inner_html("\u{2588}");
    span.set_attribute("style", "display: inline-block; width: 1ch;")
        .ok()?;
    pre.append_child(&span).ok()?;
    parent.append_child(&pre).ok()?;
    let rect = span.get_bounding_client_rect();
    let _ = parent.remove_child(&pre);
    (rect.width() > 0.0 && rect.height() > 0.0).then(|| (rect.width(), rect.height()))
}

/// How many whole cells fit a box.
fn cells_in(size: (f64, f64), cell: (f64, f64)) -> Rect {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let fit =
        |length: f64, step: f64| (length / step).floor().clamp(0.0, f64::from(u16::MAX)) as u16;
    Rect::new(0, 0, fit(size.0, cell.0), fit(size.1, cell.1))
}

/// Keeps the browser's own reading of a key from undoing the cockpit's.
///
/// Registered in the capture phase on the document, so it runs before the
/// grid's listener and before anything in the page:
///
/// * **Tab and Shift-Tab** change the cockpit's view, and the browser also
///   moved focus — Shift-Tab twice put focus on the "Browser controls"
///   summary, where no key reached the cockpit any more. Outside the control
///   panel the browser's focus move is cancelled; inside it Tab still walks
///   the form, which is what a person tabbing through fields expects.
/// * **Meta (Cmd, Super) with a character** is the browser's or the OS's
///   chord — Cmd-C copies, Cmd-2 switches tabs — and not the bare key. Ratzilla's
///   key event has no `meta` field, so the chord is read here and kept from
///   the cockpit's listeners; the browser's own action still happens. This
///   is the terminal build's rule for Super.
fn install_key_guard() -> Result<(), wasm_bindgen::JsValue> {
    let Some(document) = web_sys::window().and_then(|window| window.document()) else {
        return Ok(());
    };
    let callback = Closure::wrap(Box::new(move |event: web_sys::Event| {
        let Some(key) = event.dyn_ref::<web_sys::KeyboardEvent>() else {
            return;
        };
        let in_panel = event
            .target()
            .and_then(|target| target.dyn_into::<web_sys::Element>().ok())
            .and_then(|element| element.closest("#browser-controls").ok().flatten())
            .is_some();
        if in_panel {
            return;
        }
        if key.key() == "Tab" {
            event.prevent_default();
        }
        if key.meta_key() && key.key().chars().count() == 1 {
            event.stop_propagation();
        }
    }) as Box<dyn FnMut(_)>);
    document
        .add_event_listener_with_callback_and_bool(
            "keydown",
            callback.as_ref().unchecked_ref(),
            true,
        )
        .map_err(|_| wasm_bindgen::JsValue::from_str("could not attach browser key guard"))?;
    callback.forget();
    Ok(())
}

fn install_document_key_listener(
    runtime: EffectExecutor,
    key_handled: Rc<Cell<bool>>,
) -> Result<(), wasm_bindgen::JsValue> {
    let Some(document) = web_sys::window().and_then(|window| window.document()) else {
        return Ok(());
    };
    let callback = Closure::wrap(Box::new(move |event: web_sys::Event| {
        if key_handled.replace(false) {
            return;
        }
        let Ok(event) = event.dyn_into::<web_sys::KeyboardEvent>() else {
            return;
        };
        let event: KeyEvent = event.into();
        let Some(key) = translate(&event) else {
            return;
        };
        runtime.key(key);
    }) as Box<dyn FnMut(_)>);
    document
        .add_event_listener_with_callback("keydown", callback.as_ref().unchecked_ref())
        .map_err(|_| wasm_bindgen::JsValue::from_str("could not attach browser key listener"))?;
    callback.forget();
    Ok(())
}

/// The wall clock, in milliseconds since the Unix epoch: `Date.now()`, the
/// clock the terminal's `SystemTime` reads.
///
/// Not `timeOrigin + performance.now()`: that is the page's start plus a
/// monotonic span, which stops tracking the wall clock after a suspend or a
/// clock step, so job ages drifted from the terminal's.
#[cfg(target_arch = "wasm32")]
fn wall_clock_ms() -> Option<u64> {
    let epoch_ms = wasm_bindgen_futures::js_sys::Date::now();
    if epoch_ms.is_finite() && epoch_ms >= 0.0 {
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        Some(epoch_ms as u64)
    } else {
        None
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn wall_clock_ms() -> Option<u64> {
    None
}

/// The page's monotonic clock in milliseconds, for the age of what a failed
/// refresh leaves on screen: `performance.now()` does not jump when the wall
/// clock is set, which is the same reason the terminal uses `Instant`.
#[cfg(target_arch = "wasm32")]
fn monotonic_ms() -> u64 {
    let now = web_sys::window()
        .and_then(|w| w.performance())
        .map_or(0.0, |p| p.now());
    if now.is_finite() && now >= 0.0 {
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let now = now as u64;
        now
    } else {
        0
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn monotonic_ms() -> u64 {
    0
}

/// How long the e-ink mode leaves the screen alone between repaints.
///
/// Two seconds: slow enough that a page of text settles and stops ghosting,
/// fast enough that a job finishing is noticed before you wonder whether the
/// thing is broken.
const EINK_REPAINT_MS: f64 = 2_000.0;

/// How long a still cockpit goes between repaints outside the e-ink mode.
///
/// Nothing on screen changes unless a key, an answer or a layout change says
/// so, except the labels that read the clock — job ages, the refresh
/// countdown, a plan's expiry — and all of those count whole seconds. Two
/// repaints a second keep them honest without a label ever skipping a second
/// (one a second drifts against animation frames and skips one now and then);
/// sixty rebuilt the whole view (the log view lowercases every line it holds)
/// for a screen that had not changed, which on a phone is the battery.
const IDLE_REPAINT_MS: f64 = 500.0;

/// Whether an animation frame outside the e-ink mode is worth drawing.
///
/// `dirty` is something having changed the app since the last draw, `forced` a
/// layout change (the backend rebuilds a blank grid), and `last_draw` when the
/// last frame was drawn, on `performance.now()`'s clock. A change draws on the
/// very next frame, so a key press costs no latency; otherwise only the clock
/// labels ask, twice a second.
fn should_draw(dirty: bool, forced: bool, now: f64, last_draw: Option<f64>) -> bool {
    forced || dirty || last_draw.is_none_or(|last| now - last >= IDLE_REPAINT_MS)
}

/// The painter's pacing: the e-ink throttle when that mode is on, the change
/// gate above otherwise.
#[derive(Debug, Default)]
struct FramePacing {
    /// Present only in the e-ink mode, whose cadence is unchanged by the gate:
    /// it already paints once every two seconds, changed or not.
    eink: Option<EinkThrottle>,
    /// When a frame was last drawn.
    last_draw: Option<f64>,
}

impl FramePacing {
    /// Whether a frame at `now` may be drawn, remembering it if so.
    fn admits(&mut self, now: f64, forced: bool, dirty: bool) -> bool {
        let admitted = match self.eink.as_mut() {
            Some(throttle) => forced || throttle.admits(now),
            None => should_draw(dirty, forced, now, self.last_draw),
        };
        if admitted {
            self.last_draw = Some(now);
        }
        admitted
    }
}

/// The value a query string gives for `key`, if it gives one.
///
/// Small enough to be obvious and separate enough to be tested: a browser test
/// cannot set the page's query string, so the parsing lives here and the two
/// callers below only supply `location.search`.
fn query_value<'a>(search: &'a str, key: &str) -> Option<&'a str> {
    search
        .trim_start_matches('?')
        .split('&')
        .find_map(|pair| pair.strip_prefix(key)?.strip_prefix('='))
}

/// The query string with the `token` parameter taken out, ready to put back on
/// the address bar.
///
/// Empty when nothing else was asked for. Removing the *whole* query is what
/// this replaces, and it silently threw away the other parameter the page
/// takes: a first visit to `?token=…&theme=eink` — a QR code onto an e-reader,
/// which is the case both features exist for — kept the token and lost the
/// theme, because the token convenience rewrites the URL before the theme is
/// read.
fn without_token(search: &str) -> String {
    let rest: Vec<&str> = search
        .trim_start_matches('?')
        .split('&')
        // `token=` and nothing else: a bare `token` with no value is not what
        // `query_value` reads, so it is somebody else's parameter and stays.
        .filter(|pair| !pair.is_empty() && !pair.starts_with("token="))
        .collect();
    if rest.is_empty() {
        String::new()
    } else {
        format!("?{}", rest.join("&"))
    }
}

/// The e-ink repaint clock: how the throttle decides to let a frame through.
///
/// `draw_web` runs on `requestAnimationFrame`, so the decision is made sixty
/// times a second and has to be cheap; it is also the whole of the low-refresh
/// mode's behaviour, which is why it is a value with a method rather than two
/// captured locals inside the draw closure.
#[derive(Debug, Default)]
struct EinkThrottle {
    /// When the last frame was let through, on `performance.now()`'s clock.
    last_paint: Option<f64>,
}

impl EinkThrottle {
    /// Milliseconds from `now` until a frame may next be painted, rounded up
    /// so a timer set for it never fires early; none before the first paint.
    fn wait_ms(&self, now: f64) -> i32 {
        let wait = self
            .last_paint
            .map_or(0.0, |last| last + EINK_REPAINT_MS - now)
            .clamp(0.0, EINK_REPAINT_MS)
            .ceil();
        // Clamped to two seconds above, so the cast cannot truncate.
        #[allow(clippy::cast_possible_truncation)]
        let wait = wait as i32;
        wait
    }

    /// Whether a frame at `now` may be painted, remembering it if so.
    fn admits(&mut self, now: f64) -> bool {
        match self.last_paint {
            None => {
                self.last_paint = Some(now);
                true
            }
            Some(last) if now - last >= EINK_REPAINT_MS => {
                self.last_paint = Some(now);
                true
            }
            Some(_) => false,
        }
    }
}

/// Whether the page was asked for the e-ink mode.
///
/// `?theme=eink`, remembered in `localStorage` afterwards — an e-reader is a
/// device you come back to, and typing a query parameter on one is unpleasant
/// enough to be worth doing once. `?theme=` with anything else clears it, so
/// the setting is reversible from the same place it was set.
fn eink_requested() -> bool {
    let Some(window) = web_sys::window() else {
        return false;
    };
    let storage = window.local_storage().ok().flatten();
    let asked = query_value(&window.location().search().unwrap_or_default(), "theme")
        .map(ToOwned::to_owned);

    match asked {
        Some(theme) => {
            let eink = theme == "eink";
            if let Some(storage) = &storage {
                if eink {
                    let _ = storage.set_item(THEME_KEY, "eink");
                } else {
                    let _ = storage.remove_item(THEME_KEY);
                }
            }
            eink
        }
        None => storage
            .and_then(|s| s.get_item(THEME_KEY).ok().flatten())
            .is_some_and(|t| t == "eink"),
    }
}

/// Where the theme choice is kept between visits.
const THEME_KEY: &str = "spacedeck.theme";

/// The API's base URL and the bearer token, with where the token came from.
struct PageCredentials {
    base: String,
    token: String,
    /// Typed or taken from the URL on this load, and not yet accepted by the
    /// server — so not yet in `localStorage`.
    unsaved: bool,
    /// The token `localStorage` holds, which an unsaved one may shadow.
    saved: String,
}

/// The API's base URL, and the bearer token to use with it.
///
/// A `?token=` parameter wins, then a token the page's field handed over for
/// this load, then the one kept in `localStorage`. A URL token is *removed from
/// the URL* at once: an address bar is not a secret store, and what is in it
/// reaches history, screenshots and the referrer of the next link followed.
/// Neither a URL token nor a typed one is stored here; the executor stores it
/// after the server's first successful answer.
fn page_credentials() -> PageCredentials {
    let Some(window) = web_sys::window() else {
        return PageCredentials {
            base: String::new(),
            token: String::new(),
            unsaved: false,
            saved: String::new(),
        };
    };
    let location = window.location();
    let pathname = location.pathname().unwrap_or_else(|_| "/".into());
    let base = location
        .origin()
        .map_or_else(|_| String::from("."), |origin| api_base(&origin, &pathname));

    let stored = window
        .local_storage()
        .ok()
        .flatten()
        .and_then(|s| s.get_item(TOKEN_KEY).ok().flatten())
        .unwrap_or_default();
    // Read and removed together: the hand-off is for exactly one load.
    let handed = window
        .document()
        .and_then(|document| document.document_element())
        .and_then(|root| {
            let value = root.get_attribute(PENDING_TOKEN_ATTRIBUTE);
            let _ = root.remove_attribute(PENDING_TOKEN_ATTRIBUTE);
            value
        })
        .filter(|value| !value.is_empty());

    // The page strips `?token=` before this module loads; reading it here as
    // well keeps a page served without that script (an older shell a browser
    // still holds) from leaving the token in the address bar.
    let search = location.search().unwrap_or_default();
    let from_url = query_value(&search, "token").map(decode_query_component);
    if from_url.is_some()
        && let Ok(history) = window.history()
    {
        let kept = without_token(&search);
        let _ = history.replace_state_with_url(
            &wasm_bindgen::JsValue::NULL,
            "",
            Some(&format!("{pathname}{kept}")),
        );
    }
    match from_url.or(handed) {
        Some(token) => PageCredentials {
            base,
            unsaved: !token.is_empty(),
            token,
            saved: stored,
        },
        None => PageCredentials {
            base,
            token: stored.clone(),
            unsaved: false,
            saved: stored,
        },
    }
}

/// The API base for a page at `pathname`: the page's own directory.
///
/// Not the origin. Behind a reverse proxy that mounts the cockpit under a path
/// (`tailscale serve --set-path /deck`), the shell, worker and bundle all
/// loaded through relative URLs while every API call went to the origin's root
/// and was answered 404 by the proxy. The directory is what the browser
/// resolved `./cockpit.js` against, so the API is found where the bundle was.
fn api_base(origin: &str, pathname: &str) -> String {
    let directory = pathname.rfind('/').map_or("", |slash| &pathname[..slash]);
    format!("{origin}{directory}")
}

/// Decodes the percent escapes a browser leaves in `location.search`.
///
/// Tokens are opaque values, so `+` remains `+`; it is not a space unless the
/// caller explicitly percent-encoded it as `%20`. Malformed escapes and
/// invalid UTF-8 stay encoded rather than being replaced with a different
/// credential.
fn decode_query_component(value: &str) -> String {
    fn hex(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }

    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let (Some(high), Some(low)) = (hex(bytes[index + 1]), hex(bytes[index + 2]))
        {
            decoded.push(high * 16 + low);
            index += 3;
            continue;
        }
        decoded.push(bytes[index]);
        index += 1;
    }
    String::from_utf8(decoded).unwrap_or_else(|_| value.to_owned())
}

/// Reports whether the browser can retain this app's token.
///
/// Private browsing and blocked third-party storage can make
/// `local_storage()` succeed while a read still throws. The token remains
/// usable for the current page in that case, but promising persistence would
/// make the next reload look like a lost login.
fn browser_storage_problem() -> Option<&'static str> {
    let Some(window) = web_sys::window() else {
        return Some("browser storage is unavailable");
    };
    let Ok(Some(storage)) = window.local_storage() else {
        return Some("browser storage is unavailable");
    };
    if storage.get_item(TOKEN_KEY).is_err() {
        Some("browser storage refused the read")
    } else {
        None
    }
}

/// Reads the caller-private watch identity prepared by the served shell.
///
/// `WebCrypto` is used in the page because the core model intentionally does not
/// provide a wasm-only random source. An absent or malformed value leaves watch
/// effects unavailable with a typed status instead of sending a predictable
/// credential to the server.
#[cfg(target_arch = "wasm32")]
fn browser_watch_control_id() -> Result<spacedeck_tui::ops::WatchControlId, String> {
    let value = web_sys::window()
        .and_then(|window| window.document())
        .and_then(|document| document.document_element())
        .and_then(|root| root.get_attribute(WATCH_CONTROL_ATTRIBUTE))
        .ok_or_else(|| "browser watch identity is unavailable".to_owned())?;
    spacedeck_tui::ops::WatchControlId::new(value).map_err(|error| error.to_string())
}

#[cfg(not(target_arch = "wasm32"))]
fn browser_watch_control_id() -> Result<spacedeck_tui::ops::WatchControlId, String> {
    Err("browser watch identity is unavailable".to_owned())
}

/// Maps a browser key event onto the cockpit's own small vocabulary.
///
/// Deliberately the same vocabulary the terminal build maps crossterm onto, so
/// the state machine cannot tell which target it is running on.
///
/// A Ctrl- or Alt-modified character maps to nothing, as in the terminal
/// build: a browser or OS chord (Ctrl-W, Alt-D) is not the bare letter's
/// action. Both modifiers together are kept, because that is how Windows
/// browsers report `AltGr`, which types `@`, `{` or `|` on many layouts.
fn translate(event: &KeyEvent) -> Option<Key> {
    if matches!(event.code, KeyCode::Char(_)) && (event.ctrl != event.alt) {
        return None;
    }
    Some(match event.code {
        KeyCode::Char(c) => Key::Char(c),
        KeyCode::Enter => Key::Enter,
        KeyCode::Esc => Key::Esc,
        // The browser reports Shift-Tab as Tab with `shift` set, where a
        // terminal reports a key of its own. Without this arm Shift-Tab went
        // forward in the browser and back in the terminal.
        KeyCode::Tab if event.shift => Key::BackTab,
        KeyCode::Tab => Key::Tab,
        KeyCode::Backspace => Key::Backspace,
        KeyCode::Up => Key::Up,
        KeyCode::Down => Key::Down,
        _ => return None,
    })
}

/// A request class. One request per class is enough to keep a slow browser
/// tab bounded while still allowing a fleet sweep, a job sweep and one detail
/// read to overlap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum RequestSlot {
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
struct SelectionFlags(u8);

impl SelectionFlags {
    const LOG_STDERR: u8 = 1 << 0;
    const FOLLOW: u8 = 1 << 1;
    const JOBS_ALL: u8 = 1 << 2;
    const SHOW_FREE: u8 = 1 << 3;
    const GPUS_ONLY: u8 = 1 << 4;
    const GROUP_BY_MANIFEST: u8 = 1 << 5;
    const SUBMIT_DRAIN: u8 = 1 << 6;
    /// The submit modal's inline mode: the manifest is the TOML in the grid.
    const SUBMIT_TEXT_MODE: u8 = 1 << 7;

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

    fn contains(self, flag: u8) -> bool {
        self.0 & flag != 0
    }
}

/// The state a response was looking at when it was started.
#[derive(Clone, PartialEq, Eq)]
struct SelectionSnapshot {
    view: View,
    filter: String,
    host: Option<String>,
    job: Option<String>,
    session: Option<(String, String)>,
    profile: Option<String>,
    sync_on: Option<String>,
    plan: Option<String>,
    watch_operation: Option<String>,
    watch_control_id: Option<spacedeck_tui::ops::WatchControlId>,
    log_job: Option<String>,
    log_offset: u64,
    log_generation: u64,
    flags: SelectionFlags,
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
    run_cwd: String,
    run_env: String,
    submit_token: String,
    submit_text: String,
    input: Option<spacedeck_tui::app::Input>,
    overlay: spacedeck_tui::app::OverlayKind,
}

impl SelectionSnapshot {
    fn from_app(app: &App) -> Self {
        Self {
            view: app.view,
            filter: app.filter.clone(),
            host: app.selected_host().map(|host| host.host.clone()),
            job: app.selected_job().map(|job| job.id.clone()),
            session: app
                .selected_session()
                .map(|session| (session.host.clone(), session.name.clone())),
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
                spacedeck_tui::app::Overlay::None => spacedeck_tui::app::OverlayKind::None,
                spacedeck_tui::app::Overlay::Help => spacedeck_tui::app::OverlayKind::Help,
                spacedeck_tui::app::Overlay::Confirm { .. } => {
                    spacedeck_tui::app::OverlayKind::Confirm
                }
                spacedeck_tui::app::Overlay::Detail { .. } => {
                    spacedeck_tui::app::OverlayKind::Detail
                }
                spacedeck_tui::app::Overlay::Submit => spacedeck_tui::app::OverlayKind::Submit,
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
                spacedeck_tui::app::InputKind::Run(
                    spacedeck_tui::app::RunField::Cwd | spacedeck_tui::app::RunField::Env
                ) | spacedeck_tui::app::InputKind::SubmitToken
                    | spacedeck_tui::app::InputKind::SubmitText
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
                spacedeck_tui::app::InputKind::Run(spacedeck_tui::app::RunField::Cwd) => {
                    cwd = input.buffer.as_str();
                }
                spacedeck_tui::app::InputKind::Run(spacedeck_tui::app::RunField::Env) => {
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
struct RequestTicket {
    id: u64,
    slot: RequestSlot,
    selection: SelectionSnapshot,
    selection_generation: u64,
    private_generation: u64,
    mutation_generation: u64,
    mutation: bool,
    /// The approval consumed by this request, retained if private state is
    /// cleared while the request is in flight.
    approved_plan_token: Option<String>,
    /// Bounded watch starts retain their reply so logout can stop the handle.
    watch_start: bool,
    /// The shared TUI fence, when this ticket was started by the executor.
    /// Keeping it here makes native and browser completions use the same
    /// selection/mutation contract; the private fields above add the browser's
    /// bounded queue and are directly unit-tested in this crate.
    shared: Option<spacedeck_tui::app::RequestTicket>,
}

/// Browser request bookkeeping. It is deliberately separate from `App::busy`:
/// one task completing cannot clear a marker belonging to another task.
struct RequestBook {
    next_id: u64,
    active: BTreeMap<RequestSlot, RequestTicket>,
    abort_handles: BTreeMap<RequestSlot, futures::future::AbortHandle>,
    deferred: BTreeMap<RequestSlot, Effect>,
    last_selection: Option<SelectionSnapshot>,
    selection_generations: BTreeMap<RequestSlot, u64>,
    private_generation: u64,
    mutation_generation: u64,
    enabled: bool,
    visible: bool,
}

impl RequestBook {
    fn new(enabled: bool) -> Self {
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

    fn observe(&mut self, app: &App) -> SelectionSnapshot {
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

    fn begin(&mut self, app: &App, slot: RequestSlot, mutation: bool) -> Option<RequestTicket> {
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

    fn defer(&mut self, effect: Effect) {
        let slot = request_kind(&effect).0;
        self.deferred.insert(slot, effect);
    }

    fn attach_abort(
        &mut self,
        ticket: &RequestTicket,
        handle: futures::future::AbortHandle,
    ) -> bool {
        let Some(current) = self.active.get(&ticket.slot) else {
            return false;
        };
        if current.id != ticket.id {
            return false;
        }
        self.abort_handles.insert(ticket.slot, handle);
        true
    }

    fn take_deferred(&mut self) -> Option<Effect> {
        let slot = self.deferred.keys().next().copied()?;
        self.deferred.remove(&slot)
    }

    fn finish(&mut self, ticket: &RequestTicket) -> bool {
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
    fn attach_shared(
        &mut self,
        ticket: &RequestTicket,
        shared: spacedeck_tui::app::RequestTicket,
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

    fn is_current(&mut self, app: &App, ticket: &RequestTicket) -> bool {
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

    fn complete_mutation(&mut self, ticket: &RequestTicket) {
        if ticket.mutation {
            self.mutation_generation = self.mutation_generation.saturating_add(1);
            // Reads waiting behind a mutation observed the pre-mutation state.
            // A fresh refresh is scheduled by the executor after completion;
            // replaying these old requests would reintroduce stale data.
            self.deferred.clear();
        }
    }

    fn busy(&self) -> bool {
        !self.active.is_empty()
    }

    fn forget(&mut self) -> (Vec<RequestTicket>, Vec<futures::future::AbortHandle>) {
        self.enabled = false;
        let mut active = self.active.values().cloned().collect::<Vec<_>>();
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
    fn clear_private(&mut self) {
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

fn effect_contains_private_input(effect: &Effect) -> bool {
    match effect {
        Effect::Run { .. } | Effect::ConfirmRun { .. } | Effect::Submit { .. } => true,
        Effect::Confirm { then, .. } => effect_contains_private_input(then),
        _ => false,
    }
}

fn pending_has_token(pending: &PendingPlans, token: &str) -> bool {
    let has = |plan: &Option<PendingPlan>| match plan {
        Some(PendingPlan::Run { token: value, .. }) => value == token,
        Some(PendingPlan::Sync { request, .. }) => request.plan_token.as_deref() == Some(token),
        Some(PendingPlan::Submit { request, .. }) => request.plan_token.as_deref() == Some(token),
        Some(PendingPlan::Resume { request, .. }) => request.plan_token.as_deref() == Some(token),
        Some(PendingPlan::Watch { request, .. }) => request.plan_token.as_deref() == Some(token),
        Some(PendingPlan::Cancel { request, .. }) => request.plan_token.as_deref() == Some(token),
        Some(PendingPlan::Wake { request, .. }) => request.plan_token.as_deref() == Some(token),
        None => false,
    };
    has(&pending.run)
        || has(&pending.sync)
        || has(&pending.submit)
        || has(&pending.resume)
        || has(&pending.watch)
        || has(&pending.cancel)
        || has(&pending.wake)
}

fn held_plan_tokens(app: &App, pending: &PendingPlans) -> Vec<String> {
    let mut tokens = Vec::new();
    if let Some(token) = &app.submit_plan_token {
        tokens.push(token.clone());
    }
    if let Some(token) = app
        .confirmation
        .as_ref()
        .and_then(|confirmation| confirmation.plan_token.as_ref())
    {
        tokens.push(token.clone());
    }
    if let Some(plan) = &app.pending_plan {
        let token = match plan {
            spacedeck_tui::PendingPlan::Submit(request) => request.plan_token.as_ref(),
            spacedeck_tui::PendingPlan::Resume(request) => request.plan_token.as_ref(),
            spacedeck_tui::PendingPlan::Sync(request) => request.plan_token.as_ref(),
            spacedeck_tui::PendingPlan::Cancel(request) => request.plan_token.as_ref(),
            spacedeck_tui::PendingPlan::Wake(request) => request.plan_token.as_ref(),
            spacedeck_tui::PendingPlan::Watch(request) => request.plan_token.as_ref(),
        };
        if let Some(token) = token {
            tokens.push(token.clone());
        }
    }
    for plan in [
        &pending.run,
        &pending.sync,
        &pending.submit,
        &pending.resume,
        &pending.watch,
        &pending.cancel,
        &pending.wake,
    ] {
        let token = match plan {
            Some(PendingPlan::Run { token, .. }) => Some(token.clone()),
            Some(PendingPlan::Sync { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Submit { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Resume { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Watch { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Cancel { request, .. }) => request.plan_token.clone(),
            Some(PendingPlan::Wake { request, .. }) => request.plan_token.clone(),
            None => None,
        };
        if let Some(token) = token {
            tokens.push(token);
        }
    }
    tokens.sort();
    tokens.dedup();
    tokens
}

fn answer_plan_token(answer: &BrowserAnswer) -> Option<String> {
    match answer {
        BrowserAnswer::Run {
            result: Ok(spacedeck_tui::ops::RunAnswer::NeedsConfirmation { token, .. }),
            ..
        } => Some(token.clone()),
        BrowserAnswer::Sync {
            result: Ok(spacedeck_tui::ops::Gated::Plan(plan)),
            ..
        } => Some(plan.token.clone()),
        BrowserAnswer::Submit {
            result: Ok(spacedeck_tui::ops::Gated::Plan(plan)),
            ..
        } => Some(plan.token.clone()),
        BrowserAnswer::Resume {
            result: Ok(spacedeck_tui::ops::Gated::Plan(plan)),
            ..
        } => Some(plan.token.clone()),
        BrowserAnswer::Cancel {
            result: Ok(spacedeck_tui::ops::Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        BrowserAnswer::Wake {
            result: Ok(spacedeck_tui::ops::Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        BrowserAnswer::WatchStart {
            result: Ok(spacedeck_tui::ops::WatchStartAnswer::Planned { plan_token, .. }),
            ..
        } => Some(plan_token.clone()),
        _ => None,
    }
}

/// Every answer produced by the browser executor. The request identity is held
/// outside this enum, so no result can accidentally be applied to a new row.
enum BrowserAnswer {
    Fleet(
        Result<Vec<spacedeck::telemetry::HostSample>, spacedeck_tui::ops::OpsError>,
        spacedeck_tui::ops::Trends,
    ),
    Jobs(Result<spacedeck_tui::ops::JobListing, spacedeck_tui::ops::OpsError>),
    Logs {
        job: String,
        result: Result<spacedeck_tui::ops::LogChunk, spacedeck_tui::ops::OpsError>,
    },
    Sessions(
        Result<
            spacedeck_tui::ops::Listing<spacedeck_tui::ops::SessionRow>,
            spacedeck_tui::ops::OpsError,
        >,
    ),
    Peek {
        host: String,
        session: String,
        backend: spacedeck::session::Backend,
        result: Result<String, spacedeck_tui::ops::OpsError>,
    },
    Run {
        result: Result<spacedeck_tui::ops::RunAnswer, spacedeck_tui::ops::OpsError>,
        /// The hosts that did not run, taken from the source with the answer.
        outcomes: Vec<spacedeck::contract::HostResult>,
        host_set: String,
        command: Vec<String>,
        cwd: Option<String>,
        env: Vec<String>,
    },
    Cancel {
        result: Result<spacedeck_tui::ops::CancelAnswer, spacedeck_tui::ops::OpsError>,
    },
    Ping(Result<String, spacedeck_tui::ops::OpsError>),
    FreeSlots(
        Result<BTreeMap<String, spacedeck_tui::ops::CapacityRow>, spacedeck_tui::ops::OpsError>,
    ),
    IdleGpus(Result<BTreeMap<String, usize>, spacedeck_tui::ops::OpsError>),
    Wake {
        result: Result<spacedeck_tui::ops::WakeAnswer, spacedeck_tui::ops::OpsError>,
    },
    Ledger(
        Result<
            spacedeck_tui::ops::Counted<spacedeck_tui::ops::LedgerRow>,
            spacedeck_tui::ops::OpsError,
        >,
    ),
    Checks(Result<Vec<spacedeck_tui::ops::CheckRow>, spacedeck_tui::ops::OpsError>),
    HostDetail {
        host: String,
        result: Result<Vec<(String, String)>, spacedeck_tui::ops::OpsError>,
    },
    JobDetail(Result<spacedeck_tui::ops::JobDetail, spacedeck_tui::ops::OpsError>),
    History(
        Result<
            spacedeck_tui::ops::Counted<spacedeck_tui::ops::HistoryRow>,
            spacedeck_tui::ops::OpsError,
        >,
    ),
    Sync {
        request: spacedeck_tui::ops::SyncRequest,
        result: Result<
            spacedeck_tui::ops::Gated<
                spacedeck_tui::ops::SyncAnswer,
                spacedeck_tui::ops::SyncRequest,
            >,
            spacedeck_tui::ops::OpsError,
        >,
    },
    WatchStart {
        request: spacedeck_tui::ops::WatchStartRequest,
        result: Result<spacedeck_tui::ops::WatchStartAnswer, spacedeck_tui::ops::OpsError>,
    },
    WatchStartUnavailable(spacedeck_tui::ops::OpsError),
    WatchHeartbeat(Result<spacedeck_tui::ops::WatchHeartbeat, spacedeck_tui::ops::OpsError>),
    WatchStatus(Result<spacedeck_tui::ops::WatchStatus, spacedeck_tui::ops::OpsError>),
    WatchStop(Result<spacedeck_tui::ops::WatchStopped, spacedeck_tui::ops::OpsError>),
    Submit {
        request: spacedeck_tui::ops::SubmitRequest,
        result: Result<
            spacedeck_tui::ops::Gated<
                spacedeck_tui::ops::SubmitAnswer,
                spacedeck_tui::ops::SubmitRequest,
            >,
            spacedeck_tui::ops::OpsError,
        >,
    },
    Resume {
        result: Result<
            spacedeck_tui::ops::Gated<
                spacedeck_tui::ops::ResumeAnswer,
                spacedeck_tui::ops::ResumeRequest,
            >,
            spacedeck_tui::ops::OpsError,
        >,
    },
    Plans(Result<Vec<spacedeck_tui::ops::PlanRow>, spacedeck_tui::ops::OpsError>),
    RevokePlan {
        result: Result<String, spacedeck_tui::ops::OpsError>,
        plans: Result<Vec<spacedeck_tui::ops::PlanRow>, spacedeck_tui::ops::OpsError>,
    },
    Profiles(Result<Vec<spacedeck_tui::ops::SyncRow>, spacedeck_tui::ops::OpsError>),
}

/// A server-issued plan retained only until its matching confirmation is sent.
///
/// The request contains the one-shot token and the exact text or host-set
/// selection it authorised. A later key press cannot accidentally spend a plan
/// on a different row or a changed browser manifest.
#[derive(Clone)]
enum PendingPlan {
    Run {
        host_set: String,
        command: Vec<String>,
        cwd: Option<String>,
        env: Vec<String>,
        token: String,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Sync {
        request: spacedeck_tui::ops::SyncRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Submit {
        request: spacedeck_tui::ops::SubmitRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Resume {
        request: spacedeck_tui::ops::ResumeRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Watch {
        request: spacedeck_tui::ops::WatchStartRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Cancel {
        request: spacedeck_tui::ops::CancelRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
    Wake {
        request: spacedeck_tui::ops::WakeRequest,
        selection: SelectionSnapshot,
        expires_at: u64,
    },
}

#[derive(Default)]
struct PendingPlans {
    run: Option<PendingPlan>,
    sync: Option<PendingPlan>,
    submit: Option<PendingPlan>,
    resume: Option<PendingPlan>,
    watch: Option<PendingPlan>,
    cancel: Option<PendingPlan>,
    wake: Option<PendingPlan>,
}

/// The browser's effect executor. It owns no terminal and no filesystem; all
/// data comes through the `FleetOps` seam or explicit DOM input.
#[derive(Clone)]
struct EffectExecutor {
    app: Rc<RefCell<App>>,
    ops: Rc<RefCell<Option<Rc<dyn FleetOps>>>>,
    book: Rc<RefCell<RequestBook>>,
    pending: Rc<RefCell<PendingPlans>>,
    queued_revokes: Rc<RefCell<VecDeque<String>>>,
    revoke_queue_dropped: Rc<Cell<bool>>,
    /// The token of the revocation in flight, so a repeat neither queues
    /// behind it nor is lost when a source swap or logout cancels it.
    in_flight_revoke: Rc<RefCell<Option<(u64, String)>>>,
    /// Revocations that failed retryably and wait on a browser timer.
    revoke_retries: Rc<RefCell<spacedeck_tui::app::RevokeRetries>>,
    epoch: Rc<Cell<u64>>,
    /// A typed or URL token the server has not yet accepted.
    ///
    /// Stored on the first successful answer and never before: the URL
    /// convenience used to store whatever it was given, so a wrong token was
    /// replayed on every reload, refused every time, until somebody found the
    /// control that forgets it.
    unsaved_token: Rc<RefCell<Option<String>>>,
    /// The token `localStorage` held at load, to fall back on when a typed or
    /// URL token is refused.
    saved_token: Rc<RefCell<String>>,
    /// The API base, to rebuild the data source on that fallback.
    base: Rc<RefCell<String>>,
    /// A fixed warning for an accepted page token that storage could not save.
    /// Kept with the credential state so later status updates cannot hide it.
    storage_warning: Rc<RefCell<Option<String>>>,
    /// Shared with the painter, which draws a frame only when this is set or
    /// half a second has passed. Set at each point where the page re-enters the
    /// executor — a key, an answer, a tick, a control — rather than beside
    /// each of the many writes to `app` those entries make.
    dirty: Rc<Cell<bool>>,
    /// When each view last had a good answer, for the age a failed refresh
    /// reports.
    fresh: Rc<RefCell<spacedeck_tui::adapter::Freshness>>,
    #[cfg(all(test, target_arch = "wasm32"))]
    test_completion: Rc<RefCell<Option<futures::channel::oneshot::Sender<()>>>>,
}

impl EffectExecutor {
    fn new(app: Rc<RefCell<App>>, ops: Rc<RefCell<Option<Rc<dyn FleetOps>>>>) -> Self {
        let enabled = ops.borrow().is_some();
        Self {
            app,
            ops,
            book: Rc::new(RefCell::new(RequestBook::new(enabled))),
            pending: Rc::new(RefCell::new(PendingPlans::default())),
            queued_revokes: Rc::new(RefCell::new(VecDeque::new())),
            revoke_queue_dropped: Rc::new(Cell::new(false)),
            in_flight_revoke: Rc::new(RefCell::new(None)),
            revoke_retries: Rc::new(RefCell::new(spacedeck_tui::app::RevokeRetries::default())),
            epoch: Rc::new(Cell::new(0)),
            unsaved_token: Rc::new(RefCell::new(None)),
            saved_token: Rc::new(RefCell::new(String::new())),
            base: Rc::new(RefCell::new(String::new())),
            storage_warning: Rc::new(RefCell::new(None)),
            dirty: Rc::new(Cell::new(true)),
            fresh: Rc::new(RefCell::new(spacedeck_tui::adapter::Freshness::default())),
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
    fn settle_unsaved_token(&self, answer: &BrowserAnswer) -> Option<&'static str> {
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
                "browser storage could not save the accepted token ({problem}); it remains usable on this page but will be lost on reload"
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
    fn current_http(&self) -> Option<HttpOps> {
        self.ops.borrow().as_ref()?;
        let token = self
            .unsaved_token
            .borrow()
            .clone()
            .unwrap_or_else(|| self.saved_token.borrow().clone());
        if token.is_empty() {
            return None;
        }
        HttpOps::new(&self.base.borrow(), &token).ok()
    }

    /// `r` on Sync after the profile read failed.
    ///
    /// The profiles are read once, at start, so the shared app says there is
    /// nothing to re-read — true of a list that arrived, but a failed read then
    /// stayed failed until the page was reloaded. Returns whether it asked.
    fn retry_failed_profiles(&self, key: Key) -> bool {
        {
            let app = self.app.borrow();
            let failed_sync = key == Key::Char('r')
                && app.view == View::Sync
                && app.input.is_none()
                && matches!(app.overlay, spacedeck_tui::app::Overlay::None)
                && app.watch_operation.is_none()
                && app.load_errors.contains_key(&View::Sync);
            if !failed_sync {
                return false;
            }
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

    fn key(&self, key: Key) {
        self.mark_dirty();
        if self.retry_failed_profiles(key) {
            return;
        }
        let overlay = self.app.borrow().overlay.clone();
        let plan_expired = self.app.borrow().confirmation_expired();
        // `q` on a view is the shared app's: with `Face::Browser` it says a
        // tab has nothing to quit (`app::BROWSER_QUIT*`) and returns no effect.
        // A focused inline field takes Esc and `q` for itself: Esc leaves the
        // field (the terminal keeps the typed TOML) and `q` is a letter. Only
        // a key that reaches the modal itself dismisses it.
        let had_field = self.app.borrow().input.is_some();
        let scroll = matches!(key, Key::Up | Key::Down | Key::Char('j' | 'k' | 'u' | 'd'));
        let discard_plan = match &overlay {
            spacedeck_tui::app::Overlay::Confirm { .. } => !(key == Key::Char('y') || scroll),
            // A submit plan remains valid only while the modal is untouched.
            // Enter moves it to the ordinary confirmation overlay; every other
            // key edits or dismisses the modal and must discard its token.
            // Leaving a field without typing edits nothing.
            spacedeck_tui::app::Overlay::Submit => {
                !(key == Key::Enter || (had_field && key == Key::Esc))
            }
            _ => false,
        };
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
        let dismisses_private = match overlay {
            spacedeck_tui::app::Overlay::Confirm { .. } => !(key == Key::Char('y') || scroll),
            spacedeck_tui::app::Overlay::Submit => {
                !had_field && matches!(key, Key::Esc | Key::Char('q'))
            }
            _ => false,
        };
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
            .is_some_and(|(_, active)| *active == token)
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
            let _ = browser_timeout(std::future::pending::<()>(), wait_ms).await;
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
    fn clear_private_state(&self) {
        let before = held_plan_tokens(&self.app.borrow(), &self.pending.borrow());
        self.wipe_private_state();
        let after = held_plan_tokens(&self.app.borrow(), &self.pending.borrow());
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
                spacedeck_tui::app::Overlay::Confirm { then, .. }
                    if effect_contains_private_input(then)
            ) {
                app.overlay = spacedeck_tui::app::Overlay::None;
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
    fn clear_private_inputs(&self) {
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
        let mut tokens = held_plan_tokens(&self.app.borrow(), &self.pending.borrow());
        tokens.append(&mut in_flight_approved);
        tokens.extend(self.queued_revokes.borrow_mut().drain(..));
        tokens.extend(self.revoke_retries.borrow_mut().take_all());
        // Logout has already aborted it, and the server may never have seen it.
        tokens.extend(
            self.in_flight_revoke
                .borrow_mut()
                .take()
                .map(|(_, token)| token),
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
    fn revoke_tokens(&self, mut tokens: Vec<String>, retry: bool) {
        let Some(ops) = self.ops.borrow().as_ref().cloned() else {
            // No credential authority remains after logout or token refusal.
            return;
        };
        tokens.sort();
        tokens.dedup();
        if tokens.is_empty() {
            return;
        }
        let runtime = self.clone();
        let epoch = self.epoch.get();
        wasm_bindgen_futures::spawn_local(async move {
            for token in tokens.drain(..) {
                let answer =
                    browser_timeout(ops.revoke_plan(&token), WATCH_CLEANUP_TIMEOUT_MS).await;
                if retry && runtime.epoch.get() == epoch {
                    // A timeout says nothing about the token; it may be retried.
                    let failure = match answer {
                        Some(Ok(_)) => None,
                        Some(Err(error)) => Some(error.retryable),
                        None => Some(true),
                    };
                    runtime.record_revocation(token, failure);
                }
            }
            if runtime.epoch.get() == epoch {
                runtime.mark_dirty();
            }
        });
    }

    /// Clears an old completed Run without touching a newer form edit.
    fn clear_stale_run_private(&self, ticket: &RequestTicket, answer: &BrowserAnswer) {
        let Some((cwd, env)) = completed_run_fields(answer) else {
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
        app.clear_private_run_replay_if_matches(cwd, env);
    }

    fn dispatch(&self, effect: Effect) {
        match effect {
            Effect::None => {}
            Effect::Quit => {
                let mut app = self.app.borrow_mut();
                app.quit = false;
                // Kept until the next key, like a refusal: the refresh that
                // lands a moment later would otherwise replace it unread.
                app.fail(spacedeck_tui::app::BROWSER_QUIT);
            }
            Effect::Confirm { plan, then } => {
                self.app.borrow_mut().overlay = spacedeck_tui::app::Overlay::Confirm { plan, then };
            }
            Effect::Yank(text) => self.yank(&text),
            Effect::Exec { what, .. } => self.unavailable_exec(what),
            Effect::ProposeHost { .. } | Effect::WriteHost { .. } => {
                "the browser cannot change its server-owned inventory"
                    .clone_into(&mut self.app.borrow_mut().status);
            }
            effect => self.dispatch_request(effect),
        }
        self.apply_storage_warning();
    }

    fn dispatch_request(&self, effect: Effect) {
        let (slot, mutation) = request_kind(&effect);
        let Some(ops) = self.ops.borrow().as_ref().cloned() else {
            NO_TOKEN_STATUS.clone_into(&mut self.app.borrow_mut().status);
            return;
        };
        let Some(mut ticket) = self
            .book
            .borrow_mut()
            .begin(&self.app.borrow(), slot, mutation)
        else {
            self.app.borrow_mut().busy = self.book.borrow().busy();
            if let Effect::RevokePlan { token } = effect {
                self.queue_revoke(token);
            } else if mutation {
                "request already pending or browser work is full"
                    .clone_into(&mut self.app.borrow_mut().status);
            } else {
                // A read may be retried by the completion path. Retain the
                // full effect, including its host/job/session argument, rather
                // than a bare slot that cannot reconstruct the request.
                self.book.borrow_mut().defer(effect);
            }
            return;
        };
        ticket.approved_plan_token = self.approved_plan_token(&effect);
        let shared = self
            .app
            .borrow_mut()
            .begin_request(shared_request_kind(slot), mutation);
        ticket.watch_start = matches!(
            effect,
            Effect::WatchStart { .. } | Effect::WatchGangStart { .. }
        );

        if !self
            .book
            .borrow_mut()
            .attach_shared(&ticket, shared.clone())
        {
            self.book.borrow_mut().finish(&ticket);
            self.app.borrow_mut().finish_request(&shared, false);
            return;
        }
        ticket.shared = Some(shared);
        let (abort_handle, abort_registration) = futures::future::AbortHandle::new_pair();
        if !self
            .book
            .borrow_mut()
            .attach_abort(&ticket, abort_handle.clone())
        {
            abort_handle.abort();
            if let Some(shared) = &ticket.shared {
                let _ = self.app.borrow_mut().finish_request(shared, false);
            }
            self.book.borrow_mut().finish(&ticket);
            return;
        }
        if let Effect::RevokePlan { token } = &effect {
            *self.in_flight_revoke.borrow_mut() = Some((ticket.id, token.clone()));
        }
        let ops_for_answer = Rc::clone(&ops);
        let effect_for_answer = effect.clone();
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
        wasm_bindgen_futures::spawn_local(async move {
            if runtime.epoch.get() != epoch {
                return;
            }
            let answer = futures::future::Abortable::new(
                execute_effect(ops_for_answer, effect_for_answer, context),
                abort_registration,
            )
            .await;
            let Ok(answer) = answer else {
                return;
            };
            if runtime.epoch.get() == epoch {
                runtime.finish(&ticket, answer);
            } else if let BrowserAnswer::WatchStart {
                request,
                result: Ok(spacedeck_tui::ops::WatchStartAnswer::Started(started)),
            } = answer
            {
                // Logout already cleared the app. Only this bounded task owns
                // the old source/identity; no stale answer may restore them.
                if let Ok(control) = spacedeck_tui::ops::WatchControlRequest::new(
                    started.operation_id,
                    request.control_id,
                ) {
                    runtime.cleanup_watch(ops, control, WATCH_CLEANUP_TIMEOUT_MS);
                }
            }
        });
    }

    fn load_profiles(&self, http: HttpOps) {
        let Some(mut ticket) =
            self.book
                .borrow_mut()
                .begin(&self.app.borrow(), RequestSlot::Profiles, false)
        else {
            return;
        };
        let shared = self
            .app
            .borrow_mut()
            .begin_request(shared_request_kind(RequestSlot::Profiles), false);
        if !self
            .book
            .borrow_mut()
            .attach_shared(&ticket, shared.clone())
        {
            self.book.borrow_mut().finish(&ticket);
            self.app.borrow_mut().finish_request(&shared, false);
            return;
        }
        ticket.shared = Some(shared);
        let (abort_handle, abort_registration) = futures::future::AbortHandle::new_pair();
        if !self
            .book
            .borrow_mut()
            .attach_abort(&ticket, abort_handle.clone())
        {
            abort_handle.abort();
            if let Some(shared) = &ticket.shared {
                let _ = self.app.borrow_mut().finish_request(shared, false);
            }
            self.book.borrow_mut().finish(&ticket);
            return;
        }
        let epoch = self.epoch.get();
        let runtime = self.clone();
        wasm_bindgen_futures::spawn_local(async move {
            let answer = futures::future::Abortable::new(
                async { BrowserAnswer::Profiles(http.fetch_sync_profiles().await) },
                abort_registration,
            )
            .await;
            let Ok(answer) = answer else {
                return;
            };
            if runtime.epoch.get() == epoch {
                runtime.finish(&ticket, answer);
            }
        });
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
                format!("{host}: open a shell from the terminal cockpit; a browser cannot")
            }
            spacedeck_tui::ExecTarget::Attach { host, session, .. } => {
                format!("{host}/{session}: attach from the terminal cockpit; a browser cannot")
            }
            spacedeck_tui::ExecTarget::EditConfig
            | spacedeck_tui::ExecTarget::EditManifest { .. }
            | spacedeck_tui::ExecTarget::EditLog { .. }
            | spacedeck_tui::ExecTarget::EditOutput { .. } => {
                "editing happens on the machine holding the file, not in a browser".to_owned()
            }
        };
        self.app.borrow_mut().status = status;
    }

    fn install_browser_controls(&self) {
        let Some(document) = web_sys::window().and_then(|window| window.document()) else {
            return;
        };
        let Some(button) = document.get_element_by_id("forget-token") else {
            return;
        };
        let Ok(button) = button.dyn_into::<web_sys::HtmlElement>() else {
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
    fn token_refused(&self) {
        self.clear_storage_warning();
        let unsaved = self.unsaved_token.borrow_mut().take();
        let saved = self.saved_token.borrow().clone();
        let fallback = unsaved
            .as_ref()
            .filter(|refused| !saved.is_empty() && **refused != saved)
            .and_then(|_| HttpOps::new(&self.base.borrow(), &saved).ok());
        let message = match (&unsaved, &fallback) {
            (Some(_), Some(_)) => TOKEN_REFUSED_SAVED_KEPT,
            (Some(_), None) => TOKEN_REFUSED_UNSAVED,
            (None, _) => TOKEN_REFUSED_SAVED,
        };
        let profiles = fallback
            .as_ref()
            .and_then(|_| HttpOps::new(&self.base.borrow(), &saved).ok());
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
    fn replace_source(&self, ops: Option<Rc<dyn FleetOps>>) {
        self.epoch.set(self.epoch.get().saturating_add(1));
        let (cancelled, abort_handles) = self.book.borrow_mut().forget();
        let approved = cancelled
            .iter()
            .filter_map(|ticket| ticket.approved_plan_token.clone())
            .collect::<Vec<_>>();
        for handle in abort_handles {
            handle.abort();
        }
        {
            let mut app = self.app.borrow_mut();
            for ticket in cancelled {
                if let Some(shared) = ticket.shared {
                    let _ = app.finish_request(&shared, false);
                }
            }
            app.busy = false;
        }
        self.book.borrow_mut().enabled = ops.is_some();
        *self.ops.borrow_mut() = ops;
        // A revocation the swap cancelled may never have reached the server;
        // it goes first under the new source, ahead of those queued behind it.
        let cancelled_revoke = self.in_flight_revoke.borrow_mut().take();
        if let Some((_, token)) = cancelled_revoke {
            let mut queue = self.queued_revokes.borrow_mut();
            if queue.len() < MAX_QUEUED_REVOKES {
                if !queue.contains(&token) {
                    queue.push_front(token);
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

    fn forget_token(&self) {
        self.mark_dirty();
        let watch = {
            let app = self.app.borrow();
            app.watch_operation
                .clone()
                .zip(app.watch_control_id.clone())
                .and_then(|(operation, control)| {
                    spacedeck_tui::ops::WatchControlRequest::new(operation, control).ok()
                })
                .zip(self.ops.borrow().as_ref().cloned())
        };
        let watch_pending = self
            .book
            .borrow()
            .active
            .values()
            .any(|ticket| ticket.watch_start);
        let storage_error =
            match web_sys::window().and_then(|window| window.local_storage().ok().flatten()) {
                None => Some("browser storage is unavailable"),
                Some(storage) if storage.remove_item(TOKEN_KEY).is_err() => {
                    Some("browser storage refused the change")
                }
                Some(_) => None,
            };
        self.clear_storage_warning();
        self.epoch.set(self.epoch.get().saturating_add(1));
        let (cancelled, abort_handles) = self.book.borrow_mut().forget();
        let in_flight_approved = cancelled
            .iter()
            .filter_map(|ticket| ticket.approved_plan_token.clone())
            .collect::<Vec<_>>();
        for handle in abort_handles {
            handle.abort();
        }
        self.clear_private_inputs();
        if let Some(root) = web_sys::window()
            .and_then(|window| window.document())
            .and_then(|document| document.document_element())
        {
            let _ = root.remove_attribute(WATCH_CONTROL_ATTRIBUTE);
        }
        let cancelled_count = cancelled
            .iter()
            .filter(|ticket| !ticket.watch_start)
            .count();
        let cancelled_mutation = cancelled
            .iter()
            .any(|ticket| ticket.mutation && !ticket.watch_start);
        {
            let mut app = self.app.borrow_mut();
            for ticket in cancelled {
                if let Some(shared) = ticket.shared {
                    let _ = app.finish_request(&shared, false);
                }
            }
        }
        // The private wipe above revoked the Run and Submit plans it dropped;
        // every other plan is dropped here, with the source that could revoke it.
        self.revoke_held_plans(in_flight_approved);
        *self.pending.borrow_mut() = PendingPlans::default();
        self.unsaved_token.borrow_mut().take();
        self.saved_token.borrow_mut().clear();
        self.ops.borrow_mut().take();
        let mut app = self.app.borrow_mut();
        app.overlay = spacedeck_tui::app::Overlay::None;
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
        let mut message = if let Some(error) = storage_error {
            format!(
                "token forgotten for this page; {error}; clear the saved token in browser settings"
            )
        } else {
            "token forgotten; reload with a new token to reconnect".to_owned()
        };
        if cancelled_count > 0 {
            message.push_str("; cancelled ");
            message.push_str(&cancelled_count.to_string());
            message.push_str(" active request(s)");
            if cancelled_mutation {
                message.push_str(
                    "; a request already sent may have completed; its server-side effect is unknown",
                );
            }
        }
        if watch.is_some() || watch_pending {
            message.push_str(WATCH_CLEANUP_PENDING);
        }
        app.fail(message);
        drop(app);
        if let Some((request, ops)) = watch {
            self.cleanup_watch(ops, request, WATCH_CLEANUP_TIMEOUT_MS);
        }
    }

    fn cleanup_watch(
        &self,
        ops: Rc<dyn FleetOps>,
        request: spacedeck_tui::ops::WatchControlRequest,
        timeout_ms: i32,
    ) {
        let runtime = self.clone();
        let epoch = self.epoch.get();
        wasm_bindgen_futures::spawn_local(async move {
            let result = browser_timeout(ops.watch_stop(&request), timeout_ms).await;
            if runtime.epoch.get() != epoch || runtime.ops.borrow().is_some() {
                return;
            }
            let message = match result {
                Some(Ok(stopped)) if stopped.operation_id == request.operation_id => {
                    if stopped.detached {
                        "watch supervision detached; jobs remain running"
                    } else {
                        "watch stop acknowledged"
                    }
                }
                _ => "watch cleanup unconfirmed; the server lease remains the fallback",
            };
            runtime.mark_dirty();
            let mut app = runtime.app.borrow_mut();
            let status = format!(
                "{}; {message}",
                app.status.replace(WATCH_CLEANUP_PENDING, "")
            );
            app.fail(status);
            drop(app);
            runtime.apply_storage_warning();
        });
    }

    fn install_visibility_refresh(&self) {
        let Some(window) = web_sys::window() else {
            return;
        };
        if let Some(document) = window.document() {
            // `visibilitychange` is not guaranteed to fire for the initial
            // page state. Seed the gate before the interval can queue work, so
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
        self.refresh_due(false);
    }

    fn refresh_now(&self) {
        self.refresh_due(true);
    }

    fn schedule_refresh_clock(&self) {
        self.schedule_refresh_clock_at(wall_clock_ms());
    }

    fn schedule_refresh_clock_at(&self, now: Option<u64>) {
        if let Some(now) = now {
            self.app.borrow_mut().schedule_refresh(
                now,
                std::time::Duration::from_millis(u64::try_from(REFRESH_INTERVAL_MS).unwrap_or(0)),
            );
        }
    }

    fn visibility_changed(&self, hidden: bool) {
        self.visibility_changed_at(hidden, wall_clock_ms());
    }

    fn visibility_changed_at(&self, hidden: bool, now: Option<u64>) {
        let became_visible = {
            let mut book = self.book.borrow_mut();
            let was_visible = book.visible;
            book.visible = !hidden;
            !was_visible && book.visible
        };
        if became_visible {
            self.refresh_due_at(true, now);
        }
    }

    fn refresh_due(&self, force: bool) {
        self.refresh_due_at(force, wall_clock_ms());
    }

    fn refresh_due_at(&self, force: bool, now: Option<u64>) {
        // The interval and a tab becoming visible both arrive here.
        self.mark_dirty();
        // Nothing to refresh from, and nothing to say beyond the no-token
        // sentence already on the status line: a tick used to replace it.
        if self.ops.borrow().is_none() {
            return;
        }
        if force {
            self.schedule_refresh_clock_at(now);
        } else if let Some(now) = now {
            let due = self.app.borrow().refresh_deadline_ms;
            if due.is_some_and(|deadline| now < deadline) {
                return;
            }
            self.app.borrow_mut().schedule_refresh(
                now,
                std::time::Duration::from_millis(u64::try_from(REFRESH_INTERVAL_MS).unwrap_or(0)),
            );
        }
        let Some(effect) = self.refresh_effect() else {
            return;
        };
        let watch_effect = if matches!(&effect, Effect::RefreshJobs) {
            self.jobs_watch_effect()
        } else {
            None
        };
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

    fn refresh_effect(&self) -> Option<Effect> {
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
            spacedeck_tui::app::Overlay::Confirm { .. }
                | spacedeck_tui::app::Overlay::Submit
                | spacedeck_tui::app::Overlay::Help
        ) {
            return None;
        }
        if matches!(app.overlay, spacedeck_tui::app::Overlay::Detail { .. }) {
            // `repeek`, not `follow`: pausing a peek must not pause a log
            // follow on another tab, and the reverse (TUI parity).
            return if app.view == View::Sessions && app.repeek {
                app.last_peek
                    .as_ref()
                    .map(|(host, session, backend)| Effect::Peek {
                        host: host.clone(),
                        session: session.clone(),
                        backend: *backend,
                    })
            } else {
                None
            };
        }
        match app.view {
            View::Fleet => Some(Effect::RefreshFleet),
            View::Jobs => Some(Effect::RefreshJobs),
            View::Logs if app.follow && app.log_job.is_some() => Some(Effect::FetchLogs),
            View::Sessions if matches!(app.overlay, spacedeck_tui::app::Overlay::None) => {
                Some(Effect::RefreshSessions)
            }
            View::Sync
                if app.watch_operation.is_some()
                    && app.watch_lifecycle.is_some_and(|lifecycle| {
                        matches!(
                            lifecycle,
                            spacedeck_tui::ops::WatchLifecycle::Starting
                                | spacedeck_tui::ops::WatchLifecycle::Running
                        )
                    }) =>
            {
                Some(Effect::WatchHeartbeat)
            }
            View::Sync if app.watch_operation.is_some() => None,
            _ => None,
        }
    }

    /// Jobs are the one view whose rows identify a gang watch target. Keep the
    /// table fresh beside the lease heartbeat so a browser does not show a
    /// stale running rank while the server is already reporting progress.
    fn jobs_watch_effect(&self) -> Option<Effect> {
        let app = self.app.borrow();
        if app.view != View::Jobs {
            return None;
        }
        if app.watch_operation.is_some()
            && app
                .watch_lifecycle
                .is_some_and(spacedeck_tui::ops::WatchLifecycle::attached)
        {
            Some(Effect::WatchHeartbeat)
        } else {
            None
        }
    }

    fn finish(&self, ticket: &RequestTicket, answer: BrowserAnswer) {
        // Every answer, from every request this executor starts, re-enters
        // here; even a fenced one finishes tickets and so changes `busy`.
        self.mark_dirty();
        let revocation = self.take_revocation(ticket, &answer);
        // Before any fence: an answer for a row the operator has since left is
        // still the server accepting the token.
        self.settle_unsaved_token(&answer);
        let prior_tokens = held_plan_tokens(&self.app.borrow(), &self.pending.borrow());
        let returned_plan = answer_plan_token(&answer);
        let mutation_completed = ticket.mutation && answer_mutation_completed(&answer);
        // Ask the shared App fence before finishing its ticket. `finish_request`
        // only reports ownership, so calling it without this check would let a
        // stale browser answer through while still looking as if both faces
        // used the same selection contract.
        let accepted_shared = if matches!(ticket.slot, RequestSlot::Profiles) {
            true
        } else {
            ticket.shared.as_ref().is_some_and(|shared| {
                let mut app = self.app.borrow_mut();
                app.observe_selection();
                app.accepts_request(shared)
            })
        };
        let (accepted_private, busy) = {
            let mut book = self.book.borrow_mut();
            if !book.finish(ticket) {
                drop(book);
                self.apply_storage_warning();
                return;
            }
            if mutation_completed {
                book.complete_mutation(ticket);
            }
            let accepted = book.is_current(&self.app.borrow(), ticket);
            (accepted, book.busy())
        };
        if let Some(shared) = &ticket.shared {
            let _ = self
                .app
                .borrow_mut()
                .finish_request(shared, mutation_completed);
        }
        // A completed mutation keeps its own result even if the operator moved
        // to another view while it was running. Every plan, failure and read
        // still needs both fences to match the state on screen.
        let fences_match = accepted_private && accepted_shared;
        let accepted = fences_match || (ticket.mutation && mutation_completed);
        let approved_needs_revoke = approved_plan_needs_revoke(&answer) || !accepted;
        let private_run_completed = run_private_completed(&answer);
        self.app.borrow_mut().busy = busy;
        if private_run_completed && !fences_match {
            self.clear_stale_run_private(ticket, &answer);
        }
        let refused = if accepted {
            self.remember_plan(&answer, &ticket.selection);
            absorb_browser_answer(
                &mut self.app.borrow_mut(),
                &mut self.fresh.borrow_mut(),
                answer,
            );
            self.app.borrow().failure.as_deref() == Some(HttpOps::TOKEN_REFUSED)
        } else {
            false
        };
        if let Some((token, failure)) = revocation {
            self.record_revocation(token, failure);
        }
        if ticket.slot == RequestSlot::RevokePlan && self.revoke_queue_dropped.replace(false) {
            REVOKE_QUEUE_DROPPED.clone_into(&mut self.app.borrow_mut().status);
        }
        let to_revoke = plan_tokens_to_revoke(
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
        if mutation_completed && !private_run_completed {
            self.clear_private_inputs();
        }
        if private_run_completed && fences_match {
            self.clear_private_inputs();
        }
        if refused {
            self.token_refused();
            return;
        }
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
    ) -> Option<(String, Option<bool>)> {
        let BrowserAnswer::RevokePlan { result, .. } = answer else {
            return None;
        };
        if ticket.slot != RequestSlot::RevokePlan {
            return None;
        }
        let mut in_flight = self.in_flight_revoke.borrow_mut();
        if in_flight.as_ref().is_none_or(|(id, _)| *id != ticket.id) {
            return None;
        }
        let failure = result.as_ref().err().map(|error| error.retryable);
        in_flight.take().map(|(_, token)| (token, failure))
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
                spacedeck_tui::app::Overlay::Confirm { .. }
                    | spacedeck_tui::app::Overlay::Submit
                    | spacedeck_tui::app::Overlay::Help
            )
    }

    #[cfg(all(test, target_arch = "wasm32"))]
    fn watch_test_completion(&self) -> futures::channel::oneshot::Receiver<()> {
        let (sender, receiver) = futures::channel::oneshot::channel();
        *self.test_completion.borrow_mut() = Some(sender);
        receiver
    }

    fn remember_plan(&self, answer: &BrowserAnswer, selection: &SelectionSnapshot) {
        let mut pending = self.pending.borrow_mut();
        match answer {
            BrowserAnswer::Run { .. } => remember_run_plan(&mut pending, answer, selection),
            BrowserAnswer::Sync { .. } => remember_sync_plan(&mut pending, answer, selection),
            BrowserAnswer::Submit { .. } => remember_submit_plan(&mut pending, answer, selection),
            BrowserAnswer::Resume { .. } => remember_resume_plan(&mut pending, answer, selection),
            BrowserAnswer::WatchStart { .. } => {
                remember_watch_plan(&mut pending, answer, selection);
            }
            BrowserAnswer::Cancel { .. } => remember_cancel_plan(&mut pending, answer, selection),
            BrowserAnswer::Wake { .. } => remember_wake_plan(&mut pending, answer, selection),
            _ => {}
        }
    }
}

fn remember_run_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    let BrowserAnswer::Run {
        result:
            Ok(spacedeck_tui::ops::RunAnswer::NeedsConfirmation {
                token,
                expires_at,
                summary: _,
            }),
        outcomes: _,
        host_set,
        command,
        cwd,
        env,
    } = answer
    else {
        return;
    };
    pending.run = Some(PendingPlan::Run {
        host_set: host_set.clone(),
        command: command.clone(),
        cwd: cwd.clone(),
        env: env.clone(),
        token: token.clone(),
        selection: selection.clone(),
        expires_at: *expires_at,
    });
}

fn remember_sync_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    let BrowserAnswer::Sync {
        result: Ok(spacedeck_tui::ops::Gated::Plan(plan)),
        ..
    } = answer
    else {
        return;
    };
    let mut request = plan.request.clone();
    request.plan_only = false;
    request.plan_token = Some(plan.token.clone());
    pending.sync = Some(PendingPlan::Sync {
        request,
        selection: selection.clone(),
        expires_at: plan.expires_at,
    });
}

fn remember_submit_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    pending.submit = None;
    let BrowserAnswer::Submit {
        result: Ok(spacedeck_tui::ops::Gated::Plan(plan)),
        ..
    } = answer
    else {
        return;
    };
    if plan.request.run_id.is_none() || plan.run_id.as_deref() != plan.request.run_id.as_deref() {
        return;
    }
    let mut request = plan.request.clone();
    request.plan_only = false;
    request.plan_token = Some(plan.token.clone());
    pending.submit = Some(PendingPlan::Submit {
        request,
        selection: selection.clone(),
        expires_at: plan.expires_at,
    });
}

fn remember_resume_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    pending.resume = None;
    let BrowserAnswer::Resume {
        result: Ok(spacedeck_tui::ops::Gated::Plan(plan)),
        ..
    } = answer
    else {
        return;
    };
    let mut request = plan.request.clone();
    // A successful coordinated preview must pin the run discovered by the
    // server. Keeping an unresolved name-only request here would let a later
    // confirmation bind to a different run after the catalog changes.
    if request.run_id.is_none() || plan.run_id.as_deref() != request.run_id.as_deref() {
        return;
    }
    request.plan_only = false;
    request.plan_token = Some(plan.token.clone());
    pending.resume = Some(PendingPlan::Resume {
        request,
        selection: selection.clone(),
        expires_at: plan.expires_at,
    });
}

fn remember_watch_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    pending.watch = None;
    let BrowserAnswer::WatchStart {
        request: requested,
        result:
            Ok(spacedeck_tui::ops::WatchStartAnswer::Planned {
                plan_token,
                expires_at,
                request,
                ..
            }),
        ..
    } = answer
    else {
        return;
    };
    if requested.spec.kind() != request.spec.kind() {
        return;
    }
    let mut request = request.clone();
    if let spacedeck_tui::ops::WatchSpec::Gang(spec) = &request.spec {
        let Some(snapshot) = request.snapshot.as_ref() else {
            return;
        };
        if validate_gang_watch_snapshot(spec, snapshot, None).is_err() {
            return;
        }
        if let spacedeck_tui::ops::WatchSpec::Gang(requested) = &requested.spec
            && requested.run_id.is_some()
            && requested.run_id != spec.run_id
        {
            return;
        }
    }
    request.plan_only = false;
    request.plan_token = Some(plan_token.clone());
    pending.watch = Some(PendingPlan::Watch {
        request,
        selection: selection.clone(),
        expires_at: *expires_at,
    });
}

fn remember_cancel_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    let BrowserAnswer::Cancel {
        result: Ok(spacedeck_tui::ops::Gated::Plan(plan)),
    } = answer
    else {
        return;
    };
    let mut request = plan.request.clone();
    request.plan_only = false;
    request.plan_token = Some(plan.token.clone());
    pending.cancel = Some(PendingPlan::Cancel {
        request,
        selection: selection.clone(),
        expires_at: plan.expires_at,
    });
}

fn remember_wake_plan(
    pending: &mut PendingPlans,
    answer: &BrowserAnswer,
    selection: &SelectionSnapshot,
) {
    let BrowserAnswer::Wake {
        result: Ok(spacedeck_tui::ops::Gated::Plan(plan)),
    } = answer
    else {
        return;
    };
    let mut request = plan.request.clone();
    request.plan_only = false;
    request.plan_token = Some(plan.token.clone());
    pending.wake = Some(PendingPlan::Wake {
        request,
        selection: selection.clone(),
        expires_at: plan.expires_at,
    });
}

fn request_kind(effect: &Effect) -> (RequestSlot, bool) {
    match effect {
        Effect::RefreshFleet => (RequestSlot::Fleet, false),
        Effect::RefreshJobs => (RequestSlot::Jobs, false),
        Effect::FetchLogs => (RequestSlot::Logs, false),
        Effect::RefreshSessions => (RequestSlot::Sessions, false),
        Effect::HostDetail { .. } => (RequestSlot::HostDetail, false),
        Effect::JobDetail { .. } => (RequestSlot::JobDetail, false),
        Effect::Peek { .. } => (RequestSlot::Peek, false),
        Effect::History => (RequestSlot::History, false),
        Effect::Plans => (RequestSlot::Plans, false),
        Effect::Ping { .. } => (RequestSlot::Ping, false),
        Effect::FreeSlots => (RequestSlot::FreeSlots, false),
        Effect::IdleGpus => (RequestSlot::IdleGpus, false),
        Effect::Ledger => (RequestSlot::Ledger, false),
        Effect::Checks => (RequestSlot::Checks, false),
        Effect::Run { .. }
        | Effect::ConfirmRun { .. }
        | Effect::Cancel { .. }
        | Effect::Wake { .. }
        | Effect::Sync { plan: false, .. }
        | Effect::Submit { plan: false, .. }
        | Effect::WatchStart { plan: false, .. }
        | Effect::WatchGangStart { plan: false, .. }
        | Effect::WatchStop
        | Effect::Resume { .. } => (RequestSlot::Action, true),
        Effect::RevokePlan { .. } => (RequestSlot::RevokePlan, false),
        Effect::Sync { plan: true, .. }
        | Effect::Submit { plan: true, .. }
        | Effect::WatchStart { plan: true, .. }
        | Effect::WatchGangStart { plan: true, .. } => (RequestSlot::Preview, false),
        Effect::WatchHeartbeat
        | Effect::WatchStatus
        | Effect::None
        | Effect::Quit
        | Effect::Exec { .. }
        | Effect::Confirm { .. }
        | Effect::Yank(_)
        | Effect::ProposeHost { .. }
        | Effect::WriteHost { .. } => (RequestSlot::Action, false),
    }
}

fn shared_request_kind(slot: RequestSlot) -> spacedeck_tui::app::RequestKind {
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

/// Cancels its browser timer on every exit, including when the operation wins.
struct BrowserTimer {
    window: web_sys::Window,
    id: i32,
    _callback: Closure<dyn FnMut()>,
}

impl Drop for BrowserTimer {
    fn drop(&mut self) {
        self.window.clear_timeout_with_handle(self.id);
    }
}

async fn browser_timeout<F: std::future::Future>(future: F, timeout_ms: i32) -> Option<F::Output> {
    let window = web_sys::window()?;
    let (send, receive) = futures::channel::oneshot::channel();
    let callback = Closure::once(move || {
        let _ = send.send(());
    });
    let id = window
        .set_timeout_with_callback_and_timeout_and_arguments_0(
            callback.as_ref().unchecked_ref(),
            timeout_ms,
        )
        .ok()?;
    let _timer = BrowserTimer {
        window,
        id,
        _callback: callback,
    };
    futures::pin_mut!(future, receive);
    match futures::future::select(future, receive).await {
        futures::future::Either::Left((answer, _)) => Some(answer),
        futures::future::Either::Right(_) => None,
    }
}

struct EffectContext {
    all: bool,
    log_job: Option<String>,
    log_offset: u64,
    log_stderr: bool,
    submit_drain: bool,
    pending: Rc<RefCell<PendingPlans>>,
    selection: SelectionSnapshot,
}

async fn execute_effect(
    ops: Rc<dyn FleetOps>,
    effect: Effect,
    context: EffectContext,
) -> BrowserAnswer {
    match effect {
        Effect::RefreshFleet => {
            let result = ops.fleet().await;
            let trends = ops.trends().await.unwrap_or_default();
            BrowserAnswer::Fleet(result, trends)
        }
        Effect::RefreshJobs => BrowserAnswer::Jobs(ops.jobs_with_diagnostics(context.all).await),
        Effect::FetchLogs => execute_logs(ops, &context).await,
        Effect::RefreshSessions => BrowserAnswer::Sessions(ops.sessions().await),
        Effect::Peek {
            host,
            session,
            backend,
        } => {
            let result = ops.peek_for_backend(&host, &session, backend).await;
            BrowserAnswer::Peek {
                host,
                session,
                backend,
                result,
            }
        }
        Effect::Run {
            host_set,
            command,
            cwd,
            env,
        } => execute_run(ops, host_set, command, cwd, env).await,
        Effect::ConfirmRun {
            host_set,
            command,
            cwd,
            env,
            plan_token,
        } => execute_confirm_run(ops, &context, host_set, command, cwd, env, plan_token).await,
        Effect::Cancel { job } => execute_cancel(ops, &context, job).await,
        Effect::Ping { host } => BrowserAnswer::Ping(ops.ping(&host).await),
        Effect::FreeSlots => BrowserAnswer::FreeSlots(ops.free_slots().await),
        Effect::IdleGpus => BrowserAnswer::IdleGpus(ops.idle_gpus().await),
        Effect::Wake { host } => execute_wake(ops, &context, host).await,
        Effect::Ledger => BrowserAnswer::Ledger(ops.ledger().await),
        Effect::Checks => BrowserAnswer::Checks(ops.checks().await),
        Effect::HostDetail { host } => {
            let result = ops.host_detail(&host).await;
            BrowserAnswer::HostDetail { host, result }
        }
        Effect::JobDetail { job } => BrowserAnswer::JobDetail(ops.job_detail(&job).await),
        Effect::History => BrowserAnswer::History(ops.history().await),
        Effect::Sync { profile, on, plan } => execute_sync(ops, &context, profile, on, plan).await,
        Effect::WatchStart { profile, on, plan } => {
            execute_watch_start(ops, &context, profile, on, plan).await
        }
        Effect::WatchGangStart {
            gang_id,
            run_id,
            on,
            plan,
        } => execute_watch_gang_start(ops, &context, gang_id, run_id, on, plan).await,
        Effect::WatchHeartbeat => {
            execute_watch_control(ops, &context, WatchControlAction::Heartbeat).await
        }
        Effect::WatchStatus => {
            execute_watch_control(ops, &context, WatchControlAction::Status).await
        }
        Effect::WatchStop => execute_watch_control(ops, &context, WatchControlAction::Stop).await,
        Effect::Submit {
            manifest,
            token,
            on,
            plan,
        } => execute_submit(ops, &context, manifest, token, on, plan).await,
        Effect::Resume {
            manifest,
            run_id,
            on,
        } => execute_resume(ops, &context, manifest, run_id, on).await,
        Effect::Plans => BrowserAnswer::Plans(ops.plans().await),
        Effect::RevokePlan { token } => {
            let result = ops.revoke_plan(&token).await;
            let plans = ops.plans().await;
            BrowserAnswer::RevokePlan { result, plans }
        }
        Effect::None
        | Effect::Quit
        | Effect::Exec { .. }
        | Effect::Confirm { .. }
        | Effect::Yank(_)
        | Effect::ProposeHost { .. }
        | Effect::WriteHost { .. } => BrowserAnswer::History(Err(
            spacedeck_tui::ops::OpsError::unsupported("browser effect"),
        )),
    }
}

async fn execute_watch_gang_start(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    gang_id: String,
    run_id: Option<String>,
    on: String,
    plan: bool,
) -> BrowserAnswer {
    let run_id = match run_id.map(spacedeck::run::RunId::parse).transpose() {
        Ok(run_id) => run_id,
        Err(error) => {
            return BrowserAnswer::WatchStartUnavailable(spacedeck_tui::ops::OpsError::refused(
                format!("invalid coordinated run selector: {error}"),
            ));
        }
    };
    execute_watch_start_spec(
        ops,
        context,
        spacedeck_tui::ops::WatchSpec::Gang(spacedeck_tui::ops::GangWatchSpec {
            gang_id,
            run_id,
            on,
            interval_secs: 2,
            grace_secs: spacedeck::launch::DEFAULT_KILL_GRACE_SECS,
        }),
        plan,
    )
    .await
}

async fn execute_logs(ops: Rc<dyn FleetOps>, context: &EffectContext) -> BrowserAnswer {
    let Some(job) = context.log_job.clone() else {
        return BrowserAnswer::Logs {
            job: String::new(),
            result: Err(spacedeck_tui::ops::OpsError::unsupported(
                "no selected log job",
            )),
        };
    };
    let result = ops.logs(&job, context.log_offset, context.log_stderr).await;
    BrowserAnswer::Logs { job, result }
}

async fn execute_run(
    ops: Rc<dyn FleetOps>,
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
) -> BrowserAnswer {
    let result = if env.is_empty() {
        ops.run(&host_set, &command, cwd.as_deref(), &env).await
    } else {
        match browser_environment(&env) {
            Ok(environment) => {
                ops.run_with_explicit_environment(&host_set, &command, cwd.as_deref(), &environment)
                    .await
            }
            Err(error) => Err(error),
        }
    };
    BrowserAnswer::Run {
        result,
        outcomes: ops.take_run_outcomes(),
        host_set,
        command,
        cwd,
        env,
    }
}

async fn execute_confirm_run(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
    plan_token: String,
) -> BrowserAnswer {
    if let Err(error) = take_run_plan(
        &context.pending,
        &host_set,
        &command,
        cwd.as_deref(),
        &env,
        &plan_token,
        &context.selection,
    ) {
        return BrowserAnswer::Run {
            result: Err(error),
            outcomes: Vec::new(),
            host_set,
            command,
            cwd,
            env,
        };
    }
    let result = if env.is_empty() {
        ops.confirm_run_with_context(&host_set, &command, cwd.as_deref(), &env, &plan_token)
            .await
    } else {
        match browser_environment(&env) {
            Ok(environment) => {
                ops.confirm_run_with_explicit_environment(
                    &host_set,
                    &command,
                    cwd.as_deref(),
                    &environment,
                    &plan_token,
                )
                .await
            }
            Err(error) => Err(error),
        }
    };
    BrowserAnswer::Run {
        result,
        outcomes: ops.take_run_outcomes(),
        host_set,
        command,
        cwd,
        env,
    }
}

/// Decodes the canonical private entries produced by the browser Run form.
/// Values never enter an error string or a public plan projection.
fn browser_environment(
    entries: &[String],
) -> Result<spacedeck::env::SecretEnvironment, spacedeck_tui::ops::OpsError> {
    let assignments = entries
        .iter()
        .map(|entry| {
            entry
                .split_once('=')
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .ok_or_else(|| {
                    spacedeck_tui::ops::OpsError::refused(spacedeck_tui::BROWSER_ENV_INVALID)
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    spacedeck::env::SecretEnvironment::new(assignments)
        .map_err(|_| spacedeck_tui::ops::OpsError::refused(spacedeck_tui::BROWSER_ENV_INVALID))
}

async fn execute_cancel(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    job: String,
) -> BrowserAnswer {
    let mut request = spacedeck_tui::ops::CancelRequest::new(job);
    match take_cancel_plan(&context.pending, &request, &context.selection) {
        Ok(Some(token)) => request.plan_token = Some(token),
        Ok(None) => {}
        Err(error) => return BrowserAnswer::Cancel { result: Err(error) },
    }
    let result = ops.cancel(&request).await;
    BrowserAnswer::Cancel { result }
}

async fn execute_wake(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    host: String,
) -> BrowserAnswer {
    let request = match wake_request(&context.pending, host, &context.selection) {
        Ok(request) => request,
        Err(error) => return BrowserAnswer::Wake { result: Err(error) },
    };
    let result = ops.wake(&request).await;
    BrowserAnswer::Wake { result }
}

/// The wake request `W` or its confirming `y` sends.
fn wake_request(
    pending: &Rc<RefCell<PendingPlans>>,
    host: String,
    selection: &SelectionSnapshot,
) -> Result<spacedeck_tui::ops::WakeRequest, spacedeck_tui::ops::OpsError> {
    let mut request = spacedeck_tui::ops::WakeRequest::new(host);
    match take_wake_plan(pending, &request, selection)? {
        Some(token) => request.plan_token = Some(token),
        // No approved plan: this is the plan request. `W` asks the server
        // first, as the terminal cockpit does, so the confirmation is the
        // server's plan — a host with no `mac` is refused before anything asks
        // "wake it?" — and a packet is only ever sent by the `y` that follows.
        None => request.plan_only = true,
    }
    Ok(request)
}

async fn execute_sync(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    profile: String,
    on: Option<String>,
    plan: bool,
) -> BrowserAnswer {
    let mut request = spacedeck_tui::ops::SyncRequest {
        profile,
        on,
        plan_only: plan,
        plan_token: None,
    };
    if !plan {
        match take_sync_plan(&context.pending, &request, &context.selection) {
            Ok(Some(token)) => request.plan_token = Some(token),
            Ok(None) => request.plan_only = true,
            Err(error) => {
                return BrowserAnswer::Sync {
                    request,
                    result: Err(error),
                };
            }
        }
    }
    let result = ops.sync(&request).await;
    BrowserAnswer::Sync { request, result }
}

async fn execute_watch_start(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    profile: String,
    on: Option<String>,
    plan: bool,
) -> BrowserAnswer {
    execute_watch_start_spec(
        ops,
        context,
        spacedeck_tui::ops::WatchSpec::Sync(spacedeck_tui::ops::SyncWatchSpec { profile, on }),
        plan,
    )
    .await
}

async fn execute_watch_start_spec(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    spec: spacedeck_tui::ops::WatchSpec,
    plan: bool,
) -> BrowserAnswer {
    let Some(control_id) = context
        .selection
        .watch_control_id
        .clone()
        .or_else(|| browser_watch_control_id().ok())
    else {
        return BrowserAnswer::WatchStartUnavailable(spacedeck_tui::ops::OpsError::unsupported(
            "browser watch identity is unavailable",
        ));
    };
    let mut request = spacedeck_tui::ops::WatchStartRequest {
        control_id,
        spec,
        plan_only: plan,
        plan_token: None,
        snapshot: None,
    };
    if plan {
        context.pending.borrow_mut().watch = None;
    } else {
        match take_watch_plan(&context.pending, &request, &context.selection) {
            Ok(Some(planned)) => request = planned,
            Ok(None) => request.plan_only = true,
            Err(error) => {
                return BrowserAnswer::WatchStart {
                    request,
                    result: Err(error),
                };
            }
        }
    }
    let mut result = browser_timeout(ops.watch_start(&request), WATCH_START_TIMEOUT_MS)
        .await
        .unwrap_or_else(|| {
            Err(spacedeck_tui::ops::OpsError::refused(
                "watch start unconfirmed; any admitted watch will expire without heartbeats",
            ))
        });
    let invalid_started_watch = match (&result, &request.spec) {
        (Ok(spacedeck_tui::ops::WatchStartAnswer::Started(started)), spec)
            if started.kind != spec.kind() =>
        {
            true
        }
        (
            Ok(spacedeck_tui::ops::WatchStartAnswer::Started(started)),
            spacedeck_tui::ops::WatchSpec::Gang(spec),
        ) => started.snapshot.as_ref().is_none_or(|snapshot| {
            validate_gang_watch_snapshot(spec, snapshot, request.snapshot.as_ref()).is_err()
        }),
        _ => false,
    };
    if invalid_started_watch {
        if let Ok(spacedeck_tui::ops::WatchStartAnswer::Started(started)) = &result {
            // A mismatched admission may already own a server watch. Stop it
            // with the request's private control identity before refusing.
            if let Ok(control) = spacedeck_tui::ops::WatchControlRequest::new(
                started.operation_id.clone(),
                request.control_id.clone(),
            ) {
                let _ = browser_timeout(ops.watch_stop(&control), WATCH_CLEANUP_TIMEOUT_MS).await;
            }
        }
        result = Err(spacedeck_tui::ops::OpsError::refused(
            "watch start returned an unexpected operation or run snapshot; request a fresh plan",
        ));
    }
    BrowserAnswer::WatchStart { request, result }
}

fn validate_gang_watch_snapshot(
    spec: &spacedeck_tui::ops::GangWatchSpec,
    snapshot: &spacedeck_tui::ops::GangWatchSnapshot,
    expected: Option<&spacedeck_tui::ops::GangWatchSnapshot>,
) -> Result<(), spacedeck_tui::ops::OpsError> {
    if snapshot.manifest_id != spec.gang_id {
        return Err(spacedeck_tui::ops::OpsError::refused(
            "gang watch snapshot manifest changed; request a fresh plan",
        ));
    }
    if snapshot.run_id != spec.run_id {
        return Err(spacedeck_tui::ops::OpsError::refused(
            "gang watch snapshot did not match the selected coordinated run; request a fresh plan",
        ));
    }
    if expected.is_some_and(|expected| expected != snapshot) {
        return Err(spacedeck_tui::ops::OpsError::refused(
            "gang watch snapshot changed after approval; request a fresh plan",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum WatchControlAction {
    Heartbeat,
    Status,
    Stop,
}

fn watch_control_error(
    action: WatchControlAction,
    error: spacedeck_tui::ops::OpsError,
) -> BrowserAnswer {
    match action {
        WatchControlAction::Heartbeat => BrowserAnswer::WatchHeartbeat(Err(error)),
        WatchControlAction::Status => BrowserAnswer::WatchStatus(Err(error)),
        WatchControlAction::Stop => BrowserAnswer::WatchStop(Err(error)),
    }
}

async fn execute_watch_control(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    action: WatchControlAction,
) -> BrowserAnswer {
    let Some(operation_id) = context.selection.watch_operation.clone() else {
        return watch_control_error(
            action,
            spacedeck_tui::ops::OpsError::unsupported("no backend watch is active"),
        );
    };
    let Some(control_id) = context.selection.watch_control_id.clone() else {
        return watch_control_error(
            action,
            spacedeck_tui::ops::OpsError::unsupported(
                "backend watch control identity is unavailable",
            ),
        );
    };
    let request = match spacedeck_tui::ops::WatchControlRequest::new(operation_id, control_id) {
        Ok(request) => request,
        Err(error) => {
            return watch_control_error(
                action,
                spacedeck_tui::ops::OpsError::refused(error.to_string()),
            );
        }
    };
    match action {
        WatchControlAction::Heartbeat => match ops.watch_heartbeat(&request).await {
            Ok(_) => BrowserAnswer::WatchStatus(ops.watch_status(&request).await),
            Err(error) => match ops.watch_status(&request).await {
                Ok(status) => BrowserAnswer::WatchStatus(Ok(status)),
                Err(_) => BrowserAnswer::WatchHeartbeat(Err(error)),
            },
        },
        WatchControlAction::Status => BrowserAnswer::WatchStatus(ops.watch_status(&request).await),
        WatchControlAction::Stop => BrowserAnswer::WatchStop(ops.watch_stop(&request).await),
    }
}

async fn execute_submit(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    manifest: String,
    token: String,
    on: Option<String>,
    plan: bool,
) -> BrowserAnswer {
    // In the modal's inline mode the effect carries the TOML typed into the
    // grid; the selection the request was started from says which mode it was.
    let inline = context
        .selection
        .flags
        .contains(SelectionFlags::SUBMIT_TEXT_MODE);
    let manifest = match browser_manifest(&manifest, inline) {
        Ok(manifest) => manifest,
        Err(error) => {
            let request = spacedeck_tui::ops::SubmitRequest {
                manifest: spacedeck_tui::ops::ManifestInput::Text(String::new()),
                idempotency_token: token,
                on,
                drain: context.submit_drain,
                plan_only: plan,
                plan_token: None,
                run_id: None,
                content_identity: None,
            };
            return BrowserAnswer::Submit {
                request,
                result: Err(error),
            };
        }
    };
    let mut request = spacedeck_tui::ops::SubmitRequest {
        manifest: spacedeck_tui::ops::ManifestInput::Text(manifest),
        idempotency_token: token,
        on,
        drain: context.submit_drain,
        plan_only: plan,
        plan_token: None,
        run_id: None,
        content_identity: None,
    };
    if !plan {
        match take_submit_plan(&context.pending, &mut request, &context.selection) {
            Ok(Some(token)) => request.plan_token = Some(token),
            Ok(None) => request.plan_only = true,
            Err(error) => {
                return BrowserAnswer::Submit {
                    request,
                    result: Err(error),
                };
            }
        }
    }
    let result = ops.submit(&request).await;
    BrowserAnswer::Submit { request, result }
}

async fn execute_resume(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    manifest: String,
    run_id: Option<String>,
    on: Option<String>,
) -> BrowserAnswer {
    let mut request = spacedeck_tui::ops::ResumeRequest::new(manifest);
    request.run_id = run_id;
    request.on = on;
    match take_resume_plan(&context.pending, &request, &context.selection) {
        Ok(Some(token)) => request.plan_token = Some(token),
        Ok(None) => request.plan_only = true,
        Err(error) => {
            return BrowserAnswer::Resume { result: Err(error) };
        }
    }
    let result = ops.resume(&request).await;
    BrowserAnswer::Resume { result }
}

fn plan_is_live(expires_at: u64) -> bool {
    wall_clock_ms().is_none_or(|now| now / 1_000 < expires_at)
}

fn take_run_plan(
    pending: &Rc<RefCell<PendingPlans>>,
    host_set: &str,
    command: &[String],
    cwd: Option<&str>,
    env: &[String],
    token: &str,
    selection: &SelectionSnapshot,
) -> Result<(), spacedeck_tui::ops::OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Run {
        host_set: planned_hosts,
        command: planned_command,
        cwd: planned_cwd,
        env: planned_env,
        token: planned_token,
        selection: planned_selection,
        expires_at,
    }) = plans.run.take()
    else {
        return Err(stale_plan_error("run"));
    };
    if plan_selection_matches(&planned_selection, selection)
        && planned_hosts == host_set
        && planned_command == command
        && planned_cwd.as_deref() == cwd
        && planned_env == env
        && planned_token == token
        && plan_is_live(expires_at)
    {
        Ok(())
    } else {
        Err(stale_plan_error("run"))
    }
}

fn take_sync_plan(
    pending: &Rc<RefCell<PendingPlans>>,
    request: &spacedeck_tui::ops::SyncRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<String>, spacedeck_tui::ops::OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Sync {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.sync.take()
    else {
        return Ok(None);
    };
    if plan_selection_matches(&planned_selection, selection)
        && planned.profile == request.profile
        && planned.on == request.on
        && plan_is_live(expires_at)
    {
        Ok(planned.plan_token)
    } else {
        Err(stale_plan_error("sync"))
    }
}

fn take_submit_plan(
    pending: &Rc<RefCell<PendingPlans>>,
    request: &mut spacedeck_tui::ops::SubmitRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<String>, spacedeck_tui::ops::OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Submit {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.submit.take()
    else {
        return Ok(None);
    };
    let same_manifest = match (&planned.manifest, &request.manifest) {
        (
            spacedeck_tui::ops::ManifestInput::Text(expected),
            spacedeck_tui::ops::ManifestInput::Text(actual),
        ) => expected == actual,
        _ => false,
    };
    if plan_selection_matches(&planned_selection, selection)
        && same_manifest
        && planned.run_id.is_some()
        && planned.idempotency_token == request.idempotency_token
        && planned.on == request.on
        && planned.drain == request.drain
        && plan_is_live(expires_at)
    {
        // The plan response resolves the durable run ID. Carry that canonical
        // identity with its token on approval; the idempotency token alone is
        // not enough for the browser's private approval state.
        request.run_id = planned.run_id;
        Ok(planned.plan_token)
    } else {
        Err(stale_plan_error("submit"))
    }
}

fn take_resume_plan(
    pending: &Rc<RefCell<PendingPlans>>,
    request: &spacedeck_tui::ops::ResumeRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<String>, spacedeck_tui::ops::OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Resume {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.resume.take()
    else {
        return Ok(None);
    };
    if plan_selection_matches(&planned_selection, selection)
        && planned.manifest_id == request.manifest_id
        && planned.run_id == request.run_id
        && planned.on == request.on
        && plan_is_live(expires_at)
    {
        Ok(planned.plan_token)
    } else {
        Err(stale_plan_error("resume"))
    }
}

fn take_cancel_plan(
    pending: &Rc<RefCell<PendingPlans>>,
    request: &spacedeck_tui::ops::CancelRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<String>, spacedeck_tui::ops::OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Cancel {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.cancel.take()
    else {
        return Ok(None);
    };
    if plan_selection_matches(&planned_selection, selection)
        && planned.job == request.job
        && plan_is_live(expires_at)
    {
        Ok(planned.plan_token)
    } else {
        Err(stale_plan_error("cancel"))
    }
}

fn take_wake_plan(
    pending: &Rc<RefCell<PendingPlans>>,
    request: &spacedeck_tui::ops::WakeRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<String>, spacedeck_tui::ops::OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Wake {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.wake.take()
    else {
        return Ok(None);
    };
    if plan_selection_matches(&planned_selection, selection)
        && planned.host == request.host
        && plan_is_live(expires_at)
    {
        Ok(planned.plan_token)
    } else {
        Err(stale_plan_error("wake"))
    }
}

/// A plan may move through the shared modal states between preview and `y`.
/// Those transient overlay/input markers do not change the approved request;
/// every operation-specific field remains part of the comparison below.
fn plan_selection_matches(planned: &SelectionSnapshot, current: &SelectionSnapshot) -> bool {
    let mut planned = planned.clone();
    let mut current = current.clone();
    planned.input = None;
    planned.overlay = spacedeck_tui::app::OverlayKind::None;
    // A watch plan records the browser's private identity in its request. The
    // answer installs that identity in App before the confirmation is shown,
    // so it is expected to differ from the pre-plan snapshot. Compare it in
    // `take_watch_plan` with the canonical request instead.
    planned.watch_control_id = None;
    current.watch_control_id = None;
    current.input = None;
    current.overlay = spacedeck_tui::app::OverlayKind::None;
    planned == current
}

fn take_watch_plan(
    pending: &Rc<RefCell<PendingPlans>>,
    request: &spacedeck_tui::ops::WatchStartRequest,
    selection: &SelectionSnapshot,
) -> Result<Option<spacedeck_tui::ops::WatchStartRequest>, spacedeck_tui::ops::OpsError> {
    let mut plans = pending.borrow_mut();
    let Some(PendingPlan::Watch {
        request: planned,
        selection: planned_selection,
        expires_at,
    }) = plans.watch.take()
    else {
        return Ok(None);
    };
    let mut effective = planned.clone();
    effective.plan_only = false;
    effective.plan_token.clone_from(&planned.plan_token);
    if plan_selection_matches(&planned_selection, selection)
        && planned.control_id == request.control_id
        && planned.spec == request.spec
        && plan_is_live(expires_at)
    {
        Ok(Some(effective))
    } else {
        Err(stale_plan_error("watch"))
    }
}

fn stale_plan_error(action: &str) -> spacedeck_tui::ops::OpsError {
    spacedeck_tui::ops::OpsError::refused(format!(
        "the {action} confirmation no longer matches the selected request; request a fresh plan"
    ))
}

fn answer_mutation_completed(answer: &BrowserAnswer) -> bool {
    match answer {
        BrowserAnswer::Run { result, .. } => {
            matches!(result, Ok(spacedeck_tui::ops::RunAnswer::Rows(_)))
        }
        BrowserAnswer::Cancel { result, .. } => {
            matches!(result, Ok(spacedeck_tui::ops::Gated::Completed(_)))
        }
        BrowserAnswer::Wake { result, .. } => {
            matches!(result, Ok(spacedeck_tui::ops::Gated::Completed(_)))
        }
        BrowserAnswer::Sync { result, .. } => {
            matches!(result, Ok(spacedeck_tui::ops::Gated::Completed(_)))
        }
        BrowserAnswer::Submit { result, .. } => {
            matches!(result, Ok(spacedeck_tui::ops::Gated::Completed(_)))
        }
        BrowserAnswer::Resume { result, .. } => {
            matches!(result, Ok(spacedeck_tui::ops::Gated::Completed(_)))
        }
        BrowserAnswer::WatchStart { result, .. } => {
            matches!(result, Ok(spacedeck_tui::ops::WatchStartAnswer::Started(_)))
        }
        BrowserAnswer::WatchStop(result) => result.is_ok(),
        BrowserAnswer::RevokePlan { result, .. } => result.is_ok(),
        _ => false,
    }
}

/// An approved token is consumed only when the gated mutation completed. A
/// replacement plan means the old approval was refused and the new one remains
/// held by the answer.
fn approved_plan_needs_revoke(answer: &BrowserAnswer) -> bool {
    !answer_mutation_completed(answer) || answer_plan_token(answer).is_some()
}

fn plan_tokens_to_revoke(
    mut to_revoke: Vec<String>,
    approved_token: Option<String>,
    approved_needs_revoke: bool,
    returned_plan: Option<String>,
) -> Vec<String> {
    let revoke_approved = approved_token.is_some() && approved_needs_revoke;
    // A successful approved operation consumed its token server-side; exclude
    // it from orphan cleanup, which otherwise sees its cleared pending plan.
    if !revoke_approved && let Some(token) = &approved_token {
        to_revoke.retain(|held| held != token);
    }
    if let Some(token) = returned_plan {
        to_revoke.push(token);
    }
    if revoke_approved && let Some(token) = approved_token {
        to_revoke.push(token);
    }
    to_revoke.sort();
    to_revoke.dedup();
    to_revoke
}

/// A browser run's private values are no longer useful after its final answer,
/// including a typed refusal. A held plan is the one exception: its exact
/// request remains until confirmation or dismissal.
fn run_private_completed(answer: &BrowserAnswer) -> bool {
    matches!(
        answer,
        BrowserAnswer::Run {
            result: Ok(spacedeck_tui::ops::RunAnswer::Rows(_)) | Err(_),
            ..
        }
    )
}

fn completed_run_fields(answer: &BrowserAnswer) -> Option<(Option<&str>, &[String])> {
    let BrowserAnswer::Run {
        result: _,
        cwd,
        env,
        ..
    } = answer
    else {
        return None;
    };
    run_private_completed(answer).then_some((cwd.as_deref(), env.as_slice()))
}

/// The manifest text a browser submits.
///
/// In the modal's inline mode the effect carries the TOML typed into the grid,
/// and that is what is sent: reading the page's text box instead planned a
/// manifest that was not the one on screen. Otherwise only the page's text box
/// (filled by typing or from a local file) is admissible — the effect's string
/// is then a picker label, and a browser must never treat one as a path.
#[cfg(target_arch = "wasm32")]
fn browser_manifest(manifest: &str, inline: bool) -> Result<String, spacedeck_tui::ops::OpsError> {
    if inline {
        return if manifest.trim().is_empty() {
            Err(spacedeck_tui::ops::OpsError::refused(
                "the inline manifest is empty: i to edit it",
            ))
        } else {
            Ok(manifest.to_owned())
        };
    }
    let text = web_sys::window()
        .and_then(|window| window.document())
        .and_then(|document| document.get_element_by_id("manifest-text"))
        .and_then(|element| element.dyn_into::<web_sys::HtmlTextAreaElement>().ok())
        .map(|textarea| textarea.value())
        .unwrap_or_default();
    if text.trim().is_empty() {
        // `Effect::Submit` carries a string because native callers carry a
        // selected path. A browser must never reinterpret that string as a
        // server filesystem path; only text explicitly present in this page's
        // control is admissible.
        Err(spacedeck_tui::ops::OpsError::refused(
            "enter manifest TOML in the browser manifest field or choose a file",
        ))
    } else {
        Ok(text)
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn browser_manifest(manifest: &str, inline: bool) -> Result<String, spacedeck_tui::ops::OpsError> {
    if inline && !manifest.trim().is_empty() {
        return Ok(manifest.to_owned());
    }
    Err(spacedeck_tui::ops::OpsError::refused(
        "enter manifest TOML in the browser manifest field or choose a file",
    ))
}

/// A server plan as a person reads it — the safe summary and resolved hosts
/// every face confirms.
fn plan_text<R>(plan: &spacedeck_tui::ops::Plan<R>) -> String {
    spacedeck_tui::app::plan_text_with_jobs(
        &plan.summary,
        &plan.hosts,
        plan.jobs.as_deref().unwrap_or(&[]),
    )
}

fn watch_profile_name(
    app: &App,
    snapshot: Option<&spacedeck_tui::ops::GangWatchSnapshot>,
) -> String {
    snapshot.map_or_else(
        || {
            app.watch_gang_id
                .clone()
                .or_else(|| app.selected_profile().map(|profile| profile.name.clone()))
                .unwrap_or_else(|| "watch".to_owned())
        },
        |snapshot| snapshot.manifest_id.clone(),
    )
}

fn absorb_watch_status(app: &mut App, status: spacedeck_tui::ops::WatchStatus) {
    if app.watch_operation.as_deref() != Some(status.operation_id.as_str()) {
        return;
    }
    if app.watch_kind.is_some_and(|kind| kind != status.kind) {
        app.fail(spacedeck_tui::ops::OpsError::refused(
            "watch status changed operation kind",
        ));
        return;
    }
    if status.kind == spacedeck_tui::ops::WatchKind::Gang {
        let valid = status.snapshot.as_ref().is_some_and(|snapshot| {
            snapshot.manifest_id == app.watch_gang_id.as_deref().unwrap_or_default()
                && snapshot.run_id.as_ref().map(spacedeck::run::RunId::as_str)
                    == app.watch_run_id.as_deref()
        });
        if !valid {
            app.fail(spacedeck_tui::ops::OpsError::refused(
                "gang watch status belongs to a different coordinated run",
            ));
            return;
        }
    }
    app.watch_operation = Some(status.operation_id);
    app.watch_kind = Some(status.kind);
    app.watch_lifecycle = Some(status.lifecycle);
    app.watch_events = status.events;
    app.watch_dropped_events = status.dropped_events;
    let profile = watch_profile_name(app, status.snapshot.as_ref());
    app.sync_state.insert(
        profile,
        spacedeck_tui::adapter::watch_lifecycle_text(status.lifecycle).to_owned(),
    );
    let event = app.watch_events.last().map(|event| event.text.as_str());
    let run = app
        .watch_run_id
        .as_deref()
        .map_or_else(String::new, |run_id| format!(" · run {run_id}"));
    app.status = match event {
        Some(event) if !event.is_empty() => format!(
            "watch {}{}: {}",
            spacedeck_tui::adapter::watch_lifecycle_text(status.lifecycle),
            run,
            event
        ),
        _ => format!(
            "watch {}{run}",
            spacedeck_tui::adapter::watch_lifecycle_text(status.lifecycle)
        ),
    };
}

#[allow(clippy::too_many_lines)]
fn absorb_browser_answer(
    app: &mut App,
    fresh: &mut spacedeck_tui::adapter::Freshness,
    answer: BrowserAnswer,
) {
    app.alarm = false;
    let now = monotonic_ms();
    match answer {
        BrowserAnswer::Fleet(result, trends) => match result {
            Ok(hosts) => {
                let count = hosts.len();
                let down = hosts.iter().filter(|host| !host.reachable).count();
                app.trends = trends;
                app.absorb_fleet(hosts);
                app.status = format!("{count} host(s), {down} unreachable");
                fresh.mark(View::Fleet, now);
            }
            // Kept against the view as well as on the status line, so an
            // empty table says it could not ask rather than that there is
            // nothing — the terminal cockpit's rule — and with the age
            // of the rows still shown, as the terminal says it.
            Err(error) => {
                app.load_failed(View::Fleet, fresh.stale(View::Fleet, error.message, now));
            }
        },
        BrowserAnswer::Jobs(result) => match result {
            Ok(listing) => {
                app.status = spacedeck_tui::app::jobs_summary(&listing.listing);
                app.absorb_jobs_with_diagnostics(listing);
                fresh.mark(View::Jobs, now);
            }
            Err(error) => app.load_failed(View::Jobs, fresh.stale(View::Jobs, error.message, now)),
        },
        BrowserAnswer::Logs { job, result } => {
            if app.log_job.as_deref() != Some(job.as_str()) {
                return;
            }
            match result {
                Ok(chunk) => {
                    app.absorb_logs(&chunk);
                    fresh.mark(View::Logs, now);
                }
                Err(error) => app.fail(fresh.stale(View::Logs, error.message, now)),
            }
        }
        BrowserAnswer::Sessions(result) => match result {
            Ok(listing) => {
                app.status = spacedeck_tui::app::sessions_summary(&listing);
                app.absorb_sessions_listing(listing);
                fresh.mark(View::Sessions, now);
            }
            Err(error) => {
                app.load_failed(
                    View::Sessions,
                    fresh.stale(View::Sessions, error.message, now),
                );
            }
        },
        BrowserAnswer::Peek {
            host,
            session,
            backend,
            result,
        } => match result {
            Ok(text) => {
                app.show_detail(
                    format!("{host}/{session}"),
                    text.lines().map(ToOwned::to_owned).collect(),
                );
                app.last_peek = Some((host, session, backend));
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Run {
            result,
            outcomes,
            host_set,
            command,
            cwd,
            env,
        } => absorb_run(app, result, &outcomes, host_set, command, cwd, env),
        BrowserAnswer::Cancel { result } => match result {
            Ok(spacedeck_tui::ops::Gated::Plan(plan)) => {
                let mut request = plan.request.clone();
                request.plan_only = false;
                request.plan_token = Some(plan.token.clone());
                app.set_pending_plan(spacedeck_tui::PendingPlan::Cancel(request.clone()));
                app.show_confirmation(
                    plan_text(&plan),
                    Effect::Cancel { job: request.job },
                    Some(plan.token),
                    Some(plan.expires_at),
                    Some(plan.action),
                );
            }
            Ok(spacedeck_tui::ops::Gated::Completed(answer)) => {
                app.pending_plan = None;
                spacedeck_tui::adapter::show_cancelled(app, &answer);
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::Ping(result) => match result {
            Ok(message) => app.status = message,
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Wake { result } => match result {
            Ok(spacedeck_tui::ops::Gated::Plan(plan)) => {
                let mut request = plan.request.clone();
                request.plan_only = false;
                request.plan_token = Some(plan.token.clone());
                app.set_pending_plan(spacedeck_tui::PendingPlan::Wake(request.clone()));
                app.show_confirmation(
                    plan_text(&plan),
                    Effect::Wake { host: request.host },
                    Some(plan.token),
                    Some(plan.expires_at),
                    Some(plan.action),
                );
            }
            Ok(spacedeck_tui::ops::Gated::Completed(answer)) => {
                app.pending_plan = None;
                spacedeck_tui::adapter::show_woken(app, &answer);
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::Resume { result, .. } => match result {
            Ok(spacedeck_tui::ops::Gated::Plan(plan)) => {
                let mut request = plan.request.clone();
                if request.run_id.is_none() || plan.run_id.as_deref() != request.run_id.as_deref() {
                    app.pending_plan = None;
                    app.fail(spacedeck_tui::ops::OpsError::refused(
                        "resume preview did not resolve a coordinated run id; request a fresh preview",
                    ));
                    return;
                }
                request.plan_only = false;
                request.plan_token = Some(plan.token.clone());
                let then = Effect::Resume {
                    manifest: request.manifest_id.clone(),
                    run_id: request.run_id.clone(),
                    on: request.on.clone(),
                };
                app.set_pending_plan(spacedeck_tui::PendingPlan::Resume(request));
                app.show_confirmation(
                    plan_text(&plan),
                    then,
                    Some(plan.token),
                    Some(plan.expires_at),
                    Some(plan.action),
                );
            }
            Ok(spacedeck_tui::ops::Gated::Completed(answer)) => {
                app.pending_plan = None;
                app.status = spacedeck_tui::adapter::resume_status(&answer);
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::Submit { request, result } => match result {
            Ok(spacedeck_tui::ops::Gated::Plan(plan)) => {
                if plan.request.run_id.is_none()
                    || plan.run_id.as_deref() != plan.request.run_id.as_deref()
                {
                    app.pending_plan = None;
                    app.fail(spacedeck_tui::ops::OpsError::refused(
                        "submit preview did not resolve a coordinated run id; request a fresh preview",
                    ));
                    return;
                }
                // The confirming effect carries what was planned: the inline
                // TOML when that is what was sent, the page-field label
                // otherwise.
                let manifest = match (&request.manifest, app.submit_text_mode) {
                    (spacedeck_tui::ops::ManifestInput::Text(text), true) => text.clone(),
                    _ => BROWSER_MANIFEST.to_owned(),
                };
                let then = Effect::Submit {
                    manifest,
                    token: request.idempotency_token.clone(),
                    on: request.on.clone(),
                    plan: false,
                };
                let preview = plan_text(&plan);
                let token = plan.token.clone();
                let expires_at = plan.expires_at;
                let mut request = plan.request.clone();
                request.plan_only = false;
                request.plan_token = Some(token.clone());
                app.set_pending_plan(spacedeck_tui::PendingPlan::Submit(request));
                app.show_submit_plan(
                    preview.lines().map(ToOwned::to_owned).collect(),
                    Some(token.clone()),
                    Some(expires_at),
                );
                if matches!(app.overlay, spacedeck_tui::app::Overlay::Submit) {
                    "plan ready; press enter to approve the submission".clone_into(&mut app.status);
                } else {
                    app.show_confirmation(
                        preview,
                        then,
                        Some(token),
                        Some(expires_at),
                        Some(plan.action),
                    );
                }
            }
            Ok(spacedeck_tui::ops::Gated::Completed(answer)) => {
                app.pending_plan = None;
                app.status = spacedeck_tui::adapter::submit_status(&answer);
                app.overlay = spacedeck_tui::app::Overlay::None;
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::FreeSlots(result) => match result {
            Ok(slots) => {
                let free: u32 = slots.values().map(|row| row.free).sum();
                app.free_slots = slots;
                app.status = format!("{free} slot(s) free across the fleet");
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::IdleGpus(result) => match result {
            Ok(idle) => {
                let cards: usize = idle.values().sum();
                app.idle_gpus = idle;
                app.status = if cards == 0 {
                    "no card was idle for the whole window".to_owned()
                } else {
                    format!("{cards} idle card(s)")
                };
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Ledger(result) => match result {
            Ok(read) => {
                app.status = spacedeck_tui::counted_status(
                    format!("{} manifest(s) in the ledger", read.rows.len()),
                    read.skipped,
                );
                app.ledger = read.rows;
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Checks(result) => match result {
            Ok(rows) => {
                let bad = rows.iter().filter(|row| row.verdict != "ok").count();
                app.status = if bad == 0 {
                    "every check passed".to_owned()
                } else {
                    format!("{bad} check(s) want attention")
                };
                app.checks = rows;
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::HostDetail { host, result } => match result {
            Ok(facts) => app.show_host_detail(host, facts),
            Err(error) => app.fail(error),
        },
        BrowserAnswer::JobDetail(result) => match result {
            Ok(detail) => app.show_job_detail(&detail),
            Err(error) => app.fail(error),
        },
        BrowserAnswer::History(result) => match result {
            Ok(read) => {
                app.history = read.rows;
                app.status = spacedeck_tui::counted_status(
                    format!("{} record(s) of history", app.history.len()),
                    read.skipped,
                );
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Sync { request, result } => match result {
            Ok(spacedeck_tui::ops::Gated::Plan(plan)) => {
                let then = Effect::Sync {
                    profile: request.profile,
                    on: request.on,
                    plan: false,
                };
                let mut request = plan.request.clone();
                request.plan_only = false;
                request.plan_token = Some(plan.token.clone());
                app.set_pending_plan(spacedeck_tui::PendingPlan::Sync(request));
                app.show_confirmation(
                    plan_text(&plan),
                    then,
                    Some(plan.token),
                    Some(plan.expires_at),
                    Some(plan.action),
                );
            }
            Ok(spacedeck_tui::ops::Gated::Completed(answer)) => {
                app.pending_plan = None;
                app.absorb_sync_result(answer);
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::WatchStart { request, result } => match result {
            Ok(spacedeck_tui::ops::WatchStartAnswer::Planned {
                plan_token,
                expires_at,
                summary,
                request: planned,
            }) => {
                if request.spec.kind() != planned.spec.kind() {
                    app.pending_plan = None;
                    app.fail(stale_plan_error("watch"));
                    return;
                }
                let then = match &planned.spec {
                    spacedeck_tui::ops::WatchSpec::Sync(spec) => Effect::WatchStart {
                        profile: spec.profile.clone(),
                        on: spec.on.clone(),
                        plan: false,
                    },
                    spacedeck_tui::ops::WatchSpec::Gang(spec) => Effect::WatchGangStart {
                        gang_id: spec.gang_id.clone(),
                        run_id: spec
                            .run_id
                            .as_ref()
                            .map(|run_id| run_id.as_str().to_owned()),
                        on: spec.on.clone(),
                        plan: false,
                    },
                };
                if let spacedeck_tui::ops::WatchSpec::Gang(spec) = &planned.spec {
                    let Some(snapshot) = planned.snapshot.as_ref() else {
                        app.pending_plan = None;
                        app.fail(spacedeck_tui::ops::OpsError::refused(
                            "gang watch plan omitted its run snapshot",
                        ));
                        return;
                    };
                    if let Err(error) = validate_gang_watch_snapshot(spec, snapshot, None) {
                        app.pending_plan = None;
                        app.fail(error);
                        return;
                    }
                    if let spacedeck_tui::ops::WatchSpec::Gang(requested) = &request.spec
                        && requested.run_id.is_some()
                        && requested.run_id != spec.run_id
                    {
                        app.pending_plan = None;
                        app.fail(stale_plan_error("watch"));
                        return;
                    }
                }
                let mut canonical = planned;
                canonical.plan_only = false;
                canonical.plan_token = Some(plan_token.clone());
                app.watch_control_id = Some(canonical.control_id.clone());
                let run = match &canonical.spec {
                    spacedeck_tui::ops::WatchSpec::Gang(spec) => spec
                        .run_id
                        .as_ref()
                        .map_or_else(String::new, |run_id| format!("\nrun {}", run_id.as_str())),
                    spacedeck_tui::ops::WatchSpec::Sync(_) => String::new(),
                };
                app.set_pending_plan(spacedeck_tui::PendingPlan::Watch(canonical));
                app.show_confirmation(
                    format!("{summary}{run}\n\nplan token {plan_token}"),
                    then,
                    Some(plan_token),
                    Some(expires_at),
                    Some("watch".to_owned()),
                );
            }
            Ok(spacedeck_tui::ops::WatchStartAnswer::Started(started)) => {
                let valid = started.kind == request.spec.kind()
                    && match &request.spec {
                        spacedeck_tui::ops::WatchSpec::Gang(spec) => {
                            started.snapshot.as_ref().is_some_and(|snapshot| {
                                validate_gang_watch_snapshot(
                                    spec,
                                    snapshot,
                                    request.snapshot.as_ref(),
                                )
                                .is_ok()
                            })
                        }
                        spacedeck_tui::ops::WatchSpec::Sync(_) => started.snapshot.is_none(),
                    };
                if !valid {
                    app.pending_plan = None;
                    app.fail(stale_plan_error("watch"));
                    return;
                }
                app.watch_operation = Some(started.operation_id);
                app.watch_control_id = Some(request.control_id);
                app.watch_kind = Some(started.kind);
                app.watch_gang_id = started
                    .snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.manifest_id.clone());
                app.watch_run_id = started.snapshot.as_ref().and_then(|snapshot| {
                    snapshot
                        .run_id
                        .as_ref()
                        .map(|run_id| run_id.as_str().to_owned())
                });
                app.watch_lifecycle = Some(started.lifecycle);
                app.watch_summary = Some(started.summary.clone());
                app.watch_events.clear();
                app.watch_dropped_events = 0;
                let profile = watch_profile_name(app, started.snapshot.as_ref());
                app.sync_state.insert(
                    profile,
                    spacedeck_tui::adapter::watch_lifecycle_text(started.lifecycle).to_owned(),
                );
                app.status = started.summary;
                if let Some(run_id) = &app.watch_run_id {
                    let _ = std::fmt::Write::write_fmt(
                        &mut app.status,
                        format_args!(" · run {run_id}"),
                    );
                }
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::WatchStartUnavailable(error) => {
            app.pending_plan = None;
            app.fail(error);
        }
        BrowserAnswer::WatchHeartbeat(result) => match result {
            Ok(answer) => {
                if app.watch_operation.as_deref() != Some(answer.operation_id.as_str()) {
                    return;
                }
                app.watch_lifecycle = Some(answer.lifecycle);
                app.status = format!(
                    "watch heartbeat: {}{} ({}s lease)",
                    spacedeck_tui::adapter::watch_lifecycle_text(answer.lifecycle),
                    app.watch_run_id
                        .as_deref()
                        .map_or_else(String::new, |run_id| format!(" · run {run_id}")),
                    answer.lease_secs
                );
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::WatchStatus(result) => match result {
            Ok(status) => absorb_watch_status(app, status),
            Err(error) => app.fail(error),
        },
        BrowserAnswer::WatchStop(result) => match result {
            Ok(stopped) => {
                if app.watch_operation.as_deref() != Some(stopped.operation_id.as_str()) {
                    return;
                }
                let profile = watch_profile_name(app, None);
                app.watch_lifecycle = Some(stopped.lifecycle);
                app.watch_operation = None;
                app.watch_control_id = None;
                app.watch_kind = None;
                app.watch_gang_id = None;
                app.watch_run_id = None;
                app.watch_summary = Some(stopped.summary.clone());
                app.sync_state.insert(
                    profile,
                    spacedeck_tui::adapter::watch_lifecycle_text(stopped.lifecycle).to_owned(),
                );
                app.status = stopped.summary;
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Plans(result) => match result {
            Ok(plans) => app.config_plans = plans,
            Err(error) => app.fail(error),
        },
        BrowserAnswer::RevokePlan { result, plans } => {
            match result {
                Ok(message) => app.status = message,
                Err(error) => app.fail(error),
            }
            if let Ok(plans) = plans {
                app.config_plans = plans;
            }
        }
        BrowserAnswer::Profiles(result) => match result {
            Ok(profiles) => {
                app.profiles = profiles;
                app.load_errors.remove(&View::Sync);
            }
            Err(error) => app.load_failed(View::Sync, error.message),
        },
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
        std::panic::set_hook(Box::new(|info| {
            web_sys::console::error_1(&wasm_bindgen::JsValue::from_str(&info.to_string()));
        }));
    });
}

/// Absorbs what a run came back with, gate included.
///
/// Shared by the first call and the confirming one, because they answer with
/// the same two shapes and a browser that handled only one of them would drop
/// either the results or the plan.
fn absorb_run(
    app: &mut App,
    answer: Result<spacedeck_tui::ops::RunAnswer, spacedeck_tui::ops::OpsError>,
    outcomes: &[spacedeck::contract::HostResult],
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
) {
    match answer {
        Ok(spacedeck_tui::ops::RunAnswer::Rows(results)) => app.absorb_run_rows(results, outcomes),
        Ok(spacedeck_tui::ops::RunAnswer::NeedsConfirmation {
            token,
            expires_at,
            summary,
        }) => {
            app.show_confirmation(
                format!("{summary}\n\nplan token {token}"),
                Effect::ConfirmRun {
                    host_set,
                    command,
                    cwd,
                    env,
                    plan_token: token.clone(),
                },
                Some(token),
                Some(expires_at),
                Some("run".to_owned()),
            );
        }
        Err(error) => app.fail(error),
    }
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
mod tests {
    use super::{
        BrowserAnswer, EINK_REPAINT_MS, EffectExecutor, EinkThrottle, FramePacing, NO_TOKEN_STATUS,
        PENDING_TOKEN_ATTRIBUTE, PendingPlan, PendingPlans, RequestSlot, SelectionSnapshot,
        THEME_KEY, TOKEN_KEY, absorb_browser_answer, browser_manifest, browser_watch_control_id,
        eink_requested, execute_effect, page_credentials, paint, query_value, request_kind,
        translate,
    };
    use ratzilla::event::{KeyCode, KeyEvent};
    use spacedeck::telemetry::{GpuSample, HostSample};
    use spacedeck_tui::ops::{
        CannedOps, Gated, JobListing, JobRow, Listing, Plan, ResumeAnswer, ResumeRequest,
        WatchControlRequest, WatchLifecycle, WatchStopped,
    };
    use spacedeck_tui::{App, Effect, FleetOps, Key, View};
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use wasm_bindgen::{JsCast as _, closure::Closure};
    use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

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
        storage: web_sys::Storage,
        entries: Vec<(String, String)>,
    }

    impl LocalStorageSnapshot {
        fn capture(storage: &web_sys::Storage) -> Self {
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
        fn install(storage: &web_sys::Storage) -> Self {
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
    fn fresh_storage() -> web_sys::Storage {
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
        assert_eq!(query_value("?token=abc", "token"), Some("abc"));
        assert_eq!(query_value("token=abc", "token"), Some("abc"));
        assert_eq!(query_value("?theme=eink&token=abc", "token"), Some("abc"));
        assert_eq!(query_value("?theme=eink&token=abc", "theme"), Some("eink"));
        assert_eq!(query_value("?theme=", "theme"), Some(""));
        // A key that is a prefix of the one asked for is not it, and neither is
        // one that only appears inside a value.
        assert_eq!(query_value("?tokenish=abc", "token"), None);
        assert_eq!(query_value("?next=/?token=abc", "token"), None);
        assert_eq!(query_value("", "token"), None);
    }

    /// An executor with no server behind it, over a fresh `App`.
    fn tokenless_runtime() -> (Rc<RefCell<App>>, super::EffectExecutor) {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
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
            status: spacedeck::job::JobStatus::Running,
            liveness_error: Some("process_group_liveness_unknown".to_owned()),
        }
    }

    fn jobs_runtime(source: &Rc<RecordingOps>) -> (Rc<RefCell<App>>, EffectExecutor) {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Jobs;
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source.clone();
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

    fn stored_browser_token(storage: &web_sys::Storage) -> Option<String> {
        storage.get_item(TOKEN_KEY).expect("storage reads work")
    }

    fn browser_frame_at(app: &App, width: u16, height: u16) -> String {
        let mut terminal = ratzilla::ratatui::Terminal::new(
            ratzilla::ratatui::backend::TestBackend::new(width, height),
        )
        .expect("test terminal");
        terminal
            .draw(|frame| spacedeck_tui::view::draw(frame, app))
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
        stop_release: Rc<RefCell<Option<futures::channel::oneshot::Receiver<()>>>>,
        starts: Rc<RefCell<Vec<spacedeck_tui::ops::WatchStartRequest>>>,
        start_release: Rc<RefCell<Option<futures::channel::oneshot::Receiver<()>>>>,
        resumes: Rc<RefCell<Vec<ResumeRequest>>>,
        resume_fails: Rc<Cell<bool>>,
        revoke_transient_failures: Rc<Cell<usize>>,
        fleet_calls: Rc<Cell<usize>>,
        fleet_release: Rc<RefCell<Option<futures::channel::oneshot::Receiver<()>>>>,
        fleet_started: Rc<RefCell<Option<futures::channel::oneshot::Sender<()>>>>,
        jobs_result: Rc<RefCell<Option<Result<JobListing, spacedeck_tui::ops::OpsError>>>>,
        jobs_calls: Rc<Cell<usize>>,
        jobs_release: Rc<RefCell<Option<futures::channel::oneshot::Receiver<()>>>>,
        jobs_started: Rc<RefCell<Option<futures::channel::oneshot::Sender<()>>>>,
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

        fn watch_next_fleet_call(&self) -> futures::channel::oneshot::Receiver<()> {
            let (sender, receiver) = futures::channel::oneshot::channel();
            *self.fleet_started.borrow_mut() = Some(sender);
            receiver
        }
    }

    impl FleetOps for RecordingOps {
        fn fleet(
            &self,
        ) -> spacedeck_tui::ops::OpsFuture<
            '_,
            Result<Vec<spacedeck::telemetry::HostSample>, spacedeck_tui::ops::OpsError>,
        > {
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

        fn jobs(
            &self,
            all: bool,
        ) -> spacedeck_tui::ops::OpsFuture<
            '_,
            Result<
                spacedeck_tui::ops::Listing<spacedeck_tui::ops::JobRow>,
                spacedeck_tui::ops::OpsError,
            >,
        > {
            self.canned.jobs(all)
        }

        fn jobs_with_diagnostics(
            &self,
            all: bool,
        ) -> spacedeck_tui::ops::OpsFuture<'_, Result<JobListing, spacedeck_tui::ops::OpsError>>
        {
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

        fn logs<'a>(
            &'a self,
            job: &'a str,
            offset: u64,
            stderr: bool,
        ) -> spacedeck_tui::ops::OpsFuture<
            'a,
            Result<spacedeck_tui::ops::LogChunk, spacedeck_tui::ops::OpsError>,
        > {
            self.canned.logs(job, offset, stderr)
        }

        fn sync_profiles(&self) -> Vec<spacedeck_tui::ops::SyncRow> {
            self.canned.sync_profiles()
        }

        fn run<'a>(
            &'a self,
            host_set: &'a str,
            command: &'a [String],
            cwd: Option<&'a str>,
            env: &'a [String],
        ) -> spacedeck_tui::ops::OpsFuture<
            'a,
            Result<spacedeck_tui::ops::RunAnswer, spacedeck_tui::ops::OpsError>,
        > {
            self.canned.run(host_set, command, cwd, env)
        }

        fn cancel<'a>(
            &'a self,
            request: &'a spacedeck_tui::ops::CancelRequest,
        ) -> spacedeck_tui::ops::OpsFuture<
            'a,
            Result<spacedeck_tui::ops::CancelAnswer, spacedeck_tui::ops::OpsError>,
        > {
            self.canned.cancel(request)
        }

        fn ssh_target(&self, host: &str) -> Option<String> {
            self.canned.ssh_target(host)
        }

        fn resume<'a>(
            &'a self,
            request: &'a ResumeRequest,
        ) -> spacedeck_tui::ops::OpsFuture<
            'a,
            Result<Gated<ResumeAnswer, ResumeRequest>, spacedeck_tui::ops::OpsError>,
        > {
            let request = request.clone();
            let resumes = Rc::clone(&self.resumes);
            let fails = self.resume_fails.get();
            Box::pin(async move {
                resumes.borrow_mut().push(request.clone());
                if fails && !request.plan_only {
                    return Err(spacedeck_tui::ops::OpsError::refused("resume failed"));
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
                    Ok(Gated::Completed(ResumeAnswer::Preview(
                        spacedeck_tui::ops::ResumePreview {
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
                            liveness_errors: vec![spacedeck_tui::ops::ResumeLivenessError {
                                host: "work-1".to_owned(),
                                job_id: "sd-01JQZ000000000000000000000".to_owned(),
                                liveness_error: "process_group_liveness_unknown".to_owned(),
                            }],
                        },
                    )))
                }
            })
        }

        fn wake<'a>(
            &'a self,
            request: &'a spacedeck_tui::ops::WakeRequest,
        ) -> spacedeck_tui::ops::OpsFuture<
            'a,
            Result<spacedeck_tui::ops::WakeAnswer, spacedeck_tui::ops::OpsError>,
        > {
            self.canned.wake(request)
        }

        fn revoke_plan<'a>(
            &'a self,
            token: &'a str,
        ) -> spacedeck_tui::ops::OpsFuture<'a, Result<String, spacedeck_tui::ops::OpsError>>
        {
            let token = token.to_owned();
            let revoked = Rc::clone(&self.revoked);
            let error = self.revoke_error.clone();
            let transient = Rc::clone(&self.revoke_transient_failures);
            Box::pin(async move {
                revoked.borrow_mut().push(token.clone());
                if transient.get() > 0 {
                    transient.set(transient.get() - 1);
                    return Err(spacedeck_tui::ops::OpsError::transport(
                        "server unreachable",
                        true,
                    ));
                }
                match error {
                    Some(error) => Err(spacedeck_tui::ops::OpsError::refused(error)),
                    None => Ok(format!("revoked {token}")),
                }
            })
        }

        fn watch_start<'a>(
            &'a self,
            request: &'a spacedeck_tui::ops::WatchStartRequest,
        ) -> spacedeck_tui::ops::OpsFuture<
            'a,
            Result<spacedeck_tui::ops::WatchStartAnswer, spacedeck_tui::ops::OpsError>,
        > {
            Box::pin(async move {
                self.starts.borrow_mut().push(request.clone());
                if request.plan_only {
                    return Ok(spacedeck_tui::ops::WatchStartAnswer::Planned {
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
                Ok(spacedeck_tui::ops::WatchStartAnswer::Started(
                    spacedeck_tui::ops::WatchStarted {
                        operation_id: "late-watch".to_owned(),
                        kind: request.spec.kind(),
                        lifecycle: WatchLifecycle::Running,
                        summary: "watch started".to_owned(),
                        snapshot: None,
                        lease_secs: 30,
                    },
                ))
            })
        }

        fn watch_stop<'a>(
            &'a self,
            request: &'a WatchControlRequest,
        ) -> spacedeck_tui::ops::OpsFuture<'a, Result<WatchStopped, spacedeck_tui::ops::OpsError>>
        {
            let request = request.clone();
            let stopped = Rc::clone(&self.stopped);
            Box::pin(async move {
                stopped.borrow_mut().push(request.clone());
                let release = self.stop_release.borrow_mut().take();
                if let Some(release) = release {
                    let _ = release.await;
                }
                if self.stop_error.get() {
                    return Err(spacedeck_tui::ops::OpsError::refused("cleanup failed"));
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

    fn planned_wake_runtime(source: &Rc<RecordingOps>) -> (Rc<RefCell<App>>, EffectExecutor) {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Config;
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source.clone();
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        {
            let mut app = app.borrow_mut();
            app.show_confirmation(
                "wake 1 host(s): refused".to_owned(),
                Effect::Wake {
                    host: "refused".to_owned(),
                },
                Some("wake-plan".to_owned()),
                Some(u64::MAX),
                Some("wake".to_owned()),
            );
        }
        let selection = SelectionSnapshot::from_app(&app.borrow());
        let mut request = spacedeck_tui::ops::WakeRequest::new("refused");
        request.plan_token = Some("wake-plan".to_owned());
        runtime.pending.borrow_mut().wake = Some(PendingPlan::Wake {
            request,
            selection,
            expires_at: u64::MAX,
        });
        (app, runtime)
    }

    fn planned_resume_runtime(source: &Rc<RecordingOps>) -> (Rc<RefCell<App>>, EffectExecutor) {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Jobs;
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source.clone();
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        (app, runtime)
    }

    #[wasm_bindgen_test]
    async fn browser_resume_preserves_narrowing_through_plan_and_approval() {
        let (source, _) = RecordingOps::new(None);
        let (app, runtime) = planned_resume_runtime(&source);
        runtime.dispatch(Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: None,
            on: Some("@work".to_owned()),
        });
        settle().await;

        {
            let requests = source.resumes.borrow();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].on, Some("@work".to_owned()));
            assert_eq!(requests[0].run_id, None);
            assert!(requests[0].plan_only);
            assert!(requests[0].plan_token.is_none());
        }
        let then = match &app.borrow().overlay {
            spacedeck_tui::app::Overlay::Confirm { then, plan } => {
                assert!(plan.contains("process_group_liveness_unknown"), "{plan}");
                then.clone()
            }
            overlay => panic!("resume plan did not ask for confirmation: {overlay:?}"),
        };
        assert_eq!(
            *then,
            Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: Some("a".repeat(64)),
                on: Some("@work".to_owned()),
            }
        );

        runtime.key(Key::Char('y'));
        settle().await;
        let requests = source.resumes.borrow();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].on, Some("@work".to_owned()));
        assert_eq!(requests[1].run_id.as_deref(), Some("a".repeat(64).as_str()));
        assert!(!requests[1].plan_only);
        assert_eq!(requests[1].plan_token.as_deref(), Some("resume-plan"));
        assert!(app.borrow().pending_plan.is_none());
    }

    #[wasm_bindgen_test]
    async fn browser_resume_cannot_spend_a_plan_after_run_selection_changes() {
        let (source, _) = RecordingOps::new(None);
        let (app, runtime) = planned_resume_runtime(&source);
        runtime.dispatch(Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: None,
            on: None,
        });
        settle().await;

        runtime.dispatch(Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: Some("b".repeat(64)),
            on: None,
        });
        settle().await;

        assert_eq!(source.resumes.borrow().len(), 1, "stale plan was not sent");
        assert!(runtime.pending.borrow().resume.is_none());
        assert!(app.borrow().pending_plan.is_none());
        assert!(
            app.borrow().status.contains("fresh plan"),
            "{}",
            app.borrow().status
        );
    }

    #[wasm_bindgen_test]
    async fn browser_submit_preview_escape_revokes_once() {
        let (source, _) = RecordingOps::new(None);
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.overlay = spacedeck_tui::app::Overlay::Submit;
        initial.manifests = vec!["job.toml".to_owned()];
        initial.show_submit_plan(
            vec!["preview".to_owned()],
            Some("submit-plan".to_owned()),
            Some(u64::MAX),
        );
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source.clone();
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        runtime.key(Key::Esc);
        settle().await;
        assert_eq!(*source.revoked.borrow(), vec!["submit-plan"]);
        assert!(app.borrow().submit_plan_token.is_none());
    }

    /// Every modal key the browser treats as discarding a held submit plan
    /// revokes it, including the ones the shared app has no revoke of its own
    /// for: a fresh preview, the manifest editor and an unbound key.
    #[wasm_bindgen_test]
    async fn browser_submit_preview_discarded_by_any_key_revokes_once() {
        for key in [Key::Char('p'), Key::Char('e'), Key::Char('z')] {
            let (source, _) = RecordingOps::new(None);
            let mut initial = App::new(Vec::new());
            initial.face = spacedeck_tui::app::Face::Browser;
            initial.overlay = spacedeck_tui::app::Overlay::Submit;
            initial.manifests = vec!["job.toml".to_owned()];
            initial.show_submit_plan(
                vec!["preview".to_owned()],
                Some("submit-plan".to_owned()),
                Some(u64::MAX),
            );
            let app = Rc::new(RefCell::new(initial));
            let ops: Rc<dyn FleetOps> = source.clone();
            let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
            runtime.key(key);
            settle().await;
            assert_eq!(*source.revoked.borrow(), vec!["submit-plan"], "{key:?}");
        }
    }

    #[wasm_bindgen_test]
    fn browser_refuses_resume_plan_without_a_resolved_run_id() {
        let mut app = App::new(Vec::new());
        app.face = spacedeck_tui::app::Face::Browser;
        let request = ResumeRequest::new("sweep");
        super::absorb_browser_answer(
            &mut app,
            &mut spacedeck_tui::adapter::Freshness::default(),
            BrowserAnswer::Resume {
                result: Ok(Gated::Plan(Plan {
                    token: "unresolved-plan".to_owned(),
                    expires_at: u64::MAX,
                    action: "resume".to_owned(),
                    summary: "resume sweep".to_owned(),
                    hosts: vec!["work-1".to_owned()],
                    next_step: "press y".to_owned(),
                    jobs: None,
                    run_id: None,
                    request,
                })),
            },
        );

        assert_eq!(app.overlay, spacedeck_tui::app::Overlay::None);
        assert!(
            app.status.contains("did not resolve a coordinated run id"),
            "{}",
            app.status
        );
    }

    #[wasm_bindgen_test]
    fn browser_resume_result_status_includes_liveness_diagnostic() {
        let mut app = App::new(Vec::new());
        app.face = spacedeck_tui::app::Face::Browser;
        super::absorb_browser_answer(
            &mut app,
            &mut spacedeck_tui::adapter::Freshness::default(),
            BrowserAnswer::Resume {
                result: Ok(Gated::Completed(ResumeAnswer::Preview(
                    spacedeck_tui::ops::ResumePreview {
                        schema: "spacedeck/v1".to_owned(),
                        ok: true,
                        manifest_id: "sweep".to_owned(),
                        run_id: Some("a".repeat(64)),
                        found_on: "work-1".to_owned(),
                        total: 1,
                        already_placed: 1,
                        remaining: 0,
                        placed_now: 0,
                        unread_excluded: Vec::new(),
                        liveness_errors: vec![spacedeck_tui::ops::ResumeLivenessError {
                            host: "work-1".to_owned(),
                            job_id: "sd-01JQZ000000000000000000000".to_owned(),
                            liveness_error: "process_group_liveness_unknown".to_owned(),
                        }],
                    },
                ))),
            },
        );
        assert!(app.status.contains("work-1"), "{}", app.status);
        assert!(app.status.contains(&"a".repeat(64)), "{}", app.status);
        assert!(
            app.status.contains("process_group_liveness_unknown"),
            "{}",
            app.status
        );
    }

    #[wasm_bindgen_test]
    async fn cancelling_a_resume_confirmation_does_not_execute_again() {
        let (source, revoked) = RecordingOps::new(None);
        let (app, runtime) = planned_resume_runtime(&source);
        runtime.dispatch(Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: None,
            on: Some("@work".to_owned()),
        });
        settle().await;
        runtime.key(Key::Esc);
        settle().await;

        assert_eq!(source.resumes.borrow().len(), 1);
        assert_eq!(revoked.borrow().as_slice(), ["resume-plan"]);
        assert!(runtime.pending.borrow().resume.is_none());
        assert_eq!(app.borrow().overlay, spacedeck_tui::app::Overlay::None);
    }

    /// A served drain's warnings ride on the answer note; a lost job whose
    /// leases stay held must still be named on the status line. The browser
    /// prints the terminal's sentence (`spacedeck_tui::adapter`, §3.1), which
    /// carries the whole note.
    #[wasm_bindgen_test]
    fn submit_and_resume_messages_keep_the_drain_warnings_a_note_carries() {
        let warned = "watch the Jobs tab; warning: could not reclaim the leases of lost \
                      job sd-1 on edge: refused; warning: 2 more not shown";
        let submitted = |note: &str| {
            spacedeck_tui::ops::SubmitAnswer::Placed(
                serde_json::from_value(serde_json::json!({
                    "schema": "spacedeck.submit.v1", "ok": true, "manifest_id": "seed",
                    "run_id": null, "total": 1, "finished": [], "running": [],
                    "unplaced": [], "note": note,
                }))
                .unwrap(),
            )
        };
        assert_eq!(
            spacedeck_tui::adapter::submit_status(&submitted(warned)),
            "submit seed: 1 job(s), 0 running, 0 unplaced — watch the Jobs tab; warning: \
             could not reclaim the leases of lost job sd-1 on edge: refused; warning: 2 more \
             not shown"
        );
        assert_eq!(
            spacedeck_tui::adapter::submit_status(&submitted("watch the Jobs tab")),
            "submit seed: 1 job(s), 0 running, 0 unplaced — watch the Jobs tab"
        );
        let resumed = spacedeck_tui::ops::ResumeAnswer::Placed(
            serde_json::from_value(serde_json::json!({
                "schema": "spacedeck.resume.v1", "ok": true, "manifest_id": "seed",
                "run_id": null, "found_on": "edge", "total": 2, "already_placed": 1,
                "remaining": 0, "running": [], "unplaced": [], "note": warned,
            }))
            .unwrap(),
        );
        assert_eq!(
            spacedeck_tui::adapter::resume_status(&resumed),
            "resume seed: 0 remaining, 0 running, 0 unplaced — watch the Jobs tab; warning: \
             could not reclaim the leases of lost job sd-1 on edge: refused; warning: 2 more \
             not shown"
        );
    }

    /// An approved resume that fails leaves its approval unspent, so the plan
    /// is revoked once; one that completes spent it, so nothing is revoked.
    #[wasm_bindgen_test]
    async fn an_approved_resume_revokes_its_plan_only_when_it_fails() {
        for fails in [true, false] {
            let (source, revoked) = RecordingOps::new(None);
            source.resume_fails.set(fails);
            let (_, runtime) = planned_resume_runtime(&source);
            runtime.dispatch(Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: None,
                on: Some("@work".to_owned()),
            });
            settle().await;
            runtime.key(Key::Char('y'));
            settle().await;

            assert_eq!(source.resumes.borrow().len(), 2);
            let expected: &[&str] = if fails { &["resume-plan"] } else { &[] };
            assert_eq!(revoked.borrow().as_slice(), expected, "fails={fails}");
        }
    }

    #[wasm_bindgen_test]
    async fn cancelling_a_wake_confirmation_revokes_its_server_plan() {
        let (source, revoked) = RecordingOps::new(None);
        let (app, runtime) = planned_wake_runtime(&source);

        runtime.key(Key::Esc);
        assert!(runtime.pending.borrow().wake.is_none());
        settle().await;

        assert_eq!(revoked.borrow().as_slice(), ["wake-plan"]);
        assert!(source.canned.wakes.lock().unwrap().is_empty());
        assert!(app.borrow().failure.is_none(), "{}", app.borrow().status);
        assert_eq!(app.borrow().status, "revoked wake-plan");
    }

    #[wasm_bindgen_test]
    async fn revocations_have_an_independent_slot_and_drain_in_order() {
        let (source, revoked) = RecordingOps::new(None);
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        "private action input".clone_into(&mut initial.submit_text);
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source;
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));

        assert_eq!(
            request_kind(&Effect::RevokePlan {
                token: "one".into()
            }),
            (RequestSlot::RevokePlan, false)
        );
        runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), RequestSlot::Action, true)
            .expect("in-flight Action mutation");
        assert!(
            runtime
                .book
                .borrow()
                .active
                .contains_key(&RequestSlot::Action)
        );

        runtime.dispatch(Effect::RevokePlan {
            token: "one".into(),
        });
        runtime.dispatch(Effect::RevokePlan {
            token: "two".into(),
        });
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["one", "two"]);
        assert!(
            runtime
                .book
                .borrow()
                .active
                .contains_key(&RequestSlot::Action)
        );
        assert_eq!(app.borrow().submit_text, "private action input");
        assert!(app.borrow().failure.is_none());
    }

    #[wasm_bindgen_test]
    async fn a_plan_answer_rejected_by_the_selection_fence_is_revoked_once() {
        let (source, revoked) = RecordingOps::new(None);
        let (app, runtime) = jobs_runtime(&source);
        let mut ticket = runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), RequestSlot::Preview, false)
            .expect("preview ticket");
        let shared = app
            .borrow_mut()
            .begin_request(spacedeck_tui::app::RequestKind::Detail, false);
        assert!(
            runtime
                .book
                .borrow_mut()
                .attach_shared(&ticket, shared.clone())
        );
        ticket.shared = Some(shared);
        app.borrow_mut().view = View::Config;

        runtime.finish(
            &ticket,
            BrowserAnswer::Wake {
                result: Ok(Gated::Plan(spacedeck_tui::ops::Plan {
                    token: "fenced-plan".to_owned(),
                    expires_at: u64::MAX,
                    action: "wake".to_owned(),
                    summary: "wake host".to_owned(),
                    hosts: vec!["worker-1".to_owned()],
                    next_step: "confirm".to_owned(),
                    jobs: None,
                    run_id: None,
                    request: spacedeck_tui::ops::WakeRequest::new("worker-1"),
                })),
            },
        );
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["fenced-plan"]);
    }

    #[wasm_bindgen_test]
    async fn a_rejected_submit_plan_is_revoked_once() {
        let (source, revoked) = RecordingOps::new(None);
        let (app, runtime) = jobs_runtime(&source);
        let mut ticket = runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), RequestSlot::Preview, false)
            .expect("preview ticket");
        let shared = app
            .borrow_mut()
            .begin_request(spacedeck_tui::app::RequestKind::Detail, false);
        assert!(
            runtime
                .book
                .borrow_mut()
                .attach_shared(&ticket, shared.clone())
        );
        ticket.shared = Some(shared);
        let request = spacedeck_tui::ops::SubmitRequest::text("[job]", "once");
        runtime.finish(
            &ticket,
            BrowserAnswer::Submit {
                request: request.clone(),
                result: Ok(Gated::Plan(spacedeck_tui::ops::Plan {
                    token: "invalid-submit-plan".to_owned(),
                    expires_at: u64::MAX,
                    action: "submit".to_owned(),
                    summary: "submit manifest".to_owned(),
                    hosts: vec!["worker-1".to_owned()],
                    next_step: "confirm".to_owned(),
                    jobs: None,
                    run_id: None,
                    request,
                })),
            },
        );
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["invalid-submit-plan"]);
        assert!(app.borrow().failure.is_some());
    }

    #[wasm_bindgen_test]
    async fn logout_revokes_held_plans_before_dropping_the_source() {
        let (source, revoked) = RecordingOps::new(None);
        let (_, runtime) = planned_wake_runtime(&source);
        runtime
            .queued_revokes
            .borrow_mut()
            .push_back("queued-plan".to_owned());
        runtime.forget_token();
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["queued-plan", "wake-plan"]);
        assert!(runtime.ops.borrow().is_none());
    }

    /// A revocation waits only behind another revocation. Neither a full read
    /// cap nor a selection change may lose one: as a deferred read it was
    /// refused at the cap, and the second replaced the first in the book.
    #[wasm_bindgen_test]
    async fn revocations_refused_behind_reads_and_each_other_all_reach_the_server() {
        let (source, revoked) = RecordingOps::new(None);
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source.clone();
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        for slot in [
            RequestSlot::Fleet,
            RequestSlot::Jobs,
            RequestSlot::Logs,
            RequestSlot::Sessions,
        ] {
            runtime
                .book
                .borrow_mut()
                .begin(&app.borrow(), slot, false)
                .expect("a read below the cap");
        }

        runtime.dispatch(Effect::RevokePlan {
            token: "first".to_owned(),
        });
        runtime.dispatch(Effect::RevokePlan {
            token: "second".to_owned(),
        });
        app.borrow_mut().view = View::Jobs;
        runtime.book.borrow_mut().observe(&app.borrow());
        settle().await;

        assert_eq!(revoked.borrow().as_slice(), ["first", "second"]);
    }

    fn revoking_runtime(source: &Rc<RecordingOps>) -> (Rc<RefCell<App>>, EffectExecutor) {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source.clone();
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        (app, runtime)
    }

    fn approved_action_ticket(
        app: &Rc<RefCell<App>>,
        runtime: &EffectExecutor,
    ) -> super::RequestTicket {
        let mut ticket = runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), RequestSlot::Action, true)
            .expect("approved action ticket");
        ticket.approved_plan_token = Some("approved".to_owned());
        let shared = app
            .borrow_mut()
            .begin_request(super::shared_request_kind(RequestSlot::Action), true);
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
    async fn failed_approved_request_revokes_its_token_once() {
        let (source, revoked) = RecordingOps::new(None);
        let (app, runtime) = revoking_runtime(&source);
        let ticket = approved_action_ticket(&app, &runtime);
        runtime.finish(
            &ticket,
            BrowserAnswer::Cancel {
                result: Err(spacedeck_tui::ops::OpsError::refused("failed")),
            },
        );
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["approved"]);
    }

    #[wasm_bindgen_test]
    async fn successful_approved_request_does_not_revoke_its_token() {
        let (source, revoked) = RecordingOps::new(None);
        let (app, runtime) = revoking_runtime(&source);
        let ticket = approved_action_ticket(&app, &runtime);
        runtime.finish(
            &ticket,
            BrowserAnswer::Run {
                result: Ok(spacedeck_tui::ops::RunAnswer::Rows(Vec::new())),
                outcomes: Vec::new(),
                host_set: "work".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
        );
        settle().await;
        assert!(revoked.borrow().is_empty());
    }

    #[wasm_bindgen_test]
    async fn logout_during_approved_request_revokes_through_live_source() {
        let (source, revoked) = RecordingOps::new(None);
        let (app, runtime) = revoking_runtime(&source);
        let _ticket = approved_action_ticket(&app, &runtime);
        runtime.forget_token();
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["approved"]);
    }

    /// A repeat of the revocation in flight is the same withdrawal, not a
    /// second one queued to run after it.
    #[wasm_bindgen_test]
    async fn a_revocation_repeated_while_in_flight_is_sent_once() {
        let (source, revoked) = RecordingOps::new(None);
        let (_, runtime) = revoking_runtime(&source);
        for _ in 0..2 {
            runtime.dispatch(Effect::RevokePlan {
                token: "plan".to_owned(),
            });
        }
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["plan"]);
    }

    /// Past the queue bound the oldest waiting revocation is dropped, visibly;
    /// every other one still reaches the server in order.
    #[wasm_bindgen_test]
    async fn a_revocation_queue_past_its_bound_drops_only_the_oldest_waiting() {
        let (source, revoked) = RecordingOps::new(None);
        let (app, runtime) = revoking_runtime(&source);
        let tokens: Vec<String> = (0..=super::MAX_QUEUED_REVOKES + 1)
            .map(|index| format!("plan-{index}"))
            .collect();
        for token in &tokens {
            runtime.dispatch(Effect::RevokePlan {
                token: token.clone(),
            });
        }
        assert_eq!(app.borrow().status, super::REVOKE_QUEUE_DROPPED);
        settle().await;
        // The first is in flight, so the queue overflows by one and drops the
        // oldest waiting token, the second.
        let mut expected = tokens.clone();
        expected.remove(1);
        assert_eq!(revoked.borrow().as_slice(), expected.as_slice());
    }

    /// A source swap aborts the revocation in flight before the server may
    /// have seen it, and the new source sends it instead.
    #[wasm_bindgen_test]
    async fn a_revocation_cancelled_by_a_source_swap_is_sent_by_the_new_source() {
        let (old, old_revoked) = RecordingOps::new(None);
        let (new, new_revoked) = RecordingOps::new(None);
        let (_, runtime) = revoking_runtime(&old);
        runtime.dispatch(Effect::RevokePlan {
            token: "plan".to_owned(),
        });
        let replacement: Rc<dyn FleetOps> = new.clone();
        runtime.replace_source(Some(replacement));
        settle().await;
        assert!(
            old_revoked.borrow().is_empty(),
            "{:?}",
            old_revoked.borrow()
        );
        assert_eq!(new_revoked.borrow().as_slice(), ["plan"]);
    }

    /// A swap that resends the revocation it aborted keeps the queue bound:
    /// with the queue full, the aborted one (the oldest, which may already
    /// have reached the old source) is dropped, visibly, and the rest go out.
    #[wasm_bindgen_test]
    async fn a_revocation_resent_after_a_source_swap_respects_the_queue_bound() {
        let (old, old_revoked) = RecordingOps::new(None);
        let (new, new_revoked) = RecordingOps::new(None);
        let (app, runtime) = revoking_runtime(&old);
        let tokens: Vec<String> = (0..=super::MAX_QUEUED_REVOKES)
            .map(|index| format!("plan-{index}"))
            .collect();
        for token in &tokens {
            runtime.dispatch(Effect::RevokePlan {
                token: token.clone(),
            });
        }
        assert_ne!(app.borrow().status, super::REVOKE_QUEUE_DROPPED);
        let replacement: Rc<dyn FleetOps> = new.clone();
        runtime.replace_source(Some(replacement));
        assert_eq!(app.borrow().status, super::REVOKE_QUEUE_DROPPED);
        assert!(runtime.queued_revokes.borrow().len() <= super::MAX_QUEUED_REVOKES);
        settle().await;
        assert!(old_revoked.borrow().is_empty());
        assert_eq!(new_revoked.borrow().as_slice(), &tokens[1..]);
    }

    async fn wait_ms(ms: i32) {
        let promise = wasm_bindgen_futures::js_sys::Promise::new(&mut |resolve, _| {
            web_sys::window()
                .expect("a window")
                .set_timeout_with_callback_and_timeout_and_arguments_0(&resolve, ms)
                .expect("a timer");
        });
        wasm_bindgen_futures::JsFuture::from(promise)
            .await
            .expect("the timer fires");
    }

    fn first_retry_ms() -> i32 {
        i32::try_from(spacedeck_tui::app::REVOKE_RETRY_DELAYS[0].as_millis()).unwrap()
    }

    /// A revocation that fails retryably goes out again after its wait,
    /// instead of leaving the plan live for its whole TTL.
    #[wasm_bindgen_test]
    async fn a_revocation_that_fails_retryably_is_sent_again_after_its_wait() {
        let (source, revoked) = RecordingOps::new(None);
        source.revoke_transient_failures.set(1);
        let (app, runtime) = revoking_runtime(&source);
        runtime.dispatch(Effect::RevokePlan {
            token: "plan".to_owned(),
        });
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["plan"]);
        assert!(
            app.borrow().status.contains("retrying in 2s"),
            "{}",
            app.borrow().status
        );
        wait_ms(first_retry_ms() - 500).await;
        assert_eq!(revoked.borrow().len(), 1, "retried before its wait");
        wait_ms(700).await;
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["plan", "plan"]);
        assert!(!runtime.revoke_retries.borrow().waiting("plan"));
    }

    /// Logout sends a waiting retry once, and the timer it leaves behind does
    /// not send it again.
    #[wasm_bindgen_test]
    async fn logout_sends_a_waiting_revocation_retry_once() {
        let (source, revoked) = RecordingOps::new(None);
        source.revoke_transient_failures.set(1);
        let (_, runtime) = revoking_runtime(&source);
        runtime.dispatch(Effect::RevokePlan {
            token: "plan".to_owned(),
        });
        settle().await;
        runtime.forget_token();
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["plan", "plan"]);
        wait_ms(first_retry_ms() + 200).await;
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["plan", "plan"]);
    }

    /// Logout aborts the revocation in flight; the last revocations it sends
    /// before dropping the source include that one.
    #[wasm_bindgen_test]
    async fn logout_resends_the_revocation_it_aborts() {
        let (source, revoked) = RecordingOps::new(None);
        let (_, runtime) = revoking_runtime(&source);
        runtime.dispatch(Effect::RevokePlan {
            token: "plan".to_owned(),
        });
        runtime.forget_token();
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["plan"]);
    }

    /// The wipe runs after every completed mutation, while another plan may
    /// still be on screen awaiting its `y`. It revokes the Run and Submit
    /// plans it drops and never the plan it keeps, whose approval would
    /// otherwise fail as unknown.
    #[wasm_bindgen_test]
    async fn private_wipe_revokes_only_the_plans_it_drops() {
        let (source, revoked) = RecordingOps::new(None);
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.confirmation = Some(spacedeck_tui::app::ConfirmationMeta {
            plan_token: Some("sync-plan".to_owned()),
            expires_at: Some(u64::MAX),
            action: Some("sync".to_owned()),
        });
        initial.pending_plan = Some(spacedeck_tui::PendingPlan::Sync(
            spacedeck_tui::ops::SyncRequest {
                profile: "code".to_owned(),
                on: None,
                plan_only: false,
                plan_token: Some("sync-plan".to_owned()),
            },
        ));
        initial.submit_plan_token = Some("submit-plan".to_owned());
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source.clone();
        let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));

        runtime.clear_private_state();
        settle().await;

        assert_eq!(revoked.borrow().as_slice(), ["submit-plan"]);
        assert_eq!(
            app.borrow()
                .confirmation
                .as_ref()
                .and_then(|confirmation| confirmation.plan_token.as_deref()),
            Some("sync-plan")
        );
    }

    /// A wipe's revocation that fails transiently is sent again after its
    /// wait, like one through the request book, and the kept plan is still
    /// never revoked.
    #[wasm_bindgen_test]
    async fn a_wipe_revocation_that_fails_retryably_is_sent_again() {
        let (source, revoked) = RecordingOps::new(None);
        source.revoke_transient_failures.set(1);
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.confirmation = Some(spacedeck_tui::app::ConfirmationMeta {
            plan_token: Some("sync-plan".to_owned()),
            expires_at: Some(u64::MAX),
            action: Some("sync".to_owned()),
        });
        initial.pending_plan = Some(spacedeck_tui::PendingPlan::Sync(
            spacedeck_tui::ops::SyncRequest {
                profile: "code".to_owned(),
                on: None,
                plan_only: false,
                plan_token: Some("sync-plan".to_owned()),
            },
        ));
        initial.submit_plan_token = Some("submit-plan".to_owned());
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source.clone();
        let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));

        runtime.clear_private_state();
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["submit-plan"]);
        assert!(
            app.borrow().status.contains("retrying in 2s"),
            "{}",
            app.borrow().status
        );

        wait_ms(first_retry_ms() + 200).await;
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["submit-plan", "submit-plan"]);
        assert!(!runtime.revoke_retries.borrow().waiting("submit-plan"));
    }

    fn test_plan<R>(
        token: &str,
        run_id: Option<String>,
        request: R,
    ) -> spacedeck_tui::ops::Plan<R> {
        spacedeck_tui::ops::Plan {
            token: token.to_owned(),
            expires_at: u64::MAX,
            action: "test".to_owned(),
            summary: "test preview".to_owned(),
            hosts: vec!["worker-1".to_owned()],
            next_step: "confirm".to_owned(),
            jobs: None,
            run_id,
            request,
        }
    }

    /// Keeps every plan variant on the same finish path for this regression.
    #[allow(clippy::too_many_lines)]
    #[wasm_bindgen_test]
    async fn every_accepted_plan_answer_is_retained_without_revocation() {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Config;
        let app = Rc::new(RefCell::new(initial));
        let (source, revoked) = RecordingOps::new(None);
        let ops: Rc<dyn FleetOps> = source;
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        let submit = spacedeck_tui::ops::SubmitRequest {
            run_id: Some("run-id".to_owned()),
            ..spacedeck_tui::ops::SubmitRequest::text("[job]", "once")
        };
        let resume = ResumeRequest {
            run_id: Some("run-id".to_owned()),
            ..ResumeRequest::new("manifest")
        };
        let cancel = spacedeck_tui::ops::CancelRequest::new("job-id");
        let wake = spacedeck_tui::ops::WakeRequest::new("worker-1");
        let watch_control = spacedeck_tui::ops::WatchControlId::new("browser-test-control")
            .expect("watch identity");
        let watch_request = spacedeck_tui::ops::WatchStartRequest {
            control_id: watch_control,
            spec: spacedeck_tui::ops::WatchSpec::Sync(spacedeck_tui::ops::SyncWatchSpec {
                profile: "code".to_owned(),
                on: None,
            }),
            plan_only: true,
            plan_token: None,
            snapshot: None,
        };
        let answers = vec![
            BrowserAnswer::Run {
                result: Ok(spacedeck_tui::ops::RunAnswer::NeedsConfirmation {
                    token: "run-plan".to_owned(),
                    expires_at: u64::MAX,
                    summary: "run command".to_owned(),
                }),
                outcomes: Vec::new(),
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
            BrowserAnswer::Sync {
                request: spacedeck_tui::ops::SyncRequest::new("code"),
                result: Ok(Gated::Plan(test_plan(
                    "sync-plan",
                    None,
                    spacedeck_tui::ops::SyncRequest::new("code"),
                ))),
            },
            BrowserAnswer::Submit {
                request: submit.clone(),
                result: Ok(Gated::Plan(test_plan(
                    "submit-plan",
                    Some("run-id".to_owned()),
                    submit,
                ))),
            },
            BrowserAnswer::Resume {
                result: Ok(Gated::Plan(test_plan(
                    "resume-plan",
                    Some("run-id".to_owned()),
                    resume,
                ))),
            },
            BrowserAnswer::Cancel {
                result: Ok(Gated::Plan(test_plan("cancel-plan", None, cancel))),
            },
            BrowserAnswer::Wake {
                result: Ok(Gated::Plan(test_plan("wake-plan", None, wake))),
            },
            BrowserAnswer::WatchStart {
                request: watch_request.clone(),
                result: Ok(spacedeck_tui::ops::WatchStartAnswer::Planned {
                    plan_token: "watch-plan".to_owned(),
                    expires_at: u64::MAX,
                    summary: "start watch".to_owned(),
                    request: watch_request,
                }),
            },
        ];
        for answer in answers {
            let token = super::answer_plan_token(&answer).expect("plan token extracted");
            let mut ticket = runtime
                .book
                .borrow_mut()
                .begin(&app.borrow(), RequestSlot::Action, true)
                .expect("action ticket");
            let shared = app
                .borrow_mut()
                .begin_request(spacedeck_tui::app::RequestKind::Action, true);
            assert!(
                runtime
                    .book
                    .borrow_mut()
                    .attach_shared(&ticket, shared.clone())
            );
            ticket.shared = Some(shared);
            runtime.finish(&ticket, answer);
            settle().await;
            let pending = runtime.pending.borrow();
            assert!(super::pending_has_token(&pending, &token), "{token}");
            assert!(super::held_plan_tokens(&app.borrow(), &pending).contains(&token));
            assert!(
                revoked.borrow().is_empty(),
                "accepted token revoked: {token}"
            );
        }
        assert_eq!(
            super::held_plan_tokens(&app.borrow(), &runtime.pending.borrow()).len(),
            7
        );
    }

    #[wasm_bindgen_test]
    async fn wake_confirmation_scroll_and_approval_do_not_revoke() {
        let (source, revoked) = RecordingOps::new(None);
        let (app, runtime) = planned_wake_runtime(&source);
        for key in [Key::Char('j'), Key::Down, Key::Char('d'), Key::Char('u')] {
            runtime.key(key);
        }
        assert!(revoked.borrow().is_empty());
        assert!(runtime.pending.borrow().wake.is_some());
        assert!(matches!(
            app.borrow().overlay,
            spacedeck_tui::app::Overlay::Confirm { .. }
        ));

        runtime.key(Key::Char('y'));
        settle().await;

        let wakes = source.canned.wakes.lock().unwrap();
        assert_eq!(wakes.len(), 1);
        assert!(!wakes[0].plan_only);
        assert_eq!(wakes[0].plan_token.as_deref(), Some("wake-plan"));
        // This fake refuses the approved wake, so the approval it carried is
        // withdrawn once afterwards; approval itself revoked nothing.
        assert_eq!(revoked.borrow().as_slice(), ["wake-plan"]);
    }

    #[wasm_bindgen_test]
    async fn a_failed_cancelled_wake_revoke_stays_visible() {
        let (source, revoked) = RecordingOps::new(Some("revoke failed"));
        let (app, runtime) = planned_wake_runtime(&source);
        runtime.key(Key::Esc);
        settle().await;

        assert_eq!(revoked.borrow().as_slice(), ["wake-plan"]);
        assert!(
            app.borrow()
                .failure
                .as_deref()
                .is_some_and(|failure| failure.contains("revoke failed"))
        );
        assert!(source.canned.wakes.lock().unwrap().is_empty());
    }

    fn watch_runtime(
        source: &Rc<RecordingOps>,
        active: bool,
    ) -> (Rc<RefCell<App>>, EffectExecutor) {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Sync;
        initial.watch_control_id =
            Some(spacedeck_tui::ops::WatchControlId::new("browser-watch-control").unwrap());
        if active {
            initial.watch_operation = Some("watch-operation".to_owned());
            initial.watch_lifecycle = Some(WatchLifecycle::Running);
        }
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source.clone();
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        (app, runtime)
    }

    #[wasm_bindgen_test]
    async fn logout_stops_owned_watch_and_clears_control_identity() {
        let storage = fresh_storage();
        storage.set_item(TOKEN_KEY, "synthetic-token").unwrap();
        let root = web_sys::window()
            .unwrap()
            .document()
            .unwrap()
            .document_element()
            .unwrap();
        root.set_attribute(super::WATCH_CONTROL_ATTRIBUTE, "browser-watch-control")
            .unwrap();
        let (source, _) = RecordingOps::new(None);
        let (app, runtime) = watch_runtime(&source, true);
        // Startup uses the same shell-generated bytes for idempotency. This
        // alias must not retain a forgotten watch credential in the app.
        {
            let mut app = app.borrow_mut();
            "browser-watch-control".clone_into(&mut app.session_nonce);
            app.profiles = ["watched", "other"]
                .map(|name| spacedeck_tui::ops::SyncRow {
                    name: name.to_owned(),
                    direction: "push".to_owned(),
                    host_set: "@all".to_owned(),
                })
                .to_vec();
            app.sync_state
                .insert("watched".to_owned(), "watching".to_owned());
            app.profile_cursor = 1;
        }
        "synthetic-token".clone_into(&mut runtime.saved_token.borrow_mut());
        runtime.forget_token();
        assert!(runtime.ops.borrow().is_none());
        assert!(runtime.saved_token.borrow().is_empty());
        assert!(app.borrow().watch_control_id.is_none());
        assert!(app.borrow().watch_operation.is_none());
        assert!(app.borrow().watch_lifecycle.is_none());
        assert!(app.borrow().session_nonce.is_empty());
        assert!(app.borrow().sync_state.is_empty());
        assert_eq!(storage.get_item(TOKEN_KEY).unwrap(), None);
        assert!(root.get_attribute(super::WATCH_CONTROL_ATTRIBUTE).is_none());
        settle().await;
        assert_eq!(source.stopped.borrow().len(), 1);
        assert_eq!(source.stopped.borrow()[0].operation_id, "watch-operation");
        assert!(app.borrow().status.contains("watch stop acknowledged"));
        let mut terminal =
            ratzilla::ratatui::Terminal::new(ratzilla::ratatui::backend::TestBackend::new(110, 20))
                .unwrap();
        terminal
            .draw(|frame| spacedeck_tui::view::draw(frame, &app.borrow()))
            .unwrap();
        let frame = terminal
            .backend()
            .buffer()
            .content
            .iter()
            .map(ratzilla::ratatui::buffer::Cell::symbol)
            .collect::<String>();
        assert!(frame.contains("watch stop acknowledged"), "{frame}");
        assert!(!frame.contains("browser-watch-control"));
        assert!(frame.contains("watched") && frame.contains("other"));
        assert!(!frame.contains("watching"), "{frame}");
        wasm_bindgen_test::console_log!("logout 110x20 frame: {}", frame);
        runtime.forget_token();
        settle().await;
        assert_eq!(
            source.stopped.borrow().len(),
            1,
            "repeated logout is idempotent"
        );
    }

    #[wasm_bindgen_test]
    async fn logout_watch_failure_and_gang_detach_remain_truthful() {
        for detached in [false, true] {
            let (source, _) = RecordingOps::new(None);
            source.stop_error.set(!detached);
            source.stop_detached.set(detached);
            let (app, runtime) = watch_runtime(&source, true);
            runtime.forget_token();
            settle().await;
            let app = app.borrow();
            assert!(app.watch_control_id.is_none());
            assert!(app.watch_lifecycle.is_none());
            assert!(app.status.contains(if detached {
                "jobs remain running"
            } else {
                "cleanup unconfirmed"
            }));
            assert!(!app.status.contains("watch stop acknowledged"));
        }
    }

    #[wasm_bindgen_test]
    async fn logout_stops_a_start_acknowledged_after_logout() {
        let (source, _) = RecordingOps::new(None);
        let (app, runtime) = watch_runtime(&source, false);
        runtime.dispatch(Effect::WatchStart {
            profile: "code".to_owned(),
            on: None,
            plan: true,
        });
        settle().await;
        assert!(runtime.pending.borrow().watch.is_some());
        let (send, receive) = futures::channel::oneshot::channel();
        *source.start_release.borrow_mut() = Some(receive);
        runtime.key(Key::Char('y'));
        settle().await;
        assert_eq!(source.starts.borrow().len(), 2);
        assert!(!source.starts.borrow()[1].plan_only);
        runtime.forget_token();
        assert!(app.borrow().watch_control_id.is_none());
        send.send(()).unwrap();
        settle().await;
        assert_eq!(source.stopped.borrow().len(), 1);
        assert_eq!(source.stopped.borrow()[0].operation_id, "late-watch");
        assert!(app.borrow().watch_operation.is_none());
        assert!(app.borrow().watch_control_id.is_none());
        assert!(!app.borrow().busy);
        assert!(runtime.ops.borrow().is_none());
    }

    #[wasm_bindgen_test]
    async fn logout_before_a_start_is_polled_sends_no_request() {
        let (source, _) = RecordingOps::new(None);
        let (_, runtime) = watch_runtime(&source, false);
        runtime.dispatch(Effect::WatchStart {
            profile: "code".to_owned(),
            on: None,
            plan: true,
        });
        runtime.forget_token();
        settle().await;
        assert!(source.starts.borrow().is_empty());
        assert!(source.stopped.borrow().is_empty());
    }

    #[wasm_bindgen_test]
    async fn watch_cleanup_timeout_drops_credentials_and_late_replies_are_fenced() {
        let (source, _) = RecordingOps::new(None);
        let (app, runtime) = tokenless_runtime();
        let request = WatchControlRequest::new(
            "watch",
            spacedeck_tui::ops::WatchControlId::new("browser-test-control").unwrap(),
        )
        .unwrap();
        let (send, receive) = futures::channel::oneshot::channel();
        *source.stop_release.borrow_mut() = Some(receive);
        let ops: Rc<dyn FleetOps> = source.clone();
        runtime.cleanup_watch(ops, request.clone(), 1);
        settle().await;
        assert!(
            send.is_canceled(),
            "timed-out cleanup must drop the authenticated operation"
        );
        assert!(app.borrow().status.contains("cleanup unconfirmed"));

        let (send, receive) = futures::channel::oneshot::channel();
        *source.stop_release.borrow_mut() = Some(receive);
        let ops: Rc<dyn FleetOps> = source.clone();
        runtime.cleanup_watch(ops.clone(), request, 5000);
        settle().await;
        runtime.replace_source(Some(ops));
        "new connection".clone_into(&mut app.borrow_mut().status);
        send.send(()).unwrap();
        settle().await;
        assert_eq!(app.borrow().status, "new connection");
        assert!(app.borrow().watch_control_id.is_none());
    }

    #[wasm_bindgen_test]
    async fn explicit_plan_revoke_and_watch_stop_keep_their_own_actions() {
        let (source, revoked) = RecordingOps::new(None);
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Config;
        initial.config_pane = 2;
        initial.config_plans.push(spacedeck_tui::ops::PlanRow {
            token: "explicit-plan".to_owned(),
            action: "wake".to_owned(),
            summary: "wake refused".to_owned(),
            expires_in: 10,
        });
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source.clone();
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        runtime.key(Key::Char('x'));
        settle().await;
        assert_eq!(revoked.borrow().as_slice(), ["explicit-plan"]);

        let control_id = spacedeck_tui::ops::WatchControlId::new("browser-watch-control")
            .expect("valid browser watch id");
        {
            let mut app = app.borrow_mut();
            app.view = View::Sync;
            app.watch_operation = Some("watch-operation".to_owned());
            app.watch_control_id = Some(control_id);
            app.watch_lifecycle = Some(WatchLifecycle::Running);
        }
        runtime.dispatch(Effect::WatchStop);
        settle().await;
        let stopped = source.stopped.borrow();
        assert_eq!(stopped.len(), 1);
        assert_eq!(stopped[0].operation_id, "watch-operation");
        assert!(app.borrow().watch_operation.is_none());
        assert!(app.borrow().status.contains("watch stopped"));
        assert_eq!(revoked.borrow().as_slice(), ["explicit-plan"]);
    }

    #[wasm_bindgen_test]
    fn a_token_in_the_url_is_kept_only_once_the_server_accepts_it() {
        let storage = fresh_storage();
        set_query("?token=correct-horse");

        let credentials = page_credentials();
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
                    Err(spacedeck_tui::ops::OpsError::refused(
                        "the server refused this token",
                    )),
                    spacedeck_tui::ops::Trends::default(),
                ))
                .is_none()
        );
        assert_eq!(storage.get_item(TOKEN_KEY).unwrap(), None);
        assert!(
            runtime
                .settle_unsaved_token(&BrowserAnswer::Fleet(
                    Ok(Vec::new()),
                    spacedeck_tui::ops::Trends::default(),
                ))
                .is_none()
        );
        assert_eq!(
            storage.get_item(TOKEN_KEY).unwrap().as_deref(),
            Some("correct-horse"),
            "an accepted token is kept for the next visit"
        );

        // The second visit, with nothing in the URL, is served from storage.
        let again = page_credentials();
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
        initial.face = spacedeck_tui::app::Face::Browser;
        let app = Rc::new(RefCell::new(initial));
        let ops: Rc<dyn FleetOps> = source;
        let runtime = EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        *runtime.unsaved_token.borrow_mut() = Some("accepted-token".to_owned());
        *runtime.base.borrow_mut() = page_credentials().base;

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

        let credentials = page_credentials();
        assert_eq!(credentials.token, "typed-token");
        assert!(credentials.unsaved);
        assert_eq!(root.get_attribute(PENDING_TOKEN_ATTRIBUTE), None);
        assert_eq!(storage.get_item(TOKEN_KEY).unwrap(), None);
        assert!(page_credentials().token.is_empty());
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
        runtime.refresh_due(false);
        runtime.refresh_due(true);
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
        let promise = wasm_bindgen_futures::js_sys::Promise::new(&mut |resolve, _| {
            web_sys::window()
                .expect("a window")
                .set_timeout_with_callback_and_timeout_and_arguments_0(&resolve, 50)
                .expect("a timer");
        });
        wasm_bindgen_futures::JsFuture::from(promise)
            .await
            .expect("the timer fires");
    }

    async fn drain_microtasks() {
        wasm_bindgen_futures::JsFuture::from(wasm_bindgen_futures::js_sys::Promise::resolve(
            &wasm_bindgen::JsValue::UNDEFINED,
        ))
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
        runtime.refresh_due(true);
        settle().await;
        let app = app.borrow();
        assert_eq!(app.view, spacedeck_tui::View::Config);
        assert!(!app.requests_busy(), "status: {:?}", app.status);
    }

    #[wasm_bindgen_test]
    async fn hidden_refresh_completion_waits_for_one_visible_recovery() {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        let app = Rc::new(RefCell::new(initial));
        let (ops, _) = RecordingOps::new(None);
        let (release, held) = futures::channel::oneshot::channel();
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
            runtime.refresh_due_at(false, Some(now));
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
            runtime.refresh_due_at(false, Some(now));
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
            app.last_peek = Some((
                "h1".to_owned(),
                "work".to_owned(),
                spacedeck::session::Backend::Tmux,
            ));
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
                backend: spacedeck::session::Backend::Tmux,
            })
        );
    }

    #[wasm_bindgen_test]
    fn a_failed_listing_is_kept_against_its_view_and_a_listing_keeps_its_count() {
        let mut app = App::new(Vec::new());
        absorb_browser_answer(
            &mut app,
            &mut spacedeck_tui::adapter::Freshness::default(),
            BrowserAnswer::Jobs(Err(spacedeck_tui::ops::OpsError::transport(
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
        absorb_browser_answer(
            &mut app,
            &mut spacedeck_tui::adapter::Freshness::default(),
            BrowserAnswer::Jobs(Ok(JobListing {
                listing: Listing {
                    rows: Vec::new(),
                    unreachable: 2,
                },
                retention_warnings: Vec::new(),
            })),
        );
        assert_eq!(app.jobs_unreachable, 2);
        assert!(!app.load_errors.contains_key(&spacedeck_tui::View::Jobs));
        absorb_browser_answer(
            &mut app,
            &mut spacedeck_tui::adapter::Freshness::default(),
            BrowserAnswer::Fleet(
                Err(spacedeck_tui::ops::OpsError::transport(
                    "cannot reach",
                    false,
                )),
                spacedeck_tui::ops::Trends::default(),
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
                    result: Ok(spacedeck_tui::ops::Gated::Completed(
                        serde_json::from_value(cancel.clone()).unwrap(),
                    )),
                },
                (None, Some(wake)) => BrowserAnswer::Wake {
                    result: Ok(spacedeck_tui::ops::Gated::Completed(
                        serde_json::from_value(wake.clone()).unwrap(),
                    )),
                },
                _ => panic!("{name}: a case holds exactly one of cancel or wake"),
            };
            let mut app = App::new(Vec::new());
            absorb_browser_answer(
                &mut app,
                &mut spacedeck_tui::adapter::Freshness::default(),
                answer,
            );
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
        let mut fresh = spacedeck_tui::adapter::Freshness::default();
        let refused = || {
            BrowserAnswer::Jobs(Err(spacedeck_tui::ops::OpsError::transport(
                "no host answered the jobs listing",
                true,
            )))
        };
        absorb_browser_answer(&mut app, &mut fresh, refused());
        assert_eq!(app.status, "no host answered the jobs listing");
        absorb_browser_answer(
            &mut app,
            &mut fresh,
            BrowserAnswer::Jobs(Ok(JobListing {
                listing: Listing {
                    rows: Vec::new(),
                    unreachable: 0,
                },
                retention_warnings: Vec::new(),
            })),
        );
        absorb_browser_answer(&mut app, &mut fresh, refused());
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
            retention_warnings: vec!["retention-host".to_owned()],
        }));

        refresh_jobs(&runtime).await;

        {
            let app = app.borrow();
            assert_eq!(source.jobs_calls.get(), 1, "executor uses diagnostic API");
            assert_eq!(app.jobs.len(), 1);
            assert_eq!(app.jobs[0].id, "sd-readable");
            assert_eq!(
                app.jobs[0].liveness_error.as_deref(),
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

        *source.jobs_result.borrow_mut() = Some(Err(spacedeck_tui::ops::OpsError::transport(
            "jobs backend unavailable",
            true,
        )));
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
            retention_warnings: vec!["late-host".to_owned()],
        }));
        let (started, started_rx) = futures::channel::oneshot::channel();
        *source.jobs_started.borrow_mut() = Some(started);
        let (release, release_rx) = futures::channel::oneshot::channel();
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
        absorb_browser_answer(
            &mut app,
            &mut spacedeck_tui::adapter::Freshness::default(),
            BrowserAnswer::Run {
                result: Ok(spacedeck_tui::ops::RunAnswer::Rows(vec![
                    spacedeck_tui::ops::RunRow {
                        hosts: "up".to_owned(),
                        exit: Some(0),
                        output: String::new(),
                    },
                    spacedeck_tui::ops::RunRow {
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
        let mut planned = spacedeck_tui::ops::WakeRequest::new("refused");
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
            matches!(
                app.borrow().overlay,
                spacedeck_tui::app::Overlay::Confirm { .. }
            ),
            "scrolling keeps the confirmation open"
        );
        assert!(
            app.borrow().confirmation.is_some(),
            "and its token and expiry"
        );
        let current = SelectionSnapshot::from_app(&app.borrow());
        let request =
            super::wake_request(&runtime.pending, "refused".to_owned(), &current).unwrap();
        assert!(!request.plan_only, "{request:?}");
        assert_eq!(request.plan_token.as_deref(), Some("plan-token"));
    }

    /// A cancelable `keydown` from `target`, and whether it reached `probe`.
    fn press(
        target: &web_sys::EventTarget,
        key: &str,
        shift: bool,
        meta: bool,
    ) -> (web_sys::KeyboardEvent, bool) {
        let init = web_sys::KeyboardEventInit::new();
        init.set_key(key);
        init.set_shift_key(shift);
        init.set_meta_key(meta);
        init.set_bubbles(true);
        init.set_cancelable(true);
        let event = web_sys::KeyboardEvent::new_with_keyboard_event_init_dict("keydown", &init)
            .expect("a keyboard event");
        let reached = Rc::new(std::cell::Cell::new(false));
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
            app.face = spacedeck_tui::app::Face::Browser;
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
                .contains_key(&super::RequestSlot::Profiles),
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
                book.active.contains_key(&super::RequestSlot::Profiles),
                "profiles re-read"
            );
            assert!(
                book.active.contains_key(&super::RequestSlot::Fleet),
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
        let wiped = Rc::new(std::cell::Cell::new(false));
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
            app.overlay = spacedeck_tui::app::Overlay::Submit;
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
            assert!(matches!(app.overlay, spacedeck_tui::app::Overlay::Submit));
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
        assert_eq!(app.status, spacedeck_tui::app::BROWSER_QUIT);
        assert_eq!(
            app.failure.as_deref(),
            Some(spacedeck_tui::app::BROWSER_QUIT)
        );
        assert!(!app.quit);
    }

    #[wasm_bindgen_test]
    async fn an_unreachable_server_is_named_without_script_debug_text() {
        let ops = spacedeck_tui::HttpOps::new("http://127.0.0.1:9", "t").expect("a base URL");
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
        let mut terminal = ratzilla::ratatui::Terminal::new(TestBackend::new(12, 1)).unwrap();
        let mut pacing = FramePacing {
            eink: Some(EinkThrottle::default()),
            last_draw: None,
        };
        let text = |label: &'static str| {
            move |frame: &mut ratzilla::ratatui::Frame| {
                frame.render_widget(Paragraph::new(label), frame.area());
            }
        };
        assert!(paint(&mut terminal, &mut pacing, 0.0, false, false, text("fleet")).unwrap());
        // One animation frame later. Returning early from inside `draw` used
        // to hand the backend an empty frame, which blanked every cell.
        assert!(
            !paint(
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
            paint(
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
            paint(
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
            !paint(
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

        let token = page_credentials().token;
        assert_eq!(token, "correct-horse");
        let search = web_sys::window()
            .expect("a window")
            .location()
            .search()
            .unwrap_or_default();
        assert_eq!(search, "?theme=eink", "{search}");
        assert!(eink_requested(), "the theme survived the token being taken");
    }

    #[wasm_bindgen_test]
    fn a_token_with_an_encoded_space_arrives_with_the_space() {
        let _ = fresh_storage();
        set_query("?token=two%20words");
        assert_eq!(page_credentials().token, "two words");
        set_query("");
    }

    #[wasm_bindgen_test]
    fn an_empty_token_parameter_is_scrubbed_too() {
        let _ = fresh_storage();
        set_query("?token=");
        assert!(page_credentials().token.is_empty());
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
        assert!(!eink_requested(), "a page nobody asked is not e-ink");

        set_query("?theme=eink");
        assert!(eink_requested());
        assert_eq!(
            storage.get_item(THEME_KEY).unwrap().as_deref(),
            Some("eink")
        );

        // Remembered without the parameter, which is the point of storing it.
        set_query("");
        assert!(eink_requested());

        // And reversible from the same place it was set.
        set_query("?theme=default");
        assert!(!eink_requested());
        assert_eq!(storage.get_item(THEME_KEY).unwrap(), None);
        set_query("");
        assert!(!eink_requested());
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
            translate(&KeyEvent {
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
            translate(&KeyEvent {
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
            translate(&KeyEvent {
                code: KeyCode::Char('W'),
                ctrl: false,
                alt: false,
                shift: true,
            }),
            Some(Key::Char('W'))
        );
        // Shift-Tab arrives as Tab with `shift` set, and means back.
        assert_eq!(
            translate(&KeyEvent {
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
        assert!(browser_watch_control_id().is_ok());

        root.set_attribute(attribute, "weak")
            .expect("weak identity attribute");
        assert!(
            browser_watch_control_id().is_err(),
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
            .dyn_into::<web_sys::HtmlTextAreaElement>()
            .expect("the textarea type");
        textarea.set_id("manifest-text");
        textarea.set_value("[job]\ncommand = [\"true\"]\n");
        document
            .body()
            .expect("a body")
            .append_child(&textarea)
            .expect("append textarea");

        assert_eq!(
            browser_manifest("/server/private/manifest.toml", false).unwrap(),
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
        let answer = execute_effect(
            Rc::clone(&ops),
            Effect::Run {
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
            super::EffectContext {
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
        absorb_browser_answer(
            &mut app,
            &mut spacedeck_tui::adapter::Freshness::default(),
            answer,
        );
        assert_eq!(
            app.status,
            spacedeck_tui::app::run_closing_line(&spacedeck::contract::Summary::default(), 0)
        );
    }

    #[wasm_bindgen_test]
    fn clearing_private_inputs_emits_the_shell_wipe_event() {
        let document = web_sys::window()
            .expect("a window")
            .document()
            .expect("a document");
        let observed = Rc::new(std::cell::Cell::new(false));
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
        let runtime = super::EffectExecutor::new(app.clone(), Rc::new(RefCell::new(None)));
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
        initial.face = spacedeck_tui::app::Face::Browser;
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
        assert!(matches!(app.overlay, spacedeck_tui::app::Overlay::None));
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
        absorb_browser_answer(
            &mut app,
            &mut spacedeck_tui::adapter::Freshness::default(),
            BrowserAnswer::HostDetail {
                host: "dgx-queue-01".to_owned(),
                result: Ok(vec![("jobs".to_owned(), "Supported".to_owned())]),
            },
        );
        let spacedeck_tui::app::Overlay::Detail { body, .. } = app.overlay else {
            panic!("host detail answer did not open a detail overlay");
        };
        assert_eq!(body[0], "latest Fleet sample");
        assert_eq!(body[1], "gpu0 memory  4/8GiB");
        assert!(body[2].starts_with("jobs"), "{body:?}");
    }
}

/// The parsing this file does, tested where the gate runs it.
///
/// The suite below this one needs a browser; these two functions need only a
/// string, and a pure function tested only in a runner nobody runs in CI is a
/// pure function nobody tests.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
mod parsing_tests {
    use super::{
        EINK_REPAINT_MS, EinkThrottle, FramePacing, FrameSchedule, IDLE_REPAINT_MS, PendingPlans,
        SelectionSnapshot, api_base, cells_in, decode_query_component, paint, query_value,
        should_draw, wake_request, without_token,
    };
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;

    /// The e-ink loop sleeps until its next permitted paint, and asks
    /// for one frame and one timer at a time.
    #[test]
    fn the_eink_loop_sleeps_until_its_next_paint() {
        let mut throttle = EinkThrottle::default();
        assert_eq!(throttle.wait_ms(0.0), 0, "nothing painted yet");
        assert!(throttle.admits(100.0));
        assert_eq!(throttle.wait_ms(100.0), 2_000);
        assert_eq!(throttle.wait_ms(1_099.5), 1_001, "rounded up, never early");
        assert_eq!(throttle.wait_ms(100.0 + EINK_REPAINT_MS), 0);
        assert_eq!(throttle.wait_ms(50_000.0), 0);

        let mut schedule = FrameSchedule::default();
        assert!(schedule.want_frame());
        assert!(
            !schedule.want_frame(),
            "a resize while a frame is outstanding"
        );
        schedule.frame_done();
        assert_eq!(schedule.eink_timer(600.0, &throttle), Some(1_500));
        assert_eq!(
            schedule.eink_timer(700.0, &throttle),
            None,
            "a frame woken early leaves the pending timer in charge"
        );
        schedule.timer_done();
        assert!(schedule.want_frame());
        schedule.frame_done();
        assert_eq!(schedule.eink_timer(2_100.0, &throttle), Some(0));
    }

    #[test]
    fn a_still_cockpit_is_drawn_twice_a_second_and_a_change_at_once() {
        // The first frame after load has never been drawn.
        assert!(should_draw(false, false, 0.0, None));
        // Sixty animation frames a second with nothing changed: none draw
        // until the clock labels (job ages, countdowns) are half a second old.
        for frame in 1..30 {
            let now = f64::from(frame) * 1000.0 / 60.0;
            assert!(!should_draw(false, false, now, Some(0.0)), "{now}");
        }
        assert!(should_draw(false, false, IDLE_REPAINT_MS, Some(0.0)));
        // A key press or an applied answer draws on the very next frame.
        assert!(should_draw(true, false, 16.0, Some(0.0)));
        // As does a refit: the backend has rebuilt a blank grid.
        assert!(should_draw(false, true, 16.0, Some(0.0)));
    }

    #[test]
    fn a_frame_nothing_changed_leaves_the_terminal_undrawn() {
        use ratzilla::ratatui::backend::TestBackend;
        use ratzilla::ratatui::widgets::Paragraph;
        let mut terminal = ratzilla::ratatui::Terminal::new(TestBackend::new(12, 1)).unwrap();
        let mut pacing = FramePacing::default();
        let rendered = Cell::new(0_u32);
        let mut frame = |now: f64, forced: bool, dirty: bool, label: &'static str| {
            paint(&mut terminal, &mut pacing, now, forced, dirty, |frame| {
                rendered.set(rendered.get() + 1);
                frame.render_widget(Paragraph::new(label), frame.area());
            })
            .unwrap()
        };
        assert!(frame(0.0, false, true, "fleet"));
        // The view is not even built for a still frame.
        assert!(!frame(16.0, false, false, "other"));
        assert_eq!(rendered.get(), 1);
        assert!(frame(32.0, false, true, "keyed"));
        assert!(frame(48.0, true, false, "resized"));
        // The idle interval counts from the last draw, not the last change.
        assert!(!frame(48.0 + IDLE_REPAINT_MS - 1.0, false, false, "early"));
        assert!(frame(48.0 + IDLE_REPAINT_MS, false, false, "ticked"));
        assert_eq!(rendered.get(), 4);
        terminal.backend().assert_buffer_lines(["ticked      "]);
    }

    #[test]
    fn a_confirmation_shows_a_person_the_plan_and_not_the_agent_instruction() {
        let plan = spacedeck_tui::ops::Plan {
            action: "wake".to_owned(),
            summary: "wake 1 host(s): refused".to_owned(),
            hosts: vec!["refused".to_owned()],
            token: "tok".to_owned(),
            expires_at: 1,
            next_step: "read the summary, then call wake again with plan_token to execute"
                .to_owned(),
            jobs: None,
            run_id: None,
            request: (),
        };
        let text = super::plan_text(&plan);
        assert!(text.contains("wake 1 host(s): refused"), "{text}");
        assert!(text.contains("refused"), "{text}");
        assert!(!text.contains("plan_token"), "{text}");
        assert!(!text.contains("call wake again"), "{text}");
    }

    #[test]
    fn a_first_wake_asks_the_server_for_a_plan_and_never_sends_a_packet() {
        // `W` no longer confirms locally: the shared app hands the executor
        // `Effect::Wake` at once, and the confirmation is meant to be the
        // server's plan. Without a pending plan the request must be a plan
        // request, or one key press on the wrong row is a magic packet.
        let app = spacedeck_tui::App::new(Vec::new());
        let selection = SelectionSnapshot::from_app(&app);
        let pending = Rc::new(RefCell::new(PendingPlans::default()));
        let request = wake_request(&pending, "blackhole".to_owned(), &selection).unwrap();
        assert!(request.plan_only, "{request:?}");
        assert_eq!(request.plan_token, None);
        assert_eq!(request.host, "blackhole");

        // The `y` on the server's plan spends its token and is not a plan.
        let mut planned = spacedeck_tui::ops::WakeRequest::new("blackhole");
        planned.plan_token = Some("plan-token".to_owned());
        pending.borrow_mut().wake = Some(super::PendingPlan::Wake {
            request: planned,
            selection: selection.clone(),
            expires_at: u64::MAX,
        });
        let confirmed = wake_request(&pending, "blackhole".to_owned(), &selection).unwrap();
        assert!(!confirmed.plan_only, "{confirmed:?}");
        assert_eq!(confirmed.plan_token.as_deref(), Some("plan-token"));
        // Spent: the next `W` asks for a fresh plan again.
        assert!(
            wake_request(&pending, "blackhole".to_owned(), &selection)
                .unwrap()
                .plan_only
        );
    }

    #[test]
    fn the_api_is_found_in_the_page_s_directory() {
        // A reverse proxy that mounts the cockpit under a path used to see
        // every API call go to the origin's root.
        assert_eq!(api_base("http://h", "/deck/"), "http://h/deck");
        assert_eq!(api_base("http://h", "/deck/index.html"), "http://h/deck");
        assert_eq!(api_base("http://h", "/a/b/"), "http://h/a/b");
        assert_eq!(api_base("http://h", "/"), "http://h");
        assert_eq!(api_base("http://h", "/index.html"), "http://h");
        // No trailing slash: the browser resolves `./cockpit.js` against the
        // parent, so the API is looked for there too.
        assert_eq!(api_base("http://h", "/deck"), "http://h");
        assert_eq!(api_base("http://h", ""), "http://h");
    }

    #[test]
    fn the_viewport_is_the_whole_cells_that_fit_the_grid_box() {
        let area = cells_in((736.0, 612.0), (9.0, 18.0));
        assert_eq!((area.width, area.height), (81, 34));
        let empty = cells_in((0.0, 0.0), (9.0, 18.0));
        assert_eq!((empty.width, empty.height), (0, 0));
    }

    #[test]
    fn a_query_string_is_read_by_key_and_not_by_prefix() {
        assert_eq!(query_value("?token=abc", "token"), Some("abc"));
        assert_eq!(query_value("?theme=eink&token=abc", "theme"), Some("eink"));
        assert_eq!(query_value("?tokenish=abc", "token"), None);
        assert_eq!(query_value("?next=/?token=abc", "token"), None);
    }

    #[test]
    fn taking_the_token_out_of_the_address_bar_leaves_the_rest_of_it() {
        // The case this was written for: a QR code onto an e-reader carries
        // both parameters, and the token convenience used to drop the whole
        // query — so the theme was read from an address bar that no longer
        // had it, and the device the mode exists for did not get it.
        assert_eq!(without_token("?token=abc&theme=eink"), "?theme=eink");
        assert_eq!(without_token("?theme=eink&token=abc"), "?theme=eink");
        assert_eq!(without_token("?token=abc"), "");
        assert_eq!(without_token(""), "");
        // Not ours: a parameter whose name merely starts with the word, and a
        // bare `token` with no value, which is not a token.
        assert_eq!(without_token("?tokenish=abc"), "?tokenish=abc");
        assert_eq!(without_token("?token"), "?token");
    }

    #[test]
    fn token_percent_decoding_preserves_opaque_values_and_bad_escapes() {
        assert_eq!(decode_query_component("two%20words"), "two words");
        assert_eq!(decode_query_component("a%2Bb%25c"), "a+b%c");
        assert_eq!(decode_query_component("literal+plus"), "literal+plus");
        assert_eq!(decode_query_component("bad%2"), "bad%2");
        assert_eq!(decode_query_component("bad%GG"), "bad%GG");
        assert_eq!(decode_query_component("utf8%C3%A9"), "utf8é");
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
mod executor_tests {
    use super::{
        BrowserAnswer, EinkThrottle, PendingPlan, PendingPlans, RequestBook, RequestSlot,
        SelectionSnapshot, absorb_browser_answer, browser_manifest, request_kind, take_cancel_plan,
        take_resume_plan, take_run_plan, take_submit_plan, take_wake_plan, take_watch_plan,
    };
    use spacedeck_tui::app::Overlay;
    use spacedeck_tui::ops::{
        CancelRequest, CannedOps, GangWatchMember, GangWatchSnapshot, GangWatchSpec, ResumeRequest,
        RunAnswer, SubmitRequest, SyncRow, WakeRequest, WatchControlId, WatchKind, WatchLifecycle,
        WatchPolicy, WatchSpec, WatchStartRequest, WatchStatus, WatchStopped,
    };
    use spacedeck_tui::{App, Effect, ExecTarget, FleetOps, Key, Placement, View};
    use std::cell::RefCell;
    use std::rc::Rc;

    #[test]
    fn selection_change_rejects_an_answer_for_the_old_row() {
        let mut app = App::new(Vec::new());
        let mut book = RequestBook::new(true);
        let ticket = book
            .begin(&app, RequestSlot::Fleet, false)
            .expect("the first read starts");

        app.view = View::Jobs;
        assert!(!book.is_current(&app, &ticket));
        assert!(book.finish(&ticket));
        assert!(!book.busy());
    }

    #[test]
    fn inline_submit_text_is_part_of_the_preview_selection_fence() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.overlay = Overlay::Submit;
        app.submit_text = "old".to_owned();
        let mut book = RequestBook::new(true);
        let ticket = book
            .begin(&app, RequestSlot::Preview, false)
            .expect("the submit preview starts");

        app.submit_text = "new".to_owned();
        assert!(!book.is_current(&app, &ticket));
    }

    #[test]
    fn a_completed_mutation_invalidates_reads_started_before_it() {
        let app = App::new(Vec::new());
        let mut book = RequestBook::new(true);
        let read = book
            .begin(&app, RequestSlot::Fleet, false)
            .expect("the read starts");
        let action = book
            .begin(&app, RequestSlot::Action, true)
            .expect("the action starts beside the read");

        assert!(book.finish(&action));
        book.complete_mutation(&action);
        assert!(!book.is_current(&app, &read));
        assert!(book.finish(&read));
        assert!(!book.busy());
    }

    #[test]
    fn unrelated_completion_does_not_clear_busy_state() {
        let app = App::new(Vec::new());
        let mut book = RequestBook::new(true);
        let fleet = book
            .begin(&app, RequestSlot::Fleet, false)
            .expect("fleet starts");
        let jobs = book
            .begin(&app, RequestSlot::Jobs, false)
            .expect("jobs starts");

        assert!(book.finish(&fleet));
        assert!(book.busy(), "the jobs request is still active");
        assert!(book.finish(&jobs));
        assert!(!book.busy());
    }

    #[test]
    fn stale_completed_run_keeps_a_newer_private_form_edit() {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Run;
        initial.run_command = "true".to_owned();
        initial.run_env = "TOKEN=old".to_owned();
        let app = Rc::new(RefCell::new(initial));
        assert!(matches!(
            app.borrow_mut().on_key(Key::Enter),
            Effect::Run { .. }
        ));
        let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
        let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        let mut ticket = runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), RequestSlot::Action, true)
            .expect("the original run starts");
        let shared = app
            .borrow_mut()
            .begin_request(spacedeck_tui::app::RequestKind::Action, true);
        assert!(
            runtime
                .book
                .borrow_mut()
                .attach_shared(&ticket, shared.clone())
        );
        ticket.shared = Some(shared);
        app.borrow_mut().run_env = "TOKEN=new".to_owned();

        runtime.finish(
            &ticket,
            BrowserAnswer::Run {
                result: Ok(RunAnswer::Rows(Vec::new())),
                outcomes: Vec::new(),
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: vec!["TOKEN=old".to_owned()],
            },
        );

        let mut app = app.borrow_mut();
        assert_eq!(app.run_env, "TOKEN=new");
        match app.on_key(Key::Char('!')) {
            Effect::Run { env, .. } => assert!(env.is_empty(), "stale replay: {env:?}"),
            effect => panic!("expected replay effect, got {effect:?}"),
        }
    }

    #[test]
    fn stale_completed_run_keeps_a_same_text_private_form_after_an_aba_edit() {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Run;
        initial.run_command = "true".to_owned();
        initial.run_env = "TOKEN=old".to_owned();
        let app = Rc::new(RefCell::new(initial));
        assert!(matches!(
            app.borrow_mut().on_key(Key::Enter),
            Effect::Run { .. }
        ));
        let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
        let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        let mut ticket = runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), RequestSlot::Action, true)
            .expect("the original run starts");
        let shared = app
            .borrow_mut()
            .begin_request(spacedeck_tui::app::RequestKind::Action, true);
        assert!(
            runtime
                .book
                .borrow_mut()
                .attach_shared(&ticket, shared.clone())
        );
        ticket.shared = Some(shared);

        app.borrow_mut().input = Some(spacedeck_tui::app::Input {
            kind: spacedeck_tui::app::InputKind::Run(spacedeck_tui::app::RunField::Env),
            buffer: "TOKEN=old".to_owned(),
        });
        runtime.book.borrow_mut().observe(&app.borrow());
        app.borrow_mut()
            .input
            .as_mut()
            .expect("the environment editor stays open")
            .buffer = "TOKEN=new".to_owned();
        runtime.book.borrow_mut().observe(&app.borrow());
        app.borrow_mut()
            .input
            .as_mut()
            .expect("the environment editor stays open")
            .buffer = "TOKEN=old".to_owned();
        runtime.book.borrow_mut().observe(&app.borrow());
        app.borrow_mut().input = None;
        runtime.book.borrow_mut().observe(&app.borrow());

        runtime.finish(
            &ticket,
            BrowserAnswer::Run {
                result: Err(spacedeck_tui::ops::OpsError::transport(
                    "stale completion",
                    false,
                )),
                outcomes: Vec::new(),
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: vec!["TOKEN=old".to_owned()],
            },
        );

        assert_eq!(app.borrow().run_env, "TOKEN=old");
        let replay = app.borrow_mut().on_key(Key::Char('!'));
        match replay {
            Effect::Run { env, .. } => assert!(env.is_empty(), "stale replay: {env:?}"),
            effect => panic!("expected replay effect, got {effect:?}"),
        }
    }

    #[test]
    fn stale_completed_run_clears_unchanged_private_form_after_navigation() {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Run;
        initial.run_command = "true".to_owned();
        initial.run_env = "TOKEN=old".to_owned();
        let app = Rc::new(RefCell::new(initial));
        assert!(matches!(
            app.borrow_mut().on_key(Key::Enter),
            Effect::Run { .. }
        ));
        let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
        let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        let mut ticket = runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), RequestSlot::Action, true)
            .expect("the original run starts");
        let shared = app
            .borrow_mut()
            .begin_request(spacedeck_tui::app::RequestKind::Action, true);
        assert!(
            runtime
                .book
                .borrow_mut()
                .attach_shared(&ticket, shared.clone())
        );
        ticket.shared = Some(shared);

        app.borrow_mut().view = View::Jobs;
        runtime.book.borrow_mut().observe(&app.borrow());
        runtime.finish(
            &ticket,
            BrowserAnswer::Run {
                result: Err(spacedeck_tui::ops::OpsError::transport(
                    "stale completion",
                    false,
                )),
                outcomes: Vec::new(),
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: vec!["TOKEN=old".to_owned()],
            },
        );

        assert!(app.borrow().run_env.is_empty());
    }

    #[test]
    fn stale_completed_run_keeps_an_unrelated_command_edit() {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Run;
        initial.run_command = "true".to_owned();
        initial.run_env = "TOKEN=old".to_owned();
        let app = Rc::new(RefCell::new(initial));
        assert!(matches!(
            app.borrow_mut().on_key(Key::Enter),
            Effect::Run { .. }
        ));
        let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
        let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        let mut ticket = runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), RequestSlot::Action, true)
            .expect("the original run starts");
        let shared = app
            .borrow_mut()
            .begin_request(spacedeck_tui::app::RequestKind::Action, true);
        assert!(
            runtime
                .book
                .borrow_mut()
                .attach_shared(&ticket, shared.clone())
        );
        ticket.shared = Some(shared);

        app.borrow_mut().input = Some(spacedeck_tui::app::Input {
            kind: spacedeck_tui::app::InputKind::Run(spacedeck_tui::app::RunField::Command),
            buffer: "new command".to_owned(),
        });
        runtime.book.borrow_mut().observe(&app.borrow());
        runtime.finish(
            &ticket,
            BrowserAnswer::Run {
                result: Err(spacedeck_tui::ops::OpsError::transport(
                    "stale completion",
                    false,
                )),
                outcomes: Vec::new(),
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: vec!["TOKEN=old".to_owned()],
            },
        );

        let app = app.borrow();
        assert!(app.run_env.is_empty());
        assert!(matches!(
            app.input.as_ref().map(|input| &input.kind),
            Some(spacedeck_tui::app::InputKind::Run(
                spacedeck_tui::app::RunField::Command
            ))
        ));
        assert_eq!(
            app.input.as_ref().map(|input| input.buffer.as_str()),
            Some("new command")
        );
    }

    #[test]
    fn private_wipe_drops_submit_plans_and_private_deferred_effects_only() {
        let mut initial = App::new(Vec::new());
        initial.face = spacedeck_tui::app::Face::Browser;
        initial.view = View::Jobs;
        initial.overlay = Overlay::Submit;
        initial.submit_text = "[job]\ncommand = [\"true\"]\n".to_owned();
        initial.submit_token = "submit-secret".to_owned();
        initial.submit_plan_lines = vec!["preview".to_owned()];
        initial.submit_plan_token = Some("plan-secret".to_owned());
        initial.submit_plan_expires_at = Some(u64::MAX);
        initial.confirmation = Some(spacedeck_tui::app::ConfirmationMeta {
            plan_token: Some("plan-secret".to_owned()),
            expires_at: Some(u64::MAX),
            action: Some("submit".to_owned()),
        });
        initial.pending_plan = Some(spacedeck_tui::PendingPlan::Submit(SubmitRequest::text(
            initial.submit_text.clone(),
            initial.submit_token.clone(),
        )));
        let app = Rc::new(RefCell::new(initial));
        let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));
        runtime.pending.borrow_mut().submit = Some(PendingPlan::Submit {
            request: SubmitRequest::text("[job]\ncommand = [\"true\"]\n", "submit-secret"),
            selection: SelectionSnapshot::from_app(&app.borrow()),
            expires_at: u64::MAX,
        });
        runtime.book.borrow_mut().defer(Effect::Submit {
            manifest: "[job]\ncommand = [\"true\"]\n".to_owned(),
            token: "submit-secret".to_owned(),
            on: None,
            plan: true,
        });
        runtime.book.borrow_mut().defer(Effect::RefreshJobs);

        runtime.clear_private_state();

        let app = app.borrow();
        assert!(app.submit_text.is_empty());
        assert!(app.submit_token.is_empty());
        assert!(app.submit_plan_lines.is_empty());
        assert!(app.submit_plan_token.is_none());
        assert!(app.submit_plan_expires_at.is_none());
        assert!(app.pending_plan.is_none());
        assert!(app.confirmation.is_none());
        let book = runtime.book.borrow();
        assert!(
            !book
                .deferred
                .values()
                .any(|effect| matches!(effect, Effect::Submit { .. }))
        );
        assert!(
            book.deferred
                .values()
                .any(|effect| matches!(effect, Effect::RefreshJobs))
        );
        assert!(runtime.pending.borrow().submit.is_none());
    }

    #[test]
    fn private_wipe_removes_run_and_submit_confirmation_effects() {
        for effect in [
            Effect::ConfirmRun {
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: vec!["TOKEN=private-confirmation".to_owned()],
                plan_token: "run-plan".to_owned(),
            },
            Effect::Submit {
                manifest: "[env]\nTOKEN='private-confirmation'".to_owned(),
                token: "submit-token".to_owned(),
                on: None,
                plan: false,
            },
        ] {
            let mut initial = App::new(Vec::new());
            initial.show_confirmation(
                "private request".to_owned(),
                effect,
                Some("private-plan".to_owned()),
                Some(u64::MAX),
                None,
            );
            let app = Rc::new(RefCell::new(initial));
            let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));

            runtime.clear_private_state();

            let app = app.borrow();
            assert!(matches!(app.overlay, Overlay::None));
            assert!(app.confirmation.is_none());
        }
    }

    #[test]
    fn private_wipe_preserves_a_non_submit_confirmation() {
        let mut initial = App::new(Vec::new());
        initial.confirmation = Some(spacedeck_tui::app::ConfirmationMeta {
            plan_token: Some("sync-plan".to_owned()),
            expires_at: Some(u64::MAX),
            action: Some("sync".to_owned()),
        });
        initial.pending_plan = Some(spacedeck_tui::PendingPlan::Sync(
            spacedeck_tui::ops::SyncRequest {
                profile: "code".to_owned(),
                on: None,
                plan_only: false,
                plan_token: Some("sync-plan".to_owned()),
            },
        ));
        let app = Rc::new(RefCell::new(initial));
        let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(None)));

        runtime.clear_private_state();

        let app = app.borrow();
        assert!(matches!(
            &app.pending_plan,
            Some(spacedeck_tui::PendingPlan::Sync(_))
        ));
        assert_eq!(
            app.confirmation
                .as_ref()
                .and_then(|confirmation| confirmation.action.as_deref()),
            Some("sync")
        );
    }

    #[test]
    fn only_four_reads_can_be_active_and_refreshes_are_coalesced() {
        let app = App::new(Vec::new());
        let mut book = RequestBook::new(true);
        for slot in [
            RequestSlot::Fleet,
            RequestSlot::Jobs,
            RequestSlot::Logs,
            RequestSlot::Sessions,
        ] {
            assert!(book.begin(&app, slot, false).is_some());
        }
        assert!(book.begin(&app, RequestSlot::Ping, false).is_none());
        book.defer(Effect::RefreshFleet);
        assert_eq!(book.deferred.len(), 1);
        assert!(book.begin(&app, RequestSlot::Ping, false).is_none());
        assert_eq!(book.deferred.len(), 1);
    }

    #[test]
    fn a_profile_response_does_not_discard_the_initial_fleet_sweep() {
        let mut app = App::new(Vec::new());
        let mut book = RequestBook::new(true);
        let fleet = book
            .begin(&app, RequestSlot::Fleet, false)
            .expect("fleet starts");
        app.profiles.push(SyncRow {
            name: "push-code".to_owned(),
            direction: "push".to_owned(),
            host_set: "@all".to_owned(),
        });
        assert!(book.is_current(&app, &fleet));
    }

    #[test]
    fn four_reads_do_not_drop_a_user_mutation() {
        let app = App::new(Vec::new());
        let mut book = RequestBook::new(true);
        for slot in [
            RequestSlot::Fleet,
            RequestSlot::Jobs,
            RequestSlot::Logs,
            RequestSlot::Sessions,
        ] {
            assert!(book.begin(&app, slot, false).is_some());
        }
        assert!(book.begin(&app, RequestSlot::Action, true).is_some());
    }

    #[test]
    fn deferred_reads_keep_their_target_effect() {
        let app = App::new(Vec::new());
        let mut book = RequestBook::new(true);
        let _ = book.begin(&app, RequestSlot::Peek, false);
        book.defer(Effect::Peek {
            host: "edge".to_owned(),
            session: "main".to_owned(),
            backend: spacedeck::session::Backend::Tmux,
        });
        assert_eq!(
            book.take_deferred(),
            Some(Effect::Peek {
                host: "edge".to_owned(),
                session: "main".to_owned(),
                backend: spacedeck::session::Backend::Tmux,
            })
        );
    }

    #[test]
    fn sessions_list_refreshes_and_session_detail_follows_separately() {
        let app = Rc::new(RefCell::new(App::new(Vec::new())));
        let ops = Rc::new(RefCell::new(None));
        let runtime = super::EffectExecutor::new(app.clone(), ops);
        app.borrow_mut().view = View::Sessions;
        assert_eq!(runtime.refresh_effect(), Some(Effect::RefreshSessions));
        app.borrow_mut().overlay = Overlay::Detail {
            title: "edge/main".to_owned(),
            body: Vec::new(),
        };
        app.borrow_mut().last_peek = Some((
            "edge".to_owned(),
            "main".to_owned(),
            spacedeck::session::Backend::Tmux,
        ));
        assert_eq!(
            runtime.refresh_effect(),
            Some(Effect::Peek {
                host: "edge".to_owned(),
                session: "main".to_owned(),
                backend: spacedeck::session::Backend::Tmux,
            })
        );
        app.borrow_mut().view = View::Fleet;
        assert_eq!(runtime.refresh_effect(), None);
    }

    #[test]
    fn jobs_refresh_renews_an_attached_watch_without_polling_a_finished_one() {
        let app = Rc::new(RefCell::new(App::new(Vec::new())));
        let runtime = super::EffectExecutor::new(app.clone(), Rc::new(RefCell::new(None)));
        app.borrow_mut().view = View::Jobs;
        assert_eq!(runtime.refresh_effect(), Some(Effect::RefreshJobs));
        assert_eq!(runtime.jobs_watch_effect(), None);

        app.borrow_mut().watch_operation = Some("watch-1".to_owned());
        app.borrow_mut().watch_lifecycle = Some(WatchLifecycle::Running);
        assert_eq!(runtime.jobs_watch_effect(), Some(Effect::WatchHeartbeat));

        app.borrow_mut().watch_lifecycle = Some(WatchLifecycle::Unsupervised);
        assert_eq!(runtime.jobs_watch_effect(), None);
    }

    #[test]
    fn stopping_a_browser_watch_releases_its_control_identity() {
        let mut app = App::new(Vec::new());
        app.watch_operation = Some("watch-1".to_owned());
        app.watch_control_id = Some(WatchControlId::new("browser-watch-control").unwrap());
        app.watch_kind = Some(WatchKind::Sync);
        app.watch_gang_id = Some("study-42".to_owned());
        app.watch_lifecycle = Some(WatchLifecycle::Running);

        super::absorb_browser_answer(
            &mut app,
            &mut spacedeck_tui::adapter::Freshness::default(),
            super::BrowserAnswer::WatchStop(Ok(WatchStopped {
                operation_id: "watch-1".to_owned(),
                lifecycle: WatchLifecycle::Detached,
                detached: true,
                summary: "watch detached".to_owned(),
            })),
        );

        assert!(app.watch_operation.is_none());
        assert!(app.watch_control_id.is_none());
        assert!(app.watch_kind.is_none());
        assert!(app.watch_gang_id.is_none());
        assert_eq!(app.watch_lifecycle, Some(WatchLifecycle::Detached));
        assert_eq!(app.status, "watch detached");
    }

    #[test]
    fn forgetting_the_token_fences_active_answers_and_clears_queue() {
        let app = App::new(Vec::new());
        let mut book = RequestBook::new(true);
        let ticket = book
            .begin(&app, RequestSlot::Fleet, false)
            .expect("fleet starts");
        book.defer(Effect::RefreshJobs);

        book.forget();
        assert!(!book.busy());
        assert!(book.deferred.is_empty());
        assert!(!book.is_current(&app, &ticket));
    }

    #[test]
    fn clearing_private_request_fences_drops_active_input_copies() {
        let mut initial = App::new(Vec::new());
        initial.view = View::Run;
        initial.run_cwd = "/private".to_owned();
        initial.run_env = "TOKEN=secret".to_owned();
        initial.submit_text = "[job]\ncommand = [\"true\"]\n".to_owned();
        initial.submit_token = "submit-secret".to_owned();
        initial.input = Some(spacedeck_tui::app::Input {
            kind: spacedeck_tui::app::InputKind::Run(spacedeck_tui::app::RunField::Env),
            buffer: "TOKEN=secret".to_owned(),
        });
        let app = Rc::new(RefCell::new(initial));
        let ops = Rc::new(CannedOps::default()) as Rc<dyn FleetOps>;
        let runtime = super::EffectExecutor::new(Rc::clone(&app), Rc::new(RefCell::new(Some(ops))));
        let ticket = runtime
            .book
            .borrow_mut()
            .begin(&app.borrow(), RequestSlot::Fleet, false)
            .expect("the read starts");
        let shared = app
            .borrow_mut()
            .begin_request(spacedeck_tui::app::RequestKind::Fleet, false);
        let ticket_id = ticket.id;
        let ticket_generation = ticket.selection_generation;
        let shared_id = shared.id;
        let shared_generation = shared.selection_generation;
        assert!(runtime.book.borrow_mut().attach_shared(&ticket, shared));

        runtime.book.borrow_mut().clear_private();
        app.borrow_mut().clear_private_run_state();

        let book = runtime.book.borrow();
        let ticket = book
            .active
            .get(&RequestSlot::Fleet)
            .expect("the request remains fenced");
        assert_eq!(ticket.id, ticket_id);
        assert_eq!(ticket.selection_generation, ticket_generation);
        let selection = &ticket.selection;
        assert!(selection.run_cwd.is_empty());
        assert!(selection.run_env.is_empty());
        assert!(selection.submit_text.is_empty());
        assert!(selection.submit_token.is_empty());
        assert!(selection.input.is_none());
        let shared = ticket
            .shared
            .as_ref()
            .expect("the shared request remains fenced");
        assert_eq!(shared.id, shared_id);
        assert_eq!(shared.selection_generation, shared_generation);
        assert!(
            shared
                .selection
                .run_form
                .as_ref()
                .is_some_and(|form| { form.2.is_empty() && form.3.is_empty() })
        );
        assert!(shared.selection.input.is_none());
    }

    #[test]
    fn browser_never_treats_a_native_manifest_path_as_request_text() {
        // Host tests have no DOM, so the fallback must be refused. In the
        // browser the only accepted source is the explicit textarea/file text.
        assert!(browser_manifest("/server/private/manifest.toml", false).is_err());
        // Inline mode sends the TOML typed into the grid, which is on screen.
        assert_eq!(
            browser_manifest("[job]\ncommand = [\"true\"]\n", true).unwrap(),
            "[job]\ncommand = [\"true\"]\n"
        );
    }

    #[test]
    fn effect_capability_table_classifies_read_routes() {
        let reads = [
            Effect::RefreshFleet,
            Effect::RefreshJobs,
            Effect::FetchLogs,
            Effect::RefreshSessions,
            Effect::Peek {
                host: "edge".to_owned(),
                session: "main".to_owned(),
                backend: spacedeck::session::Backend::Tmux,
            },
            Effect::HostDetail {
                host: "edge".to_owned(),
            },
            Effect::JobDetail {
                job: "sd-job".to_owned(),
            },
            Effect::History,
            Effect::Plans,
            Effect::Ping {
                host: "edge".to_owned(),
            },
            Effect::FreeSlots,
            Effect::IdleGpus,
            Effect::Ledger,
            Effect::Checks,
            Effect::Sync {
                profile: "code".to_owned(),
                on: None,
                plan: true,
            },
            Effect::Submit {
                manifest: "manifest.toml".to_owned(),
                token: "once".to_owned(),
                on: None,
                plan: true,
            },
            Effect::WatchStart {
                profile: "code".to_owned(),
                on: None,
                plan: true,
            },
            Effect::WatchGangStart {
                gang_id: "study-42".to_owned(),
                run_id: None,
                on: "@all".to_owned(),
                plan: true,
            },
            Effect::WatchHeartbeat,
            Effect::WatchStatus,
        ];
        for effect in reads {
            assert!(!request_kind(&effect).1, "{effect:?}");
        }
    }

    #[test]
    fn effect_capability_table_classifies_mutating_routes() {
        let mutations = [
            Effect::Run {
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
            Effect::ConfirmRun {
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
                plan_token: "plan".to_owned(),
            },
            Effect::Cancel {
                job: "sd-job".to_owned(),
            },
            Effect::Wake {
                host: "edge".to_owned(),
            },
            Effect::Sync {
                profile: "code".to_owned(),
                on: None,
                plan: false,
            },
            Effect::Submit {
                manifest: "manifest.toml".to_owned(),
                token: "once".to_owned(),
                on: None,
                plan: false,
            },
            Effect::WatchStart {
                profile: "code".to_owned(),
                on: None,
                plan: false,
            },
            Effect::WatchGangStart {
                gang_id: "study-42".to_owned(),
                run_id: None,
                on: "@all".to_owned(),
                plan: false,
            },
            Effect::WatchStop,
            Effect::Resume {
                manifest: "manifest-id".to_owned(),
                run_id: None,
                on: None,
            },
        ];
        for effect in mutations {
            assert!(request_kind(&effect).1, "{effect:?}");
        }
        // A revocation changes no fleet state, so completing it must not fence
        // in-flight reads; it has its own slot instead of the Action slot.
        assert_eq!(
            request_kind(&Effect::RevokePlan {
                token: "plan".to_owned(),
            }),
            (RequestSlot::RevokePlan, false)
        );
    }

    #[test]
    fn native_only_effects_have_a_non_request_slot() {
        let effects = [
            Effect::None,
            Effect::Quit,
            Effect::Exec {
                what: ExecTarget::EditConfig,
                how: Placement::Suspend,
            },
            Effect::Confirm {
                plan: "plan".to_owned(),
                then: Box::new(Effect::None),
            },
            Effect::Yank("text".to_owned()),
            Effect::ProposeHost {
                alias: "edge".to_owned(),
            },
            Effect::WriteHost {
                alias: "edge".to_owned(),
            },
        ];
        for effect in effects {
            assert!(!request_kind(&effect).1, "{effect:?}");
        }
    }

    #[test]
    fn e_ink_throttle_admits_the_first_frame_immediately() {
        let mut throttle = EinkThrottle::default();
        assert!(throttle.admits(0.0));
        assert!(!throttle.admits(1.0));
        assert!(throttle.admits(super::EINK_REPAINT_MS));
    }

    #[test]
    fn a_submit_plan_is_bound_to_the_exact_text_and_token_request() {
        let app = App::new(Vec::new());
        let selection = SelectionSnapshot::from_app(&app);
        let mut planned = SubmitRequest::text("[job]\ncommand = [\"true\"]\n", "once");
        planned.run_id = Some("a".repeat(64));
        planned.plan_only = false;
        planned.plan_token = Some("plan-token".to_owned());
        let pending = Rc::new(RefCell::new(PendingPlans {
            submit: Some(PendingPlan::Submit {
                request: planned,
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        }));
        let mut same = SubmitRequest::text("[job]\ncommand = [\"true\"]\n", "once");
        assert_eq!(
            take_submit_plan(&pending, &mut same, &selection),
            Ok(Some("plan-token".to_owned()))
        );
        assert_eq!(same.run_id.as_deref(), Some("a".repeat(64).as_str()));

        let mut planned = SubmitRequest::text("old", "once");
        planned.plan_only = false;
        planned.plan_token = Some("must-not-spend".to_owned());
        let changed = PendingPlans {
            submit: Some(PendingPlan::Submit {
                request: planned,
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        };
        let pending = Rc::new(RefCell::new(changed));
        let mut changed_request = SubmitRequest::text("new", "once");
        let error = take_submit_plan(&pending, &mut changed_request, &selection)
            .expect_err("changed text must refuse the old plan");
        assert!(error.message.contains("fresh plan"), "{}", error.message);
    }

    #[test]
    fn a_run_confirmation_is_bound_to_the_exact_command_and_selection() {
        let app = App::new(Vec::new());
        let selection = SelectionSnapshot::from_app(&app);
        let pending = Rc::new(RefCell::new(PendingPlans {
            run: Some(PendingPlan::Run {
                host_set: "@all".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
                token: "plan-token".to_owned(),
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        }));
        assert!(
            take_run_plan(
                &pending,
                "@all",
                &["true".to_owned()],
                None,
                &[],
                "plan-token",
                &selection,
            )
            .is_ok()
        );

        let changed = PendingPlans {
            run: Some(PendingPlan::Run {
                host_set: "@all".to_owned(),
                command: vec!["rm".to_owned(), "-rf".to_owned(), "/".to_owned()],
                cwd: None,
                env: Vec::new(),
                token: "must-not-spend".to_owned(),
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        };
        let pending = Rc::new(RefCell::new(changed));
        let error = take_run_plan(
            &pending,
            "@all",
            &["true".to_owned()],
            None,
            &[],
            "must-not-spend",
            &selection,
        )
        .expect_err("changed command must refuse the old plan");
        assert!(error.message.contains("fresh plan"), "{}", error.message);
    }

    #[test]
    fn cancel_and_wake_confirmations_are_bound_to_the_selected_request() {
        let app = App::new(Vec::new());
        let selection = SelectionSnapshot::from_app(&app);
        let mut cancel = CancelRequest::new("job-1");
        cancel.plan_only = false;
        cancel.plan_token = Some("cancel-token".to_owned());
        let mut wake = WakeRequest::new("edge");
        wake.plan_only = false;
        wake.plan_token = Some("wake-token".to_owned());
        let pending = Rc::new(RefCell::new(PendingPlans {
            cancel: Some(PendingPlan::Cancel {
                request: cancel,
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            wake: Some(PendingPlan::Wake {
                request: wake,
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        }));

        assert_eq!(
            take_cancel_plan(&pending, &CancelRequest::new("job-1"), &selection),
            Ok(Some("cancel-token".to_owned()))
        );
        assert_eq!(
            take_wake_plan(&pending, &WakeRequest::new("edge"), &selection),
            Ok(Some("wake-token".to_owned()))
        );

        let changed = PendingPlans {
            cancel: Some(PendingPlan::Cancel {
                request: CancelRequest {
                    job: "job-2".to_owned(),
                    plan_only: false,
                    plan_token: Some("must-not-spend".to_owned()),
                },
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        };
        let pending = Rc::new(RefCell::new(changed));
        let error = take_cancel_plan(&pending, &CancelRequest::new("job-1"), &selection)
            .expect_err("changed job must refuse the old plan");
        assert!(error.message.contains("fresh plan"), "{}", error.message);
    }

    #[test]
    fn a_resume_confirmation_is_bound_to_its_narrowing() {
        let app = App::new(Vec::new());
        let selection = SelectionSnapshot::from_app(&app);
        let mut planned = ResumeRequest::new("manifest-id");
        planned.run_id = Some("a".repeat(64));
        planned.on = Some("@work".to_owned());
        planned.plan_only = false;
        planned.plan_token = Some("resume-token".to_owned());
        let pending = Rc::new(RefCell::new(PendingPlans {
            resume: Some(PendingPlan::Resume {
                request: planned,
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        }));

        let mut request = ResumeRequest::new("manifest-id");
        request.run_id = Some("a".repeat(64));
        request.on = Some("@work".to_owned());
        assert_eq!(
            super::take_resume_plan(&pending, &request, &selection),
            Ok(Some("resume-token".to_owned()))
        );

        let mut changed = ResumeRequest::new("manifest-id");
        changed.run_id = Some("a".repeat(64));
        changed.on = Some("@other".to_owned());
        let pending = Rc::new(RefCell::new(PendingPlans {
            resume: Some(PendingPlan::Resume {
                request: {
                    let mut request = ResumeRequest::new("manifest-id");
                    request.on = Some("@work".to_owned());
                    request.plan_only = false;
                    request.plan_token = Some("must-not-spend".to_owned());
                    request
                },
                selection,
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        }));
        let error = take_resume_plan(&pending, &changed, &SelectionSnapshot::from_app(&app))
            .expect_err("changed narrowing must refuse the old plan");
        assert!(error.message.contains("fresh plan"), "{}", error.message);

        let mut changed_run = ResumeRequest::new("manifest-id");
        changed_run.run_id = Some("b".repeat(64));
        changed_run.on = Some("@work".to_owned());
        let pending = Rc::new(RefCell::new(PendingPlans {
            resume: Some(PendingPlan::Resume {
                request: {
                    let mut request = ResumeRequest::new("manifest-id");
                    request.run_id = Some("a".repeat(64));
                    request.on = Some("@work".to_owned());
                    request.plan_only = false;
                    request.plan_token = Some("must-not-spend".to_owned());
                    request
                },
                selection: SelectionSnapshot::from_app(&app),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        }));
        let error = take_resume_plan(&pending, &changed_run, &SelectionSnapshot::from_app(&app))
            .expect_err("changed run must refuse the old plan");
        assert!(error.message.contains("fresh plan"), "{}", error.message);
    }

    #[test]
    fn a_watch_confirmation_is_bound_to_its_private_identity_and_spec() {
        let app = App::new(Vec::new());
        let selection = SelectionSnapshot::from_app(&app);
        let control_id = WatchControlId::new("browser-watch-control").expect("valid control id");
        let mut planned = WatchStartRequest {
            control_id: control_id.clone(),
            spec: WatchSpec::Sync(spacedeck_tui::ops::SyncWatchSpec {
                profile: "code".to_owned(),
                on: Some("@all".to_owned()),
            }),
            plan_only: false,
            plan_token: Some("watch-plan".to_owned()),
            snapshot: None,
        };
        let pending = Rc::new(RefCell::new(PendingPlans {
            watch: Some(PendingPlan::Watch {
                request: planned.clone(),
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        }));
        planned.plan_only = true;
        planned.plan_token = None;
        let mut confirmed_selection = selection.clone();
        confirmed_selection.watch_control_id = Some(control_id.clone());
        let effective = take_watch_plan(&pending, &planned, &confirmed_selection)
            .expect("matching watch plan")
            .expect("a confirmation token");
        assert_eq!(effective.plan_token.as_deref(), Some("watch-plan"));
        assert!(!effective.plan_only);

        let changed = PendingPlans {
            watch: Some(PendingPlan::Watch {
                request: WatchStartRequest {
                    control_id,
                    spec: WatchSpec::Sync(spacedeck_tui::ops::SyncWatchSpec {
                        profile: "code".to_owned(),
                        on: Some("@all".to_owned()),
                    }),
                    plan_only: false,
                    plan_token: Some("must-not-spend".to_owned()),
                    snapshot: None,
                },
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        };
        let pending = Rc::new(RefCell::new(changed));
        let mut changed_request = planned;
        changed_request.control_id =
            WatchControlId::new("different-watch-control").expect("valid changed control id");
        let error = take_watch_plan(&pending, &changed_request, &selection)
            .expect_err("changed control identity must refuse the old plan");
        assert!(error.message.contains("fresh plan"), "{}", error.message);
    }

    #[test]
    fn coordinated_gang_watch_plan_pins_run_through_browser_approval() {
        let app = App::new(Vec::new());
        let selection = SelectionSnapshot::from_app(&app);
        let control_id = WatchControlId::new("browser-watch-control").expect("valid control id");
        let run_id = spacedeck::run::RunId::parse("a".repeat(64)).expect("valid run id");
        let snapshot = GangWatchSnapshot {
            manifest_id: "study-42".to_owned(),
            run_id: Some(run_id.clone()),
            found_on: "work-1".to_owned(),
            members: vec![GangWatchMember {
                job_id: "sd-job".to_owned(),
                host: "work-1".to_owned(),
                rank: Some(0),
            }],
            policy: WatchPolicy::Kill,
            grace_secs: 30,
        };
        let requested_spec = GangWatchSpec {
            gang_id: "study-42".to_owned(),
            run_id: None,
            on: "@all".to_owned(),
            interval_secs: 2,
            grace_secs: 30,
        };
        let requested = WatchStartRequest {
            control_id: control_id.clone(),
            spec: WatchSpec::Gang(requested_spec.clone()),
            plan_only: true,
            plan_token: None,
            snapshot: None,
        };
        let canonical = WatchStartRequest {
            spec: WatchSpec::Gang(GangWatchSpec {
                run_id: Some(run_id.clone()),
                ..requested_spec
            }),
            snapshot: Some(snapshot),
            ..requested.clone()
        };
        let answer = BrowserAnswer::WatchStart {
            request: requested,
            result: Ok(spacedeck_tui::ops::WatchStartAnswer::Planned {
                plan_token: "watch-plan".to_owned(),
                expires_at: u64::MAX,
                summary: "start coordinated run".to_owned(),
                request: canonical,
            }),
        };
        let mut pending = PendingPlans::default();
        super::remember_watch_plan(&mut pending, &answer, &selection);
        let stored = pending.watch.expect("canonical approval was retained");
        let PendingPlan::Watch {
            request: stored, ..
        } = stored
        else {
            panic!("watch plan expected");
        };
        assert_eq!(
            stored.spec,
            WatchSpec::Gang(GangWatchSpec {
                gang_id: "study-42".to_owned(),
                run_id: Some(run_id.clone()),
                on: "@all".to_owned(),
                interval_secs: 2,
                grace_secs: 30,
            })
        );
        assert_eq!(
            stored
                .snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.run_id.clone()),
            Some(run_id.clone())
        );

        let mut browser = App::new(Vec::new());
        absorb_browser_answer(
            &mut browser,
            &mut spacedeck_tui::adapter::Freshness::default(),
            answer,
        );
        let spacedeck_tui::app::Overlay::Confirm { then, .. } = browser.overlay else {
            panic!("watch plan should request approval");
        };
        assert!(matches!(
            *then,
            Effect::WatchGangStart { run_id: Some(id), plan: false, .. }
                if id == "a".repeat(64)
        ));
    }

    #[test]
    fn watch_confirmation_cannot_reuse_a_plan_for_another_run() {
        let app = App::new(Vec::new());
        let selection = SelectionSnapshot::from_app(&app);
        let control_id = WatchControlId::new("browser-watch-control").expect("valid control id");
        let selected = spacedeck::run::RunId::parse("a".repeat(64)).expect("valid run id");
        let changed = spacedeck::run::RunId::parse("b".repeat(64)).expect("valid run id");
        let request = |run_id| WatchStartRequest {
            control_id: control_id.clone(),
            spec: WatchSpec::Gang(GangWatchSpec {
                gang_id: "study-42".to_owned(),
                run_id: Some(run_id),
                on: "@all".to_owned(),
                interval_secs: 2,
                grace_secs: 30,
            }),
            plan_only: false,
            plan_token: Some("must-not-spend".to_owned()),
            snapshot: None,
        };
        let pending = Rc::new(RefCell::new(PendingPlans {
            watch: Some(PendingPlan::Watch {
                request: request(selected),
                selection: selection.clone(),
                expires_at: u64::MAX,
            }),
            ..PendingPlans::default()
        }));
        let error = super::take_watch_plan(&pending, &request(changed), &selection)
            .expect_err("changed run must refuse prior approval");
        assert!(error.message.contains("fresh plan"), "{}", error.message);
        assert!(pending.borrow().watch.is_none(), "stale plan was consumed");
    }

    #[test]
    fn watch_status_rejects_other_run_and_stop_clears_run_identity() {
        let mut app = App::new(Vec::new());
        app.watch_operation = Some("watch-1".to_owned());
        app.watch_kind = Some(WatchKind::Gang);
        app.watch_gang_id = Some("study-42".to_owned());
        app.watch_run_id = Some("a".repeat(64));
        let other_run = spacedeck::run::RunId::parse("b".repeat(64)).expect("valid run id");
        let status = WatchStatus {
            operation_id: "watch-1".to_owned(),
            kind: WatchKind::Gang,
            lifecycle: WatchLifecycle::Running,
            lease_secs: Some(30),
            error: None,
            snapshot: Some(GangWatchSnapshot {
                manifest_id: "study-42".to_owned(),
                run_id: Some(other_run),
                found_on: "work-1".to_owned(),
                members: Vec::new(),
                policy: WatchPolicy::Kill,
                grace_secs: 30,
            }),
            events: Vec::new(),
            dropped_events: 0,
        };
        super::absorb_watch_status(&mut app, status);
        assert_eq!(app.watch_run_id.as_deref(), Some("a".repeat(64).as_str()));
        assert!(app.failure.is_some(), "cross-run status must be refused");

        absorb_browser_answer(
            &mut app,
            &mut spacedeck_tui::adapter::Freshness::default(),
            BrowserAnswer::WatchStop(Ok(WatchStopped {
                operation_id: "watch-1".to_owned(),
                lifecycle: WatchLifecycle::Cancelled,
                detached: false,
                summary: "watch stopped".to_owned(),
            })),
        );
        assert!(app.watch_run_id.is_none(), "stop clears the run selector");
    }
}
