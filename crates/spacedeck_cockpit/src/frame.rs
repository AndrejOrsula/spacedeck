//! The frame loop: painting, pacing, the e-ink throttle and the page's clocks.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use ratzilla::DomBackend;
use ratzilla::ratatui::backend::Backend;
use ratzilla::ratatui::layout::Rect;
use ratzilla::ratatui::{Frame, Terminal};
use spacedeck_tui::{App, view};
use std::mem;
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_futures::js_sys::Date;

/// The terminal, the state it draws and the pacing of both.
///
/// Its own `requestAnimationFrame` loop rather than Ratzilla's `draw_web`,
/// because `draw_web` calls `Terminal::draw` on every frame whatever the
/// callback does: an e-ink frame the throttle refused was an *empty* frame, and
/// the backend dutifully cleared every cell sixteen milliseconds after each
/// paint. Skipping `draw` itself is the only way to leave the screen alone —
/// and outside the e-ink mode it is also how a still cockpit stops rebuilding
/// its whole view sixty times a second.
pub(super) struct Painter {
    pub(super) terminal: Terminal<DomBackend>,
    pub(super) app: Rc<RefCell<App>>,
    /// Set by everything that changes `app` from outside a frame: keys,
    /// applied answers, refresh ticks, the page's controls.
    pub(super) dirty: Rc<Cell<bool>>,
    /// The e-ink throttle, or the change check outside that mode.
    pub(super) pacing: FramePacing,
    /// The grid box's CSS size when the viewport was last fitted to it.
    pub(super) fitted_box: (f64, f64),
    /// The viewport, in cells, as last fitted.
    pub(super) area: Rect,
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
                view::draw(frame, &app.borrow());
            },
        );
        retain_undrawn_change(&self.dirty, dirty, matches!(drawn, Ok(true)));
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

/// Keeps a pending change after a deferred or failed draw.
pub(super) fn retain_undrawn_change(dirty: &Cell<bool>, was_dirty: bool, drawn: bool) {
    if was_dirty && !drawn {
        dirty.set(true);
    }
}

/// Draws one frame unless the pacing holds it back.
///
/// Returns whether a frame was drawn. `forced` is a layout change, which must
/// be painted at once whatever the throttle says: the backend has just rebuilt
/// an empty grid. `dirty` is a change to the app since the last draw.
pub(super) fn paint<B: Backend>(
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
/// Outside the e-ink mode every animation frame is offered and the change check
/// decides what is drawn. The e-ink mode paints once every two seconds, so
/// asking for sixty frames a second only kept an e-reader's JS thread awake to
/// refuse them: after each frame it sleeps on a timer until its next
/// permitted paint, and a window resize, which rebuilds the backend's grid
/// blank, wakes it at once. A change to the app waits for the next paint, as
/// it always has in that mode.
pub(super) fn run_frames(mut painter: Painter) {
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
pub(super) struct FrameSchedule {
    frame_requested: bool,
    timer_pending: bool,
}

impl FrameSchedule {
    /// Whether to ask for an animation frame: not while one is outstanding.
    pub(super) fn want_frame(&mut self) -> bool {
        !mem::replace(&mut self.frame_requested, true)
    }

    /// The outstanding frame ran, or asking for it failed.
    pub(super) fn frame_done(&mut self) {
        self.frame_requested = false;
    }

    /// After an e-ink frame at `now`, the milliseconds to sleep before the
    /// next one, unless a timer is already set.
    pub(super) fn eink_timer(&mut self, now: f64, throttle: &EinkThrottle) -> Option<i32> {
        (!mem::replace(&mut self.timer_pending, true)).then(|| throttle.wait_ms(now))
    }

    /// The pending timer fired, or setting it failed.
    pub(super) fn timer_done(&mut self) {
        self.timer_pending = false;
    }
}

/// The grid box's size in CSS pixels, when the page has one.
pub(super) fn cockpit_box() -> Option<(f64, f64)> {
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
pub(super) fn cells_in(size: (f64, f64), cell: (f64, f64)) -> Rect {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let fit =
        |length: f64, step: f64| (length / step).floor().clamp(0.0, f64::from(u16::MAX)) as u16;
    Rect::new(0, 0, fit(size.0, cell.0), fit(size.1, cell.1))
}

/// The wall clock, in milliseconds since the Unix epoch: `Date.now()`, the
/// clock the terminal's `SystemTime` reads.
///
/// Not `timeOrigin + performance.now()`: that is the page's start plus a
/// monotonic span, which stops tracking the wall clock after a suspend or a
/// clock step, so job ages drifted from the terminal's.
#[cfg(target_arch = "wasm32")]
pub(super) fn wall_clock_ms() -> Option<u64> {
    wall_clock_value(Date::now())
}

/// Converts a valid browser timestamp to whole epoch milliseconds.
#[cfg(any(test, target_arch = "wasm32"))]
pub(super) fn wall_clock_value(epoch_ms: f64) -> Option<u64> {
    if epoch_ms.is_finite() && epoch_ms >= 0.0 {
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        Some(epoch_ms as u64)
    } else {
        None
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) fn wall_clock_ms() -> Option<u64> {
    None
}

/// The page's monotonic clock in milliseconds, for the age of what a failed
/// refresh leaves on screen: `performance.now()` does not jump when the wall
/// clock is set, which is the same reason the terminal uses `Instant`.
#[cfg(target_arch = "wasm32")]
pub(super) fn monotonic_ms() -> u64 {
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
pub(super) fn monotonic_ms() -> u64 {
    0
}

/// How long the e-ink mode leaves the screen alone between repaints.
///
/// Two seconds: slow enough that a page of text settles and stops ghosting,
/// fast enough that a job finishing is noticed before you wonder whether the
/// thing is broken.
pub(super) const EINK_REPAINT_MS: f64 = 2_000.0;

/// How long a still cockpit goes between repaints outside the e-ink mode.
///
/// Nothing on screen changes unless a key, an answer or a layout change says
/// so, except the labels that read the clock — job ages, the refresh
/// countdown, a plan's expiry — and all of those count whole seconds. Two
/// repaints a second keep them honest without a label ever skipping a second
/// (one a second drifts against animation frames and skips one now and then);
/// sixty rebuilt the whole view (the log view lowercases every line it holds)
/// for a screen that had not changed, which on a phone is the battery.
pub(super) const IDLE_REPAINT_MS: f64 = 500.0;

/// Whether an animation frame outside the e-ink mode is worth drawing.
///
/// `dirty` is something having changed the app since the last draw, `forced` a
/// layout change (the backend rebuilds a blank grid), and `last_draw` when the
/// last frame was drawn, on `performance.now()`'s clock. A change draws on the
/// very next frame, so a key press costs no latency; otherwise only the clock
/// labels ask, twice a second.
pub(super) fn should_draw(dirty: bool, forced: bool, now: f64, last_draw: Option<f64>) -> bool {
    forced || dirty || last_draw.is_none_or(|last| now - last >= IDLE_REPAINT_MS)
}

/// The painter's pacing: the e-ink throttle when that mode is on, the change
/// check above otherwise.
#[derive(Debug, Default)]
pub(super) struct FramePacing {
    /// Present only in the e-ink mode, whose cadence is unchanged by the check:
    /// it already paints once every two seconds, changed or not.
    pub(super) eink: Option<EinkThrottle>,
    /// When a frame was last drawn.
    pub(super) last_draw: Option<f64>,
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

/// The e-ink repaint clock: how the throttle decides to let a frame through.
///
/// `draw_web` runs on `requestAnimationFrame`, so the decision is made sixty
/// times a second and has to be cheap; it is also the whole of the low-refresh
/// mode's behaviour, which is why it is a value with a method rather than two
/// captured locals inside the draw closure.
#[derive(Debug, Default)]
pub(super) struct EinkThrottle {
    /// When the last frame was let through, on `performance.now()`'s clock.
    last_paint: Option<f64>,
}

impl EinkThrottle {
    /// Milliseconds from `now` until a frame may next be painted, rounded up
    /// so a timer set for it never fires early; none before the first paint.
    pub(super) fn wait_ms(&self, now: f64) -> i32 {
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
    pub(super) fn admits(&mut self, now: f64) -> bool {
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
