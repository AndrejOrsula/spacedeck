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
//!   rather than on a poll timer, so redrawing is the browser's decision.
//!
//! # The token
//!
//! Read from `localStorage` under `spacedeck.token`, and from the `token` query
//! parameter as a convenience — which the page immediately strips from the URL,
//! because a bearer token sitting in an address bar ends up in history, in a
//! screenshot, and in the referrer of the next link somebody follows.

use std::cell::RefCell;
use std::rc::Rc;

use ratzilla::event::{KeyCode, KeyEvent};
use ratzilla::ratatui::Terminal;
use ratzilla::{DomBackend, WebRenderer};
use spacedeck_tui::{App, Effect, HttpOps, Key};
use wasm_bindgen::prelude::wasm_bindgen;

/// Where the token is kept between visits.
const TOKEN_KEY: &str = "spacedeck.token";

/// Starts the cockpit. Called by the page's module script.
///
/// # Errors
///
/// When the page has no document, or the terminal backend cannot attach.
#[wasm_bindgen(start)]
pub fn start() -> Result<(), wasm_bindgen::JsValue> {
    console_error_panic_hook();

    let (base, token) = origin_and_token();
    let app = Rc::new(RefCell::new(App::new(Vec::new())));
    if token.is_empty() {
        "no token — append ?token=… once, or set spacedeck.token in localStorage"
            .clone_into(&mut app.borrow_mut().status);
    }

    let ops: Rc<dyn spacedeck_tui::FleetOps> =
        Rc::new(HttpOps::new(&base, &token).map_err(|e| wasm_bindgen::JsValue::from_str(&e))?);

    let backend = DomBackend::new().map_err(|e| wasm_bindgen::JsValue::from_str(&e.to_string()))?;
    let mut terminal =
        Terminal::new(backend).map_err(|e| wasm_bindgen::JsValue::from_str(&e.to_string()))?;

    {
        let app = Rc::clone(&app);
        let ops = Rc::clone(&ops);
        terminal
            .on_key_event(move |event| {
                let Some(key) = translate(&event) else {
                    return;
                };
                let effect = app.borrow_mut().on_key(key);
                perform(Rc::clone(&app), Rc::clone(&ops), effect);
            })
            .map_err(|e| wasm_bindgen::JsValue::from_str(&e.to_string()))?;
    }

    // The first load, so the grid is populated before anybody touches a key.
    perform(Rc::clone(&app), Rc::clone(&ops), Effect::RefreshFleet);

    let app_for_draw = Rc::clone(&app);
    terminal.draw_web(move |frame| {
        spacedeck_tui::view::draw(frame, &app_for_draw.borrow());
    });
    Ok(())
}

/// The API's base URL, and the bearer token to use with it.
///
/// The token is taken from `localStorage` first. A `?token=` parameter is
/// accepted once as a convenience, then written to storage and *removed from
/// the URL*: an address bar is not a secret store, and what is in it reaches
/// history, screenshots and the referrer of the next link followed.
fn origin_and_token() -> (String, String) {
    let Some(window) = web_sys::window() else {
        return (String::new(), String::new());
    };
    let base = window
        .location()
        .origin()
        .unwrap_or_else(|_| String::from("."));

    let storage = window.local_storage().ok().flatten();
    let stored = storage
        .as_ref()
        .and_then(|s| s.get_item(TOKEN_KEY).ok().flatten())
        .unwrap_or_default();

    let search = window.location().search().unwrap_or_default();
    let from_url = search
        .trim_start_matches('?')
        .split('&')
        .find_map(|pair| pair.strip_prefix("token="))
        .map(|value| value.replace("%20", " "))
        .unwrap_or_default();

    if from_url.is_empty() {
        return (base, stored);
    }
    if let Some(storage) = &storage {
        let _ = storage.set_item(TOKEN_KEY, &from_url);
    }
    if let Ok(history) = window.history() {
        let _ = history.replace_state_with_url(
            &wasm_bindgen::JsValue::NULL,
            "",
            Some(&window.location().pathname().unwrap_or_else(|_| "/".into())),
        );
    }
    (base, from_url)
}

/// Maps a browser key event onto the cockpit's own small vocabulary.
///
/// Deliberately the same vocabulary the terminal build maps crossterm onto, so
/// the state machine cannot tell which target it is running on.
fn translate(event: &KeyEvent) -> Option<Key> {
    Some(match event.code {
        KeyCode::Char(c) => Key::Char(c),
        KeyCode::Enter => Key::Enter,
        KeyCode::Esc => Key::Esc,
        KeyCode::Tab => Key::Tab,
        KeyCode::Backspace => Key::Backspace,
        KeyCode::Up => Key::Up,
        KeyCode::Down => Key::Down,
        _ => return None,
    })
}

/// Carries out one effect on the page's own executor.
///
/// Spawned rather than awaited: a browser has one thread, and blocking it means
/// the tab stops repainting — including the status line that would have said
/// what was taking so long.
fn perform(app: Rc<RefCell<App>>, ops: Rc<dyn spacedeck_tui::FleetOps>, effect: Effect) {
    wasm_bindgen_futures::spawn_local(async move {
        match effect {
            Effect::None | Effect::Quit => {}
            Effect::RefreshFleet => {
                app.borrow_mut().busy = true;
                let answer = ops.fleet().await;
                let mut app = app.borrow_mut();
                match answer {
                    Ok(hosts) => {
                        let count = hosts.len();
                        let down = hosts.iter().filter(|h| !h.reachable).count();
                        app.absorb_fleet(hosts);
                        app.status = format!("{count} host(s), {down} unreachable");
                    }
                    Err(error) => app.status = error,
                }
                app.busy = false;
            }
            Effect::RefreshJobs => {
                app.borrow_mut().busy = true;
                let answer = ops.jobs().await;
                let mut app = app.borrow_mut();
                match answer {
                    Ok(jobs) => {
                        let total = jobs.len();
                        app.absorb_jobs(jobs);
                        app.status = format!("{total} job(s)");
                    }
                    Err(error) => app.status = error,
                }
                app.busy = false;
            }
            Effect::FetchLogs => {
                let (job, offset) = {
                    let app = app.borrow();
                    (app.log_job.clone(), app.log_offset)
                };
                let Some(job) = job else {
                    return;
                };
                let answer = ops.logs(&job, offset).await;
                let mut app = app.borrow_mut();
                match answer {
                    Ok(chunk) => app.absorb_logs(&chunk),
                    Err(error) => app.status = error,
                }
            }
            Effect::Run { host_set, command } => {
                app.borrow_mut().busy = true;
                let answer = ops.run(&host_set, &command).await;
                let mut app = app.borrow_mut();
                match answer {
                    Ok(results) => {
                        app.status = format!("{} answer(s)", results.len());
                        app.run_results = results;
                    }
                    Err(error) => app.status = error,
                }
                app.busy = false;
            }
            Effect::Cancel { job } => {
                let answer = ops.cancel(&job).await;
                let mut app = app.borrow_mut();
                app.status = match answer {
                    Ok(message) | Err(message) => message,
                };
            }
        }
    });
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
