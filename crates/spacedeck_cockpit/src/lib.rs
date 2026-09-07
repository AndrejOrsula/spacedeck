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

    // The sync profiles, which a browser has no local configuration to read.
    // Fetched once rather than on a timer: a profile list comes from the
    // server's configuration and does not change while it runs. Without this
    // the Sync tab was simply empty here while the terminal build showed it
    // populated — the same views, the same API, two different answers.
    {
        let app = Rc::clone(&app);
        let http = HttpOps::new(&base, &token).map_err(|e| wasm_bindgen::JsValue::from_str(&e))?;
        wasm_bindgen_futures::spawn_local(async move {
            match http.fetch_sync_profiles().await {
                Ok(profiles) => app.borrow_mut().profiles = profiles,
                // Not fatal and not silent: every other tab still works, and
                // the status line is where this build says what it could not
                // do.
                Err(error) => app.borrow_mut().status = format!("sync profiles: {error}"),
            }
        });
    }

    // The first load, so the grid is populated before anybody touches a key.
    perform(Rc::clone(&app), Rc::clone(&ops), Effect::RefreshFleet);

    let app_for_draw = Rc::clone(&app);
    let eink = eink_requested();
    if eink {
        // Tell the page, so its CSS can drop to pure black on white. The
        // terminal aesthetic is most of the way there already — monospace,
        // high contrast, no animation — which is why the frontend spec names e-readers as a
        // target rather than an accident.
        if let Some(document) = web_sys::window().and_then(|w| w.document()) {
            if let Some(root) = document.document_element() {
                let _ = root.set_attribute("data-theme", "eink");
            }
        }
    }

    let mut throttle = EinkThrottle::default();
    terminal.draw_web(move |frame| {
        // `draw_web` runs on `requestAnimationFrame`, which is exactly wrong for
        // electrophoretic ink: every repaint is a visible flash and leaves
        // ghosting, and sixty of them a second makes the cockpit unreadable on
        // the devices it targets. `?theme=eink` is the low-refresh
        // mode they ask for — the same views, painted a few times a minute.
        //
        // A throttle rather than change detection, and the difference is worth
        // stating: this repaints on a timer whether or not anything moved. The
        // honest version would redraw only on a change, which needs the state
        // to say when it changed, and `App`'s fields are written directly from
        // several places. A timer is what can be promised today.
        if eink {
            let now = web_sys::window()
                .and_then(|w| w.performance())
                .map_or(0.0, |p| p.now());
            if !throttle.admits(now) {
                return;
            }
        }
        // The browser's clock, so the job table dates its rows exactly as the
        // terminal cockpit does. `performance.now()` is monotonic since page
        // load and says nothing about the wall; adding `timeOrigin` is what
        // turns it into an epoch time without reaching for another crate.
        app_for_draw.borrow_mut().now_ms = wall_clock_ms();
        spacedeck_tui::view::draw(frame, &app_for_draw.borrow());
    });
    Ok(())
}

/// The wall clock, in milliseconds since the Unix epoch.
///
/// `timeOrigin` is when the page began, as an epoch time; `now()` is the
/// monotonic span since. Their sum is the wall clock, and neither call needs a
/// dependency this crate does not already have.
fn wall_clock_ms() -> Option<u64> {
    let performance = web_sys::window()?.performance()?;
    let epoch_ms = performance.time_origin() + performance.now();
    if epoch_ms.is_finite() && epoch_ms >= 0.0 {
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        Some(epoch_ms as u64)
    } else {
        None
    }
}

/// How long the e-ink mode leaves the screen alone between repaints.
///
/// Two seconds: slow enough that a page of text settles and stops ghosting,
/// fast enough that a job finishing is noticed before you wonder whether the
/// thing is broken.
const EINK_REPAINT_MS: f64 = 2_000.0;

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
    last_paint: f64,
}

impl EinkThrottle {
    /// Whether a frame at `now` may be painted, remembering it if so.
    fn admits(&mut self, now: f64) -> bool {
        if now - self.last_paint < EINK_REPAINT_MS {
            return false;
        }
        self.last_paint = now;
        true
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
    let from_url = query_value(&search, "token")
        .map(|value| value.replace("%20", " "))
        .unwrap_or_default();

    if from_url.is_empty() {
        return (base, stored);
    }
    if let Some(storage) = &storage {
        let _ = storage.set_item(TOKEN_KEY, &from_url);
    }
    if let Ok(history) = window.history() {
        let path = window.location().pathname().unwrap_or_else(|_| "/".into());
        let kept = without_token(&search);
        let _ = history.replace_state_with_url(
            &wasm_bindgen::JsValue::NULL,
            "",
            Some(&format!("{path}{kept}")),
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
#[allow(clippy::too_many_lines)]
fn perform(app: Rc<RefCell<App>>, ops: Rc<dyn spacedeck_tui::FleetOps>, effect: Effect) {
    wasm_bindgen_futures::spawn_local(async move {
        app.borrow_mut().alarm = false;
        match effect {
            Effect::None | Effect::Quit => {}
            // A browser tab has no terminal to hand over, and it is not the
            // machine holding the keys or the configuration file either.
            // Saying so is better than a key that looks bound and does nothing
            // — and better than hiding the binding, which would put a `#[cfg]`
            // in the shared view layer that exists to keep clean.
            Effect::Exec { what, .. } => {
                app.borrow_mut().status = match what {
                    spacedeck_tui::ExecTarget::Shell { host } => {
                        format!("{host}: open a shell from the terminal cockpit; a browser cannot")
                    }
                    spacedeck_tui::ExecTarget::Attach { host, session } => format!(
                        "{host}/{session}: attach from the terminal cockpit; a browser cannot"
                    ),
                    spacedeck_tui::ExecTarget::EditConfig
                    | spacedeck_tui::ExecTarget::EditManifest { .. }
                    | spacedeck_tui::ExecTarget::EditLog { .. } => {
                        "editing happens on the machine holding the file, not in a browser"
                            .to_owned()
                    }
                };
            }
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
                    Err(error) => app.fail(error),
                }
                app.busy = false;
            }
            Effect::RefreshJobs => {
                app.borrow_mut().busy = true;
                let all = app.borrow().jobs_all;
                let answer = ops.jobs(all).await;
                let mut app = app.borrow_mut();
                match answer {
                    Ok(listing) => {
                        app.status = spacedeck_tui::app::jobs_summary(&listing);
                        app.absorb_jobs(listing.rows);
                    }
                    Err(error) => app.fail(error),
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
                let stderr = app.borrow().log_stderr;
                let answer = ops.logs(&job, offset, stderr).await;
                let mut app = app.borrow_mut();
                match answer {
                    Ok(chunk) => app.absorb_logs(&chunk),
                    Err(error) => app.fail(error),
                }
            }
            Effect::Run {
                host_set,
                command,
                cwd,
                env,
            } => {
                app.borrow_mut().busy = true;
                let answer = ops.run(&host_set, &command, cwd.as_deref(), &env).await;
                let mut app = app.borrow_mut();
                absorb_run(&mut app, answer, host_set, command);
                app.busy = false;
            }
            Effect::Cancel { job } => {
                let answer = ops.cancel(&job).await;
                let mut app = app.borrow_mut();
                app.status = match answer {
                    Ok(message) => message,
                    Err(error) => error.message,
                };
            }
            // A confirmation is answered by a keystroke, not performed: this
            // arm exists so a plan that reached here is put back on screen
            // rather than silently dropped.
            // The confirming half of the plan gate. The browser is the
            // one face with no shell to go and confirm in, so the token comes
            // back here and the second call carries it.
            Effect::ConfirmRun {
                host_set,
                command,
                plan_token,
            } => {
                app.borrow_mut().busy = true;
                let answer = ops.confirm_run(&host_set, &command, &plan_token).await;
                let mut app = app.borrow_mut();
                absorb_run(&mut app, answer, host_set, command);
                app.busy = false;
            }
            Effect::Confirm { plan, then } => {
                app.borrow_mut().overlay = spacedeck_tui::app::Overlay::Confirm { plan, then };
            }
            Effect::Yank(text) => {
                // The browser's own clipboard API takes OSC 52's place behind
                // the same effect, which is what keeps `y` meaning one thing in
                // both frontends.
                let clipboard = web_sys::window().map(|w| w.navigator().clipboard());
                if let Some(clipboard) = clipboard {
                    let _ = clipboard.write_text(&text);
                }
                app.borrow_mut().status = format!("copied: {text}");
            }
            Effect::RefreshSessions => {
                let answer = ops.sessions().await;
                let mut app = app.borrow_mut();
                match answer {
                    Ok(listing) => {
                        app.status = spacedeck_tui::app::sessions_summary(&listing);
                        app.absorb_sessions(listing.rows);
                    }
                    Err(error) => app.fail(error),
                }
            }
            Effect::History => {
                let answer = ops.history().await;
                let mut app = app.borrow_mut();
                match answer {
                    Ok(rows) => app.history = rows,
                    Err(error) => app.fail(error),
                }
            }
            Effect::Plans => {
                let answer = ops.plans().await;
                let mut app = app.borrow_mut();
                match answer {
                    Ok(plans) => app.config_plans = plans,
                    Err(error) => app.fail(error),
                }
                app.config_hosts = ops.config_hosts();
                app.config_sets = ops.config_sets();
            }
            // Everything else needs something a browser does not have: a plan
            // store on disk, an inventory file it may write, a capability probe
            // over SSH. One sentence rather than five different silences.
            other => {
                app.borrow_mut().status = format!(
                    "{} is not available in the browser cockpit; use `spacedeck tui`",
                    verb_of(&other)
                );
            }
        }
    });
}

/// The verb an effect stands for, for the browser's one refusal sentence.
fn verb_of(effect: &Effect) -> &'static str {
    match effect {
        Effect::Ping { .. } => "ping",
        Effect::FreeSlots => "free slots",
        Effect::HostDetail { .. } => "host detail",
        Effect::JobDetail { .. } => "job detail",
        Effect::Peek { .. } => "peek",
        Effect::Sync { .. } => "sync",
        Effect::Submit { .. } => "submit",
        Effect::Resume { .. } => "resume",
        Effect::RevokePlan { .. } => "revoking a plan",
        Effect::ProposeHost { .. } | Effect::WriteHost { .. } => "adding a host",
        _ => "that",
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
    host_set: String,
    command: Vec<String>,
) {
    match answer {
        Ok(spacedeck_tui::ops::RunAnswer::Rows(results)) => {
            app.status = format!("{} answer(s)", results.len());
            app.run_results = results;
        }
        Ok(spacedeck_tui::ops::RunAnswer::NeedsConfirmation { token, summary }) => {
            app.overlay = spacedeck_tui::app::Overlay::Confirm {
                plan: format!("{summary}\n\nplan token {token}"),
                then: Box::new(Effect::ConfirmRun {
                    host_set,
                    command,
                    plan_token: token,
                }),
            };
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
// The keypad and the touch mapping the frontend spec describes are not covered *here*, and
// this comment used to say they were not built. They are: the keypad and the
// off-screen focus input live in the page this bundle is loaded by, which is
// `crates/spacedeck_server/assets/index.html`, and they work by dispatching the
// same `keydown` events a keyboard would — which is why this crate needs to map
// key events and nothing else. Nothing anywhere covers that page; a test that
// the served shell still contains those elements belongs to the server's HTTP
// suite, and is `.md` §15's V4.
#[cfg(all(test, target_arch = "wasm32"))]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::{
        eink_requested, origin_and_token, query_value, translate, EinkThrottle, EINK_REPAINT_MS,
        THEME_KEY, TOKEN_KEY,
    };
    use ratzilla::event::{KeyCode, KeyEvent};
    use spacedeck_tui::Key;
    use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};

    wasm_bindgen_test_configure!(run_in_browser);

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

    #[wasm_bindgen_test]
    fn a_token_in_the_url_is_kept_once_and_taken_out_of_the_address_bar() {
        let storage = fresh_storage();
        set_query("?token=correct-horse");

        let (base, token) = origin_and_token();
        assert!(!base.is_empty(), "the page has an origin");
        assert_eq!(token, "correct-horse");
        assert_eq!(
            storage.get_item(TOKEN_KEY).unwrap().as_deref(),
            Some("correct-horse"),
            "the token is kept for the next visit"
        );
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

        // The second visit, with nothing in the URL, is served from storage.
        let (_, again) = origin_and_token();
        assert_eq!(again, "correct-horse");
    }

    #[wasm_bindgen_test]
    fn taking_the_token_out_of_the_url_leaves_the_theme_in_it() {
        // A QR code onto an e-reader carries both, and the token convenience
        // used to rewrite the URL to the bare path — before the theme was
        // read from it.
        let _ = fresh_storage();
        set_query("?token=correct-horse&theme=eink");

        let (_, token) = origin_and_token();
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
        assert_eq!(origin_and_token().1, "two words");
        set_query("");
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
        assert!(throttle.admits(EINK_REPAINT_MS));
        assert!(!throttle.admits(EINK_REPAINT_MS + 1.0));
        assert!(!throttle.admits(EINK_REPAINT_MS * 2.0 - 1.0));
        assert!(throttle.admits(EINK_REPAINT_MS * 2.0));
        // Sixty frames a second for a second: none of them paint.
        let start = EINK_REPAINT_MS * 2.0;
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
}

/// The parsing this file does, tested where the gate runs it.
///
/// The suite below this one needs a browser; these two functions need only a
/// string, and a pure function tested only in a runner nobody runs in CI is a
/// pure function nobody tests.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
mod parsing_tests {
    use super::{query_value, without_token};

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
}
