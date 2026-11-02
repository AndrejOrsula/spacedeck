//! Real answers rendered through the browser DOM backend.

#![cfg(target_arch = "wasm32")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

#[path = "../../spacedeck_tui/tests/support/success_recording.rs"]
mod success_recording;

#[path = "../../spacedeck_tui/tests/support/sync_confirmation.rs"]
mod sync_confirmation;

#[path = "../../spacedeck_tui/tests/support/plan_confirmation.rs"]
mod plan_confirmation;

#[path = "../../spacedeck_tui/tests/support/fleet_capability.rs"]
mod fleet_capability;

#[path = "../../spacedeck_tui/tests/support/liveness_diagnostic.rs"]
mod liveness_diagnostic;

#[path = "../../spacedeck_tui/tests/support/job_diagnostics.rs"]
mod job_diagnostics;

#[path = "../../spacedeck_tui/tests/support/gpu_memory.rs"]
mod gpu_memory;

#[path = "../../spacedeck_tui/tests/support/gpu_recovery.rs"]
mod gpu_recovery;

use ratzilla::DomBackend;
use ratzilla::ratatui::backend::{Backend, TestBackend};
use ratzilla::ratatui::layout::{Rect, Size};
use ratzilla::ratatui::{Terminal, TerminalOptions, Viewport};
use spacedeck_tui::App;
use wasm_bindgen::prelude::*;
use wasm_bindgen_test::wasm_bindgen_test;

wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

const TEST_FONT_FAMILY: &str = "SpacedeckRecordedSuccessDejaVuSansMono";
const TEST_FONT: &[u8] = include_bytes!("fixtures/DejaVuSansMono.ttf");
const SERVED_SHELL_HTML: &str = include_str!("../../spacedeck_server/assets/index.html");

#[wasm_bindgen(inline_js = r#"
function describe(value, maxChars) {
    if (typeof value === "string") return value.slice(0, maxChars);
    if (value === null) return "null";
    if (typeof value === "undefined") return "undefined";
    if (typeof value === "boolean" || typeof value === "number") {
        return String(value).slice(0, maxChars);
    }
    if (typeof value === "function") return "[function]";
    if (typeof value === "bigint") return "[bigint]";
    if (typeof value === "symbol") return "[symbol]";
    return "[object]";
}

export async function installTestFont(bytes, family) {
    if (Array.from(document.fonts).some(face => face.family === family)) {
        throw new Error(`test font family already registered: ${family}`);
    }
    const face = new FontFace(family, bytes);
    const fonts = document.fonts;
    try {
        await face.load();
        fonts.add(face);
        const readySet = await fonts.ready;
        const registered = Array.from(fonts).includes(face);
        if (face.family !== family || face.status !== "loaded" || !registered ||
            readySet !== fonts || fonts !== document.fonts) {
            throw new Error(`test font not ready: ${face.status}, registered=${registered}`);
        }
        return JSON.stringify({family, status: face.status, registered,
            ready: readySet === fonts});
    } catch (error) {
        fonts.delete(face);
        throw error;
    }
}

export function removeTestFont(family) {
    for (const face of Array.from(document.fonts)) {
        if (face.family === family) document.fonts.delete(face);
    }
}

export async function captureBrowserErrors(callback, maxCount, maxChars, probeMarker = "") {
    const countLimit = Math.min(Math.max(0, Number(maxCount) || 0), 32);
    const charLimit = Math.min(Math.max(0, Number(maxChars) || 0), 512);
    const errors = [];
    const keep = (prefix, value) => {
        if (errors.length >= countLimit) return;
        const label = prefix.slice(0, charLimit);
        const detail = describe(value, Math.max(0, charLimit - label.length));
        errors.push(`${label}${detail}`.slice(0, charLimit));
    };
    const consoleObject = window.console;
    const consoleDescriptor = Object.getOwnPropertyDescriptor(consoleObject, "error");
    const addDescriptor = Object.getOwnPropertyDescriptor(window, "addEventListener");
    const removeDescriptor = Object.getOwnPropertyDescriptor(window, "removeEventListener");
    const originalError = consoleObject.error;
    const originalAdd = window.addEventListener;
    const originalRemove = window.removeEventListener;
    const resizeCallbacks = new Set();
    let trackResizeCallbacks = false;
    const wrappedError = function(...args) {
        const message = args.slice(0, 8).map(value => describe(value, charLimit)).join(" ");
        keep("console.error: ", message);
        return Reflect.apply(originalError, this, args);
    };
    const wrappedAdd = function(type, listener, ...args) {
        const result = Reflect.apply(originalAdd, this, [type, listener, ...args]);
        if (trackResizeCallbacks && this === window && type === "resize" &&
            typeof listener === "function" && document.querySelector('[id^="spacedeck-x4-"]')) {
            resizeCallbacks.add(listener);
        }
        return result;
    };
    const wrappedRemove = function(type, listener, ...args) {
        try {
            return Reflect.apply(originalRemove, this, [type, listener, ...args]);
        } finally {
            if (this === window && type === "resize") resizeCallbacks.delete(listener);
        }
    };
    const onError = event => {
        const message = typeof event.message === "string" ? event.message : event.error;
        keep("window.error: ", message);
        if (probeMarker && typeof message === "string" && message.includes(probeMarker)) {
            event.preventDefault();
        }
    };
    const onRejection = event => {
        keep("unhandledrejection: ", event.reason);
        if (probeMarker && typeof event.reason === "string" && event.reason.includes(probeMarker)) {
            event.preventDefault();
        }
    };
    let consoleInstalled = false;
    let addInstalled = false;
    let removeInstalled = false;
    let errorListening = false;
    let rejectionListening = false;
    try {
        Object.defineProperty(window, "addEventListener", {
            configurable: true,
            enumerable: addDescriptor ? addDescriptor.enumerable : true,
            writable: true,
            value: wrappedAdd,
        });
        addInstalled = true;
        Object.defineProperty(window, "removeEventListener", {
            configurable: true,
            enumerable: removeDescriptor ? removeDescriptor.enumerable : true,
            writable: true,
            value: wrappedRemove,
        });
        removeInstalled = true;
        Object.defineProperty(consoleObject, "error", {
            configurable: true,
            enumerable: consoleDescriptor ? consoleDescriptor.enumerable : true,
            writable: true,
            value: wrappedError,
        });
        consoleInstalled = true;
        window.addEventListener("error", onError);
        errorListening = true;
        window.addEventListener("unhandledrejection", onRejection);
        rejectionListening = true;
        let pending;
        trackResizeCallbacks = true;
        try {
            pending = callback();
        } finally {
            trackResizeCallbacks = false;
        }
        await pending;
        await new Promise(resolve => window.setTimeout(resolve, 0));
        return JSON.stringify({errors});
    } finally {
        try {
            try {
                try {
                    if (errorListening) window.removeEventListener("error", onError);
                } finally {
                    if (rejectionListening) window.removeEventListener("unhandledrejection", onRejection);
                }
            } finally {
                try {
                    for (const listener of resizeCallbacks) {
                        Reflect.apply(originalRemove, window, ["resize", listener]);
                    }
                } finally {
                    try {
                        if (consoleInstalled) {
                            if (consoleDescriptor) {
                                Object.defineProperty(consoleObject, "error", consoleDescriptor);
                            } else {
                                delete consoleObject.error;
                            }
                        }
                    } finally {
                        try {
                            if (addInstalled) {
                                if (addDescriptor) Object.defineProperty(window, "addEventListener", addDescriptor);
                                else delete window.addEventListener;
                            }
                        } finally {
                            if (removeInstalled) {
                                if (removeDescriptor) Object.defineProperty(window, "removeEventListener", removeDescriptor);
                                else delete window.removeEventListener;
                            }
                        }
                    }
                }
            }
        } finally {
            try {
                for (const host of document.querySelectorAll('[id^="spacedeck-x4-"]')) host.remove();
            } finally {
                removeTestFont("SpacedeckRecordedSuccessDejaVuSansMono");
            }
        }
    }
}

export async function exerciseServedShellShortcut(html) {
    const scriptMatches = Array.from(html.matchAll(/<script\b([^>]*)>([\s\S]*?)<\/script\s*>/gi));
    if (scriptMatches.length !== 2 || /\bsrc\s*=/i.test(scriptMatches[0][1]) ||
        /\btype\s*=\s*["']module["']/i.test(scriptMatches[0][1]) ||
        !/\btype\s*=\s*["']module["']/i.test(scriptMatches[1][1])) {
        throw new Error("served shell no longer has the expected inline and module scripts");
    }
    const bodyMatch = html.match(/<body\b[^>]*>([\s\S]*?)<\/body\s*>/i);
    if (!bodyMatch) throw new Error("served shell body missing");
    const bodyMarkup = bodyMatch[1].replace(/<script\b[^>]*>[\s\S]*?<\/script\s*>/gi, "");
    if (/<(?:link|img|iframe|audio|video|source)\b/i.test(bodyMarkup) ||
        /\b(?:src|href)\s*=/i.test(bodyMarkup)) {
        throw new Error("served shell body gained a resource reference");
    }

    const storageKey = "spacedeck.pending-token";
    const storage = window.sessionStorage;
    const savedToken = storage.getItem(storageKey);
    let frame;
    let frameWindow;
    let frameDocument;
    let grid;
    let observedGridKeys = [];
    let documentBubbleKeys = [];
    const errors = [];
    let gridListener;
    let documentListener;
    let errorListener;
    let rejectionListener;
    let originalConsoleError;
    try {
        frame = document.createElement("iframe");
        frame.src = "about:blank";
        frame.setAttribute("title", "served shell shortcut test");
        frame.style.cssText = "position:fixed;left:-10000px;top:0;width:800px;height:600px;border:0";
        document.body.appendChild(frame);
        frameWindow = frame.contentWindow;
        frameDocument = frame.contentDocument;
        if (!frameWindow || !frameDocument) throw new Error("same-origin test iframe unavailable");
        frameDocument.open();
        frameDocument.write("<!doctype html><html><head></head><body></body></html>");
        frameDocument.close();
        frameDocument.body.innerHTML = bodyMarkup;

        errorListener = () => errors.push("window error");
        rejectionListener = () => errors.push("unhandled rejection");
        frameWindow.addEventListener("error", errorListener);
        frameWindow.addEventListener("unhandledrejection", rejectionListener);
        originalConsoleError = frameWindow.console.error;
        frameWindow.console.error = function(...args) {
            errors.push("console error");
            return Reflect.apply(originalConsoleError, this, args);
        };

        const controls = frameDocument.getElementById("browser-controls");
        const tokenInput = frameDocument.getElementById("token-input");
        const cockpit = frameDocument.getElementById("cockpit");
        if (!controls || !tokenInput || !cockpit) throw new Error("served shell controls missing");
        if (controls.open || !controls.hidden) {
            throw new Error("served shell controls did not start hidden and closed");
        }
        grid = frameDocument.createElement("div");
        grid.id = "cockpit_ratzilla_grid";
        grid.tabIndex = -1;
        cockpit.appendChild(grid);

        const productionScript = frameDocument.createElement("script");
        productionScript.textContent = scriptMatches[0][2];
        frameDocument.body.appendChild(productionScript);
        // The module script's successful-init effect is only to expose controls.
        controls.hidden = false;
        if (controls.hidden || controls.open) {
            throw new Error("successful module state did not expose closed controls");
        }

        gridListener = event => observedGridKeys.push({
            key: event.key, code: event.code, alt: event.altKey, ctrl: event.ctrlKey,
            meta: event.metaKey, shift: event.shiftKey, repeat: event.repeat,
        });
        documentListener = event => documentBubbleKeys.push(event.key);
        grid.addEventListener("keydown", gridListener);
        frameDocument.addEventListener("keydown", documentListener);

        const dispatch = (target, options = {}) => {
            const event = new frameWindow.KeyboardEvent("keydown", {
                key: "k", code: "KeyK", bubbles: true, cancelable: true, ...options,
            });
            target.dispatchEvent(event);
            return event;
        };
        const check = (condition, message) => {
            if (!condition) throw new Error(message);
        };

        grid.focus();
        let event = dispatch(grid, {altKey: true});
        check(controls.open, "Alt+K did not open Browser controls");
        check(frameDocument.activeElement === tokenInput, "Alt+K did not focus the token field");
        check(event.defaultPrevented, "Alt+K was not prevented");
        check(observedGridKeys.length === 0 && documentBubbleKeys.length === 0,
            "Alt+K reached cockpit or document bubbling handlers");

        controls.open = false;
        grid.focus();
        event = dispatch(grid);
        check(!event.defaultPrevented && observedGridKeys.at(-1)?.key === "k",
            "plain k did not reach the cockpit grid");
        event = dispatch(grid, {key: "2", code: "Digit2"});
        check(!event.defaultPrevented && observedGridKeys.at(-1)?.key === "2",
            "plain 2 did not reach the cockpit grid");
        check(documentBubbleKeys.slice(-2).join(",") === "k,2",
            "plain cockpit keys did not bubble normally");

        const manifest = frameDocument.getElementById("manifest-text");
        check(manifest, "served shell manifest field missing");
        manifest.focus();
        const gridKeyCount = observedGridKeys.length;
        const bubbleCount = documentBubbleKeys.length;
        event = dispatch(manifest);
        check(!event.defaultPrevented, "plain field typing was prevented");
        check(observedGridKeys.length === gridKeyCount && documentBubbleKeys.length === bubbleCount,
            "plain field typing escaped to cockpit/document handlers");

        event = dispatch(manifest, {key: "Escape", code: "Escape"});
        check(event.defaultPrevented && !controls.open, "Escape did not close Browser controls");
        check(frameDocument.activeElement === grid, "Escape did not return focus to the cockpit grid");
        check(observedGridKeys.length === gridKeyCount && documentBubbleKeys.length === bubbleCount,
            "Escape from Browser controls reached cockpit/document handlers");

        for (const modifier of ["ctrlKey", "metaKey"]) {
            controls.open = false;
            grid.focus();
            const before = observedGridKeys.length;
            event = dispatch(grid, {altKey: true, [modifier]: true});
            check(!event.defaultPrevented && !controls.open,
                `Alt+K with ${modifier} was captured`);
            check(observedGridKeys.length === before + 1,
                `Alt+K with ${modifier} did not reach the cockpit grid`);
        }

        for (const options of [{altKey: true, shiftKey: true}, {altKey: true, repeat: true}]) {
            controls.open = false;
            grid.focus();
            event = dispatch(grid, options);
            check(event.defaultPrevented && controls.open,
                "Shift/repeat behavior changed from the served-shell predicate");
        }

        await new Promise(resolve => frameWindow.setTimeout(resolve, 0));
        check(errors.length === 0, `served shell emitted ${errors.length} browser error(s)`);
        return "served-shell Alt+K, plain routing, field ownership, Escape and modifiers verified";
    } finally {
        try {
            if (grid && gridListener) grid.removeEventListener("keydown", gridListener);
            if (frameDocument && documentListener) {
                frameDocument.removeEventListener("keydown", documentListener);
            }
            if (frameWindow && errorListener) frameWindow.removeEventListener("error", errorListener);
            if (frameWindow && rejectionListener) {
                frameWindow.removeEventListener("unhandledrejection", rejectionListener);
            }
            if (frameWindow && originalConsoleError) frameWindow.console.error = originalConsoleError;
        } finally {
            try {
                if (frame) frame.remove();
            } finally {
                if (savedToken === null) storage.removeItem(storageKey);
                else storage.setItem(storageKey, savedToken);
                if (frame?.isConnected || storage.getItem(storageKey) !== savedToken) {
                    throw new Error("served shell test cleanup did not restore DOM and storage");
                }
            }
        }
    }
}

export function testHarnessClean() {
    const ownedHosts = document.querySelectorAll('[id^="spacedeck-x4-"]');
    const ownedFonts = Array.from(document.fonts).filter(face =>
        face.family === "SpacedeckRecordedSuccessDejaVuSansMono");
    return ownedHosts.length === 0 && ownedFonts.length === 0;
}

export async function checkBrowserErrorControls() {
    const consoleObject = window.console;
    const consoleDescriptor = Object.getOwnPropertyDescriptor(consoleObject, "error");
    const addDescriptor = Object.getOwnPropertyDescriptor(window, "addEventListener");
    const removeDescriptor = Object.getOwnPropertyDescriptor(window, "removeEventListener");
    let added = 0;
    let removed = 0;
    let resizeAdded = 0;
    let resizeRemoved = 0;
    const originalAdd = window.addEventListener;
    const originalRemove = window.removeEventListener;
    const marker = "spacedeck-error-capture-probe-7f31";
    const resizeProbe = () => {};
    try {
        Object.defineProperty(window, "addEventListener", {configurable: true, value: function(type, ...args) {
            if (type === "error" || type === "unhandledrejection") added++;
            if (type === "resize" && args[0] === resizeProbe) resizeAdded++;
            return Reflect.apply(originalAdd, this, [type, ...args]);
        }});
        Object.defineProperty(window, "removeEventListener", {configurable: true, value: function(type, ...args) {
            if (type === "error" || type === "unhandledrejection") removed++;
            if (type === "resize" && args[0] === resizeProbe) resizeRemoved++;
            return Reflect.apply(originalRemove, this, [type, ...args]);
        }});
        const output = await captureBrowserErrors(() => {
            console.error(marker);
            window.dispatchEvent(new ErrorEvent("error", {message: marker}));
            window.dispatchEvent(new PromiseRejectionEvent("unhandledrejection", {
                promise: Promise.resolve(), reason: marker,
            }));
        }, 8, 180, marker);
        const errors = JSON.parse(output).errors;
        if (!errors.some(value => value.includes(`console.error: ${marker}`)) ||
            !errors.some(value => value.includes(`window.error: ${marker}`)) ||
            !errors.some(value => value.includes(`unhandledrejection: ${marker}`))) {
            throw new Error(`error capture missed a probe: ${JSON.stringify(errors)}`);
        }
        if (added !== 2 || removed !== 2) {
            throw new Error(`event listener cleanup mismatch: added=${added}, removed=${removed}`);
        }
        const bounded = JSON.parse(await captureBrowserErrors(() => {
            console.error(`${marker}-${"x".repeat(1000)}`);
            const hostile = {toString() { throw new Error("object stringifier must not run"); }};
            window.dispatchEvent(new PromiseRejectionEvent("unhandledrejection", {
                promise: Promise.resolve(), reason: hostile,
            }));
            for (let index = 2; index < 9; index++) console.error(`${marker}-${index}`);
        }, 2, 48)).errors;
        if (bounded.length !== 2 || bounded.some(value => value.length > 48)) {
            throw new Error(`capture bounds failed: ${JSON.stringify(bounded)}`);
        }
        if (!bounded[0].startsWith("console.error: ") || bounded[1] !== "unhandledrejection: [object]") {
            throw new Error(`safe error description failed: ${JSON.stringify(bounded)}`);
        }
        const expected = new Error(`${marker}-propagation`);
        let propagated;
        try {
            await captureBrowserErrors(() => {
                const host = document.createElement("div");
                host.id = "spacedeck-x4-resize-cleanup-probe";
                document.body.appendChild(host);
                window.addEventListener("resize", resizeProbe);
                throw expected;
            }, 2, 48);
        } catch (error) {
            propagated = error;
        }
        if (propagated !== expected) throw new Error("callback error was not propagated unchanged");
        if (resizeAdded !== 1 || resizeRemoved !== 1) {
            throw new Error(`render resize cleanup mismatch: added=${resizeAdded}, removed=${resizeRemoved}`);
        }
        const sameDescriptor = (actual, expected) => {
            if (!actual || !expected) return actual === expected;
            return Reflect.ownKeys(expected).every(key => Object.is(actual[key], expected[key]));
        };
        if (addDescriptor) Object.defineProperty(window, "addEventListener", addDescriptor);
        else delete window.addEventListener;
        if (removeDescriptor) Object.defineProperty(window, "removeEventListener", removeDescriptor);
        else delete window.removeEventListener;
        if (!sameDescriptor(Object.getOwnPropertyDescriptor(consoleObject, "error"), consoleDescriptor) ||
            !sameDescriptor(Object.getOwnPropertyDescriptor(window, "addEventListener"), addDescriptor) ||
            !sameDescriptor(Object.getOwnPropertyDescriptor(window, "removeEventListener"), removeDescriptor)) {
            throw new Error("browser error controls did not restore exact descriptors");
        }
        if (!testHarnessClean()) throw new Error("owned DOM or test font remained after cleanup");
        return "captured browser errors; bounded descriptions, resize cleanup, descriptors and propagation verified";
    } finally {
        if (consoleDescriptor) Object.defineProperty(consoleObject, "error", consoleDescriptor);
        else delete consoleObject.error;
        if (addDescriptor) Object.defineProperty(window, "addEventListener", addDescriptor);
        else delete window.addEventListener;
        if (removeDescriptor) Object.defineProperty(window, "removeEventListener", removeDescriptor);
        else delete window.removeEventListener;
    }
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = installTestFont)]
    async fn install_test_font(bytes: &[u8], family: &str) -> String;
    #[wasm_bindgen(js_name = checkBrowserErrorControls)]
    async fn check_browser_error_controls() -> String;
    #[wasm_bindgen(js_name = captureBrowserErrors)]
    async fn capture_browser_errors(callback: &JsValue, max_count: u32, max_chars: u32) -> String;
    #[wasm_bindgen(js_name = testHarnessClean)]
    fn test_harness_clean() -> bool;
    #[wasm_bindgen(js_name = exerciseServedShellShortcut)]
    async fn exercise_served_shell_shortcut(html: &str) -> String;
}

async fn capture_dom_batch(callback: impl FnMut() + 'static) {
    let report = install_test_font(TEST_FONT, TEST_FONT_FAMILY).await;
    let expected = format!(
        r#"{{"family":"{TEST_FONT_FAMILY}","status":"loaded","registered":true,"ready":true}}"#
    );
    let mut callback = callback;
    let callback = Closure::<dyn FnMut()>::new(move || {
        assert_eq!(report, expected, "test font registration/readiness");
        callback();
    });
    let report = capture_browser_errors(callback.as_ref(), 32, 512).await;
    assert!(
        test_harness_clean(),
        "browser cleanup left an owned DOM host or font"
    );
    assert_eq!(
        report, r#"{"errors":[]}"#,
        "browser reported an error during DOM render batch"
    );
}

const WIDTH: u16 = 110;
const HEIGHT: u16 = 20;
const HOST_STYLE: &str = "position:absolute;left:0;top:0;margin:0;padding:0;border:0;\
    box-sizing:content-box;overflow:hidden;font:14px \"SpacedeckRecordedSuccessDejaVuSansMono\",monospace;line-height:normal;";

/// Removes only this test's host, including during assertion unwinding.
struct DomHost(web_sys::Element);

impl DomHost {
    fn new(id: &str, columns: u16, rows: u16) -> Self {
        let document = web_sys::window().unwrap().document().unwrap();
        assert!(document.get_element_by_id(id).is_none());
        let element = document.create_element("div").unwrap();
        element.set_id(id);
        element.set_attribute("style", HOST_STYLE).unwrap();
        document.body().unwrap().append_child(&element).unwrap();
        let host = Self(element);

        // Match DomBackend's own cell probe. A fractional-cell margin avoids
        // CSS pixel rounding dropping the final column or row; the backend's
        // measured cell count is asserted before drawing.
        let pre = document.create_element("pre").unwrap();
        pre.set_attribute("style", "margin:0;padding:0;border:0;line-height:normal;")
            .unwrap();
        let span = document.create_element("span").unwrap();
        span.set_text_content(Some("█"));
        span.set_attribute("style", "display:inline-block;width:1ch;")
            .unwrap();
        pre.append_child(&span).unwrap();
        host.0.append_child(&pre).unwrap();
        let cell = span.get_bounding_client_rect();
        assert!(cell.width() > 0.0 && cell.height() > 0.0);
        let width = (f64::from(columns) + 0.25) * cell.width();
        let height = (f64::from(rows) + 0.25) * cell.height();
        pre.remove();
        host.0
            .set_attribute(
                "style",
                &format!("{HOST_STYLE}width:{width}px;height:{height}px;"),
            )
            .unwrap();
        host
    }

    fn rows(&self, height: u16) -> String {
        let grid = self.0.first_element_child().expect("rendered DOM grid");
        let mut row = grid.first_element_child();
        let mut rows = Vec::new();
        while let Some(element) = row {
            rows.push(element.text_content().expect("rendered row text"));
            row = element.next_element_sibling();
        }
        assert_eq!(rows.len(), usize::from(height));
        rows.join("\n")
    }
}

impl Drop for DomHost {
    fn drop(&mut self) {
        self.0.remove();
    }
}

fn render_dom(name: &str, app: &App) -> String {
    render_dom_sized(name, app, WIDTH, HEIGHT)
}

fn render_dom_sized(name: &str, app: &App, width: u16, height: u16) -> String {
    let id = format!("spacedeck-x4-{name}");
    let host = DomHost::new(&id, width, height);
    let rows = {
        let mut backend = DomBackend::new_by_id(&id).expect("create DomBackend");
        assert_eq!(
            backend.window_size().unwrap().columns_rows,
            Size::new(width, height),
            "fixed browser geometry for {name}"
        );
        let mut terminal = Terminal::with_options(
            backend,
            TerminalOptions {
                viewport: Viewport::Fixed(Rect::new(0, 0, width, height)),
            },
        )
        .unwrap();
        terminal
            .draw(|frame| spacedeck_tui::view::draw(frame, app))
            .unwrap();
        host.rows(height)
    }; // Drop the backend and its resize listener before removing the host.
    drop(host);
    assert!(
        web_sys::window()
            .unwrap()
            .document()
            .unwrap()
            .get_element_by_id(&id)
            .is_none()
    );
    rows
}

fn render_test_backend_sized(app: &App, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("create TestBackend");
    terminal
        .draw(|frame| spacedeck_tui::view::draw(frame, app))
        .expect("draw TestBackend");
    let buffer = terminal.backend().buffer();
    (0..height)
        .map(|y| {
            (0..width)
                .map(|x| buffer[(x, y)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[wasm_bindgen_test]
async fn browser_error_controls_are_bounded_and_restore_state() {
    assert_eq!(
        check_browser_error_controls().await,
        "captured browser errors; bounded descriptions, resize cleanup, descriptors and propagation verified"
    );
}

#[wasm_bindgen_test]
async fn browser_private_run_form_matches_native_masked_rows() {
    capture_dom_batch(move || {
        use spacedeck_tui::app::{Face, Input, InputKind, RunField, View};

        let mut app = App::new(Vec::new());
        app.face = Face::Browser;
        app.view = View::Run;
        "TOKEN='private-run-sentinel' MODE=fast".clone_into(&mut app.run_env);
        for width in [100, 50] {
            for editing in [false, true] {
                app.input = editing.then(|| Input {
                    kind: InputKind::Run(RunField::Env),
                    buffer: "TOKEN='private-edit-sentinel'".to_owned(),
                });
                let rows = render_dom_sized("private-run", &app, width, HEIGHT);
                assert_eq!(rows, plan_confirmation::native_rows(&app, width, HEIGHT));
                assert!(rows.contains("TOKEN=[redacted]"), "{rows}");
                assert!(!rows.contains("private-run-sentinel"), "{rows}");
                assert!(!rows.contains("private-edit-sentinel"), "{rows}");
                wasm_bindgen_test::console_log!(
                    "private Run {width}x{HEIGHT}, editing={editing}\n{rows}"
                );
            }
        }
    })
    .await;
}

#[wasm_bindgen_test]
async fn recorded_success_matches_native_jobs_detail_and_log_rows() {
    capture_dom_batch(move || {
        let apps = success_recording::apps();
        let native = success_recording::native_rows();
        for (name, app, expected) in [
            ("jobs", &apps.jobs, &native.jobs),
            ("detail", &apps.detail, &native.detail),
            ("stdout", &apps.logs, &native.logs),
            ("stderr", &apps.stderr, &native.stderr),
        ] {
            let rendered = render_dom(name, app);
            assert_eq!(&rendered, expected, "{name}: DOM differs from TestBackend");
            let marker = if name == "stderr" {
                "x4-stderr"
            } else {
                "x4-success"
            };
            assert!(
                rendered.contains(marker),
                "{name}: missing real answer\n{rendered}"
            );
        }
    })
    .await;
}

#[wasm_bindgen_test]
async fn sessions_and_config_dom_rows_match_test_backend() {
    capture_dom_batch(move || {
        use spacedeck::inventory::Theme;
        use spacedeck_tui::app::{Face, View};
        use spacedeck_tui::ops::{ConfigHostRow, SessionRow};

        let mut sessions = App::new(Vec::new());
        sessions.face = Face::Browser;
        sessions.theme = Theme::Mono;
        sessions.view = View::Sessions;
        sessions.absorb_sessions(vec![SessionRow {
            host: "edge".to_owned(),
            name: "main".to_owned(),
            backend: "zellij".to_owned(),
            exited: false,
        }]);

        let mut config = App::new(Vec::new());
        config.face = Face::Browser;
        config.theme = Theme::Mono;
        config.view = View::Config;
        config.config_hosts = vec![ConfigHostRow {
            name: "queue1".to_owned(),
            addr: "queue1.tail".to_owned(),
            tags: vec!["gpu".to_owned()],
            gpus: 1,
            slots: 1,
            no_exec: false,
            probe: None,
        }];

        for (name, app, marker) in [
            ("sessions", &sessions, "main"),
            ("config", &config, "queue1"),
        ] {
            let dom_rows = render_dom(name, app);
            assert_eq!(
                dom_rows,
                render_test_backend_sized(app, WIDTH, HEIGHT),
                "{name}: DOM differs from TestBackend"
            );
            assert!(
                dom_rows.contains(marker),
                "{name}: missing {marker}\n{dom_rows}"
            );
        }
    })
    .await;
}

#[wasm_bindgen_test]
async fn sync_confirmation_matches_native_rows_and_preserves_approval() {
    capture_dom_batch(move || {
        sync_confirmation::verify(|app| {
            let rows = render_dom("sync-confirmation", app);
            assert_eq!(rows, sync_confirmation::native_rows(app));
            rows
        });
    })
    .await;
}

#[wasm_bindgen_test]
async fn plan_confirmation_matches_native_rows_at_wide_and_narrow_sizes() {
    capture_dom_batch(move || {
        plan_confirmation::verify(|app, width, height| {
            let rows = render_dom_sized(&format!("plan-confirmation-{width}"), app, width, height);
            assert_eq!(
                rows,
                plan_confirmation::native_rows(app, width, height),
                "plan confirmation DOM differs from TestBackend at {width} columns"
            );
            rows
        });
    })
    .await;
}

#[wasm_bindgen_test]
async fn measured_fleet_support_matches_native_wide_and_narrow_rows() {
    capture_dom_batch(move || {
        fleet_capability::verify(|app, width, height| {
            let rows = render_dom_sized("fleet-capability", app, width, height);
            assert_eq!(rows, fleet_capability::native_rows(app, width, height));
            rows
        });
    })
    .await;
}

#[wasm_bindgen_test]
async fn selected_job_liveness_diagnostic_matches_native_wide_and_narrow_rows() {
    capture_dom_batch(move || {
        liveness_diagnostic::verify(|name, app, width, height| {
            let rows = render_dom_sized(&format!("liveness-{name}-{width}"), app, width, height);
            assert_eq!(
                rows,
                liveness_diagnostic::native_rows(app, width, height),
                "{name} at {width}: DOM differs from TestBackend"
            );
            rows
        });
    })
    .await;
}

#[wasm_bindgen_test]
async fn job_diagnostics_context_and_stderr_tail_match_native_rows() {
    capture_dom_batch(move || {
        job_diagnostics::verify(|name, app, width, height| {
            let rows = render_dom_sized(
                &format!("job-diagnostics-{name}-{width}"),
                app,
                width,
                height,
            );
            assert_eq!(
                rows,
                job_diagnostics::native_rows(app, width, height),
                "{name} at {width}: DOM differs from TestBackend"
            );
            rows
        });
    })
    .await;
}

#[wasm_bindgen_test]
async fn job_diagnostics_scroll_keys_reach_the_final_fact() {
    capture_dom_batch(move || {
        job_diagnostics::verify_key_scroll(|app, width, height| {
            let id = format!("job-diagnostics-scroll-{width}");
            render_dom_sized(&id, app, width, height)
        });
    })
    .await;
}

#[wasm_bindgen_test]
async fn gpu_memory_states_match_native_wide_and_narrow_rows() {
    capture_dom_batch(move || {
        gpu_memory::verify(|app, width, height| {
            let rows = render_dom_sized(&format!("gpu-memory-{width}"), app, width, height);
            assert_eq!(
                rows,
                gpu_memory::native_rows(app, width, height),
                "GPU memory DOM differs from TestBackend at {width} columns"
            );
            rows
        });
    })
    .await;
}

#[wasm_bindgen_test]
async fn host_detail_scroll_reaches_all_gpu_cards_like_native() {
    capture_dom_batch(move || {
        gpu_memory::verify_host_detail(|app, width, height| {
            let rows = render_dom_sized(&format!("gpu-memory-detail-{width}"), app, width, height);
            assert_eq!(
                rows,
                gpu_memory::native_rows(app, width, height),
                "GPU memory detail DOM differs from TestBackend at {width} columns"
            );
            rows
        });
    })
    .await;
}

#[wasm_bindgen_test]
async fn gpu_recovery_states_match_native_wide_and_narrow_rows() {
    capture_dom_batch(move || {
        gpu_recovery::verify(|app, width, height| {
            let rows = render_dom_sized(&format!("gpu-recovery-{width}"), app, width, height);
            assert_eq!(
                rows,
                gpu_recovery::native_rows(app, width, height),
                "GPU recovery DOM differs from TestBackend at {width} columns"
            );
            rows
        });
    })
    .await;
}

#[wasm_bindgen_test]
async fn gpu_recovery_card_reasons_scroll_like_native() {
    capture_dom_batch(move || {
        gpu_recovery::verify_host_detail(|app, width, height| {
            let rows =
                render_dom_sized(&format!("gpu-recovery-detail-{width}"), app, width, height);
            assert_eq!(
                rows,
                gpu_recovery::native_rows(app, width, height),
                "GPU recovery detail DOM differs from TestBackend at {width} columns"
            );
            rows
        });
    })
    .await;
}

#[wasm_bindgen_test]
async fn served_shell_alt_k_routes_through_the_production_dom_handler() {
    assert_eq!(
        exercise_served_shell_shortcut(SERVED_SHELL_HTML).await,
        "served-shell Alt+K, plain routing, field ownership, Escape and modifiers verified"
    );
}

#[wasm_bindgen_test]
async fn jobs_retention_warnings_match_test_backend_and_clear_when_refreshed() {
    capture_dom_batch(move || {
        use spacedeck::job::JobStatus;
        use spacedeck_tui::app::{Face, View};
        use spacedeck_tui::ops::{JobListing, JobRow, Listing};

        let mut app = App::new(Vec::new());
        app.face = Face::Browser;
        app.view = View::Jobs;
        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing {
                rows: vec![JobRow {
                    id: "sd-readable".to_owned(),
                    run_id: None,
                    host: "worker-1".to_owned(),
                    tag: None,
                    manifest: Some("sweep".to_owned()),
                    gang: None,
                    status: JobStatus::Running,
                    liveness_error: Some("process_group_liveness_unknown".to_owned()),
                }],
                unreachable: 2,
            },
            unreachable_hosts: Vec::new(),
            retention_warnings: vec!["retention-host".to_owned()],
        });
        "1 job(s), 1 active — 2 host(s) unreachable, not counted".clone_into(&mut app.status);

        for width in [110, 40] {
            let native = render_test_backend_sized(&app, width, HEIGHT);
            let rendered = render_dom_sized(&format!("jobs-retention-current-{width}"), &app, width, HEIGHT);
            assert_eq!(rendered, native, "current jobs retention DOM differs at {width} columns");
            let flat = rendered.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(
                flat.contains("retention warning: prune did not finish on retention-host"),
                "current warning missing at {width} columns:\n{rendered}"
            );
            assert!(rendered.contains("sd-readable"), "readable job missing:\n{rendered}");
            assert!(
                flat.contains("2 host(s) unreachable"),
                "unreachable count missing:\n{rendered}"
            );
            assert!(
                rendered.contains("process_group_liveness_unknown"),
                "liveness diagnostic missing:\n{rendered}"
            );
            wasm_bindgen_test::console_log!("jobs retention current {width}x{HEIGHT}\n{rendered}");
        }

        app.load_failed(View::Jobs, "jobs backend unavailable");
        for width in [110, 40] {
            let native = render_test_backend_sized(&app, width, HEIGHT);
            let rendered = render_dom_sized(&format!("jobs-retention-stale-{width}"), &app, width, HEIGHT);
            assert_eq!(rendered, native, "stale jobs retention DOM differs at {width} columns");
            let flat = rendered.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(
                flat.contains("retention warning (stale; last successful listing): prune did not finish on retention-host"),
                "stale warning missing at {width} columns:\n{rendered}"
            );
            assert!(rendered.contains("sd-readable"), "stale readable job missing:\n{rendered}");
            assert!(
                app.jobs_unreachable == 2,
                "failed refresh changed the retained unreachable count"
            );
            assert!(
                flat.contains("jobs backend unavailable"),
                "current read failure missing from stale frame:\n{rendered}"
            );
            assert!(
                rendered.contains("process_group_liveness_unknown"),
                "stale liveness diagnostic missing:\n{rendered}"
            );
            wasm_bindgen_test::console_log!("jobs retention stale {width}x{HEIGHT}\n{rendered}");
        }

        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing::complete(Vec::new()),
            unreachable_hosts: Vec::new(),
            retention_warnings: Vec::new(),
        });
        "jobs refreshed successfully".clone_into(&mut app.status);
        for width in [110, 40] {
            let native = render_test_backend_sized(&app, width, HEIGHT);
            let rendered = render_dom_sized(&format!("jobs-retention-cleared-{width}"), &app, width, HEIGHT);
            assert_eq!(rendered, native, "cleared jobs retention DOM differs at {width} columns");
            assert!(
                !rendered.contains("retention warning") && !rendered.contains("retention-host"),
                "successful empty-warning refresh retained the old warning:\n{rendered}"
            );
            wasm_bindgen_test::console_log!("jobs retention cleared {width}x{HEIGHT}\n{rendered}");
        }
    })
    .await;
}
