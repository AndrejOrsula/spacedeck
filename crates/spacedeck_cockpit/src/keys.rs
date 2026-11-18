//! Keyboard input: the browser key guard, the document listener and key translation.

use std::cell::Cell;
use std::rc::Rc;

use ratzilla::event::{KeyCode, KeyEvent};
use spacedeck_tui::Key;
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;

use crate::executor::EffectExecutor;
use web_sys::{Element, KeyboardEvent};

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
pub(super) fn install_key_guard() -> Result<(), wasm_bindgen::JsValue> {
    let Some(document) = web_sys::window().and_then(|window| window.document()) else {
        return Ok(());
    };
    let callback = Closure::wrap(Box::new(move |event: web_sys::Event| {
        let Some(key) = event.dyn_ref::<KeyboardEvent>() else {
            return;
        };
        let in_panel = event
            .target()
            .and_then(|target| target.dyn_into::<Element>().ok())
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

pub(super) fn install_document_key_listener(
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
        let Ok(event) = event.dyn_into::<KeyboardEvent>() else {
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

/// Maps a browser key event onto the cockpit's own small vocabulary.
///
/// Deliberately the same vocabulary the terminal build maps crossterm onto, so
/// the state machine cannot tell which target it is running on.
///
/// A Ctrl- or Alt-modified character maps to nothing, as in the terminal
/// build: a browser or OS chord (Ctrl-W, Alt-D) is not the bare letter's
/// action. Both modifiers together are kept, because that is how Windows
/// browsers report `AltGr`, which types `@`, `{` or `|` on many layouts.
pub(super) fn translate(event: &KeyEvent) -> Option<Key> {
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
