//! The page itself: its query string, theme, credentials, storage and watch identity.

#[cfg(target_arch = "wasm32")]
use super::WATCH_CONTROL_ATTRIBUTE;
use super::{PENDING_TOKEN_ATTRIBUTE, TOKEN_KEY};

/// The value a query string gives for `key`, if it gives one.
///
/// Small enough to be obvious and separate enough to be tested: a browser test
/// cannot set the page's query string, so the parsing lives here and the two
/// callers below only supply `location.search`.
pub(super) fn query_value<'a>(search: &'a str, key: &str) -> Option<&'a str> {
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
pub(super) fn without_token(search: &str) -> String {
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

/// Whether the page was asked for the e-ink mode.
///
/// `?theme=eink`, remembered in `localStorage` afterwards — an e-reader is a
/// device you come back to, and typing a query parameter on one is unpleasant
/// enough to be worth doing once. `?theme=` with anything else clears it, so
/// the setting is reversible from the same place it was set.
pub(super) fn eink_requested() -> bool {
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
pub(super) const THEME_KEY: &str = "spacedeck.theme";

/// The API's base URL and the bearer token, with where the token came from.
pub(super) struct PageCredentials {
    pub(super) base: String,
    pub(super) token: String,
    /// Typed or taken from the URL on this load, and not yet accepted by the
    /// server — so not yet in `localStorage`.
    pub(super) unsaved: bool,
    /// The token `localStorage` holds, which an unsaved one may shadow.
    pub(super) saved: String,
}

/// The API's base URL, and the bearer token to use with it.
///
/// A `?token=` parameter wins, then a token the page's field handed over for
/// this load, then the one kept in `localStorage`. A URL token is *removed from
/// the URL* at once: an address bar is not a secret store, and what is in it
/// reaches history, screenshots and the referrer of the next link followed.
/// Neither a URL token nor a typed one is stored here; the executor stores it
/// after the server's first successful answer.
pub(super) fn page_credentials() -> PageCredentials {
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
            Some(&format!(
                "{pathname}{kept}{}",
                location.hash().unwrap_or_default()
            )),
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
pub(super) fn api_base(origin: &str, pathname: &str) -> String {
    let directory = pathname.rfind('/').map_or("", |slash| &pathname[..slash]);
    format!("{origin}{directory}")
}

/// Decodes the percent escapes a browser leaves in `location.search`.
///
/// Tokens are opaque values, so `+` remains `+`; it is not a space unless the
/// caller explicitly percent-encoded it as `%20`. Malformed escapes and
/// invalid UTF-8 stay encoded rather than being replaced with a different
/// credential.
pub(super) fn decode_query_component(value: &str) -> String {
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
pub(super) fn browser_storage_problem() -> Option<&'static str> {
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
pub(super) fn browser_watch_control_id() -> Result<spacedeck_tui::ops::WatchControlId, String> {
    let value = web_sys::window()
        .and_then(|window| window.document())
        .and_then(|document| document.document_element())
        .and_then(|root| root.get_attribute(WATCH_CONTROL_ATTRIBUTE))
        .ok_or_else(|| "browser watch identity is unavailable".to_owned())?;
    spacedeck_tui::ops::WatchControlId::new(value).map_err(|error| error.to_string())
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) fn browser_watch_control_id() -> Result<spacedeck_tui::ops::WatchControlId, String> {
    Err("browser watch identity is unavailable".to_owned())
}
