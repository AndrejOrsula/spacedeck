//! The browser cockpit's shell, as the router serves it (part 5).
//!
//! The page, the service worker, the manifest and its icons are the part of
//! the browser cockpit that no wasm test can see: they are served by this
//! crate and read by a browser before any Rust runs. What is pinned here is
//! what a usability review found broken in a real browser — an upgrade that
//! never reached an installed page, a phone that could not enter a token, a
//! manifest icon that was never raster — so that tidying the files cannot
//! quietly undo it.

#![cfg(feature = "http")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt as _;
use spacedeck::Inventory;
use spacedeck::audit::AuditLog;
use spacedeck::plan::PlanStore;
use spacedeck::ssh::SshTransport;
use spacedeck_server::{Spacedeck, http};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{fs, process};
use tower::ServiceExt as _;

const TOKEN: &str = "correct-horse-battery-staple";
static SERIAL: AtomicU64 = AtomicU64::new(0);

/// A deck with one host and every piece of state inside its own directory.
fn deck(name: &str) -> (Spacedeck, PathBuf) {
    let (config, inventory) = Inventory::from_toml("[hosts.h1]\naddr = \"h1.example\"\n").unwrap();
    let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-shell-{}-{name}-{serial}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    (
        Spacedeck::new(
            config,
            inventory,
            SshTransport::from_user_config("nobody".to_owned()),
            PlanStore::at(dir.clone()),
            Some(AuditLog::at(dir.join("audit.jsonl"))),
            None,
        ),
        dir,
    )
}

/// One public GET: status, headers and body.
async fn fetch(router: Router, path: &str) -> (StatusCode, HeaderMap, Vec<u8>) {
    fetch_request(
        router,
        Request::builder()
            .method("GET")
            .uri(path)
            .body(Body::empty())
            .unwrap(),
    )
    .await
}

async fn fetch_request(router: Router, request: Request<Body>) -> (StatusCode, HeaderMap, Vec<u8>) {
    let response = router.oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, headers, bytes.to_vec())
}

async fn fetch_with_validator(
    router: Router,
    method: &str,
    path: &str,
    validator: &str,
) -> (StatusCode, HeaderMap, Vec<u8>) {
    fetch_request(
        router,
        Request::builder()
            .method(method)
            .uri(path)
            .header("If-None-Match", validator)
            .body(Body::empty())
            .unwrap(),
    )
    .await
}

async fn page() -> String {
    let (deck, dir) = deck("page");
    let (status, _, body) = fetch(http::router(deck, TOKEN.to_owned()), "/").await;
    let _ = fs::remove_dir_all(dir);
    assert_eq!(status, StatusCode::OK);
    String::from_utf8(body).unwrap()
}

#[tokio::test]
async fn every_shell_and_bundle_file_is_revalidated_so_an_upgrade_reaches_the_page() {
    // Without a validator policy a browser reuses the page and the bundle on
    // heuristic freshness, and a new binary could pair an old page with a new
    // bundle — two files that share element ids and event names.
    let (deck, dir) = deck("no-cache");
    fs::write(dir.join("cockpit.js"), "export default async () => {};").unwrap();
    fs::write(dir.join("cockpit_bg.wasm"), b"\0asm\x01\0\0\0").unwrap();
    let app = http::router_with_cockpit(deck, TOKEN.to_owned(), Some(dir.clone()));
    for path in [
        "/",
        "/index.html",
        "/sw.js",
        "/manifest.webmanifest",
        "/cockpit.js",
        "/cockpit_bg.wasm",
    ] {
        let (status, headers, _) = fetch(app.clone(), path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(
            headers
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-cache"),
            "{path}"
        );
        assert!(headers.get("etag").is_some(), "{path}");
    }
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn compiled_shell_etags_follow_http_conditional_request_rules() {
    let (deck, dir) = deck("shell-etag");
    let app = http::router(deck, TOKEN.to_owned());
    let (status, headers, body) = fetch(app.clone(), "/").await;
    assert_eq!(status, StatusCode::OK);
    let etag = headers
        .get("etag")
        .and_then(|value| value.to_str().ok())
        .expect("compiled shell has an ETag")
        .to_owned();
    assert!(etag.starts_with('"') && etag.ends_with('"'), "{etag}");
    assert_eq!(headers.get("cache-control").unwrap(), "no-cache");

    for validator in [
        etag.clone(),
        format!("W/{etag}"),
        format!("\"different\", {etag}"),
        "*".to_owned(),
    ] {
        let (status, headers, body) =
            fetch_with_validator(app.clone(), "GET", "/", &validator).await;
        assert_eq!(status, StatusCode::NOT_MODIFIED, "{validator}");
        assert!(body.is_empty(), "{validator}");
        assert_eq!(headers.get("etag").unwrap().to_str().unwrap(), etag);
        assert_eq!(headers.get("cache-control").unwrap(), "no-cache");
    }

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/")
                .header("If-None-Match", "\"different\"")
                .header("If-None-Match", &etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert!(
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );

    let (status, headers, changed_body) =
        fetch_with_validator(app.clone(), "GET", "/", "\"different\"").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(changed_body, body);
    assert_eq!(headers.get("etag").unwrap().to_str().unwrap(), etag);

    let (status, headers, body) = fetch_with_validator(app.clone(), "HEAD", "/", &etag).await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    assert!(body.is_empty());
    assert_eq!(headers.get("etag").unwrap().to_str().unwrap(), etag);

    // Conditional headers cannot turn an API request into a public shell read.
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet")
                .header("If-None-Match", &etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn disk_bundle_etags_change_with_the_file_and_keep_conditional_headers() {
    let (deck, dir) = deck("disk-etag");
    fs::write(dir.join("cockpit.js"), "old bundle").unwrap();
    let app = http::router_with_cockpit(deck, TOKEN.to_owned(), Some(dir.clone()));
    let (status, headers, _body) = fetch(app.clone(), "/cockpit.js").await;
    assert_eq!(status, StatusCode::OK);
    let etag = headers
        .get("etag")
        .and_then(|value| value.to_str().ok())
        .expect("disk bundle has an ETag")
        .to_owned();
    assert_eq!(headers.get("cache-control").unwrap(), "no-cache");

    let (status, headers, unchanged) =
        fetch_with_validator(app.clone(), "GET", "/cockpit.js", &format!("W/{etag}")).await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    assert!(unchanged.is_empty());
    assert_eq!(headers.get("etag").unwrap().to_str().unwrap(), etag);

    fs::write(dir.join("cockpit.js"), "new bundle bytes").unwrap();
    let (status, headers, changed) =
        fetch_with_validator(app.clone(), "GET", "/cockpit.js", &etag).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(changed, b"new bundle bytes");
    assert_ne!(headers.get("etag").unwrap().to_str().unwrap(), etag);
    assert_eq!(headers.get("cache-control").unwrap(), "no-cache");

    let (status, _, body) = fetch_with_validator(app, "HEAD", "/cockpit.js", "*").await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    assert!(body.is_empty());
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn the_service_worker_cache_name_changes_with_the_build_and_pages_come_from_the_network() {
    let (deck, dir) = deck("sw");
    let (status, _, body) = fetch(http::router(deck, TOKEN.to_owned()), "/sw.js").await;
    let _ = fs::remove_dir_all(dir);
    assert_eq!(status, StatusCode::OK);
    let source = String::from_utf8(body).unwrap();
    // A constant name meant the worker's bytes never changed when the page
    // did, so the browser never installed a new worker and kept serving the
    // cached page after an upgrade.
    // The build follows the scope's prefix (see
    // `the_worker_keeps_another_scopes_shell_on_activate`).
    let prefix = format!(
        "const SHELL = SHELL_PREFIX + '{}-",
        env!("CARGO_PKG_VERSION")
    );
    let start = source
        .find(&prefix)
        .unwrap_or_else(|| panic!("no versioned cache name: {source}"));
    let rest = &source[start + prefix.len()..];
    // The digest is of the files served, in the order the server hashes them,
    // and a one-byte change to any of them is a different name.
    let files: [&[u8]; 9] = [
        include_bytes!("../assets/index.html"),
        include_bytes!("../assets/index.html"),
        include_bytes!("../assets/manifest.webmanifest"),
        include_bytes!("../assets/icon.svg"),
        include_bytes!("../assets/icon-192.png"),
        include_bytes!("../assets/icon-512.png"),
        include_bytes!("../assets/icon-maskable-512.png"),
        include_bytes!("../assets/apple-touch-icon.png"),
        include_bytes!("../assets/sw.js"),
    ];
    let digest = http::shell_digest(&files);
    assert!(rest.starts_with(&format!("{digest:016x}'")), "{rest}");
    let mut edited = include_bytes!("../assets/index.html").to_vec();
    edited.push(b' ');
    let mut changed = files;
    changed[0] = &edited;
    assert_ne!(http::shell_digest(&changed), digest);
    let digest: String = rest.chars().take_while(char::is_ascii_hexdigit).collect();
    assert_eq!(
        digest.len(),
        16,
        "a shell digest follows the version: {rest}"
    );
    assert!(rest[16..].starts_with('\''), "{rest}");
    assert!(!source.contains("__SPACEDECK_SHELL_BUILD__"), "{source}");
    // Network first: the cache answers only when the network did not.
    assert!(
        source.contains("fetch(event.request)") && source.contains(".catch(() =>"),
        "{source}"
    );
    assert!(
        !source.contains("hit || fetch(event.request)"),
        "cache-first is what kept an upgraded page from loading: {source}"
    );
}

#[tokio::test]
async fn the_page_offers_a_token_field_and_hides_controls_until_the_bundle_runs() {
    let page = page().await;
    for marker in [
        "id=\"token-form\"",
        "id=\"token-input\"",
        "type=\"password\"",
        "Use token",
        "spacedeck.pending-token",
    ] {
        assert!(page.contains(marker), "missing {marker}");
    }
    // A control box shown when no bundle loaded controls nothing.
    assert!(
        page.contains("<details id=\"browser-controls\" hidden>"),
        "browser controls are shown before the bundle runs"
    );
}

#[tokio::test]
async fn the_page_without_a_bundle_says_how_to_serve_one() {
    let page = page().await;
    assert!(page.contains("The cockpit needs JavaScript."), "{page}");
    assert!(page.contains("textContent = 'Loading cockpit…'"), "{page}");
    assert!(page.contains("aria-live=\"polite\""), "{page}");
    assert!(page.contains("id=\"fallback-help\" hidden"), "{page}");
    assert!(page.contains("Cockpit failed to load."), "{page}");
    assert!(page.contains("help.hidden = false"), "{page}");
    for guidance in [
        "Check the browser console.",
        "spacedeck serve --cockpit ./cockpit",
        "cargo dev build-cockpit",
    ] {
        assert!(page.contains(guidance), "missing {guidance}");
    }
    assert!(
        page.contains("Could not pass the token safely. Allow browser storage, or open this page once with ?token=…."),
        "storage refusal has a one-time URL alternative"
    );
    assert!(
        page.contains("console.error"),
        "an import failure is logged"
    );
}

#[tokio::test]
async fn the_keypad_reaches_tab_backspace_and_the_soft_keyboard() {
    let page = page().await;
    for key in ["['Tab',", "['Backspace',", "'softkey'"] {
        assert!(page.contains(key), "keypad lacks {key}");
    }
}

#[tokio::test]
async fn the_terminal_grid_keeps_a_dark_surface_and_eink_draws_black_on_white() {
    let page = page().await;
    // A light page scheme used to turn the page light under a terminal that
    // draws white text with no cell background.
    assert!(page.contains("#cockpit {"), "{page}");
    assert!(page.contains("background: #101014"), "{page}");
    assert!(
        page.contains(":root[data-theme=\"eink\"] #cockpit span"),
        "e-ink must recolour the grid cells, not only the page"
    );
}

#[tokio::test]
async fn every_manifest_icon_is_served_with_its_declared_type() {
    let (deck, dir) = deck("icons");
    let app = http::router(deck, TOKEN.to_owned());
    let (_, _, manifest) = fetch(app.clone(), "/manifest.webmanifest").await;
    let manifest: serde_json::Value = serde_json::from_slice(&manifest).unwrap();
    let icons = manifest["icons"].as_array().unwrap();
    assert!(
        icons
            .iter()
            .any(|icon| icon["type"] == "image/png" && icon["sizes"] == "512x512"),
        "{manifest}"
    );
    for icon in icons {
        // `any maskable` in one entry crops the same art both ways.
        let purpose = icon["purpose"].as_str().unwrap_or("any");
        assert!(!purpose.contains(' '), "{icon}");
        let src = icon["src"].as_str().unwrap();
        let (status, headers, body) = fetch(app.clone(), &format!("/{src}")).await;
        assert_eq!(status, StatusCode::OK, "{src}");
        assert_eq!(
            headers.get("content-type").and_then(|v| v.to_str().ok()),
            icon["type"].as_str(),
            "{src}"
        );
        if icon["type"] == "image/png" {
            assert!(body.starts_with(b"\x89PNG\r\n\x1a\n"), "{src}");
        }
    }
    // iOS reads neither the manifest icons nor an SVG for its home screen.
    let (status, headers, body) = fetch(app, "/apple-touch-icon.png").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get("content-type").and_then(|v| v.to_str().ok()),
        Some("image/png")
    );
    assert!(body.starts_with(b"\x89PNG"));
    assert!(page().await.contains("rel=\"apple-touch-icon\""));
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn the_page_refuses_to_be_framed() {
    // A page the operator visits could frame the cockpit, where the stored
    // token applies, and tap-jack the keypad's `y` on a pending confirmation.
    let (deck, dir) = deck("frame");
    let app = http::router(deck, TOKEN.to_owned());
    for path in ["/", "/index.html"] {
        let (_, headers, _) = fetch(app.clone(), path).await;
        assert_eq!(
            headers
                .get("content-security-policy")
                .and_then(|v| v.to_str().ok()),
            Some("frame-ancestors 'none'"),
            "{path}"
        );
        assert_eq!(
            headers.get("x-frame-options").and_then(|v| v.to_str().ok()),
            Some("DENY"),
            "{path}"
        );
    }
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn the_worker_keeps_the_bundle_from_install_and_rides_out_a_proxy_5xx() {
    let (deck, dir) = deck("sw-offline");
    let (_, _, body) = fetch(http::router(deck, TOKEN.to_owned()), "/sw.js").await;
    let _ = fs::remove_dir_all(dir);
    let source = String::from_utf8(body).unwrap();
    // Installed with the bundle, best effort (a server without `--cockpit` has
    // none), so the first offline open is the cockpit and not the fallback.
    assert!(source.contains("BUNDLE_FILES"), "{source}");
    assert!(source.contains("Promise.allSettled"), "{source}");
    // The cache write is held open until it lands.
    assert!(source.contains("event.waitUntil(stored)"), "{source}");
    // A reverse proxy answering 502/503/504 for a stopped spacedeck is
    // "offline" for the page, not an answer to show.
    assert!(source.contains("response.status >= 500"), "{source}");
}

#[tokio::test]
async fn the_worker_clears_only_its_own_older_shells_on_activate() {
    let (deck, dir) = deck("sw-activate");
    let (_, _, body) = fetch(http::router(deck, TOKEN.to_owned()), "/sw.js").await;
    let _ = fs::remove_dir_all(dir);
    let source = String::from_utf8(body).unwrap();
    // Cache Storage is per origin, not per worker: a cockpit behind a shared
    // origin (`tailscale serve`, a reverse proxy path) that deleted every key
    // but its own erased other applications' offline caches.
    let activate = source
        .split("addEventListener('activate'")
        .nth(1)
        .and_then(|rest| rest.split("addEventListener('fetch'").next())
        .unwrap_or_else(|| panic!("no activate handler: {source}"));
    assert!(
        !activate.contains("keys.filter((key) => key !== SHELL)"),
        "every other cache was deleted: {activate}"
    );
    assert!(
        activate.contains("key.startsWith(SHELL_PREFIX) && key !== SHELL"),
        "only this scope's older shells are dropped: {activate}"
    );
    // Pre-scope shells are matched by their exact historical names; a bare
    // prefix test would drop another cockpit's scoped shell, or another
    // application's cache that shares the prefix.
    assert!(
        activate.contains("LEGACY_SHELL.test(key)"),
        "pre-scope shells are not dropped by exact name: {activate}"
    );
    assert!(
        !activate.contains("'spacedeck-shell-'"),
        "an origin-wide prefix drops another cockpit's shell: {activate}"
    );
    assert!(
        source.contains(
            r"const LEGACY_SHELL = /^spacedeck-shell-(v1|\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?-[0-9a-f]{16})$/;"
        ),
        "{source}"
    );
}

/// `encodeURIComponent`, as the worker applies it to its registration scope.
fn encode_uri_component(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
            out.push(char::from(byte));
        } else {
            write!(out, "%{byte:02X}").unwrap();
        }
    }
    out
}

/// The worker's `LEGACY_SHELL` pattern: `spacedeck-shell-v1`, or
/// `spacedeck-shell-<semver>-<16 lowercase hex>`.
fn legacy_shell(key: &str) -> bool {
    let Some(rest) = key.strip_prefix("spacedeck-shell-") else {
        return false;
    };
    if rest == "v1" {
        return true;
    }
    let Some((version, digest)) = rest.rsplit_once('-') else {
        return false;
    };
    let semver_char = |c: char| c.is_ascii_alphanumeric() || ".-+".contains(c);
    let core = version.split(['-', '+']).next().unwrap_or_default();
    digest.len() == 16
        && digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && core.split('.').count() == 3
        && core
            .split('.')
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
        && version.chars().all(semver_char)
}

/// The cache-name prefix the worker derives for one registration scope.
fn shell_prefix(scope: &str) -> String {
    format!(
        "spacedeck-shell-{}-",
        encode_uri_component(scope).replace('-', "%2D")
    )
}

#[tokio::test]
async fn the_worker_keeps_another_scopes_shell_on_activate() {
    let (deck, dir) = deck("sw-scope");
    let (_, _, body) = fetch(http::router(deck, TOKEN.to_owned()), "/sw.js").await;
    let _ = fs::remove_dir_all(dir);
    let source = String::from_utf8(body).unwrap();
    // Two cockpits under different paths of one origin (`/deck/` and `/ops/`
    // behind one `tailscale serve`) share Cache Storage. With one origin-wide
    // `spacedeck-shell-` prefix, each activation deleted the other's shell and
    // the other cockpit no longer opened offline. The name is scoped to the
    // worker's registration, and activation drops only that scope's keys.
    assert!(
        source.contains(
            "const SHELL_SCOPE = encodeURIComponent(self.registration.scope).replace(/-/g, '%2D');"
        ),
        "the cache name is not derived from the registration scope: {source}"
    );
    assert!(
        source.contains("const SHELL_PREFIX = `spacedeck-shell-${SHELL_SCOPE}-`;"),
        "{source}"
    );
    // The scope's encoding carries no `-`, so the `-` after it ends the scope:
    // one scope's prefix never begins another scope's key, even when one path
    // is a prefix of the other or starts with a `-`.
    let build = format!("{}-0123456789abcdef", env!("CARGO_PKG_VERSION"));
    let scopes = [
        "https://h.example/",
        "https://h.example/deck/",
        "https://h.example/deck/-x/",
        "https://h.example/deck-x/",
        "https://h.example/ops/",
        "http://h.example/deck/",
    ];
    for own in scopes {
        let prefix = shell_prefix(own);
        let shell = format!("{prefix}{build}");
        let stale = format!("{prefix}0.0.0-fedcba9876543210");
        // What the activate filter drops: this scope's older shell, and any
        // shell named before scoping.
        let dropped = |key: &str| (key.starts_with(&prefix) && key != shell) || legacy_shell(key);
        assert!(dropped(&stale), "{own}: an older own shell is kept");
        assert!(!dropped(&shell), "{own}: the current shell is dropped");
        for other in scopes.iter().filter(|other| **other != own) {
            let theirs = format!("{}{build}", shell_prefix(other));
            assert!(!dropped(&theirs), "{own} drops {other}'s shell");
        }
        // Another application's cache is never this worker's to delete. A
        // pre-scope shell has no current owner, and would otherwise stay on
        // every device that ever installed the cockpit.
        assert!(!dropped("other-app-cache"));
        assert!(!dropped("spacedeck-shell-of-another-app"), "{own}");
        assert!(dropped(&format!("spacedeck-shell-{build}")), "{own}");
        assert!(dropped("spacedeck-shell-v1"), "{own}");
    }
}

#[tokio::test]
async fn the_page_moves_a_url_token_out_of_the_address_bar_before_the_bundle_loads() {
    let page = page().await;
    let strip = page
        .find("history.replaceState")
        .expect("the inline script strips ?token=");
    let import = page.find("import('./cockpit.js')").unwrap();
    assert!(
        strip < import,
        "the token must leave the URL even when the bundle fails"
    );
    assert!(
        page.contains("data-spacedeck-pending-token") || page.contains("spacedeckPendingToken")
    );
    // The typed hand-off does not outlive the load that reads it.
    let consumed = page
        .find("sessionStorage.removeItem('spacedeck.pending-token')")
        .expect("the pending token is consumed by the page");
    assert!(consumed < import);
}

#[tokio::test]
async fn low_contrast_terminal_colours_are_lifted_on_the_dark_grid() {
    let page = page().await;
    // ratzilla draws `Color::Red` as #800000 and `Color::Cyan` as #008080:
    // 1.7:1 and 4.0:1 on #101014.
    for colour in [
        "rgb(128, 0, 0)",
        "rgb(0, 128, 128)",
        "rgb(0, 128, 0)",
        "rgb(0, 0, 128)",
    ] {
        assert!(
            page.contains(&format!("#cockpit span[style^=\"color: {colour};\"]")),
            "no override for {colour}"
        );
    }
}

#[tokio::test]
async fn keys_inside_the_panel_stay_there_only_for_its_fields() {
    let page = page().await;
    assert!(
        !page.contains("controls.addEventListener('keydown', (event) => event.stopPropagation())"),
        "the whole panel, summary included, swallowed the cockpit's keys"
    );
    assert!(
        page.contains("closest('input, textarea, select, button')"),
        "{page}"
    );
}

#[tokio::test]
async fn the_panel_summary_keeps_its_own_keys_and_alt_k_reaches_the_token_field() {
    let page = page().await;
    // Enter or Space on a focused summary opens the panel; Tab walks the page.
    // Neither may also act on the cockpit's selection or view.
    assert!(page.contains("closest('summary')"), "{page}");
    assert!(
        page.contains("['Tab', 'Enter', ' '].includes(event.key)"),
        "{page}"
    );
    // A keyboard reaches the token field from the grid and is told how.
    assert!(page.contains(r#"aria-keyshortcuts="Alt+K""#), "{page}");
    assert!(page.contains("<kbd>Alt+K</kbd>"), "{page}");
    assert!(page.contains("event.code !== 'KeyK'"), "{page}");
    assert!(page.contains("tokenInput.focus()"), "{page}");
    // And leaves the panel again with Esc — from anywhere in it, the summary
    // included, and without the cockpit also reading that Esc (it closed a
    // submit modal and wiped the manifest text).
    let guard = page
        .split("controls.addEventListener('keydown'")
        .nth(1)
        .expect("the panel's key guard");
    let escape = guard
        .find("if (event.key === 'Escape') {")
        .expect("an Esc branch");
    let field = guard
        .find("closest('input, textarea, select, button')")
        .expect("the field check");
    assert!(
        escape < field,
        "Esc must be handled before the field/summary test"
    );
    let branch = &guard[escape..field];
    assert!(branch.contains("event.stopPropagation()"), "{branch}");
    assert!(branch.contains("controls.open = false"), "{branch}");
    assert!(
        branch.contains("getElementById('cockpit_ratzilla_grid')"),
        "{branch}"
    );
}
