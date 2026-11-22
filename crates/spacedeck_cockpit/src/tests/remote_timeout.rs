//! Browser transport timeout regressions for the real `HttpOps` adapter.

use futures::channel::oneshot;
use std::cell::RefCell;
use std::rc::Rc;
use wasm_bindgen::JsValue;
use wasm_bindgen::closure::Closure;
use wasm_bindgen::prelude::wasm_bindgen;
use wasm_bindgen_test::wasm_bindgen_test;

use crate::{create_ops, execute};

#[wasm_bindgen(inline_js = r#"
    export function installPendingFetch(mode) {
        const original = globalThis.fetch;
        const state = { calls: 0, aborts: 0, mode };
        globalThis.fetch = request => {
            if (state.mode === "profiles") {
                if (request.url !== "http://profiles.test/api/v1/sync") {
                    return original.call(globalThis, request);
                }
                state.calls += 1;
                const response = new Response(JSON.stringify({
                    results: [{ name: "fixture-profile", direction: "push", host_set: "@all" }],
                }), {
                    headers: { "content-type": "application/json" },
                });
                Object.defineProperty(response, "url", { value: request.url });
                return Promise.resolve(response);
            }
            state.calls += 1;
            if (state.mode === "fetch") {
                return new Promise((_resolve, reject) => {
                    state.cancel = () => reject(new DOMException("released after test deadline", "AbortError"));
                    request.signal.addEventListener("abort", () => {
                        state.aborts += 1;
                        reject(new DOMException("aborted by test", "AbortError"));
                    }, { once: true });
                });
            }

            const body = new ReadableStream({
                start(controller) {
                    state.cancel = () => controller.error(new DOMException("released after test deadline", "AbortError"));
                    request.signal.addEventListener("abort", () => {
                        state.aborts += 1;
                        controller.error(new DOMException("body aborted by test", "AbortError"));
                    }, { once: true });
                },
            });
            const response = new Response(body, {
                status: 200,
                headers: { "content-type": "application/json" },
            });
            // Synthetic Response objects have an empty URL. Reqwest reads the
            // response URL while constructing its response, so give this
            // native Response the request URL as an own property.
            Object.defineProperty(response, "url", { value: request.url });
            return Promise.resolve(response);
        };
        return { original, state };
    }

    export function restoreFetch(override) {
        globalThis.fetch = override.original;
    }

    export function fetchCalls(override) {
        return override.state.calls;
    }

    export function fetchAborts(override) {
        return override.state.aborts;
    }

    export function releasePendingFetch(override) {
        override.state.cancel?.();
    }

    export function setTestDeadline(callback, milliseconds) {
        return setTimeout(callback, milliseconds);
    }

    export function clearTestDeadline(timer) {
        clearTimeout(timer);
    }
"#)]
extern "C" {
    #[wasm_bindgen(js_name = installPendingFetch)]
    fn install_pending_fetch(mode: &str) -> JsValue;
    #[wasm_bindgen(js_name = restoreFetch)]
    fn restore_fetch(override_state: &JsValue);
    #[wasm_bindgen(js_name = fetchCalls)]
    fn fetch_calls(override_state: &JsValue) -> u32;
    #[wasm_bindgen(js_name = fetchAborts)]
    fn fetch_aborts(override_state: &JsValue) -> u32;
    #[wasm_bindgen(js_name = releasePendingFetch)]
    fn release_pending_fetch(override_state: &JsValue);
    #[wasm_bindgen(js_name = setTestDeadline)]
    fn set_test_deadline(callback: &JsValue, milliseconds: u32) -> JsValue;
    #[wasm_bindgen(js_name = clearTestDeadline)]
    fn clear_test_deadline(timer: &JsValue);
}

struct FetchOverride(JsValue);

impl FetchOverride {
    fn install(mode: &str) -> Self {
        Self(install_pending_fetch(mode))
    }

    fn assert_one_abort(&self) {
        assert_eq!(fetch_calls(&self.0), 1, "one real fetch call");
        assert_eq!(fetch_aborts(&self.0), 1, "AbortSignal fired once");
    }
}

impl Drop for FetchOverride {
    fn drop(&mut self) {
        restore_fetch(&self.0);
    }
}

async fn assert_http_ops_timeout(mode: &str) {
    use std::time::Duration;

    use spacedeck_tui::ops::OpsErrorKind;
    use spacedeck_tui::{FleetOps as _, HttpOps};

    let override_state = FetchOverride::install(mode);
    let ops = HttpOps::try_new("http://timeout.test", "test-token")
        .expect("valid base URL")
        .with_request_timeout(Duration::from_millis(100))
        .expect("short per-request timeout");
    let (sender, receiver) = oneshot::channel();
    let sender = Rc::new(RefCell::new(Some(sender)));
    let timeout_sender = Rc::clone(&sender);
    let timeout_override = override_state.0.clone();
    let callback = Closure::<dyn FnMut()>::new(move || {
        release_pending_fetch(&timeout_override);
        if let Some(sender) = timeout_sender.borrow_mut().take() {
            let _ = sender.send(Err("the external one-second deadline expired".to_owned()));
        }
    });
    let timer = set_test_deadline(callback.as_ref(), 1_000);
    wasm_bindgen_futures::spawn_local(async move {
        let error = ops.fleet().await.expect_err("pending fetch must time out");
        let result = if error.kind != OpsErrorKind::Transport || error.retryable {
            Err(format!(
                "timeout must be a non-retryable transport failure: {error:?}"
            ))
        } else {
            Ok(())
        };
        if let Some(sender) = sender.borrow_mut().take() {
            let _ = sender.send(result);
        }
    });

    // Baseline WASM ignores the timeout and never settles. Race it externally
    // so the red test fails in one second instead of consuming the browser
    // suite's global timeout.
    let result = receiver.await.expect("request or deadline completes");
    clear_test_deadline(&timer);
    drop(callback);
    result.unwrap_or_else(|error| panic!("real HttpOps call did not time out: {error}"));
    override_state.assert_one_abort();
}

#[wasm_bindgen_test]
async fn http_ops_request_timeout_aborts_fetch_and_streamed_response_body() {
    assert_http_ops_timeout("fetch").await;
    assert_http_ops_timeout("body").await;
}

#[wasm_bindgen_test]
async fn loading_browser_profiles_applies_the_server_rows_and_releases_the_request() {
    use spacedeck_tui::HttpOps;

    let override_state = FetchOverride::install("profiles");
    let (app, runtime) = super::tokenless_runtime();
    let base = "http://profiles.test";
    let token = "test-token";
    let http = HttpOps::try_new(base, token).expect("fixture base URL");
    runtime.replace_source(create_ops(base, token).expect("fixture data source"));
    let completion = runtime.watch_test_completion();
    runtime.load_profiles(http);
    execute::browser_timeout(completion, 2_000)
        .await
        .expect("profiles request finishes before deadline")
        .expect("profiles response was applied");

    assert_eq!(fetch_calls(&override_state.0), 1);
    let app = app.borrow();
    let [profile] = app.profiles.as_slice() else {
        panic!("expected one server profile, got {}", app.profiles.len());
    };
    assert_eq!(profile.name, "fixture-profile");
    assert_eq!(profile.direction, "push");
    assert_eq!(profile.host_set, "@all");
    assert!(!app.requests_busy());
    assert!(runtime.book.borrow().active.is_empty());
}

#[wasm_bindgen_test]
fn request_timeout_stays_within_browser_timer_range() {
    use std::time::Duration;

    use spacedeck_tui::HttpOps;

    let max = i32::MAX as u64;
    assert!(
        HttpOps::try_new("http://timeout.test", "test-token")
            .expect("valid base URL")
            .with_request_timeout(Duration::from_millis(max))
            .is_ok(),
        "the largest browser timer timeout is supported"
    );
    assert!(
        HttpOps::try_new("http://timeout.test", "test-token")
            .expect("valid base URL")
            .with_request_timeout(Duration::from_millis(max + 1))
            .is_err()
    );
}
