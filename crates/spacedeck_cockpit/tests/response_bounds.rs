//! In the browser: the cockpit's HTTP client refuses an oversized
//! response while it is still arriving, and reads a maximal valid run answer
//! whole. The native client's regressions are in `spacedeck_tui`'s
//! `remote` tests; these drive the same reader through the browser's `fetch`.

#![cfg(target_arch = "wasm32")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use futures::future;
use futures::future::Either;
use spacedeck::contract;
use spacedeck::contract::{Envelope, HostResult};
use spacedeck_tui::ops::OpsError;
use spacedeck_tui::{FleetOps as _, HttpOps, RunAnswer, remote};
use wasm_bindgen::prelude::wasm_bindgen;
use wasm_bindgen_test::wasm_bindgen_test;

wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

#[wasm_bindgen(inline_js = r#"
let installed = false;
let original = undefined;
let state = null;

// Replaces `fetch` for one test. The capabilities route answers `capabilities`;
// every other request gets `body` as a pull-driven stream: one `chunkBytes`
// chunk is sent each time the reader asks for more, so `sent` counts exactly
// what the reader consumed. A `content-length` header of `declared` is set
// when it is not negative. With `withhold` set, the sender stalls after
// `sendChunks` chunks with the rest of the body unsent and the stream open,
// so a reader that waits for the end never gets there.
export function installFetch(capabilities, body, chunkBytes, declared, withhold, sendChunks) {
    // A wasm panic does not unwind, so a failed test never drops its guard:
    // put the browser's fetch back before replacing it again, or every later
    // test would fail on the first one's leftovers.
    restoreFetch();
    // `body` arrives as a view of wasm memory that is only valid during this
    // call; keep a copy for the responses served after it returns.
    body = body.slice();
    original = Object.getOwnPropertyDescriptor(globalThis, "fetch");
    installed = true;
    const own = { sent: 0, cancelled: false };
    state = own;
    const replacement = async (input) => {
        const url = typeof input === "string" ? input : input.url;
        if (url.endsWith("/api/v1/capabilities")) {
            return answered(url, new Response(capabilities, {
                status: 200,
                headers: { "content-type": "application/json" },
            }));
        }
        let at = 0;
        const stream = new ReadableStream({
            pull(controller) {
                if (withhold && own.sent >= sendChunks) {
                    // Stall: more bytes exist, but they are never sent.
                    return new Promise(() => {});
                }
                if (at >= body.length) {
                    controller.close();
                    return undefined;
                }
                controller.enqueue(body.slice(at, at + chunkBytes));
                at += chunkBytes;
                own.sent += 1;
                return undefined;
            },
            cancel() {
                own.cancelled = true;
            },
        }, { highWaterMark: 0 });
        const headers = { "content-type": "application/json" };
        if (declared >= 0) {
            headers["content-length"] = String(declared);
        }
        return answered(url, new Response(stream, { status: 200, headers }));
    };
    Object.defineProperty(globalThis, "fetch", {
        configurable: true,
        enumerable: original ? original.enumerable : true,
        writable: true,
        value: replacement,
    });
}

// A constructed `Response` has an empty `url`, which reqwest parses as the
// response's URL and rejects; a fetched one carries the request's.
function answered(url, response) {
    Object.defineProperty(response, "url", { value: url });
    return response;
}

export function chunksSent() {
    return state === null ? 0 : state.sent;
}

export function restoreFetch() {
    if (installed) {
        if (original === undefined) {
            delete globalThis.fetch;
        } else {
            Object.defineProperty(globalThis, "fetch", original);
        }
    }
    installed = false;
    original = undefined;
    state = null;
}

export function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = installFetch)]
    fn install_fetch(
        capabilities: &str,
        body: &[u8],
        chunk_bytes: u32,
        declared: f64,
        withhold: bool,
        send_chunks: u32,
    );
    #[wasm_bindgen(js_name = chunksSent)]
    fn chunks_sent() -> u32;
    #[wasm_bindgen(js_name = restoreFetch)]
    fn restore_fetch();
    #[wasm_bindgen(js_name = sleep)]
    async fn sleep(ms: u32);
}

/// Restores the browser's `fetch` however the test ends.
struct FetchGuard;

impl FetchGuard {
    /// Serves `body` whole, or with `stall_after` set, sends that many chunks
    /// and withholds the rest with the stream left open.
    fn install(
        body: &[u8],
        chunk_bytes: u32,
        declared: Option<u64>,
        stall_after: Option<u32>,
    ) -> Self {
        #[allow(clippy::cast_precision_loss)]
        let declared = declared.map_or(-1.0, |length| length as f64);
        install_fetch(
            &capabilities(),
            body,
            chunk_bytes,
            declared,
            stall_after.is_some(),
            stall_after.unwrap_or(0),
        );
        Self
    }
}

impl Drop for FetchGuard {
    fn drop(&mut self) {
        restore_fetch();
    }
}

/// What a current server advertises, so a run is not refused before it is sent.
fn capabilities() -> String {
    serde_json::json!({
        "schema": contract::SCHEMA,
        "api_version": "spacedeck/http/v1",
        "approval_version": "spacedeck/approval/v2",
        "features": {
            "plan_only": true,
            "narrowed_sync": true,
            "safe_plan_summaries": true,
            "typed_mutations": true,
        },
    })
    .to_string()
}

/// How long a test waits for an answer the client must give long before.
const DEADLINE_MS: u32 = 10_000;
const CEILING: usize = 64 * 1024;
const CHUNK: u32 = 16 * 1024;

/// Awaits `fleet()` against the installed fetch, failing if the deadline wins.
async fn fleet_within_deadline(ops: &HttpOps) -> OpsError {
    let answer = ops.fleet();
    match future::select(answer, Box::pin(sleep(DEADLINE_MS))).await {
        Either::Left((answer, _)) => answer.expect_err("an oversized body is not a fleet"),
        Either::Right(((), _)) => panic!("the reader waited for a body that never ends"),
    }
}

fn client(ceiling: usize) -> HttpOps {
    HttpOps::try_new("http://spacedeck.test", "t")
        .unwrap()
        .with_response_ceiling(ceiling)
}

/// No `Content-Length`; the sender passes the bound by one chunk and then
/// stalls with half the body unsent: refused while the body is still
/// arriving, never by waiting for an end that does not come.
#[wasm_bindgen_test]
async fn an_oversized_streamed_body_is_refused_before_the_sender_finishes() {
    let body = vec![b' '; CEILING * 4];
    let past_the_bound = u32::try_from(CEILING).unwrap() / CHUNK + 1;
    let total = u32::try_from(body.len()).unwrap() / CHUNK;
    let _guard = FetchGuard::install(&body, CHUNK, None, Some(past_the_bound));

    let error = fleet_within_deadline(&client(CEILING)).await;

    assert!(!error.retryable, "{error}");
    assert!(error.message.contains("65536-byte bound"), "{error}");
    assert_eq!(
        chunks_sent(),
        past_the_bound,
        "the reader stopped short of the bound"
    );
    assert!(chunks_sent() < total, "the whole body was sent");
}

/// A `Content-Length` far below what the stream delivers does not let the
/// body through: the bound is enforced on the bytes read, not the header.
#[wasm_bindgen_test]
async fn a_misleading_short_content_length_does_not_admit_a_longer_body() {
    let body = vec![b' '; CEILING * 4];
    let past_the_bound = u32::try_from(CEILING).unwrap() / CHUNK + 1;
    let _guard = FetchGuard::install(&body, CHUNK, Some(16), Some(past_the_bound));

    let error = fleet_within_deadline(&client(CEILING)).await;

    assert!(error.message.contains("65536-byte bound"), "{error}");
}

/// A declared length above the bound is refused on the header alone.
#[wasm_bindgen_test]
async fn a_declared_length_above_the_bound_is_refused_before_the_body() {
    let body = b"{\"hosts\":[".to_vec();
    let declared = u64::try_from(CEILING + 1).unwrap();
    let _guard = FetchGuard::install(&body, CHUNK, Some(declared), Some(0));

    let error = fleet_within_deadline(&client(CEILING)).await;

    assert!(error.message.contains("at least 65537 bytes"), "{error}");
}

/// A run answer at the bound's own formula — every output byte a control
/// byte JSON writes as `\u0001`, over three hosts with their metadata — is
/// read whole at that formula's bound, and refused one byte below its length.
#[wasm_bindgen_test]
async fn a_maximal_escaped_run_answer_is_read_whole_at_the_formula_bound() {
    const HOSTS: usize = 3;
    const OUTPUT_PER_HOST: usize = 16 * 1024;
    let results: Vec<_> = (0..HOSTS)
        .map(|index| {
            HostResult::ok(
                format!("host-{index}"),
                0,
                "\u{1}".repeat(OUTPUT_PER_HOST),
                1_250,
            )
        })
        .collect();
    let body = serde_json::to_vec(&Envelope::new("run", results)).unwrap();
    let formula = remote::response_ceiling(HOSTS * OUTPUT_PER_HOST, HOSTS);
    assert!(body.len() > 6 * HOSTS * OUTPUT_PER_HOST, "{}", body.len());
    assert!(body.len() <= formula, "{} > {formula}", body.len());

    for (ceiling, accepted) in [(formula, true), (body.len(), true), (body.len() - 1, false)] {
        let _guard = FetchGuard::install(&body, CHUNK, None, None);
        let ops = client(ceiling);
        let command = ["true".to_owned()];
        let answer = ops.run("@all", &command, None, &[]);
        let answer = match future::select(answer, Box::pin(sleep(DEADLINE_MS))).await {
            Either::Left((answer, _)) => answer,
            Either::Right(((), _)) => panic!("the run answer was never read"),
        };
        match (accepted, answer) {
            (true, Ok(RunAnswer::Rows(rows))) => {
                let [row] = rows.as_slice() else {
                    panic!("identical outputs fold into one row (got {})", rows.len());
                };
                assert_eq!(row.output.len(), OUTPUT_PER_HOST);
            }
            (false, Err(error)) => assert!(error.message.contains("bound"), "{error}"),
            (accepted, other) => panic!("ceiling {ceiling}, accepted {accepted}: {other:?}"),
        }
    }
}
