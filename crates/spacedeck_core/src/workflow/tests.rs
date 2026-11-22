use super::TARGET_FAULT_CODES;
#[cfg(feature = "system")]
use super::{Response, SCHEMA, WorkflowError};
#[cfg(feature = "system")]
use crate::inventory::Host;
#[cfg(feature = "system")]
use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
#[cfg(feature = "system")]
use serde_json::{Value, json};
use std::collections::BTreeSet;
#[cfg(feature = "system")]
use std::sync::atomic::{AtomicUsize, Ordering};

/// Codes the target refuses with because of the request or a competing
/// holder, which therefore stay `invalid_arguments` on every face.
const REQUEST_FAULT_CODES: &[&str] = &[
    "authority_mismatch",
    "busy",
    "expired",
    "identity_mismatch",
    "invalid_request",
    "invalid_ttl",
    "missing_state",
    "no_lease",
    "stage_conflict",
    "stage_in_progress",
    "stage_limit",
    "token_conflict",
];

/// Every quoted literal in `text`.
fn literals(text: &str) -> impl Iterator<Item = &str> {
    text.split('"').skip(1).step_by(2)
}

/// The codes the target script can refuse with: each literal first
/// argument of `fail` or `Failure`, and each code `parse_json` is given.
fn emitted_codes() -> BTreeSet<&'static str> {
    let source: &'static str = include_str!("../workflow_target.py");
    let mut codes = BTreeSet::new();
    for (call, argument) in [("fail(", 0), ("Failure(", 0), ("parse_json(", 1)] {
        for (at, _) in source.match_indices(call) {
            let preceding = &source[..at];
            if preceding.ends_with("def ") || preceding.ends_with("class ") {
                continue;
            }
            let rest = &source[at + call.len()..];
            let args = &rest[..rest.find(')').unwrap_or(rest.len())];
            let Some(chosen) = args.split(", ").nth(argument) else {
                continue;
            };
            codes.extend(literals(chosen));
        }
    }
    codes
}

/// A code the target script gains has to be classified on purpose: a
/// target fault the client calls the caller's error sends an operator to
/// fix a request that was never wrong, and the reverse hides a bad request
/// behind `internal`.
#[test]
fn every_code_the_target_refuses_with_is_classified_exactly_once() {
    let emitted = emitted_codes();
    let target: BTreeSet<_> = TARGET_FAULT_CODES.iter().copied().collect();
    let request: BTreeSet<_> = REQUEST_FAULT_CODES.iter().copied().collect();
    assert!(target.is_disjoint(&request), "{target:?} {request:?}");
    let classified: BTreeSet<_> = target.union(&request).copied().collect();
    assert_eq!(emitted, classified, "target codes and their classification");
}

/// Answers every exec with `stdout` and exit zero, counting the requests.
#[cfg(feature = "system")]
struct Answer {
    stdout: String,
    calls: AtomicUsize,
}

#[cfg(feature = "system")]
impl Transport for Answer {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let outcome = ExecOutcome {
            exit: Some(0),
            stdout: self.stdout.clone(),
            ..ExecOutcome::default()
        };
        Box::pin(async move { Ok(outcome) })
    }
}

#[cfg(feature = "system")]
fn workflow_host(state_root: &str) -> Host {
    Host {
        name: "target".into(),
        addr: "target.example".into(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: Some(state_root.into()),
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

/// A query response naming no lease, padded with trailing whitespace to
/// `len` bytes.
#[cfg(feature = "system")]
fn padded_response(len: usize) -> String {
    let body = json!({
        "schema": SCHEMA,
        "ok": true,
        "host": "target",
        "machine_id": "machine-a",
        "boot_id": "boot-a",
        "lease": null,
    })
    .to_string();
    format!("{body}{}", " ".repeat(len - body.len()))
}

#[cfg(feature = "system")]
async fn query_with(stdout: String, state_root: &str) -> (Result<Response, WorkflowError>, usize) {
    let transport = Answer {
        stdout,
        calls: AtomicUsize::new(0),
    };
    let answer = super::query(&transport, &workflow_host(state_root)).await;
    (answer, transport.calls.load(Ordering::SeqCst))
}

/// A response may fill the 1 MiB response ceiling exactly; one byte more is
/// refused as oversized.
#[cfg(feature = "system")]
#[tokio::test]
async fn a_workflow_response_may_fill_its_ceiling_exactly() {
    const RESPONSE_BYTES: usize = 1024 * 1024;
    let (full, _) = query_with(padded_response(RESPONSE_BYTES), "/state").await;
    assert!(full.is_ok(), "{full:?}");
    let (over, _) = query_with(padded_response(RESPONSE_BYTES + 1), "/state").await;
    assert!(
        matches!(&over, Err(WorkflowError::Protocol(message))
            if message == "truncated or oversized response"),
        "{over:?}"
    );
}

/// A control request may fill the 64 KiB request ceiling exactly and reach
/// the target; one byte more is refused before any request.
#[cfg(feature = "system")]
#[tokio::test]
async fn a_workflow_control_request_may_fill_its_ceiling_exactly() {
    const CONTROL_BYTES: usize = 64 * 1024;
    let envelope = json!({ "action": "query", "host": "target", "state_base": "" })
        .to_string()
        .len();
    let root = |len: usize| format!("/{}", "a".repeat(len - envelope - 1));
    let (full, calls) = query_with(padded_response(200), &root(CONTROL_BYTES)).await;
    assert!(
        full.is_ok() && calls == 1,
        "{full:?} after {calls} request(s)"
    );
    let (over, calls) = query_with(padded_response(200), &root(CONTROL_BYTES + 1)).await;
    assert!(
        matches!(&over, Err(WorkflowError::Invalid(message))
            if message == "control request is too large")
            && calls == 0,
        "{over:?} after {calls} request(s)"
    );
}

/// A lease is accepted only when it names this host and machine, expires at
/// a positive time and keeps at most 128 stages.
#[cfg(feature = "system")]
#[tokio::test]
async fn a_workflow_lease_must_name_this_target_within_its_bounds() {
    let lease_response = |change: &dyn Fn(&mut Value)| {
        let mut lease = json!({
            "host": "target",
            "machine_id": "machine-a",
            "boot_id": "boot-a",
            "lease_id": "lease-a",
            "owner": "owner-a",
            "operation_id": "operation-a",
            "attempt_id": "attempt-a",
            "source_digest": "a".repeat(64),
            "parameters_digest": "b".repeat(64),
            "generation": 1,
            "state": "active",
            "expires_at": 2_000_000_000,
            "stages": [],
        });
        change(&mut lease);
        let mut body: Value = serde_json::from_str(&padded_response(200)).unwrap();
        body["lease"] = lease;
        body.to_string()
    };
    let stages = |count: usize| {
        Value::Array(
            (0..count)
                .map(|index| json!({ "stage_id": format!("s{index}"), "state": "completed" }))
                .collect(),
        )
    };
    let (full, _) = query_with(
        lease_response(&|lease| lease["stages"] = stages(128)),
        "/state",
    )
    .await;
    assert_eq!(full.unwrap().lease.unwrap().stages.len(), 128);
    for change in [
        &(|lease: &mut Value| lease["host"] = json!("other")) as &dyn Fn(&mut Value),
        &|lease| lease["machine_id"] = json!("machine-b"),
        &|lease| lease["expires_at"] = json!(0),
        &|lease| lease["stages"] = stages(129),
    ] {
        let (answer, _) = query_with(lease_response(change), "/state").await;
        assert!(
            matches!(&answer, Err(WorkflowError::Protocol(message))
                if message == "invalid lease attribution or bounds"),
            "{answer:?}"
        );
    }
}
