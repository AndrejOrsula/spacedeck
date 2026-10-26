use super::TARGET_FAULT_CODES;
use std::collections::BTreeSet;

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
