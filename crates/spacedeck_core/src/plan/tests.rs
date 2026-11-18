use super::{DEFAULT_TTL_SECS, Gate, GateError, Gated, Plan, PlanError, PlanStore};
use crate::audit::Face;
use std::collections::HashSet;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, atomic};
use std::{fs, process, thread};

fn store(name: &str) -> PlanStore {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-plans-{}-{name}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    PlanStore::at(dir)
}

fn mint(store: &PlanStore, action: &str, now: u64) -> Plan {
    store
        .mint(
            action,
            "12 jobs on queue1-8",
            &["queue1".to_owned()],
            serde_json::json!({"manifest": "sweep"}),
            DEFAULT_TTL_SECS,
            now,
        )
        .unwrap()
}

#[test]
fn a_plan_survives_the_process_that_minted_it() {
    // The reason the store is on disk: `mcp --stdio` is one process per
    // conversation, and a human reading a plan should not have to answer
    // inside it.
    let store = store("survives");
    let plan = mint(&store, "submit", 1000);
    let reopened = PlanStore::at(store.path());
    assert_eq!(reopened.peek(&plan.token, 1001).unwrap(), plan);
}

#[test]
fn a_token_can_only_be_spent_once() {
    let store = store("once");
    let plan = mint(&store, "submit", 1000);
    assert!(store.consume(&plan.token, "submit", 1001).is_ok());
    assert!(matches!(
        store.consume(&plan.token, "submit", 1002),
        Err(PlanError::Unknown { .. })
    ));
}

#[test]
fn a_token_minted_for_one_verb_cannot_confirm_another() {
    // Otherwise a human approving a `run` has approved a `submit`.
    let store = store("verbs");
    let plan = mint(&store, "run", 1000);
    assert!(matches!(
        store.consume(&plan.token, "submit", 1001),
        Err(PlanError::WrongAction { .. })
    ));
    // And the refusal must not have spent it.
    assert!(store.consume(&plan.token, "run", 1002).is_ok());
}

#[test]
fn an_expired_token_is_refused_and_swept_up() {
    let store = store("expiry");
    let plan = mint(&store, "submit", 1000);
    let after = 1000 + DEFAULT_TTL_SECS;
    assert!(matches!(
        store.consume(&plan.token, "submit", after),
        Err(PlanError::Expired { .. })
    ));
    assert!(store.pending(after).unwrap().is_empty());
}

#[test]
fn a_revoked_token_is_gone() {
    let store = store("revoke");
    let plan = mint(&store, "submit", 1000);
    store.revoke(&plan.token).unwrap();
    assert!(matches!(
        store.consume(&plan.token, "submit", 1001),
        Err(PlanError::Unknown { .. })
    ));
}

#[test]
fn a_token_that_is_a_path_is_not_a_token() {
    // Tokens arrive from agents and from HTTP requests, and they become
    // filenames.
    let store = store("traversal");
    for hostile in [
        "../../etc/passwd",
        "plan-../x",
        "",
        "a/b",
        "plan with spaces",
        &"x".repeat(65),
    ] {
        assert!(
            matches!(store.peek(hostile, 1), Err(PlanError::Unknown { .. })),
            "accepted {hostile:?}"
        );
    }
}

#[test]
fn two_plans_minted_in_the_same_second_are_distinct() {
    let store = store("collision");
    let one = store
        .mint("run", "a", &[], serde_json::json!({"n": 1}), 900, 1000)
        .unwrap();
    let two = store
        .mint("run", "b", &[], serde_json::json!({"n": 2}), 900, 1000)
        .unwrap();
    assert_ne!(one.token, two.token);
    assert_eq!(store.pending(1001).unwrap().len(), 2);
}

#[test]
fn autoconfirm_is_decided_by_host_count_alone() {
    // "This command is read-only" is not machine-classifiable, so content
    // never widens the exemption. `curl … | sh` reads like a fetch.
    assert!(super::may_autoconfirm(1, 2));
    assert!(super::may_autoconfirm(2, 2));
    assert!(!super::may_autoconfirm(3, 2));
    assert!(!super::may_autoconfirm(1, 0));
}

#[test]
fn only_one_of_many_concurrent_confirmations_wins() {
    // Not a theoretical race. MCP handles requests concurrently, and an
    // agent that fires the same confirmation twice is the ordinary shape of
    // a retry — observed against the real server, where the second call
    // reached `consume` before the first had returned.
    let store = store("concurrent");
    let plan = mint(&store, "run", 1000);
    let winners = Arc::new(AtomicUsize::new(0));

    thread::scope(|scope| {
        for _ in 0..8 {
            let store = store.clone();
            let token = plan.token.clone();
            let winners = Arc::clone(&winners);
            scope.spawn(move || {
                if store.consume(&token, "run", 1001).is_ok() {
                    winners.fetch_add(1, atomic::Ordering::SeqCst);
                }
            });
        }
    });

    assert_eq!(
        winners.load(atomic::Ordering::SeqCst),
        1,
        "a one-shot token was spent more than once"
    );
}

#[test]
fn a_store_that_was_never_written_lists_nothing_rather_than_failing() {
    let store = PlanStore::at(
        spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-plans-absent-{}", process::id())),
    );
    assert!(store.pending(1).unwrap().is_empty());
}

fn gate_for<'a>(
    hosts: &'a [String],
    token: Option<&'a str>,
    payload: serde_json::Value,
) -> Gate<'a> {
    gate_for_action("run", hosts, token, payload)
}

fn gate_for_action<'a>(
    action: &'a str,
    hosts: &'a [String],
    token: Option<&'a str>,
    payload: serde_json::Value,
) -> Gate<'a> {
    Gate {
        face: Face::Cli,
        action,
        token,
        summary: "run uname on three hosts",
        on: "@work",
        argv: vec!["uname".to_owned(), "-m".to_owned()],
        hosts,
        payload,
        plan_only: false,
    }
}

#[test]
fn resume_confirmation_accepts_only_a_shrunk_approved_point_set() {
    let store = store("resume-subset");
    let hosts = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
    let approved = serde_json::json!({
        "manifest_id": "sweep",
        "remaining": [0, 1, 2],
        "candidates": ["a", "b"]
    });
    let Gated::Confirm { plan, .. } = super::check(
        &store,
        &gate_for_action("resume", &hosts, None, approved),
        2,
        1_000,
    )
    .unwrap() else {
        panic!("a three-host call under a cap of two must be held");
    };

    let token = plan.token.clone();
    let shrunk = serde_json::json!({
        "manifest_id": "sweep",
        "remaining": [0, 2],
        "candidates": ["a", "b"]
    });
    assert!(matches!(
        super::check(
            &store,
            &gate_for_action("resume", &hosts, Some(&token), shrunk),
            2,
            1_001,
        )
        .unwrap(),
        Gated::Proceed { entry: Some(_) }
    ));
}

#[test]
fn resume_confirmation_rejects_a_point_added_after_approval() {
    let store = store("resume-subset-add");
    let hosts = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
    let approved = serde_json::json!({
        "manifest_id": "sweep",
        "remaining": [0, 1, 2],
        "candidates": ["a", "b"]
    });
    let Gated::Confirm { plan, .. } = super::check(
        &store,
        &gate_for_action("resume", &hosts, None, approved),
        2,
        1_000,
    )
    .unwrap() else {
        panic!("a three-host call under a cap of two must be held");
    };

    let token = plan.token.clone();
    let widened = serde_json::json!({
        "manifest_id": "sweep",
        "remaining": [0, 1, 2, 3],
        "candidates": ["a", "b"]
    });
    assert!(matches!(
        super::check(
            &store,
            &gate_for_action("resume", &hosts, Some(&token), widened),
            2,
            1_001,
        )
        .unwrap_err(),
        GateError::WrongCall { .. }
    ));
    assert!(matches!(
        store.peek(&token, 1_002),
        Err(PlanError::Unknown { .. })
    ));
}

/// The rail, end to end: a wide call is held, the token it mints spends
/// once, and the second attempt is refused.
#[test]
fn a_wide_call_is_held_and_its_token_spends_exactly_once() {
    let store = store("gate-once");
    let hosts = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
    let payload = serde_json::json!({"hosts": "@work", "command": ["uname"]});
    let now = 1_000;

    let held = super::check(&store, &gate_for(&hosts, None, payload.clone()), 2, now).unwrap();
    let Gated::Confirm { entry, plan } = held else {
        panic!("a three-host call under a cap of two must be held");
    };
    assert!(entry.plan_only, "the trail says it was only a plan");
    assert_eq!(entry.on.as_deref(), Some("@work"));
    assert_eq!(entry.argv, ["uname", "-m"], "and what was looked at");

    let token = plan.token.clone();
    let proceed = super::check(
        &store,
        &gate_for(&hosts, Some(&token), payload.clone()),
        2,
        now,
    )
    .unwrap();
    assert!(matches!(proceed, Gated::Proceed { entry: Some(_) }));

    let again = super::check(&store, &gate_for(&hosts, Some(&token), payload), 2, now).unwrap_err();
    assert!(
        matches!(again, GateError::Token(_)),
        "a spent token is not a second authorisation: {again}"
    );
}

/// A token authorises *that plan*, not the verb in general — and is spent
/// even when it is refused, so a caller cannot try variations until one is
/// accepted.
#[test]
fn a_token_is_bound_to_the_hosts_and_the_payload_it_approved() {
    let store = store("gate-bound");
    let hosts = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
    let approved = serde_json::json!({"command": ["echo", "hi"]});
    let now = 1_000;

    let Gated::Confirm { plan, .. } =
        super::check(&store, &gate_for(&hosts, None, approved.clone()), 2, now).unwrap()
    else {
        panic!("held");
    };
    let token = plan.token.clone();

    let other = serde_json::json!({"command": ["rm", "-rf", "/data"]});
    let refused = super::check(&store, &gate_for(&hosts, Some(&token), other), 2, now).unwrap_err();
    assert!(matches!(refused, GateError::WrongCall { .. }), "{refused}");

    // Spent, even though it was refused.
    let after =
        super::check(&store, &gate_for(&hosts, Some(&token), approved), 2, now).unwrap_err();
    assert!(matches!(after, GateError::Token(_)), "{after}");
}

/// Inside the limit, no round trip and no record: the face writes its own
/// completed entry when the call is done.
#[test]
fn a_narrow_call_autoconfirms() {
    let store = store("gate-narrow");
    let hosts = vec!["a".to_owned(), "b".to_owned()];
    let decided = super::check(
        &store,
        &gate_for(&hosts, None, serde_json::json!({})),
        2,
        1_000,
    )
    .unwrap();
    assert!(matches!(decided, Gated::Proceed { entry: None }));
}

#[test]
fn a_thousand_plans_minted_in_one_second_are_a_thousand_tokens() {
    // The token used to be a hash of the action, the second and the
    // payload, so this loop produced one token a thousand times and the
    // store held one file.
    let store = store("same-second");
    let mut seen = HashSet::new();
    for _ in 0..1000 {
        let plan = mint(&store, "run", 1_000);
        assert!(
            seen.insert(plan.token.clone()),
            "{} minted twice",
            plan.token
        );
    }
    assert_eq!(seen.len(), 1000);
}

#[test]
fn two_plans_minted_in_one_second_for_different_hosts_both_survive() {
    // The defect this pins is not that a token was guessable. It is that
    // the host set is a field of the record and was not part of what the
    // token was derived from, so the second mint overwrote the first file
    // and the surviving token authorised the other plan's machines.
    let store = store("different-hosts");
    let payload = serde_json::json!({"profile": "pull-logs"});
    let first = store
        .mint(
            "sync",
            "pull-logs from nova",
            &["nova".to_owned()],
            payload.clone(),
            DEFAULT_TTL_SECS,
            1_000,
        )
        .unwrap();
    let second = store
        .mint(
            "sync",
            "pull-logs from @all",
            &["nova".to_owned(), "relay01".to_owned()],
            payload,
            DEFAULT_TTL_SECS,
            1_000,
        )
        .unwrap();

    assert_ne!(first.token, second.token);
    assert_eq!(
        store.peek(&first.token, 1_001).unwrap().hosts,
        vec!["nova".to_owned()]
    );
    assert_eq!(
        store.peek(&second.token, 1_001).unwrap().hosts,
        vec!["nova".to_owned(), "relay01".to_owned()]
    );
}
